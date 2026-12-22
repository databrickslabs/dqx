import json
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property
from typing import Any
from uuid import uuid4

from pyspark.sql import DataFrame, Observation, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType

from databricks.labs.dqx.rule import DQRule
from databricks.labs.dqx.severity_threshold import SeverityThreshold
from databricks.labs.dqx.utils import escape_sql_string_literal, is_sql_query_safe


OBSERVATION_TABLE_SCHEMA = (
    "run_id string, run_name string, input_location string, output_location string, quarantine_location string, "
    "checks_location string, rule_set_fingerprint string, metric_name string, metric_value string, run_time timestamp, "
    "error_column_name string, warning_column_name string, user_metadata map<string, string>"
)
# The checked-count expression of a skipped check: no rows are checked, so its rate and severity are null.
_SKIPPED_CHECKED_COUNT = "0"


@dataclass(frozen=True)
class DQMetricsObservation:
    """
    Observer metrics class used to persist summary metrics.

    Args:
        run_id: Unique observation id.
        run_name: Name of the observations, taken from the engine's observer. None when the engine has no
            observer configured (e.g. metrics persisted via save_results_in_table without an observer).
        observed_metrics: Dictionary of observed metrics.
        run_time_overwrite: Run time when the data quality summary metrics were observed. If None, current_timestamp() is used.
        error_column_name: Name of the error column when running quality checks.
        warning_column_name: Name of the warning column when running quality checks.
        input_location: (optional) Location where input data is loaded from when running quality checks (fully-qualified table
            name or file path).
        output_location: (optional) Location where output data is persisted when running quality checks (fully-qualified table
            name or file path).
        quarantine_location: (optional) Location where quarantined data is persisted when running quality checks (fully-qualified
            table name or file path).
        checks_location: (optional) Location where checks are loaded from when running quality checks (fully-qualified table name
            or file path).
        rule_set_fingerprint: (optional) SHA-256 fingerprint of the rule set used for this run. Enables correlation with
            checks storage and filtering metrics by rule set version.
    """

    run_id: str
    run_name: str | None
    error_column_name: str
    warning_column_name: str
    run_time_overwrite: datetime | None = None
    observed_metrics: dict[str, Any] | None = None
    input_location: str | None = None
    output_location: str | None = None
    quarantine_location: str | None = None
    checks_location: str | None = None
    rule_set_fingerprint: str | None = None
    user_metadata: dict[str, str] | None = None


@dataclass
class DQMetricsObserver:
    """
    Observation class used to track summary metrics about data quality when validating datasets with DQX

    Args:
        name: Name of the observations which will be displayed in listener metrics (default is 'dqx').
            Also used as run_name field when saving the metrics to a table.
        custom_metrics: Optional list of SQL expressions defining custom, dataset-level quality metrics
    """

    name: str = "dqx"
    custom_metrics: list[str] | None = None
    id_overwrite: str | None = None

    _error_column_name: str = "_errors"
    _warning_column_name: str = "_warnings"

    @cached_property
    def id(self) -> str:
        """
        ID of the observer.

        Returns:
            Unique ID
        """
        return self.id_overwrite or str(uuid4())

    def get_metrics(
        self,
        checks: list[DQRule] | list[str] | None = None,
        df: DataFrame | None = None,
        skipped_checks: set[str] | None = None,
    ) -> list[str]:
        """
        Gets the observer metrics as Spark SQL expressions.

        Args:
            checks: Optional list of applied quality rules. When provided, a per-check breakdown (*check_metrics*)
                is included. Check names are also accepted and produce entries with only *check_name*,
                *error_count*, and *warning_count*.
            df: Optional DataFrame the metrics are computed over. When its result columns have no
                *rule_fingerprint* field (results written before DQX 0.14.0), error and warning counts are matched
                by check name instead.
            skipped_checks: Optional fingerprints of checks whose evaluation was skipped. These checks report a
                *checked_count* of 0. A check whose filter cannot be resolved against the data must be listed here
                (the engine does this automatically), otherwise the metric fails Spark analysis.

        Returns:
            A list of Spark SQL expressions defining the observer metrics (default, per-check, and custom).
        """
        metrics = [
            "count(1) as input_row_count",
            f"count(case when {self._error_column_name} is not null then 1 end) as error_row_count",
            f"count(case when {self._warning_column_name} is not null then 1 end) as warning_row_count",
            f"count(case when {self._error_column_name} is null and {self._warning_column_name} is null then 1 end) as valid_row_count",
        ]
        if checks:
            metrics.append(self._build_check_metrics_expr(checks, df, skipped_checks or set()))
        if self.custom_metrics:
            metrics.extend(self.custom_metrics)
        return metrics

    def _build_check_metrics_expr(
        self, checks: list[DQRule] | list[str], df: DataFrame | None, skipped_checks: set[str]
    ) -> str:
        """Build a single SQL expression that produces a per-check breakdown.

        Produces the canonical JSON array string directly from SQL using concat and
        concat_ws over the per-check aggregates. The result is a plain string scalar,
        so *observation.get* sees *check_metrics* as a JSON-encoded string identical
        to the pre-fix shape.

        Two Spark Connect constraints drive this concat-based approach:
          * Server-side to_json on struct aggregates inside observe() has been observed
            to fail intermittently with JsonGenerationException:
            Can not write a field name, expecting a value.
          * LiteralExpression in pyspark.sql.connect.expressions can decode
            primitives and arrays of primitives, but not arrays of structs or arrays
            of strings carrying struct data, so we stay in plain string territory.

        Args:
            checks: List of quality rules or check names to include in the expression.
            df: Optional DataFrame used to detect whether result entries carry *rule_fingerprint*.
            skipped_checks: Fingerprints of checks whose evaluation was skipped.

        Returns:
            A Spark SQL expression string aliased as *check_metrics*.
        """
        match_field = self._get_match_field(df)
        fragments = [
            (
                self._build_check_name_fragment(check)
                if isinstance(check, str)
                else self._build_check_fragment(check, match_field, skipped_checks)
            )
            for check in checks
        ]
        return f"concat('[', concat_ws(',', {', '.join(fragments)}), ']') as check_metrics"

    def _build_check_name_fragment(self, check_name: str) -> str:
        """Builds the SQL expression for a *check_metrics* entry identified only by check name.

        Args:
            check_name: Name of the check.

        Returns:
            A Spark SQL expression producing the JSON object for the check.
        """
        parts = [
            _sql_text(f'{{"check_name":{json.dumps(check_name)},"error_count":'),
            self._count_matches(self._error_column_name, "name", check_name),
            _sql_text(',"warning_count":'),
            self._count_matches(self._warning_column_name, "name", check_name),
            _sql_text("}"),
        ]
        return f"concat({', '.join(parts)})"

    def _build_check_fragment(self, check: DQRule, match_field: str, skipped_checks: set[str]) -> str:
        """Builds the SQL expression for a *check_metrics* entry of a quality rule.

        Error and warning counts match result entries by *rule_fingerprint* (or by *name* for results without it),
        so checks sharing a name are counted separately. *checked_count* counts the rows matching the check filter
        (all rows when the check has no filter) and is 0 for skipped checks. *violation_count* counts the rows the
        check reported as an error or a warning, and *violation_rate* is that count as a percentage of
        *checked_count*, rounded to 2 decimals (null when *checked_count* is 0). *severity* grades the violation rate
        against the rule's severity thresholds and is included only when at least one threshold is set. Rule-level
        *user_metadata* is included only when set.

        Args:
            check: Quality rule to build the entry for.
            match_field: Result entry field used to match the check (*rule_fingerprint* or *name*).
            skipped_checks: Fingerprints of checks whose evaluation was skipped.

        Returns:
            A Spark SQL expression producing the JSON object for the check.
        """
        head = f'{{"check_name":{json.dumps(check.name)},"rule_fingerprint":{json.dumps(check.rule_fingerprint)}'
        match_value = getattr(check, match_field)
        error_match = self._matches(self._error_column_name, match_field, match_value)
        warning_match = self._matches(self._warning_column_name, match_field, match_value)
        checked_count = _build_checked_count_expr(check, skipped_checks)
        error_count = f"count(case when {error_match} then 1 end)"
        warning_count = f"count(case when {warning_match} then 1 end)"
        # The rule fingerprint includes the criticality, so a check matched by fingerprint is reported in only one
        # of the two result columns and its violations are the sum of the two counts, which Spark computes once.
        # Matched by name (results written before DQX 0.14.0), checks of both criticalities can share a name, so
        # a row is counted once even when it is reported in both columns.
        violation_count = (
            f"({error_count} + {warning_count})"
            if match_field == "rule_fingerprint"
            else f"count(case when {error_match} or {warning_match} then 1 end)"
        )
        parts = [
            _sql_text(f'{head},"error_count":'),
            f"cast({error_count} as string)",
            _sql_text(',"warning_count":'),
            f"cast({warning_count} as string)",
            _sql_text(',"checked_count":'),
            f"cast({checked_count} as string)",
            _sql_text(',"violation_count":'),
            f"cast({violation_count} as string)",
            _sql_text(',"violation_rate":'),
            _build_violation_rate_json_expr(violation_count, checked_count),
        ]
        thresholds = check.severity_thresholds
        if thresholds:
            parts += [
                _sql_text(',"severity":'),
                _build_severity_json_expr(violation_count, checked_count, thresholds),
            ]
        if check.user_metadata:
            parts += [_sql_text(',"user_metadata":'), _build_user_metadata_json_expr(check.user_metadata)]
        return f"concat({', '.join([*parts, _sql_text('}')])})"

    @staticmethod
    def _matches(column: str, field: str, value: str) -> str:
        """Builds the SQL condition that holds when a row's result entries contain a matching check.

        Args:
            column: Result column name (e.g. *_errors*).
            field: Result entry field to match on (*rule_fingerprint* or *name*).
            value: Value the field must equal.

        Returns:
            A Spark SQL boolean expression (null when the result column is null).
        """
        return f"exists({column}, x -> x.{field} = '{escape_sql_string_literal(value)}')"

    @staticmethod
    def _count_matches(column: str, field: str, value: str) -> str:
        """Builds the SQL aggregate counting rows whose result entries contain a matching check.

        Args:
            column: Result column name (e.g. *_errors*).
            field: Result entry field to match on (*rule_fingerprint* or *name*).
            value: Value the field must equal.

        Returns:
            A Spark SQL expression producing the count as a string.
        """
        return f"cast(count(case when {DQMetricsObserver._matches(column, field, value)} then 1 end) as string)"

    def _get_match_field(self, df: DataFrame | None) -> str:
        """Gets the result entry field used to match checks.

        Args:
            df: Optional DataFrame holding the result columns.

        Returns:
            *rule_fingerprint* when the result entries carry it (or *df* is not provided), otherwise *name*.
        """
        if df is None:
            return "rule_fingerprint"
        entry_type = getattr(df.schema[self._error_column_name].dataType, "elementType", None)
        has_fingerprint = isinstance(entry_type, StructType) and "rule_fingerprint" in entry_type.fieldNames()
        return "rule_fingerprint" if has_fingerprint else "name"

    @property
    def observation(self) -> Observation:
        """
        Spark Observation which can be attached to a DataFrame to track summary metrics. Metrics will be collected
        when the 1st action is triggered on the attached DataFrame. Subsequent operations on the attached DataFrame
        will not update the observed metrics. See: [PySpark Observation](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Observation.html)
        for complete documentation.

        Returns:
            A Spark Observation instance
        """
        return Observation()

    def set_column_names(self, error_column_name: str, warning_column_name: str) -> None:
        """
        Sets the default column names (e.g. *_errors* and *_warnings*) for monitoring summary metrics.

        Args:
            error_column_name: Error column name
            warning_column_name: Warning column name
        """
        self._error_column_name = error_column_name
        self._warning_column_name = warning_column_name

    @staticmethod
    def build_metrics_df(spark: SparkSession, observation: DQMetricsObservation) -> DataFrame:
        """
        Builds a Spark DataFrame from a DQMetricsObservation.

        Args:
            spark: SparkSession used to create the DataFrame
            observation: DQMetricsObservation with summary metrics

        Returns:
            A Spark DataFrame with summary metrics
        """

        if not observation.observed_metrics:
            return spark.createDataFrame([], schema=OBSERVATION_TABLE_SCHEMA)

        df = spark.createDataFrame(
            [
                [
                    observation.run_id,
                    observation.run_name,
                    observation.input_location,
                    observation.output_location,
                    observation.quarantine_location,
                    observation.checks_location,
                    observation.rule_set_fingerprint,
                    metric_key,
                    metric_value,
                    observation.run_time_overwrite,
                    observation.error_column_name,
                    observation.warning_column_name,
                    observation.user_metadata if observation.user_metadata else None,
                ]
                for metric_key, metric_value in observation.observed_metrics.items()
            ],
            schema=OBSERVATION_TABLE_SCHEMA,
        )

        if observation.run_time_overwrite is None:
            df = df.withColumn("run_time", F.current_timestamp())

        return df

    @staticmethod
    def build_metrics_df_from_aggregation(aggregated_df: DataFrame, observation: DQMetricsObservation) -> DataFrame:
        """
        Reshapes a one-row wide aggregation of metric expressions into the long-format
        *OBSERVATION_TABLE_SCHEMA*, without triggering a Spark action.

        Used by *DQEngine.compute_summary_metrics* to keep a lazily-computed aggregation lazy, so the
        result can back a materialized view or table in a Spark Declarative Pipeline (where the pipeline
        runtime — not the caller — triggers the write). The already-collected path uses *build_metrics_df*.

        The input must be a **single-row global aggregation** (the output of *get_metrics* selected with no
        *groupBy*). A multi-row input would emit one metrics row-set per input row, each stamped with the
        same run metadata and no grouping key, so this must not be used for windowed/grouped aggregations.
        The single-row property is guaranteed by construction — the only caller
        (*DQEngine.compute_summary_metrics*) feeds *get_metrics* aggregates selected without *groupBy*,
        which always yield exactly one row — and is intentionally not enforced with a runtime row-count
        check: counting the rows would trigger a Spark action and defeat this method's whole purpose of
        staying lazy so it can back a Spark Declarative Pipeline materialized view.

        Args:
            aggregated_df: A single-row DataFrame whose columns are the metric expressions produced by
                *DQMetricsObserver.get_metrics* (e.g. *input_row_count*, *error_row_count*, *check_metrics*).
            observation: *DQMetricsObservation* carrying the run metadata (locations, fingerprint, run time).

        Returns:
            A lazy Spark DataFrame matching *OBSERVATION_TABLE_SCHEMA* with one row per metric.
        """
        # Unpivot the wide one-row aggregation into (metric_name, metric_value) rows using the DataFrame
        # API: build one struct per metric (name literal + value cast to string) and explode.
        #
        # Reference the metric columns by safe positional names, not by their real names: a metric name
        # can contain a dot (e.g. a user-supplied custom_metrics alias), and `aggregated_df["a.b"]` would
        # parse the dot as nested-field access ("field b of column a") rather than a top-level column,
        # misresolving or raising. `toDF` renames the columns positionally (without resolving the old
        # names), so the value lookup uses a dot-free name; the real name is only used as a literal for
        # metric_name, where a dot is harmless. This avoids SQL-string building and identifier escaping.
        metric_names = aggregated_df.columns
        renamed = aggregated_df.toDF(*[f"metric_{i}" for i in range(len(metric_names))])
        metric_pairs = F.array(
            *[
                F.struct(
                    F.lit(metric_names[i]).alias("metric_name"),
                    renamed[f"metric_{i}"].cast("string").alias("metric_value"),
                )
                for i in range(len(metric_names))
            ]
        )
        long_df = renamed.select(F.explode(metric_pairs).alias("metric"))

        # run_time_overwrite is a datetime, so F.lit produces a timestamp literal via the same
        # Python->Spark conversion createDataFrame uses in build_metrics_df — run_time is therefore
        # identical across both builders. Fall back to current_timestamp() when it is not set.
        if observation.run_time_overwrite is not None:
            run_time = F.lit(observation.run_time_overwrite).cast("timestamp")
        else:
            run_time = F.current_timestamp()

        if observation.user_metadata:
            map_entries = [F.lit(item) for pair in observation.user_metadata.items() for item in pair]
            user_metadata = F.create_map(*map_entries)
        else:
            user_metadata = F.lit(None).cast("map<string, string>")

        return long_df.select(
            F.lit(observation.run_id).cast("string").alias("run_id"),
            F.lit(observation.run_name).cast("string").alias("run_name"),
            F.lit(observation.input_location).cast("string").alias("input_location"),
            F.lit(observation.output_location).cast("string").alias("output_location"),
            F.lit(observation.quarantine_location).cast("string").alias("quarantine_location"),
            F.lit(observation.checks_location).cast("string").alias("checks_location"),
            F.lit(observation.rule_set_fingerprint).cast("string").alias("rule_set_fingerprint"),
            F.col("metric.metric_name").alias("metric_name"),
            F.col("metric.metric_value").alias("metric_value"),
            run_time.alias("run_time"),
            F.lit(observation.error_column_name).cast("string").alias("error_column_name"),
            F.lit(observation.warning_column_name).cast("string").alias("warning_column_name"),
            user_metadata.alias("user_metadata"),
        )


def _sql_text(value: str) -> str:
    """Builds a Spark SQL string literal.

    Args:
        value: Raw string.

    Returns:
        The single-quoted, escaped SQL literal.
    """
    return f"'{escape_sql_string_literal(value)}'"


def _sql_literal(value: Any) -> str:
    """Builds a Spark SQL literal with the same type *F.lit* infers for the value.

    Args:
        value: Python value (None, bool, int, float, or any value rendered as a string).

    Returns:
        A Spark SQL literal expression.
    """
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"cast({_sql_text(repr(value))} as double)"
    return _sql_text(str(value))


def _build_user_metadata_json_expr(user_metadata: dict[str, Any]) -> str:
    """Builds the SQL expression rendering rule-level user metadata as a JSON object.

    Keys and values are cast to string exactly like the *user_metadata* map in the row-level results.

    Args:
        user_metadata: Rule-level user metadata.

    Returns:
        A Spark SQL expression producing the JSON object.
    """
    entries = [
        f"cast({_sql_literal(key)} as string), cast({_sql_literal(value)} as string)"
        for key, value in user_metadata.items()
    ]
    return f"to_json(map({', '.join(entries)}))"


def _build_violation_rate_expr(violation_count: str, checked_count: str) -> str:
    """Builds the SQL expression computing the unrounded violation rate of a check.

    Args:
        violation_count: SQL aggregate counting the rows the check reported as an error or a warning.
        checked_count: SQL aggregate counting the rows the check was applied to.

    Returns:
        A Spark SQL expression producing the violation rate as a percentage (a double), or null when
        *checked_count* is 0.
    """
    # try_divide returns null instead of failing on a zero divisor when ANSI mode is on.
    return f"try_divide(cast({violation_count} as double) * 100, {checked_count})"


def _build_violation_rate_json_expr(violation_count: str, checked_count: str) -> str:
    """Builds the SQL expression rendering the violation rate of a check as a JSON value.

    Args:
        violation_count: SQL aggregate counting the rows the check reported as an error or a warning.
        checked_count: SQL aggregate counting the rows the check was applied to (*0* for skipped checks).

    Returns:
        A Spark SQL expression producing the violation rate rounded to 2 decimals as JSON text, or *null* when
        *checked_count* is 0.
    """
    if checked_count == _SKIPPED_CHECKED_COUNT:
        return _sql_text("null")
    rate = _build_violation_rate_expr(violation_count, checked_count)
    # concat returns null if any part is null, so the null rate is rendered as the JSON text null.
    return f"coalesce(cast(round({rate}, 2) as string), {_sql_text('null')})"


def _build_severity_json_expr(
    violation_count: str, checked_count: str, thresholds: dict[str, SeverityThreshold]
) -> str:
    """Builds the SQL expression grading the violation rate of a check against its severity thresholds.

    The unrounded violation rate is compared, so a threshold such as *"> 0"* is met by any violation even when
    the reported (rounded) rate is 0.

    Args:
        violation_count: SQL aggregate counting the rows the check reported as an error or a warning.
        checked_count: SQL aggregate counting the rows the check was applied to (*0* for skipped checks).
        thresholds: The rule's severity thresholds keyed by severity, in evaluation order (error first).

    Returns:
        A Spark SQL expression producing the JSON string *"error"*, *"warn"* or *"pass"*, or the JSON text *null*
        when the violation rate is null.
    """
    if checked_count == _SKIPPED_CHECKED_COUNT:
        return _sql_text("null")
    rate = _build_violation_rate_expr(violation_count, checked_count)
    branches = [f"when {rate} is null then {_sql_text('null')}"]
    branches += [
        f"when {threshold.to_sql_condition(rate)} then {_sql_text(json.dumps(severity))}"
        for severity, threshold in thresholds.items()
    ]
    return f"case {' '.join(branches)} else {_sql_text(json.dumps('pass'))} end"


def _build_checked_count_expr(check: DQRule, skipped_checks: set[str]) -> str:
    """Builds the SQL aggregate counting the rows a check is applied to.

    Args:
        check: Quality rule.
        skipped_checks: Fingerprints of checks whose evaluation was skipped.

    Returns:
        A Spark SQL aggregate expression, or *0* when the check is skipped or its filter is unsafe.
    """
    check_filter = check.effective_filter
    if check.rule_fingerprint in skipped_checks or (check_filter and not is_sql_query_safe(check_filter)):
        return _SKIPPED_CHECKED_COUNT
    if not check_filter:
        return "count(1)"
    return f"count(case when (\n{check_filter}\n) then 1 end)"
