import dataclasses
import logging
import os
import uuid
from concurrent import futures
from decimal import Decimal, Context
from difflib import SequenceMatcher
from fnmatch import fnmatch
from typing import Any

import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from databricks.sdk import WorkspaceClient

from databricks.labs.dqx.base import DQEngineBase
from databricks.labs.dqx.config import InputConfig, LLMModelConfig
from databricks.labs.dqx.errors import MissingParameterError, InvalidConfigError
from databricks.labs.dqx.io import read_input_data, STORAGE_PATH_PATTERN
from databricks.labs.dqx.profiler.common import TEXT_TYPES, is_geospatial, is_text
from databricks.labs.dqx.profiler.profile import DQProfile, DQProfileBuilder
from databricks.labs.dqx.profiler.profile_builder import PROFILE_BUILDER_REGISTRY, validate_profile_options
from databricks.labs.dqx.profiler.profile_options import (
    DEFAULT_PROFILE_OPTIONS,
    PROFILE_OPTION_FILTER,
    PROFILE_OPTION_LIMIT,
    PROFILE_OPTION_LLM_PRIMARY_KEY_DETECTION,
    PROFILE_OPTION_SAMPLE_BY_COLUMN,
    PROFILE_OPTION_SAMPLE_BY_VALUES_LIMIT,
    PROFILE_OPTION_SAMPLE_FRACTION,
    PROFILE_OPTION_SAMPLE_SEED,
    PROFILE_OPTION_TRIM_STRINGS,
)
from databricks.labs.dqx.profiler.profiler_column_metrics import (
    build_registered_metric_aggregations,
)
from databricks.labs.dqx.secrets import SecretResolver
from databricks.labs.dqx.profiler.semantic import (
    DQProfileContext,
    DQSemanticType,
    SemanticRegistry,
)
from databricks.labs.dqx.sql_utils import quote_table_name
from databricks.labs.dqx.telemetry import telemetry_logger
from databricks.labs.dqx.utils import list_tables, quote_column_name

try:
    from databricks.labs.dqx.llm.llm_pk_engine import DQLLMPrimaryKeyEngine

    LLM_ENABLED = True
except ImportError:
    LLM_ENABLED = False

logger = logging.getLogger(__name__)


class DQProfiler(DQEngineBase):
    """Data Quality Profiler class to profile input data."""

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        spark: SparkSession | None = None,
        llm_model_config: LLMModelConfig | None = None,
        *,
        semantic_registry: SemanticRegistry | None = None,
    ):
        super().__init__(workspace_client=workspace_client)
        self.spark = SparkSession.builder.getOrCreate() if spark is None else spark

        # Secret references are resolved only when an LLM engine will use them.
        self.llm_engine = (
            DQLLMPrimaryKeyEngine(
                model_config=(llm_model_config or LLMModelConfig()).with_resolved_secrets(
                    SecretResolver(workspace_client).resolve
                ),
                spark=self.spark,
            )
            if LLM_ENABLED
            else None
        )
        self._semantic_registry = semantic_registry

    @staticmethod
    def get_columns_or_fields(columns: list[T.StructField]) -> list[T.StructField]:
        """
        Extracts all fields from a list of StructField objects, including nested fields from StructType columns.

        Args:
            columns: A list of StructField objects to process.

        Returns:
            A list of StructField objects, including nested fields with prefixed names.
        """
        out_columns = []
        for column in columns:
            col_name = column.name
            if isinstance(column.dataType, T.StructType):
                out_columns.extend(DQProfiler._get_fields(col_name, column.dataType))
            else:
                out_columns.append(column)

        return out_columns

    # TODO: how to handle maps, arrays & structs?
    @telemetry_logger("profiler", "profile")
    def profile(
        self, df: DataFrame, columns: list[str] | None = None, options: dict[str, Any] | None = None
    ) -> tuple[dict[str, Any], list[DQProfile]]:
        """
        Profiles a DataFrame to generate summary statistics and data quality rules.

        Args:
            df: The DataFrame to profile.
            columns: An optional list of column names to include in the profile. If None, all columns are included.
            options: An optional dictionary of options for profiling.

        Returns:
            A tuple containing a dictionary of summary statistics and a list of data quality profiles.
        """

        return self._profile_dataframe(df, columns, options)

    def _profile_dataframe(
        self,
        df: DataFrame,
        columns: list[str] | None,
        options: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], list[DQProfile]]:
        """Shared private entry point for *.profile()* and *.profile_table()*."""
        columns = columns or df.columns
        df_columns = [f for f in df.schema.fields if f.name in columns]
        # Quote the names: a raw name is parsed as a nested field path, so a dot in it (e.g. "a.b" or "x.") breaks.
        df = df.select(*[F.col(quote_column_name(f.name)) for f in df_columns])

        options = options or {}
        options = {**DEFAULT_PROFILE_OPTIONS, **options}  # merge default options with user-provided options
        validate_profile_options(options)  # fail fast on misconfiguration before any profiling work
        df = self._sample(df, options)

        dq_rules: list[DQProfile] = []
        total_count = df.count()
        summary_stats = self._get_df_summary_as_dict(df)
        if total_count == 0:
            return summary_stats, dq_rules

        self._profile(df, df_columns, dq_rules, options, summary_stats, total_count)

        return summary_stats, dq_rules

    @telemetry_logger("profiler", "profile_table")
    def profile_table(
        self,
        input_config: InputConfig,
        columns: list[str] | None = None,
        options: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], list[DQProfile]]:
        """
        Profiles a table to generate summary statistics and data quality rules.

        Args:
            input_config: Input configuration containing the table location.
            columns: An optional list of column names to include in the profile. If None, all columns are included.
            options: An optional dictionary of options for profiling.

        Returns:
            A tuple containing a dictionary of summary statistics and a list of data quality profiles.
        """
        if not input_config or not input_config.location:
            raise MissingParameterError("Input config with location is required")

        logger.info(f"Profiling {input_config.location} with options: {options}")
        df = read_input_data(spark=self.spark, input_config=input_config)
        # Route through *self.profile* (not *_profile_dataframe*) so the nested
        # *profile* telemetry event fires alongside *profile_table*. Downstream
        # dashboards key on the *profile* event for per-DataFrame counts.
        return self.profile(df=df, columns=columns, options=options)

    @telemetry_logger("profiler", "profile_tables_for_patterns")
    def profile_tables_for_patterns(
        self,
        patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        exclude_matched: bool = False,
        columns: dict[str, list[str]] | None = None,
        options: list[dict[str, Any]] | None = None,
        max_parallelism: int | None = os.cpu_count(),
    ) -> dict[str, tuple[dict[str, Any], list[DQProfile]]]:
        """
        Profiles Delta tables in Unity Catalog to generate summary statistics and data quality rules.

        Args:
            patterns: List of table names or filesystem-style wildcards (e.g. 'schema.*') to include.
                If None, all tables are included. By default, tables matching the pattern are included.
            exclude_patterns: List of table names or filesystem-style wildcards (e.g. 'schema.*') to exclude.
                If None, no tables are excluded.
            exclude_matched: Specifies whether to include tables matched by the pattern. If True, matched tables
                are excluded. If False, matched tables are included.
            columns: A dictionary with column names to include in the profile. Keys should be fully-qualified table
                names (e.g. *catalog.schema.table*) and values should be lists of column names to include in profiling.
            options: A dictionary with options for profiling each table. Keys should be fully-qualified table names
                (e.g. *catalog.schema.table*) and values should be options for profiling.
            max_parallelism: An optional concurrency limit for profiling concurrently

        Returns:
            A dictionary mapping table names to tuples containing summary statistics and data quality profiles.
        """
        tables = list_tables(
            workspace_client=self.ws,
            patterns=patterns,
            exclude_matched=exclude_matched,
            exclude_patterns=exclude_patterns,
        )

        return self._profile_tables(
            tables=tables,
            columns=columns,
            options=options,
            max_parallelism=max_parallelism,
        )

    @telemetry_logger("profiler", "detect_primary_keys_with_llm")
    def detect_primary_keys_with_llm(self, input_config: InputConfig) -> dict[str, Any]:
        """
        Detects primary keys using LLM-based analysis.

        This method analyzes table schema and metadata to identify primary key columns.

        Args:
            input_config: Input configuration containing the table location.

        Returns:
            A dictionary containing the primary key detection result with the following keys:
            - table: The table name
            - success: Whether detection was successful
            - primary_key_columns: List of detected primary key columns (if successful)
            - confidence: Confidence level (high/medium/low)
            - reasoning: LLM reasoning for the selection
            - has_duplicates: Whether duplicates were found (if validation performed)
            - duplicate_count: Number of duplicate combinations (if validation performed)
            - error: Error message (if failed)
        """
        if self.llm_engine is None:
            raise MissingParameterError(
                "LLM engine not available. Make sure LLM dependencies are installed: "
                "pip install 'databricks-labs-dqx[llm]'"
            )

        if not input_config.location:
            raise InvalidConfigError("Input location not configured")

        def _detect_with_temp_view(df: DataFrame, view_name: str) -> dict[str, Any]:
            try:
                df.createOrReplaceTempView(view_name)
                assert self.llm_engine is not None  # for mypy
                return self.llm_engine.detect_primary_keys_with_llm(view_name)
            finally:
                try:
                    self.spark.sql(f"DROP VIEW IF EXISTS {quote_table_name(view_name)}")
                except AnalysisException:
                    pass

        if STORAGE_PATH_PATTERN.match(input_config.location):
            input_df = read_input_data(self.spark, input_config)
            temp_view_name = f"temp_from_dataframe_{id(input_df)}_{uuid.uuid4().hex}"
            return _detect_with_temp_view(input_df, temp_view_name)

        return self.llm_engine.detect_primary_keys_with_llm(input_config.location)

    def _profile_tables(
        self,
        tables: list[str] | None = None,
        columns: dict[str, list[str]] | None = None,
        options: list[dict[str, Any]] | None = None,
        max_parallelism: int | None = os.cpu_count(),
    ) -> dict[str, tuple[dict[str, Any], list[DQProfile]]]:
        """
        Profiles a list of tables to generate summary statistics and data quality rules.

        Args:
            tables: A list of fully-qualified table names (*catalog.schema.table*) to be profiled
            columns: A dictionary with column names to include in the profile. Keys should be fully-qualified table
                names (e.g. *catalog.schema.table*) and values should be lists of column names to include in profiling.
            options: A dictionary with options for profiling each table. Keys should be fully-qualified table names
                (e.g. *catalog.schema.table*) and values should be options for profiling.
            max_parallelism: An optional concurrency limit for profiling concurrently

        Returns:
            A dictionary mapping table names to tuples containing summary statistics and data quality profiles.
        """
        tables = tables or []
        columns = columns or {}
        options = options or []
        args = []

        for table in tables:
            args.append(
                {
                    "input_config": InputConfig(location=table),
                    "columns": columns.get(table, None),
                    "options": DQProfiler._build_options_from_list(table, options),
                }
            )

        logger.info(f"Profiling tables with {max_parallelism} workers")
        with futures.ThreadPoolExecutor(max_workers=max_parallelism) as executor:
            results = executor.map(lambda arg: self.profile_table(**arg), args)
            return dict(zip(tables, results))

    @staticmethod
    def _build_options_from_list(table: str, options: list[dict[str, Any]]) -> dict[str, Any]:
        """
        Builds the options dictionary from a list of matched options. Options with the highest similarity are
        prioritized in the result.

        Args:
            table: Table name
            options: List of options dictionaries with the following fields:
                * *table* - Table name or wildcard pattern (e.g. *catalog.schema.*) for applying options
                * *options* - Dictionary of profiler options

        Returns:
            Dictionary of profiler options matching the provided table name
        """
        matched_options = DQProfiler._match_options_list(table, options)
        sorted_options = DQProfiler._sort_options_list(table, matched_options)
        built_options = DEFAULT_PROFILE_OPTIONS.copy()
        for opt in sorted_options:
            if opt and isinstance(opt, dict):
                built_options |= opt.get("options") or {}
        return built_options

    @staticmethod
    def _match_options_list(table: str, options: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Returns a subset of options whose 'table' pattern matches the provided table name.

        Args:
            table: Table name
            options: List of options dictionaries with the following fields:
                * *table* - Table name or wildcard pattern (e.g. *catalog.schema.*) for applying options
                * *options* - Dictionary of profiler options

        Returns:
            List of options dictionaries matching the provided table name
        """
        return [opts for opts in options if fnmatch(table, opts.get("table", ""))]

    @staticmethod
    def _sort_options_list(table: str, options: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """
        Sorts the options list by sequence similarity with the provided table name.

        Args:
            table: Table name
            options: List of options dictionaries with the following fields:
                * *table* - Table name or wildcard pattern (e.g. *catalog.schema.*) for applying options
                * *options* - Dictionary of profiler options

        Returns:
            List of options dictionaries sorted by similarity to the provided table name
        """
        return sorted(
            [opts | {"score": SequenceMatcher(None, table, opts.get("table", "")).quick_ratio()} for opts in options],
            key=lambda d: d.get("score", 0),
        )

    @staticmethod
    def _sample(df: DataFrame, opts: dict[str, Any]) -> DataFrame:
        sample_fraction = opts.get(PROFILE_OPTION_SAMPLE_FRACTION, None)
        sample_seed = opts.get(PROFILE_OPTION_SAMPLE_SEED, None)
        sample_by_column = opts.get(PROFILE_OPTION_SAMPLE_BY_COLUMN, None)
        sample_by_values_limit = opts.get(PROFILE_OPTION_SAMPLE_BY_VALUES_LIMIT, None)
        limit = opts.get(PROFILE_OPTION_LIMIT, None)
        filter_dataset = opts.get(PROFILE_OPTION_FILTER, None)

        if filter_dataset:
            df = df.filter(filter_dataset)

        if isinstance(sample_fraction, dict) and not sample_by_column:
            raise InvalidConfigError("sample_fraction must be of type float when sample_by_column is not set.")

        if sample_by_column:
            df = DQProfiler._stratified_sample(
                df, sample_by_column, sample_fraction, sample_seed, sample_by_values_limit
            )
        elif sample_fraction is not None:
            df = df.sample(withReplacement=False, fraction=sample_fraction, seed=sample_seed)
        if limit:
            df = df.limit(limit)

        return df

    @staticmethod
    def _stratified_sample(
        df: DataFrame,
        sample_by_column: str,
        sample_fraction: float | dict[Any, float] | None,
        sample_seed: int | None,
        sample_by_values_limit: int | None = None,
    ) -> DataFrame:
        """
        Draw a stratified sample across the unique values of the specified *sample_by_column*.
        Uses the *sample_fraction* to control the sampling rate:

        * When *sample_fraction* is a dict, each value controls the sampling fraction for the slice key.
          Strata not present in the dict are assigned a fraction of 0 and excluded from the sample.
        * When *sample_fraction* is a float, the profiler samples uniformly across all slice values

        When a uniform *sample_fraction* is used, the distinct values are collected. To bound this
        collection on high-cardinality columns, at most *sample_by_values_limit* distinct values are
        collected; rows whose *sample_by_column* value falls outside the limit are excluded from the sample.

        Args:
            df: Input DataFrame to sample.
            sample_by_column: Name of the column to slice by.
            sample_fraction: Per-slice dictionary of slice value and fraction or a uniform float applied
                to every distinct value of *sample_by_column*.
            sample_seed: Optional seed for reproducible sampling.
            sample_by_values_limit: Maximum number of distinct *sample_by_column* values to collect when
                *sample_fraction* is a uniform float. Ignored when *sample_fraction* is a dict.

        Returns:
            A stratified sample of the input DataFrame.

        Raises:
            InvalidConfigError: If *sample_by_column* is not a column of the DataFrame, or if
                *sample_fraction* is missing.
        """
        if sample_by_column not in df.columns:
            raise InvalidConfigError(f"sample_by_column '{sample_by_column}' is not a column of the input DataFrame.")
        sample_by_col = F.col(quote_column_name(sample_by_column))

        if isinstance(sample_fraction, dict):
            sample_fractions = sample_fraction
        else:
            if sample_fraction is None:
                raise InvalidConfigError("sample_fraction must be provided when sample_by_column is set.")
            # Order before limiting so that *which* strata are kept is deterministic; otherwise
            # ``distinct().limit()`` returns an arbitrary subset and the sample would not be
            # reproducible across runs even when ``sample_seed`` is set.
            distinct_values = df.select(sample_by_col).distinct().orderBy(sample_by_col)
            if sample_by_values_limit is not None:
                distinct_values = distinct_values.limit(sample_by_values_limit)
            slice_values = [row[0] for row in distinct_values.toLocalIterator()]
            sample_fractions = {slice_value: sample_fraction for slice_value in slice_values}

        logger.info(f"Stratified sampling on column '{sample_by_column}'")
        return df.sampleBy(sample_by_col, fractions=sample_fractions, seed=sample_seed)

    def _profile(
        self,
        df: DataFrame,
        df_cols: list[T.StructField],
        dq_rules: list[DQProfile],
        opts: dict[str, Any],
        summary_stats: dict[str, Any],
        total_count: int,
    ) -> None:
        """
        Builds a list of DQProfiles by iterating through DQProfileBuilder builders.

        This method mutates *summary_stats* in place: it writes per-column metrics
        (e.g. count, count_null, count_non_null, empty_count, and min/max when a
        min_max profile is produced) into summary_stats[field_name].

        Args:
            df: Input DataFrame to profile.
            df_cols: List of columns to profile.
            dq_rules: List to store the generated data quality rules.
            opts: Dictionary of options for profiling.
            summary_stats: Summary statistics dictionary to update with profiler results.
            total_count: Total number of rows in the input DataFrame.
        """
        for field in self.get_columns_or_fields(df_cols):
            column_df, column_label = DQProfiler._prepare_column_df(df, field, opts)
            field_summary_stats = summary_stats.get(field.name, {})
            metrics = DQProfiler._build_column_metrics(column_df, column_label, field, field_summary_stats, total_count)
            summary_stats[field.name] = metrics

            self._build_profiles_for_column(column_df, field, metrics, opts, dq_rules)

        self._add_llm_primary_key_for_dataframe(df, dq_rules, summary_stats, opts)

    @staticmethod
    def _prepare_column_df(df: DataFrame, field: T.StructField, opts: dict[str, Any]) -> tuple[DataFrame, str]:
        trim_strings = opts.get(PROFILE_OPTION_TRIM_STRINGS, True)
        field_name = field.name
        field_type = field.dataType

        # A top-level name is quoted so dots in it are not read as a field path; a nested field from
        # get_columns_or_fields is already a dotted path ("struct.field") and is selected as one. If a table has
        # both a top-level column literally named "s.f" and a struct "s" with field "f", the top-level column wins.
        column_ref = quote_column_name(field_name) if field_name in df.columns else field_name
        column_df = df.select(F.col(column_ref))
        column_label = column_df.columns[0]
        # Classic PySpark expands dropna() to the raw column names and parses literal dots as paths.
        column_df = column_df.dropna(subset=[quote_column_name(column_label)])
        if is_text(field_type) and trim_strings:
            column_df = column_df.select(F.trim(F.col(quote_column_name(column_label))).alias(column_label))
        return column_df, column_label

    @staticmethod
    def _build_column_metrics(
        column_df: DataFrame,
        column_label: str,
        field: T.StructField,
        field_summary_stats: dict[str, Any],
        total_count: int,
    ) -> dict[str, Any]:
        # count_non_null / count_null / count are always-on internals aggregated (or derived) here,
        # not through PROFILE_COLUMN_METRIC_REGISTRY. build_registered_metric_aggregations skips
        # reserved keys as defence-in-depth so a colliding entry injected directly into the registry
        # can never shadow the inline alias via Row.asDict().
        count_non_null_alias = "count_non_null"
        field_metric_aggregations = [F.count(F.col(quote_column_name(column_label))).alias(count_non_null_alias)]
        field_metric_aggregations.extend(build_registered_metric_aggregations(field, column_label))

        field_aggregation_stats: dict[str, Any] = {}
        field_aggregation_row = column_df.agg(*field_metric_aggregations).first()
        if field_aggregation_row:
            # Drop keys whose aggregation evaluated to SQL NULL so downstream consumers
            # (profile builders, count_null derivation) can rely on int/comparable values.
            field_aggregation_stats = {
                metric_name: metric_value
                for metric_name, metric_value in field_aggregation_row.asDict().items()
                if metric_value is not None
            }

        # Merge order guarantees reserved keys are authoritative: summary_stats first, then
        # registry aggregations, then the always-on internals (count_non_null / count / count_null)
        # last, so nothing upstream can shadow them.
        count_non_null = field_aggregation_stats.get(count_non_null_alias, 0)
        metrics: dict[str, Any] = {**field_summary_stats, **field_aggregation_stats}
        metrics["count_non_null"] = count_non_null
        metrics["count"] = total_count
        metrics["count_null"] = total_count - count_non_null
        return metrics

    def _build_profiles_for_column(
        self,
        column_df: DataFrame,
        field: T.StructField,
        metrics: dict[str, Any],
        opts: dict[str, Any],
        dq_rules: list[DQProfile],
    ) -> None:
        """Run registered profile builders for a column and append profiles.

        Builders are invoked in PROFILE_BUILDER_REGISTRY insertion order (null_or_empty →
        is_in → min_max → has_no_outliers). Preserving that order matters: the min_max builder
        reads summary-stats metrics written by earlier passes, so it must run after them. Any
        builder that depends on min_max's resolved min/max (written back into *metrics* below)
        must be registered after min_max.

        After a min_max profile is produced, its resolved min/max values are written back into
        *metrics* so that downstream consumers (e.g. LLM primary-key detection) can read them
        without triggering a second Spark action.

        A builder may return a single profile or a list of profiles (e.g. the geospatial builder
        derives several rules from one column); both are appended, and an empty result is skipped.
        """
        semantic_type = self._detect_semantic_type(column_df, field.name, field.dataType, metrics, opts)

        builder_ctx = DQProfileContext(
            df=column_df,
            column_name=field.name,
            column_type=field.dataType,
            metrics=metrics,
            options=opts,
            semantic_type=semantic_type,
        )

        for profile_type in PROFILE_BUILDER_REGISTRY.values():
            result = self._build_profiles(profile_type, column_df, builder_ctx, field, metrics, opts)
            if not result:
                continue
            result = [result] if isinstance(result, DQProfile) else result
            for profile in result:
                if semantic_type is not None and profile.semantic_type is None:
                    profile = dataclasses.replace(profile, semantic_type=semantic_type.name)
                # A selected struct field has a leaf label. A dotted name retained in full is a literal column.
                if "." in field.name and profile.column == field.name and field.name in column_df.columns:
                    profile = dataclasses.replace(profile, column=quote_column_name(field.name))
                dq_rules.append(profile)
                metrics.update(self._min_max_metrics(profile))
                # Refresh the frozen context so contextual builders registered after *min_max*
                # observe the resolved min/max values just written back. Pydantic materializes
                # *ctx.metrics* as a fresh dict at construction, so contextual builders will not
                # see mutations to the outer *metrics* dict without an explicit refresh.
                builder_ctx = builder_ctx.with_metrics(metrics)

    @staticmethod
    def _build_profiles(
        profile_type: DQProfileBuilder,
        column_df: DataFrame,
        builder_ctx: DQProfileContext,
        field: T.StructField,
        metrics: dict[str, Any],
        opts: dict[str, Any],
    ) -> list[DQProfile]:
        raw: DQProfile | list[DQProfile] | None = None
        if profile_type.contextual_builder is not None:
            raw = profile_type.contextual_builder(builder_ctx)
        elif profile_type.builder is not None:
            raw = profile_type.builder(column_df, field.name, field.dataType, metrics, opts)
        if raw is None:
            return []
        if isinstance(raw, DQProfile):
            return [raw]
        return raw

    def _detect_semantic_type(
        self,
        column_df: DataFrame,
        field_name: str,
        field_type: T.DataType,
        metrics: dict[str, Any],
        opts: dict[str, Any],
    ) -> DQSemanticType | None:
        if self._semantic_registry is None:
            return None
        detector_ctx = DQProfileContext(
            df=column_df,
            column_name=field_name,
            column_type=field_type,
            metrics=metrics,
            options=opts,
            semantic_type=None,
        )
        for detector in self._semantic_registry.detectors:
            match = detector.detect(detector_ctx)
            if match is not None:
                return match
        return None

    @staticmethod
    def _min_max_metrics(profile: DQProfile) -> dict[str, Any]:
        """
        Returns the resolved min/max values from a min_max profile as a metrics update.

        Downstream consumers (e.g. LLM primary-key detection, summary_stats consumers) read these
        final values without re-running Spark aggregates. Returns an empty dict for other profiles
        or when the bounds are absent.

        Args:
            profile: The profile produced by a builder.

        Returns:
            A dictionary with *min* and/or *max* keys, or an empty dictionary when nothing applies.
        """
        if profile.name != "min_max" or not profile.parameters:
            return {}
        updates: dict[str, Any] = {}
        min_value = profile.parameters.get("min")
        if min_value is not None:
            updates["min"] = min_value
        max_value = profile.parameters.get("max")
        if max_value is not None:
            updates["max"] = max_value
        return updates

    def _add_llm_primary_key_for_dataframe(
        self, df: DataFrame, dq_rules: list[DQProfile], summary_stats: dict[str, Any], opts: dict[str, Any]
    ) -> None:
        """
        Adds LLM-based primary key detection results for DataFrames to summary statistics if enabled.

        Args:
            df: The DataFrame to analyze
            dq_rules: A list to store the generated data quality rules.
            summary_stats: Summary statistics dictionary to update with PK detection results
            opts: A dictionary of options for profiling.
        """
        if not LLM_ENABLED or not opts.get(PROFILE_OPTION_LLM_PRIMARY_KEY_DETECTION, False):
            return

        logger.info("🤖 Starting LLM-based primary key detection for DataFrame")

        temp_view_name = f"temp_from_dataframe_{id(df)}_{uuid.uuid4().hex}"
        pk_result: dict[str, Any] = {}

        try:
            df.createOrReplaceTempView(temp_view_name)
            pk_result = self.detect_primary_keys_with_llm(input_config=InputConfig(location=temp_view_name))
        finally:
            try:  # Clean up the temporary view using SQL (Unity Catalog compatible)
                self.spark.sql(f"DROP VIEW IF EXISTS {quote_table_name(temp_view_name)}")
            except AnalysisException:
                pass  # Ignore cleanup errors

        if pk_result and pk_result.get("success", False) and not pk_result.get("has_duplicates", False):
            pk_columns = pk_result.get("primary_key_columns", [])
            if pk_columns and pk_columns != ["none"]:
                # Validate that detected columns actually exist in the DataFrame
                valid_columns = [col for col in pk_columns if col in df.columns]
                if valid_columns:
                    reasoning = pk_result.get("reasoning", "")
                    confidence = pk_result.get("confidence", "unknown")
                    dq_rules.append(
                        DQProfile(
                            name="is_unique",
                            column=",".join(valid_columns),
                            parameters={"nulls_distinct": False, "reasoning": reasoning, "confidence": confidence},
                            filter=opts.get(PROFILE_OPTION_FILTER, None),
                            description=f"LLM-detected primary key columns: {', '.join(valid_columns)}",
                        )
                    )
                    # Add to summary stats (but don't automatically generate rules)
                    summary_stats["llm_primary_key_detection"] = {
                        "detected_columns": valid_columns,
                        "confidence": confidence,
                        "reasoning": reasoning,
                        "method": "llm",
                    }
                    logger.info(f"✅ LLM-based primary key detected for DataFrame: {valid_columns}")

    def _get_df_summary_as_dict(self, df: DataFrame) -> dict[str, Any]:
        """
        Generate summary for DataFrame and return it as a dictionary with column name as a key, and dict of metric/value.

        Args:
            df: The DataFrame to profile.

        Returns:
            A dictionary with metrics per column.
        """
        sm_dict: dict[str, dict] = {}
        summary_fields = [f.name for f in df.schema.fields if not is_geospatial(f.dataType)]
        if not summary_fields:
            return sm_dict
        # summary() parses the column names itself, so a name containing a dot breaks it even when quoted here.
        # Summarize positional aliases instead and map the statistics back to the real column names.
        aliases = {f"__dqx_summary_col_{index}": name for index, name in enumerate(summary_fields)}
        summary_df = df.select(*[F.col(quote_column_name(name)).alias(alias) for alias, name in aliases.items()])
        field_types = {f.name: f.dataType for f in summary_df.schema.fields}
        for row in summary_df.summary().collect():
            row_dict = row.asDict()
            metric = row_dict["summary"]
            self._process_row(row_dict, metric, sm_dict, field_types)
        return {aliases[alias]: stats for alias, stats in sm_dict.items()}

    def _process_row(self, row_dict: dict, metric: str, sm_dict: dict, field_types: dict):
        """
        Processes a row from the DataFrame summary and updates the summary dictionary.

        Args:
            row_dict: A dictionary representing a row from the DataFrame summary.
            metric: The metric name (e.g., "mean", "stddev") for the current row.
            sm_dict: The summary dictionary to update with the processed metrics.
            field_types: A dictionary mapping column names to their data types.
        """
        for metric_name, metric_value in row_dict.items():
            if metric_name == "summary":
                continue
            if metric_name not in sm_dict:
                sm_dict[metric_name] = {}
            self._process_metric(metric_name, metric_value, metric, sm_dict, field_types)

    def _process_metric(self, metric_name: str, metric_value: Any, metric: str, sm_dict: dict, field_types: dict):
        """
        Processes a metric value and updates the summary dictionary with the casted value.

        Args:
            metric_name: The name of the metric (e.g., column name).
            metric_value: The value of the metric to process.
            metric: The type of metric (e.g., "stddev", "mean").
            sm_dict: The summary dictionary to update with the processed metric.
            field_types: A dictionary mapping column names to their data types.
        """
        typ = field_types[metric_name]
        if metric_value is not None:
            if isinstance(typ, TEXT_TYPES) and metric in {"min", "max"}:
                sm_dict[metric_name][metric] = None
            elif metric in {"stddev", "mean"}:
                sm_dict[metric_name][metric] = float(metric_value)
            else:
                sm_dict[metric_name][metric] = self._do_cast(metric_value, typ)
        else:
            sm_dict[metric_name][metric] = None

    @staticmethod
    def _get_fields(col_name: str, schema: T.StructType) -> list[T.StructField]:
        """
        Recursively extracts all fields from a nested StructType schema and prefixes them with the given column name.

        Args:
            col_name: The prefix to add to each field name.
            schema: The StructType schema to extract fields from.

        Returns:
            A list of StructField objects with prefixed names.
        """
        fields = []
        for f in schema.fields:
            if isinstance(f.dataType, T.StructType):
                fields.extend(DQProfiler._get_fields(f.name, f.dataType))
            else:
                fields.append(f)

        return [T.StructField(f"{col_name}.{f.name}", f.dataType, f.nullable) for f in fields]

    @staticmethod
    def _do_cast(value: str | None, typ: T.DataType) -> Any | None:
        """
        Casts a string value from Spark's DataFrame.summary() output to a typed Python value.

        Args:
            value: The string value to cast. Can be None or empty.
            typ: The PySpark data type to cast the value to.

        Returns:
            The casted value, or None if the input is None/empty or the type is unsupported.
            Unsupported types (e.g. DateType, TimestampType, BooleanType) return None so that
            profile builders fall back to Spark aggregate actions for min/max computation.
        """
        if not value:
            return None
        if isinstance(typ, T.IntegralType):
            return int(value)
        if isinstance(typ, (T.DoubleType, T.FloatType)):
            return float(value)
        if isinstance(typ, T.DecimalType):
            context = Context(prec=typ.precision)
            return Decimal(value, context)
        if isinstance(typ, (T.StringType, T.CharType, T.VarcharType)):
            return value

        # For unsupported types (e.g. DateType, TimestampType, BooleanType), return None.
        # Profile builders handle missing min/max by falling back to Spark aggregate actions.
        return None
