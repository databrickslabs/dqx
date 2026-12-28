"""Incremental (Change Data Feed) scanning.

A full scan stores each row's check results in *dq_row_results*, keyed by the table's row key. An
incremental scan reads only the rows changed in a version range, checks the final post-change version of
each changed row once, subtracts the stored result of every changed row, and adds the new one. Preimages are
never re-checked, so a time check keeps the reference time it was evaluated with.

Dataset checks with a DQX state (*databricks.labs.dqx.incremental*) are tracked too: their state is
kept in *dq_dataset_check_state*, updated from every signed change in the range, and each row's result for
them is part of its stored result. Other dataset checks are re-run on the whole table at the scan's version.

Sketch states (quantiles and distinct counts, on runtimes with the sketch functions) give approximate
verdicts with the probability that each is wrong. A check whose probability exceeds the scan's uncertainty
threshold for any group is uncertain: it is re-run on the whole table and its state rebuilt.

The fold and change-resolution functions are pure; the Spark helpers below them build the per-row state
and its totals from DataFrames.
"""

import datetime as dt
import inspect
import json
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from databricks.labs.dqx.rule import DQRowRule, DQRule
from databricks.labs.dqx.utils import quote_column_name

if TYPE_CHECKING:
    from databricks.labs.dqx.incremental.state import DatasetCheckState

POST_CHANGE_TYPES = ("insert", "update_postimage")
INCREMENTAL_PACKAGE = "databricks.labs.dqx.incremental"
CDF_COLUMNS = ("_change_type", "_commit_version", "_commit_timestamp")
ROW_KEY_COLUMN = "_dqx_row_key"
STATE_TABLE = "dq_row_results"
DATASET_STATE_TABLE = "dq_dataset_check_state"
STATE_MARKER_KEY = "__dqx_state__"
CONCURRENCY_CONFLICT_PATTERN = re.compile(r"DELTA_CONCURRENT_|Concurrent\w*Exception")
UNCERTAINTY_THRESHOLD_PERCENT_DEFAULT = 1.0

TIME_CHECK_REFERENCE_ARGS = {
    "is_older_than_n_days": "curr_date",
    "is_not_in_future": "curr_timestamp",
    "is_not_in_near_future": "curr_timestamp",
    "is_data_fresh": "base_timestamp",
}

CDF_FALLBACK_ERRORS = {
    "DELTA_MISSING_CHANGE_DATA": "cdf_unavailable",
    "DELTA_MISSING_ROW_TRACKING_FOR_CDC": "cdf_unavailable",
    "DELTA_CDC_START_VERSION_AFTER_LATEST": "cdf_out_of_range",
    "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE": "cdf_schema_change",
    "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA": "cdf_schema_change",
    "DELTA_CHANGE_DATA_FILE_NOT_FOUND": "cdf_files_removed",
}


class ScanFallback(Exception):
    """An incremental scan can't produce exact totals and must be redone as a full scan."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class RowResult:
    """Row-check result of one row.

    Attributes:
        errors: Names of the error-level checks the row failed.
        warnings: Names of the warning-level checks the row failed.
        evaluated: Names of the filtered checks whose filter selected the row.
    """

    errors: frozenset[str] = frozenset()
    warnings: frozenset[str] = frozenset()
    evaluated: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Change:
    """One Change Data Feed entry for a row key."""

    row_key: str
    change_type: str
    commit_version: int


@dataclass(frozen=True)
class CheckTotals:
    """Row-check totals of a set of rows (row counts, per-check counts, evaluated rows of filtered checks)."""

    input_row_count: int = 0
    error_row_count: int = 0
    warning_row_count: int = 0
    valid_row_count: int = 0
    error_counts: Mapping[str, int] = field(default_factory=dict)
    warning_counts: Mapping[str, int] = field(default_factory=dict)
    evaluated_counts: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class DatasetIssues:
    """Rows flagged by dataset-level checks on the full table, and how many of them row checks also flagged."""

    error_rows: int = 0
    warning_rows: int = 0
    issue_rows: int = 0
    error_overlap: int = 0
    warning_overlap: int = 0
    issue_overlap: int = 0


def _add_counts(*parts: tuple[int, Mapping[str, int]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for sign, counts in parts:
        for name, count in counts.items():
            out[name] = out.get(name, 0) + sign * count
    return {name: count for name, count in out.items() if count}


def totals_of(results: Iterable[RowResult]) -> CheckTotals:
    """Total the row-check results of *results*."""
    rows = list(results)
    errors: dict[str, int] = {}
    warnings: dict[str, int] = {}
    evaluated: dict[str, int] = {}
    for row in rows:
        for target, names in ((errors, row.errors), (warnings, row.warnings), (evaluated, row.evaluated)):
            for name in names:
                target[name] = target.get(name, 0) + 1
    return CheckTotals(
        input_row_count=len(rows),
        error_row_count=sum(1 for r in rows if r.errors),
        warning_row_count=sum(1 for r in rows if r.warnings),
        valid_row_count=sum(1 for r in rows if not r.errors and not r.warnings),
        error_counts=errors,
        warning_counts=warnings,
        evaluated_counts=evaluated,
    )


def fold(base: CheckTotals, added: CheckTotals, removed: CheckTotals) -> CheckTotals:
    """Return *base* plus *added* minus *removed*, field by field and check by check."""
    return CheckTotals(
        input_row_count=base.input_row_count + added.input_row_count - removed.input_row_count,
        error_row_count=base.error_row_count + added.error_row_count - removed.error_row_count,
        warning_row_count=base.warning_row_count + added.warning_row_count - removed.warning_row_count,
        valid_row_count=base.valid_row_count + added.valid_row_count - removed.valid_row_count,
        error_counts=_add_counts((1, base.error_counts), (1, added.error_counts), (-1, removed.error_counts)),
        warning_counts=_add_counts((1, base.warning_counts), (1, added.warning_counts), (-1, removed.warning_counts)),
        evaluated_counts=_add_counts(
            (1, base.evaluated_counts), (1, added.evaluated_counts), (-1, removed.evaluated_counts)
        ),
    )


def change_rank(change_type: str) -> int:
    """Order of a change within one commit: preimages and deletes come before postimages and inserts."""
    return 1 if change_type in POST_CHANGE_TYPES else 0


def final_changes(changes: Iterable[Change]) -> dict[str, Change]:
    """Return the last change of each row key in the range."""
    out: dict[str, Change] = {}
    for change in changes:
        current = out.get(change.row_key)
        order = (change.commit_version, change_rank(change.change_type))
        if current is None or order >= (current.commit_version, change_rank(current.change_type)):
            out[change.row_key] = change
    return out


def fold_changes(
    base: CheckTotals,
    stored: Mapping[str, RowResult],
    changes: Iterable[Change],
    checked: Mapping[str, RowResult],
) -> tuple[CheckTotals, dict[str, RowResult | None]]:
    """Fold a range of changes into *base*.

    Args:
        base: Row-check totals of the table at the start of the range.
        stored: Stored result of every row key known at the start of the range.
        changes: Change Data Feed entries in the range.
        checked: Result of checking the final post-change version of each key that still exists.

    Returns:
        The folded totals, and the new state of each changed key (None when the key was deleted).
    """
    final = final_changes(changes)
    removed = [stored[key] for key in final if key in stored]
    kept = {key: checked[key] for key, change in final.items() if change.change_type in POST_CHANGE_TYPES}
    folded = fold(base, totals_of(kept.values()), totals_of(removed))
    return folded, {key: kept.get(key) for key in final}


def with_dataset_issues(totals: CheckTotals, issues: DatasetIssues) -> tuple[int, int, int]:
    """Return the table's error, warning and valid row counts once dataset-check results are added."""
    row_issue_rows = totals.input_row_count - totals.valid_row_count
    error_rows = totals.error_row_count + issues.error_rows - issues.error_overlap
    warning_rows = totals.warning_row_count + issues.warning_rows - issues.warning_overlap
    issue_rows = row_issue_rows + issues.issue_rows - issues.issue_overlap
    return error_rows, warning_rows, totals.input_row_count - issue_rows


def observed_metrics(
    totals: CheckTotals,
    row_entries: list[dict[str, object]],
    dataset_entries: list[dict[str, object]],
    issues: DatasetIssues,
    filtered_checks: list[str],
    evaluated_row_checks: list[str] | None = None,
) -> dict[str, str]:
    """Build the table-level metrics of an incremental scan under the observer's metric names.

    Args:
        totals: Folded totals of the checks kept in the per-row state.
        row_entries: *check_metrics* entries of the checks kept in the per-row state, used as templates.
        dataset_entries: The *check_metrics* entries of the dataset checks run on the full table.
        issues: Rows the dataset checks run on the full table flagged.
        filtered_checks: Names of the filtered checks kept in the per-row state; their *checked_count* is the
            folded number of rows their filter selected.
        evaluated_row_checks: Names reported in *check_evaluated_rows* (the filtered row checks); defaults to
            *filtered_checks*.

    Returns:
        Metric name to value, matching what a full scan writes.
    """
    error_rows, warning_rows, valid_rows = with_dataset_issues(totals, issues)
    filtered = set(filtered_checks)

    def checked_count(name: str) -> int:
        return totals.evaluated_counts.get(name, 0) if name in filtered else totals.input_row_count

    entries = [
        {
            **entry,
            "error_count": totals.error_counts.get(str(entry.get("check_name")), 0),
            "warning_count": totals.warning_counts.get(str(entry.get("check_name")), 0),
            "checked_count": checked_count(str(entry.get("check_name"))),
        }
        for entry in row_entries
    ]
    metrics = {
        "input_row_count": str(totals.input_row_count),
        "error_row_count": str(error_rows),
        "warning_row_count": str(warning_rows),
        "valid_row_count": str(valid_rows),
        "check_metrics": json.dumps([*entries, *dataset_entries], separators=(",", ":")),
    }
    reported = filtered_checks if evaluated_row_checks is None else evaluated_row_checks
    if reported:
        metrics["check_evaluated_rows"] = json.dumps(
            [{"check_name": n, "evaluated_count": totals.evaluated_counts.get(n, 0)} for n in reported],
            separators=(",", ":"),
        )
    return metrics


def batch_metrics(observed: Mapping[str, object]) -> dict[str, object]:
    """Prefix the batch's observed metrics with *batch_* so they never overwrite the table totals."""
    return {f"batch_{name}": value for name, value in observed.items() if value is not None}


def totals_to_json(totals: CheckTotals, row_key: list[str], tracked: Iterable[str]) -> str:
    """Serialize *totals* for *dq_validation_runs.scan_state_json*, with the row key and tracked dataset checks.

    Args:
        totals: Row-check totals of the state.
        row_key: Row key columns the state is keyed by.
        tracked: Names of the dataset checks the state tracks.
    """
    return json.dumps(
        {
            "row_key": list(row_key),
            "tracked_dataset_checks": sorted(tracked),
            "input_row_count": totals.input_row_count,
            "error_row_count": totals.error_row_count,
            "warning_row_count": totals.warning_row_count,
            "valid_row_count": totals.valid_row_count,
            "error_counts": dict(totals.error_counts),
            "warning_counts": dict(totals.warning_counts),
            "evaluated_counts": dict(totals.evaluated_counts),
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def totals_from_json(raw: str) -> CheckTotals:
    """Parse totals written by *totals_to_json*."""
    data = json.loads(raw)
    return CheckTotals(
        input_row_count=int(data["input_row_count"]),
        error_row_count=int(data["error_row_count"]),
        warning_row_count=int(data["warning_row_count"]),
        valid_row_count=int(data["valid_row_count"]),
        error_counts={str(k): int(v) for k, v in data.get("error_counts", {}).items()},
        warning_counts={str(k): int(v) for k, v in data.get("warning_counts", {}).items()},
        evaluated_counts={str(k): int(v) for k, v in data.get("evaluated_counts", {}).items()},
    )


def state_basis_reason(raw: str, row_key: list[str], tracked: Iterable[str]) -> str | None:
    """Return why a scan can't fold into the state *raw* describes, or None when it was built the same way.

    Args:
        raw: The base run's *scan_state_json*.
        row_key: The scan's row key columns.
        tracked: Names of the dataset checks the scan tracks.

    Returns:
        *row_key_changed* when the state is keyed by other columns, *tracked_checks_changed* when it tracks
        other dataset checks, otherwise None. A state that doesn't record them counts as changed.
    """
    data = json.loads(raw)
    if data.get("row_key") != list(row_key):
        return "row_key_changed"
    if data.get("tracked_dataset_checks") != sorted(tracked):
        return "tracked_checks_changed"
    return None


def state_marker_reason(
    run_id: str, base_run_id: str, base_version: int, marker: tuple[str, int | None] | None
) -> str | None:
    """Return why the stored state can't be folded into, or None when it is exactly the base run's state.

    Args:
        run_id: The scan's run id.
        base_run_id: The base run the scan folds into.
        base_version: The table version the base run read.
        marker: The (run id, version) that last wrote the table's state (version None for a pending
            claim), or None when there is none.

    Returns:
        None when *marker* is the base run at its version, *retry_after_partial_write* when this run
        wrote it (an earlier attempt got past its state write), otherwise *state_mismatch*.
    """
    if marker == (base_run_id, base_version):
        return None
    if marker is not None and marker[0] == run_id:
        return "retry_after_partial_write"
    return "state_mismatch"


def dataset_marker_reason(
    run_id: str, base_run_id: str, base_version: int, marker: tuple[str, int | None] | None
) -> str | None:
    """Like *state_marker_reason* for the dataset-check state, which is *dataset_state_missing* when it has no marker."""
    if marker is None:
        return "dataset_state_missing"
    return state_marker_reason(run_id, base_run_id, base_version, marker)


def is_concurrency_conflict(exc: BaseException) -> bool:
    """Whether *exc* is a Delta write conflict with a concurrent transaction.

    Checks the exception class and its bases (e.g. *ConcurrentAppendException*), then the message for a Delta
    concurrency error class (e.g. *[DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES]*) or exception name. Spark Connect
    exceptions carry no error class, so the message is the only other signal.
    """
    if any(cls.__name__.startswith("Concurrent") for cls in type(exc).__mro__):
        return True
    return CONCURRENCY_CONFLICT_PATTERN.search(str(exc)) is not None


def cdf_fallback_reason(exc: BaseException) -> str | None:
    """Return the fallback reason for a Change Data Feed read error, or None for any other error."""
    text = str(exc)
    return next((reason for code, reason in CDF_FALLBACK_ERRORS.items() if code in text), None)


def reference_time_argument(function_name: str, bound_arguments: Iterable[str]) -> str | None:
    """Return the argument to set to the scan's reference time, or None when the check has none or sets it."""
    argument = TIME_CHECK_REFERENCE_ARGS.get(function_name)
    return None if argument is None or argument in set(bound_arguments) else argument


def with_reference_time(
    rules: list[DQRule], reference_time: dt.datetime, literal: Callable[[object], Column] = F.lit
) -> list[DQRule]:
    """Pin time checks that don't set their own reference time to *reference_time*.

    Args:
        rules: Rules to apply.
        reference_time: The scan's reference time (UTC).
        literal: Builds a literal Column from a value.

    Returns:
        The rules, with *curr_date*, *curr_timestamp* or *base_timestamp* set on the time checks.
    """
    out: list[DQRule] = []
    for rule in rules:
        args, kwargs = rule.prepare_check_func_args_and_kwargs()
        bound = inspect.signature(rule.check_func).bind_partial(*args, **kwargs).arguments
        argument = reference_time_argument(rule.check_func.__name__, bound)
        if argument is None:
            out.append(rule)
            continue
        value = reference_time.date() if argument == "curr_date" else reference_time
        out.append(rule.replace(check_func_kwargs={**rule.check_func_kwargs, argument: literal(value)}))
    return out


def row_rules_of(rules: list[DQRule]) -> list[DQRule]:
    """Return the row-level rules of *rules*."""
    return [rule for rule in rules if isinstance(rule, DQRowRule)]


def dataset_rules_of(rules: list[DQRule]) -> list[DQRule]:
    """Return the dataset-level rules of *rules*."""
    return [rule for rule in rules if not isinstance(rule, DQRowRule)]


def filtered_names(rules: list[DQRule]) -> list[str]:
    """Return the names of the row rules that have a filter."""
    return [rule.name for rule in row_rules_of(rules) if rule.filter and rule.filter.strip()]


def row_key_column(key_columns: list[str]) -> Column:
    """Build the row key: the key column values as a JSON object."""
    return F.to_json(F.struct(*[F.col(quote_column_name(c)).alias(c) for c in key_columns]))


def names_in(result_column: str, names: list[str]) -> Column:
    """The distinct names in a DQX result array column that are in *names*."""
    allowed = F.array(*[F.lit(n) for n in names]) if names else F.array().cast("array<string>")
    entries = F.coalesce(F.col(result_column), F.array())
    return F.array_distinct(F.filter(F.transform(entries, lambda x: x["name"]), lambda n: F.array_contains(allowed, n)))


def state_rows(
    checked: DataFrame,
    names: list[str],
    filters: list[tuple[str, str]],
    key_columns: list[str],
    reference_time: dt.datetime,
    source_version: int,
    run_id: str,
) -> DataFrame:
    """Build per-row state (row key, failed checks, evaluated filtered checks) from a checked DataFrame.

    Args:
        checked: Rows with their *_errors* and, optionally, *_warnings*.
        names: Names of the checks the state keeps.
        filters: (check name, filter) of the filtered checks the state keeps.
        key_columns: The row key columns.
        reference_time: The scan's reference time.
        source_version: The table version the scan read.
        run_id: The scan's run id.
    """
    evaluated = [F.when(F.expr(row_filter), F.lit(name)) for name, row_filter in filters]
    evaluated_expr = (
        F.filter(F.array(*evaluated), lambda n: n.isNotNull()) if evaluated else F.array().cast("array<string>")
    )
    warnings = names_in("_warnings", names) if "_warnings" in checked.columns else F.array().cast("array<string>")
    return checked.select(
        row_key_column(key_columns).alias("row_key"),
        names_in("_errors", names).alias("errors"),
        warnings.alias("warnings"),
        evaluated_expr.alias("evaluated"),
        F.lit(reference_time).cast("timestamp").alias("reference_time"),
        F.lit(int(source_version)).cast("bigint").alias("source_version"),
        F.lit(run_id).alias("run_id"),
    )


def totals_from_state(state: DataFrame, names: list[str], filtered: list[str]) -> tuple[CheckTotals, bool]:
    """Total per-row state in one aggregate.

    Args:
        state: Per-row state.
        names: Names of the checks the state keeps.
        filtered: Names of its filtered checks.

    Returns:
        The totals, and whether every row key in *state* is unique.
    """
    has_error = F.size("errors") > 0
    has_warning = F.size("warnings") > 0
    aggregates = [
        F.count(F.lit(1)).alias("input"),
        F.count_distinct("row_key").alias("keys"),
        F.count(F.when(has_error, 1)).alias("errors"),
        F.count(F.when(has_warning, 1)).alias("warnings"),
        F.count(F.when(~has_error & ~has_warning, 1)).alias("valid"),
        *[F.count(F.when(F.array_contains("errors", n), 1)).alias(f"e{i}") for i, n in enumerate(names)],
        *[F.count(F.when(F.array_contains("warnings", n), 1)).alias(f"w{i}") for i, n in enumerate(names)],
        *[F.count(F.when(F.array_contains("evaluated", n), 1)).alias(f"v{i}") for i, n in enumerate(filtered)],
    ]
    row = state.agg(*aggregates).collect()[0]
    totals = CheckTotals(
        input_row_count=int(row["input"]),
        error_row_count=int(row["errors"]),
        warning_row_count=int(row["warnings"]),
        valid_row_count=int(row["valid"]),
        error_counts={n: int(row[f"e{i}"]) for i, n in enumerate(names)},
        warning_counts={n: int(row[f"w{i}"]) for i, n in enumerate(names)},
        evaluated_counts={n: int(row[f"v{i}"]) for i, n in enumerate(filtered)},
    )
    return totals, int(row["keys"]) == int(row["input"])


def latest_changes(changes: DataFrame, key_columns: list[str]) -> DataFrame:
    """Keep the last change of each row key in a Change Data Feed read (see *final_changes*)."""
    from pyspark.sql import Window

    rank = F.when(F.col("_change_type").isin(*POST_CHANGE_TYPES), 1).otherwise(0)
    window = Window.partitionBy(ROW_KEY_COLUMN).orderBy(F.col("_commit_version").desc(), rank.desc())
    return (
        changes.withColumn(ROW_KEY_COLUMN, row_key_column(key_columns))
        .withColumn("_dqx_rn", F.row_number().over(window))
        .where(F.col("_dqx_rn") == 1)
        .drop("_dqx_rn")
    )


def dataset_issues(issue_rows: DataFrame, state: DataFrame) -> DatasetIssues:
    """Count rows flagged by dataset checks and the overlap with rows flagged by row checks.

    Args:
        issue_rows: Rows with a dataset-check error or warning (columns *row_key*, *d_err*, *d_warn*).
        state: Current per-row state of the table.
    """
    row_flags = state.select("row_key", (F.size("errors") > 0).alias("r_err"), (F.size("warnings") > 0).alias("r_warn"))
    joined = issue_rows.join(row_flags, "row_key", "left")
    r_err = F.coalesce(F.col("r_err"), F.lit(False))
    r_warn = F.coalesce(F.col("r_warn"), F.lit(False))
    row = joined.agg(
        F.count(F.when(F.col("d_err"), 1)).alias("e"),
        F.count(F.when(F.col("d_warn"), 1)).alias("w"),
        F.count(F.lit(1)).alias("i"),
        F.count(F.when(F.col("d_err") & r_err, 1)).alias("eo"),
        F.count(F.when(F.col("d_warn") & r_warn, 1)).alias("wo"),
        F.count(F.when(r_err | r_warn, 1)).alias("io"),
    ).collect()[0]
    return DatasetIssues(
        error_rows=int(row["e"]),
        warning_rows=int(row["w"]),
        issue_rows=int(row["i"]),
        error_overlap=int(row["eo"]),
        warning_overlap=int(row["wo"]),
        issue_overlap=int(row["io"]),
    )


def concat_results(row_results: Column, dataset_results: Column) -> Column:
    """Concatenate two DQX result arrays; null only when both are null."""
    return F.when(row_results.isNull() & dataset_results.isNull(), F.lit(None)).otherwise(
        F.concat(
            F.coalesce(row_results, F.filter(dataset_results, lambda _: F.lit(False))),
            F.coalesce(dataset_results, F.filter(row_results, lambda _: F.lit(False))),
        )
    )


def with_dataset_results(checked: DataFrame, flagged: DataFrame, key: Column) -> DataFrame:
    """Add the dataset-check results of the full-table pass to the matching changed rows.

    Args:
        checked: Changed rows with their row-check *_errors* and *_warnings*.
        flagged: Full-table rows flagged by dataset checks, with a *row_key* column.
        key: The row key expression of *checked*.

    Returns:
        *checked* with each row's dataset-check errors and warnings appended to its own.
    """
    dataset = flagged.dropDuplicates(["row_key"]).select(
        F.col("row_key").alias("_dqx_k"),
        F.col("_errors").alias("_dqx_d_errors"),
        F.col("_warnings").alias("_dqx_d_warnings"),
    )
    return (
        checked.withColumn("_dqx_k", key)
        .join(dataset, "_dqx_k", "left")
        .withColumn("_errors", concat_results(F.col("_errors"), F.col("_dqx_d_errors")))
        .withColumn("_warnings", concat_results(F.col("_warnings"), F.col("_dqx_d_warnings")))
        .drop("_dqx_k", "_dqx_d_errors", "_dqx_d_warnings")
    )


def tracked_dataset_checks(
    rules: list[DQRule], schema: StructType, spark: SparkSession | None = None
) -> "dict[str, DatasetCheckState]":
    """Return the dataset rules that have a DQX state on data with *schema*, by rule name.

    Sketch states are included when *spark* is given, a rule could use one, and the runtime has the sketch
    functions (probed once). Empty when the installed DQX has no *incremental* package or when rule names
    aren't unique, so every dataset check is then re-run on the full table.

    Raises:
        ImportError: The *incremental* package is installed but a module or name the runner imports is missing.
    """
    try:
        from databricks.labs.dqx.incremental.operators import get_dataset_check_state, sketch_functions_available
        from databricks.labs.dqx.incremental.registry import SKETCH_CHECK_STATES
    except ModuleNotFoundError as exc:
        if exc.name != INCREMENTAL_PACKAGE:
            raise
        return {}
    if len({rule.name for rule in rules}) != len(rules):
        return {}
    dataset_rules = dataset_rules_of(rules)
    sketches = (
        spark is not None
        and any(rule.check_func in SKETCH_CHECK_STATES for rule in dataset_rules)
        and sketch_functions_available(spark)
    )
    states = {rule.name: get_dataset_check_state(rule, schema, sketches) for rule in dataset_rules}
    return {name: state for name, state in states.items() if state is not None}


def is_uncertain(verdicts: DataFrame, threshold: float) -> bool:
    """Whether any verdict of a sketch state is wrong with a probability above *threshold* (a fraction)."""
    worst = verdicts.agg(F.max("p_wrong")).collect()[0][0]
    return worst is not None and float(worst) > threshold


def signed_changes(changes: DataFrame, columns: list[str]) -> DataFrame:
    """Every Change Data Feed row of the range with a sign: +1 for inserts and postimages, -1 for deletes and preimages.

    The states of tracked dataset checks depend only on column values, so every intermediate version of a
    row adds and removes itself and only the net change remains.
    """
    from databricks.labs.dqx.incremental.state import SIGN_COLUMN

    sign = F.when(F.col("_change_type").isin(*POST_CHANGE_TYPES), F.lit(1)).otherwise(F.lit(-1))
    return changes.select(*[F.col(quote_column_name(c)) for c in columns], sign.alias(SIGN_COLUMN))


def dataset_state_changes(check_name: str, before: DataFrame, after: DataFrame) -> DataFrame:
    """Rows to write for one check's touched groups: every item of *after*, and the items of *before* now gone."""
    from databricks.labs.dqx.incremental.state import STATE_COLUMNS

    kept = after.withColumn("is_deleted", F.lit(False))
    gone = (
        before.select(*STATE_COLUMNS)
        .join(after.select("group_key", "item"), ["group_key", "item"], "left_anti")
        .withColumn("is_deleted", F.lit(True))
    )
    return kept.unionByName(gone).select(F.lit(check_name).alias("check_name"), *STATE_COLUMNS, "is_deleted")


def verdict_changes(before: DataFrame, after: DataFrame) -> DataFrame:
    """Join two verdict sets: *was* is null for a new group, *now* is null for a group without rows left."""
    return before.select("group_key", F.col("failed").alias("was")).join(
        after.select("group_key", F.col("failed").alias("now")), "group_key", "full"
    )


def _metadata_text(value: object) -> str | None:
    if value is None:
        return None
    return str(value).lower() if isinstance(value, bool) else str(value)


def check_entry(rule: DQRule, approximate: bool = False) -> dict[str, object]:
    """The *check_metrics* entry of a rule without its counts, as the metrics observer writes it.

    An *approximate* check (verdict from a sketch) is marked with *approximate*: true.
    """
    entry: dict[str, object] = {"check_name": rule.name, "rule_fingerprint": rule.rule_fingerprint}
    if rule.user_metadata:
        entry["user_metadata"] = {str(k): _metadata_text(v) for k, v in rule.user_metadata.items()}
    if approximate:
        entry["approximate"] = True
    return entry


def dataset_check_modes(
    incremental_checks: list[str],
    full_table_checks: list[str],
    approximate: list[str] | None = None,
    uncertain: list[str] | None = None,
) -> str | None:
    """Serialize how a scan evaluated its dataset checks.

    Args:
        incremental_checks: Checks evaluated from their state.
        full_table_checks: Checks re-run on the full table.
        approximate: The incremental checks whose verdict came from a sketch.
        uncertain: The full-table checks re-run because a sketch verdict was too uncertain.
    """
    if not incremental_checks and not full_table_checks:
        return None
    modes = {
        "incremental": incremental_checks,
        "full_table": full_table_checks,
        "approximate": approximate or [],
        "uncertain": uncertain or [],
    }
    return json.dumps(modes, separators=(",", ":"))


def keep_results(results: Column, names: Column) -> Column:
    """Keep the result entries whose name is in the array *names*; null when none is left."""
    kept = F.filter(results, lambda x: F.array_contains(names, x["name"]))
    return F.when(F.size(kept) > 0, kept)


def restate(names: Column, recomputed: Column, failed: Column) -> Column:
    """Replace the recomputed check names in a stored name array with the ones that failed now."""
    return F.array_union(F.array_except(F.coalesce(names, F.array().cast("array<string>")), recomputed), failed)
