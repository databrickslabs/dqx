"""DQX Task Runner — executed inside a serverless Databricks Job.

This module is deployed as a wheel on a Unity Catalog Volume and runs profiler
or dry-run operations on behalf of DQX Studio.  The app creates a
temporary VIEW (using the user's OBO token) and then submits this job
(using SP credentials).  The job reads from the view, performs the
requested operation, writes results to a Delta table, and drops the
view in a ``finally`` block.

Parameters are received as command-line arguments (``--key value``).
"""

import argparse
import functools
import json
import logging
import sys
import time
import re
from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from collections.abc import Callable
from typing import Any, cast

from databricks.sdk import WorkspaceClient
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType


from dqx_task_runner import incremental
from dqx_task_runner.evaluated_rows import (
    EVALUATED_ROWS_METRIC,
    EvaluatedRowsPlan,
    prepare_evaluated_rows,
    with_separate_evaluated_rows,
)
from dqx_task_runner.row_scope import TimeWindow, apply_time_window, plan_time_window

logger = logging.getLogger("dqx_task_runner")

# Names of the spec-defined built-in metrics produced by ``DQMetricsObserver``.
# Anything not in this set is treated as a custom metric and persisted as-is.
_BUILTIN_METRIC_NAMES = frozenset(
    {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
        EVALUATED_ROWS_METRIC,
    }
)

# Hard ceiling on rows persisted to ``dq_quarantine_records`` for cross-table
# SQL checks. Unlike row-level checks (where the violation count is naturally
# bounded by ``sample_size``), a SQL check's violation set can be the entire
# joined dataset and grow unboundedly. The export endpoint already enforces a
# 50K download cap (`backend/routes/v1/quarantine.py:_EXPORT_MAX_ROWS`); we
# keep some headroom here so admins querying the table directly still have
# more rows for offline debugging without us writing millions on a runaway
# rule. Truncation is logged at WARNING so it's visible in run logs, and the
# real violation count remains accurate in ``dq_metrics.error_row_count``.
_SQL_QUARANTINE_MAX_ROWS = 100_000

# Inline stub key when the app stages an oversized config in the run config table.
_MANIFEST_CONFIG_KEY = "__manifest__"

# Delta table in the result schema holding run configs too large to inline.
_RUN_CONFIGS_TABLE = "dq_run_configs"

# Legacy inline stub key: the app used to stage oversized configs as a JSON
# file on the wheels volume. Superseded by the manifest table, but still read
# here so any in-flight job submitted by an older app keeps working.
_STAGED_CONFIG_KEY = "__staged__"


# User-facing observer names written to ``dq_metrics.run_name``. The
# internal ``run_type`` token (``dryrun`` / ``scheduled`` / ``preview``)
# is still used everywhere else (API filters, ``dq_validation_runs``,
# frontend grouping); only the metrics row's display name is rewritten
# here. ``dryrun`` runs that persist history are renamed to ``manual``
# because they're really ad-hoc manual runs from the UI, not throw-away
# previews — the literal preview path uses ``run_type="preview"``.
_RUN_NAME_BY_RUN_TYPE: dict[str, str] = {
    "dryrun": "dqx_app_manual",
    "scheduled": "dqx_app_scheduled",
    "preview": "dqx_app_preview",
}


def _observer_run_name(run_type: str) -> str:
    """Map an internal ``run_type`` to the observer name persisted in ``dq_metrics.run_name``."""
    return _RUN_NAME_BY_RUN_TYPE.get(run_type, f"dqx_app_{run_type}")


def _aggregate_rule_labels(checks: list[dict[str, Any]] | None) -> dict[str, str]:
    """Collapse the per-check ``user_metadata`` (rule labels) into one map.

    DQX writes a single ``user_metadata`` map per metric row in the
    ``dq_metrics`` table, but a run can validate many rules each with
    their own labels. We use **intersection-with-equal-values** here:
    a key is included iff every rule in the run carries that key with
    the *same* value. That makes ``dq_metrics.user_metadata`` a true
    description of the run-level cohort (e.g. ``team=finance`` if every
    rule in the run is tagged that team) and avoids ambiguous,
    last-write-wins style merges that would silently drop conflicts.

    Run provenance — ``run_type``, ``requesting_user`` — deliberately
    does NOT live here. Those are first-class columns on
    ``dq_validation_runs`` and the metrics route already joins on
    ``run_id`` to surface them, so duplicating them inside the
    user-metadata map would just pollute label-based dashboards.

    Returns ``{}`` (not ``None``) when there are no checks or no
    consistent labels — the caller can then opt to pass ``None`` to
    skip the column entirely if desired.
    """
    if not checks:
        return {}
    per_check_labels: list[dict[str, str]] = []
    for check in checks:
        if not isinstance(check, dict):
            continue
        labels = check.get("user_metadata") or {}
        if not isinstance(labels, dict):
            continue
        # Coerce values to strings to match the DQX map<string,string>
        # schema — the rules catalog stores everything as strings, but
        # be defensive against legacy rows that might have non-string
        # values (e.g. numeric ``weight``).
        per_check_labels.append({str(k): str(v) for k, v in labels.items() if k is not None})

    if not per_check_labels:
        return {}

    # Intersection: only keys present in every check, with identical
    # values across all of them.
    common_keys: set[str] = set(per_check_labels[0].keys())
    for labels in per_check_labels[1:]:
        common_keys &= labels.keys()
    if not common_keys:
        return {}

    result: dict[str, str] = {}
    for key in common_keys:
        values = {labels[key] for labels in per_check_labels}
        if len(values) == 1:
            result[key] = next(iter(values))
    return result


_FQN_PART_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_\-]*$")
_SQL_CHECK_RE = re.compile(r"^__sql_check__/[a-zA-Z0-9_\-]+$")
_RUN_ID_RE = re.compile(r"^[a-zA-Z0-9_\-]{1,64}$")


def _validate_fqn(fqn: str) -> str:
    if not fqn:
        raise ValueError("Fully qualified name must not be empty.")
    if _SQL_CHECK_RE.match(fqn):
        return fqn
    parts = fqn.split(".")
    if len(parts) != 3:
        raise ValueError(f"Invalid fully qualified name: '{fqn}'. Expected exactly three parts: catalog.schema.table")
    for part in parts:
        cleaned = part.strip("`")
        if not cleaned or not _FQN_PART_RE.match(cleaned):
            raise ValueError(f"Invalid fully qualified name part '{part}' in '{fqn}'.")
    return fqn


def _quote_fqn(fqn: str) -> str:
    return ".".join(f"`{p.strip('`')}`" for p in fqn.split("."))


def _validate_run_id(run_id: str) -> str:
    """Validate that a run_id is safe for use in SQL identifiers."""
    if not _RUN_ID_RE.match(run_id):
        raise ValueError(
            f"Invalid run_id: '{run_id}'. Must be 1-64 characters using only letters, digits, underscores, or hyphens."
        )
    return run_id


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def _jsonable(c: Column, t: DataType) -> Column:
    """Convert *c* of type *t* into a value that *to_json* can serialise; used for sample and quarantine rows.

    GEOMETRY and GEOGRAPHY values become hex-encoded EWKB / WKB and TIME values become strings. Arrays,
    maps and structs are converted element by element, so nested values are covered too. Everything else
    is left to *to_json*, which already formats dates, timestamps and decimals.
    """
    if t.typeName() == "geometry":
        return F.hex(F.call_function("st_asewkb", c))
    if t.typeName() == "geography":
        return F.hex(F.call_function("st_asbinary", c))
    if t.typeName() == "time":
        return c.cast("string")
    if isinstance(t, ArrayType):
        return F.transform(c, lambda x: _jsonable(x, t.elementType))
    if isinstance(t, MapType):
        return F.transform_values(c, lambda _, v: _jsonable(v, t.valueType))
    if isinstance(t, StructType):
        return F.when(c.isNotNull(), F.struct(*[_jsonable(c[f.name], f.dataType).alias(f.name) for f in t.fields]))
    return c


def _row_struct(df: DataFrame, columns: list[str]) -> Column:
    """Build a struct of the top-level *columns* of *df*, converting each value with *_jsonable*.

    Column names are quoted, so names containing dots or backticks resolve as one top-level column.
    """
    from databricks.labs.dqx.utils import quote_column_name

    return F.struct(
        *[
            _jsonable(F.col(quote_column_name(f.name)), f.dataType).alias(f.name)
            for f in df.schema.fields
            if f.name in columns
        ]
    )


def _row_json(df: DataFrame) -> Column:
    """Serialise each row of *df* to a JSON object in Spark, keeping null fields."""
    return F.to_json(_row_struct(df, df.schema.fieldNames()), {"ignoreNullFields": "false"})


def _sample_rows(df: DataFrame, limit: int = 10) -> list[dict[str, Any]]:
    """Collect up to *limit* rows of *df* as JSON-ready dicts.

    The JSON is built in Spark rather than by converting collected Python objects, so column types the
    Python *json* module cannot handle (GEOMETRY, GEOGRAPHY, BINARY, ...) do not fail the run.
    """
    return [json.loads(r[0]) for r in df.limit(limit).select(_row_json(df)).collect()]


class DateTimeEncoder(json.JSONEncoder):
    """Custom JSON encoder that handles datetime objects."""

    def default(self, o: Any) -> Any:
        if isinstance(o, datetime):
            return o.isoformat()
        if isinstance(o, date):
            return o.isoformat()
        if isinstance(o, Decimal):
            return float(o)
        return super().default(o)


def _json_dumps(obj: Any) -> str:
    """Serialize object to JSON, handling datetime objects."""
    return json.dumps(obj, cls=DateTimeEncoder)


def _parse_job_run_id(raw: str | None) -> int | None:
    """Parse the Databricks job run id passed via the ``{{job.run_id}}`` context.

    The job wires ``--job_run_id {{job.run_id}}`` on the wheel task. In a real
    job run that resolves to a numeric run id; outside a job (local invocation,
    or an SDK/templating version that leaves the reference unresolved) it is
    empty or the literal ``{{job.run_id}}``. Only accept a clean integer,
    returning ``None`` for anything else so we never persist a bogus link.
    """
    if not raw:
        return None
    candidate = raw.strip()
    if candidate.isdigit():
        return int(candidate)
    return None


def _stamp_run_provenance(
    result_row: DataFrame,
    *,
    job_run_id: int | None,
    duration_seconds: float | None,
) -> DataFrame:
    """Stamp ``created_at`` / ``updated_at`` / ``job_run_id`` onto a terminal row.

    The task runner *appends* a fresh terminal row rather than updating the
    RUNNING placeholder the app inserted, so the Runs-History UI reads run
    provenance off this appended row:

    * ``job_run_id`` — carried from the ``{{job.run_id}}`` run context so the
      "Run" column can deep-link to ``{{host}}/jobs/{{job_id}}/runs/{{job_run_id}}``.
      Left unset (NULL) when the context didn't supply one (legacy / local
      runs), matching pre-existing rows.
    * ``updated_at`` — the completion instant.
    * ``created_at`` — the run's *start* instant, derived as
      ``completion - duration_seconds``. ``dq_validation_runs`` has no
      ``duration_seconds`` column, so the UI derives elapsed time from
      ``created_at`` → ``updated_at``; spanning the pair across the real
      runtime is what lets it show a duration for completed runs instead of
      falling back to a blank/frozen cell. When *duration_seconds* is ``None``
      (e.g. a FAILED row with no measured runtime) both timestamps collapse to
      the completion instant.

    Spark evaluates ``current_timestamp()`` once per query, so the value used
    for ``updated_at`` and the one inside the ``created_at`` expression resolve
    to the same instant — keeping both on the warehouse clock and making their
    difference exactly *duration_seconds*.
    """
    stamped = result_row.withColumn("updated_at", F.current_timestamp())
    if duration_seconds is not None and duration_seconds > 0:
        elapsed_ms = int(round(duration_seconds * 1000))
        stamped = stamped.withColumn(
            "created_at",
            F.expr(f"timestampadd(MILLISECOND, -{elapsed_ms}, current_timestamp())"),
        )
    else:
        stamped = stamped.withColumn("created_at", F.current_timestamp())
    if job_run_id is not None:
        stamped = stamped.withColumn("job_run_id", F.lit(int(job_run_id)).cast("bigint"))
    return stamped


def _is_permission_denied(exc: Exception) -> bool:
    """Whether *exc* looks like a Unity Catalog authorization failure.

    Temp views live in ``dqx_studio_tmp`` and are created by the app on behalf
    of the user (OBO), so the user owns them. The task-runner job runs as the
    service principal, which has no MANAGE on those user-owned views, so its
    best-effort cleanup DROP predictably fails with ``PERMISSION_DENIED``. We
    match on the error text (rather than an SDK exception type) because the
    same denial surfaces from both the Statement Execution API and Spark
    Connect ``spark.sql`` with different exception classes.
    """
    text = str(exc).upper()
    return "PERMISSION_DENIED" in text or "DOES NOT HAVE MANAGE" in text


def _read_staged_config(ws: WorkspaceClient, path: str) -> dict[str, Any]:
    resp = ws.files.download(path)
    if not resp.contents:
        raise RuntimeError(f"Staged run config is empty at {path}")
    parsed = json.loads(resp.contents.read().decode("utf-8"))
    if not isinstance(parsed, dict):
        raise RuntimeError(f"Staged run config at {path} is not a JSON object")
    return parsed


def _run_configs_table(catalog: str, schema: str) -> str:
    """Return the quoted FQN of the ``dq_run_configs`` table in the result schema."""
    return _quote_fqn(_validate_fqn(f"{catalog}.{schema}.{_RUN_CONFIGS_TABLE}"))


def _read_manifest_config(spark: SparkSession, table: str, run_id: str) -> dict[str, Any]:
    """Load the staged run config for *run_id* from the ``dq_run_configs`` table."""
    _validate_run_id(run_id)
    rows = spark.sql(f"SELECT config FROM {table} WHERE run_id = :run_id", args={"run_id": run_id}).collect()
    if not rows:
        raise RuntimeError(f"No manifest run config row for run_id={run_id}")
    return _parse_manifest_config(rows[0]["config"], run_id)


def _parse_manifest_config(value: object, run_id: str) -> dict[str, Any]:
    """Parse the ``config`` column of a manifest row into a config dictionary."""
    if not value:
        raise RuntimeError(f"Manifest run config is empty for {run_id}")
    if not isinstance(value, str):
        raise RuntimeError(f"Manifest run config is non-string for {run_id}")
    parsed = json.loads(value)
    if not isinstance(parsed, dict):
        raise RuntimeError(f"Manifest run config for {run_id} is not a JSON object")
    return parsed


def _resolve_run_config(
    spark: SparkSession,
    ws: WorkspaceClient,
    config_raw: dict[str, Any],
    run_configs_table: str,
    run_id: str,
) -> tuple[dict[str, Any], tuple[str, str | None] | None]:
    """Resolve the full run config from an inline manifest stub."""
    if config_raw.get(_MANIFEST_CONFIG_KEY):
        config = _read_manifest_config(spark, run_configs_table, run_id)
        return config, ("table", run_configs_table)
    staged = config_raw.get(_STAGED_CONFIG_KEY)
    if isinstance(staged, str) and staged.strip():
        path = staged.strip()
        return _read_staged_config(ws, path), ("volume", path)
    return config_raw, None


def _cleanup_run_config(
    spark: SparkSession,
    ws: WorkspaceClient,
    cleanup: tuple[str, str | None] | None,
    run_id: str,
) -> None:
    """Best-effort removal of a staged run config once the run finished."""
    if not cleanup:
        return
    kind, location = cleanup
    if kind == "table" and location:
        _delete_manifest_config(spark, location, run_id)
    elif kind == "volume" and location:
        _delete_staged_config(ws, location)


def _delete_manifest_config(spark: SparkSession, table: str, run_id: str) -> None:
    try:
        spark.sql(f"DELETE FROM {table} WHERE run_id = :run_id", args={"run_id": run_id})
        logger.info("Deleted staged run config for %s from %s", run_id, table)
    except Exception as exc:
        logger.warning("Could not delete staged run config for %s from %s: %s", run_id, table, exc)


def _delete_staged_config(ws: WorkspaceClient, path: str) -> None:
    try:
        ws.files.delete(path)
        logger.info("Deleted staged run config at %s", path)
    except Exception as exc:
        logger.debug("Could not delete staged run config at %s: %s", path, exc)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DQX Task Runner")
    parser.add_argument("--task_type", required=True, choices=["profile", "dryrun", "scheduled"])
    parser.add_argument("--view_fqn", required=True, help="Fully qualified view name")
    parser.add_argument("--result_catalog", required=True)
    parser.add_argument("--result_schema", required=True)
    parser.add_argument("--config_json", required=True, help="JSON config for the task")
    parser.add_argument("--run_id", required=True, help="App-generated run ID for tracking")
    parser.add_argument("--requesting_user", default="unknown", help="Email of the requesting user")
    parser.add_argument("--warehouse_id", default="", help="SQL warehouse ID for view cleanup")
    parser.add_argument(
        "--job_run_id",
        default="",
        help="Databricks job run id (wired as {{job.run_id}}) used to deep-link the run in the UI",
    )
    return parser.parse_args()


def _read_view_with_retry(
    spark: SparkSession,
    view_fqn: str,
    max_retries: int = 10,
    initial_delay: float = 2.0,
    max_delay: float = 15.0,
):
    """Read a view with exponential-backoff retries for UC metadata propagation.

    Under concurrent load (e.g. batch profiling of multiple tables) the
    GRANT / view creation may take longer to propagate to serverless
    compute. The default budget is ~80 s which covers typical propagation
    delays.
    """
    last_error: Exception | None = None
    delay = initial_delay
    for attempt in range(max_retries):
        try:
            df = spark.table(view_fqn)
            _ = df.schema
            return df
        except Exception as e:
            last_error = e
            if incremental.cdf_fallback_reason(e) is not None:
                raise
            if attempt < max_retries - 1:
                logger.warning(
                    "View %s not accessible (attempt %d/%d), retrying in %.1fs: %s",
                    view_fqn,
                    attempt + 1,
                    max_retries,
                    delay,
                    e,
                )
                time.sleep(delay)
                delay = min(delay * 1.5, max_delay)
            else:
                logger.error("View %s not accessible after %d attempts", view_fqn, max_retries)
    if last_error is not None:
        raise last_error
    raise RuntimeError(f"View {view_fqn} not accessible after {max_retries} attempts")


def _apply_sample_scope(
    df: DataFrame,
    sample_size: int,
    sample_interval_minutes: int | None,
    sample_interval_timezone: str | None = None,
    sample_interval_columns: Sequence[str] | None = None,
    sample_interval_selected_column: str | None = None,
) -> tuple[DataFrame, TimeWindow | None]:
    """Apply the configured Row Scope: a plain LIMIT, or a time window ("latest N").

    Returns the scoped DataFrame and the window applied (None when none was).
    The window is only planned when ``sample_interval_minutes`` is set —
    detecting and sorting by a time column isn't free. See :mod:`row_scope`
    for how each kind of time column is read. ``sample_interval_columns``
    overrides the default candidate names (``None`` = defaults, ``[]`` = any
    date/time-typed column); ``sample_interval_selected_column`` pins one.
    """
    window = plan_time_window(
        df,
        sample_interval_minutes,
        sample_interval_timezone,
        sample_interval_columns,
        sample_interval_selected_column,
    )
    if window is None:
        return (df.limit(sample_size) if sample_size else df), None
    return apply_time_window(df, window, sample_size), window


def _warn_if_window_empty(window: TimeWindow | None, total_rows: int, source_table_fqn: str) -> None:
    """Log when an applied time window matched no rows: the run then validated nothing.

    Not logged when no window was applied (no time column found): that run took
    an unordered sample instead, which :func:`plan_time_window` already logs.
    """
    if window is not None and total_rows == 0:
        logger.warning(
            "Row Scope window of the last %s minutes by '%s' matched no rows on %s — this run validated no data",
            window.minutes,
            window.column,
            source_table_fqn,
        )


def _warn_if_window_skipped(sample_interval_minutes: int | None, source_table_fqn: str) -> None:
    """Log that a cross-table SQL check runs on its whole result even when the run has a time window.

    Its query reads whatever tables it names, not this table's rows, so there
    is no time column to restrict.
    """
    if sample_interval_minutes:
        logger.warning(
            "Row Scope window of the last %s minutes doesn't apply to the cross-table SQL check on %s — "
            "it checks its whole query result",
            sample_interval_minutes,
            source_table_fqn,
        )


def _run_profile(
    spark: SparkSession,
    ws: WorkspaceClient,
    view_fqn: str,
    config: dict[str, Any],
    result_catalog: str,
    result_schema: str,
    run_id: str,
    requesting_user: str,
    job_run_id: int | None = None,
) -> None:
    """Run the profiler against the view and write results to Delta."""
    from databricks.labs.dqx.profiler.profiler import DQProfiler
    from databricks.labs.dqx.profiler.generator import DQGenerator

    # Sampling is applied by the temp view the submitting route built (see
    # ``view_service.build_sample_select``), so the runner must NOT re-limit here — a
    # second ``df.limit`` would silently override a percentage sample and make
    # ``rows_profiled`` disagree with what was actually profiled.
    sample_kind = config.get("sample_kind", "full")
    sample_value = int(config.get("sample_value") or 0)
    # The results table stores one integer cap. A percentage or full-table run
    # has no exact row cap, so record 0 (the existing "unlimited" convention)
    # and let ``rows_profiled`` carry the real figure.
    sample_limit = sample_value if sample_kind == "records" else 0
    source_table_fqn = config.get("source_table_fqn", "")
    columns = config.get("columns") or None
    profile_options = config.get("profile_options") or {}
    result_table = f"{result_catalog}.{result_schema}.dq_profiling_results"

    start = time.time()

    df = _read_view_with_retry(spark, view_fqn)

    # ``rows_profiled`` must reflect what the profiler actually saw. Two things
    # make that true: the route pins the profiler's own sampling options off, and
    # the view's TABLESAMPLE carries a REPEATABLE seed. The seed matters — the
    # view is not materialized, so this count and the profiling passes below are
    # separate scans that would each draw a different sample without it. See
    # ``view_service.build_sample_select``.
    rows_profiled = df.count()

    profiler = DQProfiler(ws, spark)
    summary, profiles = profiler.profile(df, columns=columns, options=profile_options)

    generator = DQGenerator(ws, spark)
    rules = generator.generate_dq_rules(profiles)

    duration = round(time.time() - start, 2)
    columns_profiled = len(profiles) if profiles else 0

    # Write result row. Profiling has no checks yet, but we still record a
    # null fingerprint slot so later pipeline stages that join on
    # rule_set_fingerprint don't have to special-case profile rows.
    #
    # ``created_at`` / ``updated_at`` are TIMESTAMP per the baseline schema —
    # we materialise them via ``current_timestamp()`` (see
    # ``_stamp_run_provenance``) instead of an ISO string so cluster-key zone
    # maps stay tight and downstream filters behave correctly. Profiler runs
    # already report elapsed time via the ``duration_seconds`` column, so the
    # created_at→updated_at pair is only used to stamp the completion instant.
    result_row = spark.createDataFrame(
        [
            (
                run_id,
                requesting_user,
                source_table_fqn,
                view_fqn,
                sample_limit,
                sample_kind,
                rows_profiled,
                columns_profiled,
                duration,
                _json_dumps(summary) if summary else "{}",
                _json_dumps(rules) if rules else "[]",
                "SUCCESS",
                None,
                None,
            )
        ],
        schema=(
            "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
            "view_fqn STRING, sample_limit INT, sample_kind STRING, rows_profiled BIGINT, columns_profiled INT, "
            "duration_seconds DOUBLE, summary_json STRING, generated_rules_json STRING, "
            "status STRING, error_message STRING, "
            "rule_set_fingerprint STRING"
        ),
    )
    result_row = _stamp_run_provenance(result_row, job_run_id=job_run_id, duration_seconds=None)
    result_row.writeTo(result_table).append()
    logger.info("Profile results written to %s (run_id=%s)", result_table, run_id)


def _run_dryrun(
    spark: SparkSession,
    ws: WorkspaceClient,
    view_fqn: str,
    config: dict[str, Any],
    result_catalog: str,
    result_schema: str,
    run_id: str,
    requesting_user: str,
    job_run_id: int | None = None,
) -> None:
    """Run a dry-run validation and write results to Delta.

    Metric collection uses ``DQMetricsObserver`` so the built-in counts
    (``input_row_count``, ``error_row_count``, ``warning_row_count``,
    ``valid_row_count``, ``check_metrics``) plus any configured custom
    metrics are emitted in a single Spark action — no second pass over
    the DataFrame.
    """
    checks = config.get("checks", [])
    sample_size = config.get("sample_size", 1000)
    sample_interval_minutes = config.get("sample_interval_minutes")
    sample_interval_timezone = config.get("sample_interval_timezone")
    sample_interval_columns = config.get("sample_interval_columns")
    sample_interval_selected_column = config.get("sample_interval_selected_column")
    source_table_fqn = config.get("source_table_fqn", "")
    custom_metrics = _validate_custom_metrics(config.get("custom_metrics") or [])
    # ``run_type`` distinguishes Manual (``dryrun``) from Scheduled
    # (``scheduled``) in Runs History. It is threaded explicitly through the
    # job config by the submitter (``BindingRunService.run_binding`` derives it
    # from the run-set trigger); a preview run overrides everything. Manual
    # UI/batch runs omit it and fall back to ``dryrun``.
    run_type = "preview" if config.get("skip_history") else str(config.get("run_type") or "dryrun")
    result_table = f"{result_catalog}.{result_schema}.dq_validation_runs"

    start = time.time()

    if config.get("scan") and not config.get("is_sql_check"):
        _run_scan(
            spark,
            ws,
            view_fqn,
            config,
            result_catalog,
            result_schema,
            run_id,
            requesting_user,
            run_type=run_type,
            custom_metrics=custom_metrics,
            job_run_id=job_run_id,
        )
        return

    if config.get("is_sql_check"):
        _warn_if_window_skipped(sample_interval_minutes, source_table_fqn)
        _run_dryrun_sql_check(
            spark,
            view_fqn,
            checks,
            sample_size,
            source_table_fqn,
            result_table,
            run_id,
            requesting_user,
            result_catalog,
            result_schema,
            run_type=run_type,
            job_run_id=job_run_id,
        )
        return

    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    fingerprint = _compute_fingerprint_or_none(checks)

    df = _read_view_with_retry(spark, view_fqn)
    df, window = _apply_sample_scope(
        df,
        sample_size,
        sample_interval_minutes,
        sample_interval_timezone,
        sample_interval_columns,
        sample_interval_selected_column,
    )

    # Fails the run when a filter can't be counted (no silent fallback to the table row count).
    evaluated_rows = prepare_evaluated_rows(df, checks)
    observer = DQMetricsObserver(
        name=_observer_run_name(run_type),
        custom_metrics=_with_observed_evaluated_rows(custom_metrics, evaluated_rows) or None,
        id_overwrite=run_id,
    )
    engine = DQEngine(workspace_client=ws, spark=spark, observer=observer)
    # ``apply_checks_by_metadata_and_split`` returns ``(valid, invalid)``
    # when no observer is attached and ``(valid, invalid, observation)``
    # when one is. We always construct the engine with ``observer=...``
    # above, so the 3-tuple shape is guaranteed at runtime — the cast
    # tells pyright to pick that branch of the union.
    valid_df, invalid_df, observation = cast(
        "tuple[Any, Any, Any]",
        engine.apply_checks_by_metadata_and_split(df, checks),
    )

    # Quarantine pass — also serves as the action that materialises the
    # observation. ``invalid_df.count()`` triggers metric collection.
    invalid_rows = invalid_df.count()

    # CRITICAL: snapshot the observation IMMEDIATELY after the first
    # full-scan action and BEFORE any limit/partial action. On Spark
    # Connect (Databricks), ``Observation.get`` returns a reference to a
    # live dict that gets mutated by every subsequent action — including
    # ``invalid_df.limit(10).collect()`` below, whose limit pushdown
    # would otherwise overwrite ``input_row_count`` with ~10. We also
    # ``dict(...)`` the result to detach our copy from the live dict so
    # the later quarantine write (which re-fires the observer) cannot
    # change what we pass to ``_persist_observed_metrics``.
    observed: dict[str, Any] = dict(observation.get) if observation is not None else {}
    total_rows = int(observed.get("input_row_count", 0) or 0)
    valid_rows = int(observed.get("valid_row_count", 0) or 0)
    error_rows = int(observed.get("error_row_count", 0) or 0)
    warning_rows = int(observed.get("warning_row_count", 0) or 0)
    error_summary = _check_metrics_to_error_summary(observed.get("check_metrics"))
    _warn_if_window_empty(window, total_rows, source_table_fqn)
    if run_type != "preview":
        # Runs after the snapshot (its own action can't touch it) and returns a merged copy.
        # Previews persist no metrics, so they skip the extra aggregate.
        observed = with_separate_evaluated_rows(df, evaluated_rows, observed)

    sample_invalid: list[dict[str, Any]] = []
    if invalid_rows > 0:
        sample_invalid = _sample_rows(invalid_df)

    result_row = spark.createDataFrame(
        [
            (
                run_id,
                requesting_user,
                source_table_fqn,
                view_fqn,
                _json_dumps(checks),
                sample_size,
                total_rows,
                valid_rows,
                invalid_rows,
                error_rows,
                warning_rows,
                _json_dumps(error_summary),
                _json_dumps(sample_invalid),
                "SUCCESS",
                None,
                run_type,
                fingerprint,
            )
        ],
        schema=(
            "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
            "view_fqn STRING, checks_json STRING, sample_size INT, "
            "total_rows BIGINT, valid_rows BIGINT, invalid_rows BIGINT, error_rows BIGINT, warning_rows BIGINT, "
            "error_summary_json STRING, sample_invalid_json STRING, "
            "status STRING, error_message STRING, "
            "run_type STRING, rule_set_fingerprint STRING"
        ),
    )
    if run_type != "preview":
        _write_quarantine_records(
            spark, invalid_df, run_id, source_table_fqn, requesting_user, result_catalog, result_schema
        )
        _persist_observed_metrics(
            spark=spark,
            observed=observed,
            run_id=run_id,
            run_name=observer.name,
            input_location=source_table_fqn,
            quarantine_location=f"{result_catalog}.{result_schema}.dq_quarantine_records",
            checks_location=f"{result_catalog}.{result_schema}.dq_quality_rules",
            rule_set_fingerprint=fingerprint,
            user_metadata=_aggregate_rule_labels(checks) or None,
            result_catalog=result_catalog,
            result_schema=result_schema,
        )

    # Last: the app drops the run's tmp view once this terminal row appears,
    # and the quarantine write above re-scans the (lazy) view.
    result_row = _stamp_run_provenance(result_row, job_run_id=job_run_id, duration_seconds=time.time() - start)
    result_row.writeTo(result_table).append()
    logger.info(
        "Dry-run results written to %s (run_id=%s, run_type=%s, errors=%d, warnings=%d)",
        result_table,
        run_id,
        run_type,
        error_rows,
        warning_rows,
    )


_SCAN_RESULT_SCHEMA = (
    "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
    "view_fqn STRING, checks_json STRING, sample_size INT, "
    "total_rows BIGINT, valid_rows BIGINT, invalid_rows BIGINT, error_rows BIGINT, warning_rows BIGINT, "
    "error_summary_json STRING, sample_invalid_json STRING, "
    "status STRING, error_message STRING, "
    "run_type STRING, rule_set_fingerprint STRING, "
    "scan_mode STRING, start_version BIGINT, end_version BIGINT, base_run_id STRING, changed_rows BIGINT, "
    "fallback_reason STRING, schema_hash STRING, scan_state_json STRING, dataset_check_modes STRING"
)


def _spark_string_literal(value: str) -> str:
    """Quote *value* as a Spark SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


class _Marker:
    """The row of a state table that records which run last wrote the table's state, and at which version."""

    def __init__(self, table: str, key_column: str) -> None:
        self.table = table
        self.key_column = key_column


class _ScanContext:
    """Inputs shared by the full and incremental passes of one scan."""

    def __init__(
        self,
        spark: SparkSession,
        ws: WorkspaceClient,
        config: dict[str, Any],
        result_catalog: str,
        result_schema: str,
        run_id: str,
        observer_name: str,
        custom_metrics: list[str],
        schema: Any = None,
    ) -> None:
        from databricks.labs.dqx.checks_serializer import deserialize_checks

        scan = config["scan"]
        self.spark = spark
        self.ws = ws
        self.scan = scan
        self.checks: list[dict[str, Any]] = config.get("checks", [])
        self.source_table_fqn = str(config.get("source_table_fqn", ""))
        self.fingerprint = _compute_fingerprint(self.checks) or ""
        self.reference_time = datetime.fromisoformat(str(scan["reference_time"]))
        self.rules = incremental.with_reference_time(deserialize_checks(self.checks), self.reference_time)
        self.key_columns: list[str] = [str(c) for c in scan.get("row_key") or []]
        self.end_version = int(scan["end_version"])
        self.run_id = run_id
        self.observer_name = observer_name
        self.custom_metrics = custom_metrics
        self.result_catalog = result_catalog
        self.result_schema = result_schema
        self.state_table = f"{result_catalog}.{result_schema}.{incremental.STATE_TABLE}"
        self.dataset_table = f"{result_catalog}.{result_schema}.{incremental.DATASET_STATE_TABLE}"
        self.tracked = incremental.tracked_dataset_checks(self.rules, schema, spark) if self.key_columns else {}
        self.uncertainty_threshold = (
            float(scan.get("uncertainty_threshold", incremental.UNCERTAINTY_THRESHOLD_PERCENT_DEFAULT)) / 100
        )
        self.tracked_rules = [rule for rule in self.rules if rule.name in self.tracked]
        self.untracked_dataset_rules = [
            rule for rule in incremental.dataset_rules_of(self.rules) if rule.name not in self.tracked
        ]
        row_rules = incremental.row_rules_of(self.rules)
        self.row_names = [rule.name for rule in row_rules]
        self.state_names = [*self.row_names, *self.tracked]
        self.filters = [(rule.name, str(rule.filter)) for rule in row_rules if rule.filter and rule.filter.strip()]
        self.filters += [(r.name, str(r.effective_filter)) for r in self.tracked_rules if r.effective_filter]
        self.filtered = [name for name, _ in self.filters]
        self.row_marker = _Marker(self.state_table, "row_key")
        self.dataset_marker = _Marker(self.dataset_table, "check_name")
        self.pinned: dict[str, int] = {}

    def pin_stored_state(self) -> None:
        """Pin the stored states to their current table versions; the incremental pass reads only those.

        The pass validates the markers at these versions and is lazy (its results are read after the state is
        written), so every read must see the same snapshot.
        """
        tables = [self.state_table, self.dataset_table] if self.tracked else [self.state_table]
        self.pinned = {
            table: int(self.spark.sql(f"DESCRIBE HISTORY {_quote_fqn(table)} LIMIT 1").collect()[0]["version"])
            for table in tables
        }

    def _read_state(self, table: str) -> DataFrame:
        version = self.pinned.get(table)
        if version is None:
            return self.spark.table(table)
        return self.spark.read.option("versionAsOf", version).table(table)

    def stored_state(self) -> DataFrame:
        return self._read_state(self.state_table).where(
            (F.col("table_fqn") == self.source_table_fqn)
            & (F.col("rule_fingerprint") == self.fingerprint)
            & (F.col("row_key") != incremental.STATE_MARKER_KEY)
        )

    def stored_dataset_state(self) -> DataFrame:
        return self._read_state(self.dataset_table).where(
            (F.col("table_fqn") == self.source_table_fqn)
            & (F.col("rule_fingerprint") == self.fingerprint)
            & (F.col("check_name") != incremental.STATE_MARKER_KEY)
        )

    def read_marker(self, marker: _Marker, at_pin: bool = False) -> tuple[str, int | None] | None:
        """Return the (run id, version) that last wrote *marker*'s state for these rules, or None.

        The version is None while a run holds a pending claim on the state. With *at_pin*, the marker is read
        at the table version *pin_stored_state* pinned, otherwise at the latest version.
        """
        pinned = self.pinned.get(marker.table) if at_pin else None
        as_of = f" VERSION AS OF {int(pinned)}" if pinned is not None else ""
        rows = self.spark.sql(
            f"SELECT run_id, source_version FROM {_quote_fqn(marker.table)}{as_of} "
            f"WHERE table_fqn = :table_fqn AND rule_fingerprint = :fingerprint AND {marker.key_column} = :marker",
            args={
                "table_fqn": self.source_table_fqn,
                "fingerprint": self.fingerprint,
                "marker": incremental.STATE_MARKER_KEY,
            },
        ).collect()
        if len(rows) != 1:
            return None
        version = rows[0]["source_version"]
        return str(rows[0]["run_id"]), int(version) if version is not None else None

    def state_marker(self) -> tuple[str, int | None] | None:
        return self.read_marker(self.row_marker)

    def markers(self) -> list[_Marker]:
        """The markers this rule set's state is written under: the per-row one, plus the dataset one when tracked."""
        return [self.row_marker, self.dataset_marker] if self.tracked else [self.row_marker]

    def state_is(self, run_id: str, version: int | None) -> bool:
        """Whether every marker of this rule set's state names *run_id* at *version*."""
        return all(self.read_marker(marker) == (run_id, version) for marker in self.markers())

    def marker_row(self) -> DataFrame:
        """The state row recording that this run wrote the table's state at its end version."""
        return self.spark.createDataFrame(
            [(incremental.STATE_MARKER_KEY, [], [], [], self.reference_time, self.end_version, self.run_id)],
            schema=(
                "row_key STRING, errors ARRAY<STRING>, warnings ARRAY<STRING>, evaluated ARRAY<STRING>, "
                "reference_time TIMESTAMP, source_version BIGINT, run_id STRING"
            ),
        )

    def dataset_marker_row(self) -> DataFrame:
        """The dataset-check state row recording that this run wrote it at its end version."""
        return self.spark.createDataFrame(
            [(incremental.STATE_MARKER_KEY, "", "", None, None, None)],
            schema="check_name STRING, group_key STRING, item STRING, count BIGINT, sum STRING, sketch BINARY",
        )

    def state_rows(self, checked: DataFrame) -> DataFrame:
        return incremental.state_rows(
            checked,
            self.state_names,
            self.filters,
            self.key_columns,
            self.reference_time,
            self.end_version,
            self.run_id,
        )

    def initial_dataset_state(self, full_df: DataFrame) -> DataFrame | None:
        """The state of every tracked dataset check over the whole table, or None when there is none."""
        states = [
            check.initialize(full_df).select(F.lit(name).alias("check_name"), "*")
            for name, check in self.tracked.items()
        ]
        return functools.reduce(DataFrame.unionByName, states) if states else None

    def approximate(self, uncertain: list[str]) -> list[str]:
        """The tracked checks whose verdict comes from a sketch, except those re-run because it was uncertain."""
        return [name for name, check in self.tracked.items() if check.is_approximate and name not in uncertain]

    def dataset_modes(self, full_table: list[str], uncertain: list[str]) -> str | None:
        """How this scan evaluated its dataset checks, given those it re-ran on the full table."""
        dataset_names = [rule.name for rule in incremental.dataset_rules_of(self.rules)]
        return incremental.dataset_check_modes(
            [name for name in dataset_names if name not in full_table],
            [name for name in dataset_names if name in full_table],
            self.approximate(uncertain),
            uncertain,
        )


class _ScanOutcome:
    """What a scan pass computed, ready to be persisted; *write_state* applies its state."""

    def __init__(
        self,
        *,
        mode: str,
        observed: dict[str, Any],
        extra_metrics: dict[str, Any],
        invalid_df: DataFrame,
        state_totals: incremental.CheckTotals | None,
        write_state: Callable[[], None] | None,
        changed_rows: int | None = None,
        fallback_reason: str | None = None,
        dataset_modes: str | None = None,
    ) -> None:
        self.mode = mode
        self.observed = observed
        self.extra_metrics = extra_metrics
        self.invalid_df = invalid_df
        self.state_totals = state_totals
        self.write_state = write_state
        self.changed_rows = changed_rows
        self.fallback_reason = fallback_reason
        self.dataset_modes = dataset_modes


_STATE_COLUMNS = (
    "row_key",
    "errors",
    "warnings",
    "evaluated",
    "reference_time",
    "source_version",
    "run_id",
)
_DATASET_STATE_COLUMNS = ("check_name", "group_key", "item", "count", "sum", "sketch")


def _full_scan_pass(
    ctx: _ScanContext, full_df: DataFrame, evaluated_rows: EvaluatedRowsPlan, fallback_reason: str | None
) -> _ScanOutcome:
    """Check the whole table at the pinned version; its state is rebuilt when it has a row key."""
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    observer = DQMetricsObserver(
        name=ctx.observer_name,
        custom_metrics=_with_observed_evaluated_rows(ctx.custom_metrics, evaluated_rows) or None,
        id_overwrite=ctx.run_id,
    )
    engine = DQEngine(workspace_client=ctx.ws, spark=ctx.spark, observer=observer)
    checked, observation = cast("tuple[Any, Any]", engine.apply_checks(full_df, ctx.rules))
    invalid_df = engine.get_invalid(checked)
    invalid_df.count()
    observed: dict[str, Any] = dict(observation.get) if observation is not None else {}
    observed = with_separate_evaluated_rows(full_df, evaluated_rows, observed)

    state_totals = None
    write_state = None
    if ctx.key_columns and not evaluated_rows.separate_filters:
        state = ctx.state_rows(checked)
        state_totals, unique = incremental.totals_from_state(state, ctx.state_names, ctx.filtered)
        if unique:
            write_state = functools.partial(_write_rebuild_state, ctx, state, ctx.initial_dataset_state(full_df))
        else:
            state_totals = None
            fallback_reason = fallback_reason or "row_key_not_unique"
    elif ctx.key_columns:
        fallback_reason = fallback_reason or "subquery_filter"

    extra: dict[str, Any] = {"source_version": str(ctx.end_version)}
    if fallback_reason:
        extra["fallback_reason"] = fallback_reason
    return _ScanOutcome(
        mode="full",
        observed=observed,
        extra_metrics=extra,
        invalid_df=invalid_df,
        state_totals=state_totals,
        write_state=write_state,
        fallback_reason=fallback_reason,
    )


def _incremental_guard(ctx: _ScanContext, at_pin: bool = False) -> str | None:
    """Return why the base run's state can't be folded into now, or None when it can.

    The base run must still be the table's latest successful state run, its state must be keyed by the same
    row key and track the same dataset checks as this scan, and the stored per-row state and,
    when the rules have tracked dataset checks, the stored dataset-check state must be exactly the state that
    run wrote. With *at_pin*, the states are checked at the versions the scan pinned and reads.
    """
    runs_table = _quote_fqn(f"{ctx.result_catalog}.{ctx.result_schema}.dq_validation_runs")
    latest = ctx.spark.sql(
        f"SELECT run_id FROM {runs_table} WHERE source_table_fqn = :table_fqn AND status = 'SUCCESS' "
        "AND end_version IS NOT NULL AND scan_state_json IS NOT NULL AND rule_set_fingerprint IS NOT NULL "
        "ORDER BY updated_at DESC LIMIT 1",
        args={"table_fqn": ctx.source_table_fqn},
    ).collect()
    base_run_id = str(ctx.scan.get("base_run_id"))
    if not latest or latest[0]["run_id"] != base_run_id:
        return "base_run_superseded"
    basis = incremental.state_basis_reason(str(ctx.scan["base_state"]), ctx.key_columns, ctx.tracked)
    if basis is not None:
        return basis
    base_version = int(ctx.scan["start_version"]) - 1
    row_marker = ctx.read_marker(ctx.row_marker, at_pin)
    reason = incremental.state_marker_reason(ctx.run_id, base_run_id, base_version, row_marker)
    if reason is None and ctx.tracked:
        marker = ctx.read_marker(ctx.dataset_marker, at_pin)
        reason = incremental.dataset_marker_reason(ctx.run_id, base_run_id, base_version, marker)
    return reason


class _TrackedPass:
    """What the tracked dataset checks contribute to an incremental scan.

    Attributes:
        flags: Per re-checked row: *row_key*, *recomputed* (tracked checks re-checked for it), *flipped* (whether
            a group it belongs to flipped verdict), *newly_failing*, and the tracked checks it fails now
            (*d_errors*, *d_warnings*).
        results: The re-checked rows with their row-check and recomputed dataset-check results.
        state_changes: Dataset-check state rows to write (*is_deleted* for removed items).
        full_table: Tracked checks whose rows were all re-checked, because their single verdict is failing or
            uncertain.
        uncertain: Sketch-evaluated checks re-run on the full table because a verdict was too likely wrong.
    """

    def __init__(
        self,
        flags: DataFrame | None,
        results: DataFrame | None,
        state_changes: DataFrame,
        full_table: list[str],
        uncertain: list[str],
    ) -> None:
        self.flags = flags
        self.results = results
        self.state_changes = state_changes
        self.full_table = full_table
        self.uncertain = uncertain


def _tracked_pass(ctx: _ScanContext, full_df: DataFrame, changes: DataFrame, post: DataFrame) -> _TrackedPass:
    """Fold every signed change into the state of the tracked dataset checks and re-check the rows that need it.

    Rows are re-checked, by reading the table at the pinned version, when their group flips verdict, or when
    their group fails and has changed rows (so changed rows get the check's message). A group is a unique key,
    a *group_by* group, or the whole table. The checks are re-run over whole groups, so their results are
    exactly those of a full scan.

    A sketch-evaluated check whose verdict for any touched group is wrong with a probability above the scan's
    uncertainty threshold is uncertain: every row is re-checked with it, as a full scan would, and its state is
    rebuilt from the table, which resets its deleted-value counts.

    Raises:
        incremental.ScanFallback: A whole-table verdict flipped (*global_verdict_changed*); every row's result
            changes, so the scan is redone in full.
    """
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.utils import quote_column_name

    signed = incremental.signed_changes(changes, full_df.columns)
    stored = ctx.stored_dataset_state()
    has_post_rows = bool(post.limit(1).count())
    marked = full_df
    needed: list[tuple[str, Column, Column]] = []
    state_changes: list[DataFrame] = []
    full_table: list[str] = []
    uncertain: list[str] = []
    for index, (name, check) in enumerate(ctx.tracked.items()):
        delta = check.delta(signed)
        stored_check = stored.where(F.col("check_name") == name)
        before = stored_check.join(delta.select("group_key").distinct(), "group_key", "left_semi")
        after = check.merge(before, delta)
        if check.is_approximate and incremental.is_uncertain(check.evaluate(after), ctx.uncertainty_threshold):
            uncertain.append(name)
            full_table.append(name)
            state_changes.append(incremental.dataset_state_changes(name, stored_check, check.initialize(full_df)))
            needed.append((name, F.lit(True), F.lit(True)))
            continue
        state_changes.append(incremental.dataset_state_changes(name, before, after))
        verdicts = incremental.verdict_changes(check.evaluate(before), check.evaluate(after))
        flip = F.col("was").isNotNull() & F.col("now").isNotNull() & (F.col("was") != F.col("now"))
        if check.is_global:
            rows = verdicts.select(flip.alias("flipped"), F.coalesce(F.col("now"), F.lit(False)).alias("now")).collect()
            if any(row["flipped"] for row in rows):
                raise incremental.ScanFallback("global_verdict_changed")
            if has_post_rows and any(row["now"] for row in rows):
                full_table.append(name)
                needed.append((name, F.lit(True), F.lit(False)))
            continue
        posted = post.select(check.group_key().alias("group_key")).distinct().withColumn("_dqx_posted", F.lit(True))
        groups = (
            verdicts.join(posted, "group_key", "left")
            .where(flip | (F.coalesce(F.col("now"), F.lit(False)) & F.col("_dqx_posted").isNotNull()))
            .select(
                F.col("group_key").alias(f"_dqx_g{index}"),
                F.lit(True).alias(f"_dqx_n{index}"),
                flip.alias(f"_dqx_f{index}"),
            )
        )
        if groups.limit(1).count():
            marked = marked.withColumn(f"_dqx_g{index}", check.group_key()).join(
                F.broadcast(groups), f"_dqx_g{index}", "left"
            )
            needed.append(
                (
                    name,
                    F.coalesce(F.col(f"_dqx_n{index}"), F.lit(False)),
                    F.coalesce(F.col(f"_dqx_f{index}"), F.lit(False)),
                )
            )

    changes_out = functools.reduce(DataFrame.unionByName, state_changes)
    if not needed:
        return _TrackedPass(None, None, changes_out, full_table, uncertain)

    recomputed = F.filter(F.array(*[F.when(n, F.lit(name)) for name, n, _ in needed]), lambda x: x.isNotNull())
    flipped_names = F.filter(F.array(*[F.when(f, F.lit(name)) for name, _, f in needed]), lambda x: x.isNotNull())
    rows = marked.where(functools.reduce(lambda a, b: a | b, [n for _, n, _ in needed])).select(
        "*", recomputed.alias("_dqx_recomputed"), flipped_names.alias("_dqx_flipped")
    )
    engine = DQEngine(workspace_client=ctx.ws, spark=ctx.spark)
    checked = cast(DataFrame, engine.apply_checks(rows, [*incremental.row_rules_of(ctx.rules), *ctx.tracked_rules]))
    tracked_names = list(ctx.tracked)
    d_errors = F.array_intersect(incremental.names_in("_errors", tracked_names), F.col("_dqx_recomputed"))
    d_warnings = F.array_intersect(incremental.names_in("_warnings", tracked_names), F.col("_dqx_recomputed"))
    kept_names = F.array_union(
        F.array(*[F.lit(n) for n in ctx.row_names]).cast("array<string>"), F.col("_dqx_recomputed")
    )
    flagged = checked.select(
        "*",
        incremental.row_key_column(ctx.key_columns).alias("_dqx_row_key"),
        d_errors.alias("_dqx_d_errors"),
        d_warnings.alias("_dqx_d_warnings"),
    )
    flags = flagged.select(
        F.col("_dqx_row_key").alias("row_key"),
        F.col("_dqx_recomputed").alias("recomputed"),
        (F.size("_dqx_flipped") > 0).alias("flipped"),
        (F.size(F.array_intersect(F.array_union("_dqx_d_errors", "_dqx_d_warnings"), F.col("_dqx_flipped"))) > 0).alias(
            "newly_failing"
        ),
        F.col("_dqx_d_errors").alias("d_errors"),
        F.col("_dqx_d_warnings").alias("d_warnings"),
    )
    results = flagged.select(
        *[F.col(quote_column_name(c)) for c in full_df.columns],
        F.col("_dqx_row_key").alias("row_key"),
        incremental.keep_results(F.col("_errors"), kept_names).alias("_errors"),
        incremental.keep_results(F.col("_warnings"), kept_names).alias("_warnings"),
        incremental.keep_results(F.col("_errors"), F.col("_dqx_recomputed")).alias("_dqx_tracked_errors"),
        incremental.keep_results(F.col("_warnings"), F.col("_dqx_recomputed")).alias("_dqx_tracked_warnings"),
    )
    return _TrackedPass(flags, results, changes_out, full_table, uncertain)


def _incremental_scan_pass(ctx: _ScanContext, full_df: DataFrame) -> _ScanOutcome:
    """Check only the rows changed in the scan's version range and fold them into the base totals.

    Computes everything, validates the fold against the table's row count, and writes nothing.

    Raises:
        incremental.ScanFallback: The fold can't be trusted; the caller redoes the scan in full.
    """
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    ctx.pin_stored_state()
    reason = _incremental_guard(ctx, at_pin=True)
    if reason is not None:
        raise incremental.ScanFallback(reason)
    base = incremental.totals_from_json(str(ctx.scan["base_state"]))

    changes = _read_view_with_retry(spark=ctx.spark, view_fqn=str(ctx.scan["changes_view_fqn"]))
    latest = incremental.latest_changes(changes, ctx.key_columns)
    post = latest.where(F.col("_change_type").isin(*incremental.POST_CHANGE_TYPES)).drop(
        *incremental.CDF_COLUMNS, incremental.ROW_KEY_COLUMN
    )
    row_rules = incremental.row_rules_of(ctx.rules)
    batch_observer = DQMetricsObserver(
        name=ctx.observer_name, custom_metrics=ctx.custom_metrics or None, id_overwrite=ctx.run_id
    )
    engine = DQEngine(workspace_client=ctx.ws, spark=ctx.spark, observer=batch_observer)
    batch_checked, batch_observation = cast("tuple[Any, Any]", engine.apply_checks(post, row_rules))

    changed_keys = latest.select(
        F.col(incremental.ROW_KEY_COLUMN).alias("row_key"),
        (~F.col("_change_type").isin(*incremental.POST_CHANGE_TYPES)).alias("is_deleted"),
    )
    stored = ctx.stored_state()
    new_state = ctx.state_rows(batch_checked)
    tracked = _tracked_pass(ctx, full_df, changes, post) if ctx.tracked else None
    touched_keys = changed_keys.select("row_key")
    state_changes = changed_keys.join(new_state, "row_key", "left")
    if tracked is not None and tracked.flags is not None:
        new_state, restated = _restate_with_dataset_flags(ctx, stored, new_state, changed_keys, tracked.flags)
        touched_keys = touched_keys.unionByName(restated.select("row_key"))
        state_changes = changed_keys.join(new_state, "row_key", "left").unionByName(
            restated.withColumn("is_deleted", F.lit(False))
        )
        new_state = new_state.unionByName(restated)
    removed, _ = incremental.totals_from_state(
        stored.join(touched_keys, "row_key", "left_semi"), ctx.state_names, ctx.filtered
    )
    added, unique = incremental.totals_from_state(new_state, ctx.state_names, ctx.filtered)
    if not unique:
        raise incremental.ScanFallback("row_key_not_unique")
    batch_observed: dict[str, Any] = dict(batch_observation.get) if batch_observation is not None else {}
    changed_rows = changed_keys.count()

    folded = incremental.fold(base, added, removed)
    if folded.input_row_count != full_df.count():
        raise incremental.ScanFallback("row_count_mismatch")

    key = incremental.row_key_column(ctx.key_columns)
    combined = batch_checked
    if tracked is not None and tracked.results is not None and tracked.flags is not None:
        tracked_results = tracked.results.select(
            "row_key", F.col("_dqx_tracked_errors").alias("_errors"), F.col("_dqx_tracked_warnings").alias("_warnings")
        )
        newly_failing = (
            tracked.results.join(tracked.flags.where("newly_failing").select("row_key"), "row_key", "left_semi")
            .join(changed_keys.select("row_key"), "row_key", "left_anti")
            .drop("row_key", "_dqx_tracked_errors", "_dqx_tracked_warnings")
        )
        combined = incremental.with_dataset_results(combined, tracked_results, key).unionByName(newly_failing)
    issues = incremental.DatasetIssues()
    dataset_entries: list[dict[str, Any]] = []
    if ctx.untracked_dataset_rules:
        dataset_observer = DQMetricsObserver(name=ctx.observer_name, id_overwrite=ctx.run_id)
        dataset_engine = DQEngine(workspace_client=ctx.ws, spark=ctx.spark, observer=dataset_observer)
        dataset_checked, dataset_observation = cast(
            "tuple[Any, Any]", dataset_engine.apply_checks(full_df, ctx.untracked_dataset_rules)
        )
        dataset_invalid = dataset_engine.get_invalid(dataset_checked)
        dataset_invalid.count()
        dataset_observed = dict(dataset_observation.get) if dataset_observation is not None else {}
        flagged = dataset_invalid.withColumn("row_key", key)
        post_state = (
            stored.select("row_key", "errors", "warnings")
            .join(touched_keys, "row_key", "left_anti")
            .unionByName(new_state.select("row_key", "errors", "warnings"))
        )
        issues = incremental.dataset_issues(
            flagged.select(
                "row_key",
                F.col("_errors").isNotNull().alias("d_err"),
                F.col("_warnings").isNotNull().alias("d_warn"),
            ),
            post_state,
        )
        dataset_entries = json.loads(dataset_observed.get("check_metrics") or "[]")
        combined = _with_full_table_dataset_results(ctx, full_df, combined, flagged, key)
    invalid_df = engine.get_invalid(combined)

    uncertain = tracked.uncertain if tracked else []
    approximate = ctx.approximate(uncertain)
    state_entries = [
        incremental.check_entry(rule, rule.name in approximate) for rule in [*row_rules, *ctx.tracked_rules]
    ]
    observed = incremental.observed_metrics(
        folded,
        state_entries,
        dataset_entries,
        issues,
        ctx.filtered,
        incremental.filtered_names(ctx.rules),
    )
    extra = {**incremental.batch_metrics(batch_observed), "source_version": str(ctx.end_version)}
    full_table = [rule.name for rule in ctx.untracked_dataset_rules] + (tracked.full_table if tracked else [])
    return _ScanOutcome(
        mode="incremental",
        observed=observed,
        extra_metrics=extra,
        invalid_df=invalid_df,
        state_totals=folded,
        write_state=functools.partial(
            _write_incremental_state, ctx, state_changes, tracked.state_changes if tracked else None
        ),
        changed_rows=changed_rows,
        dataset_modes=ctx.dataset_modes(full_table, uncertain),
    )


def _with_full_table_dataset_results(
    ctx: _ScanContext, full_df: DataFrame, checked: DataFrame, flagged: DataFrame, key: Column
) -> DataFrame:
    """Add the results of the dataset checks re-run on the full table to *checked*, plus the other rows they flag.

    The other rows are checked on the whole table with the row checks and the tracked dataset checks, so each
    carries every failure a full scan would give it.

    Args:
        ctx: The scan.
        full_df: The table at the pinned version.
        checked: The rows the scan already reports, with their results.
        flagged: Full-table rows flagged by the dataset checks re-run on the full table, with a *row_key* column.
        key: The row key expression.
    """
    from databricks.labs.dqx.engine import DQEngine

    others = flagged.select("row_key").join(checked.select(key.alias("row_key")), "row_key", "left_anti")
    engine = DQEngine(workspace_client=ctx.ws, spark=ctx.spark)
    rules = [*incremental.row_rules_of(ctx.rules), *ctx.tracked_rules]
    rechecked = cast(DataFrame, engine.apply_checks(full_df, rules))
    rows = rechecked.withColumn("row_key", key).join(others, "row_key", "left_semi").drop("row_key")
    return incremental.with_dataset_results(checked, flagged, key).unionByName(
        incremental.with_dataset_results(rows, flagged, key)
    )


def _restate_with_dataset_flags(
    ctx: _ScanContext, stored: DataFrame, new_state: DataFrame, changed_keys: DataFrame, flags: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Add the re-checked tracked dataset results to the changed rows' state, and restate unchanged rows that flipped.

    Returns:
        The changed rows' new state, and the new state of the unchanged rows in a group that flipped verdict.
    """
    errors = incremental.restate(F.col("errors"), F.col("recomputed"), F.col("d_errors"))
    warnings = incremental.restate(F.col("warnings"), F.col("recomputed"), F.col("d_warnings"))
    empty = F.array().cast("array<string>")

    def with_flags(state: DataFrame) -> DataFrame:
        return (
            state.join(flags, "row_key", "left")
            .withColumn("recomputed", F.coalesce(F.col("recomputed"), empty))
            .withColumn("d_errors", F.coalesce(F.col("d_errors"), empty))
            .withColumn("d_warnings", F.coalesce(F.col("d_warnings"), empty))
            .withColumn("errors", errors)
            .withColumn("warnings", warnings)
        )

    changed = with_flags(new_state).select(*new_state.columns)
    restated = (
        with_flags(stored.join(flags.where("flipped").select("row_key"), "row_key", "left_semi"))
        .join(changed_keys.select("row_key"), "row_key", "left_anti")
        .withColumn("source_version", F.lit(ctx.end_version).cast("bigint"))
        .withColumn("run_id", F.lit(ctx.run_id))
        .select(*new_state.columns)
    )
    return changed, restated


def _replace_state(ctx: _ScanContext, state: DataFrame) -> None:
    """Replace the table's per-row state, and its marker, with *state* in one write."""
    state.select(*_STATE_COLUMNS).unionByName(ctx.marker_row()).select(
        F.lit(ctx.source_table_fqn).alias("table_fqn"),
        F.lit(ctx.fingerprint).alias("rule_fingerprint"),
        *_STATE_COLUMNS,
    ).write.format("delta").mode("overwrite").option(
        "replaceWhere", f"table_fqn = {_spark_string_literal(ctx.source_table_fqn)}"
    ).saveAsTable(
        ctx.state_table
    )


def _replace_dataset_state(ctx: _ScanContext, state: DataFrame) -> None:
    """Replace the table's dataset-check state, and its marker, with *state* in one write."""
    state.select(*_DATASET_STATE_COLUMNS).unionByName(ctx.dataset_marker_row()).select(
        F.lit(ctx.source_table_fqn).alias("table_fqn"),
        F.lit(ctx.fingerprint).alias("rule_fingerprint"),
        *_DATASET_STATE_COLUMNS,
        F.lit(ctx.end_version).cast("bigint").alias("source_version"),
        F.lit(ctx.run_id).alias("run_id"),
    ).write.format("delta").mode("overwrite").option(
        "replaceWhere", f"table_fqn = {_spark_string_literal(ctx.source_table_fqn)}"
    ).saveAsTable(
        ctx.dataset_table
    )


def _update_marker(
    ctx: _ScanContext, marker: _Marker, assignment: str, condition: str, args: dict[str, object]
) -> None:
    ctx.spark.sql(
        f"UPDATE {_quote_fqn(marker.table)} SET {assignment} "
        f"WHERE table_fqn = :table_fqn AND rule_fingerprint = :fingerprint AND {marker.key_column} = :marker "
        f"AND {condition}",
        args={
            "table_fqn": ctx.source_table_fqn,
            "fingerprint": ctx.fingerprint,
            "marker": incremental.STATE_MARKER_KEY,
            "run_id": ctx.run_id,
            **args,
        },
    )


def _without_conflict(ctx: _ScanContext, write: Callable[[], None]) -> bool:
    """Run *write*; return False instead of raising when it lost to a concurrent Delta transaction."""
    try:
        write()
    except Exception as exc:
        if not incremental.is_concurrency_conflict(exc):
            raise
        logger.warning("State write of run %s lost to a concurrent writer: %s", ctx.run_id, exc)
        return False
    return True


def _claim_marker(ctx: _ScanContext, marker: _Marker, condition: str, args: dict[str, object]) -> bool:
    """Turn *marker* into this run's pending claim where *condition* holds; return whether it now is."""
    claim = functools.partial(_update_marker, ctx, marker, "run_id = :run_id, source_version = NULL", condition, args)
    return _without_conflict(ctx, claim) and ctx.read_marker(marker) == (ctx.run_id, None)


def _write_incremental_state(ctx: _ScanContext, changes: DataFrame, dataset_changes: DataFrame | None) -> None:
    """Fold changed rows into the stored state: claim the markers, apply the rows, commit the markers.

    A claim only succeeds while its marker names the base run at its version. Each MERGE reads its own
    table's marker in the same statement and changes nothing unless it is still this run's pending claim.
    The commits only succeed while every marker still is. A write that loses at any step stops, and the
    caller's check of the markers sends the run to a full rebuild.
    """
    base = {"base_run_id": str(ctx.scan.get("base_run_id")), "base_version": int(ctx.scan["start_version"]) - 1}
    for marker in ctx.markers():
        if not _claim_marker(ctx, marker, "run_id = :base_run_id AND source_version = :base_version", base):
            return
    if not _without_conflict(ctx, functools.partial(_merge_rows, ctx, changes)):
        return
    if dataset_changes is not None and not _without_conflict(
        ctx, functools.partial(_merge_dataset_state, ctx, dataset_changes)
    ):
        return
    if not ctx.state_is(ctx.run_id, None):
        return
    for marker in reversed(ctx.markers()):
        commit = functools.partial(
            _update_marker,
            ctx,
            marker,
            "source_version = :end_version",
            "run_id = :run_id AND source_version IS NULL",
            {"end_version": ctx.end_version},
        )
        if not _without_conflict(ctx, commit):
            return


def _write_rebuild_state(ctx: _ScanContext, state: DataFrame, dataset_state: DataFrame | None) -> None:
    """Claim each marker from whatever it currently is, then replace the dataset-check state and the per-row state.

    Each replace writes its table's marker in the same write, per-row state last. Two rebuilds that interleave
    can leave the tables written by different runs; then neither run's markers all name it, so neither is a
    base for later folds.
    """
    for marker in ctx.markers():
        current = ctx.read_marker(marker)
        if current is not None and not _claim_marker(
            ctx,
            marker,
            "run_id = :current_run_id AND source_version <=> :current_version",
            {"current_run_id": current[0], "current_version": current[1]},
        ):
            return
    if dataset_state is not None and not _without_conflict(
        ctx, functools.partial(_replace_dataset_state, ctx, dataset_state)
    ):
        return
    _without_conflict(ctx, functools.partial(_replace_state, ctx, state))


def _merge_rows(ctx: _ScanContext, changes: DataFrame) -> None:
    """Apply changed rows to the per-row state in one MERGE, only while the marker is this run's pending claim.

    The MERGE's source reads the marker, so ownership and the row changes are one Delta transaction.
    """
    view = f"_dqx_state_changes_{_validate_run_id(ctx.run_id).replace('-', '_')}"
    state = _quote_fqn(ctx.state_table)
    changes.createOrReplaceTempView(view)
    ctx.spark.sql(
        f"MERGE INTO {state} t USING (SELECT c.* FROM {view} c WHERE EXISTS (SELECT 1 FROM {state} m "
        "WHERE m.table_fqn = :table_fqn AND m.rule_fingerprint = :fingerprint AND m.row_key = :marker "
        "AND m.run_id = :run_id AND m.source_version IS NULL)) s "
        "ON t.table_fqn = :table_fqn AND t.rule_fingerprint = :fingerprint AND t.row_key = s.row_key "
        "WHEN MATCHED AND s.is_deleted THEN DELETE "
        "WHEN MATCHED THEN UPDATE SET errors = s.errors, warnings = s.warnings, evaluated = s.evaluated, "
        "reference_time = s.reference_time, source_version = s.source_version, run_id = s.run_id "
        "WHEN NOT MATCHED AND NOT s.is_deleted THEN INSERT "
        "(table_fqn, rule_fingerprint, row_key, errors, warnings, evaluated, reference_time, source_version, run_id) "
        "VALUES (:table_fqn, :fingerprint, s.row_key, s.errors, s.warnings, s.evaluated, s.reference_time, "
        "s.source_version, s.run_id)",
        args={
            "table_fqn": ctx.source_table_fqn,
            "fingerprint": ctx.fingerprint,
            "marker": incremental.STATE_MARKER_KEY,
            "run_id": ctx.run_id,
        },
    )


def _merge_dataset_state(ctx: _ScanContext, changes: DataFrame) -> None:
    """Apply the tracked checks' state changes in one MERGE, only while its marker is this run's pending claim."""
    view = f"_dqx_dataset_state_changes_{_validate_run_id(ctx.run_id).replace('-', '_')}"
    state = _quote_fqn(ctx.dataset_table)
    changes.createOrReplaceTempView(view)
    ctx.spark.sql(
        f"MERGE INTO {state} t USING (SELECT c.* FROM {view} c WHERE EXISTS (SELECT 1 FROM {state} m "
        "WHERE m.table_fqn = :table_fqn AND m.rule_fingerprint = :fingerprint AND m.check_name = :marker "
        "AND m.run_id = :run_id AND m.source_version IS NULL)) s "
        "ON t.table_fqn = :table_fqn AND t.rule_fingerprint = :fingerprint AND t.check_name = s.check_name "
        "AND t.group_key = s.group_key AND t.item = s.item "
        "WHEN MATCHED AND s.is_deleted THEN DELETE "
        "WHEN MATCHED THEN UPDATE SET count = s.count, sum = s.sum, sketch = s.sketch, "
        "source_version = :end_version, run_id = :run_id "
        "WHEN NOT MATCHED AND NOT s.is_deleted THEN INSERT "
        "(table_fqn, rule_fingerprint, check_name, group_key, item, count, sum, sketch, source_version, run_id) "
        "VALUES (:table_fqn, :fingerprint, s.check_name, s.group_key, s.item, s.count, s.sum, s.sketch, "
        ":end_version, :run_id)",
        args={
            "table_fqn": ctx.source_table_fqn,
            "fingerprint": ctx.fingerprint,
            "marker": incremental.STATE_MARKER_KEY,
            "run_id": ctx.run_id,
            "end_version": ctx.end_version,
        },
    )


def _delete_run_rows(spark: SparkSession, table: str, run_id: str, condition: str = "") -> None:
    """Delete what an earlier attempt of *run_id* wrote to *table*, so a retry never duplicates rows."""
    spark.sql(f"DELETE FROM {_quote_fqn(table)} WHERE run_id = :run_id{condition}", args={"run_id": run_id})


def _scan_outcome(ctx: _ScanContext, full_df: DataFrame, evaluated_rows: EvaluatedRowsPlan) -> _ScanOutcome:
    """Compute the scan: incremental when planned and possible, else full with the reason."""
    fallback_reason = ctx.scan.get("fallback_reason")
    if ctx.scan.get("mode") == "incremental":
        if evaluated_rows.separate_filters:
            fallback_reason = "subquery_filter"
        else:
            try:
                return _incremental_scan_pass(ctx, full_df)
            except incremental.ScanFallback as fallback:
                fallback_reason = fallback.reason
            except Exception as exc:
                fallback_reason = incremental.cdf_fallback_reason(exc)
                if fallback_reason is None:
                    raise
        logger.warning("Incremental scan of run %s falls back to a full scan: %s", ctx.run_id, fallback_reason)
    return _full_scan_pass(ctx, full_df, evaluated_rows, fallback_reason)


def _write_scan_state(ctx: _ScanContext, outcome: _ScanOutcome) -> bool:
    """Write the outcome's state, if any, and return whether every stored state marker now names this run."""
    if outcome.write_state is None:
        return False
    outcome.write_state()
    return ctx.state_is(ctx.run_id, ctx.end_version)


def _run_scan(
    spark: SparkSession,
    ws: WorkspaceClient,
    view_fqn: str,
    config: dict[str, Any],
    result_catalog: str,
    result_schema: str,
    run_id: str,
    requesting_user: str,
    *,
    run_type: str,
    custom_metrics: list[str],
    job_run_id: int | None = None,
) -> None:
    """Run a version-pinned scan: incremental when the plan allows, else full.

    *view_fqn* reads the table at the pinned end version. Nothing is written until the scan is
    computed and validated. The state is written first (an incremental write claims the state markers,
    applies the per-row and dataset-check changes and commits the markers) and must then be this run's
    (every marker names this run at its end version); an incremental write that lost a claim is redone
    as a full rebuild, and a run whose state still isn't its own is recorded as no base for later folds.
    Quarantine and metrics then replace what an earlier attempt of the same run wrote, and the success
    record goes last.
    """
    start = time.time()
    full_df = _read_view_with_retry(spark, view_fqn)
    ctx = _ScanContext(
        spark,
        ws,
        config,
        result_catalog,
        result_schema,
        run_id,
        _observer_run_name(run_type),
        custom_metrics,
        schema=full_df.schema,
    )
    evaluated_rows = prepare_evaluated_rows(full_df, ctx.checks)
    outcome = _scan_outcome(ctx, full_df, evaluated_rows)
    if outcome.mode == "incremental":
        reason = _incremental_guard(ctx)
        if reason is not None:
            logger.warning("Incremental scan of run %s falls back to a full scan: %s", run_id, reason)
            outcome = _full_scan_pass(ctx, full_df, evaluated_rows, reason)
    state_is_base = _write_scan_state(ctx, outcome)
    if not state_is_base and outcome.mode == "incremental":
        logger.warning("State of run %s was changed concurrently; rebuilding it with a full scan", run_id)
        outcome = _full_scan_pass(ctx, full_df, evaluated_rows, "concurrent_state_write")
        state_is_base = _write_scan_state(ctx, outcome)
    if outcome.write_state is not None and not state_is_base:
        outcome.fallback_reason = outcome.fallback_reason or "concurrent_state_write"

    observed = outcome.observed
    total_rows = int(observed.get("input_row_count", 0) or 0)
    valid_rows = int(observed.get("valid_row_count", 0) or 0)
    error_rows = int(observed.get("error_row_count", 0) or 0)
    warning_rows = int(observed.get("warning_row_count", 0) or 0)
    sample_invalid = _sample_rows(outcome.invalid_df)
    result_row = spark.createDataFrame(
        [
            (
                run_id,
                requesting_user,
                ctx.source_table_fqn,
                view_fqn,
                _json_dumps(ctx.checks),
                0,
                total_rows,
                valid_rows,
                total_rows - valid_rows,
                error_rows,
                warning_rows,
                _json_dumps(_check_metrics_to_error_summary(observed.get("check_metrics"))),
                _json_dumps(sample_invalid),
                "SUCCESS",
                None,
                run_type,
                ctx.fingerprint,
                outcome.mode,
                int(ctx.scan["start_version"]) if outcome.mode == "incremental" else None,
                ctx.end_version,
                ctx.scan.get("base_run_id") if outcome.mode == "incremental" else None,
                outcome.changed_rows,
                outcome.fallback_reason,
                ctx.scan.get("schema_hash"),
                (
                    incremental.totals_to_json(outcome.state_totals, ctx.key_columns, ctx.tracked)
                    if state_is_base and outcome.state_totals is not None
                    else None
                ),
                outcome.dataset_modes if outcome.mode == "incremental" else None,
            )
        ],
        schema=_SCAN_RESULT_SCHEMA,
    )
    _delete_run_rows(spark, f"{result_catalog}.{result_schema}.dq_quarantine_records", run_id)
    _write_quarantine_records(
        spark, outcome.invalid_df, run_id, ctx.source_table_fqn, requesting_user, result_catalog, result_schema
    )
    _delete_run_rows(spark, f"{result_catalog}.{result_schema}.dq_metrics", run_id)
    _persist_observed_metrics(
        spark=spark,
        observed={**observed, **outcome.extra_metrics},
        run_id=run_id,
        run_name=ctx.observer_name,
        input_location=ctx.source_table_fqn,
        quarantine_location=f"{result_catalog}.{result_schema}.dq_quarantine_records",
        checks_location=f"{result_catalog}.{result_schema}.dq_quality_rules",
        rule_set_fingerprint=ctx.fingerprint,
        user_metadata=_aggregate_rule_labels(ctx.checks) or None,
        result_catalog=result_catalog,
        result_schema=result_schema,
    )
    runs_table = f"{result_catalog}.{result_schema}.dq_validation_runs"
    _delete_run_rows(spark, runs_table, run_id, " AND status <> 'RUNNING'")
    result_row = _stamp_run_provenance(result_row, job_run_id=job_run_id, duration_seconds=time.time() - start)
    result_row.writeTo(runs_table).append()
    logger.info(
        "Scan results written (run_id=%s, mode=%s, fallback=%s, errors=%d, warnings=%d)",
        run_id,
        outcome.mode,
        outcome.fallback_reason,
        error_rows,
        warning_rows,
    )


def _run_dryrun_sql_check(
    spark: SparkSession,
    view_fqn: str,
    checks: list[dict[str, Any]],
    sample_size: int,
    source_table_fqn: str,
    result_table: str,
    run_id: str,
    requesting_user: str,
    result_catalog: str,
    result_schema: str,
    run_type: str = "dryrun",
    job_run_id: int | None = None,
) -> None:
    """Run a cross-table SQL check dry run.

    The view already contains the violation rows (created from the embedded
    SQL query). Every row in the view is a violation. SQL checks bypass
    the row-level ``_errors``/``_warnings`` columns so we synthesise
    spec-compatible metric names manually instead of attaching an observer.
    """
    start = time.time()
    df = _read_view_with_retry(spark, view_fqn)
    violation_df = df.limit(sample_size) if sample_size else df

    invalid_rows = violation_df.count()
    total_rows = invalid_rows
    valid_rows = 0
    fingerprint = _compute_fingerprint_or_none(checks)

    check_name = checks[0].get("name", source_table_fqn) if checks else source_table_fqn
    error_summary: list[dict[str, Any]] = []
    if invalid_rows > 0:
        # ``error_count`` / ``warning_count`` are what the Failed-checks
        # summary table reads (the bare ``count`` is kept for back-compat
        # with any older readers). SQL checks have no warning concept, so
        # every violation is an error.
        error_summary = [
            {
                "error": f"SQL check '{check_name}' returned {invalid_rows} violation row(s)",
                "count": invalid_rows,
                "error_count": invalid_rows,
                "warning_count": 0,
            }
        ]

    sample_invalid: list[dict[str, Any]] = []
    if invalid_rows > 0:
        sample_rows = _sample_rows(violation_df)
        # Stamp a synthesised ``_errors`` payload that matches DQX's
        # ``dq_result_item_schema`` (list of ``{name, message, ...}``
        # structs) so the per-row Errors column renders the violation
        # message when the UI falls back to ``sample_invalid`` — either
        # because the run was a preview (no quarantine written) or
        # because the caller lacks the role to read ``dq_quarantine_records``.
        err_payload = [{"name": str(check_name), "message": "SQL check violation"}]
        sample_invalid = [{**row, "_errors": err_payload} for row in sample_rows]

    # SQL checks treat every violation as an error (no warning concept), so
    # ``error_rows == invalid_rows`` and ``warning_rows == 0``.
    result_row = spark.createDataFrame(
        [
            (
                run_id,
                requesting_user,
                source_table_fqn,
                view_fqn,
                _json_dumps(checks),
                sample_size,
                total_rows,
                valid_rows,
                invalid_rows,
                invalid_rows,
                0,
                _json_dumps(error_summary),
                _json_dumps(sample_invalid),
                "SUCCESS",
                None,
                run_type,
                fingerprint,
            )
        ],
        schema=(
            "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
            "view_fqn STRING, checks_json STRING, sample_size INT, "
            "total_rows BIGINT, valid_rows BIGINT, invalid_rows BIGINT, error_rows BIGINT, warning_rows BIGINT, "
            "error_summary_json STRING, sample_invalid_json STRING, "
            "status STRING, error_message STRING, "
            "run_type STRING, rule_set_fingerprint STRING"
        ),
    )
    if run_type != "preview":
        # Persist the full violation set (capped — see ``_SQL_QUARANTINE_MAX_ROWS``)
        # so the run-history UI can offer a true CSV/Excel export instead of
        # the 10-row ``sample_invalid_json`` fallback. Note that for *manual*
        # SQL dry runs ``violation_df`` is already limited to ``sample_size``
        # rows further up; for *scheduled* SQL checks (``sample_size==0``)
        # the cap below is what bounds storage.
        persisted_quarantine = _write_sql_quarantine_records(
            spark=spark,
            violation_df=violation_df,
            run_id=run_id,
            source_table_fqn=source_table_fqn,
            requesting_user=requesting_user,
            check_name=str(check_name),
            invalid_count=invalid_rows,
            result_catalog=result_catalog,
            result_schema=result_schema,
        )

        # SQL checks treat each violation row as one error against a single
        # logical "check" (criticality 'error' by convention).
        synth_check_metrics = _json_dumps(
            [{"check_name": str(check_name), "error_count": invalid_rows, "warning_count": 0}]
        )
        observed = {
            "input_row_count": str(total_rows),
            "error_row_count": str(invalid_rows),
            "warning_row_count": "0",
            "valid_row_count": str(valid_rows),
            "check_metrics": synth_check_metrics,
        }
        # Stamp the metric row's ``quarantine_location`` honestly — only
        # populated when we actually persisted rows, so dashboards can
        # tell at a glance which runs have downloadable detail.
        quarantine_loc = f"{result_catalog}.{result_schema}.dq_quarantine_records" if persisted_quarantine > 0 else None
        _persist_observed_metrics(
            spark=spark,
            observed=observed,
            run_id=run_id,
            run_name=_observer_run_name(run_type),
            input_location=source_table_fqn,
            quarantine_location=quarantine_loc,
            checks_location=f"{result_catalog}.{result_schema}.dq_quality_rules",
            rule_set_fingerprint=fingerprint,
            user_metadata=_aggregate_rule_labels(checks) or None,
            result_catalog=result_catalog,
            result_schema=result_schema,
        )

    # Last: the app drops the run's tmp view once this terminal row appears,
    # and the quarantine write above re-scans the (lazy) view.
    result_row = _stamp_run_provenance(result_row, job_run_id=job_run_id, duration_seconds=time.time() - start)
    result_row.writeTo(result_table).append()
    logger.info(
        "SQL-check %s results written to %s (run_id=%s, violations=%d)", run_type, result_table, run_id, invalid_rows
    )


def _write_quarantine_records(
    spark: SparkSession,
    invalid_df,
    run_id: str,
    source_table_fqn: str,
    requesting_user: str,
    result_catalog: str,
    result_schema: str,
) -> None:
    """Persist every invalid row to dq_quarantine_records.

    ``row_data`` and ``errors`` columns are VARIANT in the baseline
    schema. We materialise them via ``parse_json(to_json(...))`` so the
    row payload becomes a typed JSON value (queryable with
    ``variant_get``) rather than an opaque STRING. Row values are converted
    with ``_jsonable``, as in the sample payload.
    """
    invalid_count = invalid_df.count()
    if invalid_count == 0:
        logger.info("No invalid rows to quarantine (run_id=%s)", run_id)
        return

    quarantine_table = f"{result_catalog}.{result_schema}.dq_quarantine_records"

    data_cols = [c for c in invalid_df.columns if c not in ("_warnings", "_errors", "_rule_name")]
    # ``_warnings`` may be absent if every check is error-level; default to a
    # JSON null so the column stays well-typed in the VARIANT.
    warnings_expr = (
        F.parse_json(F.to_json(F.col("_warnings")))
        if "_warnings" in invalid_df.columns
        else F.parse_json(F.lit("null"))
    )
    quarantine_df = (
        invalid_df.withColumn("quarantine_id", F.expr("uuid()"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("source_table_fqn", F.lit(source_table_fqn))
        .withColumn("requesting_user", F.lit(requesting_user))
        .withColumn("row_data", F.parse_json(F.to_json(_row_struct(invalid_df, data_cols))))
        .withColumn("errors", F.parse_json(F.to_json(F.col("_errors"))))
        .withColumn("warnings", warnings_expr)
        .withColumn("created_at", F.current_timestamp())
        .select(
            "quarantine_id",
            "run_id",
            "source_table_fqn",
            "requesting_user",
            "row_data",
            "errors",
            "warnings",
            "created_at",
        )
    )
    quarantine_df.writeTo(quarantine_table).append()
    logger.info("Wrote %d quarantine rows to %s (run_id=%s)", invalid_count, quarantine_table, run_id)


def _write_sql_quarantine_records(
    spark: SparkSession,
    violation_df,
    *,
    run_id: str,
    source_table_fqn: str,
    requesting_user: str,
    check_name: str,
    invalid_count: int,
    result_catalog: str,
    result_schema: str,
    max_rows: int = _SQL_QUARANTINE_MAX_ROWS,
) -> int:
    """Persist cross-table SQL-check violations to ``dq_quarantine_records``.

    Unlike row-level checks, SQL violations don't carry DQX's per-row
    ``_errors`` array — every row in ``violation_df`` *is* a violation
    against the single named check. We synthesise a small JSON errors
    payload using DQX's public ``dq_result_item_schema`` shape (a list
    of ``{name, message, ...}`` structs) so the quarantine schema and
    the downstream UI / export path stay uniform across check kinds and
    the API model (``QuarantineRecordOut.errors: list[Any]``) validates
    cleanly.

    Volume safety: row-level checks are naturally bounded by
    ``sample_size`` on the input read, but a SQL check's violation set
    can be unbounded for scheduled runs (``sample_size=0``). We cap
    persistence at ``max_rows`` to avoid pathological writes when a rule
    matches everything. The true violation count is still recorded
    accurately in ``dq_metrics.error_row_count``.

    Returns the number of rows actually persisted (``0`` if ``invalid_count``
    is zero, ``min(invalid_count, max_rows)`` otherwise).
    """
    if invalid_count <= 0:
        logger.info("No SQL violations to quarantine (run_id=%s)", run_id)
        return 0

    persisted_target = min(invalid_count, max_rows)
    capped_df = violation_df.limit(persisted_target) if persisted_target < invalid_count else violation_df

    quarantine_table = f"{result_catalog}.{result_schema}.dq_quarantine_records"

    # Every column on the violation view is part of the row payload —
    # there are no DQX-internal columns to strip (the ``not in`` filter
    # is just defensive in case a check author re-uses those names).
    # ``row_data``/``errors`` are VARIANT — wrap with parse_json so the
    # values land as typed JSON rather than opaque strings.
    data_cols = [c for c in capped_df.columns if c not in ("_warnings", "_errors", "_rule_name")]
    row_data_expr = (
        F.parse_json(F.to_json(_row_struct(capped_df, data_cols))) if data_cols else F.parse_json(F.lit("{}"))
    )
    # List of one struct, matching DQX's ``dq_result_item_schema`` so the
    # frontend's ``row.errors.map(formatError)`` and the Pydantic
    # ``QuarantineRecordOut.errors: list[Any]`` both work without
    # special-casing SQL checks.
    errors_expr = F.parse_json(F.lit(_json_dumps([{"name": check_name, "message": "SQL check violation"}])))

    # SQL checks have no warning-level distinction — every violation is
    # treated as an error. Persist ``warnings`` as JSON null so the
    # column shape matches row-level quarantine writes.
    quarantine_df = (
        capped_df.withColumn("quarantine_id", F.expr("uuid()"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("source_table_fqn", F.lit(source_table_fqn))
        .withColumn("requesting_user", F.lit(requesting_user))
        .withColumn("row_data", row_data_expr)
        .withColumn("errors", errors_expr)
        .withColumn("warnings", F.parse_json(F.lit("null")))
        .withColumn("created_at", F.current_timestamp())
        .select(
            "quarantine_id",
            "run_id",
            "source_table_fqn",
            "requesting_user",
            "row_data",
            "errors",
            "warnings",
            "created_at",
        )
    )
    quarantine_df.writeTo(quarantine_table).append()

    if invalid_count > max_rows:
        logger.warning(
            "SQL-quarantine truncated for run_id=%s: %d violations exist, persisted %d (cap=%d). "
            "True count remains in dq_metrics.error_row_count.",
            run_id,
            invalid_count,
            persisted_target,
            max_rows,
        )
    else:
        logger.info(
            "Wrote %d SQL-quarantine row(s) to %s (run_id=%s, check=%s)",
            persisted_target,
            quarantine_table,
            run_id,
            check_name,
        )
    return persisted_target


def _compute_fingerprint(checks: list[dict[str, Any]]) -> str | None:
    """Computes the rule set fingerprint with DQX's *compute_rule_set_fingerprint_by_metadata*.

    The app backend plans incremental runs with the same function, so the stored and planned
    values match. Failures raise rather than store a fingerprint the backend can't match.

    Args:
        checks: The check dictionaries the run applies.

    Returns:
        A hex-encoded SHA-256 hash string, or None for an empty rule set.
    """
    if not checks:
        return None
    from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

    return compute_rule_set_fingerprint_by_metadata(checks)


def _compute_fingerprint_or_none(checks: list[dict[str, Any]]) -> str | None:
    """Computes the rule set fingerprint of a run that neither reads nor writes incremental state.

    Such a run is never an incremental base, so a fingerprint that can't be computed is stored as NULL
    and the run continues.

    Args:
        checks: The check dictionaries the run applies.

    Returns:
        The fingerprint, or None for an empty rule set or when it can't be computed.
    """
    try:
        return _compute_fingerprint(checks)
    except Exception as exc:
        logger.warning("Rule set fingerprint can't be computed; storing NULL: %s", exc)
        return None


_CUSTOM_METRIC_RE = re.compile(r"^[A-Za-z0-9_(),.\s'\"\-+*/=<>!|&%:?\[\]]+ as [A-Za-z_][A-Za-z0-9_]*$")


def _validate_custom_metrics(exprs: list[str]) -> list[str]:
    """Lightly validate user-supplied custom-metric SQL expressions.

    Each entry must look like ``<expr> as <alias>`` and survive DQX's
    ``is_sql_query_safe`` denylist. Anything that fails is dropped with a
    warning rather than aborting the whole run.
    """
    if not exprs:
        return []
    try:
        from databricks.labs.dqx.utils import is_sql_query_safe
    except Exception:
        is_sql_query_safe = None  # type: ignore[assignment]

    safe: list[str] = []
    for raw in exprs:
        if not isinstance(raw, str):
            continue
        expr = raw.strip()
        if not expr:
            continue
        if not _CUSTOM_METRIC_RE.match(expr):
            logger.warning("Dropping malformed custom metric: %r", raw)
            continue
        if is_sql_query_safe is not None and not is_sql_query_safe(expr):
            logger.warning("Dropping unsafe custom metric: %r", raw)
            continue
        safe.append(expr)
    return safe


def _check_metrics_to_error_summary(check_metrics_json: Any) -> list[dict[str, Any]]:
    """Convert the observer's ``check_metrics`` JSON into a top-N error summary.

    Preserves the historical ``error_summary_json`` shape on
    ``dq_validation_runs`` so the existing UI keeps working without a
    schema change.
    """
    if not check_metrics_json:
        return []
    try:
        items = json.loads(check_metrics_json) if isinstance(check_metrics_json, str) else check_metrics_json
    except (json.JSONDecodeError, TypeError):
        return []
    if not isinstance(items, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        err = int(item.get("error_count") or 0)
        warn = int(item.get("warning_count") or 0)
        if err == 0 and warn == 0:
            continue
        name = item.get("check_name") or "unknown"
        rows.append({"error": str(name), "count": err + warn, "error_count": err, "warning_count": warn})
    rows.sort(key=lambda r: -int(r.get("count") or 0))
    return rows[:20]


def _with_observed_evaluated_rows(custom_metrics: list[str], evaluated_rows: EvaluatedRowsPlan) -> list[str]:
    """Append the evaluated-rows observer metric, built from the checks so it bypasses ``_validate_custom_metrics``."""
    if evaluated_rows.observed_metric is None:
        return custom_metrics
    return [*custom_metrics, evaluated_rows.observed_metric]


def _persist_observed_metrics(
    *,
    spark: SparkSession,
    observed: dict[str, Any],
    run_id: str,
    run_name: str,
    input_location: str | None,
    quarantine_location: str | None,
    checks_location: str | None,
    rule_set_fingerprint: str | None,
    user_metadata: dict[str, str] | None,
    result_catalog: str,
    result_schema: str,
    output_location: str | None = None,
    error_column_name: str = "_errors",
    warning_column_name: str = "_warnings",
) -> None:
    """Persist an Observation as long-format rows in ``dq_metrics``.

    Uses :func:`DQMetricsObserver.build_metrics_df` so the row layout
    matches the public ``OBSERVATION_TABLE_SCHEMA`` exactly. Each metric
    name (built-in or custom) is written as its own row, mirroring the
    spec's ``metric_name`` / ``metric_value`` design.
    """
    if not observed:
        logger.info("No observed metrics to persist (run_id=%s)", run_id)
        return

    from databricks.labs.dqx.metrics_observer import DQMetricsObservation, DQMetricsObserver

    serialized: dict[str, Any] = {}
    for k, v in observed.items():
        if v is None:
            continue
        serialized[str(k)] = v if isinstance(v, str) else _json_dumps(v) if not isinstance(v, (int, float)) else str(v)

    obs = DQMetricsObservation(
        run_id=run_id,
        run_name=run_name,
        error_column_name=error_column_name,
        warning_column_name=warning_column_name,
        observed_metrics=serialized,
        input_location=input_location,
        output_location=output_location,
        quarantine_location=quarantine_location,
        checks_location=checks_location,
        rule_set_fingerprint=rule_set_fingerprint,
        user_metadata=user_metadata,
    )
    metrics_df = DQMetricsObserver.build_metrics_df(spark, obs)

    metrics_table = f"{result_catalog}.{result_schema}.dq_metrics"
    metrics_df.writeTo(metrics_table).append()

    builtin_count = sum(1 for k in serialized if k in _BUILTIN_METRIC_NAMES)
    custom_count = len(serialized) - builtin_count
    logger.info(
        "Wrote %d metric row(s) to %s (run_id=%s, builtin=%d, custom=%d)",
        len(serialized),
        metrics_table,
        run_id,
        builtin_count,
        custom_count,
    )


def _run_scheduled(
    spark: SparkSession,
    ws: WorkspaceClient,
    view_fqn: str,
    config: dict[str, Any],
    result_catalog: str,
    result_schema: str,
    run_id: str,
    requesting_user: str,
    job_run_id: int | None = None,
) -> None:
    """Run a scheduled validation -- single engine pass, then persist results + quarantine + metrics.

    For scheduled runs the scheduler passes the source table FQN directly
    (no temporary UC view) to avoid cross-compute metadata propagation issues.
    For SQL checks, the SQL query is included in ``config["sql_query"]`` and
    a Spark-local temp view is created here.
    """
    checks = config.get("checks", [])
    sample_interval_minutes = config.get("sample_interval_minutes")
    # Scheduled runs validate the whole table unless the schedule opted into
    # a time-windowed Row Scope. A stored ``sample_size`` alone was ignored
    # here historically, so honoring it would silently cut coverage on
    # existing schedules.
    sample_size = int(config.get("sample_size") or 0) if sample_interval_minutes else 0
    sample_interval_timezone = config.get("sample_interval_timezone")
    sample_interval_columns = config.get("sample_interval_columns")
    sample_interval_selected_column = config.get("sample_interval_selected_column")
    source_table_fqn = config.get("source_table_fqn", "")
    custom_metrics = _validate_custom_metrics(config.get("custom_metrics") or [])

    start = time.time()

    if config.get("is_sql_check"):
        _warn_if_window_skipped(sample_interval_minutes, source_table_fqn)
        sql_query = config.get("sql_query")
        if sql_query:
            from databricks.labs.dqx.utils import is_sql_query_safe
            from databricks.labs.dqx.errors import UnsafeSqlQueryError

            if not is_sql_query_safe(sql_query):
                raise UnsafeSqlQueryError("Refusing to execute unsafe sql_query in task runner")

            tmp_name = f"_dqx_scheduled_sql_{run_id}"
            spark.sql(f"CREATE OR REPLACE TEMP VIEW {tmp_name} AS {sql_query}")
            effective_view = tmp_name
        else:
            effective_view = view_fqn

        _run_dryrun_sql_check(
            spark,
            effective_view,
            checks,
            0,
            source_table_fqn,
            f"{result_catalog}.{result_schema}.dq_validation_runs",
            run_id,
            requesting_user,
            result_catalog,
            result_schema,
            run_type="scheduled",
            job_run_id=job_run_id,
        )
        return

    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    fingerprint = _compute_fingerprint_or_none(checks)
    df = _read_view_with_retry(spark, view_fqn)
    df, window = _apply_sample_scope(
        df,
        sample_size,
        sample_interval_minutes,
        sample_interval_timezone,
        sample_interval_columns,
        sample_interval_selected_column,
    )
    # Fails the run when a filter can't be counted (no silent fallback to the table row count).
    evaluated_rows = prepare_evaluated_rows(df, checks)
    observer = DQMetricsObserver(
        name=_observer_run_name("scheduled"),
        custom_metrics=_with_observed_evaluated_rows(custom_metrics, evaluated_rows) or None,
        id_overwrite=run_id,
    )
    engine = DQEngine(workspace_client=ws, spark=spark, observer=observer)
    # See narrowing rationale on the dryrun call site — DQX returns the
    # 3-tuple shape iff the engine was constructed with an observer,
    # which we always do here.
    valid_df, invalid_df, observation = cast(
        "tuple[Any, Any, Any]",
        engine.apply_checks_by_metadata_and_split(df, checks),
    )

    invalid_rows = invalid_df.count()  # triggers the observation

    # Defensive snapshot — on Spark Connect, ``Observation.get`` returns
    # a reference to a live dict that subsequent actions (the quarantine
    # write below) re-fire and can mutate. ``dict(...)`` detaches our
    # copy.
    observed: dict[str, Any] = dict(observation.get) if observation is not None else {}
    total_rows = int(observed.get("input_row_count", 0) or 0)
    valid_rows = int(observed.get("valid_row_count", 0) or 0)
    error_rows = int(observed.get("error_row_count", 0) or 0)
    warning_rows = int(observed.get("warning_row_count", 0) or 0)
    error_summary = _check_metrics_to_error_summary(observed.get("check_metrics"))
    _warn_if_window_empty(window, total_rows, source_table_fqn)
    # Runs after the snapshot (its own action can't touch it) and returns a merged copy.
    observed = with_separate_evaluated_rows(df, evaluated_rows, observed)

    result_table = f"{result_catalog}.{result_schema}.dq_validation_runs"
    result_row = spark.createDataFrame(
        [
            (
                run_id,
                requesting_user,
                source_table_fqn,
                view_fqn,
                _json_dumps(checks),
                None,
                total_rows,
                valid_rows,
                invalid_rows,
                error_rows,
                warning_rows,
                _json_dumps(error_summary),
                None,
                "SUCCESS",
                None,
                "scheduled",
                fingerprint,
            )
        ],
        schema=(
            "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
            "view_fqn STRING, checks_json STRING, sample_size INT, "
            "total_rows BIGINT, valid_rows BIGINT, invalid_rows BIGINT, error_rows BIGINT, warning_rows BIGINT, "
            "error_summary_json STRING, sample_invalid_json STRING, "
            "status STRING, error_message STRING, "
            "run_type STRING, rule_set_fingerprint STRING"
        ),
    )
    _write_quarantine_records(
        spark,
        invalid_df,
        run_id,
        source_table_fqn,
        requesting_user,
        result_catalog,
        result_schema,
    )
    _persist_observed_metrics(
        spark=spark,
        observed=observed,
        run_id=run_id,
        run_name=observer.name,
        input_location=source_table_fqn,
        quarantine_location=f"{result_catalog}.{result_schema}.dq_quarantine_records",
        checks_location=f"{result_catalog}.{result_schema}.dq_quality_rules",
        rule_set_fingerprint=fingerprint,
        user_metadata=_aggregate_rule_labels(checks) or None,
        result_catalog=result_catalog,
        result_schema=result_schema,
    )

    # Last: the app drops the run's tmp view once this terminal row appears,
    # and the quarantine write above re-scans the (lazy) view.
    result_row = _stamp_run_provenance(result_row, job_run_id=job_run_id, duration_seconds=time.time() - start)
    result_row.writeTo(result_table).append()
    logger.info(
        "Scheduled run results written to %s (run_id=%s, errors=%d, warnings=%d)",
        result_table,
        run_id,
        error_rows,
        warning_rows,
    )


def _write_error(
    spark: SparkSession,
    task_type: str,
    result_catalog: str,
    result_schema: str,
    run_id: str,
    requesting_user: str,
    source_table_fqn: str,
    view_fqn: str,
    error_message: str,
    checks: list[dict[str, Any]] | None = None,
    skip_history: bool = False,
    job_run_id: int | None = None,
    run_type: str | None = None,
) -> None:
    """Write a FAILED status row so the app can report the error.

    *run_type* is the config's run_type and takes precedence over *task_type*
    for the persisted tag. The two disagree by design: every app-submitted
    check run is submitted as ``task_type="dryrun"`` (the frozen runner
    contract), and manual-vs-scheduled is threaded separately through the job
    config by the submitter. Deriving the tag from *task_type* alone therefore
    recorded a FAILED scheduled run as ``dryrun``, so Runs History labelled it
    "Manual" — and, before the history query stopped keying visibility on the
    RUNNING placeholder, also cost it the ``run_type IN ('scheduled')`` escape
    hatch that would have kept it visible. *task_type* remains the fallback for
    callers that submit ``scheduled`` directly and pass no config run_type.
    """
    checks_str = _json_dumps(checks) if checks else None
    fingerprint = _compute_fingerprint_or_none(checks or [])
    if task_type == "profile":
        table = f"{result_catalog}.{result_schema}.dq_profiling_results"
        row = spark.createDataFrame(
            [
                (
                    run_id,
                    requesting_user,
                    source_table_fqn,
                    view_fqn,
                    None,  # sample_limit
                    None,  # sample_kind
                    None,  # rows_profiled
                    None,  # columns_profiled
                    None,  # duration_seconds
                    None,  # summary_json
                    None,  # generated_rules_json
                    "FAILED",
                    error_message,
                    fingerprint,
                )
            ],
            schema=(
                "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
                "view_fqn STRING, sample_limit INT, sample_kind STRING, rows_profiled BIGINT, columns_profiled INT, "
                "duration_seconds DOUBLE, summary_json STRING, generated_rules_json STRING, "
                "status STRING, error_message STRING, "
                "rule_set_fingerprint STRING"
            ),
        )
    else:
        table = f"{result_catalog}.{result_schema}.dq_validation_runs"
        if skip_history:
            error_run_type = "preview"
        elif run_type:
            error_run_type = str(run_type)
        elif task_type == "scheduled":
            error_run_type = "scheduled"
        else:
            error_run_type = "dryrun"
        row = spark.createDataFrame(
            [
                (
                    run_id,
                    requesting_user,
                    source_table_fqn,
                    view_fqn,
                    checks_str,
                    None,
                    None,
                    None,
                    None,
                    None,  # error_rows
                    None,  # warning_rows
                    None,
                    None,
                    "FAILED",
                    error_message,
                    error_run_type,
                    fingerprint,
                )
            ],
            schema=(
                "run_id STRING, requesting_user STRING, source_table_fqn STRING, "
                "view_fqn STRING, checks_json STRING, sample_size INT, "
                "total_rows BIGINT, valid_rows BIGINT, invalid_rows BIGINT, error_rows BIGINT, warning_rows BIGINT, "
                "error_summary_json STRING, sample_invalid_json STRING, "
                "status STRING, error_message STRING, "
                "run_type STRING, rule_set_fingerprint STRING"
            ),
        )
    # FAILED rows carry no measured runtime, so leave duration unset (both
    # timestamps collapse to now); still stamp job_run_id so the "Run" column
    # can link a failed run to its Databricks job.
    row = _stamp_run_provenance(row, job_run_id=job_run_id, duration_seconds=None)
    row.writeTo(table).append()
    logger.info("Error result written to %s (run_id=%s)", table, run_id)


def main() -> None:
    args = _parse_args()
    _validate_run_id(args.run_id)
    config_raw = json.loads(args.config_json)
    ws = WorkspaceClient()
    spark = SparkSession.builder.getOrCreate()
    job_run_id = _parse_job_run_id(args.job_run_id)
    config: dict[str, Any] = {}
    config_cleanup: tuple[str, str | None] | None = None
    source_table_fqn = ""

    try:
        run_configs_table = _run_configs_table(args.result_catalog, args.result_schema)
        config, config_cleanup = _resolve_run_config(spark, ws, config_raw, run_configs_table, args.run_id)
        source_table_fqn = config.get("source_table_fqn", "")
        if args.task_type == "profile":
            _run_profile(
                spark,
                ws,
                args.view_fqn,
                config,
                args.result_catalog,
                args.result_schema,
                args.run_id,
                args.requesting_user,
                job_run_id=job_run_id,
            )
        elif args.task_type == "dryrun":
            _run_dryrun(
                spark,
                ws,
                args.view_fqn,
                config,
                args.result_catalog,
                args.result_schema,
                args.run_id,
                args.requesting_user,
                job_run_id=job_run_id,
            )
        elif args.task_type == "scheduled":
            _run_scheduled(
                spark,
                ws,
                args.view_fqn,
                config,
                args.result_catalog,
                args.result_schema,
                args.run_id,
                args.requesting_user,
                job_run_id=job_run_id,
            )
    except Exception as exc:
        logger.error("Task %s failed: %s", args.task_type, exc, exc_info=True)
        try:
            _write_error(
                spark,
                args.task_type,
                args.result_catalog,
                args.result_schema,
                args.run_id,
                args.requesting_user,
                source_table_fqn,
                args.view_fqn,
                str(exc),
                checks=config.get("checks"),
                skip_history=bool(config.get("skip_history")),
                job_run_id=job_run_id,
                run_type=config.get("run_type"),
            )
        except Exception as write_exc:
            logger.error("Failed to write error result: %s", write_exc, exc_info=True)
        sys.exit(1)
    finally:
        _cleanup_run_config(spark, ws, config_cleanup, args.run_id)
        # Best-effort belt-and-suspenders cleanup of the OBO-created temp view.
        #
        # The authoritative cleanup is the app's OBO ``drop_view`` (run as the
        # user, who owns the view) once its status poll sees the job terminate.
        # This block only fires as a safety net for the case where that poll
        # never runs (e.g. the browser tab closed). It executes as the
        # task-runner service principal, which has no MANAGE on a user-owned
        # view in ``dqx_studio_tmp``, so the DROP predictably fails with
        # ``PERMISSION_DENIED``. That failure is expected and benign — we log it
        # at DEBUG rather than WARNING so it doesn't read as an error in run
        # logs, while genuinely unexpected drop failures stay visible.
        if args.task_type != "scheduled" and "tmp_view_" in args.view_fqn:
            _validate_fqn(args.view_fqn)
            drop_sql = f"DROP VIEW IF EXISTS {_quote_fqn(args.view_fqn)}"
            dropped = False

            if args.warehouse_id:
                try:
                    logger.info("Dropping view %s via SQL warehouse %s", args.view_fqn, args.warehouse_id)
                    ws.statement_execution.execute_statement(
                        warehouse_id=args.warehouse_id,
                        statement=drop_sql,
                        wait_timeout="30s",
                    )
                    logger.info("Dropped view %s via SQL warehouse", args.view_fqn)
                    dropped = True
                except Exception as sql_exc:
                    _log_view_drop_failure("SQL warehouse", args.view_fqn, sql_exc)

            if not dropped:
                try:
                    logger.info("Dropping view %s via spark.sql", args.view_fqn)
                    spark.sql(drop_sql)
                    logger.info("Dropped temporary view: %s", args.view_fqn)
                except Exception as spark_exc:
                    _log_view_drop_failure("spark.sql", args.view_fqn, spark_exc)


def _log_view_drop_failure(via: str, view_fqn: str, exc: Exception) -> None:
    """Log a best-effort temp-view DROP failure at the right severity.

    A ``PERMISSION_DENIED`` is the expected outcome when the service principal
    tries to drop a user-owned OBO view (the app's OBO path owns real cleanup),
    so it's logged at DEBUG. Any other failure is genuinely unexpected and
    stays at WARNING.
    """
    if _is_permission_denied(exc):
        logger.debug(
            "%s DROP of temp view %s denied for the service principal (expected — "
            "the app's OBO cleanup owns this view): %s",
            via,
            view_fqn,
            exc,
        )
    else:
        logger.warning("%s DROP failed for %s: %s", via, view_fqn, exc)


if __name__ == "__main__":
    main()
