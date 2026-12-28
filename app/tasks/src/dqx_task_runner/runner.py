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
import json
import logging
import sys
import time
import re
from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any, cast

from databricks.sdk import WorkspaceClient
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DataType, MapType, StructType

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


# Job-config key carrying run-level provenance labels (``run_mode``,
# ``binding_version``). They are handed to the engine as
# ``ExtraParams.user_metadata`` — merged into every result entry but NOT hashed
# into rule fingerprints — instead of being stamped onto each check's own
# ``user_metadata``, which would change ``rule_fingerprint`` /
# ``rule_set_fingerprint`` and break joins to the rules catalog.
RUN_LABELS_CONFIG_KEY = "run_labels"


def _config_run_labels(config: dict[str, Any]) -> dict[str, str]:
    """Return the run-level provenance labels from the job *config* (``{}`` when absent or malformed)."""
    raw = config.get(RUN_LABELS_CONFIG_KEY)
    if not isinstance(raw, dict):
        return {}
    return {str(k): str(v) for k, v in raw.items() if k is not None}


def _run_level_labels(checks: list[dict[str, Any]] | None, run_labels: dict[str, str] | None) -> dict[str, str]:
    """Run-level ``dq_metrics.user_metadata``: the rule-label intersection plus the run provenance labels.

    The provenance labels win on a key clash, matching the previous behaviour where they were stamped
    over each check's own ``user_metadata``.
    """
    return {**_aggregate_rule_labels(checks), **(run_labels or {})}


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
    run_labels = _config_run_labels(config)
    # ``run_type`` distinguishes Manual (``dryrun``) from Scheduled
    # (``scheduled``) in Runs History. It is threaded explicitly through the
    # job config by the submitter (``BindingRunService.run_binding`` derives it
    # from the run-set trigger); a preview run overrides everything. Manual
    # UI/batch runs omit it and fall back to ``dryrun``.
    run_type = "preview" if config.get("skip_history") else str(config.get("run_type") or "dryrun")
    result_table = f"{result_catalog}.{result_schema}.dq_validation_runs"

    start = time.time()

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
            run_labels=run_labels,
        )
        return

    from databricks.labs.dqx.config import ExtraParams
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    fingerprint = _compute_fingerprint(checks)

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
    engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=observer,
        extra_params=ExtraParams(user_metadata=run_labels),
    )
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
            user_metadata=_run_level_labels(checks, run_labels) or None,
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
    run_labels: dict[str, str] | None = None,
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
    fingerprint = _compute_fingerprint(checks)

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
            user_metadata=_run_level_labels(checks, run_labels) or None,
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
    """Compute a deterministic SHA-256 fingerprint of the rule set.

    Delegates to DQX's ``compute_rule_set_fingerprint_by_metadata`` so the
    value matches what the library produces in its own end-to-end paths,
    enabling cross-tool comparison. Returns ``None`` for an empty rule set.
    """
    if not checks:
        return None
    try:
        from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

        return compute_rule_set_fingerprint_by_metadata(checks)
    except Exception:
        # Older DQX versions (or unexpected check shapes) — fall back to a
        # stable local hash so metrics rows still get a fingerprint.
        import hashlib

        canon = json.dumps(checks, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canon.encode()).hexdigest()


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
    run_labels = _config_run_labels(config)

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
            run_labels=run_labels,
        )
        return

    from databricks.labs.dqx.config import ExtraParams
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.metrics_observer import DQMetricsObserver

    fingerprint = _compute_fingerprint(checks)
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
    engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=observer,
        extra_params=ExtraParams(user_metadata=run_labels),
    )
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
        user_metadata=_run_level_labels(checks, run_labels) or None,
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
    fingerprint = _compute_fingerprint(checks or [])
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
