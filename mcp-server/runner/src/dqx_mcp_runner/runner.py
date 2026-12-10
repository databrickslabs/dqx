"""DQX MCP runner — serverless wheel-task entry point.

Runs a single DQX operation on Databricks compute and writes its JSON result to a file in the
MCP's results UC volume, keyed by the job run id. The MCP server (app) submits this as a
``python_wheel_task`` (see databricks.yml) and reads the result file back in ``get_run_result``.

Why a wheel task (not a notebook): the job runs as a dedicated, least-privilege workspace service
principal (``run_as``), and the runner is a proper, unit-testable package rather than a notebook
full of ``dbutils`` — mirroring the DQX Studio task runner. The wheel is hosted in a UC volume
(``{catalog}.{tmp_schema}.dqx_artifacts``), which the bundle creates and grants the run_as SP
``READ VOLUME`` on natively; the app publishes the wheel there at startup (see server/bootstrap.py)
so the serverless environment can install it from that absolute path.

Result passing: notebook ``dbutils.notebook.exit`` is unavailable to wheel tasks, so results go to
``{catalog}.{schema}.mcp_results`` (a UC volume) as ``<run_id>.json``. The app reads them via the
Files API (no SQL warehouse needed). On failure the entry point raises, so the job's result_state
becomes FAILED and the app surfaces the error from the run output.
"""

import argparse
import datetime
import io
import json
import logging
from collections.abc import Callable, Mapping
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from databricks.sdk import WorkspaceClient
from pyspark.sql import DataFrame, SparkSession

if TYPE_CHECKING:
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.profiler.profiler import DQProfile

from dqx_mcp_runner.config_compat import config_has_field, config_replace
from dqx_mcp_runner.naming import (
    IDENTIFIER_RE,
    PRINCIPAL_RE,
    output_schema_for_user,
    qualify_output,
    validate_identifier,
)
from dqx_mcp_runner.rule_summary import RuleCount, summarize_rule_counts
from dqx_mcp_runner.temp_views import (
    collect_temp_views,
    drop_temp_views,
    ensure_views_in_namespace,
    parse_ref_views,
    trusted_view_namespace,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dqx-mcp-runner")

# Keep in sync with the app's read-side cap; notebook_output's 5MB limit is gone (files have no
# such limit) but very large payloads are still unhelpful to an agent, so cap defensively.
_MAX_RESULT_BYTES = 4_500_000


def _make_json_safe(value: Any) -> Any:
    """Recursively convert non-JSON-serializable values (Decimal, datetime)."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _make_json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_make_json_safe(v) for v in value]
    return value


def _load_ref_dfs(spark: SparkSession, params: Mapping[str, object]) -> dict[str, DataFrame] | None:
    """Resolve server-generated reference views to DataFrames, or None when absent."""
    ref_views = parse_ref_views(params)
    if not ref_views:
        return None
    return {ref_name: spark.table(view_name) for ref_name, view_name in ref_views.items()}


def _check_engine(spark: SparkSession, ws: WorkspaceClient, ref_dfs: dict[str, DataFrame] | None) -> "DQEngine":
    """Build the engine for a check run, reading each check's *ref_table* from its reference view.

    Checks keep their *ref_table*, so their fingerprints and messages match the stored checks.
    The engine opts in to serving those reads from *ref_dfs*, which the server keyed by table name.
    """
    from databricks.labs.dqx.config import ExtraParams
    from databricks.labs.dqx.engine import DQEngine

    if not ref_dfs:
        return DQEngine(workspace_client=ws, spark=spark)
    if not config_has_field(ExtraParams(), "resolve_ref_tables_from_ref_dfs"):
        raise RuntimeError(
            "Reference-table checks need a DQX release with ExtraParams.resolve_ref_tables_from_ref_dfs, "
            "which the runner's installed DQX does not have. Upgrade the DQX version the runner installs."
        )
    return DQEngine(workspace_client=ws, spark=spark, extra_params=ExtraParams(resolve_ref_tables_from_ref_dfs=True))


def profile_table(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Profile a view and return summary stats + profiles."""
    from dataclasses import asdict

    from databricks.labs.dqx.config import InputConfig
    from databricks.labs.dqx.profiler.profiler import DQProfiler

    view_name = params["view_name"]
    columns = params.get("columns")
    options = params.get("options")

    profiler = DQProfiler(workspace_client=ws, spark=spark)
    summary_stats, profiles = profiler.profile_table(InputConfig(location=view_name), columns=columns, options=options)

    return {
        "summary_stats": _make_json_safe(summary_stats),
        "profiles": _make_json_safe([asdict(p) for p in profiles]),
    }


def _to_dq_profile(p: dict[str, Any]) -> "DQProfile":
    """Build a ``DQProfile`` from a caller-supplied profile dict, requiring ``name`` + ``column``.

    Raises a clear ``InvalidParameterError`` (not an opaque ``KeyError`` deep in the runner) when a
    required key is missing, so a malformed profile from the client produces an actionable message.
    """
    from databricks.labs.dqx.errors import InvalidParameterError
    from databricks.labs.dqx.profiler.profiler import DQProfile

    for key in ("name", "column"):
        if not p.get(key):
            raise InvalidParameterError(f"Profile is missing required key '{key}' (got keys: {sorted(p)}).")
    return DQProfile(
        name=p["name"],
        column=p["column"],
        description=p.get("description"),
        parameters=p.get("parameters"),
        filter=p.get("filter"),
    )


def generate_rules(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Generate DQX rules from profiling output."""
    from databricks.labs.dqx.profiler.generator import DQGenerator

    profiles = params["profiles"]
    criticality = params.get("criticality", "error")

    dq_profiles = [_to_dq_profile(p) for p in profiles]

    generator = DQGenerator(workspace_client=ws, spark=spark)
    rules = generator.generate_dq_rules(dq_profiles, criticality=criticality)
    return {
        "rules": _make_json_safe(rules),
        "count": len(rules),
        # Bounds/allowed-values in these rules come straight from the profiled data, so outliers or
        # dirty values (e.g. a negative age) become the rule's limits. Surface this so the caller
        # reviews them instead of enshrining bad data as the expectation.
        "note": (
            "Generated bounds (min/max) and allowed values are derived from the profiled data, "
            "including any outliers or dirty values. Review them against business expectations "
            "(or a data contract) before using these rules in production."
        ),
    }


def load_checks(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Load DQX checks from a storage backend (table, UC volume, or workspace file)."""
    from databricks.labs.dqx.checks_storage import ChecksStorageHandlerFactory
    from databricks.labs.dqx.engine import DQEngine

    location = params["location"]
    run_config_name = params.get("run_config_name", "default")

    engine = DQEngine(workspace_client=ws, spark=spark)
    _handler, config = ChecksStorageHandlerFactory(ws, spark).create_for_location(location, run_config_name)
    checks = engine.load_checks(config)
    return {"checks": _make_json_safe(checks), "count": len(checks), "location": location}


def save_checks(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Save DQX checks to the caller's private, per-user MCP output schema (a Delta table).

    Outputs are namespaced per caller (``dqx_mcp_<user>``, owned by the runner SP and granted only
    to that caller) instead of a caller-supplied destination — so the SP always writes where it is
    guaranteed to have permission, and there is no cross-user leak or name collision.
    """
    from databricks.labs.dqx.checks_storage import ChecksStorageHandlerFactory
    from databricks.labs.dqx.engine import DQEngine
    from databricks.labs.dqx.errors import InvalidParameterError

    checks = params["checks"]
    output_name = params["output_name"]
    run_config_name = params.get("run_config_name", "default")
    mode = params.get("mode", "append")
    catalog = params["catalog"]
    grant_to = params.get("grant_to")
    if not grant_to:
        raise InvalidParameterError("A caller identity is required to create your private output schema.")

    user_schema = output_schema_for_user(grant_to)
    _ensure_output_schema(spark, catalog, user_schema, grant_to)
    location = qualify_output(catalog, user_schema, output_name)

    engine = DQEngine(workspace_client=ws, spark=spark)
    _handler, config = ChecksStorageHandlerFactory(ws, spark).create_for_location(location, run_config_name)
    # Apply the write mode through a fresh copy — NOT attribute assignment, which bypasses
    # validation and silently no-ops on a config with no `mode`. The per-user output is always a
    # table backend, which declares `mode`; fail clearly if that ever isn't the case. Field lookup
    # and copy go through version-agnostic helpers so the pinned DQX release can be either a
    # pydantic-config or an older dataclass-config version.
    if config_has_field(config, "mode"):
        config = config_replace(config, mode=mode)
    else:
        raise InvalidParameterError(f"The checks backend for '{location}' does not support a write mode.")
    engine.save_checks(checks, config)

    granted_to = grant_to if _grant_table_access(spark, location, grant_to) else None
    return {
        "saved": True,
        "count": len(checks),
        "location": location,
        "output_schema": f"{catalog}.{user_schema}",
        "access_granted_to": granted_to,
    }


def apply_checks_and_save_to_table(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Apply checks to a view and persist results to the caller's private, per-user output schema.

    The output (and optional quarantine) tables are created in ``dqx_mcp_<user>`` — an SP-owned
    schema granted only to the calling user — instead of a caller-supplied FQN, so the SP writes
    only where it is guaranteed to have permission and users are isolated from each other.
    """
    from databricks.labs.dqx.config import InputConfig, OutputConfig
    from databricks.labs.dqx.errors import InvalidParameterError

    view_name = params["view_name"]
    checks = params["checks"]
    output_name = params["output_name"]
    quarantine_name = params.get("quarantine_name")
    mode = params.get("mode", "append")
    catalog = params["catalog"]
    grant_to = params.get("grant_to")
    if not grant_to:
        raise InvalidParameterError("A caller identity is required to create your private output schema.")
    ref_dfs = _load_ref_dfs(spark, params)
    engine = _check_engine(spark, ws, ref_dfs)

    user_schema = output_schema_for_user(grant_to)
    _ensure_output_schema(spark, catalog, user_schema, grant_to)
    output_table = qualify_output(catalog, user_schema, output_name)
    quarantine_table = qualify_output(catalog, user_schema, quarantine_name) if quarantine_name else None

    engine.apply_checks_by_metadata_and_save_in_table(
        input_config=InputConfig(location=view_name),
        output_config=OutputConfig(location=output_table, mode=mode),
        checks=checks,
        quarantine_config=OutputConfig(location=quarantine_table, mode=mode) if quarantine_table else None,
        ref_dfs=ref_dfs,
    )

    created_tables = [tbl for tbl in (output_table, quarantine_table) if tbl]
    granted_tables = [tbl for tbl in created_tables if _grant_table_access(spark, tbl, grant_to)]

    result = {"output_table": output_table, "output_rows": spark.table(output_table).count()}
    if quarantine_table:
        result["quarantine_table"] = quarantine_table
        result["quarantine_rows"] = spark.table(quarantine_table).count()
    result["output_schema"] = f"{catalog}.{user_schema}"
    # Only claim access was granted if EVERY created table was granted — a partial grant (e.g. output
    # succeeded, quarantine failed) must not report full access on a table the caller can't read.
    result["access_granted_to"] = grant_to if granted_tables == created_tables else None
    result["granted_tables"] = granted_tables
    return result


def generate_rules_from_contract(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Generate DQX rules from an ODCS data contract file (deterministic schema/quality rules)."""
    from databricks.labs.dqx.profiler.generator import DQGenerator

    contract_file = params["contract_file"]
    contract_format = params.get("contract_format", "odcs")
    process_text_rules = params.get("process_text_rules", False)
    default_criticality = params.get("default_criticality", "error")

    # The runner env installs the bare DQX wheel + [datacontract], not the [llm] extra (dspy). The
    # MCP tool is deterministic-only and never sets this; guard so a direct submission that sets it
    # fails clearly instead of with an opaque ImportError deep inside DQX.
    if process_text_rules:
        raise ValueError(
            "process_text_rules=True requires the DQX [llm] extra (dspy), which is not installed "
            "in the runner environment. Use process_text_rules=False, or add the [llm] extra to the "
            "runner environment in databricks.yml."
        )

    generator = DQGenerator(workspace_client=ws, spark=spark)
    rules = generator.generate_rules_from_contract(
        contract_file=contract_file,
        contract_format=contract_format,
        process_text_rules=process_text_rules,
        default_criticality=default_criticality,
    )
    return {"rules": _make_json_safe(rules), "count": len(rules)}


def run_checks(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Run DQX checks against a view."""
    view_name = params["view_name"]
    checks = params["checks"]
    sample_size = params.get("sample_size", 50)

    ref_dfs = _load_ref_dfs(spark, params)
    engine = _check_engine(spark, ws, ref_dfs)
    df = spark.table(view_name)
    valid_df, invalid_df = engine.apply_checks_by_metadata_and_split(df, checks, ref_dfs=ref_dfs)

    error_sample = [_make_json_safe(r.asDict(recursive=True)) for r in invalid_df.limit(sample_size).collect()]
    return {
        "total_rows": df.count(),
        "valid_rows": valid_df.count(),
        "invalid_rows": invalid_df.count(),
        "error_sample": error_sample,
        "rule_summary": _compute_rule_summary(invalid_df),
    }


def validate_checks(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """Validate a list of DQX check definitions for correctness."""
    from databricks.labs.dqx.engine import DQEngine

    status = DQEngine.validate_checks(params["checks"])
    return {"valid": not status.has_errors, "errors": status.errors}


def list_available_checks(spark: SparkSession, ws: WorkspaceClient, params: dict) -> dict:
    """List built-in DQX check functions with signatures and descriptions.

    An optional ``filter`` (case-insensitive substring) narrows the list by function name or
    description, so a caller can search (e.g. ``filter='regex'``) instead of scanning every entry.
    """
    import inspect

    from databricks.labs.dqx.checks_resolver import resolve_check_function
    from databricks.labs.dqx.rule import CHECK_FUNC_REGISTRY

    name_filter = (params.get("filter") or "").strip().lower()

    checks = []
    for name, func_type in sorted(CHECK_FUNC_REGISTRY.items()):
        func = resolve_check_function(name, fail_on_missing=False)
        if func is None:
            continue
        if name_filter and name_filter not in name.lower() and name_filter not in (inspect.getdoc(func) or "").lower():
            continue
        sig = inspect.signature(func)
        func_params = [
            {"name": p.name, "type": str(p.annotation) if p.annotation != inspect.Parameter.empty else "Any"}
            for p in sig.parameters.values()
        ]
        doc = inspect.getdoc(func) or ""
        checks.append(
            {
                "name": name,
                "type": func_type,
                "signature": f"{name}{sig}",
                "description": doc.split("\n")[0] if doc else "",
                "parameters": func_params,
            }
        )
    return {"checks": checks, "count": len(checks)}


def _count_entries_per_rule(invalid_df: DataFrame, col_name: str) -> list[RuleCount]:
    """Count the result entries in one result column per rule (fingerprint + name)."""
    import pyspark.sql.functions as F

    if col_name not in invalid_df.columns:
        return []
    exploded = invalid_df.select(F.explode(F.col(col_name)).alias("item"))
    grouped = exploded.groupBy(
        F.col("item.rule_fingerprint").alias("rule_fingerprint"), F.col("item.name").alias("rule_name")
    ).count()
    return [
        RuleCount(rule_fingerprint=row["rule_fingerprint"], rule_name=row["rule_name"], count=row["count"])
        for row in grouped.collect()
    ]


def _compute_rule_summary(invalid_df: DataFrame) -> list[dict[str, str | int]]:
    """Aggregate error/warning counts per rule, keyed by rule fingerprint (see rule_summary)."""
    return summarize_rule_counts(
        error_counts=_count_entries_per_rule(invalid_df, "_errors"),
        warning_counts=_count_entries_per_rule(invalid_df, "_warnings"),
    )


def _ensure_output_schema(spark: SparkSession, catalog: str, user_schema: str, grant_to: str) -> None:
    """Create the caller's SP-owned per-user output schema (idempotent) and grant them USE SCHEMA.

    The runner SP has CREATE SCHEMA on the catalog (a documented one-time grant applied by
    scripts/grant_catalog_prereqs.sh — the bundle cannot grant on a catalog it does not own), so it owns the schema
    it creates and can freely write the caller's outputs — no write pre-check needed. The caller is
    granted USE SCHEMA on ONLY their own schema, so users are isolated from each other's outputs.
    """
    validate_identifier(catalog, "catalog")
    validate_identifier(user_schema, "schema")
    schema_fqn = f"`{catalog}`.`{user_schema}`"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_fqn}")
    if grant_to and PRINCIPAL_RE.match(str(grant_to)):
        spark.sql(f"GRANT USE SCHEMA ON SCHEMA {schema_fqn} TO `{grant_to}`")
    elif grant_to:
        # The schema is created but we can't grant the caller — surface it (the result's
        # access_granted_to will be null) so a locked-out caller isn't left with a silent no-op.
        logger.warning(f"Not granting USE SCHEMA on {catalog}.{user_schema}: unexpected principal {grant_to!r}")
    logger.info(f"Ensured per-user output schema {catalog}.{user_schema}")


def _grant_table_access(spark: SparkSession, table_name: str, principal: str) -> bool:
    """Best-effort grant of ALL PRIVILEGES + MANAGE on a table to the calling user. Returns success."""
    if not principal or not table_name:
        return False
    if not PRINCIPAL_RE.match(str(principal)):
        logger.warning(f"Skipping grant: unexpected principal format {principal!r}")
        return False
    parts = str(table_name).split(".")
    if len(parts) != 3 or not all(IDENTIFIER_RE.match(p) for p in parts):
        logger.warning(f"Skipping grant: not a 3-part table name: {table_name!r}")
        return False
    fqn = ".".join(f"`{p}`" for p in parts)
    try:
        spark.sql(f"GRANT ALL PRIVILEGES, MANAGE ON TABLE {fqn} TO `{principal}`")
        logger.info(f"Granted ALL PRIVILEGES + MANAGE on {table_name} to {principal}")
        return True
    except Exception:
        logger.warning(f"Could not grant on {table_name} to {principal}", exc_info=True)
        return False


OPERATIONS = {
    "profile_table": profile_table,
    "generate_rules": generate_rules,
    "generate_rules_from_contract": generate_rules_from_contract,
    "load_checks": load_checks,
    "save_checks": save_checks,
    "run_checks": run_checks,
    "apply_checks_and_save_to_table": apply_checks_and_save_to_table,
    "validate_checks": validate_checks,
    "list_available_checks": list_available_checks,
}


def _results_volume_path(results_volume: str, run_id: str) -> str:
    """Full UC-volume file path for a run's result JSON."""
    return f"{results_volume.rstrip('/')}/{run_id}.json"


def _write_result(ws: WorkspaceClient, results_volume: str, run_id: str, result: dict) -> None:
    """Write the result JSON to the results volume, keyed by run id. Caps oversized payloads."""
    payload = json.dumps(result)
    if len(payload.encode("utf-8")) > _MAX_RESULT_BYTES:
        payload = json.dumps({"error": "Output too large (>4.5MB). Try reducing sample_size.", "truncated": True})
    path = _results_volume_path(results_volume, run_id)
    # files.upload expects a binary file-like object (it calls .seekable()), not raw bytes.
    ws.files.upload(path, io.BytesIO(payload.encode("utf-8")), overwrite=True)
    logger.info(f"Wrote result to {path} ({len(payload)} bytes)")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DQX MCP runner")
    parser.add_argument("--operation", required=True, help="DQX operation name")
    parser.add_argument("--params", default="{}", help="JSON parameters for the operation")
    parser.add_argument("--run-id", required=True, help="Job run id (result file key)")
    parser.add_argument("--results-volume", required=True, help="UC volume path for result files")
    return parser.parse_args(argv)


def _create_spark_session() -> SparkSession:
    return SparkSession.builder.getOrCreate()


def main(
    argv: list[str] | None = None,
    spark_factory: Callable[[], SparkSession] = _create_spark_session,
    workspace_client_factory: Callable[[], WorkspaceClient] = WorkspaceClient,
) -> None:
    """Run one operation and write its result file.

    *argv*, *spark_factory* and *workspace_client_factory* default to the production behaviour and
    exist so the entry point can be exercised without a real cluster.

    Startup failures that happen before a Spark session exists (invalid ``--params`` JSON, Spark
    cannot initialise) raise immediately: there is no session to clean up with. Once Spark is
    available, every later failure (workspace client, unknown operation, the operation itself,
    result write) still drops all of the run's temp views — the monitored view and its reference
    views — before the error propagates.
    """
    args = _parse_args(argv)
    operation = args.operation
    params = json.loads(args.params)
    if not isinstance(params, dict):
        raise ValueError("--params must be a JSON object.")
    logger.info(f"Running operation: {operation}, params keys: {list(params.keys())}")

    spark = spark_factory()

    # Anchor the views this run may read/drop to the namespace of the results volume the server
    # passed in (same server config as the view schema) rather than a caller-supplied allowlist.
    namespace = trusted_view_namespace(args.results_volume)
    temp_views = collect_temp_views(params)
    try:
        ws = workspace_client_factory()
        if operation not in OPERATIONS:
            raise ValueError(f"Unknown operation: {operation}. Valid: {list(OPERATIONS.keys())}")
        ensure_views_in_namespace(temp_views, namespace)
        result = OPERATIONS[operation](spark, ws, params)
        # Echo the source table name so the client knows which table the result is for.
        if isinstance(result, dict) and params.get("table_name") and "table_name" not in result:
            result["table_name"] = params["table_name"]
        _write_result(ws, args.results_volume, args.run_id, result)
        logger.info(f"Operation '{operation}' complete.")
    except Exception as e:
        # Do NOT write a result file — raising makes the job result_state FAILED, and the app
        # surfaces the error from the run output. Writing a success-shaped file would make the app
        # report the failed op as completed.
        logger.error(f"Operation '{operation}' failed: {e}", exc_info=True)
        raise
    finally:
        # Always drop every temp view this run owns, on success or failure.
        drop_temp_views(spark, temp_views, namespace)


if __name__ == "__main__":
    main()
