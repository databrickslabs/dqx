"""Live: incremental scans with tracked dataset checks fold to exactly what a full scan of the same version finds."""

import json
import os
import sys
import uuid
from collections.abc import Generator
from datetime import datetime, timezone
from pathlib import Path

import pytest
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from databricks_labs_dqx_app.backend.migrations import MIGRATIONS

_TASKS_SRC = Path(__file__).resolve().parents[2] / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

CHECKS = [
    {"name": "k_present", "criticality": "warn", "check": {"function": "is_not_null", "arguments": {"column": "k"}}},
    {"name": "k_unique", "criticality": "error", "check": {"function": "is_unique", "arguments": {"columns": ["k"]}}},
    {
        "name": "g_small",
        "criticality": "error",
        "check": {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "*", "aggr_type": "count", "group_by": ["g"], "limit": 2},
        },
    },
    {
        "name": "flagged_qty",
        "criticality": "warn",
        "filter": "flag",
        "check": {
            "function": "is_aggr_not_less_than",
            "arguments": {"column": "qty", "aggr_type": "sum", "limit": 3},
        },
    },
    {
        "name": "qty_max",
        "criticality": "error",
        "check": {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "qty", "aggr_type": "max", "limit": 100},
        },
    },
]
TRACKED = ["k_unique", "g_small", "flagged_qty"]

STEPS = [
    ("INSERT INTO {src} VALUES (7, 'x', 'A', 2, false)", "incremental", TRACKED, {1, 2}),
    (
        "UPDATE {src} SET g = 'D', k = CASE WHEN id = 7 THEN k ELSE NULL END WHERE id IN (4, 7)",
        "incremental",
        TRACKED,
        set(),
    ),
    ("DELETE FROM {src} WHERE id = 1", "incremental", TRACKED, set()),
    ("UPDATE {src} SET flag = false WHERE id IN (3, 4)", "global_verdict_changed", None, set()),
    ("INSERT INTO {src} VALUES (8, 'y', 'C', 9, false)", "incremental", ["k_unique", "g_small"], {2, 5, 6}),
]


@pytest.fixture
def spark(databricks_profile: str) -> SparkSession:
    """Provide a serverless Spark session, the compute the task runner uses."""
    return DatabricksSession.builder.profile(databricks_profile).serverless(True).getOrCreate()


@pytest.fixture
def runner():
    import dqx_task_runner.runner as r

    return r


@pytest.fixture
def scan_schema(spark: SparkSession) -> Generator[tuple[str, str], None, None]:
    """A fresh schema with the app's Delta tables, dropped afterwards."""
    catalog = os.environ.get("DQX_TEST_CATALOG", "").strip()
    if not catalog:
        pytest.skip("Set DQX_TEST_CATALOG to a catalog the test profile can create schemas in.")
    schema = f"dqx_incremental_{uuid.uuid4().hex[:10]}"
    spark.sql(f"CREATE SCHEMA `{catalog}`.`{schema}`")
    try:
        for migration in MIGRATIONS:
            for statement in migration.sql_template.split(";"):
                if statement.strip():
                    spark.sql(statement.replace("{catalog}.{schema}", f"`{catalog}`.`{schema}`"))
        yield catalog, schema
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS `{catalog}`.`{schema}` CASCADE")


def _latest_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"])


def _scan(
    runner, spark, ws, schema, src, run_id, version, *, mode, base=None, row_key=("id",), checks=None, threshold=None
):
    catalog, name = schema
    view = f"`{catalog}`.`{name}`.src_at_{run_id.replace('-', '_')}"
    spark.sql(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM {src} VERSION AS OF {version}")
    scan = {
        "mode": mode,
        "end_version": version,
        "row_key": list(row_key),
        "reference_time": datetime.now(timezone.utc).isoformat(),
        "schema_hash": "h",
        "fallback_reason": None if mode == "incremental" else "no_base_run",
    }
    if base is not None:
        changes = f"`{catalog}`.`{name}`.src_changes_{run_id.replace('-', '_')}"
        spark.sql(f"CREATE OR REPLACE VIEW {changes} AS SELECT * FROM table_changes('{src}', {base[1] + 1}, {version})")
        scan.update(base_run_id=base[0], start_version=base[1] + 1, base_state=base[2], changes_view_fqn=changes)
    if threshold is not None:
        scan["uncertainty_threshold"] = threshold
    config = {
        "checks": checks or CHECKS,
        "source_table_fqn": src,
        "sample_size": 0,
        "run_type": "scheduled",
        "scan": scan,
    }
    runner._run_scan(
        spark, ws, view, config, catalog, name, run_id, "it@example.com", run_type="scheduled", custom_metrics=[]
    )
    return view


def _run_row(spark, schema, run_id):
    catalog, name = schema
    return spark.table(f"`{catalog}`.`{name}`.dq_validation_runs").where(F.col("run_id") == run_id).collect()[0]


def _check_counts(spark, schema, run_id):
    catalog, name = schema
    row = (
        spark.table(f"`{catalog}`.`{name}`.dq_metrics")
        .where((F.col("run_id") == run_id) & (F.col("metric_name") == "check_metrics"))
        .collect()[0]
    )
    return {
        e["check_name"]: (e["error_count"], e["warning_count"], e["checked_count"])
        for e in json.loads(row["metric_value"])
    }


def _quarantined_ids(spark, schema, run_id):
    catalog, name = schema
    rows = (
        spark.table(f"`{catalog}`.`{name}`.dq_quarantine_records")
        .where(F.col("run_id") == run_id)
        .select(F.expr("row_data:id::int").alias("id"))
        .collect()
    )
    return {row["id"] for row in rows}


def _rows(df):
    return {tuple(tuple(v) if isinstance(v, list) else v for v in row) for row in df.collect()}


def _expected_state(runner, spark, ws, schema, view, checks=None):
    from databricks.labs.dqx.engine import DQEngine

    catalog, name = schema
    full_df = spark.table(view)
    config = {
        "checks": checks or CHECKS,
        "source_table_fqn": "x",
        "scan": {"reference_time": "2026-01-01T00:00:00+00:00", "end_version": 0, "row_key": ["id"]},
    }
    ctx = runner._ScanContext(spark, ws, config, catalog, name, "expected", "x", [], schema=full_df.schema)
    checked = DQEngine(workspace_client=ws, spark=spark).apply_checks(full_df, ctx.rules)
    rows = ctx.state_rows(checked).select(
        "row_key", F.array_sort("errors"), F.array_sort("warnings"), F.array_sort("evaluated")
    )
    datasets = ctx.initial_dataset_state(full_df).select("check_name", "group_key", "item", "count", "sum")
    return _rows(rows), _rows(datasets)


def _stored_state(spark, schema, src):
    catalog, name = schema
    rows = (
        spark.table(f"`{catalog}`.`{name}`.dq_row_results")
        .where((F.col("table_fqn") == src) & (F.col("row_key") != "__dqx_state__"))
        .select("row_key", F.array_sort("errors"), F.array_sort("warnings"), F.array_sort("evaluated"))
    )
    datasets = (
        spark.table(f"`{catalog}`.`{name}`.dq_dataset_check_state")
        .where((F.col("table_fqn") == src) & (F.col("check_name") != "__dqx_state__"))
        .select("check_name", "group_key", "item", "count", "sum")
    )
    return _rows(rows), _rows(datasets)


def test_incremental_scans_with_dataset_checks_match_full_scans(runner, spark, ws: WorkspaceClient, scan_schema):
    catalog, name = scan_schema
    src = f"`{catalog}`.`{name}`.src"
    spark.sql(
        f"CREATE TABLE {src} (id INT, k STRING, g STRING, qty INT, flag BOOLEAN) "
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    )
    spark.sql(
        f"INSERT INTO {src} VALUES (1, 'x', 'A', 1, true), (2, 'y', 'A', 2, false), (3, NULL, 'B', 3, true), "
        "(4, 'z', 'B', 4, true), (5, 'w', 'C', 5, false), (6, 'v', 'C', 1, true)"
    )
    source_fqn = src.replace("`", "")
    version = _latest_version(spark, src)
    _scan(runner, spark, ws, scan_schema, source_fqn, "run-0", version, mode="full")
    base = ("run-0", version, _run_row(spark, scan_schema, "run-0")["scan_state_json"])
    assert base[2] is not None

    for index, (statement, expected, incremental_checks, newly_failing) in enumerate(STEPS, start=1):
        spark.sql(statement.format(src=src))
        version = _latest_version(spark, src)
        run_id = f"run-{index}"
        view = _scan(runner, spark, ws, scan_schema, source_fqn, run_id, version, mode="incremental", base=base)
        _scan(runner, spark, ws, scan_schema, source_fqn, f"full-{index}", version, mode="full", row_key=())

        run, full = _run_row(spark, scan_schema, run_id), _run_row(spark, scan_schema, f"full-{index}")
        if expected == "incremental":
            assert (run["scan_mode"], run["fallback_reason"]) == ("incremental", None), statement
            modes = json.loads(run["dataset_check_modes"])
            assert modes["incremental"] == incremental_checks
            assert sorted(modes["full_table"]) == sorted({*TRACKED, "qty_max"} - set(incremental_checks))
            assert newly_failing <= _quarantined_ids(spark, scan_schema, run_id)
        else:
            assert (run["scan_mode"], run["fallback_reason"]) == ("full", expected), statement
        for column in ("total_rows", "valid_rows", "error_rows", "warning_rows"):
            assert run[column] == full[column], f"{column} after {statement}"
        assert _check_counts(spark, scan_schema, run_id) == _check_counts(spark, scan_schema, f"full-{index}")
        assert _stored_state(spark, scan_schema, source_fqn) == _expected_state(runner, spark, ws, scan_schema, view)
        base = (run_id, version, run["scan_state_json"])
        assert base[2] is not None


SKETCH_CHECKS = [
    {
        "name": "v_median",
        "criticality": "error",
        "check": {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "v", "aggr_type": "median", "group_by": ["g"], "limit": 50},
        },
    },
    {
        "name": "v_distinct",
        "criticality": "warn",
        "check": {
            "function": "is_aggr_not_less_than",
            "arguments": {"column": "v", "aggr_type": "count_distinct", "limit": 10},
        },
    },
]
SKETCHED = ["v_median", "v_distinct"]

SKETCH_STEPS = [
    ("INSERT INTO {src} VALUES (11, 'A', 6), (12, 'B', 105)", [], {12}),
    ("INSERT INTO {src} VALUES (13, 'C', 49), (14, 'C', 51)", ["v_median"], {6, 7, 8, 9, 10, 12}),
    ("DELETE FROM {src} WHERE id <= 5", ["v_median", "v_distinct"], {6, 7, 8, 9, 10, 11, 12, 13, 14}),
    ("INSERT INTO {src} VALUES (15, 'A', 6), (16, 'A', 6)", [], {15, 16}),
]


def _comparable(state):
    rows, datasets = state
    return rows, {row for row in datasets if row[2] in ("rows", "value") and row[3] != 0}


def _sketch_table(spark, schema) -> tuple[str, str]:
    catalog, name = schema
    src = f"`{catalog}`.`{name}`.sketch_src"
    spark.sql(f"CREATE TABLE {src} (id INT, g STRING, v INT) TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    values = (
        ", ".join(f"({i}, 'A', {i})" for i in range(1, 6))
        + ", "
        + ", ".join(f"({i}, 'B', {94 + i})" for i in range(6, 11))
    )
    spark.sql(f"INSERT INTO {src} VALUES {values}")
    return src, src.replace("`", "")


def _full_baseline(runner, spark, ws, schema, src, source_fqn, checks, threshold=None):
    version = _latest_version(spark, src)
    _scan(runner, spark, ws, schema, source_fqn, "s-0", version, mode="full", checks=checks, threshold=threshold)
    return ("s-0", version, _run_row(spark, schema, "s-0")["scan_state_json"])


def test_sketch_checks_fold_like_full_scans_and_rerun_when_uncertain(runner, spark, ws: WorkspaceClient, scan_schema):
    src, source_fqn = _sketch_table(spark, scan_schema)
    base = _full_baseline(runner, spark, ws, scan_schema, src, source_fqn, SKETCH_CHECKS)

    for index, (statement, uncertain, quarantined) in enumerate(SKETCH_STEPS, start=1):
        spark.sql(statement.format(src=src))
        version = _latest_version(spark, src)
        run_id, full_id = f"s-{index}", f"s-full-{index}"
        view = _scan(
            runner,
            spark,
            ws,
            scan_schema,
            source_fqn,
            run_id,
            version,
            mode="incremental",
            base=base,
            checks=SKETCH_CHECKS,
        )
        _scan(
            runner, spark, ws, scan_schema, source_fqn, full_id, version, mode="full", row_key=(), checks=SKETCH_CHECKS
        )

        run, full = _run_row(spark, scan_schema, run_id), _run_row(spark, scan_schema, full_id)
        assert (run["scan_mode"], run["fallback_reason"]) == ("incremental", None), statement
        modes = json.loads(run["dataset_check_modes"])
        assert modes["uncertain"] == uncertain, statement
        assert modes["approximate"] == [name for name in SKETCHED if name not in uncertain], statement
        assert set(uncertain) <= set(modes["full_table"])
        assert quarantined <= _quarantined_ids(spark, scan_schema, run_id), statement
        for column in ("total_rows", "valid_rows", "error_rows", "warning_rows"):
            assert run[column] == full[column], f"{column} after {statement}"
        assert _check_counts(spark, scan_schema, run_id) == _check_counts(spark, scan_schema, full_id)
        assert _comparable(_stored_state(spark, scan_schema, source_fqn)) == _comparable(
            _expected_state(runner, spark, ws, scan_schema, view, SKETCH_CHECKS)
        )
        base = (run_id, version, run["scan_state_json"])


def test_sketch_checks_are_rerun_in_full_without_the_sketch_functions(
    runner, spark, ws: WorkspaceClient, scan_schema, monkeypatch
):
    import databricks.labs.dqx.incremental.operators as operators

    monkeypatch.setattr(operators, "sketch_functions_available", lambda _spark: False)
    src, source_fqn = _sketch_table(spark, scan_schema)
    base = _full_baseline(runner, spark, ws, scan_schema, src, source_fqn, SKETCH_CHECKS)
    spark.sql(f"INSERT INTO {src} VALUES (11, 'A', 6)")
    version = _latest_version(spark, src)
    _scan(
        runner, spark, ws, scan_schema, source_fqn, "n-1", version, mode="incremental", base=base, checks=SKETCH_CHECKS
    )
    _scan(runner, spark, ws, scan_schema, source_fqn, "n-full", version, mode="full", row_key=(), checks=SKETCH_CHECKS)
    run = _run_row(spark, scan_schema, "n-1")
    assert run["scan_mode"] == "incremental"
    assert json.loads(run["dataset_check_modes"]) == {
        "incremental": [],
        "full_table": SKETCHED,
        "approximate": [],
        "uncertain": [],
    }
    assert _check_counts(spark, scan_schema, "n-1") == _check_counts(spark, scan_schema, "n-full")


THRESHOLD_CHECKS = [
    {
        "name": "v_median",
        "criticality": "error",
        "check": {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "v", "aggr_type": "median", "limit": 540},
        },
    }
]


@pytest.mark.parametrize("threshold, uncertain", [(0.0, ["v_median"]), (1.0, [])])
def test_the_uncertainty_threshold_decides_when_an_estimated_verdict_reruns(
    runner, spark, ws: WorkspaceClient, scan_schema, threshold, uncertain
):
    catalog, name = scan_schema
    src = f"`{catalog}`.`{name}`.wide_src"
    spark.sql(
        f"CREATE TABLE {src} TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') AS SELECT CAST(id AS INT) AS id, id AS v FROM range(1000)"
    )
    source_fqn = src.replace("`", "")
    base = _full_baseline(runner, spark, ws, scan_schema, src, source_fqn, THRESHOLD_CHECKS)
    spark.sql(f"INSERT INTO {src} VALUES (1000, 1000)")
    version = _latest_version(spark, src)
    _scan(
        runner,
        spark,
        ws,
        scan_schema,
        source_fqn,
        "t-1",
        version,
        mode="incremental",
        base=base,
        checks=THRESHOLD_CHECKS,
        threshold=threshold,
    )
    run = _run_row(spark, scan_schema, "t-1")
    assert run["scan_mode"] == "incremental"
    modes = json.loads(run["dataset_check_modes"])
    assert modes["uncertain"] == uncertain
    assert modes["approximate"] == ([] if uncertain else ["v_median"])
    entry = next(e for e in json.loads(_metric(spark, scan_schema, "t-1")) if e["check_name"] == "v_median")
    assert entry.get("approximate", False) is not bool(uncertain)


def _metric(spark, schema, run_id, metric="check_metrics"):
    catalog, name = schema
    return (
        spark.table(f"`{catalog}`.`{name}`.dq_metrics")
        .where((F.col("run_id") == run_id) & (F.col("metric_name") == metric))
        .collect()[0]["metric_value"]
    )
