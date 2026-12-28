"""Live run of the task runner: run provenance reaches the results without changing fingerprints.

Studio sends ``run_mode`` / ``binding_version`` in the job config as ``run_labels``. The runner hands
them to the engine as engine-level ``user_metadata`` and merges them into the run-level metrics map.
They must NOT enter a rule's fingerprint, or run-time fingerprints stop matching the rules catalog.

Runs the runner's real entrypoint against a temporary schema (migrated with Studio's Delta
migrations) and reads the results back. Needs:

- ``DQX_TEST_CATALOG``: a catalog the profile may create a temporary schema in.
- ``DQX_TEST_WAREHOUSE_ID``: a SQL warehouse for the migrations and the result queries.
- ``DATABRICKS_SERVERLESS_COMPUTE_ID``: serverless compute for the runner's Spark session.
"""

import json
import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import pytest
from databricks.labs.dqx.rule import compute_rule_fingerprint
from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from databricks_labs_dqx_app.backend.migrations import MigrationRunner
from databricks_labs_dqx_app.backend.services.binding_run_service import RUN_LABELS_CONFIG_KEY
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor

_TASKS_SRC = Path(__file__).resolve().parents[2] / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

_RUN_LABELS = {"run_mode": "published", "binding_version": "2"}
_CHECKS = [
    {
        "name": "id_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        "user_metadata": {"registry_rule_id": "rule-a", "weight": "3"},
    }
]


@dataclass(frozen=True)
class MigratedSchema:
    """A temporary schema holding Studio's analytical tables and a small source table."""

    executor: SqlExecutor
    catalog: str
    schema: str

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


@pytest.fixture
def migrated_schema(
    ws: WorkspaceClient,
    spark: SparkSession,
    make_setup_schema: Callable[..., str],
    make_random: Callable[[int], str],
) -> MigratedSchema:
    # *spark* starts the Databricks Connect session the runner's ``SparkSession.builder.getOrCreate()``
    # then reuses; on a job cluster that session already exists.
    catalog = os.environ.get("DQX_TEST_CATALOG", "").strip()
    warehouse_id = os.environ.get("DQX_TEST_WAREHOUSE_ID", "").strip()
    if not catalog or not warehouse_id:
        pytest.skip("Set DQX_TEST_CATALOG and DQX_TEST_WAREHOUSE_ID to run the live runner test.")
    schema = f"dqx_runner_{make_random(8).lower()}"
    make_setup_schema(catalog=catalog, schema=schema)
    executor = SqlExecutor(ws, warehouse_id, catalog, schema)
    MigrationRunner(executor).run_all()
    # One valid row and one row that fails the is_not_null check.
    spark.sql(f"CREATE TABLE {catalog}.{schema}.src_orders AS SELECT * FROM VALUES (1), (CAST(NULL AS INT)) AS t(id)")
    return MigratedSchema(executor=executor, catalog=catalog, schema=schema)


def _run_runner(monkeypatch: pytest.MonkeyPatch, target: MigratedSchema, run_id: str, config: dict) -> None:
    import dqx_task_runner.runner as runner

    argv = [
        "runner",
        "--task_type",
        "dryrun",
        "--view_fqn",
        target.table("src_orders"),
        "--result_catalog",
        target.catalog,
        "--result_schema",
        target.schema,
        "--config_json",
        json.dumps(config),
        "--run_id",
        run_id,
        "--requesting_user",
        "tester@example.com",
    ]
    monkeypatch.setattr(sys, "argv", argv)
    runner.main()


def _config(run_labels: dict[str, str]) -> dict:
    # The key comes from the submitting side, so a rename there that the runner misses fails this test.
    return {
        "checks": _CHECKS,
        "source_table_fqn": "main.sales.orders",
        "sample_size": 0,
        "run_type": "dryrun",
        RUN_LABELS_CONFIG_KEY: run_labels,
    }


def test_run_labels_reach_results_without_changing_fingerprints(monkeypatch, migrated_schema):
    run_id = uuid4().hex[:16]

    _run_runner(monkeypatch, migrated_schema, run_id, _config(_RUN_LABELS))

    executor = migrated_schema.executor
    metrics = executor.query(
        "SELECT DISTINCT user_metadata['run_mode'], user_metadata['binding_version'] "
        f"FROM {migrated_schema.table('dq_metrics')} WHERE run_id = '{run_id}'"
    )
    assert metrics == [["published", "2"]]

    [error_entry] = executor.query(
        "SELECT variant_get(errors, '$[0].rule_fingerprint', 'string'), "
        "variant_get(errors, '$[0].rule_set_fingerprint', 'string'), "
        "variant_get(errors, '$[0].user_metadata.run_mode', 'string'), "
        "variant_get(errors, '$[0].user_metadata.binding_version', 'string'), "
        "variant_get(errors, '$[0].user_metadata.registry_rule_id', 'string') "
        f"FROM {migrated_schema.table('dq_quarantine_records')} WHERE run_id = '{run_id}'"
    )
    assert error_entry == [
        compute_rule_fingerprint(_CHECKS[0]),
        compute_rule_set_fingerprint_by_metadata(_CHECKS),
        "published",
        "2",
        "rule-a",
    ]

    [run] = executor.query(
        f"SELECT status, rule_set_fingerprint FROM {migrated_schema.table('dq_validation_runs')} "
        f"WHERE run_id = '{run_id}'"
    )
    assert run == ["SUCCESS", compute_rule_set_fingerprint_by_metadata(_CHECKS)]


def test_draft_and_published_runs_share_rule_fingerprints(monkeypatch, migrated_schema):
    """Runs that differ only in provenance labels fingerprint their rules identically."""
    published_id, draft_id = uuid4().hex[:16], uuid4().hex[:16]

    _run_runner(monkeypatch, migrated_schema, published_id, _config(_RUN_LABELS))
    _run_runner(monkeypatch, migrated_schema, draft_id, _config({"run_mode": "draft"}))

    # Each run carries its own label, so the equal fingerprints below are not just labels being ignored.
    draft_metrics = migrated_schema.executor.query(
        "SELECT DISTINCT user_metadata['run_mode'] "
        f"FROM {migrated_schema.table('dq_metrics')} WHERE run_id = '{draft_id}'"
    )
    assert draft_metrics == [["draft"]]

    rows = migrated_schema.executor.query(
        "SELECT run_id, variant_get(errors, '$[0].rule_fingerprint', 'string'), "
        "variant_get(errors, '$[0].rule_set_fingerprint', 'string') "
        f"FROM {migrated_schema.table('dq_quarantine_records')} "
        f"WHERE run_id IN ('{published_id}', '{draft_id}')"
    )
    fingerprints = {run_id: (rule_fp, set_fp) for run_id, rule_fp, set_fp in rows}
    assert set(fingerprints) == {published_id, draft_id}
    assert fingerprints[published_id] == fingerprints[draft_id]
