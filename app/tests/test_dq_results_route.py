"""Unit tests for ``backend.routes.v1.dq_results``.

Follows ``test_dq_score_route.py``'s convention: a minimal FastAPI app
with just the router under test and ``dependency_overrides`` for the
SQL/auth seams (spec-bound autospecs, no live workspace).

The aggregation math itself is pinned in ``test_dq_results_service.py``;
these tests pin the SQL statements, the catalog gating per endpoint, the
AS-OF-RUN attribution wiring (severity/dimension/columns/rule id read
off the view rows and the failure structs' own frozen user_metadata —
never a live join to the binding's current rule metadata), and — for the
filtered failed-rows endpoint — the Task 7 security-invariant ORDER
(OBO self-check first, fine-grained suppression second, SP fetch last).
"""

import json
from unittest.mock import MagicMock, create_autospec

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import ColumnInfo, ColumnMask, TableInfo, TableRowFilter
from fastapi import FastAPI
from fastapi.testclient import TestClient

from databricks_labs_dqx_app.backend.common.authorization import UserRole, get_user_email
from databricks_labs_dqx_app.backend.dependencies import (
    get_app_settings_service,
    get_apply_rules_service,
    get_conf,
    get_data_product_service,
    get_entitlement_service,
    get_monitored_table_service,
    get_monitored_table_uc_tags,
    get_obo_ws,
    get_preview_sql_executor,
    get_registry_service,
    get_run_set_service,
    get_scheduler_wake_marker,
    get_score_cache_service,
    get_sp_sql_executor,
    get_table_uc_tags,
    get_table_uc_tags_for_tag_filter,
    get_user_catalog_names,
    get_user_role,
)
from databricks_labs_dqx_app.backend.registry_models import AppliedRule, MonitoredTable
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.apply_rules_service import ApplyRulesService
from databricks_labs_dqx_app.backend.services.data_product_service import (
    DataProductDetail,
    DataProductMemberDetail,
    DataProductService,
)
from databricks_labs_dqx_app.backend.services.entitlement_service import EntitlementService
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.services.scheduler_wake import SchedulerWakeMarker
from databricks_labs_dqx_app.backend.services.run_sets import RunSetService
from databricks_labs_dqx_app.backend.tag_ids import CurrentTableTags
from databricks_labs_dqx_app.backend.services.monitored_table_service import (
    MonitoredTableDetail,
    MonitoredTableService,
    TableUniverseRow,
)
from databricks_labs_dqx_app.backend.services.score_cache_service import ScoreCacheService
from databricks_labs_dqx_app.backend.services.score_view_service import (
    ASOF_VIEW_NAME,
    METRIC_VIEW_NAME,
    SHAPING_VIEW_NAME,
)
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor

ACCESSIBLE_CATALOGS = frozenset({"main", "dev"})
FQN = "main.sales.orders"
PLAIN_TABLE = TableInfo(row_filter=None, columns=[ColumnInfo(name="id"), ColumnInfo(name="amount")])


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def sql_mock(sql_executor_mock: MagicMock) -> MagicMock:
    sql_executor_mock.query_dicts.return_value = []
    return sql_executor_mock


@pytest.fixture
def monitored_tables_mock() -> MagicMock:
    mock = create_autospec(MonitoredTableService, instance=True)
    mock.get.return_value = None
    mock.get_by_table_fqn.return_value = None
    mock.get_binding_ids_by_table_fqn.return_value = {}
    return mock


@pytest.fixture
def apply_rules_mock() -> MagicMock:
    mock = create_autospec(ApplyRulesService, instance=True)
    mock.list_bindings_for_rule.return_value = []
    mock.list_applied.return_value = []
    return mock


@pytest.fixture
def registry_mock() -> MagicMock:
    """Registry service — no rules resolved by default (no registry-default
    thresholds, so breach resolution falls back to the admin default)."""
    mock = create_autospec(RegistryService, instance=True)
    mock.get_rules_many.return_value = {}
    return mock


@pytest.fixture
def data_products_mock() -> MagicMock:
    mock = create_autospec(DataProductService, instance=True)
    mock.get.return_value = None
    mock.member_fqns.return_value = set()
    return mock


@pytest.fixture
def app_settings_mock() -> MagicMock:
    mock = create_autospec(AppSettingsService, instance=True)
    mock.get_label_definitions.return_value = []
    mock.get_default_pass_threshold.return_value = 70
    return mock


@pytest.fixture
def obo_sql_mock() -> MagicMock:
    """OBO preview executor — the SELECT self-check passes by default."""
    mock = create_autospec(SqlExecutor, instance=True)
    mock.query.return_value = []
    return mock


@pytest.fixture
def obo_ws_mock() -> MagicMock:
    """OBO WorkspaceClient — no fine-grained controls by default."""
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.tables.get.return_value = PLAIN_TABLE
    return ws


@pytest.fixture
def score_cache_mock() -> MagicMock:
    mock = create_autospec(ScoreCacheService, instance=True)
    mock.refresh_all_for_tables.return_value = (0, 0)
    return mock


@pytest.fixture
def entitlement_mock() -> MagicMock:
    """Entitlement cache (P4.1 piggyback) — the record upsert is best-effort."""
    mock = create_autospec(EntitlementService, instance=True)
    mock.record_entitlement.return_value = True
    return mock


@pytest.fixture
def wake_mock() -> MagicMock:
    return create_autospec(SchedulerWakeMarker, instance=True)


@pytest.fixture
def run_sets_mock() -> MagicMock:
    """Run-set service — no run-set membership by default (runs stay
    unconsolidated: each its own batch via COALESCE)."""
    mock = create_autospec(RunSetService, instance=True)
    mock.run_set_ids_by_run_id.return_value = {}
    return mock


USER_EMAIL = "viewer@example.com"


@pytest.fixture
def uc_tags() -> dict[str, CurrentTableTags]:
    """Current Unity Catalog tags by table FQN, as the Results dependency returns them; none by default."""
    return {}


@pytest.fixture
def client(
    sql_mock,
    monitored_tables_mock,
    apply_rules_mock,
    registry_mock,
    data_products_mock,
    app_settings_mock,
    obo_sql_mock,
    obo_ws_mock,
    score_cache_mock,
    entitlement_mock,
    run_sets_mock,
    wake_mock,
    uc_tags,
    app_config,
) -> TestClient:
    from databricks_labs_dqx_app.backend.routes.v1.dq_results import router

    app = FastAPI()
    app.include_router(router, prefix="/api/v1/dq-results")
    app.dependency_overrides[get_sp_sql_executor] = lambda: sql_mock
    app.dependency_overrides[get_conf] = lambda: app_config
    app.dependency_overrides[get_user_catalog_names] = lambda: ACCESSIBLE_CATALOGS
    app.dependency_overrides[get_user_role] = lambda: UserRole.VIEWER
    app.dependency_overrides[get_user_email] = lambda: USER_EMAIL
    app.dependency_overrides[get_monitored_table_service] = lambda: monitored_tables_mock
    app.dependency_overrides[get_apply_rules_service] = lambda: apply_rules_mock
    app.dependency_overrides[get_registry_service] = lambda: registry_mock
    app.dependency_overrides[get_data_product_service] = lambda: data_products_mock
    app.dependency_overrides[get_app_settings_service] = lambda: app_settings_mock
    app.dependency_overrides[get_preview_sql_executor] = lambda: obo_sql_mock
    app.dependency_overrides[get_obo_ws] = lambda: obo_ws_mock
    app.dependency_overrides[get_score_cache_service] = lambda: score_cache_mock
    app.dependency_overrides[get_entitlement_service] = lambda: entitlement_mock
    app.dependency_overrides[get_run_set_service] = lambda: run_sets_mock
    app.dependency_overrides[get_scheduler_wake_marker] = lambda: wake_mock
    app.dependency_overrides[get_monitored_table_uc_tags] = lambda: uc_tags
    app.dependency_overrides[get_table_uc_tags] = lambda table_fqn: uc_tags.get(table_fqn, CurrentTableTags())
    app.dependency_overrides[get_table_uc_tags_for_tag_filter] = lambda table_fqn: uc_tags.get(
        table_fqn, CurrentTableTags()
    )
    return TestClient(app)


# ---------------------------------------------------------------------------
# Row/detail builders
# ---------------------------------------------------------------------------


def check_row(
    check: str = "c1",
    errors: int | None = 0,
    warnings: int | None = 0,
    total: int | None = 100,
    run_id: str = "r1",
    run_date: str = "2026-07-01 00:00:00",
    fqn: str = FQN,
    severity: str | None = None,
    dimension: str | None = None,
    rule_id: str | None = None,
    columns: list[str] | None = None,
    pass_threshold: int | None = None,
    evaluated: int | None = None,
    granularity: str | None = None,
    tags: dict[str, str] | None = None,
) -> dict[str, str | None]:
    """One v_dq_check_results row, Statement-Execution shaped (all strings).

    *evaluated* is the check's ``evaluated_row_count`` (the rows its filter
    selected); None leaves it out, the legacy shape.

    The attribution columns (severity/dimension/registry_rule_id/columns)
    are the AS-OF-RUN values the view parsed out of the run's frozen
    ``checks_json`` — NULL for legacy/untagged runs. ``pass_threshold`` is
    the per-run threshold frozen alongside them (NULL for legacy runs).
    """
    return {
        "input_location": fqn,
        "run_id": run_id,
        "run_date": run_date,
        "check_name": check,
        "error_count": None if errors is None else str(errors),
        "warning_count": None if warnings is None else str(warnings),
        "input_row_count": None if total is None else str(total),
        "severity": severity,
        "dimension": dimension,
        "registry_rule_id": rule_id,
        "columns_json": None if columns is None else json.dumps(columns),
        "pass_threshold": None if pass_threshold is None else str(pass_threshold),
        "check_granularity": granularity,
        "tags_json": None if tags is None else json.dumps(tags),
        **({} if evaluated is None else {"evaluated_row_count": str(evaluated)}),
    }


def metrics_row(fqn: str, run_id: str, input_rows: int | None, valid_rows: int | None) -> dict[str, str | None]:
    return {
        "input_location": fqn,
        "run_id": run_id,
        "input_rows": None if input_rows is None else str(input_rows),
        "valid_rows": None if valid_rows is None else str(valid_rows),
    }


def runs_row(
    run_id: str = "r1",
    run_ts: str = "2026-07-01 00:00:00",
    pass_rate: float | None = 0.9,
    failed: int | None = 10,
    total: int | None = 100,
    run_mode: str | None = "published",
    table_failed: int | None = None,
    table_total: int | None = None,
) -> dict[str, str | None]:
    return {
        "run_id": run_id,
        "run_ts": run_ts,
        "pass_rate": None if pass_rate is None else str(pass_rate),
        "failed_tests": None if failed is None else str(failed),
        "total_tests": None if total is None else str(total),
        "table_failed_tests": None if table_failed is None else str(table_failed),
        "table_total_tests": None if table_total is None else str(table_total),
        "run_mode": run_mode,
    }


def sql_dispatch(
    sql_mock: MagicMock,
    *,
    check_rows: list[dict[str, str | None]] | None = None,
    metrics_rows: list[dict[str, str | None]] | None = None,
    runs_rows: list[dict[str, str | None]] | None = None,
    quarantine_rows: list[dict[str, str | None]] | None = None,
    asof_rows: list[dict[str, str | None]] | None = None,
) -> None:
    """Route each SP query to its canned result by the statement's target.

    *asof_rows* feeds the ``v_dq_check_results_asof`` fetch (rows in the
    same Statement-Execution shape, with ``run_date`` standing in for the
    aliased ``as_of_time``); it defaults to *check_rows* — a valid
    degenerate expansion whenever every fixture table has a single run.
    """

    def dispatch(stmt: str, **_kwargs: object) -> list[dict[str, str | None]]:
        # Quarantine first: its published-run subselect references the
        # shaping view inside the same statement. The as-of view before the
        # shaping view: its name CONTAINS the shaping view's name.
        if "dq_quarantine_records" in stmt:
            return quarantine_rows or []
        if ASOF_VIEW_NAME in stmt:
            return asof_rows if asof_rows is not None else (check_rows or [])
        if SHAPING_VIEW_NAME in stmt:
            return check_rows or []
        if METRIC_VIEW_NAME in stmt:
            return runs_rows or []
        if "dq_metrics" in stmt:
            return metrics_rows or []
        raise AssertionError(f"Unexpected statement: {stmt}")

    sql_mock.query_dicts.side_effect = dispatch


def binding_detail(binding_id: str, fqn: str) -> MonitoredTableDetail:
    # Applied-rule summaries are deliberately absent: since P2.1b the
    # dq-results paths never read the binding's current rule metadata —
    # bindings only resolve ids to tables (runs picker, rule scoping).
    return MonitoredTableDetail(table=MonitoredTable(binding_id=binding_id, table_fqn=fqn), applied_rules=[])


def product_detail(product_id: str, members: list[tuple[str, str]]) -> DataProductDetail:
    return DataProductDetail(
        product=MagicMock(name="DataProduct"),
        members=[
            DataProductMemberDetail(
                id=f"m{i}",
                binding_id=binding_id,
                table_fqn=fqn,
                binding_status="approved",
                binding_version=1,
                pinned_version=None,
                rules_count=1,
                checks_count=1,
                runnable=True,
            )
            for i, (binding_id, fqn) in enumerate(members)
        ],
        member_count=len(members),
    )


LABEL_DEFINITIONS = [
    {
        "key": "dimension",
        "values": ["Validity", "Completeness"],
        "value_colors": {"Validity": "#2563EB", "Completeness": "#16A34A"},
    },
    {
        "key": "severity",
        "values": ["Low", "Medium", "High", "Critical"],
        "value_colors": {"Low": "#16A34A", "Medium": "#D97706", "High": "#EA580C", "Critical": "#DC2626"},
    },
]


# ---------------------------------------------------------------------------
# Registries
# ---------------------------------------------------------------------------


class TestRegistries:
    def test_severities_carry_rank_from_array_order(self, client, app_settings_mock):
        app_settings_mock.get_label_definitions.return_value = LABEL_DEFINITIONS
        resp = client.get("/api/v1/dq-results/registries/severities")
        assert resp.status_code == 200
        body = resp.json()
        # dqlake convention: ascending rank, Low=1 .. Critical=4.
        assert body == [
            {"name": "Low", "color": "#16A34A", "rank": 1},
            {"name": "Medium", "color": "#D97706", "rank": 2},
            {"name": "High", "color": "#EA580C", "rank": 3},
            {"name": "Critical", "color": "#DC2626", "rank": 4},
        ]

    def test_dimensions_from_label_definition(self, client, app_settings_mock):
        app_settings_mock.get_label_definitions.return_value = LABEL_DEFINITIONS
        body = client.get("/api/v1/dq-results/registries/dimensions").json()
        assert [d["name"] for d in body] == ["Validity", "Completeness"]
        assert body[0]["rank"] == 1

    def test_missing_color_falls_back_to_neutral(self, client, app_settings_mock):
        app_settings_mock.get_label_definitions.return_value = [
            {"key": "severity", "values": ["Low"], "value_colors": {}}
        ]
        body = client.get("/api/v1/dq-results/registries/severities").json()
        assert body[0]["color"] == "#6B7280"

    def test_absent_definition_yields_empty_list(self, client, app_settings_mock):
        app_settings_mock.get_label_definitions.return_value = []
        assert client.get("/api/v1/dq-results/registries/severities").json() == []
        assert client.get("/api/v1/dq-results/registries/dimensions").json() == []

    def test_settings_failure_maps_to_500(self, client, app_settings_mock):
        app_settings_mock.get_label_definitions.side_effect = RuntimeError("lakebase down")
        assert client.get("/api/v1/dq-results/registries/severities").status_code == 500


# ---------------------------------------------------------------------------
# Table results
# ---------------------------------------------------------------------------


class TestTableResults:
    def test_malformed_fqn_returns_400(self, client, sql_mock):
        resp = client.get("/api/v1/dq-results/table/not-a-three-part-name")
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_inaccessible_catalog_returns_403_before_sql(self, client, sql_mock):
        resp = client.get("/api/v1/dq-results/table/secret.hr.salaries")
        assert resp.status_code == 403
        sql_mock.query_dicts.assert_not_called()

    def test_breakdowns_report_row_and_table_tests_over_evaluated_rows(self, client, sql_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("filtered", errors=10, total=1000, evaluated=100, dimension="Validity"),
                check_row("table_gate", errors=1000, total=1000, dimension="Validity", granularity="dataset"),
            ],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        group = body["by_dimension"][0]
        assert group["failed_tests"] == 10
        assert group["total_tests"] == 100
        assert group["table_failed_tests"] == 1
        assert group["table_total_tests"] == 1
        # Rule scores: 1 - 10/100 = 0.9 and a failed table gate = 0.0.
        assert group["pass_rate"] == pytest.approx(0.45)
        shaping = [c[0][0] for c in sql_mock.query_dicts.call_args_list if SHAPING_VIEW_NAME in c[0][0]]
        assert shaping
        assert all("evaluated_row_count" in stmt for stmt in shaping)

    def test_table_results_match_any_tag_pick_including_the_tables_own_tags(self, client, sql_mock, uc_tags):
        uc_tags[FQN] = CurrentTableTags(object_tags={"table:tier": "gold"})
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("fin", errors=10, total=100, tags={"domain": "finance"}),
                check_row("plain", errors=0, total=100),
            ],
        )
        url = f"/api/v1/dq-results/table/{FQN}"
        # The table carries the picked table tag, so every check matches.
        on_table = client.get(url, params={"tag": ["table:tier=gold", "rule:domain=finance"]}).json()
        assert {g["label"] for g in on_table["by_rule"]} == {"fin", "plain"}
        # Otherwise only the checks matching another pick do.
        elsewhere = client.get(url, params={"tag": ["table:tier=silver", "rule:domain=finance"]}).json()
        assert [g["label"] for g in elsewhere["by_rule"]] == ["fin"]

    def test_table_results_filter_by_the_tags_of_the_checked_columns(self, client, sql_mock, uc_tags):
        uc_tags[FQN] = CurrentTableTags(column_tags={"country": {"column:class.location": ""}})
        sql_dispatch(
            sql_mock,
            check_rows=[check_row("loc", columns=["country"]), check_row("plain", columns=["id"])],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}", params={"tag": ["column:class.location"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["loc"]

    def test_breakdowns_use_as_of_run_attribution_from_the_view_rows(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row(
                    "c1",
                    errors=10,
                    warnings=0,
                    total=100,
                    severity="High",
                    dimension="Completeness",
                    rule_id="rule-1",
                    columns=["id"],
                ),
                check_row(
                    "c2",
                    errors=0,
                    warnings=30,
                    total=100,
                    severity="Low",
                    dimension="Validity",
                    rule_id="rule-2",
                    columns=["amount"],
                ),
            ],
        )
        resp = client.get(f"/api/v1/dq-results/table/{FQN}")
        assert resp.status_code == 200
        body = resp.json()
        by_dim = {g["label"]: g for g in body["by_dimension"]}
        assert by_dim["Completeness"]["pass_rate"] == pytest.approx(0.9)
        assert by_dim["Validity"]["failed_tests"] == 30
        by_sev = {g["label"]: g for g in body["by_severity"]}
        assert set(by_sev) == {"High", "Low"}
        assert {g["label"] for g in body["by_column"]} == {"id", "amount"}
        assert {g["label"] for g in body["by_rule"]} == {"c1", "c2"}
        # Table endpoint fills `tables` (dqlake parity), not `by_table`.
        assert [g["label"] for g in body["tables"]] == [FQN]
        assert body["by_table"] == []
        # binding_id is a by_table-only enrichment; the tables axis keeps None.
        assert body["tables"][0]["binding_id"] is None
        # VERSION ACCURACY: the binding's CURRENT rule metadata is never
        # consulted — attribution is frozen into the run's checks_json.
        monitored_tables_mock.get_by_table_fqn.assert_not_called()

    def test_untagged_runs_serve_unattributed_results(self, client, sql_mock):
        # Legacy runs (NULL checks_json) or hand-authored checks arrive
        # with NULL attribution columns and land in the untagged bucket.
        sql_dispatch(sql_mock, check_rows=[check_row("adhoc_check", errors=1, total=10)])
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        assert [g["label"] for g in body["by_dimension"]] == [None]
        assert [g["label"] for g in body["by_rule"]] == ["adhoc_check"]

    def test_query_targets_shaping_view_and_escapes_fqn(self, client, sql_mock, app_config):
        sql_dispatch(sql_mock)
        client.get(f"/api/v1/dq-results/table/{FQN}")
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        # Catalog/genie-schema are backtick-quoted (hyphenated-catalog support).
        assert f"`{app_config.catalog}`.`{app_config.genie_schema_name}`.{SHAPING_VIEW_NAME}" in stmt
        assert f"'{FQN}'" in stmt
        # The as-of-run attribution columns ride along on the same query
        # (criticality now included for threshold-breach evaluation).
        assert "severity, dimension, criticality, registry_rule_id" in stmt
        assert "to_json(columns) AS columns_json" in stmt

    def test_run_id_filter_is_pushed_into_sql(self, client, sql_mock):
        sql_dispatch(sql_mock)
        client.get(f"/api/v1/dq-results/table/{FQN}", params={"run_id": "r42"})
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        assert "run_id = 'r42'" in stmt

    def test_facets_restrict_breakdowns_but_not_trend_failures(self, client, sql_mock):
        # dqlake parity: the table reader's trend_failures series filters on
        # binding/run only — the drilldown chips never restrict it.
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, dimension="Completeness"),
                check_row("c2", errors=20, total=100, dimension="Validity"),
            ],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}", params={"dimension": "Completeness"}).json()
        assert [g["label"] for g in body["by_rule"]] == ["c1"]
        assert body["trend"][0]["pass_rate"] == pytest.approx(0.9)
        assert body["trend_failures"][0]["failed_test_count"] == 30  # unfiltered

    def test_retagged_rule_keeps_historical_attribution(self, client, sql_mock, monitored_tables_mock):
        # THE POINT of P2.1b: the same check carries the severity it RAN
        # with in each run — a later severity edit (which would change the
        # binding's current metadata) cannot rewrite the older run.
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=1, total=10, run_id="r1", run_date="d1", severity="Low"),
                check_row("c1", errors=1, total=10, run_id="r2", run_date="d2", severity="Critical"),
            ],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        assert {g["label"] for g in body["by_severity"]} == {"Low", "Critical"}
        monitored_tables_mock.get_by_table_fqn.assert_not_called()

    def test_renamed_rule_is_one_by_rule_row_and_rule_id_facet_spans_the_rename(self, client, sql_mock):
        # P5.2: the same registry rule renamed between runs is ONE by_rule
        # row labeled with the newest run's name and carrying the additive
        # rule_id; faceting on that rule_id selects the old-name runs too.
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("old_name", errors=10, total=100, run_id="r1", run_date="d1", rule_id="rule-1"),
                check_row("new_name", errors=5, total=100, run_id="r2", run_date="d2", rule_id="rule-1"),
            ],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        assert [(g["label"], g["rule_id"]) for g in body["by_rule"]] == [("new_name", "rule-1")]
        assert body["by_rule"][0]["failed_tests"] == 15
        filtered = client.get(f"/api/v1/dq-results/table/{FQN}", params={"rule": "rule-1"}).json()
        assert filtered["by_rule"][0]["failed_tests"] == 15  # both runs matched

    def test_failed_records_derived_from_input_minus_valid(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[check_row("c1", errors=10, total=100, run_id="r1")],
            metrics_rows=[metrics_row(FQN, "r1", input_rows=100, valid_rows=93)],
        )
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        assert body["trend_failures"][0]["failed_records"] == 7

    def test_axes_trend_skips_breakdowns(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        body = client.get(f"/api/v1/dq-results/table/{FQN}", params={"axes": "trend"}).json()
        assert body["by_rule"] == [] and body["tables"] == []
        assert body["trend"] != []

    def test_axes_breakdown_skips_trends(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        body = client.get(f"/api/v1/dq-results/table/{FQN}", params={"axes": "breakdown"}).json()
        assert body["trend"] == [] and body["trend_failures"] == []
        assert body["by_rule"] != []

    def test_oltp_outage_cannot_affect_table_results(self, client, sql_mock, monitored_tables_mock):
        # Attribution no longer touches the OLTP store at all — a broken
        # MonitoredTableService is simply never called on this path.
        monitored_tables_mock.get_by_table_fqn.side_effect = RuntimeError("lakebase hiccup")
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10, dimension="Validity")])
        resp = client.get(f"/api/v1/dq-results/table/{FQN}")
        assert resp.status_code == 200
        assert [g["label"] for g in resp.json()["by_dimension"]] == ["Validity"]

    def test_sql_failure_maps_to_500(self, client, sql_mock):
        sql_mock.query_dicts.side_effect = RuntimeError("warehouse down")
        assert client.get(f"/api/v1/dq-results/table/{FQN}").status_code == 500


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


class TestRuns:
    def test_runs_measure_the_metric_view_grouped_by_run(self, client, sql_mock, app_config):
        sql_dispatch(
            sql_mock,
            runs_rows=[
                runs_row("r2", "2026-07-02 00:00:00", 0.8, 20, 100, table_failed=1, table_total=3),
                runs_row(),
            ],
        )
        resp = client.get(f"/api/v1/dq-results/runs/{FQN}")
        assert resp.status_code == 200
        rows = resp.json()["rows"]
        assert rows[0] == {
            "run_id": "r2",
            "run_ts": "2026-07-02 00:00:00",
            "pass_rate": pytest.approx(0.8),
            "failed_tests": 20,
            "total_tests": 100,
            "table_failed_tests": 1,
            "table_total_tests": 3,
            "run_mode": "published",
            "breached": False,
            "breach_criticality": None,
        }
        stmt = sql_mock.query_dicts.call_args[0][0]
        assert f"`{app_config.catalog}`.`{app_config.genie_schema_name}`.{METRIC_VIEW_NAME}" in stmt
        assert "MEASURE(score) AS pass_rate" in stmt
        assert "MEASURE(table_failed_tests) AS table_failed_tests" in stmt
        assert "MEASURE(table_total_tests) AS table_total_tests" in stmt
        # run_mode rides along per run (lossless: a run has exactly one mode).
        assert "GROUP BY run_id, run_time, run_mode" in stmt
        assert "ORDER BY run_time DESC" in stmt
        assert f"'{FQN}'" in stmt

    def test_frozen_per_run_threshold_is_retained_after_a_later_threshold_change(
        self, client, sql_mock, app_settings_mock
    ):
        """Regression (#129): a run keeps the threshold it was judged under.

        Two runs each have a 65% pass rate (35 of 100 failed). The admin's
        LIVE default is now 70% — a fresh judgement would breach both. But
        the historical run froze its own threshold at 60% (65% >= 60% => no
        breach), while the legacy run stamped nothing and must fall back to
        the live 70% chain (65% < 70% => breach). Proving the frozen run does
        NOT breach shows its own T1 is honoured, not the later T2.
        """
        app_settings_mock.get_pass_threshold_enabled.return_value = True
        app_settings_mock.get_default_pass_threshold.return_value = 70
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row(run_id="r_frozen", errors=35, total=100, pass_threshold=60),
                check_row(run_id="r_legacy", errors=35, total=100, pass_threshold=None),
            ],
            runs_rows=[
                runs_row("r_frozen", "2026-07-02 00:00:00", 0.65, 35, 100),
                runs_row("r_legacy", "2026-07-01 00:00:00", 0.65, 35, 100),
            ],
        )
        resp = client.get(f"/api/v1/dq-results/runs/{FQN}")
        assert resp.status_code == 200
        by_run = {row["run_id"]: row for row in resp.json()["rows"]}
        # Frozen run keeps its own 60% verdict: 65% pass is NOT a breach.
        assert by_run["r_frozen"]["breached"] is False
        assert by_run["r_frozen"]["breach_criticality"] is None
        # Legacy run (no frozen value) uses the live 70% chain: 65% breaches.
        assert by_run["r_legacy"]["breached"] is True
        assert by_run["r_legacy"]["breach_criticality"] == "error"

    def test_binding_id_resolves_to_its_table(self, client, sql_mock, monitored_tables_mock):
        monitored_tables_mock.get.return_value = binding_detail("b1", FQN)
        sql_dispatch(sql_mock, runs_rows=[runs_row()])
        resp = client.get("/api/v1/dq-results/runs/b1")
        assert resp.status_code == 200
        assert len(resp.json()["rows"]) == 1
        monitored_tables_mock.get.assert_called_once_with("b1")
        assert f"'{FQN}'" in sql_mock.query_dicts.call_args[0][0]

    def test_unknown_identifier_returns_400(self, client, sql_mock, monitored_tables_mock):
        monitored_tables_mock.get.return_value = None
        resp = client.get("/api/v1/dq-results/runs/nope")
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_inaccessible_catalog_returns_403(self, client, sql_mock):
        resp = client.get("/api/v1/dq-results/runs/secret.hr.salaries")
        assert resp.status_code == 403
        sql_mock.query_dicts.assert_not_called()

    def test_binding_resolving_to_inaccessible_catalog_returns_403(self, client, sql_mock, monitored_tables_mock):
        monitored_tables_mock.get.return_value = binding_detail("b1", "secret.hr.salaries")
        resp = client.get("/api/v1/dq-results/runs/b1")
        assert resp.status_code == 403
        sql_mock.query_dicts.assert_not_called()

    def test_binding_resolving_to_invalid_fqn_returns_400_before_sql(self, client, sql_mock, monitored_tables_mock):
        # Defense-in-depth: the binding-resolved FQN is app-DB-sourced and
        # must be re-validated before it reaches a SQL string literal.
        monitored_tables_mock.get.return_value = binding_detail("b1", "main.sales.evil\\")
        resp = client.get("/api/v1/dq-results/runs/b1")
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_sql_failure_maps_to_500(self, client, sql_mock):
        sql_mock.query_dicts.side_effect = RuntimeError("warehouse down")
        assert client.get(f"/api/v1/dq-results/runs/{FQN}").status_code == 500


# ---------------------------------------------------------------------------
# Product results
# ---------------------------------------------------------------------------


class TestProductResults:
    def test_unknown_product_returns_404(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = None
        assert client.get("/api/v1/dq-results/product/nope").status_code == 404
        sql_mock.query_dicts.assert_not_called()

    def test_aggregates_members_with_by_table(self, client, sql_mock, data_products_mock, monitored_tables_mock):
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "dev.sales.items")]
        )
        monitored_tables_mock.get_by_table_fqn.return_value = None
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
                check_row("c2", errors=30, total=100, fqn="dev.sales.items"),
            ],
        )
        body = client.get("/api/v1/dq-results/product/p1").json()
        # Product endpoint fills `by_table` (dqlake parity), not `tables`.
        assert {g["label"] for g in body["by_table"]} == {"main.sales.orders", "dev.sales.items"}
        assert body["tables"] == []
        assert body["trend"][0]["pass_rate"] == pytest.approx(1 - 40 / 200)
        assert {p["series"] for p in body["trend_by_table"]} == {"main.sales.orders", "dev.sales.items"}

    def test_inaccessible_members_are_filtered_not_403(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "secret.hr.salaries")]
        )
        sql_dispatch(sql_mock)
        resp = client.get("/api/v1/dq-results/product/p1")
        assert resp.status_code == 200
        for call in sql_mock.query_dicts.call_args_list:
            assert "secret.hr.salaries" not in call[0][0]

    def test_product_runs_roll_up_member_tables(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = product_detail("p1", [("b1", "main.sales.orders")])
        sql_dispatch(sql_mock, runs_rows=[runs_row()])
        body = client.get("/api/v1/dq-results/product/p1/runs").json()
        assert body["rows"][0]["run_id"] == "r1"
        stmt = sql_mock.query_dicts.call_args[0][0]
        assert "'main.sales.orders'" in stmt

    def test_product_runs_consolidate_batch_members_to_one_picker_entry(
        self, client, sql_mock, data_products_mock, run_sets_mock
    ):
        # Two member-table runs sharing a run set collapse to ONE picker row
        # (one product-level batch): representative run_id = the latest member
        # run, run_ts = the batch instant, pass_rate = equal-weight mean,
        # counts summed (dqlake product_runs parity).
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "dev.sales.items")]
        )
        sql_dispatch(
            sql_mock,
            runs_rows=[
                runs_row(
                    run_id="r2",
                    run_ts="2026-07-01 10:05:00",
                    pass_rate=0.8,
                    failed=20,
                    total=100,
                    table_failed=1,
                    table_total=2,
                ),
                runs_row(
                    run_id="r1",
                    run_ts="2026-07-01 10:00:00",
                    pass_rate=1.0,
                    failed=0,
                    total=100,
                    table_failed=0,
                    table_total=1,
                ),
            ],
        )
        run_sets_mock.run_set_ids_by_run_id.return_value = {"r1": "s1", "r2": "s1"}
        body = client.get("/api/v1/dq-results/product/p1/runs").json()
        assert len(body["rows"]) == 1
        row = body["rows"][0]
        assert row["run_id"] == "r2"  # representative = latest member run
        assert row["run_ts"] == "2026-07-01 10:05:00"  # batch instant (MAX)
        assert row["pass_rate"] == pytest.approx(0.9)  # equal-weight mean
        assert row["failed_tests"] == 20
        assert row["total_tests"] == 200
        assert row["table_failed_tests"] == 1
        assert row["table_total_tests"] == 3

    def test_product_runs_without_run_sets_stay_one_per_run(self, client, sql_mock, data_products_mock, run_sets_mock):
        # No run-set membership -> each run is its own batch (COALESCE), so
        # the rollup is one picker row per run, unchanged.
        data_products_mock.get.return_value = product_detail("p1", [("b1", "main.sales.orders")])
        sql_dispatch(
            sql_mock,
            runs_rows=[
                runs_row(run_id="r2", run_ts="2026-07-02 00:00:00"),
                runs_row(run_id="r1", run_ts="2026-07-01 00:00:00"),
            ],
        )
        run_sets_mock.run_set_ids_by_run_id.return_value = {}
        body = client.get("/api/v1/dq-results/product/p1/runs").json()
        assert [r["run_id"] for r in body["rows"]] == ["r2", "r1"]

    def test_product_with_no_accessible_members_yields_empty_runs(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = product_detail("p1", [("b1", "secret.hr.salaries")])
        body = client.get("/api/v1/dq-results/product/p1/runs").json()
        assert body == {"rows": []}
        sql_mock.query_dicts.assert_not_called()

    def test_by_table_rows_carry_member_binding_ids_without_extra_lookup(
        self, client, sql_mock, data_products_mock, monitored_tables_mock
    ):
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "dev.sales.items")]
        )
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
                check_row("c2", errors=30, total=100, fqn="dev.sales.items"),
            ],
        )
        body = client.get("/api/v1/dq-results/product/p1").json()
        by_table = {g["label"]: g["binding_id"] for g in body["by_table"]}
        assert by_table == {"main.sales.orders": "b1", "dev.sales.items": "b2"}
        # Member binding ids are already loaded — no extra OLTP round-trip.
        monitored_tables_mock.get_binding_ids_by_table_fqn.assert_not_called()

    def test_invalid_member_fqn_is_filtered_before_interpolation(self, client, sql_mock, data_products_mock):
        # Defense-in-depth: app-DB-sourced member FQNs are re-validated on
        # read — a backslash would defeat escape_sql_string's escaping.
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "main.sales.evil\\")]
        )
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        resp = client.get("/api/v1/dq-results/product/p1")
        assert resp.status_code == 200
        for call in sql_mock.query_dicts.call_args_list:
            assert "evil" not in call[0][0]


# ---------------------------------------------------------------------------
# Global results
# ---------------------------------------------------------------------------


class TestGlobalResults:
    def test_page_load_wakes_the_scheduler(self, client, sql_mock, wake_mock):
        # The Results page load signals the scheduler so a run started with no
        # page watching is picked up promptly — even when the query then fails.
        sql_mock.query_dicts.side_effect = RuntimeError("warehouse down")
        client.get("/api/v1/dq-results/global")
        wake_mock.signal.assert_called_once_with()

    def test_filters_rows_to_accessible_catalogs(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
                check_row("c2", errors=50, total=100, fqn="secret.hr.salaries"),
            ],
        )
        body = client.get("/api/v1/dq-results/global").json()
        assert [g["label"] for g in body["by_table"]] == ["main.sales.orders"]
        # Attribution rides on the view rows — no OLTP lookups anywhere.
        monitored_tables_mock.get_by_table_fqn.assert_not_called()

    def test_global_query_has_no_table_filter(self, client, sql_mock, app_config):
        sql_dispatch(sql_mock)
        client.get("/api/v1/dq-results/global")
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        assert f"`{app_config.catalog}`.`{app_config.genie_schema_name}`.{SHAPING_VIEW_NAME}" in stmt
        assert "input_location IN" not in stmt

    def test_global_query_pushes_catalog_gate_into_sql(self, client, sql_mock):
        sql_dispatch(sql_mock)
        client.get("/api/v1/dq-results/global")
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        assert (
            "(startswith(input_location, 'dev.') OR startswith(input_location, '`dev`.') OR "
            "startswith(input_location, 'main.') OR startswith(input_location, '`main`.'))"
        ) in stmt

    def test_global_outcome_facet_keeps_only_matching_checks(self, client, sql_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
                check_row("c2", errors=0, total=100, fqn="main.sales.orders"),
            ],
        )
        failed = client.get("/api/v1/dq-results/global", params={"outcome": ["failed"]}).json()
        assert [g["label"] for g in failed["by_rule"]] == ["c1"]
        passed = client.get("/api/v1/dq-results/global", params={"outcome": ["passed"]}).json()
        assert [g["label"] for g in passed["by_rule"]] == ["c2"]
        # Unknown outcome values are ignored rather than emptying the scope.
        bogus = client.get("/api/v1/dq-results/global", params={"outcome": ["bogus"]}).json()
        assert {g["label"] for g in bogus["by_rule"]} == {"c1", "c2"}

    def test_global_tag_facet_filters_by_tag_id_and_value(self, client, sql_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("fin", errors=10, total=100, tags={"domain": "finance"}),
                check_row("cust", errors=0, total=100, tags={"domain": "customer"}),
                check_row("plain", errors=0, total=100),
            ],
        )
        body = client.get("/api/v1/dq-results/global", params={"tag": ["rule:domain=finance"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["fin"]
        any_value = client.get("/api/v1/dq-results/global", params={"tag": ["rule:domain"]}).json()
        assert {g["label"] for g in any_value["by_rule"]} == {"fin", "cust"}
        missing = client.get("/api/v1/dq-results/global", params={"tag": ["!rule:domain"]}).json()
        assert [g["label"] for g in missing["by_rule"]] == ["plain"]
        # Values without a known source or key are ignored, not an empty scope.
        bogus = client.get(
            "/api/v1/dq-results/global",
            params={"tag": ["domain=finance", "rule:=x", "label:domain=finance", "!rule:domain=finance"]},
        ).json()
        assert {g["label"] for g in bogus["by_rule"]} == {"fin", "cust", "plain"}

    def test_global_returns_by_tag_rows_and_reads_the_tags_column(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=[check_row("fin", errors=10, total=100, tags={"domain": "finance"})])
        body = client.get("/api/v1/dq-results/global").json()
        assert [(g["tag_key"], g["label"], g["tag_any_value"]) for g in body["by_tag"]] == [
            ("rule:domain", None, True),
            ("rule:domain", "finance", None),
        ]
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        assert "to_json(tags) AS tags_json" in stmt

    def test_global_filters_and_groups_by_the_tags_of_the_checked_columns(self, client, sql_mock, uc_tags):
        uc_tags[FQN] = CurrentTableTags(
            column_tags={"name": {"column:pii": "name"}, "phone": {"column:pii": "phone"}},
        )
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("both", errors=10, total=100, columns=["name", "phone"]),
                check_row("plain", errors=0, total=100, columns=["id"]),
            ],
        )
        body = client.get("/api/v1/dq-results/global", params={"tag": ["column:pii=phone"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["both"]
        # A check over two columns with different values counts under each value.
        everything = client.get("/api/v1/dq-results/global").json()
        assert {(g["label"], g["check_count"]) for g in everything["by_tag"] if not g["tag_any_value"]} == {
            ("name", 1),
            ("phone", 1),
            (None, 1),
        }

    def test_global_filters_and_groups_by_unity_catalog_tags(self, client, sql_mock, uc_tags):
        gold, plain = f"{FQN}_gold", f"{FQN}_plain"
        uc_tags.update(
            {
                gold: CurrentTableTags(object_tags={"table:tier": "gold", "catalog:pii": ""}),
                plain: CurrentTableTags(),
            }
        )
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("g", errors=10, total=100, fqn=gold),
                check_row("p", errors=0, total=100, fqn=plain, tags={"domain": "finance"}),
                check_row("q", errors=0, total=100, fqn=plain),
            ],
        )
        body = client.get("/api/v1/dq-results/global", params={"tag": ["table:tier=gold"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["g"]
        # A key-only Unity Catalog tag is selected by an empty value.
        key_only = client.get("/api/v1/dq-results/global", params={"tag": ["catalog:pii="]}).json()
        assert [g["label"] for g in key_only["by_rule"]] == ["g"]
        # Picks at different levels match a check meeting any of them.
        either = client.get("/api/v1/dq-results/global", params={"tag": ["table:tier=gold", "rule:domain"]}).json()
        assert {g["label"] for g in either["by_rule"]} == {"g", "p"}
        everything = client.get("/api/v1/dq-results/global").json()
        assert {(g["tag_key"], g["label"]) for g in everything["by_tag"]} >= {
            ("table:tier", "gold"),
            ("table:tier", None),
            ("rule:domain", "finance"),
        }
        assert everything["tag_options"]["table:tier"] == ["gold", None]

    def test_sql_failure_maps_to_500(self, client, sql_mock):
        sql_mock.query_dicts.side_effect = RuntimeError("warehouse down")
        assert client.get("/api/v1/dq-results/global").status_code == 500

    def test_by_table_rows_carry_binding_ids_from_one_batched_lookup(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
                check_row("c2", errors=5, total=100, fqn="dev.sales.items"),  # not monitored
            ],
        )
        monitored_tables_mock.get_binding_ids_by_table_fqn.return_value = {"main.sales.orders": "b1"}
        body = client.get("/api/v1/dq-results/global").json()
        by_table = {g["label"]: g for g in body["by_table"]}
        assert by_table["main.sales.orders"]["binding_id"] == "b1"
        assert by_table["dev.sales.items"]["binding_id"] is None
        # ONE batched lookup over the accessible tables — never per-table.
        monitored_tables_mock.get_binding_ids_by_table_fqn.assert_called_once_with(
            ["dev.sales.items", "main.sales.orders"]
        )
        monitored_tables_mock.get_by_table_fqn.assert_not_called()
        monitored_tables_mock.get.assert_not_called()

    def test_binding_id_lookup_failure_degrades_to_unlinked_rows(self, client, sql_mock, monitored_tables_mock):
        # OLTP outage: results still serve, rows just aren't linkable.
        monitored_tables_mock.get_binding_ids_by_table_fqn.side_effect = RuntimeError("lakebase hiccup")
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        resp = client.get("/api/v1/dq-results/global")
        assert resp.status_code == 200
        assert resp.json()["by_table"][0]["binding_id"] is None


class TestGlobalUniverseFilters:
    ROWS = [
        check_row("c1", errors=10, total=100, fqn="main.sales.orders"),
        check_row("c2", errors=10, total=100, fqn="main.sales.items"),
        check_row("c3", errors=10, total=100, fqn="dev.sales.users"),
        check_row("c4", errors=10, total=100, fqn="secret.hr.salaries"),
    ]

    @staticmethod
    def universe_row(fqn, score=None, owner=None, display=None, created_by=None):
        return TableUniverseRow(
            binding_id=f"b-{fqn}",
            table_fqn=fqn,
            owner=owner,
            owner_display_name=display,
            created_by=created_by,
            score=score,
        )

    def labels(self, client, **params):
        body = client.get("/api/v1/dq-results/global", params=params).json()
        return sorted(g["label"] for g in body["by_table"])

    def test_collection_narrows_to_members_and_never_leaks_inaccessible(self, client, sql_mock, data_products_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        data_products_mock.member_fqns.return_value = {"main.sales.orders", "secret.hr.salaries"}
        assert self.labels(client, collection=["p1"]) == ["main.sales.orders"]

    def test_collection_uses_one_batched_member_lookup_without_product_detail(
        self, client, sql_mock, data_products_mock, monitored_tables_mock
    ):
        # The GET hot path must never build full product details (SCIM owner
        # backfill + UPDATEs) — one batched member lookup for every collection.
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        data_products_mock.member_fqns.return_value = {"main.sales.orders", "main.sales.items"}
        assert self.labels(client, collection=["p1", "p2"]) == ["main.sales.items", "main.sales.orders"]
        data_products_mock.member_fqns.assert_called_once_with(["p1", "p2"], tables=None)
        data_products_mock.get.assert_not_called()
        monitored_tables_mock.list_table_universe.assert_not_called()

    def test_unknown_collection_matches_nothing(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        assert self.labels(client, collection=["nope"]) == []

    @pytest.mark.parametrize("param", ["collection", "owner"])
    def test_more_than_200_values_is_rejected(self, client, sql_mock, param):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        resp = client.get("/api/v1/dq-results/global", params=[(param, f"v{i}") for i in range(201)])
        assert resp.status_code == 422

    def test_owner_uses_display_name_then_owner_then_created_by(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        monitored_tables_mock.list_table_universe.return_value = [
            self.universe_row("main.sales.orders", display="Ada", owner="ada@x.com"),
            self.universe_row("main.sales.items", owner="ada@x.com"),
            self.universe_row("dev.sales.users", created_by="ada@x.com"),
        ]
        assert self.labels(client, owner=["Ada"]) == ["main.sales.orders"]
        assert self.labels(client, owner=["ada@x.com"]) == ["dev.sales.users", "main.sales.items"]

    def test_score_bucket_none_keeps_only_uncached_tables(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        monitored_tables_mock.list_table_universe.return_value = [
            self.universe_row("main.sales.orders", score=0.9),
            self.universe_row("main.sales.items"),
        ]
        assert self.labels(client, score_bucket="none") == ["dev.sales.users", "main.sales.items"]

    def test_score_bucket_boundaries(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        monitored_tables_mock.list_table_universe.return_value = [
            self.universe_row("main.sales.orders", score=0.75),
            self.universe_row("main.sales.items", score=0.7499),
            self.universe_row("dev.sales.users", score=0.0),
        ]
        assert self.labels(client, score_bucket="75-100") == ["main.sales.orders"]
        assert self.labels(client, score_bucket="50-75") == ["main.sales.items"]
        assert self.labels(client, score_bucket="0-25") == ["dev.sales.users"]

    def test_params_intersect(self, client, sql_mock, data_products_mock, monitored_tables_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        data_products_mock.member_fqns.return_value = {"main.sales.orders", "main.sales.items"}
        rows = [
            self.universe_row("main.sales.orders", score=0.9, display="Ada"),
            self.universe_row("main.sales.items", score=0.9, display="Bob"),
        ]
        monitored_tables_mock.list_table_universe.return_value = rows
        assert self.labels(client, collection=["p1"], owner=["Ada"], score_bucket="75-100") == ["main.sales.orders"]
        # The listing is fetched once per request and shared with the member join.
        assert monitored_tables_mock.list_table_universe.call_count == 1
        data_products_mock.member_fqns.assert_called_once_with(["p1"], tables=rows)
        assert self.labels(client, collection=["p1"], owner=["Bob"], score_bucket="0-25") == []
        data_products_mock.get.assert_not_called()

    def test_no_params_does_not_load_monitored_tables(self, client, sql_mock, monitored_tables_mock):
        sql_dispatch(sql_mock, check_rows=self.ROWS)
        assert len(self.labels(client)) == 3
        monitored_tables_mock.list_table_universe.assert_not_called()

    def test_invalid_score_bucket_is_rejected(self, client, sql_mock):
        sql_dispatch(sql_mock)
        assert client.get("/api/v1/dq-results/global", params={"score_bucket": "bogus"}).status_code == 422


# ---------------------------------------------------------------------------
# Rule results
# ---------------------------------------------------------------------------


class TestRuleResults:
    def test_restricts_rows_by_the_frozen_registry_rule_id(
        self, client, sql_mock, apply_rules_mock, monitored_tables_mock
    ):
        # Applications only SCOPE the tables; row membership comes from
        # each run's own frozen registry_rule_id provenance tag — a check
        # renamed since the run still attributes to the rule.
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1")
        ]
        monitored_tables_mock.get.return_value = binding_detail("b1", FQN)
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, rule_id="rule-1", dimension="Completeness"),
                check_row("c2", errors=30, total=100, rule_id="rule-2"),  # another rule's check — excluded
                check_row("adhoc", errors=5, total=100),  # no provenance — excluded
            ],
        )
        body = client.get("/api/v1/dq-results/rule/rule-1").json()
        assert [g["label"] for g in body["by_rule"]] == ["c1"]
        assert body["trend"][0]["pass_rate"] == pytest.approx(0.9)
        assert [g["label"] for g in body["by_table"]] == [FQN]

    def test_rule_with_no_applications_yields_empty_results(self, client, sql_mock, apply_rules_mock):
        apply_rules_mock.list_bindings_for_rule.return_value = []
        body = client.get("/api/v1/dq-results/rule/rule-1").json()
        assert body["by_rule"] == [] and body["trend"] == []
        sql_mock.query_dicts.assert_not_called()

    def test_inaccessible_tables_are_filtered_not_403(self, client, sql_mock, apply_rules_mock, monitored_tables_mock):
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1"),
            AppliedRule(id="ar2", binding_id="b2", rule_id="rule-1"),
        ]
        details = {
            "b1": binding_detail("b1", FQN),
            "b2": binding_detail("b2", "secret.hr.salaries"),
        }
        monitored_tables_mock.get.side_effect = details.get
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10, rule_id="rule-1")])
        resp = client.get("/api/v1/dq-results/rule/rule-1")
        assert resp.status_code == 200
        for call in sql_mock.query_dicts.call_args_list:
            assert "secret.hr.salaries" not in call[0][0]

    def test_broken_binding_lookup_is_skipped_not_500(self, client, sql_mock, apply_rules_mock, monitored_tables_mock):
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1"),
            AppliedRule(id="ar2", binding_id="b-broken", rule_id="rule-1"),
        ]

        def get_binding(binding_id: str) -> MonitoredTableDetail:
            if binding_id == "b1":
                return binding_detail("b1", FQN)
            raise RuntimeError("lakebase hiccup")

        monitored_tables_mock.get.side_effect = get_binding
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10, rule_id="rule-1")])
        resp = client.get("/api/v1/dq-results/rule/rule-1")
        assert resp.status_code == 200
        assert [g["label"] for g in resp.json()["by_table"]] == [FQN]

    def test_by_table_rows_carry_the_scoping_binding_ids(
        self, client, sql_mock, apply_rules_mock, monitored_tables_mock
    ):
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1")
        ]
        monitored_tables_mock.get.return_value = binding_detail("b1", FQN)
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10, rule_id="rule-1")])
        body = client.get("/api/v1/dq-results/rule/rule-1").json()
        assert body["by_table"][0]["label"] == FQN
        assert body["by_table"][0]["binding_id"] == "b1"
        # The scoping loop already resolved the bindings — no batched lookup.
        monitored_tables_mock.get_binding_ids_by_table_fqn.assert_not_called()

    def test_invalid_binding_fqn_is_skipped_before_interpolation(
        self, client, sql_mock, apply_rules_mock, monitored_tables_mock
    ):
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1"),
            AppliedRule(id="ar2", binding_id="b-bad", rule_id="rule-1"),
        ]
        details = {
            "b1": binding_detail("b1", FQN),
            "b-bad": binding_detail("b-bad", "main.sales.evil\\"),
        }
        monitored_tables_mock.get.side_effect = details.get
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10, rule_id="rule-1")])
        resp = client.get("/api/v1/dq-results/rule/rule-1")
        assert resp.status_code == 200
        assert [g["label"] for g in resp.json()["by_table"]] == [FQN]
        for call in sql_mock.query_dicts.call_args_list:
            assert "evil" not in call[0][0]


# ---------------------------------------------------------------------------
# Table facet (P7.2) — By-table cross-filtering on the multi-table scopes
# ---------------------------------------------------------------------------


class TestTableFacetParam:
    """The repeatable ``table`` query param: validated per value (400),
    scope-constrained on product/rule (silent drop, never 403), applied
    like the other four facets — except the by_table box self-excludes it
    (its rows must not vanish; pinned in the service tests too)."""

    TWO_TABLE_ROWS = [
        check_row("c1", errors=10, total=100, fqn="main.sales.orders", dimension="Completeness"),
        check_row("c2", errors=30, total=100, fqn="dev.sales.items", dimension="Validity"),
    ]

    def test_global_table_facet_restricts_breakdowns_but_not_by_table(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=list(self.TWO_TABLE_ROWS))
        body = client.get("/api/v1/dq-results/global", params={"table": ["main.sales.orders"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["c1"]
        assert [g["label"] for g in body["by_dimension"]] == ["Completeness"]
        assert body["trend"][0]["pass_rate"] == pytest.approx(0.9)
        # The By table box self-excludes its own facet: both tables stay.
        assert {g["label"] for g in body["by_table"]} == {"main.sales.orders", "dev.sales.items"}

    def test_global_invalid_table_facet_fqn_returns_400(self, client, sql_mock):
        resp = client.get("/api/v1/dq-results/global", params={"table": ["main.sales.evil\\"]})
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_global_or_within_the_table_facet(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=list(self.TWO_TABLE_ROWS))
        body = client.get(
            "/api/v1/dq-results/global", params={"table": ["main.sales.orders", "dev.sales.items"]}
        ).json()
        assert {g["label"] for g in body["by_rule"]} == {"c1", "c2"}

    def test_product_member_table_facet_applies(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = product_detail(
            "p1", [("b1", "main.sales.orders"), ("b2", "dev.sales.items")]
        )
        sql_dispatch(sql_mock, check_rows=list(self.TWO_TABLE_ROWS))
        body = client.get("/api/v1/dq-results/product/p1", params={"table": ["dev.sales.items"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["c2"]
        assert {g["label"] for g in body["by_table"]} == {"main.sales.orders", "dev.sales.items"}

    def test_product_non_member_values_are_silently_dropped_not_403(self, client, sql_mock, data_products_mock):
        # A facet value outside the product's member set is DROPPED (the
        # results stay member-scoped and unfiltered) — never a 403, and
        # never a facet that silently blanks every box.
        data_products_mock.get.return_value = product_detail("p1", [("b1", "main.sales.orders")])
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=10, total=100, fqn="main.sales.orders")])
        resp = client.get("/api/v1/dq-results/product/p1", params={"table": ["main.other.table"]})
        assert resp.status_code == 200
        assert [g["label"] for g in resp.json()["by_rule"]] == ["c1"]

    def test_product_invalid_table_facet_fqn_returns_400(self, client, sql_mock, data_products_mock):
        data_products_mock.get.return_value = product_detail("p1", [("b1", "main.sales.orders")])
        resp = client.get("/api/v1/dq-results/product/p1", params={"table": ["not-an-fqn"]})
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_rule_table_facet_constrained_to_the_scoped_tables(
        self, client, sql_mock, apply_rules_mock, monitored_tables_mock
    ):
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1"),
            AppliedRule(id="ar2", binding_id="b2", rule_id="rule-1"),
        ]
        details = {
            "b1": binding_detail("b1", "main.sales.orders"),
            "b2": binding_detail("b2", "dev.sales.items"),
        }
        monitored_tables_mock.get.side_effect = details.get
        sql_dispatch(
            sql_mock,
            check_rows=[
                check_row("c1", errors=10, total=100, fqn="main.sales.orders", rule_id="rule-1"),
                check_row("c1", errors=30, total=100, fqn="dev.sales.items", rule_id="rule-1"),
            ],
        )
        body = client.get("/api/v1/dq-results/rule/rule-1", params={"table": ["dev.sales.items"]}).json()
        assert body["trend"][0]["pass_rate"] == pytest.approx(0.7)
        # by_table self-excludes the facet: both scoped tables stay visible.
        assert {g["label"] for g in body["by_table"]} == {"main.sales.orders", "dev.sales.items"}
        # An out-of-scope value is silently dropped — unfiltered, not empty.
        body = client.get("/api/v1/dq-results/rule/rule-1", params={"table": ["main.other.table"]}).json()
        assert body["trend"][0]["pass_rate"] == pytest.approx(1 - 40 / 200)

    def test_rule_invalid_table_facet_fqn_returns_400(self, client, sql_mock, apply_rules_mock):
        resp = client.get("/api/v1/dq-results/rule/rule-1", params={"table": ["bad fqn"]})
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    def test_single_table_endpoint_has_no_table_facet(self, client, sql_mock):
        # The monitored-table surface never cross-filters by table (a
        # single-table scope makes it meaningless) — the param is ignored
        # by FastAPI (unknown query params are dropped, results unchanged).
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=10, total=100)])
        body = client.get(f"/api/v1/dq-results/table/{FQN}", params={"table": ["dev.sales.items"]}).json()
        assert [g["label"] for g in body["by_rule"]] == ["c1"]


# ---------------------------------------------------------------------------
# Hyphenated app catalog — quoted read FQNs through every query builder
# ---------------------------------------------------------------------------


class TestHyphenatedAppCatalog:
    """The app's own catalog/schema names come from config and can be
    hyphenated (``prod-east``). Every read-path FQN must backtick-quote its
    parts — consistently with the DDL side — or the statements won't parse."""

    # Genie-derived objects live in the configured Genie schema;
    # base tables stay in the main schema (`dqx-studio` here).
    QUOTED_CAT = "`prod-east`"
    QUOTED_MAIN = "`prod-east`.`dqx-studio`"
    QUOTED_GENIE = "`prod-east`.`dqx_app_test_genie`"

    @pytest.fixture(autouse=True)
    def _hyphenated_resources(self, client, sql_mock, app_config):
        sql_mock.catalog = "prod-east"
        sql_mock.schema = "dqx-studio"
        client.app.dependency_overrides[get_conf] = lambda: app_config.model_copy(
            update={"catalog": "prod-east", "schema_name": "dqx-studio"}
        )

    def test_shaping_view_and_dq_metrics_reads_are_quoted(self, client, sql_mock):
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        assert client.get(f"/api/v1/dq-results/table/{FQN}").status_code == 200
        stmts = [call[0][0] for call in sql_mock.query_dicts.call_args_list]
        # Shaping view is a genie-schema derived object.
        assert any(f"{self.QUOTED_GENIE}.{SHAPING_VIEW_NAME}" in stmt for stmt in stmts)
        # dq_metrics is a base table — stays in the main schema.
        assert any(f"{self.QUOTED_MAIN}.dq_metrics" in stmt for stmt in stmts)

    def test_metric_view_read_is_quoted(self, client, sql_mock):
        sql_dispatch(sql_mock, runs_rows=[runs_row()])
        assert client.get(f"/api/v1/dq-results/runs/{FQN}").status_code == 200
        # Metric view is a genie-schema derived object.
        assert f"{self.QUOTED_GENIE}.{METRIC_VIEW_NAME}" in sql_mock.query_dicts.call_args[0][0]

    def test_quarantine_read_is_quoted(self, client, sql_mock):
        assert client.get(FAILED_ROWS_URL).status_code == 200
        # Quarantine table is a base table — stays in the main schema.
        assert f"{self.QUOTED_MAIN}.dq_quarantine_records" in sql_mock.query_dicts.call_args[0][0]


# ---------------------------------------------------------------------------
# Filtered failed rows — Task 7 security invariants re-asserted
# ---------------------------------------------------------------------------


def quarantine_row(
    quarantine_id: str = "q1",
    row_data: dict[str, object] | None = None,
    errors: object = None,
    warnings: object = None,
    created_at: str = "2026-07-10 00:00:00",
    total_count: int | None = None,
) -> dict[str, str | None]:
    row: dict[str, str | None] = {
        "quarantine_id": quarantine_id,
        "run_id": "r1",
        "row_data": json.dumps(row_data if row_data is not None else {"id": 1, "amount": "12.5"}),
        "errors": json.dumps(errors) if errors is not None else None,
        "warnings": json.dumps(warnings) if warnings is not None else None,
        "created_at": created_at,
    }
    if total_count is not None:
        # COUNT(*) OVER() rides on each filtered row (Statement Execution
        # returns all columns as strings).
        row["total_count"] = str(total_count)
    return row


FAILED_ROWS_URL = f"/api/v1/dq-results/failed-rows/{FQN}"


def _quarantine_stmt(sql_mock: MagicMock) -> str:
    """The failed-rows endpoint's dq_quarantine_records read.

    On the unfiltered path the LAST statement is now the dq_metrics
    true-count read, so tests that assert on the quarantine SQL must
    select it explicitly rather than via ``call_args`` (last call).
    """
    return next(
        call[0][0] for call in reversed(sql_mock.query_dicts.call_args_list) if "dq_quarantine_records" in call[0][0]
    )


class TestFailedRowsSecurity:
    """The Task 7 invariants apply UNCHANGED to the filtered endpoint."""

    def test_denied_user_gets_200_with_empty_rows(self, client, obo_sql_mock, obo_ws_mock):
        obo_sql_mock.query.side_effect = RuntimeError("PERMISSION_DENIED: no SELECT on table")
        resp = client.get(FAILED_ROWS_URL)
        assert resp.status_code == 200
        assert resp.json() == {"rows": [], "total": 0, "suppressed": False, "run_id": None}
        # The caller does not even learn whether the table has
        # fine-grained controls.
        obo_ws_mock.tables.get.assert_not_called()

    def test_denied_user_triggers_no_sp_read(self, client, obo_sql_mock, sql_mock):
        obo_sql_mock.query.side_effect = RuntimeError("PERMISSION_DENIED")
        client.get(FAILED_ROWS_URL)
        sql_mock.query_dicts.assert_not_called()

    def test_row_filter_suppresses_sample(self, client, obo_ws_mock, sql_mock):
        obo_ws_mock.tables.get.return_value = TableInfo(
            row_filter=TableRowFilter(function_name="main.sales.f", input_column_names=["region"])
        )
        resp = client.get(FAILED_ROWS_URL)
        assert resp.json() == {"rows": [], "total": 0, "suppressed": True, "run_id": None}
        sql_mock.query_dicts.assert_not_called()

    def test_column_mask_suppresses_sample(self, client, obo_ws_mock, sql_mock):
        obo_ws_mock.tables.get.return_value = TableInfo(
            row_filter=None,
            columns=[ColumnInfo(name="ssn", mask=ColumnMask(function_name="main.sales.m"))],
        )
        assert client.get(FAILED_ROWS_URL).json()["suppressed"] is True
        sql_mock.query_dicts.assert_not_called()

    def test_metadata_failure_fails_closed_to_suppression(self, client, obo_ws_mock, sql_mock):
        obo_ws_mock.tables.get.side_effect = RuntimeError("transient UC failure")
        assert client.get(FAILED_ROWS_URL).json()["suppressed"] is True
        sql_mock.query_dicts.assert_not_called()

    def test_checks_run_in_order_before_data_fetch(self, client, obo_sql_mock, obo_ws_mock, sql_mock):
        order: list[str] = []
        obo_sql_mock.query.side_effect = lambda *a, **k: order.append("obo_select_check") or []
        obo_ws_mock.tables.get.side_effect = lambda *a, **k: order.append("fine_grained_check") or PLAIN_TABLE
        sql_mock.query_dicts.side_effect = lambda *a, **k: order.append("sp_fetch") or []
        resp = client.get(FAILED_ROWS_URL)
        assert resp.status_code == 200
        assert order == ["obo_select_check", "fine_grained_check", "sp_fetch"]

    def test_malformed_fqn_returns_400_without_any_backend_call(self, client, obo_sql_mock, obo_ws_mock, sql_mock):
        resp = client.get("/api/v1/dq-results/failed-rows/not-a-three-part-name")
        assert resp.status_code == 400
        obo_sql_mock.query.assert_not_called()
        obo_ws_mock.tables.get.assert_not_called()
        sql_mock.query_dicts.assert_not_called()

    def test_sp_query_failure_maps_to_500(self, client, sql_mock):
        sql_mock.query_dicts.side_effect = RuntimeError("warehouse down")
        assert client.get(FAILED_ROWS_URL).status_code == 500


class TestFailedRowsEntitlementPiggyback:
    """P4.1: a successful failed-rows call caches the caller's entitlement.

    The caller just proved live SELECT on the source table — the exact
    verification the Genie ``v_dq_failing_rows`` gate relies on — so the
    entitlement row is upserted here without a separate verify round-trip.
    """

    def test_success_path_records_the_entitlement(self, client, entitlement_mock):
        assert client.get(FAILED_ROWS_URL).status_code == 200
        entitlement_mock.record_entitlement.assert_called_once_with(USER_EMAIL, FQN)

    def test_obo_denial_records_nothing(self, client, obo_sql_mock, entitlement_mock):
        obo_sql_mock.query.side_effect = RuntimeError("PERMISSION_DENIED")
        client.get(FAILED_ROWS_URL)
        entitlement_mock.record_entitlement.assert_not_called()

    def test_fine_grained_suppression_records_nothing(self, client, obo_ws_mock, entitlement_mock):
        # A fine-grained-controlled table must not open in v_dq_failing_rows
        # when this endpoint itself suppresses the sample.
        obo_ws_mock.tables.get.return_value = TableInfo(
            row_filter=TableRowFilter(function_name="main.sales.f", input_column_names=["region"])
        )
        client.get(FAILED_ROWS_URL)
        entitlement_mock.record_entitlement.assert_not_called()

    def test_malformed_fqn_records_nothing(self, client, entitlement_mock):
        client.get("/api/v1/dq-results/failed-rows/not-a-three-part-name")
        entitlement_mock.record_entitlement.assert_not_called()

    def test_upsert_sits_after_both_gates(self, client, obo_sql_mock, obo_ws_mock, sql_mock, entitlement_mock):
        # Placement pin: the entitlement is recorded only once BOTH Task 7
        # gates have passed — never between them — and before the SP fetch.
        order: list[str] = []
        obo_sql_mock.query.side_effect = lambda *a, **k: order.append("obo_select_check") or []
        obo_ws_mock.tables.get.side_effect = lambda *a, **k: order.append("fine_grained_check") or PLAIN_TABLE
        entitlement_mock.record_entitlement.side_effect = lambda *a, **k: order.append("entitlement_upsert") or True
        sql_mock.query_dicts.side_effect = lambda *a, **k: order.append("sp_fetch") or []
        assert client.get(FAILED_ROWS_URL).status_code == 200
        assert order == ["obo_select_check", "fine_grained_check", "entitlement_upsert", "sp_fetch"]


class TestFailedRowsShapeAndFilters:
    def test_rows_carry_struct_enriched_failures_and_run_ts(self, client, sql_mock, monitored_tables_mock):
        # Severity/dimension/rule_id come from the failure struct's OWN
        # frozen user_metadata (stamped by the DQX engine at run time) —
        # never from a live applied-rule lookup.
        sql_mock.query_dicts.return_value = [
            quarantine_row(
                "q1",
                row_data={"id": 1, "amount": None},
                errors=[
                    {
                        "name": "c1",
                        "message": "id is null",
                        "columns": ["id"],
                        "user_metadata": {
                            "severity": "High",
                            "dimension": "Completeness",
                            "registry_rule_id": "rule-1",
                        },
                    }
                ],
            )
        ]
        body = client.get(FAILED_ROWS_URL).json()
        assert body["total"] is None
        row = body["rows"][0]
        assert row["record_key"] == "q1"
        assert row["row_values"] == {"id": "1", "amount": None}
        assert row["failed_columns"] == ["id"]
        assert row["run_ts"] == "2026-07-10 00:00:00"
        assert row["failures"] == [
            {
                "rule_id": "rule-1",
                "rule_name": "c1",
                "quality_dimension": "Completeness",
                "severity": "High",
                "message": "id is null",
                "columns": ["id"],
            }
        ]
        monitored_tables_mock.get_by_table_fqn.assert_not_called()

    def test_unattributed_failures_have_null_metadata(self, client, sql_mock):
        sql_mock.query_dicts.return_value = [
            quarantine_row("q1", errors=[{"name": "adhoc", "message": "boom", "columns": []}])
        ]
        failure = client.get(FAILED_ROWS_URL).json()["rows"][0]["failures"][0]
        assert failure["rule_id"] is None
        assert failure["quality_dimension"] is None
        assert failure["severity"] is None
        assert failure["rule_name"] == "adhoc"

    def _two_rows(self, sql_mock):
        sql_mock.query_dicts.return_value = [
            quarantine_row(
                "q1",
                errors=[
                    {
                        "name": "c1",
                        "message": "m1",
                        "columns": ["id"],
                        "user_metadata": {"severity": "High", "dimension": "Completeness"},
                    }
                ],
            ),
            quarantine_row(
                "q2",
                errors=[
                    {
                        "name": "c2",
                        "message": "m2",
                        "columns": ["amount"],
                        "user_metadata": {"severity": "Low", "dimension": "Validity"},
                    }
                ],
            ),
        ]

    # NOTE ON FILTER SEMANTICS: the facet predicates (dimension/severity/
    # rule/column) are now pushed into the warehouse as VARIANT predicates
    # over errors/warnings (a single query, COUNT(*) OVER() for the total) —
    # they are no longer applied app-side. The MagicMock SQL seam returns
    # canned rows regardless of the WHERE clause, so these unit tests pin the
    # generated SQL PREDICATE (structure + strict escaping); end-to-end
    # semantic parity with the old app-side filter is proven against live
    # data (see the results-performance validation).

    def test_rule_filter_pushes_id_or_name_predicate(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"rule": "c1"})
        stmt = _quarantine_stmt(sql_mock)
        # rule identity: registry_rule_id OR (user_metadata.name -> struct name)
        assert "variant_get(f, '$.user_metadata.registry_rule_id', 'string') IN ('c1')" in stmt
        assert "variant_get(f, '$.name', 'string')) IN ('c1')" in stmt
        # applied to BOTH errors and warnings, ORed
        assert "cast(errors as array<variant>)" in stmt
        assert "cast(warnings as array<variant>)" in stmt

    def test_severity_filter_pushes_metadata_predicate(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"severity": "Low"})
        stmt = _quarantine_stmt(sql_mock)
        assert "variant_get(f, '$.user_metadata.severity', 'string') IN ('Low')" in stmt

    def test_dimension_filter_pushes_metadata_predicate(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"dimension": "Completeness"})
        stmt = _quarantine_stmt(sql_mock)
        assert "variant_get(f, '$.user_metadata.dimension', 'string') IN ('Completeness')" in stmt

    def test_column_filter_pushes_columns_with_mapped_fallback(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"column": "amount"})
        stmt = _quarantine_stmt(sql_mock)
        assert "arrays_overlap(" in stmt
        assert "cast(variant_get(f, '$.columns') as array<string>)" in stmt
        assert "user_metadata.mapped_columns" in stmt
        assert "array('amount')" in stmt

    def test_tag_filter_pushes_rule_picks_as_one_or_group(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"tag": ["rule:domain=finance", "!rule:domain", "rule:pii"]})
        stmt = _quarantine_stmt(sql_mock)
        domain = "element_at(from_json(to_json(variant_get(f, '$.user_metadata')), 'map<string,string>'), 'domain')"
        pii = "element_at(from_json(to_json(variant_get(f, '$.user_metadata')), 'map<string,string>'), 'pii')"
        assert f"({domain} = 'finance' OR {domain} IS NULL OR {pii} IS NOT NULL)" in stmt
        assert "cast(errors as array<variant>)" in stmt
        assert "cast(warnings as array<variant>)" in stmt

    def test_a_table_tag_the_table_carries_matches_every_failed_row(self, client, sql_mock, uc_tags):
        uc_tags[FQN] = CurrentTableTags(object_tags={"table:tier": "gold"})
        client.get(FAILED_ROWS_URL, params={"tag": ["table:tier=gold", "rule:domain=finance"]})
        assert "element_at(" not in _quarantine_stmt(sql_mock)

    def test_a_table_tag_the_table_lacks_matches_no_failed_row_by_itself(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"tag": ["table:tier=gold"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "element_at(" not in stmt
        assert "(false OR false)" in stmt

    def test_column_tag_picks_push_the_tagged_columns(self, client, sql_mock, uc_tags):
        uc_tags[FQN] = CurrentTableTags(
            column_tags={"name": {"column:pii": "name"}, "phone": {"column:pii": "phone"}},
        )
        client.get(FAILED_ROWS_URL, params={"tag": ["column:pii=phone", "!column:pii"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "arrays_overlap(coalesce(cast(variant_get(f, '$.columns') as array<string>)" in stmt
        assert "array('phone'))" in stmt
        assert "NOT coalesce(arrays_overlap(" in stmt
        assert "array('name', 'phone')), false)" in stmt

    def test_an_untagged_column_pick_keeps_failures_of_checks_without_columns(self, client, sql_mock, uc_tags):
        # A columnless check has NULL columns, so the overlap is NULL and must count as "no tagged column".
        uc_tags[FQN] = CurrentTableTags(column_tags={"email": {"column:pii": "email"}})
        client.get(FAILED_ROWS_URL, params={"tag": ["!column:pii"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "NOT coalesce(arrays_overlap(coalesce(cast(variant_get(f, '$.columns') as array<string>)" in stmt
        assert "array('email')), false)" in stmt
        assert "NOT arrays_overlap(" not in stmt

    def test_studio_metadata_keys_are_not_rule_tags_in_the_pushdown(self, client, sql_mock):
        # Studio's own keys (here severity) never count as rule tags, matching the aggregates.
        client.get(FAILED_ROWS_URL, params={"tag": ["rule:severity=High", "rule:severity"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "'severity')" not in stmt
        assert "(false OR false)" in stmt

    def test_an_untagged_pick_of_a_studio_metadata_key_matches_every_failed_row(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"tag": ["!rule:severity"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "f -> (true)" in stmt

    def test_tag_key_and_value_are_sql_escaped(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"tag": ["rule:owner's=a'b"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "'owner''s'" in stmt
        assert "'a''b'" in stmt

    def test_repeatable_facets_are_ored_into_in_list(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"rule": ["c1", "c2"]})
        stmt = _quarantine_stmt(sql_mock)
        assert "IN ('c1', 'c2')" in stmt

    def test_multiple_facets_are_anded(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"severity": "High", "dimension": "Completeness"})
        stmt = _quarantine_stmt(sql_mock)
        # Two per-facet (errors OR warnings) groups joined by AND.
        assert "') IN ('High'" in stmt
        assert "') IN ('Completeness'" in stmt
        assert ") AND (" in stmt

    def test_filtered_query_selects_count_over_window(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"rule": "c1"})
        stmt = _quarantine_stmt(sql_mock)
        assert "COUNT(*) OVER () AS total_count" in stmt

    def test_filtered_total_is_read_from_count_over_column(self, client, sql_mock):
        # COUNT(*) OVER() rides on each returned row; the endpoint reads it off
        # the first row as the true filtered total (independent of page size).
        sql_mock.query_dicts.return_value = [
            quarantine_row("q1", errors=[{"name": "c1", "message": "m", "columns": ["id"]}], total_count=1183)
        ]
        body = client.get(FAILED_ROWS_URL, params={"limit": 1, "rule": "c1"}).json()
        assert len(body["rows"]) == 1
        assert body["total"] == 1183  # NOT len(rows)

    def test_empty_filtered_result_reports_zero_total(self, client, sql_mock):
        sql_mock.query_dicts.return_value = []
        body = client.get(FAILED_ROWS_URL, params={"rule": "no-such-rule"}).json()
        assert body["rows"] == []
        assert body["total"] == 0

    def test_facet_values_are_strict_escaped_against_injection(self, client, sql_mock):
        # A malicious facet value must not break out of the string literal.
        client.get(FAILED_ROWS_URL, params={"severity": "x') OR 1=1 --"})
        stmt = _quarantine_stmt(sql_mock)
        # Single-quote doubled; the payload stays inside the literal.
        assert "x'') OR 1=1 --" in stmt
        assert "'x') OR 1=1" not in stmt

    def test_facet_value_trailing_backslash_is_neutralized(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"rule": "evil\\"})
        stmt = _quarantine_stmt(sql_mock)
        # Backslash doubled so it cannot escape the closing quote.
        assert "evil\\\\" in stmt

    def test_unfiltered_scan_uses_limit(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"limit": 7})
        assert "LIMIT 7" in _quarantine_stmt(sql_mock)

    def test_query_orders_with_quarantine_id_tiebreak(self, client, sql_mock):
        # Bulk quarantine writes stamp one created_at across the whole run, so
        # a deterministic tiebreak is required for stable paging.
        client.get(FAILED_ROWS_URL)
        assert "ORDER BY created_at DESC, quarantine_id DESC" in _quarantine_stmt(sql_mock)

    def test_offset_is_pushed_for_pagination(self, client, sql_mock):
        client.get(FAILED_ROWS_URL, params={"limit": 50, "offset": 100})
        stmt = _quarantine_stmt(sql_mock)
        assert "LIMIT 50 OFFSET 100" in stmt

    @pytest.mark.parametrize("limit", [0, 100001])
    def test_out_of_range_limit_is_rejected(self, client, sql_mock, limit):
        resp = client.get(FAILED_ROWS_URL, params={"limit": limit})
        assert resp.status_code == 422
        sql_mock.query_dicts.assert_not_called()

    def test_negative_offset_is_rejected(self, client, sql_mock):
        resp = client.get(FAILED_ROWS_URL, params={"offset": -1})
        assert resp.status_code == 422
        sql_mock.query_dicts.assert_not_called()


class TestFailedRowsTrueTotal:
    """B2-99: with no active facets, *total* is the run's TRUE distinct
    failing-row count from dq_metrics (input_row_count - valid_row_count),
    independent of the capped preview scan — the "download to view all N"
    headline must report the real count, not len(sample)."""

    @staticmethod
    def _metrics_stmts(sql_mock: MagicMock) -> list[str]:
        return [
            call[0][0]
            for call in sql_mock.query_dicts.call_args_list
            if "dq_metrics" in call[0][0] and "dq_quarantine_records" not in call[0][0]
        ]

    def test_unfiltered_total_is_true_metrics_count_not_capped_sample(self, client, sql_mock):
        # The page is capped at *limit* IN SQL (LIMIT pushed down); the mock
        # returns the one row the warehouse would. The headline total is the
        # run's real failing-row count from dq_metrics: 5000 - 200 = 4800,
        # independent of the returned page size.
        sql_dispatch(
            sql_mock,
            quarantine_rows=[quarantine_row("q1")],
            metrics_rows=[metrics_row(FQN, "r1", input_rows=5000, valid_rows=200)],
        )
        body = client.get(FAILED_ROWS_URL, params={"limit": 1}).json()
        assert "LIMIT 1 OFFSET 0" in _quarantine_stmt(sql_mock)  # cap enforced in SQL
        assert len(body["rows"]) == 1
        assert body["total"] == 4800  # NOT the page size

    def test_pinned_run_total_uses_that_runs_metrics(self, client, sql_mock):
        sql_dispatch(
            sql_mock,
            quarantine_rows=[quarantine_row("q1")],
            metrics_rows=[
                metrics_row(FQN, "r1", input_rows=10, valid_rows=9),
                metrics_row(FQN, "r2", input_rows=1000, valid_rows=40),
            ],
        )
        body = client.get(FAILED_ROWS_URL, params={"run_id": "r2"}).json()
        assert body["total"] == 960  # r2's count, not r1's (1) or the sample size

    def test_missing_metrics_reports_unknown_total(self, client, sql_mock):
        # dq_metrics has no row for the run — do not pretend the page size
        # is the full set (downloads would stop after one page).
        sql_dispatch(sql_mock, quarantine_rows=[quarantine_row("q1")], metrics_rows=[])
        assert client.get(FAILED_ROWS_URL).json()["total"] is None

    def test_faceted_total_skips_metrics_read(self, client, sql_mock):
        # With filters active the true FILTERED count can't come from the
        # mode-wide metrics number (it counts EVERY failing row of the run,
        # whatever check failed). The filtered path reads COUNT(*) OVER() off
        # the (single) pushdown query and issues no dq_metrics read.
        sql_mock.query_dicts.return_value = [
            quarantine_row("q1", errors=[{"name": "c1", "message": "m", "columns": ["id"]}], total_count=1)
        ]
        body = client.get(FAILED_ROWS_URL, params={"rule": "c1"}).json()
        assert body["total"] == 1
        assert self._metrics_stmts(sql_mock) == []

    def test_faceted_total_is_single_query_no_separate_count_scan(self, client, sql_mock):
        # item 63 + performance: the filtered headline is the TRUE count of
        # matching rows across the whole run (COUNT(*) OVER(), computed before
        # LIMIT/OFFSET), read off the returned page — never the page size, and
        # WITHOUT a second 100k count-scan pass. Exactly ONE quarantine query.
        sql_mock.query_dicts.return_value = [
            quarantine_row("q1", errors=[{"name": "c1", "message": "m", "columns": ["id"]}], total_count=1183)
        ]
        body = client.get(FAILED_ROWS_URL, params={"limit": 1, "rule": "c1"}).json()
        assert len(body["rows"]) == 1  # page stays capped at limit
        assert body["total"] == 1183  # true filtered count from COUNT(*) OVER()
        quarantine_calls = [c for c in sql_mock.query_dicts.call_args_list if "dq_quarantine_records" in c[0][0]]
        assert len(quarantine_calls) == 1  # no separate count-scan pass

    def test_no_rows_yields_zero_total_without_metrics_read(self, client, sql_mock):
        sql_dispatch(sql_mock, quarantine_rows=[])
        body = client.get(FAILED_ROWS_URL).json()
        assert body["total"] == 0
        assert self._metrics_stmts(sql_mock) == []


# ---------------------------------------------------------------------------
# include_drafts — published-only defaults everywhere (Task P3.3)
# ---------------------------------------------------------------------------


class TestIncludeDrafts:
    """Every dq-results read defaults to published runs only; the
    ``include_drafts=true`` escape hatch drops the run_mode filter. The
    view's ``run_mode`` column already resolves the stamped run-level tag
    (untagged legacy runs classify as published), so the routes filter one
    column — which is exactly what these tests pin."""

    CHECK_ROW_ENDPOINTS = [
        f"/api/v1/dq-results/table/{FQN}",
        "/api/v1/dq-results/global",
        "/api/v1/dq-results/product/p1",
        "/api/v1/dq-results/rule/rule-1",
    ]

    @pytest.fixture(autouse=True)
    def _scoping(self, data_products_mock, apply_rules_mock, monitored_tables_mock):
        data_products_mock.get.return_value = product_detail("p1", [("b1", FQN)])
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1")
        ]
        monitored_tables_mock.get.return_value = binding_detail("b1", FQN)

    def _shaping_stmts(self, sql_mock) -> list[str]:
        return [
            call[0][0]
            for call in sql_mock.query_dicts.call_args_list
            if SHAPING_VIEW_NAME in call[0][0]
            and ASOF_VIEW_NAME not in call[0][0]
            and "dq_quarantine_records" not in call[0][0]
        ]

    def _asof_stmts(self, sql_mock) -> list[str]:
        return [call[0][0] for call in sql_mock.query_dicts.call_args_list if ASOF_VIEW_NAME in call[0][0]]

    @pytest.mark.parametrize("url", CHECK_ROW_ENDPOINTS)
    def test_asof_reads_default_to_the_published_partition(self, client, sql_mock, url):
        # The as-of view pre-computes one expansion per run universe; the
        # default read selects the published-runs-only partition (run_mode
        # filtering happens INSIDE the view's partition build, so the read
        # never filters run_mode itself).
        sql_dispatch(sql_mock)
        assert client.get(url).status_code == 200
        stmts = self._asof_stmts(sql_mock)
        assert all("evaluated_row_count" in stmt for stmt in stmts)
        if "/table/" not in url:
            # Multi-table scopes fetch the expansion; the table endpoint
            # never does (its per-run rows are the degenerate expansion).
            assert stmts, "expected an as-of expansion read"
        else:
            assert stmts == []
        assert all("include_drafts = false" in stmt for stmt in stmts)

    @pytest.mark.parametrize("url", CHECK_ROW_ENDPOINTS)
    def test_include_drafts_selects_the_drafts_inclusive_partition(self, client, sql_mock, url):
        sql_dispatch(sql_mock)
        assert client.get(url, params={"include_drafts": "true"}).status_code == 200
        for stmt in self._asof_stmts(sql_mock):
            assert "include_drafts = true" in stmt

    def test_breakdown_axes_skip_the_asof_fetch(self, client, sql_mock):
        # The expansion feeds only the trend series — a breakdown-only
        # request must not pay for the extra warehouse read.
        sql_dispatch(sql_mock)
        assert client.get("/api/v1/dq-results/product/p1", params={"axes": "breakdown"}).status_code == 200
        assert self._asof_stmts(sql_mock) == []

    def test_asof_fetch_scopes_to_the_member_table_list(self, client, sql_mock):
        sql_dispatch(sql_mock)
        assert client.get("/api/v1/dq-results/product/p1").status_code == 200
        (stmt,) = self._asof_stmts(sql_mock)
        assert f"input_location IN ('{FQN}')" in stmt
        assert "CAST(as_of_time AS STRING) AS run_date" in stmt

    @pytest.mark.parametrize("url", CHECK_ROW_ENDPOINTS)
    def test_check_row_reads_default_to_published_runs(self, client, sql_mock, url):
        sql_dispatch(sql_mock)
        assert client.get(url).status_code == 200
        stmts = self._shaping_stmts(sql_mock)
        assert stmts, "expected a shaping-view read"
        assert all("run_mode = 'published'" in stmt for stmt in stmts)

    @pytest.mark.parametrize("url", CHECK_ROW_ENDPOINTS)
    def test_include_drafts_drops_the_run_mode_filter(self, client, sql_mock, url):
        sql_dispatch(sql_mock)
        assert client.get(url, params={"include_drafts": "true"}).status_code == 200
        for stmt in self._shaping_stmts(sql_mock):
            # The run_mode FILTER is dropped; run_mode is still SELECTED (it
            # feeds the trend draft flag, B2-136) — so assert on the predicate.
            assert "run_mode = " not in stmt

    def test_legacy_untagged_rows_flow_through_unchanged(self, client, sql_mock):
        # Untagged-run resolution lives in the VIEW (COALESCE over the
        # stamped tag, defaulting to 'published') — a legacy run the view
        # resolved to 'published' arrives as an ordinary row and is served
        # normally.
        sql_dispatch(sql_mock, check_rows=[check_row("legacy_check", errors=2, total=10)])
        body = client.get(f"/api/v1/dq-results/table/{FQN}").json()
        assert [g["label"] for g in body["by_rule"]] == ["legacy_check"]
        assert "run_mode = 'published'" in self._shaping_stmts(sql_mock)[0]

    @pytest.mark.parametrize(
        "url",
        [f"/api/v1/dq-results/runs/{FQN}", "/api/v1/dq-results/product/p1/runs"],
    )
    def test_runs_lists_default_to_published_runs(self, client, sql_mock, url):
        sql_dispatch(sql_mock, runs_rows=[runs_row()])
        assert client.get(url).status_code == 200
        stmt = sql_mock.query_dicts.call_args[0][0]
        assert METRIC_VIEW_NAME in stmt
        assert "run_mode = 'published'" in stmt

    @pytest.mark.parametrize(
        "url",
        [f"/api/v1/dq-results/runs/{FQN}", "/api/v1/dq-results/product/p1/runs"],
    )
    def test_runs_lists_include_drafts_drops_the_filter_and_badges_rows(self, client, sql_mock, url):
        sql_dispatch(
            sql_mock,
            runs_rows=[
                runs_row("r2", "2026-07-02 00:00:00", run_mode="draft"),
                runs_row("r1", run_mode="published"),
            ],
        )
        body = client.get(url, params={"include_drafts": "true"}).json()
        stmt = sql_mock.query_dicts.call_args[0][0]
        assert "run_mode = 'published'" not in stmt
        # Each row still carries its run_mode so the picker can badge drafts.
        assert [r["run_mode"] for r in body["rows"]] == ["draft", "published"]

    def test_failed_rows_default_scopes_to_the_latest_published_run(self, client, sql_mock, app_config):
        # dq_quarantine_records has no run_mode column — the default resolves
        # the table's single LATEST published run via the shaping view (the
        # /dq-score latest-run pattern), never the accumulated pile of every
        # published run's rows.
        sql_dispatch(sql_mock, quarantine_rows=[quarantine_row("q1")])
        body = client.get(FAILED_ROWS_URL).json()
        assert body["rows"]
        stmt = _quarantine_stmt(sql_mock)
        assert "dq_quarantine_records" in stmt
        assert (
            f"run_id = (SELECT run_id FROM "
            f"`{app_config.catalog}`.`{app_config.genie_schema_name}`.{SHAPING_VIEW_NAME} "
            f"WHERE input_location = '{FQN}' AND run_mode = 'published' "
            f"ORDER BY run_time DESC LIMIT 1)" in stmt
        )

    def test_failed_rows_include_drafts_widens_which_run_is_latest(self, client, sql_mock):
        # include_drafts widens which runs QUALIFY as "latest" (the run_mode
        # filter drops from the resolve subselect) — never the run count.
        sql_dispatch(sql_mock, quarantine_rows=[quarantine_row("q1")])
        body = client.get(FAILED_ROWS_URL, params={"include_drafts": "true"}).json()
        assert body["rows"]
        stmt = _quarantine_stmt(sql_mock)
        assert "run_mode" not in stmt
        assert SHAPING_VIEW_NAME in stmt
        assert "run_id = (SELECT run_id FROM" in stmt
        assert "ORDER BY run_time DESC LIMIT 1)" in stmt

    def test_failed_records_lookup_is_not_run_mode_filtered(self, client, sql_mock):
        # _fetch_failed_records_by_run is a lookup map consulted only for
        # the (table, run) keys already present in the filtered check rows —
        # filtering it again would be redundant, so the dq_metrics read
        # stays mode-agnostic by design.
        sql_dispatch(sql_mock, check_rows=[check_row("c1", errors=1, total=10)])
        client.get(f"/api/v1/dq-results/table/{FQN}")
        metrics_stmts = [
            call[0][0]
            for call in sql_mock.query_dicts.call_args_list
            if "dq_metrics" in call[0][0] and SHAPING_VIEW_NAME not in call[0][0]
        ]
        assert metrics_stmts and all("run_mode" not in stmt for stmt in metrics_stmts)


# ---------------------------------------------------------------------------
# Failed rows — single-run scoping (P5.5: no stacking across runs)
# ---------------------------------------------------------------------------


class TestFailedRowsRunScoping:
    """Failing records are per-run: the endpoint returns exactly ONE run's
    rows. Default = the table's latest run (resolved backend-side, the
    dq-score ``ORDER BY run_time DESC LIMIT 1`` pattern); an explicit
    ``run_id`` pins exactly that run."""

    def _two_run_dispatch(self, sql_mock) -> None:
        """Emulate the warehouse over quarantine rows from TWO runs: an
        explicit run equality returns that run's rows; the latest-run
        resolve subselect returns the newest run's (r2)."""
        rows_by_run = {
            "r1": quarantine_row("q-old", created_at="2026-07-01 00:00:00"),
            "r2": quarantine_row("q-new", created_at="2026-07-10 00:00:00"),
        }

        def dispatch(stmt: str, **_kwargs: object) -> list[dict[str, str | None]]:
            # The unfiltered path also reads dq_metrics for the run's true
            # failing-row count; it has no canned rows here (the fallback
            # keeps total == len(matched)).
            if "dq_metrics" in stmt and "dq_quarantine_records" not in stmt:
                return []
            assert "dq_quarantine_records" in stmt
            for run, row in rows_by_run.items():
                if f"run_id = '{run}'" in stmt:
                    return [row]
            if "ORDER BY run_time DESC LIMIT 1" in stmt:
                return [rows_by_run["r2"]]
            # An unscoped read would stack both runs — the failure mode
            # this task removes.
            return list(rows_by_run.values())

        sql_mock.query_dicts.side_effect = dispatch

    def test_default_returns_only_the_newest_runs_rows(self, client, sql_mock):
        self._two_run_dispatch(sql_mock)
        body = client.get(FAILED_ROWS_URL).json()
        assert [r["record_key"] for r in body["rows"]] == ["q-new"]
        assert body["total"] is None

    def test_default_never_uses_the_stacking_in_subselect(self, client, sql_mock):
        sql_dispatch(sql_mock, quarantine_rows=[quarantine_row("q1")])
        client.get(FAILED_ROWS_URL)
        stmt = _quarantine_stmt(sql_mock)
        assert "run_id IN (" not in stmt
        assert "run_id = (SELECT run_id FROM" in stmt

    def test_explicit_run_id_returns_exactly_that_run(self, client, sql_mock):
        self._two_run_dispatch(sql_mock)
        body = client.get(FAILED_ROWS_URL, params={"run_id": "r1"}).json()
        assert [r["record_key"] for r in body["rows"]] == ["q-old"]
        stmt = _quarantine_stmt(sql_mock)
        assert "run_id = 'r1'" in stmt
        # A pinned run needs no latest-run resolve.
        assert SHAPING_VIEW_NAME not in stmt

    def test_explicit_run_id_wins_over_include_drafts(self, client, sql_mock):
        self._two_run_dispatch(sql_mock)
        body = client.get(FAILED_ROWS_URL, params={"run_id": "r1", "include_drafts": "true"}).json()
        assert [r["record_key"] for r in body["rows"]] == ["q-old"]
        assert "run_id = 'r1'" in _quarantine_stmt(sql_mock)

    @pytest.mark.parametrize("run_id", ["ab'c", "x' OR '1'='1", "run id"])
    def test_unsafe_run_id_is_rejected_before_the_obo_gates(self, client, sql_mock, obo_sql_mock, obo_ws_mock, run_id):
        resp = client.get(FAILED_ROWS_URL, params={"run_id": run_id})
        assert resp.status_code == 400
        obo_sql_mock.query.assert_not_called()
        obo_ws_mock.tables.get.assert_not_called()
        sql_mock.query_dicts.assert_not_called()


# ---------------------------------------------------------------------------
# run_id charset validation (SQL-literal safety)
# ---------------------------------------------------------------------------


class TestRunIdValidation:
    """run_id is user input interpolated into a SQL string literal, and
    ``escape_sql_string`` deliberately does NOT escape backslashes — so a
    charset allowlist must reject anything that could break out of the
    literal, with 400 BEFORE any SQL is issued (repo rule: no unvalidated
    user input into SQL strings)."""

    ADVERSARIAL_RUN_IDS = [
        "abc\\",  # trailing backslash consumes the closing quote
        "ab'c",  # embedded single quote
        "x' OR '1'='1",  # classic literal break-out
        "run\nid",  # control character
        "run id",  # whitespace
    ]

    ENDPOINTS = [
        f"/api/v1/dq-results/table/{FQN}",
        "/api/v1/dq-results/product/p1",
        "/api/v1/dq-results/rule/rule-1",
        "/api/v1/dq-results/global",
        FAILED_ROWS_URL,
    ]

    @pytest.mark.parametrize("url", ENDPOINTS)
    @pytest.mark.parametrize("run_id", ADVERSARIAL_RUN_IDS)
    def test_unsafe_run_id_is_rejected_with_400_before_any_sql(
        self, client, sql_mock, data_products_mock, apply_rules_mock, url, run_id
    ):
        data_products_mock.get.return_value = product_detail("p1", [("b1", FQN)])
        apply_rules_mock.list_bindings_for_rule.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="rule-1")
        ]
        resp = client.get(url, params={"run_id": run_id})
        assert resp.status_code == 400
        sql_mock.query_dicts.assert_not_called()

    @pytest.mark.parametrize(
        "run_id",
        [
            "0e4a3c9a-9d5e-4a2e-8f0a-1b2c3d4e5f6a",  # observer uuid4 format
            "run_2026-07-10T12:00:00.123",  # prefixed/timestamped override
        ],
    )
    def test_safe_run_ids_are_accepted(self, client, sql_mock, run_id):
        sql_dispatch(sql_mock)
        resp = client.get(f"/api/v1/dq-results/table/{FQN}", params={"run_id": run_id})
        assert resp.status_code == 200
        stmt = sql_mock.query_dicts.call_args_list[0][0][0]
        assert f"run_id = '{run_id}'" in stmt


# ---------------------------------------------------------------------------
# RBAC
# ---------------------------------------------------------------------------


class TestRbac:
    @pytest.mark.parametrize(
        "operation_id",
        [
            "listResultSeverities",
            "listResultDimensions",
            "getGlobalResults",
            "getRuleResults",
            "getProductResults",
            "getProductResultsRuns",
            "getDqResultsFailedRows",
            "getDqResultsRuns",
            "getTableResults",
            "refreshDqScores",
        ],
    )
    def test_route_is_gated_for_all_roles(self, operation_id):
        """Results reads are viewer-visible, like the dq-score routes."""
        from databricks_labs_dqx_app.backend.routes.v1 import dq_results

        for route in dq_results.router.routes:
            if getattr(route, "operation_id", None) != operation_id:
                continue
            for dep in route.dependencies:
                for cell in getattr(dep.dependency, "__closure__", None) or ():
                    val = cell.cell_contents
                    if isinstance(val, tuple) and val and all(isinstance(v, UserRole) for v in val):
                        assert set(val) == {
                            UserRole.ADMIN,
                            UserRole.RULE_APPROVER,
                            UserRole.RULE_AUTHOR,
                            UserRole.VIEWER,
                        }
                        return
        raise AssertionError(f"No require_role dependency found for {operation_id}")


# ---------------------------------------------------------------------------
# POST /refresh-scores (P3.4 score-cache refresh trigger)
# ---------------------------------------------------------------------------


class TestRefreshScores:
    def test_refreshes_tables_products_and_global(self, client, score_cache_mock):
        score_cache_mock.refresh_all_for_tables.return_value = (2, 1)
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": [FQN, "dev.s.t2"]})
        assert resp.status_code == 200
        body = resp.json()
        assert body == {"refreshed_tables": 2, "refreshed_products": 1, "global_refreshed": True}
        score_cache_mock.refresh_all_for_tables.assert_called_once_with([FQN, "dev.s.t2"])

    def test_invalid_fqn_is_rejected_before_the_service_runs(self, client, score_cache_mock):
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": ["bad`fqn"]})
        assert resp.status_code == 400
        score_cache_mock.refresh_all_for_tables.assert_not_called()

    def test_empty_list_is_a_422(self, client, score_cache_mock):
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": []})
        assert resp.status_code == 422
        score_cache_mock.refresh_all_for_tables.assert_not_called()

    def test_list_longer_than_the_cap_is_a_422(self, client, score_cache_mock):
        fqns = [f"main.s.t{i}" for i in range(101)]
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": fqns})
        assert resp.status_code == 422
        score_cache_mock.refresh_all_for_tables.assert_not_called()

    def test_exactly_at_the_cap_is_accepted(self, client, score_cache_mock):
        fqns = [f"main.s.t{i}" for i in range(100)]
        score_cache_mock.refresh_all_for_tables.return_value = (100, 0)
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": fqns})
        assert resp.status_code == 200

    def test_service_failure_maps_to_500(self, client, score_cache_mock):
        score_cache_mock.refresh_all_for_tables.side_effect = RuntimeError("warehouse down")
        resp = client.post("/api/v1/dq-results/refresh-scores", json={"table_fqns": [FQN]})
        assert resp.status_code == 500


def test_catalog_gate_matches_quoted_dotted_catalogs_and_escapes_strictly():
    from databricks_labs_dqx_app.backend.routes.v1.dq_results import _catalog_gate_predicates

    [pred] = _catalog_gate_predicates(frozenset({"my.catalog", "o'k\\"}))
    assert "startswith(input_location, '`my.catalog`.')" in pred
    assert "startswith(input_location, 'o''k\\\\.')" in pred
    assert _catalog_gate_predicates(frozenset()) == ["false"]
    assert _catalog_gate_predicates(None) == []
