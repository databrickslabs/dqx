"""Tests for the ``/monitored-tables`` route handlers.

Follows ``test_registry_rules_routes.py``'s convention: call the route
functions directly with mocked dependencies (``MonitoredTableService``, OBO
``WorkspaceClient``) rather than spinning up a FastAPI ``TestClient`` — the
routes themselves are thin adapters over ``MonitoredTableService``, whose
behaviour is already covered by ``test_monitored_table_service.py``.
"""

import json
import logging
from unittest.mock import AsyncMock, MagicMock, create_autospec, patch

import pytest
from databricks.sdk.errors import NotFound, PermissionDenied
from fastapi import HTTPException
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.services.scheduler_wake import SchedulerWakeMarker
from databricks_labs_dqx_app.backend.models import (
    ApplyRuleIn,
    BulkRegisterMonitoredTablesIn,
    DesiredAppliedRuleIn,
    LifecycleRationaleIn,
    RegisterMonitoredTableIn,
    SaveAppliedRulesIn,
    SetAppliedRulePinIn,
    SetAppliedRuleSeverityOverrideIn,
)
from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.common.permissions import Privilege
from databricks_labs_dqx_app.backend.services.lifecycle_history import HistoryEvent, LifecycleHistoryService
from databricks_labs_dqx_app.backend.registry_models import (
    AppliedRule,
    MonitoredTable,
    MonitoredTableVersion,
    RegistryRule,
    RuleDefinition,
)
from databricks_labs_dqx_app.backend.services.pending_application_service import PendingApplication
from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService
from databricks_labs_dqx_app.backend.routes.v1 import monitored_tables as mt_routes
from databricks_labs_dqx_app.backend.services.monitored_table_versions import RuleChange
from databricks_labs_dqx_app.backend.routes.v1.monitored_tables import (
    apply_rule_to_table,
    approve_monitored_table,
    bulk_register_monitored_tables,
    delete_monitored_table,
    get_monitored_table,
    get_monitored_table_changes,
    get_monitored_table_profile,
    list_monitored_table_history,
    list_monitored_table_versions,
    list_implemented_rules,
    list_monitored_tables,
    list_pending_applications,
    list_tag_suggestions,
    register_monitored_table,
    reject_monitored_table,
    remove_applied_rule,
    revert_monitored_table,
    run_monitored_table,
    save_applied_rules,
    set_applied_rule_pin,
    set_applied_rule_severity_override,
    submit_monitored_table,
    suggest_rules_for_table,
    update_monitored_table_owner,
    update_monitored_table_schedule,
)
from databricks_labs_dqx_app.backend.models import (
    RunMonitoredTableIn,
    UpdateMonitoredTableOwnerIn,
    UpdateMonitoredTableScheduleIn,
)
from databricks_labs_dqx_app.backend.services.binding_run_service import (
    BindingNotFoundError,
    BindingRunError,
    BindingRunResult,
    MissingSnapshotError,
    NeverApprovedError,
)
from databricks_labs_dqx_app.backend.services.apply_rules_service import (
    MappingIncompleteError,
    RuleNotPublishedError,
)
from databricks_labs_dqx_app.backend.services.materializer import MaterializationError, Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_versions import MonitoredTableVersionService
from databricks_labs_dqx_app.backend.services.rules_catalog_service import RuleCatalogEntry, RulesCatalogService
from databricks_labs_dqx_app.backend.services.rule_suggester import RuleSuggestion, SuggestRulesResult
from databricks_labs_dqx_app.backend.services.tag_suggestion_service import TagRuleSuggestion
from databricks_labs_dqx_app.backend.services.monitored_table_service import (
    AppliedRuleSummary,
    BulkRegisterResult,
    DuplicateMonitoredTableError,
    LatestProfile,
    MonitoredTableDetail,
    MonitoredTableService,
    MonitoredTableSummary,
)
from tests.conftest import make_spec_sql_executor_mock


def _table(binding_id: str = "b1", table_fqn: str = "cat.schema.tbl", status: str = "draft") -> MonitoredTable:
    return MonitoredTable(binding_id=binding_id, table_fqn=table_fqn, status=status)


def _approved_table(version: int) -> MonitoredTable:
    return MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status="approved", version=version)


def _mock_obo_ws(user_email: str = "alice@x") -> MagicMock:
    obo = MagicMock()
    me = MagicMock()
    me.user_name = user_email
    obo.current_user.me.return_value = me
    return obo


def _submit_mt_extra() -> dict:
    """Extra submit-route deps with approvals mode = ``enabled`` (no auto-approve).

    Keeps the pre-existing submit tests asserting today's pending-approval
    behaviour; the auto-approve modes are covered in ``test_approvals_mode.py``.
    """
    app_settings = MagicMock()
    app_settings.get_approvals_mode.return_value = "enabled"
    return {
        "version_svc": MagicMock(),
        "history": MagicMock(),
        "app_settings": app_settings,
        "draft_run_gate": MagicMock(),
        "perms": MagicMock(),
        "role": UserRole.RULE_AUTHOR,
        "principal_ids": frozenset(),
    }


def _read_perm_deps(perms: MagicMock | None = None, user_email: str = "alice@x") -> dict:
    """Deps of the read routes gated by ``require_object(SELECT)`` on the binding.

    The profile / version-checks / pending-applications handlers each resolve
    the caller from the OBO client and authorize per object, so every call site
    has to supply the whole quartet.
    """
    return {
        "obo_ws": _mock_obo_ws(user_email),
        "role": UserRole.ADMIN,
        "principal_ids": frozenset(),
        "perms": perms if perms is not None else create_autospec(PermissionsService, instance=True),
    }


def _mock_discovery(owner: str | None = None) -> MagicMock:
    discovery = MagicMock()
    discovery.get_table_owner.return_value = owner
    return discovery


def _tag_suggestions_mock() -> MagicMock:
    """A TagSuggestionService mock whose apply_matches is a no-op (returns 0).

    Keeps register/bulk tests focused on their core behaviour without
    accidentally asserting on the auto-apply side-effect.
    """
    tag_suggestions = MagicMock()
    tag_suggestions.apply_matches.return_value = 0
    return tag_suggestions


class _RecordingHandler(logging.Handler):
    """Keeps the records it is handed."""

    def __init__(self, level: int) -> None:
        super().__init__(level)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def route_warnings():
    """Warnings logged by the monitored-tables routes, as a callable returning their messages.

    The app logger doesn't propagate to the root logger, so the handler is
    attached to it directly for the duration of the test.
    """
    handler = _RecordingHandler(level=logging.WARNING)
    mt_routes.logger.addHandler(handler)
    yield lambda: [record.getMessage() for record in handler.records]
    mt_routes.logger.removeHandler(handler)


class TestListAndGet:
    def test_list_maps_domain_summaries_to_dto(self):
        svc = MagicMock()
        svc.list_monitored_tables.return_value = [MonitoredTableSummary(table=_table(), applied_rule_count=3)]
        version_svc = MagicMock()
        version_svc.snapshot_counts_many.return_value = {}
        materializer = MagicMock()
        materializer.render_binding_checks_counts_many.return_value = {}
        result = list_monitored_tables(
            svc=svc,
            version_svc=version_svc,
            materializer=materializer,
            wake=create_autospec(SchedulerWakeMarker, instance=True),
            status="draft",
        )
        assert len(result) == 1
        assert result[0].table.binding_id == "b1"
        assert result[0].applied_rule_count == 3
        svc.list_monitored_tables.assert_called_once_with(
            status="draft", owner=None, catalog=None, schema=None, name=None
        )

    def test_list_wakes_the_scheduler_on_page_load(self):
        svc = MagicMock()
        svc.list_monitored_tables.return_value = []
        wake = create_autospec(SchedulerWakeMarker, instance=True)
        list_monitored_tables(svc=svc, version_svc=MagicMock(), materializer=MagicMock(), wake=wake)
        wake.signal.assert_called_once_with()

    def test_list_check_count_from_snapshot_for_approved_binding(self):
        # An approved binding (version > 0) reports its frozen snapshot's
        # check count, NOT the transient live dq_resolved_rules count (B2-25).
        svc = MagicMock()
        approved = MonitoredTableSummary(
            table=MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status="approved", version=4),
            applied_rule_count=2,
            check_count=999,
        )
        svc.list_monitored_tables.return_value = [approved]
        version_svc = MagicMock()
        version_svc.snapshot_counts_many.return_value = {("b1", 4): (2, 7)}
        materializer = MagicMock()
        materializer.render_binding_checks_counts_many.return_value = {}
        result = list_monitored_tables(
            svc=svc,
            version_svc=version_svc,
            materializer=materializer,
            wake=create_autospec(SchedulerWakeMarker, instance=True),
        )
        assert result[0].check_count == 7  # snapshot len(checks_json), not 999
        version_svc.snapshot_counts_many.assert_called_once_with([("b1", 4)])
        # A snapshot-resolved approved binding is NOT sent to the live-render
        # fallback (it's excluded from the batched draft-count call).
        materializer.render_binding_checks_counts_many.assert_called_once_with([])

    def test_list_check_count_falls_back_to_live_render_for_never_approved(self):
        # A never-approved binding (version 0) has no snapshot, so the count
        # comes from the batched live render (what a draft run would execute).
        svc = MagicMock()
        draft = MonitoredTableSummary(table=_table(status="draft"), applied_rule_count=1, check_count=999)
        svc.list_monitored_tables.return_value = [draft]
        version_svc = MagicMock()
        version_svc.snapshot_counts_many.return_value = {}
        materializer = MagicMock()
        materializer.render_binding_checks_counts_many.return_value = {"b1": 3}
        result = list_monitored_tables(
            svc=svc,
            version_svc=version_svc,
            materializer=materializer,
            wake=create_autospec(SchedulerWakeMarker, instance=True),
        )
        assert result[0].check_count == 3
        # ONE batched draft-count call for the never-approved binding — never a
        # per-binding render loop (B2-141).
        materializer.render_binding_checks_counts_many.assert_called_once_with([("b1", "cat.schema.tbl")])
        # No approved bindings -> no snapshot query issued.
        version_svc.snapshot_counts_many.assert_not_called()

    @pytest.mark.parametrize(
        ("status", "changed", "expected"),
        [
            ("approved", True, True),
            ("approved", False, False),
            ("draft", True, False),  # a draft is already reviewable; only approved tables need the flag
        ],
    )
    def test_detail_reports_unapproved_rule_changes(self, status, changed, expected):
        svc = MagicMock()
        table = _approved_table(version=3) if status == "approved" else _table(status=status)
        svc.get.return_value = MonitoredTableDetail(table=table, applied_rules=[])
        version_svc = MagicMock()
        version_svc.changed_since_version.return_value = changed
        result = get_monitored_table(
            "b1", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), version_svc=version_svc
        )
        assert result.unapproved_rule_changes is expected

    def test_detail_skips_the_comparison_without_a_version_service(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_approved_table(version=3), applied_rules=[])
        result = get_monitored_table("b1", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock())
        assert result.unapproved_rule_changes is False

    def test_detail_never_compares_a_table_with_no_approved_version(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_approved_table(version=0), applied_rules=[])
        version_svc = MagicMock()
        result = get_monitored_table(
            "b1", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), version_svc=version_svc
        )
        assert result.unapproved_rule_changes is False
        version_svc.changed_since_version.assert_not_called()

    def test_detail_still_loads_and_warns_when_the_comparison_fails(self, route_warnings):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_approved_table(version=3), applied_rules=[])
        version_svc = MagicMock()
        version_svc.changed_since_version.side_effect = RuntimeError("snapshot unreadable")
        result = get_monitored_table(
            "b1", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), version_svc=version_svc
        )
        assert result.unapproved_rule_changes is False
        assert route_warnings() == ["Couldn't compare monitored table 'b1' with its approved version"]

    def test_get_returns_detail_with_applied_rules(self):
        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        svc.get.return_value = MonitoredTableDetail(
            table=_table(),
            applied_rules=[
                AppliedRuleSummary(applied_rule=applied, rule_name="Not Null", rule_dimension="Completeness")
            ],
        )
        tag_suggestions = _tag_suggestions_mock()
        result = get_monitored_table("b1", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=tag_suggestions)
        assert result.table.binding_id == "b1"
        assert len(result.applied_rules) == 1
        assert result.applied_rules[0].rule_name == "Not Null"

    def test_get_missing_binding_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = None
        tag_suggestions = _tag_suggestions_mock()
        with pytest.raises(HTTPException) as excinfo:
            get_monitored_table("missing", svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=tag_suggestions)
        assert excinfo.value.status_code == 404


class TestRegister:
    def test_register_success(self):
        svc = MagicMock()
        svc.register.return_value = _table()
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl", owner="bob@x")
        discovery = _mock_discovery(owner="owner@x")
        result = register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=discovery,
            tag_suggestions=_tag_suggestions_mock(),
            history=MagicMock(),
        )
        assert result.table.table_fqn == "cat.schema.tbl"
        assert result.applied_rule_count == 0
        # An explicit owner wins — the UC owner lookup is skipped entirely.
        svc.register.assert_called_once_with("cat.schema.tbl", "alice@x", owner="bob@x", owner_display_name=None)
        discovery.get_table_owner.assert_not_called()

    def test_register_seeds_default_grants_via_service(self):
        """Seeding is now the service's responsibility (not the route's).

        The route no longer holds a PermissionsService reference for seeding.
        This test verifies the service's register is called (and seeding
        therefore flows through the service layer contract, tested exhaustively
        in test_monitored_table_service.py::TestRegister::test_register_seeds_default_grants).
        """
        svc = MagicMock()
        svc.register.return_value = _table(binding_id="new-b1")
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl", owner="bob@x")
        register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=_mock_discovery(),
            tag_suggestions=_tag_suggestions_mock(),
            history=MagicMock(),
        )
        svc.register.assert_called_once()

    def test_register_defaults_owner_to_uc_owner(self):
        svc = MagicMock()
        svc.register.return_value = _table()
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl")
        discovery = _mock_discovery(owner="owner@x")
        register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=discovery,
            tag_suggestions=_tag_suggestions_mock(),
            history=MagicMock(),
        )
        discovery.get_table_owner.assert_called_once_with("cat.schema.tbl")
        svc.register.assert_called_once_with("cat.schema.tbl", "alice@x", owner="owner@x", owner_display_name=None)

    def test_register_falls_back_to_none_when_owner_unavailable(self):
        # Owner unresolved (permission denied / missing) -> route passes None,
        # and the service layer defaults the owner to the creator.
        svc = MagicMock()
        svc.register.return_value = _table()
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl")
        discovery = _mock_discovery(owner=None)
        register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=discovery,
            tag_suggestions=_tag_suggestions_mock(),
            history=MagicMock(),
        )
        svc.register.assert_called_once_with("cat.schema.tbl", "alice@x", owner=None, owner_display_name=None)

    def test_register_duplicate_raises_409(self):
        svc = MagicMock()
        svc.register.side_effect = DuplicateMonitoredTableError("Table already monitored")
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl")
        with pytest.raises(HTTPException) as excinfo:
            register_monitored_table(
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                discovery=_mock_discovery(),
                tag_suggestions=_tag_suggestions_mock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409

    def test_register_invalid_fqn_raises_400(self):
        svc = MagicMock()
        svc.register.side_effect = ValueError("Invalid fully qualified name")
        body = RegisterMonitoredTableIn(table_fqn="bad-fqn")
        with pytest.raises(HTTPException) as excinfo:
            register_monitored_table(
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                discovery=_mock_discovery(),
                tag_suggestions=_tag_suggestions_mock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 400

    def test_register_triggers_apply_matches(self):
        """Apply-on-tag: a successful register calls apply_matches on the new binding."""
        svc = MagicMock()
        svc.register.return_value = _table(binding_id="b1", table_fqn="cat.schema.tbl")
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl", owner="bob@x")
        tag_suggestions = _tag_suggestions_mock()
        register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=_mock_discovery(),
            tag_suggestions=tag_suggestions,
            history=MagicMock(),
        )
        tag_suggestions.apply_matches.assert_called_once_with("b1", "alice@x")

    def test_register_apply_matches_failure_is_non_fatal(self):
        """A raising apply_matches must NOT turn a successful register into a 500."""
        svc = MagicMock()
        svc.register.return_value = _table(binding_id="b1", table_fqn="cat.schema.tbl")
        body = RegisterMonitoredTableIn(table_fqn="cat.schema.tbl", owner="bob@x")
        tag_suggestions = MagicMock()
        tag_suggestions.apply_matches.side_effect = RuntimeError("boom")
        result = register_monitored_table(
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=_mock_discovery(),
            tag_suggestions=tag_suggestions,
            history=MagicMock(),
        )
        assert result.table.table_fqn == "cat.schema.tbl"


class TestBulkRegister:
    def test_bulk_register_success(self):
        svc = MagicMock()
        svc.bulk_register.return_value = BulkRegisterResult(
            registered=["cat.schema.a", "cat.schema.b"],
            skipped_existing=["cat.schema.existing"],
            invalid=["bad-fqn"],
        )
        svc.get_by_table_fqn.return_value = None
        body = BulkRegisterMonitoredTablesIn(
            table_fqns=["cat.schema.a", "cat.schema.b", "cat.schema.existing", "bad-fqn"],
            owner="bob@x",
        )
        result = bulk_register_monitored_tables(
            body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), history=MagicMock()
        )
        assert result.registered == ["cat.schema.a", "cat.schema.b"]
        assert result.skipped_existing == ["cat.schema.existing"]
        assert result.invalid == ["bad-fqn"]
        svc.bulk_register.assert_called_once_with(
            ["cat.schema.a", "cat.schema.b", "cat.schema.existing", "bad-fqn"], "alice@x", owner="bob@x"
        )

    def test_bulk_register_empty_list(self):
        svc = MagicMock()
        svc.bulk_register.return_value = BulkRegisterResult()
        body = BulkRegisterMonitoredTablesIn(table_fqns=[])
        result = bulk_register_monitored_tables(
            body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), history=MagicMock()
        )
        assert result.registered == []
        assert result.skipped_existing == []
        assert result.invalid == []

    def test_bulk_register_propagates_unexpected_errors_as_500(self):
        svc = MagicMock()
        svc.bulk_register.side_effect = RuntimeError("boom")
        body = BulkRegisterMonitoredTablesIn(table_fqns=["cat.schema.a"])
        with pytest.raises(HTTPException) as excinfo:
            bulk_register_monitored_tables(
                body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=_tag_suggestions_mock(), history=MagicMock()
            )
        assert excinfo.value.status_code == 500

    def test_bulk_register_calls_apply_matches_for_each_new_binding(self):
        """Apply-on-tag: apply_matches is called once per newly-registered FQN (via get_by_table_fqn)."""
        svc = MagicMock()
        svc.bulk_register.return_value = BulkRegisterResult(
            registered=["cat.schema.t1", "cat.schema.t2"],
            skipped_existing=["cat.schema.existing"],
            invalid=[],
        )
        svc.get_by_table_fqn.side_effect = lambda fqn: MonitoredTableDetail(
            table=_table(binding_id=f"bid-{fqn[-2:]}", table_fqn=fqn),
            applied_rules=[],
        )
        tag_suggestions = _tag_suggestions_mock()
        body = BulkRegisterMonitoredTablesIn(table_fqns=["cat.schema.t1", "cat.schema.t2", "cat.schema.existing"])
        bulk_register_monitored_tables(
            body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=tag_suggestions, history=MagicMock()
        )
        assert tag_suggestions.apply_matches.call_count == 2
        tag_suggestions.apply_matches.assert_any_call("bid-t1", "alice@x")
        tag_suggestions.apply_matches.assert_any_call("bid-t2", "alice@x")

    def test_bulk_register_apply_matches_still_called_when_detail_returned(self):
        """The loop always runs (self-gating in service); apply_matches is called for each binding."""
        svc = MagicMock()
        svc.bulk_register.return_value = BulkRegisterResult(
            registered=["cat.schema.t1"], skipped_existing=[], invalid=[]
        )
        svc.get_by_table_fqn.return_value = MonitoredTableDetail(
            table=_table(binding_id="b1", table_fqn="cat.schema.t1"),
            applied_rules=[],
        )
        tag_suggestions = _tag_suggestions_mock()
        body = BulkRegisterMonitoredTablesIn(table_fqns=["cat.schema.t1"])
        bulk_register_monitored_tables(
            body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=tag_suggestions, history=MagicMock()
        )
        tag_suggestions.apply_matches.assert_called_once_with("b1", "alice@x")

    def test_bulk_register_apply_matches_failure_is_non_fatal(self):
        """A raising apply_matches must NOT turn a successful bulk-register into a 500."""
        svc = MagicMock()
        svc.bulk_register.return_value = BulkRegisterResult(
            registered=["cat.schema.t1"], skipped_existing=[], invalid=[]
        )
        svc.get_by_table_fqn.return_value = MonitoredTableDetail(
            table=_table(binding_id="b1", table_fqn="cat.schema.t1"),
            applied_rules=[],
        )
        tag_suggestions = MagicMock()
        tag_suggestions.apply_matches.side_effect = RuntimeError("boom")
        body = BulkRegisterMonitoredTablesIn(table_fqns=["cat.schema.t1"])
        result = bulk_register_monitored_tables(
            body=body, svc=svc, obo_ws=_mock_obo_ws(), tag_suggestions=tag_suggestions, history=MagicMock()
        )
        assert result.registered == ["cat.schema.t1"]

    def test_bulk_register_rejects_whole_batch_when_a_table_is_unavailable(self):
        svc = MagicMock()
        obo = _mock_obo_ws()

        def _get(full_name: str):
            if full_name == "cat.schema.missing":
                raise NotFound("no such table")
            if full_name == "cat.schema.hidden":
                raise PermissionDenied("nope")
            return MagicMock()

        obo.tables.get.side_effect = _get
        body = BulkRegisterMonitoredTablesIn(
            table_fqns=["cat.schema.ok", "cat.schema.missing", "cat.schema.hidden", "bad-fqn"]
        )
        with pytest.raises(HTTPException) as excinfo:
            bulk_register_monitored_tables(
                body=body, svc=svc, obo_ws=obo, tag_suggestions=_tag_suggestions_mock(), history=MagicMock()
            )
        assert excinfo.value.status_code == 422
        assert excinfo.value.detail["code"] == "import_tables_unavailable"
        assert sorted(excinfo.value.detail["tables"]) == ["cat.schema.hidden", "cat.schema.missing"]
        svc.bulk_register.assert_not_called()

    def test_bulk_register_uc_lookup_failure_is_502(self):
        svc = MagicMock()
        obo = _mock_obo_ws()
        obo.tables.get.side_effect = RuntimeError("UC down")
        body = BulkRegisterMonitoredTablesIn(table_fqns=["cat.schema.a"])
        with pytest.raises(HTTPException) as excinfo:
            bulk_register_monitored_tables(
                body=body, svc=svc, obo_ws=obo, tag_suggestions=_tag_suggestions_mock(), history=MagicMock()
            )
        assert excinfo.value.status_code == 502
        svc.bulk_register.assert_not_called()


class TestListImplementedRules:
    @staticmethod
    def _registry_with_rule() -> MagicMock:
        registry = MagicMock()
        rule = MagicMock()
        rule.user_metadata = {"name": "Not null", "dimension": "completeness", "severity": "high"}
        rule.source = "ui"
        registry.get_rules_many.return_value = {"r1": rule}
        return registry

    def test_enriches_applications_with_table_and_rule_tags_and_skips_orphans(self):
        tables = MagicMock()
        tables.get_table_fqns.return_value = {"b1": "cat.sch.orders"}
        applied = MagicMock()
        applied.list_all.return_value = [
            AppliedRule(id="a1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}]),
            AppliedRule(id="a2", binding_id="gone", rule_id="r1"),
        ]

        result = list_implemented_rules(tables=tables, applied_rules=applied, registry=self._registry_with_rule())

        assert len(result) == 1
        row = result[0]
        assert row.table_fqn == "cat.sch.orders"
        assert row.rule_id == "r1"
        assert row.rule_name == "Not null"
        assert row.rule_source == "ui"
        assert row.column_mapping == [{"column": "id"}]
        tables.get_table_fqns.assert_called_once_with({"b1", "gone"})

    def test_binding_scope_reads_only_that_tables_applications(self):
        tables = MagicMock()
        tables.get_table_fqns.return_value = {"b1": "cat.sch.orders"}
        applied = MagicMock()
        applied.list_applied.return_value = [AppliedRule(id="a1", binding_id="b1", rule_id="r1")]

        result = list_implemented_rules(
            tables=tables, applied_rules=applied, registry=self._registry_with_rule(), binding_id="b1"
        )

        assert [(r.binding_id, r.table_fqn) for r in result] == [("b1", "cat.sch.orders")]
        applied.list_applied.assert_called_once_with("b1")
        applied.list_all.assert_not_called()
        applied.list_bindings_for_rule.assert_not_called()
        # The scoped read never lists (and enriches) every monitored table.
        tables.list_monitored_tables.assert_not_called()
        tables.get_table_fqns.assert_called_once_with({"b1"})

    def test_rule_scope_lists_every_table_the_rule_is_applied_to(self):
        tables = MagicMock()
        tables.get_table_fqns.return_value = {"b1": "cat.sch.orders", "b2": "cat.hr.people"}
        applied = MagicMock()
        applied.list_bindings_for_rule.return_value = [
            AppliedRule(id="a1", binding_id="b1", rule_id="r1"),
            AppliedRule(id="a2", binding_id="b2", rule_id="r1"),
        ]

        result = list_implemented_rules(
            tables=tables, applied_rules=applied, registry=self._registry_with_rule(), rule_id="r1"
        )

        assert sorted(r.table_fqn for r in result) == ["cat.hr.people", "cat.sch.orders"]
        applied.list_bindings_for_rule.assert_called_once_with("r1")
        applied.list_all.assert_not_called()
        tables.list_monitored_tables.assert_not_called()

    def test_binding_and_rule_scope_combine(self):
        tables = MagicMock()
        tables.get_table_fqns.return_value = {"b1": "cat.sch.orders"}
        applied = MagicMock()
        applied.list_applied.return_value = [
            AppliedRule(id="a1", binding_id="b1", rule_id="r1"),
            AppliedRule(id="a2", binding_id="b1", rule_id="r2"),
        ]

        result = list_implemented_rules(
            tables=tables, applied_rules=applied, registry=self._registry_with_rule(), binding_id="b1", rule_id="r1"
        )

        assert [r.rule_id for r in result] == ["r1"]

    def test_empty_scope_returns_empty(self):
        tables = MagicMock()
        tables.get_table_fqns.return_value = {}
        applied = MagicMock()
        applied.list_applied.return_value = []
        registry = MagicMock()
        registry.get_rules_many.return_value = {}

        assert list_implemented_rules(tables=tables, applied_rules=applied, registry=registry, binding_id="b1") == []

    def test_failure_is_500(self):
        applied = MagicMock()
        applied.list_all.side_effect = RuntimeError("boom")
        with pytest.raises(HTTPException) as excinfo:
            list_implemented_rules(tables=MagicMock(), applied_rules=applied, registry=MagicMock())
        assert excinfo.value.status_code == 500


def _collections(*names: str) -> MagicMock:
    collections = MagicMock()
    collections.collection_names_containing.return_value = list(names)
    return collections


class TestDelete:
    def test_delete_success(self):
        svc = MagicMock()
        result = delete_monitored_table(
            "b1",
            svc=svc,
            collections=_collections(),
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result == {"status": "deleted", "binding_id": "b1"}
        svc.delete.assert_called_once_with("b1", "alice@x")

    def test_delete_missing_raises_404(self):
        svc = MagicMock()
        svc.delete.side_effect = RuntimeError("Monitored table not found: b1")
        with pytest.raises(HTTPException) as excinfo:
            delete_monitored_table(
                "b1",
                svc=svc,
                collections=_collections(),
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404

    def test_delete_of_a_collection_member_is_blocked_with_409(self):
        # Deleting it would leave the collections' memberships pointing at a missing table.
        svc = MagicMock()
        history = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            delete_monitored_table(
                "b1",
                svc=svc,
                collections=_collections("Finance", "Sales"),
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=history,
            )
        assert excinfo.value.status_code == 409
        assert "2 collection(s): Finance, Sales" in str(excinfo.value.detail)
        svc.delete.assert_not_called()
        history.record.assert_not_called()

    def test_permission_is_checked_before_the_collection_guard(self):
        perms = MagicMock()
        perms.require_object.side_effect = HTTPException(status_code=403, detail="forbidden")
        collections = _collections("Sales")
        with pytest.raises(HTTPException) as excinfo:
            delete_monitored_table(
                "b1",
                svc=MagicMock(),
                collections=collections,
                obo_ws=_mock_obo_ws(),
                role=UserRole.RULE_AUTHOR,
                principal_ids=frozenset(),
                perms=perms,
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 403
        collections.collection_names_containing.assert_not_called()


class TestUpdateOwner:
    def test_sets_owner(self):
        svc = MagicMock()
        table = _table()
        table.owner = "bob@x"
        svc.update_owner.return_value = table
        body = UpdateMonitoredTableOwnerIn(owner="bob@x")
        result = update_monitored_table_owner(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result.owner == "bob@x"
        svc.update_owner.assert_called_once_with("b1", "bob@x", "alice@x")

    def test_missing_raises_404(self):
        svc = MagicMock()
        svc.update_owner.side_effect = RuntimeError("Monitored table not found: b1")
        body = UpdateMonitoredTableOwnerIn(owner="bob@x")
        with pytest.raises(HTTPException) as excinfo:
            update_monitored_table_owner(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404

    def test_blank_owner_raises_400(self):
        svc = MagicMock()
        svc.update_owner.side_effect = ValueError("Owner must not be empty")
        body = UpdateMonitoredTableOwnerIn(owner="   ")
        with pytest.raises(HTTPException) as excinfo:
            update_monitored_table_owner(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 400


class TestUpdateSchedule:
    def test_sets_schedule(self):
        svc = MagicMock()
        table = _table(status="approved")
        table.schedule_cron = "0 6 * * *"
        table.schedule_tz = "UTC"
        svc.update_schedule.return_value = table
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 6 * * *", schedule_tz="UTC")
        result = update_monitored_table_schedule(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            grant_svc=MagicMock(),
        )
        assert result.schedule_cron == "0 6 * * *"
        assert result.schedule_tz == "UTC"
        svc.update_schedule.assert_called_once_with(
            "b1", "0 6 * * *", "UTC", "alice@x", schedule_kind="dq_only", schedule_sample_size=None
        )

    def test_forwards_schedule_sample_size(self):
        svc = MagicMock()
        table = _table(status="approved")
        table.schedule_cron = "0 6 * * *"
        table.schedule_tz = "UTC"
        table.schedule_sample_size = 5000
        svc.update_schedule.return_value = table
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 6 * * *", schedule_tz="UTC", schedule_sample_size=5000)
        result = update_monitored_table_schedule(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            grant_svc=MagicMock(),
        )
        assert result.schedule_sample_size == 5000
        svc.update_schedule.assert_called_once_with(
            "b1", "0 6 * * *", "UTC", "alice@x", schedule_kind="dq_only", schedule_sample_size=5000
        )

    def test_clears_schedule(self):
        svc = MagicMock()
        svc.update_schedule.return_value = _table(status="approved")
        body = UpdateMonitoredTableScheduleIn(schedule_cron=None, schedule_tz=None)
        result = update_monitored_table_schedule(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            grant_svc=MagicMock(),
        )
        assert result.schedule_cron is None
        svc.update_schedule.assert_called_once_with(
            "b1", None, None, "alice@x", schedule_kind="dq_only", schedule_sample_size=None
        )

    def test_setting_schedule_notifies_scheduler(self):
        # A cron on an approved table activates it immediately (orthogonal to the
        # review lifecycle), so the scheduler must be woken rather than waiting
        # out the idle poll interval for first pickup.
        svc = MagicMock()
        svc.update_schedule.return_value = _table(status="approved")
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 6 * * *", schedule_tz="UTC")
        with patch("databricks_labs_dqx_app.backend._scheduler_registry.notify_scheduler") as notify:
            update_monitored_table_schedule(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                grant_svc=MagicMock(),
            )
        notify.assert_called_once()

    def test_clearing_schedule_does_not_notify_scheduler(self):
        # Clearing a cron activates nothing — the scheduler need not be woken.
        svc = MagicMock()
        svc.update_schedule.return_value = _table(status="approved")
        body = UpdateMonitoredTableScheduleIn(schedule_cron=None, schedule_tz=None)
        with patch("databricks_labs_dqx_app.backend._scheduler_registry.notify_scheduler") as notify:
            update_monitored_table_schedule(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                grant_svc=MagicMock(),
            )
        notify.assert_not_called()

    def test_missing_raises_404(self):
        svc = MagicMock()
        svc.update_schedule.side_effect = RuntimeError("Monitored table not found: b1")
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 6 * * *", schedule_tz="UTC")
        with pytest.raises(HTTPException) as excinfo:
            update_monitored_table_schedule(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                grant_svc=MagicMock(),
            )
        assert excinfo.value.status_code == 404


class TestProfile:
    def test_returns_profile(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(), applied_rules=[])
        svc.get_latest_profile.return_value = LatestProfile(
            run_id="run1", source_table_fqn="cat.schema.tbl", rows_profiled=100
        )
        result = get_monitored_table_profile("b1", svc=svc, **_read_perm_deps())
        assert result.run_id == "run1"
        assert result.rows_profiled == 100
        svc.get_latest_profile.assert_called_once_with("cat.schema.tbl")

    def test_missing_binding_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            get_monitored_table_profile("missing", svc=svc, **_read_perm_deps())
        assert excinfo.value.status_code == 404

    def test_no_profile_results_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(), applied_rules=[])
        svc.get_latest_profile.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            get_monitored_table_profile("b1", svc=svc, **_read_perm_deps())
        assert excinfo.value.status_code == 404

    def test_select_denied_raises_403(self):
        svc = MagicMock()
        perms = create_autospec(PermissionsService, instance=True)
        perms.require_object.side_effect = HTTPException(status_code=403, detail="Denied")
        with pytest.raises(HTTPException) as excinfo:
            get_monitored_table_profile("b1", svc=svc, **_read_perm_deps(perms=perms))
        assert excinfo.value.status_code == 403
        svc.get.assert_not_called()


class TestApplyRuleToTable:
    def test_apply_success(self):
        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        svc.apply_rule.return_value = applied
        body = ApplyRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])
        result = apply_rule_to_table(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result.id == "ar1"
        svc.apply_rule.assert_called_once_with(
            "b1",
            "r1",
            [{"column": "id"}],
            "alice@x",
            pinned_version=None,
            severity_override=None,
            row_filter=None,
            pass_threshold=None,
            tags={},
        )

    def test_mapping_incomplete_raises_422(self):
        svc = MagicMock()
        svc.apply_rule.side_effect = MappingIncompleteError("missing slot")
        body = ApplyRuleIn(rule_id="r1", column_mapping=[{}])
        with pytest.raises(HTTPException) as excinfo:
            apply_rule_to_table(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 422

    def test_unpublished_rule_raises_409(self):
        svc = MagicMock()
        svc.apply_rule.side_effect = RuleNotPublishedError("not published")
        body = ApplyRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])
        with pytest.raises(HTTPException) as excinfo:
            apply_rule_to_table(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409

    def test_missing_binding_or_rule_raises_404(self):
        svc = MagicMock()
        svc.apply_rule.side_effect = RuntimeError("Monitored table not found: b1")
        body = ApplyRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])
        with pytest.raises(HTTPException) as excinfo:
            apply_rule_to_table(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404


class TestSaveAppliedRules:
    def test_save_success(self):
        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        svc.save_applied_rules.return_value = [applied]
        svc.rule_display_tags.return_value = (None, None, None, None)
        body = SaveAppliedRulesIn(applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])])
        result = save_applied_rules(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert [r.id for r in result] == ["ar1"]
        (called_binding_id, called_desired, called_user_email), _kwargs = svc.save_applied_rules.call_args
        assert called_binding_id == "b1"
        assert called_user_email == "alice@x"
        assert [d.rule_id for d in called_desired] == ["r1"]
        assert called_desired[0].column_mapping == [{"column": "id"}]

    def test_save_response_is_enriched_with_registry_tags(self):
        # B2-26: the save response must carry rule_name/dimension/severity
        # (like the GET's from_summary shape), not just raw GUIDs, so the
        # frontend list state doesn't show GUIDs + blank severity until refresh.
        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        svc.save_applied_rules.return_value = [applied]
        svc.rule_display_tags.return_value = ("Not Null Check", "Completeness", "High", "ui")
        body = SaveAppliedRulesIn(applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])])
        result = save_applied_rules(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result[0].rule_name == "Not Null Check"
        assert result[0].rule_dimension == "Completeness"
        assert result[0].rule_severity == "High"
        assert result[0].rule_source == "ui"
        svc.rule_display_tags.assert_called_once_with("r1")

    def test_empty_applications_removes_everything(self):
        svc = MagicMock()
        svc.save_applied_rules.return_value = []
        body = SaveAppliedRulesIn(applications=[])
        result = save_applied_rules(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result == []
        svc.save_applied_rules.assert_called_once_with("b1", [], "alice@x")

    def test_mapping_incomplete_raises_422(self):
        svc = MagicMock()
        svc.save_applied_rules.side_effect = MappingIncompleteError("missing slot")
        body = SaveAppliedRulesIn(applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{}])])
        with pytest.raises(HTTPException) as excinfo:
            save_applied_rules(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 422

    def test_unpublished_rule_raises_409(self):
        svc = MagicMock()
        svc.save_applied_rules.side_effect = RuleNotPublishedError("not published")
        body = SaveAppliedRulesIn(applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])])
        with pytest.raises(HTTPException) as excinfo:
            save_applied_rules(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409

    def test_missing_binding_or_rule_raises_404(self):
        svc = MagicMock()
        svc.save_applied_rules.side_effect = RuntimeError("Monitored table not found: b1")
        body = SaveAppliedRulesIn(applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])])
        with pytest.raises(HTTPException) as excinfo:
            save_applied_rules(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404

    def test_column_pass_thresholds_merged_into_tags(self):
        """column_pass_thresholds from the request body are merged into tags under the reserved key."""
        from databricks_labs_dqx_app.backend.registry_models import RESERVED_COLUMN_PASS_THRESHOLDS_KEY

        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "email"}])
        svc.save_applied_rules.return_value = [applied]
        svc.rule_display_tags.return_value = (None, None, None, None)
        body = SaveAppliedRulesIn(
            applications=[
                DesiredAppliedRuleIn(
                    rule_id="r1",
                    column_mapping=[{"column": "email"}],
                    column_pass_thresholds={"email": 90},
                )
            ]
        )
        save_applied_rules(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        (_binding_id, called_desired, _user_email), _kwargs = svc.save_applied_rules.call_args
        assert called_desired[0].tags[RESERVED_COLUMN_PASS_THRESHOLDS_KEY] == {"email": 90}

    def test_empty_column_pass_thresholds_omits_key_from_tags(self):
        """When column_pass_thresholds is None or empty the reserved key is NOT added to tags."""
        from databricks_labs_dqx_app.backend.registry_models import RESERVED_COLUMN_PASS_THRESHOLDS_KEY

        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        svc.save_applied_rules.return_value = [applied]
        svc.rule_display_tags.return_value = (None, None, None, None)
        for thresholds in [None, {}]:
            svc.reset_mock()
            svc.save_applied_rules.return_value = [applied]
            svc.rule_display_tags.return_value = (None, None, None, None)
            body = SaveAppliedRulesIn(
                applications=[
                    DesiredAppliedRuleIn(
                        rule_id="r1",
                        column_mapping=[{"column": "id"}],
                        column_pass_thresholds=thresholds,
                    )
                ]
            )
            save_applied_rules(
                "b1",
                body=body,
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
            (_binding_id, called_desired, _user_email), _kwargs = svc.save_applied_rules.call_args
            assert (
                RESERVED_COLUMN_PASS_THRESHOLDS_KEY not in called_desired[0].tags
            ), f"Expected key absent for thresholds={thresholds!r}"

    def test_clearing_column_pass_thresholds_drops_stale_key_from_prior_metadata(self):
        """Regression: clearing every per-column override ("Use rule default") must remove
        the stale reserved key even when the row's user_metadata (sent as `tags`) still
        carries a previously-saved column_pass_thresholds map. The frontend sends
        column_pass_thresholds=None but `tags` echoes the old user_metadata, so the route
        must pop the reserved key before conditionally re-adding it."""
        from databricks_labs_dqx_app.backend.registry_models import RESERVED_COLUMN_PASS_THRESHOLDS_KEY

        svc = MagicMock()
        applied = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "email"}])
        svc.save_applied_rules.return_value = [applied]
        svc.rule_display_tags.return_value = (None, None, None, None)
        body = SaveAppliedRulesIn(
            applications=[
                DesiredAppliedRuleIn(
                    rule_id="r1",
                    column_mapping=[{"column": "email"}],
                    # Cleared on the client → None, but the row's user_metadata still
                    # carries the old map plus a genuine free-text tag.
                    column_pass_thresholds=None,
                    tags={RESERVED_COLUMN_PASS_THRESHOLDS_KEY: {"email": 90}, "team": "growth"},
                )
            ]
        )
        save_applied_rules(
            "b1",
            body=body,
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        (_binding_id, called_desired, _user_email), _kwargs = svc.save_applied_rules.call_args
        assert (
            RESERVED_COLUMN_PASS_THRESHOLDS_KEY not in called_desired[0].tags
        ), "Stale column_pass_thresholds must be dropped when the override is cleared"
        # A real free-text tag alongside it must survive.
        assert called_desired[0].tags["team"] == "growth"


class TestRemoveAppliedRule:
    def test_remove_success(self):
        svc = MagicMock()
        result = remove_applied_rule(
            "b1",
            "ar1",
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result == {"status": "removed", "binding_id": "b1", "applied_rule_id": "ar1"}
        svc.remove_applied.assert_called_once_with("ar1", "alice@x")

    def test_remove_missing_raises_404(self):
        svc = MagicMock()
        svc.remove_applied.side_effect = RuntimeError("Applied rule not found: ar1")
        with pytest.raises(HTTPException) as excinfo:
            remove_applied_rule(
                "b1",
                "ar1",
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404


class TestSetAppliedRulePin:
    def test_sets_pin(self):
        svc = MagicMock()
        svc.set_pin.return_value = AppliedRule(id="ar1", binding_id="b1", rule_id="r1", pinned_version=2)
        result = set_applied_rule_pin(
            "b1",
            "ar1",
            body=SetAppliedRulePinIn(pinned_version=2),
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result.pinned_version == 2
        svc.set_pin.assert_called_once_with("ar1", 2)

    def test_missing_raises_404(self):
        svc = MagicMock()
        svc.set_pin.side_effect = RuntimeError("Applied rule not found: ar1")
        with pytest.raises(HTTPException) as excinfo:
            set_applied_rule_pin(
                "b1",
                "ar1",
                body=SetAppliedRulePinIn(pinned_version=1),
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404


class TestSetAppliedRuleSeverityOverride:
    def test_sets_override(self):
        svc = MagicMock()
        svc.set_severity_override.return_value = AppliedRule(
            id="ar1", binding_id="b1", rule_id="r1", severity_override="Critical"
        )
        result = set_applied_rule_severity_override(
            "b1",
            "ar1",
            body=SetAppliedRuleSeverityOverrideIn(severity="Critical"),
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=MagicMock(),
        )
        assert result.severity_override == "Critical"
        svc.set_severity_override.assert_called_once_with("ar1", "Critical")

    def test_missing_raises_404(self):
        svc = MagicMock()
        svc.set_severity_override.side_effect = RuntimeError("Applied rule not found: ar1")
        with pytest.raises(HTTPException) as excinfo:
            set_applied_rule_severity_override(
                "b1",
                "ar1",
                body=SetAppliedRuleSeverityOverrideIn(severity="Low"),
                svc=svc,
                obo_ws=_mock_obo_ws(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404


def _route_required_roles(operation_id: str) -> set[UserRole]:
    """Extract the ``require_role(...)`` role set declared on a route.

    ``require_role(*roles)`` returns ``Depends(_check)`` where ``_check``
    closes over the ``roles`` tuple; pull it out of the closure so we can
    assert the RBAC gate structurally without spinning up a TestClient
    (matching this file's call-the-handler-directly convention).
    """
    for route in mt_routes.router.routes:
        if getattr(route, "operation_id", None) != operation_id:
            continue
        for dep in route.dependencies:
            for cell in getattr(dep.dependency, "__closure__", None) or ():
                val = cell.cell_contents
                if isinstance(val, tuple) and val and all(isinstance(v, UserRole) for v in val):
                    return set(val)
    raise AssertionError(f"No require_role dependency found for {operation_id}")


class TestSubmitMonitoredTable:
    def test_materializes_transitions_draft_checks_and_rolls_up(self):
        svc = MagicMock()
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "draft"), ("r2", "draft")],  # recovery scan (rejected -> draft): none
            [("r1", "draft"), ("r2", "draft")],  # read inside the draft -> pending loop
            [("r1", "pending_approval"), ("r2", "pending_approval")],  # read for the roll-up
        ]
        svc.set_status.return_value = _table(status="pending_approval")
        materializer = MagicMock()
        materializer.materialize_binding.return_value = ["r1", "r2"]
        rules_catalog = MagicMock()
        result = submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=materializer,
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            **_submit_mt_extra(),
        )
        assert result.table.status == "pending_approval"
        assert result.affected_check_count == 2
        materializer.materialize_binding.assert_called_once_with("b1")
        rules_catalog.set_status.assert_any_call("r1", "pending_approval", "alice@x")
        rules_catalog.set_status.assert_any_call("r2", "pending_approval", "alice@x")
        svc.set_status.assert_called_once_with("b1", "pending_approval", "alice@x", rationale=None, set_rationale=True)

    def _submit_versioned_table(
        self,
        *,
        changed: bool | Exception,
        stored_status: str = "approved",
        version: int = 3,
        check_statuses: tuple[str, ...] = ("approved",),
    ) -> tuple[MagicMock, MagicMock]:
        """Submit a table that has approved version *version* and no check awaiting review.

        *stored_status* is the table's status before the submit, *check_statuses*
        the statuses of the checks left after it is materialized, and *changed*
        what comparing it with the approved version reports (or raises).
        """
        svc = MagicMock()
        table = MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status=stored_status, version=version)
        svc.get.return_value = MonitoredTableDetail(table=table, applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [(f"r{i}", st) for i, st in enumerate(check_statuses)]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        if isinstance(changed, Exception):
            extra["version_svc"].changed_since_version.side_effect = changed
        else:
            extra["version_svc"].changed_since_version.return_value = changed
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        return svc, extra["version_svc"]

    @staticmethod
    def _assert_status_set(svc: MagicMock, status: str) -> None:
        svc.set_status.assert_called_once_with("b1", status, "alice@x", rationale=None, set_rationale=True)

    def test_a_removal_only_edit_goes_to_review(self):
        """Removing rules leaves no check pending; the table still enters review so the
        approved version that keeps running the removed rules can be replaced."""
        svc, version_svc = self._submit_versioned_table(changed=True)
        assert version_svc.changed_since_version.call_args.args[:2] == ("b1", 3)
        self._assert_status_set(svc, "pending_approval")

    def test_an_unchanged_approved_table_stays_approved(self):
        svc, _ = self._submit_versioned_table(changed=False)
        self._assert_status_set(svc, "approved")

    def test_removing_every_rule_goes_to_review(self):
        """With no rule left there is no check, so the status rolls up to draft —
        but the approved version still runs the removed rules until this is reviewed."""
        svc, _ = self._submit_versioned_table(changed=True, check_statuses=())
        self._assert_status_set(svc, "pending_approval")

    @pytest.mark.parametrize("stored_status", ["draft", "rejected"])
    def test_resubmitting_a_withdrawn_or_rejected_removal_goes_to_review(self, stored_status):
        """Withdraw leaves the table draft and reject leaves it rejected, with every
        remaining check still approved; the resubmit must not read as approved."""
        svc, _ = self._submit_versioned_table(changed=True, stored_status=stored_status)
        self._assert_status_set(svc, "pending_approval")

    def test_a_table_never_approved_goes_to_review_without_a_comparison(self):
        """Its checks may all be approved one by one, but only a table-level
        approval freezes the first version runs use — so it still enters review."""
        svc, version_svc = self._submit_versioned_table(changed=True, stored_status="draft", version=0)
        version_svc.changed_since_version.assert_not_called()
        self._assert_status_set(svc, "pending_approval")

    def test_a_failed_comparison_sends_the_submit_to_review(self, route_warnings):
        """The submit still succeeds; an extra review is safer than a skipped one."""
        svc, _ = self._submit_versioned_table(changed=RuntimeError("snapshot unreadable"))
        self._assert_status_set(svc, "pending_approval")
        assert route_warnings() == [
            "Couldn't compare monitored table 'b1' with its approved version; sending it to review"
        ]

    def test_a_failed_re_read_sends_the_submit_to_review(self, route_warnings):
        """Reading the table again after materializing it can fail too; the submit must
        not fail halfway (its checks are already pending), so it goes to review."""
        svc = MagicMock()
        detail = MonitoredTableDetail(table=_approved_table(version=3), applied_rules=[])
        svc.get.side_effect = [detail, RuntimeError("transient read error")]
        svc.list_materialized_rule_statuses.return_value = [("r1", "approved")]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        self._assert_status_set(svc, "pending_approval")
        assert route_warnings() == [
            "Couldn't compare monitored table 'b1' with its approved version; sending it to review"
        ]

    @pytest.mark.parametrize("prior_status", ["rejected", "draft"])
    def test_removal_only_resubmit_after_review_exit_returns_to_review(self, prior_status):
        """Rejection and withdrawal must not turn into approval when only approved checks remain."""
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(
            table=MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status=prior_status, version=3),
            applied_rules=[],
        )
        svc.list_materialized_rule_statuses.return_value = [("r1", "approved")]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        extra["version_svc"].changed_since_version.return_value = True

        result = submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )

        assert result.table.status == "pending_approval"
        svc.set_status.assert_called_once_with("b1", "pending_approval", "alice@x", rationale=None, set_rationale=True)

    def test_the_comparison_uses_the_table_as_materialized(self):
        """An edit saved after the submit first read the table is materialized with it,
        so the comparison must read the table again rather than reuse the earlier read."""
        svc = MagicMock()
        before = MonitoredTableDetail(table=_approved_table(version=3), applied_rules=[])
        after = MonitoredTableDetail(table=_approved_table(version=3), applied_rules=[])
        svc.get.side_effect = [before, after]
        svc.list_materialized_rule_statuses.return_value = [("r1", "approved")]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        assert extra["version_svc"].changed_since_version.call_args.args[2] is after

    def test_only_draft_checks_are_submitted(self):
        svc = MagicMock()
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "draft"), ("r2", "approved")],  # recovery scan: no rejected
            [("r1", "draft"), ("r2", "approved")],  # draft -> pending loop
            [("r1", "pending_approval"), ("r2", "approved")],  # roll-up
        ]
        svc.set_status.return_value = _table(status="pending_approval")
        rules_catalog = MagicMock()
        result = submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            **_submit_mt_extra(),
        )
        assert result.affected_check_count == 1
        rules_catalog.set_status.assert_called_once_with("r1", "pending_approval", "alice@x")

    def test_rejected_checks_are_recovered_on_unchanged_resubmit(self):
        """Regression (P16-H): after a reject, an unchanged re-submit must walk
        rejected checks back through ``rejected -> draft -> pending_approval``,
        count them, and roll the binding up to ``pending_approval`` — not leave
        them stuck at ``rejected`` with a false-success ``affected_check_count=0``
        and the binding flipping down to ``draft``.
        """
        svc = MagicMock()
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "rejected"), ("r2", "rejected")],  # recovery scan: rejected -> draft
            [("r1", "draft"), ("r2", "draft")],  # draft -> pending_approval loop
            [("r1", "pending_approval"), ("r2", "pending_approval")],  # roll-up
        ]
        svc.set_status.return_value = _table(status="pending_approval")
        materializer = MagicMock()
        materializer.materialize_binding.return_value = []  # unchanged: nothing re-drafted
        rules_catalog = MagicMock()
        result = submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=materializer,
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            **_submit_mt_extra(),
        )
        assert result.table.status == "pending_approval"
        assert result.affected_check_count == 2
        # rejected -> draft recovery hop, then draft -> pending_approval hop.
        rules_catalog.set_status.assert_any_call("r1", "draft", "alice@x")
        rules_catalog.set_status.assert_any_call("r2", "draft", "alice@x")
        rules_catalog.set_status.assert_any_call("r1", "pending_approval", "alice@x")
        rules_catalog.set_status.assert_any_call("r2", "pending_approval", "alice@x")
        svc.set_status.assert_called_once_with("b1", "pending_approval", "alice@x", rationale=None, set_rationale=True)

    def test_row_transition_failure_fails_submit_with_409_and_rolls_back(self):
        """A check that can't enter review must fail the submit, not be silently left in draft."""
        svc = MagicMock()
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "draft"), ("r2", "draft")],  # recovery scan: no rejected
            [("r1", "draft"), ("r2", "draft")],  # draft -> pending loop
        ]
        rules_catalog = create_autospec(RulesCatalogService, instance=True)
        rules_catalog.set_status.side_effect = [
            MagicMock(),  # r1 submitted
            ValueError("A duplicate rule with the same check already exists"),  # r2 refused
            MagicMock(),  # r1 rolled back to draft
        ]
        rules_catalog.get_by_rule_id.return_value = RuleCatalogEntry(
            table_fqn="cat.schema.tbl",
            checks=[{"name": "Amount not null (EU)", "check": {"function": "is_not_null"}}],
            rule_id="r2",
        )
        with pytest.raises(HTTPException) as excinfo:
            submit_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                materializer=MagicMock(),
                rules_catalog=rules_catalog,
                obo_ws=_mock_obo_ws(),
                **_submit_mt_extra(),
            )
        assert excinfo.value.status_code == 409
        assert "Amount not null (EU)" in excinfo.value.detail
        assert "duplicate" in excinfo.value.detail
        # The already-submitted sibling is walked back so the binding isn't half-submitted,
        # and the binding's own status is never rolled up.
        rules_catalog.set_status.assert_called_with("r1", "draft", "alice@x")
        svc.set_status.assert_not_called()

    def test_unexpected_transition_error_detail_is_not_leaked(self):
        svc = MagicMock()
        svc.list_materialized_rule_statuses.side_effect = [[], [("r1", "draft")]]
        rules_catalog = create_autospec(RulesCatalogService, instance=True)
        rules_catalog.set_status.side_effect = RuntimeError("warehouse said: secret internal detail")
        rules_catalog.get_by_rule_id.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            submit_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                materializer=MagicMock(),
                rules_catalog=rules_catalog,
                obo_ws=_mock_obo_ws(),
                **_submit_mt_extra(),
            )
        assert excinfo.value.status_code == 409
        assert "r1" in excinfo.value.detail
        assert "secret internal detail" not in excinfo.value.detail

    def test_materialization_error_raises_404(self):
        svc = MagicMock()
        materializer = MagicMock()
        materializer.materialize_binding.side_effect = MaterializationError("Monitored table not found: b1")
        with pytest.raises(HTTPException) as excinfo:
            submit_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                materializer=materializer,
                rules_catalog=MagicMock(),
                obo_ws=_mock_obo_ws(),
                **_submit_mt_extra(),
            )
        assert excinfo.value.status_code == 404


def _not_null_amount_check(applied_rule_id: str, name: str, filter_expr: str | None = None) -> dict:
    """A materialized registry ``is_not_null(amount)`` check, as the materializer renders it."""
    check: dict = {
        "name": name,
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "amount"}},
        "user_metadata": {
            "registry_rule_id": f"rr-{applied_rule_id}",
            "registry_version": "1",
            "applied_rule_id": applied_rule_id,
        },
    }
    if filter_expr is not None:
        check["filter"] = filter_expr
    return check


class TestSubmitApproveSameCheckDifferentFilter:
    """Regression: two applied rules rendering the same check on one column that differ
    only by rule filter must BOTH be submitted, approved and frozen — not collapse to one.
    """

    def test_filtered_and_unfiltered_rules_are_both_approved_and_frozen(self, sql_executor_mock, resolved_rules_store):
        resolved_rules_store.add("ar-all-0", _not_null_amount_check("ar-all", "Amount not null"))
        resolved_rules_store.add(
            "ar-eu-0", _not_null_amount_check("ar-eu", "Amount not null (EU)", filter_expr="region = 'EU'")
        )
        rules_catalog = RulesCatalogService(sql=sql_executor_mock)

        applied = [
            AppliedRuleSummary(
                applied_rule=AppliedRule(
                    id=aid, binding_id="b1", rule_id=f"rr-{aid}", column_mapping=[{"column": "amount"}]
                ),
                rule_name=name,
            )
            for aid, name in (("ar-all", "Amount not null"), ("ar-eu", "Amount not null (EU)"))
        ]
        binding = {"table": _table()}

        def _set_binding_status(_binding_id: str, status: str, _user: str, **_kwargs) -> MonitoredTable:
            binding["table"] = _table(status=status)
            return binding["table"]

        svc = create_autospec(MonitoredTableService, instance=True)
        svc.list_materialized_rule_statuses.side_effect = lambda _binding_id: resolved_rules_store.statuses()
        svc.get.side_effect = lambda _binding_id: MonitoredTableDetail(table=binding["table"], applied_rules=applied)
        svc.set_status.side_effect = _set_binding_status

        version_sql = make_spec_sql_executor_mock()
        version_sql.fqn.side_effect = lambda table: f"dqx_test.dqx_app_test.{table}"
        version_sql.json_literal_expr.side_effect = lambda payload: f"parse_json('{payload}')"
        version_sql.query.return_value = [["0"]]  # binding has never been approved
        version_svc = MonitoredTableVersionService(
            sql=version_sql,
            monitored_tables=svc,
            rules_catalog=rules_catalog,
            materializer=create_autospec(Materializer, instance=True),
        )

        submitted = submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=create_autospec(Materializer, instance=True),
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            **{**_submit_mt_extra(), "version_svc": version_svc},
        )
        assert submitted.affected_check_count == 2
        assert submitted.table.status == "pending_approval"

        approved = approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=rules_catalog,
            version_svc=version_svc,
            obo_ws=_mock_obo_ws("bob@x"),
            history=MagicMock(),
        )
        assert approved.affected_check_count == 2
        assert approved.new_version == 1
        assert dict(resolved_rules_store.statuses()) == {"ar-all-0": "approved", "ar-eu-0": "approved"}

        frozen = json.loads(version_sql.json_literal_expr.call_args.args[0])
        assert {ref["applied_rule_id"] for ref in frozen["rule_refs"]} == {"ar-all", "ar-eu"}
        assert frozen["check_count"] == 2


class TestListMonitoredTableVersions:
    def test_maps_domain_versions_to_dto_newest_first(self):
        version_svc = MagicMock()
        version_svc.list_versions.return_value = [
            MonitoredTableVersion(id="v2", binding_id="b1", version=2, state_json={"applied_rules": []}),
            MonitoredTableVersion(id="v1", binding_id="b1", version=1),
        ]
        result = list_monitored_table_versions("b1", version_svc=version_svc)
        assert [v.version for v in result] == [2, 1]
        # checks_json is never surfaced by this listing endpoint.
        assert not hasattr(result[0], "checks_json")
        version_svc.list_versions.assert_called_once_with("b1")

    def test_empty_when_never_approved(self):
        version_svc = MagicMock()
        version_svc.list_versions.return_value = []
        assert list_monitored_table_versions("b1", version_svc=version_svc) == []

    def test_service_error_raises_500(self):
        version_svc = MagicMock()
        version_svc.list_versions.side_effect = RuntimeError("boom")
        with pytest.raises(HTTPException) as excinfo:
            list_monitored_table_versions("b1", version_svc=version_svc)
        assert excinfo.value.status_code == 500


class TestApproveMonitoredTable:
    def test_approves_pending_checks_and_rolls_up(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "pending_approval"), ("r2", "pending_approval")],
            [("r1", "approved"), ("r2", "approved")],
        ]
        svc.set_status.return_value = _table(status="approved")
        rules_catalog = MagicMock()
        version_svc = MagicMock()
        version_svc.freeze_new_version.return_value = 1
        result = approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=rules_catalog,
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            history=MagicMock(),
        )
        assert result.table.status == "approved"
        assert result.affected_check_count == 2
        rules_catalog.set_status.assert_any_call("r1", "approved", "alice@x")
        svc.set_status.assert_called_once_with("b1", "approved", "alice@x", rationale=None, set_rationale=True)

    def test_approving_a_removal_only_review_freezes_the_next_version(self):
        """No check was pending (rules were only removed), yet approval still freezes
        the next version — the one without the removed rules."""
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "approved")]
        svc.set_status.return_value = _table(status="approved")
        version_svc = MagicMock()
        version_svc.freeze_new_version.return_value = 4
        result = approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            history=MagicMock(),
        )
        assert result.affected_check_count == 0
        assert result.new_version == 4
        svc.set_status.assert_called_once_with("b1", "approved", "alice@x", rationale=None, set_rationale=True)

    def test_approving_a_review_that_removed_every_rule_approves_the_table(self):
        """With no checks left, the roll-up alone says draft — but approval froze the
        next (empty) version and history records approved, so the table is approved."""
        svc = MagicMock()
        table = MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status="pending_approval", version=3)
        svc.get.return_value = MonitoredTableDetail(table=table, applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = []
        svc.set_status.return_value = _table(status="approved")
        version_svc = MagicMock()
        version_svc.freeze_new_version.return_value = 4
        history = MagicMock()
        result = approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            history=history,
        )
        assert result.new_version == 4
        svc.set_status.assert_called_once_with("b1", "approved", "alice@x", rationale=None, set_rationale=True)
        assert history.record.call_args.kwargs["new_status"] == "approved"

    def test_approve_freezes_a_new_version_and_returns_it(self):
        """Table approval bumps + freezes the version; the response carries it."""
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.side_effect = [
            [("r1", "pending_approval")],
            [("r1", "approved")],
        ]
        svc.set_status.return_value = _table(status="approved")
        version_svc = MagicMock()
        version_svc.freeze_new_version.return_value = 2  # 1 -> 2 bump
        result = approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            history=MagicMock(),
        )
        version_svc.freeze_new_version.assert_called_once_with("b1", "alice@x")
        assert result.new_version == 2

    def test_check_that_fails_to_approve_fails_with_409_and_freezes_nothing(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval"), ("r2", "pending_approval")]
        rules_catalog = create_autospec(RulesCatalogService, instance=True)
        rules_catalog.set_status.side_effect = [MagicMock(), RuntimeError("Version conflict for rule r2")]
        rules_catalog.get_by_rule_id.return_value = None
        version_svc = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            approve_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=rules_catalog,
                version_svc=version_svc,
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        assert "r2" in excinfo.value.detail
        # The binding stays pending (re-approvable) and no partial version is frozen.
        svc.set_status.assert_not_called()
        version_svc.freeze_new_version.assert_not_called()

    def test_missing_binding_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = None
        version_svc = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            approve_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=MagicMock(),
                version_svc=version_svc,
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404
        svc.set_status.assert_not_called()
        version_svc.freeze_new_version.assert_not_called()

    def test_approve_on_draft_binding_raises_409_and_state_unchanged(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="draft"), applied_rules=[])
        rules_catalog = MagicMock()
        version_svc = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            approve_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=rules_catalog,
                version_svc=version_svc,
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        # Neither the checks, the binding's own status, nor the version should be touched.
        rules_catalog.set_status.assert_not_called()
        svc.set_status.assert_not_called()
        version_svc.freeze_new_version.assert_not_called()


class TestRejectMonitoredTable:
    def test_rejects_pending_checks_and_flips_binding(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="rejected")
        rules_catalog = MagicMock()
        result = reject_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            history=MagicMock(),
        )
        assert result.table.status == "rejected"
        assert result.affected_check_count == 1
        rules_catalog.set_status.assert_called_once_with("r1", "rejected", "alice@x")
        svc.set_status.assert_called_once_with("b1", "rejected", "alice@x", rationale=None, set_rationale=True)

    def test_missing_binding_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            reject_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=MagicMock(),
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404
        svc.set_status.assert_not_called()

    def test_reject_on_approved_binding_raises_409_and_state_unchanged(self):
        """Regression: rejecting an already-approved binding must not flip its
        status to 'rejected' while its materialized checks stay 'approved' and
        keep executing in the scheduler (per-rule transitions only move
        'pending_approval' rows — VALID_TRANSITIONS['approved'] = {'draft'})."""
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="approved"), applied_rules=[])
        rules_catalog = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            reject_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=rules_catalog,
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        # Neither the materialized checks nor the binding's own status should be touched.
        rules_catalog.set_status.assert_not_called()
        svc.set_status.assert_not_called()


class TestRevertMonitoredTable:
    def test_reverts_pending_checks_and_flips_binding_to_draft(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="draft")
        rules_catalog = MagicMock()
        result = revert_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=rules_catalog,
            obo_ws=_mock_obo_ws(),
            history=MagicMock(),
        )
        assert result.table.status == "draft"
        assert result.affected_check_count == 1
        rules_catalog.set_status.assert_called_once_with("r1", "draft", "alice@x")
        svc.set_status.assert_called_once_with("b1", "draft", "alice@x", set_rationale=True)

    def test_missing_binding_raises_404(self):
        svc = MagicMock()
        svc.get.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            revert_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=MagicMock(),
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 404
        svc.set_status.assert_not_called()

    def test_revert_on_approved_binding_raises_409_and_state_unchanged(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="approved"), applied_rules=[])
        rules_catalog = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            revert_monitored_table(
                "b1",
                monitored_tables_svc=svc,
                rules_catalog=rules_catalog,
                obo_ws=_mock_obo_ws(),
                history=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        rules_catalog.set_status.assert_not_called()
        svc.set_status.assert_not_called()


class TestLifecycleRbac:
    """RBAC is declared on the routes via ``require_role`` — authors submit,
    only approvers/admins approve or reject (mirrors ``routes/v1/rules.py``)."""

    def test_submit_allows_authors_and_above(self):
        assert _route_required_roles("submitMonitoredTable") == {
            UserRole.ADMIN,
            UserRole.RULE_APPROVER,
            UserRole.RULE_AUTHOR,
        }

    def test_approve_is_approvers_only_author_excluded(self):
        roles = _route_required_roles("approveMonitoredTable")
        assert roles == {UserRole.ADMIN, UserRole.RULE_APPROVER}
        assert UserRole.RULE_AUTHOR not in roles

    def test_reject_is_approvers_only_author_excluded(self):
        roles = _route_required_roles("rejectMonitoredTable")
        assert roles == {UserRole.ADMIN, UserRole.RULE_APPROVER}
        assert UserRole.RULE_AUTHOR not in roles

    def test_revert_allows_authors_and_above(self):
        # Revert is submit's counterpart — an author withdraws their own
        # submission, so it must NOT be approvers-only.
        assert _route_required_roles("revertMonitoredTable") == {
            UserRole.ADMIN,
            UserRole.RULE_APPROVER,
            UserRole.RULE_AUTHOR,
        }


class TestSuggestRulesForTable:
    """The route is a thin async adapter — always returns HTTP 200 (never raises)."""

    async def test_available_suggestions_are_mapped_to_the_response_model(self):
        svc = MagicMock()
        svc.suggest = AsyncMock(
            return_value=SuggestRulesResult(
                available=True,
                suggestions=[
                    RuleSuggestion(
                        rule_id="r1",
                        rule_name="Not Null Check",
                        dimension="Completeness",
                        severity="High",
                        column_mapping={"column": "email"},
                        explanation="email should not be null",
                    )
                ],
            )
        )

        result = await suggest_rules_for_table("b1", svc=svc, obo_ws=_mock_obo_ws())

        assert result.available is True
        assert len(result.suggestions) == 1
        assert result.suggestions[0].rule_id == "r1"
        assert result.suggestions[0].column_mapping == {"column": "email"}
        svc.suggest.assert_called_once_with("b1", "alice@x")

    async def test_unavailable_result_returns_200_with_reason(self):
        svc = MagicMock()
        svc.suggest = AsyncMock(
            return_value=SuggestRulesResult(
                available=False,
                reason="AI rule suggestions aren't available: no embedding endpoint is configured.",
            )
        )

        result = await suggest_rules_for_table("b1", svc=svc, obo_ws=_mock_obo_ws())

        assert result.available is False
        assert result.reason == "AI rule suggestions aren't available: no embedding endpoint is configured."
        assert result.suggestions == []


class TestListTagSuggestions:
    """``GET /monitored-tables/{binding_id}/tag-suggestions`` — thin adapter, never 500s."""

    def test_returns_service_suggestions_mapped_to_response_model(self):
        svc = MagicMock()
        svc.suggest.return_value = [
            TagRuleSuggestion(
                rule_id="r1",
                rule_name="No null email",
                dimension="Completeness",
                severity="High",
                column_mapping={"c1": "email"},
                explanation="Matched tag class.pii",
            )
        ]

        result = list_tag_suggestions("b1", svc=svc)

        assert len(result.suggestions) == 1
        assert result.suggestions[0].rule_id == "r1"
        assert result.suggestions[0].column_mapping == {"c1": "email"}
        assert result.suggestions[0].explanation == "Matched tag class.pii"
        svc.suggest.assert_called_once_with("b1")

    def test_service_exception_returns_empty_list_not_500(self):
        svc = MagicMock()
        svc.suggest.side_effect = RuntimeError("boom")

        result = list_tag_suggestions("b1", svc=svc)

        assert result.suggestions == []


class TestRunMonitoredTable:
    """``POST /monitored-tables/{binding_id}/run`` — resolution matrix + RBAC gate."""

    def test_gated_by_can_run_roles(self):
        """The run route must use require_role(*CAN_RUN_ROLES) — only ADMIN
        and RULE_AUTHOR may trigger runs; VIEWER and RULE_APPROVER are rejected.
        """
        for route in mt_routes.router.routes:
            if getattr(route, "operation_id", None) != "runMonitoredTable":
                continue
            qualnames = {getattr(dep.dependency, "__qualname__", "") for dep in route.dependencies}
            assert any("require_role" in q or "_check" in q for q in qualnames)
            return
        raise AssertionError("No route found for operation_id=runMonitoredTable")

    def test_success_maps_result_to_response_model(self):
        svc = MagicMock()
        svc.run_binding.return_value = BindingRunResult(
            run_set_id="rs-1", run_id="run-1", job_run_id=42, view_fqn="dqx_studio_tmp.tmp_1"
        )
        result = run_monitored_table(
            "b1",
            body=RunMonitoredTableIn(source="approved", version=None),
            obo_ws=_mock_obo_ws(),
            run_svc=svc,
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            wake=create_autospec(SchedulerWakeMarker, instance=True),
        )
        assert result.run_set_id == "rs-1"
        assert result.run_id == "run-1"
        assert result.job_run_id == 42
        assert result.view_fqn == "dqx_studio_tmp.tmp_1"
        # Exact-match assert: the body's sample_size is forwarded verbatim.
        # An approved run ignores it inside run_binding (always full-table);
        # only draft runs honour it.
        svc.run_binding.assert_called_once_with(
            "b1",
            source="approved",
            version=None,
            user_email="alice@x",
            trigger="manual",
            rule_ids=None,
            sample_size=None,
        )

    def test_started_run_wakes_the_scheduler(self):
        # A run started with no page watching must be tracked promptly, not
        # after the scheduler's hour-long idle sleep.
        svc = MagicMock()
        svc.run_binding.return_value = BindingRunResult(
            run_set_id="rs-1", run_id="run-1", job_run_id=42, view_fqn="dqx_studio_tmp.tmp_1"
        )
        wake = create_autospec(SchedulerWakeMarker, instance=True)
        run_monitored_table(
            "b1",
            body=RunMonitoredTableIn(source="approved", version=None),
            obo_ws=_mock_obo_ws(),
            run_svc=svc,
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            wake=wake,
        )
        wake.signal.assert_called_once_with()

    def test_failed_run_start_does_not_wake_the_scheduler(self):
        svc = MagicMock()
        svc.run_binding.side_effect = BindingNotFoundError("b1")
        wake = create_autospec(SchedulerWakeMarker, instance=True)
        with pytest.raises(HTTPException):
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved", version=None),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=wake,
            )
        wake.signal.assert_not_called()

    def test_staging_infra_failure_maps_to_503(self):
        """A RunConfigStagingError (SQL warehouse unreachable / dq_run_configs missing)
        is a server-side fault, not a bad request — it must surface as 503."""
        from databricks_labs_dqx_app.backend.run_config_store import RunConfigStagingError

        svc = MagicMock()
        svc.run_binding.side_effect = RunConfigStagingError("run-1", "dqx_studio.dq_run_configs", RuntimeError("down"))
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved", version=None),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 503

    def test_oversized_config_maps_to_400(self):
        """A config too large to submit even as a stub stays 400-class, unlike infra staging failures."""
        from databricks_labs_dqx_app.backend.run_config_store import RunConfigTooLargeError

        svc = MagicMock()
        svc.run_binding.side_effect = RunConfigTooLargeError(12000)
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved", version=None),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 400

    def test_execute_check_called_before_run(self):
        """require_object(EXECUTE) is invoked on the monitored table before delegating to run_binding."""
        from unittest.mock import create_autospec
        from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService

        svc = MagicMock()
        svc.run_binding.return_value = BindingRunResult(
            run_set_id="rs-1", run_id="run-1", job_run_id=42, view_fqn="dqx_studio_tmp.tmp_1"
        )
        perms = create_autospec(PermissionsService, instance=True)
        run_monitored_table(
            "b1",
            body=RunMonitoredTableIn(source="draft"),
            obo_ws=_mock_obo_ws(),
            run_svc=svc,
            role=UserRole.RULE_AUTHOR,
            principal_ids=frozenset({"u1"}),
            perms=perms,
            wake=create_autospec(SchedulerWakeMarker, instance=True),
        )
        perms.require_object.assert_called_once()
        call_kwargs = perms.require_object.call_args
        assert call_kwargs.args[0] == "monitored_table"
        assert call_kwargs.args[1] == "b1"

        assert call_kwargs.args[2] == Privilege.EXECUTE

    def test_execute_denied_raises_403(self):
        """When require_object raises 403, run_binding is never called."""
        from unittest.mock import create_autospec
        from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService
        from fastapi import HTTPException as FastHTTPException

        svc = MagicMock()
        perms = create_autospec(PermissionsService, instance=True)
        perms.require_object.side_effect = FastHTTPException(status_code=403, detail="Denied")
        with pytest.raises(FastHTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="draft"),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.RULE_AUTHOR,
                principal_ids=frozenset(),
                perms=perms,
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 403
        svc.run_binding.assert_not_called()

    def test_binding_not_found_maps_to_404(self):
        svc = MagicMock()
        svc.run_binding.side_effect = BindingNotFoundError("Monitored table not found: b1")
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="draft"),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 404

    def test_never_approved_maps_to_409(self):
        svc = MagicMock()
        svc.run_binding.side_effect = NeverApprovedError("never approved")
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved"),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 409

    def test_missing_snapshot_maps_to_422(self):
        svc = MagicMock()
        svc.run_binding.side_effect = MissingSnapshotError("no snapshot")
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved", version=9),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 422

    def test_generic_binding_run_error_maps_to_400(self):
        svc = MagicMock()
        svc.run_binding.side_effect = BindingRunError("missing sql_query")
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="approved", version=1),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 400

    def test_unexpected_error_maps_to_500(self):
        svc = MagicMock()
        svc.run_binding.side_effect = RuntimeError("boom")
        with pytest.raises(HTTPException) as excinfo:
            run_monitored_table(
                "b1",
                body=RunMonitoredTableIn(source="draft"),
                obo_ws=_mock_obo_ws(),
                run_svc=svc,
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
                wake=create_autospec(SchedulerWakeMarker, instance=True),
            )
        assert excinfo.value.status_code == 500


class TestRunMonitoredTableInSamplingKnob:
    """Pin ``RunMonitoredTableIn.sample_size`` as a bounded, opt-in knob.

    Sampling is opt-in on both sources (0 = full table; omitted = the
    1000-row default on a draft run and the full table on an approved one).
    A scheduled run gets its scope from the schedule's own
    ``schedule_sample_size`` rather than from this body.
    """

    def test_sample_size_defaults_to_none(self):
        assert RunMonitoredTableIn(source="draft").sample_size is None

    def test_sample_size_is_accepted_and_bounded(self):
        assert RunMonitoredTableIn.model_validate({"source": "draft", "sample_size": 50}).sample_size == 50
        with pytest.raises(ValidationError):
            RunMonitoredTableIn.model_validate({"source": "draft", "sample_size": -1})
        with pytest.raises(ValidationError):
            RunMonitoredTableIn.model_validate({"source": "draft", "sample_size": 10_000_001})

    def test_sample_size_is_forwarded_to_run_binding(self):
        svc = MagicMock()
        svc.run_binding.return_value = BindingRunResult(
            run_set_id="rs-1", run_id="run-1", job_run_id=42, view_fqn="dqx_studio_tmp.tmp_1"
        )
        run_monitored_table(
            "b1",
            body=RunMonitoredTableIn(source="draft", sample_size=250),
            obo_ws=_mock_obo_ws(),
            run_svc=svc,
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            wake=create_autospec(SchedulerWakeMarker, instance=True),
        )
        assert svc.run_binding.call_args.kwargs["sample_size"] == 250


# ---------------------------------------------------------------------------
# listPendingApplications — read side of the Bulk Contract Import staging store
# ---------------------------------------------------------------------------


class TestListPendingApplications:
    def test_enriches_with_rule_name_and_status(self):
        pending = MagicMock()
        pending.list_for_binding.return_value = [
            PendingApplication(
                id="p1",
                binding_id="b1",
                rule_id="r1",
                column_mapping=[{"column": "email"}],
                created_by="alice@x",
                created_at=None,
            ),
            # A pending row whose rule was deleted before approval — must still
            # be returned, with name/status left None rather than dropped.
            PendingApplication(id="p2", binding_id="b1", rule_id="r_missing", column_mapping=[]),
        ]
        registry = MagicMock()
        registry.get_rules_many.return_value = {
            "r1": RegistryRule(
                rule_id="r1",
                mode="dqx_native",
                status="pending_approval",
                definition=RuleDefinition(),
                user_metadata={"name": "Email valid"},
            ),
        }

        out = list_pending_applications("b1", pending=pending, registry=registry, **_read_perm_deps())

        assert [o.rule_id for o in out] == ["r1", "r_missing"]
        assert out[0].rule_name == "Email valid"
        assert out[0].rule_status == "pending_approval"
        assert out[0].column_mapping == [{"column": "email"}]
        assert out[1].rule_name is None
        assert out[1].rule_status is None
        pending.list_for_binding.assert_called_once_with("b1")

    def test_empty_returns_empty_list(self):
        pending = MagicMock()
        pending.list_for_binding.return_value = []
        registry = MagicMock()
        registry.get_rules_many.return_value = {}
        assert list_pending_applications("b1", pending=pending, registry=registry, **_read_perm_deps()) == []

    def test_unexpected_error_maps_to_500(self):
        pending = MagicMock()
        pending.list_for_binding.side_effect = RuntimeError("boom")
        registry = MagicMock()
        with pytest.raises(HTTPException) as exc:
            list_pending_applications("b1", pending=pending, registry=registry, **_read_perm_deps())
        assert exc.value.status_code == 500

    def test_select_denied_raises_403(self):
        pending = MagicMock()
        registry = MagicMock()
        perms = create_autospec(PermissionsService, instance=True)
        perms.require_object.side_effect = HTTPException(status_code=403, detail="Denied")
        with pytest.raises(HTTPException) as exc:
            list_pending_applications("b1", pending=pending, registry=registry, **_read_perm_deps(perms=perms))
        assert exc.value.status_code == 403
        pending.list_for_binding.assert_not_called()


class TestGetMonitoredTableChanges:
    """View changes: the default sides and explicit version comparisons."""

    @staticmethod
    def _call(table: MonitoredTable, *, changed: bool = False, **params):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=table, applied_rules=[])
        version_svc = MagicMock()
        version_svc.changed_since_version.return_value = changed
        version_svc.compare.return_value = []
        result = get_monitored_table_changes(
            "b1", svc=svc, version_svc=version_svc, history=MagicMock(), **_read_perm_deps(), **params
        )
        return result, version_svc

    def test_unapproved_changes_compare_the_approved_version_with_the_proposed_rules(self):
        result, version_svc = self._call(_approved_table(version=10), changed=True)
        version_svc.compare.assert_called_once_with("b1", 10, None)
        assert result.has_pending_changes and result.target_version is None and result.approved_version == 10

    def test_a_draft_or_review_compares_with_the_proposed_rules(self):
        table = MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", status="pending_approval", version=4)
        _, version_svc = self._call(table)
        version_svc.compare.assert_called_once_with("b1", 4, None)

    def test_no_pending_changes_compare_the_last_two_versions(self):
        result, version_svc = self._call(_approved_table(version=10))
        version_svc.compare.assert_called_once_with("b1", 9, 10)
        assert not result.has_pending_changes

    def test_a_never_approved_table_compares_nothing_with_the_proposed_rules(self):
        _, version_svc = self._call(_table(status="draft"))
        version_svc.compare.assert_called_once_with("b1", 0, None)

    def test_any_two_versions_can_be_compared(self):
        _, version_svc = self._call(_approved_table(version=10), base=6, target=9)
        version_svc.compare.assert_called_once_with("b1", 6, 9)

    def test_a_target_alone_compares_with_the_version_before_it(self):
        _, version_svc = self._call(_approved_table(version=10), target=7)
        version_svc.compare.assert_called_once_with("b1", 6, 7)

    def test_a_version_that_does_not_exist_is_rejected(self):
        with pytest.raises(HTTPException) as exc:
            self._call(_approved_table(version=3), target=5)
        assert exc.value.status_code == 400

    def test_counts_cover_every_status(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_approved_table(version=2), applied_rules=[])
        version_svc = MagicMock()
        version_svc.changed_since_version.return_value = True
        version_svc.compare.return_value = [
            RuleChange("a1", "One", "removed"),
            RuleChange("a2", "Two", "removed"),
            RuleChange("a3", "Three", "unchanged"),
        ]
        result = get_monitored_table_changes(
            "b1", svc=svc, version_svc=version_svc, history=MagicMock(), **_read_perm_deps()
        )
        assert result.counts == {"added": 0, "removed": 2, "modified": 0, "unchanged": 1}
        assert [c.status for c in result.changes] == ["removed", "removed", "unchanged"]


class TestLifecycleHistory:
    """Each review step on a table is recorded, so its History tab can show who did what and why."""

    @staticmethod
    def _history() -> MagicMock:
        return create_autospec(LifecycleHistoryService, instance=True)

    def test_a_submit_that_enters_review_is_recorded(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="draft"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        extra["history"] = history = self._history()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            body=LifecycleRationaleIn(rationale="new key check"),
            **extra,
        )
        history.record.assert_called_once_with(
            "monitored_table",
            "b1",
            "submit",
            "alice@x",
            prev_status="draft",
            new_status="pending_approval",
            rationale="new key check",
        )

    def test_a_submit_with_nothing_to_review_records_nothing(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="draft"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = []
        svc.set_status.return_value = _table(status="draft")
        extra = _submit_mt_extra()
        extra["history"] = history = self._history()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        history.record.assert_not_called()

    def test_an_auto_approved_submit_records_the_approval_and_its_version(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="draft"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="approved")
        extra = _submit_mt_extra()
        extra["app_settings"].get_approvals_mode.return_value = "disabled"
        extra["version_svc"].freeze_new_version.return_value = 2
        extra["history"] = history = self._history()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        (object_type, object_id, action, actor), kwargs = history.record.call_args
        assert (object_type, object_id, action) == ("monitored_table", "b1", "approve")
        assert actor.startswith("alice@x") and actor != "alice@x"
        assert kwargs == {"prev_status": "pending_approval", "new_status": "approved", "version": 2, "rationale": None}

    def test_approve_records_the_approver_note_and_version(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "approved")]
        svc.set_status.return_value = _table(status="approved")
        version_svc = MagicMock()
        version_svc.freeze_new_version.return_value = 5
        history = self._history()
        approve_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            history=history,
            body=LifecycleRationaleIn(rationale="ok"),
        )
        history.record.assert_called_once_with(
            "monitored_table",
            "b1",
            "approve",
            "alice@x",
            prev_status="pending_approval",
            new_status="approved",
            version=5,
            rationale="ok",
        )

    def test_reject_records_the_note(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="rejected")
        history = self._history()
        reject_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            history=history,
            body=LifecycleRationaleIn(rationale="too broad"),
        )
        history.record.assert_called_once_with(
            "monitored_table",
            "b1",
            "reject",
            "alice@x",
            prev_status="pending_approval",
            new_status="rejected",
            rationale="too broad",
        )

    def test_withdraw_is_recorded(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="draft")
        history = self._history()
        revert_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            history=history,
        )
        history.record.assert_called_once_with(
            "monitored_table", "b1", "withdraw", "alice@x", prev_status="pending_approval", new_status="draft"
        )

    def test_registering_a_table_records_its_creation(self):
        svc = MagicMock()
        svc.register.return_value = _table()
        history = self._history()
        register_monitored_table(
            body=RegisterMonitoredTableIn(table_fqn="cat.schema.tbl", owner="bob@x"),
            svc=svc,
            obo_ws=_mock_obo_ws(),
            discovery=_mock_discovery(owner="owner@x"),
            tag_suggestions=_tag_suggestions_mock(),
            history=history,
        )
        history.record.assert_called_once_with(
            "monitored_table", "b1", "create", "alice@x", new_status="draft", details={"table_fqn": "cat.schema.tbl"}
        )

    def test_saving_applied_rules_records_an_edit_with_the_rules(self):
        svc = MagicMock()
        svc.save_applied_rules.return_value = [
            AppliedRule(id="ar1", binding_id="b1", rule_id="r1", column_mapping=[{"column": "id"}])
        ]
        svc.rule_display_tags.return_value = (None, None, None, None)
        history = self._history()
        save_applied_rules(
            "b1",
            body=SaveAppliedRulesIn(
                applications=[DesiredAppliedRuleIn(rule_id="r1", column_mapping=[{"column": "id"}])]
            ),
            svc=svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=history,
        )
        history.record.assert_called_once_with(
            "monitored_table", "b1", "update", "alice@x", details={"applied_rules": ["r1"]}
        )

    def test_resubmitting_a_table_already_in_review_without_a_note_records_nothing(self):
        svc = MagicMock()
        svc.get.return_value = MonitoredTableDetail(table=_table(status="pending_approval"), applied_rules=[])
        svc.list_materialized_rule_statuses.return_value = [("r1", "pending_approval")]
        svc.set_status.return_value = _table(status="pending_approval")
        extra = _submit_mt_extra()
        extra["history"] = history = self._history()
        submit_monitored_table(
            "b1",
            monitored_tables_svc=svc,
            materializer=MagicMock(),
            rules_catalog=MagicMock(),
            obo_ws=_mock_obo_ws(),
            **extra,
        )
        history.record.assert_not_called()

    def test_the_trail_is_listed_for_readers(self):
        history = self._history()
        history.list_events.return_value = [
            HistoryEvent(action="approved", actor="bob@x", created_at="2026-10-02", rationale="ok", version=3),
        ]
        perms = MagicMock()
        out = list_monitored_table_history(
            "b1",
            history=history,
            obo_ws=_mock_obo_ws(),
            role=UserRole.VIEWER,
            principal_ids=frozenset(),
            perms=perms,
        )
        history.list_events.assert_called_once_with("monitored_table", "b1")
        assert [(e.action, e.actor, e.version, e.rationale) for e in out] == [("approved", "bob@x", 3, "ok")]
        assert perms.require_object.call_args.args[2] == Privilege.SELECT


class TestChangesWithSteps:
    @staticmethod
    def _check(rule_id: str, criticality: str) -> dict:
        return {"criticality": criticality, "user_metadata": {"applied_rule_id": rule_id, "name": rule_id}}

    def _call(self, history, version_svc, **params):
        svc = MagicMock()
        svc.get.return_value = MagicMock(table=MagicMock(version=4, status="approved"))
        version_svc.changed_since_version.return_value = False
        return get_monitored_table_changes(
            "b1",
            svc=svc,
            version_svc=version_svc,
            obo_ws=_mock_obo_ws(),
            role=UserRole.VIEWER,
            principal_ids=frozenset(),
            perms=MagicMock(),
            history=history,
            **params,
        )

    def test_a_saved_draft_is_compared_with_a_version(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        history.get_snapshot.return_value = (True, [self._check("a1", "error"), self._check("a2", "warn")])
        version_svc = MagicMock()
        version_svc.checks_or_empty.return_value = [self._check("a1", "warn")]
        out = self._call(history, version_svc, base=4, target_step=7)
        history.get_snapshot.assert_called_once_with("monitored_table", "b1", 7)
        version_svc.checks_or_empty.assert_called_once_with("b1", 4)
        assert (out.base_version, out.target_step) == (4, 7)
        assert {c.key: c.status for c in out.changes} == {"a1": "modified", "a2": "added"}

    def test_a_step_is_compared_with_the_proposed_rules(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        history.get_snapshot.return_value = (True, [self._check("a1", "warn")])
        version_svc = MagicMock()
        version_svc.current_checks.return_value = [self._check("a1", "warn")]
        out = self._call(history, version_svc, base_step=7)
        assert [c.status for c in out.changes] == ["unchanged"]

    def test_a_version_and_a_step_on_one_side_is_400(self):
        with pytest.raises(HTTPException) as exc:
            self._call(create_autospec(LifecycleHistoryService, instance=True), MagicMock(), base=3, base_step=7)
        assert exc.value.status_code == 400

    def test_an_unknown_step_is_404(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        history.get_snapshot.return_value = (False, None)
        with pytest.raises(HTTPException) as exc:
            self._call(history, MagicMock(), base=4, target_step=99)
        assert exc.value.status_code == 404
