"""Route-level tests for the schedule-grant gate on save (Task 12).

Exercises the hard-block (403) and grant-on-manageable paths of the
monitored-table and data-product schedule saves by calling the handlers
directly with mocked services (the established route-test pattern).
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    EffectivePermissionsList,
    EffectivePrivilege,
    EffectivePrivilegeAssignment,
    Privilege,
)
from databricks.sdk.service.sql import (
    ColumnInfo,
    ResultData,
    ResultManifest,
    ResultSchema,
    ServiceError,
    StatementExecutionAPI,
    StatementResponse,
    StatementState,
    StatementStatus,
)
from fastapi import HTTPException
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.models import (
    MAX_REFERENCE_TABLES,
    ReferenceGrantApplyIn,
    ReferenceGrantPreflightIn,
    ScheduleConfigIn,
    ScheduleGrantApplyIn,
    SchedulePreflightIn,
    UpdateDataProductIn,
    UpdateMonitoredTableScheduleIn,
)
from databricks_labs_dqx_app.backend.routes.v1.data_products import update_data_product
from databricks_labs_dqx_app.backend.routes.v1.monitored_tables import update_monitored_table_schedule
from databricks_labs_dqx_app.backend.routes.v1.schedule_grants import (
    apply_reference_grants,
    apply_schedule_grants,
    preflight_reference_grants,
    preflight_schedule_grants,
)
from databricks_labs_dqx_app.backend.routes.v1.schedules import list_schedule_overview, save_schedule
from databricks_labs_dqx_app.backend.services.data_product_service import DataProductService
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService
from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService
from databricks_labs_dqx_app.backend.services.schedule_config_service import ScheduleConfigService
from databricks_labs_dqx_app.backend.services.schedule_grant_service import (
    CannotManageError,
    PrivilegeInspectionError,
    ScheduleGrantApplication,
    ScheduleGrantFailure,
    ScheduleGrantService,
    TablePreflight,
    WarehouseUnavailableError,
)

from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor

FQN = "cat.sch.tbl"
# An SDK/SQL error message that embeds internal names; it must never reach the client.
_LEAKY = "PERMISSION_DENIED on `secret_cat`.`hr`.`salaries` for 0123-warehouse"


@pytest.fixture
def obo_ws():
    ws = MagicMock(name="obo_ws")
    ws.current_user.me.return_value = SimpleNamespace(user_name="alice@example.com")
    return ws


@pytest.fixture
def perms():
    p = create_autospec(PermissionsService, instance=True)
    p.require_object.return_value = None
    return p


@pytest.fixture
def grant_svc():
    return create_autospec(ScheduleGrantService, instance=True)


class TestMonitoredTableScheduleGate:
    def _detail(self):
        return SimpleNamespace(table=SimpleNamespace(table_fqn=FQN))

    def test_blocks_with_403_when_cannot_manage(self, obo_ws, perms, grant_svc):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.get.return_value = self._detail()
        grant_svc.grant_select_to_schedulers.side_effect = CannotManageError(
            FQN, [{"principal": "bob@example.com", "type": "user"}]
        )
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 0 * * *", schedule_tz="UTC")

        with pytest.raises(HTTPException) as exc:
            update_monitored_table_schedule("b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc)

        assert exc.value.status_code == 403
        assert exc.value.detail["code"] == "cannot_manage_schedule_tables"
        assert exc.value.detail["tables"][0]["fqn"] == FQN
        svc.update_schedule.assert_not_called()

    def test_inconclusive_warehouse_check_is_a_retryable_503(self, obo_ws, perms, grant_svc):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.get.return_value = self._detail()
        grant_svc.grant_select_to_schedulers.side_effect = WarehouseUnavailableError("cold start")
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 0 * * *", schedule_tz="UTC")

        with pytest.raises(HTTPException) as exc:
            update_monitored_table_schedule("b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc)

        assert exc.value.status_code == 503
        assert "Try again" in exc.value.detail
        svc.update_schedule.assert_not_called()

    @pytest.mark.parametrize(
        "error,expected",
        [
            (PrivilegeInspectionError("unreadable"), "ask the table's owner"),
            (PrivilegeInspectionError("no runner", reason="configuration"), "Studio administrator"),
        ],
    )
    def test_save_reports_the_same_cause_as_the_preflight(self, obo_ws, perms, grant_svc, error, expected):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.get.return_value = self._detail()
        grant_svc.grant_select_to_schedulers.side_effect = error
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 0 * * *", schedule_tz="UTC")

        with pytest.raises(HTTPException) as exc:
            update_monitored_table_schedule("b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc)

        assert exc.value.status_code == 503
        assert expected in exc.value.detail
        assert "starting up" not in exc.value.detail

    def test_grant_failure_returns_a_fixed_message(self, obo_ws, perms, grant_svc):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.get.return_value = self._detail()
        grant_svc.grant_select_to_schedulers.side_effect = RuntimeError(_LEAKY)
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 0 * * *", schedule_tz="UTC")

        with pytest.raises(HTTPException) as exc:
            update_monitored_table_schedule("b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc)

        assert exc.value.status_code == 502
        assert exc.value.detail == "Could not grant the scheduler read access to this table."

    def test_grants_then_saves_when_manageable(self, obo_ws, perms, grant_svc):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.get.return_value = self._detail()
        svc.update_schedule.return_value = MagicMock()
        body = UpdateMonitoredTableScheduleIn(schedule_cron="0 0 * * *", schedule_tz="UTC")

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.monitored_tables.MonitoredTableOut",
                SimpleNamespace(from_domain=lambda t: "out"),
            )
            result = update_monitored_table_schedule(
                "b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc
            )

        grant_svc.grant_select_to_schedulers.assert_called_once_with(FQN)
        svc.update_schedule.assert_called_once()
        assert result == "out"

    def test_skips_gate_when_clearing_schedule(self, obo_ws, perms, grant_svc):
        svc = create_autospec(MonitoredTableService, instance=True)
        svc.update_schedule.return_value = MagicMock()
        body = UpdateMonitoredTableScheduleIn(schedule_cron=None)

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.monitored_tables.MonitoredTableOut",
                SimpleNamespace(from_domain=lambda t: "out"),
            )
            update_monitored_table_schedule("b1", body, svc, obo_ws, UserRole.ADMIN, frozenset(), perms, grant_svc)

        grant_svc.grant_select_to_schedulers.assert_not_called()
        svc.get.assert_not_called()


class TestDataProductScheduleGate:
    def test_blocks_with_403_listing_all_unmanageable_tables(self, obo_ws, perms, grant_svc):
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1", "cat.sch.t2"]
        # t1 manageable, t2 not.
        grant_svc.can_schedule.side_effect = lambda fqn: fqn == "cat.sch.t1"
        grant_svc.manage_holders.return_value = [{"principal": "bob@example.com", "type": "user"}]
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.raises(HTTPException) as exc:
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        assert exc.value.status_code == 403
        blocked = {t["fqn"] for t in exc.value.detail["tables"]}
        assert blocked == {"cat.sch.t2"}
        svc.update.assert_not_called()

    def test_grants_all_members_then_saves(self, obo_ws, perms, grant_svc):
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1", "cat.sch.t2"]
        svc.get.return_value = MagicMock()
        grant_svc.can_schedule.return_value = True
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.data_products.DataProductOut",
                SimpleNamespace(from_domain=lambda d: "out"),
            )
            result = update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        # Precleared grant: every member is MANAGE-gated once above, so the grant
        # must NOT re-run the ownership + effective-privilege round-trips.
        assert grant_svc.grant_select_precleared.call_count == 2
        grant_svc.grant_select_to_schedulers.assert_not_called()
        svc.update.assert_called_once()
        assert result == "out"

    def test_checks_manage_exactly_once_per_member_table(self, obo_ws, perms, grant_svc):
        """The gate and the grant together must cost ONE MANAGE check per table.

        Regression guard for the 2xN Unity Catalog round-trips this path used to
        make (``user_can_manage`` in the gate, then again inside
        ``grant_select_to_schedulers``).
        """
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1", "cat.sch.t2", "cat.sch.t3"]
        svc.get.return_value = MagicMock()
        grant_svc.can_schedule.return_value = True
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.data_products.DataProductOut",
                SimpleNamespace(from_domain=lambda d: "out"),
            )
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        assert grant_svc.can_schedule.call_count == 3
        assert grant_svc.grant_select_precleared.call_count == 3

    def test_primes_identities_once_for_the_whole_save(self, obo_ws, perms, grant_svc):
        """Caller + scheduler identities are resolved once, not per table."""
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1", "cat.sch.t2"]
        svc.get.return_value = MagicMock()
        grant_svc.can_schedule.return_value = True
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.data_products.DataProductOut",
                SimpleNamespace(from_domain=lambda d: "out"),
            )
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        grant_svc.prime_caller_identity.assert_called_once()
        grant_svc.prime_scheduler_sp_identities.assert_called_once()

    def test_does_not_grant_when_blocked(self, obo_ws, perms, grant_svc):
        """A blocked member must stop the save before any grant is attempted."""
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1", "cat.sch.t2"]
        grant_svc.can_schedule.return_value = False
        grant_svc.manage_holders.return_value = [{"principal": "bob@example.com", "type": "user"}]
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.raises(HTTPException):
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        grant_svc.grant_select_precleared.assert_not_called()

    def test_grant_failure_returns_a_fixed_message(self, obo_ws, perms, grant_svc):
        svc = create_autospec(DataProductService, instance=True)
        svc.member_table_fqns.return_value = ["cat.sch.t1"]
        grant_svc.can_schedule.return_value = True
        grant_svc.grant_select_precleared.side_effect = RuntimeError(_LEAKY)
        body = UpdateDataProductIn(schedule_cron="0 0 * * *")

        with pytest.raises(HTTPException) as exc:
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        assert exc.value.status_code == 502
        assert exc.value.detail == "Could not grant the scheduler read access to the collection's tables."
        svc.update.assert_not_called()

    def test_skips_gate_when_no_schedule_field(self, obo_ws, perms, grant_svc):
        svc = create_autospec(DataProductService, instance=True)
        svc.get.return_value = MagicMock()
        body = UpdateDataProductIn(name="new name")  # no schedule_cron

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "databricks_labs_dqx_app.backend.routes.v1.data_products.DataProductOut",
                SimpleNamespace(from_domain=lambda d: "out"),
            )
            update_data_product(
                "p1",
                body,
                svc=svc,
                obo_ws=obo_ws,
                history=MagicMock(),
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=perms,
                grant_svc=grant_svc,
            )

        grant_svc.can_schedule.assert_not_called()
        grant_svc.grant_select_to_schedulers.assert_not_called()
        grant_svc.grant_select_precleared.assert_not_called()


def _me(user_name="alice@example.com", emails=("alice@example.com",), groups=()):
    return SimpleNamespace(
        user_name=user_name,
        emails=[SimpleNamespace(value=e) for e in emails],
        groups=[SimpleNamespace(display=d, value=v) for (d, v) in groups],
        id="u-1",
    )


def _eff(assignments):
    return SimpleNamespace(privilege_assignments=list(assignments), next_page_token=None)


class TestScopeConfigScheduleGate:
    """POST /schedules — the ``scope_mode='all'`` performance-fix path (#C3).

    Uses a *real* ScheduleGrantService over mocked workspace clients so the
    identity/round-trip call counts are observable: the fix must make per-table
    work fast (identity resolved once, MANAGE checked once) while keeping full
    coverage (every in-scope table gated + granted on every save).
    """

    @pytest.fixture
    def obo(self):
        ws = create_autospec(WorkspaceClient, instance=True)
        ws.current_user.me.return_value = _me()
        ws.tables.get.return_value = SimpleNamespace(owner=None)
        ws.schemas.get.return_value = SimpleNamespace(owner=None)
        ws.catalogs.get.return_value = SimpleNamespace(owner=None)
        ws.grants.get_effective.return_value = _eff([])
        ws.statement_execution = create_autospec(StatementExecutionAPI, instance=True)
        ws.statement_execution.execute_statement.return_value = StatementResponse(
            status=StatementStatus(state=StatementState.SUCCEEDED),
            manifest=ResultManifest(
                schema=ResultSchema(columns=[ColumnInfo(name="principal"), ColumnInfo(name="actionType")])
            ),
            result=ResultData(data_array=[]),
        )
        return ws

    @pytest.fixture
    def sp(self):
        ws = create_autospec(WorkspaceClient, instance=True)
        ws.jobs.get.return_value = SimpleNamespace(
            settings=SimpleNamespace(run_as=SimpleNamespace(service_principal_name="task-runner-sp"))
        )
        ws.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: (
            EffectivePermissionsList(
                privilege_assignments=[
                    EffectivePrivilegeAssignment(
                        principal=principal, privileges=[EffectivePrivilege(privilege=Privilege.ALL_PRIVILEGES)]
                    )
                ]
            )
        )
        ws.statement_execution = create_autospec(StatementExecutionAPI, instance=True)
        ws.statement_execution.execute_statement.return_value = StatementResponse(
            status=StatementStatus(state=StatementState.FAILED, error=ServiceError(message="denied"))
        )
        return ws

    @pytest.fixture
    def grant_svc(self, obo, sp, monkeypatch):
        monkeypatch.setenv("DATABRICKS_CLIENT_ID", "app-sp-id")
        return ScheduleGrantService(obo_ws=obo, sp_ws=sp, job_id="123", warehouse_id="warehouse-1")

    @staticmethod
    def _config_svc(fqns):
        svc = create_autospec(ScheduleConfigService, instance=True)
        svc.resolve_scope_table_fqns.return_value = fqns
        svc.save.return_value = SimpleNamespace(
            schedule_name="nightly",
            config={"scope_mode": "all"},
            version=1,
            created_by="alice@example.com",
            created_at=None,
            updated_by="alice@example.com",
            updated_at=None,
        )
        return svc

    async def test_all_tables_gated_and_granted_with_identity_resolved_once(self, obo, sp, grant_svc):
        # Every table is manageable (alice owns each). scope_mode='all' resolves
        # to many tables — the classic slow path.
        fqns = [f"cat.sch.t{i}" for i in range(20)]
        obo.tables.get.return_value = SimpleNamespace(owner="alice@example.com")
        svc = self._config_svc(fqns)
        body = ScheduleConfigIn(schedule_name="nightly", config={"scope_mode": "all"})

        result = await save_schedule(body, obo, svc, grant_svc)

        assert result.schedule_name == "nightly"
        # Full coverage: SELECT granted to app SP + task-runner SP on EVERY table. The
        # read probes that look for an already-granted table are not grants.
        statements = [
            c.kwargs["statement"]
            for c in obo.statement_execution.execute_statement.call_args_list
            if c.kwargs["statement"].startswith("GRANT")
        ]
        assert set(statements) == {
            f"GRANT SELECT ON TABLE `cat`.`sch`.`t{i}` TO `{principal}`"
            for i in range(20)
            for principal in ("app-sp-id", "task-runner-sp")
        }
        assert len(statements) == 2 * len(fqns)
        obo.grants.update.assert_not_called()
        # MANAGE checked exactly once per table (owner read once each, not twice).
        assert obo.tables.get.call_count == len(fqns)
        # Identity round-trips do NOT scale with the table count: the OBO caller
        # identity is resolved once for the gate + once for the persisted audit
        # row, and the task-runner SP is derived once.
        assert obo.current_user.me.call_count == 2
        assert sp.jobs.get.call_count == 1
        svc.save.assert_called_once()

    async def test_single_unmanageable_table_hard_blocks_listing_all_blocked(self, obo, sp, grant_svc):
        fqns = ["cat.sch.t0", "cat.sch.t1", "cat.sch.t2"]

        # t1 is manageable (owned by alice); t0 and t2 are not.
        def _tables_get(fqn):
            return SimpleNamespace(owner="alice@example.com" if fqn == "cat.sch.t1" else None)

        obo.tables.get.side_effect = _tables_get

        # A different principal holds MANAGE on the blocked tables (surfaced to UI); the caller isn't in it.
        def _sql(*, statement: str, **_kwargs: object) -> StatementResponse:
            if "is_account_group_member" in statement:
                columns, rows = [ColumnInfo(name="m0")], [["false"]]
            else:
                columns = [ColumnInfo(name="principal"), ColumnInfo(name="actionType")]
                rows = [["bob@example.com", "MANAGE"]]
            return StatementResponse(
                status=StatementStatus(state=StatementState.SUCCEEDED),
                manifest=ResultManifest(schema=ResultSchema(columns=columns)),
                result=ResultData(data_array=rows),
            )

        obo.statement_execution.execute_statement.side_effect = _sql
        svc = self._config_svc(fqns)
        body = ScheduleConfigIn(schedule_name="nightly", config={"scope_mode": "all"})

        with pytest.raises(HTTPException) as exc:
            await save_schedule(body, obo, svc, grant_svc)

        assert exc.value.status_code == 403
        assert exc.value.detail["code"] == "cannot_manage_schedule_tables"
        blocked = {t["fqn"] for t in exc.value.detail["tables"]}
        assert blocked == {"cat.sch.t0", "cat.sch.t2"}  # ALL blocked tables aggregated
        # Hard block: nothing granted and nothing saved.
        obo.grants.update.assert_not_called()
        assert not any(
            c.kwargs["statement"].startswith("GRANT") for c in obo.statement_execution.execute_statement.call_args_list
        )
        svc.save.assert_not_called()

    async def test_grant_failure_returns_a_fixed_message(self, obo, sp, grant_svc):
        obo.tables.get.return_value = SimpleNamespace(owner="alice@example.com")
        obo.statement_execution.execute_statement.side_effect = RuntimeError(_LEAKY)
        svc = self._config_svc(["cat.sch.t0"])
        body = ScheduleConfigIn(schedule_name="nightly", config={"scope_mode": "all"})

        with pytest.raises(HTTPException) as exc:
            await save_schedule(body, obo, svc, grant_svc)

        assert exc.value.status_code == 502
        assert exc.value.detail == "Could not grant the scheduler read access to the scheduled tables."
        svc.save.assert_not_called()

    async def test_noop_when_scope_resolves_to_no_tables(self, obo, grant_svc):
        svc = self._config_svc([])
        body = ScheduleConfigIn(schedule_name="nightly", config={"scope_mode": "all"})

        result = await save_schedule(body, obo, svc, grant_svc)

        assert result.schedule_name == "nightly"
        obo.grants.update.assert_not_called()
        svc.save.assert_called_once()

    async def test_disabled_schedule_skips_gate(self, obo, grant_svc):
        svc = self._config_svc(["cat.sch.t0"])
        body = ScheduleConfigIn(schedule_name="nightly", config={"scope_mode": "all", "enabled": False})

        result = await save_schedule(body, obo, svc, grant_svc)

        assert result.schedule_name == "nightly"
        svc.resolve_scope_table_fqns.assert_not_called()
        obo.grants.update.assert_not_called()
        svc.save.assert_called_once()


class TestSchedulePreflightRoute:
    async def test_unverified_table_is_reported_per_table_not_as_a_503(self, grant_svc):
        grant_svc.preflight_async.return_value = [
            TablePreflight(fqn="cat.sch.t1", can_manage=True, manage_holders=[]),
            TablePreflight(fqn="cat.sch.t2", can_manage=False, manage_holders=[], access_unverified=True),
        ]

        out = await preflight_schedule_grants(SchedulePreflightIn(table_fqns=["cat.sch.t1", "cat.sch.t2"]), grant_svc)

        assert [(t.fqn, t.can_manage, t.access_unverified) for t in out.tables] == [
            ("cat.sch.t1", True, False),
            ("cat.sch.t2", False, True),
        ]

    async def test_reports_missing_parent_grants_holders_and_unverified_reason(self, grant_svc):
        grant = {
            "principal": "runner-sp",
            "display_name": "dqx-task-runner-sp",
            "type": "service_principal",
            "privilege": "USE_SCHEMA",
            "securable_type": "SCHEMA",
            "securable": "cat.sch",
            "remediation": "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`;",
        }
        holder = {"principal": "runner-sp", "type": "service_principal", "display_name": "dqx-task-runner-sp"}
        grant_svc.preflight_async.return_value = [
            TablePreflight(fqn="cat.sch.t1", can_manage=False, manage_holders=[], missing_grants=[grant]),
            TablePreflight(fqn="cat.sch.t2", can_manage=False, manage_holders=[holder]),
            TablePreflight(
                fqn="cat.sch.t3",
                can_manage=False,
                manage_holders=[],
                access_unverified=True,
                unverified_reason="permissions",
            ),
        ]

        out = await preflight_schedule_grants(
            SchedulePreflightIn(table_fqns=["cat.sch.t1", "cat.sch.t2", "cat.sch.t3"]), grant_svc
        )

        missing = out.tables[0].missing_grants[0]
        assert (missing.display_name, missing.privilege, missing.securable, missing.statement) == (
            "dqx-task-runner-sp",
            "USE_SCHEMA",
            "cat.sch",
            "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`;",
        )
        assert out.tables[1].manage_holders[0].display_name == "dqx-task-runner-sp"
        assert [t.unverified_reason for t in out.tables] == [None, None, "permissions"]


class TestScheduleGrantApplyRoute:
    async def test_runs_the_grants_as_the_signed_in_user_and_returns_a_fresh_check(self, grant_svc):
        obo_sql = create_autospec(SqlExecutor, instance=True)
        statement = "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`;"
        grant_svc.apply_missing_grants_async.return_value = ScheduleGrantApplication(
            preflight=[TablePreflight(fqn="cat.sch.t1", can_manage=True, manage_holders=[])],
            applied=1,
            total=2,
            failed=(ScheduleGrantFailure(fqn="cat.sch.t1", statement=statement, error_code="permission_denied"),),
        )

        out = await apply_schedule_grants(ScheduleGrantApplyIn(table_fqns=["cat.sch.t1"]), grant_svc, obo_sql)

        grant_svc.apply_missing_grants_async.assert_awaited_once_with(["cat.sch.t1"], obo_sql)
        assert [(t.fqn, t.can_manage) for t in out.preflight.tables] == [("cat.sch.t1", True)]
        assert (out.applied, out.total) == (1, 2)
        assert [(f.fqn, f.statement, f.error_code) for f in out.failed] == [
            ("cat.sch.t1", statement, "permission_denied")
        ]
        assert not out.recheck_failed

    async def test_a_failed_recheck_still_returns_the_counts(self, grant_svc):
        grant_svc.apply_missing_grants_async.return_value = ScheduleGrantApplication(
            preflight=[TablePreflight(fqn="cat.sch.t1", can_manage=False, manage_holders=[])],
            applied=2,
            total=2,
            failed=(),
            recheck_failed=True,
        )

        out = await apply_schedule_grants(
            ScheduleGrantApplyIn(table_fqns=["cat.sch.t1"]), grant_svc, create_autospec(SqlExecutor, instance=True)
        )

        assert (out.applied, out.total, out.failed, out.recheck_failed) == (2, 2, [], True)

    async def test_an_inconclusive_check_is_a_503_without_raw_error_text(self, grant_svc):
        grant_svc.apply_missing_grants_async.side_effect = WarehouseUnavailableError(_LEAKY)

        with pytest.raises(HTTPException) as exc:
            await apply_schedule_grants(
                ScheduleGrantApplyIn(table_fqns=["cat.sch.t1"]), grant_svc, create_autospec(SqlExecutor, instance=True)
            )

        assert exc.value.status_code == 503
        assert "secret_cat" not in str(exc.value.detail)

    async def test_an_unexpected_failure_is_a_500_without_raw_error_text(self, grant_svc):
        grant_svc.apply_missing_grants_async.side_effect = RuntimeError(_LEAKY)

        with pytest.raises(HTTPException) as exc:
            await apply_schedule_grants(
                ScheduleGrantApplyIn(table_fqns=["cat.sch.t1"]), grant_svc, create_autospec(SqlExecutor, instance=True)
            )

        assert exc.value.status_code == 500
        assert "secret_cat" not in str(exc.value.detail)

    @pytest.mark.parametrize(
        "table_fqns",
        [
            [],
            ["cat.sch"],
            ["cat.sch.t`1"],
            ["__sql_check__/orders_vs_payments"],
        ],
    )
    def test_only_real_table_names_are_accepted(self, table_fqns):
        with pytest.raises(ValidationError):
            ScheduleGrantApplyIn(table_fqns=table_fqns)

    def test_a_collection_of_any_size_is_accepted_with_repeats_dropped(self):
        # The preflight takes any number of tables, so the grants for all of them must run too.
        fqns = [f"cat.sch.t{i}" for i in range(500)]

        body = ScheduleGrantApplyIn(table_fqns=[*fqns, "cat.sch.t0", "cat.sch.t1"])

        assert body.table_fqns == fqns


class TestScheduleOverviewRoute:
    def test_failure_returns_a_fixed_message(self):
        svc = create_autospec(ScheduleConfigService, instance=True)
        # e.g. an existing deployment whose schema predates the ``paused`` column.
        svc.list_trackers.side_effect = RuntimeError(
            'column "paused" does not exist in "dqx_internal"."dq_schedule_runs"'
        )

        with pytest.raises(HTTPException) as exc:
            list_schedule_overview(
                svc,
                create_autospec(MonitoredTableService, instance=True),
                create_autospec(DataProductService, instance=True),
            )

        assert exc.value.status_code == 500
        assert exc.value.detail == "Failed to list schedule overview."


class TestReferenceGrantRoutes:
    async def test_preflight_scans_raw_sql_and_excludes_the_source_table(self, grant_svc):
        grant_svc.reference_preflight_async.return_value = [
            TablePreflight(fqn="cat.ref.customers", can_manage=True, manage_holders=[]),
        ]
        body = ReferenceGrantPreflightIn(
            table_fqns=["cat.ref.customers"],
            sql_query="SELECT * FROM {{input_view}} i JOIN cat.ref.customers c ON 1=1 JOIN cat.src.events e ON 1=1",
            source_table_fqn="cat.src.events",
        )

        out = await preflight_reference_grants(body, grant_svc)

        grant_svc.reference_preflight_async.assert_awaited_once_with(["cat.ref.customers"])
        assert [(t.fqn, t.can_manage) for t in out.tables] == [("cat.ref.customers", True)]

    async def test_preflight_reports_a_missing_select_grant_with_its_statement(self, grant_svc):
        grant_svc.reference_preflight_async.return_value = [
            TablePreflight(
                fqn="cat.ref.customers",
                can_manage=True,
                manage_holders=[],
                missing_grants=[
                    {
                        "principal": "runner-sp",
                        "type": "service_principal",
                        "display_name": "Task runner",
                        "privilege": "SELECT",
                        "securable_type": "TABLE",
                        "securable": "cat.ref.customers",
                        "remediation": "GRANT SELECT ON TABLE cat.ref.customers TO `runner-sp`;",
                    }
                ],
            ),
        ]

        out = await preflight_reference_grants(ReferenceGrantPreflightIn(table_fqns=["cat.ref.customers"]), grant_svc)

        (missing,) = out.tables[0].missing_grants
        assert (missing.privilege, missing.securable) == ("SELECT", "cat.ref.customers")
        assert missing.statement.startswith("GRANT SELECT ON TABLE")

    async def test_preflight_failure_returns_a_fixed_message(self, grant_svc):
        grant_svc.reference_preflight_async.side_effect = RuntimeError(_LEAKY)

        with pytest.raises(HTTPException) as exc:
            await preflight_reference_grants(ReferenceGrantPreflightIn(table_fqns=[FQN]), grant_svc)

        assert exc.value.status_code == 500
        assert _LEAKY not in str(exc.value.detail)

    async def test_apply_runs_as_the_signed_in_user_and_returns_a_fresh_check(self, grant_svc):
        executor = create_autospec(SqlExecutor, instance=True)
        grant_svc.apply_reference_grants_async.return_value = ScheduleGrantApplication(
            preflight=[TablePreflight(fqn=FQN, can_manage=True, manage_holders=[])],
            applied=1,
            total=1,
            failed=(),
        )

        out = await apply_reference_grants(ReferenceGrantApplyIn(table_fqns=[FQN]), grant_svc, executor)

        grant_svc.apply_reference_grants_async.assert_awaited_once_with([FQN], executor)
        assert (out.applied, out.total) == (1, 1)
        assert out.preflight.tables[0].can_manage is True

    def test_apply_takes_as_many_tables_as_the_reference_preflight(self):
        fqns = [f"cat.sch.t{i}" for i in range(MAX_REFERENCE_TABLES)]

        assert ReferenceGrantApplyIn(table_fqns=fqns).table_fqns == fqns
        assert ReferenceGrantPreflightIn(table_fqns=fqns).table_fqns == fqns

    def test_apply_rejects_more_tables_than_the_reference_preflight_takes(self):
        fqns = [f"cat.sch.t{i}" for i in range(MAX_REFERENCE_TABLES + 1)]

        with pytest.raises(ValidationError):
            ReferenceGrantApplyIn(table_fqns=fqns)
        with pytest.raises(ValidationError):
            ReferenceGrantPreflightIn(table_fqns=fqns)

    def test_apply_still_accepts_only_real_table_names(self):
        with pytest.raises(ValidationError):
            ReferenceGrantApplyIn(table_fqns=["__sql_check__/orders_vs_payments"])
