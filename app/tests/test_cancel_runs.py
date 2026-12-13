"""Unit tests for canceling validation (dryrun) and profiling runs."""

from unittest.mock import MagicMock, create_autospec

import pytest
from databricks.sdk import WorkspaceClient
from fastapi import HTTPException

from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.config import AppConfig
from databricks_labs_dqx_app.backend.routes.v1.dryrun import cancel_dry_run
from databricks_labs_dqx_app.backend.routes.v1.profiler import cancel_profile_run
from databricks_labs_dqx_app.backend.services.job_service import JobService
from databricks_labs_dqx_app.backend.services.view_service import ViewService
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor


def _mock_obo_ws(user_name: str) -> WorkspaceClient:
    ws = create_autospec(WorkspaceClient, instance=True)
    me = MagicMock()
    me.user_name = user_name
    ws.current_user = MagicMock()
    ws.current_user.me.return_value = me
    return ws


def _mock_sql(
    *,
    view_fqn: str | None = "cat.dqx_studio_tmp.tmp_view_abc",
    requesting_user: str | None = "alice@example.com",
    job_run_id: str | None = "12345",
    source_table_fqn: str | None = "cat.sch.tbl",
) -> SqlExecutor:
    sql = create_autospec(SqlExecutor, instance=True)
    sql.fqn.side_effect = lambda name: f"`cat`.`dqx_studio`.`{name}`"
    sql.query.return_value = [[view_fqn, requesting_user, job_run_id, source_table_fqn]]
    return sql


def _app_conf() -> AppConfig:
    return create_autospec(AppConfig, instance=True)


class TestCancelDryRun:
    def test_owner_can_cancel_own_run_and_cleans_up_temp_view(self) -> None:
        obo_ws = _mock_obo_ws("alice@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id="9876")

        result = cancel_dry_run(
            run_id="run-1",
            obo_ws=obo_ws,
            job_svc=job_svc,
            view_svc=view_svc,
            app_conf=_app_conf(),
            sql=sql,
            user_role=UserRole.RULE_AUTHOR,
        )

        assert result == {"status": "canceled", "run_id": "run-1"}
        job_svc.cancel_run.assert_called_once_with(9876)
        sql.execute.assert_called_once()
        stmt = sql.execute.call_args[0][0]
        assert "status = 'CANCELED'" in stmt
        assert "canceled_by = 'alice@example.com'" in stmt
        view_svc.drop_view.assert_called_once_with("cat.dqx_studio_tmp.tmp_view_abc")

    def test_non_owner_author_gets_403(self) -> None:
        obo_ws = _mock_obo_ws("bob@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id="9876")

        with pytest.raises(HTTPException) as exc_info:
            cancel_dry_run(
                run_id="run-1",
                obo_ws=obo_ws,
                job_svc=job_svc,
                view_svc=view_svc,
                app_conf=_app_conf(),
                sql=sql,
                user_role=UserRole.RULE_AUTHOR,
            )

        assert exc_info.value.status_code == 403
        job_svc.cancel_run.assert_not_called()
        view_svc.drop_view.assert_not_called()

    def test_admin_can_cancel_another_users_run(self) -> None:
        obo_ws = _mock_obo_ws("admin@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id="5555", view_fqn=None)

        result = cancel_dry_run(
            run_id="run-2",
            obo_ws=obo_ws,
            job_svc=job_svc,
            view_svc=view_svc,
            app_conf=_app_conf(),
            sql=sql,
            user_role=UserRole.ADMIN,
        )

        assert result == {"status": "canceled", "run_id": "run-2"}
        job_svc.cancel_run.assert_called_once_with(5555)
        view_svc.drop_view.assert_not_called()

    def test_missing_job_run_id_marks_failed(self) -> None:
        obo_ws = _mock_obo_ws("alice@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id=None)

        result = cancel_dry_run(
            run_id="run-3",
            obo_ws=obo_ws,
            job_svc=job_svc,
            view_svc=view_svc,
            app_conf=_app_conf(),
            sql=sql,
            user_role=UserRole.RULE_AUTHOR,
        )

        assert result == {"status": "canceled", "run_id": "run-3"}
        job_svc.cancel_run.assert_not_called()
        stmt = sql.execute.call_args[0][0]
        assert "status = 'FAILED'" in stmt


class TestCancelProfileRun:
    def test_owner_can_cancel_own_profile_run(self) -> None:
        obo_ws = _mock_obo_ws("alice@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id="4242")

        result = cancel_profile_run(
            run_id="prof-1",
            obo_ws=obo_ws,
            job_svc=job_svc,
            view_svc=view_svc,
            app_conf=_app_conf(),
            sql=sql,
            user_role=UserRole.RULE_AUTHOR,
        )

        assert result == {"status": "canceled", "run_id": "prof-1"}
        job_svc.cancel_run.assert_called_once_with(4242)
        view_svc.drop_view.assert_called_once_with("cat.dqx_studio_tmp.tmp_view_abc")

    def test_non_owner_author_gets_403(self) -> None:
        obo_ws = _mock_obo_ws("bob@example.com")
        job_svc = create_autospec(JobService, instance=True)
        view_svc = create_autospec(ViewService, instance=True)
        sql = _mock_sql(requesting_user="alice@example.com", job_run_id="4242")

        with pytest.raises(HTTPException) as exc_info:
            cancel_profile_run(
                run_id="prof-1",
                obo_ws=obo_ws,
                job_svc=job_svc,
                view_svc=view_svc,
                app_conf=_app_conf(),
                sql=sql,
                user_role=UserRole.RULE_AUTHOR,
            )

        assert exc_info.value.status_code == 403
        job_svc.cancel_run.assert_not_called()
