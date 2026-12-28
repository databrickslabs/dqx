"""Tests for the post-migration Studio activation boundary."""

import asyncio
import io
import logging
import threading
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import BinaryIO
from collections.abc import Awaitable, Callable, Iterator
from unittest.mock import AsyncMock, MagicMock

import pytest
from databricks.sdk.errors import NotFound
from fastapi import FastAPI

from databricks_labs_dqx_app.backend.config import AppConfig
from databricks_labs_dqx_app.backend.setup.access import AudienceAccess
from databricks_labs_dqx_app.backend.setup.audience import resolve_audience
from databricks_labs_dqx_app.backend.runtime import Runtime
from databricks_labs_dqx_app.backend.setup.resources import (
    ActiveResources,
    BootstrapResources,
    LakebaseConnection,
    VolumeLocation,
)
from databricks_labs_dqx_app.backend.setup.models import (
    SetupActionId,
    SetupReport,
    SetupState,
    SetupStep,
    SetupStepId,
    StepState,
)
from databricks_labs_dqx_app.backend.setup.runtime import setup_runtime
from databricks_labs_dqx_app.backend.setup.verification_memo import VerificationMemo
from databricks_labs_dqx_app.backend.startup import (
    ReconcilePolicy,
    StartupContext,
    activate_studio,
    deactivate_studio,
    publish_wheels_to_volume,
    start_studio_background,
)


@pytest.fixture
def resources() -> ActiveResources:
    return ActiveResources(
        volume=VolumeLocation("main", "studio", "wheels", "/Volumes/main/studio/wheels"),
        lakebase=LakebaseConnection(
            endpoint="projects/p/branches/b/endpoints/primary",
            host=None,
            port=5432,
            database="databricks_postgres",
            username=None,
            password=None,
            schema="studio",
        ),
        warehouse_id="warehouse-id",
        job_id="29",
        tmp_schema="studio_tmp",
        genie_schema="genie",
        demo_schema="studio_demo",
        audience=resolve_audience(["data-team"], "admins", allow_broad=False),
    )


def _hook(name: str, events: list[str]) -> Callable[[], Awaitable[None]]:
    async def run() -> None:
        events.append(name)

    return run


@pytest.mark.asyncio
async def test_activation_publishes_resources_and_starts_hooks_once(resources: ActiveResources) -> None:
    events: list[str] = []
    runtime = Runtime()
    oltp = object()

    def register(executor: object | None) -> None:
        events.append("register" if executor is oltp else "clear")

    context = StartupContext(
        resources=resources,
        runtime=runtime,
        oltp_executor=oltp,
        register_oltp=register,
        activation_hooks=(_hook("views_and_seeds", events),),
        background_hooks=(_hook("scheduler_and_ai", events),),
        shutdown_hooks=(_hook("stop_background", events),),
    )

    await activate_studio(context)
    await activate_studio(context)

    assert runtime.require_resources() is resources
    assert events == ["register", "views_and_seeds"]

    await start_studio_background(context)
    await start_studio_background(context)

    assert events == ["register", "views_and_seeds", "scheduler_and_ai"]


@pytest.mark.asyncio
async def test_deactivation_cleans_opened_resources_even_after_partial_activation(resources: ActiveResources) -> None:
    events: list[str] = []

    async def fail_after_open() -> None:
        events.append("start_failed")
        raise RuntimeError("startup failed")

    context = StartupContext(
        resources=resources,
        runtime=Runtime(),
        oltp_executor=object(),
        register_oltp=lambda executor: events.append("register" if executor is not None else "clear"),
        activation_hooks=(fail_after_open,),
        shutdown_hooks=(_hook("close_pool", events),),
    )

    with pytest.raises(RuntimeError, match="startup failed"):
        await activate_studio(context)
    await deactivate_studio(context)

    assert events == ["register", "start_failed", "close_pool", "clear"]


@pytest.mark.asyncio
async def test_deactivation_attempts_all_cleanup_after_shutdown_hook_failure(resources: ActiveResources) -> None:
    events: list[str] = []
    runtime = Runtime()
    runtime.activate(resources)

    async def fail_scheduler_stop() -> None:
        events.append("scheduler_stop_failed")
        raise RuntimeError("scheduler stop failed")

    context = StartupContext(
        resources=resources,
        runtime=runtime,
        oltp_executor=object(),
        register_oltp=lambda executor: events.append("register" if executor is not None else "clear"),
        shutdown_hooks=(
            fail_scheduler_stop,
            _hook("cancel_ai", events),
            _hook("close_pool", events),
        ),
        opened=True,
        active=True,
    )

    with pytest.raises(RuntimeError, match="DQX Studio shutdown cleanup failed") as error:
        await deactivate_studio(context)

    assert "scheduler stop failed" not in str(error.value)
    assert events == ["scheduler_stop_failed", "cancel_ai", "close_pool", "clear"]
    with pytest.raises(RuntimeError, match="resources are not ready"):
        runtime.require_resources()
    assert context.opened is False
    assert context.active is False


@pytest.mark.asyncio
async def test_fastapi_lifespan_yields_restricted_app_and_always_cleans_up(monkeypatch) -> None:
    from fastapi import FastAPI

    from databricks_labs_dqx_app.backend import app as app_module

    events: list[str] = []
    lifecycle = object()

    async def start(_app: FastAPI) -> object:
        events.append("start")
        setup_runtime.publish(
            SetupReport(
                state=SetupState.SETUP_REQUIRED,
                current_step=SetupStepId.TASK_RUNNER,
                steps=(
                    SetupStep(
                        id=SetupStepId.TASK_RUNNER,
                        state=StepState.ACTION_REQUIRED,
                        code="task_runner_run_as_missing",
                    ),
                ),
            )
        )
        return lifecycle

    async def stop(received: object | None) -> None:
        assert received is lifecycle
        events.append("stop")

    monkeypatch.setattr(app_module, "start_studio", start)
    monkeypatch.setattr(app_module, "stop_studio", stop)

    async with app_module.lifespan(FastAPI()):
        events.append("served")
        assert setup_runtime.report().state == SetupState.SETUP_REQUIRED

    assert events == ["start", "served", "stop"]


def _bootstrap(resources: ActiveResources) -> BootstrapResources:
    return BootstrapResources(resources.lakebase, resources.warehouse_id, resources.job_id)


def _patch_startup(
    monkeypatch: pytest.MonkeyPatch,
    resources: ActiveResources,
    *,
    workspace: MagicMock | None = None,
    delta_sql: MagicMock | None = None,
    pg_executor: MagicMock | None = None,
    orchestrator: MagicMock | None = None,
    patch_bootstrap: bool = True,
) -> dict[str, object]:
    """Patch startup collaborators and capture the orchestrator constructor arguments."""
    from databricks_labs_dqx_app.backend import startup

    captured: dict[str, object] = {}
    sp_workspace = workspace or MagicMock()
    compute = MagicMock()
    compute.sp_application_id.return_value = "app-sp"
    setup_orchestrator = orchestrator or MagicMock()
    if orchestrator is None:
        setup_orchestrator.reconcile = AsyncMock()

    async def get_workspace() -> MagicMock:
        return sp_workspace

    def capture(**kwargs: object) -> MagicMock:
        captured.update(kwargs)
        return setup_orchestrator

    if patch_bootstrap:
        monkeypatch.setattr(startup, "_resolve_bootstrap", lambda: _bootstrap(resources))
    monkeypatch.setattr(startup, "get_sp_ws", get_workspace)
    monkeypatch.setattr(startup, "SqlExecutor", lambda **_kwargs: delta_sql or MagicMock())
    monkeypatch.setattr(
        startup, "build_pg_executor_from_connection", lambda *_args, **_kwargs: pg_executor or MagicMock()
    )
    monkeypatch.setattr(startup, "AppSettingsService", lambda **_kwargs: MagicMock())
    monkeypatch.setattr(startup, "ComputeService", lambda **_kwargs: compute)
    monkeypatch.setattr(startup, "ResourceCheckers", lambda **_kwargs: MagicMock())
    monkeypatch.setattr(startup, "TaskRunnerJobManager", lambda *_args, **_kwargs: MagicMock())
    monkeypatch.setattr(startup, "PgMigrationRunner", lambda *_args: MagicMock())
    monkeypatch.setattr(startup, "MigrationRunner", lambda *_args: MagicMock())
    monkeypatch.setattr(startup, "SetupOrchestrator", capture)
    return captured


@pytest.mark.asyncio
async def test_successful_startup_metadata_refresh_seeds_genie_cache(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    from databricks_labs_dqx_app.backend import startup
    from databricks_labs_dqx_app.backend.routes.v1 import genie

    delta_sql = MagicMock()
    delta_sql.q.side_effect = lambda value: f"`{value}`"
    startup_metadata_dims = MagicMock()
    request_metadata_dims = MagicMock()
    captured = _patch_startup(monkeypatch, resources, delta_sql=delta_sql)
    monkeypatch.setattr(startup, "MetadataDimService", lambda **_kwargs: startup_metadata_dims)
    monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_genie_space", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        await bound.activation.activate()
        await genie.refresh_metadata_dims(request_metadata_dims)
    finally:
        await startup.stop_studio(lifecycle)

    startup_metadata_dims.refresh.assert_called_once_with()
    request_metadata_dims.refresh.assert_not_called()
    grant_statements = [call.args[0] for call in delta_sql.execute_no_schema.call_args_list]
    assert not any("account users" in statement for statement in grant_statements)


@pytest.mark.asyncio
@pytest.mark.parametrize("failing_view", ["score", "entitlement"])
async def test_startup_does_not_activate_when_required_view_fails(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch, failing_view: str
) -> None:
    """A failed view DDL must keep setup from reporting the app as ready."""
    from databricks_labs_dqx_app.backend import startup

    delta_sql = MagicMock()
    delta_sql.q.side_effect = lambda value: f"`{value}`"
    delta_sql.execute.side_effect = RuntimeError("SQLSTATE 42501")
    captured = _patch_startup(monkeypatch, resources, delta_sql=delta_sql)
    monkeypatch.setattr(startup, "_ensure_metadata_dims", AsyncMock())
    if failing_view == "score":
        monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    else:
        monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_genie_space", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        with pytest.raises(RuntimeError, match="Could not create required Studio views"):
            await bound.activation.activate()
    finally:
        await startup.stop_studio(lifecycle)


def _patch_metadata_activation(
    monkeypatch: pytest.MonkeyPatch, resources: ActiveResources, *, tables_exist: bool
) -> tuple[dict[str, object], MagicMock, MagicMock]:
    from databricks_labs_dqx_app.backend import startup

    workspace = MagicMock()
    workspace.tables.exists.return_value = SimpleNamespace(table_exists=tables_exist)
    metadata_dims = MagicMock()
    metadata_dims.refresh.side_effect = [RuntimeError("SQLSTATE 42501"), None]
    captured = _patch_startup(monkeypatch, resources, workspace=workspace)
    monkeypatch.setattr(startup, "MetadataDimService", lambda **_kwargs: metadata_dims)
    monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_genie_space", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())
    return captured, metadata_dims, workspace


@pytest.mark.asyncio
async def test_first_metadata_dimension_failure_blocks_activation_until_retry(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without the metadata tables the access step cannot grant them, so activation must wait."""
    from databricks_labs_dqx_app.backend import startup
    from databricks_labs_dqx_app.backend.setup.errors import RequiredViewSetupError

    captured, metadata_dims, _ = _patch_metadata_activation(monkeypatch, resources, tables_exist=False)

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        with pytest.raises(RequiredViewSetupError):
            await bound.activation.activate()
        assert metadata_dims.refresh.call_count == 1

        await bound.activation.activate()
        assert metadata_dims.refresh.call_count == 2
        assert startup.application_runtime.require_resources() == resources
    finally:
        await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_metadata_dimension_refresh_failure_keeps_activation_when_tables_exist(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A transient refresh failure after an earlier refresh must not take Studio down."""
    from databricks_labs_dqx_app.backend import startup

    captured, metadata_dims, workspace = _patch_metadata_activation(monkeypatch, resources, tables_exist=True)

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        await bound.activation.activate()

        assert metadata_dims.refresh.call_count == 1
        checked = {call.args[0] for call in workspace.tables.exists.call_args_list}
        assert checked == {
            f"{resources.volume.catalog}.{resources.genie_schema}.dim_dq_rules",
            f"{resources.volume.catalog}.{resources.genie_schema}.dim_dq_monitored_tables",
        }
        assert startup.application_runtime.require_resources() == resources
    finally:
        await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
@pytest.mark.parametrize("include_bundle_resources", [False, True])
async def test_startup_reconciles_studio_resource_tags(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch, include_bundle_resources: bool
) -> None:
    from databricks_labs_dqx_app.backend import startup
    from databricks_labs_dqx_app.backend.services.resource_tagging_service import TagTarget, startup_tag_targets

    tagger = MagicMock()
    captured = _patch_startup(monkeypatch, resources)
    monkeypatch.setattr(startup, "ResourceTaggingService", lambda _workspace: tagger)
    monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_metadata_dims", AsyncMock())
    monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_genie_space", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())
    monkeypatch.setattr(startup.conf, "tag_bundle_owned_resources", include_bundle_resources)

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        await bound.activation.activate()
        tagger.reconcile.assert_called_once_with(
            startup_tag_targets(resources, include_bundle_resources, app_name=startup.conf.app_slug_name)
        )
        assert TagTarget("apps", startup.conf.app_slug_name) in tagger.reconcile.call_args.args[0]
    finally:
        await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
@pytest.mark.parametrize("space_id", ["01f0space", None])
async def test_startup_tags_the_genie_space_right_after_ensuring_it(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch, space_id: str | None
) -> None:
    from databricks_labs_dqx_app.backend import startup
    from databricks_labs_dqx_app.backend.services import genie_space_service

    order: list[str] = []
    tagger = MagicMock()
    tagger.reconcile.side_effect = lambda _targets: order.append("reconcile")
    tagger.tag_genie_space.side_effect = lambda _space_id: order.append("tag_genie_space")

    def _ensure(**_kwargs: object) -> str | None:
        order.append("ensure")
        return space_id

    captured = _patch_startup(monkeypatch, resources)
    monkeypatch.setattr(startup, "ResourceTaggingService", lambda _workspace: tagger)
    monkeypatch.setattr(genie_space_service, "ensure_dq_genie_space", _ensure)
    monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_metadata_dims", AsyncMock())
    monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        bound = await captured["binder"].bind(resources)
        await bound.activation.activate()
    finally:
        await startup.stop_studio(lifecycle)

    tagger.tag_genie_space.assert_called_once_with(space_id)
    assert order == ["reconcile", "ensure", "tag_genie_space"]


@pytest.mark.asyncio
async def test_startup_exposes_orchestrator_for_setup_routes(resources: ActiveResources, monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    app = FastAPI()
    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock()
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(app)
    await lifecycle.reconciled()

    assert lifecycle is not None
    assert app.state.setup_orchestrator is orchestrator
    await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_startup_without_storage_configuration_opens_lakebase_and_waits_for_form(monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    app = FastAPI()
    workspace = MagicMock()
    workspace.current_user.me.return_value = SimpleNamespace(user_name="app-sp", id=None)
    pg_executor = MagicMock()
    app_settings = MagicMock()
    app_settings.get_setting.return_value = None
    lakebase = LakebaseConnection(
        "projects/p/branches/b/endpoints/e", None, 5432, "databricks_postgres", None, None, "studio"
    )

    async def get_workspace() -> MagicMock:
        return workspace

    monkeypatch.delenv("DQX_CATALOG", raising=False)
    monkeypatch.setattr(startup, "_resolve_bootstrap", lambda: BootstrapResources(lakebase, "warehouse-id", None))
    monkeypatch.setattr(startup, "conf", AppConfig.model_validate({}))
    monkeypatch.setattr(startup, "get_sp_ws", get_workspace)
    monkeypatch.setattr(startup, "build_pg_executor_from_connection", lambda *_args, **_kwargs: pg_executor)
    monkeypatch.setattr(startup, "AppSettingsService", lambda **_kwargs: app_settings)
    monkeypatch.setattr(startup, "PgMigrationRunner", lambda *_args: MagicMock())
    monkeypatch.setattr(startup, "TaskRunnerJobManager", lambda *_args, **_kwargs: MagicMock())
    sql_executor = MagicMock()
    monkeypatch.setattr(startup, "SqlExecutor", sql_executor)

    lifecycle = await startup.start_studio(app)
    await lifecycle.reconciled()

    report = setup_runtime.report()
    assert lifecycle is not None
    assert report.current_step == SetupStepId.CONFIGURATION
    assert report.step(SetupStepId.CONFIGURATION).code == "configuration_required"
    assert app.state.setup_orchestrator.bound is None
    await startup.stop_studio(lifecycle)
    pg_executor.close.assert_called_once()
    sql_executor.assert_not_called()
    workspace.statement_execution.execute_statement.assert_not_called()


@pytest.mark.asyncio
async def test_startup_reports_invalid_deployment_audience_on_configuration_step(monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    app = FastAPI()
    workspace = MagicMock()
    workspace.current_user.me.return_value = SimpleNamespace(user_name="app-sp", id=None)
    pg_executor = MagicMock()
    app_settings = MagicMock()
    app_settings.get_setting.return_value = None
    lakebase = LakebaseConnection(
        "projects/p/branches/b/endpoints/e", None, 5432, "databricks_postgres", None, None, "studio"
    )

    async def get_workspace() -> MagicMock:
        return workspace

    monkeypatch.setattr(startup, "_resolve_bootstrap", lambda: BootstrapResources(lakebase, "warehouse-id", None))
    monkeypatch.setattr(startup, "conf", AppConfig.model_validate({"catalog": "main", "user_groups": []}))
    monkeypatch.setattr(startup, "get_sp_ws", get_workspace)
    monkeypatch.setattr(startup, "build_pg_executor_from_connection", lambda *_args, **_kwargs: pg_executor)
    monkeypatch.setattr(startup, "AppSettingsService", lambda **_kwargs: app_settings)
    monkeypatch.setattr(startup, "PgMigrationRunner", lambda *_args: MagicMock())
    monkeypatch.setattr(startup, "TaskRunnerJobManager", lambda *_args, **_kwargs: MagicMock())

    lifecycle = await startup.start_studio(app)
    await lifecycle.reconciled()

    report = setup_runtime.report()
    assert lifecycle is not None
    assert report.state is SetupState.SETUP_REQUIRED
    assert report.current_step == SetupStepId.CONFIGURATION
    assert report.step(SetupStepId.CONFIGURATION).code == "deployment_configuration_invalid"
    assert app.state.setup_orchestrator.bound is None
    await startup.stop_studio(lifecycle)
    pg_executor.close.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("environment", "code"),
    [
        ({"DATABRICKS_WAREHOUSE_ID": "warehouse-id"}, "lakebase_binding_missing"),
        ({"PGHOST": "lakebase.example.com"}, "warehouse_binding_missing"),
    ],
)
async def test_startup_reports_missing_bootstrap_bindings(
    monkeypatch: pytest.MonkeyPatch, environment: dict[str, str], code: str
) -> None:
    from databricks_labs_dqx_app.backend import startup

    for name in ("PGHOST", "DATABRICKS_WAREHOUSE_ID", "DATABRICKS_SQL_WAREHOUSE_ID"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(startup, "conf", AppConfig.model_validate({}))

    assert await startup.start_studio(FastAPI()) is None
    assert setup_runtime.report().steps[0].code == code


@pytest.mark.asyncio
async def test_startup_reports_a_lakebase_binding_to_a_different_database(monkeypatch: pytest.MonkeyPatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "warehouse-id")
    monkeypatch.setenv("PGDATABASE", "databricks_postgres")
    monkeypatch.setattr(
        startup,
        "conf",
        AppConfig(
            _env_file=None,
            lakebase_endpoint="projects/p/branches/b/endpoints/e",
            lakebase_database_name="custom_db",
        ),
    )

    assert await startup.start_studio(FastAPI()) is None
    step = setup_runtime.report().step(SetupStepId.LAKEBASE)
    assert step.code == "lakebase_database_mismatch"
    assert "lakebase_database_id" in step.summary


@pytest.mark.asyncio
async def test_startup_bootstrap_needs_only_lakebase_and_warehouse(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    from databricks_labs_dqx_app.backend import startup

    for name in ("DATABRICKS_SQL_WAREHOUSE_ID", "PGPASSWORD", "PGUSER", "PGDATABASE", "PGPORT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("PGHOST", "lakebase.example.com")
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "warehouse-id")
    captured = _patch_startup(monkeypatch, resources, patch_bootstrap=False)
    monkeypatch.setattr(startup, "conf", AppConfig.model_validate({"job_id": " 29 "}))

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    await startup.stop_studio(lifecycle)

    bootstrap = captured["bootstrap"]
    assert isinstance(bootstrap, BootstrapResources)
    assert bootstrap.warehouse_id == "warehouse-id"
    assert bootstrap.job_id == "29"
    assert bootstrap.lakebase.host == "lakebase.example.com"


@pytest.mark.asyncio
async def test_rebinding_deactivates_the_previous_context_and_stop_closes_lakebase_once(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dataclasses

    from databricks_labs_dqx_app.backend import startup

    pg_executor = MagicMock()
    stop_background = AsyncMock()
    captured = _patch_startup(monkeypatch, resources, pg_executor=pg_executor)
    monkeypatch.setattr(startup, "_run_post_migration_startup", AsyncMock())
    monkeypatch.setattr(startup, "_stop_background_services", stop_background)
    other = dataclasses.replace(
        resources, volume=VolumeLocation("other", "studio", "wheels", "/Volumes/other/studio/wheels")
    )

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    first = await captured["binder"].bind(resources)
    await first.activation.activate()
    assert startup.application_runtime.require_resources() == resources

    second = await captured["binder"].bind(other)

    assert stop_background.await_count == 1
    with pytest.raises(RuntimeError, match="resources are not ready"):
        startup.application_runtime.require_resources()
    await second.activation.activate()
    assert startup.application_runtime.require_resources() == other
    pg_executor.close.assert_not_called()

    await startup.stop_studio(lifecycle)
    await startup.stop_studio(lifecycle)

    assert stop_background.await_count == 2
    pg_executor.close.assert_called_once_with()
    with pytest.raises(RuntimeError, match="resources are not ready"):
        startup.application_runtime.require_resources()


@pytest.mark.asyncio
async def test_startup_logs_lakebase_connection_failure(
    resources: ActiveResources, monkeypatch, caplog: pytest.LogCaptureFixture
) -> None:
    from databricks_labs_dqx_app.backend import startup

    app = FastAPI()

    async def get_workspace() -> MagicMock:
        return MagicMock()

    def fail_connection(*_args, **_kwargs) -> None:
        raise RuntimeError("endpoint resolution failed")

    monkeypatch.setattr(startup, "_resolve_bootstrap", lambda: _bootstrap(resources))
    monkeypatch.setattr(startup, "get_sp_ws", get_workspace)
    monkeypatch.setattr(startup, "build_pg_executor_from_connection", fail_connection)
    startup.logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.ERROR, logger=startup.logger.name):
            lifecycle = await startup.start_studio(app)
    finally:
        startup.logger.removeHandler(caplog.handler)

    assert lifecycle is None
    assert setup_runtime.report().steps[0].code == "lakebase_connection_unavailable"
    errors = [record for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1
    assert errors[0].exc_info is not None


@pytest.mark.asyncio
async def test_stop_cancels_in_flight_reconciliation_and_closes_lakebase_once(
    resources: ActiveResources, monkeypatch
) -> None:
    from databricks_labs_dqx_app.backend import startup

    pg_executor = MagicMock()
    reconcile_started = asyncio.Event()
    reconcile_cancelled: list[bool] = []
    orchestrator = MagicMock()

    async def wait_forever() -> None:
        reconcile_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            reconcile_cancelled.append(True)
            raise

    orchestrator.reconcile = AsyncMock(side_effect=wait_forever)
    _patch_startup(monkeypatch, resources, pg_executor=pg_executor, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI())
    assert lifecycle is not None
    await reconcile_started.wait()

    await startup.stop_studio(lifecycle)
    await startup.stop_studio(lifecycle)

    assert reconcile_cancelled == [True]
    pg_executor.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_stop_cleans_bound_context_when_reconciliation_is_cancelled(
    resources: ActiveResources, monkeypatch
) -> None:
    from databricks_labs_dqx_app.backend import startup

    pg_executor = MagicMock()
    stop_background = AsyncMock()
    orchestrator = MagicMock()
    captured = _patch_startup(monkeypatch, resources, pg_executor=pg_executor, orchestrator=orchestrator)
    bound_and_activated = asyncio.Event()

    async def bind_activate_and_wait() -> None:
        bound = await captured["binder"].bind(resources)
        await bound.activation.activate()
        bound_and_activated.set()
        await asyncio.Event().wait()

    orchestrator.reconcile = AsyncMock(side_effect=bind_activate_and_wait)
    monkeypatch.setattr(startup, "_run_post_migration_startup", AsyncMock())
    monkeypatch.setattr(startup, "_stop_background_services", stop_background)

    lifecycle = await startup.start_studio(FastAPI())
    assert lifecycle is not None
    await bound_and_activated.wait()
    assert startup.application_runtime.require_resources() == resources

    await startup.stop_studio(lifecycle)

    stop_background.assert_awaited_once()
    pg_executor.close.assert_called_once_with()
    with pytest.raises(RuntimeError, match="resources are not ready"):
        startup.application_runtime.require_resources()


@pytest.mark.asyncio
async def test_start_studio_returns_while_reconciliation_is_still_in_progress(
    resources: ActiveResources, monkeypatch
) -> None:
    from databricks_labs_dqx_app.backend import startup

    release = asyncio.Event()
    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=release.wait)
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI())

    assert lifecycle is not None
    assert setup_runtime.report().state == SetupState.CHECKING
    release.set()
    await lifecycle.reconciled()
    orchestrator.reconcile.assert_awaited_once()
    await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_cancelled_reconciliation_is_not_published_as_a_failure(resources: ActiveResources, monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=asyncio.CancelledError)
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI())

    assert lifecycle is not None
    await lifecycle.reconciled()
    assert setup_runtime.report().state == SetupState.CHECKING
    await startup.stop_studio(lifecycle)


@pytest.fixture
def startup_log_capture(caplog: pytest.LogCaptureFixture) -> Iterator[pytest.LogCaptureFixture]:
    """Capture records from the startup logger, which does not propagate to the root logger."""
    from databricks_labs_dqx_app.backend import startup

    startup.logger.addHandler(caplog.handler)
    try:
        with caplog.at_level(logging.WARNING, logger=startup.logger.name):
            yield caplog
    finally:
        startup.logger.removeHandler(caplog.handler)


def _retry_policy(sleeps: list[float]) -> ReconcilePolicy:
    """Return the default retry policy with a fake sleep that records each wait instead of sleeping."""

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    return ReconcilePolicy(sleep=fake_sleep)


def _error_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.levelno == logging.ERROR]


@pytest.mark.asyncio
async def test_failing_reconciliation_is_retried_until_it_succeeds_without_publishing(
    resources: ActiveResources, monkeypatch, startup_log_capture: pytest.LogCaptureFixture
) -> None:
    from databricks_labs_dqx_app.backend import startup

    sleeps: list[float] = []
    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=[RuntimeError("first"), RuntimeError("second"), None])
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI(), reconcile_policy=_retry_policy(sleeps))
    assert lifecycle is not None
    await lifecycle.reconciled()

    assert orchestrator.reconcile.await_count == 3
    assert sleeps == [10.0, 30.0]
    assert len(_error_records(startup_log_capture)) == 2
    report = setup_runtime.report()
    assert report.state == SetupState.CHECKING
    assert report.steps == ()
    await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_reconciliation_that_fails_every_attempt_publishes_one_retryable_step(
    resources: ActiveResources, monkeypatch, startup_log_capture: pytest.LogCaptureFixture
) -> None:
    from databricks_labs_dqx_app.backend import startup

    sleeps: list[float] = []
    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=RuntimeError("grant statement failed"))
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI(), reconcile_policy=_retry_policy(sleeps))
    assert lifecycle is not None
    await lifecycle.reconciled()

    assert orchestrator.reconcile.await_count == 3
    assert sleeps == [10.0, 30.0]
    errors = _error_records(startup_log_capture)
    assert len(errors) == 3
    assert all(record.exc_info is not None for record in errors)
    report = setup_runtime.report()
    assert report.state == SetupState.SETUP_REQUIRED
    assert report.current_step == SetupStepId.ACTIVATION
    assert [step.code for step in report.steps] == ["setup_reconcile_failed"]
    assert report.steps[0].actions == (SetupActionId.VERIFY_AGAIN,)
    await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_stop_during_a_retry_wait_cancels_without_publishing(resources: ActiveResources, monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    waiting = asyncio.Event()

    async def blocking_sleep(_delay: float) -> None:
        waiting.set()
        await asyncio.Event().wait()

    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=RuntimeError("transient"))
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI(), reconcile_policy=ReconcilePolicy(sleep=blocking_sleep))
    assert lifecycle is not None
    await waiting.wait()

    await startup.stop_studio(lifecycle)

    orchestrator.reconcile.assert_awaited_once()
    report = setup_runtime.report()
    assert report.state == SetupState.CHECKING
    assert report.steps == ()


@pytest.mark.asyncio
async def test_stop_reports_a_reconciliation_failure_once(resources: ActiveResources, monkeypatch) -> None:
    from databricks_labs_dqx_app.backend import startup

    class FatalReconcileError(BaseException):
        """Stands in for a failure that escapes the Exception-based retry loop."""

    pg_executor = MagicMock()
    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=FatalReconcileError("fatal"))
    _patch_startup(monkeypatch, resources, pg_executor=pg_executor, orchestrator=orchestrator)

    lifecycle = await startup.start_studio(FastAPI())
    assert lifecycle is not None
    await lifecycle.reconciled()

    with pytest.raises(RuntimeError, match="shutdown cleanup failed"):
        await startup.stop_studio(lifecycle)
    await startup.stop_studio(lifecycle)

    pg_executor.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_slow_reconciliation_attempt_logs_one_warning_and_is_not_cancelled(
    resources: ActiveResources, monkeypatch, startup_log_capture: pytest.LogCaptureFixture
) -> None:
    from databricks_labs_dqx_app.backend import startup

    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_reconcile() -> None:
        started.set()
        await release.wait()

    orchestrator = MagicMock()
    orchestrator.reconcile = AsyncMock(side_effect=slow_reconcile)
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)
    policy = ReconcilePolicy(sleep=asyncio.sleep, hung_warning_seconds=0)

    lifecycle = await startup.start_studio(FastAPI(), reconcile_policy=policy)
    assert lifecycle is not None
    await started.wait()
    # The watchdog's zero-second wait fires on the next loop iteration; yield until its warning appears.
    for _ in range(100):
        if any(record.levelno == logging.WARNING for record in startup_log_capture.records):
            break
        await asyncio.sleep(0)
    release.set()
    await lifecycle.reconciled()

    warnings = [record for record in startup_log_capture.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "still running" in warnings[0].getMessage()
    orchestrator.reconcile.assert_awaited_once()
    assert _error_records(startup_log_capture) == []
    assert setup_runtime.report().steps == ()
    await startup.stop_studio(lifecycle)


@pytest.mark.asyncio
async def test_fastapi_lifespan_yields_before_startup_reconciliation_completes(
    resources: ActiveResources, monkeypatch
) -> None:
    from databricks_labs_dqx_app.backend import app as app_module

    release = asyncio.Event()
    finished: list[bool] = []
    orchestrator = MagicMock()

    async def reconcile() -> None:
        await release.wait()
        finished.append(True)

    orchestrator.reconcile = AsyncMock(side_effect=reconcile)
    _patch_startup(monkeypatch, resources, orchestrator=orchestrator)

    async with app_module.lifespan(FastAPI()):
        assert finished == []
        assert setup_runtime.report().state == SetupState.CHECKING

    assert finished == []


@pytest.mark.asyncio
async def test_binder_builds_collaborators_for_bound_resources(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    from databricks_labs_dqx_app.backend import startup

    checker_kwargs: dict[str, object] = {}
    sql_kwargs: dict[str, object] = {}

    def capture_checkers(**kwargs: object) -> MagicMock:
        checker_kwargs.update(kwargs)
        return MagicMock()

    def capture_sql(**kwargs: object) -> MagicMock:
        sql_kwargs.update(kwargs)
        return MagicMock()

    workspace = MagicMock()
    workspace.current_user.me.return_value = SimpleNamespace(user_name="app-sp-name", id=None)
    captured = _patch_startup(monkeypatch, resources, workspace=workspace)
    monkeypatch.setattr(startup, "ResourceCheckers", capture_checkers)
    monkeypatch.setattr(startup, "SqlExecutor", capture_sql)

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        assert captured["bootstrap"] == _bootstrap(resources)
        bound = await captured["binder"].bind(resources)
    finally:
        await startup.stop_studio(lifecycle)

    assert bound.resources == resources
    assert sql_kwargs == {
        "ws": workspace,
        "warehouse_id": resources.warehouse_id,
        "catalog": resources.volume.catalog,
        "schema": resources.volume.schema,
    }
    assert checker_kwargs["resources"] == resources
    assert checker_kwargs["app_sp_id"] == "app-sp-name"
    assert isinstance(checker_kwargs["verification_memo"], VerificationMemo)
    assert isinstance(bound.access, AudienceAccess)
    assert bound.access.check_app_sharing().id is SetupStepId.APP_SHARING


@pytest.mark.asyncio
async def test_configuration_resolver_reads_and_locks_saved_choices(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch
) -> None:
    from databricks_labs_dqx_app.backend import startup
    from databricks_labs_dqx_app.backend.setup.configuration import ConfigurationSource

    saved = {"setup_catalog": "main", "setup_prefix": "studio", "setup_audience_group": "data-team"}
    app_settings = MagicMock()
    app_settings.get_setting.side_effect = saved.get
    captured = _patch_startup(monkeypatch, resources)
    monkeypatch.setattr(startup, "AppSettingsService", lambda **_kwargs: app_settings)
    monkeypatch.delenv("DQX_CATALOG", raising=False)
    monkeypatch.setattr(startup, "conf", AppConfig.model_validate({}))

    lifecycle = await startup.start_studio(FastAPI())
    await lifecycle.reconciled()
    assert lifecycle is not None
    try:
        resolved = captured["configuration"].resolve()
        captured["configuration"].lock(user_email="admin@example.com")
    finally:
        await startup.stop_studio(lifecycle)

    assert resolved.source is ConfigurationSource.SAVED
    assert resolved.storage is not None
    assert resolved.storage.catalog == "main"
    assert resolved.audience is not None
    assert resolved.audience.groups == ("data-team",)
    app_settings.save_setting.assert_called_once_with("setup_storage_locked", "true", user_email="admin@example.com")


_DEPLOYMENT_ENVIRONMENT = ("DQX_PREFIX", "DQX_SCHEMA", "DQX_TMP_SCHEMA", "DQX_GENIE_SCHEMA", "DQX_DEMO_SCHEMA")


@dataclass
class _DeploymentStartup:
    """Real orchestrator, resolver and binder with stubbed workspace-facing collaborators."""

    app: FastAPI
    config: AppConfig
    pg_executor: MagicMock
    stop_background: AsyncMock
    migration_failures: list[Exception]


def _deployment_startup(monkeypatch: pytest.MonkeyPatch, catalog: str) -> _DeploymentStartup:
    from databricks_labs_dqx_app.backend import startup

    for name in _DEPLOYMENT_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    workspace = MagicMock()
    workspace.current_user.me.return_value = SimpleNamespace(user_name="app-sp", id=None)
    pg_executor = MagicMock()
    app_settings = MagicMock()
    app_settings.get_setting.return_value = None
    lakebase = LakebaseConnection(
        "projects/p/branches/b/endpoints/e", None, 5432, "databricks_postgres", None, None, "studio"
    )
    checkers = MagicMock()
    checkers.check_unity_catalog.return_value = SetupStep(
        id=SetupStepId.UNITY_CATALOG, state=StepState.ACTION_REQUIRED, code="catalog_access_missing"
    )
    stop_background = AsyncMock()
    migration_failures: list[Exception] = []

    def build_migrations(*_args: object) -> MagicMock:
        if migration_failures:
            raise migration_failures.pop()
        return MagicMock()

    async def get_workspace() -> MagicMock:
        return workspace

    config = AppConfig.model_validate({"catalog": catalog, "user_groups": ["data-team"]})
    monkeypatch.setattr(startup, "_resolve_bootstrap", lambda: BootstrapResources(lakebase, "warehouse-id", None))
    monkeypatch.setattr(startup, "conf", config)
    monkeypatch.setattr(startup, "get_sp_ws", get_workspace)
    monkeypatch.setattr(startup, "build_pg_executor_from_connection", lambda *_args, **_kwargs: pg_executor)
    monkeypatch.setattr(startup, "AppSettingsService", lambda **_kwargs: app_settings)
    monkeypatch.setattr(startup, "PgMigrationRunner", lambda *_args: MagicMock())
    monkeypatch.setattr(startup, "TaskRunnerJobManager", lambda *_args, **_kwargs: MagicMock())
    monkeypatch.setattr(startup, "SqlExecutor", lambda **_kwargs: MagicMock())
    monkeypatch.setattr(startup, "ResourceCheckers", lambda **_kwargs: checkers)
    monkeypatch.setattr(startup, "MigrationRunner", build_migrations)
    monkeypatch.setattr(startup, "_run_post_migration_startup", AsyncMock())
    monkeypatch.setattr(startup, "_stop_background_services", stop_background)
    return _DeploymentStartup(FastAPI(), config, pg_executor, stop_background, migration_failures)


@pytest.mark.asyncio
async def test_deployment_storage_binds_lazily_through_the_real_resolver_and_binder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from databricks_labs_dqx_app.backend import startup

    harness = _deployment_startup(monkeypatch, "main")

    lifecycle = await startup.start_studio(harness.app)
    await lifecycle.reconciled()

    report = setup_runtime.report()
    bound = harness.app.state.setup_orchestrator.bound
    assert lifecycle is not None
    assert report.step(SetupStepId.CONFIGURATION).state is StepState.PASSED
    assert report.current_step == SetupStepId.UNITY_CATALOG
    assert bound is not None
    assert bound.resources.volume.path == "/Volumes/main/dqx_studio/wheels"
    assert bound.resources.tmp_schema == "dqx_studio_tmp"
    assert bound.resources.audience.groups == ("data-team",)
    await startup.stop_studio(lifecycle)
    harness.pg_executor.close.assert_called_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["deactivation", "collaborators"])
async def test_failed_rebind_leaves_no_stale_binding_and_recovers(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    from databricks_labs_dqx_app.backend import startup

    harness = _deployment_startup(monkeypatch, "main")
    lifecycle = await startup.start_studio(harness.app)
    await lifecycle.reconciled()
    assert lifecycle is not None
    orchestrator = harness.app.state.setup_orchestrator
    await orchestrator.bound.activation.activate()
    assert startup.application_runtime.require_resources().volume.catalog == "main"

    if failure == "deactivation":
        harness.stop_background.side_effect = [RuntimeError("scheduler stop failed"), None, None]
    else:
        harness.migration_failures.append(RuntimeError("collaborator construction failed"))
    monkeypatch.setattr(harness.config, "catalog", "other")

    report = await orchestrator.reconcile()

    assert report.step(SetupStepId.CONFIGURATION).code == "configuration_binding_failed"
    assert orchestrator.bound is None
    with pytest.raises(RuntimeError, match="resources are not ready"):
        startup.application_runtime.require_resources()

    await orchestrator.reconcile()
    bound = orchestrator.bound
    assert bound is not None
    assert bound.resources.volume.path == "/Volumes/other/dqx_studio/wheels"
    await bound.activation.activate()
    assert startup.application_runtime.require_resources().volume.catalog == "other"
    stops_before_shutdown = harness.stop_background.await_count

    await startup.stop_studio(lifecycle)

    assert harness.stop_background.await_count == stops_before_shutdown + 1
    with pytest.raises(RuntimeError, match="resources are not ready"):
        startup.application_runtime.require_resources()
    harness.pg_executor.close.assert_called_once_with()


@pytest.mark.asyncio
async def test_stop_keeps_lakebase_open_until_an_in_flight_migration_worker_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling the reconcile must not close Lakebase under a migration still running on a worker thread."""
    from databricks_labs_dqx_app.backend import startup

    harness = _deployment_startup(monkeypatch, "main")
    migration_started = threading.Event()
    release_migration = threading.Event()
    lakebase_closed = threading.Event()
    events: list[str] = []

    def run_migrations() -> None:
        migration_started.set()
        release_migration.wait(timeout=5)
        events.append("migration finished")

    def close_lakebase() -> None:
        events.append("lakebase closed")
        lakebase_closed.set()

    migrations = MagicMock()
    migrations.run_all.side_effect = run_migrations
    monkeypatch.setattr(startup, "PgMigrationRunner", lambda *_args: migrations)
    harness.pg_executor.close.side_effect = close_lakebase

    lifecycle = await startup.start_studio(harness.app)
    assert lifecycle is not None
    assert await asyncio.to_thread(migration_started.wait, 5)

    stopping = asyncio.create_task(startup.stop_studio(lifecycle))
    closed_early = await asyncio.to_thread(lakebase_closed.wait, 0.2)
    release_migration.set()
    await stopping

    assert not closed_early
    assert events == ["migration finished", "lakebase closed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("pending_view", ["score", "entitlement"])
async def test_requests_are_served_while_activation_view_ddl_is_pending(
    resources: ActiveResources, monkeypatch: pytest.MonkeyPatch, pending_view: str
) -> None:
    """Slow activation DDL must run off the event loop, so other coroutines (requests) keep running."""
    from databricks_labs_dqx_app.backend import startup

    ddl_started = threading.Event()
    release_ddl = threading.Event()
    released_by_event_loop: list[bool] = []

    def pending_ddl() -> None:
        ddl_started.set()
        released_by_event_loop.append(release_ddl.wait(timeout=5))

    view_service = MagicMock()
    view_service.ensure_views.side_effect = pending_ddl
    view_service.ensure_objects.side_effect = pending_ddl
    captured = _patch_startup(monkeypatch, resources)
    monkeypatch.setattr(startup, "_ensure_metadata_dims", AsyncMock())
    if pending_view == "score":
        monkeypatch.setattr(startup, "ScoreViewService", lambda **_kwargs: view_service)
        monkeypatch.setattr(startup, "ensure_entitlement_objects", lambda *_args: None)
    else:
        monkeypatch.setattr(startup, "EntitlementService", lambda **_kwargs: view_service)
        monkeypatch.setattr(startup, "_ensure_score_views", lambda *_args: None)
    monkeypatch.setattr(startup, "_ensure_genie_space", lambda *_args: None)
    monkeypatch.setattr(startup, "mark_tmp_schema_ready", lambda: None)
    monkeypatch.setattr(startup, "_stop_background_services", AsyncMock())

    lifecycle = await startup.start_studio(FastAPI())
    assert lifecycle is not None
    await lifecycle.reconciled()
    try:
        bound = await captured["binder"].bind(resources)
        activation = asyncio.create_task(bound.activation.activate())
        assert await asyncio.to_thread(ddl_started.wait, 5)
        # Only reachable while the DDL is pending if the DDL is not blocking the event loop.
        release_ddl.set()
        await activation
    finally:
        await startup.stop_studio(lifecycle)

    assert released_by_event_loop == [True]


class FakeVolumeFiles:
    """In-memory volume used to exercise wheel publishing."""

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)
        self.uploads: list[str] = []

    def download(self, path: str) -> SimpleNamespace:
        if path not in self.files:
            raise NotFound(path)
        return SimpleNamespace(contents=io.BytesIO(self.files[path]))

    def get_metadata(self, path: str) -> SimpleNamespace:
        if path not in self.files:
            raise NotFound(path)
        return SimpleNamespace()

    def upload(self, path: str, contents: BinaryIO, *, overwrite: bool = False) -> None:
        self.uploads.append(path)
        self.files[path] = contents.read()


def _published_volume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[FakeVolumeFiles, str]:
    tasks = tmp_path / "tasks"
    tasks.mkdir()
    (tasks / "databricks_labs_dqx_task_runner-1.0-py3-none-any.whl").write_bytes(b"wheel")
    monkeypatch.chdir(tmp_path)
    files = FakeVolumeFiles({})
    asyncio.run(publish_wheels_to_volume(SimpleNamespace(files=files), "/Volumes/main/studio/wheels"))
    files.uploads.clear()
    return files, "/Volumes/main/studio/wheels/databricks_labs_dqx_task_runner-1.0-py3-none-any.whl"


def test_publish_wheels_skips_upload_when_hash_matches_and_wheels_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files, wheel_path = _published_volume(tmp_path, monkeypatch)

    paths = asyncio.run(publish_wheels_to_volume(SimpleNamespace(files=files), "/Volumes/main/studio/wheels"))

    assert paths == [wheel_path]
    assert not files.uploads


def test_publish_wheels_reuploads_missing_wheel_despite_matching_hash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files, wheel_path = _published_volume(tmp_path, monkeypatch)
    del files.files[wheel_path]

    paths = asyncio.run(publish_wheels_to_volume(SimpleNamespace(files=files), "/Volumes/main/studio/wheels"))

    assert paths == [wheel_path]
    assert files.files[wheel_path] == b"wheel"
    assert wheel_path in files.uploads
