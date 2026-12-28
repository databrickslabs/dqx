"""Post-migration activation and shutdown boundary for DQX Studio."""

import asyncio
import hashlib
import io
import inspect
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from fastapi import FastAPI

from databricks_labs_dqx_app.backend._scheduler_registry import get_scheduler, set_scheduler
from databricks_labs_dqx_app.backend.config import AppConfig, conf
from databricks_labs_dqx_app.backend.dependencies import (
    _build_column_reader,
    get_app_settings_service,
    get_binding_run_service,
    get_data_product_service,
    get_job_service,
    get_materializer,
    get_monitored_table_service,
    get_monitored_table_version_service,
    get_permissions_service,
    get_registry_service,
    get_rules_catalog_service,
    get_run_set_service,
    get_sp_ws,
    get_scheduler_view_service,
    set_oltp_executor,
)
from databricks_labs_dqx_app.backend.logger import logger
from databricks_labs_dqx_app.backend.migrations import MigrationRunner
from databricks_labs_dqx_app.backend.migrations.postgres import PgMigrationRunner
from databricks_labs_dqx_app.backend.pg_executor import PgExecutor, build_pg_executor_from_connection
from databricks_labs_dqx_app.backend.runtime import Runtime
from databricks_labs_dqx_app.backend.runtime import rt as application_runtime
from databricks_labs_dqx_app.backend.demo.status import DemoStatusStore
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.reset_status import ResetStatusStore
from databricks_labs_dqx_app.backend.services.ai_bootstrap import AiBootstrap
from databricks_labs_dqx_app.backend.services.apply_rules_service import ApplyRulesService
from databricks_labs_dqx_app.backend.services.binding_run_service import BindingRunService
from databricks_labs_dqx_app.backend.services.compute_service import ComputeService
from databricks_labs_dqx_app.backend.services.data_product_service import DataProductService
from databricks_labs_dqx_app.backend.services.entitlement_service import EntitlementService
from databricks_labs_dqx_app.backend.services.metadata_dim_refresh import refresh_metadata_dims
from databricks_labs_dqx_app.backend.services.metadata_dim_service import (
    DIM_MONITORED_TABLES_TABLE_NAME,
    DIM_RULES_TABLE_NAME,
    MetadataDimService,
)
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.services.rules_catalog_service import RulesCatalogService
from databricks_labs_dqx_app.backend.services.resource_tagging_service import (
    ResourceTaggingService,
    startup_tag_targets,
)
from databricks_labs_dqx_app.backend.services.rule_embeddings import RuleEmbeddingsService
from databricks_labs_dqx_app.backend.services.scheduler_service import SchedulerService
from databricks_labs_dqx_app.backend.services.scheduler_wake import SCHEDULER_WAKE_MARKER_PATH, SchedulerWakeMarker
from databricks_labs_dqx_app.backend.services.score_cache_service import ScoreCacheService
from databricks_labs_dqx_app.backend.services.score_view_service import ScoreViewService
from databricks_labs_dqx_app.backend.services.tag_reconcile_service import TagReconcileService
from databricks_labs_dqx_app.backend.services.view_service import mark_tmp_schema_ready
from databricks_labs_dqx_app.backend.setup.access import AudienceAccess
from databricks_labs_dqx_app.backend.setup.ai_access import AiAccess
from databricks_labs_dqx_app.backend.setup.bootstrap import BootstrapCheckers
from databricks_labs_dqx_app.backend.setup.checks import ResourceCheckers
from databricks_labs_dqx_app.backend.setup.verification_memo import VerificationMemo
from databricks_labs_dqx_app.backend.setup.configuration import (
    ResolvedConfiguration,
    SetupConfigurationStore,
    resolve_configuration,
)
from databricks_labs_dqx_app.backend.setup.errors import LakebaseDatabaseMismatchError, RequiredViewSetupError
from databricks_labs_dqx_app.backend.setup.job_manager import TaskRunnerJobManager
from databricks_labs_dqx_app.backend.setup.models import (
    SetupActionId,
    SetupReport,
    SetupState,
    SetupStep,
    SetupStepId,
    StepState,
)
from databricks_labs_dqx_app.backend.setup.orchestrator import BoundSetup, SetupOrchestrator, StudioActivation
from databricks_labs_dqx_app.backend.setup.overrides import SetupOverrides
from databricks_labs_dqx_app.backend.setup.resources import ActiveResources, BootstrapResources
from databricks_labs_dqx_app.backend.setup.resources import resolve_lakebase_connection
from databricks_labs_dqx_app.backend.setup.runtime import setup_runtime
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol, SqlExecutor
from databricks_labs_dqx_app.backend.worker_threads import run_in_worker

StartupHook = Callable[[], Awaitable[None] | None]


@dataclass
class StartupContext:
    """Resources and injected side effects owned by one FastAPI lifespan."""

    resources: ActiveResources
    runtime: Runtime
    oltp_executor: OltpExecutorProtocol
    register_oltp: Callable[[OltpExecutorProtocol | None], None]
    activation_hooks: tuple[StartupHook, ...] = ()
    background_hooks: tuple[StartupHook, ...] = ()
    shutdown_hooks: tuple[StartupHook, ...] = ()
    opened: bool = False
    active: bool = False
    background_started: bool = False
    completed_background_hooks: set[int] = field(default_factory=set)
    completed_shutdown_hooks: set[int] = field(default_factory=set)


async def activate_studio(context: StartupContext) -> None:
    """Publish ready resources and run foreground post-migration hooks once."""
    if context.active:
        return
    context.register_oltp(context.oltp_executor)
    context.runtime.activate(context.resources)
    context.opened = True
    for hook in context.activation_hooks:
        await _invoke(hook)
    context.active = True


async def start_studio_background(context: StartupContext) -> None:
    """Start background services only after setup readiness is published."""
    if context.background_started:
        return
    if not context.active:
        raise RuntimeError("DQX Studio foreground activation is incomplete")
    for index, hook in enumerate(context.background_hooks):
        if index in context.completed_background_hooks:
            continue
        await _invoke(hook)
        context.completed_background_hooks.add(index)
    context.background_started = True


async def deactivate_studio(context: StartupContext) -> None:
    """Stop background services and clear shared executors once."""
    if not context.opened:
        return
    failures: list[BaseException] = []
    for index, hook in enumerate(context.shutdown_hooks):
        if index in context.completed_shutdown_hooks:
            continue
        try:
            await _invoke(hook)
        except BaseException as error:
            failures.append(error)
        finally:
            context.completed_shutdown_hooks.add(index)
    try:
        context.register_oltp(None)
    except BaseException as error:
        failures.append(error)
    try:
        context.runtime.deactivate()
    except BaseException as error:
        failures.append(error)
    finally:
        context.background_started = False
        context.active = False
        context.opened = False
    _raise_cleanup_failures(failures)


def _raise_cleanup_failures(failures: list[BaseException]) -> None:
    if not failures:
        return
    if any(isinstance(error, asyncio.CancelledError) for error in failures):
        raise asyncio.CancelledError from None
    if len(failures) == 1:
        raise RuntimeError("DQX Studio shutdown cleanup failed") from None
    sanitized_failures = [RuntimeError("A DQX Studio shutdown cleanup action failed") for _ in failures]
    raise BaseExceptionGroup("DQX Studio shutdown cleanup failed", sanitized_failures) from None


async def _invoke(hook: StartupHook) -> None:
    result = hook()
    if inspect.isawaitable(result):
        await result


@dataclass
class _Activation(StudioActivation):
    context: StartupContext

    async def activate(self) -> None:
        await activate_studio(self.context)

    async def start_background(self) -> None:
        await start_studio_background(self.context)


@dataclass(frozen=True)
class _ConfigurationResolver:
    """Resolve Studio storage and audience from deployment config or saved setup choices."""

    config: AppConfig
    store: SetupConfigurationStore

    def resolve(self) -> ResolvedConfiguration:
        return resolve_configuration(self.config, self.store)

    def lock(self, *, user_email: str | None) -> None:
        self.store.lock(user_email=user_email)


@dataclass
class _Binder:
    """Build storage-dependent collaborators and the activation context for resolved resources."""

    app: FastAPI
    sp_ws: WorkspaceClient
    pg_executor: PgExecutor
    compute: ComputeService
    identity: BootstrapCheckers
    settings: AppSettingsService
    resource_tagger: ResourceTaggingService
    context: StartupContext | None = None

    async def bind(self, resources: ActiveResources) -> BoundSetup:
        await self.release()
        sp_sql = SqlExecutor(
            ws=self.sp_ws,
            warehouse_id=resources.warehouse_id,
            catalog=resources.volume.catalog,
            schema=resources.volume.schema,
        )
        app, sp_ws, pg_executor, resource_tagger = self.app, self.sp_ws, self.pg_executor, self.resource_tagger
        context = StartupContext(
            resources=resources,
            runtime=application_runtime,
            oltp_executor=pg_executor,
            register_oltp=set_oltp_executor,
            activation_hooks=(
                lambda: _run_post_migration_startup(app, sp_ws, sp_sql, pg_executor, resources, resource_tagger),
            ),
            background_hooks=(
                lambda: _start_scheduler(sp_ws, sp_sql, pg_executor, resources),
                lambda: _maybe_start_ai_bootstrap(app, sp_ws, sp_sql, pg_executor),
            ),
            shutdown_hooks=(lambda: _stop_background_services(app),),
        )

        async def publish_wheels() -> list[str]:
            return await publish_wheels_to_volume(sp_ws, resources.volume.path)

        bound = BoundSetup(
            resources=resources,
            checkers=ResourceCheckers(
                resources=resources,
                workspace=sp_ws,
                sql=sp_sql,
                compute=self.compute,
                app_sp_id=self.identity.app_sp_id(),
                verification_memo=VerificationMemo(self.settings),
                configured_warehouse_id=self.settings.get_sql_warehouse_id,
            ),
            access=AudienceAccess(
                resources=resources,
                workspace=sp_ws,
                sql=sp_sql,
                settings=self.settings,
                app_name=conf.app_slug_name,
            ),
            delta_migrations=MigrationRunner(sp_sql),
            publish_wheels=publish_wheels,
            activation=_Activation(context),
            ai=AiAccess(
                resources=resources,
                workspace=sp_ws,
                settings=self.settings,
                app_sp_id=self.identity.app_sp_id(),
            ),
        )
        # Track the context only once every collaborator exists, so a failed bind leaves nothing behind.
        self.context = context
        return bound

    async def release(self) -> None:
        """Deactivate the context bound to the previously resolved resources, if any."""
        context, self.context = self.context, None
        if context is not None:
            await deactivate_studio(context)


@dataclass
class StudioLifecycle:
    """Resources opened by *start_studio* that *stop_studio* must release.

    Args:
        pg_executor: Lakebase executor shared by every bound Studio context.
        binder: Binder owning the currently bound Studio context, once constructed.
        closed: Whether the Lakebase executor has already been closed.
        reconcile_task: Background startup reconcile, once it has been started.
    """

    pg_executor: PgExecutor
    binder: _Binder | None = None
    closed: bool = False
    reconcile_task: asyncio.Task[None] | None = None

    async def reconciled(self) -> None:
        """Wait until the startup reconcile has finished.

        An unexpected reconcile failure is published as a setup report rather than raised,
        so this returns normally for it. Returns immediately when no reconcile was started.
        """
        if self.reconcile_task is not None:
            await asyncio.wait([self.reconcile_task])

    async def stop(self) -> None:
        """Cancel the startup reconcile, deactivate the bound Studio context and close Lakebase exactly once.

        The reconcile runs its blocking work through *run_in_worker*, so the cancelled task only
        finishes once any in-flight worker thread has returned; Lakebase is never closed under it.
        """
        failures: list[BaseException] = []
        task = self.reconcile_task
        if task is not None:
            task.cancel()
            await asyncio.wait([task])
            self.reconcile_task = None
            reconcile_error = None if task.cancelled() else task.exception()
            if reconcile_error is not None:
                failures.append(reconcile_error)
        if self.binder is not None:
            try:
                await self.binder.release()
            except BaseException as error:
                failures.append(error)
        if not self.closed:
            self.closed = True
            try:
                await run_in_worker(self.pg_executor.close)
            except BaseException as error:
                failures.append(error)
        _raise_cleanup_failures(failures)


RECONCILE_MAX_ATTEMPTS = 3
RECONCILE_RETRY_DELAYS_SECONDS = (10.0, 30.0)
RECONCILE_HUNG_WARNING_SECONDS = 300.0


@dataclass(frozen=True)
class ReconcilePolicy:
    """Retry and watchdog settings for the background startup reconcile.

    Args:
        max_attempts: Total reconcile attempts before the failure is published.
        retry_delays_seconds: Wait before each retry; entry *n* follows failed attempt *n*.
        hung_warning_seconds: Log one warning when an attempt is still running after this long.
            The attempt is never cancelled for being slow.
        sleep: Coroutine function used for retry waits; injectable so tests need no real delay.
    """

    max_attempts: int = RECONCILE_MAX_ATTEMPTS
    retry_delays_seconds: tuple[float, ...] = RECONCILE_RETRY_DELAYS_SECONDS
    hung_warning_seconds: float = RECONCILE_HUNG_WARNING_SECONDS
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


DEFAULT_RECONCILE_POLICY = ReconcilePolicy()


async def start_studio(
    app: FastAPI, *, reconcile_policy: ReconcilePolicy = DEFAULT_RECONCILE_POLICY
) -> StudioLifecycle | None:
    """Open Lakebase, construct setup collaborators, and start readiness reconciliation in the background.

    Only the quick foreground work runs here, so lifespan yields and the server starts accepting
    requests while the setup gate reports *checking*. The full reconcile (grants, tags, migrations,
    scheduler start) runs as a task owned by the returned lifecycle. Its unexpected failures are
    published as a setup report, not raised.

    Studio storage is not required at startup: it is resolved from deployment configuration
    or saved setup choices and bound lazily by the setup orchestrator.

    Args:
        app: FastAPI application receiving the setup orchestrator on its state.

    Returns:
        The lifecycle to pass to *stop_studio*, or *None* when the Lakebase or warehouse
        bindings are unavailable. Foreground failures are cleaned up before this raises.
    """
    setup_runtime.publish(SetupReport(state=SetupState.CHECKING, steps=()))
    bootstrap = _resolve_bootstrap()
    if bootstrap is None:
        return None

    pg_executor: PgExecutor | None = None
    try:
        sp_ws = await get_sp_ws()
        pg_executor = await run_in_worker(
            build_pg_executor_from_connection,
            sp_ws,
            bootstrap.lakebase,
            token_refresh_minutes=conf.lakebase_token_refresh_minutes,
            token_refresh_retry_seconds=conf.lakebase_token_refresh_retry_seconds,
            token_refresh_retry_jitter=conf.lakebase_token_refresh_retry_jitter,
            token_refresh_max_failures=conf.lakebase_token_refresh_max_failures,
            pool_min_size=conf.lakebase_pool_min_size,
            pool_max_size=conf.lakebase_pool_max_size,
        )
    except Exception:
        logger.exception("Lakebase connection initialization failed")
        if pg_executor is not None:
            await run_in_worker(pg_executor.close)
        _publish_unavailable(
            SetupStepId.LAKEBASE,
            "lakebase_connection_unavailable",
            "Studio couldn't connect to its Lakebase database. Restart the app to try again.",
        )
        return None

    lifecycle = StudioLifecycle(pg_executor=pg_executor)
    try:
        app_settings = AppSettingsService(sql=pg_executor)
        compute = ComputeService(sp_ws=sp_ws, app_settings=app_settings)
        bootstrap_checks = BootstrapCheckers(
            workspace=sp_ws,
            pg=pg_executor,
            lakebase_schema=bootstrap.lakebase.schema,
        )
        binder = _Binder(
            app=app,
            sp_ws=sp_ws,
            pg_executor=pg_executor,
            compute=compute,
            identity=bootstrap_checks,
            settings=app_settings,
            resource_tagger=ResourceTaggingService(sp_ws),
        )
        lifecycle.binder = binder
        configuration_store = SetupConfigurationStore(app_settings)
        app_sp_id = compute.sp_application_id()
        orchestrator = SetupOrchestrator(
            runtime=setup_runtime,
            bootstrap=bootstrap,
            bootstrap_checks=bootstrap_checks,
            pg_migrations=PgMigrationRunner(pg_executor),
            configuration=_ConfigurationResolver(conf, configuration_store),
            binder=binder,
            jobs=TaskRunnerJobManager(sp_ws),
            app_settings=app_settings,
            app_sp_id=app_sp_id,
            overrides=SetupOverrides(app_settings),
        )
        app.state.setup_orchestrator = orchestrator
        app.state.setup_configuration_store = configuration_store
        lifecycle.reconcile_task = asyncio.create_task(
            _reconcile_in_background(orchestrator, reconcile_policy), name="dqx-studio-startup-reconcile"
        )
        return lifecycle
    except BaseException as startup_error:
        cleanup_error: BaseException | None = None
        try:
            await lifecycle.stop()
        except BaseException as error:
            cleanup_error = error
        if isinstance(startup_error, asyncio.CancelledError):
            raise asyncio.CancelledError from None
        if cleanup_error is not None and isinstance(startup_error, Exception):
            raise RuntimeError("DQX Studio startup and cleanup failed") from None
        raise


async def stop_studio(lifecycle: StudioLifecycle | None) -> None:
    """Clean up every resource opened by *start_studio*.

    Args:
        lifecycle: Lifecycle returned by *start_studio*, or *None* when startup opened nothing.
    """
    if lifecycle is not None:
        await lifecycle.stop()


def _resolve_bootstrap() -> BootstrapResources | None:
    try:
        lakebase = resolve_lakebase_connection(conf, os.environ)
    except LakebaseDatabaseMismatchError as exc:
        _publish_unavailable(SetupStepId.LAKEBASE, "lakebase_database_mismatch", str(exc))
        return None
    except Exception:
        lakebase = None
    if lakebase is None:
        _publish_unavailable(
            SetupStepId.LAKEBASE,
            "lakebase_binding_missing",
            "The app has no Lakebase database attached. Add a Lakebase resource to the app, then restart it.",
        )
        return None

    warehouse_id = (
        os.environ.get("DATABRICKS_WAREHOUSE_ID") or os.environ.get("DATABRICKS_SQL_WAREHOUSE_ID") or ""
    ).strip()
    if not warehouse_id:
        _publish_unavailable(
            SetupStepId.WAREHOUSE,
            "warehouse_binding_missing",
            "The app has no SQL warehouse attached. Add a SQL warehouse resource to the app, then restart it.",
        )
        return None

    return BootstrapResources(lakebase=lakebase, warehouse_id=warehouse_id, job_id=conf.job_id.strip() or None)


async def _reconcile_in_background(orchestrator: SetupOrchestrator, policy: ReconcilePolicy) -> None:
    """Run the startup reconcile with bounded retries, reporting a final unexpected failure as a setup step.

    Each unexpected failure is logged and retried after the policy's delay, so a transient error
    recovers without an administrator. Only the last failure is published. Cancellation (shutdown)
    propagates unchanged, is never retried and is not reported as a failure.
    """
    for attempt in range(1, policy.max_attempts + 1):
        try:
            await _run_reconcile_attempt(orchestrator, policy, attempt)
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(f"DQX Studio startup reconcile attempt {attempt} of {policy.max_attempts} failed")
            if attempt < policy.max_attempts:
                await policy.sleep(policy.retry_delays_seconds[attempt - 1])
    # Publishing is safe outside activation_lock: reconcile() releases the lock while raising, and there is
    # no await between that release and this publish, so no other reconcile can interleave.
    _publish_unavailable(
        SetupStepId.ACTIVATION,
        "setup_reconcile_failed",
        "Studio couldn't finish its startup checks. Choose Verify again to retry.",
    )


async def _run_reconcile_attempt(orchestrator: SetupOrchestrator, policy: ReconcilePolicy, attempt: int) -> None:
    """Run one reconcile attempt, logging a single warning if it is still running after the watchdog threshold.

    The attempt runs in its own task so the watchdog can wait with a timeout without cancelling it. The
    attempt task is cancelled if this coroutine is cancelled or exits early, so none is left running.
    """
    attempt_task = asyncio.create_task(orchestrator.reconcile(), name=f"dqx-studio-reconcile-attempt-{attempt}")
    try:
        _done, pending = await asyncio.wait({attempt_task}, timeout=policy.hung_warning_seconds)
        if pending:
            logger.warning(
                f"DQX Studio startup reconcile attempt {attempt} of {policy.max_attempts} is still running "
                f"after {policy.hung_warning_seconds:g}s"
            )
            await asyncio.wait({attempt_task})
        attempt_task.result()
    finally:
        if not attempt_task.done():
            attempt_task.cancel()
            await asyncio.wait({attempt_task})


def _publish_unavailable(step_id: SetupStepId, code: str, summary: str) -> None:
    setup_runtime.publish(
        SetupReport(
            state=SetupState.SETUP_REQUIRED,
            current_step=step_id,
            steps=(
                SetupStep(
                    id=step_id,
                    state=StepState.ACTION_REQUIRED,
                    code=code,
                    summary=summary,
                    actions=(SetupActionId.VERIFY_AGAIN,),
                ),
            ),
        )
    )


def _find_wheels() -> list[Path]:
    cwd = Path.cwd()
    search_roots: list[Path] = [cwd]
    if (cwd / ".build").is_dir():
        search_roots.append(cwd / ".build")
    for parent in Path(__file__).resolve().parents:
        if parent not in search_roots and (parent / "requirements.txt").exists():
            search_roots.append(parent)
            if (parent / ".build").is_dir():
                search_roots.append(parent / ".build")
            break

    seen: set[Path] = set()
    wheels: list[Path] = []
    for root in search_roots:
        for wheel in sorted(root.glob("tasks/databricks_labs_dqx_task_runner-*.whl")):
            if wheel not in seen:
                seen.add(wheel)
                wheels.append(wheel)
    return wheels


def _compute_wheels_hash(wheels: list[Path]) -> str:
    digest = hashlib.sha256()
    for wheel_path in sorted(wheels):
        digest.update(wheel_path.name.encode())
        digest.update(wheel_path.stat().st_size.to_bytes(8, "big"))
        with open(wheel_path, "rb") as wheel_file:
            while chunk := wheel_file.read(1 << 16):
                digest.update(chunk)
    return digest.hexdigest()


def _read_remote_hash(workspace: WorkspaceClient, volume_path: str) -> str | None:
    try:
        response = workspace.files.download(f"{volume_path}/.wheels_hash")
        if response.contents is None:
            return None
        return response.contents.read().decode().strip()
    except Exception:
        return None


def _wheels_exist(workspace: WorkspaceClient, paths: list[str]) -> bool:
    try:
        for path in paths:
            workspace.files.get_metadata(path)
    except NotFound:
        return False
    return True


def _write_remote_hash(workspace: WorkspaceClient, volume_path: str, digest: str) -> None:
    workspace.files.upload(f"{volume_path}/.wheels_hash", io.BytesIO(digest.encode()), overwrite=True)


async def publish_wheels_to_volume(workspace: WorkspaceClient, volume_path: str) -> list[str]:
    """Publish build wheels to a Unity Catalog volume when their content changed.

    Args:
        workspace: Authenticated workspace client for the bound volume.
        volume_path: Bound Unity Catalog volume path receiving the wheels.

    Returns:
        Published wheel paths, or an empty list when no build wheels exist.
    """
    wheels = _find_wheels()
    if not wheels:
        return []
    local_hash = _compute_wheels_hash(wheels)
    remote_hash = await run_in_worker(_read_remote_hash, workspace, volume_path)
    paths = [f"{volume_path}/{wheel.name}" for wheel in wheels]
    if local_hash == remote_hash and await run_in_worker(_wheels_exist, workspace, paths):
        return paths

    for wheel_path, destination in zip(wheels, paths, strict=True):
        with open(wheel_path, "rb") as wheel_file:
            await run_in_worker(workspace.files.upload, destination, wheel_file, overwrite=True)
    await run_in_worker(_write_remote_hash, workspace, volume_path, local_hash)
    return paths


async def _run_post_migration_startup(
    app: FastAPI,
    workspace: WorkspaceClient,
    delta_sql: SqlExecutor,
    oltp: OltpExecutorProtocol,
    resources: ActiveResources,
    resource_tagger: ResourceTaggingService,
) -> None:
    # Each step blocks on Lakebase or the warehouse, so run it off the event loop: requests keep being
    # served (setup status, health) while activation is in progress.
    await run_in_worker(_mark_interrupted_admin_jobs, oltp)
    await run_in_worker(_ensure_score_views, delta_sql, resources)
    await _ensure_metadata_dims(workspace, delta_sql, oltp, resources)
    await run_in_worker(ensure_entitlement_objects, delta_sql, resources)
    targets = startup_tag_targets(
        resources,
        include_bundle_resources=conf.tag_bundle_owned_resources,
        app_name=conf.app_slug_name,
    )
    await run_in_worker(resource_tagger.reconcile, targets)
    space_id = await run_in_worker(_ensure_genie_space, workspace, resources, oltp)
    # The space may only exist from this call on (first setup), so tag it here.
    await run_in_worker(resource_tagger.tag_genie_space, space_id)

    await run_in_worker(_seed_default_settings, oltp)

    try:
        await run_in_worker(RegistryService(sql=oltp).refresh_fingerprints)
    except Exception:
        logger.warning("Could not refresh registry rule fingerprints", exc_info=True)

    # dqx-core now hashes a rule's user_metadata into its fingerprint, so rows stored by an earlier
    # release are stale (and dq_rules_core derives rule_set_fingerprint from them). Idempotent.
    try:
        await run_in_worker(RulesCatalogService(sql=oltp).refresh_fingerprints)
    except Exception:
        logger.warning("Could not refresh resolved rule fingerprints", exc_info=True)

    mark_tmp_schema_ready()


def _seed_default_settings(oltp: OltpExecutorProtocol) -> None:
    """Seed default run review statuses and reserved label definitions, logging (not raising) failures."""
    settings = AppSettingsService(sql=oltp)
    try:
        settings.seed_run_review_statuses_if_absent()
    except Exception:
        logger.warning("Could not seed default run review statuses")
    try:
        settings.seed_reserved_label_definitions_if_absent()
        # Backfill descriptions onto reserved definitions seeded before the
        # seed carried them (idempotent, never overwrites admin edits) so
        # already-deployed workspaces pick up newly added value_descriptions.
        settings.backfill_reserved_value_descriptions_if_missing()
    except Exception:
        logger.warning("Could not seed reserved label definitions")


def _mark_interrupted_admin_jobs(oltp: OltpExecutorProtocol) -> None:
    """Fail any demo-seed / database-reset status still ``running`` from the previous process.

    Both jobs run on daemon threads of the app process, so a restart kills them
    without a terminal status. Runs first in activation, before the admin routes
    that launch either job can be reached.
    """
    settings = AppSettingsService(sql=oltp)
    for name, store in (("Demo deployment", DemoStatusStore(settings)), ("Database reset", ResetStatusStore(settings))):
        try:
            if store.mark_interrupted_if_running():
                logger.warning("%s was interrupted by an app restart; marked as failed", name)
        except Exception:
            logger.warning("Could not check for an interrupted %s", name.lower(), exc_info=True)


def _ensure_score_views(delta_sql: SqlExecutor, resources: ActiveResources) -> None:
    try:
        ScoreViewService(sql=delta_sql, genie_schema=resources.genie_schema).ensure_views()
    except Exception:
        raise RequiredViewSetupError() from None


async def _ensure_metadata_dims(
    workspace: WorkspaceClient,
    delta_sql: SqlExecutor,
    oltp: OltpExecutorProtocol,
    resources: ActiveResources,
) -> None:
    try:
        await refresh_metadata_dims(
            MetadataDimService(
                sp_sql=delta_sql,
                registry=RegistryService(sql=oltp, app_settings=AppSettingsService(sql=oltp)),
                monitored_tables=MonitoredTableService(sql=oltp, profiling_sql=delta_sql),
                genie_schema=resources.genie_schema,
                audience_groups=resources.audience.uc_principals,
            )
        )
    except Exception as error:
        logger.warning("Could not refresh the DQ metadata dimensions (%s)", type(error).__name__)
        # The access step grants and verifies these tables. A refresh that fails after an
        # earlier one created them leaves slightly stale data, which the next refresh fixes;
        # only a first refresh that never created them must block activation.
        if not await run_in_worker(_metadata_dims_exist, workspace, resources):
            raise RequiredViewSetupError() from None


def _metadata_dims_exist(workspace: WorkspaceClient, resources: ActiveResources) -> bool:
    genie = f"{resources.volume.catalog}.{resources.genie_schema}"
    try:
        return all(
            workspace.tables.exists(f"{genie}.{name}").table_exists
            for name in (DIM_RULES_TABLE_NAME, DIM_MONITORED_TABLES_TABLE_NAME)
        )
    except Exception:
        return False


def ensure_entitlement_objects(delta_sql: SqlExecutor, resources: ActiveResources) -> None:
    """Create required entitlement objects or raise a sanitized setup failure.

    Args:
        delta_sql: App service principal's SQL executor.
        resources: Resolved installation resources.

    Raises:
        RequiredViewSetupError: If the entitlement table or view cannot be created.
    """
    try:
        EntitlementService(sql=delta_sql, genie_schema=resources.genie_schema).ensure_objects()
    except Exception:
        raise RequiredViewSetupError() from None


def _ensure_genie_space(
    workspace: WorkspaceClient,
    resources: ActiveResources,
    oltp: OltpExecutorProtocol,
) -> str | None:
    try:
        from databricks_labs_dqx_app.backend.services.genie_space_service import ensure_dq_genie_space

        return ensure_dq_genie_space(
            settings=AppSettingsService(sql=oltp),
            ws=workspace,
            warehouse_id=resources.warehouse_id,
            catalog=resources.volume.catalog,
            schema=resources.genie_schema,
            audience_groups=resources.audience.workspace_principals,
        )
    except Exception:
        logger.warning("Could not provision the DQ Genie space")
        return None


async def _build_scheduler_data_product_service(
    workspace: WorkspaceClient,
    delta_sql: SqlExecutor,
    oltp: OltpExecutorProtocol,
) -> tuple[DataProductService, BindingRunService]:
    app_settings = await get_app_settings_service(sql=oltp)
    permissions = await get_permissions_service(sql=oltp, app_settings=app_settings)
    monitored_tables = await get_monitored_table_service(
        sql=oltp,
        profiling_sql=delta_sql,
        perms=permissions,
        sp_ws=workspace,
    )
    registry = await get_registry_service(sql=oltp, perms=permissions, sp_ws=workspace, app_settings=app_settings)
    rules_catalog = await get_rules_catalog_service(sql=oltp)
    materializer = await get_materializer(
        sql=oltp,
        registry=registry,
        monitored_tables=monitored_tables,
        app_settings=app_settings,
    )
    version_service = await get_monitored_table_version_service(
        sql=oltp,
        monitored_tables=monitored_tables,
        rules_catalog=rules_catalog,
        materializer=materializer,
    )
    view_service = await get_scheduler_view_service(sp_ws=workspace, sp_sql=delta_sql)
    job_service = await get_job_service(sp_ws=workspace, sql=delta_sql, app_settings=app_settings)
    run_sets = await get_run_set_service(sql=oltp, validation_sql=delta_sql)
    binding_runs = await get_binding_run_service(
        monitored_tables=monitored_tables,
        version_service=version_service,
        materializer=materializer,
        view_service=view_service,
        job_service=job_service,
        run_set_service=run_sets,
        settings_service=app_settings,
        sp_sql=delta_sql,
    )
    products = await get_data_product_service(
        sql=oltp,
        monitored_tables=monitored_tables,
        run_set_service=run_sets,
        binding_run_service=binding_runs,
        version_service=version_service,
        app_settings=app_settings,
        materializer=materializer,
        perms=permissions,
        sp_ws=workspace,
    )
    return products, binding_runs


async def _start_scheduler(
    workspace: WorkspaceClient,
    delta_sql: SqlExecutor,
    oltp: OltpExecutorProtocol,
    resources: ActiveResources,
) -> None:
    if os.environ.get("DQX_SCHEDULER_DISABLED") == "1":
        return
    from databricks_labs_dqx_app.backend import app as app_module

    if not app_module._try_acquire_scheduler_lease():
        return
    try:
        try:
            data_products, binding_runs = await _build_scheduler_data_product_service(workspace, delta_sql, oltp)
        except Exception:
            logger.warning("Could not wire scheduler product collaborators")
            data_products = None
            binding_runs = None

        monitored_tables = MonitoredTableService(sql=oltp, profiling_sql=delta_sql)
        settings = AppSettingsService(sql=oltp)
        registry = RegistryService(sql=oltp, app_settings=settings)
        tag_reconcile = TagReconcileService(
            registry=registry,
            monitored_tables=monitored_tables,
            apply_rules=ApplyRulesService(sql=oltp, registry=registry, app_settings=settings),
            app_settings=settings,
            read_columns=_build_column_reader(workspace, delta_sql),
        )
        scheduler = SchedulerService(
            ws=workspace,
            warehouse_id=resources.warehouse_id,
            catalog=resources.volume.catalog,
            schema=resources.volume.schema,
            tmp_schema=resources.tmp_schema,
            job_id=str(setup_runtime.require_job_id()),
            oltp_sql=oltp,
            data_product_service=data_products,
            binding_run_service=binding_runs,
            score_cache_service=ScoreCacheService(
                oltp=oltp,
                warehouse_sql=delta_sql,
                genie_schema=resources.genie_schema,
            ),
            monitored_table_service=monitored_tables,
            tag_reconcile_service=tag_reconcile,
            reconcile_scores_on_start=True,
            wake_marker=SchedulerWakeMarker(SCHEDULER_WAKE_MARKER_PATH),
        )
        set_scheduler(scheduler)
        scheduler.start()
    except Exception:
        logger.warning("Could not start the Studio scheduler")


async def _maybe_start_ai_bootstrap(
    app: FastAPI,
    workspace: WorkspaceClient,
    delta_sql: SqlExecutor,
    oltp: OltpExecutorProtocol,
) -> None:
    try:
        app_settings = AppSettingsService(sql=oltp)
        if not await run_in_worker(app_settings.get_ai_enabled):
            return
        bootstrap = AiBootstrap(
            embeddings=RuleEmbeddingsService(sql=oltp, sp_ws=workspace, app_settings=app_settings),
            registry=RegistryService(sql=oltp, app_settings=app_settings),
        )
        app.state.ai_bootstrap_startup_task = asyncio.create_task(bootstrap.ensure_ai_ready())
    except Exception:
        logger.warning("Could not start the Studio AI bootstrap")


async def _stop_background_services(app: FastAPI) -> None:
    failures: list[BaseException] = []
    scheduler = get_scheduler()
    if scheduler is not None:
        try:
            await scheduler.stop()
        except BaseException as error:
            failures.append(error)
        finally:
            set_scheduler(None)

    task = getattr(app.state, "ai_bootstrap_startup_task", None)
    if isinstance(task, asyncio.Task) and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except BaseException as error:
            failures.append(error)
    _raise_cleanup_failures(failures)
