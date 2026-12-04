"""Central orchestrator that seeds the DQX Studio e-commerce demo.

:class:`DemoSeedService` ties the pure demo modules (:mod:`.manifest`,
:mod:`.datagen`, :mod:`.redate`) to the app's real governance services so a
single :meth:`DemoSeedService.run` call produces a fully governed, realistic
demo: deterministic source tables, an approved reusable rule set, approved
table bindings, approved data products, and a multi-week quality trend built
from genuine engine runs that are then re-dated into the past.

**The approval invariant.** The app runs with approvals ENABLED. This service
is an in-process orchestrator that bypasses the HTTP submit routes, so it can
NOT rely on any approvals-mode auto-publish (that only fires on the submit
route). Every governed object is therefore driven to ``approved`` by this
service's own explicit calls, replicating the exact per-object approval
sequence a human hand-approval performs (so the audit trail is identical):

* **Rules** — the genuine ``RegistryService.create_rule -> submit -> approve``
  publish path (respecting each rule's real mode/polarity/author_kind), which
  lands the rule at ``status="approved"``, ``version==1``. An already-approved
  rule with the same fingerprint is reused for idempotency. The one exception is
  a rule keyed in :data:`~.manifest.PENDING_APPROVAL_RULE_KEYS`, which is
  created + submitted ONLY (never approved, embedded, or bound) so it sits in
  the Review & Approve queue as an UNMAPPED draft awaiting a human decision.

Between datagen and rules the seed also runs one **profiling** phase: a real
profiler Job over a demo source table (see :meth:`_run_profiling`), so the
Profile page shows a genuine ``dq_profiling_results`` row. It is best-effort —
skipped (logged) when no Job/warehouse is available and never fails the seed.
* **Bindings** — after :meth:`ApplyRulesService.save_applied_rules`, the same
  sequence the approve route runs: materialize the binding, transition its
  materialized checks ``draft -> pending_approval -> approved`` (reusing the
  module-level route helper :func:`_transition_binding_checks`), set the
  binding status ``approved``, then freeze a new version. A missed approval is
  caught downstream: :meth:`BindingRunService.run_binding` with
  ``source="approved"`` raises ``NeverApprovedError`` on a version-0 binding.
* **Data products** — :meth:`DataProductService.create` ->
  :meth:`~DataProductService.add_member` (requires each binding already
  approved) -> :meth:`~DataProductService.submit` ->
  :meth:`~DataProductService.approve`.
* **Schedules** — a few realistic table + collection schedules from
  :data:`~.manifest.SCHEDULES`, written through the same services the schedule
  routes use and seeded **paused**: the pause flag is written *before* the cron,
  so the scheduler never sees an unpaused demo schedule and none ever fires.
* **Saved views** — a few personal saved views (Tables, Results, Rules,
  Collections) owned by the seeding admin, from the bundled
  :mod:`.saved_views` template, scoped to the demo catalog/schema. Best-effort: a failed view never fails the seed.

**Testability.** ``run(weeks=0)`` builds rules + bindings + products (all
approved) and writes a terminal status, but SKIPS the validation-gate real-run
and the weekly re-date loop, so the orchestration is unit-testable without a
warehouse. The real ``weeks>0`` path (validation gate + weekly mutate / run /
re-date) is behind that branch and exercised in the sandbox deploy.
"""

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, cast
from uuid import uuid4

from databricks.sdk import WorkspaceClient

from databricks_labs_dqx_app.backend.demo import datagen, manifest, redate
from databricks_labs_dqx_app.backend.demo.saved_views import demo_saved_views
from databricks_labs_dqx_app.backend.demo.manifest import (
    BindingSpec,
    RuleSpec,
    ScheduleSpec,
    UNIQUE_EXPECT_ROWS,
    WEEKS_DEFAULT,
    active_mapping,
)
from databricks_labs_dqx_app.backend.lowcode_compile import compile_lowcode_body
from databricks_labs_dqx_app.backend.demo.status import DemoStatus, DemoStatusStore
from databricks_labs_dqx_app.backend.saved_views_models import SavedViewCreateIn, SavedViewScope
from databricks_labs_dqx_app.backend.registry_models import (
    RESERVED_DESCRIPTION_KEY,
    RESERVED_DIMENSION_KEY,
    RESERVED_NAME_KEY,
    RESERVED_RULE_METADATA_KEYS,
    RESERVED_SEVERITY_KEY,
    AuthorKind,
    ParamType,
    Polarity,
    RegistryRule,
    RuleDefinition,
    RuleMode,
    RuleParameter,
    RuleParamValue,
    RuleSlot,
    SlotFamily,
    set_reserved_tag,
    set_slot_tags,
)
from databricks_labs_dqx_app.backend.profiler_options import sample_profile_options
from databricks_labs_dqx_app.backend.services.app_settings_service import (
    PROFILER_SAMPLE_KIND_RECORDS,
    AppSettingsService,
    ProfilerSample,
)
from databricks_labs_dqx_app.backend.services.apply_rules_service import ApplyRulesService, DesiredAppliedRule
from databricks_labs_dqx_app.backend.services.binding_run_service import BindingRunService
from databricks_labs_dqx_app.backend.services.data_product_service import DataProductService
from databricks_labs_dqx_app.backend.services.database_reset_service import DatabaseResetService
from databricks_labs_dqx_app.backend.services.job_service import JobService, RunStatus
from databricks_labs_dqx_app.backend.services.materializer import Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_service import (
    DuplicateMonitoredTableError,
    MonitoredTableService,
)
from databricks_labs_dqx_app.backend.services.lifecycle_history import HistoryAction, LifecycleHistoryService
from databricks_labs_dqx_app.backend.services.monitored_table_versions import MonitoredTableVersionService
from databricks_labs_dqx_app.backend.services.registry_service import MissingRequiredTagsError, RegistryService
from databricks_labs_dqx_app.backend.services.resource_tagging_service import (
    ResourceTaggingService,
    demo_tag_targets,
)
from databricks_labs_dqx_app.backend.services.rule_embeddings import RuleEmbeddingsService
from databricks_labs_dqx_app.backend.services.rules_catalog_service import RulesCatalogService
from databricks_labs_dqx_app.backend.services.schedule_config_service import (
    PRODUCT_SCHEDULE_PREFIX,
    TABLE_SCHEDULE_PREFIX,
    ScheduleConfigService,
)
from databricks_labs_dqx_app.backend.services.saved_views_service import SavedViewsService
from databricks_labs_dqx_app.backend.services.schedule_grant_service import ScheduleGrantService
from databricks_labs_dqx_app.backend.services.score_cache_service import ScoreCacheService
from databricks_labs_dqx_app.backend.services.view_service import ViewService
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol, SqlExecutor
from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string, quote_ident, quote_object_fqn

logger = logging.getLogger(__name__)

# A run is considered catastrophically misfiring when nearly every row fails a
# check — a symptom of a mis-bound rule (e.g. a predicate matching all rows).
# The demo's seeded fail rates are all comfortably below this, so any check at
# or above it in the validation gate indicates a broken binding, not a story.
_MISFIRE_RATE = 0.985
# How long to wait for a submitted binding run to reach a terminal state.
# The weekly trend fans out one serverless Job per table, so up to a handful of
# runs contend for cold-start capacity at once. A legitimate run can therefore
# exceed 15 minutes under contention, so this is a generous 30-minute ceiling
# (defense-in-depth): the real safeguard against false timeouts is that
# :meth:`_wait_for_run` reads the terminal row across ALL rows for a run_id,
# never latching onto a stale RUNNING placeholder.
_RUN_TIMEOUT_SECONDS = 1800
_RUN_POLL_SECONDS = 10
# Terminal run states as written to ``dq_validation_runs.status`` by the runner.
_TERMINAL_RUN_STATES = ("SUCCESS", "FAILED", "CANCELED")
# The runner appends the terminal ``dq_validation_runs`` row BEFORE it writes the
# run's ``dq_metrics`` rows, so a run can be "terminal" (per :meth:`_wait_for_run`)
# a beat before its metrics exist. Before re-dating ``dq_metrics`` we poll for
# those rows so the re-date UPDATE never matches zero rows and strands a week at
# wall-clock now. Bounded and short — the metrics write trails the terminal row
# by seconds, not minutes.
_METRICS_TIMEOUT_SECONDS = 300
_METRICS_POLL_SECONDS = 5
# How long to wait for the demo profiler Job to write its terminal
# ``dq_profiling_results`` row. Profiling one demo table is quick, but the
# serverless Job cold-starts, so this is a generous ceiling. Best-effort: on
# timeout the seed logs and continues (a missing profile row never fails the
# ~30min seed).
_PROFILE_TIMEOUT_SECONDS = 900
_PROFILE_POLL_SECONDS = 10
# Job life-cycle states after which the profiler can no longer write its row.
# A job that ends without one (e.g. its write failed) must not hold the seed
# for the full timeout.
_JOB_ENDED_STATES = frozenset({"TERMINATED", "SKIPPED", "INTERNAL_ERROR"})
# Rows the demo profiler samples from its source table.
_PROFILE_SAMPLE_LIMIT = 50_000
_PROFILE_SAMPLE = ProfilerSample(kind=PROFILER_SAMPLE_KIND_RECORDS, value=_PROFILE_SAMPLE_LIMIT)


@dataclass
class DemoSeedResult:
    """Summary of a completed :meth:`DemoSeedService.run`.

    Args:
        rules: Number of registry rules created or reused.
        tables: Number of monitored-table bindings created or reused.
        products: Number of data products created or reused.
        weeks: Number of weeks of quality trend generated (0 for a build-only run).
        trend_points: Number of re-dated score-history points written.
        schedules: Number of paused demo schedules written.
        saved_views: Number of demo personal saved views created or updated.
    """

    rules: int
    tables: int
    products: int
    weeks: int
    trend_points: int
    schedules: int = 0
    saved_views: int = 0


@dataclass
class _TableStep:
    """A monitored-table lifecycle step the seed replays, written once its back-dated time is known."""

    action: HistoryAction
    actor: str
    prev_status: str | None = None
    new_status: str | None = None
    version: int | None = None
    details: dict[str, object] | None = None
    #: The table's state right after the step, taken when it happened.
    snapshot: object | None = None


def _write_table_step(history: LifecycleHistoryService, binding_id: str, step: _TableStep, at: datetime | None) -> None:
    history.record(
        "monitored_table",
        binding_id,
        step.action,
        step.actor,
        prev_status=step.prev_status,
        new_status=step.new_status,
        version=step.version,
        details=step.details,
        changed_at=at,
        snapshot=step.snapshot,
    )


class DemoSeedService:
    """Orchestrates end-to-end seeding of the DQX Studio demo content."""

    def __init__(
        self,
        *,
        demo_sql: SqlExecutor,
        app_sql: SqlExecutor,
        oltp: OltpExecutorProtocol,
        sp_ws: WorkspaceClient,
        resource_tagger: ResourceTaggingService,
        registry: RegistryService,
        monitored_tables: MonitoredTableService,
        apply_rules: ApplyRulesService,
        materializer: Materializer,
        rules_catalog: RulesCatalogService,
        version_service: MonitoredTableVersionService,
        data_products: DataProductService,
        binding_run: BindingRunService,
        score_cache: ScoreCacheService,
        status: DemoStatusStore,
        reset_service: DatabaseResetService | None = None,
        embeddings: RuleEmbeddingsService | None = None,
        history: LifecycleHistoryService | None = None,
        tagging_sql: SqlExecutor | None = None,
        job_service: JobService | None = None,
        profiler_view: ViewService | None = None,
        schedule_config: ScheduleConfigService | None = None,
        schedule_grants: ScheduleGrantService | None = None,
        saved_views: SavedViewsService | None = None,
        app_settings: AppSettingsService | None = None,
        catalog: str = "dqx",
        schema: str,
    ) -> None:
        self._demo_sql = demo_sql
        self._app_sql = app_sql
        self._oltp = oltp
        self._sp_ws = sp_ws
        self._resource_tagger = resource_tagger
        self._registry = registry
        self._monitored_tables = monitored_tables
        self._apply_rules = apply_rules
        self._materializer = materializer
        self._rules_catalog = rules_catalog
        self._version_service = version_service
        self._data_products = data_products
        self._binding_run = binding_run
        self._score_cache = score_cache
        self._status = status
        self._reset_service = reset_service
        self._embeddings = embeddings
        # Optional lifecycle history. The seed drives tables and collections
        # through services rather than the routes that record their history, so
        # it records the same steps itself. None (minimal test graph) records none.
        self._history = history
        # A table's steps since its last approval, then each approval's steps
        # keyed by the version it froze. Table versions are back-dated into the
        # trend window, so their steps are written once those times are known
        # (:meth:`_write_table_history`), just before each version's approval.
        self._unapproved_steps: dict[str, list[_TableStep]] = {}
        self._approved_steps: list[tuple[str, int, list[_TableStep]]] = []
        self._freeze_instants: dict[tuple[str, int], datetime] = {}
        # Optional profiler collaborators. When both are present the seed runs a
        # real profiler Job on a demo table so the Profile page shows genuine
        # ``dq_profiling_results`` output; when either is None (minimal test
        # graph / no compute) the profiling phase is a logged no-op.
        self._job_service = job_service
        self._profiler_view = profiler_view
        # Optional caller (OBO) SqlExecutor used ONLY for governed-tag
        # assignment. Assigning a governed class.* tag needs ASSIGN on the tag
        # policy, which the app SP typically lacks but the admin who triggered
        # the deploy usually holds — so the SET TAG DDL runs as them when
        # provided, falling back to the SP-owned demo executor. Set by the deploy
        # route before the seed thread launches (tagging is the first phase, so
        # the OBO token is still fresh). ``None`` in CLI/tests → SP, best-effort.
        self._tagging_sql = tagging_sql
        # Optional schedule collaborators. With *schedule_config* the seed ends
        # by writing the paused demo schedules; without it (minimal test graph)
        # that phase is a logged no-op. *schedule_grants* is an SP-only
        # ScheduleGrantService: the demo tables are created (and so owned) by the
        # app SP, so its read probe passes and only the best-effort task-runner
        # grant is attempted. It never fails the seed.
        self._schedule_config = schedule_config
        self._schedule_grants = schedule_grants
        # Optional saved-views collaborator. With it the seed adds the demo personal
        # views (Tables, Results, Rules, Collections); without it (minimal test
        # graph) that phase is a logged no-op. Best-effort: never fails the seed.
        self._saved_views = saved_views
        # Optional settings service for the demo's label definitions (the
        # dropdown/toggle catalog behind the `domain` and `pii` rule tags). None
        # (minimal test graph) skips that phase; the rules still seed.
        self._app_settings = app_settings
        self._catalog = catalog
        self._schema = schema
        self._started_at = ""
        # (binding_id, version) freeze events in creation order — populated by
        # :meth:`_approve_binding`, drained by :meth:`_redate_version_freezes`.
        self._freeze_log: list[tuple[str, int]] = []

    def set_tagging_sql(self, sql: SqlExecutor | None) -> None:
        """Set the (OBO) SqlExecutor used for governed-tag assignment.

        The DI factory builds this service SP-only; the deploy route calls this
        with the admin caller's OBO SqlExecutor before launching the seed thread,
        so the ``SET TAG`` DDL runs as the admin (who holds ASSIGN on the tag
        policy) rather than the app SP (which usually does not). See
        :meth:`_assign_column_tag`.
        """
        self._tagging_sql = sql

    # ------------------------------------------------------------------
    # Public entrypoint
    # ------------------------------------------------------------------

    def run(self, *, user_email: str, wipe_first: bool, weeks: int = WEEKS_DEFAULT) -> DemoSeedResult:
        """Seed the full demo, driving every governed object to ``approved``.

        Writes a ``running`` status at start, phase updates as it proceeds, and
        a terminal ``succeeded`` status at the end. On ANY exception the status
        is set to ``failed`` (with a newline-stripped message) and the error is
        re-raised.

        Args:
            user_email: The admin triggering the seed; attributed on every
                created object and recorded in status updates.
            wipe_first: When True, clear all app-owned data via the reset
                service before seeding (a fresh, reproducible run).
            weeks: Number of weeks of quality story to generate. ``0`` builds
                the governed objects only and skips the validation gate and the
                weekly re-date loop (the unit-testable build-only path).

        Returns:
            A :class:`DemoSeedResult` summarising what was created.
        """
        self._started_at = self._now_iso()
        try:
            self._set_status("running", "starting", "Preparing demo seed", user_email)

            if wipe_first and self._reset_service is not None:
                self._set_status("running", "wipe", "Clearing existing app data", user_email)
                self._reset_service.reset_all_data(performed_by=user_email)

            self._set_status("running", "datagen", "Generating source tables", user_email)
            self._build_source_data()

            self._set_status("running", "profile", "Profiling demo source tables", user_email)
            self._run_profiling(user_email)

            self._set_status("running", "rules", "Publishing reusable rule set", user_email)
            self._seed_tag_definitions(user_email)
            rule_map = self._build_rules(user_email)

            self._set_status("running", "bindings", "Applying and approving bindings", user_email)
            binding_map = self._build_bindings(rule_map, user_email)

            self._set_status("running", "products", "Creating and approving data products", user_email)
            product_ids = self._build_products(binding_map, user_email)

            trend_points = 0
            if weeks > 0:
                # Capture a single "now" so the validation gate's cleanup and the
                # final week's shared instant use one consistent wall-clock, with
                # no drift between the gate run and the final-week re-date.
                now = datetime.now(timezone.utc)
                self._set_status("running", "validate", "Running validation gate", user_email)
                self._validation_gate(binding_map, user_email)
                self._set_status("running", "trend", f"Building {weeks}-week quality trend", user_email)
                trend_points = self._build_weekly_trend(binding_map, rule_map, product_ids, weeks, user_email, now)
            else:
                # Build-only: still refresh caches so the app shows a truthful
                # (current) score for the freshly governed tables.
                self._score_cache.refresh_all_for_tables(sorted(self._table_fqns()))

            self._write_table_history()

            self._set_status("running", "views", "Adding saved views", user_email)
            saved_views = self._build_saved_views(user_email)

            self._set_status("running", "schedules", "Adding paused schedules", user_email)
            product_map = {spec.name: pid for spec, pid in zip(manifest.DATA_PRODUCTS, product_ids, strict=True)}
            schedules = self._build_schedules(binding_map, product_map, user_email)

            result = DemoSeedResult(
                rules=len(rule_map),
                tables=len(binding_map),
                products=len(product_ids),
                weeks=weeks,
                trend_points=trend_points,
                schedules=schedules,
                saved_views=saved_views,
            )
            self._set_status(
                "succeeded",
                "done",
                f"Seeded {result.rules} rules, {result.tables} tables, {result.products} products",
                user_email,
            )
            return result
        except Exception as exc:
            message = self._sanitize(str(exc))
            logger.exception("Demo seed failed")
            self._set_status("failed", "error", message, user_email)
            raise

    # ------------------------------------------------------------------
    # Phase: source data
    # ------------------------------------------------------------------

    def _build_source_data(self) -> None:
        """Create the demo schema, source tables, ownership tag, plain object tags, and governed column tags."""
        self._demo_sql.execute(datagen.create_schema_sql(self._catalog, self._schema))
        for table in manifest.TABLES:
            self._demo_sql.execute(datagen.build_create_table_sql(table.name, self._catalog, self._schema))
        self._resource_tagger.reconcile(
            demo_tag_targets(
                self._catalog,
                self._schema,
                tuple(table.name for table in manifest.TABLES),
            )
        )
        # Governed column tags are a best-effort showcase, not core demo state.
        # Assigning a governed tag needs the ASSIGN privilege on that tag AND a
        # metastore that defines it; either can be absent in a given workspace.
        # A tag that can't be applied must NOT abort the ~30min build — log the
        # governed-tag name (a manifest constant, not user input) and continue.
        for tag in manifest.COLUMN_TAGS:
            try:
                self._assign_column_tag(tag)
            except Exception as exc:
                # Broad except by design (see the BLE001 policy block in
                # pyproject.toml): tag assignment is a best-effort showcase, so
                # ANY failure — a missing ASSIGN privilege, an undefined tag, a
                # transient API error — is logged and skipped rather than
                # aborting the ~30min seed.
                logger.warning(
                    "Skipped governed tag %s on %s.%s: %s",
                    tag.tag,
                    tag.table,
                    tag.column,
                    self._sanitize(str(exc)),
                )
        # Plain object tags are a best-effort showcase too: a tag policy on the
        # key or a missing APPLY TAG grant must not abort the seed.
        for object_tag in manifest.OBJECT_TAGS:
            try:
                self._assign_object_tag(object_tag)
            except Exception as exc:
                logger.warning(
                    "Skipped %s tag %s: %s",
                    object_tag.level,
                    object_tag.key,
                    self._sanitize(str(exc)),
                )

    def _assign_object_tag(self, tag: manifest.ObjectTagSpec) -> None:
        """Set one plain Unity Catalog tag on the demo catalog, schema, a table or a column.

        The app SP owns the demo schema and tables, so it sets their tags. A
        governed key (such as ``system.certification_status``) also needs ASSIGN
        on its tag policy, which the SP usually lacks, so when the SP's statement
        fails it is retried through the caller's OBO SqlExecutor, if the route
        supplied one. The catalog is the deployer's, so its tag runs through the
        OBO executor first, falling back to the SP.

        Args:
            tag: the object tag specification to assign.
        """
        tags = f"SET TAGS ('{escape_sql_string(tag.key)}' = '{escape_sql_string(tag.value)}')"
        if tag.level == "catalog":
            (self._tagging_sql or self._demo_sql).execute(f"ALTER CATALOG {quote_ident(self._catalog)} {tags}")
            return
        if tag.level == "schema":
            statement = f"ALTER SCHEMA {quote_ident(self._catalog)}.{quote_ident(self._schema)} {tags}"
        elif tag.level == "column":
            table_fqn = quote_object_fqn(self._catalog, self._schema, tag.table)
            statement = f"ALTER TABLE {table_fqn} ALTER COLUMN {quote_ident(tag.column)} {tags}"
        else:
            statement = f"ALTER TABLE {quote_object_fqn(self._catalog, self._schema, tag.table)} {tags}"
        try:
            self._demo_sql.execute(statement)
        except Exception:
            if self._tagging_sql is None:
                raise
            self._tagging_sql.execute(statement)

    def _assign_column_tag(self, tag: manifest.ColumnTagSpec) -> None:
        """Assign one governed ``class.*`` column tag via ``SET TAG ON COLUMN`` SQL.

        Governed tags have dotted keys (e.g. ``class.location``). The
        ``SET TAG ON COLUMN <fqn>.<col> `<dotted.key>``` DDL assigns them when
        the key is backtick-quoted (the older ``ALTER COLUMN ... SET TAGS(...)``
        form rejects the dot; ``SET TAG`` does not). Running it as SQL means it
        needs only the ``sql`` warehouse scope — no Unity Catalog OBO API scope
        — and it succeeds when the executing identity holds ASSIGN on the tag
        policy plus APPLY TAG on the column.

        Assigning a governed tag requires ASSIGN on the tag policy: the app SP
        usually lacks it, but the admin who triggered the deploy usually holds
        it — so this runs through the caller's OBO SqlExecutor (``_tagging_sql``)
        when the deploy route supplied one, falling back to the SP-owned
        ``_demo_sql`` otherwise (CLI / tests / no-OBO). Best-effort in the caller.

        Args:
            tag: the governed column tag specification to assign.

        Raises:
            ValueError: if the tag key is not in the ``class.*`` namespace.
        """
        if not tag.tag.startswith("class."):
            raise ValueError(f"governed demo tags must be class.*: {tag.tag}")
        # Column FQN identifier-quoted; the governed tag key backtick-quoted so
        # its dot is treated literally. tag.table/column/tag are manifest
        # constants (not user input); quote_object_fqn validates the FQN parts.
        column_fqn = f"{quote_object_fqn(self._catalog, self._schema, tag.table)}.`{tag.column}`"
        tag_key = "`" + tag.tag.replace("`", "``") + "`"
        tagging_sql = self._tagging_sql or self._demo_sql
        tagging_sql.execute(f"SET TAG ON COLUMN {column_fqn} {tag_key}")  # noqa: S608 (manifest constants)

    # ------------------------------------------------------------------
    # Phase: profiling
    # ------------------------------------------------------------------

    def _run_profiling(self, user_email: str) -> list[str]:
        """Run the real profiler on EVERY demo table so the Profile page shows output.

        Profiles each demo source table in turn (one profiler Job per table),
        so every table — not just one — carries a genuine profiling result.
        Each table is profiled independently: a failure on one is logged and
        skipped, and the rest still run (a single table's profiler hiccup must
        never abort the ~30min seed).

        Best-effort by design: profiling needs a configured Job and warehouse
        that may be absent in a CLI / test / no-compute seed context. When the
        collaborators are missing the whole phase is skipped.

        Returns:
            The app-level ``run_id``s of the submitted profiler runs (one per
            table that was attempted); empty when profiling was skipped.
        """
        job_service = self._job_service
        profiler_view = self._profiler_view
        if job_service is None or profiler_view is None:
            logger.info("Demo profiling skipped: no job service / view service configured")
            return []

        # Bind the (now non-None) collaborators to locals and pass them in so the
        # per-table helper is narrowed without re-checking None on every table.
        run_ids: list[str] = []
        for spec in manifest.TABLES:
            run_id = self._profile_one_table(self._table_fqn(spec.name), user_email, job_service, profiler_view)
            if run_id is not None:
                run_ids.append(run_id)
        return run_ids

    def _profile_one_table(
        self,
        table_fqn: str,
        user_email: str,
        job_service: JobService,
        profiler_view: ViewService,
    ) -> str | None:
        """Profile a single demo table (see :meth:`_run_profiling`).

        Replicates the ``POST /profiler/run`` route server-side (with SP
        collaborators): create a temp view over the demo table, submit the
        profiler Job, record the RUNNING placeholder, then poll
        ``dq_profiling_results`` until the runner writes a terminal row — a
        genuine profiling result rendered identically to a hand-triggered run.
        The temp view is dropped once terminal. Any failure is logged and
        skipped so the caller can continue with the remaining tables.

        Returns:
            The app-level ``run_id`` of the submitted profiler run, or ``None``
            when this table's profiling was skipped or failed before submit.
        """
        run_id = uuid4().hex[:16]
        view_fqn: str | None = None
        try:
            view_fqn = profiler_view.create_view(table_fqn, sample=_PROFILE_SAMPLE)
            config = {
                "sample_kind": _PROFILE_SAMPLE.kind,
                "sample_value": _PROFILE_SAMPLE.value,
                "source_table_fqn": table_fqn,
                "columns": None,
                # Pin the profiler's own sampling off via the shared helper —
                # copying its output would let the demo drift back to DQX core
                # defaults (~300 rows) if the convention changes.
                "profile_options": sample_profile_options(_PROFILE_SAMPLE, None),
            }
            job_run_id = job_service.submit_run(
                task_type="profile",
                view_fqn=view_fqn,
                config=config,
                run_id=run_id,
                requesting_user=user_email,
            )
            job_service.record_run_started(
                table=self._app_sql.fqn("dq_profiling_results"),
                run_id=run_id,
                requesting_user=user_email,
                source_table_fqn=table_fqn,
                view_fqn=view_fqn,
                sample_limit=_PROFILE_SAMPLE_LIMIT,
                sample_kind=_PROFILE_SAMPLE.kind,
                job_run_id=job_run_id,
            )
            status = self._wait_for_profile(run_id, job_service, job_run_id)
            # ``JOB_SUCCESS``: the Job succeeded but its result row isn't visible yet.
            if status in ("SUCCESS", "JOB_SUCCESS"):
                logger.info("Demo profiling of %s completed (run_id=%s)", table_fqn, self._sanitize(run_id))
            else:
                logger.warning(
                    "Demo profiling of %s did not succeed (status=%s, run_id=%s)",
                    self._sanitize(table_fqn),
                    self._sanitize(str(status)),
                    self._sanitize(run_id),
                )
            return run_id
        except Exception as exc:
            # Broad except by design (see the BLE001 policy block in
            # pyproject.toml): profiling is a best-effort showcase phase, so ANY
            # failure — missing Job/warehouse, submit error, timeout — is logged
            # and skipped rather than aborting the ~30min seed.
            logger.warning("Demo profiling skipped for %s: %s", self._sanitize(table_fqn), self._sanitize(str(exc)))
            return run_id
        finally:
            if view_fqn is not None:
                try:
                    profiler_view.drop_view(view_fqn)
                except Exception:
                    # Broad except by design (see the BLE001 policy block in
                    # pyproject.toml): the temp view is best-effort cleanup in a
                    # finally, so a drop failure must never mask the seed result.
                    logger.warning("Failed to drop demo profiler view %s", self._sanitize(view_fqn))

    def _wait_for_profile(self, run_id: str, job_service: JobService, job_run_id: int) -> str | None:
        """Poll ``dq_profiling_results`` until the profiler run reaches a terminal row.

        The runner overwrites the app-written RUNNING placeholder with a terminal
        (``SUCCESS`` / ``FAILED``) row once the Job finishes; this reads that
        non-RUNNING status. If the Job itself ends without writing one, returns a
        ``JOB_<state>`` status right away instead of waiting out the deadline.
        Returns ``None`` when the bounded deadline elapses first (the caller logs
        that best-effort).
        """
        deadline = time.monotonic() + _PROFILE_TIMEOUT_SECONDS
        while True:
            status = self._profile_result_status(run_id)
            if status:
                return status
            job_status = self._profile_job_status(job_service, job_run_id)
            if job_status is not None and job_status.state in _JOB_ENDED_STATES:
                # The runner writes its row before the Job ends; re-read once in
                # case it landed between the two checks.
                status = self._profile_result_status(run_id)
                if status:
                    return status
                logger.warning(
                    "Demo profiler job %s ended without a result row (%s): %s",
                    job_run_id,
                    job_status.result_state or job_status.state,
                    self._sanitize(job_status.message or ""),
                )
                return f"JOB_{job_status.result_state or job_status.state}"
            if time.monotonic() >= deadline:
                return None
            time.sleep(_PROFILE_POLL_SECONDS)

    def _profile_result_status(self, run_id: str) -> str | None:
        results_fqn = self._app_sql.fqn("dq_profiling_results")
        rows = self._app_sql.query_dicts(
            f"SELECT status FROM {results_fqn} "  # noqa: S608
            f"WHERE run_id = '{escape_sql_string(run_id)}' AND status <> 'RUNNING' LIMIT 1"
        )
        return rows[0].get("status") if rows else None

    @staticmethod
    def _profile_job_status(job_service: JobService, job_run_id: int) -> RunStatus | None:
        try:
            return job_service.get_run_status(job_run_id)
        except Exception:
            # Broad except by design (see the BLE001 policy block in
            # pyproject.toml): a Jobs API hiccup must fall back to the
            # row-only poll, never abort profiling.
            logger.warning("Could not read demo profiler job %s status", job_run_id, exc_info=True)
            return None

    # ------------------------------------------------------------------
    # Phase: rules
    # ------------------------------------------------------------------

    def _seed_tag_definitions(self, user_email: str) -> list[str]:
        """Add the demo label definitions (``domain``, ``pii``) to the admin label catalog.

        Runs before the rules are published, so the rule editor offers the
        demo's tag values as a dropdown and a toggle. Idempotent and
        non-destructive: a key that already has a definition is left alone.
        Best-effort like the other optional phases: a failure is logged and
        the seed continues.

        Args:
            user_email: The admin triggering the seed, recorded as the updater.

        Returns:
            The keys that were added. Empty when nothing was written, when no
            settings service is wired, or when the write failed.
        """
        if self._app_settings is None:
            logger.info("Skipped demo label definitions: no app settings service")
            return []
        payloads: list[dict[str, object]] = [
            {
                "key": spec.key,
                "description": spec.description,
                "values": list(spec.values),
                "allow_custom_values": spec.allow_custom_values,
            }
            for spec in manifest.TAG_DEFINITIONS
        ]
        try:
            return self._app_settings.add_label_definitions_if_absent(payloads, user_email=user_email)
        except Exception as exc:
            # Broad except by design: label definitions only drive the editor's
            # pickers. A failed write must not abort the ~30min seed.
            logger.warning("Skipped demo label definitions: %s", self._sanitize(str(exc)))
            return []

    def _build_rules(self, user_email: str) -> dict[str, str]:
        """Create + submit + approve every manifest rule; return ``rule_key -> rule_id``.

        Uses the genuine ``create_rule -> submit -> approve`` publish path so
        each rule keeps its REAL mode, polarity and author_kind. (The former
        :meth:`RegistryService.match_or_create_approved_rule` shortcut is the
        profiler-suggestion primitive: it hardcodes ``mode="dqx_native"`` and
        ``author_kind="ai_assisted"``, so a ``sql``-mode demo rule would be
        stored as ``dqx_native`` and later materialize to ``function: ''`` — a
        runtime "function '' is not defined" failure.)

        One exception: a spec keyed in
        :data:`~.manifest.PENDING_APPROVAL_RULE_KEYS` is created + submitted ONLY
        (never approved, never embedded), so it lands in the Review & Approve
        queue awaiting a human decision. It is referenced by no binding, so it
        stays an UNMAPPED library draft. Its rule_id is deliberately kept OUT of
        the returned ``rule_map`` so no binding can ever map it (bindings only
        resolve rule keys present in the map — see :meth:`_desired_rules`).

        Idempotent by structural fingerprint: an already-approved rule with the
        same definition is reused rather than re-created (the seed re-runs, and
        ``wipe_first`` resets, but this stays safe either way).
        """
        rule_map: dict[str, str] = {}
        for spec in manifest.RULES:
            if spec.key in manifest.PENDING_APPROVAL_RULE_KEYS:
                self._submit_pending_rule(spec, user_email)
                continue
            definition = self._definition_for(spec)
            existing = self._registry.find_approved_rule_for_definition(definition)
            if existing is not None:
                rule_map[spec.key] = existing.rule_id
                self._embed_rule(existing)
                logger.info("Demo rule '%s' -> %s (reused approved)", spec.key, existing.rule_id)
                continue
            metadata = self._submittable_metadata(spec)
            if metadata is None:
                continue
            rule, _warning = self._registry.create_rule(
                mode=cast(RuleMode, spec.mode),
                definition=definition,
                user_email=user_email,
                polarity=cast(Polarity, spec.polarity) if spec.polarity is not None else None,
                author_kind=cast(AuthorKind, spec.author_kind),
                user_metadata=metadata,
                source="demo",
                allow_duplicate=True,
            )
            self._registry.submit(rule.rule_id, user_email)
            approved = self._registry.approve(rule.rule_id, user_email)
            rule_map[spec.key] = approved.rule_id
            self._embed_rule(approved)
            logger.info("Demo rule '%s' -> %s (created)", spec.key, approved.rule_id)
        return rule_map

    def _submit_pending_rule(self, spec: RuleSpec, user_email: str) -> None:
        """Create + submit one rule so it awaits approval, unapproved and unmapped.

        Drives ``create_rule -> submit`` ONLY (no ``approve``, no
        :meth:`_embed_rule`), leaving the rule at ``status="pending_approval"``
        so it appears in the Review & Approve / drafts queue. The rule_id is not
        returned, so no binding can map it — it stays an UNMAPPED library draft
        that demonstrates the pending-approval flow.

        Idempotent on re-seed: a no-wipe redeploy would otherwise mint a
        duplicate pending draft each run. If an active (draft/pending/approved)
        rule with the same structural fingerprint already exists, skip creation.
        """
        definition = self._definition_for(spec)
        fingerprint = self._registry.compute_definition_fingerprint(
            cast(RuleMode, spec.mode),
            definition,
            cast(Polarity, spec.polarity) if spec.polarity is not None else None,
        )
        if self._registry.get_active_rule_by_fingerprint(fingerprint) is not None:
            logger.info("Demo pending rule '%s' already present, skipping", spec.key)
            return
        metadata = self._submittable_metadata(spec)
        if metadata is None:
            return
        rule, _warning = self._registry.create_rule(
            mode=cast(RuleMode, spec.mode),
            definition=definition,
            user_email=user_email,
            polarity=cast(Polarity, spec.polarity) if spec.polarity is not None else None,
            author_kind=cast(AuthorKind, spec.author_kind),
            user_metadata=metadata,
            source="demo",
            allow_duplicate=True,
        )
        self._registry.submit(rule.rule_id, user_email)
        logger.info("Demo rule '%s' -> %s (submitted for approval, unmapped)", spec.key, rule.rule_id)

    def _submittable_metadata(self, spec: RuleSpec) -> dict[str, Any] | None:
        """Return *spec*'s tags with configured defaults, or ``None`` when it can't be submitted.

        An admin may have made a tag mandatory with no default. The demo has no
        value for it, so that rule is skipped (bindings tolerate missing rule
        keys) instead of aborting the seed or leaving a stuck draft behind.
        """
        try:
            return self._registry.with_required_tags(self._metadata_for(spec))
        except MissingRequiredTagsError as e:
            logger.warning(
                f"Skipping demo rule '{spec.key}': mandatory tag(s) {', '.join(e.missing)} have no default value"
            )
            return None

    def _embed_rule(self, rule: RegistryRule) -> None:
        """Embed an approved rule into the OLTP embeddings corpus (best-effort).

        The HTTP approve route calls ``RuleEmbeddingsService.embed_and_store``
        so a published rule is retrievable by the suggest-rules feature; the
        seeder drives ``RegistryService.approve`` directly (no route), so it
        must embed here too or demo rules never enter the corpus and never
        surface as suggestions (unlike hand-authored rules). ``embed_and_store``
        is itself best-effort — a no-op when no embedding endpoint is
        configured, and never raises — so this is safe to call unconditionally
        and never aborts the ~30min seed.
        """
        if self._embeddings is None:
            return
        try:
            self._embeddings.embed_and_store(rule)
        except Exception as exc:
            # Broad except by design (see the BLE001 policy block in
            # pyproject.toml): embed_and_store already swallows its own
            # failures; this guards the (unexpected) escape so a corpus hiccup
            # can never fail the seed.
            logger.warning("Demo rule embed skipped for %s: %s", rule.rule_id, self._sanitize(str(exc)))

    @staticmethod
    def _definition_for(spec: RuleSpec) -> RuleDefinition:
        """Build a :class:`RuleDefinition` from a manifest :class:`RuleSpec`.

        Slots come straight from the spec. Scalar (non-column) arguments are
        declared as typed :class:`RuleParameter` entries (so the authoring UI
        reads them from ``definition.parameters``, not from ``body.arguments``).
        A ``lowcode`` spec carries only the re-editable ``lowcode_ast`` (+
        optional ``group_by``); its body is compiled here into the final stored
        payload (``predicate`` / ``sql_query`` / ``merge_columns``) via
        :func:`lowcode_compile.compile_lowcode_body`, exactly as the AI
        "build with AI" path (``ai_rules_service._build_lowcode_body``) does.
        """
        slots = [
            RuleSlot(
                name=slot.name,
                family=cast(SlotFamily, slot.family),
                arg_key=slot.arg_key,
                position=index,
                cardinality="many" if slot.arg_key == "columns" else "one",
            )
            for index, slot in enumerate(spec.slots)
        ]
        parameters = [
            RuleParameter(name=param.name, type=cast(ParamType, param.type), value=cast(RuleParamValue, param.value))
            for param in spec.parameters
        ]
        body = DemoSeedService._compiled_body(spec) if spec.mode == "lowcode" else dict(spec.body)
        return RuleDefinition(body=body, slots=slots, parameters=parameters)

    @staticmethod
    def _compiled_body(spec: RuleSpec) -> dict[str, Any]:
        """Compile a ``lowcode`` spec's AST into the stored ``definition.body``.

        Byte-for-byte the shape ``ai_rules_service._build_lowcode_body`` and
        ``RegistryRuleFormDialog.buildDefinition`` write: the re-editable
        ``lowcode_ast`` (so the visual builder rehydrates exactly), the raw
        ``group_by`` string when present, and the compiled ``predicate`` OR
        ``sql_query`` + ``merge_columns`` that actually materializes and runs.
        """
        ast = cast(dict[str, Any], spec.body.get("lowcode_ast", {}))
        group_by = cast(str, spec.body.get("group_by", "") or "")
        compiled = compile_lowcode_body(ast, group_by)
        body: dict[str, Any] = {"lowcode_ast": ast}
        if group_by:
            body["group_by"] = group_by
        if compiled.predicate is not None:
            body["predicate"] = compiled.predicate
        if compiled.sql_query is not None:
            body["sql_query"] = compiled.sql_query
        if compiled.merge_columns is not None:
            body["merge_columns"] = compiled.merge_columns
        return body

    @staticmethod
    def _metadata_for(spec: RuleSpec) -> dict[str, Any]:
        """Build a rule's ``user_metadata`` from a manifest :class:`RuleSpec`.

        Reserved tags (name, description, dimension, severity, slot tags) come
        first; the spec's free-text tags are added after them and never replace
        a reserved key.
        """
        metadata: dict[str, Any] = {}
        metadata = set_reserved_tag(metadata, RESERVED_NAME_KEY, spec.name)
        metadata = set_reserved_tag(metadata, RESERVED_DESCRIPTION_KEY, spec.description)
        metadata = set_reserved_tag(metadata, RESERVED_DIMENSION_KEY, spec.dimension)
        metadata = set_reserved_tag(metadata, RESERVED_SEVERITY_KEY, spec.severity)
        if spec.slot_tags:
            metadata = set_slot_tags(metadata, {slot: list(tags) for slot, tags in spec.slot_tags.items()})
        for key, value in spec.tags.items():
            if key not in RESERVED_RULE_METADATA_KEYS:
                metadata[key] = value
        return metadata

    # ------------------------------------------------------------------
    # Phase: bindings
    # ------------------------------------------------------------------

    def _build_bindings(self, rule_map: dict[str, str], user_email: str) -> dict[str, str]:
        """Register + apply + approve every binding; return ``table_name -> binding_id``."""
        binding_map: dict[str, str] = {}
        for binding in manifest.BINDINGS:
            binding_id = self._register_binding(binding.table, user_email)
            binding_map[binding.table] = binding_id
            desired = self._desired_rules(binding, rule_map, week=0)
            self._save_rules(binding_id, desired, user_email)
            self._approve_binding(binding_id, user_email)
        return binding_map

    def _register_binding(self, table: str, user_email: str) -> str:
        """Register a monitored table, reusing an existing binding on duplicate."""
        table_fqn = self._table_fqn(table)
        try:
            registered = self._monitored_tables.register(table_fqn, user_email)
            self._note_table_step(
                registered.binding_id,
                _TableStep("create", user_email, new_status="draft", details={"table_fqn": table_fqn}),
            )
            return registered.binding_id
        except DuplicateMonitoredTableError:
            existing = self._monitored_tables.get_by_table_fqn(table_fqn)
            if existing is None:
                raise
            return existing.table.binding_id

    def _desired_rules(self, binding: BindingSpec, rule_map: dict[str, str], week: int) -> list[DesiredAppliedRule]:
        """Build the desired applied-rule set for a binding at *week* (one entry per rule key)."""
        desired: list[DesiredAppliedRule] = []
        for rule_key, groups in active_mapping(binding, week).items():
            rule_id = rule_map.get(rule_key)
            if rule_id is None:
                continue
            column_mapping = [dict(group) for group in groups]
            desired.append(DesiredAppliedRule(rule_id=rule_id, column_mapping=column_mapping))
        return desired

    def _save_rules(self, binding_id: str, desired: list[DesiredAppliedRule], user_email: str) -> None:
        """Save a binding's applied rules, as the Apply Rules save does, and note the edit."""
        self._apply_rules.save_applied_rules(binding_id, desired, user_email)
        self._note_table_step(
            binding_id, _TableStep("update", user_email, details={"applied_rules": [d.rule_id for d in desired]})
        )

    def _note_table_step(self, binding_id: str, step: _TableStep) -> None:
        self._unapproved_steps.setdefault(binding_id, []).append(self._with_snapshot(binding_id, step))

    def _with_snapshot(self, binding_id: str, step: _TableStep) -> _TableStep:
        """*step* with the table's state as it is now (the step is written later, back-dated)."""
        if self._history is not None:
            step.snapshot = self._history.snapshot("monitored_table", binding_id)
        return step

    def _approve_binding(self, binding_id: str, user_email: str) -> int:
        """Drive a binding's materialized checks to ``approved`` and freeze a version.

        Replicates the exact approve-route sequence (materialize, transition
        ``draft -> pending_approval -> approved``, set binding status, freeze)
        so the audit trail is identical to a hand-approval and the binding is
        genuinely approved — not reliant on any approvals-mode auto-publish.

        Returns:
            The new (bumped) version integer frozen for the binding. The caller
            re-dates that freeze's ``created_at`` into the trend window so the
            results-over-time version markers land mid-timeline.
        """
        # Imported lazily: ``routes.v1`` imports this module (via ``admin.py``),
        # so a module-level import here forms a circular import when this module
        # is loaded first.
        from databricks_labs_dqx_app.backend.routes.v1.monitored_tables import _transition_binding_checks

        self._materializer.materialize_binding(binding_id)
        _transition_binding_checks(
            self._monitored_tables,
            self._rules_catalog,
            binding_id,
            from_status="draft",
            to_status="pending_approval",
            user_email=user_email,
        )
        _transition_binding_checks(
            self._monitored_tables,
            self._rules_catalog,
            binding_id,
            from_status="pending_approval",
            to_status="approved",
            user_email=user_email,
        )
        self._monitored_tables.set_status(binding_id, "approved", user_email)
        version = self._version_service.freeze_new_version(binding_id, user_email)
        # The submit and the approval, after this cycle's create and edits. A
        # table already approved is resubmitted from approved, as a revision is.
        reviewed_before = any(bid == binding_id for bid, _, _ in self._approved_steps)
        steps = self._unapproved_steps.pop(binding_id, [])
        submit = _TableStep(
            "submit",
            user_email,
            prev_status="approved" if reviewed_before else "draft",
            new_status="pending_approval",
        )
        approve = _TableStep(
            "approve", user_email, prev_status="pending_approval", new_status="approved", version=version
        )
        steps.extend([self._with_snapshot(binding_id, submit), self._with_snapshot(binding_id, approve)])
        if isinstance(version, int) and not isinstance(version, bool):
            self._approved_steps.append((binding_id, version, steps))
        # Record the freeze in creation order so the weekly trend can re-date each
        # binding's freeze ``created_at`` into the historical window (see
        # :meth:`_redate_version_freezes`). Freezes are written at seed-time
        # "now"; left unmoved they all sit after every back-dated run and the
        # results-over-time version markers never appear.
        self._freeze_log.append((binding_id, version))
        return version

    # ------------------------------------------------------------------
    # Phase: data products
    # ------------------------------------------------------------------

    def _build_products(self, binding_map: dict[str, str], user_email: str) -> list[str]:
        """Create, populate, submit and approve every data product; return product ids."""
        product_ids: list[str] = []
        for spec in manifest.DATA_PRODUCTS:
            product = self._data_products.create(spec.name, spec.description, None, user_email)
            self._record_product(
                "create", product.product_id, user_email, new_status="draft", details={"name": spec.name}
            )
            # The tables are added in one save, as the collection's page saves them: one edit,
            # recorded as the save endpoint records it.
            added: list[str] = []
            for member in spec.members:
                binding_id = binding_map.get(member)
                if binding_id is None:
                    continue
                self._data_products.add_member(product.product_id, binding_id, None, user_email)
                added.append(binding_id)
            if added:
                self._record_product(
                    "update",
                    product.product_id,
                    user_email,
                    new_status="draft",
                    details={"fields": [], "members_added": added, "members_repinned": [], "members_removed": []},
                )
            self._data_products.submit(product.product_id, user_email)
            self._record_product(
                "submit", product.product_id, user_email, prev_status="draft", new_status="pending_approval"
            )
            approved = self._data_products.approve(product.product_id, user_email)
            self._record_product(
                "approve",
                product.product_id,
                user_email,
                prev_status="pending_approval",
                new_status="approved",
                version=getattr(approved, "version", None),
            )
            product_ids.append(product.product_id)
        return product_ids

    def _record_product(
        self,
        action: HistoryAction,
        product_id: str,
        user_email: str,
        *,
        prev_status: str | None = None,
        new_status: str | None = None,
        version: int | None = None,
        details: dict[str, object] | None = None,
    ) -> None:
        """Record a collection step as its route does (collections aren't back-dated, so it's written now)."""
        if self._history is None:
            return
        self._history.record(
            "data_product",
            product_id,
            action,
            user_email,
            prev_status=prev_status,
            new_status=new_status,
            version=version if isinstance(version, int) and not isinstance(version, bool) else None,
            details=details,
        )

    def _write_table_history(self) -> None:
        """Write each table's recorded steps, ending at the (back-dated) time its version was approved.

        The steps of a cycle lead up to its approval a second apart, so a
        table's History reads created, edited, submitted, approved in order at
        the time each version took effect. Versions that weren't re-dated (no
        trend weeks) are written now. Steps after the last approval are written
        now as well.
        """
        history = self._history
        if history is None:
            return
        for binding_id, version, steps in self._approved_steps:
            approved_at = self._freeze_instants.get((binding_id, version))
            for index, step in enumerate(steps):
                at = None if approved_at is None else approved_at - timedelta(seconds=len(steps) - 1 - index)
                _write_table_step(history, binding_id, step, at)
        for binding_id, steps in self._unapproved_steps.items():
            for step in steps:
                _write_table_step(history, binding_id, step, None)
        self._approved_steps = []
        self._unapproved_steps = {}

    # ------------------------------------------------------------------
    # Phase: saved views
    # ------------------------------------------------------------------

    def _build_saved_views(self, user_email: str) -> int:
        """Add the demo saved views as *user_email*'s personal views; return how many were created or updated.

        The views come from the bundled template (see :mod:`.saved_views`) with
        the demo catalog and schema substituted. They are personal (scope
        user) views owned by the seeding admin, and none is made the user's or
        the org default, so each page still opens on its built-in Default view.
        A re-seed updates the payload of that user's existing view with the
        same name on the page instead of adding a duplicate; other users'
        views are never touched. Best-effort: a view that fails is
        logged and skipped, and the seed carries on.
        """
        if self._saved_views is None:
            logger.info("Demo saved views skipped: no saved views service")
            return 0
        try:
            specs = demo_saved_views(self._catalog, self._schema)
        except Exception as exc:  # the views are a best-effort showcase
            logger.warning("Demo saved views skipped: %s", self._sanitize(str(exc)))
            return 0
        written = 0
        for spec in specs:
            try:
                listing = self._saved_views.list_views(spec.page, user=user_email, is_admin=True)
                existing = next(
                    (
                        view
                        for view in listing.views
                        if view.scope == SavedViewScope.USER
                        and not view.is_builtin
                        and view.name.casefold() == spec.name.casefold()
                    ),
                    None,
                )
                if existing is None:
                    self._saved_views.create_view(
                        SavedViewCreateIn(
                            page=spec.page, name=spec.name, scope=SavedViewScope.USER, payload=spec.payload
                        ),
                        user=user_email,
                        is_admin=True,
                    )
                else:
                    self._saved_views.update_view(existing.id, spec.payload, user=user_email, is_admin=True)
                written += 1
            except Exception as exc:  # one failed view must not stop the others or the seed
                logger.warning(
                    "Demo saved view %s on %s skipped: %s",
                    self._sanitize(spec.name),
                    spec.page.value,
                    self._sanitize(str(exc)),
                )
        return written

    # ------------------------------------------------------------------
    # Phase: schedules (paused)
    # ------------------------------------------------------------------

    def _build_schedules(self, binding_map: dict[str, str], product_map: dict[str, str], user_email: str) -> int:
        """Write every :data:`~.manifest.SCHEDULES` entry as a paused schedule; return how many.

        Each schedule goes through the same services the schedule routes use
        (:meth:`MonitoredTableService.update_schedule` /
        :meth:`DataProductService.update` for the cron, and
        :meth:`ScheduleConfigService.set_tracker_paused` for the pause flag the
        Schedules page toggles). The pause is written FIRST: the scheduler skips
        a target whose tracker is paused, and a target only becomes schedulable
        once it has a cron, so there is no window in which a demo schedule could
        fire. Both writes are upserts keyed on the target, so a re-seed rewrites
        the same schedules (re-pausing any a user resumed) instead of adding
        more, and a wipe-first reset clears them with the rest of the app data.

        A target missing from *binding_map* / *product_map* is skipped.
        """
        if self._schedule_config is None:
            logger.info("Demo schedules skipped: no schedule config service")
            return 0
        written = 0
        for spec in manifest.SCHEDULES:
            if spec.target_kind == "table":
                binding_id = binding_map.get(spec.target)
                if binding_id is None:
                    continue
                self._schedule_config.set_tracker_paused(f"{TABLE_SCHEDULE_PREFIX}{binding_id}", True)
                self._grant_scheduler_reads([self._table_fqn(spec.target)])
                self._monitored_tables.update_schedule(
                    binding_id, spec.cron, spec.timezone, user_email, schedule_kind=spec.kind
                )
            else:
                product_id = product_map.get(spec.target)
                if product_id is None:
                    continue
                self._schedule_config.set_tracker_paused(f"{PRODUCT_SCHEDULE_PREFIX}{product_id}", True)
                self._grant_scheduler_reads(self._data_products.member_table_fqns(product_id))
                self._data_products.update(product_id, self._product_schedule_updates(spec), user_email)
            written += 1
        return written

    @staticmethod
    def _product_schedule_updates(spec: ScheduleSpec) -> dict[str, Any]:
        """The schedule-only partial update the collection Scheduling tab sends (keeps the status)."""
        return {
            "schedule_cron": spec.cron,
            "schedule_tz": spec.timezone,
            "schedule_kind": spec.kind,
            "schedule_sample_size": None,
        }

    def _grant_scheduler_reads(self, fqns: list[str]) -> None:
        """Best-effort scheduler SELECT grant on *fqns*; never fails the seed.

        :meth:`ScheduleGrantService.grant_select_to_schedulers` already skips
        the app-SP grant when the SP can read the table (it created the demo
        tables), so on a normal deploy this only tops up the task-runner SP.
        """
        if self._schedule_grants is None:
            return
        for fqn in fqns:
            try:
                self._schedule_grants.grant_select_to_schedulers(fqn)
            except Exception as exc:  # grants are best-effort for the seed
                logger.warning("Demo schedule grant skipped for %s: %s", fqn, self._sanitize(str(exc)))

    # ------------------------------------------------------------------
    # Phase: validation gate (weeks > 0)
    # ------------------------------------------------------------------

    def _validation_gate(self, binding_map: dict[str, str], user_email: str) -> None:
        """Reset to baseline, run every binding once, hard-fail a misfire, then discard the gate runs.

        The gate runs execute at real wall-clock "now" and are ``published``,
        but are throwaway — they exist only to check the seeded fail rates. They
        are NEVER re-dated, so if left in place a gate run's ``run_time`` would
        beat every re-dated (past) weekly run in the score cache's
        latest-published-run selection, showing a stale headline score. Once the
        misfire assertions pass, delete each gate run's rows from ``dq_metrics``
        and ``dq_validation_runs`` so the weekly-loop runs alone define the trend.
        """
        for stmt in datagen.build_baseline_reset_sql(self._catalog, self._schema):
            self._demo_sql.execute(stmt)
        # Fan out the gate runs: submit EVERY binding's run first (each
        # ``run_binding`` only submits an async Job and returns immediately),
        # then wait for all, then assert no misfire — so the tables' Jobs run
        # concurrently rather than one at a time.
        gate_runs: dict[str, str] = {}
        for table, binding_id in binding_map.items():
            run = self._binding_run.run_binding(binding_id, "approved", None, user_email)
            gate_runs[table] = run.run_id
        # Capture each gate run's TERMINAL status. A broken binding (e.g. an
        # unquoted ``is_in_list`` enum that DQX resolves as a column reference)
        # makes the run FAIL, so a non-SUCCESS terminal status is a misfire —
        # aborting here in minutes with a clear error rather than grinding
        # through the multi-hour weekly loop waiting on metrics that a failed
        # run never writes.
        gate_status = {table: self._wait_for_run(run_id) for table, run_id in gate_runs.items()}
        for table, run_id in gate_runs.items():
            self._assert_no_misfire(table, run_id, gate_status[table])
        for run_id in gate_runs.values():
            self._delete_run(run_id)

    def _delete_run(self, run_id: str) -> None:
        """Delete a throwaway (validation-gate) run's ``dq_metrics`` + ``dq_validation_runs`` rows.

        Same trickle race as :meth:`_redate_run`: a run writes several
        ``dq_metrics`` rows that can land AFTER the terminal ``dq_validation_runs``
        row, so a single DELETE can leave late-arriving metric rows behind — and
        because the gate runs at real wall-clock, those survivors show up as a
        stray real-now point on every chart (this is exactly the orphan point on
        the Score-by-Dimension/Severity trend). So DELETE, then re-check for any
        remaining row of this run_id, and repeat until none remain (bounded).
        """
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        runs_fqn = self._app_sql.fqn("dq_validation_runs")
        deadline = time.monotonic() + _METRICS_TIMEOUT_SECONDS
        while True:
            self._app_sql.execute(redate.build_delete_metrics_sql(metrics_fqn, run_id))
            self._app_sql.execute(redate.build_delete_runs_sql(runs_fqn, run_id))
            remaining = self._app_sql.query_dicts(
                f"SELECT 1 FROM {metrics_fqn} WHERE run_id = '{escape_sql_string(run_id)}' LIMIT 1"  # noqa: S608
            )
            if not remaining:
                return
            if time.monotonic() >= deadline:
                logger.warning(
                    "Demo gate cleanup: run %s still has dq_metrics rows after %ss; "
                    "a stray 'now' trend point may remain.",
                    self._sanitize(run_id),
                    _METRICS_TIMEOUT_SECONDS,
                )
                return
            time.sleep(_METRICS_POLL_SECONDS)

    def _assert_no_misfire(self, table: str, run_id: str, status: str = "SUCCESS") -> None:
        """Raise when a run misfired — non-SUCCESS terminal state, catastrophic rate, or a uniqueness band breach.

        Three independent gates:

        * **Terminal status** — the run must have reached ``SUCCESS``. A broken
          binding (e.g. an unquoted ``is_in_list`` enum DQX resolves as a column
          reference) makes the run FAIL and write no metrics, so any non-SUCCESS
          terminal state is a hard misfire caught before the metric reads below.
        * **Catastrophic rate** — any check failing at or above
          :data:`_MISFIRE_RATE` of rows is a mis-bound predicate.
        * **Uniqueness band** — the ``unique`` rule's check must land inside
          :data:`~.manifest.UNIQUE_EXPECT_ROWS`. A mis-bound uniqueness rule
          (e.g. keyed on the wrong column) flags every row, so a failed-row
          count outside the expected ``(low, high)`` band is a misfire even
          when it stays below the catastrophic rate.

        Args:
            table: the table whose gate run is being asserted (for messages).
            run_id: the gate run id whose metrics are inspected.
            status: the run's terminal status from :meth:`_wait_for_run`. A
                non-SUCCESS value fails the gate immediately.
        """
        if status != "SUCCESS":
            raise RuntimeError(
                f"Validation gate: run for table '{self._sanitize(table)}' terminated with status "
                f"'{self._sanitize(status)}' instead of SUCCESS — a check likely failed to bind "
                f"(e.g. an unquoted is_in_list enum resolved as a column reference)."
            )
        input_rows, failures = self._read_run_check_failures(run_id)
        if input_rows <= 0:
            return
        unique_check_name = manifest.RULES_BY_KEY["unique"].name
        low, high = UNIQUE_EXPECT_ROWS
        unique_check_seen = False
        for check_name, failed in failures.items():
            rate = failed / input_rows
            if rate >= _MISFIRE_RATE:
                raise RuntimeError(
                    f"Validation gate: check '{self._sanitize(check_name)}' on table "
                    f"'{self._sanitize(table)}' failed {rate:.3f} of rows — likely a mis-bound rule."
                )
            if check_name == unique_check_name:
                unique_check_seen = True
                if not (low <= failed <= high):
                    raise RuntimeError(
                        f"Validation gate: uniqueness check '{self._sanitize(check_name)}' on table "
                        f"'{self._sanitize(table)}' failed {failed} rows, outside the expected "
                        f"band [{low}, {high}] — likely a mis-bound uniqueness rule."
                    )
        # The uniqueness band gate matches by check_name == the unique rule's
        # reserved name. If the binding has the unique rule applied at gate time
        # yet no metrics check carries that name (e.g. metrics fell back to
        # rule_id), the band silently never fires. The catastrophic-rate gate
        # still guards correctness, so don't hard-fail — but make the skip
        # observable rather than passing mutely.
        if not unique_check_seen and self._unique_rule_active_at_gate(table):
            logger.warning(
                f"Validation gate: table '{self._sanitize(table)}' has the uniqueness rule applied "
                f"but no check named '{self._sanitize(unique_check_name)}' appeared in its metrics "
                f"— the uniqueness band was skipped."
            )

    @staticmethod
    def _unique_rule_active_at_gate(table: str) -> bool:
        """Whether *table*'s manifest binding has the ``unique`` rule applied at gate time.

        The validation gate runs against the week-0 binding state, so a binding
        counts as having the uniqueness rule when it is in its week-0 active
        mapping. Used only to decide whether a missing uniqueness check is a
        loggable skip.
        """
        for binding in manifest.BINDINGS:
            if binding.table == table:
                return "unique" in active_mapping(binding, 0)
        return False

    def _read_run_check_failures(self, run_id: str) -> tuple[int, dict[str, int]]:
        """Return ``(input_rows, {check_name: failed_rows})`` for a run from ``dq_metrics``."""
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        rows = self._app_sql.query_dicts(
            f"SELECT metric_name, metric_value FROM {metrics_fqn} "  # noqa: S608
            f"WHERE run_id = '{escape_sql_string(run_id)}'"
        )
        input_rows = 0
        failures: dict[str, int] = {}
        for row in rows:
            name = row.get("metric_name")
            value = row.get("metric_value")
            if name == "input_row_count" and value:
                input_rows = self._safe_int(value)
            elif name == "check_metrics" and value:
                failures = self._parse_check_failures(value)
        return input_rows, failures

    @staticmethod
    def _parse_check_failures(check_metrics_json: str) -> dict[str, int]:
        """Sum error + warning counts per check from a ``check_metrics`` JSON array."""
        try:
            parsed = json.loads(check_metrics_json)
        except (ValueError, TypeError):
            return {}
        failures: dict[str, int] = {}
        if not isinstance(parsed, list):
            return {}
        for entry in parsed:
            if not isinstance(entry, dict):
                continue
            name = entry.get("check_name")
            if not isinstance(name, str):
                continue
            errors = DemoSeedService._safe_int(entry.get("error_count"))
            warnings = DemoSeedService._safe_int(entry.get("warning_count"))
            failures[name] = errors + warnings
        return failures

    # ------------------------------------------------------------------
    # Phase: weekly quality trend (weeks > 0)
    # ------------------------------------------------------------------

    def _build_weekly_trend(
        self,
        binding_map: dict[str, str],
        rule_map: dict[str, str],
        product_ids: list[str],
        weeks: int,
        user_email: str,
        now: datetime,
    ) -> int:
        """Generate a *weeks*-long trend from real runs, re-dated into the past.

        Each week: apply the week's rule lifecycle to changed bindings, mutate
        the source data to the week's fail levels, run every binding, wait for
        completion, then re-date the run's metrics / validation-run / score
        rows to the week's instant. Product and global scores are refreshed and
        re-dated once per week. Returns the number of score-history points
        re-dated (tables + products + global across all weeks).

        The *authoritative* ``rule_map`` built by :meth:`_build_rules` (and used
        by :meth:`_build_bindings`) is threaded in and used verbatim for every
        weekly re-apply. It is NEVER re-derived by structural fingerprint here:
        re-resolving each rule id per week could hand back a different or missing
        id than :meth:`_build_rules` created (e.g. after ``_tighten_card_rule``
        bumps ``card_format``'s version, or for a fingerprint near-collision), so
        the weekly ``save_applied_rules`` would rewrite a binding with an
        incomplete or mismatched rule set — dropping rules and desynchronising
        the applied ``rule_id`` from the registry id the Results tab queries. Using
        the one authoritative map keeps the SAME rule ids applied at week 0 and
        every week after, so counts stay stable and Results stays unlocked.

        Args:
            binding_map: table name -> approved binding id.
            rule_map: the authoritative rule_key -> rule_id map from
                :meth:`_build_rules` (same map :meth:`_build_bindings` used).
            product_ids: the approved data-product ids to refresh per week.
            weeks: number of weeks of trend to generate.
            user_email: the admin attributed on each run.
            now: the single "now" instant captured before the validation gate;
                the final week shares it so there is no drift between the gate
                wall-clock and the final-week re-date.
        """
        binding_specs = {b.table: b for b in manifest.BINDINGS}
        last_active: dict[str, tuple[str, ...]] = {}
        trend_points = 0

        for week in range(weeks):
            instant = self._week_instant(now, week, weeks)
            target_iso = redate.iso(instant)

            if week == manifest.TIGHTEN_WEEK:
                self._tighten_card_rule(rule_map, user_email)

            for table, binding in binding_specs.items():
                binding_id = binding_map.get(table)
                if binding_id is None:
                    continue
                active_keys = tuple(sorted(active_mapping(binding, week).keys()))
                if last_active.get(table) != active_keys:
                    desired = self._desired_rules(binding, rule_map, week)
                    self._save_rules(binding_id, desired, user_email)
                    self._approve_binding(binding_id, user_email)
                    last_active[table] = active_keys

            for stmt in self._week_mutations(week, weeks):
                self._demo_sql.execute(stmt)

            # Fan out the week's runs: ``run_binding`` only SUBMITS an async
            # serverless Job (it returns the run_id immediately); the wait is
            # what serializes. So submit EVERY binding's run first, collecting
            # ``{table: run_id}``, then wait for all of them, then re-date +
            # refresh each. This runs the tables' Jobs concurrently on
            # Databricks instead of one table at a time (mirrors
            # ``DataProductService.run``'s submit-all-then-collect fan-out).
            week_runs: dict[str, str] = {}
            for table, binding_id in binding_map.items():
                run = self._binding_run.run_binding(binding_id, "approved", None, user_email)
                week_runs[table] = run.run_id
            # Record each run's TERMINAL status. A FAILED/CANCELED run never
            # writes metrics, so re-dating it would only burn the bounded
            # `_wait_for_metrics` deadline waiting for rows that never arrive
            # (the "deploy never ends" symptom); such runs are skipped below.
            week_status = {table: self._wait_for_run(run_id) for table, run_id in week_runs.items()}
            # Sweep any deleted-gate-run orphan metrics BEFORE this week's score
            # refresh. The validation gate runs execute against BASELINE-reset
            # data at real wall-clock and are deleted, but a late-arriving metrics
            # batch can survive past _delete_run's bounded wait (see
            # _delete_orphan_metrics). Those orphans sit at real "now" — newer
            # than every back-dated weekly instant — so refresh_for_tables'
            # "latest published run per table (ORDER BY run_time DESC)" selection
            # would pick the GATE run's baseline score instead of THIS week's
            # re-dated run, freezing the same wrong score into every weekly trend
            # point (the whole 9-week series goes flat). Sweeping here, before the
            # refresh, guarantees each week's score comes from that week's run.
            # Anti-join keeps this week's just-submitted runs (they hold a
            # dq_validation_runs row from submit time), so only true gate
            # leftovers are removed.
            self._delete_orphan_metrics()
            for table, run_id in week_runs.items():
                if week_status.get(table) != "SUCCESS":
                    logger.warning(
                        "Demo weekly run for table '%s' (week %d) terminated with status '%s'; "
                        "skipping re-date and score refresh for this run.",
                        self._sanitize(table),
                        week,
                        self._sanitize(week_status.get(table) or "UNKNOWN"),
                    )
                    continue
                self._redate_run(run_id, target_iso)
                self._score_cache.refresh_for_tables([self._table_fqn(table)])
                self._redate_history("table", self._table_fqn(table), target_iso)
                trend_points += 1

            for product_id in product_ids:
                self._score_cache.refresh_product(product_id)
                self._redate_history("product", product_id, target_iso)
                trend_points += 1
            self._score_cache.refresh_global()
            self._redate_history("global", "global", target_iso)
            trend_points += 1

        # History-cleanup cutoff for the final refresh's real-now appends.
        # ScoreCacheService appends ``dq_score_history`` rows at real wall-clock
        # ``now()`` that the demo cannot fully re-date: each weekly ``refresh_*``
        # + ``_redate_history`` pair only moves the SINGLE latest row, yet a
        # refresh can append more than one history row per scope (a table/product
        # refresh recomputes the global rollup too), so a real-now straggler is
        # left behind every week — plus one final batch from the closing refresh.
        # A ``now()``-based cutoff only catches that final batch; the mid-run
        # per-week stragglers predate it and survive. The cutoff must therefore
        # be the newest LEGITIMATE instant: the final week's instant
        # (``now - 30min``; see :meth:`_week_instant`). Every genuine re-dated
        # point across every scope is at-or-before it, and every un-re-dated
        # real-now append is well after it, so deleting rows strictly after this
        # cutoff strips ALL pollution (per-week + final) in one pass while
        # preserving all nine back-dated weekly points.
        cutoff = redate.iso(self._week_instant(now, weeks - 1, weeks))
        # Sweep gate-run metric rows that trickled in AFTER _delete_run's bounded
        # wait already saw the run clean (a late job-metrics batch). By now every
        # gate job has long quiesced, so a run_id present in dq_metrics with no
        # dq_validation_runs row can only be such a deleted-gate leftover — every
        # legit weekly run keeps its re-dated validation-run row. This MUST run
        # BEFORE the final refresh: those leftovers sit at real wall-clock
        # (newer than the final week's instant), so the cache's
        # "latest published run per table" (ORDER BY run_time DESC) selection
        # would otherwise latch the headline score onto a gate run that this
        # sweep then deletes — leaving the overview/homepage showing a score for
        # a run that no longer exists and disagreeing with the trend's final
        # point. Sweeping first guarantees the refresh only ever sees the clean,
        # re-dated weekly runs, so cache == trend end.
        self._delete_orphan_metrics()
        # Final truthful refresh so the app's cached scores are current. This
        # re-runs tables -> products -> global to update dq_score_cache; it also
        # appends real-now dq_score_history rows that _delete_history_after then
        # strips (see the cutoff rationale above).
        self._score_cache.refresh_all_for_tables(sorted(self._table_fqns()))
        self._delete_history_after(cutoff)
        # Back-date every version freeze into the trend window so the
        # results-over-time version markers land mid-timeline instead of all at
        # seed-time "now" (where they would sit after every re-dated run and
        # resolve every point to version 0 — no markers). Done last, once every
        # freeze (build + weekly re-approvals) has been logged.
        self._redate_version_freezes(now, weeks)
        return trend_points

    def _redate_version_freezes(self, now: datetime, weeks: int) -> None:
        """Spread each binding's version freezes across the trend window.

        A binding accrues several freezes during the seed (v1 at build, v2 at
        week 0, plus one per rule-lifecycle change week), all written at
        seed-time "now". ``annotate_trend_versions`` stamps each trend point with
        the highest version whose freeze is at/-before the run instant, so
        freezes clustered at "now" (after every back-dated run) leave every point
        at version 0 and the chart shows no version markers.

        This distributes a binding's F freezes over F strictly-increasing
        instants spanning ``[first-week instant, last-week instant)`` in version
        order, so successive versions become active across the timeline and a
        marker appears at each version's first appearance (v1 included). Only
        genuinely-frozen ``(binding_id, version)`` rows are re-dated — no fake
        versions are fabricated.
        """
        if weeks <= 0 or not self._freeze_log:
            return
        by_binding: dict[str, list[int]] = {}
        for binding_id, version in self._freeze_log:
            # freeze_new_version returns a concrete int in production; guard so a
            # non-int (only possible under a mocked version service in tests)
            # never reaches the ``int()`` cast in the SQL builder.
            if isinstance(version, bool) or not isinstance(version, int):
                continue
            by_binding.setdefault(binding_id, []).append(version)
        if not by_binding:
            return
        first = self._week_instant(now, 0, weeks)
        last = self._week_instant(now, weeks - 1, weeks)
        span = last - first
        versions_fqn = self._oltp.fqn("dq_monitored_table_versions")
        for binding_id, versions in by_binding.items():
            ordered = sorted(set(versions))
            count = len(ordered)
            for index, version in enumerate(ordered):
                # index/count keeps the last freeze strictly before ``last`` so
                # the final week's run still resolves to the top version.
                instant = first + (span * index) // count if count else first
                target_iso = redate.iso(instant)
                self._oltp.execute(redate.build_redate_versions_sql(versions_fqn, binding_id, version, target_iso))
                self._freeze_instants[(binding_id, version)] = instant

    def _tighten_card_rule(self, rule_map: dict[str, str], user_email: str) -> None:
        """Edit + re-approve the card-validation rule to a new version at TIGHTEN_WEEK.

        The "tightened card validation" story beat should be visible as a REAL
        registry rule version increment, not only a data-mutation swing. This
        runs the genuine revision path on the ``card_format`` rule — edit the
        approved rule in place (:meth:`RegistryService.update_draft`), submit
        the revision, then re-approve it (which bumps ``version`` N -> N+1 and
        freezes a new ``dq_rule_versions`` snapshot).

        The edit is metadata-only (a tightened description): the fingerprint
        excludes descriptive tags, so the rule's fingerprint — and therefore
        every binding's column materialization — is unchanged and stays valid.

        Best-effort: a failure here is logged and swallowed so it can never
        abort the ~30min seed, but under normal operation it succeeds.
        """
        rule_id = rule_map.get("card_format")
        if rule_id is None:
            logger.warning("Card rule not found in rule map; skipping the TIGHTEN_WEEK version bump")
            return
        spec = manifest.RULES_BY_KEY["card_format"]
        try:
            metadata = self._metadata_for(spec)
            metadata = set_reserved_tag(metadata, RESERVED_DESCRIPTION_KEY, manifest.CARD_RULE_TIGHTENED_DESCRIPTION)
            # Replacing the tags wholesale would drop the defaults applied at create time.
            metadata = self._registry.with_required_tags(metadata)
            self._registry.update_draft(rule_id, user_email, user_metadata=metadata)
            self._registry.submit(rule_id, user_email)
            approved = self._registry.approve(rule_id, user_email)
            logger.info("Tightened card rule %s -> v%s", rule_id, getattr(approved, "version", "?"))
        except Exception as exc:
            # Broad except by design (see the BLE001 policy block in
            # pyproject.toml): the mid-history version bump is a best-effort
            # story beat, so any failure is logged and skipped rather than
            # aborting the seed's trend build.
            logger.warning("Skipped card-rule version bump on %s: %s", rule_id, self._sanitize(str(exc)))

    def _delete_history_after(self, cutoff_iso: str) -> None:
        """Delete ``dq_score_history`` rows appended after *cutoff_iso* (the polluting real-now appends)."""
        history_fqn = self._oltp.fqn("dq_score_history")
        self._oltp.execute(redate.build_delete_history_after_sql(history_fqn, cutoff_iso))

    def _delete_orphan_metrics(self) -> None:
        """Delete ``dq_metrics`` rows whose run has no ``dq_validation_runs`` row.

        Final backstop for the validation-gate cleanup race: a deleted gate
        run's serverless job can append a late batch of metric rows after
        :meth:`_delete_run` already saw the run clean, leaving rows with a
        ``run_id`` present in ``dq_metrics`` but absent from
        ``dq_validation_runs``. Every legitimate weekly run keeps its re-dated
        validation-run row, so this anti-join delete strips exactly those
        real-wall-clock orphan points and nothing else.
        """
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        runs_fqn = self._app_sql.fqn("dq_validation_runs")
        self._app_sql.execute(redate.build_delete_orphan_metrics_sql(metrics_fqn, runs_fqn))

    def _week_mutations(self, week: int, weeks: int) -> list[str]:
        """Flatten every table's per-week mutation statements for *week*."""
        stmts: list[str] = []
        for table in manifest.TABLES:
            stmts.extend(datagen.build_mutation_sql(table.name, week, weeks, self._catalog, self._schema))
        return stmts

    def _redate_run(self, run_id: str, target_iso: str) -> None:
        """Shift a run's ``dq_metrics`` and ``dq_validation_runs`` timestamps to *target_iso*.

        The runner writes the terminal ``dq_validation_runs`` (SUCCESS) row
        BEFORE it writes the run's ``dq_metrics`` rows (see the task runner:
        ``result_row.writeTo(...).append()`` precedes ``_persist_observed_metrics``).
        :meth:`_wait_for_run` polls only ``dq_validation_runs``, so it can return
        the instant the terminal row lands — while the metrics rows for this
        run_id do not yet exist. Re-dating ``dq_metrics`` at that moment would
        match ZERO rows, leaving the week's metrics stuck at real wall-clock and
        producing an isolated disconnected 'now' point in the Score-by-Severity
        chart (the symptom this fixes). So before re-dating we WAIT for the
        metrics rows to exist, and if they never appear we log a loud demo-layer
        warning rather than silently skipping the re-date.
        """
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        runs_fqn = self._app_sql.fqn("dq_validation_runs")
        # A run writes SEVERAL ``dq_metrics`` rows that can trickle in over a few
        # seconds AFTER the terminal ``dq_validation_runs`` row that
        # :meth:`_wait_for_run` gates on. So re-date, then re-check for any row of
        # this run_id still off the target instant, and re-date again until none
        # remain (or a bounded deadline). This catches metric rows that landed
        # after the first UPDATE — otherwise they stay at real wall-clock and
        # orphan the week's dimension/severity point (those charts read
        # ``dq_metrics.run_time`` directly). Matches dqlake, where one UPDATE on a
        # single fact table suffices.
        deadline = time.monotonic() + _METRICS_TIMEOUT_SECONDS
        while True:
            self._wait_for_metrics(run_id)
            self._app_sql.execute(redate.build_redate_metrics_sql(metrics_fqn, run_id, target_iso))
            self._app_sql.execute(redate.build_redate_runs_sql(runs_fqn, run_id, target_iso))
            if not self._metrics_off_target(run_id, target_iso):
                return
            if time.monotonic() >= deadline:
                logger.warning(
                    "Demo re-date: run %s still has dq_metrics rows off the target instant after %ss; "
                    "a stray trend point may remain.",
                    self._sanitize(run_id),
                    _METRICS_TIMEOUT_SECONDS,
                )
                return
            time.sleep(_METRICS_POLL_SECONDS)

    def _metrics_off_target(self, run_id: str, target_iso: str) -> bool:
        """Return True if any ``dq_metrics`` row for *run_id* is not at *target_iso*.

        Used by :meth:`_redate_run` to detect metric rows that arrived after the
        re-date UPDATE (so they are still at real wall-clock and would orphan the
        week's trend point). ``iso`` emits whole-second instants, which cast back
        to string exactly, so the string comparison is precise.
        """
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        rows = self._app_sql.query_dicts(
            f"SELECT 1 FROM {metrics_fqn} "  # noqa: S608
            f"WHERE run_id = '{escape_sql_string(run_id)}' "
            f"AND CAST(run_time AS STRING) <> '{escape_sql_string(target_iso)}' LIMIT 1"
        )
        return bool(rows)

    def _wait_for_metrics(self, run_id: str) -> bool:
        """Poll ``dq_metrics`` until at least one row exists for *run_id*; return whether it appeared.

        Closes the write-order gap between the terminal ``dq_validation_runs``
        row (which :meth:`_wait_for_run` gates on) and the later ``dq_metrics``
        write, guaranteeing every week's run rows are present before the re-date
        UPDATE runs. Returns ``True`` as soon as a row is seen, ``False`` if the
        bounded deadline elapses first (the caller logs that loudly).
        """
        metrics_fqn = self._app_sql.fqn("dq_metrics")
        deadline = time.monotonic() + _METRICS_TIMEOUT_SECONDS
        while True:
            rows = self._app_sql.query_dicts(
                f"SELECT run_id FROM {metrics_fqn} "  # noqa: S608
                f"WHERE run_id = '{escape_sql_string(run_id)}' LIMIT 1"
            )
            if rows:
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(_METRICS_POLL_SECONDS)

    def _redate_history(self, scope_type: str, scope_key: str, target_iso: str) -> None:
        """Re-date the most recently appended ``dq_score_history`` row of a scope to *target_iso*."""
        history_fqn = self._oltp.fqn("dq_score_history")
        self._oltp.execute(redate.build_redate_latest_history_sql(history_fqn, scope_type, scope_key, target_iso))

    @staticmethod
    def _week_instant(now: datetime, week: int, weeks: int) -> datetime:
        """Return the (irregularly spaced) instant for *week*; the final week is ``now - 30min``.

        Reproduces dqlake's ``seed_demo.py`` weekly cadence EXACTLY (the
        ``GAP_DAYS`` / ``HOURS`` / ``week_ts`` block): irregular per-step day
        gaps, a varied hour-of-day, and a per-week minute offset, laid oldest-
        first from *now* going back. The final week (``week == weeks - 1``) is
        dqlake's ``final_instant`` — ``now - 30 minutes`` — not exactly *now*, so
        the newest point reads as a real recent run rather than a wall-clock
        artifact. Deterministic: every component is read from fixed lists (wrapped
        by modulo for any week count), never randomised.

        The cumulative back-step for *week* is ``sum(GAP_DAYS[j] for j in
        range(weeks - 1 - week))`` — the same ``days_ago`` dqlake builds by
        accumulating gaps oldest-first — so the points monotonically approach
        ``now``.

        Args:
            now: the shared "now" instant; the final week resolves to ``now - 30min``.
            week: the zero-based week index.
            weeks: the total number of weeks in the trend.

        Returns:
            The instant for *week*, strictly at or before *now*.
        """
        # dqlake's exact fixed cadence lists (seed_demo.py:1264-1265).
        gap_days = (11, 4, 9, 14, 6, 3, 12, 8, 5, 13, 7, 10)
        hours = (9, 14, 6, 19, 11, 2, 16, 22, 8, 13, 4, 20)
        if week >= weeks - 1:
            # dqlake's final_instant: the newest run is a single recent instant.
            return now - timedelta(minutes=30)
        # days_ago[week] = sum of the gaps between this week and the final week,
        # matching dqlake's oldest-first accumulation.
        days_ago = sum(gap_days[j % len(gap_days)] for j in range(weeks - 1 - week))
        return now - timedelta(days=days_ago, hours=hours[week % len(hours)], minutes=(week * 17) % 60)

    def _wait_for_run(self, run_id: str) -> str:
        """Poll ``dq_validation_runs`` until the run is terminal; return its final status.

        ``dq_validation_runs`` holds TWO rows per run_id: an app-written RUNNING
        placeholder inserted at submit time, and a runner-appended terminal row
        (``SUCCESS`` / ``FAILED`` / ``CANCELED``) once the Job finishes. The poll
        therefore asks directly for a TERMINAL row for this run_id — scanning ALL
        rows via a ``status IN (...)`` filter — rather than reading ``rows[0]`` of
        an unordered result set. Reading ``rows[0]`` (as an earlier version did)
        could latch onto the stale RUNNING placeholder even after the terminal
        row existed, timing out a run that had actually completed.

        A returned terminal row's status is returned (so a FAILED/CANCELED run is
        surfaced to the caller); an empty result means still-running and the loop
        keeps polling until the deadline.
        """
        runs_fqn = self._app_sql.fqn("dq_validation_runs")
        in_list = ", ".join(f"'{escape_sql_string(state)}'" for state in _TERMINAL_RUN_STATES)
        deadline = time.monotonic() + _RUN_TIMEOUT_SECONDS
        while True:
            rows = self._app_sql.query_dicts(
                f"SELECT status FROM {runs_fqn} "  # noqa: S608
                f"WHERE run_id = '{escape_sql_string(run_id)}' AND status IN ({in_list}) LIMIT 1"
            )
            status = rows[0].get("status") if rows else None
            if status in _TERMINAL_RUN_STATES:
                return status or "FAILED"
            if time.monotonic() >= deadline:
                raise RuntimeError(f"Timed out waiting for run {self._sanitize(run_id)} to finish")
            time.sleep(_RUN_POLL_SECONDS)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _table_fqn(self, table: str) -> str:
        return f"{self._catalog}.{self._schema}.{table}"

    def _table_fqns(self) -> list[str]:
        return [self._table_fqn(t.name) for t in manifest.TABLES]

    def _set_status(self, state: str, phase: str, message: str, user_email: str) -> None:
        self._status.set(
            DemoStatus(
                state=state,
                phase=phase,
                message=self._sanitize(message),
                started_at=self._started_at,
                updated_at=self._now_iso(),
            ),
            user_email=user_email,
        )

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _sanitize(text: str) -> str:
        """Strip newlines/carriage returns to prevent log/status injection (CWE-117)."""
        return text.replace("\n", " ").replace("\r", " ").strip()

    @staticmethod
    def _safe_int(value: object) -> int:
        try:
            return int(float(str(value)))
        except (ValueError, TypeError):
            return 0
