"""Lakebase (Postgres) migration runner for DQX Studio OLTP tables.

The OLTP subset of the schema (rules catalog, app settings, RBAC,
comments, schedule configs, scheduler bookkeeping) lives in Lakebase
Postgres. Append-mostly
analytical tables (``dq_validation_runs``, ``dq_profiling_results``,
``dq_metrics``, ``dq_quarantine_records``) stay in Delta because they
are written by the Spark task runner.

The runner mirrors :class:`backend.migrations.MigrationRunner` so the
operational story (versioned, idempotent, recorded in a
``dq_migrations`` meta table) is identical regardless of backend.

Schema mapping highlights
-------------------------
- Delta ``VARIANT`` (``check``, future blob columns) → Postgres
  ``JSONB``.  Both store JSON natively with predicate pushdown; JSONB
  also supports GIN indexes for low-latency lookups.
- Delta ``TIMESTAMP`` → Postgres ``TIMESTAMPTZ``.  Postgres'
  timezone-naive ``TIMESTAMP`` would silently drop offsets and break
  cross-region debugging.
- Delta ``BIGINT`` / ``INT`` / ``DOUBLE`` → ``BIGINT`` / ``INT`` /
  ``DOUBLE PRECISION`` respectively.
- Delta ``CLUSTER BY`` is not exposed; Postgres uses indexes
  declaratively where the access pattern justifies them.  Each table
  gets the small set of indexes the FastAPI services actually need.

Baseline plus additive upgrades
-------------------------------
v1 creates every OLTP table at its final shape, so a fresh install
reads the whole schema in one place.  A column added later is written
into the v1 ``CREATE TABLE`` **and** appended as a later
:class:`PgMigration` of ``ALTER TABLE ... ADD COLUMN IF NOT EXISTS``
statements.

The ALTER is what upgrades an existing deployment: its ``dq_migrations``
table already records v1 as applied, so an edited baseline alone is
skipped and the new column never appears.  On a fresh install the ALTER
is a no-op because v1 already created the column.  Keep later
migrations additive so the baseline stays the single description of the
schema that existed at v1: ``ADD COLUMN IF NOT EXISTS`` for baseline
tables, plus brand-new feature tables (``CREATE TABLE IF NOT EXISTS``,
their ``CREATE INDEX IF NOT EXISTS`` indexes and idempotent
``INSERT ... ON CONFLICT DO NOTHING`` seed rows) that live only in the
migration which introduces them.
"""

import logging
import re
from collections.abc import Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Any, Protocol

# Import directly from the psycopg-free helpers module — NOT from
# :mod:`..pg_executor`, which would transitively pull in :mod:`psycopg`
# at module load. The migration runner itself only needs the trust-
# boundary wrappers; deferring the heavy psycopg import to the
# executor's own users keeps this module importable in Delta-only
# environments (e.g. the dqx-library integration test rig).
from databricks_labs_dqx_app.backend.pg_cursor_helpers import run_parameterized_sql, run_trusted_sql
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol
from databricks_labs_dqx_app.backend.rule_enums import RuleSource, RuleStatus

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Migration protocol — extends the shared :class:`OltpExecutorProtocol`
# rather than re-declaring ``schema`` / ``q`` / ``execute`` / ``query``
# fresh. Keeps the executor surface single-sourced so a future addition
# to the OLTP contract (e.g. a new ``upsert_*`` variant) doesn't drift
# between callers.
#
# The migration runner needs ONE thing beyond the OLTP contract: a raw
# :meth:`connection` context manager so it can wrap multiple DDL
# statements + the meta-table INSERT in a single Postgres transaction
# (the auto-committing :meth:`OltpExecutorProtocol.execute` would split
# them across separate transactions and leave the meta row out of sync
# on partial failure). Only :class:`PgExecutor` exposes that today —
# Delta runs through its own :class:`MigrationRunner` because Spark SQL
# DDL is not transactional anyway.
# ---------------------------------------------------------------------------


class _Executor(OltpExecutorProtocol, Protocol):
    """OLTP executor with transactional ``connection()`` access.

    Structurally satisfied only by :class:`backend.pg_executor.PgExecutor`
    (and matching test doubles). The return type of :meth:`connection`
    is typed loosely as ``AbstractContextManager[Any]`` so this Protocol
    stays free of a psycopg dependency — Delta-only deployments can
    import this module without dragging psycopg into the graph.
    """

    def connection(self) -> AbstractContextManager[Any]: ...


@dataclass(frozen=True)
class PgMigration:
    version: int
    description: str
    sql: str


# ``{schema}`` is substituted at apply-time so a single migration list
# can be re-targeted for tests/dev/prod without copy-paste.
_S = "{schema}"

# dq_data_product_versions — a collection as approved at each version (name,
# description, owner, members and their pins), so View changes can compare
# versions. Shared by the baseline and v6, so an upgraded install gets exactly
# the table a fresh install creates.
_DATA_PRODUCT_VERSIONS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {_S}.dq_data_product_versions ("
    "  id          TEXT PRIMARY KEY,"
    "  product_id  TEXT NOT NULL,"
    "  version     INTEGER NOT NULL,"
    "  state_json  JSONB NOT NULL,"
    "  created_by  TEXT,"
    "  created_at  TIMESTAMPTZ,"
    "  CONSTRAINT uq_dq_data_product_versions_product_version "
    "    UNIQUE (product_id, version)"
    ");"
    "CREATE INDEX IF NOT EXISTS idx_dq_data_product_versions_product_id "
    f"  ON {_S}.dq_data_product_versions (product_id);"
)

# dq_lifecycle_history — one append-only audit trail for the review lifecycle of
# registry rules, monitored tables and collections (create, edits, submit /
# approve / reject / withdraw, deprecate / reinstate, delete). Every kind is
# written and read the same way, keyed by (object_type, object_id), so a
# lifecycle step means the same thing whichever object it's about.
# ``details`` describes what changed (a rule's definition, an applied rule, a
# member); ``snapshot`` is the object's whole state after the step (a table's
# rendered checks, a collection's settings and members, a rule's definition),
# so any step can be compared with the one before it. Frozen approved versions
# stay in the per-kind ``*_versions`` tables.
# ``is_automatic`` marks a step the app took on the actor's behalf (an
# auto-approval). Shared by the baseline and v6.
_LIFECYCLE_HISTORY_DDL = (
    f"CREATE TABLE IF NOT EXISTS {_S}.dq_lifecycle_history ("
    "  history_id   BIGSERIAL PRIMARY KEY,"
    "  object_type  TEXT NOT NULL,"
    "  object_id    TEXT NOT NULL,"
    "  action       TEXT NOT NULL,"
    "  prev_status  TEXT,"
    "  new_status   TEXT,"
    "  version      INTEGER,"
    "  details      JSONB,"
    "  snapshot     JSONB,"
    "  rationale    TEXT,"
    "  changed_by   TEXT,"
    "  is_automatic BOOLEAN NOT NULL DEFAULT FALSE,"
    "  changed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),"
    "  CONSTRAINT chk_dq_lifecycle_history_object_type "
    "    CHECK (object_type IN ('registry_rule','monitored_table','data_product'))"
    ");"
    "CREATE INDEX IF NOT EXISTS idx_dq_lifecycle_history_object "
    f"  ON {_S}.dq_lifecycle_history (object_type, object_id, changed_at DESC);"
)

# v6 moves the registry-rule trail from ``dq_rules_history`` into
# ``dq_lifecycle_history`` and drops it. Its action names are translated once
# here: ``status:<new>`` becomes the step it was, and a ``status:approved`` that
# left review is a rejection when it carries a note (a withdrawal never did).
# Legacy reject() also allowed a NULL rationale, producing the same row shape as
# revoke(). Those note-less rows can't be told apart (approvers can withdraw too,
# so comparing actors doesn't work), so they migrate as a neutral ``return``.
# The legacy table is created first (a no-op on an upgrade) so the copy also
# runs on a fresh install, which never has it.
_AUTO_SUFFIX_SQL = "' (auto)'"
_RULES_HISTORY_TO_LIFECYCLE_HISTORY = (
    f"CREATE TABLE IF NOT EXISTS {_S}.dq_rules_history ("
    "  history_id    BIGSERIAL PRIMARY KEY,"
    "  rule_id       TEXT,"
    "  definition    JSONB,"
    "  version       INTEGER,"
    "  action        TEXT NOT NULL,"
    "  prev_status   TEXT,"
    "  new_status    TEXT,"
    "  rationale     TEXT,"
    "  changed_by    TEXT,"
    "  changed_at    TIMESTAMPTZ"
    ");"
    f"INSERT INTO {_S}.dq_lifecycle_history "
    "(object_type, object_id, action, prev_status, new_status, version, details, rationale, "
    "changed_by, is_automatic, changed_at) "
    "SELECT 'registry_rule', rule_id, "
    "CASE"
    " WHEN action IN ('create', 'seed') THEN 'create'"
    " WHEN action = 'revoke' THEN 'withdraw'"
    " WHEN action = 'status:pending_approval' THEN 'submit'"
    " WHEN action = 'status:rejected' THEN 'reject'"
    " WHEN action = 'status:deprecated' THEN 'deprecate'"
    " WHEN action = 'status:draft' THEN 'withdraw'"
    " WHEN action = 'status:approved' AND prev_status = 'pending_approval'"
    "  THEN CASE WHEN COALESCE(rationale, '') <> '' THEN 'reject' ELSE 'return' END"
    " WHEN action = 'status:approved' AND prev_status = 'deprecated' THEN 'reinstate'"
    " ELSE action END, "
    "prev_status, new_status, version, "
    "CASE WHEN definition IS NULL THEN NULL ELSE jsonb_build_object('definition', definition) END, "
    "rationale, "
    f"CASE WHEN right(changed_by, 7) = {_AUTO_SUFFIX_SQL} THEN left(changed_by, length(changed_by) - 7) "
    "ELSE changed_by END, "
    f"COALESCE(right(changed_by, 7) = {_AUTO_SUFFIX_SQL}, FALSE), "
    "COALESCE(changed_at, now()) "
    f"FROM {_S}.dq_rules_history WHERE rule_id IS NOT NULL ORDER BY history_id;"
    f"DROP TABLE IF EXISTS {_S}.dq_rules_history;"
)


PG_MIGRATIONS: list[PgMigration] = [
    PgMigration(
        version=1,
        description=(
            "Lakebase OLTP baseline (app settings, rules registry, monitored tables, "
            "data products, RBAC, object grants, scores)"
        ),
        sql=(
            # ----------------------------------------------------------
            # dq_app_settings — single-row-per-key KV store.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_app_settings ("
            "  setting_key   TEXT PRIMARY KEY,"
            "  setting_value TEXT,"
            "  updated_at    TIMESTAMPTZ,"
            "  updated_by    TEXT"
            ");"
            # ----------------------------------------------------------
            # dq_resolved_rules — active (resolved) per-table rule catalog.
            # Renamed from ``dq_quality_rules`` so the name is not confused
            # with the table-agnostic registry ``dq_rules``: these are the
            # rules resolved/materialized against a concrete ``table_fqn``.
            # ``registry_rule_id``/``registry_version``/``applied_rule_id``
            # are Rules Registry provenance columns: when a row was
            # materialized from a Rules Registry application, they point
            # back at the source ``dq_rules`` row, the published version
            # substituted, and the ``dq_applied_rules`` link — all NULL for
            # rules authored directly against a table (unchanged legacy
            # path). ``source='registry'`` marks a materialized row (Phase
            # 3C ``Materializer``); the runner ignores ``source`` entirely
            # so this is purely provenance for the UI/audit trail.
            # ``rule_fingerprint`` is the dqx-core per-rule SHA-256
            # (``compute_rule_fingerprint``) written by every writer; it
            # powers the ``dq_rules_core`` compatibility view (below) so
            # external pipelines can load these rules with the standard
            # ``DQEngine.load_checks``.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_resolved_rules ("
            "  rule_id           TEXT PRIMARY KEY,"
            "  table_fqn         TEXT NOT NULL,"
            '  "check"           JSONB NOT NULL,'
            "  version           INTEGER NOT NULL,"
            "  status            TEXT NOT NULL,"
            "  source            TEXT NOT NULL,"
            "  registry_rule_id  TEXT,"
            "  registry_version  INTEGER,"
            "  applied_rule_id   TEXT,"
            # NOT NULL: every writer (RulesCatalogService.save/update_rule,
            # Materializer) sets this via compute_rule_fingerprint. Enforcing it
            # keeps the dq_rules_core set-fingerprint aggregation exact — a NULL
            # would be silently skipped by string_agg and weaken uniqueness.
            "  rule_fingerprint  TEXT NOT NULL,"
            "  created_by TEXT,"
            "  created_at TIMESTAMPTZ,"
            "  updated_by TEXT,"
            "  updated_at TIMESTAMPTZ,"
            "  CONSTRAINT chk_dq_resolved_rules_status "
            f"    CHECK (status IN ({RuleStatus.sql_in_list()})),"
            "  CONSTRAINT chk_dq_resolved_rules_source "
            f"    CHECK (source IN ({RuleSource.sql_in_list()}))"
            ");"
            # Two read-paths dominate: by table_fqn (rules-list page) and
            # by status filter (review queue). One composite index covers
            # both since Postgres can use a leading-column-only scan.
            f"CREATE INDEX IF NOT EXISTS idx_dq_resolved_rules_table_status "
            f"  ON {_S}.dq_resolved_rules (table_fqn, status);"
            # ----------------------------------------------------------
            # dq_resolved_rules_history — append-only audit trail.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_resolved_rules_history ("
            "  history_id  BIGSERIAL PRIMARY KEY,"
            "  rule_id     TEXT,"
            "  table_fqn   TEXT NOT NULL,"
            '  "check"     JSONB,'
            "  version     INTEGER,"
            "  source      TEXT,"
            "  action      TEXT NOT NULL,"
            "  prev_status TEXT,"
            "  new_status  TEXT,"
            "  changed_by  TEXT,"
            "  changed_at  TIMESTAMPTZ"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_resolved_rules_history_rule_changed_at "
            f"  ON {_S}.dq_resolved_rules_history (rule_id, changed_at DESC);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_resolved_rules_history_table_changed_at "
            f"  ON {_S}.dq_resolved_rules_history (table_fqn, changed_at DESC);"
            # ----------------------------------------------------------
            # dq_role_mappings — RBAC.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_role_mappings ("
            "  role       TEXT NOT NULL,"
            "  group_name TEXT NOT NULL,"
            "  created_by TEXT,"
            "  created_at TIMESTAMPTZ,"
            "  updated_by TEXT,"
            "  updated_at TIMESTAMPTZ,"
            "  PRIMARY KEY (role, group_name),"
            "  CONSTRAINT chk_dq_role_mappings_role "
            "    CHECK (role IN ('admin','rule_approver','rule_author','viewer','runner'))"
            ");"
            # ----------------------------------------------------------
            # dq_comments — per-entity comment threads.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_comments ("
            "  comment_id  TEXT PRIMARY KEY,"
            "  entity_type TEXT NOT NULL,"
            "  entity_id   TEXT NOT NULL,"
            "  user_email  TEXT NOT NULL,"
            "  comment     TEXT NOT NULL,"
            "  created_at  TIMESTAMPTZ,"
            "  CONSTRAINT chk_dq_comments_entity_type "
            "    CHECK (entity_type IN ('run','rule'))"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_comments_entity_created_at "
            f"  ON {_S}.dq_comments (entity_type, entity_id, created_at DESC);"
            # ----------------------------------------------------------
            # dq_schedule_runs — last/next-run pointer per schedule.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_schedule_runs ("
            "  schedule_name TEXT PRIMARY KEY,"
            "  last_run_at   TIMESTAMPTZ,"
            "  next_run_at   TIMESTAMPTZ,"
            "  last_run_id   TEXT,"
            "  status        TEXT,"
            "  updated_at    TIMESTAMPTZ,"
            # Pause is its own flag, not a status: the scheduler rewrites
            # ``status`` after every firing, which would silently undo a pause
            # issued mid-run, and resuming would erase the last run's outcome.
            "  paused        BOOLEAN NOT NULL DEFAULT FALSE,"
            "  CONSTRAINT chk_dq_schedule_runs_status "
            "    CHECK (status IS NULL OR status IN "
            "      ('pending','success','partial_failure','failed','skipped'))"
            ");"
            # The scheduler loop polls "next_run_at <= now() AND status
            # IS NOT 'pending'" every tick; a btree index on
            # next_run_at keeps that scan cheap as the schedule list
            # grows.
            f"CREATE INDEX IF NOT EXISTS idx_dq_schedule_runs_next_run_at "
            f"  ON {_S}.dq_schedule_runs (next_run_at);"
            # ----------------------------------------------------------
            # dq_schedule_configs — live config per schedule.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_schedule_configs ("
            "  schedule_name TEXT PRIMARY KEY,"
            "  config_json   TEXT NOT NULL,"
            "  version       INTEGER NOT NULL,"
            "  created_by    TEXT,"
            "  created_at    TIMESTAMPTZ,"
            "  updated_by    TEXT,"
            "  updated_at    TIMESTAMPTZ"
            ");"
            # ----------------------------------------------------------
            # dq_schedule_configs_history — append-only audit trail.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_schedule_configs_history ("
            "  history_id    BIGSERIAL PRIMARY KEY,"
            "  schedule_name TEXT NOT NULL,"
            "  config_json   TEXT,"
            "  version       INTEGER,"
            "  action        TEXT NOT NULL,"
            "  changed_by    TEXT,"
            "  changed_at    TIMESTAMPTZ"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_schedule_configs_history_schedule_changed_at "
            f"  ON {_S}.dq_schedule_configs_history (schedule_name, changed_at DESC);"
            # ----------------------------------------------------------
            # dq_rules — Rules Registry: table-agnostic, versioned rule
            # templates (the authoring/governance layer). Descriptive
            # metadata (name, description, dimension, severity) is NOT
            # a column — it lives as reserved TAG keys inside
            # ``user_metadata`` (see ``label_definitions``/Phase 1),
            # same as arbitrary free-text tags. ``rule_id`` is a
            # hex-string id generated in Python (``uuid4().hex[:16]``,
            # matching ``dq_resolved_rules.rule_id`` / ``dq_comments.comment_id``)
            # stored as TEXT rather than the native ``UUID`` type, so all
            # entity ids share one representation across the schema.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_rules ("
            "  rule_id       TEXT PRIMARY KEY,"
            "  mode          TEXT NOT NULL,"
            "  status        TEXT NOT NULL,"
            "  version       INTEGER NOT NULL DEFAULT 0,"
            "  polarity      TEXT,"
            "  author_kind   TEXT,"
            "  definition    JSONB NOT NULL,"
            "  user_metadata JSONB,"
            "  fingerprint   TEXT,"
            # Owning principal: ``owner`` is the workspace user/service-principal
            # identity used for permission checks, ``owner_display_name`` the
            # human-readable label the UI renders so list pages don't have to
            # resolve identities per row.
            "  owner         TEXT,"
            "  owner_display_name TEXT,"
            "  is_builtin    BOOLEAN NOT NULL DEFAULT FALSE,"
            "  source        TEXT,"
            # Change rationale: ``pending_rationale`` carries the note attached to
            # the in-flight submit-for-review, ``last_decision_rationale`` the
            # approver's/rejecter's note from the most recent decision.
            "  pending_rationale TEXT,"
            "  last_decision_rationale TEXT,"
            "  created_by    TEXT,"
            "  created_at    TIMESTAMPTZ,"
            "  updated_by    TEXT,"
            "  updated_at    TIMESTAMPTZ,"
            "  CONSTRAINT chk_dq_rules_mode "
            "    CHECK (mode IN ('dqx_native','lowcode','sql')),"
            "  CONSTRAINT chk_dq_rules_status "
            "    CHECK (status IN ('draft','pending_approval','approved','rejected','deprecated')),"
            "  CONSTRAINT chk_dq_rules_polarity "
            "    CHECK (polarity IS NULL OR polarity IN ('pass','fail'))"
            ");"
            # Three read paths dominate: the registry list filtered by
            # status (review queue), fingerprint dedup lookups on
            # create/update, and per-owner filtering.
            f"CREATE INDEX IF NOT EXISTS idx_dq_rules_status ON {_S}.dq_rules (status);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_rules_fingerprint ON {_S}.dq_rules (fingerprint);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_rules_owner ON {_S}.dq_rules (owner);"
            # ----------------------------------------------------------
            # dq_rule_versions — frozen snapshot written on every publish
            # of a ``dq_rules`` row (pinnable artifact + audit trail).
            # ``user_metadata`` here is a full frozen copy of the tags at
            # publish time, including the reserved dimension/severity keys.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_rule_versions ("
            "  id            BIGSERIAL PRIMARY KEY,"
            "  rule_id       TEXT NOT NULL,"
            "  version       INTEGER NOT NULL,"
            # ``mode`` is frozen at publish time alongside ``definition`` so an
            # in-place mode switch on the still-editable approved rule cannot
            # corrupt how the served snapshot renders.
            "  mode          TEXT,"
            "  definition    JSONB NOT NULL,"
            "  polarity      TEXT,"
            "  user_metadata JSONB,"
            "  created_by    TEXT,"
            "  created_at    TIMESTAMPTZ,"
            "  CONSTRAINT uq_dq_rule_versions_rule_version UNIQUE (rule_id, version)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_rule_versions_rule_id ON {_S}.dq_rule_versions (rule_id);"
            # ----------------------------------------------------------
            # dq_monitored_tables — Layer 2: thin binding recording that a
            # table is under active governance (see design spec §3.1/§7).
            # Profiling data itself lives in the existing
            # ``dq_profiling_results`` Delta table; this row just tracks
            # the owner + submit-for-review lifecycle (draft ->
            # pending_approval -> approved/rejected) of the binding.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_monitored_tables ("
            "  binding_id       TEXT PRIMARY KEY,"
            "  table_fqn        TEXT NOT NULL,"
            "  owner            TEXT,"
            "  owner_display_name TEXT,"
            "  status           TEXT NOT NULL,"
            # Monotonic snapshot counter bumped on every publish; frozen copies
            # live in ``dq_monitored_table_versions`` and data products pin a
            # specific value per member.
            "  version          INTEGER NOT NULL DEFAULT 0,"
            # Optional per-table schedule (P21 item 14): a 5-field POSIX cron +
            # IANA timezone. When set AND the binding is approved, the in-app
            # scheduler fires ``BindingRunService.run_binding(source='approved',
            # trigger='scheduled')`` on the cron cadence — mirroring the
            # ``dq_data_products`` schedule columns.
            "  schedule_cron    TEXT,"
            "  schedule_tz      TEXT,"
            # schedule_kind (B2-52): what a scheduled run does — profiling only,
            # DQ only, or both. NOT NULL with a default so every row carries a
            # concrete value.
            "  schedule_kind    TEXT NOT NULL DEFAULT 'dq_only',"
            # How much data a scheduled run reads: NULL or 0 = the whole table,
            # N = sample N rows.
            "  schedule_sample_size INTEGER,"
            # Incremental scans: how a scheduled run reads the table, and the
            # columns identifying a row when the table has no primary key.
            "  schedule_scan_mode TEXT NOT NULL DEFAULT 'full',"
            "  row_key_columns JSONB NOT NULL DEFAULT '[]'::jsonb,"
            "  last_profiled_at TIMESTAMPTZ,"
            # Denormalized run/profile pointers written on completion
            # (write-on-complete, T-perf) so the list/detail read paths never
            # hit the warehouse. ``last_run_at`` = newest terminal
            # ``dq_validation_runs`` created_at for this table (either trigger
            # surface); ``last_profiled_at`` = newest SUCCESS
            # ``dq_profiling_results`` created_at. Both self-heal on refresh.
            "  last_run_at      TIMESTAMPTZ,"
            "  pending_rationale TEXT,"
            "  last_decision_rationale TEXT,"
            "  created_by       TEXT,"
            "  created_at       TIMESTAMPTZ,"
            "  updated_by       TEXT,"
            "  updated_at       TIMESTAMPTZ,"
            "  CONSTRAINT uq_dq_monitored_tables_table_fqn UNIQUE (table_fqn),"
            "  CONSTRAINT chk_dq_monitored_tables_schedule_kind "
            "    CHECK (schedule_kind IN ('profiling_only','dq_only','profiling_and_dq')),"
            "  CONSTRAINT chk_dq_monitored_tables_scan_mode "
            "    CHECK (schedule_scan_mode IN ('full','incremental')),"
            "  CONSTRAINT chk_dq_monitored_tables_status "
            "    CHECK (status IN ('draft','pending_approval','approved','rejected'))"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_monitored_tables_status "
            f"  ON {_S}.dq_monitored_tables (status);"
            # ----------------------------------------------------------
            # dq_applied_rules — the LIVE LINK between a published
            # registry rule and a monitored table's column mapping.
            # ``pinned_version`` NULL means "follow latest published"
            # (auto-upgrade); a non-NULL value freezes the applied rule to
            # that ``dq_rule_versions`` snapshot. ``mapping_hash`` is a
            # deterministic hash of ``column_mapping`` (see
            # ``registry_models.compute_mapping_hash``) so the same rule
            # can be applied to the same table with two *different*
            # column mappings (e.g. checking two different columns with
            # the same rule) without violating uniqueness, while an exact
            # duplicate application is rejected. ``binding_id``/``rule_id``
            # are informal references to ``dq_monitored_tables``/
            # ``dq_rules`` (service-enforced, no FK constraint — matching
            # ``dq_rule_versions.rule_id``'s existing convention in this
            # baseline).
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_applied_rules ("
            "  id                 TEXT PRIMARY KEY,"
            "  binding_id         TEXT NOT NULL,"
            "  rule_id            TEXT NOT NULL,"
            "  pinned_version     INTEGER,"
            "  severity_override  TEXT,"
            # Per-application overrides:
            # ``row_filter`` is an optional SQL WHERE predicate scoping which rows
            # THIS rule's check validates (rendered into the DQX check's native
            # ``filter``); NULL/blank = validate every row. ``pass_threshold`` is
            # an optional percent (stored/surfaced now; run-time enforcement wired
            # later); NULL = no per-rule threshold. row_filter is free text —
            # safety is enforced in the app layer, not by a CHECK.
            "  row_filter         TEXT,"
            "  pass_threshold     INT,"
            "  column_mapping     JSONB,"
            "  user_metadata      JSONB,"
            "  mapping_hash       TEXT NOT NULL,"
            "  created_by         TEXT,"
            "  created_at         TIMESTAMPTZ,"
            "  CONSTRAINT chk_dq_applied_rules_pass_threshold "
            "    CHECK (pass_threshold IS NULL OR (pass_threshold >= 0 AND pass_threshold <= 100)),"
            "  CONSTRAINT uq_dq_applied_rules_binding_rule_mapping "
            "    UNIQUE (binding_id, rule_id, mapping_hash)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_applied_rules_binding_id "
            f"  ON {_S}.dq_applied_rules (binding_id);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_applied_rules_rule_id "
            f"  ON {_S}.dq_applied_rules (rule_id);"
            # ----------------------------------------------------------
            # dq_pending_applications — registry-rule applications staged
            # by an author and awaiting approval. On approve the row is
            # promoted into ``dq_applied_rules`` and deleted here, so the
            # table only ever holds in-flight requests.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_pending_applications ("
            "  id             TEXT PRIMARY KEY,"
            "  binding_id     TEXT NOT NULL,"
            "  rule_id        TEXT NOT NULL,"
            "  column_mapping JSONB,"
            "  created_by     TEXT,"
            "  created_at     TIMESTAMPTZ,"
            "  row_filter     TEXT,"
            "  pass_threshold INT,"
            "  tags           JSONB NOT NULL DEFAULT '{{}}'::jsonb,"
            "  CONSTRAINT uq_dq_pending_applications_binding_rule "
            "    UNIQUE (binding_id, rule_id)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_pending_applications_rule_id "
            f"  ON {_S}.dq_pending_applications (rule_id);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_pending_applications_binding_id "
            f"  ON {_S}.dq_pending_applications (binding_id);"
            # ----------------------------------------------------------
            # dq_tag_auto_suppressions — tombstones for deliberate removals
            # of rows that tag-auto-apply added. Without them the reconcile
            # pass would keep re-adding a rule the user just detached.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_tag_auto_suppressions ("
            "  binding_id     TEXT NOT NULL,"
            "  rule_id        TEXT NOT NULL,"
            "  mapping_hash   TEXT NOT NULL,"
            "  suppressed_by  TEXT,"
            "  suppressed_at  TIMESTAMPTZ,"
            "  CONSTRAINT pk_dq_tag_auto_suppressions PRIMARY KEY (binding_id, rule_id, mapping_hash)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_tag_auto_suppressions_binding_id "
            f"  ON {_S}.dq_tag_auto_suppressions (binding_id);"
            # ----------------------------------------------------------
            # dq_monitored_table_versions — immutable snapshot of a
            # binding's full state (rules + mappings + schedule) taken on
            # publish. ``state_json`` is the frozen payload a data product
            # replays when a member pins ``pinned_version``.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_monitored_table_versions ("
            "  id           TEXT PRIMARY KEY,"
            "  binding_id   TEXT NOT NULL,"
            "  version      INTEGER NOT NULL,"
            "  state_json   JSONB,"
            "  created_by   TEXT,"
            "  created_at   TIMESTAMPTZ,"
            "  refrozen_at  TIMESTAMPTZ,"
            "  CONSTRAINT uq_dq_monitored_table_versions_binding_version "
            "    UNIQUE (binding_id, version)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_monitored_table_versions_binding_id "
            f"  ON {_S}.dq_monitored_table_versions (binding_id);"
            # ----------------------------------------------------------
            # dq_data_products — a named grouping of monitored tables that
            # is reviewed, scheduled, and run as one unit. Schedule columns
            # mirror ``dq_monitored_tables`` so the scheduler treats both
            # scopes identically.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_data_products ("
            "  product_id     TEXT PRIMARY KEY,"
            "  name           TEXT NOT NULL,"
            "  description    TEXT,"
            "  owner          TEXT,"
            "  owner_display_name TEXT,"
            "  schedule_cron  TEXT,"
            "  schedule_tz    TEXT,"
            "  schedule_kind  TEXT NOT NULL DEFAULT 'dq_only',"
            # NULL or 0 = the whole table, N = sample N rows per member.
            "  schedule_sample_size INTEGER,"
            "  schedule_scan_mode TEXT NOT NULL DEFAULT 'full',"
            "  status         TEXT NOT NULL,"
            "  version        INTEGER NOT NULL DEFAULT 0,"
            "  pending_rationale TEXT,"
            "  last_decision_rationale TEXT,"
            "  created_by     TEXT,"
            "  created_at     TIMESTAMPTZ,"
            "  updated_by     TEXT,"
            "  updated_at     TIMESTAMPTZ,"
            "  CONSTRAINT uq_dq_data_products_name UNIQUE (name),"
            "  CONSTRAINT chk_dq_data_products_schedule_kind "
            "    CHECK (schedule_kind IN ('profiling_only','dq_only','profiling_and_dq')),"
            "  CONSTRAINT chk_dq_data_products_scan_mode "
            "    CHECK (schedule_scan_mode IN ('full','incremental')),"
            "  CONSTRAINT chk_dq_data_products_status "
            "    CHECK (status IN ('draft','pending_approval','approved','rejected'))"
            ");"
            # ----------------------------------------------------------
            # dq_data_product_members — membership edge. ``pinned_version``
            # NULL means "follow the binding's latest published version".
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_data_product_members ("
            "  id              TEXT PRIMARY KEY,"
            "  product_id      TEXT NOT NULL,"
            "  binding_id      TEXT NOT NULL,"
            "  pinned_version  INTEGER,"
            "  CONSTRAINT uq_dq_data_product_members_product_binding "
            "    UNIQUE (product_id, binding_id)"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_data_product_members_product_id "
            f"  ON {_S}.dq_data_product_members (product_id);" + _DATA_PRODUCT_VERSIONS_DDL + _LIFECYCLE_HISTORY_DDL +
            # ----------------------------------------------------------
            # dq_run_sets — one row per product-level run, grouping the
            # per-binding runs it fanned out into (``dq_run_set_members``).
            # ``product_id`` is nullable so an ad-hoc multi-table run can
            # be grouped without belonging to a product.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_run_sets ("
            "  run_set_id       TEXT PRIMARY KEY,"
            "  product_id       TEXT,"
            "  product_version  INTEGER,"
            "  source           TEXT NOT NULL,"
            '  "trigger"        TEXT NOT NULL,'
            "  created_by       TEXT,"
            "  created_at       TIMESTAMPTZ,"
            "  CONSTRAINT chk_dq_run_sets_source CHECK (source IN ('approved','draft')),"
            "  CONSTRAINT chk_dq_run_sets_trigger "
            "    CHECK (\"trigger\" IN ('manual','scheduled'))"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_run_sets_product_id "
            f"  ON {_S}.dq_run_sets (product_id);"
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_run_set_members ("
            "  id                TEXT PRIMARY KEY,"
            "  run_set_id        TEXT NOT NULL,"
            "  run_id            TEXT NOT NULL,"
            "  binding_id        TEXT NOT NULL,"
            "  binding_version   INTEGER"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_run_set_members_run_set_id "
            f"  ON {_S}.dq_run_set_members (run_set_id);"
            # ----------------------------------------------------------
            # dq_run_review_status — one mutable row per run that has been
            # explicitly reviewed. Runs without a row surface the configured
            # default virtually at read-time (ReviewStatusService.
            # get_effective). The allowed value list is admin-managed in
            # ``dq_app_settings.run_review_statuses``, so no CHECK here —
            # the service validates against the live list before INSERT.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_run_review_status ("
            "  run_id     TEXT PRIMARY KEY,"
            "  status     TEXT NOT NULL,"
            "  updated_by TEXT,"
            "  updated_at TIMESTAMPTZ"
            ");"
            # The Runs History page filters by status across the whole list,
            # so an index on status keeps that scan cheap as the table grows
            # alongside the run history.
            f"CREATE INDEX IF NOT EXISTS idx_dq_run_review_status_status "
            f"  ON {_S}.dq_run_review_status (status);"
            # BIGSERIAL gives a stable display order even if two changes land
            # on the same TIMESTAMPTZ (rare, but possible with bulk tooling).
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_run_review_status_history ("
            "  history_id      BIGSERIAL PRIMARY KEY,"
            "  run_id          TEXT NOT NULL,"
            "  status          TEXT NOT NULL,"
            "  previous_status TEXT,"
            "  changed_by      TEXT NOT NULL,"
            "  changed_at      TIMESTAMPTZ NOT NULL"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_run_review_status_history_run_changed_at "
            f"  ON {_S}.dq_run_review_status_history (run_id, changed_at DESC);"
            # ----------------------------------------------------------
            # dq_role_mappings_history — append-only audit trail for RBAC
            # edits, so "who granted this group admin, and when" is
            # answerable after the mapping itself is gone.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_role_mappings_history ("
            "  history_id BIGSERIAL PRIMARY KEY,"
            "  role       TEXT NOT NULL,"
            "  group_name TEXT NOT NULL,"
            "  action     TEXT NOT NULL,"
            "  changed_by TEXT,"
            "  changed_at TIMESTAMPTZ NOT NULL"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_role_mappings_history_role_group_changed_at "
            f"  ON {_S}.dq_role_mappings_history (role, group_name, changed_at DESC);"
            f"CREATE INDEX IF NOT EXISTS idx_dq_role_mappings_history_changed_at "
            f"  ON {_S}.dq_role_mappings_history (changed_at DESC);"
            # ----------------------------------------------------------
            # dq_object_grants — UC-style per-object permissions granting
            # workspace principals privileges on a rule, monitored table, or
            # data product. ``privileges`` is a comma-separated list rather
            # than one row per privilege so a grant reads and writes
            # atomically. ``inherit`` marks a grant that cascades to the
            # object's children (product -> member tables).
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_object_grants ("
            "  grant_id       TEXT PRIMARY KEY,"
            "  object_type    TEXT NOT NULL,"
            "  object_id      TEXT NOT NULL,"
            "  principal_id   TEXT NOT NULL,"
            "  principal_type TEXT NOT NULL,"
            "  principal_name TEXT,"
            "  privileges     TEXT NOT NULL,"
            "  inherit        BOOLEAN NOT NULL DEFAULT FALSE,"
            "  grantor        TEXT,"
            "  created_at     TIMESTAMPTZ,"
            "  updated_at     TIMESTAMPTZ,"
            "  CONSTRAINT uq_dq_object_grants_object_principal "
            "    UNIQUE (object_type, object_id, principal_id),"
            "  CONSTRAINT chk_dq_object_grants_object_type "
            "    CHECK (object_type IN ('registry_rule','monitored_table','data_product')),"
            "  CONSTRAINT chk_dq_object_grants_principal_type "
            "    CHECK (principal_type IN ('user','group','all'))"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_object_grants_object "
            f"  ON {_S}.dq_object_grants (object_type, object_id);"
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_object_grants_history ("
            "  history_id     BIGSERIAL PRIMARY KEY,"
            "  object_type    TEXT NOT NULL,"
            "  object_id      TEXT NOT NULL,"
            "  principal_id   TEXT NOT NULL,"
            "  principal_name TEXT,"
            "  privileges     TEXT,"
            "  inherit        BOOLEAN,"
            "  action         TEXT NOT NULL,"
            "  changed_by     TEXT,"
            "  changed_at     TIMESTAMPTZ"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_object_grants_history_object_changed_at "
            f"  ON {_S}.dq_object_grants_history (object_type, object_id, changed_at DESC);"
            # ----------------------------------------------------------
            # dq_score_cache — latest DQ score per scope, refreshed on run
            # completion so list pages and the homepage read one small row
            # instead of aggregating the warehouse. ``scope_key`` is the
            # table FQN / product id, or ``'global'`` for the workspace roll-up.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_score_cache ("
            "  scope_type    TEXT NOT NULL,"
            "  scope_key     TEXT NOT NULL,"
            "  score         DOUBLE PRECISION,"
            "  failed_tests  BIGINT,"
            "  total_tests   BIGINT,"
            "  latest_run_id TEXT,"
            "  run_time      TIMESTAMPTZ,"
            "  computed_at   TIMESTAMPTZ,"
            "  PRIMARY KEY (scope_type, scope_key),"
            "  CONSTRAINT chk_dq_score_cache_scope_type "
            "    CHECK (scope_type IN ('table','product','global'))"
            ");"
            # ----------------------------------------------------------
            # dq_score_history — append-only trend points behind the
            # homepage chart. Deliberately unconstrained on
            # (scope_type, scope_key): every run contributes a point.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_score_history ("
            "  scope_type    TEXT NOT NULL,"
            "  scope_key     TEXT NOT NULL,"
            "  score         DOUBLE PRECISION NOT NULL,"
            "  failed_tests  BIGINT,"
            "  total_tests   BIGINT,"
            "  run_time      TIMESTAMPTZ,"
            "  computed_at   TIMESTAMPTZ NOT NULL,"
            "  CONSTRAINT chk_dq_score_history_scope_type "
            "    CHECK (scope_type IN ('table','product','global'))"
            ");"
            f"CREATE INDEX IF NOT EXISTS idx_dq_score_history_scope_computed_at "
            f"  ON {_S}.dq_score_history (scope_type, scope_key, computed_at DESC);"
            # ----------------------------------------------------------
            # dq_rule_embeddings — semantic-search corpus for the registry
            # (Rules Registry Phase 4B). One row per rule, refreshed when
            # the rule's text changes; ``embedding`` is a JSON float array
            # stored as TEXT so the app stays portable across backends.
            # ----------------------------------------------------------
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_rule_embeddings ("
            "  rule_id      TEXT PRIMARY KEY,"
            "  rule_version INTEGER,"
            "  embed_text   TEXT,"
            "  embedding    TEXT,"
            "  model        TEXT,"
            "  updated_at   TIMESTAMPTZ"
            ");"
            # dq_rules_core — dqx-core-compatible READ view over the
            # APPROVED rules in ``dq_resolved_rules``. It reshapes Studio's
            # storage into exactly the columns dqx-core's
            # ``LakebaseChecksStorageHandler`` reads, so external pipelines
            # can load Studio-authored rules with the standard API:
            #
            #   engine.load_checks(LakebaseChecksStorageConfig(
            #       location="<cat>.{schema}.dq_rules_core",
            #       instance_name="<lakebase-instance>",
            #       run_config_name="<table_fqn>"))
            #
            # Column mapping: ``run_config_name`` <- ``table_fqn``; ``check``
            # <- the INNER ``{{function, arguments, for_each_column}}`` object
            # (Studio packs the whole rule into the ``"check"`` JSONB, dqx-core
            # wants only the inner check); name/criticality/filter/
            # user_metadata/message_expr are read out of that blob.
            #
            # ``rule_set_fingerprint`` is computed here (not stored) as a
            # GROUP BY over each table's approved rows, so every row of a
            # ``table_fqn`` shares one value — which is what the loader needs
            # to select "the latest rule set" and return the whole set. It
            # reproduces dqx-core's ``compute_rule_set_fingerprint``
            # (sha256 of the JSON array of sorted per-rule fingerprints) over
            # the stored ``rule_fingerprint`` values. For rule sets that
            # contain a ``for_each_column`` check the value may differ from a
            # core computation that expands the fan-out first — this only
            # affects the informational fingerprint, never which rules load.
            # ----------------------------------------------------------
            f"CREATE OR REPLACE VIEW {_S}.dq_rules_core AS "
            "WITH approved AS ("
            '  SELECT rule_id, table_fqn, "check", rule_fingerprint, created_at '
            f"  FROM {_S}.dq_resolved_rules WHERE status = 'approved'"
            "), set_fp AS ("
            "  SELECT table_fqn, encode(sha256(convert_to("
            # COLLATE "C" forces codepoint ordering so the hash byte-matches
            # dqx-core's compute_rule_set_fingerprint (Python sorts by codepoint),
            # independent of the database's default collation.
            "    '[' || string_agg('\"' || rule_fingerprint || '\"', ', ' ORDER BY rule_fingerprint COLLATE \"C\") || ']',"
            "    'UTF8')), 'hex') AS rule_set_fingerprint "
            "  FROM approved GROUP BY table_fqn"
            ") SELECT "
            "  a.\"check\"->>'name'                          AS name,"
            "  COALESCE(a.\"check\"->>'criticality', 'error') AS criticality,"
            '  a."check"->\'check\'                          AS "check",'
            "  a.\"check\"->>'filter'                        AS filter,"
            "  a.table_fqn                                   AS run_config_name,"
            "  a.\"check\"->'user_metadata'                  AS user_metadata,"
            "  a.\"check\"->>'message_expr'                  AS message_expr,"
            "  a.created_at                                  AS created_at,"
            "  a.rule_fingerprint                            AS rule_fingerprint,"
            "  s.rule_set_fingerprint                        AS rule_set_fingerprint "
            "FROM approved a JOIN set_fp s USING (table_fqn)"
        ),
    ),
    PgMigration(
        version=2,
        description="Schedule pause flag; row filter and pass threshold on pending applications",
        sql=(
            f"ALTER TABLE {_S}.dq_schedule_runs ADD COLUMN IF NOT EXISTS paused BOOLEAN NOT NULL DEFAULT FALSE;"
            f"ALTER TABLE {_S}.dq_pending_applications ADD COLUMN IF NOT EXISTS row_filter TEXT;"
            f"ALTER TABLE {_S}.dq_pending_applications ADD COLUMN IF NOT EXISTS pass_threshold INT;"
        ),
    ),
    PgMigration(
        version=3,
        description="Drop dq_run_configs; oversized run configs are staged in Delta",
        sql=f"DROP TABLE IF EXISTS {_S}.dq_run_configs;",
    ),
    PgMigration(
        version=4,
        description="Allow skipped status on schedule tracker rows",
        sql=(
            f"ALTER TABLE {_S}.dq_schedule_runs DROP CONSTRAINT IF EXISTS chk_dq_schedule_runs_status;"
            f"ALTER TABLE {_S}.dq_schedule_runs ADD CONSTRAINT chk_dq_schedule_runs_status "
            "CHECK (status IS NULL OR status IN "
            "('pending','success','partial_failure','failed','skipped'));"
        ),
    ),
    PgMigration(
        version=5,
        description="Saved views: named column/filter presets, stars and personal defaults",
        sql=(
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_saved_views ("
            "  id              TEXT PRIMARY KEY,"
            "  page_key        TEXT NOT NULL,"
            "  name            TEXT NOT NULL,"
            "  scope           TEXT NOT NULL CHECK (scope IN ('org','user')),"
            "  owner           TEXT,"
            "  payload         JSONB,"
            "  is_builtin      BOOLEAN NOT NULL DEFAULT FALSE,"
            "  is_org_default  BOOLEAN NOT NULL DEFAULT FALSE,"
            "  created_by      TEXT,"
            "  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),"
            "  updated_by      TEXT,"
            "  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),"
            "  CHECK ((scope = 'user') = (owner IS NOT NULL)),"
            "  CHECK (NOT is_org_default OR scope = 'org')"
            ");"
            f"CREATE UNIQUE INDEX IF NOT EXISTS uq_dq_saved_views_name "
            f"  ON {_S}.dq_saved_views (page_key, scope, COALESCE(owner, ''), lower(name));"
            f"CREATE INDEX IF NOT EXISTS idx_dq_saved_views_page "
            f"  ON {_S}.dq_saved_views (page_key);"
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_saved_view_user_state ("
            "  user_email TEXT NOT NULL,"
            f"  view_id    TEXT NOT NULL REFERENCES {_S}.dq_saved_views(id) ON DELETE CASCADE,"
            "  starred    BOOLEAN NOT NULL,"
            "  PRIMARY KEY (user_email, view_id)"
            ");"
            f"CREATE TABLE IF NOT EXISTS {_S}.dq_saved_view_defaults ("
            "  user_email TEXT NOT NULL,"
            "  page_key   TEXT NOT NULL,"
            f"  view_id    TEXT NOT NULL REFERENCES {_S}.dq_saved_views(id) ON DELETE CASCADE,"
            "  PRIMARY KEY (user_email, page_key)"
            ");"
            f"INSERT INTO {_S}.dq_saved_views "
            "(id, page_key, name, scope, owner, payload, is_builtin, is_org_default, created_by, updated_by) VALUES "
            "('builtin:monitored_tables','monitored_tables','Default','org',NULL,NULL,TRUE,FALSE,'system','system'),"
            "('builtin:registry_rules','registry_rules','Default','org',NULL,NULL,TRUE,FALSE,'system','system'),"
            "('builtin:collections','collections','Default','org',NULL,NULL,TRUE,FALSE,'system','system'),"
            "('builtin:schedules','schedules','Default','org',NULL,NULL,TRUE,FALSE,'system','system'),"
            "('builtin:global_results','global_results','Default','org',NULL,NULL,TRUE,FALSE,'system','system') "
            "ON CONFLICT (id) DO NOTHING;"
        ),
    ),
    PgMigration(
        version=6,
        description="Collection versions and one lifecycle history for rules, tables and collections",
        sql=_DATA_PRODUCT_VERSIONS_DDL + _LIFECYCLE_HISTORY_DDL + _RULES_HISTORY_TO_LIFECYCLE_HISTORY,
    ),
    PgMigration(
        version=7,
        description="Custom tags on pending applications (carried to apply on approval)",
        sql=(
            f"ALTER TABLE {_S}.dq_pending_applications "
            "ADD COLUMN IF NOT EXISTS tags JSONB NOT NULL DEFAULT '{{}}'::jsonb;"
        ),
    ),
    PgMigration(
        version=8,
        description="Incremental scans: schedule scan mode and monitored-table row key columns",
        sql=(
            f"ALTER TABLE {_S}.dq_monitored_tables "
            "ADD COLUMN IF NOT EXISTS schedule_scan_mode TEXT NOT NULL DEFAULT 'full';"
            f"ALTER TABLE {_S}.dq_monitored_tables "
            "ADD COLUMN IF NOT EXISTS row_key_columns JSONB NOT NULL DEFAULT '[]'::jsonb;"
            f"ALTER TABLE {_S}.dq_data_products "
            "ADD COLUMN IF NOT EXISTS schedule_scan_mode TEXT NOT NULL DEFAULT 'full';"
            f"ALTER TABLE {_S}.dq_monitored_tables DROP CONSTRAINT IF EXISTS chk_dq_monitored_tables_scan_mode;"
            f"ALTER TABLE {_S}.dq_monitored_tables ADD CONSTRAINT chk_dq_monitored_tables_scan_mode "
            "CHECK (schedule_scan_mode IN ('full','incremental'));"
            f"ALTER TABLE {_S}.dq_data_products DROP CONSTRAINT IF EXISTS chk_dq_data_products_scan_mode;"
            f"ALTER TABLE {_S}.dq_data_products ADD CONSTRAINT chk_dq_data_products_scan_mode "
            "CHECK (schedule_scan_mode IN ('full','incremental'));"
        ),
    ),
]


_CREATE_TABLE_RE = re.compile(r"CREATE TABLE IF NOT EXISTS \{schema\}\.([a-z_][a-z0-9_]*)")


_DROP_TABLE_RE = re.compile(r"DROP TABLE IF EXISTS \{schema\}\.([a-z_][a-z0-9_]*)")


def _created_table_names() -> tuple[str, ...]:
    """Return OLTP table names derived from the authoritative Postgres DDL.

    A table a migration drops (e.g. one it copied into another and retired)
    isn't part of the schema, even though that migration creates it first.
    """
    dropped = {name for migration in PG_MIGRATIONS for name in _DROP_TABLE_RE.findall(migration.sql)}
    names: list[str] = []
    for migration in PG_MIGRATIONS:
        for name in _CREATE_TABLE_RE.findall(migration.sql):
            if name not in names and name not in dropped:
                names.append(name)
    return tuple(names)


OLTP_TABLE_NAMES: tuple[str, ...] = _created_table_names()


_META_TABLE = f"{_S}.dq_migrations"


class PgMigrationRunner:
    """Applies pending Postgres migrations to the Lakebase OLTP schema.

    Mirrors :class:`backend.migrations.MigrationRunner` so the lifespan
    handler can call ``run_all`` against either backend with the same
    contract.  The schema is created (``CREATE SCHEMA IF NOT EXISTS``)
    so the very first deploy doesn't need a separate bootstrap step on
    the Postgres side — Lakebase is provisioned bare with just a
    ``public`` schema by default.
    """

    def __init__(
        self,
        executor: _Executor,
        *,
        migrations: Sequence[PgMigration] | None = None,
    ) -> None:
        """Construct the runner.

        Parameters
        ----------
        executor:
            Postgres executor (PgExecutor in production, a mock in unit
            tests) satisfying :class:`_Executor`.
        migrations:
            Optional migration list. Defaults to the module-level
            :data:`PG_MIGRATIONS` catalogue that production deploys
            use. Exposed as a constructor seam so tests can inject a
            deterministic fake list without monkey-patching the
            module-level constant — monkey-patching couples tests to
            an import path and creates surprise interactions when two
            tests run in the same process.
        """
        self._exec = executor
        self._schema = executor.schema
        # Pre-compute the executor-quoted schema once and feed it to
        # every DDL/DML site (templates, meta-table reference,
        # ``CREATE SCHEMA``). The Delta runner's
        # :class:`MigrationRunner` does the same with backticks; this
        # keeps the two backends symmetric and removes the previous
        # foot-gun where ``_ensure_schema`` was the only quoted site
        # while ``_meta_table`` and the migration templates raw-
        # interpolated the schema name.
        self._schema_q = executor.q(self._schema)
        self._meta_table = _META_TABLE.format(schema=self._schema_q)
        # Take a defensive tuple snapshot so callers can't mutate the
        # runner's view of the catalogue after construction.
        self._migrations: tuple[PgMigration, ...] = tuple(migrations if migrations is not None else PG_MIGRATIONS)

    def run_all(self) -> int:
        self._ensure_schema()
        self._ensure_meta_table()
        applied = self._applied_versions()
        count = 0
        for migration in self._migrations:
            if migration.version in applied:
                logger.debug(
                    "Postgres migration v%d (%s) already applied",
                    migration.version,
                    migration.description,
                )
                continue
            logger.info(
                "Applying Postgres migration v%d: %s",
                migration.version,
                migration.description,
            )
            self._apply(migration)
            count += 1
        return count

    def _ensure_schema(self) -> None:
        # ``self._schema_q`` is already the quoted form (see __init__).
        # Calling :meth:`_Executor.q` rather than hardcoding the ANSI
        # double-quote keeps the dialect contract on the executor.
        self._exec.execute(f"CREATE SCHEMA IF NOT EXISTS {self._schema_q}")

    def _ensure_meta_table(self) -> None:
        # ``self._meta_table`` already embeds the quoted schema.
        sql = (
            f"CREATE TABLE IF NOT EXISTS {self._meta_table} ("
            "  version INTEGER PRIMARY KEY,"
            "  description TEXT NOT NULL,"
            "  applied_at TIMESTAMPTZ NOT NULL"
            ")"
        )
        self._exec.execute(sql)

    def _applied_versions(self) -> set[int]:
        rows = self._exec.query(f"SELECT version FROM {self._meta_table} ORDER BY version")
        return {int(row[0]) for row in rows}

    def _apply(self, migration: PgMigration) -> None:
        """Apply *migration* atomically.

        Postgres DDL is transactional (CREATE TABLE / INDEX inside
        BEGIN/COMMIT all roll back together on error — modulo
        ``CREATE INDEX CONCURRENTLY`` which we don't use). We run every
        DDL statement in the migration **and** the ``dq_migrations``
        INSERT inside a single transaction so a half-applied migration
        can never end up with committed DDL but no version row. If any
        statement fails the whole migration rolls back and the next run
        retries cleanly from the beginning.

        Statements are still split on ``;`` and executed one at a time
        through a single cursor so an error message pinpoints the exact
        failing DDL rather than a position inside a multi-kilobyte
        compound string.
        """
        formatted = migration.sql.format(schema=self._schema_q)
        with self._exec.connection() as conn:
            with conn.cursor() as cur:
                for stmt in formatted.split(";"):
                    stmt = stmt.strip()
                    if stmt:
                        run_trusted_sql(cur, stmt)
                # Same transaction: either the whole migration lands
                # *and* its version row is recorded, or nothing does.
                #
                # The template here is trusted (``self._meta_table`` is
                # built via the executor's ``q()`` quoter at __init__),
                # but ``migration.version`` / ``migration.description``
                # are runtime values from a Python object — they MUST
                # NOT be f-string-interpolated even with manual escaping.
                # Routing them through ``run_parameterized_sql`` hands
                # the binding to psycopg / libpq, which keeps the values
                # out of the SQL string entirely. See the docstring on
                # ``backend.pg_executor.run_trusted_sql`` for the full
                # contract.
                run_parameterized_sql(
                    cur,
                    f"INSERT INTO {self._meta_table} (version, description, applied_at) "
                    "VALUES (%s, %s, CURRENT_TIMESTAMP)",
                    (migration.version, migration.description),
                )
            conn.commit()
        logger.info("Postgres migration v%d applied", migration.version)
