"""Rules Registry service (Phase 2B — registry CRUD + two-tier approval gate).

Manages the LIVE ``dq_rules`` template rows and their frozen
``dq_rule_versions`` publish snapshots, per
``docs/superpowers/specs/2026-07-02-rules-registry-design.md`` §3.1 and §5.

This is the REGISTRY gate (tier 1 of the two-tier approval model): a
table-agnostic rule definition moves ``draft -> pending_approval ->
approved (published) -> deprecated``, independent of whether/where it is
later *applied* to a monitored table (tier 2 — ``dq_applied_rules``, owned
by ``ApplyRulesService``).

Mirrors :class:`~databricks_labs_dqx_app.backend.services.rules_catalog_service.RulesCatalogService`'s
shape (status machine, history recording, dialect-portable SQL via the
executor helpers) but operates on the registry tables instead of
per-table ``dq_resolved_rules``.
"""

import json
import logging
from collections.abc import Callable, Collection, Sequence
from datetime import datetime, timezone
from typing import Any, cast, get_args
from uuid import uuid4

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.utils import is_sql_query_safe
from databricks.sdk import WorkspaceClient

from databricks_labs_dqx_app.backend.apply_time_params import validate_parameter_declarations
from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.common.permissions import ObjectType
from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint
from databricks_labs_dqx_app.backend.registry_models import (
    AuthorKind,
    Polarity,
    RegistryRule,
    RuleDefinition,
    RuleMode,
    RuleStatus,
    RuleVersion,
    get_rule_dimension,
    apply_label_defaults,
    get_rule_severity,
    missing_required_labels,
)
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.lifecycle_history import HistoryAction, LifecycleHistoryService
from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService
from databricks_labs_dqx_app.backend.services.owner_display_name_service import (
    DeferredTaskRunner,
    OwnedObject,
    canonicalize_owner,
    fill_owner_display_names_from_cache,
)
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol, WhereIn
from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string, strip_sql_line_comments

logger = logging.getLogger(__name__)


class LabelDefinitionsUnavailableError(Exception):
    """Raised when mandatory tag definitions cannot be loaded for submission."""


class MissingRequiredTagsError(ValueError):
    """Raised when a rule lacks a value for one or more mandatory tags.

    Subclasses ``ValueError`` so the submit route keeps mapping it to HTTP 400.
    """

    def __init__(self, missing: list[str]) -> None:
        self.missing = missing
        super().__init__(f"Missing required tag(s): {', '.join(missing)}. Add a value before submitting.")


class DuplicateRegistryRuleError(Exception):
    """Raised when creating a rule whose fingerprint matches a published rule
    and the caller did not set ``allow_duplicate=True``.

    The interactive create UI catches this (HTTP 409) and asks the owner to
    confirm before re-submitting with ``allow_duplicate=True``.
    """

    def __init__(self, message: str, *, existing_rule_id: str, existing_rule_name: str | None = None) -> None:
        super().__init__(message)
        self.existing_rule_id = existing_rule_id
        self.existing_rule_name = existing_rule_name


def rule_snapshot(rule: RegistryRule | RuleVersion) -> dict[str, Any]:
    """A rule's whole state as a history step or version records it: what renders its check."""
    return {
        "mode": rule.mode,
        "polarity": rule.polarity,
        "definition": rule.definition.model_dump(mode="json"),
        "user_metadata": dict(rule.user_metadata or {}),
    }


def _transition_history_action(prev_status: str, new_status: str) -> HistoryAction:
    """The lifecycle step a status transition records, when the caller doesn't name one."""
    if new_status == "pending_approval":
        return "submit"
    if new_status == "deprecated":
        return "deprecate"
    if new_status == "rejected":
        return "reject"
    if new_status == "draft":
        return "withdraw"
    if prev_status == "deprecated":
        return "reinstate"
    return "update"


class RegistryService:
    """Manages the Rules Registry (``dq_rules`` / ``dq_rule_versions``) in the OLTP store."""

    VALID_STATUSES = {"draft", "pending_approval", "approved", "rejected", "deprecated"}

    # Allowed values for the row-parsing Literal fields, derived from the
    # domain model's own Literal aliases (single source of truth) rather
    # than duplicated string sets — used by ``_parse_mode`` et al. to
    # validate raw OLTP row strings before narrowing them to the typed
    # Literal, per AGENTS.md Critical Rule #6 (no `# type: ignore`).
    _VALID_MODES: frozenset[str] = frozenset(get_args(RuleMode))
    _VALID_STATUS_VALUES: frozenset[str] = frozenset(get_args(RuleStatus))
    _VALID_POLARITIES: frozenset[str] = frozenset(get_args(Polarity))
    _VALID_AUTHOR_KINDS: frozenset[str] = frozenset(get_args(AuthorKind))

    # Slot families this app no longer understands. ``table`` slots used to
    # bind a fully-qualified table name so a cross-table rule could stay
    # workspace-portable; a rule now belongs to one table and names any joined
    # table inline in its SQL, so the family was retired from
    # :data:`SlotFamily`. ``array`` was retired the same way — ARRAY columns
    # classify as ``any``, and the one built-in that took an array column
    # (``is_not_null_and_not_empty_array``) now advertises family ``any``.
    # Rows authored before those changes still carry such slots, and they
    # are stripped at the read boundary (see ``_drop_retired_slots``) rather
    # than rejected — one legacy rule must not be able to fail the whole listing.
    _RETIRED_SLOT_FAMILIES: frozenset[str] = frozenset({"table", "array"})

    # An ``approved`` rule can be re-submitted for review (approved ->
    # pending_approval): this is how an edit-in-place REVISION of an
    # already-published rule is sent back through the approval gate to be
    # published as vN+1. While it sits in ``pending_approval`` the rule's
    # ``version`` stays N, so the FOLLOWING materializer resolution keeps
    # serving the frozen vN snapshot until approval bumps it (see
    # :meth:`approve` / ``Materializer._iter_rendered_checks``).
    VALID_TRANSITIONS: dict[str, set[str]] = {
        "draft": {"pending_approval"},
        "pending_approval": {"approved", "rejected", "draft"},
        "approved": {"deprecated", "pending_approval"},
        "rejected": set(),
        "deprecated": {"approved"},
    }

    # Statuses whose LIVE ``dq_rules`` row may be edited in place (see
    # :meth:`update_draft`). ``approved`` is editable because that is how a
    # revision is authored — the edits stay inert (the frozen vN snapshot
    # keeps serving) until the revision is submitted and re-approved as vN+1.
    # ``pending_approval`` is editable so an approver/admin can correct the
    # rule (same validation and audit trail as a draft edit) and then
    # approve; the queue still holds it until approve/reject. Authors with
    # MODIFY cannot change a pending definition — ``approve()`` freezes the
    # live row, so a post-review author edit would otherwise publish an
    # unreviewed definition. ``rejected`` / ``deprecated`` still aren't
    # editable (use "Duplicate" / undeprecate).
    EDITABLE_STATUSES: frozenset[str] = frozenset({"draft", "approved", "pending_approval"})
    _PENDING_EDITORS: frozenset[UserRole] = frozenset({UserRole.ADMIN, UserRole.RULE_APPROVER})

    def __init__(
        self,
        sql: OltpExecutorProtocol,
        permissions: PermissionsService | None = None,
        sp_ws: WorkspaceClient | None = None,
        app_settings: AppSettingsService | None = None,
        history: LifecycleHistoryService | None = None,
    ) -> None:
        self._sql = sql
        self._perms = permissions
        self._sp_ws = sp_ws
        self._app_settings = app_settings
        self._history = history or LifecycleHistoryService(sql)
        self._table = sql.fqn("dq_rules")
        self._versions_table = sql.fqn("dq_rule_versions")
        self._select_cols = self._build_select_cols()

    def _build_select_cols(self) -> str:
        definition = self._sql.select_json_text("definition")
        user_metadata = self._sql.select_json_text("user_metadata")
        created_at = self._sql.ts_text("created_at")
        updated_at = self._sql.ts_text("updated_at")
        return (
            "rule_id, mode, status, version, polarity, author_kind, "
            f"{definition} AS definition_json, {user_metadata} AS user_metadata_json, "
            f"fingerprint, owner, is_builtin, source, created_by, {created_at}, "
            f"updated_by, {updated_at}, owner_display_name, "
            f"pending_rationale, last_decision_rationale"
        )

    # ------------------------------------------------------------------
    # List / Get
    # ------------------------------------------------------------------

    def count(self) -> int:
        """Total registry rules, any status (homepage stat card)."""
        return self._sql.count(self._table)

    def fill_owner_display_names(
        self,
        objects: Sequence[OwnedObject],
        *,
        defer: DeferredTaskRunner,
        mark_unverified: Callable[[OwnedObject], None] | None = None,
    ) -> None:
        """Fill NULL ``owner_display_name`` on *objects* from cache; resolve the rest off the request path.

        Imported rules take their ``owner`` straight from the contract/YAML (an
        email) and can keep a NULL display name that renders as a raw email.
        See :func:`fill_owner_display_names_from_cache` — resolved names are
        written back to the rules table so later reads have them, and an
        explicitly-set name is never overwritten.
        """
        fill_owner_display_names_from_cache(
            objects, self._sp_ws, self._sql, self._table, defer=defer, mark_unverified=mark_unverified
        )

    def list_rules(
        self,
        status: str | None = None,
        dimension: str | None = None,
        severity: str | None = None,
        owner: str | None = None,
        tag: str | None = None,
        rule_ids: list[str] | None = None,
    ) -> list[RegistryRule]:
        """List registry rules, optionally filtered.

        ``status`` and ``owner`` are pushed down into SQL; ``dimension``,
        ``severity``, ``tag``, and ``rule_ids`` filter in Python (``dimension`` /
        ``severity`` / ``tag`` live in the ``user_metadata`` JSON blob rather
        than columns, matching how :class:`RulesCatalogService` handles
        free-text metadata; ``rule_ids`` narrows to an explicit selection —
        e.g. exporting the rows a user ticked in the overview table).
        """
        clauses: list[str] = []
        if status:
            clauses.append(f"status = '{escape_sql_string(status)}'")
        if owner:
            clauses.append(f"owner = '{escape_sql_string(owner)}'")
        sql = f"SELECT {self._select_cols} FROM {self._table}"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY updated_at DESC LIMIT 2000"
        rows = self._sql.query(sql)
        rules = [self._row_to_rule(row) for row in rows]
        if dimension:
            rules = [r for r in rules if get_rule_dimension(r.user_metadata) == dimension]
        if severity:
            rules = [r for r in rules if get_rule_severity(r.user_metadata) == severity]
        if tag:
            rules = [r for r in rules if tag in r.user_metadata]
        if rule_ids is not None:
            wanted = set(rule_ids)
            rules = [r for r in rules if r.rule_id in wanted]
        self._attach_modified(rules)
        return rules

    def _attach_modified(self, rules: list[RegistryRule]) -> None:
        """Stamp ``modified_since_publish`` on each published rule in *rules*.

        Batches ONE query over ``dq_rule_versions`` for the current snapshot
        of every rule with ``version > 0`` (matched on the exact
        ``(rule_id, version)`` pair), then compares live vs. snapshot content
        via :meth:`_compute_modified`. Unpublished rules keep the default
        ``False``.
        """
        targets = [(r.rule_id, r.version) for r in rules if r.version and r.version > 0]
        if not targets:
            return
        definition = self._sql.select_json_text("definition")
        user_metadata = self._sql.select_json_text("user_metadata")
        pairs = " OR ".join(f"(rule_id = '{escape_sql_string(rid)}' AND version = {int(ver)})" for rid, ver in targets)
        sql = (
            f"SELECT rule_id, version, {definition} AS definition_json, polarity, "
            f"{user_metadata} AS user_metadata_json, mode FROM {self._versions_table} WHERE {pairs}"  # noqa: S608
        )
        rows = self._sql.query(sql)
        snapshots: dict[str, RuleVersion] = {}
        for row in rows:
            # Pad the created_by/created_at columns the modified check ignores
            # with empty strings so the row matches ``_row_to_version``'s
            # ``list[str]`` shape (empty created_at parses to None); ``mode``
            # (row[5]) is carried through to its trailing position so a
            # mode-only edit is flagged in the list view too.
            snapshot = self._row_to_version([row[0], row[1], row[2], row[3], row[4], "", "", row[5]])
            snapshots[snapshot.rule_id] = snapshot
        for rule in rules:
            snapshot = snapshots.get(rule.rule_id)
            if snapshot is not None and snapshot.version == rule.version:
                rule.modified_since_publish = self._compute_modified(rule, snapshot)

    def get_rule(self, rule_id: str) -> RegistryRule | None:
        """Get a single registry rule (with its typed slots/params) by id."""
        return self._get(rule_id)

    def get_rule_by_fingerprint(self, fingerprint: str) -> RegistryRule | None:
        """Get the first registry rule (any status) matching *fingerprint*.

        Used by the built-in seeding path (Phase 2C) to detect whether a
        structurally-identical rule already exists before inserting a
        duplicate — unlike :meth:`_dedup_warning` (which only looks at
        *published* rules and merely warns), this is an exact-identity
        lookup used to skip re-seeding.
        """
        e_fp = escape_sql_string(fingerprint)
        sql = f"SELECT {self._select_cols} FROM {self._table} WHERE fingerprint = '{e_fp}' LIMIT 1"  # noqa: S608
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_rule(rows[0])

    def get_active_rule_by_fingerprint(self, fingerprint: str) -> RegistryRule | None:
        """Get the first ACTIVE (draft/pending_approval/approved) rule matching *fingerprint*.

        Backs the Bulk Contract Import ``skip_duplicates`` dedup: a re-import
        of the same contract must reuse an existing structurally-identical rule
        rather than mint yet another copy. ``rejected``/``deprecated`` rules are
        deliberately excluded — those were intentionally set aside, so a
        re-import is allowed to recreate the rule. When several active rules
        share the fingerprint, an ``approved`` one is preferred (it can be
        applied immediately), then ``pending_approval``, then ``draft``.
        """
        e_fp = escape_sql_string(fingerprint)
        sql = (
            f"SELECT {self._select_cols} FROM {self._table} "  # noqa: S608
            f"WHERE fingerprint = '{e_fp}' AND status IN ('draft', 'pending_approval', 'approved') "
            "ORDER BY CASE status WHEN 'approved' THEN 0 WHEN 'pending_approval' THEN 1 ELSE 2 END LIMIT 1"
        )
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_rule(rows[0])

    def compute_definition_fingerprint(
        self,
        mode: RuleMode,
        definition: RuleDefinition,
        polarity: Polarity | None = None,
    ) -> str:
        """Structural fingerprint for an unsaved (mode, definition, polarity) triple.

        Lets callers (e.g. the batch-import dedup) compute the same fingerprint
        :meth:`create_rule` would assign, without first inserting the rule.
        """
        probe = RegistryRule(
            rule_id="__fp_probe__",
            mode=mode,
            status="draft",
            version=0,
            polarity=polarity,
            definition=definition,
        )
        return compute_registry_rule_fingerprint(probe)

    def refresh_fingerprints(self) -> int:
        """Rewrite stored fingerprints that no longer match the current algorithm.

        Returns the count of rows updated. Also logs fingerprints that more than
        one active rule now shares — a rewrite can collapse previously-distinct
        rules onto the same key when the algorithm drops fields (e.g. filter).
        """
        refreshed = 0
        by_fingerprint: dict[str, list[str]] = {}
        for rule in self.list_rules():
            fingerprint = compute_registry_rule_fingerprint(rule)
            # Collision warnings cover active rules only (draft / pending / approved).
            if rule.status in ("draft", "pending_approval", "approved"):
                by_fingerprint.setdefault(fingerprint, []).append(rule.rule_id)
            if fingerprint == rule.fingerprint:
                continue
            self._sql.execute(
                f"UPDATE {self._table} SET fingerprint = '{escape_sql_string(fingerprint)}' "  # noqa: S608
                f"WHERE rule_id = '{escape_sql_string(rule.rule_id)}'"
            )
            refreshed += 1
        if refreshed:
            logger.info("Refreshed the fingerprint of %d registry rule(s)", refreshed)
        for fingerprint, rule_ids in by_fingerprint.items():
            if len(rule_ids) < 2:
                continue
            logger.warning(
                "Fingerprint %s is shared by %d active registry rule(s): %s",
                fingerprint,
                len(rule_ids),
                ", ".join(rule_ids),
            )
        return refreshed

    def get_approved_rule_by_fingerprint(self, fingerprint: str) -> RegistryRule | None:
        """Get the first ``approved`` registry rule matching *fingerprint*.

        Narrower than :meth:`get_rule_by_fingerprint` — restricted to published
        rules — so the profiling match-or-create path
        (:meth:`match_or_create_approved_rule`) reuses an existing applicable
        (approved) rule rather than a draft/rejected one that a suggestion
        couldn't apply anyway.
        """
        e_fp = escape_sql_string(fingerprint)
        sql = (
            f"SELECT {self._select_cols} FROM {self._table} "  # noqa: S608
            f"WHERE fingerprint = '{e_fp}' AND status = 'approved' LIMIT 1"
        )
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_rule(rows[0])

    def find_approved_rule_for_definition(self, definition: RuleDefinition) -> RegistryRule | None:
        """Return the existing **approved** rule structurally equal to *definition*, if any.

        Read-only: computes *definition*'s structural fingerprint and looks up an
        approved rule with it — it never creates or approves anything. Backs the
        side-effect-free profile-page suggestion listing (so an already-applied
        suggestion can be recognised without minting a registry rule) and the
        match step of :meth:`match_or_create_approved_rule`.
        """
        probe = RegistryRule(
            rule_id="__match_probe__",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=definition,
        )
        return self.get_approved_rule_by_fingerprint(compute_registry_rule_fingerprint(probe))

    def match_or_create_approved_rule(
        self,
        definition: RuleDefinition,
        user_metadata: dict[str, Any],
        user_email: str,
    ) -> tuple[RegistryRule | None, bool]:
        """Return an approved registry rule for *definition*, creating one if absent.

        The match-or-create-and-approve primitive behind the DQX-profiling
        suggestion flow (the ONLY caller authorized to auto-approve). Idempotent
        by structural fingerprint — re-running never spawns a duplicate:

        * an existing **approved** rule with the same fingerprint is reused;
        * a same-fingerprint rule that exists but is **not** approved (e.g. a
          human's in-flight draft) is left untouched — this method neither
          duplicates it nor approves someone else's work, returning
          ``(None, False)`` so the caller drops that one suggestion;
        * otherwise a new ``dqx_native`` rule is created (``source="profiling"``,
          ``author_kind="ai_assisted"``, ``created_by=user_email`` — a
          structured, auditable attribution), pushed straight through
          submit -> approve, and returned.

        Args:
            definition: The table-agnostic rule template to match or create.
            user_metadata: Reserved tags (name/description/dimension/severity)
                for a freshly created rule; ignored on a match.
            user_email: The actor whose suggest request triggered this;
                attributed as ``created_by``/``updated_by`` and in the audit log.

        Returns:
            ``(rule, created)`` — ``rule`` is the approved rule (or ``None`` when
            a non-approved duplicate blocks creation); ``created`` is ``True``
            only when a new rule was minted.

        Raises:
            UnsafeSqlQueryError: *definition*'s SQL body is unsafe (raised by
                :meth:`create_rule`).
            MissingRequiredTagsError: a mandatory tag has no default, so the
                rule could never be submitted. Checked before creating, so no
                orphan draft is left behind to block later retries.
            LabelDefinitionsUnavailableError: tag definitions could not be read.
        """
        approved = self.find_approved_rule_for_definition(definition)
        if approved is not None:
            return approved, False
        probe = RegistryRule(
            rule_id="__match_probe__",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=definition,
        )
        if self.get_rule_by_fingerprint(compute_registry_rule_fingerprint(probe)) is not None:
            # A structurally-identical rule exists but isn't approved — don't
            # duplicate it and don't auto-approve a rule this flow didn't author.
            return None, False

        label_definitions = self._get_label_definitions(None)
        user_metadata = self.with_required_tags(user_metadata, label_definitions) or {}
        rule, _warning = self.create_rule(
            mode="dqx_native",
            definition=definition,
            user_email=user_email,
            author_kind="ai_assisted",
            user_metadata=user_metadata,
            source="profiling",
        )
        self.submit(rule.rule_id, user_email, label_definitions=label_definitions)
        approved = self.approve(rule.rule_id, user_email)
        logger.info("Auto-created + approved profiling registry rule %s", approved.rule_id)
        return approved, True

    def get_version(self, rule_id: str, version: int) -> RuleVersion | None:
        """Get a specific frozen ``dq_rule_versions`` snapshot by rule id + version number.

        Unlike :meth:`get_rule_with_version` (which always returns the
        LIVE rule's *current* version), this fetches an arbitrary historical
        snapshot — used by the materializer to resolve a ``pinned_version``
        that is older than the rule's current published version.
        """
        return self._get_version(rule_id, version)

    def get_rules_many(self, rule_ids: Collection[str]) -> dict[str, RegistryRule]:
        """Resolve many rules by id in ONE ``IN (...)`` query (no per-id round-trip).

        Mirrors :meth:`get_rule` for a batch of ids — the value at each key is
        exactly what :meth:`get_rule` would return for that id. Ids with no
        ``dq_rules`` row are simply absent from the result, so callers can treat
        a missing key the same as a ``None`` from :meth:`get_rule`. Duplicate
        ids collapse to one predicate. An empty input issues no query.

        Backs list-view batching (e.g. the monitored-tables draft check-count
        pass) that must resolve the rules of many applications at once instead
        of looping :meth:`get_rule` per application.
        """
        distinct = {rid for rid in rule_ids if rid}
        if not distinct:
            return {}
        in_list = ", ".join(f"'{escape_sql_string(rid)}'" for rid in sorted(distinct))
        sql = f"SELECT {self._select_cols} FROM {self._table} WHERE rule_id IN ({in_list})"  # noqa: S608
        rows = self._sql.query(sql)
        result: dict[str, RegistryRule] = {}
        for row in rows:
            rule = self._row_to_rule(row)
            result[rule.rule_id] = rule
        return result

    def get_versions_many(self, pairs: Collection[tuple[str, int]]) -> dict[tuple[str, int], RuleVersion]:
        """Resolve many frozen version snapshots by ``(rule_id, version)`` in ONE query.

        The batch counterpart of :meth:`get_version`: the value at each
        ``(rule_id, version)`` key equals what :meth:`get_version` would return
        for that pair. Pairs with no ``dq_rule_versions`` row are absent from
        the result. Duplicate pairs collapse to one predicate; an empty input
        issues no query. Uses the same predicate-OR shape as
        :meth:`_attach_modified` / :meth:`MonitoredTableVersionService.snapshot_counts_many`.
        """
        distinct = {(rid, int(ver)) for rid, ver in pairs if rid}
        if not distinct:
            return {}
        definition = self._sql.select_json_text("definition")
        user_metadata = self._sql.select_json_text("user_metadata")
        created_at = self._sql.ts_text("created_at")
        predicates = " OR ".join(
            f"(rule_id = '{escape_sql_string(rid)}' AND version = {int(ver)})" for rid, ver in sorted(distinct)
        )
        sql = (
            f"SELECT rule_id, version, {definition} AS definition_json, polarity, "  # noqa: S608
            f"{user_metadata} AS user_metadata_json, created_by, {created_at}, mode "
            f"FROM {self._versions_table} WHERE {predicates}"
        )
        rows = self._sql.query(sql)
        result: dict[tuple[str, int], RuleVersion] = {}
        for row in rows:
            version = self._row_to_version(row)
            result[(version.rule_id, version.version)] = version
        return result

    def get_rule_with_version(self, rule_id: str) -> tuple[RegistryRule, RuleVersion | None] | None:
        """Get a registry rule plus its current published snapshot, if any.

        Also stamps ``rule.modified_since_publish`` (see
        :meth:`_compute_modified`) so the detail read path can surface the
        "Modified since vN" state without a second query.
        """
        rule = self._get(rule_id)
        if rule is None:
            return None
        if rule.version <= 0:
            return rule, None
        version = self._get_version(rule.rule_id, rule.version)
        rule.modified_since_publish = self._compute_modified(rule, version)
        return rule, version

    def list_versions(self, rule_id: str) -> list[RuleVersion]:
        """List every frozen ``dq_rule_versions`` snapshot for *rule_id*, newest first.

        Powers the rule's version-history view — the published lineage a
        owner can inspect (each row is an immutable publish snapshot with
        its own definition/tags/author/date).
        """
        definition = self._sql.select_json_text("definition")
        user_metadata = self._sql.select_json_text("user_metadata")
        created_at = self._sql.ts_text("created_at")
        e_rule_id = escape_sql_string(rule_id)
        sql = (
            f"SELECT rule_id, version, {definition} AS definition_json, polarity, "
            f"{user_metadata} AS user_metadata_json, created_by, {created_at}, mode "
            f"FROM {self._versions_table} WHERE rule_id = '{e_rule_id}' ORDER BY version DESC"  # noqa: S608
        )
        rows = self._sql.query(sql)
        return [self._row_to_version(row) for row in rows]

    @staticmethod
    def _compute_modified(rule: RegistryRule, snapshot: RuleVersion | None) -> bool:
        """Return True when *rule*'s live content differs from its current *snapshot*.

        Compares the fields a publish freezes — mode, definition (body/slots/
        parameters/error_message), polarity, and ``user_metadata`` (name/
        description/dimension/severity/free-text tags) — so a mode switch or a
        metadata-only edit (e.g. bumping severity) is flagged too, not just
        definition changes. Returns False for an unpublished rule
        (``version <= 0`` or no snapshot): a draft is not "modified since
        publish", it just isn't published yet. A ``None`` snapshot mode (legacy
        row written before mode was frozen) is not compared, so it never
        falsely flags a rule as modified.
        """
        if snapshot is None or rule.version <= 0:
            return False
        if rule.polarity != snapshot.polarity:
            return True
        if snapshot.mode is not None and rule.mode != snapshot.mode:
            return True
        if rule.definition.model_dump(mode="json") != snapshot.definition.model_dump(mode="json"):
            return True
        return (rule.user_metadata or {}) != (snapshot.user_metadata or {})

    def _get(self, rule_id: str) -> RegistryRule | None:
        e_rule_id = escape_sql_string(rule_id)
        sql = f"SELECT {self._select_cols} FROM {self._table} WHERE rule_id = '{e_rule_id}'"  # noqa: S608
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_rule(rows[0])

    def _get_version(self, rule_id: str, version: int) -> RuleVersion | None:
        definition = self._sql.select_json_text("definition")
        user_metadata = self._sql.select_json_text("user_metadata")
        created_at = self._sql.ts_text("created_at")
        e_rule_id = escape_sql_string(rule_id)
        sql = (
            f"SELECT rule_id, version, {definition} AS definition_json, polarity, "
            f"{user_metadata} AS user_metadata_json, created_by, {created_at}, mode "
            f"FROM {self._versions_table} WHERE rule_id = '{e_rule_id}' AND version = {int(version)}"  # noqa: S608
        )
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_version(rows[0])

    # ------------------------------------------------------------------
    # Create / update (draft only)
    # ------------------------------------------------------------------

    def create_rule(
        self,
        mode: RuleMode,
        definition: RuleDefinition,
        user_email: str,
        polarity: Polarity | None = None,
        author_kind: AuthorKind = "human",
        user_metadata: dict[str, Any] | None = None,
        owner: str | None = None,
        owner_display_name: str | None = None,
        source: str = "ui",
        allow_duplicate: bool = False,
    ) -> tuple[RegistryRule, str | None]:
        """Create a new draft registry rule.

        Returns ``(rule, dedup_warning)``. When a published rule shares the same
        structural fingerprint:

        * ``allow_duplicate=False`` (default, interactive create) → raises
          :class:`DuplicateRegistryRuleError` **before** insert so the UI can
          ask the owner to confirm.
        * ``allow_duplicate=True`` (batch import, seeds, profiling after an
          explicit confirm) → creates anyway and returns a non-blocking
          ``dedup_warning`` string.

        *source* records how the rule entered the registry (default ``"ui"``
        for interactive authoring; ``"profiling"`` for a rule auto-created from
        a DQX profiling suggestion) so auto-created rules stay auditable.

        Raises:
            DuplicateRegistryRuleError: A published rule shares this fingerprint
                and ``allow_duplicate`` is false.
            UnsafeSqlQueryError: *definition*'s SQL body fails
                :meth:`_validate_definition_sql_safety` — the same check
                :meth:`update_draft` applies, so an unsafe query can't be
                persisted via either the initial create or the "save as new
                draft" clone path used when editing a non-draft rule.
        """
        self._validate_definition_sql_safety(mode, definition)
        validate_parameter_declarations(definition.parameters, definition.slots)
        now = datetime.now(timezone.utc)
        # Default the owner to the creator when none was supplied, so a
        # freshly authored rule always has an accountable owner (mirrors how
        # table spaces default owner -> creator). An explicit owner from
        # the caller always wins.
        resolved_owner = owner or user_email
        # Resolve the owner's display name at write time when the caller did
        # not already supply one (the principal picker does). Best-effort — a
        # group / unresolvable owner or SCIM failure stores NULL.
        # An imported free-text owner (e.g. a mis-cased email) is replaced by
        # the matched principal's canonical identity; unmatched owners are kept.
        if owner_display_name is None:
            canonical, owner_display_name = canonicalize_owner(resolved_owner, self._sp_ws)
            resolved_owner = canonical or resolved_owner
        rule = RegistryRule(
            rule_id=uuid4().hex[:16],
            mode=mode,
            status="draft",
            version=0,
            polarity=polarity,
            author_kind=author_kind,
            definition=definition,
            user_metadata=dict(user_metadata or {}),
            owner=resolved_owner,
            owner_display_name=owner_display_name,
            is_builtin=False,
            source=source,
            created_by=user_email,
            created_at=now,
            updated_by=user_email,
            updated_at=now,
        )
        rule.fingerprint = compute_registry_rule_fingerprint(rule)
        duplicate = self._find_duplicate_published(rule)
        warning: str | None = None
        if duplicate is not None:
            from databricks_labs_dqx_app.backend.registry_models import get_rule_name

            existing_name = get_rule_name(duplicate.user_metadata) or duplicate.rule_id
            warning = (
                f"A published rule with an identical definition already exists: "
                f"'{existing_name}' (rule_id={duplicate.rule_id})."
            )
            if not allow_duplicate:
                raise DuplicateRegistryRuleError(
                    warning,
                    existing_rule_id=duplicate.rule_id,
                    existing_rule_name=existing_name if existing_name != duplicate.rule_id else None,
                )
        self._insert(rule)
        self._record_history(rule, rule.version, "create", None, "draft", user_email)
        if self._perms is not None:
            self._perms.seed_default_grants(
                ObjectType.REGISTRY_RULE.value,
                rule.rule_id,
                owner_email=user_email,
                grantor=user_email,
            )
        logger.info("Created registry rule %s (mode=%s)", rule.rule_id, rule.mode)
        return rule, warning

    def seed_builtin_rule(
        self,
        definition: RuleDefinition,
        user_metadata: dict[str, Any] | None = None,
        user_email: str = "system",
        owner: str | None = "system",
    ) -> RegistryRule:
        """Create a pre-published, ``is_builtin`` registry rule (Phase 2C seeding).

        Unlike :meth:`create_rule` (which always starts a rule at
        ``draft``/version 0), built-in DQX checks ship already published:
        the row is written directly at ``status='approved'``, ``version=1``,
        with a frozen ``dq_rule_versions`` snapshot — mirroring what
        :meth:`approve` does for a normal rule, without the draft/pending
        detour. Callers are responsible for idempotency (see
        :meth:`get_rule_by_fingerprint` and
        ``backend.builtin_rules_seed.seed_builtin_rules_if_absent``) — this
        method always inserts.
        """
        # Same SQL-safety gate as create/update — seeds are trusted today, but
        # never persist an unsafe body at status='approved'.
        self._validate_definition_sql_safety("dqx_native", definition)
        now = datetime.now(timezone.utc)
        rule = RegistryRule(
            rule_id=uuid4().hex[:16],
            mode="dqx_native",
            status="approved",
            version=1,
            polarity=None,
            author_kind="human",
            definition=definition,
            user_metadata=dict(user_metadata or {}),
            owner=owner,
            is_builtin=True,
            source="builtin",
            created_by=user_email,
            created_at=now,
            updated_by=user_email,
            updated_at=now,
        )
        rule.fingerprint = compute_registry_rule_fingerprint(rule)
        self._insert(rule)
        self._write_version_snapshot(rule, user_email)
        self._record_history(rule, rule.version, "create", None, "approved", user_email)
        logger.info("Seeded built-in registry rule %s (fingerprint=%s)", rule.rule_id, rule.fingerprint)
        return rule

    def update_draft(
        self,
        rule_id: str,
        user_email: str,
        mode: RuleMode | None = None,
        definition: RuleDefinition | None = None,
        polarity: Polarity | None = None,
        user_metadata: dict[str, Any] | None = None,
        owner: str | None = None,
        owner_display_name: str | None = None,
        author_kind: AuthorKind | None = None,
        clear_polarity: bool = False,
        editor_role: UserRole | None = None,
    ) -> RegistryRule:
        """Update a registry rule's LIVE ``dq_rules`` row in place.

        Editable statuses are :data:`EDITABLE_STATUSES` — ``draft``,
        ``approved``, and ``pending_approval`` (approvers/admins only).
        Editing a ``draft`` works exactly as before. Editing an
        ``approved`` rule is the edit-in-place REVISION path: the live
        definition/tags change but ``version`` stays N and no new
        ``dq_rule_versions`` snapshot is written, so the frozen vN snapshot
        keeps serving everywhere (materialization, draft renders, the
        suggester corpus) until the revision is submitted and re-approved as
        vN+1 (see :meth:`submit`/:meth:`approve`). The rule therefore reads as
        "Modified since vN" (:meth:`_compute_modified`) while it carries
        unpublished edits. A ``pending_approval`` rule stays in the review
        queue: an approver or admin can correct it in place (same validation
        and ``update`` history row as a draft edit) and then approve. Authors
        cannot change a pending rule even if they have MODIFY, because
        :meth:`approve` freezes the live definition. ``rejected`` /
        ``deprecated`` rules aren't editable (duplicate / undeprecate).

        *author_kind* lets an edit-in-place session re-stamp AI provenance
        (e.g. a human accepts an AI-suggested field on an otherwise
        human-authored draft, or vice versa) — omit it to leave the rule's
        existing provenance untouched.

        A *polarity* of ``None`` leaves the stored polarity unchanged unless
        *clear_polarity* is set. The editor sends an explicit null when the
        rule's check has no polarity (a native function without ``negate``),
        e.g. after switching a SQL rule to ``is_not_in_list``.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        if rule.status not in self.EDITABLE_STATUSES:
            raise ValueError(
                f"Cannot edit registry rule '{rule_id}': only {sorted(self.EDITABLE_STATUSES)} rules can be "
                f"edited (current status='{rule.status}')."
            )
        if rule.status == "pending_approval" and editor_role not in self._PENDING_EDITORS:
            raise ValueError(
                f"Cannot edit registry rule '{rule_id}': pending_approval rules can only be "
                "changed by an approver or admin."
            )
        if mode is not None:
            rule.mode = mode
        if definition is not None:
            self._validate_definition_sql_safety(rule.mode, definition)
            validate_parameter_declarations(definition.parameters, definition.slots)
            rule.definition = definition
        if polarity is not None:
            rule.polarity = polarity
        elif clear_polarity:
            rule.polarity = None
        if user_metadata is not None:
            rule.user_metadata = dict(user_metadata)
        if owner is not None:
            rule.owner = owner
            # Owner changed without an explicit display name → resolve it at
            # write time (best-effort). An explicitly-supplied name below wins.
            if owner_display_name is None:
                canonical, rule.owner_display_name = canonicalize_owner(owner, self._sp_ws)
                rule.owner = canonical or owner
        if owner_display_name is not None:
            rule.owner_display_name = owner_display_name
        if author_kind is not None:
            rule.author_kind = author_kind
        rule.fingerprint = compute_registry_rule_fingerprint(rule)
        rule.updated_by = user_email
        self._update(rule)
        self._record_history(rule, rule.version, "update", rule.status, rule.status, user_email)
        logger.info("Updated registry rule %s (status=%s)", rule.rule_id, rule.status)
        return rule

    @staticmethod
    def _validate_definition_sql_safety(mode: RuleMode, definition: RuleDefinition) -> None:
        """Reject a definition whose SQL body fails :func:`is_sql_query_safe`.

        Mirrors the exact SQL-safety check :meth:`materializer.render_check`
        already applies at materialization time — enforcing it here too
        means an unsafe SQL/lowcode predicate or query, or a ``dqx_native``
        check that routes through ``sql_query``/``sql_expression``, is
        rejected at save time rather than only surfacing later when a
        binding is materialized. Slot placeholders (``{{slot}}``) in the raw,
        un-substituted text don't affect the prohibited-statement check.

        Raises:
            UnsafeSqlQueryError: the definition's SQL body is unsafe.
        """
        body = definition.body
        candidates: list[str] = []
        if mode in ("sql", "lowcode"):
            for key in ("sql_query", "predicate"):
                value = body.get(key)
                if isinstance(value, str) and value:
                    candidates.append(value)
        elif mode == "dqx_native":
            function = body.get("function")
            if function in ("sql_query", "sql_expression"):
                arguments = body.get("arguments")
                if isinstance(arguments, dict):
                    for key in ("query", "expression"):
                        value = arguments.get(key)
                        if isinstance(value, str) and value:
                            candidates.append(value)
        for candidate in candidates:
            # Scan with comments stripped: a rule predicate may carry a leading
            # `-- explanation` block (SQL Explain, item 6) whose prose could
            # otherwise trip the keyword scan. Comments are inert at runtime
            # (Spark skips them), and the stripper is quote-aware so a `--`
            # inside a string literal still counts as live SQL.
            if not is_sql_query_safe(strip_sql_line_comments(candidate)):
                raise UnsafeSqlQueryError(
                    "The rule's SQL contains prohibited statements (e.g. DROP, INSERT, UPDATE) and cannot be saved."
                )
        # Validate the rule-level filter (definition.filter) using the same
        # is_sql_query_safe wrapper as the per-applied-rule row_filter validator
        # in apply_rules_service. Blank/None is always allowed.
        filter_value = definition.filter
        if filter_value and filter_value.strip():
            _ROW_FILTER_MAX_LEN = 4000
            if len(filter_value.strip()) > _ROW_FILTER_MAX_LEN:
                raise UnsafeSqlQueryError(f"Rule filter is too long (max {_ROW_FILTER_MAX_LEN} characters).")
            if not is_sql_query_safe(f"SELECT * FROM _t WHERE ({filter_value.strip()})"):
                raise UnsafeSqlQueryError("The rule's filter contains prohibited SQL and cannot be saved.")

    def _find_duplicate_published(self, rule: RegistryRule) -> RegistryRule | None:
        """Return a published rule that shares this fingerprint, if any."""
        if not rule.fingerprint:
            return None
        e_fp = escape_sql_string(rule.fingerprint)
        sql = (
            f"SELECT {self._select_cols} FROM {self._table} "
            f"WHERE fingerprint = '{e_fp}' AND status = 'approved' AND rule_id != '{escape_sql_string(rule.rule_id)}'"  # noqa: S608
        )
        rows = self._sql.query(sql)
        if not rows:
            return None
        return self._row_to_rule(rows[0])

    def _dedup_warning(self, rule: RegistryRule) -> str | None:
        """Return a human-readable warning if a published rule shares this fingerprint."""
        existing = self._find_duplicate_published(rule)
        if existing is None:
            return None
        from databricks_labs_dqx_app.backend.registry_models import get_rule_name

        name = get_rule_name(existing.user_metadata) or existing.rule_id
        return f"A published rule with an identical definition already exists: '{name}' (rule_id={existing.rule_id})."

    # ------------------------------------------------------------------
    # Lifecycle transitions
    # ------------------------------------------------------------------

    def _get_label_definitions(self, supplied: list[dict] | None) -> list[dict]:
        """Use a request's definitions snapshot, or read fresh settings once.

        The fresh read is strict: a failed read or a malformed stored value
        raises rather than degrading to "no mandatory tags".
        """
        if supplied is not None:
            return supplied
        if self._app_settings is None:
            raise LabelDefinitionsUnavailableError("Cannot submit without tag definitions")
        try:
            return self._app_settings.get_label_definitions(strict=True)
        except Exception as error:
            raise LabelDefinitionsUnavailableError("Could not load tag definitions; submission aborted") from error

    def with_required_tags(
        self,
        user_metadata: dict[str, Any] | None,
        label_definitions: list[dict] | None = None,
    ) -> dict[str, Any] | None:
        """Fill tag defaults into *user_metadata* and confirm it can be submitted.

        For non-interactive callers (profiling, demo seeding) that create and
        submit in one step: they have no author to fill in a mandatory tag, so
        they check up front instead of leaving a stuck draft behind.

        Args:
            user_metadata: The new rule's tags.
            label_definitions: Optional settings snapshot; read fresh when omitted.

        Returns:
            *user_metadata* with every configured default applied.

        Raises:
            MissingRequiredTagsError: a mandatory tag has no value and no default.
            LabelDefinitionsUnavailableError: tag definitions could not be read.
        """
        definitions = self._get_label_definitions(label_definitions)
        metadata = apply_label_defaults(user_metadata, definitions)
        missing = missing_required_labels(metadata, definitions)
        if missing:
            raise MissingRequiredTagsError(missing)
        return metadata

    def submit(
        self,
        rule_id: str,
        user_email: str,
        rationale: str | None = None,
        *,
        label_definitions: list[dict] | None = None,
    ) -> RegistryRule:
        """Submit a rule for approval (-> pending_approval).

        Valid from ``draft`` (first publish) and from ``approved`` (an
        edit-in-place REVISION of an already-published rule going back through
        the gate to become vN+1). While pending, ``version`` is unchanged so
        the frozen vN snapshot keeps serving followers.

        Submitting an ``approved`` rule that has NO unpublished edits is
        rejected (``ValueError`` -> HTTP 400): re-approving it would only mint
        an identical, empty vN+1. An approved rule must therefore be modified
        (:meth:`_compute_modified`) before it can be resubmitted.

        Args:
            rule_id: Rule to submit.
            user_email: Actor performing the submission.
            rationale: Optional lifecycle rationale.
            label_definitions: Optional per-request settings snapshot. Batch
                callers share this across submissions to avoid per-rule reads;
                long-lived callers omit it so each submission sees fresh settings.

        Raises:
            ValueError: an ``approved`` rule with no changes since publish is
                submitted (mapped to HTTP 400 by the route).
            MissingRequiredTagsError: a mandatory tag has no value.
            LabelDefinitionsUnavailableError: tag definitions could not be read.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        missing_tags = missing_required_labels(rule.user_metadata, self._get_label_definitions(label_definitions))
        if missing_tags:
            raise MissingRequiredTagsError(missing_tags)
        if rule.status == "approved":
            snapshot = self._get_version(rule.rule_id, rule.version)
            if not self._compute_modified(rule, snapshot):
                raise ValueError("No changes to submit")
        return self._transition(rule_id, "pending_approval", user_email, rationale=rationale, as_submit=True)

    def approve(self, rule_id: str, user_email: str, rationale: str | None = None) -> RegistryRule:
        """Approve (publish) a pending rule.

        Publishing bumps ``version`` (0 -> 1 on first publish) and writes a
        frozen ``dq_rule_versions`` snapshot — this IS the "publish" action
        described in the design spec, not a separate endpoint.

        The version bump is conditional (``WHERE version = N AND status =
        'pending_approval'``) so two concurrent approvers cannot both write
        the same vN+1 snapshot.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        self._check_transition(rule.status, "approved")
        prev_status = rule.status
        expected_version = rule.version
        rule.status = "approved"
        rule.version = expected_version + 1
        rule.pending_rationale = None
        rule.last_decision_rationale = rationale
        rule.updated_by = user_email
        if not self._update_approve_cas(rule, expected_version=expected_version, expected_status=prev_status):
            raise RuntimeError(
                f"Concurrent modification approving registry rule '{rule_id}': "
                f"expected version={expected_version} status={prev_status}"
            )
        self._write_version_snapshot(rule, user_email)
        self._record_history(
            rule,
            rule.version,
            "approve",
            prev_status,
            "approved",
            user_email,
            rationale=rationale,
        )
        logger.info("Published registry rule %s as v%d", rule.rule_id, rule.version)
        return rule

    def reject(self, rule_id: str, user_email: str, rationale: str | None = None) -> RegistryRule:
        """Reject a pending rule — behaviour depends on whether it was ever published.

        Mirrors the Monitored Tables recovery semantics: rejecting the review
        of a first-time draft (``version == 0``) is terminal
        (``pending_approval -> rejected``), but rejecting a REVISION of an
        already-published rule (``version >= 1``) returns it to ``approved``
        at its current vN — the author's live edits are RETAINED (so it still
        reads as "Modified since vN") and the previously-published vN keeps
        serving throughout, letting the author fix and resubmit rather than
        dead-ending the rule.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        target: RuleStatus = "approved" if rule.version >= 1 else "rejected"
        return self._transition(
            rule_id, target, user_email, rationale=rationale, as_decision=True, history_action="reject"
        )

    def revoke(self, rule_id: str, user_email: str) -> RegistryRule:
        """Revoke a pending submission back to a working state.

        First-time submission (``version == 0``): ``pending_approval -> draft``
        so the author can keep editing without a terminal rejection.

        Revision review (``version >= 1``): ``pending_approval -> approved`` —
        the live edits are retained (still reads as "Modified since vN") and
        the frozen vN snapshot keeps serving, matching the recovery path for
        a rejected revision.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        if rule.status != "pending_approval":
            raise ValueError(f"Cannot revoke: rule is not pending approval (status={rule.status})")
        target: RuleStatus = "approved" if rule.version >= 1 else "draft"
        return self._transition(rule_id, target, user_email, clear_pending_rationale=True, history_action="withdraw")

    def deprecate(self, rule_id: str, user_email: str) -> RegistryRule:
        """Deprecate a published rule (approved -> deprecated)."""
        return self._transition(rule_id, "deprecated", user_email)

    def undeprecate(self, rule_id: str, user_email: str) -> RegistryRule:
        """Reinstate a deprecated rule (deprecated -> approved). Does not re-bump version."""
        return self._transition(rule_id, "approved", user_email)

    def _transition(
        self,
        rule_id: str,
        new_status: RuleStatus,
        user_email: str,
        *,
        rationale: str | None = None,
        as_submit: bool = False,
        as_decision: bool = False,
        clear_pending_rationale: bool = False,
        history_action: HistoryAction | None = None,
    ) -> RegistryRule:
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        self._check_transition(rule.status, new_status)
        prev_status = rule.status
        rule.status = new_status
        rule.updated_by = user_email
        if as_submit:
            rule.pending_rationale = rationale
        elif as_decision:
            rule.pending_rationale = None
            rule.last_decision_rationale = rationale
        elif clear_pending_rationale:
            rule.pending_rationale = None
        self._update(rule)
        history_rationale = rationale if (as_submit or as_decision) else None
        self._record_history(
            rule,
            rule.version,
            history_action or _transition_history_action(prev_status, new_status),
            prev_status,
            new_status,
            user_email,
            rationale=history_rationale,
        )
        logger.info("Registry rule %s transitioned %s -> %s", rule_id, prev_status, new_status)
        return rule

    def _check_transition(self, current_status: str, new_status: RuleStatus) -> None:
        if new_status not in self.VALID_STATUSES:
            raise ValueError(f"Invalid status: {new_status}. Must be one of {self.VALID_STATUSES}")
        allowed = self.VALID_TRANSITIONS.get(current_status, set())
        if new_status not in allowed:
            raise ValueError(
                f"Cannot transition from '{current_status}' to '{new_status}'. Allowed transitions: {allowed or 'none'}"
            )

    # ------------------------------------------------------------------
    # Delete
    # ------------------------------------------------------------------

    def delete(self, rule_id: str, user_email: str) -> None:
        """Delete a registry rule.

        Unconditional at this layer — the applied-to-table (409) guard lives
        in the route handler (``routes/v1/registry_rules.py``), which checks
        ``ApplyRulesService.count_applications_for_rule`` before calling this
        method, since that check spans a different service/table.
        """
        rule = self._get(rule_id)
        if rule is None:
            raise RuntimeError(f"Registry rule not found: {rule_id}")
        self._sql.delete(self._table, where={"rule_id": rule_id})
        self._record_history(rule, rule.version, "delete", rule.status, None, user_email)
        logger.info("Deleted registry rule %s (by %s)", rule_id, user_email)

    def delete_builtin_rules(self) -> int:
        """Purge every ``is_builtin`` rule (and its version snapshots) from the registry.

        This is a manual, one-off developer cleanup action — it is not
        invoked at app startup or as part of any migration. It exists to
        remove built-in rules that were auto-seeded by a previous version of
        the app: the Rules Registry now starts empty and is populated only
        by rules authors create or import themselves. There are no
        foreign-key constraints between ``dq_rules`` and ``dq_rule_versions``
        (the link is service-enforced), so ordering is not FK-critical, but
        the version snapshots are deleted too so no orphans remain. Returns
        the number of ``dq_rules`` rows deleted; a no-op (returns 0) once
        run against a registry with no built-in rules left.
        """
        rows = self._sql.select_rows(self._table, ["rule_id"], where={"is_builtin": True})
        rule_ids = [row[0] for row in rows]
        if not rule_ids:
            return 0
        self._sql.delete(self._versions_table, where={"rule_id": WhereIn(rule_ids)})
        self._sql.delete(self._table, where={"is_builtin": True})
        logger.info("Purged %d built-in registry rule(s)", len(rule_ids))
        return len(rule_ids)

    # ------------------------------------------------------------------
    # Internal persistence helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _opt_str(value: str | None) -> str:
        return f"'{escape_sql_string(value)}'" if value else "NULL"

    def _insert(self, rule: RegistryRule) -> None:
        definition_expr = self._sql.json_literal_expr(json.dumps(rule.definition.model_dump(mode="json")))
        metadata_expr = self._sql.json_literal_expr(json.dumps(rule.user_metadata))
        sql = (
            f"INSERT INTO {self._table} "
            "(rule_id, mode, status, version, polarity, author_kind, definition, user_metadata, "
            "fingerprint, owner, owner_display_name, is_builtin, source, created_by, created_at, "
            "updated_by, updated_at) VALUES "
            f"('{escape_sql_string(rule.rule_id)}', '{escape_sql_string(rule.mode)}', "
            f"'{escape_sql_string(rule.status)}', {rule.version}, {self._opt_str(rule.polarity)}, "
            f"{self._opt_str(rule.author_kind)}, {definition_expr}, {metadata_expr}, "
            f"{self._opt_str(rule.fingerprint)}, {self._opt_str(rule.owner)}, "
            f"{self._opt_str(rule.owner_display_name)}, "
            f"{'TRUE' if rule.is_builtin else 'FALSE'}, {self._opt_str(rule.source)}, "
            f"{self._opt_str(rule.created_by)}, now(), {self._opt_str(rule.updated_by)}, now())"
        )
        self._sql.execute(sql)

    def _update(self, rule: RegistryRule) -> None:
        definition_expr = self._sql.json_literal_expr(json.dumps(rule.definition.model_dump(mode="json")))
        metadata_expr = self._sql.json_literal_expr(json.dumps(rule.user_metadata))
        e_rule_id = escape_sql_string(rule.rule_id)
        sql = (
            f"UPDATE {self._table} SET "
            f"  mode = '{escape_sql_string(rule.mode)}', "
            f"  status = '{escape_sql_string(rule.status)}', "
            f"  version = {rule.version}, "
            f"  polarity = {self._opt_str(rule.polarity)}, "
            f"  author_kind = {self._opt_str(rule.author_kind)}, "
            f"  definition = {definition_expr}, "
            f"  user_metadata = {metadata_expr}, "
            f"  fingerprint = {self._opt_str(rule.fingerprint)}, "
            f"  owner = {self._opt_str(rule.owner)}, "
            f"  owner_display_name = {self._opt_str(rule.owner_display_name)}, "
            f"  pending_rationale = {self._opt_str(rule.pending_rationale)}, "
            f"  last_decision_rationale = {self._opt_str(rule.last_decision_rationale)}, "
            f"  updated_by = {self._opt_str(rule.updated_by)}, "
            f"  updated_at = now() "
            f"WHERE rule_id = '{e_rule_id}'"
        )
        self._sql.execute(sql)

    def _update_approve_cas(self, rule: RegistryRule, *, expected_version: int, expected_status: str) -> bool:
        """Conditional approve write — returns False if another writer won the race."""
        definition_expr = self._sql.json_literal_expr(json.dumps(rule.definition.model_dump(mode="json")))
        metadata_expr = self._sql.json_literal_expr(json.dumps(rule.user_metadata))
        e_rule_id = escape_sql_string(rule.rule_id)
        e_expected_status = escape_sql_string(expected_status)
        sql = (
            f"UPDATE {self._table} SET "
            f"  mode = '{escape_sql_string(rule.mode)}', "
            f"  status = '{escape_sql_string(rule.status)}', "
            f"  version = {rule.version}, "
            f"  polarity = {self._opt_str(rule.polarity)}, "
            f"  author_kind = {self._opt_str(rule.author_kind)}, "
            f"  definition = {definition_expr}, "
            f"  user_metadata = {metadata_expr}, "
            f"  fingerprint = {self._opt_str(rule.fingerprint)}, "
            f"  owner = {self._opt_str(rule.owner)}, "
            f"  owner_display_name = {self._opt_str(rule.owner_display_name)}, "
            f"  pending_rationale = {self._opt_str(rule.pending_rationale)}, "
            f"  last_decision_rationale = {self._opt_str(rule.last_decision_rationale)}, "
            f"  updated_by = {self._opt_str(rule.updated_by)}, "
            f"  updated_at = now() "
            f"WHERE rule_id = '{e_rule_id}' "
            f"  AND version = {expected_version} "
            f"  AND status = '{e_expected_status}'"
        )
        self._sql.execute(sql)
        # Executors don't return rowcount portably — confirm via re-read.
        refreshed = self._get(rule.rule_id)
        return (
            refreshed is not None
            and refreshed.version == rule.version
            and refreshed.status == rule.status
            and refreshed.updated_by == rule.updated_by
        )

    def _write_version_snapshot(self, rule: RegistryRule, user_email: str) -> None:
        """Insert the frozen ``dq_rule_versions`` row for the just-published version.

        ``id`` is a Postgres ``BIGSERIAL`` (auto-generated — omitted from the
        insert) but a Delta ``STRING NOT NULL`` with no default (a schema
        asymmetry inherited from the Phase 2A baseline), so a hex id is
        supplied explicitly on that dialect only.
        """
        definition_expr = self._sql.json_literal_expr(json.dumps(rule.definition.model_dump(mode="json")))
        metadata_expr = self._sql.json_literal_expr(json.dumps(rule.user_metadata))
        e_rule_id = escape_sql_string(rule.rule_id)
        e_user = escape_sql_string(user_email)
        columns = "rule_id, version, mode, definition, polarity, user_metadata, created_by, created_at"
        values = (
            f"'{e_rule_id}', {rule.version}, '{escape_sql_string(rule.mode)}', {definition_expr}, "
            f"{self._opt_str(rule.polarity)}, {metadata_expr}, '{e_user}', now()"
        )
        if self._sql.dialect != "postgres":
            columns = f"id, {columns}"
            values = f"'{uuid4().hex[:16]}', {values}"
        sql = f"INSERT INTO {self._versions_table} ({columns}) VALUES ({values})"
        self._sql.execute(sql)

    def _record_history(
        self,
        rule: RegistryRule,
        version: int,
        action: HistoryAction,
        prev_status: str | None,
        new_status: str | None,
        user_email: str,
        *,
        rationale: str | None = None,
    ) -> None:
        """Record a lifecycle step of the rule, with its whole state after it (best-effort; none for a delete)."""
        self._history.record(
            "registry_rule",
            rule.rule_id,
            action,
            user_email,
            prev_status=prev_status,
            new_status=new_status,
            version=version,
            rationale=rationale,
            snapshot=None if action == "delete" else rule_snapshot(rule),
        )

    # ------------------------------------------------------------------
    # Row <-> domain model
    # ------------------------------------------------------------------

    def _row_to_rule(self, row: list[str]) -> RegistryRule:
        rule_id = row[0]
        definition = self._parse_definition(row[6], rule_id=rule_id)
        user_metadata = self._parse_metadata(row[7])
        return RegistryRule(
            rule_id=rule_id,
            mode=self._parse_mode(row[1], rule_id=rule_id),
            status=self._parse_status(row[2], rule_id=rule_id),
            version=int(row[3]) if row[3] else 0,
            polarity=self._parse_polarity(row[4], rule_id=rule_id),
            author_kind=self._parse_author_kind(row[5], rule_id=rule_id),
            definition=definition,
            user_metadata=user_metadata,
            fingerprint=row[8],
            owner=row[9],
            is_builtin=str(row[10]).lower() == "true" if row[10] is not None else False,
            source=row[11],
            created_by=row[12],
            created_at=self._parse_timestamp(row[13], rule_id=rule_id, field="created_at"),
            updated_by=row[14],
            updated_at=self._parse_timestamp(row[15], rule_id=rule_id, field="updated_at"),
            owner_display_name=row[16] if len(row) > 16 else None,
            pending_rationale=row[17] if len(row) > 17 else None,
            last_decision_rationale=row[18] if len(row) > 18 else None,
        )

    def _row_to_version(self, row: list[str]) -> RuleVersion:
        rule_id = row[0]
        definition = self._parse_definition(row[2], rule_id=rule_id)
        user_metadata = self._parse_metadata(row[4])
        mode_raw = row[7] if len(row) > 7 else None
        return RuleVersion(
            rule_id=rule_id,
            version=int(row[1]) if row[1] else 0,
            mode=self._parse_optional_mode(mode_raw, rule_id=rule_id),
            definition=definition,
            polarity=self._parse_polarity(row[3], rule_id=rule_id),
            user_metadata=user_metadata,
            created_by=row[5],
            created_at=self._parse_timestamp(row[6], rule_id=rule_id, field="created_at"),
        )

    @classmethod
    def _parse_mode(cls, value: str | None, *, rule_id: str) -> RuleMode:
        """Validate *value* against :data:`RuleMode`'s allowed members and narrow it.

        Registry rows come back from :meth:`OltpExecutorProtocol.query` as
        plain strings, but ``RegistryRule.mode`` is a ``Literal`` type — a
        raw ``str`` can't be assigned to it without either validating the
        value (done here) or suppressing the type-checker. Real validation
        also protects against a corrupted/unexpected row value: builtin
        checks always insert a valid mode, but this is the read boundary
        where any bad or manually-edited row would otherwise surface only
        as a confusing Pydantic error deep inside ``RegistryRule(...)``.
        """
        if value not in cls._VALID_MODES:
            raise ValueError(
                f"Registry rule {rule_id!r} has invalid mode {value!r}; expected one of {sorted(cls._VALID_MODES)}"
            )
        return cast(RuleMode, value)

    @classmethod
    def _parse_optional_mode(cls, value: str | None, *, rule_id: str) -> RuleMode | None:
        """Validate a ``dq_rule_versions.mode`` value and narrow it, tolerating NULL.

        Unlike :meth:`_parse_mode` (which requires a mode on the live
        ``dq_rules`` row), a frozen version snapshot may carry ``NULL`` mode for
        legacy rows written before mode was frozen — those pass through as
        ``None`` and the materializer falls back to the live rule's mode.
        """
        if not value:
            return None
        if value not in cls._VALID_MODES:
            raise ValueError(
                f"Registry rule {rule_id!r} version snapshot has invalid mode {value!r}; "
                f"expected one of {sorted(cls._VALID_MODES)}"
            )
        return cast(RuleMode, value)

    @classmethod
    def _parse_status(cls, value: str | None, *, rule_id: str) -> RuleStatus:
        """Validate *value* against :data:`RuleStatus`'s allowed members and narrow it. See :meth:`_parse_mode`."""
        if value not in cls._VALID_STATUS_VALUES:
            raise ValueError(
                f"Registry rule {rule_id!r} has invalid status {value!r}; expected one of {sorted(cls._VALID_STATUS_VALUES)}"
            )
        return cast(RuleStatus, value)

    @classmethod
    def _parse_polarity(cls, value: str | None, *, rule_id: str) -> Polarity | None:
        """Validate *value* against :data:`Polarity`'s allowed members and narrow it. ``None`` passes through untouched."""
        if value is None:
            return None
        if value not in cls._VALID_POLARITIES:
            raise ValueError(
                f"Registry rule {rule_id!r} has invalid polarity {value!r}; expected one of {sorted(cls._VALID_POLARITIES)}"
            )
        return cast(Polarity, value)

    @classmethod
    def _parse_author_kind(cls, value: str | None, *, rule_id: str) -> AuthorKind | None:
        """Validate *value* against :data:`AuthorKind`'s allowed members and narrow it. ``None`` passes through untouched."""
        if value is None:
            return None
        if value not in cls._VALID_AUTHOR_KINDS:
            raise ValueError(
                f"Registry rule {rule_id!r} has invalid author_kind {value!r}; "
                f"expected one of {sorted(cls._VALID_AUTHOR_KINDS)}"
            )
        return cast(AuthorKind, value)

    @staticmethod
    def _parse_timestamp(value: str | None, *, rule_id: str, field: str) -> datetime | None:
        """Parse an ISO-ish timestamp string (see :meth:`OltpExecutorProtocol.ts_text`) into a ``datetime``.

        Unlike the Literal fields above, no cast is needed here:
        ``datetime.fromisoformat`` genuinely returns a ``datetime``, so this
        is real coercion rather than a type-checker narrowing trick. A
        malformed value is logged and treated as ``None`` rather than
        failing the whole row — timestamps are informational, not part of
        rule identity or authorization decisions.
        """
        if not value:
            return None
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            logger.warning("Registry rule %s has unparsable %s timestamp %r; treating as None", rule_id, field, value)
            return None

    @classmethod
    def _parse_definition(cls, raw: str | None, *, rule_id: str) -> RuleDefinition:
        if not raw:
            return RuleDefinition()
        try:
            parsed = json.loads(raw, strict=False)
        except json.JSONDecodeError:
            return RuleDefinition()
        if not isinstance(parsed, dict):
            return RuleDefinition()
        cls._drop_retired_slots(parsed, rule_id=rule_id)
        return RuleDefinition.model_validate(parsed)

    @classmethod
    def _drop_retired_slots(cls, parsed: dict[str, Any], *, rule_id: str) -> None:
        """Strip slots whose family is no longer part of :data:`SlotFamily`, in place.

        A retired family would otherwise fail ``RuleDefinition`` validation and,
        because ``list_rules`` builds every rule in one comprehension, take the
        entire Rules listing down over a single legacy row. Dropping the slot
        keeps the rule visible and editable: its body still carries the
        ``{{name}}`` reference, so the author can see what needs rewriting
        instead of the page going blank. Same degrade-and-warn contract as
        :meth:`_parse_timestamp` — a stale slot is not part of rule identity.
        """
        slots = parsed.get("slots")
        if not isinstance(slots, list):
            return
        retired = [
            s.get("name") for s in slots if isinstance(s, dict) and s.get("family") in cls._RETIRED_SLOT_FAMILIES
        ]
        if not retired:
            return
        parsed["slots"] = [
            s for s in slots if not (isinstance(s, dict) and s.get("family") in cls._RETIRED_SLOT_FAMILIES)
        ]
        logger.warning(
            "Registry rule %s declares slot(s) %s with a retired family (one of %s); "
            "dropping them so the rule still loads. Its body may still reference them — "
            "re-author the rule to name the table inline in its SQL.",
            rule_id,
            retired,
            sorted(cls._RETIRED_SLOT_FAMILIES),
        )

    @staticmethod
    def _parse_metadata(raw: str | None) -> dict[str, Any]:
        if not raw:
            return {}
        try:
            parsed = json.loads(raw, strict=False)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
