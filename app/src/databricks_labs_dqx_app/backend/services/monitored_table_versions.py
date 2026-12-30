"""Monitored-table version freeze service (Data Products Task 2).

A monitored table binding carries a monotonically increasing ``version``
(``dq_monitored_tables.version``, 0 = never approved). Each version is
backed by a snapshot row in ``dq_monitored_table_versions`` that stores
lightweight **references** to the versioned registry rules that make up
the approved rule set — NOT a copy of the rendered rule set. The runner
payload is reconstructed ON DEMAND (:meth:`get_checks`) by resolving each
reference against the IMMUTABLE ``dq_rule_versions`` publish snapshot via
:meth:`Materializer.render_applied_checks`, so the result is byte-identical
to what materialization persisted (see design note below) — the same shape
``RulesCatalogService.get_approved_checks_for_table`` returns and
``routes/v1/dryrun.py:batch_run_from_catalog`` feeds to
``JobService.submit_run``.

Why references, not a frozen rule-set copy (reviewer feedback): the
registry already versions every rule (``dq_rule_versions``), and each
applied rule already refers to a specific version (``dq_applied_rules
.pinned_version``). Logging a second full copy of every rule set applied
per binding version duplicates that versioned state. Instead we freeze,
per applied rule in the approved set, the RESOLVED registry version that
was in effect at freeze time (``registry_version`` below) plus its column
mapping / severity override / per-application tags, and re-render from the
registry when the runner payload is needed. ``dq_rule_versions`` rows are
immutable once published, so a pinned reference always reconstructs the
same check. The one value not reproduced from immutable state is the
rendered ``criticality`` (resolved through the admin-editable
severity->criticality mapping at render time) — see
:meth:`Materializer.render_applied_checks`.

Freeze rule (design spec §3.2 / §4.1): snapshot vN ALWAYS mirrors the
binding's CURRENT approved rule set. The version integer bumps ONLY on
table approval (:meth:`freeze_new_version`); any event that changes the
approved rule set WITHOUT a table re-approval rewrites vN's references in
place and stamps ``refrozen_at`` (:meth:`refreeze_current`) —
auto-upgrade, a per-rule approval, or a per-rule rejection/deprecation.

Scoping (SAFETY-CRITICAL): a binding's approved rows are identified via
the ``dq_resolved_rules.applied_rule_id`` -> ``dq_applied_rules.id`` ->
``dq_applied_rules.binding_id`` linkage the materializer maintains — NEVER
by ``table_fqn`` alone (the P16-H pattern in
``routes/v1/monitored_tables.py``). Directly-authored (non-registry)
approved rules on the same ``table_fqn`` — rows with a NULL
``applied_rule_id`` that never flowed through this binding's apply +
submit + approve lifecycle — are DELIBERATELY EXCLUDED from the snapshot:
they are not part of the binding's governed rule set (the version bump on
table approval only ever transitions this binding's own materialized
rows), and a binding never surfaces them in its detail view. Freezing
them would make vN reflect state the table-approval never governed.
"""

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import uuid4

from databricks_labs_dqx_app.backend.registry_models import AppliedRule, MonitoredTableVersion
from databricks_labs_dqx_app.backend.services.materializer import Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_service import (
    MonitoredTableDetail,
    MonitoredTableService,
)
from databricks_labs_dqx_app.backend.services.rules_catalog_service import RulesCatalogService
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol, RawSql
from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string

logger = logging.getLogger(__name__)


RuleChangeStatus = Literal["added", "removed", "modified", "unchanged"]

# Stamped onto checks per run, not part of what was approved.
_RUN_STAMPED_KEYS = frozenset({"run_mode", "binding_version"})


@dataclass
class RuleChange:
    """One applied rule compared between two sides (a frozen version, or the proposed rules)."""

    key: str
    rule_name: str
    status: RuleChangeStatus
    before: list[dict[str, Any]] = field(default_factory=list)
    after: list[dict[str, Any]] = field(default_factory=list)


def _rule_key(check: dict[str, Any]) -> str:
    meta = check.get("user_metadata") or {}
    return str(meta.get("applied_rule_id") or meta.get("registry_rule_id") or check.get("name") or "")


def _rule_name(checks: list[dict[str, Any]]) -> str:
    for check in checks:
        meta = check.get("user_metadata") or {}
        name = meta.get("name") or check.get("name")
        if name:
            return str(name)
    return ""


def _without_run_stamps(check: dict[str, Any]) -> dict[str, Any]:
    meta = check.get("user_metadata")
    if not isinstance(meta, dict):
        return check
    return {**check, "user_metadata": {k: v for k, v in meta.items() if k not in _RUN_STAMPED_KEYS}}


def compare_checks(before: list[dict[str, Any]], after: list[dict[str, Any]]) -> list[RuleChange]:
    """Pair two check lists by applied rule and classify each, like files in a git diff.

    A rule's checks are matched across the sides by its applied-rule id, so a
    reordered or renamed check reads as one change, not scattered lines. A rule
    re-applied with different columns gets a new applied-rule id; a rule only on
    one side is therefore paired with one only on the other that applies the
    same registry rule, so the edit reads as one modified rule rather than a
    removal and an addition. Order: the *after* side's rules as they appear,
    then rules only *before* had.
    """
    grouped_before: dict[str, list[dict[str, Any]]] = {}
    grouped_after: dict[str, list[dict[str, Any]]] = {}
    for checks, grouped in ((before, grouped_before), (after, grouped_after)):
        for check in checks:
            if isinstance(check, dict):
                grouped.setdefault(_rule_key(check), []).append(_without_run_stamps(check))
    reapplied = _pair_reapplied_rules(grouped_before, grouped_after)
    paired_before_keys = set(reapplied.values())
    changes: list[RuleChange] = []
    for key in [*grouped_after, *(k for k in grouped_before if k not in grouped_after and k not in paired_before_keys)]:
        if key in reapplied:
            old = [_without_applied_rule_id(check) for check in grouped_before[reapplied[key]]]
            new = [_without_applied_rule_id(check) for check in grouped_after[key]]
        else:
            old, new = grouped_before.get(key, []), grouped_after.get(key, [])
        if not old:
            status: RuleChangeStatus = "added"
        elif not new:
            status = "removed"
        elif _canonical_checks(old) != _canonical_checks(new):
            status = "modified"
        else:
            status = "unchanged"
        changes.append(RuleChange(key, _rule_name(new or old), status, old, new))
    return changes


def _registry_rule_id(checks: list[dict[str, Any]]) -> str | None:
    for check in checks:
        rule_id = (check.get("user_metadata") or {}).get("registry_rule_id")
        if rule_id:
            return str(rule_id)
    return None


def _pair_reapplied_rules(
    grouped_before: dict[str, list[dict[str, Any]]], grouped_after: dict[str, list[dict[str, Any]]]
) -> dict[str, str]:
    """Map each after-only rule key to a before-only rule key applying the same registry rule, one to one.

    Among the applications of one registry rule, those sharing the most mapped columns pair
    first (so ``r1@a, r1@b`` -> ``r1@b, r1@c`` pairs ``b`` with ``b``); the rest pair in order.
    """
    removed_by_rule: dict[str, list[str]] = {}
    added_by_rule: dict[str, list[str]] = {}
    for grouped, other, by_rule in (
        (grouped_before, grouped_after, removed_by_rule),
        (grouped_after, grouped_before, added_by_rule),
    ):
        for key, checks in grouped.items():
            rule_id = _registry_rule_id(checks)
            if key not in other and rule_id:
                by_rule.setdefault(rule_id, []).append(key)
    pairs: dict[str, str] = {}
    for rule_id, added in added_by_rule.items():
        removed = removed_by_rule.get(rule_id, [])
        columns = {key: _mapped_columns(grouped_before[key]) for key in removed}
        columns.update({key: _mapped_columns(grouped_after[key]) for key in added})
        # Most shared columns first; ties keep list order (sort is stable).
        candidates = sorted(
            ((new, old) for new in added for old in removed if columns[new] & columns[old]),
            key=lambda pair: -len(columns[pair[0]] & columns[pair[1]]),
        )
        for new, old in candidates:
            if new not in pairs and old not in pairs.values():
                pairs[new] = old
        leftover = [old for old in removed if old not in pairs.values()]
        for new in added:
            if new not in pairs and leftover:
                pairs[new] = leftover.pop(0)
    return pairs


def _mapped_columns(checks: list[dict[str, Any]]) -> frozenset[str]:
    """The columns an application of a rule maps, across its checks (``user_metadata.mapped_columns`` JSON lists)."""
    columns: set[str] = set()
    for check in checks:
        raw = (check.get("user_metadata") or {}).get("mapped_columns")
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except ValueError:
            continue
        if isinstance(parsed, list):
            columns.update(str(column) for column in parsed)
    return frozenset(columns)


def _without_applied_rule_id(check: dict[str, Any]) -> dict[str, Any]:
    """*check* without its applied-rule id: for a re-applied rule it identifies the application, not a change."""
    meta = check.get("user_metadata")
    if not isinstance(meta, dict):
        return check
    return {**check, "user_metadata": {k: v for k, v in meta.items() if k != "applied_rule_id"}}


def _canonical_checks(checks: list[dict[str, Any]]) -> list[str]:
    """A rule's checks in a comparable form that ignores their order, which is not a change."""
    return sorted(_canonical(check) for check in checks)


def _canonical(value: Any) -> str:
    """A comparable form of a frozen or live field: JSON with sorted keys (empty mapping/tags = none)."""
    if value in ({}, []):
        value = None
    return json.dumps(value, sort_keys=True, default=str)


def _reference_fields(applied: AppliedRule) -> dict[str, Any]:
    """How a rule is applied, as a frozen reference records it.

    The freeze (``_build_state``) writes these fields and
    :meth:`MonitoredTableVersionService.changed_since_version` compares them, so
    a field added here is both frozen and compared.
    """
    return {
        "rule_id": applied.rule_id,
        "severity_override": applied.severity_override,
        "pass_threshold": applied.pass_threshold,
        "row_filter": applied.row_filter,
        "column_mapping": applied.column_mapping,
        "user_metadata": applied.user_metadata,
    }


def _by_applied_rule_id(entries: object) -> dict[str, dict[str, Any]] | None:
    """Index a frozen list by ``applied_rule_id``; ``None`` when it can't be trusted.

    A missing list is empty (a legacy snapshot didn't record it). An entry
    without an id, or an id that appears twice, would silently drop entries
    from the index, so the whole list is reported as malformed instead.
    """
    if entries is None:
        return {}
    if not isinstance(entries, list):
        return None
    indexed: dict[str, dict[str, Any]] = {}
    for entry in entries:
        applied_rule_id = entry.get("applied_rule_id") if isinstance(entry, dict) else None
        if not isinstance(applied_rule_id, str) or not applied_rule_id or applied_rule_id in indexed:
            return None
        indexed[applied_rule_id] = entry
    return indexed


class MonitoredTableVersionService:
    """Freezes/reads per-version approved-rule REFERENCE snapshots for monitored tables.

    Reads the binding's current approved ``dq_resolved_rules`` rows (through
    :class:`RulesCatalogService` + the applied-rule linkage on
    :class:`MonitoredTableService`) to determine which applied rules — and at
    which resolved registry version — belong to the approved set, and
    persists those references in ``dq_monitored_table_versions.state_json``.
    The runner payload is reconstructed on demand from the registry via
    :class:`Materializer`.
    """

    def __init__(
        self,
        sql: OltpExecutorProtocol,
        monitored_tables: MonitoredTableService,
        rules_catalog: RulesCatalogService,
        materializer: Materializer,
    ) -> None:
        self._sql = sql
        self._monitored_tables = monitored_tables
        self._rules_catalog = rules_catalog
        self._materializer = materializer
        self._versions_table = sql.fqn("dq_monitored_table_versions")
        self._tables = sql.fqn("dq_monitored_tables")
        self._applied_table = sql.fqn("dq_applied_rules")
        self._quality_rules_table = sql.fqn("dq_resolved_rules")

    # ------------------------------------------------------------------
    # Freeze / re-freeze
    # ------------------------------------------------------------------

    def freeze_new_version(self, binding_id: str, user_email: str) -> int:
        """Bump the binding's version and freeze the current approved rule set as vN.

        Reads the binding's CURRENT approved ``dq_resolved_rules`` rows
        (scoped to this binding's ``applied_rule_id``s), increments
        ``dq_monitored_tables.version``, and inserts a new
        ``dq_monitored_table_versions`` snapshot at the new version.

        Args:
            binding_id: The monitored-table binding to freeze.
            user_email: The approver, recorded as ``created_by``.

        Returns:
            The new (bumped) version integer.

        Raises:
            LookupError: *binding_id* does not exist.
        """
        detail = self._monitored_tables.get(binding_id)
        if detail is None:
            raise LookupError(f"Monitored table not found: {binding_id}")

        new_version = self._current_version(binding_id) + 1
        state = self._current_approved_snapshot(detail)

        self._sql.update(
            self._tables,
            updates={"version": new_version},
            where={"binding_id": binding_id},
        )

        row_id = uuid4().hex
        state_expr = self._sql.json_literal_expr(json.dumps(state))
        self._sql.insert(
            self._versions_table,
            values={
                "id": row_id,
                "binding_id": binding_id,
                "version": new_version,
                "state_json": RawSql(state_expr),
                "created_by": user_email,
                "created_at": RawSql("now()"),
                "refrozen_at": None,
            },
        )
        logger.info(
            "Froze monitored-table %s version %d (%d rule refs)",
            binding_id,
            new_version,
            len(state.get("rule_refs", [])),
        )
        return new_version

    def refreeze_current(self, binding_id: str) -> None:
        """Rewrite the binding's CURRENT version snapshot in place, stamping ``refrozen_at``.

        No-op when the binding has never been approved (version 0): there is
        no snapshot to rewrite, and the table is "draft-run only" until a
        first approval mints v1. Otherwise re-reads the current approved rule
        set and overwrites vN's ``state_json`` references — the version integer
        is unchanged (design spec §3.2 re-freeze-without-bump).

        NEVER destructive: just as version 0 is left untouched, a re-freeze
        that would replace a NON-EMPTY reference snapshot with an EMPTY one is
        refused. An empty re-computed set here means the binding's approved
        rows momentarily resolved to nothing — e.g. an upstream
        re-materialization couldn't re-render a rule against a new version — and
        blindly writing it would leave the pinned version (and every
        ``source == "approved"`` run) with zero checks. The previous snapshot is
        kept instead; the mismatch surfaces for re-review.

        Raises:
            LookupError: *binding_id* does not exist.
        """
        current = self._current_version(binding_id)
        if current == 0:
            return
        detail = self._monitored_tables.get(binding_id)
        if detail is None:
            return
        state = self._current_approved_snapshot(detail)
        if not state.get("rule_refs") and self._has_nonempty_snapshot(binding_id, current):
            logger.warning(
                "Refusing to overwrite non-empty frozen snapshot for binding %s version %d with an "
                "empty reference set; keeping the previous snapshot (re-review required)",
                binding_id,
                current,
            )
            return
        state_expr = self._sql.json_literal_expr(json.dumps(state))
        self._sql.update(
            self._versions_table,
            updates={
                "state_json": RawSql(state_expr),
                "refrozen_at": RawSql("now()"),
            },
            where={"binding_id": binding_id, "version": current},
        )
        logger.info(
            "Re-froze monitored-table %s version %d in place (%d rule refs)",
            binding_id,
            current,
            len(state.get("rule_refs", [])),
        )

    def refreeze_for_quality_rule(self, rule_id: str) -> str | None:
        """Re-freeze the binding owning materialized ``dq_resolved_rules`` *rule_id*.

        Hook entry point for per-rule approve/reject in
        ``routes/v1/rules.py``: resolves the row's ``applied_rule_id`` ->
        ``dq_applied_rules.binding_id`` linkage and re-freezes that binding's
        current snapshot. Returns the binding_id re-frozen, or ``None`` when
        the row is not a materialized registry check (NULL ``applied_rule_id``
        — a directly-authored rule, which carries no binding) or its
        application/binding can't be resolved.
        """
        applied_rule_id = self._resolve_applied_rule_id(rule_id)
        if not applied_rule_id:
            return None
        binding_id = self._resolve_binding_id(applied_rule_id)
        if not binding_id:
            return None
        self.refreeze_current(binding_id)
        return binding_id

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------

    def list_versions(self, binding_id: str) -> list[MonitoredTableVersion]:
        """Return the binding's version snapshots (newest first), resolved checks omitted.

        Only the audit + display metadata (``state_json``) is read; the
        model's ``checks_json`` is left empty. Callers that need the runner
        payload resolve a single version's references via :meth:`get_checks`.
        """
        e = escape_sql_string(binding_id)
        state_text = self._sql.select_json_text("state_json")
        created_at = self._sql.ts_text("created_at")
        refrozen_at = self._sql.ts_text("refrozen_at")
        sql = (
            f"SELECT id, binding_id, version, {state_text} AS state_json, created_by, "  # noqa: S608
            f"{created_at} AS created_at, {refrozen_at} AS refrozen_at "
            f"FROM {self._versions_table} WHERE binding_id = '{e}' ORDER BY version DESC"
        )
        rows = self._sql.query(sql)
        return [self._row_to_version(row) for row in rows]

    def get_checks(self, binding_id: str, version: int) -> list[dict[str, Any]]:
        """Reconstruct the runner-shaped check dicts for a specific frozen version.

        Loads the version's frozen references (``state_json.rule_refs``) and
        re-renders each against the immutable ``dq_rule_versions`` snapshot via
        :meth:`Materializer.render_applied_checks`, reproducing the exact rule
        set that was approved at freeze time. The returned list is the same
        shape the runner consumes (identical to
        ``RulesCatalogService.get_approved_checks_for_table`` output).

        Args:
            binding_id: The monitored-table binding.
            version: The frozen version number.

        Returns:
            The list of DQX check dicts the runner consumes.

        Raises:
            LookupError: no snapshot exists for *(binding_id, version)*.
        """
        state = self._read_state(binding_id, version)
        if state is None:
            raise LookupError(f"No frozen snapshot for binding {binding_id} version {version}")
        refs = state.get("rule_refs")
        if not isinstance(refs, list) or not refs:
            return []
        table_fqn = self._binding_table_fqn(binding_id)
        if table_fqn is None:
            return []
        applied = [self._ref_to_applied(binding_id, ref) for ref in refs if isinstance(ref, dict)]
        return self._materializer.render_applied_checks(table_fqn, applied)

    def changed_since_version(self, binding_id: str, version: int, detail: MonitoredTableDetail | None = None) -> bool:
        """Whether *binding_id*'s applied rules differ from its frozen *version*.

        Save-as-draft only persists the applied rules: it neither materializes
        nor changes the table's status, which rolls up from its checks. So an
        approved table with a saved edit still reads ``approved`` and the frozen
        version keeps running — and a removal leaves no check to review at all.
        This compares what a run would use:

        * a frozen rule that is no longer applied is a change;
        * a frozen rule whose rule, column mapping, severity override, pass
          threshold, row filter, tags or version pin differs is a change. A
          field a legacy snapshot didn't record isn't compared, except the row
          filter: a snapshot without one was rendered without any table-level
          filter, so a filter on the live rule is a real difference;
        * an applied rule that isn't frozen is a change if it renders a check
          on the table itself. A version freezes only the rules that produced
          approved checks there, so a rule that renders none (its registry
          rule is missing or unpublished, or it has no column mapping) is in
          no version and must not read as a pending edit forever;
        * a cross-table rule's checks (run on their own, under a
          ``__sql_check__/`` name) are never frozen either, so such a rule is
          a change only while one of its checks isn't approved yet (a newly
          added one has no materialized row until it is submitted).

        A snapshot whose entries can't be matched to applied rules (an entry
        without an id, a repeated id, or lists that name different rules)
        counts as changed, and so does a version with no snapshot at all:
        approving the table freezes a well-formed one. False when nothing has
        been approved yet (*version* 0).
        Pass *detail* when the caller has already loaded the table, to skip
        reading it again. (A newer approved version of a rule reaches the table
        through :meth:`Materializer.rematerialize_for_rule`.)
        """
        if version <= 0:
            return False
        if detail is None:
            detail = self._monitored_tables.get(binding_id)
        if detail is None:
            return False
        state = self._read_state(binding_id, version)
        if state is None:
            return True
        frozen = _by_applied_rule_id(state.get("rule_refs"))
        frozen_pins = _by_applied_rule_id(state.get("applied_rules"))
        if frozen is None or frozen_pins is None:
            return True
        # A pin missing from one list would hide a changed version pin below.
        # (A legacy snapshot without the pin list at all has none to compare.)
        if "applied_rules" in state and frozen.keys() != frozen_pins.keys():
            return True
        live = {s.applied_rule.id: s.applied_rule for s in detail.applied_rules if s.applied_rule.id}
        for applied_id, ref in frozen.items():
            applied = live.get(applied_id)
            if applied is None:
                return True
            for key, value in _reference_fields(applied).items():
                recorded = key in ref or key == "row_filter"
                if recorded and _canonical(ref.get(key)) != _canonical(value):
                    return True
            frozen_pin = frozen_pins.get(applied_id, {})
            if "pinned_version" in frozen_pin and frozen_pin["pinned_version"] != applied.pinned_version:
                return True
        not_frozen = [applied for applied_id, applied in live.items() if applied_id not in frozen]
        if not not_frozen:
            return False
        rows = self._materializer.render_applied_check_rows(detail.table.table_fqn, not_frozen)
        if not rows:
            return False
        if any(row_fqn == detail.table.table_fqn for _row_id, row_fqn, _check in rows):
            return True
        # Only cross-table checks are left. A version never freezes them (they
        # run on their own), so they count only until they are approved:
        # saving a rule doesn't materialize it, so a new one has no row yet.
        statuses = dict(self._monitored_tables.list_materialized_rule_statuses(binding_id))
        return any(statuses.get(row_id) != "approved" for row_id, _row_fqn, _check in rows)

    def current_checks(self, binding_id: str) -> list[dict[str, Any]]:
        """The table's proposed rules: its current applied rules, rendered the way a run would render them."""
        return self._materializer.render_binding_checks(binding_id)

    def compare(self, binding_id: str, base_version: int, target_version: int | None) -> list[RuleChange]:
        """Compare *base_version* (0 = nothing approved yet) with *target_version*, per rule.

        *target_version* None means the proposed rules: the table's current
        applied rules, rendered the way a run would render them.
        """
        before = self.checks_or_empty(binding_id, base_version)
        if target_version is None:
            after = self._materializer.render_binding_checks(binding_id)
        else:
            after = self.checks_or_empty(binding_id, target_version)
        return compare_checks(before, after)

    def checks_or_empty(self, binding_id: str, version: int) -> list[dict[str, Any]]:
        """The checks of a frozen *version*; none for version 0 or a missing snapshot."""
        if version <= 0:
            return []
        try:
            return self.get_checks(binding_id, version)
        except LookupError:
            return []

    def snapshot_counts_many(self, pins: list[tuple[str, int]]) -> dict[tuple[str, int], tuple[int, int]]:
        """Return ``(applied_rule_count, check_count)`` per frozen *(binding_id, version)* pin.

        ``check_count`` is the number of rendered checks the pin would execute
        (cached in ``state_json.check_count`` at freeze time so this stays a
        single metadata query with no per-pin re-render); ``applied_rule_count``
        is the number of frozen applied-rule references. All pins are resolved
        in ONE query (no per-pin round-trip); a pin with no snapshot row is
        simply absent from the result, so callers can fall back to the live
        binding counts.

        Used by :class:`~.data_product_service.DataProductService` so a
        version-pinned product member reports the counts of the PINNED
        snapshot rather than the binding's current (possibly newer) live state.
        """
        result: dict[tuple[str, int], tuple[int, int]] = {}
        for pin, state in self._states_for(pins).items():
            refs = state.get("rule_refs")
            rules_count = len(refs) if isinstance(refs, list) else 0
            check_count = state.get("check_count")
            checks_total = int(check_count) if isinstance(check_count, int) else rules_count
            result[pin] = (rules_count, checks_total)
        return result

    def bindings_running_rule(self, rule_id: str, pinned: set[tuple[str, int]]) -> list[str]:
        """Monitored tables whose served approved version still runs registry rule *rule_id*.

        A served version is a table's current approved version (what its approved
        and scheduled runs use) or one of *pinned*, the versions collection members
        pin (what those collections' runs use). Older versions don't count: they no
        longer run. Guards deleting a rule: an author can remove a rule in an
        unapproved draft, and deleting the rule then would change what the approved
        version runs without a review.

        Returns:
            The binding ids, sorted.
        """
        current = {
            (str(row[0]), int(row[1]))
            for row in self._sql.select_rows(self._tables, ["binding_id", "version"])
            if row and row[0] and row[1] not in (None, "") and int(row[1]) > 0
        }
        served = self._states_for(sorted(current | pinned))
        return sorted(
            {
                binding_id
                for (binding_id, _version), state in served.items()
                if any(isinstance(ref, dict) and ref.get("rule_id") == rule_id for ref in state.get("rule_refs") or [])
            }
        )

    def _states_for(self, pins: list[tuple[str, int]]) -> dict[tuple[str, int], dict[str, Any]]:
        """The frozen ``state_json`` of each *(binding_id, version)* pin, in ONE query.

        A pin with no snapshot row is absent from the result.
        """
        if not pins:
            return {}
        state_text = self._sql.select_json_text("state_json")
        predicates = " OR ".join(
            f"(binding_id = '{escape_sql_string(binding_id)}' AND version = {int(version)})"
            for binding_id, version in sorted(set(pins))
        )
        sql = f"SELECT binding_id, version, {state_text} AS state_json FROM {self._versions_table} WHERE {predicates}"
        states: dict[tuple[str, int], dict[str, Any]] = {}
        for row in self._sql.query(sql):
            version = int(row[1]) if row[1] not in (None, "") else 0
            states[(row[0], version)] = self._parse_state(row[2])
        return states

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_state(self, binding_id: str, version: int) -> dict[str, Any] | None:
        """The frozen ``state_json`` of one version; ``None`` when it has no snapshot row."""
        # ``state_json`` needs a dialect-specific projection wrapper
        # (``to_json`` on Delta, bare column on Postgres) so it can't
        # go through :meth:`select_rows`; fall back to :meth:`query`
        # with a manual projection and escaped WHERE values.
        state_text = self._sql.select_json_text("state_json")
        rows = self._sql.query(
            f"SELECT {state_text} FROM {self._versions_table} "  # noqa: S608
            f"WHERE binding_id = '{escape_sql_string(binding_id)}' AND version = {int(version)}"
        )
        return self._parse_state(rows[0][0]) if rows else None

    def _has_nonempty_snapshot(self, binding_id: str, version: int) -> bool:
        """True when a frozen snapshot exists for *(binding_id, version)* and carries >=1 reference.

        Backs the non-destructive guard in :meth:`refreeze_current`: a missing
        snapshot (or one already empty) is safe to (re)write, but a non-empty
        one must never be replaced with an empty reference set. Reads the
        stored references directly (no re-render) so the guard doesn't depend
        on the registry being resolvable at the moment of re-freeze.
        """
        state = self._read_state(binding_id, version)
        if state is None:
            return False
        refs = state.get("rule_refs")
        return isinstance(refs, list) and len(refs) > 0

    def _binding_table_fqn(self, binding_id: str) -> str | None:
        rows = self._sql.select_rows(self._tables, ["table_fqn"], where={"binding_id": binding_id})
        if not rows or not rows[0] or not rows[0][0]:
            return None
        return rows[0][0]

    @staticmethod
    def _ref_to_applied(binding_id: str, ref: dict[str, Any]) -> AppliedRule:
        """Reconstruct an :class:`AppliedRule` from a frozen reference.

        ``pinned_version`` is set to the RESOLVED ``registry_version`` frozen at
        freeze time (never the live pin), so
        :meth:`Materializer.render_applied_checks` renders exactly that version
        regardless of any later republish/auto-upgrade of the live application.
        """
        column_mapping = ref.get("column_mapping")
        registry_version = ref.get("registry_version")
        user_metadata = ref.get("user_metadata")
        # Per-rule pass_threshold MUST round-trip through the snapshot: an
        # approved-version run re-renders from this ref, and the materializer
        # resolves the frozen effective threshold from ``applied.pass_threshold``.
        # Dropping it here (or truthy-checking it) makes the resolver fall
        # through to the admin default — so a rule set to 0% ("never warn")
        # would silently be re-frozen at the admin default on every approved
        # run. ``0`` is a real value, so preserve it with ``isinstance(int)``,
        # never truthiness. Legacy snapshots predating this key carry None.
        pass_threshold = ref.get("pass_threshold")
        # The per-application row filter MUST round-trip too: it replaces the rule's
        # default filter at render time, so a snapshot that drops it makes every
        # approved-version run silently use the default filter. Legacy snapshots
        # predating this key carry None, which renders the rule's default filter.
        row_filter = ref.get("row_filter")
        return AppliedRule(
            id=ref.get("applied_rule_id"),
            binding_id=binding_id,
            rule_id=str(ref.get("rule_id", "")),
            pinned_version=int(registry_version) if isinstance(registry_version, int) else None,
            severity_override=ref.get("severity_override"),
            pass_threshold=pass_threshold if isinstance(pass_threshold, int) else None,
            row_filter=row_filter if isinstance(row_filter, str) and row_filter.strip() else None,
            column_mapping=column_mapping if isinstance(column_mapping, list) else [],
            user_metadata=user_metadata if isinstance(user_metadata, dict) else {},
        )

    def _current_version(self, binding_id: str) -> int:
        rows = self._sql.select_rows(self._tables, ["version"], where={"binding_id": binding_id})
        if not rows:
            raise LookupError(f"Monitored table not found: {binding_id}")
        value = rows[0][0]
        return int(value) if value not in (None, "") else 0

    def _current_approved_snapshot(self, detail: Any) -> dict[str, Any]:
        """Build the reference ``state_json`` from the binding's current approved rows.

        Determines which applied rules belong to the binding's approved set
        (scoped by ``applied_rule_id``, excluding directly-authored rules) and
        the RESOLVED registry version each was rendered at, by reading the
        approved ``dq_resolved_rules`` rows via
        ``RulesCatalogService.get_approved_checks_for_table``. Returns
        ``state_json`` carrying, per approved applied rule, the reference the
        runner payload is reconstructed from (``rule_refs``), the display
        metadata (``applied_rules``), and the rendered ``check_count``.
        """
        applied_ids = {s.applied_rule.id for s in detail.applied_rules if s.applied_rule.id}
        all_checks = self._rules_catalog.get_approved_checks_for_table(detail.table.table_fqn)
        # Resolved registry version per approved applied rule, plus how many
        # rendered checks it contributes — read straight off the frozen
        # ``dq_resolved_rules`` checks (their ``user_metadata`` carries both).
        resolved_version: dict[str, int] = {}
        check_count = 0
        for check in all_checks:
            if not isinstance(check, dict):
                continue
            metadata = check.get("user_metadata") or {}
            applied_rule_id = metadata.get("applied_rule_id")
            if not isinstance(applied_rule_id, str) or applied_rule_id not in applied_ids:
                continue
            check_count += 1
            raw_version = metadata.get("registry_version")
            if raw_version is None or applied_rule_id in resolved_version:
                continue
            try:
                resolved_version[applied_rule_id] = int(raw_version)
            except (TypeError, ValueError):
                continue
        return self._build_state(detail, resolved_version, check_count)

    @staticmethod
    def _build_state(detail: Any, resolved_version: dict[str, int], check_count: int) -> dict[str, Any]:
        """Assemble the frozen references + display metadata for the approved set.

        ``rule_refs`` is the render source (:meth:`get_checks` /
        :meth:`Materializer.render_applied_checks`); ``applied_rules`` mirrors
        it with extra display-only fields the version picker shows;
        ``check_count`` caches the rendered check total for
        :meth:`snapshot_counts_many`.
        """
        rule_refs: list[dict[str, Any]] = []
        applied: list[dict[str, Any]] = []
        for summary in detail.applied_rules:
            ar = summary.applied_rule
            if ar.id not in resolved_version:
                continue
            registry_version = resolved_version[ar.id]
            rule_refs.append({"applied_rule_id": ar.id, "registry_version": registry_version, **_reference_fields(ar)})
            applied.append(
                {
                    "applied_rule_id": ar.id,
                    "rule_id": ar.rule_id,
                    "registry_version": registry_version,
                    "pinned_version": ar.pinned_version,
                    "severity_override": ar.severity_override,
                    "column_mapping": ar.column_mapping,
                    "rule_name": summary.rule_name,
                    "rule_dimension": summary.rule_dimension,
                    "rule_severity": summary.rule_severity,
                }
            )
        return {"applied_rules": applied, "rule_refs": rule_refs, "check_count": check_count}

    def _resolve_applied_rule_id(self, rule_id: str) -> str | None:
        rows = self._sql.select_rows(self._quality_rules_table, ["applied_rule_id"], where={"rule_id": rule_id})
        if not rows or not rows[0] or not rows[0][0]:
            return None
        return rows[0][0]

    def _resolve_binding_id(self, applied_rule_id: str) -> str | None:
        rows = self._sql.select_rows(self._applied_table, ["binding_id"], where={"id": applied_rule_id})
        if not rows or not rows[0] or not rows[0][0]:
            return None
        return rows[0][0]

    def _row_to_version(self, row: list[str]) -> MonitoredTableVersion:
        return MonitoredTableVersion(
            id=row[0],
            binding_id=row[1],
            version=int(row[2]) if row[2] not in (None, "") else 0,
            checks_json=[],
            state_json=self._parse_state(row[3]),
            created_by=row[4],
            created_at=self._parse_timestamp(row[5]),
            refrozen_at=self._parse_timestamp(row[6]),
        )

    @staticmethod
    def _parse_state(raw: str | None) -> dict[str, Any]:
        if not raw:
            return {}
        try:
            parsed = json.loads(raw, strict=False)
        except (json.JSONDecodeError, TypeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}

    @staticmethod
    def _parse_timestamp(value: str | None) -> Any:
        if not value:
            return None
        from datetime import datetime

        try:
            return datetime.fromisoformat(str(value).replace(" ", "T"))
        except ValueError:
            return None

    @staticmethod
    def _opt_str(value: str | None) -> str:
        return f"'{escape_sql_string(value)}'" if value else "NULL"
