"""Materializer (Phase 3C) — renders applied registry rules into ``dq_resolved_rules``.

This is the SAFETY-CRITICAL boundary between the Rules Registry (authoring/
governance layer) and the existing, UNCHANGED runner: every
``dq_resolved_rules`` row this module writes must be shaped exactly like a
row a human would have hand-authored through the single-table editor
(``RulesCatalogService``), because the wheel-task runner that executes
checks was not touched by the Rules Registry work and only understands
that shape — see
``docs/superpowers/specs/2026-07-02-rules-registry-design.md`` §7 and §9.

Materialization is **publish-gated, not live-synced**: nothing in this
module runs automatically as a side effect of authoring actions on
``dq_applied_rules`` (apply a rule, pin/unpin a version, set a severity
override). A binding's applied rules only get (re-)materialized when:

* an owner submits the monitored table for review
  (``POST /monitored-tables/{binding_id}/submit``, ``submitMonitoredTable``
  -> :meth:`Materializer.materialize_binding`), or
* a registry rule is approved/published and that propagates to its
  FOLLOWING (unpinned) applications (``POST /registry-rules/{rule_id}/approve``
  -> :meth:`Materializer.rematerialize_for_rule`).

Applying, pinning, or overriding a rule only ever writes to
``dq_applied_rules``; it never touches ``dq_resolved_rules`` until one of
the two publish-triggered calls above runs.

For each ``dq_applied_rules`` row under a monitored table binding, this
renders ONE ``dq_resolved_rules`` row per mapping GROUP in
``column_mapping`` (slots substituted with real columns, non-``None``
parameter values filled in), stamps dimension/severity/polarity/
provenance into ``user_metadata`` (§9 — the runner already aggregates
check ``user_metadata`` into ``dq_metrics.user_metadata``, so this alone
is what makes Runs History/Insights light up, no runner change needed),
and sets ``registry_rule_id``/``registry_version``/``applied_rule_id`` so
the materialized row can always be traced back to its source application.

Idempotency: each materialized row gets a deterministic
``rule_id = f"{applied_rule_id}-{group_index}"`` so re-materializing the
same application upserts in place rather than duplicating. Rows whose
owning application (or a specific mapping group within it) no longer
exists are deleted at the end of :meth:`Materializer.materialize_binding`.

Per-table approval + auto-upgrade (design spec §5): a newly materialized
row always starts at ``draft`` — publishing a registry rule never
auto-approves a table's copy of it. Re-materializing an *existing*,
previously-``approved`` row whose content changed pushes it back to
``pending_approval`` unless the ``auto_upgrade_without_approval`` admin
setting is enabled, in which case a FOLLOWING (``pinned_version IS NULL``)
application's ``approved`` row is silently kept ``approved``. A PINNED
application's content only ever changes because of a direct edit
(``set_severity_override``), which always requires re-review regardless
of the auto-upgrade setting — pins only exempt an application from
*version* upgrades, not from re-approval after an intentional edit.
"""

import json
import logging
from collections.abc import Mapping
from typing import Any

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.rule import compute_rule_fingerprint
from databricks.labs.dqx.utils import is_sql_query_safe

from databricks_labs_dqx_app.backend.apply_time_params import (
    UnboundParameterError,
    assert_no_placeholders,
    binds_every_parameter,
    drop_parameter_keys,
    is_unbound_parameter_value,
    leftover_placeholders,
    must_bind_parameter,
    overlay_parameters,
    parameter_values_for_group,
    substitute_param_placeholders,
    substitute_sql_parameters,
)
from databricks_labs_dqx_app.backend.registry_models import (
    RESERVED_DIMENSION_KEY,
    RESERVED_MAPPED_COLUMNS_KEY,
    RESERVED_SEVERITY_KEY,
    AppliedRule,
    ColumnMappingGroup,
    RegistryRule,
    RuleMode,
    RuleParameter,
    RuleSlot,
    RuleVersion,
    get_applied_column_pass_thresholds,
    get_overridable_parameters,
    get_rule_dimension,
    get_rule_name,
    get_rule_pass_threshold,
    get_rule_severity,
    resolve_criticality,
    resolve_pass_threshold,
)
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.sql_check_function import sql_check_function
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol
from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string, strip_sql_line_comments

logger = logging.getLogger(__name__)

_DEFAULT_SEVERITY = "Medium"
_SYNTHETIC_TABLE_PREFIX = "__sql_check__"


class MaterializationError(RuntimeError):
    """Raised by :meth:`Materializer.materialize_binding` for an unknown *binding_id*."""


def _substitute_value(value: Any, group: ColumnMappingGroup, slots: list[RuleSlot]) -> Any:
    """Substitute ``{{slot}}`` placeholder(s) inside a single ``body.arguments`` value.

    A native rule's frozen argument value is always either a ``{{slotName}}``
    placeholder string (the KEY stays the DQX function's real parameter
    name, e.g. ``column`` — only the VALUE is templated), a list of such
    strings, or a plain value with no placeholder at all (left unchanged).
    For a ``"many"`` cardinality slot whose placeholder is the *entire*
    string value, the substitution expands into a LIST of columns (mirrors
    how a "many" slot's mapped value is a comma-separated string); a
    ``"one"`` cardinality slot substitutes in place, matching
    :func:`_substitute_text`.
    """
    if isinstance(value, list):
        return [_substitute_value(item, group, slots) for item in value]
    if not isinstance(value, str):
        return value
    for slot in slots:
        placeholder = f"{{{{{slot.name}}}}}"
        if placeholder not in value:
            continue
        if slot.name not in group:
            raise ValueError(f"Mapping group is missing slot '{slot.name}'")
        mapped = group[slot.name]
        if slot.cardinality == "many":
            if value == placeholder:
                return [c.strip() for c in mapped.split(",") if c.strip()]
            replacement = ", ".join(c.strip() for c in mapped.split(",") if c.strip())
        else:
            replacement = mapped
        value = value.replace(placeholder, replacement)
    return value


def _filter_only_slot_names(slots: list[RuleSlot], definition_filter: str | None) -> frozenset[str]:
    """Return the set of slot names that are referenced ONLY in the filter, not in body.arguments.

    A slot is "filter-only" when its ``{{name}}`` placeholder appears in
    *definition_filter* AND the caller has explicitly designated it as such
    by including it in the filter text.  This set is used by
    :func:`_substitute_arguments` to exclude those slots from the rendered
    function arguments (arity-aware binding, spec §B3).

    Returns an empty frozenset when there is no filter or no slots.
    """
    if not definition_filter or not slots:
        return frozenset()
    return frozenset(slot.name for slot in slots if f"{{{{{slot.name}}}}}" in definition_filter)


def _substitute_arguments(
    body_arguments: dict[str, Any],
    group: ColumnMappingGroup,
    slots: list[RuleSlot],
    parameters: list[RuleParameter],
    definition_filter: str | None = None,
) -> dict[str, Any]:
    """Render a ``dqx_native`` rule's frozen ``arguments`` template against one mapping group.

    The dict KEY is always preserved from *body_arguments* — it is the DQX
    check function's real parameter name (e.g. ``column``) and is
    independent of the author-chosen slot ``name``. Only the VALUE, which
    holds a ``{{slotName}}`` placeholder, is substituted with the mapped
    column(s). Every declared slot must be used inside some argument value
    and mapped in *group* — a slot with no entry in *group* always raises,
    even if (in a malformed definition) its placeholder isn't actually
    referenced anywhere in *body_arguments*.

    Arity-aware binding (spec §B3): after substitution, filter-only columns
    — those whose ``{{slot}}`` placeholder is referenced in *definition_filter*
    — are stripped from any list-typed argument value.  This implements the
    contract that filter-only columns are used solely in the row filter, never
    in the function arguments.
    """
    arguments = {key: _substitute_value(value, group, slots) for key, value in body_arguments.items()}
    for slot in slots:
        if slot.name not in group:
            raise ValueError(f"Mapping group is missing slot '{slot.name}'")
    bound_values = {param.name: param.value for param in parameters if param.value is not None}
    # A ``{{param}}`` token inside an argument value (e.g. ``regex: "{{pattern}}"``) is replaced in
    # place — the same substitution the Test rule panel applies — so the check receives the value
    # under the argument key the author wrote. Only a parameter that no argument references is
    # passed through by name (legacy: the parameter name IS the DQX argument name).
    referenced = set(leftover_placeholders(arguments))
    arguments = {key: substitute_param_placeholders(value, bound_values) for key, value in arguments.items()}
    for name, value in bound_values.items():
        if name not in referenced:
            arguments[name] = value

    # Strip filter-only columns from list-typed argument values (§B3).
    filter_only = _filter_only_slot_names(slots, definition_filter)
    if filter_only:
        # Build the set of real column values that belong exclusively to
        # filter-only slots so we can remove them from list arguments.
        filter_only_columns: set[str] = set()
        for slot in slots:
            if slot.name not in filter_only:
                continue
            mapped = group.get(slot.name, "")
            if slot.cardinality == "many":
                filter_only_columns.update(c.strip() for c in mapped.split(",") if c.strip())
            elif mapped.strip():
                filter_only_columns.add(mapped.strip())
        if filter_only_columns:
            for key, val in arguments.items():
                if isinstance(val, list):
                    arguments[key] = [item for item in val if item not in filter_only_columns]

    return arguments


def _substitute_text(text: str, group: ColumnMappingGroup, slots: list[RuleSlot]) -> str:
    """Replace every ``{{slot}}`` placeholder inside a SQL/lowcode predicate or query string."""
    result = text
    for slot in slots:
        if slot.name not in group:
            raise ValueError(f"Mapping group is missing slot '{slot.name}'")
        value = group[slot.name]
        if slot.cardinality == "many":
            replacement = ", ".join(c.strip() for c in value.split(",") if c.strip())
        else:
            replacement = value
        result = result.replace(f"{{{{{slot.name}}}}}", replacement)
    return result


def _mapped_columns(group: ColumnMappingGroup, slots: list[RuleSlot]) -> list[str]:
    """The real columns a SQL/lowcode check references, in slot-declaration order.

    SQL (*sql_expression*) and low-code (*sql_query*) checks bind their columns
    inside the predicate/query text rather than in a ``column`` argument, so the
    DQX check functions accept a separate ``columns`` list "used for validation
    against the actual input DataFrame, reporting and for constructing name
    prefix" (see :func:`databricks.labs.dqx.check_funcs.sql_expression`). Without
    it the results attribution view — which only reads ``arguments.column`` /
    ``arguments.columns`` — has no columns for these checks, so the by-column
    breakdown is empty for every SQL/low-code rule.

    Each slot value is the mapped column (a ``"many"`` slot carries a
    comma-separated list, exactly as :func:`_substitute_text` expands it).
    Returns the columns de-duplicated with first-seen order preserved so a rule
    referencing the same column in two slots reports it once.
    """
    columns: list[str] = []
    for slot in slots:
        value = group.get(slot.name)
        if not value:
            continue
        if slot.cardinality == "many":
            mapped = [c.strip() for c in value.split(",") if c.strip()]
        else:
            mapped = [value.strip()] if value.strip() else []
        for col in mapped:
            if col not in columns:
                columns.append(col)
    return columns


def _suffix_check_name_with_columns(check: dict[str, Any], group: ColumnMappingGroup, slots: list[RuleSlot]) -> None:
    """Disambiguate a multi-column rule's per-column check names IN PLACE.

    Called only when one applied rule maps to several columns. A check with a
    PINNED name (``check["name"]`` set from the rule's reserved ``name`` tag)
    would otherwise be identical across every column, so the metrics observer
    (which counts failures by name) and the attribution view (which dedupes by
    name) cannot tell the columns apart. Appending the group's mapped column(s)
    makes each check name unique — e.g. ``Value is present (customer_id)`` —
    so per-column results and failure records flow correctly.

    A check WITHOUT a pinned name is left untouched: DQX auto-generates a
    per-column name (``customer_id_is_null``) that is already unique. The rule's
    ``registry_rule_id`` (in user_metadata) is never touched, so by-rule / Genie
    identity grouping still collapses the columns back to one rule.
    """
    name = check.get("name")
    if not name:
        return
    columns = _mapped_columns(group, slots)
    if not columns:
        return
    check["name"] = f"{name} ({', '.join(columns)})"


def render_check(
    *,
    mode: RuleMode,
    version: RuleVersion,
    group: ColumnMappingGroup,
    effective_severity: str,
    per_application_tags: dict[str, Any],
    registry_rule_id: str,
    registry_version: int,
    applied_rule_id: str,
    app_settings: AppSettingsService,
    row_filter: str | None = None,
    pass_threshold: int | None = None,
    apply_parameter_values: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], bool]:
    """Render one materialized ``dq_resolved_rules.check`` dict for one mapping group.

    *app_settings* is only read to resolve the rendered ``criticality``: the
    severity -> criticality mapping is admin-editable via the reserved
    ``severity`` label definition (see ``registry_models.resolve_criticality``).

    Returns ``(check_dict, is_tableless)`` — *is_tableless* is ``True`` only
    for a dataset-level ``sql`` rule with no column slots at all (a genuine
    cross-table aggregate query with nothing to bind to the monitored
    table's own columns), matching the existing
    ``__sql_check__/<name>`` synthetic-FQN convention documented in
    ``app/AGENTS.md`` (Backend).

    Raises:
        ValueError: *mode* is not a supported rule mode, or *group* is
            missing a slot the rule's definition declares.
        UnsafeSqlQueryError: a rendered sql/lowcode predicate or query
            fails :func:`is_sql_query_safe`.
    """
    definition = version.definition
    body = definition.body
    is_tableless = False
    parameters = overlay_parameters(
        definition.parameters,
        apply_parameter_values,
        set(get_overridable_parameters(version.user_metadata, definition.parameters)),
    )
    unbound = [
        param.name
        for param in parameters
        if is_unbound_parameter_value(param.value) and must_bind_parameter(param, bind_all=binds_every_parameter(mode))
    ]
    if unbound:
        raise UnboundParameterError(
            "Unresolved parameter placeholder(s): "
            + ", ".join(f"{{{{{name}}}}}" for name in unbound)
            + ". Enter a value for each parameter before publishing."
        )

    if mode == "dqx_native":
        function = str(body.get("function", ""))
        arguments = _substitute_arguments(
            dict(body.get("arguments", {})),
            group,
            definition.slots,
            parameters,
            definition_filter=definition.filter,
        )
        # A native check that accepts a ``negate`` argument surfaces it in the
        # authoring UI as the PASS/FAIL polarity switcher rather than a raw
        # boolean parameter (item 11). Polarity is therefore the single source
        # of truth for negation: a non-null ``polarity`` on a native rule means
        # "this function supports negate" and we inject the boolean here.
        # ``polarity is None`` for native checks WITHOUT a ``negate`` argument,
        # so this leaves those untouched — no spurious ``negate`` key.
        if version.polarity is not None:
            arguments["negate"] = version.polarity == "fail"
        check_inner: dict[str, Any] = {"function": function, "arguments": arguments}
    elif mode in ("sql", "lowcode"):
        negate = version.polarity == "fail"
        if sql_check_function(body) == "sql_query":
            query = _substitute_text(str(body.get("sql_query", "")), group, definition.slots)
            query = substitute_sql_parameters(query, parameters)
            # Comments (e.g. a leading `-- explanation` block, item 6) are inert
            # at runtime; strip them before the keyword scan so their prose can't
            # trip it. The stored `query` keeps its comments for round-trip.
            if not is_sql_query_safe(strip_sql_line_comments(query)):
                raise UnsafeSqlQueryError(
                    "The registry rule's SQL query contains prohibited statements and cannot be materialized."
                )
            arguments = {"query": query, "negate": negate}
            # A low-code advanced (group-by) rule folds its group-by columns
            # into ``body.merge_columns`` so the ``sql_query`` check joins the
            # per-group violation result back onto the source rows (row-level
            # semantics). Each entry is a ``{{slot}}`` reference substituted
            # against the mapping group exactly like the query itself.
            merge_columns = body.get("merge_columns")
            if isinstance(merge_columns, list) and merge_columns:
                arguments["merge_columns"] = [
                    _substitute_text(str(col), group, definition.slots) for col in merge_columns
                ]
            check_inner = {"function": "sql_query", "arguments": arguments}
            is_tableless = not definition.slots
        else:
            expression = _substitute_text(str(body.get("predicate", "")), group, definition.slots)
            expression = substitute_sql_parameters(expression, parameters)
            # Comments (e.g. a leading `-- explanation` block, item 6) are inert
            # at runtime — Spark's F.expr lexer skips `--` lines — so strip them
            # before the keyword scan. The stored `expression` keeps its comments
            # so the explanation survives to the applied rule and Spark ignores it.
            if not is_sql_query_safe(strip_sql_line_comments(expression)):
                raise UnsafeSqlQueryError(
                    "The registry rule's SQL predicate contains prohibited statements and cannot be materialized."
                )
            arguments = {"expression": expression, "negate": negate}
            # Surface the rule's mapped columns (see the sql_query branch and
            # _mapped_columns) so DQX validates/reports them and the results
            # by-column breakdown populates for SQL-expression rules.
            mapped_columns = _mapped_columns(group, definition.slots)
            if mapped_columns:
                arguments["columns"] = mapped_columns
            check_inner = {"function": "sql_expression", "arguments": arguments}
    else:
        raise ValueError(f"Unsupported rule mode: {mode}")

    user_metadata = _build_user_metadata(
        rule_tags=version.user_metadata,
        per_application_tags=per_application_tags,
        effective_severity=effective_severity,
        polarity=version.polarity,
        registry_rule_id=registry_rule_id,
        registry_version=registry_version,
        applied_rule_id=applied_rule_id,
    )

    # Resolve and always-emit the effective pass threshold (per-column →
    # per-rule → registry-rule default → admin default) so the check's
    # user_metadata always carries a concrete value for breach evaluation.
    # When the feature is disabled, emit nothing (breach eval is skipped
    # server-side by passing resolve_threshold=None in dq_results.py).
    if app_settings.get_pass_threshold_enabled():
        cols = _mapped_columns(group, definition.slots)
        col_map = get_applied_column_pass_thresholds(per_application_tags)
        overrides = [col_map[c] for c in cols if c in col_map]
        column_override = max(overrides) if overrides else None
        effective = resolve_pass_threshold(
            column_override=column_override,
            rule_override=pass_threshold,
            registry_default=get_rule_pass_threshold(version.user_metadata) if version else None,
            admin_default=app_settings.get_default_pass_threshold(),
        )
        user_metadata = {**user_metadata, "pass_threshold": str(effective)}

    check_dict: dict[str, Any] = {
        "criticality": resolve_criticality(effective_severity, app_settings),
        "check": check_inner,
        "user_metadata": user_metadata,
    }
    name = get_rule_name(version.user_metadata)
    if name:
        check_dict["name"] = name
    error_message = definition.error_message
    if error_message:
        check_dict["message_expr"] = error_message
    # Applied ``row_filter`` *replaces* the rule's default ``definition.filter``
    # (it does not AND with it). Empty/None on the application inherits the rule
    # default. Slot placeholders ({{slot}}) are substituted so the filter can
    # reference mapped columns.
    effective_filter = (row_filter or "").strip() or (definition.filter or "").strip() or None
    if effective_filter:
        substituted_filter = _substitute_text(effective_filter, group, definition.slots)
        # SECURITY: the stored filter was validated as safe at persist time, but
        # {{slot}} placeholders are substituted here with column_mapping VALUES
        # that are free-form and never sanitized — a malicious APPLY-holder
        # could inject a prohibited statement through them. Re-validate the
        # SUBSTITUTED filter as the WHERE clause it becomes at runtime. Comments
        # are inert (Spark's F.expr lexer skips `--` lines) so strip them first.
        wrapped_filter = f"SELECT * FROM _t WHERE ({strip_sql_line_comments(substituted_filter)})"
        if not is_sql_query_safe(wrapped_filter):
            raise UnsafeSqlQueryError(
                "The rule's population filter contains prohibited statements and cannot be materialized."
            )
        check_dict["filter"] = substituted_filter
    # Stamp the mapped columns into user_metadata as a JSON array so the results
    # attribution view can recover a check's columns uniformly across modes —
    # essential for sql_query, whose check function rejects a `columns` argument
    # (so its columns can't live in `check.arguments`). Only when non-empty, so a
    # tableless/no-column check's metadata is unchanged.
    mapped_columns = _mapped_columns(group, version.definition.slots)
    if mapped_columns:
        check_dict["user_metadata"][RESERVED_MAPPED_COLUMNS_KEY] = json.dumps(mapped_columns)
    assert_no_placeholders(check_inner)
    return check_dict, is_tableless


def _build_user_metadata(
    *,
    rule_tags: dict[str, Any],
    per_application_tags: dict[str, Any],
    effective_severity: str,
    polarity: str | None,
    registry_rule_id: str,
    registry_version: int,
    applied_rule_id: str,
) -> dict[str, str]:
    merged: dict[str, str] = {}
    for k, v in rule_tags.items():
        if isinstance(k, str) and isinstance(v, str):
            merged[k] = v
    for k, v in (per_application_tags or {}).items():
        if isinstance(k, str) and isinstance(v, str):
            merged[k] = v
    dimension = get_rule_dimension(rule_tags)
    if dimension:
        merged[RESERVED_DIMENSION_KEY] = dimension
    merged[RESERVED_SEVERITY_KEY] = effective_severity
    if polarity:
        merged["polarity"] = polarity
    merged["registry_rule_id"] = registry_rule_id
    merged["registry_version"] = str(registry_version)
    merged["applied_rule_id"] = applied_rule_id
    return merged


def _slugify(value: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in value.strip().lower()).strip("_") or "check"


class Materializer:
    """Renders applied registry rules into ``dq_resolved_rules`` rows (Phase 3C).

    Reads live application state (``dq_applied_rules`` via
    :class:`MonitoredTableService`) and the registry's frozen publish
    snapshots (``dq_rule_versions`` via :class:`RegistryService`), and
    writes/upserts/cleans-up ``dq_resolved_rules`` rows accordingly.
    """

    def __init__(
        self,
        sql: OltpExecutorProtocol,
        registry: RegistryService,
        monitored_tables: MonitoredTableService,
        app_settings: AppSettingsService,
    ) -> None:
        self._sql = sql
        self._registry = registry
        self._monitored_tables = monitored_tables
        self._app_settings = app_settings
        self._quality_rules_table = sql.fqn("dq_resolved_rules")
        self._check_col = sql.q("check")

    def materialize_binding(self, binding_id: str) -> list[str]:
        """Materialize every applied rule under *binding_id*.

        Returns the sorted list of materialized ``dq_resolved_rules.rule_id``
        values written (for diagnostics/tests).

        Raises:
            MaterializationError: *binding_id* does not exist.
        """
        detail = self._monitored_tables.get(binding_id)
        if detail is None:
            raise MaterializationError(f"Monitored table not found: {binding_id}")

        auto_upgrade = self._app_settings.get_auto_upgrade_without_approval()
        written_ids: set[str] = set()
        applied_ids: set[str] = set()

        for summary in detail.applied_rules:
            applied = summary.applied_rule
            if not applied.id:
                continue
            applied_ids.add(applied.id)
            expected_ids = self._materialize_applied_rule(detail.table.table_fqn, applied, auto_upgrade)
            written_ids.update(expected_ids)

        self._cleanup_orphans(table_fqn=detail.table.table_fqn, applied_ids=applied_ids, written_ids=written_ids)
        return sorted(written_ids)

    def _resolve_registry(
        self,
        applied: AppliedRule,
        *,
        rules: Mapping[str, RegistryRule] | None = None,
        versions: Mapping[tuple[str, int], RuleVersion] | None = None,
        allow_deleted_rule: bool = False,
    ) -> tuple[RegistryRule | None, int, RuleVersion] | None:
        """Resolve an applied rule to its ``(registry_rule, version_number, snapshot)``.

        This is the ONLY place the ``get_rule`` + ``get_version`` OLTP lookups
        happen for a render. When *rules* / *versions* preloaded maps are
        supplied (batch path), they are consulted instead of the per-id
        ``RegistryService`` calls — so a batch caller pays two grouped queries
        for N applications rather than ``2N`` sequential round-trips. The
        resolution logic (missing rule, unpublished version, missing snapshot)
        is identical either way, so single- and batch-path renders stay
        byte-identical.

        Returns ``None`` (with the same warning logs as before) when the applied
        rule can't be resolved at all.

        With *allow_deleted_rule*, a reference that pins a version still resolves
        after its registry rule was deleted (``registry_rule`` is then None):
        deleting a rule removes only its ``dq_rules`` row, and the pinned
        ``dq_rule_versions`` snapshot is all a render needs. Frozen table
        versions pass it, so a later delete doesn't rewrite approved history.
        Live renders don't: a rule can't be deleted while it's applied.
        """
        registry_rule = rules.get(applied.rule_id) if rules is not None else self._registry.get_rule(applied.rule_id)
        if not applied.id or (registry_rule is None and not (allow_deleted_rule and applied.pinned_version)):
            logger.warning("Skipping applied rule %s: registry rule %s not found", applied.id, applied.rule_id)
            return None

        version_number = applied.pinned_version or (registry_rule.version if registry_rule else 0)
        if version_number <= 0:
            logger.warning("Skipping applied rule %s: rule %s has no published version", applied.id, applied.rule_id)
            return None

        if versions is not None:
            version_snapshot = versions.get((applied.rule_id, version_number))
        else:
            version_snapshot = self._registry.get_version(applied.rule_id, version_number)
        if version_snapshot is None:
            logger.warning(
                "Skipping applied rule %s: version %d of rule %s not found", applied.id, version_number, applied.rule_id
            )
            return None
        return registry_rule, version_number, version_snapshot

    def _iter_rendered_checks(
        self,
        table_fqn: str,
        applied: AppliedRule,
        *,
        rules: Mapping[str, RegistryRule] | None = None,
        versions: Mapping[tuple[str, int], RuleVersion] | None = None,
        allow_deleted_rule: bool = False,
    ) -> list[tuple[str, str, dict[str, Any]]] | None:
        """Resolve + render an applied rule's mapping groups WITHOUT writing anything.

        The single shared rendering path used by both
        :meth:`_materialize_applied_rule` (which then upserts the rows) and
        :meth:`render_binding_checks` (which only collects the check dicts) —
        so the draft-run render is byte-identical to what materialization
        would persist.

        Returns ``None`` when the applied rule can't be resolved at all
        (missing registry rule / no ``applied.id`` / unpublished version /
        missing version snapshot) — the caller must then leave any existing
        materialized rows untouched, matching the pre-refactor behaviour where
        these early returns skipped ``_delete_stale_groups``. Otherwise returns
        the ``(row_id, row_table_fqn, check_dict)`` tuples in mapping-group
        order — possibly EMPTY when every group failed to render, which the
        materializer treats as "this application now renders no rows" and
        cleans up accordingly.

        Registry resolution (the ``get_rule`` + ``get_version`` round-trips) is
        delegated to :meth:`_resolve_registry`; passing a preloaded
        *rules*/*versions* map lets a batch caller resolve every application's
        registry rows in two grouped queries and share them here without any
        per-application round-trip (see :meth:`render_binding_checks_many`).
        """
        resolved = self._resolve_registry(
            applied, rules=rules, versions=versions, allow_deleted_rule=allow_deleted_rule
        )
        if resolved is None:
            return None
        registry_rule, version_number, version_snapshot = resolved
        # ``_resolve_registry`` already rejected a falsy ``applied.id`` (returning
        # None), so it is a real str here — narrow it for the type checker.
        applied_id = applied.id or ""
        effective_severity = (
            applied.severity_override or get_rule_severity(version_snapshot.user_metadata) or _DEFAULT_SEVERITY
        )
        # Render with the mode FROZEN into the version snapshot, not the live
        # rule's mode: an approved rule is editable in place (its mode can be
        # switched, e.g. native -> sql, before the revision is re-approved as
        # vN+1), so a follower still serving vN must render vN's frozen mode or
        # the snapshot's body would be interpreted under the wrong mode. Legacy
        # snapshots written before mode was frozen carry ``None`` — fall back to
        # the live rule's mode for those.
        rendered_mode = version_snapshot.mode or (registry_rule.mode if registry_rule else None)
        if rendered_mode is None:
            # A legacy snapshot of a deleted rule: without the live rule its mode is unknown.
            logger.warning("Skipping applied rule %s: rule %s was deleted", applied.id, applied.rule_id)
            return None
        # When ONE applied rule maps to MULTIPLE columns (several mapping
        # groups), each group renders a separate check — but they all inherit
        # the rule's single pinned name. Everything downstream keys on
        # ``check_name`` (the metrics observer counts failures by name, the
        # attribution view dedupes by name, the results/Genie views group by it),
        # so identically-named per-column checks collapse to one and their
        # failure counts merge — the by-column breakdown then shows a single
        # column with pooled counts. Suffixing each check's name with its own
        # column(s) makes the N checks distinct, so attribution keeps all N and
        # the observer counts each column's failures separately (per-column
        # results + failure records flow correctly). Rule IDENTITY is unchanged
        # — ``registry_rule_id`` still ties them to one rule, so by-rule and
        # Genie groupings (COALESCE(registry_rule_id, check_name)) are unaffected.
        multi_column = len(applied.column_mapping) > 1
        rendered: list[tuple[str, str, dict[str, Any]]] = []
        definition = version_snapshot.definition
        for idx, raw_group in enumerate(applied.column_mapping):
            row_id = f"{applied_id}-{idx}"
            group = drop_parameter_keys(raw_group, definition.parameters, definition.slots)
            try:
                check, is_tableless = render_check(
                    mode=rendered_mode,
                    version=version_snapshot,
                    group=group,
                    effective_severity=effective_severity,
                    per_application_tags=applied.user_metadata,
                    registry_rule_id=applied.rule_id,
                    registry_version=version_number,
                    applied_rule_id=applied_id,
                    app_settings=self._app_settings,
                    row_filter=applied.row_filter,
                    pass_threshold=applied.pass_threshold,
                    apply_parameter_values=parameter_values_for_group(applied.user_metadata, group),
                )
            except (ValueError, UnsafeSqlQueryError):  # UnboundParameterError is a ValueError
                logger.warning("Failed to render applied rule %s group %d", applied.id, idx, exc_info=True)
                continue
            if multi_column:
                _suffix_check_name_with_columns(check, group, version_snapshot.definition.slots)
            row_table_fqn = self._resolve_table_fqn(table_fqn, is_tableless, applied.rule_id, version_snapshot)
            rendered.append((row_id, row_table_fqn, check))
        return rendered

    def _materialize_applied_rule(self, table_fqn: str, applied: AppliedRule, auto_upgrade: bool) -> set[str]:
        rendered = self._iter_rendered_checks(table_fqn, applied)
        if rendered is None:
            return set()

        # DATA-LOSS GUARD: an EMPTY render is only a legitimate "this
        # application materializes no rows" signal when the application had no
        # mapping groups to begin with. When it DID have groups but every one
        # failed to render (e.g. an auto-upgraded rule's new version no longer
        # exposes the slots this follower's stored column_mapping binds), an
        # empty result must NOT be treated as delete-all: doing so would
        # ``_delete_stale_groups(expected=∅)`` and wipe every approved
        # ``dq_resolved_rules`` row for this application, then the downstream
        # re-freeze would empty the frozen snapshot and leave the binding
        # unrunnable. Instead leave the existing rows untouched (mirroring the
        # ``rendered is None`` early-return) so the previous approved checks
        # keep serving; the mismatch surfaces for re-review rather than as
        # silent loss.
        if not rendered and applied.column_mapping:
            existing_ids = self._existing_group_ids(applied.id)
            logger.warning(
                "All %d mapping group(s) failed to render for applied rule %s (rule %s); "
                "keeping %d existing materialized row(s) intact for re-review",
                len(applied.column_mapping),
                applied.id,
                applied.rule_id,
                len(existing_ids),
            )
            return existing_ids

        pinned = applied.pinned_version is not None
        expected_ids: set[str] = set()
        for row_id, row_table_fqn, check in rendered:
            # Every rendered row of one applied rule shares the resolved
            # version; recover it from the provenance stamp render_check writes
            # so the upsert keeps its original numeric ``version`` column.
            version_number = int(check["user_metadata"]["registry_version"])
            self._upsert_materialized_row(
                row_id=row_id,
                table_fqn=row_table_fqn,
                check=check,
                version_number=version_number,
                applied=applied,
                pinned=pinned,
                auto_upgrade=auto_upgrade,
            )
            expected_ids.add(row_id)

        # A group that failed to render (e.g. a parameter value is now required but was never
        # stored) must not take its previously materialized row down with it: keep serving the
        # last good check until the value is supplied. Only groups that no longer exist in the
        # mapping are stale.
        failed_ids = {f"{applied.id}-{idx}" for idx in range(len(applied.column_mapping))} - expected_ids
        kept_ids = failed_ids & self._existing_group_ids(applied.id) if failed_ids else set()
        if kept_ids:
            logger.warning(
                "Keeping %d previously materialized row(s) for applied rule %s whose group failed to render",
                len(kept_ids),
                applied.id,
            )
        self._delete_stale_groups(applied.id, expected_ids | kept_ids)
        return expected_ids | kept_ids

    def _resolve_table_fqn(self, table_fqn: str, is_tableless: bool, rule_id: str, version: RuleVersion) -> str:
        if not is_tableless:
            return table_fqn
        name = get_rule_name(version.user_metadata) or rule_id
        return f"{_SYNTHETIC_TABLE_PREFIX}/{_slugify(name)}"

    def _upsert_materialized_row(
        self,
        *,
        row_id: str,
        table_fqn: str,
        check: dict[str, Any],
        version_number: int,
        applied: AppliedRule,
        pinned: bool,
        auto_upgrade: bool,
    ) -> None:
        existing = self._get_materialized_row(row_id)
        check_json = json.dumps(check, sort_keys=True)
        check_expr = self._sql.json_literal_expr(json.dumps(check))
        # dqx-core per-rule fingerprint, stored so the dq_rules_core view can
        # expose it (same contract as RulesCatalogService's authored rows).
        e_fp = escape_sql_string(compute_rule_fingerprint(check))

        if existing is None:
            self._sql.execute(
                f"INSERT INTO {self._quality_rules_table} "
                f"(rule_id, table_fqn, {self._check_col}, version, status, source, "
                "registry_rule_id, registry_version, applied_rule_id, rule_fingerprint, "
                "created_by, created_at, updated_by, updated_at) "
                f"VALUES ('{escape_sql_string(row_id)}', '{escape_sql_string(table_fqn)}', {check_expr}, "
                f"{version_number}, 'draft', 'registry', '{escape_sql_string(applied.rule_id)}', "
                f"{version_number}, '{escape_sql_string(applied.id or '')}', '{e_fp}', "
                f"{self._opt_str(applied.created_by)}, now(), {self._opt_str(applied.created_by)}, now())"
            )
            return

        existing_status, existing_registry_version, existing_check_json = existing
        content_changed = existing_check_json != check_json
        # A DIRECT edit (severity override, unpin, or any change that leaves the
        # resolved registry version untouched) must always return an approved
        # row to review — only a genuine VERSION move of an unpinned follower is
        # eligible for the auto-upgrade "keep approved" shortcut. Legacy rows
        # with no recorded registry_version can't be proven to be a version
        # move, so they take the safe (re-review) branch.
        version_changed = existing_registry_version is not None and existing_registry_version != version_number
        new_status = self._decide_status(existing_status, content_changed, pinned, auto_upgrade, version_changed)
        self._sql.execute(
            f"UPDATE {self._quality_rules_table} SET "
            f"  table_fqn = '{escape_sql_string(table_fqn)}', "
            f"  {self._check_col} = {check_expr}, "
            f"  version = {version_number}, "
            f"  status = '{escape_sql_string(new_status)}', "
            "  source = 'registry', "
            f"  registry_rule_id = '{escape_sql_string(applied.rule_id)}', "
            f"  registry_version = {version_number}, "
            f"  applied_rule_id = '{escape_sql_string(applied.id or '')}', "
            f"  rule_fingerprint = '{e_fp}', "
            "  updated_at = now() "
            f"WHERE rule_id = '{escape_sql_string(row_id)}'"
        )

    @staticmethod
    def _decide_status(
        existing_status: str,
        content_changed: bool,
        pinned: bool,
        auto_upgrade: bool,
        version_changed: bool,
    ) -> str:
        if not content_changed:
            return existing_status
        if existing_status == "approved":
            # An approved row whose content changed falls into three cases:
            #   * Same resolved version (version_changed=False) — e.g. a
            #     severity override — always returns to review.
            #   * A pinned row always returns to review: a pin's content only
            #     changes through a deliberate edit (severity override, or a pin
            #     bump to a different version), which is exactly what re-approval
            #     exists to gate.
            #   * A genuine VERSION move of an unpinned follower is eligible to
            #     stay approved, but only when the admin enabled auto-upgrade;
            #     otherwise it returns to review. Unpinning FROM a stale pinned
            #     version also moves the resolved version, so it lands in this
            #     branch and is (correctly) treated as a version move rather
            #     than a same-version edit.
            if pinned or not version_changed:
                return "pending_approval"
            return "approved" if auto_upgrade else "pending_approval"
        if existing_status == "rejected":
            return "draft"
        return existing_status

    def _get_materialized_row(self, row_id: str) -> tuple[str, int | None, str] | None:
        check_text = self._sql.select_json_text(self._check_col)
        e = escape_sql_string(row_id)
        sql = (
            f"SELECT status, registry_version, {check_text} "  # noqa: S608
            f"FROM {self._quality_rules_table} WHERE rule_id = '{e}'"
        )
        rows = self._sql.query(sql)
        if not rows:
            return None
        status, registry_version_raw, check_json_raw = rows[0][0], rows[0][1], rows[0][2]
        try:
            normalized = json.dumps(json.loads(check_json_raw), sort_keys=True) if check_json_raw else ""
        except json.JSONDecodeError:
            normalized = check_json_raw or ""
        registry_version = int(registry_version_raw) if registry_version_raw not in (None, "") else None
        return status, registry_version, normalized

    def _existing_group_ids(self, applied_rule_id: str | None) -> set[str]:
        """Return the ``dq_resolved_rules.rule_id``s currently materialized for *applied_rule_id*.

        Used by :meth:`_materialize_applied_rule` to preserve (and keep
        counting as "expected") the rows of an application whose every mapping
        group failed to render against the resolved version — so orphan
        cleanup never treats them as stale.
        """
        if not applied_rule_id:
            return set()
        e = escape_sql_string(applied_rule_id)
        rows = self._sql.query(
            f"SELECT rule_id FROM {self._quality_rules_table} WHERE applied_rule_id = '{e}'"  # noqa: S608
        )
        return {row[0] for row in rows if row and row[0]}

    def _delete_stale_groups(self, applied_rule_id: str | None, expected_ids: set[str]) -> None:
        if not applied_rule_id:
            return
        e = escape_sql_string(applied_rule_id)
        sql = (
            f"SELECT rule_id FROM {self._quality_rules_table} "  # noqa: S608
            f"WHERE applied_rule_id = '{e}'"
        )
        rows = self._sql.query(sql)
        for row in rows:
            existing_id = row[0]
            if existing_id not in expected_ids:
                self._sql.delete(self._quality_rules_table, where={"rule_id": existing_id})

    def _cleanup_orphans(self, *, table_fqn: str, applied_ids: set[str], written_ids: set[str]) -> None:
        """Delete materialized rows whose owning applied rule is gone.

        Column-backed rows are limited to this binding's stored *table_fqn* (the
        same exact string written at INSERT; Unity Catalog FQNs are compared as
        persisted, not case-folded). Tableless SQL-check rows
        (``__sql_check__/<name>``) are cleaned for any binding whose
        ``applied_rule_id`` is no longer in ``dq_applied_rules``; still-applied
        tableless checks on other bindings are left intact.
        """
        e_table = escape_sql_string(table_fqn)
        e_prefix = escape_sql_string(f"{_SYNTHETIC_TABLE_PREFIX}/")
        applied_table = self._sql.fqn("dq_applied_rules")
        not_in_clause = ""
        if applied_ids:
            placeholders = ", ".join(f"'{escape_sql_string(i)}'" for i in applied_ids)
            not_in_clause = f"AND r.applied_rule_id NOT IN ({placeholders}) "
        sql = (
            f"SELECT r.rule_id, r.applied_rule_id FROM {self._quality_rules_table} r "  # noqa: S608
            f"WHERE r.applied_rule_id IS NOT NULL {not_in_clause}"
            f"AND (r.table_fqn = '{e_table}' OR ("
            f"starts_with(r.table_fqn, '{e_prefix}') "
            f"AND NOT EXISTS (SELECT 1 FROM {applied_table} a WHERE a.id = r.applied_rule_id)))"
        )
        rows = self._sql.query(sql)
        for row in rows:
            existing_id = row[0]
            if existing_id not in written_ids:
                self._sql.delete(self._quality_rules_table, where={"rule_id": existing_id})

    @staticmethod
    def _opt_str(value: str | None) -> str:
        return f"'{escape_sql_string(value)}'" if value else "NULL"

    def render_binding_checks(self, binding_id: str, rule_ids: list[str] | None = None) -> list[dict[str, Any]]:
        """Render the binding's CURRENT persisted applied-rules state to check dicts.

        Read-only draft-run source (design spec §4.1, ``source == draft``):
        renders every applied rule under *binding_id* through the SAME
        :meth:`_iter_rendered_checks` path materialization uses, but writes
        NOTHING to ``dq_resolved_rules``. The returned list is exactly the
        shape the runner consumes (same as
        ``RulesCatalogService.get_approved_checks_for_table`` output), so a
        draft run of a monitored table executes its live authored state
        without waiting for approval/materialization.

        When *rule_ids* is set, only applications whose registry ``rule_id``
        is listed are rendered — enabling a per-rule draft run without
        executing the whole binding.

        Reflects the PERSISTED applied-rule state only — staged-but-unsaved
        editor edits are not included (the UI must save first). For an
        approved binding with no pending edits this equals the frozen
        snapshot / materialized output.

        Raises:
            MaterializationError: *binding_id* does not exist.
        """
        detail = self._monitored_tables.get(binding_id)
        if detail is None:
            raise MaterializationError(f"Monitored table not found: {binding_id}")

        allowed = set(rule_ids) if rule_ids else None
        checks: list[dict[str, Any]] = []
        for summary in detail.applied_rules:
            applied = summary.applied_rule
            if not applied.id:
                continue
            if allowed is not None and applied.rule_id not in allowed:
                continue
            rendered = self._iter_rendered_checks(detail.table.table_fqn, applied)
            if rendered is None:
                continue
            checks.extend(check for _row_id, _row_fqn, check in rendered)
        return checks

    def render_applied_checks(self, table_fqn: str, applied_rules: list[AppliedRule]) -> list[dict[str, Any]]:
        """Render a GIVEN list of applied-rule references to runner-shaped check dicts.

        The reference-resolution counterpart of :meth:`render_binding_checks`:
        instead of reading a binding's LIVE ``dq_applied_rules`` state, it
        renders the exact *applied_rules* handed in — each expected to pin an
        explicit registry version (``pinned_version`` set to the version that
        was resolved when the reference was frozen). Resolving every reference
        against the IMMUTABLE ``dq_rule_versions`` snapshot reproduces the same
        check dicts materialization persisted, so a frozen monitored-table
        version can store lightweight references
        (:class:`~.monitored_table_versions.MonitoredTableVersionService`)
        rather than a full copy of the rendered rule set, and reconstruct the
        runner payload on demand.

        The only value that is NOT reproduced from immutable state is the
        rendered ``criticality`` — :func:`render_check` resolves it through the
        admin-editable severity->criticality mapping (``app_settings``), so a
        later change to that global policy is reflected on the next resolve.
        The frozen ``severity`` tag itself (from the pinned version snapshot,
        plus any per-application ``severity_override``) is fully reproducible.

        Registry rows for every reference are resolved in two grouped queries
        (``get_rules_many`` + ``get_versions_many``) and shared across the
        per-reference renders — no per-reference round-trip.
        """
        rows = self.render_applied_check_rows(table_fqn, applied_rules, allow_deleted_rule=True)
        return [check for _row_id, _row_fqn, check in rows]

    def render_applied_check_rows(
        self, table_fqn: str, applied_rules: list[AppliedRule], *, allow_deleted_rule: bool = False
    ) -> list[tuple[str, str, dict[str, Any]]]:
        """Like :meth:`render_applied_checks`, but each check with the row it materializes to.

        Returns ``(row_id, row_table_fqn, check)`` per rendered check. *row_id*
        is the ``dq_resolved_rules.rule_id`` the materializer writes, and
        *row_table_fqn* is *table_fqn*, or ``__sql_check__/<name>`` for a
        cross-table rule's check (which runs on its own, not in the table's
        frozen version).

        Set *allow_deleted_rule* only to replay a frozen version, whose rules
        may since have been deleted from the registry. Without it such a rule
        renders nothing, which is also what submitting the table would do.
        """
        resolvable = [a for a in applied_rules if a.id]
        if not resolvable:
            return []
        rules = self._registry.get_rules_many({a.rule_id for a in resolvable})
        version_pairs: set[tuple[str, int]] = set()
        for applied in resolvable:
            registry_rule = rules.get(applied.rule_id)
            version_number = applied.pinned_version or (registry_rule.version if registry_rule else 0)
            if version_number > 0:
                version_pairs.add((applied.rule_id, version_number))
        versions = self._registry.get_versions_many(version_pairs)

        rows: list[tuple[str, str, dict[str, Any]]] = []
        for applied in resolvable:
            rendered = self._iter_rendered_checks(
                table_fqn, applied, rules=rules, versions=versions, allow_deleted_rule=allow_deleted_rule
            )
            if rendered is not None:
                rows.extend(rendered)
        return rows

    def render_binding_checks_counts_many(self, bindings: list[tuple[str, str]]) -> dict[str, int]:
        """Batched draft-render CHECK COUNT for many *(binding_id, table_fqn)* pairs.

        The bounded-query counterpart of calling :meth:`render_binding_checks`
        in a loop: it produces the SAME per-binding count (the number of checks
        a draft run would render) but resolves the registry rows for EVERY
        binding's applications in a constant handful of grouped queries instead
        of ``~3N + 2·ΣR`` sequential round-trips (N bindings, R applied rules
        each):

        1. ONE grouped ``dq_applied_rules`` query for all bindings' applications
           (:meth:`MonitoredTableService.list_applied_rules_many`);
        2. ONE ``dq_rules`` ``IN (...)`` query for the distinct rule ids
           (:meth:`RegistryService.get_rules_many`);
        3. ONE ``dq_rule_versions`` predicate-OR query for the distinct
           ``(rule_id, version)`` pairs (:meth:`RegistryService.get_versions_many`).

        Rendering then runs purely in-memory per binding through the SAME
        :meth:`_iter_rendered_checks` path — so each count is byte-identical to
        what the per-binding :meth:`render_binding_checks` would return. A
        binding whose applications all fail to resolve counts 0. Bindings not
        present in *bindings* are absent from the result; an empty input issues
        no query and returns ``{{}}``.
        """
        if not bindings:
            return {}
        binding_fqns = {binding_id: table_fqn for binding_id, table_fqn in bindings}
        applied_by_binding = self._monitored_tables.list_applied_rules_many(list(binding_fqns))

        rule_ids: set[str] = set()
        for applied_rules in applied_by_binding.values():
            for applied in applied_rules:
                if applied.id:
                    rule_ids.add(applied.rule_id)
        rules = self._registry.get_rules_many(rule_ids)

        version_pairs: set[tuple[str, int]] = set()
        for applied_rules in applied_by_binding.values():
            for applied in applied_rules:
                if not applied.id:
                    continue
                registry_rule = rules.get(applied.rule_id)
                if registry_rule is None:
                    continue
                version_number = applied.pinned_version or registry_rule.version
                if version_number > 0:
                    version_pairs.add((applied.rule_id, version_number))
        versions = self._registry.get_versions_many(version_pairs)

        counts: dict[str, int] = {}
        for binding_id, table_fqn in binding_fqns.items():
            count = 0
            for applied in applied_by_binding.get(binding_id, []):
                if not applied.id:
                    continue
                rendered = self._iter_rendered_checks(table_fqn, applied, rules=rules, versions=versions)
                if rendered is None:
                    continue
                count += len(rendered)
            counts[binding_id] = count
        return counts

    def rematerialize_for_rule(self, rule_id: str) -> list[str]:
        """Re-materialize every binding with a FOLLOWING (unpinned) application of *rule_id*.

        Wired as the "publish a registry rule -> propagate to followers"
        entry point (design spec §5): called from
        ``routes/v1/registry_rules.py:approve_registry_rule`` right after
        ``RegistryService.approve()`` — kept as a separate explicit call
        (injected via its own ``Depends(get_materializer)``) rather than an
        automatic side effect of ``RegistryService.approve()`` itself, so
        ``RegistryService`` doesn't need a circular dependency on
        ``MonitoredTableService``/``Materializer``.

        Returns:
            The sorted list of ``binding_id``s that were re-materialized.
        """
        e_rule = escape_sql_string(rule_id)
        applied_table = self._sql.fqn("dq_applied_rules")
        sql = (
            f"SELECT DISTINCT binding_id FROM {applied_table} "  # noqa: S608
            f"WHERE rule_id = '{e_rule}' AND pinned_version IS NULL"
        )
        rows = self._sql.query(sql)
        binding_ids = sorted({row[0] for row in rows if row and row[0]})
        for binding_id in binding_ids:
            try:
                self.materialize_binding(binding_id)
            except MaterializationError:
                logger.warning("Skipping re-materialization for missing binding %s", binding_id, exc_info=True)
        return binding_ids
