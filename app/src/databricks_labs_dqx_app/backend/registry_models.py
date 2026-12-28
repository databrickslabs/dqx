"""Rules Registry domain model (Phase 2A — data + domain layer).

The registry is the authoring/governance layer described in
``docs/superpowers/specs/2026-07-02-rules-registry-design.md`` §3 — reusable,
versioned, table-agnostic rule *templates* that are later applied to a
monitored table (mapping slots to real columns) and materialized into
``dq_resolved_rules`` (unchanged runner-facing table).

Descriptive metadata — ``name``, ``description``, ``dimension``, ``severity``
— is intentionally **not** a column on any of these models. It lives as
reserved keys inside ``user_metadata``, exactly like the Phase 1
``LabelDefinition`` tags (``routes.v1.config.LabelDefinition``), alongside
arbitrary free-text tags. The reserved-tag-key helpers at the bottom of this
module are the single place that reads/writes those keys so callers never
hand-roll ``user_metadata["dimension"]`` lookups.
"""

import hashlib
import json
import re
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, cast

from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService

# ---------------------------------------------------------------------------
# Type aliases (mirrors the CHECK constraints on dq_rules / dq_rule_versions)
# ---------------------------------------------------------------------------

RuleMode = Literal["dqx_native", "lowcode", "sql"]
RuleStatus = Literal["draft", "pending_approval", "approved", "rejected", "deprecated"]
Polarity = Literal["pass", "fail"]
AuthorKind = Literal["human", "ai_generated", "ai_assisted"]

# Every slot binds to a COLUMN of the monitored table. A cross-table rule names
# the table it joins by its fully-qualified name, written into the rule's SQL —
# a rule belongs to one table, so there is nothing for a table-shaped slot to be
# re-bound to per monitored table.
SlotFamily = Literal["numeric", "text", "temporal", "boolean", "any"]
SlotCardinality = Literal["one", "many"]

ParamType = Literal[
    "number", "integer", "decimal", "date", "string", "list", "boolean", "regex", "ref_table", "ref_column"
]
# JSON-compatible parameter value. ``Any`` is deliberately avoided per
# AGENTS.md — a registry-rule parameter can only ever be one of these
# primitive/JSON shapes once it round-trips through ``dq_rules.definition``.
RuleParamValue = str | float | int | bool | list[str] | None

# SQL ``{{token}}`` names that are apply-time scalars, not column slots. The WHOLE name
# must be (or end in a ``_``-separated token that is) one of these value words, so
# ``{{pattern_id}}``, ``{{is_allowed}}`` and ``{{exchange_rate}}`` stay column slots.
# This only drives the import / AI-proposal split (see ``promote_sql_parameter_slots``);
# a rule that declares ``parameters`` explicitly is never re-inferred.
_SQL_PARAM_NAME_RE = re.compile(
    r"^(?:[a-z0-9]+_)*(?:max_length|min_length|min_limit|max_limit|min_value|max_value|"
    r"decimal_scale|scale|limit|threshold|regex|pattern)$|^allowed(?:_values?)?$",
    re.IGNORECASE,
)
_RANGE_BOUND_RE = re.compile(r"(?:^|_)(?:min|max)_(?:limit|value)$")


def is_sql_param_placeholder_name(name: str) -> bool:
    """True when a SQL ``{{token}}`` should be collected as a parameter, not a column slot."""
    return _SQL_PARAM_NAME_RE.fullmatch(name) is not None


def infer_sql_param_type(name: str) -> "ParamType":
    """Value type for a SQL ``{{token}}`` parameter, mirroring the UI's ``inferSqlParamType``."""
    lowered = name.lower()
    tokens = lowered.split("_")
    if lowered == "scale" or re.search(r"(?:^|_)(?:max|min)_length(?:_|$)", lowered) or lowered.endswith("_scale"):
        return "integer"
    if lowered in {"limit", "threshold"} or lowered.endswith("_threshold") or _RANGE_BOUND_RE.search(lowered):
        return "decimal"
    if "date" in tokens:
        return "date"
    if tokens[0] == "allowed":
        return "list"
    # regex / pattern are plain strings — no separate parameter type.
    return "string"


# ---------------------------------------------------------------------------
# Slots & parameters (§3.2 — slot family drives the column picker; param type
# drives the value input)
# ---------------------------------------------------------------------------


class RuleSlot(BaseModel):
    """A ``{{name}}`` placeholder declared on a registry rule's definition.

    ``name`` is author-editable and arbitrary (e.g. ``user_email``) — it no
    longer has to match the DQX check function's parameter name for a
    ``dqx_native`` rule. ``family`` drives the family-filtered column picker
    when a rule is applied to a monitored table. ``position`` fixes a stable
    display/substitution order; ``cardinality`` distinguishes a single-column
    slot (``one``) from a composite/multi-column slot (``many``, e.g.
    ``is_unique`` over a list of columns).
    """

    name: str = Field(description="Slot placeholder name, e.g. 'column'")
    family: SlotFamily = Field(description="Column family the slot accepts")
    position: int = Field(default=0, description="Stable ordering position among a rule's slots")
    cardinality: SlotCardinality = Field(default="one", description="Whether the slot binds one or many columns")
    arg_key: str | None = Field(
        default=None,
        description=(
            "For a dqx_native column slot, the DQX check function's real parameter name "
            "(e.g. 'column') that this slot's '{{name}}' placeholder fills as a VALUE inside "
            "body.arguments[arg_key]. None for sql/lowcode slots (no function parameter to key "
            "by) and for legacy/back-compat slots where name already equals the parameter name."
        ),
    )


class RuleParameter(BaseModel):
    """A non-column argument on a registry rule's definition.

    ``type`` drives which value-input widget the authoring UI renders;
    ``value`` is the concrete value (or default) supplied at authoring or
    apply time.
    """

    name: str = Field(description="Parameter name as it appears in the check-function signature")
    type: ParamType = Field(description="UI-facing value type")
    value: RuleParamValue = Field(default=None, description="Concrete value or default")


class RuleDefinition(BaseModel):
    """Mode-specific rule body plus its typed slots/params.

    ``body`` holds the mode-specific payload (native: ``{function,
    arguments}`` with ``{{slot}}`` placeholders; lowcode: ``{lowcode_ast,
    predicate}``; sql: ``{predicate}`` or ``{sql_query}``). It is kept as a
    permissive JSON-shaped dict — like ``ChecksOut.checks`` elsewhere in this
    backend — because the three authoring modes have genuinely different
    shapes and validating each one is the ``RegistryService``'s job (a later
    phase), not the domain model's.
    """

    body: dict[str, Any] = Field(default_factory=dict)
    slots: list[RuleSlot] = Field(default_factory=list)
    parameters: list[RuleParameter] = Field(default_factory=list)
    error_message: str | None = Field(
        default=None,
        description=(
            "Optional custom failure message (a Spark SQL expression string), mirroring "
            "DQRule.message_expr. Threaded through create/update and frozen into each "
            "dq_rule_versions snapshot as part of the definition. Materialized as a "
            "top-level 'message_expr' key on the rendered dq_resolved_rules check when set; "
            "omitted entirely when None or empty."
        ),
    )
    filter: str | None = Field(
        default=None,
        description=(
            "Default row filter (a SQL WHERE predicate) for tables this rule is "
            "applied to. Applied rules may override it with ``row_filter``; an empty "
            "applied filter inherits this default. Supports {{slot}} placeholders "
            "substituted at materialize time. Validated for SQL safety on create/update. "
            "Part of the rule fingerprint — two rules that differ only by filter "
            "are different checks."
        ),
    )


def promote_sql_parameter_slots(definition: RuleDefinition) -> RuleDefinition:
    """Move value-named SQL ``{{tokens}}`` from slots to parameters.

    Call this only at import / AI-proposal time, where the author can see and
    undo the split. Inferring a slot's kind from its name on every parse would
    rewrite real column slots such as ``{{exchange_rate}}`` or ``{{pattern_id}}``.
    """
    if definition.parameters or "function" in definition.body or "lowcode_ast" in definition.body:
        return definition
    if "predicate" not in definition.body and "sql_query" not in definition.body:
        return definition
    promoted = [s for s in definition.slots if s.arg_key is None and is_sql_param_placeholder_name(s.name)]
    if not promoted:
        return definition
    promoted_names = {s.name for s in promoted}
    existing = {p.name for p in definition.parameters}
    next_definition = definition.model_copy(deep=True)
    next_definition.slots = [s for s in definition.slots if s.name not in promoted_names]
    next_definition.parameters = [
        *definition.parameters,
        *(RuleParameter(name=s.name, type=infer_sql_param_type(s.name)) for s in promoted if s.name not in existing),
    ]
    return next_definition


# ---------------------------------------------------------------------------
# Registry rule (dq_rules) & frozen publish snapshot (dq_rule_versions)
# ---------------------------------------------------------------------------


class RegistryRule(BaseModel):
    """Domain model for a ``dq_rules`` row — the LIVE registry template.

    Deliberately has no ``name``/``description``/``dimension``/``severity``
    fields: those are reserved tag keys inside ``user_metadata`` (see the
    helpers below), not columns.
    """

    rule_id: str
    mode: RuleMode
    status: RuleStatus
    version: int = Field(default=0, description="0 until first publish")
    polarity: Polarity | None = Field(default=None, description="Meaningful for lowcode/sql only")
    author_kind: AuthorKind | None = None
    definition: RuleDefinition
    user_metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Reserved tag keys (name/description/dimension/severity) + free-text tags",
    )
    fingerprint: str | None = Field(default=None, description="Dedup hash over canonical definition + slots")
    owner: str | None = None
    owner_display_name: str | None = Field(
        default=None,
        description="Human-readable display name for the owner email; populated from the principal picker.",
    )
    is_builtin: bool = False
    source: str | None = None
    pending_rationale: str | None = Field(
        default=None,
        description="Author's change rationale while status is pending_approval (cleared on approve/reject).",
    )
    last_decision_rationale: str | None = Field(
        default=None,
        description="Approver's rationale from the most recent approve/reject decision.",
    )
    created_by: str | None = None
    created_at: datetime | None = None
    updated_by: str | None = None
    updated_at: datetime | None = None
    modified_since_publish: bool = Field(
        default=False,
        description=(
            "Transient (never persisted): True when the LIVE definition/polarity/tags differ from the "
            "current published dq_rule_versions snapshot — i.e. this approved (or in-review revision of an) "
            "already-published rule has unpublished edits ('Modified since vN'). Computed by "
            "RegistryService in the list / get-with-version read paths; left False elsewhere (e.g. the "
            "materializer, which resolves the frozen snapshot and does not care)."
        ),
    )


class RuleVersion(BaseModel):
    """Domain model for a ``dq_rule_versions`` row — a FROZEN publish snapshot.

    Written once per publish; never mutated afterward. ``user_metadata`` is a
    full frozen copy of the tags (including dimension/severity) at publish
    time, independent of subsequent edits to the live ``dq_rules`` row.
    """

    id: str | None = Field(default=None, description="None until persisted")
    rule_id: str
    version: int
    mode: RuleMode | None = Field(
        default=None,
        description=(
            "Authoring mode frozen at publish time (dqx_native/lowcode/sql). Frozen alongside the "
            "definition so a later in-place mode switch on the still-editable approved rule cannot "
            "change how this served snapshot is rendered. ``None`` only for legacy rows written "
            "before mode was frozen — the materializer falls back to the live rule's mode for those."
        ),
    )
    definition: RuleDefinition
    polarity: Polarity | None = None
    user_metadata: dict[str, Any] = Field(default_factory=dict)
    created_by: str | None = None
    created_at: datetime | None = None


# ---------------------------------------------------------------------------
# Monitored tables + applied rules (Layer 2, Phase 3A — §3.1/§7)
# ---------------------------------------------------------------------------

MonitoredTableStatus = Literal["draft", "pending_approval", "approved", "rejected"]

# What a scheduled run does (B2-52). Applies to both monitored tables and
# Table Spaces: profile only, run DQ only, or both. Default ``dq_only``
# mirrors the ``schedule_kind`` column default in both migration backends
# (preserves prior behavior — existing schedules stay DQ-only on upgrade).
ScheduleKind = Literal["profiling_only", "dq_only", "profiling_and_dq"]
SCHEDULE_KIND_DEFAULT: ScheduleKind = "dq_only"

# How a run reads its table: every row, or only rows changed since the last
# scan (Change Data Feed). Default ``full`` matches the column default.
ScanMode = Literal["full", "incremental"]
SCAN_MODE_DEFAULT: ScanMode = "full"


def parse_scan_mode(value: object) -> ScanMode:
    """Read a stored scan mode, treating anything unknown as ``full``."""
    return "incremental" if value == "incremental" else "full"


# Upper bound on a schedule's sample size, matching the manual run endpoints'
# ``sample_size`` ceiling so the two surfaces accept the same range.
MAX_SCHEDULE_SAMPLE_SIZE = 10_000_000


def normalize_schedule_sample_size(value: int | None) -> int | None:
    """Reduce a caller-supplied schedule sample size to its stored form.

    0 and None both mean "scan the whole table", so both normalize to None —
    one representation in the column, and a NULL (what every row written
    before the column existed carries) needs no special case downstream.
    """
    if value is None or value <= 0:
        return None
    return min(value, MAX_SCHEDULE_SAMPLE_SIZE)


def parse_schedule_sample_size(value: object) -> int | None:
    """Read a stored ``schedule_sample_size`` back as an int or None.

    Tolerant by design: the column is NULL on rows predating it and the Delta
    executor returns every value as text, so anything unparsable degrades to
    None (= whole table) instead of failing a list read.
    """
    if value is None or value == "":
        return None
    try:
        parsed = int(value)  # type: ignore[call-overload]
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


# One mapping GROUP is ``{slot_name: column_name}`` — the slot→column binding
# for exactly one materialized check. ``column_mapping`` on an applied rule is
# a list of such groups so a single rule can be applied to a table more than
# once with different column bindings (e.g. the same range check on two
# different numeric columns) under one ``dq_applied_rules`` row.
ColumnMappingGroup = dict[str, str]


class MonitoredTable(BaseModel):
    """Domain model for a ``dq_monitored_tables`` row.

    A thin binding recording that *table_fqn* is under active Rules Registry
    governance. Profiling data itself lives in the existing
    ``dq_profiling_results`` Delta table (reused, not duplicated here) —
    ``last_profiled_at`` is just a pointer so the UI can show "profiled 3
    days ago" without a join.
    """

    binding_id: str
    table_fqn: str
    owner: str | None = None
    owner_display_name: str | None = Field(
        default=None,
        description="Human-readable display name for the owner email; populated from the principal picker.",
    )
    status: MonitoredTableStatus = "draft"
    version: int = Field(default=0, description="0 = never approved; bumped on each table approval")
    schedule_cron: str | None = Field(
        default=None,
        description="5-field POSIX cron; None = not scheduled. Approved tables with a cron fire on the scheduler.",
    )
    schedule_tz: str | None = Field(default=None, description="IANA zone the cron is evaluated in; None = UTC")
    schedule_kind: ScheduleKind = Field(
        default=SCHEDULE_KIND_DEFAULT,
        description="What a scheduled run does: profiling only, DQ only, or both (default both)",
    )
    schedule_sample_size: int | None = Field(
        default=None,
        ge=0,
        le=MAX_SCHEDULE_SAMPLE_SIZE,
        description="Rows a scheduled run samples. None or 0 = scan the whole table (the default).",
    )
    schedule_scan_mode: ScanMode = Field(
        default=SCAN_MODE_DEFAULT,
        description="How a scheduled run reads the table: every row, or only rows changed since the last scan.",
    )
    row_key_columns: list[str] = Field(
        default_factory=list,
        description="Columns that identify a row, used by incremental scans when the table has no primary key.",
    )
    last_profiled_at: datetime | None = None
    last_run_at: datetime | None = Field(
        default=None,
        description="Newest terminal validation-run instant for this table (either trigger surface); "
        "written on run completion so the list/detail read paths never touch the warehouse.",
    )
    pending_rationale: str | None = Field(
        default=None,
        description="Author's change rationale while status is pending_approval (cleared on approve/reject).",
    )
    last_decision_rationale: str | None = Field(
        default=None,
        description="Approver's rationale from the most recent approve/reject decision.",
    )
    created_by: str | None = None
    created_at: datetime | None = None
    updated_by: str | None = None
    updated_at: datetime | None = None


class AppliedRule(BaseModel):
    """Domain model for a ``dq_applied_rules`` row — the LIVE LINK between a
    published registry rule and a monitored table's column mapping.

    ``pinned_version`` ``None`` means "follow latest published" (the
    materializer re-renders this application whenever the rule is
    republished); a concrete version number freezes it to that
    ``dq_rule_versions`` snapshot. ``severity_override`` overrides the rule's
    tagged severity for this application only, without mutating the registry
    rule. ``mapping_hash`` is populated via :func:`compute_mapping_hash` —
    never hand-computed by callers — so uniqueness on
    ``(binding_id, rule_id, mapping_hash)`` is enforced consistently.
    """

    id: str | None = Field(default=None, description="None until persisted")
    binding_id: str
    rule_id: str
    pinned_version: int | None = Field(default=None, description="None = follow latest published")
    severity_override: str | None = None
    row_filter: str | None = Field(
        default=None,
        description="Optional SQL WHERE predicate scoping which rows THIS rule's check validates. "
        "None/blank = validate every row. Rendered into the DQX check's native ``filter`` at "
        "materialization; safety is enforced before it is persisted.",
    )
    pass_threshold: int | None = Field(
        default=None,
        ge=0,
        le=100,
        description="Optional per-rule minimum % of rows that must pass for this rule to be considered "
        "healthy. None = no per-rule threshold. Stored/surfaced now; run-time enforcement wired later.",
    )
    column_mapping: list[ColumnMappingGroup] = Field(
        default_factory=list,
        description="One entry per materialized check: a slot-name -> column-name mapping group",
    )
    user_metadata: dict[str, Any] = Field(default_factory=dict, description="Per-application free-text tags")
    mapping_hash: str | None = Field(default=None, description="Computed via compute_mapping_hash; dedup key")
    created_by: str | None = None
    created_at: datetime | None = None


def compute_mapping_hash(column_mapping: list[ColumnMappingGroup]) -> str:
    """Compute a deterministic dedup hash for an applied rule's *column_mapping*.

    Order-insensitive at two levels, so re-submitting a semantically
    identical mapping never slips past the ``(binding_id, rule_id,
    mapping_hash)`` uniqueness guard just because the caller listed things in
    a different order:

    - **Within a group**: ``{"column": "id"}`` and a group built by inserting
      keys in a different order hash identically (dicts compare by sorted
      items, not insertion order).
    - **Across groups**: ``[{"column": "a"}, {"column": "b"}]`` and
      ``[{"column": "b"}, {"column": "a"}]`` hash identically — each group
      independently maps to one materialized check, so the list order carries
      no semantic meaning.

    Args:
        column_mapping: List of slot-name -> column-name mapping groups.

    Returns:
        A hex-encoded SHA-256 hash string.
    """
    normalized_groups = sorted(tuple(sorted(group.items())) for group in column_mapping)
    combined = json.dumps(normalized_groups, sort_keys=True)
    return hashlib.sha256(combined.encode()).hexdigest()


# ---------------------------------------------------------------------------
# Data Products — versioned monitored-table snapshots, product groupings,
# and run sets (docs/superpowers/plans/2026-07-07-data-products.md Task 1;
# design spec docs/superpowers/specs/2026-07-07-data-products-design.md §3).
# ---------------------------------------------------------------------------

DataProductStatus = Literal["draft", "pending_approval", "approved", "rejected"]
RunSetSource = Literal["approved", "draft"]
RunSetTrigger = Literal["manual", "scheduled"]


class MonitoredTableVersion(BaseModel):
    """Domain model for a ``dq_monitored_table_versions`` row.

    A REFERENCE snapshot of a monitored table's approved rule set (design spec
    §3.2). ``state_json`` stores references to the versioned registry rules
    that make up the set (``rule_refs``: applied-rule id, RESOLVED registry
    version, column mapping, severity override, per-application tags), display
    metadata (``applied_rules``), and the cached rendered ``check_count``. The
    runner-shaped check dicts are reconstructed on demand from the registry
    (``dq_rule_versions``) by ``MonitoredTableVersionService.get_checks`` — not
    stored here. ``checks_json`` remains on this domain model only as a
    transport for those resolved checks and is left empty by the listing path.
    ``refrozen_at`` is set when this version's references are rewritten in place
    without a version bump (auto-upgrade or a per-rule approval/rejection
    affecting this binding) — never mutated at initial freeze time.
    """

    id: str | None = Field(default=None, description="None until persisted")
    binding_id: str
    version: int
    checks_json: list[dict[str, Any]] = Field(default_factory=list)
    state_json: dict[str, Any] = Field(default_factory=dict)
    created_by: str | None = None
    created_at: datetime | None = None
    refrozen_at: datetime | None = Field(default=None, description="Set on re-freeze without a version bump")


class DataProduct(BaseModel):
    """Domain model for a ``dq_data_products`` row — the grouping GUID.

    A Table Space carries its own review lifecycle
    (draft -> pending_approval -> approved/rejected), mirroring registry
    rules and monitored tables. ``version`` is bumped ONLY on approve; member
    or metadata edits flip the space back to ``draft`` ("Modified since
    approval" display state) without touching it.
    """

    product_id: str
    name: str
    description: str | None = None
    owner: str | None = None
    owner_display_name: str | None = Field(
        default=None,
        description="Human-readable display name for the owner email; populated from the principal picker.",
    )
    schedule_cron: str | None = None
    schedule_tz: str | None = None
    schedule_kind: ScheduleKind = SCHEDULE_KIND_DEFAULT
    schedule_sample_size: int | None = Field(
        default=None,
        ge=0,
        le=MAX_SCHEDULE_SAMPLE_SIZE,
        description="Rows a scheduled run samples per member table. None or 0 = scan the whole table.",
    )
    schedule_scan_mode: ScanMode = Field(
        default=SCAN_MODE_DEFAULT,
        description="How a scheduled run reads each member table: every row, or only rows changed since the last scan.",
    )
    status: DataProductStatus = "draft"
    version: int = Field(default=0, description="0 until first approval; bumped ONLY on approve")
    pending_rationale: str | None = Field(
        default=None,
        description="Author's change rationale while status is pending_approval (cleared on approve/reject).",
    )
    last_decision_rationale: str | None = Field(
        default=None,
        description="Approver's rationale from the most recent approve/reject decision.",
    )
    created_by: str | None = None
    created_at: datetime | None = None
    updated_by: str | None = None
    updated_at: datetime | None = None


class DataProductMember(BaseModel):
    """Domain model for a ``dq_data_product_members`` row.

    ``pinned_version`` ``None`` means "follow latest approved" for this
    binding; a concrete version number REALLY executes that frozen
    ``dq_monitored_table_versions`` snapshot (a deliberate upgrade over
    dqlake's display-only pin). ``binding_id`` references
    ``dq_monitored_tables`` (service-enforced, no FK — matching every other
    cross-table reference in this schema).
    """

    id: str | None = Field(default=None, description="None until persisted")
    product_id: str
    binding_id: str
    pinned_version: int | None = Field(default=None, description="None = follow latest approved")


class RunSet(BaseModel):
    """Domain model for a ``dq_run_sets`` row.

    Every run submission (product, single table, scheduled product) mints
    one run set — a run set of one for single-table runs. ``product_id`` /
    ``product_version`` are ``None`` for single-table runs.
    """

    run_set_id: str
    product_id: str | None = None
    product_version: int | None = None
    source: RunSetSource
    trigger: RunSetTrigger
    created_by: str | None = None
    created_at: datetime | None = None


class RunSetMember(BaseModel):
    """Domain model for a ``dq_run_set_members`` row.

    ``binding_version`` records the frozen snapshot version actually run
    for this member — ``None`` for draft-source runs where no frozen
    snapshot was used.
    """

    id: str | None = Field(default=None, description="None until persisted")
    run_set_id: str
    run_id: str
    binding_id: str
    binding_version: int | None = Field(default=None, description="None for draft-source runs")


# ---------------------------------------------------------------------------
# Reserved tag-key helpers
# ---------------------------------------------------------------------------
#
# name/description/dimension/severity are reserved keys inside
# ``user_metadata`` — never native columns. These helpers are the single
# choke point for reading/writing them so callers never hand-roll
# ``user_metadata["dimension"]`` lookups (which would silently break if the
# key were ever renamed or the value were a non-string).

RESERVED_NAME_KEY = "name"
RESERVED_DESCRIPTION_KEY = "description"
RESERVED_DIMENSION_KEY = "dimension"
RESERVED_SEVERITY_KEY = "severity"
RESERVED_SLOT_TAGS_KEY = "slot_tags"
# Parameter names that may be overridden when the rule is applied to a table.
# Absence (or an empty list) means every parameter is fixed at the registry
# value — no new DB column; this is part of the rule definition in JSON.
RESERVED_OVERRIDABLE_PARAMETERS_KEY = "overridable_parameters"

# The reserved user_metadata key holding a materialized check's mapped columns
# as a JSON-encoded array string (e.g. '["city"]'). Populated by the
# materializer for EVERY mode so the results attribution view can recover a
# check's columns uniformly — critically for sql_query, whose DQX check
# function rejects a `columns` argument, so its columns cannot live in
# `arguments`. Read in SQL via from_json(user_metadata['mapped_columns'],
# 'ARRAY<STRING>').
RESERVED_MAPPED_COLUMNS_KEY = "mapped_columns"

# Applied-rule origin marker (in AppliedRule.user_metadata) distinguishing an
# auto-created tag-mapping attachment from a hand-applied one. The tag-reconcile
# engine only ever touches ``tag_auto`` rows; hand-applied rows stay unmarked.
ORIGIN_KEY = "origin"
ORIGIN_TAG_AUTO = "tag_auto"

RESERVED_PASS_THRESHOLD_KEY = "pass_threshold"
RESERVED_COLUMN_PASS_THRESHOLDS_KEY = "column_pass_thresholds"

RESERVED_RULE_METADATA_KEYS: frozenset[str] = frozenset(
    {
        RESERVED_NAME_KEY,
        RESERVED_DESCRIPTION_KEY,
        RESERVED_DIMENSION_KEY,
        RESERVED_SEVERITY_KEY,
        RESERVED_SLOT_TAGS_KEY,
        # Registry-rule default pass threshold — reserved so it is never treated
        # as a free-text tag. (``column_pass_thresholds`` is an APPLIED-rule key,
        # not a registry-rule key, so it deliberately does NOT belong here.)
        RESERVED_PASS_THRESHOLD_KEY,
        RESERVED_OVERRIDABLE_PARAMETERS_KEY,
    }
)


def get_reserved_tag(user_metadata: dict[str, Any], key: str) -> str | None:
    """Read a reserved tag key from *user_metadata*, ignoring non-string/empty values.

    Args:
        user_metadata: The rule's (or version's) ``user_metadata`` dict.
        key: One of the reserved keys in :data:`RESERVED_RULE_METADATA_KEYS`.

    Returns:
        The tag value if present and a non-empty string, otherwise ``None``.
    """
    value = user_metadata.get(key)
    return value if isinstance(value, str) and value else None


def set_reserved_tag(user_metadata: dict[str, Any], key: str, value: str | None) -> dict[str, Any]:
    """Return a *new* ``user_metadata`` dict with *key* set to *value* (or removed).

    Never mutates *user_metadata* in place — callers hold the returned dict.

    Args:
        user_metadata: The current ``user_metadata`` dict.
        key: One of the reserved keys in :data:`RESERVED_RULE_METADATA_KEYS`.
        value: The new value; ``None`` (or empty string) removes the key.

    Returns:
        A new dict with the update applied.
    """
    updated = dict(user_metadata)
    if value:
        updated[key] = value
    else:
        updated.pop(key, None)
    return updated


def get_slot_tags(user_metadata: dict[str, Any]) -> dict[str, list[str]]:
    """Read the reserved ``slot_tags`` map from *user_metadata*.

    Returns a ``{slot_name: [tag, ...]}`` dict; ``{}`` when absent or malformed.
    Non-list slot values are dropped; non-string tags within a list are dropped.
    """
    raw = user_metadata.get(RESERVED_SLOT_TAGS_KEY)
    if not isinstance(raw, dict):
        return {}
    out: dict[str, list[str]] = {}
    for slot_name, tags in raw.items():
        if not isinstance(slot_name, str) or not isinstance(tags, list):
            continue
        out[slot_name] = [t for t in tags if isinstance(t, str) and t]
    return out


def set_slot_tags(user_metadata: dict[str, Any], mapping: dict[str, list[str]]) -> dict[str, Any]:
    """Return a *new* ``user_metadata`` with ``slot_tags`` set to *mapping*.

    Any governed tag key is accepted — there is no namespace restriction. Empty
    and non-string tag entries are dropped. Slots left with an empty tag list are
    dropped; when the resulting map is empty the key is removed entirely. Never
    mutates *user_metadata* in place.
    """
    cleaned = {slot: [t for t in tags if isinstance(t, str) and t] for slot, tags in mapping.items()}
    cleaned = {slot: tags for slot, tags in cleaned.items() if tags}
    updated = dict(user_metadata)
    if cleaned:
        updated[RESERVED_SLOT_TAGS_KEY] = cleaned
    else:
        updated.pop(RESERVED_SLOT_TAGS_KEY, None)
    return updated


_PARAM_VALUE_PLACEHOLDER_RE = re.compile(r"^\{\{\s*[A-Za-z_][A-Za-z0-9_]*\s*\}\}$")


def parameter_value_is_unbound(value: RuleParamValue) -> bool:
    """True when a registry parameter has no concrete value yet (must be filled at apply)."""
    if value is None:
        return True
    return isinstance(value, str) and _PARAM_VALUE_PLACEHOLDER_RE.match(value.strip()) is not None


def get_overridable_parameters(
    user_metadata: dict[str, Any] | None,
    parameters: list[RuleParameter] | None = None,
) -> list[str]:
    """Parameter names that may be overridden at apply time.

    Empty / unbound parameters are always overridable — otherwise a blank
    locked value could never be filled and the rule could not run. Filled
    parameters default to fixed; names listed in ``overridable_parameters``
    are the author's explicit unlocks of those filled defaults.
    """
    raw = (user_metadata or {}).get(RESERVED_OVERRIDABLE_PARAMETERS_KEY)
    explicit: list[str] = []
    if isinstance(raw, list):
        seen: set[str] = set()
        for name in raw:
            if isinstance(name, str) and name and name not in seen:
                seen.add(name)
                explicit.append(name)
    if parameters is None:
        return explicit
    explicit_set = set(explicit)
    out: list[str] = []
    for param in parameters:
        if parameter_value_is_unbound(param.value) or param.name in explicit_set:
            out.append(param.name)
    return out


def set_overridable_parameters(
    user_metadata: dict[str, Any],
    names: list[str],
    *,
    valid_names: list[str] | None = None,
    persist_empty: bool = False,
) -> dict[str, Any]:
    """Return a *new* ``user_metadata`` with ``overridable_parameters`` set.

    Names not in *valid_names* (when given) are dropped. Prefer omitting the
    key when there are no unlocks — empty/unbound parameters are already
    overridable by value, so a stored ``[]`` is misleading in the DQX JSON.
    *persist_empty* keeps the legacy "write empty list" behaviour for tests.
    """
    allowed = set(valid_names) if valid_names is not None else None
    seen: set[str] = set()
    cleaned: list[str] = []
    for name in names:
        if not isinstance(name, str) or not name or name in seen:
            continue
        if allowed is not None and name not in allowed:
            continue
        seen.add(name)
        cleaned.append(name)
    updated = dict(user_metadata)
    if cleaned:
        updated[RESERVED_OVERRIDABLE_PARAMETERS_KEY] = cleaned
    elif persist_empty:
        updated[RESERVED_OVERRIDABLE_PARAMETERS_KEY] = []
    else:
        updated.pop(RESERVED_OVERRIDABLE_PARAMETERS_KEY, None)
    return updated


def get_rule_name(user_metadata: dict[str, Any]) -> str | None:
    """Read the reserved ``name`` tag."""
    return get_reserved_tag(user_metadata, RESERVED_NAME_KEY)


def get_rule_description(user_metadata: dict[str, Any]) -> str | None:
    """Read the reserved ``description`` tag."""
    return get_reserved_tag(user_metadata, RESERVED_DESCRIPTION_KEY)


def get_rule_dimension(user_metadata: dict[str, Any]) -> str | None:
    """Read the reserved ``dimension`` tag."""
    return get_reserved_tag(user_metadata, RESERVED_DIMENSION_KEY)


def get_rule_severity(user_metadata: dict[str, Any]) -> str | None:
    """Read the reserved ``severity`` tag."""
    return get_reserved_tag(user_metadata, RESERVED_SEVERITY_KEY)


def _coerce_threshold(value: object) -> int | None:
    """Parse a stored threshold to a clamped int in [0, 100], or None if invalid."""
    try:
        return max(0, min(100, int(value)))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def get_rule_pass_threshold(user_metadata: dict[str, Any]) -> int | None:
    """Registry-rule default minimum pass rate (%), or None if unset."""
    return _coerce_threshold(user_metadata.get(RESERVED_PASS_THRESHOLD_KEY))


def get_applied_column_pass_thresholds(user_metadata: dict[str, Any]) -> dict[str, int]:
    """Per-column threshold overrides on an applied rule ({column: pct}). Invalid entries dropped."""
    raw = user_metadata.get(RESERVED_COLUMN_PASS_THRESHOLDS_KEY)
    if not isinstance(raw, dict):
        return {}
    out: dict[str, int] = {}
    for col, val in raw.items():
        coerced = _coerce_threshold(val)
        if coerced is not None:
            out[str(col)] = coerced
    return out


def resolve_pass_threshold(
    *,
    column_override: int | None,
    rule_override: int | None,
    registry_default: int | None,
    admin_default: int,
) -> int:
    """First non-null of (column, rule, registry) else the admin default. See plan Global Constraints."""
    for candidate in (column_override, rule_override, registry_default):
        if candidate is not None:
            return candidate
    return admin_default


# UI-facing status union: every raw lifecycle status plus the derived
# "modified" state (an approved rule carrying unpublished edits).
RuleDisplayStatus = Literal["draft", "pending_approval", "approved", "rejected", "deprecated", "modified"]


def registry_display_status(status: str, version: int, modified_since_publish: bool) -> RuleDisplayStatus:
    """Compute the UI-facing display status for a registry rule.

    Mirrors the Monitored Tables / Data Products "Modified since publish"
    display convention (:func:`data_product_service.display_status`), applied
    to a registry rule's own edit-in-place lifecycle: an ``approved`` rule
    that has been published at least once (``version > 0``) but carries
    unpublished live edits reads as ``"modified"`` ("Modified since vN"),
    while every other state passes its raw ``status`` through unchanged.

    Args:
        status: The rule's persisted lifecycle status.
        version: The rule's current version (``0`` until first publish).
        modified_since_publish: Whether the live definition/tags differ from
            the current published snapshot (see
            ``RegistryRule.modified_since_publish``).

    Returns:
        One of the raw statuses, or ``"modified"`` for an edited approved rule.
    """
    if status == "approved" and version > 0 and modified_since_publish:
        return "modified"
    return cast(RuleDisplayStatus, status)


# ---------------------------------------------------------------------------
# Severity -> DQX criticality mapping (§9 / materializer)
# ---------------------------------------------------------------------------
#
# DQX ``criticality`` (warn/error) is the separate execution-facing field
# that decides which output DataFrame a failing row lands in — it is NOT
# the same axis as the registry's ``severity`` tag (Low/Medium/High/
# Critical), but the materializer has to pick *some* concrete criticality
# when it renders a ``dq_resolved_rules`` row, so this is the single place
# that conversion happens. The mapping is admin-editable: it lives in the
# ``value_criticality`` map on the reserved ``severity`` label definition
# (``dq_app_settings`` / ``label_definitions``), with
# :data:`SEVERITY_TO_CRITICALITY` as the built-in default for installs
# whose stored definition predates the field. The defaults match the
# per-function severity seed map's own implicit scale
# (``builtin_rules_seed._SEVERITY_SEED_MAP``: High for integrity/
# consistency checks, Low for informational geo checks).

DEFAULT_CRITICALITY = "warn"

SEVERITY_TO_CRITICALITY: dict[str, str] = {
    "Low": "warn",
    "Medium": "warn",
    "High": "error",
    "Critical": "error",
}

_SEVERITY_LABEL_KEY = "severity"


def resolve_criticality(severity: str | None, app_settings_service: "AppSettingsService") -> str:
    """Map a registry ``severity`` tag value to a DQX ``criticality`` value.

    Reads the admin-editable ``value_criticality`` map on the reserved
    ``severity`` label definition. Resolution order for a non-``None``
    *severity*: the stored ``value_criticality`` entry if present, then the
    built-in :data:`SEVERITY_TO_CRITICALITY` default (so pre-existing
    installs whose stored definition predates ``value_criticality`` keep
    the historical behavior), then :data:`DEFAULT_CRITICALITY` (e.g. a
    custom severity value with no explicit mapping).

    Args:
        severity: The effective severity tag value (already resolved from
            ``severity_override`` or the rule's own tag by the caller).
        app_settings_service: Settings service used to read the stored
            label definitions.

    Returns:
        ``"error"`` or ``"warn"``.
    """
    if severity is None:
        return DEFAULT_CRITICALITY
    for definition in app_settings_service.get_label_definitions():
        if definition.get("key") == _SEVERITY_LABEL_KEY:
            mapping = definition.get("value_criticality")
            if isinstance(mapping, dict) and severity in mapping:
                return str(mapping[severity])
            break
    return SEVERITY_TO_CRITICALITY.get(severity, DEFAULT_CRITICALITY)


# ---------------------------------------------------------------------------
# Imported dimension / severity values -> configured label vocabulary
# ---------------------------------------------------------------------------
#
# The reserved ``dimension`` and ``severity`` tags are closed vocabularies
# (``allow_custom_values: False``), so a value that isn't spelled exactly as
# configured is dead weight: it renders without a colour and no dimension
# filter, chart, or Genie view ever selects it. Rules authored in the UI pick
# from the configured list, but IMPORTED rules carry whatever spelling their
# source used — ODCS closes ``quality.dimension`` to a lowercase vocabulary
# (``completeness``, ``timeliness``, ...), so a contract import would otherwise
# land "completeness" beside Studio's "Completeness" as a distinct value.

_DIMENSION_LABEL_KEY = "dimension"

# ODCS has no ``validity`` member (its nearest term is ``conformity``) and no
# ``completeness``/``coverage`` distinction Studio models, so these two ODCS
# terms are folded onto the Studio values they mean. Only consulted when the
# configured vocabulary has no case-insensitive match for the raw value.
_DIMENSION_VALUE_ALIASES: dict[str, str] = {"conformity": "validity", "coverage": "completeness"}


def _configured_label_values(label_definitions: list[dict], key: str) -> list[str]:
    """Return the configured ``values`` list for one label key, ``[]`` if unusable."""
    for definition in label_definitions:
        if definition.get("key") != key:
            continue
        values = definition.get("values")
        if not isinstance(values, list):
            return []
        return [v for v in values if isinstance(v, str) and v.strip()]
    return []


def _canonical_label_value(value: str, allowed: list[str], aliases: dict[str, str]) -> str | None:
    """Return the configured spelling of *value*, or ``None`` when it doesn't map.

    ``None`` covers both "already canonical" and "outside the vocabulary" — in
    either case the caller leaves the value untouched.
    """
    if not allowed or value in allowed:
        return None
    by_lower = {v.lower(): v for v in allowed}
    lowered = value.strip().lower()
    return by_lower.get(lowered) or by_lower.get(aliases.get(lowered, ""))


def generic_rule_metadata(user_metadata: dict[str, Any] | None) -> dict[str, Any]:
    """Return the reserved keys a generic (registry) rule keeps.

    Custom tags (business terms, ownership, contract provenance, …) describe
    how a rule is used on one table, so they belong on the applied rule
    (``dq_applied_rules.user_metadata`` / apply ``tags``), not on the reusable
    registry rule. Batch import strips to this view before create; the rule
    editor's create/update paths keep tags so the Tags field still works.
    """
    return {k: v for k, v in (user_metadata or {}).items() if k in RESERVED_RULE_METADATA_KEYS}


def application_tags(user_metadata: dict[str, Any] | None) -> dict[str, Any]:
    """Return the custom tags in *user_metadata* that belong on an applied rule."""
    return {k: v for k, v in (user_metadata or {}).items() if k not in RESERVED_RULE_METADATA_KEYS}


def _severity_value_criticality(label_definitions: list[dict]) -> dict[str, str]:
    """Configured ``value_criticality`` map for the reserved severity label."""
    for definition in label_definitions:
        if definition.get("key") != _SEVERITY_LABEL_KEY:
            continue
        mapping = definition.get("value_criticality")
        return {str(k): str(v) for k, v in mapping.items()} if isinstance(mapping, dict) else {}
    return {}


def _criticality_of_severity(value: str, label_definitions: list[dict]) -> str | None:
    """DQX criticality for *value*, using the configured map then the built-in names."""
    mapping = _severity_value_criticality(label_definitions)
    if value in mapping:
        return mapping[value]
    by_lower = {k.lower(): v for k, v in mapping.items()}
    if value.lower() in by_lower:
        return by_lower[value.lower()]
    return SEVERITY_TO_CRITICALITY.get(value) or next(
        (crit for name, crit in SEVERITY_TO_CRITICALITY.items() if name.lower() == value.lower()),
        None,
    )


def _canonical_severity_value(value: str, allowed: list[str], label_definitions: list[dict]) -> str | None:
    """Configured severity that matches *value* by spelling or by criticality."""
    direct = _canonical_label_value(value, allowed, {})
    if direct is not None:
        return direct
    if value in allowed:
        return None
    crit = _criticality_of_severity(value, label_definitions)
    if crit is None:
        return None
    for name in allowed:
        if _criticality_of_severity(name, label_definitions) == crit:
            return name
    return None


def imported_severity_error(user_metadata: dict[str, Any] | None, label_definitions: list[dict]) -> str | None:
    """Why an imported rule's ``severity`` tag can't be accepted, or ``None`` if it can.

    Severity is required on every rule and must be one of the configured values
    (case-insensitive, as :func:`canonicalize_reserved_label_values` folds case).
    Built-in names such as ``High`` that YAML back-fills from ``criticality``
    also match a renamed vocabulary (P1–P4) via ``value_criticality``.
    Not enforced when no severity vocabulary is configured.
    """
    allowed = _configured_label_values(label_definitions, _SEVERITY_LABEL_KEY)
    if not allowed:
        return None
    raw = (user_metadata or {}).get(RESERVED_SEVERITY_KEY)
    value = raw.strip() if isinstance(raw, str) else ""
    choices = ", ".join(allowed)
    if not value:
        return f"Severity is required. Use one of: {choices}."
    if value.lower() in {v.lower() for v in allowed}:
        return None
    if _canonical_severity_value(value, allowed, label_definitions) is not None:
        return None
    return f"Invalid severity '{value}'. Use one of: {choices}."


def canonicalize_reserved_label_values(
    user_metadata: dict[str, Any] | None,
    label_definitions: list[dict],
) -> dict[str, Any] | None:
    """Fold imported ``dimension``/``severity`` tags onto the configured vocabulary.

    Matching is case-insensitive, plus :data:`_DIMENSION_VALUE_ALIASES` for the
    ODCS dimension terms Studio spells differently. A value that maps to no
    configured entry is preserved verbatim rather than dropped — the importer
    can still see and fix it.

    Args:
        user_metadata: The imported rule's tags (``None``/empty passes through).
        label_definitions: The stored label definitions, as returned by
            ``AppSettingsService.get_label_definitions``. An empty list disables
            canonicalization (nothing to match against).

    Returns:
        The tags to persist — *user_metadata* itself when nothing changed, else
        a new dict (never mutated in place).
    """
    if not user_metadata:
        return user_metadata
    result = user_metadata
    for key, aliases in ((_DIMENSION_LABEL_KEY, _DIMENSION_VALUE_ALIASES), (_SEVERITY_LABEL_KEY, {})):
        value = get_reserved_tag(result, key)
        if value is None:
            continue
        allowed = _configured_label_values(label_definitions, key)
        canonical = (
            _canonical_severity_value(value, allowed, label_definitions)
            if key == _SEVERITY_LABEL_KEY
            else _canonical_label_value(value, allowed, aliases)
        )
        if canonical is not None:
            result = set_reserved_tag(result, key, canonical)
    return result


# ---------------------------------------------------------------------------
# Mandatory tags + default tag values
# ---------------------------------------------------------------------------


def _is_boolean_label_definition(definition: dict) -> bool:
    """Return whether this is a presence-only tag whose value is ``"true"``."""
    values = definition.get("values")
    return (not isinstance(values, list) or not values) and not definition.get("allow_custom_values")


def _label_default_value(definition: dict) -> str | None:
    """Return the default when it is one of the definition's configured values."""
    default = definition.get("default_value")
    if not isinstance(default, str) or not default:
        return None
    return default if default in _configured_label_values([definition], str(definition.get("key"))) else None


def apply_label_defaults(
    user_metadata: dict[str, Any] | None,
    label_definitions: list[dict],
) -> dict[str, Any] | None:
    """Add every defaulted or mandatory tag absent from *user_metadata*.

    Existing values are never overwritten. A missing mandatory tag starts blank
    unless it is a boolean tag, whose only meaningful value is ``"true"``.

    Args:
        user_metadata: The rule's tags (``None`` is treated as no tags).
        label_definitions: Raw definitions from ``AppSettingsService.get_label_definitions``.

    Returns:
        The original dict when nothing was added, otherwise a new dict.
    """
    result = user_metadata
    for definition in label_definitions:
        key = definition.get("key")
        if not isinstance(key, str) or not key or (result and key in result):
            continue
        value = _label_default_value(definition)
        if value is None and definition.get("required"):
            value = "true" if _is_boolean_label_definition(definition) else ""
        if value is not None:
            result = {**(result or {}), key: value}
    return result


def missing_required_labels(user_metadata: dict[str, Any] | None, label_definitions: list[dict]) -> list[str]:
    """Return mandatory tag keys that are absent or have an empty value.

    Reserved ``dimension`` and ``severity`` keys are skipped because their
    dedicated rule fields already gate submission.

    Args:
        user_metadata: The rule's tags.
        label_definitions: Raw definitions from ``AppSettingsService.get_label_definitions``.

    Returns:
        Missing keys in definition order; empty when all mandatory tags have values.
    """
    metadata = user_metadata or {}
    missing: list[str] = []
    for definition in label_definitions:
        key = definition.get("key")
        if not isinstance(key, str) or not key or key in (_DIMENSION_LABEL_KEY, _SEVERITY_LABEL_KEY):
            continue
        value = get_reserved_tag(metadata, key)
        if definition.get("required") and (value is None or not value.strip()):
            missing.append(key)
    return missing
