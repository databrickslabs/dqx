/**
 * Shared conversion helpers between a Rules Registry rule's structured
 * `definition` (mode/body/slots/parameters) and two other representations:
 *
 * - The visual form fields in {@link RegistryRuleFormDialog} (function +
 *   slot pickers + parameter inputs).
 * - The native DQX check-dict JSON shown/edited in
 *   {@link RegistryRuleJsonDialog} — the exact `{ check: { function,
 *   arguments } }` shape `apply_checks_by_metadata` consumes, with reusable
 *   slots left as `{{slot_name}}` placeholders (a registry rule is
 *   table-agnostic, so it is never rendered against real columns here).
 *   Also includes `user_metadata` — the rule's reserved tags
 *   (name/description/dimension/severity) plus any free-text tags — since
 *   that dict IS what `render_check` stamps into the materialized
 *   `dq_resolved_rules.check` row (minus the per-application provenance keys
 *   — `registry_rule_id`, `registry_version`, `applied_rule_id`,
 *   `polarity` — that only exist once a rule is applied to a table and
 *   therefore have no meaning on a still-unattached registry rule).
 *
 * Centralized here (rather than duplicated in each dialog) so the
 * definition <-> function-signature mapping has exactly one implementation —
 * see AGENTS.md's DRY principle. Mirrors the backend's
 * `backend/services/materializer.py::render_check` (Python) for the
 * definition -> check-dict direction; there is no backend equivalent for the
 * reverse (check-dict -> definition) direction because that's authoring-time
 * UI logic, not runtime rendering.
 */
import type {
  CheckFunctionDef as ApiCheckFunctionDef,
  RegistryRuleOut,
  RuleDefinition,
  RuleParameter,
  RuleParameterType,
  RuleSlot,
} from "@/lib/api";
import { RESERVED_NAME_KEY, RESERVED_SEVERITY_KEY } from "@/components/RegistryRuleBadges";
import { isUnboundParameterValue } from "@/lib/apply-time-params";
import { findRefs, isReservedRef } from "@/lib/columnRefs";

export const COLUMN_KINDS = new Set(["column", "columns"]);

/**
 * Reserved `user_metadata` key holding the apply-on-tag slot -> tags map.
 * Mirrors the backend's `registry_models.RESERVED_SLOT_TAGS_KEY`.
 */
export const SLOT_TAGS_KEY = "slot_tags";
/** Explicit unlocks of filled parameters. Empty params are always overridable. */
export const OVERRIDABLE_PARAMETERS_KEY = "overridable_parameters";

/**
 * Read the reserved `slot_tags` map from a rule's `user_metadata`. Mirrors the
 * backend's `registry_models.get_slot_tags`: returns a `{slot: [tag, ...]}`
 * dict, `{}` when absent or malformed. Non-array slot values are dropped;
 * non-string / empty tags within a list are dropped. Unlike the sibling
 * string-tag hydration (which keeps only string values and therefore ignores
 * this nested object), this reads the object shape explicitly.
 */
export function slotTagsFromUserMetadata(md: Record<string, unknown> | undefined): Record<string, string[]> {
  const raw = md?.[SLOT_TAGS_KEY];
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
  const out: Record<string, string[]> = {};
  for (const [slot, tags] of Object.entries(raw as Record<string, unknown>)) {
    if (Array.isArray(tags)) out[slot] = tags.filter((t): t is string => typeof t === "string" && t.length > 0);
  }
  return out;
}

/**
 * Return a NEW `user_metadata` with `slot_tags` set to *slotTags* (never
 * mutates *md*). Mirrors the backend's `registry_models.set_slot_tags`: slots
 * with an empty tag list are dropped, and the key is removed entirely when the
 * resulting map is empty.
 */
export function userMetadataWithSlotTags(
  md: Record<string, unknown>,
  slotTags: Record<string, string[]>,
): Record<string, unknown> {
  const cleaned: Record<string, string[]> = {};
  for (const [slot, tags] of Object.entries(slotTags)) if (tags.length > 0) cleaned[slot] = [...tags];
  const next = { ...md };
  if (Object.keys(cleaned).length > 0) next[SLOT_TAGS_KEY] = cleaned;
  else delete next[SLOT_TAGS_KEY];
  return next;
}

/** Explicit unlocks stored in metadata (filled params the author opened for apply-time override). */
export function explicitOverridableParametersFromUserMetadata(
  md: Record<string, unknown> | undefined,
): string[] {
  const raw = md?.[OVERRIDABLE_PARAMETERS_KEY];
  if (!Array.isArray(raw)) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const name of raw) {
    if (typeof name === "string" && name.length > 0 && !seen.has(name)) {
      seen.add(name);
      out.push(name);
    }
  }
  return out;
}

/**
 * Effective apply-time overridable names: every empty/unbound parameter (so it
 * can be filled), plus filled parameters the author explicitly unlocked.
 */
export function overridableParametersFromUserMetadata(
  md: Record<string, unknown> | undefined,
  parameters?: Array<Pick<RuleParameter, "name" | "value">> | null,
): string[] {
  const explicit = explicitOverridableParametersFromUserMetadata(md);
  if (!parameters) return explicit;
  const unlocked = new Set(explicit);
  const out: string[] = [];
  for (const param of parameters) {
    if (isUnboundParameterValue(param.value) || unlocked.has(param.name)) out.push(param.name);
  }
  return out;
}

export function isParameterOverridable(
  md: Record<string, unknown> | undefined,
  name: string,
  parameters?: Array<Pick<RuleParameter, "name" | "value">> | null,
): boolean {
  return overridableParametersFromUserMetadata(md, parameters).includes(name);
}

/**
 * Persist explicit unlocks of filled parameters only. Empty params are always
 * overridable at apply time (derived from their unbound value), so lock state
 * does not need a DB migration or a complete per-parameter map. When there are
 * no unlocks, omit the key entirely — an empty ``[]`` in the DQX JSON wrongly
 * suggests "nothing is overridable".
 */
export function userMetadataWithOverridableParameters(
  md: Record<string, unknown>,
  names: string[],
  validNames: string[],
): Record<string, unknown> {
  const allowed = new Set(validNames);
  const seen = new Set<string>();
  const cleaned: string[] = [];
  for (const name of names) {
    if (!allowed.has(name) || seen.has(name)) continue;
    seen.add(name);
    cleaned.push(name);
  }
  const next = { ...md };
  if (cleaned.length > 0) next[OVERRIDABLE_PARAMETERS_KEY] = cleaned;
  else delete next[OVERRIDABLE_PARAMETERS_KEY];
  return next;
}

/**
 * Compute the governed tags that "matched" for a single slot→column assignment:
 * the intersection of the tags the slot SUGGESTS (from the rule's
 * `slot_tags[slotName]`) and the tags ACTUALLY APPLIED to the mapped column
 * (from Unity Catalog `column_tags[columnName]`). Returns `[]` when either
 * side is empty or no overlap exists.
 */
export function computeMatchedTagsForSlot(
  slotTags: Record<string, string[]>,
  columnTags: Record<string, string[]>,
  slotName: string,
  columnName: string,
): string[] {
  const suggested = slotTags[slotName] ?? [];
  const applied = columnTags[columnName] ?? [];
  if (suggested.length === 0 || applied.length === 0) return [];
  const appliedSet = new Set(applied);
  return suggested.filter((t) => appliedSet.has(t));
}

/**
 * The `negate` argument is NOT rendered as a raw boolean parameter row for a
 * `dqx_native` rule (item 11). Instead it is surfaced as the PASS/FAIL
 * polarity switcher and injected at materialization time from the rule's
 * `polarity` (see `materializer.render_check`), so it must be dropped from the
 * derived parameter list here to avoid a duplicate/conflicting control.
 */
const POLARITY_PARAM = "negate";

/** Whether *fn* accepts a `negate` argument — drives whether the native
 * polarity switcher is enabled (item 11). */
export function fnSupportsNegate(fn: ApiCheckFunctionDef | undefined): boolean {
  return (fn?.params ?? []).some((p) => p.name === POLARITY_PARAM);
}
/**
 * Parameters the DQX signature marks optional but that define the check in
 * Studio. ``ref_table`` is required because Studio has no in-memory DataFrame
 * path. ``date_format`` / ``timestamp_format`` decide which values count as
 * valid; leaving them blank is a different (lenient) check than a named format.
 */
// Keep in sync with backend ``STUDIO_REQUIRED_OPTIONAL_PARAMS``
// (``backend/routes/v1/check_functions.py``). Prefer serving this from the
// check-functions API later so the two cannot drift.
const STUDIO_REQUIRED_OPTIONAL_PARAMS = new Set(["ref_table", "date_format", "timestamp_format"]);

/** Non-column parameter names that must be filled before a native rule can be submitted. */
export function requiredNativeParamNames(fn: ApiCheckFunctionDef | undefined): Set<string> {
  const required = new Set<string>();
  for (const p of fn?.params ?? []) {
    if (COLUMN_KINDS.has(p.kind)) continue;
    if (p.required || STUDIO_REQUIRED_OPTIONAL_PARAMS.has(p.name)) required.add(p.name);
  }
  return required;
}

export const PARAM_KIND_TO_TYPE: Record<string, RuleParameterType> = {
  boolean: "boolean",
  number: "number",
  list: "list",
  string: "string",
  ref_table: "ref_table",
  ref_columns: "ref_column",
};

/** Built-in defaults — mirrors `registry_models.SEVERITY_TO_CRITICALITY`.
 * Fallback only: the admin-editable `value_criticality` map stored on the
 * reserved `severity` label definition (pass it via *valueCriticality*)
 * takes precedence, exactly like the backend's `resolve_criticality`. */
const SEVERITY_TO_CRITICALITY: Record<string, "warn" | "error"> = {
  Low: "warn",
  Medium: "warn",
  High: "error",
  Critical: "error",
};

/**
 * Default inverse of {@link SEVERITY_TO_CRITICALITY}, used only on import
 * (item 56) when a hand-crafted check JSON carries a top-level `criticality`
 * but no `user_metadata.severity`. criticality -> severity is many-to-one, so
 * this picks one representative severity per criticality; each representative
 * maps straight back to the same criticality via {@link resolveCriticality},
 * so a criticality-only import round-trips stably. `user_metadata.severity`
 * always wins when present (see {@link reconcileSeverityFromCriticality}) —
 * this is only the fallback. Admin-renamed severity values are not inverted
 * here; the primary, lossless path is `user_metadata.severity`.
 */
const CRITICALITY_TO_SEVERITY_DEFAULT: Record<"warn" | "error", string> = {
  warn: "Medium",
  error: "High",
};

/**
 * Representative app severity (Low/Medium/High/Critical) for a raw DQX
 * criticality — the display-side inverse of {@link resolveCriticality}. Used by
 * import preview tables to show the app's severity axis instead of raw
 * error/warn when a check has no explicit `user_metadata.severity`. Lossy
 * (criticality → severity is many-to-one); the lossless path is always
 * `user_metadata.severity` when present.
 */
export function defaultSeverityForCriticality(criticality: unknown): string {
  if (criticality === "warn" || criticality === "error") {
    return CRITICALITY_TO_SEVERITY_DEFAULT[criticality];
  }
  return CRITICALITY_TO_SEVERITY_DEFAULT.warn;
}

/**
 * Extract the admin-edited severity -> criticality map from the fetched
 * label definitions (the reserved `severity` definition's
 * `value_criticality`), for threading into {@link resolveCriticality} /
 * {@link buildDqxCheckJson}. Structural parameter type so both the
 * hand-written (`api-custom`) and orval-generated (`api`) `LabelDefinition`
 * shapes are accepted. Returns `undefined` when no mapping is stored — the
 * built-in defaults then apply.
 */
export function severityValueCriticality(
  labelDefinitions:
    | readonly { key: string; value_criticality?: Record<string, string> | null }[]
    | undefined,
): Record<string, string> | undefined {
  return labelDefinitions?.find((d) => d.key === RESERVED_SEVERITY_KEY)?.value_criticality ?? undefined;
}

/**
 * Mirrors `registry_models.resolve_criticality`'s resolution order: the
 * stored *valueCriticality* entry (when valid) → the built-in
 * `SEVERITY_TO_CRITICALITY` default → `"warn"`.
 */
export function resolveCriticality(
  severity: string | undefined,
  valueCriticality?: Record<string, string> | null,
): "warn" | "error" {
  if (!severity) return "warn";
  const stored = valueCriticality?.[severity];
  if (stored === "warn" || stored === "error") return stored;
  return SEVERITY_TO_CRITICALITY[severity] ?? "warn";
}

export function deriveSlotsAndParameters(fn: ApiCheckFunctionDef | undefined): {
  slots: RuleSlot[];
  parameters: RuleParameter[];
} {
  if (!fn) return { slots: [], parameters: [] };
  const slots: RuleSlot[] = [];
  const parameters: RuleParameter[] = [];
  let position = 0;
  let columnIndex = 1;
  for (const p of fn.params ?? []) {
    // `negate` is surfaced as the polarity switcher, never a parameter row.
    if (p.name === POLARITY_PARAM) continue;
    if (COLUMN_KINDS.has(p.kind)) {
      // Every column-kind parameter is seeded with ONE `column_N`-named
      // slot bound one-to-one to a real column (`cardinality: "one"`) —
      // matching the SQL/Low-Code slot-naming scheme (`nextSlotName`) so a
      // fresh native rule reads `{{column_1}}` instead of the function's
      // raw parameter name. A "many"/list-kind parameter (e.g.
      // `foreign_key`'s `columns`) still starts with a single slot, but the
      // author can add MORE `column_N` slots sharing this same `arg_key`
      // via `SlotsPanel`'s expandable group (see `listArgKeys` in
      // `nativeArguments` below and `expandableArgKey` in
      // `RegistryRuleFormDialog`) — each slot maps one real column, and
      // together they populate the function's list argument.
      slots.push({
        // Seed the slot's family from the check's implied family (item 10).
        // The backend classifies a column parameter's family from the check's
        // semantics (e.g. regex_match -> text, is_older_than_n_days ->
        // temporal); a polymorphic/unknown check reports "any". In native mode
        // this family is locked (not author-editable) — see SlotsPanel.
        name: `column_${columnIndex++}`,
        family: (p.family as RuleSlot["family"] | null | undefined) ?? "any",
        position: position++,
        cardinality: "one",
        arg_key: p.name,
      });
    } else {
      parameters.push({
        name: p.name,
        type: PARAM_KIND_TO_TYPE[p.kind] ?? "string",
        value: null,
      });
    }
  }
  // Surface `ref_table` before `ref_columns`: a owner picks the reference
  // TABLE first, then the columns on it (the DQX signature declares
  // `ref_columns` first, but that reads backwards in the editor — you can't
  // meaningfully choose reference columns before the table they live on).
  // Stable: only this one pair is swapped when both are present.
  const refTableIdx = parameters.findIndex((p) => p.name === "ref_table");
  const refColumnsIdx = parameters.findIndex((p) => p.name === "ref_columns");
  if (refTableIdx > -1 && refColumnsIdx > -1 && refTableIdx > refColumnsIdx) {
    const [refTable] = parameters.splice(refTableIdx, 1);
    parameters.splice(refColumnsIdx, 0, refTable);
  }
  return { slots, parameters };
}

/** The `arg_key` of *fn*'s column parameter that accepts a LIST of columns
 * (`kind: "columns"`, e.g. `foreign_key`'s `columns`), or `undefined` if
 * *fn* has no such parameter. Drives both {@link nativeArguments}' list-vs-
 * scalar argument shape and `SlotsPanel`'s expandable multi-slot group. */
export function listColumnArgKey(fn: ApiCheckFunctionDef | undefined): string | undefined {
  return fn?.params?.find((p) => p.kind === "columns")?.name;
}

/**
 * Every declared slot becomes a `{{slot_name}}` placeholder — a registry rule's native
 * `arguments` template is never bound to a real column. The dict KEY is the slot's
 * `arg_key` (the DQX function's real parameter name — falls back to `slot.name` for
 * slots that predate `arg_key`); the VALUE is always the author's `{{name}}` placeholder,
 * so an author-renamed slot still fills the correct function argument.
 *
 * A `arg_key` shared by MORE THAN ONE slot (a multi-column group, e.g.
 * `foreign_key`'s `columns`) always renders as a LIST of placeholders in
 * slot `position` order — `_substitute_arguments` on the backend already
 * substitutes each list element independently. A SINGLE slot for an
 * `arg_key` that *fn*'s signature marks as list-typed (`kind: "columns"`,
 * see {@link listColumnArgKey}) still renders as a one-element list, since
 * the function itself expects a list argument regardless of how many
 * columns the author has declared so far. Every other single slot renders
 * as a bare placeholder string, INCLUDING a legacy `cardinality: "many"`
 * slot predating this multi-slot design — that shape is preserved as-is
 * so already-published rules keep materializing via the older
 * comma-separated-value substitution path in `_substitute_value`.
 */
export function nativeArguments(slots: RuleSlot[], fn?: ApiCheckFunctionDef): Record<string, unknown> {
  const listArgKey = listColumnArgKey(fn);
  // The set of real column-kind parameter names the selected function actually
  // accepts. A slot whose key isn't one of these is an EXTRA (filter-only)
  // slot — e.g. a column added via "+ Add column" on a single-column function,
  // which carries no `arg_key`, so its key falls back to its own `column_N`
  // name. Such slots exist solely for the advanced filter (spec §B3, single-
  // column arity UX) and must NEVER surface as their own top-level argument, or
  // the rendered check becomes e.g. `is_not_null(column=…, column_2=…)` and the
  // runner throws a TypeError. When `fn` is unknown (raw JSON editor for an
  // unrecognized function) we can't classify parameters, so every slot binds —
  // preserving the pre-existing pass-through behaviour.
  const columnArgKeys = fn ? new Set((fn.params ?? []).filter((p) => COLUMN_KINDS.has(p.kind)).map((p) => p.name)) : null;
  // A filter-only slot can share its name with a parameter another slot already
  // fills. Legacy list slots also lack an `arg_key`, but they are "many".
  const boundArgKeys = new Set(slots.map((s) => s.arg_key).filter(Boolean));
  const groups = new Map<string, RuleSlot[]>();
  for (const s of slots) {
    const key = s.arg_key ?? s.name;
    if (!s.arg_key && s.cardinality !== "many" && boundArgKeys.has(key)) continue;
    if (columnArgKeys && !columnArgKeys.has(key)) continue; // extra/filter-only slot
    const members = groups.get(key);
    if (members) members.push(s);
    else groups.set(key, [s]);
  }
  const args: Record<string, unknown> = {};
  for (const [key, members] of groups) {
    if (members.length > 1) {
      const ordered = members.slice().sort((a, b) => (a.position ?? 0) - (b.position ?? 0));
      args[key] = ordered.map((s) => `{{${s.name}}}`);
      continue;
    }
    const slot = members[0];
    args[key] = slot.cardinality === "one" && key === listArgKey ? [`{{${slot.name}}}`] : `{{${slot.name}}}`;
  }
  return args;
}

/**
 * Column placeholders plus scalar parameters for rule-test / generate-data.
 * Mirrors ``materializer._substitute_arguments``, which merges
 * ``definition.parameters`` into the frozen ``body.arguments`` template at
 * apply time — without this, list params like ``is_in_list``'s ``allowed``
 * never reach ``compile_native_test_predicate``.
 */
export function nativeArgumentsForTest(
  slots: RuleSlot[],
  fn: ApiCheckFunctionDef | undefined,
  parameters: Array<Pick<RuleParameter, "name" | "type">>,
  paramRawValues: Record<string, string>,
): Record<string, unknown> {
  const args = nativeArguments(slots, fn);
  for (const p of parameters) {
    const value = parseParamValue(p.type, paramRawValues[p.name] ?? "");
    if (value !== null) args[p.name] = value;
  }
  return args;
}

const SLOT_TOKEN_RE = /^\{\{\s*(.+?)\s*\}\}$/;

/**
 * Extract the author's `{{name}}` slot tokens from a native argument value, in
 * order (item 32). A bare `{{name}}` string yields one name; a list of
 * `{{name}}` strings yields several. Any element that isn't a `{{...}}`
 * placeholder is skipped — a registry rule's slot argument can only ever be a
 * placeholder, never a real column value.
 */
function extractSlotNames(argValue: unknown): string[] {
  const names: string[] = [];
  const take = (v: unknown): void => {
    if (typeof v !== "string") return;
    const match = SLOT_TOKEN_RE.exec(v.trim());
    if (match && match[1]) names.push(match[1]);
  };
  if (Array.isArray(argValue)) argValue.forEach(take);
  else take(argValue);
  return names;
}

/**
 * Promote a bound (literal) column argument into slot names for import.
 *
 * ODCS / YAML imports often arrive with concrete column names
 * (``column: "transactionID"``) rather than ``{{transactionID}}`` placeholders.
 * Without promotion those land as canonical ``column_N`` slots and never
 * auto-map onto the target table. A non-empty string that isn't already a
 * ``{{placeholder}}`` becomes the slot name; lists expand one slot per
 * element. Non-string values (numbers, booleans, objects) are ignored — those
 * belong on parameters, not slots.
 */
function extractLiteralColumnNames(argValue: unknown): string[] {
  const names: string[] = [];
  const take = (v: unknown): void => {
    if (typeof v !== "string") return;
    const trimmed = v.trim();
    if (!trimmed) return;
    if (SLOT_TOKEN_RE.test(trimmed)) return;
    names.push(trimmed);
  };
  if (Array.isArray(argValue)) argValue.forEach(take);
  else take(argValue);
  return names;
}

export function parseParamValue(type: RuleParameterType, raw: string): RuleParameter["value"] {
  const trimmed = raw.trim();
  if (trimmed === "") return null;
  switch (type) {
    case "boolean":
      return trimmed === "true";
    case "number": {
      const n = Number(trimmed);
      return Number.isNaN(n) ? null : n;
    }
    case "list":
    case "ref_column":
      return trimmed
        .split(",")
        .map((s) => s.trim())
        .filter((s) => s.length > 0);
    default:
      return trimmed;
  }
}

export function paramValueToRaw(value: RuleParameter["value"]): string {
  if (value === null || value === undefined) return "";
  if (Array.isArray(value)) return value.join(", ");
  return String(value);
}

const SQL_FUNCTION_NAMES = new Set(["sql_query", "sql_expression"]);

/**
 * Declare a column slot for every `{{token}}` in a SQL-mode body that isn't
 * declared already, so an IMPORTED sql_expression/sql_query rule arrives with
 * its templated columns bound.
 *
 * The materializer only substitutes a placeholder that has a matching declared
 * slot, so a rule imported with none renders its `{{token}}`s literally and
 * cannot run. Native checks already recover their slot names from the authored
 * `{{token}}` arguments (see {@link extractSlotNames}); this is the same
 * recovery for the SQL modes, matching the backend's own derivation for
 * AI-authored SQL rules (`_derive_sql_slots`): one slot per distinct token in
 * first-appearance order, `family` "any" (the check carries no family
 * information to lock it to) and `arg_key` null, since a SQL slot fills a
 * placeholder rather than a function parameter. `{{input_view}}` is resolved by
 * DQX itself and is never a column slot.
 *
 * Existing slots are kept as-is and take precedence: when a rule's JSON is
 * edited in place, its already-declared families and names must survive, so
 * this only ADDS the undeclared tokens rather than rebuilding the list.
 */
const SLOT_FAMILY_VALUES = new Set<RuleSlot["family"]>(["numeric", "text", "temporal", "boolean", "any"]);

function slotsForCheckJson(slots: RuleSlot[] | undefined): Array<Record<string, unknown>> | undefined {
  if (!slots || slots.length === 0) return undefined;
  return slots.map((slot) => ({
    name: slot.name,
    family: slot.family,
    ...(slot.position !== undefined ? { position: slot.position } : {}),
    ...(slot.cardinality ? { cardinality: slot.cardinality } : {}),
    ...(slot.arg_key ? { arg_key: slot.arg_key } : {}),
  }));
}

function parseJsonSlots(raw: unknown): RuleSlot[] | null {
  if (!Array.isArray(raw)) return null;
  const out: RuleSlot[] = [];
  raw.forEach((item, index) => {
    if (!item || typeof item !== "object" || Array.isArray(item)) return;
    const rec = item as Record<string, unknown>;
    if (typeof rec.name !== "string" || !rec.name) return;
    const family = SLOT_FAMILY_VALUES.has(rec.family as RuleSlot["family"])
      ? (rec.family as RuleSlot["family"])
      : "any";
    out.push({
      name: rec.name,
      family,
      position: typeof rec.position === "number" ? rec.position : index,
      cardinality: rec.cardinality === "many" ? "many" : "one",
      arg_key: typeof rec.arg_key === "string" ? rec.arg_key : null,
    });
  });
  return out;
}

function overlaySlotFamilies(slots: RuleSlot[], jsonSlots: RuleSlot[] | null): RuleSlot[] {
  if (!jsonSlots || jsonSlots.length === 0) return slots;
  return slots.map((slot) => {
    const match =
      jsonSlots.find((s) => s.name === slot.name) ?? jsonSlots.find((s) => s.arg_key && s.arg_key === slot.arg_key);
    return match ? { ...slot, family: match.family } : slot;
  });
}

/**
 * Family for a native slot recovered from YAML/JSON.
 *
 * DQX checks have no column-type field, so an import that doesn't declare
 * `slots[].family` must land as ``any`` — not the catalog's implied family
 * (e.g. regex_match → text). A later JSON edit can set family explicitly;
 * an in-place JSON apply without `slots` keeps the already-stored family.
 */
function resolveImportedFamily(
  template: RuleSlot,
  slotName: string,
  jsonSlots: RuleSlot[] | null,
  currentSlots: RuleSlot[],
): RuleSlot["family"] {
  const fromJson =
    jsonSlots?.find((s) => s.name === slotName) ??
    jsonSlots?.find((s) => s.arg_key && s.arg_key === template.arg_key);
  if (fromJson) return fromJson.family;
  const fromCurrent =
    currentSlots.find((s) => s.name === slotName) ??
    currentSlots.find((s) => s.arg_key && s.arg_key === template.arg_key);
  if (fromCurrent) return fromCurrent.family;
  return "any";
}

function withSlotsForSqlTokens(
  existing: RuleSlot[],
  parameterNames: readonly string[],
  ...fragments: unknown[]
): RuleSlot[] {
  // Declared Variable Parameters are `{{tokens}}` too, but never column slots.
  const declared = new Set([...existing.map((s) => s.name), ...parameterNames]);
  const slots = [...existing];
  for (const fragment of fragments) {
    if (typeof fragment !== "string" || !fragment) continue;
    for (const name of findRefs(fragment)) {
      if (declared.has(name) || isReservedRef(name)) continue;
      declared.add(name);
      slots.push({ name, family: "any", position: 0, cardinality: "one", arg_key: null });
    }
  }
  // Positions must stay contiguous and in list order — the form renders slots by
  // position, and appended slots all start at 0 above.
  return slots.map((slot, position) => ({ ...slot, position }));
}

/**
 * Declare a column slot for every `{{token}}` in the population filter that
 * isn't already declared, mirroring {@link withSlotsForSqlTokens} for the
 * check body. The materializer substitutes filter placeholders only when the
 * name has a declared slot, so an imported rule whose filter references a
 * slot used nowhere in the body would otherwise render the literal
 * `{{token}}` and fail to run.
 *
 * Family resolution mirrors native import: an explicit `slots[]` entry or
 * the rule's currently stored slot wins, otherwise `any`. Declared parameter
 * names are `{{tokens}}` too but never column slots, and reserved refs
 * (`{{input_view}}`) are resolved by DQX itself.
 */
function withSlotsForFilterRefs(
  existing: RuleSlot[],
  parameterNames: readonly string[],
  filter: string | undefined,
  jsonSlots: RuleSlot[] | null,
  currentSlots: RuleSlot[],
): RuleSlot[] {
  if (!filter) return existing;
  const declared = new Set([...existing.map((s) => s.name), ...parameterNames]);
  const slots = [...existing];
  for (const name of findRefs(filter)) {
    if (declared.has(name) || isReservedRef(name)) continue;
    declared.add(name);
    const family =
      jsonSlots?.find((s) => s.name === name)?.family ??
      currentSlots.find((s) => s.name === name)?.family ??
      "any";
    slots.push({ name, family, position: slots.length, cardinality: "one", arg_key: null });
  }
  // Positions must stay contiguous and in list order, as in
  // {@link withSlotsForSqlTokens}.
  return slots.map((slot, position) => ({ ...slot, position }));
}

/**
 * The minimal shape {@link buildDqxCheckJson} materializes: a rule's authoring
 * `mode`/`polarity`, its structured `definition`, and its tag `user_metadata`.
 * Widened from `RegistryRuleOut` so a FROZEN `dq_rule_versions` snapshot
 * (`RegistryRuleVersionOut`, which carries the same four fields) can be
 * materialized as-of-its-version too — used by the version diff so an old
 * version renders its own frozen check JSON, not the live rule's. A snapshot
 * with a `null`/absent frozen `mode` (legacy rows) falls back to the caller-
 * supplied live mode.
 */
export interface MaterializableRule {
  mode: RegistryRuleOut["mode"] | null;
  polarity?: RegistryRuleOut["polarity"] | null;
  definition?: RuleDefinition;
  user_metadata?: Record<string, unknown> | null;
}

/**
 * Derive the native DQX check-dict for *rule* — the exact shape
 * `apply_checks_by_metadata` consumes, with slots left as `{{slot}}`
 * placeholders (mirrors `materializer.render_check` before column
 * substitution, since a registry rule is table-agnostic). Includes
 * `user_metadata` — *rule*'s own tags dict, unchanged — so the JSON shown
 * to the user faithfully mirrors what flows into the materialized
 * `dq_resolved_rules.check` row (see the module docstring for exactly which
 * per-application keys are intentionally excluded).
 *
 * Pass *severityCriticality* (see {@link severityValueCriticality}) so the
 * rendered `criticality` reflects the admin-edited severity mapping rather
 * than only the built-in defaults. *fallbackMode* is used only when *rule*'s
 * own `mode` is null/absent (a legacy frozen version snapshot).
 */
export function buildDqxCheckJson(
  rule: MaterializableRule,
  severityCriticality?: Record<string, string> | null,
  fallbackMode?: RegistryRuleOut["mode"],
): Record<string, unknown> {
  const mode = rule.mode ?? fallbackMode ?? "dqx_native";
  const definition = rule.definition ?? ({} as RuleDefinition);
  const body = (definition.body ?? {}) as Record<string, unknown>;
  const parameters = definition.parameters ?? [];

  let checkInner: Record<string, unknown>;
  if (mode === "dqx_native") {
    const args: Record<string, unknown> = { ...(body.arguments as Record<string, unknown> | undefined) };
    for (const p of parameters) {
      if (p.value !== null && p.value !== undefined) args[p.name] = p.value;
    }
    // A native check that supports `negate` carries its polarity as the
    // injected `negate` argument (item 11) — mirror what
    // `materializer.render_check` writes so the JSON preview is faithful.
    if (rule.polarity !== null && rule.polarity !== undefined) {
      args.negate = rule.polarity === "fail";
    }
    checkInner = { function: String(body.function ?? ""), arguments: args };
  } else {
    const negate = rule.polarity === "fail";
    const args: Record<string, unknown> = { negate };
    let functionName: string;
    if (typeof body.sql_query === "string") {
      functionName = "sql_query";
      args.query = body.sql_query;
      // A low-code advanced (group-by) rule carries the group-by columns as
      // `merge_columns` so violating groups flag their source rows row-level;
      // surface them so the JSON mirrors exactly what materializes.
      if (Array.isArray(body.merge_columns) && body.merge_columns.length > 0) {
        args.merge_columns = body.merge_columns;
      }
    } else {
      functionName = "sql_expression";
      args.expression = typeof body.predicate === "string" ? body.predicate : "";
    }
    for (const p of parameters) {
      if (p.value !== null && p.value !== undefined) args[p.name] = p.value;
    }
    checkInner = { function: functionName, arguments: args };
  }

  const md = (rule.user_metadata ?? {}) as Record<string, unknown>;
  const readTag = (key: string): string => (typeof md[key] === "string" ? (md[key] as string) : "");
  const severity = readTag(RESERVED_SEVERITY_KEY);
  const check: Record<string, unknown> = {
    criticality: resolveCriticality(severity || undefined, severityCriticality),
    check: checkInner,
    user_metadata: rule.user_metadata ?? {},
  };
  const name = readTag(RESERVED_NAME_KEY);
  if (name) check.name = name;
  if (definition.error_message) check.message_expr = definition.error_message;
  const slotsJson = slotsForCheckJson(definition.slots);
  if (slotsJson) check.slots = slotsJson;
  // The rule-level filter renders as DQX's native top-level per-check
  // `filter` (mirrors `materializer.render_check`, with `{{slot}}`
  // placeholders left unsubstituted); omitted when blank so a rule that
  // validates every row carries no `filter` key.
  if (typeof definition.filter === "string" && definition.filter.trim()) {
    check.filter = definition.filter.trim();
  }
  return check;
}

export interface ParsedCheckDefinition {
  mode: "dqx_native" | "sql" | "lowcode";
  definition: RuleDefinition;
  polarity: "pass" | "fail" | null;
  /**
   * The rule's `user_metadata` tags dict as edited in the JSON — round-trips
   * back into the rule's `user_metadata` (the same store the About-tab tag
   * fields write to). Only string-valued entries survive (mirrors the
   * backend's `_build_user_metadata` merge, which likewise drops non-string
   * values); falls back to *currentUserMetadata* unchanged when the `check`
   * JSON has no `user_metadata` object at all (e.g. hand-crafted JSON that
   * never had the key), so a missing key never silently wipes existing tags.
   */
  userMetadata: Record<string, string>;
}

/**
 * Parse a hand-edited DQX check-dict back into a rule `definition`.
 *
 * Validates the function name against *checkFunctions* (the same
 * `CHECK_FUNC_REGISTRY`-backed list the visual form's function picker uses)
 * so an edited JSON can never reference a function the DQX engine doesn't
 * know about. A native slot argument must still be a `{{name}}` placeholder
 * (a registry rule is table-agnostic, so a slot argument can never carry a
 * real value) — but the author's chosen `{{name}}` tokens are now PRESERVED
 * as the slot names (item 32), so renaming a reusable column in the edited
 * `arguments` survives the round-trip. A list argument keeps one slot per
 * `{{token}}`; an argument with no recognizable placeholder falls back to the
 * canonical `column_N` name. SQL safety is enforced server-side
 * (`RegistryService.update_draft`) on save, since `is_sql_query_safe` has no
 * frontend equivalent.
 *
 * `user_metadata` round-trips: if the top-level `user_metadata` object is
 * present, it fully REPLACES *currentUserMetadata* (add/edit/remove a tag —
 * including the reserved name/description/dimension/severity keys — and it
 * persists); if the key is absent or not a plain object, *currentUserMetadata*
 * is kept as-is so a save can never silently drop existing tags. Severity is
 * authoritative on import (item 56): `user_metadata.severity` always wins, but
 * when it is absent a top-level `criticality` back-fills a representative
 * severity so a criticality-only JSON still lands a severity on the form (see
 * {@link reconcileSeverityFromCriticality}).
 *
 * Throws a plain `Error` with a user-facing message on any validation
 * failure; callers should catch and surface `error.message` inline.
 */
export function parseDqxCheckJson(
  rawText: string,
  currentDefinition: RuleDefinition,
  currentUserMetadata: Record<string, unknown> | null | undefined,
  checkFunctions: ApiCheckFunctionDef[],
  t: (key: string, opts?: Record<string, unknown>) => string,
  currentMode?: "dqx_native" | "lowcode" | "sql",
): ParsedCheckDefinition {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch {
    throw new Error(t("rulesRegistry.jsonParseError"));
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error(t("rulesRegistry.jsonShapeError"));
  }
  const dict = parsed as Record<string, unknown>;
  const checkBlock = dict.check;
  if (typeof checkBlock !== "object" || checkBlock === null || Array.isArray(checkBlock)) {
    throw new Error(t("rulesRegistry.jsonShapeError"));
  }
  const checkInner = checkBlock as Record<string, unknown>;
  const functionName = checkInner.function;
  if (typeof functionName !== "string" || !functionName) {
    throw new Error(t("rulesRegistry.jsonShapeError"));
  }
  const rawArguments = checkInner.arguments;
  const args: Record<string, unknown> =
    typeof rawArguments === "object" && rawArguments !== null && !Array.isArray(rawArguments)
      ? (rawArguments as Record<string, unknown>)
      : {};

  const errorMessage = typeof dict.message_expr === "string" ? dict.message_expr : undefined;
  const rowFilter = typeof dict.filter === "string" && dict.filter.trim() ? dict.filter.trim() : undefined;
  const userMetadata = reconcileSeverityFromCriticality(
    parseUserMetadata(dict.user_metadata, currentUserMetadata),
    dict.criticality,
  );

  // Cross-table / custom SQL checks are intentionally omitted from the
  // single-table check-function picker (see check_functions.py) but must
  // still import via YAML/JSON — handle them before the registry lookup.
  const jsonSlots = parseJsonSlots(dict.slots);

  if (SQL_FUNCTION_NAMES.has(functionName)) {
    const polarity: "pass" | "fail" = args.negate === true ? "fail" : "pass";
    const body: Record<string, unknown> =
      functionName === "sql_query"
        ? { sql_query: typeof args.query === "string" ? args.query : "" }
        : { predicate: typeof args.expression === "string" ? args.expression : "" };
    if (functionName === "sql_query" && Array.isArray(args.merge_columns)) {
      body.merge_columns = args.merge_columns.filter((c) => typeof c === "string");
    }
    const bodySlots = overlaySlotFamilies(
      withSlotsForSqlTokens(
        currentDefinition.slots ?? [],
        (currentDefinition.parameters ?? []).map((p) => p.name),
        body.sql_query,
        body.predicate,
        ...((body.merge_columns as unknown[]) ?? []),
      ),
      jsonSlots,
    );
    const slots = withSlotsForFilterRefs(
      bodySlots,
      (currentDefinition.parameters ?? []).map((p) => p.name),
      rowFilter,
      jsonSlots,
      currentDefinition.slots ?? [],
    );
    // Preserve LOW-CODE identity when editing a low-code rule's JSON: keep
    // mode "lowcode" and carry the re-editable AST + group-by forward from
    // the stored body (the JSON is only the compiled sql_check view — it
    // never carries the AST), so a JSON round-trip can't silently flip a
    // low-code rule to SQL and drop its structured rows.
    if (currentMode === "lowcode") {
      const currentBody = (currentDefinition.body ?? {}) as Record<string, unknown>;
      if (currentBody.lowcode_ast !== undefined) body.lowcode_ast = currentBody.lowcode_ast;
      if (typeof currentBody.group_by === "string") body.group_by = currentBody.group_by;
      return {
        mode: "lowcode",
        polarity,
        definition: {
          body,
          slots,
          parameters: currentDefinition.parameters ?? [],
          error_message: errorMessage,
          filter: rowFilter,
        },
        userMetadata,
      };
    }
    return {
      mode: "sql",
      polarity,
      definition: {
        body,
        slots,
        parameters: currentDefinition.parameters ?? [],
        error_message: errorMessage,
        filter: rowFilter,
      },
      userMetadata,
    };
  }

  const fn = checkFunctions.find((f) => f.name === functionName);
  if (!fn) {
    throw new Error(t("rulesRegistry.jsonUnknownFunctionError", { function: functionName }));
  }

  const { slots: templateSlots, parameters: derivedParams } = deriveSlotsAndParameters(fn);
  // item 32: adopt the author's `{{name}}` tokens from the edited `arguments`
  // as slot names instead of re-canonicalizing to `column_N`, so reusable
  // column renames survive the round-trip. Each derived slot is a `column_N`
  // template carrying the real family/arg_key/cardinality; we keep those but
  // swap in the authored name. The list argument (`listColumnArgKey`) expands
  // to one slot per token; a scalar column arg takes the first token.
  //
  // Bound imports (ODCS / YAML with literal column names like
  // ``column: "transactionID"``) have no `{{token}}` — promote the literal to
  // a slot name so auto-map can match the target table. Only fall back to
  // canonical `column_N` when the arg is missing or non-string.
  const listArgKey = listColumnArgKey(fn);
  const slots: RuleSlot[] = [];
  let slotPosition = 0;
  for (const template of templateSlots) {
    const argKey = template.arg_key ?? template.name;
    const authored = extractSlotNames(args[argKey]);
    const names = authored.length > 0 ? authored : extractLiteralColumnNames(args[argKey]);
    if (names.length === 0) {
      slots.push({
        ...template,
        family: resolveImportedFamily(template, template.name, jsonSlots, currentDefinition.slots ?? []),
        position: slotPosition++,
      });
    } else if (argKey === listArgKey) {
      for (const authoredName of names) {
        slots.push({
          ...template,
          name: authoredName,
          family: resolveImportedFamily(template, authoredName, jsonSlots, currentDefinition.slots ?? []),
          position: slotPosition++,
        });
      }
    } else {
      const authoredName = names[0] ?? template.name;
      slots.push({
        ...template,
        name: authoredName,
        family: resolveImportedFamily(template, authoredName, jsonSlots, currentDefinition.slots ?? []),
        position: slotPosition++,
      });
    }
  }
  // Slots referenced only by the population filter (never by a check
  // argument) are still declared slots: the materializer substitutes filter
  // placeholders by slot name, so they must survive the import.
  const slotsWithFilterRefs = withSlotsForFilterRefs(
    slots,
    derivedParams.map((p) => p.name),
    rowFilter,
    jsonSlots,
    currentDefinition.slots ?? [],
  );
  const parameters: RuleParameter[] = derivedParams.map((p) => {
    const raw = args[p.name];
    const rawStr = raw === undefined || raw === null ? "" : Array.isArray(raw) ? raw.join(", ") : String(raw);
    return { ...p, value: parseParamValue(p.type, rawStr) };
  });

  // A native check that supports `negate` maps the arg back onto polarity
  // (item 11); one that doesn't carries no polarity at all.
  const nativePolarity: "pass" | "fail" | null = fnSupportsNegate(fn)
    ? args.negate === true
      ? "fail"
      : "pass"
    : null;
  return {
    mode: "dqx_native",
    polarity: nativePolarity,
    definition: {
      body: { function: functionName, arguments: nativeArguments(slots, fn) },
      slots: slotsWithFilterRefs,
      parameters,
      error_message: errorMessage,
      filter: rowFilter,
    },
    userMetadata,
  };
}

/**
 * Resolve the `user_metadata` dict for {@link parseDqxCheckJson}'s result.
 *
 * Only string-valued entries are kept — mirrors the backend's
 * `_build_user_metadata` merge, which likewise drops any non-string key or
 * value rather than rejecting the whole save. When *raw* isn't a plain
 * object (missing, `null`, an array, or any other JSON type), the entire
 * existing tags dict is preserved unchanged so a save can never silently
 * wipe tags the user didn't intend to touch.
 */
/**
 * Make severity authoritative on import (item 56). `user_metadata.severity`
 * always wins when present; only when it is absent do we back-fill a
 * representative severity from a top-level `criticality` (via
 * {@link CRITICALITY_TO_SEVERITY_DEFAULT}), so a hand-crafted check JSON that
 * sets only `criticality` still lands a matching severity on the form. A
 * `criticality` that conflicts with a present `user_metadata.severity` is
 * ignored — severity is the source of truth and `criticality` is re-derived
 * from it by {@link buildDqxCheckJson}. Kept DRY with the built-in
 * {@link SEVERITY_TO_CRITICALITY} used by {@link resolveCriticality}.
 */
function reconcileSeverityFromCriticality(
  userMetadata: Record<string, string>,
  rawCriticality: unknown,
): Record<string, string> {
  if (userMetadata[RESERVED_SEVERITY_KEY]) return userMetadata;
  if (rawCriticality === "warn" || rawCriticality === "error") {
    return { ...userMetadata, [RESERVED_SEVERITY_KEY]: CRITICALITY_TO_SEVERITY_DEFAULT[rawCriticality] };
  }
  return userMetadata;
}

function parseUserMetadata(
  raw: unknown,
  current: Record<string, unknown> | null | undefined,
): Record<string, string> {
  const fallback: Record<string, string> = {};
  for (const [k, v] of Object.entries(current ?? {})) {
    if (typeof v === "string") fallback[k] = v;
  }
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
    return fallback;
  }
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof v === "string") out[k] = v;
  }
  return out;
}
