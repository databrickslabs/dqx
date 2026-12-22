// RuleConfigCard — one applied registry rule's card in the by-rule lens.
// Ported 1:1 (structure/interactions) from dqlake's `bindings/RuleConfigCard.tsx`:
// a collapsible card with a chevron header, version-pin + severity-override
// dropdown badges, a "Rule logic" disclosure showing the rule's SQL/native
// definition read-only, and an overflow menu to remove the application.
// All controls mutate the tab's LOCAL staged row list ONLY (P16-F) — nothing
// here writes to the network. Persistence happens once, in a batch, when the
// caller hits Save-as-draft/Publish on the tab.

import { useEffect, useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { Link } from "@tanstack/react-router";
import { AlertTriangle, Check, ChevronDown, Loader2, MoreVertical, RotateCcw } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { cn } from "@/lib/utils";
import type { AppliedRuleOut, ColumnOut, RegistryRuleOut, RegistryRuleVersionOut, RuleParameter, RuleSlot } from "@/lib/api";
import { useListCheckFunctions, useListRegistryRuleVersions } from "@/lib/api";
import type { LabelDefinition } from "@/lib/api-custom";
import { paramValueToRaw } from "@/lib/registry-rule-conversion";
import { PredicatePolaritySwitch } from "@/components/rules/PredicatePolaritySwitch";
import { PredicateEditor, type PredicateEditorTableColumn } from "@/components/rules/PredicateEditor";
import { shownRowFilterValidation, type RuleRowFilterValidation } from "./rowFilterValidation";
import { rowFilterHintText } from "@/lib/row-filter-hints";
import { LowcodeBuilder } from "@/components/rules/lowcode/LowcodeBuilder";
import { JoinsBuilder } from "@/components/rules/lowcode/JoinsBuilder";
import { GroupByField } from "@/components/rules/lowcode/GroupByField";
import { isV2Ast } from "@/lib/lowcodeAst";
import { slotFamilyToLowcode, type LowcodeColumnRef } from "@/lib/lowcodeCompile";
import { buildVersionPinMenuModel } from "@/lib/version-pin-menu";
import selector from "@/lib/selector";
import { MappingChips } from "./MappingChips";
import { ThresholdPill } from "./ThresholdPill";
import { RESERVED_DESCRIPTION_KEY } from "@/components/RegistryRuleBadges";
import { RESERVED_DIMENSION_KEY, RESERVED_SEVERITY_KEY, TagBadge, colorFor, getTag, getUsedColumnsForRule, pickSlotForColumn } from "./shared";
import type { ColumnRef } from "./RulesByColumn";
import { overridableParametersFromUserMetadata, slotTagsFromUserMetadata } from "@/lib/registry-rule-conversion";
import { computeRuleSchemaDrift, type RuleSchemaDrift } from "./schemaDrift";
import {
  bindsEveryParameter,
  mappingGroupKey,
  validateGroupParameterValues,
} from "@/lib/apply-time-params";

// ---------------------------------------------------------------------------
// Completeness status — derives whether every applied mapping group fills
// all of the rule's declared slots. Combined with schema drift (missing /
// type-mismatched mapped columns) to drive the yellow "needs attention"
// styling and the by-rule filter.
// ---------------------------------------------------------------------------

export interface RuleStatus {
  kind: "complete" | "incomplete" | "no-mapping-needed";
  incompleteGroupCount: number;
  totalGroupCount: number;
  /** True when the rule has column slots but no column is mapped yet (staged to map later). */
  unmapped?: boolean;
  /** Live UC vs mapping drift for this rule (empty when columns not loaded). */
  drift: RuleSchemaDrift;
}

export function computeStatus(
  rule: AppliedRuleOut,
  slots: RuleSlot[],
  columns: ColumnOut[] = [],
  parameters: RuleParameter[] = [],
  bindAll = false,
  overridableNames?: readonly string[] | null,
): RuleStatus {
  const drift = computeRuleSchemaDrift(rule, slots, columns);
  const slotNames = slots.map((s) => s.name);
  if (slotNames.length === 0 && parameters.length === 0) {
    return { kind: "no-mapping-needed", incompleteGroupCount: 0, totalGroupCount: 0, drift };
  }
  const groups = rule.column_mapping ?? [];
  // A rule with column slots but no column mapped yet produces no check, so it
  // needs attention ("1 of 1 mapping incomplete") rather than reading as done.
  if (slotNames.length > 0 && !groups.some((g) => slotNames.some((s) => Boolean(g[s])))) {
    return { kind: "incomplete", incompleteGroupCount: 1, totalGroupCount: 1, unmapped: true, drift };
  }
  if (groups.length === 0) {
    // No column slots: the parameters live on the blank mapping group.
    const { error } = validateGroupParameterValues(
      parameters,
      rule.parameter_values?.[mappingGroupKey({})],
      bindAll,
      overridableNames,
    );
    return error
      ? { kind: "incomplete", incompleteGroupCount: 1, totalGroupCount: 1, drift }
      : { kind: "complete", incompleteGroupCount: 0, totalGroupCount: 0, drift };
  }
  let incomplete = 0;
  for (const g of groups) {
    const filled = slotNames.filter((s) => Boolean(g[s])).length;
    if (slotNames.length > 0 && filled > 0 && filled < slotNames.length) {
      incomplete++;
      continue;
    }
    if (parameters.length > 0 && (slotNames.length === 0 || filled === slotNames.length)) {
      const { error } = validateGroupParameterValues(
        parameters,
        rule.parameter_values?.[mappingGroupKey(g)],
        bindAll,
        overridableNames,
      );
      if (error) incomplete++;
    }
  }
  return {
    kind: incomplete === 0 ? "complete" : "incomplete",
    incompleteGroupCount: incomplete,
    totalGroupCount: groups.length,
    drift,
  };
}

/** Incomplete slot fill OR schema drift → needs attention. */
export function statusNeedsAttention(status: RuleStatus): boolean {
  return (
    status.kind === "incomplete" ||
    status.drift.missingCount > 0 ||
    status.drift.typeMismatchCount > 0
  );
}

/**
 * Whether the backend would reject this rule on save/submit: a half-filled mapping or a
 * missing parameter value. Schema drift and a rule staged to map later (nothing mapped
 * yet) are allowed through, so they must not block "Submit for review".
 */
export function statusBlocksSubmit(status: RuleStatus): boolean {
  return status.kind === "incomplete" && !status.unmapped;
}

// ---------------------------------------------------------------------------
// Rule-logic disclosure — read-only render of the rule's native definition
// (function + arguments, or a SQL predicate/query). DQX rules don't carry a
// low-code AST or joins/group-by blocks the way dqlake's do, so this shows
// what the backend actually stores instead of approximating dqlake's
// SQL/Low-code toggle.
// ---------------------------------------------------------------------------

// Read-only parameter list — matches the Rules Registry form's own
// "Parameters" presentation (RegistryRuleFormDialog.tsx: muted-foreground
// mono label + value, two-column grid) so a check's non-column arguments
// look the same wherever they're shown, just without the editable inputs.
function RuleParametersView({ parameters }: { parameters: RuleParameter[] }) {
  const { t } = useTranslation();
  if (parameters.length === 0) return null;
  return (
    <div className="space-y-1.5">
      <div className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
        {t("rulesRegistry.parametersLabel")}
      </div>
      <div className="grid gap-x-4 gap-y-1.5 sm:grid-cols-2">
        {parameters.map((p) => (
          <div key={p.name} className="flex items-baseline gap-1.5 text-xs">
            <span className="font-mono text-muted-foreground shrink-0">{p.name}:</span>
            <span className="font-mono truncate">{paramValueToRaw(p.value) || "—"}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

// Low-code view: render the stored AST in a read-only LowcodeBuilder (the
// structured IF/THEN condition rows + joins), plus the group-by and the
// compiled SQL that actually runs. Ported from dqlake's `LowcodeBody`
// (bindings/RuleConfigCard) so a low-code rule surfaces faithfully in Apply
// Rules → rule logic instead of only showing raw SQL text.
function LowcodeLogicBody({ registryRule }: { registryRule: RegistryRuleOut }) {
  const { t } = useTranslation();
  const body = (registryRule.definition.body ?? {}) as Record<string, unknown>;
  const ast = body.lowcode_ast;
  const groupBy = typeof body.group_by === "string" ? body.group_by : "";
  const declaredColumns: LowcodeColumnRef[] = (registryRule.definition.slots ?? []).map((s) => ({
    name: s.name,
    family: slotFamilyToLowcode(s.family),
  }));

  if (!isV2Ast(ast)) {
    // No stored AST (e.g. legacy/hand-crafted lowcode body) — show unavailable
    // rather than leaking raw compiled SQL to the Apply Rules view.
    return <p className="text-xs italic text-muted-foreground">{t("monitoredTables.ruleLogicUnavailable")}</p>;
  }

  return (
    <div className="space-y-3">
      <LowcodeBuilder
        ast={ast}
        onChange={() => {}}
        declaredColumns={declaredColumns}
        readOnly
        hasGroupBy={groupBy.trim().length > 0}
      />
      {ast.joins.length > 0 && (
        <JoinsBuilder ast={ast} onChange={() => {}} declaredColumns={declaredColumns} readOnly />
      )}
      {groupBy && (
        <div className="space-y-1">
          <div className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
            {t("rulesRegistry.lowcodeGroupByLabel")}
          </div>
          <GroupByField
            value={groupBy}
            onChange={() => {}}
            declaredColumns={declaredColumns.filter((c) => !c.name.includes("."))}
            disabled
            showLabel={false}
          />
        </div>
      )}
    </div>
  );
}

// Read-only polarity indicator — the same PASS/FAIL pill used in the rule
// editor, shown disabled here so the rule-logic disclosure faithfully mirrors
// whether a TRUE predicate means the row passed or failed. Rules with no
// polarity (dqx_native checks that don't carry one) render nothing.
function PolarityLine({ registryRule }: { registryRule: RegistryRuleOut }) {
  const { t } = useTranslation();
  const polarity = registryRule.polarity;
  if (polarity !== "pass" && polarity !== "fail") return null;
  return (
    <div className="flex flex-wrap items-center gap-2">
      <span className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
        {t("rulesRegistry.thenTheRow")}
      </span>
      <PredicatePolaritySwitch value={polarity} onChange={() => {}} disabled />
    </div>
  );
}

// Exported so the Marketplace preview can render the read-only rule body
// directly (function/SQL/low-code + polarity pill) inside its own animated
// accordion, rather than nesting the toggle-owning RuleLogicDisclosure.
export function RuleLogicBody({
  registryRule,
  hideParameters = false,
}: {
  registryRule: RegistryRuleOut;
  hideParameters?: boolean;
}) {
  const { t } = useTranslation();
  const body = (registryRule.definition.body ?? {}) as Record<string, unknown>;
  const fn = typeof body.function === "string" ? body.function : undefined;
  const sql = typeof body.sql_query === "string" ? body.sql_query : undefined;
  const predicate = typeof body.predicate === "string" ? body.predicate : undefined;
  const parameters = registryRule.definition.parameters ?? [];

  // Resolve friendly label for the check function name. React Query caches
  // the result so this call does not issue a network request per card.
  const { data: fnData } = useListCheckFunctions();
  const fnLabel = fn
    ? (fnData?.data?.functions ?? []).find((f) => f.name === fn)?.label ?? fn
    : undefined;

  if (registryRule.mode === "lowcode") {
    return (
      <div className="space-y-3">
        <LowcodeLogicBody registryRule={registryRule} />
        <PolarityLine registryRule={registryRule} />
      </div>
    );
  }

  if (!fn && !sql && !predicate) {
    return (
      <div className="space-y-3">
        <p className="text-xs italic text-muted-foreground">{t("monitoredTables.ruleLogicUnavailable")}</p>
        <PolarityLine registryRule={registryRule} />
      </div>
    );
  }

  // For DQX-native (function-based) checks, show just the friendly function
  // label — no args JSON dump; parameters are rendered separately by
  // RuleParametersView below. For SQL/predicate rules, show the user-authored
  // SQL (item 27) so the actual logic is visible in the disclosure, falling
  // back to a neutral label only when no SQL body is stored.
  const sqlBody = sql ?? predicate;
  const text = fn ? (fnLabel ?? fn) : (sqlBody ?? t("monitoredTables.ruleLogicCustomSql"));

  return (
    <div className="space-y-3">
      <pre className="font-mono text-xs whitespace-pre-wrap rounded bg-muted/40 p-3 overflow-x-auto">
        {text}
      </pre>
      {/* Non-column parameters only apply to DQX-native (function-based)
          checks — SQL/predicate rules have no declared `parameters`. */}
      {fn && !hideParameters && <RuleParametersView parameters={parameters} />}
      <PolarityLine registryRule={registryRule} />
    </div>
  );
}

// Inline outcome of checking a row filter against the table (issue #1823).
// Only the Spark error class and the task runner's hint are shown — never
// warehouse text, which can quote the filter's literals.
function RowFilterValidationMessage({ validation }: { validation: RuleRowFilterValidation }) {
  const { t } = useTranslation();
  if (validation.status === "pending") {
    return (
      <p className="text-[11px] text-muted-foreground flex items-center gap-1" aria-live="polite">
        <Loader2 className="h-3 w-3 animate-spin shrink-0" aria-hidden />
        {t("monitoredTables.rowFilterChecking")}
      </p>
    );
  }
  if (validation.status === "valid") {
    return (
      <p className="text-[11px] text-muted-foreground flex items-center gap-1" aria-live="polite">
        <Check className="h-3 w-3 text-emerald-600 dark:text-emerald-400 shrink-0" aria-hidden />
        {t("monitoredTables.rowFilterValid")}
      </p>
    );
  }
  if (validation.status === "invalid") {
    const message =
      validation.reason === "unsafe_sql"
        ? t("monitoredTables.rowFilterUnsafe")
        : validation.reason === "unbalanced_parentheses"
          ? t("monitoredTables.rowFilterUnbalancedParentheses")
          : validation.inherited
            ? t("monitoredTables.rowFilterInheritedInvalid", { errorClass: validation.errorClass })
            : t("monitoredTables.rowFilterInvalid", { errorClass: validation.errorClass });
    const hint = rowFilterHintText(t, validation.errorClass, validation.hint);
    return (
      <div role="alert" className="text-[11px] text-red-600 dark:text-red-400 space-y-0.5">
        <p className="flex items-start gap-1">
          <AlertTriangle className="h-3 w-3 mt-0.5 shrink-0" aria-hidden />
          <span>{message}</span>
        </p>
        {hint && <p className="pl-4">{t("monitoredTables.rowFilterHint", { hint })}</p>}
      </div>
    );
  }
  const message =
    validation.status === "unverified"
      ? validation.reason === "unresolved_placeholder"
        ? t("monitoredTables.rowFilterUnresolvedPlaceholder")
        : t("monitoredTables.rowFilterTableUnavailable")
      : t("monitoredTables.rowFilterCheckUnavailable");
  return (
    <p className="text-[11px] text-amber-700 dark:text-amber-400 flex items-start gap-1" aria-live="polite">
      <AlertTriangle className="h-3 w-3 mt-0.5 shrink-0" aria-hidden />
      <span>{message}</span>
    </p>
  );
}

// Exported so the AddRulesDialog map step can render the exact same
// disclosure (name, chevron, read-only rule body) for a not-yet-applied
// rule, instead of re-implementing its own "view rule logic" affordance —
// see AddRulesDialog.tsx's mapping step.
export function RuleLogicDisclosure({
  open,
  onToggle,
  registryRule,
  filter,
}: {
  open: boolean;
  onToggle: () => void;
  registryRule: RegistryRuleOut | undefined;
  filter?: {
    id: string;
    value: string;
    onChange: (value: string) => void;
    disabled?: boolean;
    /** Result of checking the effective filter against the table, when it changed. */
    validation?: RuleRowFilterValidation;
    /** The table's real columns, offered as completions in the filter editor. */
    tableColumns?: PredicateEditorTableColumn[];
  };
}) {
  const { t } = useTranslation();
  const filterSlots = registryRule?.definition.slots ?? [];
  return (
    <div className="rounded border">
      <button
        type="button"
        onClick={onToggle}
        className="w-full flex items-center gap-2 px-3 py-2 text-xs font-medium text-left hover:bg-muted/40 transition-colors"
        aria-expanded={open}
      >
        <ChevronDown
          className={cn("h-3.5 w-3.5 text-muted-foreground transition-transform shrink-0", open && "rotate-180")}
          aria-hidden
        />
        <span>{t("monitoredTables.ruleLogicLabel")}</span>
      </button>
      <div
        className={cn(
          "grid transition-[grid-template-rows] duration-200 ease-out",
          open ? "grid-rows-[1fr]" : "grid-rows-[0fr]",
        )}
      >
        <div className="overflow-hidden">
          <div className="px-3 pb-3 border-t pt-3 space-y-3">
            {registryRule ? (
              <RuleLogicBody registryRule={registryRule} hideParameters />
            ) : (
              <p className="text-xs italic text-muted-foreground">{t("monitoredTables.ruleLogicUnavailable")}</p>
            )}
            {filter && (
              <div id={filter.id} className="space-y-1">
                <div className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
                  {t("monitoredTables.applyRowFilterLabel")}
                </div>
                {/* The same SQL editor the rule form uses: highlighting, `{{slot}}`
                    completion from the rule, and bare-name completion from the
                    table's own columns (issue #1823). */}
                <div className={cn(filter.validation?.status === "invalid" && "rounded-md ring-1 ring-red-400")}>
                  <PredicateEditor
                    value={filter.value}
                    onChange={filter.onChange}
                    declaredColumns={filterSlots}
                    tableColumns={filter.tableColumns}
                    placeholder={
                      registryRule?.definition?.filter?.trim() || t("monitoredTables.applyRowFilterPlaceholder")
                    }
                    disabled={filter.disabled}
                    ariaLabel={t("monitoredTables.applyRowFilterLabel")}
                    autoHeight
                  />
                </div>
                {filter.validation && <RowFilterValidationMessage validation={filter.validation} />}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Version-pin dropdown badge
// ---------------------------------------------------------------------------

// Ported from `MemberVersionPin` (data-products) — the applied-rule pin used
// to only offer "Latest" and "v<current> (pinned)", making v1/v2 of a rule
// that's since reached v3 unreachable even though `dq_rule_versions` stores
// every published snapshot and the materializer already resolves any
// `pinned_version` via `RegistryService.get_version` (see
// `apply_rules_service.py`/`materializer.py` — no backend change needed).
// This now lists the rule's FULL published history: "Follow latest (vN)"
// plus every version vN..v1 descending, with an amber stale indicator when
// pinned < latest — matching `MemberVersionPin`'s visual language.
function VersionPinDropdown({
  ruleId,
  latestVersion,
  pinnedVersion,
  onPinChange,
  readonly,
}: {
  ruleId: string;
  /** The registry rule's current published version — what "Follow latest" resolves to. */
  latestVersion: number;
  /** `null` = follow latest; a number = pinned to that published version. */
  pinnedVersion: number | null;
  onPinChange: (version: number | null) => void;
  readonly: boolean;
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  // "Pinned (vN)" / "Latest (vN)" — matches MemberVersionPin's composition
  // (P24 item 17); the version now lives inside the label itself instead of
  // a separate "vN · " prefix, so there is only one place formatting it.
  const label =
    pinnedVersion !== null
      ? t("monitoredTables.pinnedBadge", { version: pinnedVersion })
      : t("monitoredTables.latestBadge", { version: latestVersion });

  // Fetch the rule's full version history lazily, only once the dropdown is
  // opened (not on every card render) — `enabled: open` plus React Query's
  // default caching means this fires once per rule per session, not once
  // per card mount, avoiding an N-request fan-out across a table with many
  // applied rules (P24 fix).
  const {
    data: versions,
    isLoading,
    isError,
    refetch,
  } = useListRegistryRuleVersions(ruleId, {
    query: { enabled: open, ...selector<RegistryRuleVersionOut[]>().query },
  });
  const menu = buildVersionPinMenuModel((versions ?? []).map((v) => v.version), pinnedVersion, latestVersion);
  // `menu.stale` is the same formula as the standalone `stale` this file used
  // to compute locally — use the menu model's copy so there is exactly one
  // source of truth (P24 rider b).
  const stale = menu.stale;

  const badgeInner = (
    // FIXED width (not min-width) — regardless of "v1" vs "v12" or
    // "Latest" vs "Pinned", this badge never reflows the card header or
    // shifts the severity badge next to it (item 22). The stale icon is
    // shrink-0 so the label still end-truncates instead of pushing it out.
    <Badge
      variant="outline"
      className={cn(
        "font-mono text-[10px] w-full justify-start gap-1",
        !readonly && "cursor-pointer hover:bg-muted/60",
      )}
    >
      <span className="truncate">{label}</span>
      {stale && <AlertTriangle className="h-3 w-3 text-amber-500 shrink-0" aria-hidden />}
      {!readonly && <span className="shrink-0" aria-hidden>&#x25BE;</span>}
    </Badge>
  );

  const badge = stale ? (
    <Tooltip>
      <TooltipTrigger asChild>
        <span className="inline-flex w-full">{badgeInner}</span>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-xs">
        {t("monitoredTables.pinStaleTooltip", { latest: latestVersion, pinned: pinnedVersion })}
      </TooltipContent>
    </Tooltip>
  ) : (
    badgeInner
  );

  if (readonly) {
    return <div className="inline-flex items-center justify-center w-[104px] shrink-0">{badge}</div>;
  }

  return (
    <div className="inline-flex items-center justify-center w-[104px] shrink-0">
      <DropdownMenu open={open} onOpenChange={setOpen}>
        <DropdownMenuTrigger asChild>
          <button type="button" onClick={(e) => e.stopPropagation()} className="w-full focus:outline-none">
            {badge}
          </button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" onClick={(e) => e.stopPropagation()}>
          <DropdownMenuItem onClick={() => onPinChange(null)} className="gap-2">
            {menu.followLatestChecked ? <Check className="h-3.5 w-3.5" /> : <span className="inline-block w-3.5" />}
            <span>{t("monitoredTables.pinFollowLatestVersioned", { version: menu.latestVersion })}</span>
          </DropdownMenuItem>
          <DropdownMenuSeparator />
          {isLoading ? (
            <DropdownMenuItem disabled className="gap-2">
              <Loader2 className="h-3.5 w-3.5 animate-spin" />
              <span>{t("monitoredTables.pinVersionsLoading")}</span>
            </DropdownMenuItem>
          ) : isError ? (
            // Fetch failure previously rendered as a silent empty menu below
            // "Follow latest" — no signal the history didn't load and no way
            // to retry (P24 pin-fix review, rider a).
            <DropdownMenuItem
              variant="destructive"
              className="gap-2"
              onSelect={(e) => {
                e.preventDefault();
                void refetch();
              }}
            >
              <RotateCcw className="h-3.5 w-3.5" />
              <span>{t("monitoredTables.pinVersionsLoadFailed")}</span>
            </DropdownMenuItem>
          ) : (
            menu.entries.map((entry) => (
              <DropdownMenuItem key={entry.version} onClick={() => onPinChange(entry.version)} className="gap-2">
                {entry.checked ? <Check className="h-3.5 w-3.5" /> : <span className="inline-block w-3.5" />}
                <span className="font-mono">{t("monitoredTables.pinVersionMenuItem", { version: entry.version })}</span>
              </DropdownMenuItem>
            ))
          )}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Severity override dropdown badge
// ---------------------------------------------------------------------------

function SeverityDropdown({
  severity,
  ruleSeverity,
  severityValues,
  labelDefinitions,
  onSeverityChange,
  readonly,
}: {
  /** Effective severity — `rule.severity_override ?? ruleSeverity`, resolved
   *  by the caller. Always shown as-is: the badge never falls back to a
   *  "no override" placeholder string, matching dqlake's effective-severity
   *  badge. */
  severity: string;
  ruleSeverity: string;
  severityValues: string[];
  labelDefinitions: LabelDefinition[];
  onSeverityChange: (value: string) => void;
  readonly: boolean;
}) {
  const { t } = useTranslation();
  const isOverridden = severity !== ruleSeverity && Boolean(severity);
  // A genuinely-unset severity (no rule-level default AND no override) used
  // to render as a bare colored dot with no text next to it — indecipherable
  // in the UI. Fall back to a localized "None" label, and skip the dot
  // entirely in that case (there's no color to represent), matching
  // `SeverityBadge`'s read-only rendering elsewhere.
  const label = severity || t("monitoredTables.severityNoneLabel");
  const color = colorFor(labelDefinitions, RESERVED_SEVERITY_KEY, severity);

  const dot = severity ? (
    <span
      className="inline-block w-2 h-2 rounded-full shrink-0"
      style={{ background: color ?? "#888" }}
      aria-hidden
    />
  ) : null;

  if (readonly) {
    return (
      // Same FIXED-width treatment as the version-pin badge, sized to fit
      // the longest severity label (e.g. "Critical") plus the override
      // marker — keeps both badges aligned regardless of content (item 22).
      <div className="inline-flex items-center justify-center w-[104px] shrink-0">
        <Badge
          variant="outline"
          className={cn("text-[10px] gap-1.5 w-full justify-start truncate", !severity && "text-muted-foreground")}
        >
          {dot}
          {label}
          {isOverridden && <span className="text-muted-foreground ml-0.5">*</span>}
        </Badge>
      </div>
    );
  }

  return (
    <div className="inline-flex items-center justify-center w-[104px] shrink-0">
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <button type="button" onClick={(e) => e.stopPropagation()} className="w-full focus:outline-none">
            <Badge variant="outline" className="text-[10px] w-full justify-start truncate cursor-pointer hover:bg-muted/60 gap-1.5">
              {dot}
              {label}
              {isOverridden && <span className="text-muted-foreground ml-0.5">*</span>} &#x25BE;
            </Badge>
          </button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" onClick={(e) => e.stopPropagation()}>
          {severityValues.map((v) => (
            <DropdownMenuItem
              key={v}
              // Selecting the rule's own default severity clears the
              // override (the "none" sentinel handleSeverityChange already
              // maps to `severity_override: null`) instead of writing the
              // default value back as an explicit override — matching
              // dqlake's `onSeverityChange(isDefault ? null : s.id)`.
              onClick={() => onSeverityChange(v === ruleSeverity ? "none" : v)}
              className="gap-2 py-1.5"
            >
              {severity === v ? <Check className="h-3.5 w-3.5" /> : <span className="inline-block w-3.5" />}
              <span
                className="inline-block w-2 h-2 rounded-full shrink-0"
                style={{ background: colorFor(labelDefinitions, RESERVED_SEVERITY_KEY, v) ?? "#888" }}
              />
              <span>{v}</span>
              {v === ruleSeverity && (
                <span className="text-muted-foreground text-xs">{t("monitoredTables.defaultLabel")}</span>
              )}
            </DropdownMenuItem>
          ))}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Main card
// ---------------------------------------------------------------------------
//
// "Add mapping group" flow: MappingChips renders the in-progress group's
// placeholder chips inline in each slot row itself (see its `pendingValues`
// prop) — there's no separate form/dialog component here. This card only
// owns the `pendingGroup` draft state: `null` means no flow is active;
// `{}` (or partially filled) means one is in progress. `onPendingSelect`
// below folds a newly-picked slot value into the draft and, once every
// slot has a value, stages the completed group via `onAddMapping` and
// clears the draft — MappingChips just re-renders from the (now real)
// `columnMapping` prop at that point.

interface RuleConfigCardProps {
  /** Merged display rule for this rule_id — see `mergeRuleRowGroup`: its
   *  `column_mapping` is the concatenation of every underlying applied-rule
   *  row's mapping group for this rule_id. */
  rule: AppliedRuleOut;
  registryRule: RegistryRuleOut | undefined;
  labelDefinitions: LabelDefinition[];
  severityValues: string[];
  canEdit: boolean;
  busy: boolean;
  /** `null` = follow latest; a number = pin to that published version. */
  onPinChange: (version: number | null) => void;
  onSeverityChange: (value: string) => void;
  /** Per-rule minimum % of rows that must pass. `null` = no per-rule
   *  threshold. Pure local `stagedRows` mutation. */
  onPassThresholdChange: (value: number | null) => void;
  /** Per-column threshold override from the by-rule lens. Called when the user
   *  edits an individual column's threshold inside the Mixed pill popover. */
  onColumnThresholdChange?: (column: string, value: number | null) => void;
  /** Resolved default threshold for the pill placeholder: registry-rule
   *  default ?? admin default. Computed by ApplyRulesTab per-rule. */
  resolvedDefaultThreshold: number;
  onRemove: () => void;
  onJumpToColumn?: (colName: string) => void;
  /** Removes the mapping group (and its owning staged row) at this
   *  combined-mapping index — a pure local `stagedRows` mutation (P16-F). */
  onRemoveMapping?: (groupIdx: number) => void;
  /** Reassigns one slot's column within one mapping group — a pure local
   *  `stagedRows` mutation. Wired straight through to `MappingChips`'
   *  `onChangeGroup`, making every chip clickable/editable. */
  onChangeMapping?: (groupIdx: number, slotName: string, colName: string) => void;
  /** Appends *group* as a brand-new mapping group for this rule (the
   *  "+ Apply to another column" flow) — a pure local `stagedRows`
   *  mutation, or fills in the rule's still-empty first group when it was
   *  staged without one yet. */
  onAddMapping: (group: Record<string, string>) => void;
  /** The table's real columns, threaded down to the inline mapping form's
   *  and editable chips' column pickers. */
  columns: ColumnOut[];
  /** Controlled open state — the by-rule lens owns a single `openRuleId`
   *  (single-open accordion, item 26), so exactly one card is expanded at a
   *  time and opening one closes the others. */
  isOpen: boolean;
  /** Toggle the card's open state. Header click and chevron both call this;
   *  nested interactive controls stopPropagation so they don't toggle. */
  onToggle: () => void;
  /** Optional expand override — set by the by-column lens's "jump to rule"
   *  action, or right after a fresh "Add rules" apply. Drives the
   *  "start the first mapping group" flow so a freshly-staged rule lands on
   *  its column picker; the open state itself is now controlled via
   *  `isOpen`/`onToggle`. */
  forceOpen?: boolean;
  /** When a rule is staged from the by-column "+ Add rule" flow but still
   *  needs slot mapping in the by-rule lens, pre-select this column in the
   *  first matching slot instead of starting from a blank picker. */
  mappingPrefillColumn?: ColumnRef | null;
  /** Applied governed tags per column for the table, keyed by column name.
   *  From `useGetTableTags`. When provided, matched governed tag chips are
   *  shown alongside each column chip in the mapping display. */
  columnTags?: Record<string, string[]>;
  /** When false, the ThresholdPill is hidden (feature disabled by admin). */
  thresholdEnabled?: boolean;
  /** Per-table population override. Empty inherits the rule's default filter. */
  onRowFilterChange?: (value: string) => void;
  /** Result of checking this rule's changed row filter against the table; absent when unchanged. */
  rowFilterValidation?: RuleRowFilterValidation;
  /** Per-mapping-group apply-time parameter values. */
  onParameterValuesChange?: (groupIdx: number, values: Record<string, unknown>) => void;
}

export function RuleConfigCard({
  rule,
  registryRule,
  labelDefinitions,
  severityValues,
  canEdit,
  busy,
  onPinChange,
  onSeverityChange,
  onPassThresholdChange,
  onColumnThresholdChange,
  resolvedDefaultThreshold,
  onRemove,
  onJumpToColumn,
  onRemoveMapping,
  onChangeMapping,
  onAddMapping,
  columns,
  isOpen,
  onToggle,
  forceOpen,
  mappingPrefillColumn = null,
  columnTags,
  thresholdEnabled = true,
  onRowFilterChange,
  rowFilterValidation,
  onParameterValuesChange,
}: RuleConfigCardProps) {
  const { t } = useTranslation();
  const [logicOpen, setLogicOpen] = useState(false);
  // A filter that can't run on this table blocks Submit; reveal it so the
  // inline error is in view rather than hidden in the collapsed disclosure.
  const rowFilterInvalid = rowFilterValidation?.status === "invalid";
  useEffect(() => {
    if (rowFilterInvalid) setLogicOpen(true);
  }, [rowFilterInvalid]);
  const tableColumns = useMemo(() => (columns ?? []).map((c) => ({ name: c.name, type: c.type_name })), [columns]);
  // `null` = no "add mapping group" flow in progress; an object (possibly
  // `{}`) = one is, with the values picked so far keyed by slot name. See
  // the comment above the component for how this drives `MappingChips`.
  const [pendingGroup, setPendingGroup] = useState<Record<string, string> | null>(null);

  const dimension = rule.rule_dimension || "";
  const description = registryRule ? getTag(registryRule, RESERVED_DESCRIPTION_KEY) : "";
  const ruleSeverity = rule.rule_severity || "";
  // Parse slot_tags from the registry rule's user_metadata once. Handles both
  // object and JSON-string shapes — `slotTagsFromUserMetadata` is defensive.
  const slotTags = slotTagsFromUserMetadata(registryRule?.user_metadata as Record<string, unknown> | undefined);
  const effectiveSeverity = rule.severity_override ?? ruleSeverity;
  const slots = registryRule?.definition.slots ?? [];
  const parameters = registryRule?.definition.parameters ?? [];
  const bindAllParameters = bindsEveryParameter(registryRule?.mode);
  const overridableParameters = overridableParametersFromUserMetadata(
    registryRule?.user_metadata as Record<string, unknown> | undefined,
    parameters,
  );
  // Pass live columns so missing / type-mismatched mappings count as
  // needs-attention alongside incomplete slot fills (schema-drift P0).
  const status = computeStatus(rule, slots, columns ?? [], parameters, bindAllParameters, overridableParameters);
  const incomplete = status.kind === "incomplete";
  const hasDrift =
    status.drift.missingCount > 0 || status.drift.typeMismatchCount > 0;
  const needsAttention = incomplete || hasDrift;
  const latestVersion = registryRule?.version ?? 1;
  const groupCount = (rule.column_mapping ?? []).length;
  const needsFirstMapping = slots.length > 0 && groupCount === 0;

  // The by-column lens's "jump to rule" action, and a freshly-staged rule
  // right after "Add rules", re-render this card with forceOpen=true (see
  // monitored-tables.$bindingId.tsx). The parent already opens the card by
  // pointing `openRuleId` at it; this effect only handles the extra step of
  // starting the "add mapping group" flow when the rule has no mapping groups
  // yet, so the user lands directly on the first slot's column picker instead
  // of needing an extra click on "+ Apply to another column". When the add
  // originated from a by-column CTA, seed the picker with that column.
  useEffect(() => {
    if (!forceOpen || !needsFirstMapping) return;
    if (mappingPrefillColumn && slots.length > 0) {
      const slotName = pickSlotForColumn(slots, mappingPrefillColumn.family);
      if (slotName) {
        setPendingGroup({ [slotName]: mappingPrefillColumn.name });
        return;
      }
    }
    setPendingGroup({});
  }, [forceOpen, needsFirstMapping, mappingPrefillColumn, slots]);

  // Folds a newly-picked slot value into the in-progress group. Once every
  // slot has a value the group is complete: stage it via `onAddMapping`
  // (pure local `stagedRows` mutation, no network call) and end the flow —
  // `MappingChips` picks the new group up from the real `columnMapping`
  // prop on the next render.
  //
  // Deliberately reads `pendingGroup` from the closure rather than using
  // `setPendingGroup`'s updater-function form: React 18 Strict Mode
  // double-invokes updater functions in development to catch impurities,
  // which would call the `onAddMapping` side effect twice.
  const handlePendingSelect = (slotName: string, colName: string) => {
    const next = { ...(pendingGroup ?? {}), [slotName]: colName };
    const complete = slots.every((slot) => Boolean(next[slot.name]));
    if (complete) {
      onAddMapping(next);
      setPendingGroup(null);
    } else {
      setPendingGroup(next);
    }
  };

  return (
    <div
      id={`rule-card-${rule.rule_id}`}
      className={cn(
        "rounded-lg border mb-2 transition-colors overflow-hidden",
        needsAttention && "border-l-yellow-500 border-l-[3px]",
        isOpen && "bg-card",
      )}
    >
      {/* The whole header row toggles the card, not just the name button:
          clicks on its padding and the gaps between the controls used to do
          nothing. Clicks on the controls themselves (buttons, links, inputs)
          and inside their portaled popovers/menus are left alone. */}
      <div
        className="flex items-center gap-3 px-4 py-3 hover:bg-muted/40"
        onClick={(e) => {
          if (!e.currentTarget.contains(e.target as Node)) return;
          if ((e.target as Element).closest("button, a, input, select, textarea, [role='menuitem']")) return;
          onToggle();
        }}
      >
        <button
          type="button"
          onClick={onToggle}
          className="flex items-center gap-3 flex-1 min-w-0 text-left"
          aria-expanded={isOpen}
        >
          {needsAttention && <span className="h-2.5 w-2.5 rounded-full bg-yellow-500 shrink-0" aria-hidden />}

          <div className="min-w-0 flex-1">
            {/* Name + dimension tag together on the LEFT, one line;
                description in italics below (item 33 — the tag sits
                adjacent to the name instead of pinned to the row's right
                edge, since rules are the bottom of the tagging hierarchy
                and the dimension reads as part of identifying the rule). */}
            <div className="flex items-center gap-2 min-w-0">
              <Link
                to="/registry-rules/$ruleId"
                params={{ ruleId: rule.rule_id }}
                target="_blank"
                onClick={(e) => e.stopPropagation()}
                className="font-semibold text-sm leading-snug hover:underline focus:underline focus:outline-none truncate min-w-0"
              >
                {rule.rule_name || rule.rule_id}
              </Link>
              {dimension && (
                <span className="shrink-0">
                  <TagBadge
                    label={dimension}
                    color={colorFor(labelDefinitions, RESERVED_DIMENSION_KEY, dimension)}
                  />
                </span>
              )}
              {/* Rule-type / source tag intentionally omitted in the by-rule
                  apply lens — the rule's origin (UI/import/AI) isn't relevant
                  when mapping it to a table's columns, and the chip added
                  visual noise beside the name + dimension. */}
            </div>
            {description && (
              <div className="text-xs italic text-muted-foreground truncate max-w-[560px] leading-snug">
                {description}
              </div>
            )}
            {incomplete && (
              <div className="text-xs text-yellow-600 dark:text-yellow-500 leading-snug mt-0.5">
                &#x26A0;{" "}
                {t("monitoredTables.incompleteMappingStatus", {
                  incomplete: status.incompleteGroupCount,
                  count: status.totalGroupCount,
                })}
              </div>
            )}
            {hasDrift && (
              <div className="text-xs text-yellow-600 dark:text-yellow-500 leading-snug mt-0.5">
                &#x26A0;{" "}
                {status.drift.missingCount > 0 && status.drift.typeMismatchCount > 0
                  ? t("monitoredTables.schemaDriftRuleStatusBoth", {
                      missing: status.drift.missingCount,
                      mismatch: status.drift.typeMismatchCount,
                    })
                  : status.drift.missingCount > 0
                    ? t("monitoredTables.schemaDriftRuleStatusMissing", {
                        count: status.drift.missingCount,
                      })
                    : t("monitoredTables.schemaDriftRuleStatusMismatch", {
                        count: status.drift.typeMismatchCount,
                      })}
              </div>
            )}
          </div>
        </button>

        {/* Version + severity tags — FIXED equal widths (see the two
            dropdown components above) so neither reflows with content, a
            small gap between them (closer together) and an extra left
            margin shifting the pair slightly right, away from the name
            column (item 22). */}
        <div className="flex items-center gap-1 shrink-0 ml-2">
          {busy ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin text-muted-foreground" />
          ) : (
            <>
              <VersionPinDropdown
                ruleId={rule.rule_id}
                latestVersion={latestVersion}
                pinnedVersion={rule.pinned_version ?? null}
                onPinChange={onPinChange}
                readonly={!canEdit}
              />
              <SeverityDropdown
                severity={effectiveSeverity}
                ruleSeverity={ruleSeverity}
                severityValues={severityValues}
                labelDefinitions={labelDefinitions}
                onSeverityChange={onSeverityChange}
                readonly={!canEdit}
              />
              {thresholdEnabled && (() => {
                const effectiveRuleThreshold = rule.pass_threshold ?? resolvedDefaultThreshold;
                const columnOverrides = Object.values(rule.column_pass_thresholds ?? {});
                const usedColumns = getUsedColumnsForRule(rule);
                // "Mixed" only makes sense with 2+ mapped columns whose per-column
                // overrides diverge. A single-column rule has exactly one check,
                // so its lone column override IS the rule's effective threshold —
                // never "Mixed".
                const mixed = usedColumns.length >= 2 && columnOverrides.some((v) => v !== effectiveRuleThreshold);
                const columnEntries = usedColumns.map((name) => ({
                  name,
                  value: rule.column_pass_thresholds?.[name] ?? null,
                }));
                // For a single-column rule, collapse the per-column override into
                // the rule-level pill: show that column's override as the value,
                // and (when a by-column override already exists) route edits back
                // to it so we don't create a divergent rule-level value the
                // materializer would ignore (column override wins there).
                const singleColumn = usedColumns.length === 1 ? usedColumns[0] : null;
                const singleColumnOverride = singleColumn
                  ? (rule.column_pass_thresholds?.[singleColumn] ?? null)
                  : null;
                const pillValue = singleColumn
                  ? (singleColumnOverride ?? rule.pass_threshold ?? null)
                  : (rule.pass_threshold ?? null);
                const pillOnChange =
                  singleColumn && singleColumnOverride !== null && onColumnThresholdChange
                    ? (v: number | null) => onColumnThresholdChange(singleColumn, v)
                    : onPassThresholdChange;
                return (
                  <ThresholdPill
                    value={pillValue}
                    effectiveDefault={resolvedDefaultThreshold}
                    onChange={pillOnChange}
                    readonly={!canEdit}
                    mixed={mixed}
                    columns={columnEntries}
                    columnEffectiveDefault={effectiveRuleThreshold}
                    onColumnChange={onColumnThresholdChange}
                  />
                );
              })()}
            </>
          )}
        </div>

        {canEdit && !busy && (
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button
                type="button"
                onClick={(e) => e.stopPropagation()}
                className="shrink-0 focus:outline-none text-muted-foreground hover:text-foreground"
                aria-label={t("monitoredTables.moreOptionsLabel")}
              >
                <MoreVertical className="h-4 w-4" />
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" onClick={(e) => e.stopPropagation()}>
              {/* "Run this rule" removed from the by-rule apply lens (item 36):
                  running a single rule belongs to the header Run action, not
                  this per-rule mapping menu. */}
              <DropdownMenuItem variant="destructive" className="gap-2" onClick={onRemove}>
                {t("monitoredTables.deselectRuleMenuItem")}
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        )}

        <button
          type="button"
          onClick={onToggle}
          className="shrink-0 focus:outline-none"
          aria-label={isOpen ? t("monitoredTables.collapseLabel") : t("monitoredTables.expandLabel")}
        >
          <ChevronDown className={cn("h-4 w-4 text-muted-foreground transition-transform", isOpen && "rotate-180")} aria-hidden />
        </button>
      </div>

      <div
        className={cn(
          "grid transition-[grid-template-rows] duration-200 ease-out",
          isOpen ? "grid-rows-[1fr]" : "grid-rows-[0fr]",
        )}
      >
        <div className="overflow-hidden">
          <div className="border-t px-4 py-4 space-y-3">
            <RuleLogicDisclosure
              open={logicOpen}
              onToggle={() => setLogicOpen((p) => !p)}
              registryRule={registryRule}
              filter={
                onRowFilterChange
                  ? {
                      id: `row-filter-${rule.rule_id}`,
                      value: rule.row_filter ?? "",
                      onChange: onRowFilterChange,
                      disabled: !canEdit,
                      validation: shownRowFilterValidation(
                        rowFilterValidation,
                        rule.row_filter,
                        registryRule?.definition?.filter,
                      ),
                      tableColumns,
                    }
                  : undefined
              }
            />
            <MappingChips
              columnMapping={rule.column_mapping ?? []}
              slots={slots}
              columns={columns}
              onJumpToColumn={onJumpToColumn}
              onChangeGroup={canEdit ? onChangeMapping : undefined}
              onRemoveGroup={canEdit ? onRemoveMapping : undefined}
              onAddGroup={canEdit && pendingGroup === null ? () => setPendingGroup({}) : undefined}
              pendingValues={canEdit ? (pendingGroup ?? undefined) : undefined}
              onPendingSelect={canEdit ? handlePendingSelect : undefined}
              onCancelAdd={() => setPendingGroup(null)}
              slotTags={Object.keys(slotTags).length > 0 ? slotTags : undefined}
              columnTags={columnTags}
              parameters={parameters}
              storedParameterValues={rule.parameter_values}
              canEditParameters={canEdit && Boolean(onParameterValuesChange)}
              bindAllParameters={bindAllParameters}
              overridableParameters={overridableParameters}
              onParameterValuesChange={onParameterValuesChange}
            />
          </div>
        </div>
      </div>
    </div>
  );
}
