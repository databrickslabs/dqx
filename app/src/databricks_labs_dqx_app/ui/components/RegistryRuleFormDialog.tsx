import { useCallback, useEffect, useMemo, useRef, useState, type DragEvent, type ReactNode } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { AnimatePresence, motion, useReducedMotion } from "motion/react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { RuleChangesPanel, type RuleChangesTarget } from "@/components/changes/RuleChangesDialog";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import { Badge } from "@/components/ui/badge";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from "@/components/ui/command";
import { Checkbox } from "@/components/ui/checkbox";
import { Separator } from "@/components/ui/separator";
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from "@/components/ui/tooltip";
import {
  AlertCircle,
  ArrowLeft,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Code2,
  ExternalLink,
  LineChart,
  FlaskConical,
  History as HistoryIcon,
  Info,
  Loader2,
  Save,
  Send,
  Shield,
  SlidersHorizontal,
  Sparkles,
  Wrench,
  X,
} from "lucide-react";
import { useApprovalsMode } from "@/hooks/use-approvals-mode";
import { LabelsEditor } from "@/components/Labels";
import { addMissingRequiredTags, missingRequiredTags, seedTagDefaults } from "@/lib/rule-tag-defaults";
import { HelpTooltip } from "@/components/HelpTooltip";
import { TagPicker } from "@/components/apply-rules/TagPicker";
import { PermissionsTab, type OwnerGrantIntent } from "@/components/permissions/PermissionsTab";
import { RuleResultsTab } from "@/components/registry-rules/RuleResultsTab";
import { RESULTS_QUERY_OPTIONS } from "@/lib/results-invalidation";
import { ruleResultsState } from "@/lib/results-display";
import { PredicatePolaritySwitch } from "@/components/rules/PredicatePolaritySwitch";
import { GranularitySwitch, GranularityTag } from "@/components/rules/GranularitySwitch";
import { PredicateEditorExplainer } from "@/components/rules/PredicateEditorExplainer";
import { PredicateEditor } from "@/components/rules/PredicateEditor";
import { findUnknownRefs } from "@/lib/columnRefs";
import {
  RuleFilterAnalysisWarning,
  ruleFilterAnalysisKey,
  ruleFilterBlockingReason,
} from "@/components/rules/RuleFilterAnalysisWarning";
import { useRuleFilterAnalysis } from "@/hooks/use-rule-filter-analysis";
import { AdvancedDisclosure } from "@/components/rules/AdvancedDisclosure";
import { CursorTooltip } from "@/components/rules/CursorTooltip";
import { ReferenceGrantPrompt } from "@/components/common/ReferenceGrantPrompt";
import { LowcodeBuilder } from "@/components/rules/lowcode/LowcodeBuilder";
import { FilterBuilder } from "@/components/rules/lowcode/FilterBuilder";
import { JoinsBuilder } from "@/components/rules/lowcode/JoinsBuilder";
import { JoinTablePickerModal } from "@/components/rules/lowcode/JoinTablePickerModal";
import { GroupByField } from "@/components/rules/lowcode/GroupByField";
import {
  isCustomSurfaceHop,
  ModeSwitchDialog,
  modeSwitchDirection,
  type ModeSwitchDirection,
} from "@/components/rules/lowcode/ModeSwitchDialog";
import { RuleTestPanel } from "@/components/rules/test/RuleTestPanel";
import { ParameterValueInput } from "@/components/rules/ParameterValueInput";
import { useJoinedColumns } from "@/hooks/useJoinedColumns";
import {
  bodyGranularity,
  buildSqlBody,
  compileAstToSql,
  compileLowcodeBody,
  lowcodeHasAdvancedShape,
  queryOmitsInputView,
  rowStrandedByRetype,
  slotFamilyToLowcode,
  splitTopLevelCommas,
  sqlCheckFunctionOf,
  sqlEditorShape,
  type RuleGranularity,
  type LowcodeColumnRef,
} from "@/lib/lowcodeCompile";
import { parseSqlToLowcode } from "@/lib/sqlToLowcode";
import { OPERATORS_BY_FAMILY, AI_OPS, type Family as LowcodeFamily } from "@/lib/lowcodeOperators";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import {
  collectAstColumnRefs,
  renameParamInAst,
  EMPTY_LOWCODE_AST,
  isV2Ast,
  renameColumnInAst,
  type AnyRow,
  type LowcodeAstV2,
} from "@/lib/lowcodeAst";
import { cn } from "@/lib/utils";
import { lifecycleActionClass } from "@/lib/lifecycle-action-styles";
import selector from "@/lib/selector";
import { stripSqlLineComments } from "@/lib/sqlComments";
import { mergeCarriedSlotsIntoSignature } from "@/lib/slotCarry";
import { useSubmitRegistryRuleWithRationale, type LabelDefinition } from "@/lib/api-custom";
import {
  useCreateRegistryRule,
  useUpdateRegistryRule,
  useGetRuleScore,
  useListMonitoredTables,
  useListCheckFunctions,
  useGetTableColumns,
  useAiGenerateRule,
  useAiSuggestField,
  useListGovernedTags,
  useSetObjectGrant,
  useRemoveObjectGrant,
  getListObjectGrantsQueryKey,
  type RegistryRuleOut,
  type RuleDefinition,
  type RuleSlot,
  type RuleSlotFamily as RuleSlotFamilyType,
  type RuleParameter,
  type CheckFunctionDef as ApiCheckFunctionDef,
  type CreateRegistryRuleIn,
  type UpdateRegistryRuleIn,
  type CreateRegistryRuleInAuthorKind,
  type AiGenerateRuleOut,
} from "@/lib/api";
import { useAiAvailability, aiUnavailableReason } from "@/hooks/use-ai-availability";
import { AI_BUTTON_BG, AI_BANNER_BG, AI_BANNER_BORDER, AI_GRADIENT_URL } from "@/lib/ai-style";
import {
  orderSeverityValuesForDisplay,
  colorFor,
  ColorDot,
  StatusBadge,
  ModifiedBadge,
  RuleVersionBadge,
  AuthorKindBadge,
  RuleSourceBadge,
  type LabelColorDefinition,
} from "@/components/RegistryRuleBadges";
import { formatDateShort } from "@/lib/format-utils";
import {
  COLUMN_PLACEHOLDER_CLASS,
  PARAM_PLACEHOLDER_CLASS,
  SQL_PARAMETER_TYPES,
  inferSqlParamType,
  isUnboundParameterValue,
  partitionPlaceholderSlots,
} from "@/lib/apply-time-params";
import {
  buildDqxCheckJson,
  COLUMN_KINDS,
  deriveSlotsAndParameters,
  explicitOverridableParametersFromUserMetadata,
  fnSupportsNegate,
  listColumnArgKey,
  nativeArguments,
  nativeArgumentsForTest,
  parseParamValue,
  paramValueToRaw,
  severityValueCriticality,
  slotTagsFromUserMetadata,
  userMetadataWithOverridableParameters,
  userMetadataWithSlotTags,
  type ParsedCheckDefinition,
} from "@/lib/registry-rule-conversion";
import { RegistryRuleFormJsonDialog } from "@/components/registry-rules/RegistryRuleFormJsonDialog";
import { SqlAiAssistMenu } from "@/components/rules/SqlAiAssistMenu";
import { useDefaultPassThreshold } from "@/hooks/use-default-pass-threshold";
import { usePassThresholdEnabled } from "@/hooks/use-pass-threshold-enabled";
import { computeMergeColumnsAutofill } from "@/lib/mergeColumnsAutofill";
import { AI_EXAMPLE_COUNT, pickAiExampleKey } from "@/lib/aiExamplePrompt";
import { DEFAULT_PAGE_TAB, type PageTab } from "@/lib/registry-rule-page-tab";

const RESERVED_NAME_KEY = "name";
const RESERVED_DESCRIPTION_KEY = "description";
const RESERVED_DIMENSION_KEY = "dimension";
const RESERVED_SEVERITY_KEY = "severity";
const RESERVED_PASS_THRESHOLD_KEY = "pass_threshold";

type RegistryMode = "dqx_native" | "lowcode" | "sql";

/** A condition-selector / change-type selection: the target authoring surface
 * plus, for a native check, the chosen function name; for a low-code choice, an
 * optional operator to seed the first condition row with, and (when the operator
 * was picked from a specific data-type group while the column was still "any")
 * the family to auto-assign to the anchor column. */
type DecisionPointChoice = {
  type: "lowcode" | "sql" | "native";
  fnName?: string;
  operator?: string;
  operatorFamily?: LowcodeFamily;
};
type Polarity = "pass" | "fail";

export type { PageTab };

// Mirrors the backend's `forbidden_statements` list verbatim — see
// `is_sql_query_safe()` in `src/databricks/labs/dqx/utils.py`, the source of
// truth. This is a client-side UX guard only (fast, no round-trip); the
// backend re-validates on save and is the actual security boundary. Keep
// this list in lock-step with the backend one — a mismatch lets the user
// save a draft here that then 422s server-side.
const SQL_DDL_DML_PATTERN =
  /\b(DELETE|INSERT|UPDATE|DROP|TRUNCATE|ALTER|CREATE|REPLACE|GRANT|REVOKE|MERGE|USE|REFRESH|ANALYZE|OPTIMIZE|ZORDER)\b/i;

function validateSqlPredicate(predicate: string, t: (key: string) => string): string | null {
  if (!predicate.trim()) return null;
  // Scan with comments removed (item 6): a leading `-- explanation` block (or
  // any hand-typed comment) is inert at runtime, so its prose must not trip the
  // keyword/semicolon guards. The stripper is quote-aware, so a `--`/`;` inside
  // a string literal still counts as live SQL. Mirrors the app-side gates.
  const scanned = stripSqlLineComments(predicate);
  if (scanned.includes(";")) return t("rulesCreateSql.querySemicolonError");
  if (SQL_DDL_DML_PATTERN.test(scanned)) return t("rulesCreateSql.queryProhibitedError");
  return null;
}


function apiFunctionsGrouped(functions: ApiCheckFunctionDef[], query: string) {
  const q = query.trim().toLowerCase();
  const matched = functions.filter((f) =>
    q === "" ? true : f.name.toLowerCase().includes(q) || (f.doc ?? "").toLowerCase().includes(q),
  );
  const byCategory = new Map<string, ApiCheckFunctionDef[]>();
  for (const fn of matched) {
    const cat = fn.category ?? "Other";
    if (!byCategory.has(cat)) byCategory.set(cat, []);
    byCategory.get(cat)!.push(fn);
  }
  return Array.from(byCategory.entries()).sort(([a], [b]) => {
    if (a === "Other") return 1;
    if (b === "Other") return -1;
    return a.localeCompare(b);
  });
}

/**
 * Curated shortlist of check labels shown in the cycling placeholder.
 * These are the friendly labels as generated by the backend's `_friendly_label`
 * for the named functions, plus the two Core pseudo-options. Confirmed to exist
 * in the registry: is_not_null, is_unique, is_in_range, regex_match,
 * is_in_list, is_not_null_and_not_empty, is_valid_date.
 * Order: high-frequency nullability/uniqueness first, then range/pattern/list,
 * then compound, then date, then the two low-code choices last.
 *
 * NOTE: these are matched against fn.label at runtime so the displayed text
 * always comes from the loaded check-functions list (localized labels are served
 * by the backend). The static array here is the ordered SELECTOR — the actual
 * label strings rendered come from the matched fn.label or the i18n keys below.
 */
const DECISION_POINT_SHORTLIST_FN_NAMES: readonly string[] = [
  "is_not_null",
  "is_unique",
  "is_in_range",
  "regex_match",
  "is_in_list",
  "is_not_null_and_not_empty",
  "is_valid_date",
  "is_not_null_and_is_in_list",
  "is_not_in_future",
  "is_valid_timestamp",
  "is_not_less_than",
  "is_not_greater_than",
  "is_not_empty",
] as const;

/**
 * Resolve the cycling-placeholder shortlist to displayable labels. The two
 * custom-authoring catch-alls lead the list and carry the high draw weight in
 * the cycling animation, followed by example individual basic-check labels (Is
 * Not Null, Regex Match, …). We deliberately do NOT show the literal words
 * "Basic Checks"; the concrete check names hint at that path instead. Falls
 * back to title-casing the function name if the fn isn't in the catalog yet.
 */
function useDecisionPointShortlist(
  checkFunctions: ApiCheckFunctionDef[],
  t: (key: string) => string,
): string[] {
  return useMemo(() => {
    const fnLabels = DECISION_POINT_SHORTLIST_FN_NAMES.map((name) => {
      const fn = checkFunctions.find((f) => f.name === name);
      return fn?.label ?? name.replace(/_/g, " ").replace(/\b\w/g, (c) => c.toUpperCase());
    });
    return [
      t("rulesRegistry.shortlistMatchesCustomCondition"),
      t("rulesRegistry.shortlistMatchesCustomSql"),
      ...fnLabels,
    ];
  }, [checkFunctions, t]);
}

/** Whether a search query matches any of *terms* (prefix or substring, both
 *  directions), used by the non-function entries that cmdk's own filter can't
 *  see. */
function matchesAnyTerm(query: string, terms: string[]): boolean {
  const q = query.trim().toLowerCase();
  if (!q) return true;
  return terms.some((term) => term.startsWith(q) || term.includes(q));
}

/** Which view the merged condition selector is showing.
 *
 * The ROOT is the DQX native check list itself — authors "just choose from the
 * DQX rules" — with custom-condition shortcuts pinned at the TOP for
 * discoverability.
 * Every root entry selects immediately; the authoring SURFACE (visual builder or
 * SQL) is then a tab on the editor rather than a step in this menu, because
 * low-code and SQL both compile to the same two DQX functions (`sql_expression`
 * / `sql_query`) and share one materializer branch: they are two ways to write
 * one thing, not two rule types alongside the native checks.
 *
 * "operators" is the visual builder's own operator picker, not an entry point. */
type ConditionSelectorView = "root" | "operators";

/** Override the cmdk group-heading styling to the ALL-CAPS framing-word style
 * used by the IF / THEN THE ROW headers (not the default sans-medium), so the
 * dropdown section headers read as section labels rather than list items. */
const COMMAND_GROUP_HEADING_CLASS =
  "[&_[cmdk-group-heading]]:uppercase [&_[cmdk-group-heading]]:tracking-wider [&_[cmdk-group-heading]]:font-semibold [&_[cmdk-group-heading]]:text-[10px]";

/** Per-segment styling for BOTH authoring-surface toggle buttons (visual builder
 * / SQL). Layout + z-index only — the ACTIVE fill is a separate sliding thumb
 * (an absolutely-positioned `bg-foreground` span that translateX-es between the
 * two segments on change, matching the AND/OR combinator + PASS/FAIL polarity
 * switches). Each button gets its text colour inline: `text-background` when it
 * sits over the thumb, muted otherwise. The inverse (hue-less) fill flips with
 * the theme — a dark chip in light mode, a light chip in dark mode. */
const CUSTOM_SURFACE_THUMB_TAB_CLASS =
  "relative z-10 flex items-center justify-center gap-1.5 rounded-full px-3 text-xs transition-colors duration-200 ease-out";

/**
 * The single merged condition selector that sits in the operator-cell position
 * of the always-present `IF <column> <selector>` row. Its root reads top to
 * bottom as "the named thing you probably want, then the escape hatches":
 * **Custom condition** first (logic no named check expresses), then the DQX
 * check list grouped by category, then **SQL** last. SQL sits at the BOTTOM and
 * in its own group rather than beside Custom condition, because the two looked
 * like sibling rule types there when SQL is really just the other way to write
 * the same custom condition — the surface tabs on the editor are where that
 * choice belongs. Every entry selects immediately and closes: a check configures
 * its parameters below, a custom condition lands on the editor with the visual
 * builder and SQL offered as TABS there. The root is also where an author
 * returns to change the rule type, so the drill-in views' back rows lead here.
 *
 * The only drill-in left is "operators", used by the visual builder's own rows
 * as their operator picker (`initialView="operators"`).
 *
 * The trigger shows the CURRENT selection (monospace for a low-code operator,
 * plain label for a check / custom condition) once chosen, or a weighted
 * cycling placeholder before anything is picked.
 */
function ConditionSelector({
  checkFunctions,
  currentSlots,
  onSelect,
  disabled,
  currentLabel,
  operatorFamily,
  initialView,
  operatorsOnly,
  variant = "field",
}: {
  checkFunctions: ApiCheckFunctionDef[];
  currentSlots: RuleSlot[];
  onSelect: (choice: DecisionPointChoice) => void;
  disabled?: boolean;
  /** The current selection's display label; undefined before anything is chosen
   * (then the cycling placeholder shows). Always rendered grey + monospace to
   * match the low-code column picker. */
  currentLabel?: string;
  /** The anchor column's low-code family — drives which monospace operators the
   * "Condition Builder" drill-in offers. */
  operatorFamily: LowcodeFamily;
  /** Which view to open in. A native check re-opens on the root, which IS the
   * check list. The visual builder's own rows pass "operators" so re-opening
   * lands on the operator list rather than making the author drill down again;
   * the back-arrow returns to the root to change rule type. Defaults to
   * "root". */
  initialView?: ConditionSelectorView;
  /** Operators-only mode: no root / no escalation to SQL/native / no
   * change-rule-type. Used for the low-code SECONDARY condition rows (2+, incl.
   * aggregated) whose operator cell is just an operator picker in the merged
   * style — the rule type is fixed by then. Locks the view to "operators" and
   * hides the back affordance. */
  operatorsOnly?: boolean;
  /** Trigger shape. "field" (default) is the boxed control used inside the
   * condition rows; "chip" is the pill used on the Condition header, matching
   * the switches it sits beside. */
  variant?: "field" | "chip";
}) {
  const { t } = useTranslation();
  const isChanging = currentLabel !== undefined;
  const [open, setOpen] = useState(false);
  const [view, setView] = useState<ConditionSelectorView>(operatorsOnly ? "operators" : initialView ?? "root");
  const [query, setQuery] = useState("");
  const shouldReduceMotion = useReducedMotion();
  const shortlist = useDecisionPointShortlist(checkFunctions, t);
  const [exampleIndex, setExampleIndex] = useState(0);
  const [visible, setVisible] = useState(true);

  // On each (re)open, land in the caller's initial view — the matching drill-in
  // once a type is chosen, else the root. operators-only always opens on the
  // operators list.
  useEffect(() => {
    if (open) setView(operatorsOnly ? "operators" : initialView ?? "root");
  }, [open, initialView, operatorsOnly]);

  // Condition Builder operators for the anchor column, grouped by type with
  // section headings (mirrors the low-code OperatorDropdown). For a typed
  // column: the column family's own operators first, then the universal (ANY)
  // operators deduped under a second heading. For an "any"-typed column (data
  // type not yet chosen) we show EVERY data type's operators — each under its
  // own heading — so the author can pick any operator; selecting one then lets
  // them set the column's data type in "Columns used".
  // Each group carries the *family* to auto-assign to the anchor column when an
  // operator is picked from it while the column is still "any" (null family =
  // don't change the column's data type — the universal / already-typed groups).
  const operatorGroups = useMemo((): { heading: string; ops: string[]; family: LowcodeFamily | null }[] => {
    const familyHeadings: Record<LowcodeFamily, string> = {
      NUMERIC: t("rulesRegistry.slotFamilyNumeric"),
      TEXTUAL: t("rulesRegistry.slotFamilyText"),
      TEMPORAL: t("rulesRegistry.slotFamilyTemporal"),
      BOOLEAN: t("rulesRegistry.slotFamilyBoolean"),
      ANY: t("rulesRegistry.slotFamilyAny"),
    };
    if (operatorFamily === "ANY") {
      // Universal operators first (no data-type implied → family null), then
      // every typed family's operators (deduped against the universal set),
      // each under its data-type heading. Picking from a typed group
      // auto-assigns that data type to the column. AI (Foundation Model)
      // operators stay in their family group — they're distinguished by a
      // purple label + AI icon at the item level, not a separate section.
      const universal = OPERATORS_BY_FAMILY.ANY;
      const universalSet = new Set(universal);
      const groups: { heading: string; ops: string[]; family: LowcodeFamily | null }[] = [
        { heading: familyHeadings.ANY, ops: universal, family: null },
      ];
      for (const fam of ["NUMERIC", "TEXTUAL", "TEMPORAL", "BOOLEAN"] as const) {
        const ops = OPERATORS_BY_FAMILY[fam].filter((o) => !universalSet.has(o));
        if (ops.length > 0) groups.push({ heading: familyHeadings[fam], ops, family: fam });
      }
      return groups;
    }
    // Column already typed → its family's operators + a Universal group; no
    // family change on pick.
    const familyOps = OPERATORS_BY_FAMILY[operatorFamily] ?? OPERATORS_BY_FAMILY.ANY;
    const familySet = new Set(familyOps);
    const universalOps = OPERATORS_BY_FAMILY.ANY.filter((o) => !familySet.has(o));
    const groups: { heading: string; ops: string[]; family: LowcodeFamily | null }[] = [
      { heading: familyHeadings[operatorFamily], ops: familyOps, family: null },
    ];
    if (universalOps.length > 0) {
      groups.push({ heading: t("rulesRegistry.lowcodeUniversalOperators"), ops: universalOps, family: null });
    }
    return groups;
  }, [operatorFamily, t]);

  const filteredNativeFns = useMemo(() => {
    const nativeFns = checkFunctions.filter((fn) => fn.name !== "sql_expression" && fn.name !== "sql_query");
    if (currentSlots.length === 0) return nativeFns;
    const declaredCount = currentSlots.length;
    const declaredFamilies: Set<string> = new Set(currentSlots.map((s) => s.family ?? "any"));
    return nativeFns.filter((fn) => {
      const colParams = (fn.params ?? []).filter((p) => p.kind === "column" || p.kind === "columns");
      if (colParams.length === 0) return true;
      // Arity check: a list-typed column param (kind === "columns") can accept
      // any number of declared columns (≥1). A set of only single-typed params
      // requires exactly one primary declared column.
      const hasListParam = colParams.some((p) => p.kind === "columns");
      if (!hasListParam && declaredCount !== 1) return false;
      // Family check: each column param whose family is constrained must match
      // at least one of the declared slots' families (or the slots include "any").
      for (const colParam of colParams) {
        const paramFamily = colParam.family;
        if (!paramFamily || paramFamily === "any") continue;
        if (!declaredFamilies.has(paramFamily) && !declaredFamilies.has("any")) return false;
      }
      return true;
    });
  }, [checkFunctions, currentSlots]);

  const filteredByQuery = useMemo(() => {
    if (!query.trim()) return filteredNativeFns;
    const q = query.toLowerCase();
    return filteredNativeFns.filter(
      (fn) =>
        fn.name.toLowerCase().includes(q) ||
        fn.label.toLowerCase().includes(q) ||
        fn.doc?.toLowerCase().includes(q),
    );
  }, [filteredNativeFns, query]);

  const grouped = useMemo(() => apiFunctionsGrouped(filteredByQuery, ""), [filteredByQuery]);

  useEffect(() => {
    if (!open) setQuery("");
  }, [open]);

  // Per-entry draw weights: the FIRST two entries ("Meets Custom Condition" /
  // "Meets SQL Condition") are the flexible catch-alls we most want authors to
  // discover, so they carry a HIGH weight (5) and show frequently; the example
  // basic-check labels each carry weight 1.
  const shortlistWeights = useMemo(
    () => shortlist.map((_, i) => (i < 2 ? 5 : 1)),
    [shortlist],
  );

  // The custom / SQL entries aren't DQX functions, so they sit outside `grouped`
  // and need their own query match: the Command has `shouldFilter` off (we filter
  // natives ourselves), which also makes cmdk's `keywords` prop inert. Without
  // this they'd survive every search, including one that matches nothing — and
  // "no matches" would never show.
  const customConditionMatchesQuery = useMemo(
    () => matchesAnyTerm(query, ["custom", "condition", "rule", "logic", "builder", "build", "own"]),
    [query],
  );
  // The SQL entry answers to DQX's own function names as well as plain "sql":
  // someone who learned `sql_expression` / `sql_query` from the DQX docs types
  // that, and finding nothing would suggest the app can't do it — when in fact
  // this entry is exactly how both get authored.
  const sqlEntryMatchesQuery = useMemo(
    () =>
      matchesAnyTerm(query, [
        "sql",
        "sql_expression",
        "sql_query",
        "expression",
        "query",
        "predicate",
        "join",
        "cross",
        "table",
        "write",
      ]),
    [query],
  );

  // Cycling animation: fade out → pick a WEIGHTED-RANDOM next label (never the
  // same one twice in a row) → fade in, every 2s. Keeps running while the picker
  // is OPEN (the trigger label keeps cycling behind the menu). Stopped only once
  // a selection is committed (isChanging → static label) or reduced-motion.
  useEffect(() => {
    if (shouldReduceMotion || isChanging) return;
    if (shortlist.length <= 1) return;
    const id = setInterval(() => {
      setVisible(false);
      setTimeout(() => {
        setExampleIndex((current) => {
          // Weighted pick over all indices except the current one (no repeat).
          const total = shortlistWeights.reduce((sum, w, i) => (i === current ? sum : sum + w), 0);
          let r = Math.random() * total;
          for (let i = 0; i < shortlistWeights.length; i++) {
            if (i === current) continue;
            r -= shortlistWeights[i];
            if (r < 0) return i;
          }
          return (current + 1) % shortlist.length; // fallback (shouldn't hit)
        });
        setVisible(true);
      }, 200);
    }, 2000);
    return () => clearInterval(id);
  }, [shouldReduceMotion, isChanging, shortlist.length, shortlistWeights]);

  const exampleLabel = shortlist[exampleIndex] ?? "";

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        {/* Two trigger shapes for two contexts, so each control matches its
            neighbours instead of importing a second style into the row:
            - "field" (default) matches the low-code OperatorDropdown's shadcn
              SelectTrigger exactly — same height / border / bg / radius / font —
              because it sits IN the condition rows beside those controls (see
              components/ui/select.tsx SelectTrigger).
            - "chip" is the Condition HEADER's pill idiom, shared with the
              granularity and surface switches beside it: same 28px height, same
              text size, same rounded-full border. Prose labels there, so no
              monospace. */}
        <button
          type="button"
          disabled={disabled}
          data-slot="select-trigger"
          data-size="sm"
          // Spell out that the chip is the way to change rule type. Reading only
          // "SQL" it looks like a static mode label, which is why the way back
          // out of a chosen type wasn't findable.
          title={isChanging && !operatorsOnly ? t("rulesRegistry.changeRuleTypeHeader") : undefined}
          className={cn(
            "border-input focus-visible:border-ring focus-visible:ring-ring/50 flex w-full items-center justify-between gap-2 border whitespace-nowrap transition-[color,box-shadow] outline-none focus-visible:ring-[3px] disabled:cursor-not-allowed disabled:opacity-50",
            variant === "chip"
              ? "h-7 rounded-full bg-muted/30 px-3 text-xs hover:bg-muted/60"
              : "dark:bg-input/30 dark:hover:bg-input/50 h-8 rounded-md bg-transparent px-3 py-1 font-mono text-xs shadow-xs",
          )}
        >
          {/* Monospace like the low-code operator/column controls. A COMMITTED
              selection renders in foreground (so it matches the plain operator
              dropdowns on rows 2+ and the column picker's selected value); the
              cycling PLACEHOLDER (nothing chosen yet) stays muted grey. */}
          <span
            className={cn(
              "relative flex items-center overflow-hidden",
              isChanging ? "text-foreground" : "text-muted-foreground",
            )}
          >
            {isChanging ? (
              <span className="truncate">{currentLabel}</span>
            ) : shouldReduceMotion ? (
              <span>{t("rulesRegistry.decisionPointPlaceholder")}</span>
            ) : (
              <AnimatePresence mode="wait" initial={false}>
                <motion.span
                  key={exampleIndex}
                  initial={{ opacity: 0, y: 6 }}
                  animate={{ opacity: visible ? 1 : 0, y: visible ? 0 : -6 }}
                  exit={{ opacity: 0, y: -6 }}
                  transition={{ duration: 0.18, ease: "easeInOut" }}
                  className="whitespace-nowrap"
                >
                  {exampleLabel}
                </motion.span>
              </AnimatePresence>
            )}
          </span>
          <ChevronDown className={cn("opacity-50 shrink-0", variant === "chip" ? "size-3.5" : "size-4")} />
        </button>
      </PopoverTrigger>
      {/* Width sizes to content (floored at 18rem, capped at 28rem) so the
          drill-in views — wider than the trigger — can grow, and the `layout`
          motion.div animates that width change (X) as well as height. */}
      <PopoverContent className="p-0 w-auto min-w-72 max-w-[28rem]" align="start">
        <Command shouldFilter={false}>
          {/* Once a type is chosen this menu's job is to CHANGE it, so say so —
              pinned above the search so it survives scrolling and filtering.
              Unlabelled, the list reads as "pick a check" and the way back out
              of SQL / the visual builder isn't findable: the chip showing only
              "SQL" looks like a static mode label. The drill-in views carry the
              same wording on their back rows. */}
          {isChanging && view === "root" && (
            <div className="border-b px-2 py-1.5 text-[11px] font-medium text-muted-foreground">
              {t("rulesRegistry.changeRuleTypeHeader")}
            </div>
          )}
          {/* Search shows wherever there's a long list: the root (the native
              check list) and the operators drill-in. The custom-condition step
              is two items, so it needs none. */}
          {(view === "root" || view === "operators") && (
            <CommandInput
              placeholder={view === "operators" ? t("rulesRegistry.searchOperators") : t("rulesRegistry.searchFunctions")}
              value={query}
              onValueChange={setQuery}
              className="h-8 text-xs"
            />
          )}
          {/* Crossfade + slide ONLY when the drill view changes (root ⇄ basic /
              operators) — keyed by `view`. Deliberately NOT a `layout`
              animation: layout re-tweened the height on every search keystroke
              (content filtering), which read as janky. Within-view resizing
              (search) is now instant; only the view swap animates. */}
          <AnimatePresence mode="wait" initial={false}>
            <motion.div
              key={view}
              initial={{ opacity: 0, x: view === "root" ? -8 : 8 }}
              animate={{ opacity: 1, x: 0 }}
              exit={{ opacity: 0, x: view === "root" ? 8 : -8 }}
              transition={{ duration: 0.12, ease: "easeOut" }}
            >
          <CommandList className="max-h-80">
            {view === "root" && (
              // ── Root: Custom condition, then the DQX native check list grouped
              // by category and searchable, then SQL last (see the component
              // docstring for why SQL is last and separate). This root is also
              // where the author returns to CHANGE the rule type, so every choice
              // routes through the parent's guarded onSelect.
              <>
                {(customConditionMatchesQuery || sqlEntryMatchesQuery) && (
                  <CommandGroup
                    heading={t("rulesRegistry.customConditionGroup")}
                    className={COMMAND_GROUP_HEADING_CLASS}
                  >
                    {customConditionMatchesQuery && (
                      <CommandItem
                        value="__custom_condition__"
                        onSelect={() => {
                          setQuery("");
                          onSelect({ type: "lowcode" });
                          setOpen(false);
                        }}
                        className="items-start gap-2 text-xs"
                      >
                        <span className="min-w-0 flex-1">
                          <span className="font-medium">{t("rulesRegistry.customConditionGroup")}</span>
                          <span className="block text-[10px] text-muted-foreground">
                            {t("rulesRegistry.customConditionDesc")}
                          </span>
                        </span>
                      </CommandItem>
                    )}
                    {sqlEntryMatchesQuery && (
                      <CommandItem
                        value="__sql_condition__"
                        onSelect={() => {
                          setQuery("");
                          onSelect({ type: "sql" });
                          setOpen(false);
                        }}
                        className="items-start gap-2 text-xs"
                      >
                        <span className="min-w-0 flex-1">
                          <span className="font-medium">{t("rulesRegistry.sqlConditionShortcut")}</span>
                          <span className="block text-[10px] text-muted-foreground">
                            {t("rulesRegistry.sqlConditionShortcutDesc")}
                          </span>
                        </span>
                      </CommandItem>
                    )}
                  </CommandGroup>
                )}
                <CommandEmpty>
                  <span className="text-xs text-muted-foreground">{t("rulesRegistry.noMatches")}</span>
                </CommandEmpty>
                {grouped.map(([category, fns]) => (
                  <CommandGroup key={category} heading={category} className={COMMAND_GROUP_HEADING_CLASS}>
                    {fns.map((fn) => (
                      <CommandItem
                        key={fn.name}
                        value={fn.name}
                        onSelect={() => {
                          onSelect({ type: "native", fnName: fn.name });
                          setOpen(false);
                        }}
                        className="items-start gap-2 text-xs"
                      >
                        <span className="min-w-0 flex-1">
                          <span className="font-medium">{fn.label}</span>
                          {fn.doc && (
                            <span className="block text-[10px] text-muted-foreground truncate">{fn.doc}</span>
                          )}
                        </span>
                        {/* Only DATASET-level checks are tagged. Row-level is the
                            overwhelming majority, so tagging it too would put a
                            badge on almost every row and stop the tag meaning
                            anything — the tag exists to flag the exception, and
                            to flag it BEFORE the check is chosen rather than on
                            the header afterwards. */}
                        {fn.rule_type === "dataset" && <GranularityTag value="dataset" />}
                      </CommandItem>
                    ))}
                  </CommandGroup>
                ))}
              </>
            )}

            {view === "operators" && (
              // ── Condition Builder drill-in: operators for the anchor column,
              // GROUPED by type with basic-checks-style section headings —
              // the column-family's own operators first, then the universal
              // (ANY) operators under a second heading (deduped), mirroring the
              // low-code OperatorDropdown. Filtered by the column's data type
              // (via operatorFamily). Monospace like the low-code row. Picking
              // one enters low-code mode with that operator on the first row.
              <>
                {/* Back straight to the root rather than up to the surface step:
                    changing rule type is the reason anyone reopens this menu, and
                    making it two clicks deep is how it stopped being findable.
                    Hidden in operators-only mode — secondary low-code rows have no
                    rule type to change. */}
                {!operatorsOnly && (
                  <button
                    type="button"
                    onClick={() => setView("root")}
                    className="flex w-full items-center gap-1.5 px-2 py-1.5 text-[11px] font-medium text-muted-foreground border-b hover:text-foreground"
                  >
                    <ArrowLeft className="h-3 w-3 shrink-0" />
                    {t("rulesRegistry.changeRuleTypeHeader")}
                  </button>
                )}
                {(() => {
                  const q = query.trim().toLowerCase();
                  const filtered = operatorGroups
                    .map((g) => ({ ...g, ops: q ? g.ops.filter((op) => op.toLowerCase().includes(q)) : g.ops }))
                    .filter((g) => g.ops.length > 0);
                  if (filtered.length === 0) {
                    return (
                      <div className="px-3 py-3 text-center text-xs text-muted-foreground">
                        {t("rulesRegistry.noMatches")}
                      </div>
                    );
                  }
                  return filtered.map(({ heading, ops, family }) => (
                    <CommandGroup key={heading} heading={heading} className={COMMAND_GROUP_HEADING_CLASS}>
                      {ops.map((op) => {
                        // AI (Foundation Model) operators stay in their family
                        // group but read as AI: a purple label + Sparkles icon,
                        // flagging the per-row cost/latency without a separate
                        // section.
                        const isAi = AI_OPS.has(op);
                        return (
                          <CommandItem
                            key={op}
                            value={op}
                            onSelect={() => {
                              // Picking from a typed group while the column is "any"
                              // auto-assigns that data type to the anchor column.
                              onSelect({
                                type: "lowcode",
                                operator: op,
                                operatorFamily: family ?? undefined,
                              });
                              setOpen(false);
                            }}
                            className={cn(
                              "text-xs font-mono",
                              isAi && "text-purple-600 dark:text-purple-400",
                            )}
                          >
                            {isAi && <Sparkles className="mr-1.5 h-3 w-3 shrink-0" />}
                            {op}
                          </CommandItem>
                        );
                      })}
                    </CommandGroup>
                  ));
                })()}
              </>
            )}
          </CommandList>
            </motion.div>
          </AnimatePresence>
        </Command>
      </PopoverContent>
    </Popover>
  );
}

/**
 * In-field "Suggest with AI" affordance, ported from dqlake's
 * `RuleNameDescriptionFields`/`AboutTab` — a gradient Sparkles icon that
 * fades in on hover/focus of the surrounding `group`. Two placements:
 * `"input"` / `"textarea"` absolutely position the icon inside a
 * `relative group` wrapper around an `Input`/`Textarea` (the field needs a
 * matching `pr-9`); `"inline"` renders the icon as a plain flex sibling
 * next to a `Select` trigger (wrap both in a `flex items-center gap-2
 * group` container instead).
 */
function AiSuggestIcon({
  field,
  busy,
  onClick,
  label,
  position,
}: {
  field: string;
  busy: boolean;
  onClick: () => void;
  label: string;
  position: "input" | "textarea" | "inline";
}) {
  return (
    <TooltipProvider delayDuration={300}>
      <Tooltip>
        <TooltipTrigger asChild>
          <button
            type="button"
            aria-label={label}
            onClick={onClick}
            disabled={busy}
            data-field={field}
            className={cn(
              "opacity-0 group-hover:opacity-100 group-focus-within:opacity-100 hover:scale-110 disabled:opacity-50 disabled:cursor-not-allowed transition-all shrink-0",
              position === "input" && "absolute right-2 top-1/2 -translate-y-1/2",
              position === "textarea" && "absolute right-2 top-2",
            )}
          >
            <Sparkles className="h-4 w-4" stroke={AI_GRADIENT_URL} />
          </button>
        </TooltipTrigger>
        <TooltipContent>{label}</TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}

/**
 * Common section-header style used above chrome-free form sections (e.g.
 * "Rule Type", "Columns Used") — same typography as the form's `CardTitle`
 * headers, but without the surrounding card, plus an optional action/help
 * slot on the right so both usages share one visual language.
 */
function SectionHeader({
  children,
  tooltip,
  action,
  className,
}: {
  children: ReactNode;
  tooltip?: string;
  action?: ReactNode;
  /** Extra classes for the header row. The Condition header passes `min-h-7` so
   *  it always reserves the authoring-surface pill's height — otherwise the row
   *  (flex, no fixed height) grows only in SQL/custom modes where the pill
   *  renders, shifting the IF row and everything below it down on mode change. */
  className?: string;
}) {
  return (
    <div className={cn("flex items-center justify-between gap-3", className)}>
      <div className="flex items-center gap-1.5">
        {/* Match the About field <Label>s and the Permissions "Owner" header
            (text-sm font-medium leading-none) so the section headers read
            consistently across all three tabs — Implementation was heavier
            (font-semibold), which stood out. */}
        <h2 className="text-sm font-medium leading-none">{children}</h2>
        {tooltip && <HelpTooltip text={tooltip} />}
      </div>
      {action}
    </div>
  );
}

/**
 * All-caps grey connective word ("IF" / "THEN THE ROW") that frames the
 * Implementation section as a readable sentence — dqlake's
 * `PredicatePolaritySwitch` / `ImplementationTab` visual language (item 12),
 * applied uniformly across native / SQL / low-code modes.
 */
function FramingWord({ children }: { children: ReactNode }) {
  return (
    <span className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">{children}</span>
  );
}

/** Reference-table picker for a `ref_table` DQX-native argument (foreign_key,
 *  has_valid_schema, …). Renders a dropdown-style trigger that opens the
 *  single-table pick modal (catalog → schema → table), matching the low-code
 *  Joins card's table picker rather than three inline cascading selects. */
function ReferenceTableField({
  value,
  onChange,
  disabled,
}: {
  value: string;
  onChange: (fqn: string) => void;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const [pickerOpen, setPickerOpen] = useState(false);
  return (
    <>
      <button
        type="button"
        data-slot="select-trigger"
        data-size="sm"
        disabled={disabled}
        onClick={() => setPickerOpen(true)}
        title={value || undefined}
        className="border-input dark:bg-input/30 dark:hover:bg-input/50 flex h-8 w-full items-center justify-between gap-2 rounded-md border bg-transparent px-3 py-1 font-mono text-xs whitespace-nowrap shadow-xs outline-none disabled:cursor-not-allowed disabled:opacity-50"
      >
        <span className={cn("truncate", value ? "text-foreground" : "text-muted-foreground")}>
          {value || t("rulesRegistry.refTableSelectPlaceholder")}
        </span>
        <ChevronDown className="size-4 opacity-50 shrink-0" />
      </button>
      <JoinTablePickerModal open={pickerOpen} onOpenChange={setPickerOpen} value={value} onSelect={onChange} />
    </>
  );
}

/** Multi-column picker for a `ref_columns` DQX-native argument, sourced from the sibling `ref_table` argument. */
function ReferenceColumnsField({
  refTableFqn,
  value,
  onChange,
  disabled,
}: {
  refTableFqn: string;
  value: string;
  onChange: (csv: string) => void;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const parts = refTableFqn.split(".");
  const [catalog, schema, table] = parts.length === 3 ? parts : ["", "", ""];
  const { data } = useGetTableColumns(catalog, schema, table, {
    query: { enabled: Boolean(catalog && schema && table) },
  });
  const columns = useMemo(() => data?.data ?? [], [data]);
  const selected = useMemo(
    () => value.split(",").map((s) => s.trim()).filter((s) => s.length > 0),
    [value],
  );

  const toggle = (col: string) => {
    const next = selected.includes(col) ? selected.filter((c) => c !== col) : [...selected, col];
    onChange(next.join(", "));
  };

  if (!refTableFqn) {
    return (
      <p className="text-[10px] text-muted-foreground italic">{t("rulesRegistry.refColumnsNeedsTable")}</p>
    );
  }

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <Button
          type="button"
          variant="outline"
          disabled={disabled}
          className="h-auto min-h-8 w-full justify-between text-xs font-normal flex-wrap"
        >
          <span className="flex flex-wrap gap-1">
            {selected.length === 0 ? (
              <span className="text-muted-foreground">{t("rulesRegistry.selectColumns")}</span>
            ) : (
              selected.map((c) => (
                <Badge key={c} variant="secondary" className="font-mono text-[10px]">
                  {c}
                </Badge>
              ))
            )}
          </span>
          <ChevronDown className="h-3 w-3 opacity-50 shrink-0" />
        </Button>
      </PopoverTrigger>
      <PopoverContent className="p-0 w-[--radix-popover-trigger-width] min-w-[220px]" align="start">
        <div className="max-h-56 overflow-y-auto py-1">
          {columns.length === 0 ? (
            <div className="px-3 py-2 text-xs text-muted-foreground">{t("rulesRegistry.loadingColumns")}</div>
          ) : (
            columns.map((col) => (
              <label
                key={col.name}
                className="flex items-center gap-2 px-2 py-1.5 text-xs hover:bg-accent cursor-pointer"
              >
                <Checkbox checked={selected.includes(col.name)} onCheckedChange={() => toggle(col.name)} />
                <span className="font-mono">{col.name}</span>
                <span className="text-[10px] text-muted-foreground ml-auto">{col.type_name}</span>
              </label>
            ))
          )}
        </div>
      </PopoverContent>
    </Popover>
  );
}

const SLOT_FAMILIES: RuleSlotFamilyType[] = ["any", "numeric", "text", "temporal", "boolean"];
const SLOT_NAME_PATTERN = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

function nextSlotName(existing: string[], stem = "column"): string {
  const taken = new Set(existing);
  let i = 1;
  while (taken.has(`${stem}_${i}`)) i++;
  return `${stem}_${i}`;
}

/**
 * apply-on-tag: the per-slot `class.*` tag region on a slot's header row —
 * removable chips for each declared tag plus a dashed "+ Apply to a tag"
 * button that opens a {@link TagPicker} popover. All controls
 * `stopPropagation` so interacting with tags never toggles the slot's
 * expand/collapse. When *disabled* (read-only view), chips render statically
 * with no remove affordance and no add button.
 */
function SlotTagRegion({
  tags,
  disabled,
  onAddTag,
  onRemoveTag,
}: {
  tags: string[];
  disabled?: boolean;
  onAddTag: (tag: string) => void;
  onRemoveTag: (tag: string) => void;
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  // Governed-tag descriptions for chip hovertext. React Query dedupes this with
  // the TagPicker's own fetch, so the second call is cheap. Look up by the full
  // `key=value` string first, falling back to the bare `key` (values inherit the
  // tag's description).
  const { data: governedTagsData } = useListGovernedTags(selector());
  const descriptions = new Map<string, string | null>(
    (governedTagsData?.tags ?? []).map((g) => [g.tag, g.description ?? null]),
  );
  const describeTag = (tag: string): string | undefined => {
    const direct = descriptions.get(tag);
    if (direct) return direct;
    const eq = tag.indexOf("=");
    if (eq > 0) {
      const bare = descriptions.get(tag.slice(0, eq));
      if (bare) return bare;
    }
    return undefined;
  };
  return (
    <TooltipProvider delayDuration={200}>
    <div className="flex flex-wrap items-center gap-1" onClick={(e) => e.stopPropagation()}>
      {tags.map((tag) => {
        const description = describeTag(tag);
        const chip = (
          <span
            className="inline-flex items-center gap-1 rounded border px-2 py-0.5 text-xs font-mono bg-muted/60 border-border text-muted-foreground"
          >
            {tag}
            {!disabled && (
              <button
                type="button"
                aria-label={t("monitoredTables.slotTagRemove")}
                onClick={(e) => {
                  e.stopPropagation();
                  onRemoveTag(tag);
                }}
                className="ml-0.5 opacity-60 hover:opacity-100 focus:outline-none leading-none"
              >
                ×
              </button>
            )}
          </span>
        );
        // App-native tooltip with the governed-tag description — only when the
        // tag actually has one (many governed tags have a NULL description).
        return description ? (
          <Tooltip key={tag}>
            <TooltipTrigger asChild>{chip}</TooltipTrigger>
            <TooltipContent className="max-w-xs">{description}</TooltipContent>
          </Tooltip>
        ) : (
          <span key={tag} className="contents">
            {chip}
          </span>
        );
      })}
      {!disabled && (
        <Popover open={open} onOpenChange={setOpen}>
            <Tooltip>
              <TooltipTrigger asChild>
                <PopoverTrigger asChild>
                  <button
                    type="button"
                    onClick={(e) => e.stopPropagation()}
                    className="text-xs text-muted-foreground hover:text-foreground border border-dashed border-border rounded px-2 py-0.5"
                  >
                    {tags.length === 0
                      ? t("monitoredTables.applyToTagButton")
                      : t("monitoredTables.applyToAnotherTagButton")}
                  </button>
                </PopoverTrigger>
              </TooltipTrigger>
              <TooltipContent>{t("monitoredTables.applyToTagTooltip")}</TooltipContent>
            </Tooltip>
          <PopoverContent
            className="w-72 p-0"
            align="start"
            onClick={(e) => e.stopPropagation()}
          >
            <TagPicker
              selected={tags}
              onSelect={(tag) => {
                onAddTag(tag);
                setOpen(false);
              }}
            />
          </PopoverContent>
        </Popover>
      )}
    </div>
    </TooltipProvider>
  );
}

/**
 * Reconcile the slots a SQL AI assistant declared against the ones already on
 * the form, so an AI-written predicate arrives with its `{{placeholder}}`s
 * declared instead of stranding the author on the "unused/undeclared column"
 * save gate.
 *
 * *aiSlots* mirrors the new predicate's placeholders in order, so it drives the
 * result. A slot that already existed keeps the author's own family — their
 * explicit choice outranks the model's guess — unless it was still the unset
 * "any" default, in which case the model's guess fills it in.
 * Slots the new predicate no longer references are dropped, except any the row
 * filter still uses: the filter is authored separately, and a slot it
 * references must stay declared or `unusedSlots` blocks the save.
 */
function mergeAiDeclaredSlots(
  existing: RuleSlot[],
  aiSlots: RuleSlot[],
  filterText: string,
): RuleSlot[] {
  if (aiSlots.length === 0) return existing;
  const byName = new Map(existing.map((s) => [s.name, s]));
  const merged: RuleSlot[] = aiSlots.map((ai, i) => {
    const prev = byName.get(ai.name);
    return {
      name: ai.name,
      family: prev && prev.family !== "any" ? prev.family : ai.family,
      position: i,
      cardinality: prev?.cardinality ?? "one",
      arg_key: undefined,
    };
  });
  const kept = new Set(merged.map((s) => s.name));
  for (const slot of existing) {
    if (!kept.has(slot.name) && filterText.includes(`{{${slot.name}}}`)) {
      merged.push({ ...slot, position: merged.length, arg_key: undefined });
    }
  }
  return merged;
}

const DND_SLOT = "dqx-slot:";
const DND_PARAM = "dqx-param:";

function readDndIndex(event: { dataTransfer: DataTransfer }, prefix: string): number | null {
  const raw = event.dataTransfer.getData("text/plain");
  if (!raw.startsWith(prefix)) return null;
  const index = Number(raw.slice(prefix.length));
  return Number.isInteger(index) ? index : null;
}

/**
 * Positional renames between two versions of a name list: index *i* whose
 * name changed to one that is brand new (not anywhere in *prev*) while the
 * old name is gone from *next*. A pure reorder ([a, b] → [b, a]) yields none,
 * so moving rows by drag and drop doesn't rewrite references.
 */
function detectRenames(prev: string[], next: string[]): Array<[string, string]> {
  if (prev.length !== next.length) return [];
  const prevSet = new Set(prev);
  const nextSet = new Set(next);
  return prev.flatMap((oldName, i): Array<[string, string]> => {
    const newName = next[i];
    return oldName !== newName && !prevSet.has(newName) && !nextSet.has(oldName) ? [[oldName, newName]] : [];
  });
}

function reorderItems<T>(items: T[], from: number, to: number): T[] {
  if (from === to || from < 0 || to < 0 || from >= items.length || to >= items.length) return items;
  const next = items.slice();
  const [item] = next.splice(from, 1);
  next.splice(to, 0, item);
  return next;
}

/**
 * Tracks an in-panel reorder drag so the panel can draw a drop line where the
 * row will land. Positions are counted among the rows NOT being dragged:
 * `insertAt` (0..count-1) is how many of those rows (`[data-reorder-row]`
 * inside the `[data-reorder-panel]`) have their vertical midpoint above the
 * pointer, i.e. the final index of the dragged row. Every gap between the
 * other rows is a drop spot, and `insertAt === dragIndex` is the row's own
 * spot ("put it back"), drawn in the gap just above the dragged row.
 */
function useReorderIndicator(count: number) {
  const [dragIndex, setDragIndex] = useState<number | null>(null);
  const [insertAt, setInsertAt] = useState<number | null>(null);
  // A row is only `draggable` once a press starts on its background: with
  // draggable always on, the browser turns a click-and-drag inside the name
  // input into a row drag, so text there couldn't be selected.
  const [armedIndex, setArmedIndex] = useState<number | null>(null);
  const reset = useCallback(() => {
    setDragIndex(null);
    setInsertAt(null);
  }, []);
  // A row dragged into the other panel is removed from this one before its
  // own `dragend` fires (the event then goes to a detached node), so also
  // clear on any drop / drag end in the document. Otherwise the stale index
  // left the row now at that position faded and hid the convert hint.
  // The reset is deferred to after the event: a real drop is a discrete event,
  // and React flushes the reset before running the row's onDrop, which then
  // saw no drag in progress and didn't reorder.
  useEffect(() => {
    if (dragIndex === null) return;
    const resetAfterEvent = () => window.setTimeout(reset, 0);
    document.addEventListener("drop", resetAfterEvent, true);
    document.addEventListener("dragend", resetAfterEvent, true);
    return () => {
      document.removeEventListener("drop", resetAfterEvent, true);
      document.removeEventListener("dragend", resetAfterEvent, true);
    };
  }, [dragIndex, reset]);
  const trackOver = (event: DragEvent<HTMLElement>) => {
    if (dragIndex === null) return;
    const panel = event.currentTarget.closest("[data-reorder-panel]") ?? event.currentTarget;
    let gap = 0;
    panel.querySelectorAll("[data-reorder-row]").forEach((row, index) => {
      if (index === dragIndex) return;
      const rect = row.getBoundingClientRect();
      if (event.clientY > rect.top + rect.height / 2) gap += 1;
    });
    if (gap !== insertAt) setInsertAt(gap);
  };
  const gap = dragIndex !== null ? insertAt : null;
  const atOwnSpot = gap !== null && gap === dragIndex;
  // Position of actual row `index` among the rows not being dragged.
  const otherIndex = (index: number) => (dragIndex !== null && index > dragIndex ? index - 1 : index);
  const lastOtherRow = dragIndex === count - 1 ? count - 2 : count - 1;
  /** Final index for `reorderItems`, or null when the drop wouldn't move anything. */
  const targetIndex = (): number | null => (gap === null || atOwnSpot ? null : gap);
  return {
    dragIndex,
    reordering: dragIndex !== null,
    start: (index: number) => setDragIndex(index),
    /** Row `onMouseDown`: arm dragging unless the press is on a control. */
    arm: (event: { target: EventTarget | null }, index: number) =>
      setArmedIndex(isInteractiveDragTarget(event.target) ? null : index),
    isArmed: (index: number) => armedIndex === index,
    trackOver,
    /** Hide the line while the pointer is outside the panel (the drag continues). */
    clearGap: () => setInsertAt(null),
    reset,
    targetIndex,
    lineBefore: (index: number) => !atOwnSpot && index !== dragIndex && gap === otherIndex(index),
    lineAfter: (index: number) => !atOwnSpot && index === lastOtherRow && gap === count - 1,
    /** Drop spot is the dragged row's own position: the line goes in the gap
     *  just above it (below its previous neighbour, or at the top if first). */
    lineOn: (index: number) => atOwnSpot && index === dragIndex,
  };
}

/** Horizontal drop marker drawn in the 0.5rem gap above/below a row. */
function ReorderLine({ position, className }: { position: "before" | "after"; className: string }) {
  return (
    <span
      aria-hidden
      data-reorder-line
      className={cn(
        "pointer-events-none absolute -left-1 -right-1 z-10 h-0.5 rounded-full",
        position === "before" ? "-top-[5px]" : "-bottom-[5px]",
        className,
      )}
    />
  );
}

function isInteractiveDragTarget(target: EventTarget | null): boolean {
  return Boolean(
    (target as HTMLElement | null)?.closest?.(
      "input, textarea, button, select, a, [role='combobox'], [role='listbox']",
    ),
  );
}

function startPlaceholderDrag(
  event: DragEvent,
  payload: string,
): void {
  if (isInteractiveDragTarget(event.target)) {
    event.preventDefault();
    return;
  }
  event.dataTransfer.setData("text/plain", payload);
  event.dataTransfer.effectAllowed = "move";
}

function mergeAiDeclaredParameters(
  existing: RuleParameter[],
  aiParameters: RuleParameter[],
): RuleParameter[] {
  const byName = new Map(existing.map((p) => [p.name, p]));
  return aiParameters.map((ai) => {
    const prev = byName.get(ai.name);
    return prev ? { ...ai, type: prev.type } : ai;
  });
}

/**
 * "Variable Columns" slot-declaration panel, ported from the dqlake
 * `ColumnsUsedPanel`. Shared by all three authoring modes: SQL / Low-Code
 * authors freely add/remove/rename/retype `{{slot}}` placeholders their
 * predicate references (`allowAddRemove={true}`, the default — every row is
 * addable/removable).
 *
 * DQX Native's slot SET is seeded from the selected function's signature and
 * mostly has fixed arity (one slot per scalar column-kind parameter) — pass
 * `allowAddRemove={false}` for those. The exception is a LIST-typed column
 * parameter (e.g. `foreign_key`'s `columns`): pass its `arg_key` as
 * `expandableArgKey` so slots sharing that `arg_key` form an add/removable
 * group (down to a minimum of one, since the function still needs at least
 * one column), while every other native slot stays fixed. `expandableArgKey`
 * is ignored when `allowAddRemove` is already `true`.
 *
 * Rows are flat — name is edited inline on the card (no expand/collapse).
 */
function SlotsPanel({
  value,
  onChange,
  disabled,
  allowAddRemove = true,
  expandableArgKey,
  lockFamily = false,
  slotTags,
  onSlotTagsChange,
  isSingleColumnFn = false,
  addDisabledReason,
  onMoveToParameters,
  onAcceptParameter,
  colorPlaceholders = false,
}: {
  value: RuleSlot[];
  onChange: (next: RuleSlot[]) => void;
  disabled?: boolean;
  /** Whether every slot row is freely addable/removable (SQL/Low-Code). `false` for dqx_native, where arity is normally fixed by the selected function's signature. */
  allowAddRemove?: boolean;
  /** dqx_native only: `arg_key` of the one column parameter that accepts a LIST of columns — see {@link listColumnArgKey}. Slots sharing it form an expandable group. */
  expandableArgKey?: string;
  /** dqx_native only (item 10): the slot family is fixed by the check's
   * semantics and shown read-only rather than as an editable Select. */
  lockFamily?: boolean;
  /** apply-on-tag: per-slot `class.*` tag map (slot name -> tags). Chips render
   * on each slot's header row; editable exactly when `!disabled`. */
  slotTags: Record<string, string[]>;
  onSlotTagsChange: (next: Record<string, string[]>) => void;
  /** dqx_native only: when `true` the selected function has exactly one column
   * parameter, so any extra columns the author adds are filter-only — clicking
   * "+ Add column" opens an explanatory popover before proceeding. */
  isSingleColumnFn?: boolean;
  /** When set, "+ Add column" is disabled and shows this text as a tooltip —
   * used to gate adding columns until a rule condition/type is chosen. */
  addDisabledReason?: string;
  /** SQL/low-code: drag a slot into Variable Parameters (keeps its name). */
  onMoveToParameters?: (index: number) => void;
  /** SQL/low-code: drop a parameter onto this panel to convert it into a column. */
  onAcceptParameter?: (index: number) => void;
  /** Colour {{tokens}} only when the rule also declares variable parameters. */
  colorPlaceholders?: boolean;
}) {
  const { t } = useTranslation();
  const [singleColPopoverOpen, setSingleColPopoverOpen] = useState(false);
  const [dropActive, setDropActive] = useState(false);

  const familyLabel = (f: RuleSlotFamilyType): string =>
    ({
      numeric: t("rulesRegistry.slotFamilyNumeric"),
      text: t("rulesRegistry.slotFamilyText"),
      temporal: t("rulesRegistry.slotFamilyTemporal"),
      boolean: t("rulesRegistry.slotFamilyBoolean"),
      any: t("rulesRegistry.slotFamilyAny"),
    })[f];

  const expandableGroupSize = expandableArgKey
    ? value.filter((s) => (s.arg_key ?? s.name) === expandableArgKey).length
    : 0;
  const canAddSlot = allowAddRemove || expandableArgKey !== undefined;
  const canRemoveSlot = (slot: RuleSlot, index: number): boolean => {
    if (allowAddRemove) return true;
    // Single-column native fn: the first slot is the fixed input column (bound
    // to the function); any EXTRA slots the author added are filter-only and
    // freely removable — just never the fixed first one.
    if (isSingleColumnFn) return index > 0;
    return expandableArgKey !== undefined && (slot.arg_key ?? slot.name) === expandableArgKey && expandableGroupSize > 1;
  };

  const setAt = (i: number, patch: Partial<RuleSlot>) => {
    const prevName = value[i]?.name;
    const next = value.slice();
    next[i] = { ...next[i], ...patch };
    onChange(next);
    // Follow a slot rename: move its tag entry to the new name so the
    // slot -> tags map stays keyed on the live slot name (no orphan left).
    const nextName = next[i]?.name;
    if (patch.name !== undefined && prevName !== undefined && nextName !== undefined && prevName !== nextName) {
      const entry = slotTags[prevName];
      if (entry !== undefined) {
        const updated = { ...slotTags };
        delete updated[prevName];
        updated[nextName] = entry;
        onSlotTagsChange(updated);
      }
    }
  };
  const removeAt = (i: number) => {
    const removedName = value[i]?.name;
    const next = value.slice();
    next.splice(i, 1);
    onChange(next.map((s, idx) => ({ ...s, position: idx })));
    // Drop the removed slot's tag entry so it never dangles as an orphan.
    if (removedName !== undefined && slotTags[removedName] !== undefined) {
      const updated = { ...slotTags };
      delete updated[removedName];
      onSlotTagsChange(updated);
    }
  };
  const addTagToSlot = (slotName: string, tag: string) => {
    const existing = slotTags[slotName] ?? [];
    if (existing.includes(tag)) return;
    onSlotTagsChange({ ...slotTags, [slotName]: [...existing, tag] });
  };
  const removeTagFromSlot = (slotName: string, tag: string) => {
    const existing = slotTags[slotName] ?? [];
    const nextTags = existing.filter((tg) => tg !== tag);
    const updated = { ...slotTags };
    if (nextTags.length > 0) updated[slotName] = nextTags;
    else delete updated[slotName];
    onSlotTagsChange(updated);
  };
  const add = () => {
    const name = nextSlotName(value.map((s) => s.name));
    const arg_key = allowAddRemove ? undefined : expandableArgKey;
    onChange([...value, { name, family: "any", position: value.length, cardinality: "one", arg_key }]);
  };

  // When the function is single-column arity, clicking "+ Add column" first
  // shows an explanatory popover. Confirming (clicking the button again, or
  // clicking anywhere outside) still adds the column — extras are valid as
  // filter-only columns; the popover only explains the semantic.
  const handleAddClick = () => {
    if (isSingleColumnFn && !singleColPopoverOpen) {
      setSingleColPopoverOpen(true);
      return;
    }
    setSingleColPopoverOpen(false);
    add();
  };

  const canDrag = Boolean(!disabled && onMoveToParameters);
  const canDrop = Boolean(!disabled && (onAcceptParameter || onMoveToParameters));
  const columnTokenClass = colorPlaceholders ? COLUMN_PLACEHOLDER_CLASS : "font-mono";
  // Coloured placeholders colour the whole {{name}} token; plain ones keep the braces muted.
  const columnBraceClass = cn("select-none", !colorPlaceholders && "text-muted-foreground");
  const reorder = useReorderIndicator(value.length);
  // Highlight the panel only for a parameter dropped in from the other panel;
  // reordering within the panel shows the drop line instead.
  const acceptingParameter = dropActive && !reorder.reordering && Boolean(onAcceptParameter);

  const handlePanelDrop = (event: DragEvent) => {
    setDropActive(false);
    const target = reorder.targetIndex();
    reorder.reset();
    if (disabled) return;
    const paramIndex = readDndIndex(event, DND_PARAM);
    if (paramIndex !== null) {
      if (!onAcceptParameter) return;
      event.preventDefault();
      onAcceptParameter(paramIndex);
      return;
    }
    const slotIndex = readDndIndex(event, DND_SLOT);
    if (slotIndex === null || !onMoveToParameters) return;
    event.preventDefault();
    if (target === null) return;
    onChange(reorderItems(value, slotIndex, target).map((s, idx) => ({ ...s, position: idx })));
  };

  return (
    <div
      className={cn("space-y-2 rounded-md", acceptingParameter && canDrop && "ring-2 ring-blue-400/70 ring-offset-2")}
      data-reorder-panel
      onDragOver={(event) => {
        if (!canDrop) return;
        event.preventDefault();
        event.dataTransfer.dropEffect = "move";
        reorder.trackOver(event);
      }}
      onDragEnter={(event) => {
        if (!canDrop) return;
        event.preventDefault();
        setDropActive(true);
      }}
      onDragLeave={(event) => {
        if (event.currentTarget.contains(event.relatedTarget as Node)) return;
        setDropActive(false);
        reorder.clearGap();
      }}
      onDrop={(event) => handlePanelDrop(event)}
    >
      <SectionHeader
        className="min-h-7"
        tooltip={t("rulesRegistry.slotsPanelTooltip")}
        action={
          // Always reserve the add-button's footprint when the panel isn't
          // fully disabled (read-only), even when this mode's arity is fixed
          // (DQX Native with no expandable list argument) — otherwise the
          // "Variable Columns" header sits at a different height than in SQL/
          // Low-Code, which do show a real button here.
          !disabled ? (
            addDisabledReason ? (
              // Gated: no rule condition chosen yet. Disabled + cursor-following
              // explanatory tooltip (tracks the mouse rather than pinning to the
              // button center).
              <CursorTooltip text={addDisabledReason}>
                <span className="inline-block">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled
                    className="h-7 px-2.5 text-xs gap-1.5"
                  >
                    {t("rulesRegistry.slotsPanelAddButton")}
                  </Button>
                </span>
              </CursorTooltip>
            ) : isSingleColumnFn ? (
              <Popover open={singleColPopoverOpen} onOpenChange={setSingleColPopoverOpen}>
                <PopoverTrigger asChild>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    onClick={handleAddClick}
                    className="h-7 px-2.5 text-xs gap-1.5"
                  >
                    {t("rulesRegistry.slotsPanelAddButton")}
                  </Button>
                </PopoverTrigger>
                <PopoverContent className="w-72 p-3 text-xs text-muted-foreground space-y-2" side="bottom" align="end">
                  <p className="flex gap-1.5">
                    <Info className="h-3.5 w-3.5 mt-0.5 shrink-0 text-foreground/60" />
                    {t("rulesRegistry.singleColumnFnAddExplainer")}
                  </p>
                  <Button
                    type="button"
                    size="sm"
                    variant="secondary"
                    className="h-6 text-xs w-full"
                    onClick={() => { setSingleColPopoverOpen(false); add(); }}
                  >
                    {t("rulesRegistry.slotsPanelAddButton")}
                  </Button>
                </PopoverContent>
              </Popover>
            ) : (
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={canAddSlot ? add : undefined}
                tabIndex={canAddSlot ? undefined : -1}
                aria-hidden={!canAddSlot}
                className={cn("h-7 px-2.5 text-xs gap-1.5", !canAddSlot && "invisible pointer-events-none")}
              >
                {t("rulesRegistry.slotsPanelAddButton")}
              </Button>
            )
          ) : undefined
        }
      >
        {t("rulesRegistry.slotsPanelTitle")}
      </SectionHeader>
      <div className="space-y-2">
        {value.length === 0 && (
          <div className="border rounded-md bg-muted/30 px-3 py-2 min-h-[2.5rem] flex flex-col justify-center">
            <p className="text-xs text-muted-foreground">{t("rulesRegistry.slotsPanelEmpty")}</p>
            {acceptingParameter ? (
              <p className="text-xs text-blue-700 dark:text-blue-400 mt-1">{t("rulesRegistry.swapParameterToColumn")}</p>
            ) : null}
          </div>
        )}
        {acceptingParameter && value.length > 0 ? (
          <p className="text-xs text-blue-700 dark:text-blue-400">{t("rulesRegistry.swapParameterToColumn")}</p>
        ) : null}
        {value.map((slot, i) => {
          const nameOk = SLOT_NAME_PATTERN.test(slot.name);
          const removable = canRemoveSlot(slot, i);
          return (
            // Drop lines sit outside the row so they stay at full strength while
            // the dragged row itself is faded.
            <div key={i} className="relative">
              {reorder.lineBefore(i) ? <ReorderLine position="before" className="bg-blue-500" /> : null}
              {reorder.lineOn(i) ? <ReorderLine position="before" className="bg-blue-500" /> : null}
              {reorder.lineAfter(i) ? <ReorderLine position="after" className="bg-blue-500" /> : null}
              <div
                data-reorder-row
                draggable={canDrag && reorder.isArmed(i)}
                onMouseDown={(event) => reorder.arm(event, i)}
                onDragStart={(event) => {
                  startPlaceholderDrag(event, `${DND_SLOT}${i}`);
                  if (!event.defaultPrevented) reorder.start(i);
                }}
                onDragEnd={reorder.reset}
                onDragOver={(event) => {
                  if (!canDrop) return;
                  event.preventDefault();
                  event.stopPropagation();
                  reorder.trackOver(event);
                }}
                onDrop={(event) => {
                  event.stopPropagation();
                  handlePanelDrop(event);
                }}
                className={cn(
                  "border rounded-md bg-muted/30 px-3 py-2 min-h-[2.5rem] grid grid-cols-[1fr_auto_auto] items-center gap-3",
                  reorder.dragIndex === i && "border-dashed opacity-40",
                )}
              >
                <div className="flex flex-wrap items-center gap-2 min-w-0">
                  {/* Inline rename: click the name and type. Braces stay as
                      chrome so the row still reads as a {{slot}} placeholder. */}
                  {disabled ? (
                    <code className={cn(columnTokenClass, "text-xs", !nameOk && "text-destructive")}>{`{{${slot.name}}}`}</code>
                  ) : (
                    <label
                      className={cn(
                        columnTokenClass,
                        "inline-flex items-center gap-0 text-xs rounded-md border border-transparent px-1.5 py-0.5 -mx-1.5 hover:border-input hover:bg-background focus-within:border-ring focus-within:bg-background focus-within:ring-1 focus-within:ring-ring",
                        !nameOk && "text-destructive",
                      )}
                      aria-label={t("rulesRegistry.slotsPanelNameLabel")}
                    >
                      <span className={columnBraceClass}>{"{{"}</span>
                      <input
                        value={slot.name}
                        onChange={(e) => setAt(i, { name: e.target.value })}
                        className="bg-transparent outline-none max-w-[14rem] p-0"
                        // Monospace ch width tracks the text exactly, so the
                        // closing }} sits flush with no trailing gap.
                        style={{ width: `${slot.name.length || 1}ch` }}
                        spellCheck={false}
                      />
                      <span className={columnBraceClass}>{"}}"}</span>
                    </label>
                  )}
                  <SlotTagRegion
                    tags={slotTags[slot.name] ?? []}
                    disabled={disabled}
                    onAddTag={(tag) => addTagToSlot(slot.name, tag)}
                    onRemoveTag={(tag) => removeTagFromSlot(slot.name, tag)}
                  />
                </div>
                {disabled || lockFamily ? (
                  <div className="flex items-center gap-1.5">
                    <Badge variant="outline" className="text-[10px] font-medium">
                      {familyLabel(slot.family)}
                    </Badge>
                    {lockFamily && !disabled && <HelpTooltip text={t("rulesRegistry.slotFamilyLockedTooltip")} />}
                  </div>
                ) : (
                  <Select
                    value={slot.family}
                    onValueChange={(v) => setAt(i, { family: v as RuleSlotFamilyType })}
                  >
                    <SelectTrigger className="h-6 text-[11px] w-[7.5rem]" aria-label={t("rulesRegistry.slotsPanelFamilyLabel")}>
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent position="popper">
                      {SLOT_FAMILIES.map((f) => (
                        <SelectItem key={f} value={f} className="text-xs">
                          {familyLabel(f)}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                )}
                {!disabled && removable && (
                  <button
                    type="button"
                    aria-label={t("rulesRegistry.slotsPanelRemove")}
                    className="text-muted-foreground hover:text-destructive transition-colors"
                    onClick={() => removeAt(i)}
                  >
                    <X className="h-3.5 w-3.5" />
                  </button>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}

/**
 * "Variable Parameters" — typed `{{name}}` values. Locked by default so the
 * registry value is used as-is; unlocking lets Apply Rules override per check.
 */
function ParametersPanel({
  value,
  onChange,
  disabled,
  takenNames,
  onAcceptSlot,
  lockStructure = false,
  colorPlaceholders = false,
  addDisabledReason,
  overridableNames,
  onOverridableNamesChange,
}: {
  value: RuleParameter[];
  onChange: (next: RuleParameter[]) => void;
  disabled?: boolean;
  takenNames: string[];
  onAcceptSlot?: (index: number) => void;
  /** Built-in DQX checks: names/types come from the function signature. */
  lockStructure?: boolean;
  colorPlaceholders?: boolean;
  /** When set, "+ Add parameter" is disabled with the same tooltip as "+ Add column". */
  addDisabledReason?: string;
  overridableNames?: string[];
  onOverridableNamesChange?: (names: string[]) => void;
}) {
  const { t } = useTranslation();
  const [dropActive, setDropActive] = useState(false);
  // Open when the rule has parameters, collapsed otherwise. Opens whenever the
  // list goes from empty to non-empty (rule loaded, check picked, param added,
  // column dropped in); a manual collapse sticks until then.
  const [expanded, setExpanded] = useState(value.length > 0);
  const hadParams = useRef(value.length > 0);
  useEffect(() => {
    const hasParams = value.length > 0;
    if (hasParams && !hadParams.current) setExpanded(true);
    hadParams.current = hasParams;
  }, [value.length]);
  // Sentence case, like the Variable Columns family badges. Legacy "regex"
  // shows as String (same input, no separate type).
  const typeLabel = (type: RuleParameter["type"]): string => {
    const key = type === "regex" ? "string" : type;
    return t(`rulesRegistry.parameterType_${key}`, { defaultValue: key });
  };
  const paramTokenClass = colorPlaceholders ? PARAM_PLACEHOLDER_CLASS : "font-mono";
  const canDrag = Boolean(!disabled && !lockStructure && onAcceptSlot);
  const canDrop = Boolean(!disabled && !lockStructure && onAcceptSlot);

  // Explicit unlocks of *filled* defaults only. Empty params are always
  // overridable at apply time (otherwise a blank locked value can never run).
  const unlocked = overridableNames ?? [];
  const setUnlocked = (names: string[]) => onOverridableNamesChange?.(names);
  const setAt = (i: number, patch: Partial<RuleParameter>) => {
    const current = value[i];
    if (typeof patch.name === "string" && patch.name !== current.name) {
      setUnlocked(unlocked.map((name) => (name === current.name ? patch.name! : name)));
    }
    if ("value" in patch) {
      const nowUnbound = isUnboundParameterValue(patch.value);
      const wasUnbound = isUnboundParameterValue(current.value);
      if (nowUnbound) {
        // Cleared → unlocked by default; drop any explicit unlock entry.
        setUnlocked(unlocked.filter((name) => name !== current.name));
      } else if (wasUnbound) {
        // Just filled → locked by default (not in the unlock list).
        setUnlocked(unlocked.filter((name) => name !== current.name));
      }
    }
    const next = value.slice();
    next[i] = { ...next[i], ...patch };
    onChange(next);
  };
  const removeAt = (i: number) => {
    setUnlocked(unlocked.filter((name) => name !== value[i].name));
    onChange(value.filter((_, idx) => idx !== i));
  };
  const add = () => {
    setExpanded(true);
    onChange([
      ...value,
      {
        name: nextSlotName([...takenNames, ...value.map((p) => p.name)], "param"),
        type: "string",
        value: null,
      },
    ]);
  };
  const taken = new Set(takenNames);

  const reorder = useReorderIndicator(value.length);
  // Highlight the panel only for a column dropped in from the other panel;
  // reordering within the panel shows the drop line instead.
  const acceptingSlot = dropActive && !reorder.reordering;

  const handlePanelDrop = (event: DragEvent) => {
    setDropActive(false);
    const target = reorder.targetIndex();
    reorder.reset();
    if (!canDrop) return;
    const slotIndex = readDndIndex(event, DND_SLOT);
    if (slotIndex !== null) {
      event.preventDefault();
      setExpanded(true);
      onAcceptSlot?.(slotIndex);
      return;
    }
    const paramIndex = readDndIndex(event, DND_PARAM);
    if (paramIndex === null) return;
    event.preventDefault();
    if (target === null) return;
    onChange(reorderItems(value, paramIndex, target));
  };

  return (
    <div
      className={cn("space-y-2 rounded-md", acceptingSlot && canDrop && "ring-2 ring-amber-400/70 ring-offset-2")}
      data-reorder-panel
      onDragOver={(event) => {
        if (!canDrop) return;
        event.preventDefault();
        event.dataTransfer.dropEffect = "move";
        reorder.trackOver(event);
      }}
      onDragEnter={(event) => {
        if (!canDrop) return;
        event.preventDefault();
        setDropActive(true);
      }}
      onDragLeave={(event) => {
        if (event.currentTarget.contains(event.relatedTarget as Node)) return;
        setDropActive(false);
        reorder.clearGap();
      }}
      onDrop={(event) => handlePanelDrop(event)}
    >
      <SectionHeader
        className="min-h-7"
        tooltip={t("rulesRegistry.parametersPanelTooltip", { example: "{{limit}}" })}
        action={
          !disabled ? (
            lockStructure || addDisabledReason ? (
              <CursorTooltip
                text={
                  lockStructure
                    ? t("rulesRegistry.parametersPanelLockedTooltip")
                    : (addDisabledReason ?? "")
                }
              >
                <span className="inline-block">
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled
                    className="h-7 px-2.5 text-xs gap-1.5"
                  >
                    {t("rulesRegistry.parametersPanelAddButton")}
                  </Button>
                </span>
              </CursorTooltip>
            ) : (
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={add}
                className="h-7 px-2.5 text-xs gap-1.5"
              >
                {t("rulesRegistry.parametersPanelAddButton")}
              </Button>
            )
          ) : undefined
        }
      >
        <button
          type="button"
          onClick={() => setExpanded((v) => !v)}
          aria-expanded={expanded}
          className="-ml-1 flex items-center gap-1 rounded-sm text-left hover:text-foreground/80"
        >
          <ChevronRight
            className={cn("h-4 w-4 text-muted-foreground transition-transform duration-200", expanded && "rotate-90")}
          />
          {t("rulesRegistry.parametersPanelTitle")}
        </button>
      </SectionHeader>
      {/* grid-rows transition — same pattern as AdvancedDisclosure — animates
          both open and closed. Collapsed rows stay mounted but inert. */}
      <div
        className={cn(
          "grid transition-[grid-template-rows] duration-200 ease-out",
          expanded ? "grid-rows-[1fr]" : "grid-rows-[0fr]",
        )}
        inert={!expanded ? true : undefined}
      >
        <div className="overflow-hidden">
          <div className="space-y-2">
            {value.length === 0 && (
              <div className="border rounded-md bg-muted/30 px-3 py-2 min-h-[2.5rem] flex flex-col justify-center">
                <p className="text-xs text-muted-foreground">{t("rulesRegistry.parametersPanelEmpty")}</p>
                {acceptingSlot && canDrop ? (
                  <p className="text-xs text-amber-700 dark:text-amber-400 mt-1">{t("rulesRegistry.swapColumnToParameter")}</p>
                ) : null}
              </div>
            )}
            {acceptingSlot && value.length > 0 && canDrop ? (
              <p className="text-xs text-amber-700 dark:text-amber-400">{t("rulesRegistry.swapColumnToParameter")}</p>
            ) : null}
            {value.map((param, i) => {
              const nameOk =
                SLOT_NAME_PATTERN.test(param.name) &&
                !taken.has(param.name) &&
                value.findIndex((p) => p.name === param.name) === i;
              const defaultRaw = paramValueToRaw(param.value);
              return (
                // Drop lines sit outside the row so they stay at full strength while
                // the dragged row itself is faded.
                <div key={i} className="relative">
                  {reorder.lineBefore(i) ? <ReorderLine position="before" className="bg-amber-500" /> : null}
                  {reorder.lineOn(i) ? <ReorderLine position="before" className="bg-amber-500" /> : null}
                  {reorder.lineAfter(i) ? <ReorderLine position="after" className="bg-amber-500" /> : null}
                  <div
                    data-reorder-row
                    draggable={canDrag && reorder.isArmed(i)}
                    onMouseDown={(event) => reorder.arm(event, i)}
                    onDragStart={(event) => {
                      startPlaceholderDrag(event, `${DND_PARAM}${i}`);
                      if (!event.defaultPrevented) reorder.start(i);
                    }}
                    onDragEnd={reorder.reset}
                    onDragOver={(event) => {
                      if (!canDrop) return;
                      event.preventDefault();
                      event.stopPropagation();
                      reorder.trackOver(event);
                    }}
                    onDrop={(event) => {
                      event.stopPropagation();
                      handlePanelDrop(event);
                    }}
                    className={cn(
                      "border rounded-md bg-muted/30 px-3 py-2 min-h-[2.5rem] grid grid-cols-[1fr_auto_auto] items-center gap-3",
                      reorder.dragIndex === i && "border-dashed opacity-40",
                    )}
                  >
                    <div className="flex flex-wrap items-center gap-2 min-w-0">
                      {disabled || lockStructure ? (
                        <code className={cn(paramTokenClass, "text-xs", !nameOk && "text-destructive")}>
                          {`{{${param.name}}}`}
                        </code>
                      ) : (
                        <label
                          className={cn(
                            paramTokenClass,
                            "inline-flex items-center gap-0 text-xs rounded-md border border-transparent px-1.5 py-0.5 -mx-1.5 hover:border-input hover:bg-background focus-within:border-ring focus-within:bg-background focus-within:ring-1 focus-within:ring-ring",
                            !nameOk && "text-destructive",
                          )}
                          aria-label={t("rulesRegistry.parametersPanelNameLabel")}
                        >
                          <span className="select-none">{"{{"}</span>
                          <input
                            value={param.name}
                            onChange={(e) => setAt(i, { name: e.target.value })}
                            className="bg-transparent outline-none max-w-[14rem] p-0"
                            style={{ width: `${param.name.length || 1}ch` }}
                            spellCheck={false}
                          />
                          <span className="select-none">{"}}"}</span>
                        </label>
                      )}
                      <ParameterValueInput
                        type={param.type}
                        value={defaultRaw}
                        disabled={disabled}
                        onChange={(raw) => setAt(i, { value: parseParamValue(param.type, raw) })}
                        aria-label={param.name}
                        lock={{
                          // Empty → unlocked (must be fillable at apply). Filled → locked
                          // unless the author explicitly unlocked it.
                          locked:
                            !isUnboundParameterValue(param.value) && !unlocked.includes(param.name),
                          onToggle:
                            disabled || isUnboundParameterValue(param.value)
                              ? undefined
                              : (locked) =>
                                  setUnlocked(
                                    locked
                                      ? unlocked.filter((name) => name !== param.name)
                                      : [...unlocked.filter((name) => name !== param.name), param.name],
                                  ),
                        }}
                      />
                    </div>
                    {disabled || lockStructure ? (
                      <Badge variant="outline" className="text-[10px] font-medium">
                        {typeLabel(param.type)}
                      </Badge>
                    ) : (
                      <Select
                        // Legacy "regex" collapses to string — same input, no separate type.
                        value={param.type === "regex" ? "string" : param.type}
                        onValueChange={(v) =>
                          setAt(i, { type: v as RuleParameter["type"], value: null })
                        }
                      >
                        <SelectTrigger
                          className="h-6 text-[11px] w-[7.5rem]"
                          aria-label={t("rulesRegistry.parametersPanelTypeLabel")}
                        >
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent position="popper">
                          {(SQL_PARAMETER_TYPES as readonly RuleParameter["type"][]).includes(
                            param.type === "regex" ? "string" : param.type,
                          )
                            ? null
                            : (
                              <SelectItem value={param.type} className="text-xs">
                                {typeLabel(param.type)}
                              </SelectItem>
                            )}
                          {SQL_PARAMETER_TYPES.map((type) => (
                            <SelectItem key={type} value={type} className="text-xs">
                              {typeLabel(type)}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    )}
                    {!disabled && !lockStructure ? (
                      <button
                        type="button"
                        aria-label={t("rulesRegistry.parametersPanelRemove")}
                        className="text-muted-foreground hover:text-destructive transition-colors"
                        onClick={() => removeAt(i)}
                      >
                        <X className="h-3.5 w-3.5" />
                      </button>
                    ) : (
                      <span />
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
}

interface RegistryRuleFormDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** Set when editing an existing draft rule (definition + tags fully editable). */
  editingRule: RegistryRuleOut | null;
  /** Set when opening a rule read-only (any status, including the one being edited). */
  viewingRule: RegistryRuleOut | null;
  labelDefinitions: LabelDefinition[];
  /** Called after a successful save/create. Receives the (possibly newly created) rule_id. */
  onSaved: (ruleId?: string) => void;
  /**
   * "dialog" (default) renders the classic modal used for creating a new
   * rule. "page" renders the same fields inline (no Dialog/overlay chrome)
   * for embedding on a routed detail page — see registry-rules.$ruleId.tsx
   * and registry-rules.new.tsx.
   */
  variant?: "dialog" | "page";
  /** Controlled top-level page tab (e.g. synced to a `?tab=` URL param). Falls back to internal state when omitted. */
  activeTab?: PageTab;
  onActiveTabChange?: (tab: PageTab) => void;
  /**
   * Notified whenever the dirty (unsaved-changes) state changes, so the
   * routed page can drive an unsaved-changes navigation guard. Always
   * `true` while creating a new rule (nothing to diff against) and `false`
   * once saved/submitted.
   */
  onDirtyChange?: (dirty: boolean) => void;
  /**
   * Controls the "As JSON" dialog from outside the component — e.g. the
   * routed detail page's "…" menu opens it (in apply-to-form mode, item 11)
   * for an existing rule, since the inline "As JSON" button is only shown
   * while creating. Falls back to internal state when omitted.
   */
  jsonDialogOpen?: boolean;
  onJsonDialogOpenChange?: (open: boolean) => void;
  /**
   * "page" variant only: extra action controls (e.g. the routed detail
   * page's Approve/Reject buttons + the "…" actions menu) rendered inline,
   * immediately after the Save/Submit buttons, in the single top-right
   * header action row — mirroring the Monitored Table / Table Space headers
   * where the action buttons and the ⋮ menu sit together (B2-7). Ignored in
   * the dialog variant.
   */
  headerActions?: ReactNode;
  /**
   * Called after a pending rule is saved (if dirty) so the parent can
   * publish it. When set on a ``pending_approval`` edit, Save/Submit are
   * replaced by "Edit and approve".
   */
  onApprove?: () => Promise<void>;
  /**
   * "page" variant only: the page's title block (name + status/version)
   * badges). Rendered on the LEFT of the single top-right header row so the
   * title and the Save/Submit + Approve/Reject + "…" actions share one line
   * (B2-78) — no dropped action row, no extra vertical gap above the tabs.
   * Ignored in the dialog variant (which renders its own DialogTitle).
   */
  headerTitle?: ReactNode;
  /**
   * "page" variant only: the pending-approval banner, rendered below the
   * header row (as on the Monitored Table page). It receives the form's
   * Approve / "Edit and approve" button, which then sits in the banner with
   * the route's other review actions instead of in the header.
   */
  pendingBanner?: (approveAction: ReactNode) => ReactNode;
  /**
   * Optional AI proposal to apply once on mount (describe-a-rule handoff from
   * a monitored table). Cleared by the parent after pass; the form applies it
   * via the same path as Build-with-AI.
   */
  initialAiProposal?: AiGenerateRuleOut | null;
}

function extractApiError(err: unknown, fallback: string): string {
  const axErr = err as { response?: { data?: { detail?: string } } };
  return axErr?.response?.data?.detail ?? fallback;
}

/**
 * Deterministic JSON serialization (object keys sorted recursively) so two
 * snapshots built from the same logical values compare equal regardless of
 * insertion order — tags/parameters can be re-keyed as the owner edits
 * them without spuriously flipping `isDirty`.
 */
function stableStringify(value: unknown): string {
  const sort = (val: unknown): unknown => {
    if (Array.isArray(val)) return val.map(sort);
    if (val && typeof val === "object") {
      const obj = val as Record<string, unknown>;
      const sorted: Record<string, unknown> = {};
      for (const k of Object.keys(obj).sort()) sorted[k] = sort(obj[k]);
      return sorted;
    }
    return val;
  };
  return JSON.stringify(sort(value));
}

/** Snapshot of every editable field, used to detect unsaved changes against the last-persisted rule. */
interface RuleEditSnapshot {
  name: string;
  description: string;
  dimension: string;
  severity: string;
  passThreshold: number | null;
  owner: string;
  tags: Record<string, string>;
  mode: RegistryMode;
  polarity: Polarity;
  errorMessage: string;
  filter: string;
  functionName: string;
  paramRawValues: Record<string, string>;
  sqlPredicate: string;
  sqlSlots: RuleSlot[];
  /** SQL/low-code: typed `{{name}}` values entered per column when the rule is applied. */
  sqlParameters: RuleParameter[];
  nativeSlots: RuleSlot[];
  /** apply-on-tag: per-slot `class.*` tag map (slot name -> tags). Hydrated
   * from / persisted to `user_metadata.slot_tags`. */
  slotTags: Record<string, string[]>;
  /** Parameter names that may be overridden at apply time. Empty = all fixed. */
  overridableParameters: string[];
  lowcodeAst: LowcodeAstV2;
  groupBy: string;
  authorKind: CreateRegistryRuleInAuthorKind | undefined;
}

/**
 * The subset of a snapshot that a publish actually freezes into
 * `dq_rule_versions` — i.e. everything except the fields that live only on the
 * mutable rule row. Diffing two of these answers "is there a revision worth
 * re-approving?", as opposed to `isDirty`'s "is there anything unsaved?".
 */
function publishablePart(snapshot: RuleEditSnapshot): Omit<RuleEditSnapshot, "owner" | "authorKind"> {
  const { owner: _owner, authorKind: _authorKind, ...publishable } = snapshot;
  return publishable;
}

function sqlSlotsAndParameters(rule: RegistryRuleOut): { slots: RuleSlot[]; parameters: RuleParameter[] } {
  if (rule.mode !== "sql" && rule.mode !== "lowcode") return { slots: [], parameters: [] };
  return {
    slots: rule.definition?.slots ?? [],
    parameters: rule.definition?.parameters ?? [],
  };
}

function withMissingRequiredTagRows(snapshot: RuleEditSnapshot, definitions: LabelDefinition[]): RuleEditSnapshot {
  const tags = addMissingRequiredTags(snapshot.tags, definitions);
  return tags === snapshot.tags ? snapshot : { ...snapshot, tags };
}

function snapshotFromRule(rule: RegistryRuleOut): RuleEditSnapshot {
  const md = (rule.user_metadata ?? {}) as Record<string, unknown>;
  const asString = (k: string) => (typeof md[k] === "string" ? (md[k] as string) : "");
  const asIntOrNull = (k: string): number | null => {
    const v = md[k];
    const n = typeof v === "number" ? v : typeof v === "string" ? parseInt(v, 10) : NaN;
    return Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : null;
  };
  const tags: Record<string, string> = {};
  for (const [k, v] of Object.entries(md)) {
    if (k === RESERVED_NAME_KEY || k === RESERVED_DESCRIPTION_KEY || k === RESERVED_DIMENSION_KEY || k === RESERVED_SEVERITY_KEY || k === RESERVED_PASS_THRESHOLD_KEY) continue;
    if (typeof v === "string") tags[k] = v;
  }
  const isNative = rule.mode === "dqx_native";
  const paramRawValues: Record<string, string> = {};
  if (isNative) {
    for (const p of rule.definition?.parameters ?? []) paramRawValues[p.name] = paramValueToRaw(p.value);
  }
  const body = (rule.definition?.body ?? {}) as Record<string, unknown>;
  const storedAst = body.lowcode_ast;
  // Restore the SQL predicate text from whichever key was used — joins are not
  // round-trippable from a raw sql_query string, so sqlJoins always starts empty
  // on load; the body type is re-derived from join presence on next save.
  const sqlPredicate = isNative
    ? ""
    : rule.mode === "sql" && typeof body.sql_query === "string"
      ? String(body.sql_query)
      : String(body.predicate ?? "");
  return {
    name: asString(RESERVED_NAME_KEY),
    description: asString(RESERVED_DESCRIPTION_KEY),
    dimension: asString(RESERVED_DIMENSION_KEY),
    severity: asString(RESERVED_SEVERITY_KEY),
    passThreshold: asIntOrNull(RESERVED_PASS_THRESHOLD_KEY),
    owner: rule.owner ?? "",
    tags,
    mode: rule.mode,
    polarity: rule.polarity ?? "pass",
    errorMessage: rule.definition?.error_message ?? "",
    filter: rule.definition?.filter ?? "",
    functionName: isNative ? String((rule.definition?.body ?? {}).function ?? "") : "",
    paramRawValues,
    sqlPredicate,
    sqlSlots: isNative ? [] : sqlSlotsAndParameters(rule).slots,
    sqlParameters: isNative ? [] : sqlSlotsAndParameters(rule).parameters,
    nativeSlots: isNative ? (rule.definition?.slots ?? []) : [],
    slotTags: slotTagsFromUserMetadata(md),
    overridableParameters: [...explicitOverridableParametersFromUserMetadata(md)].sort(),
    lowcodeAst: rule.mode === "lowcode" && isV2Ast(storedAst) ? storedAst : EMPTY_LOWCODE_AST,
    groupBy: rule.mode === "lowcode" && typeof body.group_by === "string" ? body.group_by : "",
    authorKind: rule.author_kind ?? undefined,
  };
}

/** A new rule starts with one reusable column slot already declared (matching
 * dqlake's ColumnsUsedPanel, which seeds `column_1`/ANY) so authors don't have
 * to add the first slot by hand. Surfaces only in SQL / Low-Code mode; ignored
 * by native `buildDefinition`. */
const seededFirstSlot = (): RuleSlot => ({ name: "column_1", family: "any", position: 0, cardinality: "one" });

/** A new lowcode rule starts with one condition row already declared (same
 * seeding precedent as {@link seededFirstSlot}) so the author lands on a
 * ready-to-edit row instead of an empty builder with just "Add condition"
 * buttons. Defaults the column ref to the first declared slot, matching
 * `LowcodeBuilder`'s own `defaultColumnRef` fallback for added rows. */
const seededFirstLowcodeRow = (columnRef: string): AnyRow => ({
  kind: "row",
  combinator: null,
  column_ref: columnRef,
  operator: "is null",
  value: null,
});

/** Pristine defaults the "create new rule" hydration branch resets the form to — mirrors {@link snapshotFromRule}'s shape so an untouched new-rule form reads as clean (not dirty). */
const PRISTINE_NEW_SNAPSHOT: RuleEditSnapshot = {
  name: "",
  description: "",
  dimension: "",
  severity: "",
  passThreshold: null,
  owner: "",
  tags: {},
  mode: "lowcode",
  polarity: "pass",
  errorMessage: "",
  filter: "",
  functionName: "",
  paramRawValues: {},
  sqlPredicate: "",
  sqlSlots: [seededFirstSlot()],
  sqlParameters: [],
  nativeSlots: [],
  slotTags: {},
  overridableParameters: [],
  lowcodeAst: EMPTY_LOWCODE_AST,
  groupBy: "",
  authorKind: "human",
};

const CROSS_TABLE_SQL_DOCS_URL = "https://databrickslabs.github.io/dqx/docs/studio/authoring/create-a-rule/cross-table-rules/#custom-sql";
const ROW_VS_DATASET_DOCS_URL = "https://databrickslabs.github.io/dqx/docs/studio/authoring/create-a-rule/row-and-dataset-level/";

export function RegistryRuleFormDialog({
  open,
  onOpenChange,
  editingRule,
  viewingRule,
  labelDefinitions,
  onSaved,
  variant = "dialog",
  activeTab: controlledActiveTab,
  onActiveTabChange,
  onDirtyChange,
  jsonDialogOpen: controlledJsonDialogOpen,
  onJsonDialogOpenChange,
  headerActions,
  onApprove,
  headerTitle,
  pendingBanner,
  initialAiProposal = null,
}: RegistryRuleFormDialogProps) {
  const { t } = useTranslation();
  // Pick one example prompt per dialog open — empty deps so it doesn't reshuffle on keystrokes.
  const aiExampleKey = useMemo(() => pickAiExampleKey(AI_EXAMPLE_COUNT), []);
  const sourceRule = editingRule ?? viewingRule;
  // Read-only only applies when explicitly viewing a rule (viewingRule set).
  // Creating a new rule also has editingRule === null, so gating on that
  // alone would incorrectly lock the create form.
  const readOnly = viewingRule !== null;
  const isEditing = editingRule !== null;
  // Editing an already-published (version > 0) rule is the edit-in-place
  // REVISION path: Save persists the revision while the rule stays
  // approved-at-vN ("Modified since vN"), and Submit sends it back through the
  // approval gate to be re-published as vN+1. The footer labels switch to this
  // "revision" wording (Save / Submit for review) instead of the draft-author
  // wording (Save draft / Save & submit).
  const isPublishedRevision = editingRule !== null && editingRule.version > 0;

  const { data: fnData } = useListCheckFunctions();
  const checkFunctions = useMemo(() => fnData?.data?.functions ?? [], [fnData]);

  const dimensionValues = useMemo(
    () => labelDefinitions.find((d) => d.key === RESERVED_DIMENSION_KEY)?.values ?? [],
    [labelDefinitions],
  );
  const dimensionDescriptions = useMemo(
    () => labelDefinitions.find((d) => d.key === RESERVED_DIMENSION_KEY)?.value_descriptions ?? {},
    [labelDefinitions],
  );
  const severityValues = useMemo(
    () => orderSeverityValuesForDisplay(labelDefinitions.find((d) => d.key === RESERVED_SEVERITY_KEY)?.values ?? []),
    [labelDefinitions],
  );
  const tagDefinitions = useMemo(
    () => labelDefinitions.filter((d) => d.key !== RESERVED_DIMENSION_KEY && d.key !== RESERVED_SEVERITY_KEY),
    [labelDefinitions],
  );
  // Default dimension/severity plus every defaulted or mandatory tag. This is
  // also the create form's dirty-tracking baseline, so seeded values are clean.
  const newRuleDefaults = useMemo(() => {
    const defaultOf = (key: string) => {
      const def = labelDefinitions.find((d) => d.key === key);
      return def?.default_value && def.values.includes(def.default_value) ? def.default_value : "";
    };
    return {
      dimension: defaultOf(RESERVED_DIMENSION_KEY),
      severity: defaultOf(RESERVED_SEVERITY_KEY),
      tags: seedTagDefaults({}, tagDefinitions),
    };
  }, [labelDefinitions, tagDefinitions]);
  const requiredTagKeys = useMemo(
    () => tagDefinitions.filter((d) => d.required).map((d) => d.key),
    [tagDefinitions],
  );

  const [mode, setMode] = useState<RegistryMode>("dqx_native");
  const [decisionPointChosen, setDecisionPointChosen] = useState(false);
  // SQL-mode row/table granularity and the keys a row-level check merges back
  // on. Only a real choice for a `sql_query` body — a bare predicate compiles to
  // `sql_expression` and is row-level by construction. Hydrated from a loaded
  // rule's `merge_columns` so an existing rule reopens at the granularity it
  // actually runs at rather than at a default that would silently rewrite it.
  const [sqlGranularity, setSqlGranularity] = useState<RuleGranularity>("row");
  const [sqlMergeColumns, setSqlMergeColumns] = useState("");
  const [internalPageTab, setInternalPageTab] = useState<PageTab>("about");
  const pageTab = controlledActiveTab ?? internalPageTab;
  const setPageTab = useCallback(
    (tab: PageTab) => {
      setInternalPageTab(tab);
      // Skip no-op switches (e.g. validate() jumping to the tab already open)
      // so the routed page never pushes a duplicate history entry.
      if (tab !== pageTab) onActiveTabChange?.(tab);
    },
    [onActiveTabChange, pageTab],
  );
  const [functionName, setFunctionName] = useState("");
  const [paramRawValues, setParamRawValues] = useState<Record<string, string>>({});
  const [sqlPredicate, setSqlPredicate] = useState("");
  /** Joins declared in the SQL editor. An empty array = single-table SQL (predicate);
   * one or more joins = cross-table SQL (sql_query) — derived at save time via
   * compileJoinsToSql, no separate body-type flag needed. */
  const [sqlSlots, setSqlSlots] = useState<RuleSlot[]>([]);
  const [sqlParameters, setSqlParameters] = useState<RuleParameter[]>([]);
  // Low-Code authoring state (shares `sqlSlots` for its "Columns used"
  // placeholders — the row/aggregate pickers bind to the same declared
  // slots). `lowcodeAst` holds the row stack + joins; `groupBy` is the raw
  // group-by SQL string (advanced). Both are persisted under the rule's body
  // (`lowcode_ast` / `group_by`) for re-editing, alongside the compiled SQL.
  const [lowcodeAst, setLowcodeAst] = useState<LowcodeAstV2>(EMPTY_LOWCODE_AST);
  const [groupBy, setGroupBy] = useState("");
  // A guarded rule-type change awaiting confirmation. `choice` is the
  // decision-point selection (target mode + optional native fn) applied by
  // performModeSwitch when the author confirms.
  const [modeSwitch, setModeSwitch] = useState<{ direction: ModeSwitchDirection; choice: DecisionPointChoice } | null>(
    null,
  );
  // item 5: cache the last Low-Code AST + group-by when leaving Low-Code for
  // SQL, so switching back RESTORES the built conditions instead of a blank
  // stack (covers flitting between the two). The cache is honored only when the
  // SQL still matches what the cached AST compiles to; if the SQL was
  // hand-edited away from that, the built conditions can't be reconstructed —
  // the cache is dropped and the builder is cleared with a warning.
  const lowcodeCacheRef = useRef<{ ast: LowcodeAstV2; groupBy: string } | null>(null);
  // The SQL this form last WROTE into the editor by translating the builder.
  // While the editor still holds exactly that, re-entering the SQL tab may
  // refresh it from the builder; the moment the author types over it, their text
  // is the source of truth and tabbing between the two surfaces must leave it
  // alone. Null when the editor holds nothing of ours (authored from scratch).
  const autoTranslatedSqlRef = useRef<string | null>(null);
  // Whether the author has touched the builder since entering it. Decides who
  // owns the rule on the way back to SQL: hand-written SQL normally survives a
  // look at the builder untouched, but once a row has been edited the builder is
  // what the author last expressed, so it re-translates over the editor.
  const lowcodeEditedRef = useRef(false);
  // CRIT-2: non-null while the editor holds a rule loaded as a cross-table
  // sql_query. Joins aren't round-trippable from a raw sql_query string, so such
  // a rule reopens with sqlJoins=[] and its whole SELECT sitting in the
  // predicate editor; without this marker, buildDefinition would re-emit the
  // SELECT as { predicate }, flipping a valid sql_query into a broken
  // sql_expression. While set, buildSqlBody persists the CURRENT predicate text
  // as sql_query (so edits are saved, not corrupted), preserving these
  // merge_columns. Reset to null on every (re)open of the dialog and on any
  // rule-type change (applyChoice).
  const loadedSqlQueryRef = useRef<{ merge_columns?: string[] } | null>(null);
  // Joined-table columns feed the Low-Code row/aggregate/group-by pickers
  // alongside the declared `{{slot}}` placeholders — qualified as
  // `<fqn>.<col>` so the compiler emits them as raw SQL, not placeholders.
  const joinedColumns = useJoinedColumns(lowcodeAst.joins);
  // DQX Native's slot SET (arity) is fixed by the selected function's
  // column-kind parameters, but each slot's `name`/`family` is author-
  // editable through the same SlotsPanel used by SQL/Low-Code — so, unlike
  // `slots`/`derivedParams` below (which are pure derivations of
  // `selectedFn`), this needs to be real state: seeded fresh whenever the
  // function selection changes, but otherwise left alone so edits persist.
  const [nativeSlots, setNativeSlots] = useState<RuleSlot[]>([]);
  // apply-on-tag: per-slot `class.*` tag map (slot name -> tags), shared across
  // all authoring modes' "Columns used" panel. Round-trips through
  // `user_metadata.slot_tags` (see buildUserMetadata / snapshotFromRule).
  const [slotTags, setSlotTags] = useState<Record<string, string[]>>({});
  const [overridableParameters, setOverridableParameters] = useState<string[]>([]);
  const [errorMessage, setErrorMessage] = useState("");
  // The row filter's compiled SQL (persisted as definition.filter). For
  // native / low-code modes it's built visually (filterAst below) and this
  // string is the compiled output; for SQL mode it's typed in the code editor.
  const [filter, setFilter] = useState("");
  // Native / low-code row-filter builder AST (rows only — a filter is a plain
  // WHERE predicate). Persisted in the rule body as `filter_ast` so it
  // round-trips into the builder (mirrors how `lowcode_ast` is stored); the
  // compiled predicate is what materializes into definition.filter.
  const [filterAst, setFilterAst] = useState<LowcodeAstV2>(EMPTY_LOWCODE_AST);
  const [polarity, setPolarity] = useState<Polarity>("pass");
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [dimension, setDimension] = useState<string>("");
  const [severity, setSeverity] = useState<string>("");
  const [passThreshold, setPassThreshold] = useState<number | null>(null);
  const [tags, setTags] = useState<Record<string, string>>({});
  const [owner, setOwner] = useState("");
  const [ownerDisplayName, setOwnerDisplayName] = useState("");
  // Stashed by PermissionsTab's OwnerGrantDialog when the user picks a new
  // owner and confirms the popup.  Consumed (and cleared) in handleSave
  // right after the rule is persisted.  null = no pending grant.
  const [ownerGrantIntent, setOwnerGrantIntent] = useState<OwnerGrantIntent | null>(null);
  // Stashed when create returns HTTP 409 duplicate_rule — owner must confirm
  // before we re-submit with allow_duplicate=true.
  const [pendingDuplicateConfirm, setPendingDuplicateConfirm] = useState<{
    message: string;
    thenSubmit: boolean;
    rationale?: string | null;
  } | null>(null);
  const [nameError, setNameError] = useState<string | null>(null);
  const [authorKind, setAuthorKind] = useState<CreateRegistryRuleInAuthorKind | undefined>(undefined);
  const [pendingNativeArgs, setPendingNativeArgs] = useState<Record<string, unknown> | null>(null);
  // Typed column slots carried by an AI proposal (item B2-32), stashed
  // alongside `pendingNativeArgs` and flushed once the function catalog
  // resolves. Preserves the model's chosen slot names/families instead of
  // re-seeding canonical `column_N` slots. `null` = no AI slots to apply.
  const [pendingNativeSlots, setPendingNativeSlots] = useState<RuleSlot[] | null>(null);
  // "As JSON" surface (item 11, P24-C) — edits round-trip back into the form
  // state below via `applyParsedToForm`, for both the create form and
  // in-place editing of an existing rule. The open state can be driven
  // externally (the routed detail page's "…" menu, for the editing case)
  // since the inline trigger button is only rendered while creating.
  const [internalJsonDialogOpen, setInternalJsonDialogOpen] = useState(false);
  const jsonDialogOpen = controlledJsonDialogOpen ?? internalJsonDialogOpen;
  const setJsonDialogOpen = useCallback(
    (next: boolean) => {
      setInternalJsonDialogOpen(next);
      onJsonDialogOpenChange?.(next);
    },
    [onJsonDialogOpenChange],
  );

  // Pass-threshold feature flag + workspace default (for monospace placeholder).
  const thresholdEnabled = usePassThresholdEnabled();
  const defaultThreshold = useDefaultPassThreshold();

  // AI — Build-with-AI (full-form generate) + per-field suggest.
  const aiAvailability = useAiAvailability();
  const [aiDescription, setAiDescription] = useState("");
  const [aiBusy, setAiBusy] = useState(false);
  // Auto-grow the Build-with-AI textarea so long prompts don't scroll,
  // matching dqlake's BuildWithAiBanner.
  const aiTextareaRef = useRef<HTMLTextAreaElement>(null);
  useEffect(() => {
    const el = aiTextareaRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${el.scrollHeight}px`;
  }, [aiDescription]);
  const generateRuleMutation = useAiGenerateRule();
  const suggestFieldMutation = useAiSuggestField();
  const [suggestingField, setSuggestingField] = useState<string | null>(null);

  // (Re)hydrate the local draft whenever the dialog opens for a
  // different rule (or opens fresh for creation). Keyed on open + rule_id via
  // a ref so we don't re-run on every parent re-render that hands us a new
  // `sourceRule` object identity for the same underlying rule.
  //
  // The key also carries the rule's server revision. The routed page can render
  // a cached copy first (e.g. coming back from the list right after a save)
  // and the fresh one a moment later; reloading on the newer revision keeps a
  // saved draft from reading as its pre-save state. A newer revision never
  // replaces the author's own unsaved edits.
  const rehydrateKeyRef = useRef<string | null>(null);
  const hydratedRuleIdRef = useRef<string | null>(null);
  const loadedKeyRef = useRef<string | null>(null);
  // Set each render below: whether the form still shows what it last loaded, and
  // whether it already equals the rule as given (then a newer revision needs no reload).
  const unchangedSinceLoadRef = useRef(true);
  const matchesSourceRef = useRef(true);
  useEffect(() => {
    if (!open) return;
    const ruleKey = `${open}:${sourceRule?.rule_id ?? "new"}`;
    const revision = sourceRule ? `${sourceRule.status}:${sourceRule.version}:${sourceRule.updated_at ?? ""}` : "";
    const key = `${ruleKey}:${revision}`;
    if (rehydrateKeyRef.current === key) return;
    if (hydratedRuleIdRef.current === ruleKey) {
      // Only the revision changed. Keep the author's unsaved edits; when the form
      // already equals the newer copy (their own save), adopt it without reloading,
      // which would reset tabs, the AI prompt and the builder's SQL tracking.
      if (!unchangedSinceLoadRef.current) return;
      if (matchesSourceRef.current) {
        rehydrateKeyRef.current = key;
        return;
      }
    }
    rehydrateKeyRef.current = key;
    hydratedRuleIdRef.current = ruleKey;
    // Drop any Low-Code cache from a previous rule/session (item 5) so a
    // reopened dialog never restores conditions that belong to another rule.
    lowcodeCacheRef.current = null;
    // A loaded rule's SQL is the AUTHOR's, never our translation, so it must not
    // be treated as refreshable from the builder.
    autoTranslatedSqlRef.current = null;
    // CRIT-2: cleared here for every (re)open; set below only when loading a
    // stored cross-table sql_query rule.
    loadedSqlQueryRef.current = null;

    const md = (sourceRule?.user_metadata ?? {}) as Record<string, unknown>;
    const asString = (k: string) => (typeof md[k] === "string" ? (md[k] as string) : "");
    const asIntOrNull = (k: string): number | null => {
      const v = md[k];
      const n = typeof v === "number" ? v : typeof v === "string" ? parseInt(v, 10) : NaN;
      return Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : null;
    };
    setName(asString(RESERVED_NAME_KEY));
    setDescription(asString(RESERVED_DESCRIPTION_KEY));
    setDimension(asString(RESERVED_DIMENSION_KEY));
    setSeverity(asString(RESERVED_SEVERITY_KEY));
    setPassThreshold(asIntOrNull(RESERVED_PASS_THRESHOLD_KEY));
    setOwner(sourceRule?.owner ?? "");
    setOwnerDisplayName(sourceRule?.owner_display_name ?? "");
    setOwnerGrantIntent(null);
    setNameError(null);
    setErrorMessage(sourceRule?.definition?.error_message ?? "");
    setFilter(sourceRule?.definition?.filter ?? "");
    // Row filter builder — rehydrate the re-editable AST stored alongside the
    // compiled `filter` predicate (mirrors how `lowcode_ast` companions the
    // low-code SQL). Absent/legacy rules (filter typed as raw SQL) start empty;
    // the compiled `filter` string still round-trips via setFilter above.
    {
      const storedFilterAst = ((sourceRule?.definition?.body ?? {}) as Record<string, unknown>).filter_ast;
      setFilterAst(isV2Ast(storedFilterAst) ? storedFilterAst : EMPTY_LOWCODE_AST);
    }
    setAiDescription("");
    setPendingNativeArgs(null);
    setPendingNativeSlots(null);
    const freeTags: Record<string, string> = {};
    for (const [k, v] of Object.entries(md)) {
      if (k === RESERVED_NAME_KEY || k === RESERVED_DESCRIPTION_KEY || k === RESERVED_DIMENSION_KEY || k === RESERVED_SEVERITY_KEY || k === RESERVED_PASS_THRESHOLD_KEY) continue;
      if (typeof v === "string") freeTags[k] = v;
    }
    setTags(freeTags);
    // apply-on-tag: hydrate the slot -> tags map (nested object, ignored by the
    // string-only `freeTags` loop above). Empty for a brand-new rule.
    setSlotTags(sourceRule ? slotTagsFromUserMetadata(md) : {});
    setOverridableParameters(
      sourceRule ? explicitOverridableParametersFromUserMetadata(md) : [],
    );

    if (sourceRule) {
      setDecisionPointChosen(true);
      setAuthorKind(sourceRule.author_kind ?? undefined);
      setMode(sourceRule.mode);
      // Reset only the uncontrolled tab: when the routed page owns the tab via
      // ?tab=, hydration must not push a navigation (that added a second
      // history entry on every rule open, and clobbered deep-linked tabs).
      setInternalPageTab(DEFAULT_PAGE_TAB);
      setPolarity(sourceRule.polarity ?? "pass");
      if (sourceRule.mode === "dqx_native") {
        const fn = String((sourceRule.definition?.body ?? {}).function ?? "");
        setFunctionName(fn);
        const raw: Record<string, string> = {};
        for (const p of sourceRule.definition?.parameters ?? []) {
          raw[p.name] = paramValueToRaw(p.value);
        }
        setParamRawValues(raw);
        setSqlPredicate("");
        setSqlSlots([]);
        setSqlParameters([]);
        setLowcodeAst(EMPTY_LOWCODE_AST);
        setGroupBy("");
        // Load the persisted slots as-authored (custom names/families
        // preserved) rather than re-deriving canonical ones from the
        // function signature.
        setNativeSlots(sourceRule.definition?.slots ?? []);
      } else {
        const body = (sourceRule.definition?.body ?? {}) as Record<string, unknown>;
        // Restore the SQL predicate text — if a cross-table rule was stored as
        // sql_query, restore that text; otherwise restore predicate. Joins are
        // not round-trippable from a raw sql_query string, so sqlJoins always
        // resets to empty on load (body type is re-derived from join presence at save).
        if (sourceRule.mode === "sql") {
          if (typeof body.sql_query === "string") {
            // CRIT-2: mark the editor as holding a loaded cross-table sql_query
            // so re-saving persists the (possibly edited) text as sql_query
            // rather than mis-emitting { predicate: <full SELECT> }. Preserve
            // merge_columns — dropping them would flip the runtime from a
            // row-level merge to a dataset-level single-row query.
            const mergeCols = Array.isArray(body.merge_columns)
              ? body.merge_columns.filter((c): c is string => typeof c === "string")
              : undefined;
            loadedSqlQueryRef.current = {
              merge_columns: mergeCols && mergeCols.length > 0 ? mergeCols : undefined,
            };
            // Reopen at the granularity the stored body actually runs at: merge
            // columns mean DQX joins the verdict back per row, their absence
            // means one verdict for the whole table.
            setSqlGranularity(mergeCols && mergeCols.length > 0 ? "row" : "dataset");
            setSqlMergeColumns(mergeCols?.join(", ") ?? "");
          } else {
            // A `predicate` body is `sql_expression` — row-level, no merge keys.
            setSqlGranularity("row");
            setSqlMergeColumns("");
          }
          setSqlPredicate(
            typeof body.sql_query === "string"
              ? body.sql_query
              : typeof body.predicate === "string"
                ? body.predicate
                : "",
          );
        } else {
          setSqlGranularity("row");
          setSqlMergeColumns("");
          setSqlPredicate(typeof body.predicate === "string" ? body.predicate : "");
        }
        {
          const { slots, parameters } = sqlSlotsAndParameters(sourceRule);
          setSqlSlots(slots);
          setSqlParameters(parameters);
        }
        setFunctionName("");
        setParamRawValues({});
        // Low-Code rules rehydrate the exact row stack / joins / group-by the
        // author built (stored alongside the compiled SQL) so the visual
        // builder reopens as-authored.
        const storedAst = body.lowcode_ast;
        setLowcodeAst(isV2Ast(storedAst) ? storedAst : EMPTY_LOWCODE_AST);
        setGroupBy(typeof body.group_by === "string" ? body.group_by : "");
      }
    } else {
      // Creating a brand-new rule: default to "human" authorship until an
      // AI affordance is used, and land on the About tab first. The
      // Build-with-AI banner (rendered above the tab strip, see formBody)
      // remains available regardless of which authoring mode is selected.
      setDecisionPointChosen(false);
      setAuthorKind("human");
      setMode("lowcode");
      setInternalPageTab(DEFAULT_PAGE_TAB);
      setFunctionName("");
      setParamRawValues({});
      setSqlPredicate("");
      setSqlGranularity("row");
      setSqlMergeColumns("");
      setSqlSlots([seededFirstSlot()]);
      setSqlParameters([]);
      setNativeSlots([]);
      setLowcodeAst(EMPTY_LOWCODE_AST);
      setGroupBy("");
      setPolarity("pass");
      setFilter("");
    }
  }, [open, sourceRule]);

  const selectedFn = useMemo(
    () => checkFunctions.find((f) => f.name === functionName),
    [checkFunctions, functionName],
  );
  // A native check that accepts `negate` surfaces the PASS/FAIL polarity
  // switcher as an ENABLED control (item 11); one that doesn't shows it frozen
  // (disabled) at its inherent polarity — every DQX check flags the NEGATION
  // of its named assertion (see check_funcs.make_condition), so a
  // non-negatable check's rows PASS when the named condition holds, i.e. the
  // disabled switcher rests at "pass".
  const nativeSupportsNegate = mode === "dqx_native" && fnSupportsNegate(selectedFn);
  // Whether the polarity value should be persisted for this rule: always for
  // SQL / Low-Code, and for a native check only when it supports `negate`.
  const polarityIsMeaningful = mode === "sql" || mode === "lowcode" || nativeSupportsNegate;
  // Pure derivation of the selected function's signature — the canonical
  // slot SET (arity + default names) and non-column parameters. Used to
  // (re-)seed `nativeSlots` whenever the function changes, and directly for
  // `derivedParams` (parameter arity is always fixed by the signature, no
  // renaming concept applies there).
  const { slots: fnDerivedSlots, parameters: derivedParams } = useMemo(
    () => deriveSlotsAndParameters(selectedFn),
    [selectedFn],
  );
  const nativeScalarParams = useMemo(
    () => derivedParams.filter((p) => p.type !== "ref_table" && p.type !== "ref_column"),
    [derivedParams],
  );
  const nativeRefParams = useMemo(
    () => derivedParams.filter((p) => p.type === "ref_table" || p.type === "ref_column"),
    [derivedParams],
  );
  const colorPlaceholders =
    (mode === "sql" || mode === "lowcode" ? sqlParameters.length : nativeScalarParams.length) > 0;

  // After applying an AI proposal for a dqx_native function, we need the
  // function's real parameter list (derived above, once `checkFunctions`
  // resolves) before we know which of the AI's raw `arguments` are
  // non-slot parameters vs. column slots. Stash them here and flush once
  // the function catalog has resolved.
  useEffect(() => {
    if (pendingNativeArgs === null) return;
    if (checkFunctions.length === 0) return;
    if (!selectedFn) {
      // The AI named a function that isn't in the frontend catalog (e.g. an
      // optional module not installed on this deployment). Don't silently drop
      // everything: still surface the AI's raw scalar arguments (best-effort)
      // and any typed slots it carried, then warn the owner that the function
      // couldn't be matched so they can pick a real one. Column-slot arguments
      // are placeholders, so only the non-`{{…}}` scalar args are shown.
      const raw: Record<string, string> = {};
      for (const [key, v] of Object.entries(pendingNativeArgs)) {
        if (v === undefined || v === null) continue;
        const rendered = Array.isArray(v) ? v.join(", ") : String(v);
        if (/^\{\{.*\}\}$/.test(rendered.trim())) continue;
        raw[key] = rendered;
      }
      setParamRawValues(raw);
      if (pendingNativeSlots && pendingNativeSlots.length > 0) setNativeSlots(pendingNativeSlots);
      setPendingNativeArgs(null);
      setPendingNativeSlots(null);
      toast.warning(t("rulesRegistry.aiFunctionUnavailable"));
      return;
    }
    const raw: Record<string, string> = {};
    for (const p of derivedParams) {
      const v = pendingNativeArgs[p.name];
      if (v !== undefined && v !== null) {
        raw[p.name] = Array.isArray(v) ? v.join(", ") : String(v);
      }
    }
    setParamRawValues(raw);
    // Prefer the AI proposal's typed column slots (author-meaningful names +
    // families locked to the check's semantics — item B2-32). Fall back to the
    // canonical `column_N` slots derived from the function signature only when
    // the proposal carried none.
    setNativeSlots(pendingNativeSlots && pendingNativeSlots.length > 0 ? pendingNativeSlots : fnDerivedSlots);
    setPendingNativeArgs(null);
    setPendingNativeSlots(null);
  }, [pendingNativeArgs, pendingNativeSlots, checkFunctions, selectedFn, derivedParams, fnDerivedSlots, t]);

  const queryClient = useQueryClient();
  const createMutation = useCreateRegistryRule();
  const updateMutation = useUpdateRegistryRule();
  const submitMutation = useSubmitRegistryRuleWithRationale();
  const setGrantMut = useSetObjectGrant({ mutation: { onError: () => {} } });
  const removeGrantMut = useRemoveObjectGrant({ mutation: { onError: () => {} } });
  // When the approvals mode will auto-approve this user's submit (#94), the
  // submit buttons publish in one step — relabel them accordingly.
  const { willAutoApprove } = useApprovalsMode();
  const [saving, setSaving] = useState(false);

  const versionsRuleId = sourceRule?.rule_id ?? "";
  // The History tab compares the saved rule with its approved versions.
  const changesTarget = useMemo<RuleChangesTarget | null>(
    () =>
      sourceRule
        ? {
            ruleId: sourceRule.rule_id,
            name: String(sourceRule.user_metadata?.[RESERVED_NAME_KEY] ?? "") || sourceRule.rule_id,
            version: sourceRule.version,
            proposed: sourceRule,
            revision: `${sourceRule.status}:${sourceRule.version}:${sourceRule.updated_at ?? ""}`,
          }
        : null,
    [sourceRule],
  );

  // Rule-level DQ score, fetched here (non-suspending) only to decide the
  // Results tab trigger's enabled state: a rule with zero current
  // applications has no results, so the trigger is disabled with a tooltip
  // telling the owner to apply the rule to a monitored table first. The
  // tab CONTENT re-reads the same query via its own suspense boundary
  // (RuleResultsTab), so the two never disagree. Never refetches on its own
  // (RESULTS_QUERY_OPTIONS) — run-completion invalidation is the only
  // refresh, same as every other score query.
  const ruleScoreQuery = useGetRuleScore(versionsRuleId, undefined, {
    query: { enabled: open && Boolean(sourceRule), select: (d) => d.data, ...RESULTS_QUERY_OPTIONS },
  });
  const ruleScore = ruleScoreQuery.data;
  // Only needed to link the About tab's applied tables to their monitored-table pages.
  const monitoredTablesQuery = useListMonitoredTables(
    {},
    { query: { enabled: open && Boolean(sourceRule) && (ruleScore?.applied_to_count ?? 0) > 0 } },
  );
  const bindingIdByTableFqn = useMemo(() => {
    const result = new Map<string, string>();
    for (const summary of monitoredTablesQuery.data?.data ?? []) {
      result.set(summary.table.table_fqn, summary.table.binding_id);
    }
    return result;
  }, [monitoredTablesQuery.data]);
  const resultsNotApplied = ruleScore !== undefined && ruleResultsState(ruleScore) === "not-applied";
  // A FAILED score fetch also leaves the trigger disabled, but with its own
  // explanatory tooltip + click-to-retry — previously it was silently
  // disabled, indistinguishable from the still-loading state (P3.6).
  const resultsScoreError = ruleScoreQuery.isError;
  // Disabled while there's no saved rule (create flow, like History), the
  // score hasn't loaded yet, or the rule isn't applied anywhere. Tooltip
  // covers new / not-applied / fetch-error; loading alone stays silently disabled.
  const resultsDisabled = !sourceRule || ruleScore === undefined || resultsNotApplied;
  const resultsNeedsApplyTooltip = !sourceRule || resultsNotApplied;

  // Seed a new rule once per open, including when definitions arrive after the
  // dialog opens. Existing author values always win over late-arriving defaults.
  // An edited rule only gains blank rows for mandatory tags it lacks (a tag
  // made mandatory after it was written), so Submit's gate is visible in the
  // Tags editor; defaults are never applied to it.
  const seededKeyRef = useRef<string | null>(null);
  useEffect(() => {
    if (!open || readOnly || labelDefinitions.length === 0) return;
    if (seededKeyRef.current === rehydrateKeyRef.current) return;
    seededKeyRef.current = rehydrateKeyRef.current;
    if (sourceRule) {
      setTags((prev) => addMissingRequiredTags(prev, tagDefinitions));
      return;
    }
    setDimension((prev) => prev || newRuleDefaults.dimension);
    setSeverity((prev) => prev || newRuleDefaults.severity);
    setTags((prev) => seedTagDefaults(prev, tagDefinitions));
  }, [open, readOnly, sourceRule, labelDefinitions, newRuleDefaults, tagDefinitions]);

  // -- Dirty (unsaved-changes) tracking -------------------------------------
  // Editing an existing rule diffs against the last-persisted rule (mirrors
  // dqlake's `useEditRuleState.isDirty`). Creating a new rule diffs against
  // the pristine "just opened the form" defaults instead of always being
  // `true`, so a blank, untouched create form doesn't spuriously trip the
  // unsaved-changes navigation guard.
  const currentSnapshot: RuleEditSnapshot = {
    name,
    description,
    dimension,
    severity,
    passThreshold,
    owner,
    tags,
    mode,
    polarity,
    errorMessage,
    filter,
    functionName,
    paramRawValues,
    sqlPredicate,
    sqlSlots,
    sqlParameters,
    nativeSlots,
    slotTags,
    overridableParameters: [...overridableParameters].sort(),
    lowcodeAst,
    groupBy,
    authorKind,
  };
  // The blank mandatory-tag rows added to an edited rule are placeholders, not
  // edits, so the baseline carries them too.
  const persistedSnapshot = editingRule
    ? withMissingRequiredTagRows(snapshotFromRule(editingRule), tagDefinitions)
    : { ...PRISTINE_NEW_SNAPSHOT, ...newRuleDefaults };
  const isDirty = stableStringify(currentSnapshot) !== stableStringify(persistedSnapshot);
  // What the form showed once it last loaded (the first render after each load),
  // for the rehydrate effect: a newer server copy may only replace the form while
  // it still shows exactly that.
  // Also recorded: the loaded rule's own baseline (the dirty check's), so state the
  // form normalises after loading (tag rows, Low-Code parsing) still counts as unedited.
  const currentSignature = stableStringify(currentSnapshot);
  const persistedSignature = stableStringify(persistedSnapshot);
  const loadedSignatureRef = useRef<string | null>(null);
  const loadedPersistedSignatureRef = useRef<string | null>(null);
  if (loadedSignatureRef.current === null || rehydrateKeyRef.current !== loadedKeyRef.current) {
    loadedKeyRef.current = rehydrateKeyRef.current;
    loadedSignatureRef.current = currentSignature;
    loadedPersistedSignatureRef.current = persistedSignature;
  }
  unchangedSinceLoadRef.current =
    currentSignature === loadedSignatureRef.current || currentSignature === loadedPersistedSignatureRef.current;
  matchesSourceRef.current = !isDirty;
  // Whether anything the APPROVAL GATE cares about changed, which is a strictly
  // narrower question than `isDirty`. A publish freezes mode / definition /
  // polarity / user_metadata into `dq_rule_versions`; owner and author_kind
  // live only on the rule row, so the backend's "modified since publish" check
  // (`RegistryRuleService._compute_modified`) never looks at them. Reassigning
  // ownership therefore takes effect on save with nothing left to review — and
  // submitting it anyway is rejected outright ("No changes to submit"), which
  // used to surface as a save failure on a save that had in fact succeeded.
  const publishableDirty =
    stableStringify(publishablePart(currentSnapshot)) !== stableStringify(publishablePart(persistedSnapshot));

  useEffect(() => {
    if (!open) return;
    onDirtyChange?.(readOnly ? false : isDirty);
  }, [open, readOnly, isDirty, onDirtyChange]);

  // -- Row / table granularity -------------------------------------------
  // Whether the SQL editor holds a full query (granularity is a real choice) or
  // a bare predicate (`sql_expression`, row-level by construction).
  const sqlShape = sqlEditorShape(sqlPredicate);
  const sqlGranularityIsChoice = mode === "sql" && sqlShape === "query";
  const mergeColumnList = useMemo(() => splitTopLevelCommas(sqlMergeColumns), [sqlMergeColumns]);
  // What will ACTUALLY run, per mode — never a stored flag, so the control can't
  // claim a granularity DQX won't honour. Native takes the check's registered
  // `rule_type`; the visual builder asks the compiled body; SQL is the author's
  // choice, forced back to row-level when the text is only a predicate.
  // Compiled once per builder change; granularity and the Test tab both read it.
  const compiledLowcodeBody = useMemo(
    () => (mode === "lowcode" ? compileLowcodeBody(lowcodeAst, groupBy) : null),
    [mode, lowcodeAst, groupBy],
  );
  const effectiveGranularity: RuleGranularity =
    mode === "dqx_native"
      ? selectedFn?.rule_type === "dataset"
        ? "dataset"
        : "row"
      : compiledLowcodeBody
        ? bodyGranularity(compiledLowcodeBody)
        : sqlGranularityIsChoice
          ? sqlGranularity
          : "row";
  // Why granularity isn't the author's to pick here, or undefined while it IS
  // (raw SQL holding a full query). Doubles as the tag's tooltip, so a derived
  // level explains itself. Native splits by level rather than interpolating one
  // sentence: a dataset-level CHECK means "evaluates a group of rows",
  // which is not the same as the single-verdict meaning dataset-level has for a
  // raw SQL query — is_unique, foreign_key and the is_aggr_* family all still
  // attribute their failures to individual rows.
  const granularityFrozenReason =
    mode === "dqx_native"
      ? effectiveGranularity === "row"
        ? t("rulesRegistry.granularityRowByCheck")
        : t("rulesRegistry.granularityDatasetByCheck")
      : mode === "lowcode"
        ? t("rulesRegistry.granularityDerivedFromBuilder")
        : sqlGranularityIsChoice
          ? undefined
          : t("rulesRegistry.granularityFixedByPredicate");

  // Row-level SQL is only row-level if DQX gets keys to merge the verdict back
  // on, and those keys have to be in the query's output. Missing either is the
  // exact shape that raises `InvalidParameterError` at runtime, so both are
  // save-blocking rather than advisory. Folded into `sqlError` so every existing
  // save/submit/test gate picks them up.
  const granularityError = (() => {
    if (!sqlGranularityIsChoice || sqlGranularity !== "row") return null;
    if (mergeColumnList.length === 0) return t("rulesRegistry.granularityMergeColumnsRequired");
    // Only the author's own SELECT can be wrong here — the JOIN-clause branch of
    // buildSqlBody projects the keys itself.
    const scan = stripSqlLineComments(sqlPredicate);
    if (!/^\s*select\b/i.test(scan)) return null;
    const absent = mergeColumnList.filter((ref) => !scan.includes(ref));
    if (absent.length === 0) return null;
    return t("rulesRegistry.granularityMergeColumnsMissingFromQuery", { columns: absent.join(", ") });
  })();

  // A typed SELECT reads the monitored table only through `{{input_view}}`.
  // Omitting it while still referencing a column slot is dead on arrival — DQX
  // resolves the slots to bare identifiers over no relation at all — so it is
  // save-blocking rather than left for the author to discover as a raw
  // UNRESOLVED_COLUMN from Spark.
  const missingInputView =
    mode === "sql" &&
    queryOmitsInputView(
      sqlPredicate,
      sqlSlots.map((s) => s.name),
    )
      ? t("rulesRegistry.sqlMissingInputView", { token: "{{input_view}}" })
      : null;
  const sqlError =
    mode === "sql"
      ? (validateSqlPredicate(sqlPredicate, t) ?? missingInputView ?? granularityError)
      : null;

  // -- Save gating -------------------------------------------------------
  // Names of the selected function's non-column parameters that have no
  // default (i.e. genuinely required) — drives both the red `*` markers on
  // parameter labels below and `canSubmit`'s native-mode check.
  const requiredParamNames = useMemo(() => {
    const required = new Set(
      (selectedFn?.params ?? []).filter((p) => p.required && !COLUMN_KINDS.has(p.kind)).map((p) => p.name),
    );
    // The DQX signature marks `ref_table` optional because the library also
    // accepts an in-memory reference DataFrame (`ref_df_name`). The Studio
    // hides that path entirely — a reference check authored here MUST name a
    // Unity Catalog table — so `ref_table` is effectively mandatory. Force the
    // red `*` + save-gate whenever the function exposes it.
    if ((selectedFn?.params ?? []).some((p) => p.name === "ref_table")) required.add("ref_table");
    return required;
  }, [selectedFn]);
  const nativeRequiredParamsFilled = derivedParams
    .filter((p) => requiredParamNames.has(p.name))
    .every((p) => (paramRawValues[p.name] ?? "").trim().length > 0);
  const slotsHaveValidNames = (slots: RuleSlot[]) => slots.every((s) => SLOT_NAME_PATTERN.test(s.name));
  // Two-tier save gating (P17-A). A DRAFT must stay saveable while it is
  // still incomplete — that is what a draft is for, and the registry holds
  // rules persisted before dimension/severity/required-parameter gating
  // existed (imported YAML, AI proposals, pre-gate builds). Requiring FULL
  // completeness just to persist e.g. a description edit dead-ends those
  // rules: Save sits greyed out until the owner hunts down unrelated
  // fields across tabs — and a draft cloned from a pre-gate approved rule
  // via "Edit as new draft" hits the same wall, so every edit path on such
  // a registry reads as "rules cannot be updated".
  //
  // `canSaveDraft` therefore only requires structural validity — the fields
  // without which `buildDefinition` would persist a malformed body (name,
  // the mode's body source, well-formed slot names, no prohibited SQL).
  // `canSubmit` layers the completeness requirements (severity, dimension,
  // required parameters) on top and gates "Save & submit" / "Submit for
  // approval" — the quality bar moves to the review boundary instead of
  // blocking persistence. Low-Code gates on its compiled predicate being
  // non-empty (at least one fully-built condition row).
  // Compiled low-code predicate — non-empty only once at least one row
  // fully compiles (a column/aggregate + operator + any required value).
  // Drives Low-Code's structural-validity gate the way `sqlPredicate` does
  // for SQL mode.
  const lowcodePredicate = mode === "lowcode" ? compileAstToSql(lowcodeAst).trim() : "";
  // A Low-Code rule that folds joins and/or group-by into a dataset-level
  // sql_query can't be row-tested (only the row predicate reaches the runner),
  // so the Test tab hides its surface. Reuses compileLowcodeBody's own
  // classification so the gate never drifts from what actually materializes.
  const lowcodeAdvanced = mode === "lowcode" && lowcodeHasAdvancedShape(lowcodeAst, groupBy);

  // -- Unused-slot detection (B5) -------------------------------------------
  // Derive which declared slots are NOT referenced anywhere in the effective
  // rule body + filter. A slot is "used" when:
  //   Native: its {{slotName}} placeholder appears in the serialized nativeArguments
  //           output (all slots bound to a function parameter) OR in the filter.
  //   SQL:    {{slotName}} appears in sqlPredicate, a join's column_ref (plain
  //           slot refs, not qualified joined-table refs), OR the filter.
  //   Lowcode: slotName appears as a plain column_ref in rows/joins, OR
  //            {{slotName}} appears in groupBy or the filter.
  //
  // Conservative: we only block when we're confident a slot is unreferenced.
  // The check runs on the effective current slots for the active mode.
  const unusedSlots = useMemo((): RuleSlot[] => {
    if (mode === "dqx_native") {
      if (!functionName.trim()) return []; // no function yet — can't classify
      const args = nativeArguments(nativeSlots, selectedFn);
      // Serialize the args values to a flat string to search for {{slotName}}
      const serialized = JSON.stringify(args);
      return nativeSlots.filter((s) => {
        if (serialized.includes(`{{${s.name}}}`)) return false;
        if (filter.includes(`{{${s.name}}}`)) return false;
        return true;
      });
    }
    if (mode === "sql") {
      return sqlSlots.filter((s) => {
        if (sqlPredicate.includes(`{{${s.name}}}`)) return false;
        if (filter.includes(`{{${s.name}}}`)) return false;
        return true;
      });
    }
    if (mode === "lowcode") {
      // Every plain (non-qualified) column the AST references — LHS column_ref,
      // RHS value (a `{ $col }` reference at any depth: scalar, `between` bound,
      // `in` entry, or an aggregated row's comparison spec), and join keys.
      const astRefs = collectAstColumnRefs(lowcodeAst);
      return sqlSlots.filter((s) => {
        if (astRefs.has(s.name)) return false;
        if (groupBy.includes(`{{${s.name}}}`)) return false;
        if (filter.includes(`{{${s.name}}}`)) return false;
        return true;
      });
    }
    return [];
  }, [mode, functionName, nativeSlots, selectedFn, sqlSlots, sqlPredicate, lowcodeAst, groupBy, filter]);

  const sqlParamsActive = mode === "sql" || mode === "lowcode";
  // A declared parameter no condition references is a mistake in both SQL and
  // the visual builder (whose compiled condition carries `{{param}}` for every
  // parameter value), so it blocks saving the same way an unused column does.
  const unusedParameters =
    mode === "sql"
      ? sqlParameters.filter((p) => !sqlPredicate.includes(`{{${p.name}}}`))
      : mode === "lowcode"
        ? sqlParameters.filter((p) => !lowcodePredicate.includes(`{{${p.name}}}`))
        : [];
  const slotNameSet = new Set(sqlSlots.map((s) => s.name));
  const parameterNamesValid =
    !sqlParamsActive ||
    (sqlParameters.every((p) => SLOT_NAME_PATTERN.test(p.name)) &&
      new Set(sqlParameters.map((p) => p.name)).size === sqlParameters.length);
  const collidingParameters = sqlParamsActive
    ? sqlParameters.filter((p) => slotNameSet.has(p.name))
    : [];

  // Row filter (issue #1823). A registry rule is table-agnostic — its filter
  // names `{{slot}}` placeholders, not real columns — so there is no table to
  // run Spark analysis against here; that happens where the rule is applied to
  // a table (Apply Rules → row filter). What CAN be known here blocks the
  // draft: prohibited SQL / a statement terminator (the same guard the
  // condition uses), and a `{{ref}}` that is neither a declared column nor a
  // parameter — the editor already squiggles it, and the materializer would
  // leave it unreplaced, so the run would fail on it.
  const filterSlots = mode === "dqx_native" ? nativeSlots : sqlSlots;
  const filterRefNames = [
    ...filterSlots.map((s) => s.name),
    ...(sqlParamsActive ? sqlParameters.map((p) => p.name) : []),
  ];
  const unknownFilterRefs = findUnknownRefs(filter, filterRefNames);
  const unbalancedFilterError = t("monitoredTables.rowFilterUnbalancedParentheses");
  const clientFilterError =
    validateSqlPredicate(filter, t) ??
    (unknownFilterRefs.length > 0
      ? t("rulesRegistry.filterUnknownReferences", {
          names: unknownFilterRefs.map((n) => `{{${n}}}`).join(", "),
        })
      : null) ??
    (ruleFilterBlockingReason(filter, null) ? unbalancedFilterError : null);
  // Beyond those client-side checks, a changed filter is run through Spark
  // analysis against a typed NULL column per slot (no table exists here). The
  // slot families only approximate real column types, so an analysis failure is
  // an amber warning and never blocks Save / Submit. Only a filter that is not
  // one expression (unbalanced parentheses) blocks, as `filterError` below.
  // Never on open: only once the filter or its slots differ from the saved rule.
  const persistedFilterSlots = mode === "dqx_native" ? persistedSnapshot.nativeSlots : persistedSnapshot.sqlSlots;
  const filterAnalysisEnabled =
    !readOnly &&
    clientFilterError === null &&
    ruleFilterAnalysisKey(filter, filterSlots) !== ruleFilterAnalysisKey(persistedSnapshot.filter, persistedFilterSlots);
  const filterAnalysis = useRuleFilterAnalysis(filter, filterSlots, filterAnalysisEnabled);
  const filterError =
    clientFilterError ?? (ruleFilterBlockingReason(filter, filterAnalysis) ? unbalancedFilterError : null);

  const structurallyValid =
    mode === "dqx_native"
      ? functionName.trim().length > 0 && slotsHaveValidNames(nativeSlots)
      : mode === "sql"
        ? sqlPredicate.trim().length > 0 &&
          sqlError === null &&
          slotsHaveValidNames(sqlSlots) &&
          parameterNamesValid &&
          collidingParameters.length === 0
        : lowcodePredicate.length > 0 &&
          slotsHaveValidNames(sqlSlots) &&
          parameterNamesValid &&
          collidingParameters.length === 0;
  const canSaveDraft =
    name.trim().length > 0 &&
    !nameError &&
    structurallyValid &&
    // Filter blockers: prohibited SQL, unknown {{refs}}, not one expression. Type-based analysis only warns.
    filterError === null &&
    unusedSlots.length === 0 &&
    unusedParameters.length === 0;
  // Mandatory tags gate submission, not draft saves, like severity/dimension.
  const missingTags = missingRequiredTags(tags, tagDefinitions);
  const canSubmit =
    canSaveDraft &&
    severity.trim().length > 0 &&
    dimension.trim().length > 0 &&
    missingTags.length === 0 &&
    (mode !== "dqx_native" || nativeRequiredParamsFilled);
  // An already-approved rule needs an actual REVISION to resubmit —
  // resubmitting anything else would only re-run the (already-passed) approval
  // gate to mint an identical vN+1, which the backend rejects outright. Mirrors
  // the Monitored Table / Table Space headers (ProductHeader's
  // `submitDisabledNoChanges`).
  //
  // Two things count as a revision, and gating on `isDirty` alone got both
  // wrong: unsaved edits to publishable fields (`publishableDirty` — a
  // owner-only edit is dirty but NOT a revision), and edits already SAVED
  // against the published vN (`modified_since_publish` — those leave the form
  // clean, yet the revision is still waiting to be submitted).
  const hasRevisionToSubmit = publishableDirty || (sourceRule?.modified_since_publish ?? false);
  const submitDisabledNoChanges = sourceRule?.status === "approved" && !hasRevisionToSubmit;

  // Human-readable lists of exactly which field(s) each gate is still
  // waiting on, surfaced as tooltips on the disabled buttons (see
  // `footerButtons` below) so a blocked save/submit never looks
  // permanently broken. `missingDraftFieldLabels` mirrors `canSaveDraft`;
  // `missingSubmitFieldLabels` extends it with `canSubmit`'s
  // completeness-only fields.
  const missingDraftFieldLabels: string[] = [];
  if (!name.trim() || nameError) missingDraftFieldLabels.push(t("rulesRegistry.nameLabel"));
  if (mode === "dqx_native") {
    if (!functionName.trim()) missingDraftFieldLabels.push(t("rulesRegistry.conditionLabel"));
    if (!slotsHaveValidNames(nativeSlots)) missingDraftFieldLabels.push(t("rulesRegistry.columnSlotsLabel"));
  } else if (mode === "sql") {
    if (!sqlPredicate.trim() || sqlError) missingDraftFieldLabels.push(t("rulesRegistry.conditionLabel"));
    if (!slotsHaveValidNames(sqlSlots)) missingDraftFieldLabels.push(t("rulesRegistry.columnSlotsLabel"));
    if (!parameterNamesValid) missingDraftFieldLabels.push(t("rulesRegistry.parametersPanelTitle"));
    if (collidingParameters.length > 0)
      missingDraftFieldLabels.push(
        t("rulesRegistry.parameterNameCollision", {
          names: collidingParameters.map((p) => `{{${p.name}}}`).join(", "),
        }),
      );
  } else if (mode === "lowcode") {
    if (!lowcodePredicate) missingDraftFieldLabels.push(t("rulesRegistry.lowcodeConditionsLabel"));
    if (!slotsHaveValidNames(sqlSlots)) missingDraftFieldLabels.push(t("rulesRegistry.columnSlotsLabel"));
  }
  if (filterError) missingDraftFieldLabels.push(t("rulesRegistry.filterLabel"));
  if (unusedSlots.length > 0)
    missingDraftFieldLabels.push(
      t("rulesRegistry.unusedColumnsError", {
        columns: unusedSlots.map((s) => `{{${s.name}}}`).join(", "),
      }),
    );
  if (unusedParameters.length > 0)
    missingDraftFieldLabels.push(
      t("rulesRegistry.unusedParametersError", {
        names: unusedParameters.map((p) => `{{${p.name}}}`).join(", "),
      }),
    );
  const missingSubmitFieldLabels: string[] = [...missingDraftFieldLabels];
  if (!severity.trim()) missingSubmitFieldLabels.push(t("rulesRegistry.severityLabel"));
  if (!dimension.trim()) missingSubmitFieldLabels.push(t("rulesRegistry.dimensionLabel"));
  if (missingTags.length > 0)
    missingSubmitFieldLabels.push(t("rulesRegistry.requiredTagsMissing", { tags: missingTags.join(", ") }));
  if (mode === "dqx_native" && functionName.trim() && !nativeRequiredParamsFilled)
    missingSubmitFieldLabels.push(t("rulesRegistry.requiredParametersLabel"));

  const buildDefinition = (): RuleDefinition => {
    const trimmedError = errorMessage.trim();
    const trimmedFilter = filter.trim();
    // The row-filter builder's re-editable AST, persisted alongside the compiled
    // `filter` predicate so the visual builder reopens as-authored (mirrors how
    // `lowcode_ast` companions the low-code SQL). Only carried for native /
    // low-code modes (SQL mode's filter is a raw code-editor string); omitted
    // when there are no filter rows so unfiltered rules stay clean.
    const filterAstBody = filterAst.rows.length > 0 ? { filter_ast: filterAst } : {};
    if (mode === "sql") {
      // Body type is derived from join presence — mirrors compileLowcodeBody's
      // own classification: no joins → { predicate }; joins present → compile
      // the predicate + joins into { sql_query, merge_columns? }.
      // The runner dispatches on these keys; getting it wrong silently breaks execution.
      //
      // CRIT-2: a cross-table rule loaded from a stored sql_query reopens with
      // sqlJoins=[] (joins aren't round-trippable from raw SQL) and the whole
      // SELECT sitting in the predicate editor. While the rule is still loaded as
      // a cross-table query (loadedSqlQueryRef set), buildSqlBody persists the
      // CURRENT editor text as sql_query — so editing + re-saving keeps it a
      // valid sql_query (preserving merge_columns) instead of flipping it into a
      // broken sql_expression. The ref is cleared on a rule-TYPE change
      // (applyChoice), so an intentional conversion to another mode is honoured;
      // re-declaring joins recompiles regardless.
      const sqlBody = buildSqlBody({
        sqlPredicate,
        sqlJoins: [],
        sqlQueryPassthrough: loadedSqlQueryRef.current,
        // Only pass the toggle when it was a real choice; for a bare predicate
        // buildSqlBody's own row-level path applies and the loaded body's merge
        // columns stay preserved.
        granularity: sqlGranularityIsChoice ? sqlGranularity : undefined,
        mergeColumns: mergeColumnList,
      });
      return {
        body: sqlBody as Record<string, unknown>,
        slots: sqlSlots,
        parameters: sqlParameters.map((p) => ({ name: p.name, type: p.type, value: p.value ?? null })),
        error_message: trimmedError || undefined,
        filter: trimmedFilter || undefined,
      };
    }
    if (mode === "lowcode") {
      // Persist the re-editable AST + group-by alongside the compiled SQL.
      // The compiled `predicate` (simple) or `sql_query` + `merge_columns`
      // (joins/group-by) is what materializes and runs via the existing
      // sql-mode path — the AST is display/edit-only.
      const compiled = compileLowcodeBody(lowcodeAst, groupBy);
      const body: Record<string, unknown> = { lowcode_ast: lowcodeAst, ...filterAstBody };
      if (groupBy.trim()) body.group_by = groupBy.trim();
      if (compiled.predicate !== undefined) body.predicate = compiled.predicate;
      if (compiled.sql_query !== undefined) body.sql_query = compiled.sql_query;
      if (compiled.merge_columns !== undefined) body.merge_columns = compiled.merge_columns;
      return {
        body,
        slots: sqlSlots,
        parameters: sqlParameters.map((p) => ({ name: p.name, type: p.type, value: p.value ?? null })),
        error_message: trimmedError || undefined,
        filter: trimmedFilter || undefined,
      };
    }
    const parameters: RuleParameter[] = derivedParams.map((p) => ({
      ...p,
      value: parseParamValue(p.type, paramRawValues[p.name] ?? ""),
    }));
    return {
      body: { function: functionName, arguments: nativeArguments(nativeSlots, selectedFn), ...filterAstBody },
      slots: nativeSlots,
      parameters,
      error_message: trimmedError || undefined,
      filter: trimmedFilter || undefined,
    };
  };

  const buildUserMetadata = (): Record<string, unknown> => {
    const md: Record<string, unknown> = { ...tags };
    if (name.trim()) md[RESERVED_NAME_KEY] = name.trim();
    if (description.trim()) md[RESERVED_DESCRIPTION_KEY] = description.trim();
    if (dimension) md[RESERVED_DIMENSION_KEY] = dimension;
    if (severity) md[RESERVED_SEVERITY_KEY] = severity;
    if (passThreshold !== null) md[RESERVED_PASS_THRESHOLD_KEY] = passThreshold;
    // apply-on-tag: persist the slot -> tags map, pruning any orphan entry that
    // no longer references a declared slot (e.g. a slot the author removed or
    // renamed) so the stored `slot_tags` never keys off a non-existent slot.
    const currentSlotNames = new Set((mode === "dqx_native" ? nativeSlots : sqlSlots).map((s) => s.name));
    const prunedSlotTags: Record<string, string[]> = {};
    for (const [slot, slotTagList] of Object.entries(slotTags)) {
      if (currentSlotNames.has(slot)) prunedSlotTags[slot] = slotTagList;
    }
    const withSlots = userMetadataWithSlotTags(md, prunedSlotTags);
    // Only persist explicit unlocks of *filled* parameters. Empty ones are
    // always overridable at apply time and must not appear as "locked".
    const currentParams =
      mode === "dqx_native"
        ? derivedParams.map((p) => ({
            name: p.name,
            value: parseParamValue(p.type, paramRawValues[p.name] ?? ""),
          }))
        : sqlParameters;
    const filledNames = new Set(
      currentParams.filter((p) => !isUnboundParameterValue(p.value)).map((p) => p.name),
    );
    const explicitUnlocks = overridableParameters.filter((name) => filledNames.has(name));
    return userMetadataWithOverridableParameters(
      withSlots,
      explicitUnlocks,
      currentParams.map((p) => p.name),
    );
  };

  // Write a parsed "As JSON" edit (item 11) back into the form state. Mirrors
  // the rehydrate branch, but sourced from `parseDqxCheckJson` rather than a
  // stored rule — so editing the JSON is exactly equivalent to editing the
  // visual fields. Native slot names are canonical (`{{column_N}}`) per the
  // parser's documented caveat.
  const applyParsedToForm = (parsed: ParsedCheckDefinition) => {
    const def = parsed.definition;
    const body = (def.body ?? {}) as Record<string, unknown>;
    setMode(parsed.mode);
    setPolarity(parsed.polarity ?? "pass");
    setErrorMessage(def.error_message ?? "");
    setFilter(def.filter ?? "");
    {
      const storedFilterAst = body.filter_ast;
      setFilterAst(isV2Ast(storedFilterAst) ? storedFilterAst : EMPTY_LOWCODE_AST);
    }
    if (parsed.mode === "dqx_native") {
      setFunctionName(String(body.function ?? ""));
      const raw: Record<string, string> = {};
      for (const p of def.parameters ?? []) raw[p.name] = paramValueToRaw(p.value);
      setParamRawValues(raw);
      setNativeSlots(def.slots ?? []);
      setSqlPredicate("");
      setSqlSlots([]);
      setSqlParameters([]);
      setLowcodeAst(EMPTY_LOWCODE_AST);
      setGroupBy("");
    } else {
      setFunctionName("");
      setParamRawValues({});
      setSqlPredicate(typeof body.predicate === "string" ? body.predicate : "");
      setSqlSlots(def.slots ?? []);
      setSqlParameters(def.parameters ?? []);
      if (parsed.mode === "lowcode") {
        const storedAst = body.lowcode_ast;
        setLowcodeAst(isV2Ast(storedAst) ? storedAst : EMPTY_LOWCODE_AST);
        setGroupBy(typeof body.group_by === "string" ? body.group_by : "");
      } else {
        setLowcodeAst(EMPTY_LOWCODE_AST);
        setGroupBy("");
      }
    }
    const md = parsed.userMetadata;
    setName(md[RESERVED_NAME_KEY] ?? "");
    setDescription(md[RESERVED_DESCRIPTION_KEY] ?? "");
    setDimension(md[RESERVED_DIMENSION_KEY] ?? "");
    setSeverity(md[RESERVED_SEVERITY_KEY] ?? "");
    {
      const rawPt = md[RESERVED_PASS_THRESHOLD_KEY];
      const n = typeof rawPt === "string" ? parseInt(rawPt, 10) : NaN;
      setPassThreshold(Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : null);
    }
    const freeTags: Record<string, string> = {};
    for (const [k, v] of Object.entries(md)) {
      if (k === RESERVED_NAME_KEY || k === RESERVED_DESCRIPTION_KEY || k === RESERVED_DIMENSION_KEY || k === RESERVED_SEVERITY_KEY || k === RESERVED_PASS_THRESHOLD_KEY) continue;
      freeTags[k] = v;
    }
    setTags(freeTags);
    // apply-on-tag: mirror the string-tag rehydration for the slot -> tags map.
    // `parsed.userMetadata` is string-only (the JSON parser drops non-string
    // values), so a JSON round-trip that omits `slot_tags` clears the map —
    // consistent with how the JSON surface treats any non-string metadata.
    setSlotTags(slotTagsFromUserMetadata(parsed.userMetadata));
    setOverridableParameters(explicitOverridableParametersFromUserMetadata(parsed.userMetadata));
    // JSON is mostly the implementation body — land the owner there to review.
    setPageTab("implementation");
    toast.success(t("rulesRegistry.jsonAppliedToForm"));
  };

  const matchAllowedValue = (candidate: string, allowed: string[]): string | null =>
    allowed.find((v) => v.toLowerCase() === candidate.trim().toLowerCase()) ?? null;

  const buildSuggestContext = (): string => {
    const parts: string[] = [];
    if (name.trim()) parts.push(`Name: ${name.trim()}`);
    if (description.trim()) parts.push(`Description: ${description.trim()}`);
    if (mode === "dqx_native" && functionName) parts.push(`Check function: ${functionName}`);
    if (mode === "sql" && sqlPredicate.trim()) parts.push(`SQL predicate: ${sqlPredicate.trim()}`);
    if (dimension) parts.push(`Dimension: ${dimension}`);
    if (severity) parts.push(`Severity: ${severity}`);
    return parts.join("\n");
  };

  const applyAiProposal = (proposal: AiGenerateRuleOut) => {
    const body = (proposal.definition ?? {}) as Record<string, unknown>;
    const nativeFn = typeof body.function === "string" ? body.function : "";
    // The AI can legitimately propose a raw SQL predicate two ways: an
    // explicit `mode: "sql"` proposal, or a `dqx_native` proposal whose
    // selected function is the `sql_query`/`sql_expression` check (both are
    // real registered DQX functions). Either shape should land the form
    // directly on the SQL authoring mode with the predicate filled in —
    // never on DQX Native with that function selected, which would force
    // the owner to redirect out manually via the same special-case the
    // Function combobox applies below.
    const isLowcodeProposal = proposal.mode === "lowcode";
    const isSqlProposal =
      !isLowcodeProposal && (proposal.mode === "sql" || nativeFn === "sql_query" || nativeFn === "sql_expression");
    const appliedMode: RegistryMode = isLowcodeProposal ? "lowcode" : isSqlProposal ? "sql" : "dqx_native";
    // Switch the mode segmented control onto the real authoring mode so the
    // owner immediately sees (and can tweak) what the proposal filled in.
    setMode(appliedMode);
    // An AI proposal commits the rule type — mark the decision point chosen so
    // the chosen mode's body renders. Without this, using Build-with-AI on a
    // brand-new rule (before manually picking a type) filled the state but left
    // every mode body gated/hidden, so it looked like nothing happened.
    setDecisionPointChosen(true);
    setName(proposal.name?.trim() ?? "");
    setDescription(proposal.description?.trim() ?? "");
    if (proposal.dimension) {
      const match = matchAllowedValue(proposal.dimension, dimensionValues);
      if (match) setDimension(match);
    }
    if (proposal.severity) {
      const match = matchAllowedValue(proposal.severity, severityValues);
      if (match) setSeverity(match);
    }
    const validAuthorKinds: CreateRegistryRuleInAuthorKind[] = ["human", "ai_generated", "ai_assisted"];
    setAuthorKind(
      validAuthorKinds.includes(proposal.author_kind as CreateRegistryRuleInAuthorKind)
        ? (proposal.author_kind as CreateRegistryRuleInAuthorKind)
        : "ai_generated",
    );

    if (isLowcodeProposal) {
      // A low-code proposal carries the re-editable AST (+ optional group-by)
      // the visual builder rehydrates from, plus the declared {{slot}} columns
      // and a PASS/FAIL polarity — load them straight into the low-code editor.
      const storedAst = body.lowcode_ast;
      setLowcodeAst(isV2Ast(storedAst) ? storedAst : EMPTY_LOWCODE_AST);
      setGroupBy(typeof body.group_by === "string" ? body.group_by : "");
      {
        const partitioned = partitionPlaceholderSlots(proposal.slots ?? []);
        setSqlSlots(partitioned.columns);
        setSqlParameters(partitioned.parameters);
      }
      setPolarity(proposal.polarity === "fail" ? "fail" : "pass");
      setSqlPredicate("");
      setFunctionName("");
      setParamRawValues({});
      setPendingNativeArgs(null);
      setPendingNativeSlots(null);
    } else if (isSqlProposal) {
      const nativeArgs =
        body.arguments && typeof body.arguments === "object"
          ? (body.arguments as Record<string, unknown>)
          : {};
      const predicate =
        typeof body.sql_query === "string"
          ? body.sql_query
          : typeof nativeArgs.query === "string"
            ? nativeArgs.query
            : typeof nativeArgs.expression === "string"
              ? nativeArgs.expression
              : "";
      setSqlPredicate(predicate);
      // The proposal's declared columns REPLACE whatever the form held (the
      // seeded `column_1` on a fresh rule), exactly as the low-code branch
      // above does. Skipping this left the "Columns used" panel showing the
      // stale seed while the predicate referenced other columns — so a
      // two-column proposal read as "1 column used" and only one of its
      // placeholders could be mapped. The backend derives these from the
      // {{placeholder}}s in the predicate itself, so they always match.
      {
        const partitioned = partitionPlaceholderSlots(proposal.slots ?? []);
        setSqlSlots(partitioned.columns);
        setSqlParameters(partitioned.parameters);
      }
      setPolarity(proposal.polarity === "fail" ? "fail" : "pass");
      setFunctionName("");
      setParamRawValues({});
      setPendingNativeArgs(null);
      setPendingNativeSlots(null);
    } else {
      setFunctionName(nativeFn);
      setSqlParameters([]);
      setSqlPredicate("");
      const args =
        body.arguments && typeof body.arguments === "object"
          ? (body.arguments as Record<string, unknown>)
          : {};
      setPendingNativeArgs(args);
      // Stash the proposal's typed column slots (if any) to flush alongside the
      // args once the function catalog resolves (item B2-32).
      setPendingNativeSlots(proposal.slots ?? null);
    }
    // NOTE: intentionally do NOT clear `aiDescription` here (item B2-32 Part B) —
    // the owner's typed prompt survives after a generation so they can tweak
    // and regenerate without retyping.
    // Jump to Implementation so the owner immediately sees what the
    // proposal filled in, regardless of which page tab they were on when
    // they used the (now always-visible) Build-with-AI banner.
    setPageTab("implementation");
    toast.success(t("rulesRegistry.aiProposalApplied"));
  };

  // Describe-a-rule handoff: apply the sessionStorage proposal once when the
  // create page mounts with `initialAiProposal`. Guard with a ref so StrictMode
  // double-mount and later prop identity changes don't re-apply.
  const initialAiAppliedRef = useRef(false);
  useEffect(() => {
    if (!initialAiProposal || initialAiAppliedRef.current) return;
    initialAiAppliedRef.current = true;
    applyAiProposal(initialAiProposal);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- apply once on mount
  }, [initialAiProposal]);

  const handleAiGenerate = async () => {
    if (!aiDescription.trim()) return;
    setAiBusy(true);
    try {
      const resp = await generateRuleMutation.mutateAsync({ data: { description: aiDescription.trim() } });
      // Apply directly to the form (dqlake writes the AI result straight into
      // form state via onResult — no intermediate JSON-preview card).
      applyAiProposal(resp.data);
    } catch (err) {
      const reason = aiUnavailableReason(err);
      if (reason) {
        aiAvailability.reportUnavailable(reason);
      } else {
        const axErr = err as { response?: { status?: number } };
        toast.error(
          axErr?.response?.status === 429
            ? t("rulesRegistry.aiRateLimited")
            : extractApiError(err, t("rulesRegistry.aiGenerateFailed")),
          { duration: 6000 },
        );
      }
    } finally {
      setAiBusy(false);
    }
  };

  const handleAiSuggestField = async (field: "name" | "description" | "dimension" | "severity") => {
    setSuggestingField(field);
    try {
      const resp = await suggestFieldMutation.mutateAsync({
        data: { field, context: buildSuggestContext() },
      });
      const value = resp.data.value?.trim() ?? "";
      if (!value) {
        toast.error(t("rulesRegistry.aiSuggestFailed"));
        return;
      }
      if (field === "name") {
        setName(value);
      } else if (field === "description") {
        setDescription(value);
      } else if (field === "dimension") {
        const match = matchAllowedValue(value, dimensionValues);
        if (!match) {
          toast.error(t("rulesRegistry.aiSuggestInvalidValue"));
          return;
        }
        setDimension(match);
      } else if (field === "severity") {
        const match = matchAllowedValue(value, severityValues);
        if (!match) {
          toast.error(t("rulesRegistry.aiSuggestInvalidValue"));
          return;
        }
        setSeverity(match);
      }
      setAuthorKind((prev) => (prev && prev !== "human" ? prev : "ai_assisted"));
      toast.success(t("rulesRegistry.aiSuggestApplied"));
    } catch (err) {
      const reason = aiUnavailableReason(err);
      if (reason) {
        aiAvailability.reportUnavailable(reason);
      } else {
        toast.error(extractApiError(err, t("rulesRegistry.aiSuggestFailed")), { duration: 6000 });
      }
    } finally {
      setSuggestingField(null);
    }
  };

  const validate = (): boolean => {
    if (!name.trim()) {
      setNameError(t("rulesRegistry.nameRequired"));
      setPageTab("about");
      return false;
    }
    setNameError(null);
    if (mode === "dqx_native" && !functionName) {
      toast.error(t("rulesRegistry.functionRequired"));
      setPageTab("implementation");
      return false;
    }
    if (mode === "sql") {
      if (!sqlPredicate.trim()) {
        toast.error(t("rulesRegistry.predicateRequired"));
        setPageTab("implementation");
        return false;
      }
      if (sqlError) {
        toast.error(sqlError);
        setPageTab("implementation");
        return false;
      }
    }
    if (mode === "lowcode" && !lowcodePredicate) {
      toast.error(t("rulesRegistry.lowcodeConditionsRequired"));
      setPageTab("implementation");
      return false;
    }
    return true;
  };

  const closeAndReset = () => {
    onOpenChange(false);
  };

  const parseDuplicateRuleConflict = (
    err: unknown,
  ): { message: string; existingRuleId?: string; existingRuleName?: string } | null => {
    const axErr = err as {
      response?: {
        status?: number;
        data?: {
          detail?:
            | string
            | {
                code?: string;
                message?: string;
                existing_rule_id?: string;
                existing_rule_name?: string | null;
              };
        };
      };
    };
    if (axErr?.response?.status !== 409) return null;
    const detail = axErr.response.data?.detail;
    if (!detail || typeof detail === "string") {
      // Fall back: some gateways stringify the detail.
      if (typeof detail === "string" && detail.toLowerCase().includes("identical definition")) {
        return { message: detail };
      }
      return null;
    }
    if (detail.code !== "duplicate_rule") return null;
    return {
      message: detail.message || t("rulesRegistry.duplicateConfirmDescription"),
      existingRuleId: detail.existing_rule_id,
      existingRuleName: detail.existing_rule_name ?? undefined,
    };
  };

  const handleSave = async (thenSubmit: boolean, rationale?: string | null, allowDuplicate = false) => {
    if (readOnly) return;
    if (!validate()) return;
    setSaving(true);
    try {
      const definition = buildDefinition();
      const userMetadata = buildUserMetadata();
      let ruleId: string;
      if (isEditing && editingRule) {
        const payload: UpdateRegistryRuleIn = {
          mode,
          definition,
          polarity: polarityIsMeaningful ? polarity : null,
          user_metadata: userMetadata,
          owner: owner.trim() || null,
          owner_display_name: ownerDisplayName.trim() || null,
          // Persist AI provenance stamped during this edit-in-place session
          // (e.g. accepting an AI-suggested field on an otherwise
          // human-authored draft) rather than silently dropping it.
          author_kind: authorKind,
        };
        const resp = await updateMutation.mutateAsync({ ruleId: editingRule.rule_id, data: payload });
        ruleId = resp.data.rule_id;
        // Skip the "updated" toast when this save is immediately followed by
        // a submit — the final toastSubmitted below is the one that reflects
        // where the rule actually lands, and firing both back-to-back reads
        // as a contradiction ("updated" then "submitted for approval").
        if (!thenSubmit) toast.success(t("rulesRegistry.toastUpdated"));
      } else {
        const payload: CreateRegistryRuleIn = {
          mode,
          definition,
          polarity: polarityIsMeaningful ? polarity : null,
          user_metadata: userMetadata,
          owner: owner.trim() || null,
          owner_display_name: ownerDisplayName.trim() || null,
          author_kind: authorKind ?? "human",
          allow_duplicate: allowDuplicate || undefined,
        };
        const resp = await createMutation.mutateAsync({ data: payload });
        ruleId = resp.data.rule.rule_id;
        // Same reasoning as above: "Save & submit" on a brand-new rule must
        // not show "Rule created as a draft." — the rule never rests in
        // draft state, it goes straight to pending approval.
        if (!thenSubmit) toast.success(t("rulesRegistry.toastCreated"));
      }
      if (thenSubmit) {
        try {
          await submitMutation.mutateAsync({ ruleId, rationale: rationale ?? null });
          toast.success(t("rulesRegistry.toastSubmitted"));
        } catch (submitErr) {
          // The rule itself is already persisted at this point — only the
          // hand-off to the approval gate failed (e.g. the backend found no
          // publishable revision to review). Say exactly that instead of
          // falling through to the generic "Failed to save rule", which
          // implies the edit was lost when it wasn't.
          toast.error(
            t("rulesRegistry.toastSavedSubmitFailed", {
              error: extractApiError(submitErr, t("rulesRegistry.saveFailed")),
            }),
            { duration: 8000 },
          );
        }
      }

      // Write owner grant(s) after the rule is persisted (so `ruleId` is
      // known for a freshly created rule).  Fires only when the user confirmed
      // the OwnerGrantDialog; errors are toasted but do NOT roll back the
      // rule save (the grant is a best-effort UX convenience).
      if (ownerGrantIntent) {
        const capturedIntent = ownerGrantIntent;
        setOwnerGrantIntent(null);
        try {
          await setGrantMut.mutateAsync({
            objectType: "registry_rule",
            objectId: ruleId,
            data: {
              principal_id: capturedIntent.newPrincipalId,
              principal_type: capturedIntent.newPrincipalType,
              principal_name: capturedIntent.newPrincipalName,
              // EXECUTE is meaningless on a rule — send only the rule-valid set.
              // The backend strips EXECUTE defensively too (layer-1 guard).
              privileges: ["SELECT", "MODIFY", "APPLY"],
              inherit: false,
            },
          });
          if (capturedIntent.removeOldPrincipalId) {
            await removeGrantMut.mutateAsync({
              objectType: "registry_rule",
              objectId: ruleId,
              principalId: capturedIntent.removeOldPrincipalId,
            });
          }
          // Refresh the grants table in the Permissions tab so the newly
          // written grant (and any removed old-owner grant) appear immediately
          // without requiring a navigate-away. Mirrors the collection path in
          // useEditProductState.ts.
          queryClient.invalidateQueries({
            queryKey: getListObjectGrantsQueryKey("registry_rule", ruleId),
          });
        } catch (grantErr) {
          toast.error(extractApiError(grantErr, t("permissions.ownerGrantFailed")), {
            duration: 6000,
          });
        }
      }

      onSaved(ruleId);
      closeAndReset();
    } catch (err) {
      const dup = !isEditing ? parseDuplicateRuleConflict(err) : null;
      if (dup) {
        setPendingDuplicateConfirm({
          message: dup.message,
          thenSubmit,
          rationale,
        });
        return;
      }
      toast.error(extractApiError(err, t("rulesRegistry.saveFailed")), { duration: 6000 });
    } finally {
      setSaving(false);
    }
  };

  const handleEditAndApprove = async () => {
    if (readOnly || !editingRule || !onApprove) return;
    if (isDirty && (!validate() || !canSubmit)) return;
    setSaving(true);
    let didSave = false;
    try {
      if (isDirty) {
        const definition = buildDefinition();
        const userMetadata = buildUserMetadata();
        try {
          await updateMutation.mutateAsync({
            ruleId: editingRule.rule_id,
            data: {
              mode,
              definition,
              polarity: polarityIsMeaningful ? polarity : null,
              user_metadata: userMetadata,
              owner: owner.trim() || null,
              owner_display_name: ownerDisplayName.trim() || null,
              author_kind: authorKind,
            },
          });
          didSave = true;
        } catch (err) {
          toast.error(extractApiError(err, t("rulesRegistry.saveFailed")), {
            duration: 6000,
          });
          return;
        }
        if (ownerGrantIntent) {
          const capturedIntent = ownerGrantIntent;
          setOwnerGrantIntent(null);
          try {
            await setGrantMut.mutateAsync({
              objectType: "registry_rule",
              objectId: editingRule.rule_id,
              data: {
                principal_id: capturedIntent.newPrincipalId,
                principal_type: capturedIntent.newPrincipalType,
                principal_name: capturedIntent.newPrincipalName,
                privileges: ["SELECT", "MODIFY", "APPLY"],
                inherit: false,
              },
            });
            if (capturedIntent.removeOldPrincipalId) {
              await removeGrantMut.mutateAsync({
                objectType: "registry_rule",
                objectId: editingRule.rule_id,
                principalId: capturedIntent.removeOldPrincipalId,
              });
            }
            queryClient.invalidateQueries({
              queryKey: getListObjectGrantsQueryKey("registry_rule", editingRule.rule_id),
            });
          } catch (grantErr) {
            toast.error(extractApiError(grantErr, t("permissions.ownerGrantFailed")), {
              duration: 6000,
            });
          }
        }
      }
      try {
        await onApprove();
        onSaved(editingRule.rule_id);
        closeAndReset();
      } catch (approveErr) {
        if (didSave) onSaved(editingRule.rule_id);
        toast.error(
          t(didSave ? "rulesRegistry.toastSavedApproveFailed" : "rulesRegistry.toastApproveFailed", {
            error: extractApiError(approveErr, t("rulesRegistry.saveFailed")),
          }),
          { duration: 8000 },
        );
      }
    } finally {
      setSaving(false);
    }
  };

  // Submits an already-saved, unmodified draft for approval without a
  // redundant PATCH — mirrors dqlake's plain "Publish" button, shown in
  // place of "Save and Submit" once the draft has no pending edits.
  const handleSubmitOnly = async (rationale?: string | null) => {
    if (readOnly || !editingRule) return;
    setSaving(true);
    try {
      await submitMutation.mutateAsync({ ruleId: editingRule.rule_id, rationale: rationale ?? null });
      toast.success(t("rulesRegistry.toastSubmitted"));
      onSaved(editingRule.rule_id);
      closeAndReset();
    } catch (err) {
      toast.error(extractApiError(err, t("rulesRegistry.saveFailed")), { duration: 6000 });
    } finally {
      setSaving(false);
    }
  };

  const dialogTitle = readOnly
    ? t("rulesRegistry.viewTitle")
    : isEditing
      ? t("rulesRegistry.editTitle")
      : t("rulesRegistry.createTitle");

  // Gates the always-visible Build-with-AI banner rendered above the page
  // tab strip (formBody), matching dqlake's `header` slot placement.
  const showAiBanner = !readOnly && aiAvailability.available;
  // Match dqlake: only offer per-field "Suggest with AI" once there's enough
  // context for the model to ground a suggestion — a predicate, a
  // meaningfully-declared slot (not the pristine `column_N`/any seed), a name,
  // or a description. On a blank form the model would only return filler.
  const isPristineSlot = (s: RuleSlot) => /^column_\d+$/.test(s.name) && s.family === "any";
  const declaredSlots = mode === "dqx_native" ? nativeSlots : sqlSlots;
  const enoughAiContext =
    sqlPredicate.trim().length > 0 ||
    functionName.trim().length > 0 ||
    declaredSlots.some((s) => !isPristineSlot(s)) ||
    name.trim().length > 0 ||
    description.trim().length > 0;
  const showFieldSuggest = showAiBanner && enoughAiContext;

  const authorKindBadges = (
    <>
      {authorKind === "ai_generated" && (
        <Badge variant="secondary" className={cn("gap-1 text-[10px] font-normal", AI_BUTTON_BG)}>
          <Sparkles className="h-2.5 w-2.5" />
          {t("rulesRegistry.authorKindAiGenerated")}
        </Badge>
      )}
      {authorKind === "ai_assisted" && (
        <Badge variant="secondary" className={cn("gap-1 text-[10px] font-normal", AI_BUTTON_BG)}>
          <Sparkles className="h-2.5 w-2.5" />
          {t("rulesRegistry.authorKindAiAssisted")}
        </Badge>
      )}
    </>
  );

  // Field order mirrors dqlake's AboutTab: Name, Description, a divider,
  // then Default Severity before Dimension — each picker shows the same
  // colored dot dqlake renders next to the selected value (sourced from the
  // label definition's configured value_colors, same data DQX already uses
  // for badges elsewhere). Owner is also editable here (and on Permissions).
  const aboutTabContent = (
    // Two columns on a SAVED rule: editable fields on the left, the read-only
    // Details provenance panel on the right. On create (no sourceRule) the
    // right column is absent, so the left column spans the full width.
    <div className="flex flex-col gap-6 pt-2 lg:flex-row lg:items-start">
      <div className="space-y-4 lg:min-w-0 lg:flex-1">
      <div className="space-y-2">
        <Label>
          {t("rulesRegistry.nameLabel")} <span className="text-destructive">*</span>
        </Label>
        <div className="relative group">
          <Input
            className={cn(
              "h-8 text-xs",
              nameError && "border-red-400 focus-visible:ring-red-400",
              showFieldSuggest && "pr-9",
            )}
            value={name}
            onChange={(e) => setName(e.target.value)}
            disabled={readOnly}
            placeholder={t("rulesRegistry.namePlaceholder")}
          />
          {showFieldSuggest && (
            <AiSuggestIcon
              field="name"
              busy={suggestingField === "name"}
              onClick={() => handleAiSuggestField("name")}
              label={t("rulesRegistry.aiSuggestButton")}
              position="input"
            />
          )}
        </div>
        {nameError && <p className="text-[10px] text-red-500">{nameError}</p>}
      </div>

      <div className="space-y-2">
        <Label>{t("rulesRegistry.descriptionLabel")}</Label>
        <div className="relative group">
          <Textarea
            className={cn("text-xs min-h-[60px]", showFieldSuggest && "pr-9")}
            value={description}
            onChange={(e) => setDescription(e.target.value)}
            disabled={readOnly}
            placeholder={t("rulesRegistry.descriptionPlaceholder")}
          />
          {showFieldSuggest && (
            <AiSuggestIcon
              field="description"
              busy={suggestingField === "description"}
              onClick={() => handleAiSuggestField("description")}
              label={t("rulesRegistry.aiSuggestButton")}
              position="textarea"
            />
          )}
        </div>
      </div>

      <Separator />

      {/* Dimension is rendered BEFORE severity: its items are two lines
          (name + description) so the open list is tall; keeping it in the
          higher slot leaves enough room to open DOWNWARD. When it was the
          lower field the list flipped upward for lack of space below it.
          Severity's items are a single line, so it still fits below in the
          lower slot. */}
      <div className="space-y-2">
        <div className="flex items-center gap-1.5">
          <Label>
            {t("rulesRegistry.dimensionLabel")} <span className="text-destructive">*</span>
          </Label>
          <HelpTooltip text={t("rulesRegistry.dimensionTooltip")} />
        </div>
        <div className="flex items-center gap-2 group">
          <Select value={dimension || undefined} onValueChange={setDimension} disabled={readOnly}>
            <SelectTrigger className="h-8 w-full max-w-xs text-xs">
              {/* Render the closed-trigger content explicitly so it shows ONLY the
                  dimension name (+ColorDot) — never the option's description
                  subtext. Radix SelectValue would otherwise clone the selected
                  item's full ItemText (incl. description) into the trigger. */}
              {dimension ? (
                <span className="flex items-center gap-1.5">
                  <ColorDot color={colorFor(labelDefinitions as LabelColorDefinition[], RESERVED_DIMENSION_KEY, dimension)} />
                  {dimension}
                </span>
              ) : (
                <SelectValue placeholder={t("rulesRegistry.selectDimension")} />
              )}
            </SelectTrigger>
            {/* position="popper" anchors the list BELOW the trigger. The default
                "item-aligned" overlays the selected item on top of the trigger —
                which, with these two-line items (name + description), covers the
                trigger so it can't be re-opened, and visibly jumps the popup
                elsewhere after a selection. align="start" left-aligns the list
                with the trigger (the shadcn default is "center", which offsets
                the wider description list from the box's left edge). */}
            <SelectContent position="popper" align="start">
              {dimensionValues.map((v) => {
                const description = dimensionDescriptions[v];
                return (
                  // `textValue={v}` so the closed trigger shows only the dimension
                  // name — Radix otherwise clones the full item (incl. the
                  // description subtext) into the SelectValue. The description is
                  // meant for the open option list only.
                  <SelectItem key={v} value={v} textValue={v} className="text-xs">
                    <span className="flex flex-col gap-0.5">
                      <span className="flex items-center gap-1.5">
                        <ColorDot color={colorFor(labelDefinitions as LabelColorDefinition[], RESERVED_DIMENSION_KEY, v)} />
                        {v}
                      </span>
                      {description && (
                        <span className="text-[11px] leading-tight text-muted-foreground">{description}</span>
                      )}
                    </span>
                  </SelectItem>
                );
              })}
            </SelectContent>
          </Select>
          {showFieldSuggest && dimensionValues.length > 0 && (
            <AiSuggestIcon
              field="dimension"
              busy={suggestingField === "dimension"}
              onClick={() => handleAiSuggestField("dimension")}
              label={t("rulesRegistry.aiSuggestButton")}
              position="inline"
            />
          )}
        </div>
      </div>

      <div className="space-y-2">
        <div className="flex items-center gap-1.5">
          <Label>
            {t("rulesRegistry.severityLabel")} <span className="text-destructive">*</span>
          </Label>
          <HelpTooltip text={t("rulesRegistry.severityTooltip")} />
        </div>
        <div className="flex items-center gap-2 group">
          {/* Always a Select (disabled when read-only) — matches Dimension's
              rendering above so severity doesn't visually downgrade from a
              dropdown to a plain badge for non-editable rules (regression:
              a rule WITH severity set, e.g. rejected, used to lose its
              dropdown chrome entirely). The read-only "None" placeholder
              still communicates a genuinely-unset severity — see
              `SeverityBadge`'s read-only rendering elsewhere for the
              plain-badge equivalent used outside this form. */}
          <Select value={severity || undefined} onValueChange={setSeverity} disabled={readOnly}>
            <SelectTrigger className="h-8 w-full max-w-xs text-xs">
              <SelectValue
                placeholder={readOnly ? t("monitoredTables.severityNoneLabel") : t("rulesRegistry.selectSeverity")}
              />
            </SelectTrigger>
            {/* position="popper": anchor below the trigger (consistent with the
                dimension select) rather than overlaying the selected item.
                align="start" matches dimension's left-aligned list (shadcn
                default is "center", which offsets the list from the box). */}
            <SelectContent position="popper" align="start">
              {severityValues.map((v) => (
                <SelectItem key={v} value={v} className="text-xs">
                  <span className="flex items-center gap-1.5">
                    <ColorDot color={colorFor(labelDefinitions as LabelColorDefinition[], RESERVED_SEVERITY_KEY, v)} />
                    {v}
                  </span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          {showFieldSuggest && severityValues.length > 0 && (
            <AiSuggestIcon
              field="severity"
              busy={suggestingField === "severity"}
              onClick={() => handleAiSuggestField("severity")}
              label={t("rulesRegistry.aiSuggestButton")}
              position="inline"
            />
          )}
        </div>
      </div>

      <LabelsEditor
        value={tags}
        onChange={setTags}
        disabled={readOnly}
        title={t("rulesRegistry.tagsLabel")}
        defaultOpen={Object.keys(tags).length > 0 || requiredTagKeys.length > 0}
        definitions={tagDefinitions}
        requiredKeys={requiredTagKeys}
      />
      </div>

      {/* Provenance for a SAVED rule, mirroring the monitored-table About tab
          (same <dl> grid, same label casing) so a rule reads like every other
          governed object. Every row reflects `sourceRule` — the last-persisted
          rule — not the in-progress edit state, so an unsaved rename never
          makes the panel claim an update that hasn't happened. Absent entirely
          while creating, since a rule that doesn't exist yet has no provenance
          to show. Renders as the RIGHT column on a saved rule; owner is NOT
          shown here — it's edited on the Permissions tab. */}
      {sourceRule && (
        <section className="space-y-3 lg:w-96 lg:shrink-0">
          <h2 className="text-sm font-semibold">{t("rulesRegistry.aboutMetadataTitle")}</h2>
          <dl className="grid grid-cols-[130px_1fr] gap-x-4 gap-y-2 text-xs">
            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutStatus")}</dt>
            <dd className="flex flex-wrap items-center gap-1.5">
              <StatusBadge status={sourceRule.status} />
              {sourceRule.modified_since_publish && <ModifiedBadge version={sourceRule.version} />}
            </dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutVersion")}</dt>
            <dd>
              {sourceRule.version > 0 ? (
                <RuleVersionBadge version={sourceRule.version} />
              ) : (
                <span className="text-muted-foreground">—</span>
              )}
            </dd>

            {/* How many monitored tables currently apply this rule. Uses the
                viewer-independent `applied_to_count` (not per_table.length,
                which is filtered to the viewer's catalogs) so two people
                never see a different blast radius for the same rule.
                Undefined while the score query is in flight or failed — an
                em dash, not a zero, since "not loaded" and "applied nowhere"
                mean opposite things. */}
            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutAppliedTo")}</dt>
            <dd>
              {ruleScore?.applied_to_count === undefined ? (
                <span className="text-muted-foreground">—</span>
              ) : ruleScore.applied_to_count === 0 ? (
                <span className="text-muted-foreground italic">{t("rulesRegistry.aboutAppliedToNone")}</span>
              ) : (
                t("rulesRegistry.aboutAppliedToTables", { count: ruleScore.applied_to_count })
              )}
            </dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutAuthor")}</dt>
            <dd>
              {sourceRule.author_kind ? (
                <AuthorKindBadge authorKind={sourceRule.author_kind} />
              ) : (
                <span className="text-muted-foreground">—</span>
              )}
            </dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutSource")}</dt>
            <dd>
              <RuleSourceBadge source={sourceRule.source} />
            </dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutCreatedBy")}</dt>
            <dd>{sourceRule.created_by || t("rulesRegistry.aboutUnknown")}</dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutCreatedAt")}</dt>
            <dd>{sourceRule.created_at ? formatDateShort(sourceRule.created_at) : t("rulesRegistry.aboutUnknown")}</dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutUpdatedBy")}</dt>
            <dd>{sourceRule.updated_by || t("rulesRegistry.aboutUnknown")}</dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutUpdatedAt")}</dt>
            <dd>{sourceRule.updated_at ? formatDateShort(sourceRule.updated_at) : t("rulesRegistry.aboutUnknown")}</dd>

            <dt className="text-muted-foreground uppercase tracking-wide">{t("rulesRegistry.aboutRuleId")}</dt>
            <dd className="font-mono break-all">{sourceRule.rule_id}</dd>
          </dl>
          {/* per_table is filtered to the viewer's catalogs, so tables the
              viewer cannot read are counted (applied_to_count) but not listed. */}
          {(ruleScore?.applied_to_count ?? 0) > 0 && (
            <div className="space-y-2 border-t pt-3">
              <div className="flex items-center justify-between gap-2">
                <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                  {t("rulesRegistry.appliedTablesTitle")}
                </h3>
                <Button
                  type="button"
                  variant="link"
                  size="sm"
                  className="h-auto p-0 text-xs"
                  onClick={() => setPageTab("results")}
                >
                  {t("rulesRegistry.appliedTablesViewResults")}
                </Button>
              </div>
              <div className="max-h-48 space-y-1 overflow-y-auto pr-1">
                {(ruleScore?.per_table ?? []).map((table) => {
                  const bindingId = bindingIdByTableFqn.get(table.source_table_fqn);
                  return (
                    <div
                      key={table.source_table_fqn}
                      className="flex items-center justify-between gap-2 rounded border bg-muted/30 px-2 py-1.5"
                    >
                      {bindingId ? (
                        <Link
                          to="/monitored-tables/$bindingId"
                          params={{ bindingId }}
                          search={{ tab: "apply-rules" }}
                          className="min-w-0 truncate font-mono text-xs text-primary hover:text-primary/80 hover:underline"
                          title={table.source_table_fqn}
                        >
                          {table.source_table_fqn}
                        </Link>
                      ) : (
                        <span className="min-w-0 truncate font-mono text-xs" title={table.source_table_fqn}>
                          {table.source_table_fqn}
                        </span>
                      )}
                      <Badge variant="secondary" className="shrink-0 text-[10px]">
                        {table.score == null
                          ? t("rulesRegistry.appliedTablesNotRun")
                          : `${Math.round(table.score * 100)}%`}
                      </Badge>
                    </div>
                  );
                })}
              </div>
              {(ruleScore?.applied_to_count ?? 0) > (ruleScore?.per_table?.length ?? 0) && (
                <p className="text-xs text-muted-foreground">
                  {t("rulesRegistry.appliedTablesRestricted", {
                    count: (ruleScore?.applied_to_count ?? 0) - (ruleScore?.per_table?.length ?? 0),
                  })}
                </p>
              )}
            </div>
          )}
        </section>
      )}
    </div>
  );

  // Permissions tab — a UC-style permissions surface (owner + per-principal
  // grants). The grants table needs a saved object id, so for a not-yet-created
  // rule (create mode) `PermissionsTab` still renders the owner picker but
  // replaces the grants table with an empty shell ("save first" message),
  // guarded on `objectId`.
  const permissionsTabContent = (
    // pt-2 matches the inner wrappers on the About and Implementation panels
    // (both use pt-2 on their root divs) so all three tabs have the same gap
    // between the tab bar and first content. PermissionsTab owns its own
    // internal spacing (space-y-6), so we don't add space-y here.
    <div className="pt-2">
      <PermissionsTab
        objectType="registry_rule"
        objectId={sourceRule?.rule_id ?? ""}
        showOwner
        canEditOwner={!readOnly}
        owner={owner}
        ownerDisplayName={ownerDisplayName}
        ownerUnverified={!!sourceRule?.owner_unverified && owner === sourceRule.owner}
        onOwnerChange={setOwner}
        onOwnerDisplayNameChange={setOwnerDisplayName}
        onOwnerGrantIntent={setOwnerGrantIntent}
      />
    </div>
  );

  // "Columns used" (SlotsPanel) renders for SQL / Low-Code unconditionally —
  // authors freely declare which `{{slot}}` placeholders their predicate
  // references. DQX Native shows the same editable panel seeded from the
  // selected function's signature, but only when that function actually
  // HAS column-kind parameters (`fnDerivedSlots`) — a function like
  // `has_no_row_anomalies` takes none, so there's nothing to show and the
  // panel would just be empty chrome.
  const showColumnsUsedPanel = mode === "sql" || mode === "lowcode" || (mode === "dqx_native" && fnDerivedSlots.length > 0);
  const currentSlots = mode === "dqx_native" ? nativeSlots : sqlSlots;
  const setCurrentSlots = mode === "dqx_native" ? setNativeSlots : setSqlSlots;

  // Pending incompatible column-type change awaiting confirmation. When the
  // author retypes a column in "Columns used" to a family that strands one or
  // more already-built low-code conditions (their operator isn't offered for
  // the new type — e.g. "contains" after switching to numeric), we hold the
  // proposed slots here and warn before clearing the affected conditions.
  const [pendingTypeChange, setPendingTypeChange] = useState<{
    nextSlots: RuleSlot[];
    strandedColumns: string[];
  } | null>(null);

  // Resolve a low-code column ref's family from a given slot set (declared
  // `{{slot}}` names) plus the joined-table columns (qualified `<table>.<col>`).
  // Used by both the retype-stranding detection and the clearing pass so they
  // agree on every row's LHS/RHS family.
  const makeLowcodeFamilyLookup = (slots: RuleSlot[]) => {
    const byName = new Map<string, LowcodeFamily>();
    for (const s of slots) byName.set(s.name, slotFamilyToLowcode(s.family));
    for (const c of joinedColumns) byName.set(c.name, c.family);
    return (name: string): LowcodeFamily | undefined => byName.get(name);
  };

  // Drop every low-code condition row stranded by a column being retyped to an
  // incompatible family — whether the column is the row's LHS statement stub
  // (`column_ref`, operator no longer offered) OR its RHS `{ $col }` comparison
  // target (item 42, family no longer matches the LHS). Keeps rows on other
  // columns and rows that remain valid. Re-anchors the first surviving row's
  // combinator to null if the original first row was removed.
  const clearStrandedRows = (nextSlots: RuleSlot[]) => {
    const prevByName = new Map(currentSlots.map((s) => [s.name, slotFamilyToLowcode(s.family)]));
    const lhsFamilyLookup = makeLowcodeFamilyLookup(nextSlots);
    const retyped = nextSlots
      .filter((s) => {
        const prev = prevByName.get(s.name);
        return prev !== undefined && prev !== slotFamilyToLowcode(s.family);
      })
      .map((s) => ({ name: s.name, newFamily: slotFamilyToLowcode(s.family), oldFamily: prevByName.get(s.name)! }));
    const surviving = lowcodeAst.rows.filter(
      (row) =>
        !retyped.some((r) => rowStrandedByRetype(row, r.name, r.newFamily, r.oldFamily, lhsFamilyLookup)),
    );
    const normalized = surviving.length > 0 ? [{ ...surviving[0], combinator: null }, ...surviving.slice(1)] : [];
    setLowcodeAst({ ...lowcodeAst, rows: normalized });
  };

  // Wraps the SlotsPanel onChange:
  //   1. Propagate any slot RENAME into the low-code AST (both the LHS
  //      `column_ref` stub and any `{ $col }` RHS ref, plus join keys) so rows
  //      keep pointing at the live slot name — renames never go through the
  //      type-change warning path.
  //   2. If a family RETYPE would strand low-code conditions (LHS operator or
  //      RHS column-comparison family), defer behind a warning modal; otherwise
  //      apply immediately.
  const moveSlotToParameters = (index: number) => {
    const slot = sqlSlots[index];
    if (!slot) return;
    setSqlSlots(sqlSlots.filter((_, i) => i !== index).map((s, i) => ({ ...s, position: i })));
    setSqlParameters([
      ...sqlParameters,
      { name: slot.name, type: inferSqlParamType(slot.name), value: null },
    ]);
  };
  const moveParameterToColumns = (index: number) => {
    const param = sqlParameters[index];
    if (!param) return;
    setSqlParameters(sqlParameters.filter((_, i) => i !== index));
    setSqlSlots([
      ...sqlSlots,
      { name: param.name, family: "any", position: sqlSlots.length, cardinality: "one" },
    ]);
  };

  const handleSlotsChange = (next: RuleSlot[]) => {
    // Detect renames by pairing slots positionally (same index, name changed).
    // Length changes are adds/removes, not renames, so skip rename detection.
    // A pure reorder (drag and drop) is not a rename: positional pairing
    // would read [a, b] → [b, a] as a→b then b→a and corrupt the AST.
    if (mode === "lowcode") {
      const renames = detectRenames(
        currentSlots.map((s) => s.name),
        next.map((s) => s.name),
      );
      if (renames.length > 0) {
        setLowcodeAst(renames.reduce((ast, [from, to]) => renameColumnInAst(ast, from, to), lowcodeAst));
      }
    }
    if (mode === "lowcode") {
      const prevByName = new Map(currentSlots.map((s) => [s.name, s.family]));
      const lhsFamilyLookup = makeLowcodeFamilyLookup(next);
      const retypedToIncompatible: string[] = [];
      for (const slot of next) {
        const prevFamily = prevByName.get(slot.name);
        if (prevFamily === undefined || prevFamily === slot.family) continue;
        const nextFamily = slotFamilyToLowcode(slot.family);
        const oldFamily = slotFamilyToLowcode(prevFamily);
        const stranded = lowcodeAst.rows.some((row) =>
          rowStrandedByRetype(row, slot.name, nextFamily, oldFamily, lhsFamilyLookup),
        );
        if (stranded) retypedToIncompatible.push(slot.name);
      }
      if (retypedToIncompatible.length > 0) {
        setPendingTypeChange({ nextSlots: next, strandedColumns: retypedToIncompatible });
        return;
      }
    }
    setCurrentSlots(next);
  };
  // Whether the author has committed to a rule condition/type yet. Until then,
  // "+ Add column" and the "Advanced" section are gated (disabled + tooltip) —
  // there's no rule to add filter columns to or configure advanced options for.
  // Native additionally requires a function actually selected.
  const conditionChosen = decisionPointChosen && (mode !== "dqx_native" || functionName.trim().length > 0);
  // Human label for the CURRENTLY-selected rule type, shown on the persistent
  // "condition picker" chip after a type has been chosen (the entry point the
  // author returns to — via the chip's dropdown back affordance — to change
  // the rule type). Native shows the selected function's friendly label.
  // Both custom surfaces share one type label. Storage and execution derive
  // their sql_expression/sql_query shape from the authored joins and grouping.
  const currentTypeLabel =
    mode === "dqx_native"
      ? selectedFn?.label || functionName || t("rulesRegistry.modeDqxNative")
      : mode === "sql"
        ? t("rulesRegistry.sqlConditionShortcut")
        : t("rulesRegistry.customConditionGroup");
  // The one column parameter (if any) on the selected native function that
  // accepts a LIST of columns — its slots form an add/removable group (see
  // `SlotsPanel`'s `expandableArgKey`); every other native slot has fixed
  // arity (one slot per scalar parameter).
  const nativeExpandableArgKey = listColumnArgKey(selectedFn);

  // The columns the Low-Code builder offers in its pickers: every declared
  // `{{slot}}` (family-mapped to the builder's UPPERCASE vocabulary) plus any
  // joined-table columns.
  const lowcodeColumns: LowcodeColumnRef[] = [
    ...sqlSlots.map((s) => ({ name: s.name, family: slotFamilyToLowcode(s.family) })),
    ...joinedColumns,
  ];

  // Columns the row-filter builder offers — the CURRENT mode's declared slots
  // (native uses nativeSlots, low-code uses sqlSlots) mapped to the low-code
  // family vocabulary. Joined columns aren't relevant to a pre-condition filter.
  const filterColumns: LowcodeColumnRef[] = currentSlots.map((s) => ({
    name: s.name,
    family: slotFamilyToLowcode(s.family),
  }));

  // Candidate merge keys for a row-level SQL check. Restricted to declared
  // `{{slot}}`s (never joined-table columns) because DQX merges the verdict back
  // onto the monitored input table, so the key has to exist there — the same
  // contract group-by keys have, which is why both use GroupByField.
  const sqlMergeColumnOptions: LowcodeColumnRef[] = sqlSlots.map((s) => ({
    name: s.name,
    family: slotFamilyToLowcode(s.family),
  }));

  // Autofill "Merge results back on" from the declared Columns used the first
  // time a row-level SQL query needs it, without clobbering a typed/loaded value.
  useEffect(() => {
    if (!(sqlGranularityIsChoice && sqlGranularity === "row")) return;
    const next = computeMergeColumnsAutofill(
      sqlMergeColumns,
      sqlSlots.map((s) => s.name),
    );
    if (next !== null) setSqlMergeColumns(next);
  }, [sqlGranularityIsChoice, sqlGranularity, sqlSlots, sqlMergeColumns, setSqlMergeColumns]);

  // Update the filter builder's AST and keep the compiled SQL (`filter`, what
  // materializes into DQRule.filter) in sync. compileAstToSql yields the raw
  // predicate (no NOT wrapping) — exactly a WHERE clause.
  const handleFilterAstChange = (next: LowcodeAstV2) => {
    setFilterAst(next);
    setFilter(compileAstToSql(next));
  };

  // Operator cell for the row-filter builder rows. A filter row is never the
  // rule-type anchor (the rule type is fixed by the time the filter is edited),
  // so every row — including the first — uses the operators-only searchable
  // ConditionSelector keyed to that row's own column family, mirroring the main
  // low-code builder's secondary-row picker. This replaces the old
  // non-searchable OperatorDropdown fallback.
  const renderFilterOperator = ({
    family,
    value,
    onChange,
  }: {
    family: LowcodeFamily;
    value: string;
    onChange: (op: string) => void;
    isFirst: boolean;
  }) => (
    <ConditionSelector
      checkFunctions={checkFunctions}
      currentSlots={currentSlots}
      operatorFamily={family}
      onSelect={(choice) => {
        if (choice.operator) onChange(choice.operator);
      }}
      disabled={readOnly}
      currentLabel={value || t("rulesRegistry.lowcodeOperatorPlaceholder")}
      operatorsOnly
    />
  );

  // The low-code family of the ANCHOR column (the first declared slot) — drives
  // which monospace operators the merged selector's Condition Builder drill-in
  // offers. Falls back to ANY when nothing is declared yet.
  const anchorOperatorFamily: LowcodeFamily = currentSlots[0]
    ? slotFamilyToLowcode(currentSlots[0].family)
    : "ANY";

  // The target authoring mode a decision-point / change-type *choice* lands in.
  // Both "Cross-Table SQL" (type "sql") and "Single Table SQL"
  // (native "sql_expression") share the sql-mode editor.
  const choiceTargetMode = (choice: DecisionPointChoice): RegistryMode =>
    choice.type === "lowcode"
      ? "lowcode"
      : choice.type === "sql"
        ? "sql"
        : choice.fnName === "sql_expression"
          ? "sql"
          : "dqx_native";

  // Whether the CURRENT mode holds real authored content that a switch to a
  // different mode couldn't preserve losslessly — drives the guarded confirm
  // dialog (see requestModeChange). A blank editor switches silently.
  const currentModeHasContent = (): boolean => {
    if (mode === "dqx_native") return functionName.trim().length > 0;
    if (mode === "sql") return sqlPredicate.trim().length > 0;
    return lowcodeAst.rows.some((r) => (r.column_ref ?? "").trim().length > 0);
  };

  // Granularity only describes something once a condition exists. An empty
  // custom editor has no shape to derive a level from, so `effectiveGranularity`
  // falls through to "Row-level" and the header asserts it as though the author
  // had decided it — about a body they haven't written yet. Hide the whole
  // control until there is input to describe. Native is unaffected: picking a
  // check is picking its level, and `conditionChosen` already requires one.
  const granularityDescribesSomething = conditionChosen && currentModeHasContent();
  // The row-level / dataset-level switch is shown under exactly this condition.
  // The SQL editor's "complex query" links reuse it so they appear with the switch.
  const showGranularityControl = granularityDescribesSomething && granularityFrozenReason === undefined;

  // Auto-assign a data type to the ANCHOR (first) low-code column when the
  // author picked an operator from a typed group while the column was still
  // "any" — so the column's family follows the operator they chose.
  const applyOperatorFamilyToAnchor = (family: LowcodeFamily) => {
    const slotFamily: RuleSlotFamilyType = (
      { NUMERIC: "numeric", TEXTUAL: "text", TEMPORAL: "temporal", BOOLEAN: "boolean", ANY: "any" } as const
    )[family];
    setSqlSlots((prev) => {
      if (prev.length === 0 || prev[0].family === slotFamily) return prev;
      const next = prev.slice();
      next[0] = { ...next[0], family: slotFamily };
      return next;
    });
  };

  // Apply a rule-type *choice*: land in the target mode, translating or
  // carrying over as much authored state as the transition allows (ported from
  // dqlake's ModeSwitchDialog, generalized to the three DQX modes + the native
  // function picker). Shared by the first-time decision point and the guarded
  // change-type re-pick so both stay byte-identical.
  const applyChoice = (choice: DecisionPointChoice) => {
    const next = choiceTargetMode(choice);
    // CRIT-2: a rule-TYPE change abandons the loaded cross-table sql_query body
    // (its SELECT is being replaced by a fresh native/lowcode/single-table
    // surface), so drop the passthrough — a later switch back to SQL must build
    // from the new state, not resurrect the old query.
    loadedSqlQueryRef.current = null;
    // The granularity choice belonged to the body being replaced, so it resets
    // with it — a fresh surface starts row-level with no merge keys. Moving
    // between the two custom SURFACES replaces nothing, so the choice travels
    // with the rule: clearing it there would make a glance at the builder tab
    // silently drop the merge keys the author picked in SQL (the low-code -> SQL
    // branch below re-derives both when it re-translates the editor).
    if (!isCustomSurfaceHop(mode, next)) {
      setSqlGranularity("row");
      setSqlMergeColumns("");
    }
    // Low-Code -> SQL: translate the built rows + joins into the SQL editor
    // so the author keeps their work instead of retyping it, and cache the
    // AST + group-by so switching back can restore it (item 5).
    if (mode === "lowcode" && next === "sql") {
      lowcodeCacheRef.current = { ast: lowcodeAst, groupBy };
      const predicate = compileAstToSql(lowcodeAst);
      // Refresh the editor only while it is empty, still holds OUR last
      // translation, or the author has since edited the builder. Otherwise their
      // hand-written SQL is the newer expression of the rule and re-translating
      // would silently destroy it every time they glanced at the builder tab.
      const current = stripSqlLineComments(sqlPredicate).trim();
      const ours = stripSqlLineComments(autoTranslatedSqlRef.current ?? "").trim();
      if (predicate && (current === "" || current === ours || lowcodeEditedRef.current)) {
        setSqlPredicate(predicate);
        autoTranslatedSqlRef.current = predicate;
        // Granularity + merge keys come from what the BUILDER would have emitted,
        // so the translated rule runs identically. The builder derives row keys
        // implicitly (join keys, or the group-by columns); the SQL surface makes
        // them explicit, and leaving them blank would quietly turn a row-level
        // joined check into a dataset-level one.
        const built = compileLowcodeBody(lowcodeAst, groupBy);
        setSqlGranularity(bodyGranularity(built));
        setSqlMergeColumns((built.merge_columns ?? []).join(", "));
      }
    }
    // SQL -> Low-Code. When the SQL is still exactly what the cached AST
    // compiles to (item 5), restore that AST verbatim — nothing is lost and the
    // author gets their own rows back, aggregate params and all. Otherwise the
    // SQL was hand-written or hand-edited and is read back BEST EFFORT: every
    // condition the builder can express becomes a row, and whatever can't
    // (nested groups, unknown functions, a whole SELECT) is REPORTED to the
    // author rather than silently dropped or, worse, guessed at.
    if (mode === "sql" && next === "lowcode") {
      const cache = lowcodeCacheRef.current;
      const currentSql = stripSqlLineComments(sqlPredicate).trim();
      if (cache && compileAstToSql(cache.ast).trim() === currentSql) {
        setLowcodeAst(cache.ast);
        setGroupBy(cache.groupBy);
      } else {
        lowcodeCacheRef.current = null;
        setGroupBy("");
        const imported = parseSqlToLowcode(
          sqlPredicate,
          lowcodeColumns,
          sqlParameters.map((p) => p.name),
        );
        const anchor = lowcodeColumns[0]?.name ?? currentSlots[0]?.name ?? "column_1";
        const rows = imported.rows.length > 0 ? imported.rows.slice() : [seededFirstLowcodeRow(anchor)];
        // An operator picked on the way in (the selector's drill-in) still wins
        // over whatever the first imported row carries.
        if (choice.operator) {
          rows[0] = { ...rows[0], kind: "row", column_ref: rows[0].column_ref || anchor, operator: choice.operator };
        }
        setLowcodeAst({ rows, joins: [] });
      }
      if (choice.operatorFamily) applyOperatorFamilyToAnchor(choice.operatorFamily);
      lowcodeEditedRef.current = false;
      // Leaving native for SQL/Low-Code is a body-type change: clear the native
      // function selection so a stale function name can't leak into the saved rule.
      setFunctionName("");
      setParamRawValues({});
      setMode(next);
      setModeSwitch(null);
      return;
    }
    // Landing in Low-Code with nothing translated over (e.g. from a blank SQL
    // predicate) — seed the first condition row (item 7) rather than leaving
    // an empty builder.
    if (next === "lowcode" && lowcodeAst.rows.length === 0) {
      setLowcodeAst((prev) => ({ ...prev, rows: [seededFirstLowcodeRow(lowcodeColumns[0]?.name ?? "column_1")] }));
    }
    // Column carry-over: leaving native → sql/lowcode: copy nativeSlots →
    // sqlSlots so the "Columns used" panel is unchanged. Clear the native
    // function selection too — a body-type change must not leave a stale
    // functionName behind (the sql branch below clears it as well; this covers
    // the native → lowcode fall-through path).
    if (mode === "dqx_native" && (next === "sql" || next === "lowcode")) {
      if (nativeSlots.length > 0) setSqlSlots(nativeSlots.map((s, i) => ({ ...s, arg_key: undefined, position: i })));
      setFunctionName("");
      setParamRawValues({});
    }
    if (next === "sql") {
      // A fresh SQL surface: pick between Single Table (sql_expression) and the
      // Cross-Table joins card. Clear the native function selection so it never
      // leaks into the saved sql-mode rule.
      setFunctionName("");
      setParamRawValues({});
      // Reset the SQL editor to empty when entering it from NATIVE, so a stale
      // predicate/joins can't survive a change-away-then-back sequence and
      // resave as a broken rule (CRIT-2 residual — a loaded cross-table SELECT
      // left in sqlPredicate would otherwise re-emit as { predicate }). The
      // Low-Code -> SQL branch above intentionally seeds sqlPredicate with the
      // compiled predicate, so it's excluded; sql -> sql is a no-op blocked by
      // requestModeChange upstream.
      if (mode === "dqx_native") {
        setSqlPredicate("");
        autoTranslatedSqlRef.current = null;
      }
      setMode("sql");
      setModeSwitch(null);
      return;
    }
    if (next === "dqx_native" && choice.type === "native" && choice.fnName) {
      setFunctionName(choice.fnName);
      setParamRawValues({});
      setPolarity("pass");
      const nextFn = checkFunctions.find((f) => f.name === choice.fnName);
      const { slots: sigSlots } = deriveSlotsAndParameters(nextFn);
      // Merge sqlSlots into the function's signature so the "Columns used" panel
      // retains the author's column names/tags rather than blindly re-seeding.
      setNativeSlots(mergeCarriedSlotsIntoSignature(sigSlots, sqlSlots));
      setMode("dqx_native");
      setModeSwitch(null);
      return;
    }
    // Condition Builder with a chosen operator (from the merged selector's
    // operators drill-in): ensure a first row exists and stamp the operator +
    // the anchor column onto it, so picking "is null" lands the author on a
    // ready row rather than a blank builder.
    // A custom condition picked straight off the root arrives with no operator —
    // the surface is a tab now, not a menu step, so there is no operator drill-in
    // on the way in. Seed the first row so the builder opens ready to edit
    // instead of as an empty canvas.
    if (next === "lowcode" && !choice.operator) {
      const anchorCol = lowcodeColumns[0]?.name ?? currentSlots[0]?.name ?? "column_1";
      setLowcodeAst((prev) => (prev.rows.length > 0 ? prev : { ...prev, rows: [seededFirstLowcodeRow(anchorCol)] }));
    }
    if (next === "lowcode" && choice.operator) {
      const anchorCol = lowcodeColumns[0]?.name ?? currentSlots[0]?.name ?? "column_1";
      setLowcodeAst((prev) => {
        const rows = prev.rows.length > 0 ? prev.rows.slice() : [seededFirstLowcodeRow(anchorCol)];
        rows[0] = { ...rows[0], kind: "row", column_ref: rows[0]?.column_ref || anchorCol, operator: choice.operator! };
        return { ...prev, rows };
      });
      if (choice.operatorFamily) applyOperatorFamilyToAnchor(choice.operatorFamily);
    }
    // Entering the builder from anywhere else starts it untouched, so a later
    // glance at the SQL tab doesn't count as "the builder is newer".
    if (next === "lowcode") lowcodeEditedRef.current = false;
    setMode(next);
    setModeSwitch(null);
  };

  // Apply the confirmed guarded switch.
  const performModeSwitch = (choice: DecisionPointChoice) => applyChoice(choice);

  // First-time decision point (create flow): no prior content, so no guard.
  // The inline "Change rule type" button temporarily returns an existing rule
  // to this same picker; in that case restore the body immediately and use the
  // normal guarded switch path so authored content is never discarded without
  // confirmation.
  const handleDecisionPointSelect = (choice: DecisionPointChoice) => {
    if (currentModeHasContent()) {
      setDecisionPointChosen(true);
      requestModeChange(choice);
      return;
    }
    setDecisionPointChosen(true);
    applyChoice(choice);
  };

  // Re-pick after the decision point (change rule type). Guarded: if the
  // current mode holds content the target can't preserve, confirm first;
  // otherwise switch immediately. A no-op re-pick of the same mode is ignored.
  const requestModeChange = (choice: DecisionPointChoice) => {
    const next = choiceTargetMode(choice);
    // Already in Low-Code and the author just picked an operator from the merged
    // selector: that's a plain operator change on the first row, NOT a rule-type
    // switch — apply it directly (no guarded confirm).
    if (next === "lowcode" && mode === "lowcode" && choice.operator) {
      setLowcodeAst((prev) => {
        if (prev.rows.length === 0) return prev;
        const rows = prev.rows.slice();
        rows[0] = { ...rows[0], operator: choice.operator! } as AnyRow;
        return { ...prev, rows };
      });
      if (choice.operatorFamily) applyOperatorFamilyToAnchor(choice.operatorFamily);
      return;
    }
    // Re-selecting the same native function (or the same non-native surface with
    // no fn change) is a no-op — don't reset the editor.
    if (next === mode && !(next === "dqx_native" && choice.fnName && choice.fnName !== functionName)) {
      return;
    }
    const direction = modeSwitchDirection(mode, next, currentModeHasContent());
    if (direction === null) {
      applyChoice(choice);
      return;
    }
    setModeSwitch({ direction, choice });
  };

  // Threshold field — rendered inside each per-mode Advanced disclosure so
  // there is exactly ONE Advanced section per Implementation mode (lowcode /
  // dqx_native / sql) containing both that mode's content AND the threshold
  // input.  Gated on `thresholdEnabled` so it vanishes when the feature flag
  // is off.  The JSX move is display-only; all round-trip touch points
  // (snapshotFromRule, PRISTINE, buildUserMetadata, currentSnapshot,
  // hydration effect, applyParsedToForm) reference `passThreshold` /
  // `RESERVED_PASS_THRESHOLD_KEY` directly and are unaffected.
  const thresholdField = thresholdEnabled ? (
    <div className="space-y-1.5">
      <div className="flex items-center gap-1.5">
        <Label className="text-xs">{t("rulesRegistry.defaultPassThresholdLabel")}</Label>
        <HelpTooltip text={t("rulesRegistry.defaultPassThresholdHint")} />
      </div>
      <div className="flex items-center gap-1.5">
        <Input
          type="number"
          min={0}
          max={100}
          step={1}
          className="h-8 w-28 text-xs font-mono"
          placeholder={String(defaultThreshold)}
          disabled={readOnly}
          value={passThreshold ?? ""}
          onChange={(e) => {
            const raw = e.target.value;
            if (raw === "") {
              setPassThreshold(null);
            } else {
              const n = parseInt(raw, 10);
              if (Number.isFinite(n)) setPassThreshold(Math.max(0, Math.min(100, n)));
            }
          }}
        />
        <span className="text-xs text-muted-foreground">%</span>
      </div>
    </div>
  ) : null;

  // A stored `filter` with no companion `filter_ast` was not authored in the
  // visual builder — it is raw SQL (a contract / YAML import, or a filter typed
  // in SQL mode before the rule type changed). The builder cannot represent an
  // arbitrary predicate, and rendering it empty would read as "no row filter"
  // while the rule quietly filters rows, so show the predicate in the same SQL
  // editor SQL mode uses. Clearing the text hands the field back to the builder.
  const rowFilterIsRawSql = filter.trim().length > 0 && filterAst.rows.length === 0;

  // Inline reason a raw-SQL row filter blocks Save (see `filterError`), or,
  // when nothing blocks it, the non-blocking Spark-analysis warning.
  const rowFilterErrorLine = filterError ? (
    <p role="alert" className="text-[10px] text-red-500 flex items-center gap-1">
      <AlertCircle className="h-2.5 w-2.5 shrink-0" />
      {filterError}
    </p>
  ) : (
    <RuleFilterAnalysisWarning analysis={filterAnalysis} />
  );

  // Row filter — a SQL WHERE predicate applied before the rule condition,
  // scoping the rows the check considers. Shared verbatim by the low-code and
  // native Advanced sections (the SQL mode's own editor lives inline in its
  // block): the AST persists as `body.filter_ast` and the compiled predicate
  // materializes into DQRule.filter.
  const rowFilterField = (
    <div className="space-y-1.5">
      <Label className="text-xs">{t("rulesRegistry.filterLabel")}</Label>
      {rowFilterIsRawSql ? (
        <>
          <div className={cn(filterError && "rounded-md ring-1 ring-red-400")}>
            <PredicateEditor
              value={filter}
              onChange={setFilter}
              declaredColumns={currentSlots}
              declaredParameters={mode === "sql" || mode === "lowcode" ? sqlParameters : []}
              placeholder={t("rulesRegistry.filterPlaceholder")}
              disabled={readOnly}
              ariaLabel={t("rulesRegistry.filterLabel")}
              autoHeight
            />
          </div>
          {rowFilterErrorLine}
          <p className="text-[11px] text-muted-foreground">{t("rulesRegistry.filterRawSqlHint")}</p>
        </>
      ) : (
        <>
          <FilterBuilder
            ast={filterAst}
            onChange={handleFilterAstChange}
            declaredColumns={filterColumns}
            readOnly={readOnly}
            renderOperator={renderFilterOperator}
          />
          {rowFilterErrorLine}
        </>
      )}
    </div>
  );

  const implementationTabContent = (
    // `w-full` pins this tab's content to the tab strip's stable width
    // regardless of which mode's fields it's currently rendering (DQX
    // Native / Low-Code / SQL each have different intrinsic content), so
    // switching Rule Type doesn't visibly shift the panel left/right.
    <div className="w-full space-y-4 pt-2">
      {/* "Columns used" ALWAYS leads the Implementation area — from the very
          start, before any rule type is chosen (item: always show the panel +
          let authors "+ Add column" up front). It renders for SQL / Low-Code
          unconditionally and for DQX Native when the selected function has
          column-kind params; the default create mode is Low-Code, so a
          brand-new rule shows the seeded `{{column_1}}` slot immediately. */}
      {showColumnsUsedPanel && (
        <SlotsPanel
          value={currentSlots}
          onChange={handleSlotsChange}
          disabled={readOnly}
          allowAddRemove={mode !== "dqx_native"}
          expandableArgKey={mode === "dqx_native" ? nativeExpandableArgKey : undefined}
          lockFamily={mode === "dqx_native"}
          slotTags={slotTags}
          onSlotTagsChange={setSlotTags}
          isSingleColumnFn={mode === "dqx_native" && fnDerivedSlots.length === 1 && !nativeExpandableArgKey}
          addDisabledReason={conditionChosen ? undefined : t("rulesRegistry.advancedGatedTooltip")}
          onMoveToParameters={mode === "sql" || mode === "lowcode" ? moveSlotToParameters : undefined}
          onAcceptParameter={mode === "sql" || mode === "lowcode" ? moveParameterToColumns : undefined}
          colorPlaceholders={colorPlaceholders}
        />
      )}
      {(mode === "sql" || mode === "lowcode") && (
        <ParametersPanel
          value={sqlParameters}
          onChange={(next) => {
            // Keep visual-builder `{{param}}` references on a renamed parameter.
            if (mode === "lowcode") {
              const renames = detectRenames(
                sqlParameters.map((p) => p.name),
                next.map((p) => p.name),
              );
              if (renames.length > 0) {
                setLowcodeAst(renames.reduce((ast, [from, to]) => renameParamInAst(ast, from, to), lowcodeAst));
              }
            }
            setSqlParameters(next);
          }}
          disabled={readOnly}
          takenNames={sqlSlots.map((s) => s.name)}
          onAcceptSlot={moveSlotToParameters}
          colorPlaceholders={colorPlaceholders}
          addDisabledReason={conditionChosen ? undefined : t("rulesRegistry.advancedGatedTooltip")}
          overridableNames={overridableParameters}
          onOverridableNamesChange={setOverridableParameters}
        />
      )}
      {mode === "dqx_native" && (
        <ParametersPanel
          value={nativeScalarParams.map((p) => ({
            ...p,
            value: parseParamValue(p.type, paramRawValues[p.name] ?? ""),
          }))}
          onChange={(next) => {
            setParamRawValues((prev) => {
              const updated = { ...prev };
              for (const param of next) updated[param.name] = paramValueToRaw(param.value);
              return updated;
            });
          }}
          disabled={readOnly}
          takenNames={currentSlots.map((s) => s.name)}
          lockStructure
          colorPlaceholders={colorPlaceholders}
          overridableNames={overridableParameters}
          onOverridableNamesChange={setOverridableParameters}
        />
      )}

      {/* Condition — ALWAYS shown (item: the "Condition" header appears from
          the start). Before a rule type is chosen, the section is just the
          entry-point row `IF {{column_1}} [type/function picker]`, reusing the
          low-code IF framing. Once chosen, the stable header holds the
          authoring-surface and granularity switches; changing rule type moves
          back to an explicit inline button below instead of another dropdown
          competing with those switches. */}
      <div className="space-y-2">
        {/* Same header treatment as "Columns used" (SectionHeader h2) so the
            Implementation section headers are consistent with each other and
            with About/Permissions. */}
        {/* Granularity rides on the Condition header — the same place for every
            rule type, so "does this judge rows or the whole table?" is answered
            without hunting. Live only where it's genuinely a choice (see
            GranularitySwitch); frozen states carry the reason as a tooltip. */}
        <SectionHeader
          className="min-h-7"
          action={
            conditionChosen ? (
              <div className="flex items-center gap-3">
                {mode !== "dqx_native" && (
                  <div className="flex items-center gap-2">
                    <span className="text-[10px] uppercase tracking-wider text-muted-foreground">
                      {t("rulesRegistry.customSurfaceLabel")}
                    </span>
                    {/* Sliding-thumb toggle (matching the AND/OR combinator +
                        PASS/FAIL polarity switches): an absolutely-positioned
                        thumb slides between the two segments on change rather
                        than the active fill swapping instantly. Clicking a
                        segment routes through the guarded requestModeChange. */}
                    <div className="relative inline-grid grid-cols-2 h-7 items-center rounded-full border bg-muted/30 p-1">
                      <span
                        aria-hidden
                        className={cn(
                          "absolute top-1 bottom-1 left-1 w-[calc(50%-4px)] rounded-full bg-foreground ring-1 ring-foreground/20 transition-transform duration-200 ease-out",
                          mode === "sql" && "translate-x-full",
                        )}
                      />
                      <button
                        type="button"
                        disabled={readOnly}
                        onClick={() => requestModeChange({ type: "lowcode" })}
                        className={cn(CUSTOM_SURFACE_THUMB_TAB_CLASS, mode !== "sql" ? "text-background" : "text-muted-foreground hover:text-foreground")}
                      >
                        <SlidersHorizontal className="h-3.5 w-3.5" />
                        {t("rulesRegistry.customSurfaceVisual")}
                      </button>
                      <button
                        type="button"
                        disabled={readOnly}
                        onClick={() => requestModeChange({ type: "sql" })}
                        className={cn(CUSTOM_SURFACE_THUMB_TAB_CLASS, mode === "sql" ? "text-background" : "text-muted-foreground hover:text-foreground")}
                      >
                        <Code2 className="h-3.5 w-3.5" />
                        {t("rulesRegistry.customSurfaceSql")}
                      </button>
                    </div>
                  </div>
                )}
                {showGranularityControl && (
                  <div className="flex items-center gap-2">
                    <span className="text-[10px] uppercase tracking-wider text-muted-foreground">
                      {t("rulesRegistry.granularityLabel")}
                    </span>
                    <GranularitySwitch
                      value={effectiveGranularity}
                      onChange={readOnly ? undefined : setSqlGranularity}
                      disabled={readOnly}
                      disabledReason={
                        effectiveGranularity === "row"
                          ? t("rulesRegistry.granularityRowTooltip")
                          : t("rulesRegistry.granularityDatasetTooltip")
                      }
                    />
                  </div>
                )}
              </div>
            ) : undefined
          }
        >
          {t("rulesRegistry.conditionLabel")}
        </SectionHeader>
        {/* Unified top row — the low-code condition-row chrome
            (`IF [column ▾] [selector] …`) is reused for EVERY rule type. The
            operator cell is the merged ConditionSelector: a cycling rule-type
            picker before anything is chosen, else the native-checks list. This
            anchor renders for the UNCHOSEN and NATIVE states only; a custom
            condition shows its type on the section header's chip instead, since
            its body is either the builder's own rows or a bare SQL editor. */}
        {(!decisionPointChosen || mode === "dqx_native") && (
          // Same FIXED column (11rem) + function (18rem) widths as LowcodeRow so
          // the {{column}} and <FUNCTION> boxes are identical across page-load /
          // native / Condition Builder. This anchor row has no value input, so
          // there is no 4th track.
          <div className="grid grid-cols-[80px_11rem_18rem] gap-2 items-center py-1">
            <div className="flex items-center h-8 justify-self-start">
              {/* Same IF styling as LowcodeRow's inline IF so the framing word is
                  identical in size across native / low-code / SQL. */}
              <span className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
                {t("rulesRegistry.ifCondition")}
              </span>
            </div>
            {/* Column cell — styled like the low-code column Select but DISABLED.
                Before a type is chosen it explains that a condition must be
                picked first; once a native basic check is chosen it explains
                that the input column is governed by "Columns used" above (a
                basic check takes a single input column). Cursor-following tooltip. */}
            <CursorTooltip
              text={
                conditionChosen
                  ? t("rulesRegistry.nativeSingleColumnTooltip")
                  : t("rulesRegistry.advancedGatedTooltip")
              }
            >
              <span className="inline-block w-full">
                <button
                  type="button"
                  disabled
                  data-slot="select-trigger"
                  className="border-input dark:bg-input/30 flex h-8 w-full items-center justify-between gap-2 rounded-md border bg-transparent px-3 py-1 font-mono text-xs whitespace-nowrap shadow-xs opacity-70 cursor-not-allowed"
                >
                  <span className="truncate">
                    {currentSlots[0] ? `{{${currentSlots[0].name}}}` : "{{column_1}}"}
                  </span>
                  <ChevronDown className="size-4 opacity-50 shrink-0" />
                </button>
              </span>
            </CursorTooltip>
            <ConditionSelector
              checkFunctions={checkFunctions}
              currentSlots={currentSlots}
              operatorFamily={anchorOperatorFamily}
              onSelect={decisionPointChosen ? requestModeChange : handleDecisionPointSelect}
              disabled={readOnly}
              currentLabel={decisionPointChosen ? currentTypeLabel : undefined}
              // Root is the check list now, so every mode re-opens there: a
              // native check lands back on its own list, and SQL has no submenu.
              initialView="root"
            />
          </div>
        )}
        {/* Low-Code builder renders INSIDE the Condition section (directly under
            the header, same as the anchor row above) so the IF row sits at the
            identical vertical position across every rule type. EVERY row's
            operator cell (incl. aggregated) is the merged ConditionSelector: the
            FIRST row hosts escalation / change-rule-type; secondary rows (2+)
            are operators-only. Advanced + THEN THE ROW follow below. */}
        {decisionPointChosen && mode === "lowcode" && (
          <LowcodeBuilder
            ast={lowcodeAst}
            onChange={(nextAst) => {
              // Only an edit made HERE marks the builder as the newer surface —
              // programmatic writes (imports, seeds, slot renames) must not.
              lowcodeEditedRef.current = true;
              setLowcodeAst(nextAst);
            }}
            declaredColumns={lowcodeColumns}
            declaredParameters={sqlParameters}
            readOnly={readOnly}
            hasGroupBy={groupBy.trim().length > 0}
            renderOperator={({ family, value, onChange, isFirst }) =>
              isFirst ? (
                <ConditionSelector
                  checkFunctions={checkFunctions}
                  currentSlots={currentSlots}
                  // Key the operator/function list to THIS row's selected
                  // column family (not the first declared slot). Swapping the
                  // IF column then refreshes the offered expressions — e.g.
                  // picking a text column after a numeric one now surfaces the
                  // text operators. `family` is ANY (all operators) until a
                  // column is chosen, matching the anchor fallback.
                  operatorFamily={family}
                  onSelect={requestModeChange}
                  disabled={readOnly}
                  currentLabel={value || t("rulesRegistry.coreConditionBuilder")}
                  // Already in Condition Builder: re-open straight into the
                  // operators list (back-arrow returns to root to change type).
                  initialView="operators"
                />
              ) : (
                // Secondary row: operators-only merged dropdown, keyed to THIS
                // row's column family, setting THIS row's operator.
                <ConditionSelector
                  checkFunctions={checkFunctions}
                  currentSlots={currentSlots}
                  operatorFamily={family}
                  onSelect={(choice) => {
                    if (choice.operator) onChange(choice.operator);
                  }}
                  disabled={readOnly}
                  currentLabel={value || t("rulesRegistry.lowcodeOperatorPlaceholder")}
                  operatorsOnly
                />
              )
            }
          />
        )}
        {/* SQL surface renders in the SAME slot inside the Condition section as
            the builder's rows, and its IF sits in a cell shaped like
            LowcodeRow's first column (py-1 row, h-8 cell), so the framing
            word keeps one position when swapping between the two surfaces. */}
        {decisionPointChosen && mode === "sql" && (
          <div className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2 py-1">
              <div className="flex h-8 items-center gap-2">
                {!readOnly && (
                  <button
                    type="button"
                    onClick={() => setDecisionPointChosen(false)}
                    aria-label={t("rulesRegistry.changeRuleTypeHeader")}
                    title={t("rulesRegistry.changeRuleTypeHeader")}
                    className="text-muted-foreground hover:text-foreground -ml-1 p-0.5 rounded"
                  >
                    <ArrowLeft className="h-3.5 w-3.5" />
                  </button>
                )}
                <span className="text-[11px] font-semibold uppercase tracking-[0.08em] text-muted-foreground">
                  {t("rulesRegistry.ifCondition")}
                </span>
              </div>
              <SqlAiAssistMenu
                predicate={sqlPredicate}
                slots={sqlSlots}
                granularity={effectiveGranularity}
                onPredicateReplace={setSqlPredicate}
                onPolarityChange={setPolarity}
                onSlotsDeclare={(aiSlots) => {
                  const partitioned = partitionPlaceholderSlots(aiSlots);
                  setSqlSlots((prev) => mergeAiDeclaredSlots(prev, partitioned.columns, filter));
                  setSqlParameters((prev) => mergeAiDeclaredParameters(prev, partitioned.parameters));
                }}
                aiAvailability={aiAvailability}
                disabled={readOnly}
              />
            </div>
            {/* The "reference columns as {{column_name}}" hint sits BELOW the
                IF text (item 7), directly above the editor it explains. */}
            <PredicateEditorExplainer />
            {showGranularityControl && (
              <p className="text-xs text-muted-foreground flex flex-wrap items-center gap-x-1.5">
                <span>{t("rulesRegistry.sqlLearnMoreLabel")}</span>
                <a
                  href={CROSS_TABLE_SQL_DOCS_URL}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 text-primary underline-offset-4 hover:underline"
                >
                  {t("rulesRegistry.sqlLearnMoreCrossTable")}
                  <ExternalLink className="h-3 w-3" />
                </a>
                <span aria-hidden="true">·</span>
                <a
                  href={ROW_VS_DATASET_DOCS_URL}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="inline-flex items-center gap-1 text-primary underline-offset-4 hover:underline"
                >
                  {t("rulesRegistry.sqlLearnMoreRowDataset")}
                  <ExternalLink className="h-3 w-3" />
                </a>
              </p>
            )}
            <div className={cn(sqlError && "rounded-md ring-1 ring-red-400")}>
              <PredicateEditor
                value={sqlPredicate}
                onChange={setSqlPredicate}
                declaredColumns={sqlSlots}
                declaredParameters={sqlParameters}
                placeholder={t("rulesRegistry.sqlPredicatePlaceholder")}
                disabled={readOnly}
              />
            </div>
            {sqlError && (
              <p className="text-[10px] text-red-500 flex items-center gap-1">
                <AlertCircle className="h-2.5 w-2.5 shrink-0" />
                {sqlError}
              </p>
            )}
            {/* Any SQL rule can read another table (a full query's JOIN, or a plain
                condition's subquery), and the task runner reads it either way. The
                prompt renders nothing until the text names a table. */}
            <ReferenceGrantPrompt sqlQuery={sqlPredicate} />
            {/* Dataset-level SQL query warning: the query must collapse to one row.
                Merge-columns picker is in the Advanced section below. */}
            {sqlGranularityIsChoice && sqlGranularity === "dataset" && (
              <p className="text-[10px] text-amber-600 dark:text-amber-400 flex items-start gap-1">
                <AlertCircle className="mt-0.5 h-2.5 w-2.5 shrink-0" />
                {t("rulesRegistry.granularityAggregateWarning")}
              </p>
            )}
          </div>
        )}
      </div>

      {/* Advanced — always present in the layout, but DISABLED with an
          explanatory tooltip until a rule condition is chosen (there's nothing
          to configure yet). Once chosen, each mode renders its own populated
          Advanced section (below) instead of this gated placeholder. */}
      {!conditionChosen && (
        <CursorTooltip text={t("rulesRegistry.advancedGatedTooltip")}>
          <AdvancedDisclosure label={t("rulesRegistry.advancedSectionLabel")} disabled>
            <span />
          </AdvancedDisclosure>
        </CursorTooltip>
      )}

      {decisionPointChosen && mode === "lowcode" && (
        <div className="space-y-3">
          {/* The IF row / builder rows render up in the Condition section (so
              the row aligns across rule types); this block holds only the
              Advanced section + THEN THE ROW. */}
          {/* Advanced — group-by + joins, folded into the compiled SQL that
              actually runs (see lowcodeCompile.compileLowcodeBody). Placed
              above "THEN THE ROW" (item 23f) since group-by/joins configure
              the IF condition's inputs, not the row-level outcome below it. */}
          <AdvancedDisclosure label={t("rulesRegistry.advancedSectionLabel")}>
            {/* Joins come first: they widen the set of columns available to
                the condition (and to group-by below) by pulling in
                joined-table columns, so configuring them before grouping
                matches the data-flow the compiled SQL follows. Gets the full
                `lowcodeColumns` (declared slots + joined-table columns). */}
            <JoinsBuilder
              ast={lowcodeAst}
              onChange={setLowcodeAst}
              declaredColumns={lowcodeColumns}
              readOnly={readOnly}
            />
            {/* Group-by is restricted to declared `{{slot}}` columns (not
                joined-table columns): a grouping key becomes a `merge_column`,
                and DQX's row-level merge-back requires those columns to exist
                on the monitored input table. */}
            <GroupByField
              value={groupBy}
              onChange={setGroupBy}
              declaredColumns={lowcodeColumns.filter((c) => !c.name.includes("."))}
              disabled={readOnly}
            />
            {rowFilterField}
            {thresholdField}
          </AdvancedDisclosure>
          <div className="flex flex-wrap items-center gap-3">
            <FramingWord>{t("rulesRegistry.thenTheRow")}</FramingWord>
            <PredicatePolaritySwitch value={polarity} onChange={setPolarity} disabled={readOnly} />
          </div>
        </div>
      )}

      {decisionPointChosen && mode === "dqx_native" && (
        <div className="space-y-3">
          {/* The selected function is shown (and re-selected) via the
              persistent condition picker chip above — no separate function
              combobox here. Only the function's parameters render below. */}
          {nativeRefParams.length > 0 && (
            <div className="space-y-2 border-l pl-5 ml-3">
              <div className="flex flex-wrap gap-3">
                {nativeRefParams.map((p) => {
                  if (p.type === "ref_table") {
                    return (
                      <div key={p.name} className="space-y-1 w-full">
                        <div className="flex items-center gap-1.5">
                          <Label className="text-[11px] text-muted-foreground font-mono">
                            {p.name} {requiredParamNames.has(p.name) && <span className="text-destructive">*</span>}
                          </Label>
                          <HelpTooltip text={t("rulesRegistry.refTableTooltip")} />
                        </div>
                        <ReferenceTableField
                          value={paramRawValues[p.name] ?? ""}
                          onChange={(fqn) => setParamRawValues((prev) => ({ ...prev, [p.name]: fqn }))}
                          disabled={readOnly}
                        />
                      </div>
                    );
                  }
                  return (
                    <div key={p.name} className="space-y-1 w-full">
                      <div className="flex items-center gap-1.5">
                        <Label className="text-[11px] text-muted-foreground font-mono">
                          {p.name} {requiredParamNames.has(p.name) && <span className="text-destructive">*</span>}
                        </Label>
                        <HelpTooltip text={t("rulesRegistry.refColumnsTooltip")} />
                      </div>
                      <ReferenceColumnsField
                        refTableFqn={paramRawValues["ref_table"] ?? ""}
                        value={paramRawValues[p.name] ?? ""}
                        onChange={(csv) => setParamRawValues((prev) => ({ ...prev, [p.name]: csv }))}
                        disabled={readOnly}
                      />
                    </div>
                  );
                })}
              </div>
            </div>
          )}
          {functionName === "" && (
            <p className="text-[11px] text-muted-foreground italic">{t("rulesRegistry.nativeHint")}</p>
          )}
          {/* THEN THE ROW polarity switcher (item 11 + 12). Enabled only when
              the selected check accepts `negate`; otherwise frozen at "pass"
              (its inherent polarity) with an explanatory tooltip. Hidden until
              a function is chosen so the empty-state hint reads cleanly. */}
          {functionName !== "" && (
            // A little extra breathing room between the check's parameters and
            // the THEN THE ROW polarity switch.
            <div className="flex flex-wrap items-center gap-3 pt-2">
              <FramingWord>{t("rulesRegistry.thenTheRow")}</FramingWord>
              <PredicatePolaritySwitch
                value={nativeSupportsNegate ? polarity : "pass"}
                onChange={setPolarity}
                disabled={readOnly || !nativeSupportsNegate}
                disabledReason={!nativeSupportsNegate ? t("rulesRegistry.polaritySwitcherUnsupported") : undefined}
              />
            </div>
          )}
          {/* Advanced — row filter pre-applied before the rule condition,
              built visually with the same low-code row controls. */}
          <AdvancedDisclosure
            label={t("rulesRegistry.advancedSectionLabel")}
            defaultOpen={!!filter || passThreshold !== null}
          >
            {rowFilterField}
            {thresholdField}
          </AdvancedDisclosure>
        </div>
      )}

      {decisionPointChosen && mode === "sql" && (
        <div className="space-y-3">
          {/* The IF row + editor render up in the Condition section (so the IF
              lands in the same spot as the builder's); this block holds only the
              Advanced section + THEN THE ROW, mirroring the low-code split. */}
          {/* Advanced in SQL mode holds the MERGE COLUMNS picker (for row-level
              queries), a ROW FILTER code box authored in the same slot-aware SQL
              editor as the predicate, and the threshold field. Kept closed by
              default so opening a custom condition — or swapping between the
              visual builder and SQL — doesn't expand it. */}
          <AdvancedDisclosure label={t("rulesRegistry.advancedSectionLabel")}>
            {/* "Merge results back on" — only relevant for row-level full queries.
                Moved here from below the SQL editor so the editor area stays clean. */}
            {sqlGranularityIsChoice && sqlGranularity === "row" && (
              <div className="space-y-1.5">
                <GroupByField
                  value={sqlMergeColumns}
                  onChange={setSqlMergeColumns}
                  declaredColumns={sqlMergeColumnOptions}
                  disabled={readOnly}
                  label={t("rulesRegistry.granularityMergeColumnsLabel")}
                  placeholder={t("rulesRegistry.granularityMergeColumnsPlaceholder")}
                />
              </div>
            )}
            {/* Row filter — a SQL WHERE predicate applied before the rule
                condition. In SQL mode this uses the SAME code editor as the
                predicate (slot autocomplete + linting), not a plain input —
                consistent with authoring the rest of the rule in SQL. Supports
                {{slot}} placeholders. */}
            <div className="space-y-1.5">
              <Label className="text-xs">{t("rulesRegistry.filterLabel")}</Label>
              <div className={cn(filterError && "rounded-md ring-1 ring-red-400")}>
                <PredicateEditor
                  value={filter}
                  onChange={setFilter}
                  declaredColumns={sqlSlots}
                  declaredParameters={sqlParameters}
                  placeholder={t("rulesRegistry.filterPlaceholder")}
                  disabled={readOnly}
                  ariaLabel={t("rulesRegistry.filterLabel")}
                  autoHeight
                />
              </div>
              {rowFilterErrorLine}
            </div>
            {thresholdField}
          </AdvancedDisclosure>
          <div className="flex flex-wrap items-center gap-3">
            <FramingWord>{t("rulesRegistry.thenTheRow")}</FramingWord>
            <PredicatePolaritySwitch value={polarity} onChange={setPolarity} disabled={readOnly} />
          </div>
        </div>
      )}
    </div>
  );

  // Effective SQL predicate to test: the typed predicate in SQL mode, the
  // compiled AST in Low-Code mode (dqlake's draftForTest convention). DQX
  // Native rules compile on the backend from function + arguments when testable.
  const nativeTestable = mode === "dqx_native" && Boolean(selectedFn?.rule_testable);
  const nativeTestArguments = useMemo(
    () =>
      mode === "dqx_native"
        ? nativeArgumentsForTest(nativeSlots, selectedFn, derivedParams, paramRawValues)
        : undefined,
    [mode, nativeSlots, selectedFn, derivedParams, paramRawValues],
  );
  const testSlots = mode === "dqx_native" ? nativeSlots : sqlSlots;
  // Test what the rule will actually BE, not the raw editor text: buildSqlBody is
  // the same compile the save path uses, so a predicate carrying JOIN clauses
  // reaches the runner as the `sql_query` it becomes (wrapped, keys projected)
  // rather than as text that isn't valid SQL on its own. A bare predicate still
  // comes back as `predicate`, unchanged.
  const sqlTestBody =
    mode === "sql"
      ? buildSqlBody({
          sqlPredicate,
          sqlJoins: [],
          sqlQueryPassthrough: loadedSqlQueryRef.current,
          granularity: sqlGranularityIsChoice ? sqlGranularity : undefined,
          mergeColumns: mergeColumnList,
        })
      : null;
  const testEffectivePredicate =
    mode === "sql"
      ? (sqlTestBody?.sql_query ?? sqlTestBody?.predicate ?? "").trim()
      : mode === "lowcode"
        ? lowcodePredicate
        : "";
  const testCanRun =
    mode === "dqx_native"
      ? nativeTestable && functionName.trim().length > 0 && slotsHaveValidNames(nativeSlots) && nativeRequiredParamsFilled
      : testEffectivePredicate.length > 0 && (mode !== "sql" || sqlError === null);
  // The check the saved body will materialize to, decided by the same compile the
  // save path uses, so the Test run picks the builder the job will run.
  const testCheckFunction =
    mode === "sql" && sqlTestBody
      ? sqlCheckFunctionOf(sqlTestBody)
      : compiledLowcodeBody
        ? sqlCheckFunctionOf(compiledLowcodeBody)
        : undefined;
  const testTabContent = (
    <div className="space-y-3 pt-2">
      {mode === "dqx_native" && !nativeTestable ? (
        <div className="rounded-lg border bg-muted/30 p-4 flex items-center gap-3">
          <FlaskConical className="h-4 w-4 text-muted-foreground shrink-0" />
          <p className="text-xs text-muted-foreground">{t("rulesRegistry.testNotAvailableDqxNative")}</p>
        </div>
      ) : lowcodeAdvanced ? (
        <div className="rounded-lg border bg-muted/30 p-4 flex items-center gap-3">
          <FlaskConical className="h-4 w-4 text-muted-foreground shrink-0" />
          <p className="text-xs text-muted-foreground">{t("rulesRegistry.testNotAvailableAdvancedLowcode")}</p>
        </div>
      ) : (
        <RuleTestPanel
          predicate={testEffectivePredicate}
          polarity={polarity}
          slots={testSlots}
          ruleMode={mode === "lowcode" ? "lowcode" : mode === "dqx_native" ? "dqx_native" : "sql"}
          nativeFunction={mode === "dqx_native" ? functionName : undefined}
          nativeArguments={nativeTestArguments}
          lowcodeAdvanced={lowcodeAdvanced}
          checkFunction={testCheckFunction}
          datasetLevel={effectiveGranularity === "dataset"}
          canTest={testCanRun}
          parameters={
            mode === "dqx_native"
              ? nativeScalarParams.map((p) => ({
                  ...p,
                  value: parseParamValue(p.type, paramRawValues[p.name] ?? ""),
                }))
              : sqlParameters
          }
        />
      )}
    </div>
  );

  const historyTabContent = changesTarget ? (
    /* The saved rule against its approved versions, with the version timeline. */
    <RuleChangesPanel target={changesTarget} />
  ) : (
    <p className="text-xs text-muted-foreground italic pt-2">{t("rulesRegistry.historyNoData")}</p>
  );

  // Two-group tab strip, matching dqlake's RuleTabs: editing tabs (About /
  // Sharing / Implementation) on the left, review tabs (Test / History) on
  // the right, sharing one Tabs root so either side drives the same
  // TabsContent panels.
  // Build-with-AI banner, ported from dqlake's `BuildWithAiBanner` — always
  // visible above the tab strip (not a sub-tab), gated on AI availability.
  const buildWithAiBanner = showAiBanner && (
    <div
      className={cn(
        "ai-glow-mouse flex items-start gap-3 rounded-lg px-4 py-3 shadow-sm",
        AI_BANNER_BG,
        AI_BANNER_BORDER,
      )}
      onMouseMove={(e) => {
        const r = e.currentTarget.getBoundingClientRect();
        e.currentTarget.style.setProperty("--ai-mx", `${e.clientX - r.left}px`);
        e.currentTarget.style.setProperty("--ai-my", `${e.clientY - r.top}px`);
      }}
    >
      <Sparkles className="h-4 w-4 mt-2 shrink-0" stroke={AI_GRADIENT_URL} />
      <div className="relative flex-1">
        <Textarea
          ref={aiTextareaRef}
          rows={1}
          value={aiDescription}
          onChange={(e) => setAiDescription(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) {
              e.preventDefault();
              void handleAiGenerate();
            }
          }}
          disabled={aiBusy}
          maxLength={4000}
          aria-label={t(`rulesRegistry.${aiExampleKey}`)}
          className="min-h-[36px] resize-none border-0 bg-transparent dark:bg-transparent shadow-none focus-visible:ring-0 px-0 py-1.5 text-sm overflow-hidden"
        />
        {aiDescription === "" && (
          <span
            aria-hidden
            className="ai-text-shine pointer-events-none absolute left-0 top-1.5 text-sm whitespace-nowrap"
          >
            {t(`rulesRegistry.${aiExampleKey}`)}
          </span>
        )}
      </div>
      <Button
        type="button"
        size="sm"
        onClick={() => void handleAiGenerate()}
        disabled={aiBusy || !aiDescription.trim()}
        className={cn("gap-1.5", AI_BUTTON_BG, (aiBusy || !aiDescription.trim()) && "opacity-50 cursor-not-allowed")}
      >
        {aiBusy ? (
          <>
            <Loader2 className="h-3 w-3 animate-spin" />
            {t("rulesRegistry.aiGenerating")}
          </>
        ) : (
          t("rulesRegistry.aiGenerateButton")
        )}
      </Button>
    </div>
  );

  // Two-group tab strip, matching dqlake's RuleTabs: editing tabs (About /
  // Sharing / Implementation) on the left, review tabs (Test / History) on
  // the right, sharing one Tabs root so either side drives the same
  // TabsContent panels.
  const formBody = (
    <div className="space-y-4">
      <ModeSwitchDialog
        open={modeSwitch !== null}
        direction={modeSwitch?.direction ?? null}
        onCancel={() => setModeSwitch(null)}
        onConfirm={() => modeSwitch && performModeSwitch(modeSwitch.choice)}
      />
      {/* Incompatible column-type change warning: changing a column's data
          type in "Columns used" to a family that no longer supports an
          already-built condition clears those conditions. Confirm first. */}
      <AlertDialog open={pendingTypeChange !== null} onOpenChange={(o) => !o && setPendingTypeChange(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t("rulesRegistry.typeChangeWarnTitle")}</AlertDialogTitle>
            <AlertDialogDescription>
              {t("rulesRegistry.typeChangeWarnBody", {
                columns: (pendingTypeChange?.strandedColumns ?? []).join(", "),
              })}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => setPendingTypeChange(null)}>
              {t("common.cancel")}
            </AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                if (pendingTypeChange) {
                  clearStrandedRows(pendingTypeChange.nextSlots);
                  setCurrentSlots(pendingTypeChange.nextSlots);
                }
                setPendingTypeChange(null);
              }}
            >
              {t("rulesRegistry.typeChangeWarnConfirm")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog
        open={pendingDuplicateConfirm !== null}
        onOpenChange={(o) => !o && setPendingDuplicateConfirm(null)}
      >
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t("rulesRegistry.duplicateConfirmTitle")}</AlertDialogTitle>
            <AlertDialogDescription className="space-y-2">
              <span className="block">{pendingDuplicateConfirm?.message}</span>
              <span className="block">{t("rulesRegistry.duplicateConfirmDescription")}</span>
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel onClick={() => setPendingDuplicateConfirm(null)}>
              {t("rulesRegistry.duplicateConfirmNo")}
            </AlertDialogCancel>
            <AlertDialogAction
              onClick={() => {
                const pending = pendingDuplicateConfirm;
                setPendingDuplicateConfirm(null);
                if (!pending) return;
                void handleSave(pending.thenSubmit, pending.rationale, true);
              }}
            >
              {t("rulesRegistry.duplicateConfirmYes")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      {buildWithAiBanner}
      <Tabs value={pageTab} onValueChange={(v) => setPageTab(v as PageTab)}>
        <div className="flex flex-wrap items-center justify-between gap-3">
          <TabsList>
            <TabsTrigger value="about" className="gap-1.5">
              <Info className="h-3.5 w-3.5" />
              {t("rulesRegistry.tabAbout")}
            </TabsTrigger>
            <TabsTrigger value="permissions" className="gap-1.5">
              <Shield className="h-3.5 w-3.5" />
              {t("rulesRegistry.tabPermissions")}
            </TabsTrigger>
            {/* Muted vertical rule separating the metadata group (About /
                Permissions) from Implementation (item 10) — same divider the
                MT/TS tab shells use; `muted-foreground/40` stays visible over
                TabsList's `bg-muted` in both themes. */}
            <div aria-hidden="true" className="mx-1 self-stretch w-px my-1.5 bg-muted-foreground/40" />
            <TabsTrigger value="implementation" className="gap-1.5">
              <Wrench className="h-3.5 w-3.5" />
              {t("rulesRegistry.tabImplementation")}
            </TabsTrigger>
            {/* Item 35: Results now sits at the TRAILING position of the
                left/observability group (after Implementation) with its own
                divider — the same relative placement Monitored Tables and
                Table Spaces use (last left-aligned tab, LineChart icon),
                rather than the old trailing-of-the-right-group spot.
                Results is only meaningful once the rule is applied to at
                least one monitored table; until then (and for new rules) the
                trigger is disabled with an explanatory tooltip. The wrapping
                <span> is the tooltip trigger because the disabled button
                itself swallows pointer events. */}
            <div aria-hidden="true" className="mx-1 self-stretch w-px my-1.5 bg-muted-foreground/40" />
            {resultsNeedsApplyTooltip || resultsScoreError ? (
              <Tooltip>
                <TooltipTrigger asChild>
                  <span
                    tabIndex={0}
                    className={cn(
                      "inline-flex h-full",
                      resultsScoreError ? "cursor-pointer" : "cursor-not-allowed",
                    )}
                    aria-disabled="true"
                    // On a fetch error the wrapper doubles as the retry
                    // affordance (the disabled trigger swallows clicks).
                    onClick={resultsScoreError ? () => void ruleScoreQuery.refetch() : undefined}
                  >
                    <TabsTrigger value="results" className="gap-1.5" disabled aria-disabled="true">
                      <LineChart className="h-3.5 w-3.5" />
                      {t("rulesRegistry.tabResults")}
                    </TabsTrigger>
                  </span>
                </TooltipTrigger>
                <TooltipContent className="max-w-xs">
                  {resultsScoreError
                    ? t("rulesRegistry.resultsScoreErrorTooltip")
                    : t("rulesRegistry.resultsNotAppliedTooltip")}
                </TooltipContent>
              </Tooltip>
            ) : (
              <TabsTrigger
                value="results"
                className="gap-1.5"
                disabled={resultsDisabled}
                aria-disabled={resultsDisabled}
              >
                <LineChart className="h-3.5 w-3.5" />
                {t("rulesRegistry.tabResults")}
              </TabsTrigger>
            )}
          </TabsList>
          <TabsList>
            <TabsTrigger value="test" className="gap-1.5">
              <FlaskConical className="h-3.5 w-3.5" />
              {t("rulesRegistry.tabTest")}
            </TabsTrigger>
            <TabsTrigger value="history" className="gap-1.5" disabled={!sourceRule}>
              <HistoryIcon className="h-3.5 w-3.5" />
              {t("rulesRegistry.tabHistory")}
            </TabsTrigger>
          </TabsList>
        </div>
        <TabsContent value="about" className="pt-4">{aboutTabContent}</TabsContent>
        <TabsContent value="permissions" className="pt-4">{permissionsTabContent}</TabsContent>
        <TabsContent value="implementation" className="pt-4">{implementationTabContent}</TabsContent>
        <TabsContent value="test" className="pt-4">{testTabContent}</TabsContent>
        <TabsContent value="history" className="pt-4">{historyTabContent}</TabsContent>
        <TabsContent value="results" className="pt-4">
          {sourceRule && <RuleResultsTab ruleId={sourceRule.rule_id} />}
        </TabsContent>
      </Tabs>
      {jsonDialogOpen && !readOnly && (
        <RegistryRuleFormJsonDialog
          open={jsonDialogOpen}
          onOpenChange={setJsonDialogOpen}
          description={t("rulesRegistry.jsonDialogDescriptionApply")}
          checkJson={buildDqxCheckJson(
            {
              ...(sourceRule ?? {}),
              mode,
              definition: buildDefinition(),
              polarity: polarityIsMeaningful ? polarity : null,
              user_metadata: buildUserMetadata(),
            } as RegistryRuleOut,
            severityValueCriticality(labelDefinitions),
          )}
          currentDefinition={buildDefinition()}
          currentUserMetadata={buildUserMetadata()}
          currentMode={mode}
          checkFunctions={checkFunctions}
          onApply={applyParsedToForm}
          aiAvailable={showAiBanner}
        />
      )}
    </div>
  );

  // When a gate (`canSaveDraft` / `canSubmit`) is the reason a Save/Submit
  // button is disabled (as opposed to `saving` or a plain "nothing changed
  // yet" `!isDirty`), wrap it so hovering/focusing explains exactly which
  // field(s) still need a value — a disabled `<button>` never fires
  // pointer/focus events, so the trigger is a focusable wrapping span
  // around it (standard Radix pattern for tooltips on disabled controls).
  const withMissingFieldsTooltip = (
    button: ReactNode,
    disabledByGate: boolean,
    labels: string[],
    _tooltipKey: string,
  ) => {
    if (!disabledByGate || labels.length === 0) return button;
    return (
      <TooltipProvider delayDuration={200}>
        <Tooltip>
          <TooltipTrigger asChild>
            <span tabIndex={0} className="inline-flex">
              {button}
            </span>
          </TooltipTrigger>
          {/* A header line + one bullet per missing field, rather than a single
              comma-run — much easier to scan when several things are missing. */}
          <TooltipContent className="max-w-xs">
            <p className="font-medium">{t("rulesRegistry.missingFieldsHeader")}</p>
            <ul className="mt-1 list-disc pl-4 space-y-0.5">
              {labels.map((label, i) => (
                <li key={i}>{label}</li>
              ))}
            </ul>
          </TooltipContent>
        </Tooltip>
      </TooltipProvider>
    );
  };

  // A disabled Submit explains itself when the form is untouched, but not when
  // the form IS dirty and the edit simply isn't something the approval gate has
  // any say over (see `hasRevisionToSubmit`) — without a reason that reads as a
  // rule that refuses to save. Skipped when `canSubmit` is false, so this never
  // stacks a second tooltip on top of the missing-fields one.
  const withNoRevisionTooltip = (button: ReactNode) => {
    if (!submitDisabledNoChanges || !isDirty || !canSubmit) return button;
    return (
      <TooltipProvider delayDuration={200}>
        <Tooltip>
          <TooltipTrigger asChild>
            <span tabIndex={0} className="inline-flex">
              {button}
            </span>
          </TooltipTrigger>
          <TooltipContent className="max-w-xs">
            <p>{t("rulesRegistry.submitNoRevisionTooltip")}</p>
          </TooltipContent>
        </Tooltip>
      </TooltipProvider>
    );
  };

  // Save-draft + submit buttons, shared by the dialog footer and the page
  // header. `showSubmitIcon` adds the Send glyph on the submit button to match
  // the MT/TS header treatment; the dialog footer keeps its icon-less look by
  // passing `false`. All label/disabled logic (approvals-mode relabel via
  // `willAutoApprove`, published-revision wording, the `isEditing && !isDirty`
  // submit-only branch, and the missing-fields tooltips) is preserved verbatim.
  const renderSaveSubmitButtons = (showSubmitIcon: boolean): ReactNode => {
    if (readOnly) return null;
    const isPendingApproverEdit = editingRule?.status === "pending_approval" && !!onApprove;
    if (isPendingApproverEdit) {
      return (
        <Button
          variant="outline"
          onClick={() => void handleEditAndApprove()}
          disabled={saving || (isDirty && !canSubmit)}
          className={lifecycleActionClass("approve")}
        >
          {saving ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <CheckCircle2 className="h-3.5 w-3.5" />}
          {isDirty ? t("rulesRegistry.actionEditAndApprove") : t("rulesRegistry.actionApprove")}
        </Button>
      );
    }
    const submitIcon = showSubmitIcon ? <Send className="h-3.5 w-3.5" /> : null;
    return (
      <>
        {/* Grey out once there's nothing to save — either a blank,
            untouched create form or an already-persisted draft with no
            pending edits (re-saving it would just churn the audit log
            with no real change), matching dqlake's owner editor.
            Draft saves only need structural validity (`canSaveDraft`);
            the completeness bar applies to the submit buttons below. */}
        {withMissingFieldsTooltip(
          <Button
            variant="secondary"
            onClick={() => handleSave(false)}
            disabled={saving || !isDirty || !canSaveDraft}
            className="gap-2"
          >
            {/* Save icon (spinner while saving) + always "Save as draft" —
                consistent with the Tables and Collections editors. (Previously
                iconless and showed "Save" for a published revision.) */}
            {saving ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <Save className="h-3.5 w-3.5" />}
            {t("rulesRegistry.saveDraft")}
          </Button>,
          !canSaveDraft,
          missingDraftFieldLabels,
          "rulesRegistry.canSaveMissingFieldsTooltip",
        )}
        {isEditing && !isDirty ? (
          // The draft is already persisted and unchanged — submit it
          // for approval directly rather than issuing a redundant save.
          withMissingFieldsTooltip(
            <Button onClick={() => void handleSubmitOnly(null)} disabled={saving || !canSubmit || submitDisabledNoChanges} className="gap-2">
              {saving ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : submitIcon}
              {willAutoApprove
                ? t("rulesRegistry.publishNow")
                : isPublishedRevision
                  ? t("rulesRegistry.submitForReview")
                  : t("rulesRegistry.actionSubmit")}
            </Button>,
            !canSubmit,
            missingSubmitFieldLabels,
            "rulesRegistry.canSubmitMissingFieldsTooltip",
          )
        ) : (
          withNoRevisionTooltip(
            withMissingFieldsTooltip(
              <Button onClick={() => void handleSave(true, null)} disabled={saving || !isDirty || !canSubmit || submitDisabledNoChanges} className="gap-2">
                {saving ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : submitIcon}
                {willAutoApprove
                  ? t("rulesRegistry.saveAndPublish")
                  : isPublishedRevision
                    ? t("rulesRegistry.saveAndSubmitReview")
                    : t("rulesRegistry.saveAndSubmit")}
              </Button>,
              !canSubmit,
              missingSubmitFieldLabels,
              "rulesRegistry.canSubmitMissingFieldsTooltip",
            ),
          )
        )}
      </>
    );
  };

  const footerButtons = (
    <>
      {/* Item 18: the routed detail page ("page" variant) already offers a
          breadcrumb back to the registry list, so a redundant "Close" button
          here is pure clutter when the rule is being viewed read-only. Only
          the dialog variant (which has no other way to dismiss) and the
          editable ("Cancel") case keep this button. */}
      {!(readOnly && variant === "page") && (
        <Button variant="outline" onClick={closeAndReset} disabled={saving}>
          {readOnly ? t("common.close") : t("common.cancel")}
        </Button>
      )}
      {renderSaveSubmitButtons(false)}
    </>
  );

  if (variant === "page") {
    // The routed detail page already renders its own name/status/mode/
    // author-kind title above this component, so skip the dialog-style
    // title here (which would duplicate it). Save/Submit actions live in a
    // single top-right header row (matching the MT/TS binding headers)
    // rather than a bottom footer; the page's breadcrumb covers the dropped
    // Cancel/Close. The route passes its Approve/Reject buttons + the "…"
    // actions menu as `headerActions` so they render inline, immediately
    // after Save/Submit, in this same row (B2-7) instead of a separate row
    // in the page's own title header.
    // A pending rule's Approve goes in the banner with the other review actions.
    const approveInBanner = !!pendingBanner && editingRule?.status === "pending_approval" && !!onApprove;
    const saveSubmitButtons = approveInBanner ? null : renderSaveSubmitButtons(true);
    const hasHeaderActions = !!(saveSubmitButtons || headerActions);
    return (
      <div className="space-y-6">
        {(headerTitle || hasHeaderActions) && (
          // Title (left) + Save/Submit + Approve/Reject + "…" (right) share
          // ONE row so pending-approval actions sit in line with the title
          // rather than dropping to a separate row below it (B2-78). The
          // title flexes/truncates; the actions never wrap under the title
          // until the viewport genuinely can't fit both.
          <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2">
            {headerTitle ? <div className="flex min-w-0 flex-1 items-center">{headerTitle}</div> : <div />}
            {hasHeaderActions && (
              <div className="flex flex-wrap items-center justify-end gap-2">
                {saveSubmitButtons}
                {headerActions}
              </div>
            )}
          </div>
        )}
        {pendingBanner?.(approveInBanner ? renderSaveSubmitButtons(true) : null)}
        {formBody}
      </div>
    );
  }

  return (
    <Dialog open={open} onOpenChange={(next) => !saving && onOpenChange(next)}>
      <DialogContent className="max-w-2xl w-[95vw] max-h-[90vh] overflow-y-auto [scrollbar-gutter:stable]">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            {dialogTitle}
            {authorKindBadges}
          </DialogTitle>
          <DialogDescription className="sr-only">{t("rulesRegistry.dialogSrDescription")}</DialogDescription>
        </DialogHeader>
        {formBody}
        <DialogFooter>{footerButtons}</DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
