import { useMemo, useState } from "react";
import type * as React from "react";
import { QueryErrorResetBoundary, keepPreviousData } from "@tanstack/react-query";
import { ErrorBoundary } from "react-error-boundary";
import { Trans, useTranslation } from "react-i18next";
import { useNavigate } from "@tanstack/react-router";
import { AlertTriangle, ChevronDown, Loader2, MessageSquare, Search } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { FadeIn } from "@/components/anim/FadeIn";
import { cn } from "@/lib/utils";
import {
  useGetTableResults,
  useGetDqResultsRuns,
  useGetDqResultsFailedRows,
  useListResultDimensions,
  useListResultSeverities,
  useGetMonitoredTable,
  useGetTableColumns,
  useListRegistryRules,
  getDqResultsFailedRows,
  SavedViewPage,
  type EntityResultsOut,
  type RunsOut,
  type TrendPointOut,
  type DimensionOut,
  type SeverityOut,
  type RuleSlot,
} from "@/lib/api";
import selector from "@/lib/selector";
import { RESULTS_QUERY_OPTIONS } from "@/lib/results-invalidation";
import { usePassThresholdEnabled } from "@/hooks/use-pass-threshold-enabled";
import { GenieChatProvider } from "@/components/results/AskGenieButton";
import { ScoreBox } from "@/components/results/ScoreBox";
import { countChecksAndRules } from "@/components/results/testCounts";
import { RunPicker } from "@/components/results/RunPicker";
import { RunModeSelect, includeDraftsParam } from "@/components/results/RunModeSelect";
import { RunReviewStatusPanel } from "@/components/RunReviewStatusPanel";
import { CommentsDialog } from "@/components/CommentThread";
import { useListComments } from "@/lib/api-custom";
import { RunInProgressBanner } from "@/components/results/RunInProgressBanner";
import { CollapsibleSection } from "@/components/results/CollapsibleSection";
import { CollapseRegion } from "@/components/results/CollapseRegion";
import { ScoreTrendChart } from "@/components/results/ScoreTrendChart";
import { DimensionBreakdown } from "@/components/results/DimensionBreakdown";
import { FilterChips } from "@/components/results/FilterChips";
import { FailingRecordsTable } from "@/components/results/FailingRecordsTable";
import { DownloadFailedRecordsMenu } from "@/components/results/DownloadFailedRecordsMenu";
import { collectFailedRowPages, toFailingRecords } from "@/components/results/failedRecordsExport";
import { toCountSeries } from "@/components/results/countSeries";
import { computeSchemaDriftSummary } from "@/components/apply-rules/schemaDrift";
import { FilterToolbar } from "@/components/data-table/FilterToolbar";
import { stringArrayValue } from "@/components/data-table/saved-views";
import {
  ALL_RESULTS_ELEMENTS,
  OVER_TIME_ELEMENTS,
  TABLE_RESULTS_ELEMENT_ORDER,
  TABLE_RESULTS_FILTER_KEYS,
  buildScopedResultsViewDefs,
  type ResultsElementKey,
} from "@/components/results/global-results-view";
import { PairGrid } from "@/components/results/PairGrid";
import { TagBreakdown } from "@/components/results/TagBreakdown";
import { narrowToTag, shownTagTrend, tagChartLabels, tagOptionsFromHistory } from "@/components/results/tag-results";
import { useResultsView } from "@/components/results/useResultsView";
import { TagFilter, useShortTagSourceNames, useTagLabels } from "@/components/tags/TagFilter";
import { selectionFromTokens, selectionToTokens, tagTokenLabel, tokensOfOptions } from "@/components/tags/tag-filter";

// Ported from dqlake's `components/bindings/BindingIssuesTab.tsx` (the spec —
// keep structure/section order/interactions aligned with it). Deviations are
// the sanctioned ones only: hooks re-pointed to `/api/v1/dq-results/*`, all
// strings via t(), Genie stripped, and NO idle polling — queries use
// RESULTS_QUERY_OPTIONS and refresh comes from the run-completion
// invalidation in `lib/results-invalidation.ts` (dqlake's resultsPolling /
// useBindingRunsActivity 5s/15s refetch loops are deliberately not ported).
// The RunInProgressBanner IS shown, but its signal is active-run-scoped:
// the detail page polls ONLY a run set it just triggered (see the
// `runInProgress` prop) — never an idle poll.

/** The drilldown facets. `table` (P7.2) exists only on the multi-table
 *  surfaces (product/global/rule — see MultiTableResults); this single-table
 *  tab never toggles it (a table facet is meaningless on a one-table scope),
 *  so its `filters.table` stays empty and the param is never sent. */
export type Facet = "dimension" | "severity" | "rule" | "column" | "table" | "catalog" | "schema" | "outcome" | "tag";

/** Help text shown behind the "?" icon on the two count charts. The rule /
 *  check / test terms are bold so the distinction reads at a glance. */
function CountInfo() {
  return (
    <span>
      <Trans
        i18nKey="resultsUi.countInfo"
        components={{ b: <strong />, br: <br /> }}
      />
    </span>
  );
}

export const COUNT_INFO = <CountInfo />;

export type MultiFilters = {
  dimension: string[];
  severity: string[];
  rule: string[];
  column: string[];
  /** Table FQNs (P7.2) — the multi-table surfaces' By-table cross-filter. */
  table: string[];
  /** Catalog names — Global Results hierarchical scope (catalog → schema →
   *  table). Unlike `table`, these narrow the By-table box too. */
  catalog: string[];
  /** Two-part `catalog.schema` identities — see backend `schema_of`. */
  schema: string[];
  /** "passed" / "failed" check outcome (Global Results only). */
  outcome: string[];
  /** Tag filter tokens (the API's `tag` param, see components/tags/tag-filter.ts). A
   *  check matching any of them matches. */
  tag: string[];
  /** Table owners (monitoredTableOwner identity) — Global Results only. */
  owner: string[];
  /** Collection (data product) ids — Global Results only. */
  collection: string[];
  /** DQ score bucket ("all" = any score) — Global Results only. */
  scoreBucket: string;
  runId?: string | null;
};

export const EMPTY_FILTERS: MultiFilters = {
  dimension: [],
  severity: [],
  rule: [],
  column: [],
  table: [],
  catalog: [],
  schema: [],
  outcome: [],
  tag: [],
  owner: [],
  collection: [],
  scoreBucket: "all",
};

/** Toggle a value in a facet's multi-select set: add if absent, remove if
 *  present. Other facets are untouched. */
export function toggleFacet(
  filters: MultiFilters,
  facet: Facet,
  value: string,
): MultiFilters {
  const cur = filters[facet];
  const next = cur.includes(value)
    ? cur.filter((v) => v !== value)
    : [...cur, value];
  return { ...filters, [facet]: next };
}

/** undefined when the array is empty or absent, else the array — so an empty
 *  (or not-yet-present) facet is omitted from the query params and stays
 *  backward-compatible with older/partial filter objects. */
function orUndef(values: string[] | undefined): string[] | undefined {
  return values && values.length ? values : undefined;
}

/** The facet chips → query params mapping shared by every FILTERED query on
 *  this tab (the filtered breakdown + the failing-records list). The BASE
 *  breakdown query deliberately does NOT use it — it passes no facets, so in
 *  "All" mode the excluded rows are still available to render greyed
 *  (dqlake's filtered-vs-base wiring). Exported for the facet→params tests. */
export function facetQueryParams(filters: MultiFilters): {
  dimension?: string[];
  severity?: string[];
  rule?: string[];
  column?: string[];
  table?: string[];
  catalog?: string[];
  schema?: string[];
  outcome?: string[];
} {
  return {
    dimension: orUndef(filters.dimension),
    severity: orUndef(filters.severity),
    rule: orUndef(filters.rule),
    column: orUndef(filters.column),
    // Only ever populated on the multi-table surfaces; the single-table
    // endpoints don't accept it and this tab never sets it.
    table: orUndef(filters.table),
    // Catalog/schema are Global-Results-only (only that endpoint accepts
    // them); every other surface leaves them empty, so they drop out here.
    catalog: orUndef(filters.catalog),
    schema: orUndef(filters.schema),
    outcome: orUndef(filters.outcome),
  };
}

/** The run_id param for the failed-rows queries (list + download). The
 *  backend returns exactly ONE run's records: an explicit run_id pins that
 *  run; omitting it resolves the table's latest run backend-side. "Latest"
 *  (no pinned run) therefore omits the param — as does an explicit pin of
 *  the run that IS the latest, so both spellings share one cache entry. */
export function failedRowsRunParam(
  runId: string | null | undefined,
  latestRunId: string | undefined,
): string | undefined {
  return !runId || runId === latestRunId ? undefined : runId;
}

/** The facet value a By rule row toggles/filters on: the frozen registry
 *  rule_id when the group carries one (stable across renames — the backend
 *  matches it against every run of that rule identity, old names included),
 *  else the label (legacy name-keyed groups). Mirrors the backend's by_rule
 *  identity grouping; other facet boxes always use the label. */
export function ruleFacetValue(g: {
  label?: string | null;
  rule_id?: string | null;
}): string | null {
  return g.rule_id ?? g.label ?? null;
}

/** Display text for a rule facet chip: an active rule filter value may be a
 *  registry rule_id (opaque), so resolve it back to the matching by_rule
 *  row's label. Falls back to the raw value for label-only filters or when
 *  no row matches (e.g. the run scope changed under an active chip). */
export function ruleChipDisplay(
  value: string,
  byRule: Array<{ label?: string | null; rule_id?: string | null }>,
): string {
  const row = byRule.find((g) => ruleFacetValue(g) === value);
  return row?.label ?? value;
}

/** Coerce a pass-rate that may arrive as a number or a numeric string into a
 *  number; anything non-finite (incl. null/undefined) becomes null. */
export function toNum(value: unknown): number | null {
  const n = typeof value === "string" ? Number(value) : value;
  return typeof n === "number" && Number.isFinite(n) ? n : null;
}

/**
 * Results tab for a single monitored table. Reads the MV-backed DQ results
 * endpoints: a table-scoped scores overview with multi-select facet
 * drill-down, a run picker overlaid on the score, over-time charts, and the
 * failing source records for the selected run. The page shell renders
 * immediately; each widget loads independently (no page-wide skeleton).
 */
export function BindingResultsTab({
  bindingId,
  tableName,
  tableFqn,
  neverApproved,
  runInProgress,
}: {
  bindingId: string;
  /** Friendly table name (for the failed-records download filename). */
  tableName?: string;
  /** Fully-qualified `catalog.schema.table` — the dq-results endpoints key on it. */
  tableFqn: string;
  /** True when the binding has never been approved (version 0): its runs are
   *  all drafts, hidden by the published-only default — an informational
   *  notice points at the run-mode dropdown. */
  neverApproved?: boolean;
  /** True while a run triggered FROM this detail page is still executing
   *  (the page polls that run set's status — see the detail route). Shows
   *  dqlake's in-progress banner; results refresh via the completion
   *  invalidation once it settles. */
  runInProgress?: boolean;
}) {
  const { t } = useTranslation();
  return (
    // Genie chat scope (P3.10, restoring dqlake's BindingIssuesTab wrapper):
    // the floating "Ask Genie" launcher + sidebar, conversation keyed to this
    // binding, questions sent with the table FQN preamble.
    <GenieChatProvider
      context={`table binding ${bindingId}`}
      contextKind="table"
      contextSubject={tableFqn}
    >
      {/* B2-9: results-page entrance animation. The tab body remounts on tab
          switch (inactive tabs unmount), so this fades the Results tab in each
          time it is opened, matching the RR/MT/TS overview feel. */}
      <FadeIn className="space-y-6 pt-4 max-w-5xl">
        <QueryErrorResetBoundary>
          {({ reset }) => (
            <ErrorBoundary
              onReset={reset}
              fallbackRender={({ resetErrorBoundary }) => (
                <div className="rounded-md border border-dashed p-6 text-center space-y-2">
                  <p className="text-sm">{t("resultsUi.loadFailed")}</p>
                  <Button variant="outline" size="sm" onClick={resetErrorBoundary}>
                    {t("resultsUi.tryAgain")}
                  </Button>
                </div>
              )}
            >
              {/* B2-23: the Results tab is fully NON-suspense (mirrors the
                  Table Spaces ProductResultsTab) — its data hooks are the
                  non-suspense variants with local isPending spinners/skeletons,
                  so nothing here can surface a fallback at the page-level
                  Suspense boundary and blank the detail page on a tab switch.
                  The page shell renders immediately; each widget loads on its
                  own. */}
              <ResultsBody
                bindingId={bindingId}
                tableName={tableName}
                tableFqn={tableFqn}
                neverApproved={neverApproved}
                runInProgress={runInProgress}
              />
            </ErrorBoundary>
          )}
        </QueryErrorResetBoundary>
      </FadeIn>
    </GenieChatProvider>
  );
}

/** Applicable / All segmented toggle for the whole Drilldown section. Both
 *  modes recompute the breakdown numbers for the active facet filters; they
 *  differ only in how rows excluded by that filter are shown. "Applicable"
 *  (default) hides the excluded base rows; "All" keeps them, rendered
 *  greyed/thin alongside the matching rows. */
export function ApplicableToggle({
  applicableOnly,
  onChange,
  disabled,
}: {
  applicableOnly: boolean;
  onChange: (applicableOnly: boolean) => void;
  /** When set, the toggle is inert (e.g. the product tab has no facet filters,
   *  so the two modes are identical). */
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  return (
    <div
      className={cn(
        "inline-flex rounded-md border p-0.5 text-xs",
        disabled && "opacity-50",
      )}
      role="group"
      aria-label={t("resultsUi.drilldownScopeAria")}
    >
      <button
        type="button"
        disabled={disabled}
        aria-pressed={!applicableOnly}
        onClick={() => onChange(false)}
        className={cn(
          "rounded px-2 py-0.5",
          !applicableOnly ? "bg-muted font-medium" : "text-muted-foreground",
        )}
      >
        {t("resultsUi.scopeAll")}
      </button>
      <button
        type="button"
        disabled={disabled}
        aria-pressed={applicableOnly}
        onClick={() => onChange(true)}
        className={cn(
          "rounded px-2 py-0.5",
          applicableOnly ? "bg-muted font-medium" : "text-muted-foreground",
        )}
      >
        {t("resultsUi.scopeApplicable")}
      </button>
    </div>
  );
}

/** Type-to-filter search box for the By rule / By column boxes (C4). */
function FacetSearch({
  label,
  value,
  onChange,
}: {
  label: string;
  value: string;
  onChange: (v: string) => void;
}) {
  const { t } = useTranslation();
  return (
    <div className="relative">
      <Search className="pointer-events-none absolute left-2 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
      <Input
        aria-label={t("resultsUi.searchFacetAria", { label })}
        placeholder={t("resultsUi.searchFacetPlaceholder", { label })}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        className="h-7 w-40 pl-7 text-xs"
      />
    </div>
  );
}

/** Facet → chip-label i18n key (static keys so the extractor sees them).
 *  `table`/`catalog`/`schema` never chip on this single-table tab (those
 *  facets are multi-table-surface-only) but the Record must cover the union. */
const CHIP_LABEL_KEYS: Record<Facet, string> = {
  dimension: "resultsUi.chipDimension",
  severity: "resultsUi.chipSeverity",
  rule: "resultsUi.chipRule",
  column: "resultsUi.chipColumn",
  table: "resultsUi.chipTable",
  catalog: "resultsUi.chipCatalog",
  schema: "resultsUi.chipSchema",
  outcome: "resultsUi.chipOutcome",
  tag: "resultsUi.chipTag",
};

function ResultsBody({
  bindingId,
  tableName,
  tableFqn,
  neverApproved,
  runInProgress,
}: {
  bindingId: string;
  tableName?: string;
  tableFqn: string;
  neverApproved?: boolean;
  runInProgress?: boolean;
}) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const thresholdEnabled = usePassThresholdEnabled();

  // P0 schema drift: compare saved applied mappings to live UC columns.
  // When mappings are stale, DQX may skip invalid-column checks while the
  // overall score still looks healthy — surface that before trusting Results.
  const parts = tableFqn.split(".");
  const detailQuery = useGetMonitoredTable(bindingId);
  const columnsQuery = useGetTableColumns(parts[0] ?? "", parts[1] ?? "", parts[2] ?? "", {
    query: { enabled: parts.length === 3 },
  });
  const registryRulesQuery = useListRegistryRules({ status: "approved" });
  const schemaDrift = useMemo(() => {
    const applied = detailQuery.data?.data?.applied_rules ?? [];
    const columns = columnsQuery.data?.data ?? [];
    const slotsByRuleId = new Map<string, RuleSlot[]>();
    for (const r of registryRulesQuery.data?.data ?? []) {
      slotsByRuleId.set(r.rule_id, r.definition?.slots ?? []);
    }
    return computeSchemaDriftSummary(applied, columns, slotsByRuleId);
  }, [detailQuery.data, columnsQuery.data, registryRulesQuery.data]);
  const hasSchemaDrift =
    !columnsQuery.isError &&
    (schemaDrift.missingCount > 0 || schemaDrift.typeMismatchCount > 0);

  const [filters, setFilters] = useState<MultiFilters>(EMPTY_FILTERS);
  // Run mode: "Published only" (default) or "Published + Draft". Per-surface
  // state — every dq-results query on THIS tab gets `include_drafts` from it
  // (true only when drafts are included; omitted otherwise so the backend's
  // published-only default applies). A never-approved binding only has draft
  // runs (the published-only default would hide them all), so seed the picker
  // to "Published + Draft" in that case so those runs are visible without the
  // user switching (still user-toggleable afterwards).
  const [includeDrafts, setIncludeDrafts] = useState(Boolean(neverApproved));
  const draftsParam = includeDraftsParam(includeDrafts);
  // Drilldown scope: "applicable" (default) cross-filters the breakdowns by the
  // active chips; "all" shows each breakdown's full set ignoring those chips.
  const [applicableOnly, setApplicableOnly] = useState(true);
  // By rule/col: substring search.
  const [ruleSearch, setRuleSearch] = useState("");
  const [colSearch, setColSearch] = useState("");
  // Shared collapse state — each boolean drives BOTH members of a pair so the
  // chevron on either one toggles them together.
  const [showComments, setShowComments] = useState(false);
  const [scoreBreakdownOpen, setScoreBreakdownOpen] = useState(true);
  const [countChartsOpen, setCountChartsOpen] = useState(false);
  const [ruleColOpen, setRuleColOpen] = useState(true);
  const [failedRecordsOpen, setFailedRecordsOpen] = useState(true);

  // No run-activity hook and no poll cadence here (dqlake's
  // useBindingRunsActivity + resultsPolling): every query below is
  // staleTime-Infinity and is refreshed by the run-completion invalidation
  // (Runs History's RUNNING-run poll / the product run-set poll), which
  // covers the whole `/api/v1/dq-results/` prefix.

  // Runs list (per-run pass rate / failed / total). NON-suspense (B2-23) — the
  // score section shows a local skeleton while it first loads and the run-mode
  // / run-pick changes keep the previous list visible (keepPreviousData) rather
  // than flashing, so this never re-suspends the page. Keyed on the binding id
  // (the endpoint accepts a binding id or a table FQN), matching dqlake's
  // binding_id param.
  const runsQuery = useGetDqResultsRuns<RunsOut>(
    bindingId,
    { include_drafts: draftsParam },
    {
      query: {
        ...selector<RunsOut>().query,
        placeholderData: keepPreviousData,
        ...RESULTS_QUERY_OPTIONS,
      },
    },
  );
  const runsData = runsQuery.data;
  // Show the score skeleton on the first load AND while a re-keyed refetch is in
  // flight (B2-138): a run-mode switch re-keys this query, and keepPreviousData
  // keeps `isPending` false (old rows shown as placeholder) while `isFetching`
  // is true — so we key the skeleton off `isFetching` to surface loading during
  // the switch instead of showing stale data until it swaps.
  const runsLoading = runsQuery.isFetching;
  const runs = (runsData?.rows ?? []).filter(
    (r): r is typeof r & { run_id: string } => typeof r.run_id === "string",
  );
  const latestRunId = runs[0]?.run_id;
  const effectiveRunId = filters.runId ?? latestRunId;
  // Comment count badge for the run comments trigger (items 8+29).
  const { data: runCommentsResp } = useListComments(
    "run",
    effectiveRunId ?? "",
    { query: { enabled: Boolean(effectiveRunId) } },
  );
  const runCommentCount = runCommentsResp?.data?.length ?? 0;
  // Failed-records run scope: the picked run, or omitted for "Latest" (the
  // backend resolves the latest run — records are per-run, never stacked).
  const failedRowsRunId = failedRowsRunParam(filters.runId, latestRunId);

  // Filter-INDEPENDENT, ALL-RUNS trends. NON-suspense so the chart frames can
  // render immediately and each shows its own spinner while loading (F1).
  const trendQuery = useGetTableResults(
    tableFqn,
    { axes: "trend", include_drafts: draftsParam },
    {
      query: { placeholderData: keepPreviousData, ...RESULTS_QUERY_OPTIONS },
    },
  );
  const trend = trendQuery.data?.data;
  // isFetching (not isPending) so the chart frames re-show their spinner while a
  // run-mode switch re-fetches (B2-138) — keepPreviousData otherwise keeps the
  // stale chart up with isPending false.
  const trendsLoading = trendQuery.isFetching;

  // The BASE (applicable) breakdown: run-scoped only, NO facet filter. Drives
  // the row set in "All" mode — rows absent from the filtered result show
  // greyed. In "Applicable" mode it's unused beyond being the same set.
  const baseTableQuery = useGetTableResults(
    tableFqn,
    { run_id: effectiveRunId, axes: "breakdown", include_drafts: draftsParam },
    {
      query: { placeholderData: keepPreviousData, ...RESULTS_QUERY_OPTIONS },
    },
  );
  const baseTable = baseTableQuery.data?.data;

  // Tag options come from the trend query, which covers the table's whole run
  // history, not from the breakdown of the selected run: otherwise picking an
  // older run would drop saved picks whose value only later runs have.
  const tagOptionsByKey = trend?.tag_options;

  // Saved views (Edit View): the elements to show and the tag filter bubble.
  // The tag filter lives in the view; the other facets are set by clicking
  // breakdown rows and stay local.
  const viewDefs = useMemo(
    () =>
      buildScopedResultsViewDefs(TABLE_RESULTS_FILTER_KEYS, TABLE_RESULTS_ELEMENT_ORDER, {
        tag: tagOptionsByKey ? tokensOfOptions(tagOptionsFromHistory(tagOptionsByKey)) : null,
      }),
    [tagOptionsByKey],
  );
  const { views, visibleElements, editViewSlot } = useResultsView(SavedViewPage.table_results, viewDefs);
  const shows = (element: ResultsElementKey) => (visibleElements ?? ALL_RESULTS_ELEMENTS).has(element);
  const tagTokens = stringArrayValue(views.values.tag);
  const tagSelection = selectionFromTokens(tagTokens);
  const tagLabels = useTagLabels();
  const setTagTokens = (tokens: string[]) => views.setValue("tag", tokens);
  const tagParam = tagTokens.length ? { tag: tagTokens } : {};
  const hasTags = Object.keys(tagOptionsByKey ?? {}).length > 0;
  const shortTagSources = useShortTagSourceNames();

  // The FILTERED breakdown: run-scoped AND cross-filtered by the active facet
  // chips. This is the live result in both modes — the numbers always reflect
  // the active filter.
  const filteredTableQuery = useGetTableResults(
    tableFqn,
    {
      ...facetQueryParams(filters),
      ...tagParam,
      run_id: effectiveRunId,
      axes: "breakdown",
      include_drafts: draftsParam,
    },
    {
      query: { placeholderData: keepPreviousData, ...RESULTS_QUERY_OPTIONS },
    },
  );
  const filteredTable = filteredTableQuery.data?.data;
  // Background refetch (filter change) vs first load: only the former gets the
  // per-box spinner — the first load has no data to keep showing.
  const breakdownRefetching =
    filteredTableQuery.isFetching && filteredTableQuery.data != null;
  const filtered = {
    by_dimension: filteredTable?.by_dimension ?? [],
    by_severity: filteredTable?.by_severity ?? [],
    by_rule: filteredTable?.by_rule ?? [],
    by_column: filteredTable?.by_column ?? [],
  };
  const base = {
    by_dimension: baseTable?.by_dimension ?? [],
    by_severity: baseTable?.by_severity ?? [],
    by_rule: baseTable?.by_rule ?? [],
    by_column: baseTable?.by_column ?? [],
  };
  // Rule name → breach criticality, for the failing-records cell hover's ⚠.
  // Keyed by the by_rule row LABEL (the display rule name), which is what the
  // failures carry as rule_name. Only breached rows contribute; suppressed when
  // the threshold feature is off. Built from the base (unfiltered) rows so the
  // hover reflects each rule's own breach regardless of the active drilldown
  // filter.
  const breachedRuleCriticality: Record<string, string> = {};
  // Same keying, carrying the frozen threshold so the ⚠ tooltip can name the
  // percentage the rule was judged against.
  const breachedRuleThreshold: Record<string, number> = {};
  if (thresholdEnabled) {
    for (const r of base.by_rule) {
      if (r.breached && r.label && (r.breach_criticality === "error" || r.breach_criticality === "warn")) {
        breachedRuleCriticality[r.label] = r.breach_criticality;
        if (r.pass_threshold != null) breachedRuleThreshold[r.label] = r.pass_threshold;
      }
    }
  }

  const hasActiveFilter =
    filters.dimension.length > 0 ||
    filters.severity.length > 0 ||
    filters.rule.length > 0 ||
    filters.column.length > 0 ||
    tagTokens.length > 0;

  // Dimension / severity registries (colors + ranks). NON-suspense (B2-23) —
  // they load independently; until they arrive the color maps are empty and the
  // charts/breakdowns render without custom colors, then re-render once ready.
  const dimensions =
    useListResultDimensions<DimensionOut[]>(selector<DimensionOut[]>()).data ?? [];
  const severities =
    useListResultSeverities<SeverityOut[]>(selector<SeverityOut[]>()).data ?? [];

  const dimColors = Object.fromEntries(dimensions.map((d) => [d.name, d.color]));
  const sevColors = Object.fromEntries(severities.map((s) => [s.name, s.color]));
  const sevRanks = Object.fromEntries(severities.map((s) => [s.name, s.rank]));

  // Failing records: NON-suspense so filter changes refetch only this section.
  const failedRowsParams = {
    ...facetQueryParams(filters),
    ...tagParam,
    run_id: failedRowsRunId,
    include_drafts: draftsParam,
  };
  const failedRowsQuery = useGetDqResultsFailedRows(
    tableFqn,
    {
      ...failedRowsParams,
      limit: 200,
    },
    {
      query: { placeholderData: keepPreviousData, ...RESULTS_QUERY_OPTIONS },
    },
  );
  const failedRows = failedRowsQuery.data?.data;

  // The score reflects a SINGLE run (the picked one, else the latest).
  const selectedIdx = filters.runId
    ? runs.findIndex((r) => r.run_id === filters.runId)
    : 0;
  const selectedRun = selectedIdx >= 0 ? runs[selectedIdx] : runs[0];
  const passRate = selectedRun?.pass_rate ?? null;
  const failedTests = selectedRun?.failed_tests ?? 0;
  const totalTests = selectedRun?.total_tests ?? 0;
  const tableFailedTests = selectedRun?.table_failed_tests ?? null;
  const tableTotalTests = selectedRun?.table_total_tests ?? null;
  // Checks / rules for the score subtitle, in the SAME scope as the tests:
  // the selected run, unfiltered — i.e. the BASE breakdown (run-scoped, no
  // facets) for effectiveRunId, which is the selected run. Its by_rule rows
  // are grouped by rule identity, so rules = distinct rules and checks = the
  // summed check_count (see countChecksAndRules). While the run's breakdown is
  // still loading (or only placeholder data from the previous run is shown)
  // the counts are `undefined`, so the score box holds the line back and
  // renders it once, complete; a failed breakdown query gives `null`, which
  // falls back to the plain "X / Y tests passed".
  const scopeCounts =
    baseTableQuery.isPlaceholderData || baseTableQuery.isPending
      ? undefined
      : baseTableQuery.isError
        ? null
        : countChecksAndRules(baseTable?.by_rule);
  // Score direction vs the next-older run (runs are newest-first). null when
  // equal or there's no previous run.
  const prevPassRate =
    selectedIdx >= 0 ? (runs[selectedIdx + 1]?.pass_rate ?? null) : null;
  const scoreTrend: "up" | "down" | null =
    passRate != null && prevPassRate != null && passRate !== prevPassRate
      ? passRate > prevPassRate
        ? "up"
        : "down"
      : null;

  const toRows = (groups: EntityResultsOut["by_dimension"]) =>
    (groups ?? []).map((g) => ({
      label: g.label ?? null,
      // rule_id is a by_rule-only enrichment (null elsewhere), so value
      // degenerates to the label on every other facet box.
      value: ruleFacetValue(g),
      pass_rate: g.pass_rate ?? null,
      failed_tests: g.failed_tests ?? null,
      rule_count: g.rule_count ?? null,
      check_count: g.check_count ?? null,
      total_tests: g.total_tests ?? null,
      table_failed_tests: g.table_failed_tests ?? null,
      table_total_tests: g.table_total_tests ?? null,
      // Carry the per-row breach flag + criticality through so DimensionBreakdown
      // can render the BreachIcon on each breached facet row (by dimension /
      // severity / rule / column). Omitting these — as this mapper previously
      // did — left r.breached undefined, so the icon never rendered on the
      // single-table results page even though the API stamps them on every
      // GroupRowOut. Mirrors MultiTableResults' toRows.
      breached: g.breached ?? false,
      breach_criticality: g.breach_criticality ?? null,
    }));

  // Build the rows + muted-label set for one facet box.
  //  - Applicable mode: just the filtered rows (excluded rows are hidden).
  //  - All mode: the base row set; rows present in the filtered result render
  //    normally (with filtered numbers), base rows absent from it render greyed
  //    (with their base numbers). Nothing is hidden.
  const buildFacet = (
    filteredGroups: EntityResultsOut["by_dimension"],
    baseGroups: EntityResultsOut["by_dimension"],
  ): { rows: ReturnType<typeof toRows>; mutedLabels: string[] } => {
    const filteredRows = toRows(filteredGroups);
    if (applicableOnly || !hasActiveFilter) {
      return { rows: filteredRows, mutedLabels: [] };
    }
    // Keyed on the facet VALUE (rule identity on the By rule box, label
    // elsewhere) so a filtered/base pair whose newest-run labels diverge
    // still pairs up by identity.
    const filteredByValue = new Map(filteredRows.map((r) => [r.value ?? r.label, r]));
    const rows = toRows(baseGroups).map((b) => filteredByValue.get(b.value ?? b.label) ?? b);
    const mutedLabels = rows
      .filter((r) => r.label != null && !filteredByValue.has(r.value ?? r.label))
      .map((r) => r.label as string);
    return { rows, mutedLabels };
  };

  // Registry order for the By dimension / By severity default sort: dimensions
  // in their list order; severities by rank descending (highest-severity
  // first). Rows not in the registry sort last. This sets the DEFAULT (unsorted)
  // order of those two tables to match the admin/registry order rather than
  // failed-count — header clicks still re-sort on top of it.
  const dimNames = dimensions.map((d) => d.name);
  const sevNames = [...severities]
    .sort((a, b) => b.rank - a.rank)
    .map((s) => s.name);
  const orderByRegistry = <T extends { label: string | null }>(
    rows: T[],
    order: string[],
  ): T[] => {
    const idx = (label: string | null) => {
      const i = label == null ? -1 : order.indexOf(label);
      return i === -1 ? order.length : i;
    };
    return [...rows].sort((a, b) => idx(a.label) - idx(b.label));
  };

  const dimFacet = buildFacet(filtered.by_dimension, base.by_dimension);
  const sevFacet = buildFacet(filtered.by_severity, base.by_severity);
  const ruleFacet = buildFacet(filtered.by_rule, base.by_rule);
  const colFacet = buildFacet(filtered.by_column, base.by_column);

  const filterBySearch = <T extends { label: string | null }>(
    rows: T[],
    search: string,
  ) => {
    const q = search.trim().toLowerCase();
    return q
      ? rows.filter((r) => (r.label ?? "").toLowerCase().includes(q))
      : rows;
  };

  // Multi-series pass-rate trends. pass_rate can arrive as a numeric string
  // (the overall trend serialises it as a string), so coerce before plotting.
  const toTrendSeries = (points: TrendPointOut[] | undefined) =>
    (points ?? []).map((p) => ({
      run_date: String(p.run_date ?? ""),
      series: p.series ?? undefined,
      pass_rate: toNum(p.pass_rate),
      is_draft: p.is_draft ?? false,
    }));
  const toTrend = (rows: EntityResultsOut["trend"]) =>
    (rows ?? []).map((tp) => ({
      run_date: String(tp.run_date ?? ""),
      pass_rate: toNum(tp.pass_rate),
      is_draft: tp.is_draft ?? false,
    }));

  // B5/B6 count series. Series keys are the ENGLISH canonical names — the
  // chart's ordering/legend logic pins on ["Rules","Checks","Tests","Rows"]
  // (see ScoreTrendChart's count-mode ordering); do not translate them here.
  const rulesChecksTestsSeries = toCountSeries(trend?.trend_counts, [
    { key: "rule_count", label: "Rules" },
    { key: "check_count", label: "Checks" },
    { key: "test_count", label: "Tests" },
  ]);
  const failuresSeries = toCountSeries(trend?.trend_failures, [
    { key: "failed_rule_count", label: "Rules" },
    { key: "failed_check_count", label: "Checks" },
    { key: "failed_test_count", label: "Tests" },
    { key: "failed_records", label: "Rows" },
  ]);

  // #65: mark the run where each binding version FIRST becomes active. The
  // overall trend is sorted ascending by run; a point carries the version
  // active as-of its run (backend-stamped). Emitting a marker at the first
  // appearance of every distinct version — not only on increases from a prior
  // non-null version — means v1 (a table's first approval) gets a marker too,
  // not just v2+. Version 0 is the pre-freeze baseline ("before any approval"),
  // so it never earns a marker. Kept subtle and only on this single-table trend.
  const versionMarkers: Array<{ run_date: string; label: string }> = [];
  {
    const seen = new Set<number>();
    for (const point of trend?.trend ?? []) {
      const version = point.version ?? null;
      if (version == null || version < 1 || !point.run_date) continue;
      if (seen.has(version)) continue;
      seen.add(version);
      versionMarkers.push({
        run_date: String(point.run_date),
        label: t("resultsUi.versionMarker", { version }),
      });
    }
  }

  // Breach markers on the single-table overall trend: a ⚠ icon at each run whose
  // pass rate breached its (frozen per-run) threshold. score = pass_rate * 100
  // so the icon anchors to the plotted point. Suppressed when the feature is off.
  const breachMarkers = thresholdEnabled
    ? (trend?.trend ?? []).flatMap((p) => {
        if (!p.breached) return [];
        const crit = p.breach_criticality;
        if (crit !== "error" && crit !== "warn") return [];
        const rate = toNum(p.pass_rate);
        return [
          {
            run_date: String(p.run_date ?? ""),
            criticality: crit as "error" | "warn",
            score: rate == null ? null : rate * 100,
          },
        ];
      })
    : [];

  // Rule chips may carry a registry rule_id as their value — show the
  // matching by_rule row's (newest-run) label instead of the opaque id.
  const ruleChipRows = [...base.by_rule, ...filtered.by_rule];
  const chips = [
    ...(["dimension", "severity", "rule", "column"] as const).flatMap((facet) =>
      filters[facet].map((value) => ({
        key: `${facet}:${value}`,
        label: t(CHIP_LABEL_KEYS[facet], {
          value: facet === "rule" ? ruleChipDisplay(value, ruleChipRows) : value,
        }),
      })),
    ),
    ...tagTokens.map((token) => ({
      key: `tag:${token}`,
      // The label already says it is a tag ("Table tag · layer: gold").
      label: tagTokenLabel(token, tagLabels),
    })),
  ];

  const onRemoveChip = (key: string) => {
    const [facet, value] = key.split(/:(.+)/) as [Facet | "tag", string];
    if (facet === "tag") setTagTokens(tagTokens.filter((token) => token !== value));
    else setFilters((f) => toggleFacet(f, facet, value));
  };

  const onRowToggle = (facet: Facet, label: string) =>
    setFilters((f) => toggleFacet(f, facet, label));

  const failingRows = toFailingRecords(failedRows?.rows);

  const fetchAllFailedRows = async () =>
    collectFailedRowPages(async ({ offset, limit, run_id }) => {
      const res = await getDqResultsFailedRows(tableFqn, {
        ...failedRowsParams,
        run_id: run_id ?? failedRowsParams.run_id,
        offset,
        limit,
      });
      return res.data;
    });

  /** A small per-widget spinner overlay for the over-time charts (F1). */
  const ChartFrame = ({
    loading,
    children,
  }: {
    loading: boolean;
    children: React.ReactNode;
  }) =>
    loading ? (
      <div className="flex h-[224px] items-center justify-center rounded-md border">
        <Loader2 className="h-6 w-6 animate-spin text-muted-foreground" />
      </div>
    ) : (
      <>{children}</>
    );

  return (
    <div className="space-y-6">
      <RunInProgressBanner show={Boolean(runInProgress)}>
        {t("resultsUi.runInProgressBanner")}
      </RunInProgressBanner>

      {hasSchemaDrift && (
        <div
          role="status"
          className="rounded border border-yellow-500/40 bg-yellow-500/5 px-3 py-2 text-xs text-yellow-800 dark:text-yellow-300 flex flex-wrap items-center gap-x-3 gap-y-1"
        >
          <AlertTriangle className="h-3.5 w-3.5 shrink-0 text-yellow-600 dark:text-yellow-400" aria-hidden />
          <span>
            {schemaDrift.missingCount > 0 && schemaDrift.typeMismatchCount > 0
              ? t("resultsUi.schemaDriftBannerBoth", {
                  missing: schemaDrift.missingCount,
                  mismatch: schemaDrift.typeMismatchCount,
                  rules: schemaDrift.affectedRuleIds.length,
                })
              : schemaDrift.missingCount > 0
                ? t("resultsUi.schemaDriftBannerMissing", {
                    count: schemaDrift.missingCount,
                    rules: schemaDrift.affectedRuleIds.length,
                  })
                : t("resultsUi.schemaDriftBannerMismatch", {
                    count: schemaDrift.typeMismatchCount,
                    rules: schemaDrift.affectedRuleIds.length,
                  })}
          </span>
          <button
            type="button"
            onClick={() => {
              navigate({
                to: "/monitored-tables/$bindingId",
                params: { bindingId },
                search: (prev) => ({ ...prev, tab: "apply-rules" }),
              });
            }}
            className="underline font-medium hover:no-underline"
          >
            {t("resultsUi.schemaDriftBannerRemap")}
          </button>
        </div>
      )}

      {/* A2: the run picker (plus the run-mode dropdown) overlaps the score
          box's top-right corner; it drops below the score on very small
          screens. */}
      <div className="relative">
        <div className="z-10 flex items-center gap-2 sm:absolute sm:right-2 sm:top-2 max-sm:mb-2 max-sm:justify-end">
          <RunModeSelect includeDrafts={includeDrafts} onChange={setIncludeDrafts} />
          <RunPicker
            runs={runs}
            value={filters.runId ?? null}
            onChange={(id) => setFilters((f) => ({ ...f, runId: id }))}
            breachEnabled={thresholdEnabled}
          />
        </div>
        <div>
          {runsLoading ? (
            <Skeleton className="h-32 w-full" />
          ) : (
            <ScoreBox
              passRate={passRate}
              failedTests={failedTests}
              totalTests={totalTests}
              tableFailedTests={tableFailedTests}
              tableTotalTests={tableTotalTests}
              scopeCounts={scopeCounts}
              trend={scoreTrend}
              info={COUNT_INFO}
              breachCriticality={thresholdEnabled ? selectedRun?.breach_criticality : null}
            />
          )}
        </div>
      </div>

      {/* Saved views: the tag bubble (when shown) and the Edit View menu. */}
      <FilterToolbar
        filters={views.filterLayout.visibleKeys.map((key) =>
          key === "tag" ? (
            <TagFilter
              key={key}
              options={tagOptionsFromHistory(tagOptionsByKey)}
              selected={tagSelection}
              onChange={(next) => setTagTokens(selectionToTokens(next))}
            />
          ) : null,
        )}
        editColumns={editViewSlot}
      />

      {/* B2-8: the selected run's review status in its own full-width card
          between the score and the over-time trend, INTERACTABLE (the same
          editable RunReviewStatusPanel used in Runs History — dropdown +
          revert-to-default + audit history), not the old read-only badge.
          The panel gates edits for users without permission. Per-run comments
          (entityType="run") sit directly below it — the same thread shown in
          Runs History's expanded rows — so the owner can set the review
          status and discuss the run without leaving the page. */}
      {effectiveRunId && (
        <div className="rounded-lg border bg-card p-4">
          <RunReviewStatusPanel
            runId={effectiveRunId}
            trailingAction={
              <button
                type="button"
                onClick={() => setShowComments(true)}
                className="flex items-center gap-1.5 text-xs text-muted-foreground hover:text-foreground transition-colors ml-auto"
              >
                <MessageSquare className="h-3.5 w-3.5" />
                {t("commentThread.showComments")} {t("commentThread.commentsSuffix")}
                {runCommentCount > 0 && (
                  <span className="rounded-full bg-muted px-1.5 py-px text-[10px] font-medium">
                    {runCommentCount}
                  </span>
                )}
              </button>
            }
          />
          <CommentsDialog
            entityType="run"
            entityId={effectiveRunId}
            open={showComments}
            onOpenChange={setShowComments}
          />
        </div>
      )}

      {OVER_TIME_ELEMENTS.some(shows) && (
      <CollapsibleSection title={t("resultsUi.overTimeSection")} defaultOpen>
        <div className="space-y-6">
          {shows("scoreTrend") && (
          <ChartFrame loading={trendsLoading}>
            <ScoreTrendChart
              data={toTrend(trend?.trend)}
              title={t("resultsUi.overallDqScoreTitle")}
              versionMarkers={versionMarkers}
              breachMarkers={breachMarkers}
            />
          </ChartFrame>
          )}
          <PairGrid
            items={[
              shows("scoreByDimension") && (
            <ChartFrame key="scoreByDimension" loading={trendsLoading}>
              <ScoreTrendChart
                data={toTrendSeries(trend?.trend_by_dimension)}
                colorMap={dimColors}
                title={t("resultsUi.scoreByDimensionTitle")}
                collapsed={!scoreBreakdownOpen}
                onToggleCollapse={() => setScoreBreakdownOpen((o) => !o)}
              />
            </ChartFrame>
              ),
              shows("scoreBySeverity") && (
            <ChartFrame key="scoreBySeverity" loading={trendsLoading}>
              <ScoreTrendChart
                data={toTrendSeries(trend?.trend_by_severity)}
                colorMap={sevColors}
                title={t("resultsUi.scoreBySeverityTitle")}
                collapsed={!scoreBreakdownOpen}
                onToggleCollapse={() => setScoreBreakdownOpen((o) => !o)}
              />
            </ChartFrame>
              ),
            ]}
          />
          {/* Score by tag: one series per picked tag value, or per value of
              the default tag (a domain tag) when none is picked. */}
          {shows("scoreByTag") && hasTags && (() => {
            const tagTrend = shownTagTrend(trend?.trend_by_tag, tagSelection, tagOptionsByKey);
            const tagChart = tagChartLabels(
              [...new Set(tagTrend.map((p) => p.series ?? ""))],
              tagLabels,
              shortTagSources,
            );
            return (
              <ChartFrame loading={trendsLoading}>
                <ScoreTrendChart
                  data={toTrendSeries(tagTrend)}
                  title={
                    tagChart.heading
                      ? t("resultsUi.scoreByTagTitleFor", { tag: tagChart.heading })
                      : t("resultsUi.scoreByTagTitle")
                  }
                  onSeriesClick={(token) => setTagTokens(narrowToTag(tagSelection, token))}
                  seriesLabel={tagChart.seriesLabel}
                  legend
                  emptyText={t("resultsUi.scoreByTagPickTags")}
                />
              </ChartFrame>
            );
          })()}
          <PairGrid
            items={[
              shows("appliedCounts") && (
            <ChartFrame key="appliedCounts" loading={trendsLoading}>
              <ScoreTrendChart
                mode="count"
                countData={rulesChecksTestsSeries}
                title={t("resultsUi.appliedCountsTitle")}
                collapsed={!countChartsOpen}
                onToggleCollapse={() => setCountChartsOpen((o) => !o)}
              />
            </ChartFrame>
              ),
              shows("failedCounts") && (
            <ChartFrame key="failedCounts" loading={trendsLoading}>
              <ScoreTrendChart
                mode="count"
                countData={failuresSeries}
                title={t("resultsUi.failedCountsTitle")}
                collapsed={!countChartsOpen}
                onToggleCollapse={() => setCountChartsOpen((o) => !o)}
              />
            </ChartFrame>
              ),
            ]}
          />
        </div>
      </CollapsibleSection>
      )}

      <CollapsibleSection
        title={t("resultsUi.drilldownSection")}
        defaultOpen
        headerRight={
          <ApplicableToggle
            applicableOnly={applicableOnly}
            onChange={setApplicableOnly}
          />
        }
      >
        <div className="space-y-6">
          <FilterChips filters={chips} onRemove={onRemoveChip} />

          <div className="grid gap-6 md:grid-cols-2">
            {shows("byDimension") && (
            <div className={cn(!shows("bySeverity") && "md:col-span-2")}>
            <DimensionBreakdown
              title={t("resultsUi.byDimensionTitle")}
              valueHeader={t("resultsUi.dimensionHeader")}
              rows={orderByRegistry(dimFacet.rows, dimNames)}
              mutedLabels={dimFacet.mutedLabels}
              loading={breakdownRefetching}
              colorMap={dimColors}
              selected={filters.dimension}
              onSelect={(label) => onRowToggle("dimension", label)}
              breachEnabled={thresholdEnabled}
            />
            </div>
            )}
            {shows("bySeverity") && (
            <div className={cn(!shows("byDimension") && "md:col-span-2")}>
            <DimensionBreakdown
              title={t("resultsUi.bySeverityTitle")}
              valueHeader={t("resultsUi.severityHeader")}
              rows={orderByRegistry(sevFacet.rows, sevNames)}
              mutedLabels={sevFacet.mutedLabels}
              loading={breakdownRefetching}
              colorMap={sevColors}
              selected={filters.severity}
              onSelect={(label) => onRowToggle("severity", label)}
              breachEnabled={thresholdEnabled}
            />
            </div>
            )}
            {shows("byTag") && hasTags && (
              <div className="md:col-span-2">
                <TagBreakdown
                  rows={filteredTable?.by_tag}
                  baseRows={applicableOnly || !hasActiveFilter ? undefined : baseTable?.by_tag}
                  selection={tagSelection}
                  onSelect={(token) => setTagTokens(narrowToTag(tagSelection, token))}
                  loading={breakdownRefetching}
                  breachEnabled={thresholdEnabled}
                />
              </div>
            )}
            {shows("byRule") && (
            <div className={cn(!shows("byColumn") && "md:col-span-2")}>
            <DimensionBreakdown
              title={t("resultsUi.byRuleTitle")}
              valueHeader={t("resultsUi.ruleHeader")}
              countMode="checks"
              rows={filterBySearch(ruleFacet.rows, ruleSearch)}
              mutedLabels={ruleFacet.mutedLabels}
              loading={breakdownRefetching}
              selected={filters.rule}
              // The row's facet value is its rule identity (rule_id when
              // present), so the filter spans renames.
              onSelect={(value) => onRowToggle("rule", value)}
              collapsed={!ruleColOpen}
              onToggleCollapse={() => setRuleColOpen((o) => !o)}
              pageSize={8}
              breachEnabled={thresholdEnabled}
              headerRight={
                <FacetSearch
                  label={t("resultsUi.facetRule")}
                  value={ruleSearch}
                  onChange={setRuleSearch}
                />
              }
            />
            </div>
            )}
            {shows("byColumn") && (
            <div className={cn(!shows("byRule") && "md:col-span-2")}>
            <DimensionBreakdown
              title={t("resultsUi.byColumnTitle")}
              valueHeader={t("resultsUi.columnHeader")}
              rows={filterBySearch(colFacet.rows, colSearch)}
              defaultSort={{ key: "pass_rate", dir: "asc" }}
              mutedLabels={colFacet.mutedLabels}
              loading={breakdownRefetching}
              selected={filters.column}
              onSelect={(label) => onRowToggle("column", label)}
              collapsed={!ruleColOpen}
              onToggleCollapse={() => setRuleColOpen((o) => !o)}
              breachEnabled={thresholdEnabled}
              headerRight={
                <FacetSearch
                  label={t("resultsUi.facetColumn")}
                  value={colSearch}
                  onChange={setColSearch}
                />
              }
            />
            </div>
            )}
          </div>

          <div className="space-y-2">
            <div className="flex items-center justify-between gap-2">
              <button
                type="button"
                onClick={() => setFailedRecordsOpen((o) => !o)}
                aria-expanded={failedRecordsOpen}
                className="group flex items-center gap-1.5 text-left"
              >
                <span className="text-xs uppercase tracking-wide text-muted-foreground">
                  {t("resultsUi.failedRecordsTitle")}
                </span>
                <ChevronDown
                  className={`h-4 w-4 shrink-0 text-muted-foreground transition-transform ${
                    failedRecordsOpen ? "" : "-rotate-90"
                  }`}
                />
              </button>
              {!failedRows?.suppressed && (
                <DownloadFailedRecordsMenu
                  fetchRows={fetchAllFailedRows}
                  tableName={tableName}
                />
              )}
            </div>
            <CollapseRegion open={failedRecordsOpen}>
              {failedRows?.suppressed ? (
                // Our failed-rows envelope carries an extra `suppressed`
                // flag (fine-grained access controls on the source table —
                // Task 7 semantics); surface the standing suppression
                // message instead of an empty table.
                <p className="text-sm text-muted-foreground">
                  {t("results.suppressedFineGrainedControls")}
                </p>
              ) : (
                <FailingRecordsTable
                  rows={failingRows}
                  total={failedRows?.total ?? undefined}
                  loading={failedRowsQuery.isFetching || failedRowsQuery.isPending}
                  severityColors={sevColors}
                  severityRanks={sevRanks}
                  dimensionColors={dimColors}
                  breachedRuleCriticality={breachedRuleCriticality}
                  breachedRuleThreshold={breachedRuleThreshold}
                />
              )}
            </CollapseRegion>
          </div>
        </div>
      </CollapsibleSection>
    </div>
  );
}
