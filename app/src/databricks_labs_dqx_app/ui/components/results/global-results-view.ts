import type { ColumnLayoutDef } from "@/components/data-table/column-layout";
import { DQ_SCORE_BUCKETS, DQ_SCORE_FILTER_ALL } from "@/components/data-table/filter-bar";
import type { FilterLayoutDef } from "@/components/data-table/filter-layout";
import {
  optionsSanitizer,
  stringArrayValue,
  stringValue,
  type ViewDefs,
  type ViewValue,
  type ViewValues,
} from "@/components/data-table/saved-views";
import type { GetGlobalResultsParams } from "@/lib/api";
import type { MultiFilters } from "@/components/monitored-tables/BindingResultsTab";

/** The Global Results filter bubbles, in their shipped order (spec §6.2). */
export type GlobalResultsFilterKey =
  | "catalog"
  | "schema"
  | "owner"
  | "collection"
  | "dqScore"
  | "table"
  | "rule"
  | "outcome"
  | "dimension"
  | "severity"
  | "tag";

export const GLOBAL_RESULTS_FILTER_ORDER: readonly GlobalResultsFilterKey[] = [
  "catalog",
  "schema",
  "owner",
  "collection",
  "table",
  "rule",
  "dqScore",
  "outcome",
  "dimension",
  "severity",
  "tag",
];

export const GLOBAL_RESULTS_FILTERS: Record<GlobalResultsFilterKey, FilterLayoutDef> = {
  catalog: { labelKey: "resultsUi.filterLabelCatalog", defaultVisible: true },
  schema: { labelKey: "resultsUi.filterLabelSchema", defaultVisible: true },
  owner: { labelKey: "resultsUi.filterLabelOwner", defaultVisible: false },
  collection: { labelKey: "resultsUi.filterLabelCollection", defaultVisible: false },
  dqScore: { labelKey: "resultsUi.filterLabelDqScore", defaultVisible: false },
  table: { labelKey: "resultsUi.filterLabelTable", defaultVisible: true },
  rule: { labelKey: "resultsUi.filterLabelRule", defaultVisible: true },
  outcome: { labelKey: "resultsUi.filterLabelAlerts", defaultVisible: true },
  dimension: { labelKey: "resultsUi.filterLabelDimension", defaultVisible: false },
  severity: { labelKey: "resultsUi.filterLabelSeverity", defaultVisible: false },
  tag: { labelKey: "resultsUi.filterLabelTag", defaultVisible: true },
};

/**
 * The Results page elements Edit View can show or hide, in page order. They
 * ride on the saved view's column layout (Results has no table columns); the
 * order is fixed, so the menu lists them without drag handles.
 */
export type ResultsElementKey =
  | "scoreTrend"
  | "scoreByDimension"
  | "scoreBySeverity"
  | "scoreByTag"
  | "appliedCounts"
  | "failedCounts"
  | "byDimension"
  | "bySeverity"
  | "byTag"
  | "byRule"
  | "byTable"
  | "byColumn";

export const RESULTS_ELEMENT_ORDER: readonly ResultsElementKey[] = [
  "scoreTrend",
  "scoreByDimension",
  "scoreBySeverity",
  "scoreByTag",
  "appliedCounts",
  "failedCounts",
  "byDimension",
  "bySeverity",
  "byTag",
  "byRule",
  "byTable",
  "byColumn",
];

/** The elements of the Over time section (it hides when none of them shows). */
export const OVER_TIME_ELEMENTS: readonly ResultsElementKey[] = [
  "scoreTrend",
  "scoreByDimension",
  "scoreBySeverity",
  "scoreByTag",
  "appliedCounts",
  "failedCounts",
];

/** Menu label (the element's title) per element. */
export const RESULTS_ELEMENT_LABEL_KEYS: Record<ResultsElementKey, string> = {
  scoreTrend: "resultsUi.averageDqScoreTitle",
  scoreByDimension: "resultsUi.scoreByDimensionTitle",
  scoreBySeverity: "resultsUi.scoreBySeverityTitle",
  scoreByTag: "resultsUi.scoreByTagTitle",
  appliedCounts: "resultsUi.appliedCountsTitle",
  failedCounts: "resultsUi.failedCountsTitle",
  byDimension: "resultsUi.byDimensionTitle",
  bySeverity: "resultsUi.bySeverityTitle",
  byTag: "resultsUi.byTagTitle",
  byRule: "resultsUi.byRuleTitle",
  byTable: "resultsUi.byTableTitle",
  byColumn: "resultsUi.byColumnTitle",
};

/** Every element shows by default; Edit View hides them. */
export const RESULTS_ELEMENTS: Record<ResultsElementKey, ColumnLayoutDef> = Object.fromEntries(
  RESULTS_ELEMENT_ORDER.map((key) => [key, { toggleable: true, defaultVisible: true, defaultWidth: 0, resizable: false }]),
) as Record<ResultsElementKey, ColumnLayoutDef>;

/** Shown on surfaces without an Edit View (product and rule results): every element. */
export const ALL_RESULTS_ELEMENTS: ReadonlySet<ResultsElementKey> = new Set(RESULTS_ELEMENT_ORDER);

export const GLOBAL_RESULTS_EMPTY_VALUES: Record<GlobalResultsFilterKey, ViewValue> = {
  catalog: [],
  schema: [],
  owner: [],
  collection: [],
  dqScore: DQ_SCORE_FILTER_ALL,
  table: [],
  rule: [],
  outcome: [],
  dimension: [],
  severity: [],
  tag: [],
};

/** Set by breakdown-row clicks too, so hiding their bubble keeps the value (shown as a chip). */
export const GLOBAL_RESULTS_KEEP_VALUE_ON_HIDE: readonly GlobalResultsFilterKey[] = [
  "table",
  "rule",
  "dimension",
  "severity",
  "tag",
];

export const GLOBAL_RESULTS_OUTCOME_VALUES: readonly string[] = ["failed", "passed"];

/** Option values of each Global Results filter; null while that list is still loading. */
export type GlobalResultsFilterOptionValues = Record<
  Exclude<GlobalResultsFilterKey, "dqScore" | "outcome">,
  readonly string[] | null
>;

/**
 * Saved-view definitions of Global Results: the page elements (as the column
 * layout) and the filters. Memoise on *options* and *reconcileValues* (which
 * keeps cross-filter picks consistent).
 */
export function buildGlobalResultsViewDefs(
  options: GlobalResultsFilterOptionValues,
  reconcileValues?: (values: ViewValues) => ViewValues,
): ViewDefs<ResultsElementKey, GlobalResultsFilterKey> {
  return {
    columns: { defaultOrder: RESULTS_ELEMENT_ORDER, columns: RESULTS_ELEMENTS },
    filters: { defaultOrder: GLOBAL_RESULTS_FILTER_ORDER, filters: GLOBAL_RESULTS_FILTERS },
    emptyValues: GLOBAL_RESULTS_EMPTY_VALUES,
    keepValueOnHide: GLOBAL_RESULTS_KEEP_VALUE_ON_HIDE,
    sanitizeValue: optionsSanitizer<GlobalResultsFilterKey>(
      {
        ...options,
        dqScore: DQ_SCORE_BUCKETS.map((b) => b.value),
        outcome: GLOBAL_RESULTS_OUTCOME_VALUES,
      },
      GLOBAL_RESULTS_EMPTY_VALUES,
    ),
    reconcileValues,
  };
}

/** The API's DQ score bucket param values. */
export type GlobalResultsScoreBucket = NonNullable<GetGlobalResultsParams["score_bucket"]>;

const SCORE_BUCKETS: readonly GlobalResultsScoreBucket[] = ["75-100", "50-75", "25-50", "0-25", "none"];

/** The facet filters a saved Global Results view describes. *column* is not part of a view. */
export function filtersFromViewValues(values: ViewValues, column: string[] = []): MultiFilters {
  return {
    catalog: stringArrayValue(values.catalog),
    schema: stringArrayValue(values.schema),
    owner: stringArrayValue(values.owner),
    collection: stringArrayValue(values.collection),
    scoreBucket: stringValue(values.dqScore, DQ_SCORE_FILTER_ALL),
    table: stringArrayValue(values.table),
    rule: stringArrayValue(values.rule),
    outcome: stringArrayValue(values.outcome),
    dimension: stringArrayValue(values.dimension),
    severity: stringArrayValue(values.severity),
    tag: stringArrayValue(values.tag),
    column,
  };
}

function sameStrings(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((v, i) => v === b[i]);
}

/** The view values that change when the filters go from *prev* to *next* (column excluded). */
export function viewValueChanges(
  prev: MultiFilters,
  next: MultiFilters,
): Array<[GlobalResultsFilterKey, ViewValue]> {
  const changes: Array<[GlobalResultsFilterKey, ViewValue]> = [];
  for (const key of GLOBAL_RESULTS_FILTER_ORDER) {
    if (key === "dqScore") {
      if (prev.scoreBucket !== next.scoreBucket) changes.push([key, next.scoreBucket]);
    } else if (!sameStrings(prev[key], next[key])) {
      changes.push([key, [...next[key]]]);
    }
  }
  return changes;
}

/**
 * The table-universe params of the Global Results endpoint (Collection, Owner, DQ score).
 * Empty filters are omitted, as is the "any score" bucket.
 */
export function topFilterParams(filters: MultiFilters): {
  collection?: string[];
  owner?: string[];
  score_bucket?: GlobalResultsScoreBucket;
} {
  const bucket = SCORE_BUCKETS.find((b) => b === filters.scoreBucket);
  return {
    ...(filters.collection.length ? { collection: filters.collection } : {}),
    ...(filters.owner.length ? { owner: filters.owner } : {}),
    ...(bucket ? { score_bucket: bucket } : {}),
  };
}

/**
 * Table FQNs that belong to any of the *selected* collections, or null when no
 * collection is selected (no narrowing). Unknown collection ids contribute nothing.
 */
export function collectionTableFqns(
  membersByCollection: ReadonlyMap<string, readonly string[]>,
  selected: readonly string[],
): Set<string> | null {
  if (selected.length === 0) return null;
  const out = new Set<string>();
  for (const id of selected) for (const fqn of membersByCollection.get(id) ?? []) out.add(fqn);
  return out;
}

// ── Per-object Results tabs (a rule's, a table's, a collection's) ──────────
// They reuse the Global Results elements and bubbles: each tab has its own
// saved views, with the elements and filter bubbles that apply to its scope.

/** The filter bubbles a per-object Results tab offers, in order. */
export type ScopedResultsFilterKey = Extract<GlobalResultsFilterKey, "table" | "rule" | "dimension" | "severity" | "tag">;

export const RULE_RESULTS_FILTER_KEYS: readonly ScopedResultsFilterKey[] = ["table", "dimension", "severity", "tag"];
export const COLLECTION_RESULTS_FILTER_KEYS: readonly ScopedResultsFilterKey[] = [
  "table",
  "rule",
  "dimension",
  "severity",
  "tag",
];
/** A table's tab: the tag bubble only; its other facets are set by clicking breakdown rows. */
export const TABLE_RESULTS_FILTER_KEYS: readonly ScopedResultsFilterKey[] = ["tag"];

/** The elements of a table's Results tab: one table, so no By table box. */
export const TABLE_RESULTS_ELEMENT_ORDER: readonly ResultsElementKey[] = RESULTS_ELEMENT_ORDER.filter(
  (key) => key !== "byTable",
);
/** The elements of a rule's Results tab: one rule, so no By rule box. */
export const RULE_RESULTS_ELEMENT_ORDER: readonly ResultsElementKey[] = RESULTS_ELEMENT_ORDER.filter(
  (key) => key !== "byRule",
);

const SCOPED_RESULTS_FILTERS: Record<ScopedResultsFilterKey, FilterLayoutDef> = {
  table: GLOBAL_RESULTS_FILTERS.table,
  rule: GLOBAL_RESULTS_FILTERS.rule,
  dimension: GLOBAL_RESULTS_FILTERS.dimension,
  severity: GLOBAL_RESULTS_FILTERS.severity,
  tag: GLOBAL_RESULTS_FILTERS.tag,
};

const SCOPED_RESULTS_EMPTY_VALUES: Record<ScopedResultsFilterKey, ViewValue> = {
  table: [],
  rule: [],
  dimension: [],
  severity: [],
  tag: [],
};

/**
 * Saved-view definitions of a per-object Results tab: *elements* (as the
 * column layout) and the *filterKeys* bubbles, shown or hidden by default as
 * on Global Results. Memoise on *options*.
 */
export function buildScopedResultsViewDefs(
  filterKeys: readonly ScopedResultsFilterKey[],
  elements: readonly ResultsElementKey[],
  options: Partial<Record<ScopedResultsFilterKey, readonly string[] | null>>,
): ViewDefs<ResultsElementKey, ScopedResultsFilterKey> {
  return {
    columns: { defaultOrder: elements, columns: RESULTS_ELEMENTS },
    filters: { defaultOrder: filterKeys, filters: SCOPED_RESULTS_FILTERS },
    emptyValues: SCOPED_RESULTS_EMPTY_VALUES,
    keepValueOnHide: filterKeys,
    sanitizeValue: optionsSanitizer<ScopedResultsFilterKey>(options, SCOPED_RESULTS_EMPTY_VALUES),
  };
}
