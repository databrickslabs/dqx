// Saved views on a rule's or a collection's Results tab (see useResultsView).

import { useMemo } from "react";
import type { SavedViewPage } from "@/lib/api";
import { RESULTS_QUERY_OPTIONS } from "@/lib/results-invalidation";
import { EMPTY_FILTERS } from "@/components/monitored-tables/BindingResultsTab";
import { buildScopedResultsViewDefs, type ResultsElementKey, type ScopedResultsFilterKey } from "./global-results-view";
import {
  baseFilterOptionValues,
  breakdownParams,
  type MultiTableResultsSectionProps,
  type UseEntityResults,
} from "./MultiTableResults";
import { useResultsView } from "./useResultsView";

/**
 * Saved views on a rule's or a collection's Results tab, as the props that
 * turn on MultiTableResultsSection's filter row: the *filterKeys* bubbles,
 * their values from the view, the elements to show and the Edit View menu.
 * *includeDrafts* and *asOfBatch* must match what the section is given, so
 * the base breakdown that supplies the bubbles' options is the same query.
 */
export function useScopedResultsView(
  page: SavedViewPage,
  filterKeys: readonly ScopedResultsFilterKey[],
  elements: readonly ResultsElementKey[],
  useEntityResults: UseEntityResults,
  includeDrafts = false,
  asOfBatch?: string | null,
): Pick<
  MultiTableResultsSectionProps,
  | "showTopLevelFilters"
  | "topFilterLayout"
  | "topFilterValues"
  | "onTopFilterChange"
  | "editViewSlot"
  | "visibleElements"
> {
  const base = useEntityResults(breakdownParams(EMPTY_FILTERS, includeDrafts, asOfBatch), RESULTS_QUERY_OPTIONS).data
    ?.data;
  const defs = useMemo(() => {
    const options = baseFilterOptionValues(base);
    return buildScopedResultsViewDefs(filterKeys, elements, {
      table: options.table,
      rule: options.rule,
      dimension: options.dimension,
      severity: options.severity,
      tag: options.tag,
    });
  }, [base, filterKeys, elements]);
  const { views, visibleElements, editViewSlot } = useResultsView(page, defs);
  return {
    showTopLevelFilters: true,
    topFilterLayout: views.filterLayout.visibleKeys,
    topFilterValues: views.values,
    onTopFilterChange: (key, value) => {
      const scoped = filterKeys.find((k) => k === key);
      if (scoped) views.setValue(scoped, value);
    },
    editViewSlot,
    visibleElements,
  };
}
