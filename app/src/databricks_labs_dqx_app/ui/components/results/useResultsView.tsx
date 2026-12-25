// Saved views on a Results surface: the elements to show (riding on the view's
// column layout, every one pinned, so the menu lists them without drag
// handles) and the filter bubbles, plus the Edit View menu to place on the
// filter row. Shared by Global Results and the rule, table and collection
// Results tabs.

import { useMemo } from "react";
import { useTranslation } from "react-i18next";
import { EditColumnsDropdown } from "@/components/data-table/EditColumnsDropdown";
import { filterLayoutMenuConfig } from "@/components/data-table/filter-layout";
import type { ViewDefs } from "@/components/data-table/saved-views";
import { useSavedViews, type UseSavedViewsResult } from "@/components/data-table/useSavedViews";
import type { SavedViewPage } from "@/lib/api";
import {
  GLOBAL_RESULTS_FILTERS,
  RESULTS_ELEMENT_LABEL_KEYS,
  type GlobalResultsFilterKey,
  type ResultsElementKey,
} from "./global-results-view";

export interface ResultsView<F extends GlobalResultsFilterKey> {
  views: UseSavedViewsResult<ResultsElementKey, F>;
  /** The elements to render; undefined until the view loads (render every element). */
  visibleElements: ReadonlySet<ResultsElementKey> | undefined;
  /** The Edit View menu, or null until the view loads. */
  editViewSlot: React.ReactNode;
}

export function useResultsView<F extends GlobalResultsFilterKey>(
  page: SavedViewPage,
  defs: ViewDefs<ResultsElementKey, F>,
): ResultsView<F> {
  const { t } = useTranslation();
  const views = useSavedViews(page, defs);
  const elements = views.columnLayout;
  const visibleElements = useMemo(() => (elements ? new Set(elements.visibleKeys) : undefined), [elements]);
  const editViewSlot = elements ? (
    <EditColumnsDropdown
      columnsLabel={t("resultsUi.editViewElements")}
      order={elements.colOrder}
      labelOf={(key) => t(RESULTS_ELEMENT_LABEL_KEYS[key])}
      toggleableOf={() => true}
      pinnedOf={() => true}
      isChecked={(key) => elements.visibleKeys.includes(key)}
      onToggle={elements.toggleColumn}
      onDragEnd={elements.handleDragEnd}
      sensors={elements.sensors}
      filters={filterLayoutMenuConfig(views.filterLayout, (key) => t(GLOBAL_RESULTS_FILTERS[key].labelKey))}
      savedViews={views.menuConfig}
    />
  ) : null;
  return { views, visibleElements, editViewSlot };
}
