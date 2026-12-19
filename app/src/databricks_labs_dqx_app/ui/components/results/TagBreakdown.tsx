// The By tag box on the Results surfaces: the by_tag rows as a tree, a
// heading per source (Rules, Columns, Tables, ...), each tag key under it with
// the key's totals, and the key's values under the key. The arrow in the name
// column expands or collapses a level; clicking a key or value row narrows the
// tag filter to it (see narrowToTag).

import { useState } from "react";
import { useTranslation } from "react-i18next";
import type { GroupRowOut } from "@/lib/api";
import type { TagSelection, TagSource } from "@/components/tags/tag-filter";
import { DimensionBreakdown, type BreakdownRow } from "./DimensionBreakdown";
import { buildTagTree, defaultTagTreeExpansion, tagSeriesSelected, toggleExpanded } from "./tag-results";

const SOURCE_HEADING_KEY: Record<TagSource, string> = {
  rule: "tagFilter.sourceRule",
  column: "tagFilter.sourceColumn",
  table: "tagFilter.sourceTable",
  schema: "tagFilter.sourceSchema",
  catalog: "tagFilter.sourceCatalog",
};

export interface TagBreakdownProps {
  /** by_tag rows under the active filters. */
  rows: GroupRowOut[] | undefined;
  /** by_tag rows without filters, for the "All" scope (excluded rows greyed); omit for "Applicable". */
  baseRows?: GroupRowOut[];
  selection: TagSelection;
  /** Called with the clicked row's filter token. */
  onSelect: (token: string) => void;
  loading?: boolean;
  breachEnabled?: boolean;
}

export function TagBreakdown({ rows, baseRows, selection, onSelect, loading, breachEnabled }: TagBreakdownProps) {
  const { t } = useTranslation();
  const [expanded, setExpanded] = useState<Set<string>>(defaultTagTreeExpansion);
  const nodes = buildTagTree(rows, expanded, baseRows);

  const breakdownRows: BreakdownRow[] = nodes.map((node) => {
    const label =
      node.kind === "source"
        ? t(SOURCE_HEADING_KEY[node.source])
        : node.kind === "key"
          ? node.key!
          : node.value === null
            ? t("tagFilter.untagged")
            : node.value!;
    const toggle = node.expandable
      ? {
          expanded: node.expanded,
          onToggle: () => setExpanded((cur) => toggleExpanded(cur, node.id)),
          label: t(node.expanded ? "resultsUi.tagTreeCollapse" : "resultsUi.tagTreeExpand", { name: label }),
        }
      : undefined;
    const group = node.group;
    return {
      label,
      value: node.token,
      pass_rate: group?.pass_rate ?? null,
      failed_tests: group?.failed_tests ?? null,
      rule_count: group?.rule_count,
      check_count: group?.check_count,
      total_tests: group?.total_tests,
      table_failed_tests: group?.table_failed_tests,
      table_total_tests: group?.table_total_tests,
      breached: group?.breached ?? undefined,
      breach_criticality: group?.breach_criticality,
      pass_threshold: group?.pass_threshold,
      depth: node.depth,
      heading: node.kind === "source",
      toggle,
      muted: node.muted,
    };
  });

  const selected = nodes
    .map((node) => node.token)
    .filter((token): token is string => token !== null && tagSeriesSelected(selection, token));

  return (
    <DimensionBreakdown
      title={t("resultsUi.byTagTitle")}
      valueHeader={t("resultsUi.tagHeader")}
      rows={breakdownRows}
      loading={loading}
      selected={selected}
      onSelect={onSelect}
      breachEnabled={breachEnabled}
      tree
    />
  );
}
