import { Fragment, useMemo, useRef, useState, type ReactNode } from "react";
import { useTranslation } from "react-i18next";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Checkbox } from "@/components/ui/checkbox";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { ChevronDown, ChevronRight, ChevronUp, ListTree, Loader2 } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { StatusBadge } from "@/components/RegistryRuleBadges";
import {
  RESERVED_DIMENSION_KEY,
  RESERVED_SEVERITY_KEY,
  SeverityBadge,
  TagBadge,
  colorFor,
  type LabelColorDefinition,
} from "@/components/RegistryRuleBadges";
import { cn } from "@/lib/utils";
import type { ColumnLayoutDef } from "@/components/data-table/column-layout";
import { EditColumnsDropdown, type SortableToggleListConfig } from "@/components/data-table/EditColumnsDropdown";
import { FilterToolbar } from "@/components/data-table/FilterToolbar";
import type { SavedViewsColumnLayout, SavedViewsMenuConfig } from "@/components/data-table/useSavedViews";
import { GroupHeaderRow, countByGroup, toggleGroupKey } from "@/components/data-table/GroupHeaderRow";
import {
  CollapsibleCellContent,
  MAX_ANIMATED_GROUP_ROWS,
  RowCollapse,
  combinePhases,
  rowCollapseRowClass,
} from "@/components/data-table/row-collapse";
import { RelativeTimeCell } from "@/components/data-table/RelativeTimeCell";
import { ScoreBarCell } from "@/components/data-table/ScoreBarCell";
import {
  STICKY_ACTIONS_HEAD_CLASS,
  STICKY_ACTIONS_CELL_CLASS,
  ACTIONS_COL_WIDTH,
  ACTIONS_COLUMN_KEY,
  ACTIONS_COLUMN_LAYOUT,
  splitActionsColumn,
  type ActionsColumnKey,
  ACTIONS_ROW_MIN_HEIGHT_CLASS,
} from "@/components/data-table/sticky-actions";
import type { SortColumnConfig, SortDirection, SortValue } from "@/components/data-table/sort";
import type { MonitoredTableSummaryOut } from "@/lib/api";
import { TableAppliedRulesPanel } from "./ImplementedRulesExplorer";
import { useTagLabels } from "@/components/tags/TagFilter";
import { splitTagId, TAG_SOURCES, tagTokenLabel, type ItemTags } from "@/components/tags/tag-filter";

const NO_TAGS: ReadonlyMap<string, ItemTags> = new Map();

/** Effective owner for display/filter/sort — the owner's resolved display
 *  name wins, then the raw owner identity, then the creator. */
export function monitoredTableOwner(r: MonitoredTableSummaryOut): string {
  return r.table.owner_display_name || r.table.owner || r.table.created_by || "";
}

/** Column keys that carry a comparable value and can drive client sort. */
export type MonitoredTablesSortKey =
  | "catalog"
  | "schema"
  | "table"
  | "description"
  | "checksCount"
  | "rulesCount"
  | "dqScore"
  | "version"
  | "lastRun"
  | "owner"
  | "dimension"
  | "severity"
  | "status";

/** Every column key: the sortable ones, the "All rules" row expander and the tags. */
export type MonitoredTablesColumnKey = MonitoredTablesSortKey | "appliedRules" | "tags";
type ColumnKey = MonitoredTablesColumnKey;

interface ColumnDef {
  labelKey: string;
  toggleable: boolean;
  defaultVisible: boolean;
  defaultWidth: number;
  sortable: boolean;
  /** First-click sort direction (B2-92). Defaults to "asc" when omitted. */
  defaultSortDir?: SortDirection;
  /** When true, rows with a missing ("never") value sort to the TOP
   *  regardless of direction; omitted/false → they sort to the bottom
   *  (B2-92). */
  nullsFirst?: boolean;
  resizable?: boolean;
  headClassName?: string;
  renderHeader(label: string): ReactNode;
  renderCell(r: MonitoredTableSummaryOut, ctx: MonitoredTablesRenderContext): ReactNode;
}

interface MonitoredTablesRenderContext {
  labelDefinitions: LabelColorDefinition[];
  /** The tags the tag filter matches each table on, by binding id. */
  tagsByBinding: ReadonlyMap<string, ItemTags>;
  isExpanded: (bindingId: string) => boolean;
  onToggleExpanded: (bindingId: string) => void;
}

/** Chevron that expands a row to list the table's applied rules (fetched on expand). */
function AppliedRulesToggle({ r, ctx }: { r: MonitoredTableSummaryOut; ctx: MonitoredTablesRenderContext }) {
  const { t } = useTranslation();
  if ((r.applied_rule_count ?? 0) === 0) return null;
  const bindingId = r.table.binding_id;
  const expanded = ctx.isExpanded(bindingId);
  return (
    <button
      type="button"
      className="inline-flex h-6 w-6 items-center justify-center rounded-md hover:bg-muted"
      onClick={(e) => {
        e.stopPropagation();
        ctx.onToggleExpanded(bindingId);
      }}
      aria-label={t(expanded ? "monitoredTables.collapseRulesAria" : "monitoredTables.expandRulesAria", {
        name: r.table.table_fqn,
      })}
      aria-expanded={expanded}
    >
      <ChevronRight
        className={cn(
          "h-4 w-4 transition-transform duration-200 ease-out motion-reduce:transition-none",
          expanded && "rotate-90",
        )}
      />
    </button>
  );
}

/**
 * Renders text with a tooltip that only appears when the text is actually
 * clipped. Shared pattern with RulesTable's TruncatedCell — ported from
 * dqlake.
 */
function TruncatedCell({
  text,
  className,
  tooltipText,
}: {
  text: string;
  className?: string;
  tooltipText?: string;
}) {
  const ref = useRef<HTMLSpanElement>(null);
  const [overflow, setOverflow] = useState(false);

  const checkOverflow = () => {
    const el = ref.current;
    if (!el) return;
    setOverflow(el.scrollWidth > el.clientWidth);
  };

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span ref={ref} className={cn("block truncate", className)} onPointerEnter={checkOverflow}>
          {text}
        </span>
      </TooltipTrigger>
      {overflow && (
        // `text-wrap` overrides the base TooltipContent's `text-balance`
        // default — balanced wrapping reflows a single clipped value (e.g. a
        // long table FQN) across lines unevenly, which reads as "awkward"
        // wrapping. Plain wrap keeps lines filled left-to-right instead.
        <TooltipContent side="top" className="max-w-md text-wrap break-words text-left">
          {tooltipText ?? text}
        </TooltipContent>
      )}
    </Tooltip>
  );
}

/** The binding's approved snapshot version badge ("vN"), or an em dash at
 *  v0 (never approved) — Data Products Task 1/2's `version` column. */
function VersionCell({ version }: { version: number }) {
  const { t } = useTranslation();
  if (version <= 0) return <span className="text-muted-foreground">—</span>;
  return (
    <Badge variant="secondary" className="font-mono text-[10px]">
      {t("monitoredTables.versionBadge", { version })}
    </Badge>
  );
}

function DimensionBadges({
  labels,
  labelDefinitions,
}: {
  labels: string[];
  labelDefinitions: LabelColorDefinition[];
}) {
  if (!labels.length) return <span className="text-muted-foreground">—</span>;
  return (
    <span className="flex flex-wrap items-center gap-1">
      {labels.map((label) => (
        <TagBadge
          key={label}
          label={label}
          color={colorFor(labelDefinitions, RESERVED_DIMENSION_KEY, label)}
        />
      ))}
    </span>
  );
}

function SeverityBadges({
  labels,
  labelDefinitions,
}: {
  labels: string[];
  labelDefinitions: LabelColorDefinition[];
}) {
  if (!labels.length) return <span className="text-muted-foreground">—</span>;
  return (
    <span className="flex flex-wrap items-center gap-1">
      {labels.map((label) => (
        <SeverityBadge
          key={label}
          severity={label}
          color={colorFor(labelDefinitions, RESERVED_SEVERITY_KEY, label)}
        />
      ))}
    </span>
  );
}

/**
 * A table's tags as compact badges ("layer: gold"), rule tags first, then
 * table, schema and catalog tags. Hovering shows each tag with its source
 * ("Table tag · layer: gold").
 */
function TagsCell({ tags }: { tags: ItemTags | undefined }) {
  const labels = useTagLabels();
  const tokens = [...(tags ?? new Map<string, ReadonlySet<string>>())]
    .flatMap(([id, values]) => [...values].map((value) => ({ id, value, parsed: splitTagId(id) })))
    .filter((tag): tag is typeof tag & { parsed: NonNullable<typeof tag.parsed> } => tag.parsed !== null)
    .sort(
      (a, b) =>
        TAG_SOURCES.indexOf(a.parsed.source) - TAG_SOURCES.indexOf(b.parsed.source) ||
        a.parsed.key.localeCompare(b.parsed.key) ||
        a.value.localeCompare(b.value),
    );
  if (tokens.length === 0) return <span className="text-muted-foreground">—</span>;
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span className="flex items-center gap-1 overflow-hidden whitespace-nowrap">
          {tokens.map(({ id, value, parsed }) => (
            <Badge key={`${id}=${value}`} variant="outline" className="shrink-0 text-[10px] font-normal">
              {value === "" ? parsed.key : `${parsed.key}: ${value}`}
            </Badge>
          ))}
        </span>
      </TooltipTrigger>
      <TooltipContent side="top" className="max-w-md text-left">
        {tokens.map(({ id, value }) => (
          <div key={`${id}=${value}`}>{tagTokenLabel(`${id}=${value}`, labels)}</div>
        ))}
      </TooltipContent>
    </Tooltip>
  );
}

/** Splits a `catalog.schema.table` FQN into its three parts, tolerating
 *  malformed values (missing parts render as empty strings). */
function splitFqn(fqn: string): { catalog: string; schema: string; table: string } {
  const parts = fqn.split(".");
  return { catalog: parts[0] ?? "", schema: parts[1] ?? "", table: parts[2] ?? fqn };
}

const COLUMNS: Record<ColumnKey, ColumnDef> = {
  appliedRules: {
    // Optional row expander listing the table's applied rules. Hidden by
    // default: the rules are fetched per row on expand, never on page load.
    labelKey: "monitoredTables.colAppliedRules",
    toggleable: true,
    defaultVisible: false,
    defaultWidth: 48,
    sortable: false,
    resizable: false,
    renderHeader: (label) => (
      <Tooltip>
        <TooltipTrigger asChild>
          <span className="inline-flex">
            <ListTree className="h-4 w-4" aria-label={label} />
          </span>
        </TooltipTrigger>
        <TooltipContent>{label}</TooltipContent>
      </Tooltip>
    ),
    renderCell: (r, ctx) => <AppliedRulesToggle r={r} ctx={ctx} />,
  },
  catalog: {
    labelKey: "monitoredTables.colCatalog",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 140,
    sortable: true,
    renderHeader: (label) => label,
    renderCell: (r) => <TruncatedCell text={splitFqn(r.table.table_fqn).catalog} />,
  },
  schema: {
    labelKey: "monitoredTables.colSchema",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 140,
    sortable: true,
    renderHeader: (label) => label,
    renderCell: (r) => <TruncatedCell text={splitFqn(r.table.table_fqn).schema} />,
  },
  table: {
    labelKey: "monitoredTables.colTableName",
    toggleable: false,
    defaultVisible: true,
    defaultWidth: 200,
    sortable: true,
    renderHeader: (label) => label,
    renderCell: (r) => <TruncatedCell text={splitFqn(r.table.table_fqn).table} className="font-medium text-sm" />,
  },
  description: {
    // DQX doesn't capture a description for a monitored table today (the
    // API surfaces no free-text field on MonitoredTableOut) — the column
    // is kept, hidden by default, for parity with dqlake's layout and to
    // make room for the field once the backend adds it.
    labelKey: "monitoredTables.colDescription",
    toggleable: true,
    defaultVisible: false,
    defaultWidth: 240,
    sortable: false,
    renderHeader: (label) => label,
    renderCell: () => <span className="text-muted-foreground">—</span>,
  },
  checksCount: {
    // Count of materialized checks (`dq_resolved_rules` rows sourced from the
    // Rules Registry) for the table — distinct from `rulesCount` (applied
    // registry rules), matching dqlake's `BindingOutBrief.check_count`.
    labelKey: "monitoredTables.colChecksCount",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 90,
    sortable: true,
    // Most checks first (B2-92): the best-covered tables lead.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r) => <span className="tabular-nums">{r.check_count ?? 0}</span>,
  },
  rulesCount: {
    labelKey: "monitoredTables.colRulesCount",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 90,
    sortable: true,
    // Most applied rules first (B2-92): the best-covered tables lead.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r) => <span className="tabular-nums">{r.applied_rule_count ?? 0}</span>,
  },
  dqScore: {
    // Cached DQ score of the latest published run, LEFT-JOINed from the
    // dq_score_cache OLTP table by the list endpoint (P3.4) — no warehouse
    // hit on page load. Cell presentation copied from dqlake's
    // BindingsTable dqScore column (bar + whole-number percent).
    labelKey: "monitoredTables.colDqScore",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 140,
    sortable: true,
    // Highest score first (B2-92): the best-performing tables lead;
    // never-scored tables (no published run) sort last.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r) => <ScoreBarCell score={r.score} />,
  },
  version: {
    // The binding's approved snapshot version (Data Products Task 1/2):
    // 0 = never approved, rendered as an em dash rather than "v0".
    labelKey: "monitoredTables.colVersion",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 90,
    sortable: true,
    // Latest version first (B2-92); never-approved (v0) sorts last.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r) => <VersionCell version={r.table.version ?? 0} />,
  },
  lastRun: {
    labelKey: "monitoredTables.colLastRun",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 130,
    sortable: true,
    // Most recent run first (B2-92); never-run tables sort last.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r) => <RelativeTimeCell iso={r.table.last_run_at} />,
  },
  owner: {
    labelKey: "monitoredTables.colOwner",
    toggleable: true,
    defaultVisible: true,
    defaultWidth: 180,
    sortable: true,
    // A→Z through named owners (B2-92); unassigned tables sort last.
    renderHeader: (label) => label,
    renderCell: (r) => (
      <TruncatedCell text={monitoredTableOwner(r) || "—"} className="text-muted-foreground" />
    ),
  },
  dimension: {
    labelKey: "monitoredTables.colDimension",
    toggleable: true,
    defaultVisible: false,
    defaultWidth: 160,
    sortable: true,
    renderHeader: (label) => label,
    renderCell: (r, ctx) => (
      <DimensionBadges labels={r.dimensions ?? []} labelDefinitions={ctx.labelDefinitions} />
    ),
  },
  severity: {
    labelKey: "monitoredTables.colSeverity",
    toggleable: true,
    defaultVisible: false,
    defaultWidth: 140,
    sortable: true,
    // Most severe tag first (B2-92); untagged tables sort last.
    defaultSortDir: "desc",
    renderHeader: (label) => label,
    renderCell: (r, ctx) => (
      <SeverityBadges labels={r.severities ?? []} labelDefinitions={ctx.labelDefinitions} />
    ),
  },
  tags: {
    // The tags the tag filter matches on: the table's Unity Catalog catalog,
    // schema and table tags and its applied rules' tags. Hidden by default.
    labelKey: "monitoredTables.colTags",
    toggleable: true,
    defaultVisible: false,
    defaultWidth: 240,
    sortable: false,
    renderHeader: (label) => label,
    renderCell: (r, ctx) => <TagsCell tags={ctx.tagsByBinding.get(r.table.binding_id)} />,
  },
  status: {
    labelKey: "monitoredTables.colStatus",
    toggleable: true,
    defaultVisible: true,
    // Matches RulesTable's Status column width — 110px clipped longer
    // labels like "Pending approval" (item 6).
    defaultWidth: 140,
    sortable: true,
    renderHeader: (label) => label,
    renderCell: (r) => (
      <span className="flex flex-wrap items-center gap-1">
        <StatusBadge status={r.table.status} />
      </span>
    ),
  },
};

// Checks/Rules column order matches dqlake's `BindingsTable` DEFAULT_ORDER
// (owner, rulesCount, checksCount, ...) — Rules before Checks.
const DEFAULT_ORDER: ColumnKey[] = [
  "appliedRules",
  "catalog",
  "schema",
  "table",
  "description",
  "rulesCount",
  "checksCount",
  "dqScore",
  "version",
  "lastRun",
  "owner",
  "tags",
  "dimension",
  "severity",
  "status",
];

/** Lifecycle-status sort rank (B2-92): a first-click ASC sort leads with the
 *  live/approved tables, then work in progress (pending approval, draft),
 *  with rejected and retired (deprecated) sinking to the bottom. */
const STATUS_RANK: Record<string, number> = {
  approved: 0,
  pending_approval: 1,
  draft: 2,
  rejected: 3,
  deprecated: 4,
};

/** Severity sort rank (B2-92): most-severe tags lead on a first-click ASC sort. */
const SEVERITY_RANK: Record<string, number> = {
  critical: 0,
  high: 1,
  medium: 2,
  low: 3,
};

/** Returns the sortable value for a given column + row, shared between this
 *  component's click-to-sort handling and any caller that pre-sorts rows.
 *  `null` marks a missing/"never" value that {@link compareSortValues} pins
 *  per the column's `nullsFirst` flag. */
export function getMonitoredTablesSortValue(
  key: MonitoredTablesSortKey,
  r: MonitoredTableSummaryOut,
): SortValue {
  const fqn = splitFqn(r.table.table_fqn);
  switch (key) {
    case "catalog":
      return fqn.catalog.toLowerCase() || null;
    case "schema":
      return fqn.schema.toLowerCase() || null;
    case "table":
      return fqn.table.toLowerCase() || null;
    case "description":
      return null;
    case "checksCount":
      return r.check_count ?? 0;
    case "rulesCount":
      return r.applied_rule_count ?? 0;
    case "dqScore":
      return r.score ?? null;
    case "version":
      return r.table.version && r.table.version > 0 ? r.table.version : null;
    case "lastRun":
      return r.table.last_run_at || null;
    case "owner":
      return monitoredTableOwner(r).toLowerCase() || null;
    case "dimension": {
      const dims = r.dimensions ?? [];
      return dims.length ? dims.join(", ").toLowerCase() : null;
    }
    case "severity": {
      const sevs = r.severities ?? [];
      if (!sevs.length) return null;
      return Math.min(...sevs.map((s) => SEVERITY_RANK[s.toLowerCase()] ?? Object.keys(SEVERITY_RANK).length));
    }
    case "status":
      return STATUS_RANK[r.table.status] ?? Object.keys(STATUS_RANK).length;
  }
}

/** Resolves a column's first-click direction + null placement (B2-92) from
 *  its declarative `COLUMNS` config, for the overview route's sort handling. */
export function getMonitoredTablesSortConfig(key: MonitoredTablesSortKey): SortColumnConfig {
  const def = COLUMNS[key];
  return { dir: def.defaultSortDir ?? "asc", nullsFirst: def.nullsFirst ?? false };
}

/** Saved-view column layout keys: the data columns plus the Actions column. */
export type MonitoredTablesLayoutKey = ColumnKey | ActionsColumnKey;

/** Column defaults of the Tables overview, for its saved-view definitions. */
export const MONITORED_TABLES_COLUMN_LAYOUT: {
  defaultOrder: readonly MonitoredTablesLayoutKey[];
  columns: Record<MonitoredTablesLayoutKey, ColumnLayoutDef>;
} = {
  defaultOrder: [...DEFAULT_ORDER, ACTIONS_COLUMN_KEY],
  columns: { ...COLUMNS, [ACTIONS_COLUMN_KEY]: ACTIONS_COLUMN_LAYOUT },
};

/** Selection state for bulk operations — mirrors `RulesTableSelection` from
 *  `RulesTable.tsx`. The id field is `binding_id`. */
export interface MonitoredTablesTableSelection {
  selectedIds: Set<string>;
  selectableIds: Set<string>;
  onToggle: (bindingId: string) => void;
  onToggleAll: () => void;
}

export interface MonitoredTablesTableProps<F extends string = string> {
  /** Rows to render — already filtered, sorted, and paginated by the caller. */
  rows: MonitoredTableSummaryOut[];
  sortKey: MonitoredTablesSortKey | null;
  sortDir: "asc" | "desc";
  onHeaderClick: (key: MonitoredTablesSortKey) => void;
  onRowClick: (row: MonitoredTableSummaryOut) => void;
  renderActions?: (row: MonitoredTableSummaryOut) => ReactNode;
  pendingBindingId?: string | null;
  /** Rendered to the left of the "Edit Columns" trigger — the filter row. */
  toolbarExtra?: ReactNode;
  emptyState?: ReactNode;
  /** When set, renders a leading checkbox column for bulk actions. */
  selection?: MonitoredTablesTableSelection;
  /** Label-definition colors for dimension / severity badge cells. */
  labelDefinitions?: LabelColorDefinition[];
  /** Each table's tags (by binding id), for the Tags column. */
  tagsByBinding?: ReadonlyMap<string, ItemTags>;
  /** Column order/visibility/widths — the saved view's column layout (see `useSavedViews`). */
  columnLayout: SavedViewsColumnLayout<MonitoredTablesLayoutKey>;
  /** Filters view of the Edit View menu. */
  filterLayout?: SortableToggleListConfig<F>;
  /** Saved Views page of the Edit View menu. */
  savedViews?: SavedViewsMenuConfig;
  /** Inserts collapsible group headers; rows must arrive sorted by group. Omit for the flat table. */
  groupForRow?: (row: MonitoredTableSummaryOut) => { key: string; label: string };
  /** Expands every group (e.g. while searching, so matches are never hidden). */
  forceGroupsExpanded?: boolean;
}

/**
 * The Monitored Tables list table: selectable + drag-reorderable columns
 * (the caller's saved view), stable widths across sort clicks. Ported
 * from dqlake's `BindingsTable` and adapted to DQX's monitored-table
 * fields — see the `checksCount`/`dqScore`/`description` column comments
 * above for fields dqlake has that DQX's API doesn't expose yet.
 */
export function MonitoredTablesTable<F extends string = string>({
  rows,
  sortKey,
  sortDir,
  onHeaderClick,
  onRowClick,
  renderActions,
  pendingBindingId,
  toolbarExtra,
  emptyState,
  selection,
  labelDefinitions = [],
  tagsByBinding = NO_TAGS,
  columnLayout,
  filterLayout,
  savedViews,
  groupForRow,
  forceGroupsExpanded = false,
}: MonitoredTablesTableProps<F>) {
  const { t } = useTranslation();
  const [expandedGroups, setExpandedGroups] = useState<Set<string>>(new Set());
  const groups = useMemo(() => rows.map((r) => groupForRow?.(r)), [rows, groupForRow]);
  const groupCounts = useMemo(() => countByGroup(groups), [groups]);
  const [expandedBindingIds, setExpandedBindingIds] = useState<Set<string>>(new Set());
  const ctx = useMemo<MonitoredTablesRenderContext>(
    () => ({
      labelDefinitions,
      tagsByBinding,
      isExpanded: (bindingId) => expandedBindingIds.has(bindingId),
      onToggleExpanded: (bindingId) =>
        setExpandedBindingIds((prev) => {
          const next = new Set(prev);
          if (next.has(bindingId)) next.delete(bindingId);
          else next.add(bindingId);
          return next;
        }),
    }),
    [labelDefinitions, tagsByBinding, expandedBindingIds],
  );
  const showSelection = !!selection;
  const selectableCount = selection?.selectableIds.size ?? 0;
  const allSelected =
    showSelection && selectableCount > 0 && selection!.selectedIds.size === selectableCount;
  const someSelected = showSelection && selection!.selectedIds.size > 0 && !allSelected;
  const anySelected = showSelection && selection!.selectedIds.size > 0;

  const { colWidths, toggleColumn, handleDragEnd, sensors, onResizeStart } = columnLayout;
  // Actions is rendered separately from the data columns (always last), so it
  // is split out of the layout here and listed as a pinned trailing menu entry.
  const {
    order: colOrder,
    visibleKeys,
    actionsVisible,
  } = splitActionsColumn(columnLayout.colOrder, columnLayout.visibleKeys);

  const hasActions = !!renderActions && actionsVisible;
  const showAppliedRules = visibleKeys.includes("appliedRules");

  function handleHeaderClick(key: ColumnKey) {
    if (key === "appliedRules" || key === "tags" || !COLUMNS[key].sortable) return;
    onHeaderClick(key);
  }

  const totalWidth =
    (showSelection ? 40 : 0) +
    visibleKeys.reduce((acc, k) => acc + (colWidths[k] ?? COLUMNS[k].defaultWidth), 0) +
    (hasActions ? ACTIONS_COL_WIDTH : 0);

  return (
    <div className="space-y-4">
      <FilterToolbar
        filters={toolbarExtra}
        editColumns={
          <EditColumnsDropdown
            order={colOrder}
            labelOf={(key) => t(COLUMNS[key].labelKey)}
            pinnedLast={
              renderActions
                ? {
                    label: t("monitoredTables.colActions"),
                    checked: actionsVisible,
                    onToggle: () => toggleColumn(ACTIONS_COLUMN_KEY),
                  }
                : undefined
            }
            toggleableOf={(key) => COLUMNS[key].toggleable}
            isChecked={(key) => visibleKeys.includes(key)}
            onToggle={toggleColumn}
            onDragEnd={handleDragEnd}
            sensors={sensors}
            filters={filterLayout}
            savedViews={savedViews}
          />
        }
      />

      <div className="overflow-x-auto">
        <Table className="table-fixed" style={{ width: totalWidth, minWidth: totalWidth }}>
          <colgroup>
            {showSelection && <col style={{ width: 40, minWidth: 40, maxWidth: 40 }} />}
            {visibleKeys.map((k) => (
              <col key={k} style={{ width: colWidths[k] ?? COLUMNS[k].defaultWidth }} />
            ))}
            {hasActions && <col style={{ width: ACTIONS_COL_WIDTH }} />}
          </colgroup>
          <TableHeader>
            <TableRow className="bg-muted/50 hover:bg-muted/50">
              {showSelection && (
                <TableHead className="w-10 px-2">
                  <Checkbox
                    checked={allSelected ? true : someSelected ? "indeterminate" : false}
                    onCheckedChange={() => selection!.onToggleAll()}
                    aria-label={t("common.selectAll")}
                    disabled={selectableCount === 0}
                  />
                </TableHead>
              )}
              {visibleKeys.map((k) => {
                const def = COLUMNS[k];
                const width = colWidths[k] ?? def.defaultWidth;
                const isSorted = sortKey === k;
                const isResizable = def.resizable !== false;
                const label = t(def.labelKey);
                return (
                  <TableHead
                    key={k}
                    className={cn(
                      // Condensed to dqlake's compact density (px-2) —
                      // kept consistent with RulesTable's header padding.
                      "relative text-xs font-medium px-2",
                      def.headClassName,
                      def.sortable && "cursor-pointer select-none",
                    )}
                    style={{ width, minWidth: width, maxWidth: width }}
                    onClick={def.sortable ? () => handleHeaderClick(k) : undefined}
                    aria-sort={isSorted ? (sortDir === "asc" ? "ascending" : "descending") : undefined}
                  >
                    {/* Block-level flex so the icon-only Applied Rules header
                        centres in the row like the text headers (an inline box
                        with no text would sit on the text baseline, riding high). */}
                    <span className="flex items-center gap-1">
                      {def.renderHeader(label)}
                      {isSorted &&
                        (sortDir === "asc" ? (
                          <ChevronUp className="h-3 w-3" aria-hidden />
                        ) : (
                          <ChevronDown className="h-3 w-3" aria-hidden />
                        ))}
                    </span>
                    {isResizable && (
                      <span
                        role="separator"
                        aria-orientation="vertical"
                        className="absolute right-0 top-0 h-full w-1 cursor-col-resize select-none hover:bg-border"
                        onMouseDown={(e) => onResizeStart(k, e)}
                        onClick={(e) => e.stopPropagation()}
                      />
                    )}
                  </TableHead>
                );
              })}
              {hasActions && (
                <TableHead
                  className={cn("text-right text-xs font-medium px-2", STICKY_ACTIONS_HEAD_CLASS)}
                  style={{ width: ACTIONS_COL_WIDTH }}
                >
                  {t("monitoredTables.colActions")}
                </TableHead>
              )}
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.map((r, rowIndex) => {
              const bindingId = r.table.binding_id;
              const busy = pendingBindingId === bindingId;
              const isExpanded = showAppliedRules && expandedBindingIds.has(bindingId);
              const colSpan = (showSelection ? 1 : 0) + visibleKeys.length + (hasActions ? 1 : 0);
              const group = groups[rowIndex];
              const showGroupHeader = !!group && group.key !== groups[rowIndex - 1]?.key;
              const groupExpanded = !group || forceGroupsExpanded || expandedGroups.has(group.key);
              // Snap instead of animating for "expand all while searching"
              // and for groups too large to animate smoothly.
              const groupInstant =
                forceGroupsExpanded || (!!group && (groupCounts.get(group.key) ?? 0) > MAX_ANIMATED_GROUP_ROWS);
              return (
                <Fragment key={bindingId}>
                {showGroupHeader && group && (
                  <GroupHeaderRow
                    label={group.label}
                    count={groupCounts.get(group.key) ?? 0}
                    expanded={groupExpanded}
                    onToggle={() => setExpandedGroups((prev) => toggleGroupKey(prev, group.key))}
                    colSpan={colSpan}
                  />
                )}
                <RowCollapse open={groupExpanded} instant={groupInstant}>
                {(rowPhase) => (
                <>
                <TableRow
                  className={cn("group cursor-pointer", rowCollapseRowClass(rowPhase))}
                  onClick={() => onRowClick(r)}
                >
                  {showSelection && (
                    <TableCell
                      className="w-10 px-2 py-0 align-middle"
                      onClick={(e) => e.stopPropagation()}
                    >
                      <CollapsibleCellContent phase={rowPhase} className="py-2">
                      {selection!.selectableIds.has(bindingId) ? (
                        <Checkbox
                          checked={selection!.selectedIds.has(bindingId)}
                          onCheckedChange={() => selection!.onToggle(bindingId)}
                          aria-label={t("monitoredTables.selectRowAria", { name: r.table.table_fqn })}
                          className={cn(
                            "transition-opacity",
                            !selection!.selectedIds.has(bindingId) &&
                              !anySelected &&
                              "opacity-0 group-hover:opacity-100 focus-visible:opacity-100",
                          )}
                        />
                      ) : null}
                      </CollapsibleCellContent>
                    </TableCell>
                  )}
                  {visibleKeys.map((k) => {
                    const width = colWidths[k] ?? COLUMNS[k].defaultWidth;
                    return (
                      <TableCell
                        key={k}
                        style={{ width, minWidth: width, maxWidth: width }}
                        // Condensed to dqlake's compact row density (p-2
                        // instead of the shared primitive's default p-3) —
                        // kept consistent with RulesTable's body cells. The
                        // vertical half lives in CollapsibleCellContent so a
                        // collapsed row is zero height.
                        // align-middle keeps the status badge cell
                        // vertically centered in the row.
                        className="overflow-hidden px-2 py-0 align-middle"
                      >
                        <CollapsibleCellContent phase={rowPhase} className={cn("py-2", ACTIONS_ROW_MIN_HEIGHT_CLASS)}>
                          <div>{COLUMNS[k].renderCell(r, ctx)}</div>
                        </CollapsibleCellContent>
                      </TableCell>
                    );
                  })}
                  {hasActions && (
                    <TableCell
                      style={{ width: ACTIONS_COL_WIDTH }}
                      className={cn("text-right px-2 py-0", STICKY_ACTIONS_CELL_CLASS)}
                      onClick={(e) => e.stopPropagation()}
                    >
                      <CollapsibleCellContent phase={rowPhase} className="py-2">
                        {busy ? (
                          <Loader2 className="h-3.5 w-3.5 animate-spin text-muted-foreground inline-block" />
                        ) : (
                          renderActions?.(r)
                        )}
                      </CollapsibleCellContent>
                    </TableCell>
                  )}
                </TableRow>
                <RowCollapse open={isExpanded}>
                  {(panelPhase) => {
                    const phase = combinePhases(rowPhase, panelPhase);
                    return (
                      <TableRow className={cn("hover:bg-transparent", rowCollapseRowClass(phase))}>
                        <TableCell colSpan={colSpan} className="bg-muted/15 px-10 py-0">
                          <CollapsibleCellContent phase={phase} className="py-3">
                            <TableAppliedRulesPanel bindingId={bindingId} />
                          </CollapsibleCellContent>
                        </TableCell>
                      </TableRow>
                    );
                  }}
                </RowCollapse>
                </>
                )}
                </RowCollapse>
                </Fragment>
              );
            })}
          </TableBody>
        </Table>
      </div>
      {/* Empty state renders OUTSIDE the overflow-x-auto container (P23
          item 17): inside it, the state centered on the table's fixed
          column-width sum and scrolled horizontally with the table instead
          of sitting centered in the viewport. */}
      {rows.length === 0 && emptyState && (
        <div className="flex flex-col items-center justify-center py-16 text-center">{emptyState}</div>
      )}
    </div>
  );
}
