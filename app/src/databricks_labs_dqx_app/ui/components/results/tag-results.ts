import type { GroupRowOut, TrendPointOut } from "@/lib/api";
import {
  selectionToTokens,
  splitTagId,
  TAG_SOURCES,
  tagTokenLabel,
  valueSelected,
  type TagLabels,
  type TagOption,
  type TagSelection,
  type TagSource,
  type TagSourceNames,
} from "@/components/tags/tag-filter";

// Tags on the Results surfaces. The API returns by_tag / trend_by_tag rows
// for EVERY tag in scope, each carrying its tag id as tag_key: rule tags,
// plus the tables' Unity Catalog catalog, schema and table tags and the tags
// of the columns the checks map. by_tag also has one total row per tag id
// (tag_any_value) for the checks carrying the tag with any value.
//
// A series or row is keyed by its filter token (see tag-filter.ts):
// `<id>` any value, `<id>=<value>` one value, `!<id>` the checks without the tag.

export type TagHistory = Record<string, Array<string | null>> | undefined;

/** Filter options from the scoped run history, including "untagged" per tag. */
export function tagOptionsFromHistory(history: TagHistory): TagOption[] {
  return Object.entries(history ?? {}).flatMap(([id, values]) => values.map((value) => ({ id, value })));
}

export function tagSeriesToken(id: string, value: string | null): string {
  return value === null ? `!${id}` : `${id}=${value}`;
}

/** The filter token of a by_tag row: the tag id for a total row, else its value's token. */
export function tagGroupToken(group: GroupRowOut): string | null {
  if (!group.tag_key) return null;
  return group.tag_any_value ? group.tag_key : tagSeriesToken(group.tag_key, group.label ?? null);
}

/** True when the series *token* is picked in *selection* (never with an empty selection). */
export function tagSeriesSelected(selection: TagSelection, token: string): boolean {
  const missing = token.startsWith("!");
  const body = missing ? token.slice(1) : token;
  const eq = body.indexOf("=");
  if (missing) return valueSelected(selection, body, null);
  if (eq === -1) return selection.get(body)?.size === 0;
  return valueSelected(selection, body.slice(0, eq), body.slice(eq + 1));
}

/**
 * The tag ids whose values the Score by tag chart shows while no tag is
 * picked, in order of preference: the first one present in scope is used.
 * A domain tag is the usual way to split data by business area.
 */
export const DEFAULT_TREND_TAG_IDS: readonly string[] = ["table:domain", "schema:domain", "catalog:domain", "rule:domain"];

/** The tag id the chart defaults to for *history* (see {@link DEFAULT_TREND_TAG_IDS}), or null. */
export function defaultTrendTagId(history: TagHistory): string | null {
  return DEFAULT_TREND_TAG_IDS.find((id) => (history?.[id] ?? []).some((v) => v !== null)) ?? null;
}

/**
 * The trend_by_tag points the Score by tag chart shows, with *series* set to
 * the series token. With tags picked, the picked values (a picked key shows
 * each of its values). With none picked, the values of the default tag (see
 * {@link defaultTrendTagId}), or nothing when no tag in scope is one.
 */
export function shownTagTrend(
  points: TrendPointOut[] | undefined,
  selection: TagSelection,
  history: TagHistory,
): TrendPointOut[] {
  const fallback = selection.size === 0 ? defaultTrendTagId(history) : null;
  return (points ?? [])
    .filter((p) => {
      if (!p.tag_key) return false;
      const value = p.series ?? null;
      if (selection.size > 0) return valueSelected(selection, p.tag_key, value);
      return p.tag_key === fallback && value !== null;
    })
    .map((p) => ({ ...p, series: tagSeriesToken(p.tag_key!, p.series ?? null) }));
}

/** Split a series token into its tag id and value (null for the checks without the tag). */
function parseSeriesToken(token: string): { id: string; value: string | null } {
  if (token.startsWith("!")) return { id: token.slice(1), value: null };
  const eq = token.indexOf("=");
  return eq === -1 ? { id: token, value: "" } : { id: token.slice(0, eq), value: token.slice(eq + 1) };
}

/**
 * Labels for the Score by tag chart's lines. When every line is a value of
 * one tag, *heading* names that tag ("Table tag · domain") for the title and
 * each line is just its value ("sales"; a key-only tag shows its key). When
 * lines come from several tags, *heading* is null and each line names its
 * tag with the short source name ("Table · domain: sales").
 */
export function tagChartLabels(
  tokens: readonly string[],
  labels: TagLabels,
  shortSource: TagSourceNames,
): { heading: string | null; seriesLabel: (token: string) => string } {
  const ids = new Set(tokens.map((token) => parseSeriesToken(token).id));
  if (ids.size === 1) {
    const [id] = ids;
    const parsed = splitTagId(id);
    return {
      heading: tagTokenLabel(id, labels),
      seriesLabel: (token) => {
        const { value } = parseSeriesToken(token);
        if (value === null) return labels.untagged;
        return value === "" ? (parsed?.key ?? id) : value;
      },
    };
  }
  return { heading: null, seriesLabel: (token) => tagTokenLabel(token, { ...labels, source: shortSource }) };
}

/**
 * The filter tokens after clicking a By tag row or chart series: the filter
 * narrows to just that tag (or tag value); clicking it again when it is the
 * only pick clears the filter.
 */
export function narrowToTag(selection: TagSelection, token: string): string[] {
  const current = selectionToTokens(selection);
  return current.length === 1 && current[0] === token ? [] : [token];
}

// ── By tag tree ────────────────────────────────────────────────────────────
// The By tag box nests rows: a heading per source (Rules, Columns, Tables,
// ...), each tag key under it (with the key's total), and the key's values
// under the key (with "untagged" last).

export type TagTreeNodeKind = "source" | "key" | "value";

export interface TagTreeNode {
  /** Unique node id: `source:<source>` for a heading, else the row's filter token. */
  id: string;
  kind: TagTreeNodeKind;
  depth: 0 | 1 | 2;
  source: TagSource;
  /** The tag key (key and value rows). */
  key?: string;
  /** The tag value of a value row: "" for a key-only tag, null for the checks without the tag. */
  value?: string | null;
  /** The filter token a click narrows to; null on a heading. */
  token: string | null;
  /** The row's numbers; null on a heading. */
  group: GroupRowOut | null;
  expandable: boolean;
  expanded: boolean;
  /** "All" scope: a row the other filters exclude, shown greyed with its base numbers. */
  muted: boolean;
}

export function sourceNodeId(source: TagSource): string {
  return `source:${source}`;
}

/** Ids of the nodes open by default: every source heading, no tag key. */
export function defaultTagTreeExpansion(): Set<string> {
  return new Set(TAG_SOURCES.map(sourceNodeId));
}

/**
 * Flatten the by_tag rows into the visible tree rows under *expanded* (node ids).
 *
 * *filtered* are the rows under the active filters. When *base* (the rows
 * without filters) is given, the tree shows every base row, taking a row's
 * numbers from *filtered* when it is there and marking it muted otherwise
 * (the "All" scope); otherwise only the filtered rows show.
 */
export function buildTagTree(
  filtered: GroupRowOut[] | undefined,
  expanded: ReadonlySet<string>,
  base?: GroupRowOut[],
): TagTreeNode[] {
  const byToken = new Map<string, GroupRowOut>();
  for (const g of filtered ?? []) {
    const token = tagGroupToken(g);
    if (token) byToken.set(token, g);
  }
  const rows: Array<{ token: string; group: GroupRowOut; muted: boolean }> = [];
  if (base) {
    for (const g of base) {
      const token = tagGroupToken(g);
      if (!token) continue;
      const live = byToken.get(token);
      rows.push({ token, group: live ?? g, muted: live === undefined });
    }
  } else {
    for (const [token, group] of byToken) rows.push({ token, group, muted: false });
  }

  // tag id -> its total row and value rows.
  const keys = new Map<string, { total?: (typeof rows)[number]; values: (typeof rows)[number][] }>();
  for (const row of rows) {
    const id = row.group.tag_key!;
    if (!splitTagId(id)) continue;
    let entry = keys.get(id);
    if (!entry) keys.set(id, (entry = { values: [] }));
    if (row.group.tag_any_value) entry.total = row;
    else entry.values.push(row);
  }

  const out: TagTreeNode[] = [];
  for (const source of TAG_SOURCES) {
    const ids = [...keys.keys()]
      .filter((id) => splitTagId(id)!.source === source)
      .sort((a, b) => splitTagId(a)!.key.localeCompare(splitTagId(b)!.key));
    if (ids.length === 0) continue;
    const sourceId = sourceNodeId(source);
    const sourceOpen = expanded.has(sourceId);
    out.push({
      id: sourceId,
      kind: "source",
      depth: 0,
      source,
      token: null,
      group: null,
      expandable: true,
      expanded: sourceOpen,
      muted: false,
    });
    if (!sourceOpen) continue;
    for (const id of ids) {
      const { key } = splitTagId(id)!;
      const entry = keys.get(id)!;
      // A key-only tag ("") has nothing to show below the key but its untagged checks.
      const values = entry.values
        .filter((v) => v.group.label !== "")
        .sort((a, b) => {
          const av = a.group.label ?? null;
          const bv = b.group.label ?? null;
          if (av === null) return 1;
          if (bv === null) return -1;
          return av.localeCompare(bv);
        });
      const keyOpen = expanded.has(id);
      out.push({
        id,
        kind: "key",
        depth: 1,
        source,
        key,
        token: id,
        group: entry.total?.group ?? null,
        expandable: values.length > 0,
        expanded: keyOpen && values.length > 0,
        muted: entry.total ? entry.total.muted : values.every((v) => v.muted),
      });
      if (!keyOpen) continue;
      for (const v of values) {
        out.push({
          id: v.token,
          kind: "value",
          depth: 2,
          source,
          key,
          value: v.group.label ?? null,
          token: v.token,
          group: v.group,
          expandable: false,
          expanded: false,
          muted: v.muted,
        });
      }
    }
  }
  return out;
}

/** Toggle one node id in an expansion set (returns a new set). */
export function toggleExpanded(expanded: ReadonlySet<string>, id: string): Set<string> {
  const next = new Set(expanded);
  if (next.has(id)) next.delete(id);
  else next.add(id);
  return next;
}
