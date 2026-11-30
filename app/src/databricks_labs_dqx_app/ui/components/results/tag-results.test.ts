import { describe, expect, it } from "bun:test";
import type { GroupRowOut, TrendPointOut } from "@/lib/api";
import { selectionFromTokens } from "@/components/tags/tag-filter";
import {
  buildTagTree,
  defaultTagTreeExpansion,
  defaultTrendTagId,
  narrowToTag,
  shownTagTrend,
  sourceNodeId,
  tagGroupToken,
  tagSeriesSelected,
  tagSeriesToken,
  toggleExpanded,
  tagChartLabels,
} from "./tag-results";

const groups: GroupRowOut[] = [
  { tag_key: "rule:domain", label: null, tag_any_value: true, pass_rate: 0.8 },
  { tag_key: "rule:domain", label: "finance", pass_rate: 0.9 },
  { tag_key: "rule:domain", label: null, pass_rate: 1 },
  { tag_key: "rule:domain", label: "customer", pass_rate: 0.6 },
  { tag_key: "column:class.location", label: null, tag_any_value: true },
  { tag_key: "column:class.location", label: "" },
  { tag_key: "column:class.location", label: null },
  { tag_key: "table:tier", label: null, tag_any_value: true },
  { tag_key: "table:tier", label: "gold" },
];

describe("tokens", () => {
  it("are filter tokens: id=value, !id for checks without the tag, the id for a key's total", () => {
    expect(tagSeriesToken("rule:domain", "a=b")).toBe("rule:domain=a=b");
    expect(tagSeriesToken("rule:domain", null)).toBe("!rule:domain");
    expect(tagGroupToken(groups[0])).toBe("rule:domain");
    expect(tagGroupToken(groups[2])).toBe("!rule:domain");
  });

  it("are selected when picked, a key's token only when the whole key is", () => {
    expect(tagSeriesSelected(new Map(), "rule:domain=finance")).toBe(false);
    expect(tagSeriesSelected(selectionFromTokens(["rule:domain"]), "rule:domain=finance")).toBe(true);
    expect(tagSeriesSelected(selectionFromTokens(["rule:domain"]), "rule:domain")).toBe(true);
    expect(tagSeriesSelected(selectionFromTokens(["rule:domain=finance"]), "rule:domain")).toBe(false);
    expect(tagSeriesSelected(selectionFromTokens(["!rule:domain"]), "!rule:domain")).toBe(true);
  });
});

describe("clicking a row or series", () => {
  it("narrows the filter to that tag, replacing broader picks", () => {
    expect(narrowToTag(new Map(), "rule:domain=finance")).toEqual(["rule:domain=finance"]);
    expect(narrowToTag(selectionFromTokens(["rule:domain"]), "rule:domain=finance")).toEqual(["rule:domain=finance"]);
    expect(narrowToTag(selectionFromTokens(["rule:domain", "table:tier=gold"]), "table:tier=gold")).toEqual([
      "table:tier=gold",
    ]);
  });

  it("clears the filter when it is already the only pick", () => {
    expect(narrowToTag(selectionFromTokens(["rule:domain=finance"]), "rule:domain=finance")).toEqual([]);
  });
});

describe("Score by tag series", () => {
  const points: TrendPointOut[] = [
    { tag_key: "rule:domain", series: "finance", run_date: "d1" },
    { tag_key: "rule:domain", series: null, run_date: "d1" },
    { tag_key: "table:domain", series: "sales", run_date: "d1" },
    { tag_key: "table:domain", series: null, run_date: "d1" },
    { tag_key: "table:tier", series: "gold", run_date: "d1" },
  ];
  const history = { "rule:domain": ["finance", null], "table:domain": ["sales", null], "table:tier": ["gold"] };

  it("show the picked values, every value of a picked key", () => {
    expect(shownTagTrend(points, selectionFromTokens(["table:tier"]), history).map((p) => p.series)).toEqual([
      "table:tier=gold",
    ]);
    expect(shownTagTrend(points, selectionFromTokens(["!rule:domain"]), history).map((p) => p.series)).toEqual([
      "!rule:domain",
    ]);
  });

  it("default to the values of the domain tag, a table's first", () => {
    expect(defaultTrendTagId(history)).toBe("table:domain");
    expect(defaultTrendTagId({ "rule:domain": ["finance"] })).toBe("rule:domain");
    expect(defaultTrendTagId({ "table:tier": ["gold"], "table:domain": [null] })).toBeNull();
    expect(shownTagTrend(points, new Map(), history).map((p) => p.series)).toEqual(["table:domain=sales"]);
    expect(shownTagTrend(points, new Map(), { "table:tier": ["gold"] })).toEqual([]);
  });
});

describe("By tag tree", () => {
  it("opens every source heading by default and lists its keys, rules first", () => {
    const nodes = buildTagTree(groups, defaultTagTreeExpansion());
    expect(nodes.map((n) => [n.kind, n.id])).toEqual([
      ["source", "source:rule"],
      ["key", "rule:domain"],
      ["source", "source:column"],
      ["key", "column:class.location"],
      ["source", "source:table"],
      ["key", "table:tier"],
    ]);
    expect(nodes[1].group?.pass_rate).toBe(0.8);
    expect(nodes[1].expandable).toBe(true);
  });

  it("lists a key's values, untagged last, once the key is expanded", () => {
    const expanded = toggleExpanded(defaultTagTreeExpansion(), "rule:domain");
    const values = buildTagTree(groups, expanded).filter((n) => n.kind === "value");
    expect(values.map((n) => [n.token, n.depth])).toEqual([
      ["rule:domain=customer", 2],
      ["rule:domain=finance", 2],
      ["!rule:domain", 2],
    ]);
  });

  it("shows only the untagged checks under a key-only tag", () => {
    const expanded = toggleExpanded(defaultTagTreeExpansion(), "column:class.location");
    const values = buildTagTree(groups, expanded).filter((n) => n.kind === "value");
    expect(values.map((n) => n.token)).toEqual(["!column:class.location"]);
  });

  it("hides a collapsed source's keys", () => {
    const collapsed = toggleExpanded(defaultTagTreeExpansion(), sourceNodeId("rule"));
    const nodes = buildTagTree(groups, collapsed);
    expect(nodes[0]).toMatchObject({ kind: "source", expanded: false });
    expect(nodes.some((n) => n.id === "rule:domain")).toBe(false);
  });

  it("greys base rows the filters exclude in the All scope", () => {
    const filtered = groups.filter((g) => g.tag_key === "rule:domain");
    const nodes = buildTagTree(filtered, defaultTagTreeExpansion(), groups);
    const byId = new Map(nodes.map((n) => [n.id, n]));
    expect(byId.get("rule:domain")?.muted).toBe(false);
    expect(byId.get("table:tier")?.muted).toBe(true);
  });
});

describe("Score by tag labels", () => {
  const labels = {
    untagged: "<untagged>",
    source: { rule: "Rule tag", column: "Column tag", table: "Table tag", schema: "Schema tag", catalog: "Catalog tag" },
  };
  const short = { rule: "Rule", column: "Column", table: "Table", schema: "Schema", catalog: "Catalog" };

  it("name one tag in the heading and label each line with its value", () => {
    const chart = tagChartLabels(["rule:pii=true", "rule:pii=false", "!rule:pii"], labels, short);
    expect(chart.heading).toBe("Rule tag · pii");
    expect(["rule:pii=true", "rule:pii=false", "!rule:pii"].map(chart.seriesLabel)).toEqual([
      "true",
      "false",
      "<untagged>",
    ]);
  });

  it("label a key-only tag's line with its key", () => {
    expect(tagChartLabels(["column:class.location="], labels, short).seriesLabel("column:class.location=")).toBe(
      "class.location",
    );
  });

  it("use the short source name when lines come from several tags", () => {
    const chart = tagChartLabels(["table:domain=sales", "rule:pii=true"], labels, short);
    expect(chart.heading).toBeNull();
    expect(chart.seriesLabel("table:domain=sales")).toBe("Table · domain: sales");
  });
});
