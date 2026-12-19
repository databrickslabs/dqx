import { describe, expect, test } from "bun:test";
import { collectionMemberTags } from "./table-tags";
import { selectionFromTokens, tagsMatchSelection } from "./tag-filter";

const members = [
  { binding_id: "b-orders", table_fqn: "main.sales.orders" },
  { binding_id: "b-items", table_fqn: "main.sales.items" },
];
const ucTags = { "main.sales.orders": { "table:tier": "gold" } };
const ruleTags = new Map([["b-items", [{ key: "domain", value: "finance" }]]]);

describe("collectionMemberTags", () => {
  test("gives each member its Unity Catalog tags and the tags of its applied rules", () => {
    const [orders, items] = collectionMemberTags(members, ucTags, ruleTags);
    expect([...orders.entries()]).toEqual([["table:tier", new Set(["gold"])]]);
    expect([...items.entries()]).toEqual([["rule:domain", new Set(["finance"])]]);
  });

  test("a member with only a rule tag matches a pick of that tag", () => {
    const tags = collectionMemberTags(members, ucTags, ruleTags);
    const pick = selectionFromTokens(["rule:domain=finance"]);
    expect(tags.some((t) => tagsMatchSelection(t, pick))).toBe(true);
  });

  test("picks from different sources match any member that has one of them", () => {
    const tags = collectionMemberTags(members, ucTags, ruleTags);
    const pick = selectionFromTokens(["table:tier=gold", "rule:domain=finance"]);
    expect(tags.map((t) => tagsMatchSelection(t, pick))).toEqual([true, true]);
    expect(tags.map((t) => tagsMatchSelection(t, selectionFromTokens(["rule:domain=sales"])))).toEqual([false, false]);
  });

  test("tags are empty while the Unity Catalog tags load", () => {
    const tags = collectionMemberTags(members, null, new Map());
    expect(tags.map((t) => t.size)).toEqual([0, 0]);
  });
});
