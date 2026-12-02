import { describe, expect, test } from "bun:test";
import { QueryClient } from "@tanstack/react-query";
import { invalidateAfterProfilingSuggestionsApplied } from "./registry-rule-invalidation";
import {
  getListMonitoredTablesQueryKey,
  getListProfilingSuggestionsQueryKey,
  getListRegistryRulesQueryKey,
} from "./api";

function seededClient(keys: readonly (readonly unknown[])[]): QueryClient {
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: 5 * 60 * 1000 } } });
  for (const key of keys) client.setQueryData(key, { data: [] });
  return client;
}

function isInvalidated(client: QueryClient, key: readonly unknown[]): boolean {
  return client.getQueryState(key)?.isInvalidated ?? false;
}

describe("invalidateAfterProfilingSuggestionsApplied", () => {
  const approvedRules = getListRegistryRulesQueryKey({ status: "approved" });
  const suggestions = getListProfilingSuggestionsQueryKey("binding-1");
  const otherSuggestions = getListProfilingSuggestionsQueryKey("binding-2");
  const tables = getListMonitoredTablesQueryKey();

  test("refreshes the approved registry rules the table page counts checks from", async () => {
    const client = seededClient([approvedRules, suggestions]);
    await invalidateAfterProfilingSuggestionsApplied(client, "binding-1");
    expect(isInvalidated(client, approvedRules)).toBe(true);
    expect(isInvalidated(client, suggestions)).toBe(true);
  });

  test("leaves other tables' suggestions and unrelated lists alone", async () => {
    const client = seededClient([otherSuggestions, tables]);
    await invalidateAfterProfilingSuggestionsApplied(client, "binding-1");
    expect(isInvalidated(client, otherSuggestions)).toBe(false);
    expect(isInvalidated(client, tables)).toBe(false);
  });
});
