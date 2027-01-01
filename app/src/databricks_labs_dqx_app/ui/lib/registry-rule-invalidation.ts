/**
 * Approving or rejecting a registry rule can make the backend
 * re-materialize any monitored tables the rule is applied to — e.g.
 * auto-upgrading an approved override or dropping a binding's
 * `pending_approval` state (see `RegistryService.approve` /
 * `RegistryService.reject`). The approve/reject response doesn't tell the
 * client which bindings were touched, so every call site that fires those
 * mutations needs to invalidate the *entire* monitored-tables surface, not
 * just the registry rule itself.
 *
 * This is the single place listing those query keys so the three call
 * sites (Rules Registry detail page, Rules Registry list page, and the
 * Drafts & Review approval queue) can't drift out of sync with each other.
 */
import type { QueryClient } from "@tanstack/react-query";
import {
  getListRegistryRulesQueryKey,
  getListMonitoredTablesQueryKey,
  getGetRegistryRuleQueryKey,
  getListProfilingSuggestionsQueryKey,
} from "@/lib/api";

const MONITORED_TABLES_PATH_PREFIX = "/api/v1/monitored-tables/";

/**
 * Invalidate every query that could be showing a stale rule-set, version,
 * or status after a registry rule's approval state changes.
 *
 * Covers:
 * - the registry rules list (parameter-less key matches every filtered
 *   variant, including the Drafts & Review pending-approval queue, since
 *   both key off the same `/api/v1/registry-rules` base path)
 * - the monitored-tables list (all filter variants)
 * - every monitored-table detail, versions, and applied-rules query,
 *   matched by URL-path predicate since we don't know which specific
 *   binding IDs were re-materialized
 */
export function invalidateAfterRegistryRuleApprovalChange(queryClient: QueryClient): void {
  queryClient.invalidateQueries({ queryKey: getListRegistryRulesQueryKey() });
  queryClient.invalidateQueries({ queryKey: getListMonitoredTablesQueryKey() });
  queryClient.invalidateQueries({
    predicate: (query) => {
      const key = query.queryKey[0];
      return typeof key === "string" && key.startsWith(MONITORED_TABLES_PATH_PREFIX);
    },
  });
}

/**
 * Invalidate after a plain edit / owner change / field save of a registry
 * rule (NOT an approval-state transition). A plain save only touches the rule
 * itself, so we refresh:
 * - that rule's detail query (so a still-mounted detail re-reads the new value)
 * - the registry rules list (parameter-less key prefix-matches every filtered
 *   variant, including the Drafts & Review queue, so returning to the overview
 *   shows the change instead of the pre-edit cache — the 5-minute `staleTime`
 *   otherwise serves the stale list on mount).
 *
 * Deliberately does NOT touch the monitored-tables surface the way
 * {@link invalidateAfterRegistryRuleApprovalChange} does: a plain edit can't
 * re-materialize bindings server-side (only approve/reject/revoke can), so
 * invalidating every monitored-table detail/list query would be wasted work.
 * Keeping the key list here (not inlined at call sites) matches this file's
 * single-source-of-truth pattern.
 */
export function invalidateAfterRegistryRuleEdit(queryClient: QueryClient, ruleId: string): void {
  queryClient.invalidateQueries({ queryKey: getGetRegistryRuleQueryKey(ruleId) });
  queryClient.invalidateQueries({ queryKey: getListRegistryRulesQueryKey() });
}

/**
 * Invalidate after profiler suggestions are applied to a monitored table.
 *
 * Applying a suggestion can create registry rules on the server, so besides
 * the table's suggestion list we refresh the registry rules list. The table
 * page reads that list (5-minute *staleTime*) to count checks per rule and to
 * find rules that block submission; without the refresh, a rule the profiler
 * just created is missing from it and its column mappings are undercounted.
 */
export function invalidateAfterProfilingSuggestionsApplied(queryClient: QueryClient, bindingId: string): Promise<void> {
  return Promise.all([
    queryClient.invalidateQueries({ queryKey: getListProfilingSuggestionsQueryKey(bindingId) }),
    queryClient.invalidateQueries({ queryKey: getListRegistryRulesQueryKey() }),
  ]).then(() => undefined);
}
