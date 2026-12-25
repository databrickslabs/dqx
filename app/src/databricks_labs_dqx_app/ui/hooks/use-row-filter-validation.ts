import { useMemo } from "react";
import { useQueries, useQueryClient } from "@tanstack/react-query";
import { useListRegistryRules, validateRowFilter } from "@/lib/api";
import type { AppliedRuleOut, RegistryRuleOut } from "@/lib/api";
import { useDebouncedValue } from "@/hooks/use-debounced-value";
import {
  planRowFilterValidation,
  runnableTargetKeys,
  summarizeRuleValidation,
  type RowFilterTargetResult,
  type RowFilterValidationTarget,
  type RuleRowFilterValidation,
} from "@/components/apply-rules/rowFilterValidation";

/** Typing pause before a changed filter is sent for checking. */
const VALIDATE_DEBOUNCE_MS = 600;
/** Checks sent to the warehouse at once; the rest wait their turn as pending. */
const MAX_CHECKS_IN_FLIGHT = 4;
const NO_TARGETS: RowFilterValidationTarget[] = [];

/**
 * Checks, against the table, every staged application that differs from
 * *baselineRows* (see `planRowFilterValidation` and `rowFilterCheckBaseline`),
 * once typing pauses. The server resolves the rule version each runs. Results are
 * cached per (table, rule, version, override, mappings), so the header's Submit
 * gate and the rule cards read the same answers.
 *
 * @returns *validations*: the state per rule_id, without rules that match the
 *   baseline or run with no filter. *planning*: true until the registry rules load,
 *   since a rule's current version can't be planned before then (a failed load
 *   counts as loaded).
 */
export function useRowFilterValidations(
  stagedRows: AppliedRuleOut[],
  baselineRows: AppliedRuleOut[],
  tableFqn: string,
  enabled: boolean,
): { validations: Map<string, RuleRowFilterValidation>; planning: boolean } {
  const { data: registryData, isPending: registryPending } = useListRegistryRules({ status: "approved" });
  const plan = useMemo(() => {
    const ruleById = new Map<string, RegistryRuleOut>();
    for (const r of registryData?.data ?? []) ruleById.set(r.rule_id, r);
    return planRowFilterValidation(stagedRows, baselineRows, ruleById);
  }, [stagedRows, baselineRows, registryData]);

  // Debounce a string so an unchanged plan never restarts the timer.
  const debouncedKey = useDebouncedValue(JSON.stringify(plan.targets), VALIDATE_DEBOUNCE_MS);
  const targets = useMemo(
    () => (enabled ? (JSON.parse(debouncedKey) as RowFilterValidationTarget[]) : NO_TARGETS),
    [debouncedKey, enabled],
  );

  const queryClient = useQueryClient();
  const queryKeyFor = (target: RowFilterValidationTarget) =>
    ["validateRowFilter", tableFqn, target.key] as const;
  // Re-read on every render: a check settling re-renders this hook and frees a slot.
  const settledKeys = new Set(
    targets
      .filter((t) => {
        const status = queryClient.getQueryState(queryKeyFor(t))?.status;
        return status === "success" || status === "error";
      })
      .map((t) => t.key),
  );
  const runnable = runnableTargetKeys(
    targets.map((t) => t.key),
    (key) => settledKeys.has(key),
    MAX_CHECKS_IN_FLIGHT,
  );

  const results = useQueries({
    queries: targets.map((target) => ({
      queryKey: queryKeyFor(target),
      enabled: runnable.has(target.key),
      queryFn: async ({ signal }: { signal: AbortSignal }) =>
        (
          await validateRowFilter(
            {
              table_fqn: tableFqn,
              rule_id: target.ruleId,
              pinned_version: target.pinnedVersion,
              row_filter: target.rowFilter,
              column_mappings: target.columnMappings,
            },
            { signal },
          )
        ).data,
      staleTime: 5 * 60_000,
      retry: false,
    })),
  });

  const validations = useMemo(() => {
    const out = new Map<string, RuleRowFilterValidation>();
    if (!enabled) return out;
    const byKey = new Map<string, RowFilterTargetResult>();
    targets.forEach((target, i) => {
      const result = results[i];
      byKey.set(target.key, result?.data ?? (result?.isError ? "unavailable" : "pending"));
    });
    for (const [ruleId, keys] of plan.keysByRule) {
      const validation = summarizeRuleValidation(
        keys.map((key) => byKey.get(key) ?? "pending"),
        plan.inheritedRules.has(ruleId),
      );
      if (validation) out.set(ruleId, validation);
    }
    return out;
  }, [enabled, plan, results, targets]);
  return { validations, planning: enabled && registryPending };
}
