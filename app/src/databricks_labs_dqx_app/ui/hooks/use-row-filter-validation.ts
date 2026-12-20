import { useMemo } from "react";
import { useQueries } from "@tanstack/react-query";
import { useListRegistryRules, validateRowFilter } from "@/lib/api";
import type { AppliedRuleOut, RegistryRuleOut } from "@/lib/api";
import { useDebouncedValue } from "@/hooks/use-debounced-value";
import {
  planRowFilterValidation,
  summarizeRuleValidation,
  type RowFilterTargetResult,
  type RowFilterValidationTarget,
  type RuleRowFilterValidation,
} from "@/components/apply-rules/rowFilterValidation";

/** Typing pause before a changed filter is sent for checking. */
const VALIDATE_DEBOUNCE_MS = 600;
const NO_TARGETS: RowFilterValidationTarget[] = [];

/**
 * Checks, against the table, every staged row filter that differs from
 * *baselineRows* (see `planRowFilterValidation` and `rowFilterCheckBaseline`),
 * once typing pauses. Results are cached per (table, filter, mapping), so the
 * header's Submit gate and the rule cards read the same answers.
 *
 * @returns The validation state per rule_id; rules whose filters match the baseline are absent.
 */
export function useRowFilterValidations(
  stagedRows: AppliedRuleOut[],
  baselineRows: AppliedRuleOut[],
  tableFqn: string,
  enabled: boolean,
): Map<string, RuleRowFilterValidation> {
  const { data: registryData } = useListRegistryRules({ status: "approved" });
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

  const results = useQueries({
    queries: targets.map((target) => ({
      queryKey: ["validateRowFilter", tableFqn, target.rowFilter, target.columnMapping],
      queryFn: async ({ signal }: { signal: AbortSignal }) =>
        (
          await validateRowFilter(
            { table_fqn: tableFqn, row_filter: target.rowFilter, column_mapping: target.columnMapping },
            { signal },
          )
        ).data,
      staleTime: 5 * 60_000,
      retry: false,
    })),
  });

  return useMemo(() => {
    const out = new Map<string, RuleRowFilterValidation>();
    if (!enabled) return out;
    const byKey = new Map<string, RowFilterTargetResult>();
    targets.forEach((target, i) => {
      const result = results[i];
      byKey.set(target.key, result?.data ?? (result?.isError ? "unavailable" : "pending"));
    });
    for (const [ruleId, keys] of plan.keysByRule) {
      out.set(
        ruleId,
        summarizeRuleValidation(
          keys.map((key) => byKey.get(key) ?? "pending"),
          plan.inheritedRules.has(ruleId),
        ),
      );
    }
    return out;
  }, [enabled, plan, results, targets]);
}
