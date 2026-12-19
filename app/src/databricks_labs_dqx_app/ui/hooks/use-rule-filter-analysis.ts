import { useQuery } from "@tanstack/react-query";
import { validateRowFilter, type RowFilterSlotIn, type RuleSlot } from "@/lib/api";
import { useDebouncedValue } from "@/hooks/use-debounced-value";
import { ruleFilterAnalysisKey, type RuleFilterAnalysis } from "@/components/rules/RuleFilterAnalysisWarning";

/** Typing pause before a changed filter is sent for analysis. */
const ANALYSE_DEBOUNCE_MS = 600;

/**
 * Analyses a registry rule's default row filter against its declared slots
 * (typed NULL columns, no table) once typing pauses. Callers enable it only
 * when the filter or its slots differ from the saved rule, so opening a rule
 * never runs it. Answers are cached per (filter, slots).
 *
 * @returns The analysis, or null when disabled.
 */
export function useRuleFilterAnalysis(
  filter: string,
  slots: Pick<RuleSlot, "name" | "family">[],
  enabled: boolean,
): RuleFilterAnalysis | null {
  const key = ruleFilterAnalysisKey(filter, slots);
  const debouncedKey = useDebouncedValue(key, ANALYSE_DEBOUNCE_MS);
  const settled = debouncedKey === key;
  const active = enabled && filter.trim() !== "";
  const query = useQuery({
    queryKey: ["validateRowFilter", "rule", debouncedKey],
    queryFn: async ({ signal }) => {
      const parsed = JSON.parse(debouncedKey) as { filter: string; slots: RowFilterSlotIn[] };
      return (await validateRowFilter({ row_filter: parsed.filter, slots: parsed.slots }, { signal })).data;
    },
    enabled: active && settled,
    staleTime: 5 * 60_000,
    retry: false,
  });
  if (!active) return null;
  if (!settled || query.isPending) return { status: "pending" };
  if (query.isError) return { status: "unavailable" };
  return query.data;
}
