// Rule-level row-filter analysis (issue #1823). A registry rule has no table, so
// its default filter is analysed against a typed NULL column per declared slot
// (`POST /row-filters/validate` without a table). The slot families only
// approximate the real column types, so a failure is a WARNING: it never blocks
// Save or Submit — only the client-side checks in `filterError` do.

import { AlertTriangle } from "lucide-react";
import { useTranslation } from "react-i18next";
import type { RowFilterValidationOut, RuleSlot } from "@/lib/api";

/** The endpoint's answer, still waiting, or the check could not run. */
export type RuleFilterAnalysis = RowFilterValidationOut | { status: "pending" } | { status: "unavailable" };

/** Stable identity of what is analysed: the filter text and the slots it can name. */
export function ruleFilterAnalysisKey(filter: string, slots: Pick<RuleSlot, "name" | "family">[]): string {
  return JSON.stringify({ filter: filter.trim(), slots: slots.map((s) => ({ name: s.name, family: s.family })) });
}

/**
 * Whether the rule's row filter blocks Save / Submit. Only the client-side
 * checks (*filterError*: prohibited SQL, unknown `{{ref}}`) do; the Spark
 * analysis is approximate and only ever warns.
 */
export function ruleFilterBlocksSave(filterError: string | null, _analysis: RuleFilterAnalysis | null): boolean {
  return filterError !== null;
}

/** Amber warning under the rule's filter when Spark could not analyse it; nothing otherwise. */
export function RuleFilterAnalysisWarning({ analysis }: { analysis: RuleFilterAnalysis | null }) {
  const { t } = useTranslation();
  if (analysis === null || analysis.status !== "invalid") return null;
  const result = analysis as RowFilterValidationOut;
  const message =
    result.reason === "unsafe_sql"
      ? t("monitoredTables.rowFilterUnsafe")
      : t("rulesRegistry.filterAnalysisWarning", { errorClass: result.error_class });
  return (
    <div role="status" className="text-[11px] text-amber-700 dark:text-amber-400 space-y-0.5">
      <p className="flex items-start gap-1">
        <AlertTriangle className="h-3 w-3 mt-0.5 shrink-0" aria-hidden />
        <span>{message}</span>
      </p>
      {result.hint && <p className="pl-4">{t("monitoredTables.rowFilterHint", { hint: result.hint })}</p>}
    </div>
  );
}
