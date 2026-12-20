// Rule-level row-filter analysis (issue #1823). A registry rule has no table, so
// its default filter is analysed against a typed NULL column per declared slot
// (`POST /row-filters/validate` without a table). The slot families only
// approximate the real column types, so a failure is a WARNING: it never blocks
// Save or Submit — only the client-side checks in `filterError` do.

import { AlertTriangle } from "lucide-react";
import { useTranslation } from "react-i18next";
import type { RowFilterValidationOut, RuleSlot } from "@/lib/api";
import { rowFilterHintText } from "@/lib/row-filter-hints";

/** The endpoint's answer, still waiting, or the check could not run. */
export type RuleFilterAnalysis = RowFilterValidationOut | { status: "pending" } | { status: "unavailable" };

// String literals, quoted identifiers and comments, whose parentheses are not SQL
// structure. Mirrors the backend's `closes_unopened_parenthesis` scan, including
// Spark's raw literals (r'...', no backslash escape) and \r ending a line comment.
const SQL_LITERAL_OR_COMMENT =
  /--(?:\\\n|[^\r\n])*|\/\*[\s\S]*?\*\/|(?<![A-Za-z0-9_])[rR]'[^']*'|(?<![A-Za-z0-9_])[rR]"[^"]*"|'(?:[^'\\]|''|\\.)*'|"(?:[^"\\]|""|\\.)*"|`(?:[^`]|``)*`/g;

/**
 * Whether *filter* closes a parenthesis it never opened (e.g. `1=1) OR (1=1`).
 * The task runner parses a filter as one expression, so such a filter always
 * fails its run. Parentheses in literals, quoted identifiers and comments are ignored.
 */
export function closesUnopenedParenthesis(filter: string): boolean {
  let depth = 0;
  for (const char of filter.replace(SQL_LITERAL_OR_COMMENT, " ")) {
    if (char === "(") depth++;
    else if (char === ")" && --depth < 0) return true;
  }
  return false;
}

/**
 * Why the rule's filter must block Save / Submit, beyond the editor's other
 * client-side checks: it is not one expression, as found here or by the backend.
 * A Spark analysis failure (*analysis_error*) only warns, because slot types are
 * approximate; pending, unverified and unchecked results never block.
 */
export function ruleFilterBlockingReason(
  filter: string,
  analysis: RuleFilterAnalysis | null,
): "unbalanced_parentheses" | null {
  if (closesUnopenedParenthesis(filter)) return "unbalanced_parentheses";
  if (analysis?.status === "invalid" && (analysis as RowFilterValidationOut).reason === "unbalanced_parentheses") {
    return "unbalanced_parentheses";
  }
  return null;
}

/** Stable identity of what is analysed: the filter text and the slots it can name. */
export function ruleFilterAnalysisKey(filter: string, slots: Pick<RuleSlot, "name" | "family">[]): string {
  return JSON.stringify({ filter: filter.trim(), slots: slots.map((s) => ({ name: s.name, family: s.family })) });
}

/** Amber warning under the rule's filter when Spark could not analyse it; nothing otherwise. */
export function RuleFilterAnalysisWarning({ analysis }: { analysis: RuleFilterAnalysis | null }) {
  const { t } = useTranslation();
  if (analysis === null || analysis.status !== "invalid") return null;
  const result = analysis as RowFilterValidationOut;
  // Not one expression: a blocker the editor shows as an error (`ruleFilterBlockingReason`), not a warning.
  if (result.reason === "unbalanced_parentheses") return null;
  const message =
    result.reason === "unsafe_sql"
      ? t("monitoredTables.rowFilterUnsafe")
      : t("rulesRegistry.filterAnalysisWarning", { errorClass: result.error_class });
  const hint = rowFilterHintText(t, result.error_class, result.hint);
  return (
    <div role="status" className="text-[11px] text-amber-700 dark:text-amber-400 space-y-0.5">
      <p className="flex items-start gap-1">
        <AlertTriangle className="h-3 w-3 mt-0.5 shrink-0" aria-hidden />
        <span>{message}</span>
      </p>
      {hint && <p className="pl-4">{t("monitoredTables.rowFilterHint", { hint })}</p>}
    </div>
  );
}
