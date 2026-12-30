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

// String literals, quoted identifiers and line comments, whose parentheses are not
// SQL structure. Mirrors the backend's `has_unbalanced_parentheses` scan, including
// Spark's raw literals (r'...', no backslash escape) and \r ending a line comment.
// Block comments are matched by hand in `sqlStructure`, because Spark nests them.
const SQL_LITERAL_OR_LINE_COMMENT =
  /--(?:\\\n|[^\r\n])*|(?<![A-Za-z0-9_])[rR]'[^']*'|(?<![A-Za-z0-9_])[rR]"[^"]*"|'(?:[^'\\]|''|\\.)*'|"(?:[^"\\]|""|\\.)*"|`(?:[^`]|``)*`/y;

/**
 * *text* with its literals, quoted identifiers and comments blanked out, read as
 * Spark lexes it: a block comment nests, and one left open runs to the end.
 */
function sqlStructure(text: string): string {
  let out = "";
  let i = 0;
  while (i < text.length) {
    if (text.startsWith("/*", i)) {
      let depth = 1;
      i += 2;
      while (i < text.length && depth > 0) {
        if (text.startsWith("/*", i)) {
          depth++;
          i += 2;
        } else if (text.startsWith("*/", i)) {
          depth--;
          i += 2;
        } else i++;
      }
      out += " ";
      continue;
    }
    SQL_LITERAL_OR_LINE_COMMENT.lastIndex = i;
    const match = SQL_LITERAL_OR_LINE_COMMENT.exec(text);
    if (match) {
      out += " ";
      i += match[0].length;
      continue;
    }
    out += text[i];
    i++;
  }
  return out;
}

/**
 * Whether *filter*'s parentheses don't pair up: one closed that was never opened
 * (e.g. `1=1) OR (1=1`) or one left open (e.g. `(a > 0`). The task runner parses a
 * filter as one expression, so such a filter always fails its run. Parentheses in
 * literals, quoted identifiers and comments are ignored.
 */
export function hasUnbalancedParentheses(filter: string): boolean {
  let depth = 0;
  for (const char of sqlStructure(filter)) {
    if (char === "(") depth++;
    else if (char === ")" && --depth < 0) return true;
  }
  return depth !== 0;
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
  if (hasUnbalancedParentheses(filter)) return "unbalanced_parentheses";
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
