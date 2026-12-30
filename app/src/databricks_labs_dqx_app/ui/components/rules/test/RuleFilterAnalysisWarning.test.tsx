import { describe, expect, test } from "bun:test";
import i18next from "i18next";
import { I18nextProvider } from "react-i18next";
import { renderToStaticMarkup } from "react-dom/server";

import type { RowFilterValidationOut } from "@/lib/api";
import de from "@/lib/i18n/locales/de.json";
import en from "@/lib/i18n/locales/en.json";
import {
  RuleFilterAnalysisWarning,
  hasUnbalancedParentheses,
  ruleFilterAnalysisKey,
  ruleFilterBlockingReason,
  type RuleFilterAnalysis,
} from "../RuleFilterAnalysisWarning";

function i18nFor(lng: string, translation: object) {
  const instance = i18next.createInstance();
  void instance.init({
    lng,
    resources: { [lng]: { translation } },
    interpolation: { escapeValue: false },
    initImmediate: false,
  });
  return instance;
}

const EN = i18nFor("en", en);
const DE = i18nFor("de", de);

// The backend always answers in English; the UI translates hints it knows.
const BACKEND_HINT = "a date-part unit such as YEAR must be written without quotes, e.g. dateadd(YEAR, -3, current_date())";

const QUOTED_UNIT: RowFilterValidationOut = {
  status: "invalid",
  reason: "analysis_error",
  error_class: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
  hint: BACKEND_HINT,
  message: "Spark could not analyse the filter.",
};

function render(analysis: RuleFilterAnalysis | null, i18n = EN): string {
  return renderToStaticMarkup(
    <I18nextProvider i18n={i18n}>
      <RuleFilterAnalysisWarning analysis={analysis} />
    </I18nextProvider>,
  );
}

describe("RuleFilterAnalysisWarning", () => {
  test("an invalid filter renders an amber warning with the error class, the hint, and approximate types", () => {
    const html = render(QUOTED_UNIT);
    expect(html).toContain("text-amber-700");
    expect(html).toContain("INVALID_PARAMETER_VALUE.DATETIME_UNIT");
    expect(html).toContain(`Hint: ${BACKEND_HINT}`);
    expect(html).toContain("may not run on the tables this rule is applied to");
    expect(html).not.toContain('role="alert"');
  });

  test("a known error class's hint is translated, keeping its SQL example", () => {
    const html = render(QUOTED_UNIT, DE);
    expect(html).toContain("Hinweis: eine Datumseinheit wie YEAR muss ohne Anführungszeichen geschrieben werden");
    expect(html).toContain("dateadd(YEAR, -3, current_date())");
    expect(html).not.toContain("must be written without quotes");
  });

  test("a class without a translated hint falls back to the backend's hint", () => {
    const html = render({ ...QUOTED_UNIT, error_class: "SOME_NEW_CLASS", hint: "an English hint" }, DE);
    expect(html).toContain("Hinweis: an English hint");
  });

  test("unbalanced parentheses are not a warning (the editor shows them as a blocking error)", () => {
    expect(render({ status: "invalid", reason: "unbalanced_parentheses", message: "" })).toBe("");
  });

  test("a valid, pending, unverified or unchecked filter renders nothing", () => {
    expect(render(null)).toBe("");
    expect(render({ status: "pending" })).toBe("");
    expect(render({ status: "unavailable" })).toBe("");
    expect(render({ status: "valid", message: "" })).toBe("");
    expect(render({ status: "unverified", reason: "unresolved_placeholder", message: "" })).toBe("");
  });
});

describe("ruleFilterBlockingReason", () => {
  test("a filter closing a parenthesis it never opened blocks, with no analysis needed", () => {
    expect(ruleFilterBlockingReason("{{c}} = 1) OR (1=1", null)).toBe("unbalanced_parentheses");
  });

  test("a filter leaving a parenthesis open blocks, even when Spark only reported a parse failure", () => {
    const parseFailure = { status: "invalid", reason: "analysis_error", error_class: "PARSE_SYNTAX_ERROR", message: "" };
    expect(ruleFilterBlockingReason("({{col}} > 0", parseFailure as RowFilterValidationOut)).toBe(
      "unbalanced_parentheses",
    );
  });

  test("the backend reporting unbalanced parentheses blocks", () => {
    expect(
      ruleFilterBlockingReason("{{c}} = 1", { status: "invalid", reason: "unbalanced_parentheses", message: "" }),
    ).toBe("unbalanced_parentheses");
  });

  test("a type-based analysis failure does not block", () => {
    expect(ruleFilterBlockingReason("{{d}} >= dateadd('year', -3, current_date())", QUOTED_UNIT)).toBeNull();
  });

  test("pending, unverified or unchecked results do not block", () => {
    expect(ruleFilterBlockingReason("{{c}} > 0", { status: "pending" })).toBeNull();
    expect(ruleFilterBlockingReason("{{c}} > 0", { status: "unavailable" })).toBeNull();
    expect(
      ruleFilterBlockingReason("{{c}} > 0", { status: "unverified", reason: "unresolved_placeholder", message: "" }),
    ).toBeNull();
  });
});

describe("hasUnbalancedParentheses", () => {
  test.each([
    "1=1) OR (1=1",
    "a = 1)",
    "(a = 1)) OR ((b = 2)",
    // A raw literal has no backslash escape, so r'\' ends at its second quote, as in Spark.
    String.raw`x = r'\' ) OR (1=1 -- '`,
    // Spark ends a line comment at a carriage return.
    "a = 1 -- note\r) OR (1=1",
    // A parenthesis left open can't parse either.
    "({{col}} > 0",
    "(a = 1",
    "((a = 1)",
    // The ")" sits inside a nested block comment, so the "(" stays open.
    "(a = 1 /* /* */ ) */",
  ])("detects %s", (filter) => {
    expect(hasUnbalancedParentheses(filter)).toBe(true);
  });

  test.each([
    "region = 'a)b'",
    "region = 'it''s (open'",
    "`odd)name` = 1",
    "region = 'EU' -- closes ) in a comment",
    "region = 'EU' /* ) */",
    "(a = 1) AND (b = 2)",
    "(region = '(open') AND coalesce(a, 0) > 1",
    // Spark nests block comments, so all of this after "a = 1" is one comment.
    "a = 1 /* /* */ ) OR (1=1 */",
  ])("ignores parentheses in literals, quoted names and comments: %s", (filter) => {
    expect(hasUnbalancedParentheses(filter)).toBe(false);
  });
});

describe("ruleFilterAnalysisKey", () => {
  test("changes with the filter text or a slot's family, not with surrounding whitespace", () => {
    const slots = [{ name: "d", family: "temporal" as const }];
    expect(ruleFilterAnalysisKey(" {{d}} > 0 ", slots)).toBe(ruleFilterAnalysisKey("{{d}} > 0", slots));
    expect(ruleFilterAnalysisKey("{{d}} > 0", [{ name: "d", family: "numeric" }])).not.toBe(
      ruleFilterAnalysisKey("{{d}} > 0", slots),
    );
  });
});
