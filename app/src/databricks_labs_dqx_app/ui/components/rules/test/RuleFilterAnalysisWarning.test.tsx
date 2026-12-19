import { describe, expect, test } from "bun:test";
import i18next from "i18next";
import { I18nextProvider } from "react-i18next";
import { renderToStaticMarkup } from "react-dom/server";

import type { RowFilterValidationOut } from "@/lib/api";
import en from "@/lib/i18n/locales/en.json";
import {
  RuleFilterAnalysisWarning,
  ruleFilterAnalysisKey,
  ruleFilterBlocksSave,
  type RuleFilterAnalysis,
} from "../RuleFilterAnalysisWarning";

const testI18n = i18next.createInstance();
void testI18n.init({
  lng: "en",
  resources: { en: { translation: en } },
  interpolation: { escapeValue: false },
  initImmediate: false,
});

const QUOTED_UNIT: RowFilterValidationOut = {
  status: "invalid",
  reason: "analysis_error",
  error_class: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
  hint: "a date-part unit such as YEAR must be written without quotes",
  message: "Spark could not analyse the filter.",
};

function render(analysis: RuleFilterAnalysis | null): string {
  return renderToStaticMarkup(
    <I18nextProvider i18n={testI18n}>
      <RuleFilterAnalysisWarning analysis={analysis} />
    </I18nextProvider>,
  );
}

describe("RuleFilterAnalysisWarning", () => {
  test("an invalid filter renders an amber warning with the error class, the hint, and approximate types", () => {
    const html = render(QUOTED_UNIT);
    expect(html).toContain("text-amber-700");
    expect(html).toContain("INVALID_PARAMETER_VALUE.DATETIME_UNIT");
    expect(html).toContain("Hint: a date-part unit such as YEAR must be written without quotes");
    expect(html).toContain("may not run on the tables this rule is applied to");
    expect(html).not.toContain('role="alert"');
  });

  test("a valid, pending, unverified or unchecked filter renders nothing", () => {
    expect(render(null)).toBe("");
    expect(render({ status: "pending" })).toBe("");
    expect(render({ status: "unavailable" })).toBe("");
    expect(render({ status: "valid", message: "" })).toBe("");
    expect(render({ status: "unverified", reason: "unresolved_placeholder", message: "" })).toBe("");
  });
});

describe("ruleFilterBlocksSave", () => {
  test("a Spark-analysis warning keeps Save and Submit enabled", () => {
    expect(ruleFilterBlocksSave(null, QUOTED_UNIT)).toBe(false);
  });

  test("a client-side filter error still blocks", () => {
    expect(ruleFilterBlocksSave("prohibited SQL", null)).toBe(true);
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
