import { describe, expect, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import i18next from "i18next";
import { I18nextProvider } from "react-i18next";
import { renderToStaticMarkup } from "react-dom/server";

import { RuleLogicBody } from "./RuleConfigCard";
import type { RegistryRuleOut } from "@/lib/api";
import en from "@/lib/i18n/locales/en.json";

const testI18n = i18next.createInstance();
void testI18n.init({
  lng: "en",
  resources: { en: { translation: en } },
  interpolation: { escapeValue: false },
  initImmediate: false,
});

// A low-code rule: "{{column_1}} is not null", scoped by the row filter
// "{{column_2}} is true". The filter is the only place {{column_2}} appears.
const lowcodeRule = {
  rule_id: "r1",
  mode: "lowcode",
  status: "approved",
  version: 1,
  polarity: "pass",
  author_kind: "human",
  definition: {
    body: {
      lowcode_ast: {
        rows: [{ kind: "row", combinator: null, column_ref: "column_1", operator: "is not null", value: null }],
        joins: [],
      },
      filter_ast: {
        rows: [{ kind: "row", combinator: null, column_ref: "column_2", operator: "is true", value: null }],
        joins: [],
      },
    },
    filter: "{{column_2}} = TRUE",
    slots: [
      { name: "column_1", family: "any", position: 0, cardinality: "one" },
      { name: "column_2", family: "any", position: 1, cardinality: "one" },
    ],
    parameters: [],
  },
  user_metadata: {},
  is_builtin: false,
  modified_since_publish: false,
  display_status: "approved",
} as unknown as RegistryRuleOut;

function render(rule: RegistryRuleOut): string {
  return renderToStaticMarkup(
    <QueryClientProvider client={new QueryClient()}>
      <I18nextProvider i18n={testI18n}>
        <RuleLogicBody registryRule={rule} />
      </I18nextProvider>
    </QueryClientProvider>,
  );
}

describe("RuleLogicBody (low-code)", () => {
  test("renders the condition but not a read-only row-filter builder", () => {
    const html = render(lowcodeRule);
    // Exactly one "If" row: the condition. The filter's builder row added a second.
    expect(html.match(/>If</g)?.length).toBe(1);
    // The rule's filter is shown by the Apply Rules Filter box instead; the
    // read-only builder row rendered an empty operator box for it.
    expect(html).not.toContain(`>${en.rulesRegistry.lowcodeFilterLabel}<`);
  });
});
