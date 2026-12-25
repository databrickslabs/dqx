import { describe, expect, test } from "bun:test";
import i18next from "i18next";
import { I18nextProvider } from "react-i18next";
import { renderToStaticMarkup } from "react-dom/server";

import { PredicateEditor, sqlColumnReference } from "../PredicateEditor";
import en from "@/lib/i18n/locales/en.json";

const testI18n = i18next.createInstance();
void testI18n.init({
  lng: "en",
  resources: { en: { translation: en } },
  interpolation: { escapeValue: false },
  initImmediate: false,
});

describe("PredicateEditor", () => {
  // Its editor themes are built while rendering: a selector CodeMirror rejects
  // (e.g. &dark outside a base theme) throws here and takes the editor down.
  test("renders with column and parameter placeholders", () => {
    const render = () =>
      renderToStaticMarkup(
        <I18nextProvider i18n={testI18n}>
          <PredicateEditor
            value="{{column_1}} IS NULL {{param_1}}"
            onChange={() => {}}
            declaredColumns={[{ name: "column_1", family: "any" }]}
            declaredParameters={[{ name: "param_1" }]}
          />
        </I18nextProvider>,
      );
    expect(render).not.toThrow();
  });

  test("renders a table-level filter with table columns and an accessible name", () => {
    const html = renderToStaticMarkup(
      <I18nextProvider i18n={testI18n}>
        <PredicateEditor
          value="ca_state = 'TX'"
          onChange={() => {}}
          declaredColumns={[]}
          tableColumns={[{ name: "ca_state", type: "STRING" }]}
          ariaLabel="Filter"
          autoHeight
        />
      </I18nextProvider>,
    );
    expect(html).toContain("cm-");
  });
});

describe("sqlColumnReference", () => {
  test("keeps a plain identifier bare", () => {
    expect(sqlColumnReference("ca_state")).toBe("ca_state");
  });

  test("backtick-quotes a name that isn't a plain identifier, doubling inner backticks", () => {
    expect(sqlColumnReference("order date")).toBe("`order date`");
    expect(sqlColumnReference("1st")).toBe("`1st`");
    expect(sqlColumnReference("a`b")).toBe("`a``b`");
  });
});
