import { describe, expect, test } from "bun:test";
import i18next from "i18next";
import { I18nextProvider } from "react-i18next";
import { renderToStaticMarkup } from "react-dom/server";

import { PredicateEditor } from "../PredicateEditor";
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
});
