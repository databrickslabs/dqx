import { useMemo } from "react";
import CodeMirror from "@uiw/react-codemirror";
import { sql } from "@codemirror/lang-sql";
import { linter, type Diagnostic } from "@codemirror/lint";
import { autocompletion, type CompletionContext } from "@codemirror/autocomplete";
import { EditorView, Decoration, ViewPlugin, type DecorationSet, type ViewUpdate } from "@codemirror/view";
import { RangeSetBuilder } from "@codemirror/state";
import { findRefRanges, findUnknownRefs } from "@/lib/columnRefs";
import { useTranslation } from "react-i18next";
import { useResolvedTheme } from "@/hooks/use-resolved-theme";

export type PredicateEditorDeclaredColumn = { name: string; family: string };
export type PredicateEditorDeclaredParameter = { name: string; type?: string };
/** A real column of the table a filter runs on (completed bare, not as a `{{slot}}`). */
export type PredicateEditorTableColumn = { name: string; type?: string };

const SIMPLE_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/;
const EMPTY_TABLE_COLUMNS: PredicateEditorTableColumn[] = [];

/** How a table column is written in SQL: bare when it's a plain identifier, otherwise backtick-quoted. */
export function sqlColumnReference(name: string): string {
  return SIMPLE_IDENTIFIER.test(name) ? name : `\`${name.replace(/`/g, "``")}\``;
}

type Props = {
  value: string;
  onChange: (value: string) => void;
  declaredColumns: PredicateEditorDeclaredColumn[];
  /** Apply-time `{{parameter}}` tokens — known refs, colored separately from columns. */
  declaredParameters?: PredicateEditorDeclaredParameter[];
  placeholder?: string;
  disabled?: boolean;
  /** When true, the editor starts one line tall and grows with its content
   * instead of being fixed at the default 132px. Used for the row-filter field
   * (a short WHERE clause) so it isn't a big empty box by default. */
  autoHeight?: boolean;
  /** The real columns of the table the predicate runs on (a table-level row
   * filter), offered as bare-name completions alongside the `{{slot}}` ones. */
  tableColumns?: PredicateEditorTableColumn[];
  /** Accessible name of the editable area; the editor is not a native input,
   * so a `<label htmlFor>` cannot name it. */
  ariaLabel?: string;
};

/**
 * Colours for {{column}} / {{parameter}} placeholders. A base theme, because only
 * base themes support the &light / &dark selectors (EditorView.theme throws on them).
 */
const placeholderTheme = EditorView.baseTheme({
  ".cm-dqx-column-ref": { color: "#2563eb", fontWeight: "600" },
  ".cm-dqx-param-ref": { color: "#b45309", fontWeight: "600" },
  "&dark .cm-dqx-column-ref": { color: "#60a5fa" },
  "&dark .cm-dqx-param-ref": { color: "#fbbf24" },
  // The SQL highlighter wraps the name inside a placeholder in its own token span,
  // and the dark theme colours identifiers (red), so only the braces took the
  // placeholder colour. The whole {{name}} keeps the mark's colour.
  ".cm-dqx-column-ref *, .cm-dqx-param-ref *": { color: "inherit" },
});

function placeholderHighlightPlugin(columnNames: Set<string>, paramNames: Set<string>) {
  const columnMark = Decoration.mark({ class: "cm-dqx-column-ref" });
  const paramMark = Decoration.mark({ class: "cm-dqx-param-ref" });
  return ViewPlugin.fromClass(
    class {
      decorations: DecorationSet;
      constructor(view: EditorView) {
        this.decorations = this.build(view);
      }
      update(update: ViewUpdate) {
        if (update.docChanged || update.viewportChanged) {
          this.decorations = this.build(update.view);
        }
      }
      build(view: EditorView) {
        const builder = new RangeSetBuilder<Decoration>();
        for (const ref of findRefRanges(view.state.doc.toString())) {
          if (paramNames.has(ref.name)) builder.add(ref.from, ref.to, paramMark);
          else if (columnNames.has(ref.name)) builder.add(ref.from, ref.to, columnMark);
        }
        return builder.finish();
      }
    },
    { decorations: (v) => v.decorations },
  );
}

/**
 * Real code editor for the SQL predicate field, ported from dqlake's
 * `PredicateEditor.tsx`. Provides SQL syntax highlighting, autocompletion of
 * the rule's declared `{{slot}}` references, and client-side squiggles for
 * unknown `{{ref}}`s. Unlike dqlake, there is no server-side `/api/lint`
 * endpoint in DQX, so linting here is purely client-side — the DDL/semicolon
 * guard (`validateSqlPredicate`) stays a separate check layered on top by the
 * caller.
 */
export function PredicateEditor({
  value,
  onChange,
  declaredColumns,
  declaredParameters = [],
  placeholder,
  disabled,
  autoHeight,
  tableColumns = EMPTY_TABLE_COLUMNS,
  ariaLabel,
}: Props) {
  const { t } = useTranslation();
  // Item 14: the editor was hard-locked to CodeMirror's default light theme
  // regardless of the app's own dark mode. `@uiw/react-codemirror` always
  // injects its own base theme (light by default) into the extension list
  // *after* the caller's own `extensions`, so passing `oneDark` as just
  // another entry in `extensions` loses to that internal default on the CSS
  // rules it duplicates (only the syntax-highlighting colors, added via
  // `syntaxHighlighting`, actually won). The `theme` prop is the sanctioned
  // way to swap the library's own base theme, tracked live so toggling the
  // app's theme switch restyles the editor immediately.
  const resolvedTheme = useResolvedTheme();
  const slotNames = useMemo(() => declaredColumns.map((c) => c.name), [declaredColumns]);
  const paramNames = useMemo(() => declaredParameters.map((p) => p.name), [declaredParameters]);
  const knownNames = useMemo(() => [...slotNames, ...paramNames], [slotNames, paramNames]);

  const unknownRefLinter = useMemo(
    () =>
      linter((view) => {
        const text = view.state.doc.toString();
        const diagnostics: Diagnostic[] = [];
        const unknown = new Set(findUnknownRefs(text, knownNames));
        for (const ref of findRefRanges(text)) {
          if (unknown.has(ref.name)) {
            diagnostics.push({
              from: ref.from,
              to: ref.to,
              severity: "error",
              message: t("rulesRegistry.unknownColumnReference", { name: ref.name }),
            });
          }
        }
        return diagnostics;
      }, { delay: 300 }),
    [knownNames, t],
  );

  const slotCompletion = useMemo(
    () =>
      autocompletion({
        override: [
          (context: CompletionContext) => {
            const before = context.matchBefore(/\{\{[a-zA-Z0-9_]*$/);
            if (!before) return null;
            const head = before.text.slice(2);
            const columnOpts = declaredColumns
              .filter((c) => c.name.startsWith(head))
              .map((c) => ({
                label: c.name,
                detail: c.family,
                apply: (view: EditorView, _completion: unknown, from: number, to: number) => {
                  const hasClosing = view.state.sliceDoc(to, to + 2) === "}}";
                  const insert = hasClosing ? c.name : `${c.name}}}`;
                  view.dispatch({
                    changes: { from, to, insert },
                    selection: { anchor: from + c.name.length + 2 },
                  });
                },
                type: "variable",
              }));
            const paramOpts = declaredParameters
              .filter((p) => p.name.startsWith(head))
              .map((p) => ({
                label: p.name,
                detail: p.type ?? "parameter",
                apply: (view: EditorView, _completion: unknown, from: number, to: number) => {
                  const hasClosing = view.state.sliceDoc(to, to + 2) === "}}";
                  const insert = hasClosing ? p.name : `${p.name}}}`;
                  view.dispatch({
                    changes: { from, to, insert },
                    selection: { anchor: from + p.name.length + 2 },
                  });
                },
                type: "constant",
              }));
            return {
              from: before.from + 2,
              options: [...columnOpts, ...paramOpts],
            };
          },
          (context: CompletionContext) => {
            if (tableColumns.length === 0) return null;
            // Inside a `{{...}}` placeholder the slot source above answers instead.
            if (context.matchBefore(/\{\{[a-zA-Z0-9_]*$/)) return null;
            const word = context.matchBefore(/[A-Za-z_][A-Za-z0-9_]*$/);
            if (!word && !context.explicit) return null;
            return {
              from: word?.from ?? context.pos,
              options: tableColumns.map((c) => ({
                label: c.name,
                detail: c.type,
                apply: sqlColumnReference(c.name),
                type: "property",
              })),
              validFor: /^[A-Za-z0-9_]*$/,
            };
          },
        ],
      }),
    [declaredColumns, declaredParameters, tableColumns],
  );

  const accessibleName = useMemo(
    () => (ariaLabel ? [EditorView.contentAttributes.of({ "aria-label": ariaLabel })] : []),
    [ariaLabel],
  );

  const fontSizeTheme = useMemo(
    () =>
      EditorView.theme({
        "&": { fontSize: "13px" },
        ".cm-content": { fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace" },
        // Fixed-height editors reserve a comfortable 132px min; auto-height
        // ones start at a single line and grow with their content.
        ".cm-scroller": { minHeight: autoHeight ? "auto" : "132px" },
      }),
    [autoHeight],
  );

  const highlight = useMemo(
    () => placeholderHighlightPlugin(new Set(slotNames), new Set(paramNames)),
    [slotNames, paramNames],
  );

  return (
    <CodeMirror
      value={value}
      onChange={onChange}
      editable={!disabled}
      // Auto-height: let CodeMirror size to its content (grows as lines are
      // added); otherwise pin the default 132px box.
      height={autoHeight ? undefined : "132px"}
      placeholder={placeholder}
      theme={resolvedTheme}
      extensions={[
        sql(),
        unknownRefLinter,
        slotCompletion,
        fontSizeTheme,
        placeholderTheme,
        highlight,
        EditorView.lineWrapping,
        ...accessibleName,
      ]}
      className="border rounded-md overflow-hidden"
      basicSetup={{ foldGutter: false }}
    />
  );
}
