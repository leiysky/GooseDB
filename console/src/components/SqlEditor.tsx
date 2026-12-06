import { autocompletion, closeCompletion, type Completion, type CompletionContext } from "@codemirror/autocomplete";
import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { PostgreSQL, sql } from "@codemirror/lang-sql";
import { bracketMatching, HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { Compartment, EditorState } from "@codemirror/state";
import {
  EditorView,
  Decoration,
  WidgetType,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder,
} from "@codemirror/view";
import { tags } from "@lezer/highlight";
import { forwardRef, useEffect, useImperativeHandle, useRef } from "react";
import type { CatalogView } from "../types";

import type { EditorIssue } from "../lib/editorIssue";

class IssueWidget extends WidgetType {
  constructor(
    readonly summary: string,
    readonly message: string,
  ) {
    super();
  }
  eq(other: IssueWidget) {
    return this.summary === other.summary && this.message === other.message;
  }
  toDOM() {
    const details = document.createElement("details");
    details.className = "query-error";
    const summary = document.createElement("summary");
    const msg = document.createElement("span");
    msg.className = "query-error-msg";
    msg.textContent = this.summary;
    const toggle = document.createElement("span");
    toggle.className = "query-error-toggle";
    toggle.textContent = "Details";
    summary.append(msg, toggle);
    const full = document.createElement("pre");
    full.textContent = this.message;
    details.append(summary, full);
    return details;
  }
  ignoreEvent() {
    return true;
  }
}

export interface SqlEditorHandle {
  insertAtCursor: (text: string) => void;
  getSelection: () => { from: number; to: number };
  focus: () => void;
  jumpToLine: (lineNumber: number) => void;
}

interface SqlEditorProps {
  id?: string;
  autoFocus?: boolean;
  issue: EditorIssue | null;
  value: string;
  onChange: (next: string) => void;
  onRun: (forceAll?: boolean) => void;
  onSelectionChange?: (sel: { from: number; to: number }) => void;
  catalog: CatalogView | null;
}

const gooseHighlightStyle = HighlightStyle.define([
  { tag: [tags.keyword, tags.operatorKeyword, tags.controlKeyword], color: "var(--syn-kw)", fontWeight: "700" },
  { tag: [tags.function(tags.variableName), tags.standard(tags.name)], color: "var(--syn-fn)", fontWeight: "600" },
  { tag: [tags.string, tags.special(tags.string)], color: "var(--syn-str)" },
  { tag: [tags.number, tags.integer, tags.float, tags.bool], color: "var(--syn-num)", fontWeight: "600" },
  { tag: [tags.comment, tags.lineComment, tags.blockComment], color: "var(--syn-com)", fontStyle: "italic" },
  { tag: [tags.typeName], color: "var(--syn-op)", fontWeight: "600" },
]);

function buildSqlSchema(catalog: CatalogView | null): Record<string, string[]> {
  const schema: Record<string, string[]> = {};
  if (!catalog) return schema;
  for (const t of catalog.tables) {
    const fq = t.namespace && !t.name.includes(".") ? `${t.namespace}.${t.name}` : t.name;
    const cols = t.schema_fields.map((f) => f.name);
    schema[t.name] = cols;
    if (fq !== t.name) schema[fq] = cols;
  }
  for (const [cat, members] of Object.entries(catalog.catalogs || {})) {
    for (const m of members) {
      const fq = m.includes(".") ? m : `${cat}.${m}`;
      if (!schema[fq]) schema[fq] = [];
    }
  }
  return schema;
}

function buildSqlExtensions(catalog: CatalogView | null) {
  const catalogSource = PostgreSQL.language.data.of({
    autocomplete: (context: CompletionContext) => {
      if (!catalog || catalog.tables.length === 0) return null;
      const word = context.matchBefore(/[\w$]+/);
      if (!word && !context.explicit) return null;

      const docText = context.state.doc.toString();
      const beforeCursor = docText.slice(0, word?.from ?? context.pos);
      const afterTableKw = /\b(?:from|join)\s+$/i.test(beforeCursor);

      if (afterTableKw) {
        const seenTables = new Set<string>();
        const tableOptions: Completion[] = [];
        for (const t of catalog.tables) {
          const shortName = t.name.split(".").pop() ?? t.name;
          const fq = t.namespace && !t.name.includes(".") ? `${t.namespace}.${t.name}` : t.name;
          const label = t.namespace && t.namespace !== "main" && t.namespace !== "default" ? fq : shortName;
          const key = label.toLowerCase();
          if (seenTables.has(key)) continue;
          seenTables.add(key);
          const isSample = t.kind === "sample" || label.startsWith("sample.");
          tableOptions.push({
            label,
            detail: t.kind.toLowerCase(),
            type: "class",
            boost: isSample ? 70 : 95,
          });
        }
        return tableOptions.length
          ? { from: word?.from ?? context.pos, options: tableOptions, validFor: /^[\w$]*$/ }
          : null;
      }

      const referenced = new Set(
        Array.from(docText.matchAll(/\b(?:from|join)\s+"?([\w.]+)"?/gi), (m) => m[1].toLowerCase()),
      );
      const matchedTables = catalog.tables.filter((t) => {
        const nameLower = t.name.toLowerCase();
        const shortLower = (t.name.split(".").pop() ?? t.name).toLowerCase();
        const fqLower = (t.namespace && !t.name.includes(".") ? `${t.namespace}.${t.name}` : t.name).toLowerCase();
        return referenced.has(nameLower) || referenced.has(shortLower) || referenced.has(fqLower);
      });

      const options: Completion[] = [];
      const seen = new Set<string>();

      if (matchedTables.length > 0) {
        for (const t of matchedTables) {
          for (const f of t.schema_fields) {
            const key = f.name.toLowerCase();
            if (seen.has(key)) continue;
            seen.add(key);
            options.push({
              label: f.name,
              detail: f.data_type.toLowerCase(),
              type: "property",
              boost: 95,
            });
          }
        }
      } else {
        for (const t of catalog.tables) {
          const shortTable = t.name.split(".").pop() ?? t.name;
          const isSample = t.kind === "sample" || t.namespace?.startsWith("sample");
          for (const f of t.schema_fields) {
            const key = `${f.name.toLowerCase()}|${shortTable.toLowerCase()}`;
            if (seen.has(key)) continue;
            seen.add(key);
            options.push({
              label: f.name,
              detail: `${shortTable} · ${f.data_type.toLowerCase()}`,
              type: "property",
              boost: isSample ? 20 : 65,
            });
          }
        }
      }

      return options.length ? { from: word?.from ?? context.pos, options, validFor: /^[\w$]*$/ } : null;
    },
  });

  return [
    catalogSource,
    sql({
      dialect: PostgreSQL,
      upperCaseKeywords: true,
      schema: buildSqlSchema(catalog),
    }),
  ];
}

export const SqlEditor = forwardRef<SqlEditorHandle, SqlEditorProps>(function SqlEditor(
  { id = "sql-input", autoFocus = true, value, onChange, onRun, onSelectionChange, catalog, issue },
  ref,
) {
  const hostRef = useRef<HTMLDivElement | null>(null);
  const viewRef = useRef<EditorView | null>(null);
  const annotations = useRef(new Compartment());
  const sqlCompartmentRef = useRef(new Compartment());
  const onChangeRef = useRef(onChange);
  const onRunRef = useRef(onRun);
  const onSelectionChangeRef = useRef(onSelectionChange);

  onChangeRef.current = onChange;
  onRunRef.current = onRun;
  onSelectionChangeRef.current = onSelectionChange;

  useImperativeHandle(
    ref,
    () => ({
      insertAtCursor(text: string) {
        const view = viewRef.current;
        if (!view) return;
        const { from, to } = view.state.selection.main;
        view.dispatch({
          changes: { from, to, insert: text },
          selection: { anchor: from + text.length },
        });
        view.focus();
      },
      getSelection() {
        const view = viewRef.current;
        if (!view) return { from: 0, to: 0 };
        const { from, to } = view.state.selection.main;
        return { from, to };
      },
      focus() {
        viewRef.current?.focus();
      },
      jumpToLine(lineNumber: number) {
        const view = viewRef.current;
        if (!view) return;
        const clamped = Math.max(1, Math.min(lineNumber, view.state.doc.lines));
        const line = view.state.doc.line(clamped);
        view.dispatch({
          selection: { anchor: line.from },
          effects: EditorView.scrollIntoView(line.from, { y: "center" }),
        });
        view.focus();
      },
    }),
    [],
  );

  useEffect(() => {
    if (!hostRef.current) return;
    const runBinding = keymap.of([
      {
        key: "Mod-Enter",
        run: () => {
          if (viewRef.current) closeCompletion(viewRef.current);
          onRunRef.current(false);
          return true;
        },
      },
      {
        key: "Mod-Shift-Enter",
        run: () => {
          if (viewRef.current) closeCompletion(viewRef.current);
          onRunRef.current(true);
          return true;
        },
      },
    ]);

    const state = EditorState.create({
      doc: value,
      extensions: [
        annotations.current.of([]),
        lineNumbers(),
        highlightActiveLineGutter(),
        highlightActiveLine(),
        history(),
        bracketMatching(),
        autocompletion({ activateOnTyping: true }),
        syntaxHighlighting(gooseHighlightStyle),
        sqlCompartmentRef.current.of(buildSqlExtensions(catalog)),
        runBinding,
        keymap.of([...defaultKeymap, ...historyKeymap, indentWithTab]),
        placeholder("Write SQL... (Cmd/Ctrl+Enter runs selection or statement; Shift+Cmd/Ctrl+Enter runs all)"),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) {
            onChangeRef.current(update.state.doc.toString());
          }
          if (update.selectionSet || update.docChanged) {
            const { from, to } = update.state.selection.main;
            onSelectionChangeRef.current?.({ from, to });
          }
        }),
        EditorView.theme({
          "&": { height: "100%" },
          ".cm-scroller": { overflow: "auto", lineHeight: "1.65" },
          ".cm-content": { padding: "12px 0" },
          ".cm-line": { padding: "0 14px" },
        }),
      ],
    });

    const view = new EditorView({ state, parent: hostRef.current });
    viewRef.current = view;
    if (autoFocus) view.focus();
    onSelectionChangeRef.current?.({ from: 0, to: 0 });
    return () => {
      view.destroy();
      viewRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Keep external programmatic SQL changes in sync without clobbering user typing.
  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const current = view.state.doc.toString();
    if (current !== value) {
      view.dispatch({
        changes: { from: 0, to: current.length, insert: value },
      });
    }
  }, [value]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const marks = [];
    if (issue && issue.from !== null && issue.to !== null && view.state.doc.toString() === issue.document) {
      if (issue.from < issue.to) {
        marks.push(Decoration.mark({ class: "sql-error-span" }).range(issue.from, issue.to));
      }
      if (issue.relatedFrom !== null && issue.relatedTo !== null && issue.relatedFrom < issue.relatedTo) {
        marks.push(Decoration.mark({ class: "sql-error-related" }).range(issue.relatedFrom, issue.relatedTo));
      }
      const end = view.state.doc.lineAt(issue.from).to;
      marks.push(
        Decoration.widget({ widget: new IssueWidget(issue.summary, issue.message), block: true, side: 1 }).range(end),
      );
    }
    view.dispatch({
      effects: annotations.current.reconfigure(EditorView.decorations.of(Decoration.set(marks, true))),
    });
    if (issue?.from != null && marks.length) {
      view.dispatch({ effects: EditorView.scrollIntoView(issue.from) });
    }
  }, [issue]);

  // Refresh autocomplete schema whenever catalog updates.
  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    view.dispatch({
      effects: sqlCompartmentRef.current.reconfigure(buildSqlExtensions(catalog)),
    });
  }, [catalog]);

  return <div ref={hostRef} id={id} className="h-full w-full overflow-hidden" />;
});
