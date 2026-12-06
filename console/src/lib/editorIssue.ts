import type { SqlLocation } from "../types";

export interface EditorIssue {
  document: string;
  from: number | null;
  to: number | null;
  relatedFrom: number | null;
  relatedTo: number | null;
  summary: string;
  message: string;
}

function decodeSpan(
  bytes: Uint8Array,
  decoder: TextDecoder,
  start: number,
  prefix: number,
  docLength: number,
  range?: { start: number; end: number } | null,
): { from: number; to: number } | null {
  if (start < 0 || !range || range.start < prefix || range.end < range.start || range.end > bytes.length) {
    return null;
  }
  try {
    const from = start + decoder.decode(bytes.subarray(prefix, range.start)).length;
    const to = from + decoder.decode(bytes.subarray(range.start, range.end)).length;
    if (to <= docLength) return { from, to };
  } catch {
    /* A span splitting a UTF-8 sequence has no reliable editor location. */
  }
  return null;
}

function editorLineCol(doc: string, offset: number): { line: number; col: number } {
  let line = 1;
  let lineStart = 0;
  for (let i = 0; i < offset && i < doc.length; i += 1) {
    if (doc[i] === "\n") {
      line += 1;
      lineStart = i + 1;
    }
  }
  return { line, col: offset - lineStart + 1 };
}

// Coordinator locations use UTF-8 bytes. CodeMirror uses UTF-16 offsets.
export function makeEditorIssue(
  document: string,
  submitted: string,
  start: number,
  prefix: number,
  message: string,
  location?: SqlLocation | null,
): EditorIssue {
  const firstLine = message.split("\n")[0];
  const base: EditorIssue = {
    document,
    from: null,
    to: null,
    relatedFrom: null,
    relatedTo: null,
    summary: firstLine,
    message,
  };
  if (start < 0 || !location?.primary) return base;

  const bytes = new TextEncoder().encode(submitted);
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const primary = decodeSpan(bytes, decoder, start, prefix, document.length, location.primary);
  if (!primary) return base;

  const related = decodeSpan(bytes, decoder, start, prefix, document.length, location.related);
  const { line, col } = editorLineCol(document, primary.from);
  const summary = firstLine.replace(/\bat line \d+, column \d+\b/, `at line ${line}, column ${col}`);

  return {
    ...base,
    from: primary.from,
    to: primary.to,
    relatedFrom: related?.from ?? null,
    relatedTo: related?.to ?? null,
    summary,
  };
}
