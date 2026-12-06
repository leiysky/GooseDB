import { ArrowDown, ArrowUp, Download, Play, Plus, Square, Trash2 } from "lucide-react";
import { useRef } from "react";
import type { EditorIssue } from "../lib/editorIssue";
import { fmtMs, statePillTone } from "../lib/format";
import type { CatalogView, JobRecord } from "../types";
import { ResultGrid } from "./ResultGrid";
import { SqlEditor, type SqlEditorHandle } from "./SqlEditor";

export interface NotebookCell {
  id: string;
  sql: string;
}

export interface NotebookCellState {
  running: boolean;
  job: JobRecord | null;
  runError: string | null;
  issue: EditorIssue | null;
  executedSql: string | null;
  ranAtMs: number | null;
}

export function defaultCellState(): NotebookCellState {
  return {
    running: false,
    job: null,
    runError: null,
    issue: null,
    executedSql: null,
    ranAtMs: null,
  };
}

function NotebookCellItem({
  cell,
  index,
  total,
  state,
  catalog,
  autoFocus,
  modKey,
  onChangeSql,
  onRun,
  onCancel,
  onMove,
  onDelete,
  onExportCsv,
  onToast,
}: {
  cell: NotebookCell;
  index: number;
  total: number;
  state: NotebookCellState;
  catalog: CatalogView | null;
  autoFocus: boolean;
  modKey: string;
  onChangeSql: (next: string) => void;
  onRun: () => void;
  onCancel: () => void;
  onMove: (delta: -1 | 1) => void;
  onDelete: () => void;
  onExportCsv: (jobId: number) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}) {
  const editorRef = useRef<SqlEditorHandle | null>(null);
  const lines = Math.max(3, Math.min(14, cell.sql.split("\n").length + (state.issue ? 2 : 1)));
  const editorHeight = Math.max(76, lines * 22 + 20);
  const stale = Boolean(state.executedSql !== null && cell.sql.trim() !== state.executedSql.trim());
  const succeeded = state.job?.state.toUpperCase() === "SUCCEEDED" && !state.running;

  return (
    <article className="nb-card notebook-cell" data-cell-index={index + 1}>
      <div className="notebook-cell-head">
        <span className="notebook-cell-label">Cell {index + 1}</span>
        <div className="flex items-center gap-1">
          {index > 0 && (
            <button className="icon-btn !h-6 !w-6" title="Move cell up" onClick={() => onMove(-1)}>
              <ArrowUp size={12} />
            </button>
          )}
          {index < total - 1 && (
            <button className="icon-btn !h-6 !w-6" title="Move cell down" onClick={() => onMove(1)}>
              <ArrowDown size={12} />
            </button>
          )}
          {total > 1 && (
            <button className="icon-btn !h-6 !w-6" title="Delete cell" onClick={onDelete}>
              <Trash2 size={12} />
            </button>
          )}
          {state.running ? (
            <button className="nb-btn nb-btn-danger nb-btn-sm" onClick={onCancel}>
              <Square size={10} fill="currentColor" />
              Cancel
            </button>
          ) : (
            <button
              className="nb-btn nb-btn-run nb-btn-sm"
              title={`Run Cell ${index + 1} (${modKey}+Enter)`}
              onClick={onRun}
            >
              <Play size={10} fill="currentColor" />
              Run
            </button>
          )}
        </div>
      </div>

      <div style={{ height: editorHeight }} className="overflow-hidden">
        <SqlEditor
          ref={editorRef}
          id={`sql-cell-${index + 1}`}
          autoFocus={autoFocus}
          value={cell.sql}
          issue={state.issue?.document === cell.sql ? state.issue : null}
          onChange={onChangeSql}
          onRun={onRun}
          catalog={catalog}
        />
      </div>

      {state.runError && (!state.issue || (state.issue.document === cell.sql && state.issue.from === null)) && (
        <details className="query-error">
          <summary>
            <span className="query-error-msg">{state.runError.split("\n")[0]}</span>
            <span className="query-error-toggle">Details</span>
          </summary>
          <pre>{state.runError}</pre>
        </details>
      )}

      {state.running && (
        <div className="notebook-cell-status">
          <span className="pill info">Running…</span>
        </div>
      )}

      {!state.running && state.job && state.job.state.toUpperCase() !== "SUCCEEDED" && (
        <div className="notebook-cell-status">
          <span className={`pill ${statePillTone(state.job.state)}`}>{state.job.state}</span>
          <span className="text-[12px]" style={{ color: "var(--err-text)" }}>
            {(state.runError ?? state.job.error ?? "Query failed").split("\n")[0]}
          </span>
        </div>
      )}

      {succeeded && state.job && (
        <div className="notebook-cell-result">
          <ResultGrid
            key={state.job.job_id}
            job={state.job}
            runTitle={`Cell ${index + 1}`}
            ranAtMs={state.ranAtMs}
            stale={stale}
            headerRight={
              <button
                className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                onClick={() => onExportCsv(state.job!.job_id)}
              >
                <Download size={11} />
                Export CSV
              </button>
            }
            toast={(msg) => onToast(msg)}
          />
        </div>
      )}

      {!state.running && !state.job && state.ranAtMs != null && !state.runError && (
        <div className="notebook-cell-status text-[12px]" style={{ color: "var(--ink-3)" }}>
          Completed · {fmtMs(0)}
        </div>
      )}
    </article>
  );
}

export function NotebookCellsView({
  cells,
  cellStates,
  focusCellId,
  catalog,
  modKey,
  onChangeCellSql,
  onRunCell,
  onCancelCell,
  onRunAllCells,
  onAddCell,
  onMoveCell,
  onDeleteCell,
  onExportCsv,
  onToast,
}: {
  cells: NotebookCell[];
  cellStates: Record<string, NotebookCellState>;
  focusCellId: string | null;
  catalog: CatalogView | null;
  modKey: string;
  onChangeCellSql: (cellId: string, next: string) => void;
  onRunCell: (cellId: string) => void;
  onCancelCell: (cellId: string) => void;
  onRunAllCells: () => void;
  onAddCell: () => void;
  onMoveCell: (cellId: string, delta: -1 | 1) => void;
  onDeleteCell: (cellId: string) => void;
  onExportCsv: (jobId: number) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}) {
  const anyRunning = cells.some((c) => cellStates[c.id]?.running);
  return (
    <div className="notebook-stack">
      {cells.map((cell, idx) => (
        <NotebookCellItem
          key={cell.id}
          cell={cell}
          index={idx}
          total={cells.length}
          state={cellStates[cell.id] ?? defaultCellState()}
          catalog={catalog}
          autoFocus={cell.id === focusCellId}
          modKey={modKey}
          onChangeSql={(next) => onChangeCellSql(cell.id, next)}
          onRun={() => onRunCell(cell.id)}
          onCancel={() => onCancelCell(cell.id)}
          onMove={(delta) => onMoveCell(cell.id, delta)}
          onDelete={() => onDeleteCell(cell.id)}
          onExportCsv={onExportCsv}
          onToast={onToast}
        />
      ))}
      <div className="notebook-footer">
        <button className="soft-btn soft-btn-outlined !h-7 !text-[12px]" onClick={onAddCell}>
          <Plus size={13} />
          Add cell
        </button>
        <button
          className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
          disabled={anyRunning}
          onClick={onRunAllCells}
        >
          <Play size={11} fill="currentColor" />
          Run all cells
        </button>
      </div>
    </div>
  );
}
