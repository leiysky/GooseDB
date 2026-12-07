import { BarChart2 } from "lucide-react";
import { useEffect, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { api } from "../api";
import { fmtMs, fmtNum, formatCell } from "../lib/format";
import { rowsToMarkdown, rowsToTsv } from "../lib/sql";
import type { JobRecord } from "../types";
import { ColumnStatsPanel } from "./ColumnStatsPanel";

const ROW_HEIGHT = 28;
const PAGE = 256;
const OVERSCAN = 6;
// Leave generous headroom below browser layout limits for a single CSS box.
const MAX_HEIGHT = 8_000_000;

interface TypeMeta {
  glyph: string;
  label: string;
  numeric: boolean;
}

function columnTypeMeta(rawType: string): TypeMeta {
  const label = rawType.toLowerCase();
  if (/^(u?int|bigint|smallint|tinyint|hugeint|float|double|real|decimal|numeric)/.test(label)) {
    return { glyph: "123", label, numeric: true };
  }
  if (/^(utf8|string|varchar|char|text|largeutf8)/.test(label)) {
    return { glyph: "Aa", label, numeric: false };
  }
  if (/^bool/.test(label)) {
    return { glyph: "T/F", label, numeric: false };
  }
  if (/^(date|time|timestamp|interval|duration)/.test(label)) {
    return { glyph: "◷", label, numeric: false };
  }
  if (/^(struct|list|map|json|array|union)/.test(label)) {
    return { glyph: "{}", label, numeric: false };
  }
  return { glyph: "·", label, numeric: false };
}

function formatRunClock(ms?: number | null): string | null {
  if (!ms || !Number.isFinite(ms)) return null;
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return null;
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  return `${hh}:${mm}`;
}

export function ResultGrid({
  job,
  runTitle,
  ranAtMs,
  stale = false,
  stackedHeaders = false,
  headerLeft,
  headerRight,
  toast,
}: {
  job: JobRecord;
  runTitle?: string;
  ranAtMs?: number | null;
  stale?: boolean;
  stackedHeaders?: boolean;
  headerLeft?: ReactNode;
  headerRight?: ReactNode;
  toast: (message: string) => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const theadRef = useRef<HTMLTableSectionElement>(null);
  const [top, setTop] = useState(0);
  const [height, setHeight] = useState(400);
  const [headerHeight, setHeaderHeight] = useState(ROW_HEIGHT);
  const [hScroll, setHScroll] = useState({ canLeft: false, canRight: false, overflows: false });
  const [page, setPage] = useState<{ offset: number; rows: unknown[][] } | null>(null);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const [inspect, setInspect] = useState<number | null>(null);
  const [showColumns, setShowColumns] = useState(false);
  const [filter, setFilter] = useState("");
  const [sort, setSort] = useState<{ index: number; descending: boolean } | null>(null);
  const [cell, setCell] = useState<{ index: number; name: string; text: string } | null>(null);

  const syncHScroll = (el: HTMLDivElement) => {
    const maxLeft = Math.max(0, el.scrollWidth - el.clientWidth);
    const overflows = maxLeft > 4;
    const canLeft = overflows && el.scrollLeft > 4;
    const canRight = overflows && el.scrollLeft < maxLeft - 4;
    setHScroll((prev) =>
      prev.canLeft === canLeft && prev.canRight === canRight && prev.overflows === overflows
        ? prev
        : { canLeft, canRight, overflows },
    );
  };

  useLayoutEffect(() => {
    const el = host.current;
    if (!el) return;
    const measure = () => {
      setHeight(el.clientHeight || 400);
      const th = theadRef.current?.offsetHeight;
      if (th && th > 0) setHeaderHeight(th);
      syncHScroll(el);
    };
    measure();
    const observe = new ResizeObserver(measure);
    observe.observe(el);
    const tableEl = el.querySelector("table");
    if (tableEl) observe.observe(tableEl);
    return () => observe.disconnect();
  }, [inspect, stackedHeaders, showColumns, job.job_id, job.schema.length, page]);

  const total = job.total_rows;
  const bodyHeight = Math.max(ROW_HEIGHT, height - headerHeight);
  const totalHeight = total * ROW_HEIGHT;
  const realContentHeight = Math.min(totalHeight, MAX_HEIGHT);
  const virtualMaxScroll = Math.max(0, totalHeight - bodyHeight);
  const realMaxScroll = Math.max(0, realContentHeight - bodyHeight);
  const clampedTop = Math.max(0, Math.min(top, realMaxScroll));
  const ratio = realMaxScroll > 0 ? clampedTop / realMaxScroll : 0;
  const virtualTop = ratio * virtualMaxScroll;

  const first = total > 0 ? Math.min(total - 1, Math.floor(virtualTop / ROW_HEIGHT)) : 0;
  const subRowOffset = virtualTop - first * ROW_HEIGHT;
  const lastVisible = total > 0 ? Math.min(total - 1, Math.floor((virtualTop + bodyHeight - 1) / ROW_HEIGHT)) : -1;
  const visibleCount = Math.max(1, lastVisible - first + 1);

  const start = Math.max(0, first - OVERSCAN);
  const end = Math.min(total, lastVisible + 1 + OVERSCAN);
  const offset = inspect ?? Math.floor(start / PAGE) * PAGE;
  const count = Math.min(total - offset, Math.max(PAGE * 2 + visibleCount, end - offset));

  useEffect(() => {
    if (count <= 0) return;
    const controller = new AbortController();
    setError("");
    api.jobResultRows(job.job_id, offset, count, controller.signal).then((data) => {
      if (!controller.signal.aborted) setPage({ offset, rows: data.rows });
    }).catch((err) => {
      if (!controller.signal.aborted) setError(String(err.message ?? err));
    });
    return () => controller.abort();
  }, [job.job_id, count, offset, retry]);

  const ready = page !== null && page.offset === offset;
  const colMeta = useMemo(() => job.schema.map((col) => columnTypeMeta(col.data_type)), [job.schema]);

  const sample = useMemo(() => {
    if (!page) return [];
    let rows = page.rows.map((row, index) => ({ row, index: page.offset + index }));
    if (inspect !== null) {
      if (filter) {
        const needle = filter.toLowerCase();
        rows = rows.filter(({ row }) => row.some((v) => formatCell(v).text.toLowerCase().includes(needle)));
      }
      if (sort) {
        rows.sort((a, b) => {
          const x = a.row[sort.index];
          const y = b.row[sort.index];
          if (x == null || y == null) return x == null ? Number(y != null) : -1;
          const comparison =
            typeof x === "number" && typeof y === "number"
              ? x - y
              : String(x).localeCompare(String(y), undefined, { numeric: true });
          return sort.descending ? -comparison : comparison;
        });
      }
    }
    return rows;
  }, [page, inspect, filter, sort]);

  const shown = useMemo(() => {
    if (inspect !== null) return sample;
    if (!page) return [];
    const sliceStart = Math.max(0, start - page.offset);
    const sliceEnd = Math.min(page.rows.length, Math.max(sliceStart, end - page.offset));
    return sample.slice(sliceStart, sliceEnd);
  }, [inspect, sample, page, start, end]);

  const renderedFirstIndex = shown.length > 0 ? shown[0].index : start;
  const before =
    inspect !== null
      ? 0
      : Math.max(0, Math.round(clampedTop - subRowOffset + (renderedFirstIndex - first) * ROW_HEIGHT));
  const after =
    inspect !== null
      ? 0
      : Math.max(0, Math.round(realContentHeight - before - shown.length * ROW_HEIGHT));

  const copy = (kind: "markdown" | "tsv") => {
    const serialize = kind === "tsv" ? rowsToTsv : rowsToMarkdown;
    navigator.clipboard.writeText(serialize(job.schema, sample.map((r) => r.row))).then(
      () => toast("Copied inspected rows"),
      () => toast("Copy unavailable"),
    );
  };

  const displayFirst = total > 0 ? Math.min(total, first + (subRowOffset > ROW_HEIGHT * 0.65 && first < lastVisible ? 2 : 1)) : 0;
  const displayLast = total > 0 ? Math.min(total, lastVisible + 1) : 0;
  const clock = formatRunClock(job.finished_at_ms ?? job.started_at_ms ?? ranAtMs);
  const runPrefix = [runTitle, clock ? `Ran ${clock}` : null].filter(Boolean).join(" · ");

  return (
    <div className={`result-workspace${stale ? " result-stale" : ""}`}>
      <div className="result-summary">
        <div className="result-summary-left">
          {headerLeft}
          <span className="result-summary-main" role="status">
            {runPrefix && <span className="result-run-origin">{runPrefix} · </span>}
            {error
              ? "Could not load rows"
              : !total
                ? "0 rows"
                : !ready && shown.length === 0
                  ? "Loading rows…"
                  : inspect !== null && page
                    ? `Inspecting rows ${fmtNum(offset + 1)}–${fmtNum(offset + page.rows.length)} of ${fmtNum(total)}`
                    : `Rows ${fmtNum(displayFirst)}–${fmtNum(displayLast)} of ${fmtNum(total)}`}
            {" · "}
            {fmtMs(job.wall_ms)}
            {stale && <span className="pill warn ml-2">Outdated · SQL edited</span>}
          </span>
        </div>
        <div className="result-summary-right">
          {total > 0 && job.schema.length > 0 && (
            <button
              className={`soft-btn result-inspect-btn${showColumns ? " result-btn-active" : ""}`}
              aria-pressed={showColumns}
              onClick={() => setShowColumns((v) => !v)}
            >
              <BarChart2 size={12} />
              Columns
            </button>
          )}
          {total > 0 && (
            <button
              className={`soft-btn result-inspect-btn${inspect !== null ? " result-btn-active" : ""}`}
              onClick={() => {
                const nextInspect = inspect === null ? offset : null;
                setInspect(nextInspect);
                setFilter("");
                setSort(null);
                setCell(null);
                if (host.current) {
                  host.current.scrollTop =
                    nextInspect !== null
                      ? 0
                      : virtualMaxScroll > 0
                        ? ((offset * ROW_HEIGHT) / virtualMaxScroll) * realMaxScroll
                        : 0;
                }
              }}
            >
              {inspect === null ? "Inspect rows" : "Back to all rows"}
            </button>
          )}
          {headerRight}
        </div>
      </div>
      {inspect !== null && (
        <div className="result-tools">
          <input
            className="nb-input"
            style={{ maxWidth: 260, height: 26, fontSize: 12 }}
            aria-label="Filter inspected rows"
            placeholder="Filter inspected rows..."
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
          <button className="soft-btn !h-6 !text-[11.5px]" onClick={() => copy("markdown")}>
            Copy Markdown
          </button>
          <button className="soft-btn !h-6 !text-[11.5px]" onClick={() => copy("tsv")}>
            Copy TSV
          </button>
        </div>
      )}
      {error && (
        <div className="query-error" role="alert">
          {error}{" "}
          <button className="underline" onClick={() => setRetry((n) => n + 1)}>
            Retry
          </button>
        </div>
      )}
      {hScroll.overflows && (
        <div className="result-hscroll-cue" data-testid="result-hscroll-cue">
          <span className="result-hscroll-count">{fmtNum(job.schema.length)} columns</span>
          <button
            type="button"
            className="result-hscroll-btn"
            onClick={() => {
              const el = host.current;
              if (!el) return;
              const step = Math.max(180, Math.round(el.clientWidth * 0.65));
              const delta = hScroll.canRight ? step : -el.scrollLeft;
              el.scrollBy({ left: delta, behavior: "smooth" });
            }}
          >
            {hScroll.canRight ? "Scroll horizontally →" : "← Back to first column"}
          </button>
        </div>
      )}
      <div className="result-body">
        <div className="result-scroll-wrap">
          <div
            className="result-scroll"
            ref={host}
            tabIndex={0}
            aria-label="Result rows"
            onScroll={(e) => {
              setTop(e.currentTarget.scrollTop);
              syncHScroll(e.currentTarget);
            }}
          >
            <table className={`result-grid${stackedHeaders ? " result-grid-stacked" : ""}`}>
              <thead ref={theadRef}>
                <tr>
                  <th className="row-num-col">#</th>
                  {job.schema.map((col, i) => {
                    const meta = colMeta[i];
                    const nameNode =
                      inspect === null ? (
                        <span className="col-name">{col.name}</span>
                      ) : (
                        <button
                          className="col-name underline decoration-dotted underline-offset-2"
                          title="Sort inspected rows"
                          onClick={() =>
                            setSort((previous) =>
                              previous?.index === i && previous.descending
                                ? null
                                : { index: i, descending: previous?.index === i },
                            )
                          }
                        >
                          {col.name}
                          {sort?.index === i ? (sort.descending ? " ↓" : " ↑") : ""}
                        </button>
                      );
                    return (
                      <th key={i} className={meta.numeric ? "numeric" : ""} title={`${col.name} (${col.data_type})`}>
                        {stackedHeaders ? (
                          <span className="col-head col-head-stacked">
                            <span className="col-head-top">{nameNode}</span>
                            <span className="col-head-meta">
                              <span className="col-type-icon" aria-hidden="true">
                                {meta.glyph}
                              </span>
                              <small>{meta.label}</small>
                            </span>
                          </span>
                        ) : (
                          <span className="col-head">
                            <span className="col-type-icon" aria-hidden="true">
                              {meta.glyph}
                            </span>
                            {nameNode}
                            <small>{meta.label}</small>
                          </span>
                        )}
                      </th>
                    );
                  })}
                </tr>
              </thead>
              <tbody>
                {before > 0 && (
                  <tr aria-hidden="true">
                    <td className="spacer" colSpan={job.schema.length + 1} style={{ height: before }} />
                  </tr>
                )}
                {shown.map(({ row, index }) => (
                  <tr key={index} data-row={index + 1}>
                    <th scope="row" className="row-num-col">
                      {fmtNum(index + 1)}
                    </th>
                    {row.map((value, i) => {
                      const f = formatCell(value);
                      return (
                        <td
                          key={i}
                          className={f.kind === "num" ? "numeric" : ""}
                          onClick={() => setCell({ index, name: job.schema[i].name, text: f.text })}
                          onDoubleClick={() =>
                            navigator.clipboard.writeText(f.text).catch(() => toast("Copy unavailable"))
                          }
                        >
                          {f.text}
                        </td>
                      );
                    })}
                  </tr>
                ))}
                {after > 0 && (
                  <tr aria-hidden="true">
                    <td className="spacer" colSpan={job.schema.length + 1} style={{ height: after }} />
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          {hScroll.canLeft && <div className="result-scroll-fade result-scroll-fade-left" aria-hidden="true" />}
          {hScroll.canRight && <div className="result-scroll-fade result-scroll-fade-right" aria-hidden="true" />}
        </div>
        {showColumns && (
          <ColumnStatsPanel
            jobId={job.job_id}
            schema={job.schema}
            rows={sample.map((r) => r.row)}
            offset={page?.offset ?? 0}
            totalRows={total}
            onClose={() => setShowColumns(false)}
          />
        )}
      </div>
      {cell && (
        <aside className="cell-value">
          <strong>
            {cell.name} · row {fmtNum(cell.index + 1)}
          </strong>
          <button onClick={() => setCell(null)}>Close</button>
          <pre>{cell.text}</pre>
        </aside>
      )}
    </div>
  );
}
