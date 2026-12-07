import {
  AlertTriangle,
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  BarChart2,
  Filter,
  Loader2,
  RotateCcw,
  X,
} from "lucide-react";
import { Fragment, useEffect, useLayoutEffect, useMemo, useRef, useState, type FormEvent, type ReactNode } from "react";
import { api, ApiError } from "../api";
import { fmtMs, fmtNum, formatCell, isNumericDataType } from "../lib/format";
import { rowsToMarkdown, rowsToTsv } from "../lib/sql";
import type {
  FieldDto,
  JobRecord,
  ResultFilterOp,
  ResultFilterSpec,
  ResultSortDirection,
  ResultViewQuery,
} from "../types";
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

interface ActiveFilter {
  id: string;
  columnIndex: number;
  op: ResultFilterOp;
  value: string;
}

interface ActiveSort {
  index: number;
  direction: ResultSortDirection;
}

const FILTER_OPS: { value: ResultFilterOp; label: string; unary?: boolean }[] = [
  { value: "eq", label: "=" },
  { value: "neq", label: "!=" },
  { value: "contains", label: "contains" },
  { value: "gt", label: ">" },
  { value: "gte", label: ">=" },
  { value: "lt", label: "<" },
  { value: "lte", label: "<=" },
  { value: "is_null", label: "is null", unary: true },
  { value: "is_not_null", label: "is not null", unary: true },
];

function opLabel(op: ResultFilterOp): string {
  return FILTER_OPS.find((item) => item.value === op)?.label ?? op;
}

function isUnaryOp(op: ResultFilterOp): boolean {
  return op === "is_null" || op === "is_not_null";
}

function columnTypeMeta(rawType: string): TypeMeta {
  const label = rawType.toLowerCase();
  if (isNumericDataType(rawType)) {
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

function compareClientValues(a: unknown, b: unknown, numeric: boolean): number {
  if (numeric) {
    const na = typeof a === "number" ? a : Number(a);
    const nb = typeof b === "number" ? b : Number(b);
    if (Number.isFinite(na) && Number.isFinite(nb)) {
      return na - nb;
    }
  }
  return String(a).localeCompare(String(b), undefined, { numeric: true });
}

function matchesClientFilter(val: unknown, filter: ActiveFilter, col: FieldDto | undefined): boolean {
  if (filter.op === "is_null") return val === null || val === undefined;
  if (filter.op === "is_not_null") return val !== null && val !== undefined;
  if (val === null || val === undefined) return false;
  const text = formatCell(val).text;
  if (filter.op === "contains") {
    return text.toLowerCase().includes(filter.value.toLowerCase());
  }
  const numeric = col ? columnTypeMeta(col.data_type).numeric : typeof val === "number";
  let cmp: number;
  if (numeric) {
    const lhs = typeof val === "number" ? val : Number(val);
    const rhs = Number(filter.value.trim());
    if (!Number.isFinite(lhs) || !Number.isFinite(rhs)) return false;
    cmp = lhs - rhs;
  } else {
    cmp = text.localeCompare(filter.value);
  }
  switch (filter.op) {
    case "eq":
      return cmp === 0;
    case "neq":
      return cmp !== 0;
    case "gt":
      return cmp > 0;
    case "gte":
      return cmp >= 0;
    case "lt":
      return cmp < 0;
    case "lte":
      return cmp <= 0;
    default:
      return false;
  }
}

export function ResultGrid({
  job,
  runTitle,
  ranAtMs,
  stale = false,
  stackedHeaders = false,
  headerLeft,
  headerRight,
  onViewChange,
  toast,
}: {
  job: JobRecord;
  runTitle?: string;
  ranAtMs?: number | null;
  stale?: boolean;
  stackedHeaders?: boolean;
  headerLeft?: ReactNode;
  headerRight?: ReactNode;
  onViewChange?: (view: ResultViewQuery | null) => void;
  toast: (message: string) => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const theadRef = useRef<HTMLTableSectionElement>(null);
  const valueInputRef = useRef<HTMLInputElement>(null);
  const filterSeqRef = useRef(1);

  const [top, setTop] = useState(0);
  const [height, setHeight] = useState(400);
  const [headerHeight, setHeaderHeight] = useState(ROW_HEIGHT);
  const [hScroll, setHScroll] = useState({ canLeft: false, canRight: false, overflows: false });
  const [page, setPage] = useState<{ key: string; offset: number; rows: unknown[][] } | null>(null);
  const [error, setError] = useState("");
  const [viewErrorState, setViewErrorState] = useState<{ key: string; message: string } | null>(null);
  const [loading, setLoading] = useState(false);
  const [retry, setRetry] = useState(0);
  const [inspect, setInspect] = useState<number | null>(null);
  const [showColumns, setShowColumns] = useState(false);
  const [inspectFilter, setInspectFilter] = useState("");
  const [inspectSort, setInspectSort] = useState<{ index: number; descending: boolean } | null>(null);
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

  // Full-result server-side sort & filter state (always derived from original job.job_id)
  const [serverSort, setServerSort] = useState<ActiveSort | null>(null);
  const [activeFilters, setActiveFilters] = useState<ActiveFilter[]>([]);
  const [draftCol, setDraftCol] = useState(0);
  const [draftOp, setDraftOp] = useState<ResultFilterOp>("eq");
  const [draftValue, setDraftValue] = useState("");
  const [viewTotal, setViewTotal] = useState<number | null>(null);
  const [clientFallback, setClientFallback] = useState(false);

  // Reset derived view whenever the source job changes.
  useEffect(() => {
    setServerSort(null);
    setActiveFilters([]);
    setDraftCol(0);
    setDraftOp("eq");
    setDraftValue("");
    setViewTotal(null);
    setViewErrorState(null);
    setClientFallback(false);
    setInspect(null);
    setInspectFilter("");
    setInspectSort(null);
    setCell(null);
    setTop(0);
    setPage(null);
    if (host.current) host.current.scrollTop = 0;
  }, [job.job_id]);

  const filterSpecs = useMemo<ResultFilterSpec[]>(
    () =>
      activeFilters.map((f) => ({
        column_index: f.columnIndex,
        column: job.schema[f.columnIndex]?.name,
        op: f.op,
        value: isUnaryOp(f.op) ? undefined : f.value,
      })),
    [activeFilters, job.schema],
  );

  const activeView = useMemo<ResultViewQuery | null>(() => {
    if (!serverSort && filterSpecs.length === 0) return null;
    return {
      sort: serverSort
        ? {
            column_index: serverSort.index,
            column: job.schema[serverSort.index]?.name,
            direction: serverSort.direction,
          }
        : null,
      filters: filterSpecs,
    };
  }, [serverSort, filterSpecs, job.schema]);

  const hasServerView = activeView !== null;
  const viewKey = useMemo(() => (activeView ? JSON.stringify(activeView) : "base"), [activeView]);
  const viewError = viewErrorState && viewErrorState.key === viewKey ? viewErrorState.message : "";

  // Keep parent informed so Export downloads the active sorted/filtered full result.
  useEffect(() => {
    onViewChange?.(clientFallback || viewError ? null : activeView);
  }, [activeView, clientFallback, viewError, onViewChange]);

  useEffect(() => {
    return () => onViewChange?.(null);
  }, [onViewChange]);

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
  }, [inspect, stackedHeaders, showColumns, job.job_id, job.schema.length, page, activeFilters.length]);

  const colMeta = useMemo(() => job.schema.map((col) => columnTypeMeta(col.data_type)), [job.schema]);

  const fallbackRows = useMemo(() => {
    if (!clientFallback || !hasServerView || !page) return null;
    let rows = page.rows.map((row, idx) => ({ row, index: page.offset + idx }));
    if (activeFilters.length > 0) {
      rows = rows.filter(({ row }) =>
        activeFilters.every((f) => matchesClientFilter(row[f.columnIndex], f, job.schema[f.columnIndex])),
      );
    }
    if (serverSort) {
      const numeric = colMeta[serverSort.index]?.numeric ?? false;
      rows = [...rows].sort((a, b) => {
        const x = a.row[serverSort.index];
        const y = b.row[serverSort.index];
        if (x == null && y == null) return a.index - b.index;
        if (x == null) return 1; // NULLS LAST
        if (y == null) return -1;
        const cmp = compareClientValues(x, y, numeric);
        const directed = serverSort.direction === "desc" ? -cmp : cmp;
        return directed !== 0 ? directed : a.index - b.index;
      });
    }
    return rows.map((entry, idx) => ({ row: entry.row, index: idx }));
  }, [clientFallback, hasServerView, page, activeFilters, serverSort, job.schema, colMeta]);

  const sourceTotal = job.total_rows;
  const total =
    hasServerView && clientFallback && fallbackRows !== null
      ? fallbackRows.length
      : hasServerView && viewTotal !== null
        ? viewTotal
        : sourceTotal;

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
  const rawWindow = Math.max(PAGE * 2 + visibleCount, end - offset);
  const fetchLimit = hasServerView
    ? Math.min(Math.max(1, sourceTotal), rawWindow)
    : Math.min(Math.max(0, sourceTotal - offset), rawWindow);

  useEffect(() => {
    if (sourceTotal <= 0) {
      setLoading(false);
      setPage({ key: viewKey, offset: 0, rows: [] });
      setViewTotal(hasServerView ? 0 : null);
      return;
    }
    if (hasServerView && clientFallback) {
      setLoading(false);
      return;
    }
    if (hasServerView && viewErrorState && viewErrorState.key === viewKey) {
      setLoading(false);
      return;
    }
    if (fetchLimit <= 0) return;

    const controller = new AbortController();
    setError("");
    setLoading(true);

    if (!hasServerView) {
      setViewErrorState(null);
      setViewTotal(null);
      api
        .jobResultRows(job.job_id, offset, fetchLimit, controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) {
            setPage({ key: "base", offset, rows: data.rows });
            setLoading(false);
          }
        })
        .catch((err) => {
          if (!controller.signal.aborted) {
            setError(String(err.message ?? err));
            setLoading(false);
          }
        });
    } else {
      api
        .jobResultView(job.job_id, offset, fetchLimit, activeView, controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) {
            setViewErrorState(null);
            setViewTotal(data.total_rows ?? data.row_count);
            setPage({ key: viewKey, offset, rows: data.rows });
            setLoading(false);
          }
        })
        .catch((err) => {
          if (controller.signal.aborted) return;
          setLoading(false);
          if (err instanceof ApiError && (err.status === 400 || err.status === 413 || err.status === 422)) {
            setViewErrorState({ key: viewKey, message: err.message });
            return;
          }
          if (
            (err instanceof ApiError && (err.status === 404 || err.status === 405)) ||
            !(err instanceof ApiError)
          ) {
            // Offline / static profile or older server without POST /results: degrade cleanly.
            setClientFallback(true);
            setViewErrorState(null);
            return;
          }
          setError(String(err.message ?? err));
        });
    }
    return () => controller.abort();
  }, [job.job_id, sourceTotal, viewKey, hasServerView, clientFallback, viewErrorState, offset, fetchLimit, retry]);

  const ready =
    page !== null &&
    (clientFallback || (page.key === viewKey && page.offset === offset));

  const sample = useMemo(() => {
    if (clientFallback && fallbackRows !== null) {
      let rows = fallbackRows;
      if (inspect !== null) {
        if (inspectFilter) {
          const needle = inspectFilter.toLowerCase();
          rows = rows.filter(({ row }) => row.some((v) => formatCell(v).text.toLowerCase().includes(needle)));
        }
        if (inspectSort) {
          rows = [...rows].sort((a, b) => {
            const x = a.row[inspectSort.index];
            const y = b.row[inspectSort.index];
            if (x == null || y == null) return x == null ? Number(y != null) : -1;
            const comparison =
              typeof x === "number" && typeof y === "number"
                ? x - y
                : String(x).localeCompare(String(y), undefined, { numeric: true });
            return inspectSort.descending ? -comparison : comparison;
          });
        }
      }
      return rows;
    }
    if (!page) return [];
    let rows = page.rows.map((row, index) => ({ row, index: page.offset + index }));
    if (inspect !== null) {
      if (inspectFilter) {
        const needle = inspectFilter.toLowerCase();
        rows = rows.filter(({ row }) => row.some((v) => formatCell(v).text.toLowerCase().includes(needle)));
      }
      if (inspectSort) {
        rows.sort((a, b) => {
          const x = a.row[inspectSort.index];
          const y = b.row[inspectSort.index];
          if (x == null || y == null) return x == null ? Number(y != null) : -1;
          const comparison =
            typeof x === "number" && typeof y === "number"
              ? x - y
              : String(x).localeCompare(String(y), undefined, { numeric: true });
          return inspectSort.descending ? -comparison : comparison;
        });
      }
    }
    return rows;
  }, [clientFallback, fallbackRows, page, inspect, inspectFilter, inspectSort]);

  const shown = useMemo(() => {
    if (inspect !== null) return sample;
    if (clientFallback && fallbackRows !== null) {
      return sample.slice(start, end);
    }
    if (!page) return [];
    const sliceStart = Math.max(0, start - page.offset);
    const sliceEnd = Math.min(page.rows.length, Math.max(sliceStart, end - page.offset));
    return sample.slice(sliceStart, sliceEnd);
  }, [inspect, clientFallback, fallbackRows, sample, page, start, end]);

  const renderedFirstIndex = shown.length > 0 ? shown[0].index : start;
  const before =
    inspect !== null
      ? 0
      : Math.max(0, Math.round(clampedTop - subRowOffset + (renderedFirstIndex - first) * ROW_HEIGHT));
  const after =
    inspect !== null
      ? 0
      : Math.max(0, Math.round(realContentHeight - before - shown.length * ROW_HEIGHT));

  const resetScrollTop = () => {
    setTop(0);
    if (host.current) host.current.scrollTop = 0;
  };

  const handleHeaderSort = (colIndex: number) => {
    if (inspect !== null) {
      setInspectSort((previous) =>
        previous?.index === colIndex && previous.descending
          ? null
          : { index: colIndex, descending: previous?.index === colIndex },
      );
      return;
    }
    setCell(null);
    setViewErrorState(null);
    resetScrollTop();
    setServerSort((prev) => {
      if (!prev || prev.index !== colIndex) return { index: colIndex, direction: "asc" };
      if (prev.direction === "asc") return { index: colIndex, direction: "desc" };
      return null;
    });
  };

  const handleApplyFilter = (e: FormEvent) => {
    e.preventDefault();
    if (draftCol < 0 || draftCol >= job.schema.length) return;
    const unary = isUnaryOp(draftOp);
    if (!unary && draftValue.length === 0) {
      valueInputRef.current?.focus();
      return;
    }
    const next: ActiveFilter = {
      id: `f-${filterSeqRef.current++}`,
      columnIndex: draftCol,
      op: draftOp,
      value: unary ? "" : draftValue,
    };
    setActiveFilters((prev) => [...prev, next]);
    setDraftValue("");
    setViewErrorState(null);
    setCell(null);
    resetScrollTop();
  };

  const handleRemoveFilter = (id: string) => {
    setActiveFilters((prev) => prev.filter((f) => f.id !== id));
    setViewErrorState(null);
    setCell(null);
    resetScrollTop();
  };

  const handleClearView = () => {
    setActiveFilters([]);
    setServerSort(null);
    setViewTotal(null);
    setViewErrorState(null);
    setClientFallback(false);
    setCell(null);
    resetScrollTop();
  };

  const copy = (kind: "markdown" | "tsv") => {
    const serialize = kind === "tsv" ? rowsToTsv : rowsToMarkdown;
    navigator.clipboard.writeText(serialize(job.schema, sample.map((r) => r.row))).then(
      () => toast("Copied inspected rows"),
      () => toast("Copy unavailable"),
    );
  };

  const displayFirst =
    total > 0 ? Math.min(total, first + (subRowOffset > ROW_HEIGHT * 0.65 && first < lastVisible ? 2 : 1)) : 0;
  const displayLast = total > 0 ? Math.min(total, lastVisible + 1) : 0;
  const clock = formatRunClock(job.finished_at_ms ?? job.started_at_ms ?? ranAtMs);
  const runPrefix = [runTitle, clock ? `Ran ${clock}` : null].filter(Boolean).join(" · ");
  const isFiltered = activeFilters.length > 0;
  const scopeTag = clientFallback ? "Loaded rows" : "Full result";
  const unaryDraft = isUnaryOp(draftOp);

  const summaryStatusText = (() => {
    if (error) return "Could not load rows";
    if (!sourceTotal) return "0 rows";
    if (viewError) {
      return `Rows ${fmtNum(displayFirst)}–${fmtNum(displayLast)} of ${fmtNum(sourceTotal)} · View not applied`;
    }
    if (!ready && shown.length === 0 && !isFiltered) return "Loading rows…";
    if (inspect !== null && page) {
      return `Inspecting rows ${fmtNum(offset + 1)}–${fmtNum(offset + page.rows.length)} of ${fmtNum(total)}`;
    }
    if (isFiltered) {
      const matched = viewTotal !== null || clientFallback ? fmtNum(total) : "…";
      return `Filtered: ${matched} of ${fmtNum(sourceTotal)} rows · ${scopeTag}`;
    }
    if (serverSort) {
      return `Rows ${fmtNum(displayFirst)}–${fmtNum(displayLast)} of ${fmtNum(total)} · Sorted (${scopeTag})`;
    }
    return `Rows ${fmtNum(displayFirst)}–${fmtNum(displayLast)} of ${fmtNum(total)}`;
  })();

  return (
    <div className={`result-workspace${stale ? " result-stale" : ""}`}>
      <div className="result-summary">
        <div className="result-summary-left">
          {headerLeft}
          <span className="result-summary-main" role="status">
            {runPrefix && <span className="result-run-origin">{runPrefix} · </span>}
            {summaryStatusText}
            {" · "}
            {fmtMs(job.wall_ms)}
            {loading && hasServerView && (
              <span className="result-loading-pill" aria-live="polite">
                <Loader2 size={11} className="animate-spin" />
                Updating…
              </span>
            )}
            {stale && <span className="pill warn ml-2">Outdated · SQL edited</span>}
          </span>
        </div>
        <div className="result-summary-right">
          {sourceTotal > 0 && job.schema.length > 0 && (
            <button
              className={`soft-btn result-inspect-btn${showColumns ? " result-btn-active" : ""}`}
              aria-pressed={showColumns}
              onClick={() => setShowColumns((v) => !v)}
            >
              <BarChart2 size={12} />
              Columns
            </button>
          )}
          {sourceTotal > 0 && (
            <button
              className={`soft-btn result-inspect-btn${inspect !== null ? " result-btn-active" : ""}`}
              onClick={() => {
                const nextInspect = inspect === null ? offset : null;
                setInspect(nextInspect);
                setInspectFilter("");
                setInspectSort(null);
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

      {inspect === null && sourceTotal > 0 && job.schema.length > 0 && (
        <div className="result-filter-bar" aria-label="Full-result filter and sort bar">
          <form className="result-filter-form" onSubmit={handleApplyFilter}>
            <span className="result-filter-label" aria-hidden="true">
              <Filter size={12} />
              Filter
            </span>
            <select
              className="result-filter-select"
              aria-label="Filter column"
              value={draftCol}
              onChange={(e) => setDraftCol(Number(e.target.value))}
            >
              {job.schema.map((col, idx) => (
                <option key={idx} value={idx}>
                  {col.name}
                </option>
              ))}
            </select>
            <select
              className="result-filter-op"
              aria-label="Filter operator"
              value={draftOp}
              onChange={(e) => setDraftOp(e.target.value as ResultFilterOp)}
            >
              {FILTER_OPS.map((op) => (
                <option key={op.value} value={op.value}>
                  {op.label}
                </option>
              ))}
            </select>
            <input
              ref={valueInputRef}
              className="result-filter-input"
              aria-label="Filter value"
              placeholder={unaryDraft ? "No value needed" : "Value…"}
              disabled={unaryDraft}
              value={unaryDraft ? "" : draftValue}
              onChange={(e) => setDraftValue(e.target.value)}
            />
            <button type="submit" className="soft-btn soft-btn-outlined result-filter-apply">
              Apply
            </button>
            {hasServerView && (
              <button
                type="button"
                className="soft-btn result-filter-clear"
                aria-label="Clear filters and sort"
                onClick={handleClearView}
              >
                <RotateCcw size={11} />
                Clear
              </button>
            )}
          </form>

          {(activeFilters.length > 0 || serverSort !== null) && (
            <div className="result-filter-pills" role="list" aria-label="Active sort and filters">
              {serverSort && job.schema[serverSort.index] && (
                <span className="result-filter-pill result-sort-pill" role="listitem">
                  <span className="result-pill-col">Sort</span>
                  <strong>{job.schema[serverSort.index].name}</strong>
                  <span className="result-pill-op">{serverSort.direction === "asc" ? "ASC ↑" : "DESC ↓"}</span>
                  <button
                    type="button"
                    className="result-pill-remove"
                    aria-label={`Clear sort on ${job.schema[serverSort.index].name}`}
                    onClick={() => {
                      setServerSort(null);
                      setViewErrorState(null);
                      resetScrollTop();
                    }}
                  >
                    <X size={11} />
                  </button>
                </span>
              )}
              {activeFilters.length > 0 && (
                <span className="result-filter-logic-label">All of:</span>
              )}
              {activeFilters.map((f, idx) => {
                const colName = job.schema[f.columnIndex]?.name ?? `#${f.columnIndex + 1}`;
                return (
                  <Fragment key={f.id}>
                    {idx > 0 && (
                      <span className="result-filter-and" aria-hidden="true">
                        AND
                      </span>
                    )}
                    <span className="result-filter-pill" role="listitem">
                      <span className="result-pill-col">{colName}</span>
                      <span className="result-pill-op">{opLabel(f.op)}</span>
                      {!isUnaryOp(f.op) && <strong className="result-pill-val">{f.value}</strong>}
                      <button
                        type="button"
                        className="result-pill-remove"
                        aria-label={`Remove filter ${colName} ${opLabel(f.op)}`}
                        onClick={() => handleRemoveFilter(f.id)}
                      >
                        <X size={11} />
                      </button>
                    </span>
                  </Fragment>
                );
              })}
            </div>
          )}
        </div>
      )}

      {inspect !== null && (
        <div className="result-tools">
          <input
            className="nb-input"
            style={{ maxWidth: 260, height: 26, fontSize: 12 }}
            aria-label="Filter inspected rows"
            placeholder="Filter inspected rows..."
            value={inspectFilter}
            onChange={(e) => setInspectFilter(e.target.value)}
          />
          <button className="soft-btn !h-6 !text-[11.5px]" onClick={() => copy("markdown")}>
            Copy Markdown
          </button>
          <button className="soft-btn !h-6 !text-[11.5px]" onClick={() => copy("tsv")}>
            Copy TSV
          </button>
        </div>
      )}

      {viewError && (
        <div className="query-error result-view-error" role="alert">
          <AlertTriangle size={14} className="result-view-error-icon" aria-hidden="true" />
          <span className="result-view-error-text">{viewError}</span>
          <button type="button" className="soft-btn result-view-error-reset" onClick={handleClearView}>
            Reset view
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
            <table
              className={`result-grid${stackedHeaders ? " result-grid-stacked" : ""}${loading && hasServerView ? " result-grid-loading" : ""}`}
            >
              <thead ref={theadRef}>
                <tr>
                  <th className="row-num-col">#</th>
                  {job.schema.map((col, i) => {
                    const meta = colMeta[i];
                    const activeDir =
                      inspect !== null
                        ? inspectSort?.index === i
                          ? inspectSort.descending
                            ? "desc"
                            : "asc"
                          : null
                        : serverSort?.index === i
                          ? serverSort.direction
                          : null;
                    const ariaSort =
                      activeDir === "asc" ? "ascending" : activeDir === "desc" ? "descending" : "none";
                    const sortIndicator = (
                      <span
                        className={`col-sort-indicator${activeDir ? " is-active" : ""}`}
                        aria-hidden="true"
                      >
                        {activeDir === "asc" ? (
                          <ArrowUp size={12} />
                        ) : activeDir === "desc" ? (
                          <ArrowDown size={12} />
                        ) : (
                          <ArrowUpDown size={11} />
                        )}
                      </span>
                    );
                    return (
                      <th
                        key={i}
                        aria-sort={ariaSort}
                        className={`${meta.numeric ? "numeric" : ""}${activeDir ? " col-sorted" : ""}`}
                        title={`${col.name} (${col.data_type}) — click to sort ${inspect === null ? "full result" : "inspected rows"}`}
                      >
                        <button
                          type="button"
                          className="col-sort-btn"
                          data-col-sort={col.name}
                          onClick={() => handleHeaderSort(i)}
                        >
                          {stackedHeaders ? (
                            <span className="col-head col-head-stacked">
                              <span className="col-head-top">
                                <span className="col-name">{col.name}</span>
                                {sortIndicator}
                              </span>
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
                              <span className="col-name">{col.name}</span>
                              <small>{meta.label}</small>
                              {sortIndicator}
                            </span>
                          )}
                        </button>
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
                {total === 0 && isFiltered && ready ? (
                  <tr>
                    <td className="result-empty-filter" colSpan={job.schema.length + 1}>
                      No rows match the active filters.{" "}
                      <button type="button" className="underline" onClick={handleClearView}>
                        Clear filters
                      </button>
                    </td>
                  </tr>
                ) : (
                  shown.map(({ row, index }) => (
                  <tr key={index} data-row={index + 1}>
                    <th scope="row" className="row-num-col">
                      {fmtNum(index + 1)}
                    </th>
                    {row.map((value, i) => {
                      const meta = colMeta[i];
                      const f = formatCell(value, job.schema[i]?.data_type);
                      const isNumericCell = meta?.numeric || f.kind === "num";
                      return (
                        <td
                          key={i}
                          className={isNumericCell ? "numeric" : ""}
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
                  ))
                )}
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
            totalRows={viewError ? sourceTotal : total}
            filters={clientFallback || viewError ? undefined : filterSpecs}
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
