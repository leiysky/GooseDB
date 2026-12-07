import { X } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { fmtNum } from "../lib/format";
import { computeColumnStats, type ColumnQuickStats } from "../lib/sql";
import type { ColumnStatsDto, FieldDto, JobColumnStatsResponse, ResultFilterSpec } from "../types";

interface NormalizedColStat extends ColumnQuickStats {
  distinctCapped?: boolean;
}

function typeGlyph(rawType: string): string {
  const label = rawType.toLowerCase();
  if (/^(u?int|bigint|smallint|tinyint|hugeint|float|double|real|decimal|numeric)/.test(label)) return "123";
  if (/^(utf8|string|varchar|char|text|largeutf8)/.test(label)) return "Aa";
  if (/^bool/.test(label)) return "T/F";
  if (/^(date|time|timestamp|interval|duration)/.test(label)) return "◷";
  if (/^(struct|list|map|json|array|union)/.test(label)) return "{}";
  return "·";
}

function fmtEdge(n: number): string {
  return Number.isInteger(n) ? fmtNum(n) : n.toFixed(1);
}

function fmtBound(raw: string): string {
  if (/^-?\d+$/.test(raw)) {
    const n = Number(raw);
    if (Number.isSafeInteger(n)) return fmtNum(n);
  }
  return raw;
}

function dtoToStat(dto: ColumnStatsDto): NormalizedColStat {
  return {
    nonNull: dto.non_null,
    nullCount: dto.null_count,
    nullPct: dto.null_pct,
    distinct: dto.distinct,
    distinctCapped: dto.distinct_capped,
    min: dto.min !== undefined ? fmtBound(dto.min) : undefined,
    max: dto.max !== undefined ? fmtBound(dto.max) : undefined,
    avg: dto.avg,
    histogram: dto.histogram,
    topValues: dto.top_values,
  };
}

function DistributionChart({ stat }: { stat: NormalizedColStat }) {
  if (stat.histogram && stat.histogram.length > 0) {
    const maxCount = Math.max(1, ...stat.histogram.map((b) => b.count));
    const width = 100;
    const height = 28;
    const gap = 1.5;
    const barW = (width - gap * (stat.histogram.length - 1)) / stat.histogram.length;
    return (
      <svg
        className="col-sparkline"
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        role="img"
        aria-label="Numeric distribution"
      >
        {stat.histogram.map((b, idx) => {
          const h = Math.max(2, (b.count / maxCount) * (height - 2));
          const x = idx * (barW + gap);
          const y = height - h;
          return (
            <rect
              key={idx}
              x={x}
              y={y}
              width={Math.max(1, barW)}
              height={h}
              rx={1}
              fill="var(--accent)"
              opacity={0.78}
            >
              <title>{`${fmtEdge(b.from)} – ${fmtEdge(b.to)}: ${fmtNum(b.count)} rows`}</title>
            </rect>
          );
        })}
      </svg>
    );
  }
  if (stat.topValues && stat.topValues.length > 0) {
    const maxPct = Math.max(1, ...stat.topValues.map((v) => v.pct));
    return (
      <div className="col-top-bars">
        {stat.topValues.slice(0, 4).map((v) => (
          <div key={v.label} className="col-top-row" title={`${v.label}: ${fmtNum(v.count)} (${v.pct.toFixed(1)}%)`}>
            <span className="col-top-label">{v.label || "(empty)"}</span>
            <span className="col-top-track">
              <span className="col-top-fill" style={{ width: `${Math.max(4, (v.pct / maxPct) * 100)}%` }} />
            </span>
            <span className="col-top-pct">{v.pct.toFixed(0)}%</span>
          </div>
        ))}
      </div>
    );
  }
  return <div className="col-empty-dist">All NULL</div>;
}

export function ColumnStatsPanel({
  jobId,
  schema,
  rows,
  offset,
  totalRows,
  filters,
  onClose,
}: {
  jobId: number;
  schema: FieldDto[];
  rows: unknown[][];
  offset: number;
  totalRows: number;
  filters?: ResultFilterSpec[];
  onClose: () => void;
}) {
  const [query, setQuery] = useState("");
  const [serverStats, setServerStats] = useState<JobColumnStatsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [fallbackError, setFallbackError] = useState(false);

  const filterKey = useMemo(() => JSON.stringify(filters ?? []), [filters]);

  useEffect(() => {
    const controller = new AbortController();
    setServerStats(null);
    setLoading(true);
    setFallbackError(false);
    api
      .jobColumnStats(jobId, controller.signal, filters)
      .then((res) => {
        if (!controller.signal.aborted) {
          setServerStats(res);
          setLoading(false);
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) {
          setFallbackError(true);
          setLoading(false);
        }
      });
    return () => controller.abort();
  }, [jobId, filterKey]);

  const fallbackStats = useMemo(
    () => (serverStats ? [] : computeColumnStats(rows, schema)),
    [serverStats, rows, schema],
  );

  const stats: NormalizedColStat[] = useMemo(() => {
    if (serverStats) {
      return serverStats.columns.map(dtoToStat);
    }
    return fallbackStats;
  }, [serverStats, fallbackStats]);

  const needle = query.trim().toLowerCase();
  const items = useMemo(
    () =>
      schema
        .map((col, idx) => ({ col, stat: stats[idx] }))
        .filter(({ col, stat }) => {
          if (!stat) return false;
          return !needle || col.name.toLowerCase().includes(needle) || col.data_type.toLowerCase().includes(needle);
        }),
    [schema, stats, needle],
  );

  const localCoversAll = rows.length >= totalRows;
  const scopeLabel = serverStats
    ? `${fmtNum(schema.length)} columns · all ${fmtNum(serverStats.total_rows)} rows`
    : loading && !localCoversAll
      ? `${fmtNum(schema.length)} columns · computing all ${fmtNum(totalRows)} rows…`
      : localCoversAll
        ? `${fmtNum(schema.length)} columns · all ${fmtNum(totalRows)} rows`
        : fallbackError
          ? `${fmtNum(schema.length)} columns · rows ${fmtNum(offset + 1)}–${fmtNum(offset + rows.length)} of ${fmtNum(totalRows)}`
          : `${fmtNum(schema.length)} columns · all ${fmtNum(totalRows)} rows`;

  return (
    <aside className="col-panel" aria-label="Column details">
      <div className="col-panel-head">
        <div>
          <div className="col-panel-title">Columns</div>
          <div className="col-panel-scope">{scopeLabel}</div>
        </div>
        <button className="icon-btn !h-6 !w-6" title="Close column details" onClick={onClose}>
          <X size={13} />
        </button>
      </div>
      {schema.length > 4 && (
        <div className="col-panel-filter">
          <input
            className="nb-input !h-7 !text-[12px]"
            placeholder="Filter columns..."
            aria-label="Filter columns"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
        </div>
      )}
      <div className="col-panel-list">
        {loading && !serverStats && !localCoversAll ? (
          <div className="col-empty-dist py-3 text-center">Computing full-result column stats…</div>
        ) : (
          items.map(({ col, stat }) => (
            <div key={col.name} className="col-stat-card">
              <div className="col-stat-head">
                <span className="col-type-icon" aria-hidden="true">
                  {typeGlyph(col.data_type)}
                </span>
                <span className="col-stat-name" title={col.name}>
                  {col.name}
                </span>
                <span className="col-stat-type">{col.data_type.toLowerCase()}</span>
              </div>
              <DistributionChart stat={stat} />
              <div className="col-stat-meta">
                <span>
                  {fmtNum(stat.distinct)}
                  {stat.distinctCapped ? "+" : ""} unique
                </span>
                <span>{stat.nullPct.toFixed(0)}% null</span>
                {stat.min !== undefined && stat.max !== undefined && (
                  <span className="col-stat-range" title={`${stat.min} … ${stat.max}`}>
                    {stat.min} … {stat.max}
                    {stat.avg !== undefined
                      ? ` · avg ${stat.avg.toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 })}`
                      : ""}
                  </span>
                )}
              </div>
            </div>
          ))
        )}
      </div>
    </aside>
  );
}
