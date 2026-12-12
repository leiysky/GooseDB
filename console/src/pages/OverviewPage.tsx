import { Copy, Play, Terminal, X } from "lucide-react";
import { type ReactNode, useMemo, useState } from "react";
import {
  TIME_RANGE_CONFIG,
  type TimeRangeKey,
} from "../components/Charts";
import { AdminRequiredCard, TimeWindowBar } from "../components/PageChrome";
import { fmtBytes, fmtMs, fmtNum, fmtPct, statePillTone } from "../lib/format";
import { getRuntimeOrigin } from "../lib/sql";
import type {
  CacheStats,
  CacheStatsResponse,
  ClusterResponse,
  HealthResponse,
  QueryRecord,
} from "../types";

const QUICKSTART_DISMISSED_KEY = "goose_console_quickstart_dismissed";

interface OverviewPageProps {
  cluster: ClusterResponse | null;
  cache: CacheStatsResponse | null;
  queries: QueryRecord[];
  healthz: HealthResponse | null;
  readyz: HealthResponse | null;
  adminForbidden: boolean;
  timeRange: TimeRangeKey;
  onTimeRangeChange: (next: TimeRangeKey) => void;
  refreshControl: ReactNode;
  onOpenSql: (sql: string) => void;
  onInspectQueryId: (queryId: number) => void;
  onNavigateSql: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function OverviewPage({
  cluster,
  cache,
  queries,
  healthz,
  readyz,
  adminForbidden,
  timeRange,
  onTimeRangeChange,
  refreshControl,
  onOpenSql,
  onInspectQueryId,
  onNavigateSql,
  onToast,
}: OverviewPageProps) {
  const [qcTab, setQcTab] = useState<"cli" | "python" | "ts" | "go" | "http" | "worker">("cli");
  const [scopeQueriesToRange, setScopeQueriesToRange] = useState(false);
  const [quickstartDismissed, setQuickstartDismissed] = useState(() => {
    try {
      return window.localStorage.getItem(QUICKSTART_DISMISSED_KEY) === "1";
    } catch {
      return false;
    }
  });

  const origin = getRuntimeOrigin();
  const authRequired = Boolean(cluster?.sandbox?.auth_required);
  const snippets: Record<typeof qcTab, string> = {
    cli: authRequired
      ? `goose sql --endpoint ${origin} \\\n  --token "$GOOSE_TOKEN" \\\n  -c "CALL tpch(6)"`
      : `goose sql --endpoint ${origin} \\\n  -c "CALL tpch(6)"`,
    python: authRequired
      ? `import goose, os\n\ncon = goose.connect("${origin}", token=os.environ["GOOSE_TOKEN"])\ndf = con.sql("CALL tpch(6)").to_polars()`
      : `import goose\n\ncon = goose.connect("${origin}")\ndf = con.sql("CALL tpch(6)").to_polars()`,
    ts: authRequired
      ? `import { GooseClient } from "@goose/client";\n\nconst client = new GooseClient("${origin}", {\n  token: process.env.GOOSE_TOKEN,\n});\nconst rows = await client.query("CALL tpch(6)");`
      : `import { GooseClient } from "@goose/client";\n\nconst client = new GooseClient("${origin}");\nconst rows = await client.query("CALL tpch(6)");`,
    go: authRequired
      ? `client := goose.NewClient("${origin}", goose.WithToken(os.Getenv("GOOSE_TOKEN")))\nres, err := client.Query(ctx, "CALL tpch(6)")`
      : `client := goose.NewClient("${origin}")\nres, err := client.Query(ctx, "CALL tpch(6)")`,
    http: authRequired
      ? `curl -X POST ${origin}/api/v1/jobs \\\n  -H "Authorization: Bearer $GOOSE_TOKEN" \\\n  -H 'Content-Type: application/json' \\\n  -d '{"sql":"CALL tpch(6)","wait_ms":5000}'`
      : `curl -X POST ${origin}/api/v1/jobs \\\n  -H 'Content-Type: application/json' \\\n  -d '{"sql":"CALL tpch(6)","wait_ms":5000}'`,
    worker: `goose worker \\\n  --join ${origin} \\\n  --cluster-token-file /etc/goose/cluster.token \\\n  --scratch-dir /var/lib/goose/scratch`,
  };

  const rangeCfg = TIME_RANGE_CONFIG[timeRange];
  const cutoffMs = Date.now() - rangeCfg.secs * 1000;

  const displayedQueries = useMemo(() => {
    const base = scopeQueriesToRange
      ? queries.filter((q) => q.started_at_ms >= cutoffMs)
      : queries;
    return base.slice(0, 20);
  }, [queries, scopeQueriesToRange, cutoffMs]);

  if (adminForbidden) {
    return (
      <AdminRequiredCard
        pageId="page-overview"
        detail={
          <>
            Your token does not carry <code>cluster:admin</code>. You can still use SQL Studio, Jobs, and Data Sources with your current credentials.
          </>
        }
        action={
          <button className="nb-btn nb-btn-run" onClick={onNavigateSql}>
            <Terminal size={13} />
            Open SQL Studio
          </button>
        }
      />
    );
  }

  const auto = cluster?.autoscaler;
  const sb = cluster?.sandbox;
  const workers = cluster?.workers ?? [];
  const totalSlots = workers.reduce((a, w) => a + w.slot_capacity, 0);
  const totalTasks = workers.reduce((a, w) => a + w.active_tasks, 0);
  const slotPct = totalSlots > 0 ? Math.min(100, (totalTasks / totalSlots) * 100) : 0;

  const cacheTiers: CacheStats[] = [
    ...(cache?.coordinator ? [cache.coordinator] : []),
    ...Object.values(cache?.workers ?? {}),
  ];
  const cacheHits = cacheTiers.reduce((a, s) => a + s.l1_hits + s.l2_hits, 0);
  const cacheMisses = cacheTiers.reduce((a, s) => a + s.l2_misses, 0);
  const cacheHitPct = cacheHits + cacheMisses > 0 ? (cacheHits / (cacheHits + cacheMisses)) * 100 : null;
  const cacheMem = cacheTiers.reduce((a, s) => a + s.managed_memory_bytes, 0);
  const cacheMemLimit = cacheTiers.reduce((a, s) => a + s.managed_memory_limit_bytes, 0);

  return (
    <section id="page-overview" className="nb-page-scroll">
      <div className="nb-page-inner">
        <TimeWindowBar
          label="Overview Window"
          ariaLabel="Overview time range"
          timeRange={timeRange}
          onTimeRangeChange={onTimeRangeChange}
          meta={`${fmtNum(queries.length)} recent queries · ${fmtNum(workers.length)} workers`}
          refreshControl={refreshControl}
          withDataAttr
        />

        {/* First-Run Quickstart Strip (auto-hides once queries run or dismissed) */}
        {queries.length === 0 && !quickstartDismissed && (
          <div className="nb-card" style={{ background: "var(--surface-subtle)" }}>
            <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3">
              <div className="min-w-0">
                <div className="text-[13px] font-bold">First-Run Quickstart</div>
                <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                  Run a built-in analytical query in SQL Studio to inspect live White-Box operator profiles, execution plans, and worker slots.
                </div>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <button
                  className="nb-btn nb-btn-sm nb-btn-run"
                  onClick={() => onOpenSql("EXPLAIN ANALYZE CALL tpch(6);")}
                >
                  <Play size={11} fill="currentColor" />
                  Run TPC-H Q6 Profile
                </button>
                <button
                  className="nb-btn nb-btn-sm"
                  onClick={() => onOpenSql("SUMMARIZE sample.market.trades;")}
                >
                  Summarize Market Trades
                </button>
                <button
                  className="nb-btn nb-btn-sm"
                  onClick={() =>
                    onOpenSql(
                      "SELECT table_catalog, table_schema, table_name, table_type\nFROM information_schema.tables ORDER BY 1, 2, 3;",
                    )
                  }
                >
                  List Tables
                </button>
                <button
                  className="icon-btn !h-6 !w-6"
                  title="Dismiss quickstart"
                  onClick={() => {
                    setQuickstartDismissed(true);
                    try {
                      window.localStorage.setItem(QUICKSTART_DISMISSED_KEY, "1");
                    } catch {
                      // Ignore.
                    }
                  }}
                >
                  <X size={13} />
                </button>
              </div>
            </div>
          </div>
        )}

        {/* 4 Neo-Brutalist KPI Cards (@container-driven) */}
        <div className="nb-kpi-grid">
          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Workers</span>
              <span className={`pill ${auto?.healthy_workers ? "ok" : ""}`}>
                {auto?.scale_to_zero_ready
                  ? "SCALE-TO-ZERO"
                  : (auto?.healthy_workers ?? 0) > 0
                    ? "CLUSTER"
                    : "LOCAL"}
              </span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[24px] font-extrabold leading-none">
              {auto ? auto.healthy_workers : "—"}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                / {auto ? auto.desired_workers : "—"} desired
              </span>
            </div>
            <div className="flex items-center justify-between text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              <span>Mode: {cluster?.mode ?? "serve"}</span>
              <span className="mono">{auto ? `${auto.total_cluster_cores} cores` : "—"}</span>
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Active / Queued</span>
              <span className="pill info">{auto?.provisioner ?? "manual"}</span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[24px] font-extrabold leading-none">
              {auto ? auto.active_queries : "—"}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                active · {auto ? auto.queued_queries : 0} queued
              </span>
            </div>
            <div className="flex items-center justify-between text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              <span>Scale-out threshold</span>
              <span className="mono">{fmtBytes(cluster?.scale_out_threshold_bytes)}</span>
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Worker Tasks / Slots</span>
              <span className="pill accent">
                {totalSlots > 0 ? `${slotPct.toFixed(0)}%` : "LOCAL"}
              </span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[24px] font-extrabold leading-none">
              {fmtNum(totalTasks)}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                / {fmtNum(totalSlots)} slots
              </span>
            </div>
            <div className="bar-track">
              <div className="bar-seg" style={{ width: `${slotPct}%`, background: "var(--chart-1)" }} />
            </div>
            <div className="flex items-center justify-between text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              <span>Draining: {auto?.draining_workers ?? 0}</span>
              <span className="mono">
                min {auto?.min_workers ?? 0} · max {auto?.max_workers ?? 0}
              </span>
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Object Cache2</span>
              <span className={`pill ${statePillTone(cache?.coordinator?.startup_mode ?? "")}`}>
                {cache?.coordinator?.startup_mode ?? (cacheTiers.length > 0 ? "Active" : "Disabled")}
              </span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[24px] font-extrabold leading-none">
              {cacheHitPct != null ? fmtPct(cacheHitPct) : cacheTiers.length > 0 ? fmtBytes(cacheMem) : "—"}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                {cacheHitPct != null ? "hit ratio" : cacheTiers.length > 0 ? "L1 RAM" : ""}
              </span>
            </div>
            <div className="flex items-center justify-between text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              <span>{fmtNum(cacheHits)} hits</span>
              <span className="mono">
                {fmtBytes(cacheMem)} / {fmtBytes(cacheMemLimit)}
              </span>
            </div>
          </div>
        </div>

        {/* Primary Bento Container: Left Recent Queries + Right Coordinator Ops Rail */}
        <div className="nb-bento-main">
          {/* Left Primary Stream: Recent Queries */}
          <div className="nb-card min-w-0">
            <div className="nb-card-head flex-wrap">
              <div>
                <div className="text-[13px] font-bold">Recent Queries</div>
                <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                  Click any row to inspect its White-Box Profile &amp; Plans in SQL Studio
                </div>
              </div>
              <div className="flex items-center gap-2">
                <div className="nb-seg">
                  <button
                    className={!scopeQueriesToRange ? "active" : ""}
                    onClick={() => setScopeQueriesToRange(false)}
                  >
                    All ({queries.length})
                  </button>
                  <button
                    className={scopeQueriesToRange ? "active" : ""}
                    onClick={() => setScopeQueriesToRange(true)}
                  >
                    In {rangeCfg.label}
                  </button>
                </div>
              </div>
            </div>
            <div className="nb-scroll-body max-h-[520px]">
              <table className="goose-table">
                <thead>
                  <tr>
                    <th>ID</th>
                    <th>Status</th>
                    <th>SQL</th>
                    <th>Routing</th>
                    <th className="num">Wall</th>
                    <th className="num">Rows</th>
                    <th className="num">Scanned</th>
                    <th className="text-right">Action</th>
                  </tr>
                </thead>
                <tbody>
                  {displayedQueries.length === 0 ? (
                    <tr>
                      <td colSpan={8} className="py-8 text-center" style={{ color: "var(--ink-3)" }}>
                        {scopeQueriesToRange
                          ? `No queries recorded in the last ${rangeCfg.label}.`
                          : "No queries executed yet."}
                      </td>
                    </tr>
                  ) : (
                    displayedQueries.map((q) => (
                      <tr
                        key={q.query_id}
                        className="cursor-pointer"
                        onClick={() => onInspectQueryId(q.query_id)}
                      >
                        <td className="mono font-bold" style={{ color: "var(--ink)" }}>#{q.query_id}</td>
                        <td>
                          <span className={`pill ${statePillTone(q.status)}`}>{q.status}</span>
                        </td>
                        <td className="mono max-w-[340px] truncate" style={{ color: "var(--ink)" }}>
                          {q.sql}
                        </td>
                        <td>
                          <span className="pill">{q.routing_mode}</span>
                        </td>
                        <td className="mono num">{fmtMs(q.wall_ms)}</td>
                        <td className="mono num">{fmtNum(q.rows_out)}</td>
                        <td className="mono num">{fmtBytes(q.bytes_scanned)}</td>
                        <td className="text-right">
                          <button
                            className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                            title="Open SQL in editor"
                            onClick={(e) => {
                              e.stopPropagation();
                              onOpenSql(q.sql);
                            }}
                          >
                            Edit SQL
                          </button>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </div>

          {/* Right Compact Ops Rail */}
          <div className="flex min-w-0 flex-col gap-4">
            <div className="nb-card">
              <div className="nb-card-head">
                <div className="text-[13px] font-bold">Coordinator Health &amp; Posture</div>
                <span className={`pill shrink-0 ${statePillTone(readyz?.status ?? "")}`}>
                  {readyz?.draining ? "DRAINING" : readyz?.status?.toUpperCase() ?? "—"}
                </span>
              </div>
              <div className="flex flex-col gap-3 p-4">
                <div className="grid grid-cols-2 gap-2 text-[12px]">
                  <div className="nb-subcard">
                    <div className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>/healthz</div>
                    <div className="mt-1 font-bold">
                      <span className={`pill ${statePillTone(healthz?.status ?? "")}`}>
                        {healthz?.status?.toUpperCase() ?? "—"}
                      </span>
                    </div>
                  </div>
                  <div className="nb-subcard">
                    <div className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>/readyz</div>
                    <div className="mt-1 font-bold">
                      <span className={`pill ${statePillTone(readyz?.status ?? "")}`}>
                        {readyz?.draining ? "DRAINING" : readyz?.status?.toUpperCase() ?? "—"}
                      </span>
                    </div>
                  </div>
                </div>

                {auto && (
                  <div className="mono flex items-center justify-between rounded px-3 py-2 text-[11.5px]" style={{ background: "var(--surface-subtle)", color: "var(--ink-2)" }}>
                    <span>Bounds: {auto.min_workers}–{auto.max_workers} workers</span>
                    <span>Idle {fmtNum(auto.idle_seconds)}s</span>
                  </div>
                )}

                {sb && (
                  <div className="flex flex-wrap gap-1.5 pt-1" style={{ borderTop: "1px solid var(--border-faint)" }}>
                    <span className="pill">{sb.local_path_confinement ? "Paths Confined" : "Local Paths Open"}</span>
                    <span className="pill">{sb.auth_required ? "Bearer Auth" : "Loopback Mode"}</span>
                    <span className="pill">Mem {fmtBytes(sb.memory_limit_bytes)}</span>
                    <span className="pill">{sb.scratch_enabled ? "Scratch On" : "Read-Only Disk"}</span>
                    <span className="pill">{sb.object_cache_enabled ? "Cache2 On" : "Cache2 Off"}</span>
                    {sb.default_timeout_ms != null && (
                      <span className="pill">Timeout {fmtMs(sb.default_timeout_ms)}</span>
                    )}
                  </div>
                )}
              </div>
            </div>

            <div className="nb-card">
              <div className="nb-card-head flex-wrap">
                <div className="text-[13px] font-bold">Quick Connect</div>
                <div className="nb-seg flex-wrap">
                  {(["cli", "python", "ts", "go", "http", "worker"] as const).map((k) => (
                    <button
                      key={k}
                      className={qcTab === k ? "active" : ""}
                      onClick={() => setQcTab(k)}
                    >
                      {k.toUpperCase()}
                    </button>
                  ))}
                </div>
              </div>
              <div className="flex flex-col gap-2.5 p-4">
                <pre className="plan-pre !text-[11.5px]">{snippets[qcTab]}</pre>
                <div className="flex items-center justify-between gap-2">
                  <span className="mono truncate text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                    Origin: {origin}
                  </span>
                  <button
                    className="nb-btn nb-btn-sm shrink-0"
                    onClick={() => {
                      navigator.clipboard?.writeText(snippets[qcTab]).catch(() => {});
                      onToast(`Copied ${qcTab.toUpperCase()} connect snippet`);
                    }}
                  >
                    <Copy size={12} />
                    Copy snippet
                  </button>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
