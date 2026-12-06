import {
  Activity,
  BarChart3,
  Database,
  LayoutDashboard,
  LogOut,
  Menu,
  PanelLeftClose,
  PanelLeftOpen,
  Search,
  Server,
  Settings,
  Terminal,
} from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";
import {
  api,
  ApiError,
  clearBearerToken,
  getBearerToken,
  registerUnauthorizedHandler,
} from "./api";
import { AuthDialog } from "./components/AuthDialog";
import {
  computeCacheHitPct,
  type TimeRangeKey,
  type WorkerSampleMetric,
  type WorkerSamplePoint,
} from "./components/Charts";
import { CommandPalette } from "./components/CommandPalette";
import { RefreshControl } from "./components/RefreshControl";
import { CachePage } from "./pages/CachePage";
import { ClusterPage } from "./pages/ClusterPage";
import { JobsPage } from "./pages/JobsPage";
import { OverviewPage } from "./pages/OverviewPage";
import { SourcesPage } from "./pages/SourcesPage";
import { SqlStudioPage, type SqlWorksheetTab } from "./pages/SqlStudioPage";
import type {
  CacheStatsResponse,
  CatalogView,
  ClusterResponse,
  HealthResponse,
  JobRecord,
  PageId,
  Palette,
  QueryRecord,
} from "./types";

const PALETTE_KEY = "goose_console_palette";
const TABS_KEY = "goose_console_sql_tabs";

const PAGE_TITLES: Record<PageId, { title: string; crumb: string }> = {
  overview: { title: "Overview", crumb: "coordinator posture, workers & recent queries" },
  sql: { title: "SQL Studio", crumb: "white-box workbench & open-data SQL" },
  jobs: { title: "Jobs & Batch", crumb: "execution queue, lineage & results" },
  sources: { title: "Data Sources", crumb: "catalog tables, mounts & compaction" },
  cluster: { title: "Cluster", crumb: "worker pool & on-demand slot arbitration" },
  cache: { title: "Cache", crumb: "two-tier object cache2 diagnostics" },
};

const PAGE_ORDER: PageId[] = ["overview", "sql", "jobs", "sources", "cluster", "cache"];
const VALID_RANGES: TimeRangeKey[] = ["1m", "5m", "15m", "1h"];

interface ToastItem {
  id: number;
  message: string;
  tone: "ok" | "warn" | "err";
}

function readInitialPalette(): Palette {
  try {
    const q = new URLSearchParams(window.location.search).get("palette");
    if (q === "paper" || q === "slate" || q === "dark") return q;
    const saved = window.localStorage.getItem(PALETTE_KEY);
    if (saved === "paper" || saved === "slate" || saved === "dark") return saved;
  } catch {
    // Ignore.
  }
  return "paper";
}

function readInitialPage(): PageId {
  try {
    const p = new URLSearchParams(window.location.search).get("page") as PageId | null;
    if (p && PAGE_ORDER.includes(p)) return p;
  } catch {
    // Ignore.
  }
  return "sql";
}

function readInitialRange(): TimeRangeKey {
  try {
    const r = new URLSearchParams(window.location.search).get("range") as TimeRangeKey | null;
    if (r && VALID_RANGES.includes(r)) return r;
  } catch {
    // Ignore.
  }
  return "5m";
}

function readInitialTabs(): SqlWorksheetTab[] {
  try {
    const raw =
      window.localStorage.getItem(TABS_KEY) ?? window.sessionStorage.getItem(TABS_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as SqlWorksheetTab[];
      if (Array.isArray(parsed) && parsed.length > 0 && parsed.every((t) => t.id && t.title)) {
        return parsed;
      }
    }
  } catch {
    // Ignore.
  }
  return [{ id: "tab-1", title: "Query 1", sql: "CALL tpch(6);" }];
}

export function App() {
  const [page, setPage] = useState<PageId>(readInitialPage);
  const [timeRange, setTimeRange] = useState<TimeRangeKey>(readInitialRange);
  const [palette, setPalette] = useState<Palette>(readInitialPalette);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(true);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  // Explicit refresh controls (0 = Off, otherwise interval in ms)
  const [pollIntervalMs, setPollIntervalMs] = useState<number>(5000);
  const [refreshing, setRefreshing] = useState(false);
  const [lastUpdatedMs, setLastUpdatedMs] = useState<number | null>(null);
  const [pollResetTick, setPollResetTick] = useState(0);
  const [, setClockTick] = useState(0);

  const [authOpen, setAuthOpen] = useState(false);
  const [hasBearer, setHasBearer] = useState(() => Boolean(getBearerToken()));
  const [authEpoch, setAuthEpoch] = useState(0);
  const [adminForbidden, setAdminForbidden] = useState(false);
  const [cmdkOpen, setCmdkOpen] = useState(false);

  // Shared live state
  const [healthz, setHealthz] = useState<HealthResponse | null>(null);
  const [readyz, setReadyz] = useState<HealthResponse | null>(null);
  const [cluster, setCluster] = useState<ClusterResponse | null>(null);
  const [catalog, setCatalog] = useState<CatalogView | null>(null);
  const [queries, setQueries] = useState<QueryRecord[]>([]);
  const [jobs, setJobs] = useState<JobRecord[]>([]);
  const [jobsTotal, setJobsTotal] = useState(0);
  const [selectedJobId, setSelectedJobId] = useState<number | null>(null);
  const [cache, setCache] = useState<CacheStatsResponse | null>(null);
  const [workerHistory, setWorkerHistory] = useState<WorkerSamplePoint[]>([]);

  // SQL Studio multi-tab worksheet state
  const [sqlTabs, setSqlTabs] = useState<SqlWorksheetTab[]>(readInitialTabs);
  const [activeTabId, setActiveTabId] = useState<string>(() => readInitialTabs()[0].id);
  const [importedJob, setImportedJob] = useState<JobRecord | null>(null);
  const [importedDockTab, setImportedDockTab] = useState<"results" | "profile" | "rbo" | "plans" | null>(null);
  const [workspaceText, setWorkspaceText] = useState("");
  const [workspaceOpen, setWorkspaceOpen] = useState(false);
  const tabSeqRef = useRef(sqlTabs.length + 1);

  // Toasts
  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeqRef = useRef(0);
  const refreshAbortRef = useRef<AbortController | null>(null);
  const authEpochRef = useRef(authEpoch);
  authEpochRef.current = authEpoch;

  const pushToast = useCallback((message: string, tone: "ok" | "warn" | "err" = "ok") => {
    const id = ++toastSeqRef.current;
    setToasts((prev) => [...prev.slice(-3), { id, message, tone }]);
    window.setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id));
    }, 3400);
  }, []);

  // Persist SQL tabs to localStorage (with sessionStorage fallback on read)
  useEffect(() => {
    try {
      window.localStorage.setItem(TABS_KEY, JSON.stringify(sqlTabs));
    } catch {
      // Ignore.
    }
  }, [sqlTabs]);

  // Sync page + timeRange cleanly to URL query string
  useEffect(() => {
    try {
      const url = new URL(window.location.href);
      url.searchParams.set("page", page);
      url.searchParams.set("range", timeRange);
      window.history.replaceState(null, "", url.toString());
    } catch {
      // Ignore.
    }
  }, [page, timeRange]);

  // Apply palette to <html data-palette="...">
  useEffect(() => {
    document.documentElement.setAttribute("data-palette", palette);
    try {
      window.localStorage.setItem(PALETTE_KEY, palette);
    } catch {
      // Ignore.
    }
  }, [palette]);

  // Register global 401 handler
  useEffect(() => {
    registerUnauthorizedHandler(() => {
      setAuthOpen(true);
    });
  }, []);

  // 1-second ticker for "Updated Xs ago" readout
  useEffect(() => {
    const id = window.setInterval(() => setClockTick((t) => t + 1), 1000);
    return () => window.clearInterval(id);
  }, []);

  const refreshAll = useCallback(async (manual = false) => {
    const epoch = authEpochRef.current;
    refreshAbortRef.current?.abort();
    const ctrl = new AbortController();
    refreshAbortRef.current = ctrl;
    setRefreshing(true);
    if (manual) setPollResetTick((t) => t + 1);

    const safe = async <T,>(fn: () => Promise<T>): Promise<{ ok: true; data: T } | { ok: false; status: number }> => {
      try {
        const data = await fn();
        return { ok: true, data };
      } catch (err) {
        return { ok: false, status: err instanceof ApiError ? err.status : 0 };
      }
    };

    const [hRes, rRes, tblRes, jobRes, cluRes, qryRes, cacRes] = await Promise.all([
      safe(() => api.healthz(ctrl.signal)),
      safe(() => api.readyz(ctrl.signal)),
      safe(() => api.tables(ctrl.signal)),
      safe(() => api.jobs(1000, ctrl.signal)),
      safe(() => api.cluster(ctrl.signal)),
      safe(() => api.queries(100, ctrl.signal)),
      safe(() => api.cacheStats(ctrl.signal)),
    ]);

    if (ctrl.signal.aborted || epoch !== authEpochRef.current) return;

    if (hRes.ok) setHealthz(hRes.data);
    if (rRes.ok) setReadyz(rRes.data);
    if (tblRes.ok) setCatalog(tblRes.data);
    if (jobRes.ok) {
      setJobs(jobRes.data.jobs);
      setJobsTotal(jobRes.data.total_count);
    }
    if (cluRes.ok) {
      setCluster(cluRes.data);
      const nowSec = Math.floor(Date.now() / 1000);
      const liveWorkers = cluRes.data.workers ?? [];
      if (liveWorkers.length > 0) {
        const entryMap: Record<string, WorkerSampleMetric> = {};
        for (const w of liveWorkers) {
          entryMap[w.worker_id] = {
            worker_id: w.worker_id,
            activeTasks: w.active_tasks,
            slotCapacity: w.slot_capacity,
            cacheMemBytes: w.cache?.managed_memory_bytes ?? 0,
            cacheHitPct: computeCacheHitPct(w.cache),
          };
        }
        setWorkerHistory((prev) => {
          const next = [...prev, { tsSec: nowSec, workers: entryMap }];
          return next.length > 720 ? next.slice(-720) : next;
        });
      }
    }
    if (qryRes.ok) setQueries(qryRes.data.queries);
    if (cacRes.ok) setCache(cacRes.data);

    const anyForbidden =
      (!cluRes.ok && cluRes.status === 403) ||
      (!cacRes.ok && cacRes.status === 403);
    setAdminForbidden(anyForbidden);
    setLastUpdatedMs(Date.now());
    setRefreshing(false);
  }, []);

  // Initial load & refresh whenever authEpoch advances
  useEffect(() => {
    void refreshAll();
  }, [authEpoch, refreshAll]);

  // Configurable auto-refresh timer (resets cleanly on manual refresh)
  useEffect(() => {
    if (pollIntervalMs <= 0) return;
    const id = window.setInterval(() => {
      if (document.hidden || authOpen) return;
      void refreshAll(false);
    }, pollIntervalMs);
    return () => window.clearInterval(id);
  }, [pollIntervalMs, authOpen, pollResetTick, refreshAll]);

  // Global keyboard shortcuts (Cmd/Ctrl+K, Cmd/Ctrl+1..6)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setCmdkOpen((v) => !v);
        return;
      }
      if ((e.metaKey || e.ctrlKey) && !e.shiftKey && !e.altKey) {
        const idx = Number(e.key) - 1;
        if (idx >= 0 && idx < PAGE_ORDER.length) {
          e.preventDefault();
          setPage(PAGE_ORDER[idx]);
        }
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  function handleSignOut() {
    clearBearerToken();
    refreshAbortRef.current?.abort();
    setHasBearer(false);
    setWorkspaceText("");
    setWorkspaceOpen(false);
    setCluster(null);
    setCatalog(null);
    setQueries([]);
    setJobs([]);
    setJobsTotal(0);
    setCache(null);
    setWorkerHistory([]);
    setLastUpdatedMs(null);
    setAuthEpoch((e) => e + 1);
    setAuthOpen(true);
    pushToast("Signed out and cleared session token", "warn");
  }

  function updateActiveSql(nextSql: string) {
    setSqlTabs((prev) =>
      prev.map((t) => (t.id === activeTabId ? { ...t, sql: nextSql } : t)),
    );
  }

  function handleAddTab(initialSql = "", titleOverride?: string) {
    const n = tabSeqRef.current++;
    const id = `tab-${n}`;
    setSqlTabs((prev) => [...prev, { id, title: titleOverride ?? `Query ${n}`, sql: initialSql }]);
    setActiveTabId(id);
  }

  function handleRenameTab(id: string, nextTitle: string) {
    const clean = nextTitle.trim();
    if (!clean) return;
    setSqlTabs((prev) => prev.map((t) => (t.id === id ? { ...t, title: clean } : t)));
  }

  function handleDuplicateTab(id: string) {
    const src = sqlTabs.find((t) => t.id === id);
    if (!src) return;
    handleAddTab(src.sql, `${src.title} copy`);
  }

  function handleCloseTab(id: string) {
    setSqlTabs((prev) => {
      if (prev.length <= 1) return prev;
      const idx = prev.findIndex((t) => t.id === id);
      const next = prev.filter((t) => t.id !== id);
      if (id === activeTabId) {
        const fallback = next[Math.max(0, idx - 1)] ?? next[0];
        setActiveTabId(fallback.id);
      }
      return next;
    });
  }

  function handleOpenSql(nextSql: string) {
    updateActiveSql(nextSql);
    setPage("sql");
  }

  function handleOpenJobInStudio(job: JobRecord, dock: "results" | "profile" | "rbo" | "plans" = "profile") {
    updateActiveSql(job.sql);
    setImportedJob(job);
    setImportedDockTab(job.profile ? dock : "results");
    setPage("sql");
  }

  function handleInspectQueryId(queryId: number) {
    const matchingJob = jobs.find((j) => j.job_id === queryId);
    if (matchingJob) {
      handleOpenJobInStudio(matchingJob, "profile");
      return;
    }
    const matchingQuery = queries.find((q) => q.query_id === queryId);
    if (matchingQuery) {
      const synthetic: JobRecord = {
        job_id: matchingQuery.query_id,
        sql: matchingQuery.sql,
        state: matchingQuery.status.toUpperCase(),
        routing_mode: matchingQuery.routing_mode,
        wall_ms: matchingQuery.wall_ms,
        total_rows: matchingQuery.rows_out,
        bytes_scanned: matchingQuery.bytes_scanned,
        pruned_row_groups: matchingQuery.pruned_row_groups,
        pruned_files: matchingQuery.pruned_files,
        schema: [],
        coordinator_id: "",
        logical_plan: matchingQuery.logical_plan,
        optimized_plan: matchingQuery.optimized_plan,
        physical_plan: matchingQuery.physical_plan,
        rbo_trace: matchingQuery.rbo_trace,
        profile: matchingQuery.profile,
        error: matchingQuery.error,
      };
      handleOpenJobInStudio(synthetic, "profile");
    }
  }

  const tableCount = catalog
    ? catalog.tables.length +
      Object.values(catalog.catalogs || {}).reduce((acc, list) => acc + list.length, 0)
    : 0;
  const workerCount = cluster?.workers.length ?? 0;

  const navItems: {
    id: PageId;
    label: string;
    group: "Workspace" | "Infrastructure";
    icon: typeof LayoutDashboard;
    badge?: number;
    shortcut: string;
  }[] = [
    { id: "overview", label: "Overview", group: "Workspace", icon: LayoutDashboard, shortcut: "⌘1" },
    { id: "sql", label: "SQL Studio", group: "Workspace", icon: Terminal, shortcut: "⌘2" },
    { id: "jobs", label: "Jobs & Batch", group: "Workspace", icon: Activity, badge: jobsTotal, shortcut: "⌘3" },
    { id: "sources", label: "Data Sources", group: "Infrastructure", icon: Database, badge: tableCount, shortcut: "⌘4" },
    { id: "cluster", label: "Cluster", group: "Infrastructure", icon: Server, badge: workerCount, shortcut: "⌘5" },
    { id: "cache", label: "Cache", group: "Infrastructure", icon: BarChart3, shortcut: "⌘6" },
  ];

  const healthy = healthz?.status === "ok" && !readyz?.draining;
  const agoSec = lastUpdatedMs != null ? Math.max(0, Math.floor((Date.now() - lastUpdatedMs) / 1000)) : null;
  const updatedLabel = refreshing
    ? "Updating..."
    : agoSec == null
      ? "Not synced"
      : agoSec < 2
        ? "Updated just now"
        : `Updated ${agoSec}s ago`;

  return (
    <div className="flex h-screen w-screen overflow-hidden">
      {/* Mobile Drawer Backdrop */}
      {mobileNavOpen && (
        <div
          className="fixed inset-0 z-30 lg:hidden"
          style={{ background: "rgba(15, 23, 42, 0.4)" }}
          onClick={() => setMobileNavOpen(false)}
        />
      )}

      {/* Left Sidebar Rail */}
      <aside
        id="sidebar"
        className={`fixed inset-y-0 left-0 z-40 flex shrink-0 flex-col transition-all lg:static ${
          mobileNavOpen ? "translate-x-0" : "-translate-x-full lg:translate-x-0"
        }`}
        style={{
          width: sidebarCollapsed ? 60 : 232,
          background: "var(--rail-bg)",
          borderRight: "var(--bw) solid var(--border)",
        }}
      >
        {/* Brand Header */}
        <div
          className="flex h-[50px] items-center justify-between px-3"
          style={{ borderBottom: "1px solid var(--border-soft)" }}
        >
          <div className="flex min-w-0 items-center gap-2.5">
            <div className="nb-mark" title="GooseDB">G</div>
            {!sidebarCollapsed && (
              <div className="min-w-0">
                <div className="flex items-center gap-1.5">
                  <span className="text-[14.5px] font-black tracking-tight">goose</span>
                  <span className="pill !py-0 !text-[9.5px]">{cluster?.mode ?? "serve"}</span>
                </div>
              </div>
            )}
          </div>
          {!sidebarCollapsed && (
            <button
              className="icon-btn hidden lg:inline-grid"
              title="Collapse sidebar"
              onClick={() => setSidebarCollapsed(true)}
            >
              <PanelLeftClose size={15} />
            </button>
          )}
        </div>

        {/* Quick Jump Button */}
        <div className="px-2.5 pt-3 pb-1">
          <button
            className={`flex h-[32px] w-full items-center gap-2 rounded px-2.5 text-[12px] ${sidebarCollapsed ? "rail-tip" : ""}`}
            style={{
              background: "var(--surface)",
              border: "1px solid var(--border-soft)",
              color: "var(--ink-3)",
              justifyContent: sidebarCollapsed ? "center" : "flex-start",
            }}
            onClick={() => setCmdkOpen(true)}
            title="Quick Jump (Cmd/Ctrl+K)"
            aria-label="Quick Jump"
            data-tip="Quick Jump"
          >
            <Search size={13} />
            {!sidebarCollapsed && (
              <>
                <span className="flex-1 text-left">Quick jump...</span>
                <span className="pill !px-1.5 !py-0 !text-[10px]">⌘K</span>
              </>
            )}
          </button>
        </div>

        {/* Nav Groups */}
        <nav className={`flex flex-1 flex-col gap-4 px-2.5 py-3 ${sidebarCollapsed ? "overflow-visible" : "overflow-y-auto"}`}>
          {(["Workspace", "Infrastructure"] as const).map((grp) => (
            <div key={grp} className="flex flex-col gap-1">
              {!sidebarCollapsed && (
                <div
                  className="mono px-2.5 pb-0.5 text-[10px] font-bold uppercase tracking-wider"
                  style={{ color: "var(--ink-muted)" }}
                >
                  {grp}
                </div>
              )}
              {navItems
                .filter((it) => it.group === grp)
                .map((it) => {
                  const Icon = it.icon;
                  const active = page === it.id;
                  return (
                    <button
                      key={it.id}
                      className={`nav-btn ${active ? "active" : ""} ${sidebarCollapsed ? "rail-tip" : ""}`}
                      style={sidebarCollapsed ? { justifyContent: "center", padding: 0 } : undefined}
                      title={it.label}
                      aria-label={it.label}
                      data-tip={it.label}
                      onClick={() => {
                        setPage(it.id);
                        setMobileNavOpen(false);
                      }}
                    >
                      <Icon size={15} className="shrink-0" />
                      {!sidebarCollapsed && (
                        <>
                          <span className="min-w-0 flex-1 truncate">{it.label}</span>
                          {it.badge !== undefined && it.badge > 0 ? (
                            <span className={`pill !py-0 !text-[10px] ${active ? "accent" : ""}`}>
                              {it.badge}
                            </span>
                          ) : (
                            <span className="mono text-[10px]" style={{ color: "var(--ink-muted)" }}>
                              {it.shortcut}
                            </span>
                          )}
                        </>
                      )}
                    </button>
                  );
                })}
            </div>
          ))}
        </nav>

        {/* Sidebar Footer */}
        <div
          className="flex items-center justify-between gap-2 px-3 py-2.5 text-[11.5px]"
          style={{ borderTop: "1px solid var(--border-soft)", color: "var(--ink-3)" }}
        >
          <div className="flex min-w-0 items-center gap-2">
            <span
              className="inline-block h-2 w-2 shrink-0 rounded-full"
              style={{
                background: healthy ? "var(--ok)" : readyz?.draining ? "var(--warn)" : "var(--ink-muted)",
              }}
            />
            {!sidebarCollapsed && (
              <span className="truncate font-medium">
                {readyz?.draining ? "Draining" : healthy ? "Coordinator Ready" : "Connecting..."}
              </span>
            )}
          </div>
          {sidebarCollapsed && (
            <button
              className="icon-btn rail-tip"
              title="Expand navigation"
              aria-label="Expand navigation"
              data-tip="Expand navigation"
              onClick={() => setSidebarCollapsed(false)}
            >
              <PanelLeftOpen size={14} />
            </button>
          )}
        </div>
      </aside>

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        {/* Topbar */}
        <header
          className="flex h-[50px] shrink-0 items-center justify-between gap-3 px-4"
          style={{ background: "var(--surface)", borderBottom: "var(--bw) solid var(--border)" }}
        >
          <div className="flex min-w-0 items-center gap-2.5">
            <button
              className="icon-btn lg:hidden"
              onClick={() => setMobileNavOpen(true)}
              aria-label="Open navigation"
            >
              <Menu size={16} />
            </button>
            <h1 className="m-0 text-[15px] font-extrabold tracking-tight">
              {PAGE_TITLES[page].title}
            </h1>
          </div>

          <div className="flex items-center gap-2">
            {hasBearer && (
              <button id="btn-clear-auth" className="nb-btn nb-btn-sm" onClick={handleSignOut}>
                <LogOut size={12} />
                Sign out
              </button>
            )}

            <details className="workbench-menu">
              <summary className="icon-btn" aria-label="Settings" title="Settings">
                <Settings size={15} />
              </summary>
              <div className="menu-body settings-menu">
                <div className="px-1.5 pt-0.5 pb-1 text-[11px] font-medium" style={{ color: "var(--ink-3)" }}>
                  Appearance
                </div>
                <div className="nb-seg w-full" role="group" aria-label="Color palette">
                  {(["paper", "slate", "dark"] as const).map((p) => (
                    <button
                      key={p}
                      data-set-palette={p}
                      className={`flex-1 justify-center ${palette === p ? "active" : ""}`}
                      onClick={() => setPalette(p)}
                    >
                      {p.charAt(0).toUpperCase() + p.slice(1)}
                    </button>
                  ))}
                </div>
              </div>
            </details>
          </div>
        </header>

        {/* Active Page Body */}
        <main className="min-h-0 flex-1 overflow-hidden">
          {(() => {
            const refreshControl = (
              <RefreshControl
                updatedLabel={updatedLabel}
                lastUpdatedMs={lastUpdatedMs}
                pollIntervalMs={pollIntervalMs}
                refreshing={refreshing}
                onPollIntervalChange={(val) => {
                  setPollIntervalMs(val);
                  pushToast(val === 0 ? "Auto-refresh paused" : `Auto-refresh set to every ${val / 1000}s`);
                }}
                onRefresh={() => void refreshAll(true)}
              />
            );
            return (
              <>
                {page === "overview" && (
                  <OverviewPage
                    cluster={cluster}
                    cache={cache}
                    queries={queries}
                    healthz={healthz}
                    readyz={readyz}
                    adminForbidden={adminForbidden}
                    timeRange={timeRange}
                    onTimeRangeChange={setTimeRange}
                    refreshControl={refreshControl}
                    onOpenSql={handleOpenSql}
                    onInspectQueryId={handleInspectQueryId}
                    onNavigateSql={() => setPage("sql")}
                    onToast={pushToast}
                  />
                )}
                {page === "sql" && (
                  <SqlStudioPage
                    tabs={sqlTabs}
                    activeTabId={activeTabId}
                    onSelectTab={setActiveTabId}
                    onAddTab={() => handleAddTab()}
                    onRenameTab={handleRenameTab}
                    onDuplicateTab={handleDuplicateTab}
                    onCloseTab={handleCloseTab}
                    onSqlChange={updateActiveSql}
                    onInspectQueryId={handleInspectQueryId}
                    importedJob={importedJob}
                    importedDockTab={importedDockTab}
                    onClearImportedJob={() => {
                      setImportedJob(null);
                      setImportedDockTab(null);
                    }}
                    workspace={workspaceText}
                    onWorkspaceChange={setWorkspaceText}
                    workspaceOpen={workspaceOpen}
                    onWorkspaceOpenChange={setWorkspaceOpen}
                    catalog={catalog}
                    queries={queries}
                    jobs={jobs}
                    sandbox={cluster?.sandbox ?? null}
                    authEpoch={authEpoch}
                    onToast={pushToast}
                    onNavigateJobs={(jid) => {
                      if (jid != null) setSelectedJobId(jid);
                      setPage("jobs");
                    }}
                    onJobFinished={() => void refreshAll(false)}
                  />
                )}
                {page === "jobs" && (
                  <JobsPage
                    jobs={jobs}
                    totalCount={jobsTotal}
                    selectedJobId={selectedJobId}
                    onSelectJob={setSelectedJobId}
                    authEpoch={authEpoch}
                    refreshControl={refreshControl}
                    onReload={() => void refreshAll(true)}
                    onOpenJobInStudio={(j) => handleOpenJobInStudio(j, "profile")}
                    onToast={pushToast}
                  />
                )}
                {page === "sources" && (
                  <SourcesPage
                    catalog={catalog}
                    authEpoch={authEpoch}
                    refreshControl={refreshControl}
                    onOpenWorkspace={() => {
                      setWorkspaceOpen(true);
                      setPage("sql");
                    }}
                    onQuerySql={handleOpenSql}
                  />
                )}
                {page === "cluster" && (
                  <ClusterPage
                    cluster={cluster}
                    workerHistory={workerHistory}
                    healthz={healthz}
                    readyz={readyz}
                    timeRange={timeRange}
                    onTimeRangeChange={setTimeRange}
                    refreshControl={refreshControl}
                    adminForbidden={adminForbidden}
                    authEpoch={authEpoch}
                    onReload={() => void refreshAll(true)}
                    onToast={pushToast}
                  />
                )}
                {page === "cache" && (
                  <CachePage
                    cache={cache}
                    adminForbidden={adminForbidden}
                    refreshControl={refreshControl}
                  />
                )}
              </>
            );
          })()}
        </main>
      </div>

      {/* Native Auth Dialog */}
      <AuthDialog
        open={authOpen}
        onUnlocked={() => {
          setAuthOpen(false);
          setHasBearer(true);
          setAuthEpoch((e) => e + 1);
          pushToast("Console unlocked");
        }}
      />

      {/* Quick Jump Command Palette */}
      <CommandPalette
        open={cmdkOpen}
        onClose={() => setCmdkOpen(false)}
        catalog={catalog}
        onNavigate={setPage}
        onSetPalette={setPalette}
        onRefresh={() => void refreshAll(true)}
        onOpenWorkspace={() => {
          setWorkspaceOpen(true);
          setPage("sql");
        }}
        onQueryTable={handleOpenSql}
      />

      {/* Toast Stack */}
      <div id="toast-stack" className="fixed right-4 bottom-4 z-50 flex flex-col gap-2">
        {toasts.map((t) => (
          <div
            key={t.id}
            className="flex items-center gap-2 rounded px-3.5 py-2 text-[12px] font-semibold"
            style={{
              background: "var(--surface)",
              border: "var(--bw) solid var(--border)",
              boxShadow: "var(--shadow-sm)",
              color: "var(--ink)",
            }}
          >
            <span
              className="inline-block h-2 w-2 rounded-full"
              style={{
                background:
                  t.tone === "err" ? "var(--err)" : t.tone === "warn" ? "var(--warn)" : "var(--ok)",
              }}
            />
            <span>{t.message}</span>
          </div>
        ))}
      </div>
    </div>
  );
}
