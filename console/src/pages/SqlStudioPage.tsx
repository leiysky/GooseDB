import {
  Bookmark,
  ChevronDown,
  ChevronRight,
  Cloud,
  Download,
  Files,
  FolderOpen,
  HardDrive,
  PanelLeft,
  Play,
  Plus,
  SlidersHorizontal,
  Square,
  Table2,
  Trash2,
  Upload,
  X,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError } from "../api";
import {
  defaultCellState,
  NotebookCellsView,
  type NotebookCell,
  type NotebookCellKind,
  type NotebookCellState,
} from "../components/NotebookCells";
import {
  analyzeNotebook,
  buildCellInputs,
  collectWorkspaceTableNames,
  executionPlanForCell,
  executionPlanForStaleCells,
  isSqlCell,
  normalizeNotebookFilename,
  parseNotebookSql,
  readNotebookRunRecord,
  serializeNotebookSql,
  writeNotebookRunRecord,
} from "../lib/notebook";
import { HighlightedPlan, PlansTabs, ProfileDag, RboTraceView } from "../components/ProfileDag";
import { ResultGrid } from "../components/ResultGrid";
import { SqlEditor, type SqlEditorHandle } from "../components/SqlEditor";
import { TableSummaryPanel } from "../components/TableSummaryPanel";
import { WorkspaceEditor } from "../components/WorkspaceEditor";
import { makeEditorIssue, type EditorIssue } from "../lib/editorIssue";
import { pollUntilTerminal, RunGate } from "../lib/runGate";
import { invalidateTableSummaryCache, type TableSummaryTarget } from "../lib/tableSummary";
import {
  fmtBytes,
  fmtMs,
  fmtNum,
  isTerminalJobState,
  quoteIdent,
  SQL_SNIPPETS,
  statePillTone,
} from "../lib/format";
import {
  extractNamedParams,
  extractTargetStatement,
  parseByteSizeInput,
  parseParamValue,
  splitSqlStatements,
  type ParamEntry,
  type ParamKind,
} from "../lib/sql";
import type {
  CatalogView,
  FieldDto,
  JobRecord,
  NotebookMetaDto,
  QueryRecord,
  ResultViewQuery,
  SandboxPosture,
  SourceVersionDriftDto,
  SourceVersionDto,
  SqlLocation,
  StageExecutionMode,
  WorkspacePlan,
} from "../types";

export interface SqlWorksheetTab {
  id: string;
  title: string;
  sql: string;
}

interface SavedQueryItem {
  id: string;
  title: string;
  sql: string;
  updatedAtMs: number;
}

interface TabLimits {
  timeoutMs: string;
  memoryLimit: string;
  maxScanBytes: string;
}

interface FailedStatementInfo {
  index: number;
  total: number;
  line: number | null;
  message: string;
}

interface SucceededStatementResult {
  job: JobRecord;
  statementIndex: number;
  statementTotal: number;
  ranAtMs: number;
}

interface TabExecutionState {
  dockTab: "results" | "profile" | "rbo" | "plans";
  activeJob: JobRecord | null;
  runError: string | null;
  issue: EditorIssue | null;
  failedStatement: FailedStatementInfo | null;
  lastSucceeded: SucceededStatementResult | null;
  executedSql: string | null;
  ranAtMs: number | null;
  stageMode: StageExecutionMode;
  params: Record<string, ParamEntry>;
  limits: TabLimits;
}

const DEFAULT_LIMITS: TabLimits = { timeoutMs: "", memoryLimit: "", maxScanBytes: "" };

function defaultTabState(): TabExecutionState {
  return {
    dockTab: "results",
    activeJob: null,
    runError: null,
    issue: null,
    failedStatement: null,
    lastSucceeded: null,
    executedSql: null,
    ranAtMs: null,
    stageMode: "auto",
    params: {},
    limits: { ...DEFAULT_LIMITS },
  };
}

function lineNumberAtOffset(doc: string, offset: number | null): number | null {
  if (offset === null || offset < 0) return null;
  let line = 1;
  for (let i = 0; i < offset && i < doc.length; i += 1) {
    if (doc[i] === "\n") line += 1;
  }
  return line;
}

function storageBadgeForUri(uri: string | null | undefined): { scheme: string; remote: boolean } | null {
  if (!uri) return null;
  const lower = uri.toLowerCase();
  if (lower.startsWith("s3://") || lower.startsWith("s3a://")) return { scheme: "S3", remote: true };
  if (lower.startsWith("gs://") || lower.startsWith("gcs://")) return { scheme: "GCS", remote: true };
  if (lower.startsWith("az://") || lower.startsWith("abfs://") || lower.startsWith("abfss://")) {
    return { scheme: "Azure", remote: true };
  }
  if (lower.startsWith("http:") || lower.startsWith("https:")) return { scheme: "HTTP", remote: true };
  if (lower.startsWith("file://") || uri.startsWith("/") || uri.includes("/")) {
    return { scheme: "Local", remote: false };
  }
  return null;
}

const SAVED_QUERIES_KEY = "goose_console_saved_queries";
const TAB_CELLS_KEY = "goose_console_tab_cells";
const TAB_NOTEBOOK_META_KEY = "goose_console_tab_notebook_meta";

interface TabNotebookMeta {
  firstCellName?: string;
  title?: string;
  filename?: string;
  forceNotebook?: boolean;
}

function readTabNotebookMeta(): Record<string, TabNotebookMeta> {
  try {
    const raw = window.localStorage.getItem(TAB_NOTEBOOK_META_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as Record<string, TabNotebookMeta>;
    if (parsed && typeof parsed === "object") return parsed;
  } catch {
    // Ignore.
  }
  return {};
}

function readTabExtraCells(): Record<string, NotebookCell[]> {
  try {
    const raw = window.localStorage.getItem(TAB_CELLS_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as Record<string, NotebookCell[]>;
    if (parsed && typeof parsed === "object") return parsed;
  } catch {
    // Ignore.
  }
  return {};
}

function readSavedQueries(): SavedQueryItem[] {
  try {
    const raw = window.localStorage.getItem(SAVED_QUERIES_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw) as SavedQueryItem[];
    if (Array.isArray(parsed)) {
      return parsed.filter((q) => q && typeof q.id === "string" && typeof q.title === "string" && typeof q.sql === "string");
    }
  } catch {
    // Ignore.
  }
  return [];
}

const WORKSPACE_TEMPLATES: { label: string; dsl: string }[] = [
  { label: "+ Iceberg", dsl: 'mount lake iceberg "s3://bucket/warehouse"' },
  { label: "+ Directory", dsl: 'mount events directory "s3://bucket/events"' },
  { label: "+ Sample", dsl: 'mount tpch sample "tpch"' },
  { label: "+ S3 Secret", dsl: 'secret cred s3 { region = "us-east-1" }' },
];

interface SqlStudioPageProps {
  tabs: SqlWorksheetTab[];
  activeTabId: string;
  onSelectTab: (id: string) => void;
  onAddTab: () => void;
  onRenameTab: (id: string, nextTitle: string) => void;
  onDuplicateTab: (id: string) => void;
  onCloseTab: (id: string) => void;
  onSqlChange: (next: string) => void;
  onInspectQueryId: (queryId: number) => void;
  importedJob: JobRecord | null;
  importedDockTab: "results" | "profile" | "rbo" | "plans" | null;
  onClearImportedJob: () => void;
  workspace: string;
  onWorkspaceChange: (next: string) => void;
  workspaceOpen: boolean;
  onWorkspaceOpenChange: (open: boolean) => void;
  catalog: CatalogView | null;
  queries: QueryRecord[];
  jobs: JobRecord[];
  sandbox: SandboxPosture | null;
  authEpoch: number;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
  onNavigateJobs: (jobId?: number) => void;
  onJobFinished: () => void;
}

interface CatalogGroup {
  ns: string;
  items: TableSummaryTarget[];
}

export function SqlStudioPage({
  tabs,
  activeTabId,
  onSelectTab,
  onAddTab,
  onRenameTab,
  onDuplicateTab,
  onCloseTab,
  onSqlChange,
  onInspectQueryId,
  importedJob,
  importedDockTab,
  onClearImportedJob,
  workspace,
  onWorkspaceChange,
  workspaceOpen,
  onWorkspaceOpenChange,
  catalog,
  queries,
  jobs,
  sandbox,
  authEpoch,
  onToast,
  onNavigateJobs,
  onJobFinished,
}: SqlStudioPageProps) {
  const activeTab = tabs.find((t) => t.id === activeTabId) ?? tabs[0];
  const sql = activeTab?.sql ?? "";

  const editorRef = useRef<SqlEditorHandle | null>(null);
  const [selection, setSelection] = useState<{ from: number; to: number }>({ from: 0, to: 0 });
  const [editingTabId, setEditingTabId] = useState<string | null>(null);
  const [editingTitle, setEditingTitle] = useState("");

  const [explorerOpen, setExplorerOpen] = useState(false);
  const [explorerTab, setExplorerTab] = useState<"catalog" | "saved" | "history" | "snippets">("catalog");
  const [explorerFilter, setExplorerFilter] = useState("");
  const [historyFilter, setHistoryFilter] = useState<"ALL" | "OK" | "ERR">("ALL");
  const [collapsedNs, setCollapsedNs] = useState<Record<string, boolean>>({});
  const [expandedTables, setExpandedTables] = useState<Record<string, boolean>>({});
  const [templatesOpen, setTemplatesOpen] = useState(false);
  const [limitsOpen, setLimitsOpen] = useState(false);
  const [exportOpen, setExportOpen] = useState(false);
  const [activeResultView, setActiveResultView] = useState<ResultViewQuery | null>(null);
  const tabStripRef = useRef<HTMLDivElement | null>(null);
  const [tabStripWidth, setTabStripWidth] = useState(800);

  const [savedQueries, setSavedQueries] = useState<SavedQueryItem[]>(readSavedQueries);
  const importInputRef = useRef<HTMLInputElement | null>(null);

  const [wsStatus, setWsStatus] = useState<{ text: string; tone: "ok" | "err" | "" }>({
    text: "Ephemeral tab workspace",
    tone: "",
  });
  const [wsPlan, setWsPlan] = useState<WorkspacePlan | null>(null);
  const [wsFormatted, setWsFormatted] = useState<string | null>(null);
  const [wsPlanOpen, setWsPlanOpen] = useState(false);

  const [manualEditorPx, setManualEditorPx] = useState<number | null>(null);
  const [draggingSplit, setDraggingSplit] = useState(false);
  const splitContainerRef = useRef<HTMLDivElement | null>(null);
  const pageContainerRef = useRef<HTMLElement | null>(null);
  const [inspectedTable, setInspectedTable] = useState<TableSummaryTarget | null>(null);
  const [summaryPanelWidth, setSummaryPanelWidth] = useState(500);
  const [draggingSummarySplit, setDraggingSummarySplit] = useState(false);

  const [tabExtraCells, setTabExtraCells] = useState<Record<string, NotebookCell[]>>(readTabExtraCells);
  const [tabNotebookMeta, setTabNotebookMeta] = useState<Record<string, TabNotebookMeta>>(readTabNotebookMeta);
  const [cellStates, setCellStates] = useState<Record<string, NotebookCellState>>({});
  const cellStatesRef = useRef<Record<string, NotebookCellState>>({});
  cellStatesRef.current = cellStates;
  const [focusCellId, setFocusCellId] = useState<string | null>(null);
  const cellAbortsRef = useRef<Record<string, AbortController>>({});
  const cellSeqRef = useRef(1);
  const [serverNotebooks, setServerNotebooks] = useState<NotebookMetaDto[]>([]);
  const [notebooksEnabled, setNotebooksEnabled] = useState<boolean>(Boolean(sandbox?.notebooks_enabled));
  const [versionDriftsByTab, setVersionDriftsByTab] = useState<Record<string, SourceVersionDriftDto[]>>({});

  // Per-tab execution states keyed by tab ID
  const [tabStates, setTabStates] = useState<Record<string, TabExecutionState>>({});
  const currentTabState = tabStates[activeTabId] ?? defaultTabState();

  const updateTabState = useCallback(
    (tabId: string, updater: (prev: TabExecutionState) => TabExecutionState) => {
      setTabStates((prev) => ({
        ...prev,
        [tabId]: updater(prev[tabId] ?? defaultTabState()),
      }));
    },
    [],
  );

  const [runningTabId, setRunningTabId] = useState<string | null>(null);
  const [runStartMs, setRunStartMs] = useState<number | null>(null);
  const [elapsedMs, setElapsedMs] = useState(0);
  const running = runningTabId !== null;

  const runGateRef = useRef(new RunGate());

  useEffect(() => {
    const el = tabStripRef.current;
    if (!el) return;
    const measure = () => setTabStripWidth(el.clientWidth || 800);
    measure();
    const obs = new ResizeObserver(measure);
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  const closeWorkbenchMenus = useCallback(() => {
    for (const menu of document.querySelectorAll<HTMLDetailsElement>(".workbench-menu[open]")) {
      menu.open = false;
    }
    setTemplatesOpen(false);
    setLimitsOpen(false);
  }, []);

  useEffect(() => {
    function dismiss(event: MouseEvent | KeyboardEvent) {
      for (const menu of document.querySelectorAll<HTMLDetailsElement>(".workbench-menu[open]")) {
        if (
          event instanceof KeyboardEvent
            ? event.key === "Escape"
            : event.target instanceof Node && !menu.contains(event.target)
        ) {
          menu.open = false;
        }
      }
    }
    document.addEventListener("click", dismiss);
    document.addEventListener("keydown", dismiss);
    return () => {
      document.removeEventListener("click", dismiss);
      document.removeEventListener("keydown", dismiss);
    };
  }, []);

  // Persist saved queries & notebook extra cells to localStorage
  useEffect(() => {
    try {
      window.localStorage.setItem(SAVED_QUERIES_KEY, JSON.stringify(savedQueries));
    } catch {
      // Ignore.
    }
  }, [savedQueries]);

  useEffect(() => {
    try {
      window.localStorage.setItem(TAB_CELLS_KEY, JSON.stringify(tabExtraCells));
    } catch {
      // Ignore.
    }
  }, [tabExtraCells]);

  useEffect(() => {
    try {
      window.localStorage.setItem(TAB_NOTEBOOK_META_KEY, JSON.stringify(tabNotebookMeta));
    } catch {
      // Ignore.
    }
  }, [tabNotebookMeta]);

  const refreshServerNotebooks = useCallback(async () => {
    try {
      const res = await api.listNotebooks();
      setNotebooksEnabled(Boolean(res.enabled));
      setServerNotebooks(res.notebooks ?? []);
    } catch {
      // Ignore transient errors when server notebooks are unavailable.
    }
  }, []);

  useEffect(() => {
    if (sandbox?.notebooks_enabled !== undefined) {
      setNotebooksEnabled(Boolean(sandbox.notebooks_enabled));
    }
    void refreshServerNotebooks();
  }, [authEpoch, sandbox?.notebooks_enabled, refreshServerNotebooks]);

  // 100ms elapsed ticker while running
  useEffect(() => {
    if (!running || runStartMs == null) return;
    setElapsedMs(Date.now() - runStartMs);
    const id = window.setInterval(() => {
      setElapsedMs(Date.now() - runStartMs);
    }, 100);
    return () => window.clearInterval(id);
  }, [running, runStartMs]);

  // Prune stale tab states when tabs are closed
  useEffect(() => {
    const ids = new Set(tabs.map((t) => t.id));
    setTabStates((prev) => {
      const next: Record<string, TabExecutionState> = {};
      let pruned = false;
      for (const [k, v] of Object.entries(prev)) {
        if (ids.has(k)) next[k] = v;
        else pruned = true;
      }
      return pruned ? next : prev;
    });
  }, [tabs]);

  // When a job is imported from Jobs/Overview, populate active tab state immediately!
  useEffect(() => {
    if (!importedJob) return;
    updateTabState(activeTabId, (prev) => ({
      ...prev,
      activeJob: importedJob,
      runError: importedJob.error ?? null,
      issue: null,
      executedSql: importedJob.sql ?? null,
      ranAtMs: importedJob.finished_at_ms ?? importedJob.started_at_ms ?? Date.now(),
      dockTab: importedDockTab ?? prev.dockTab,
    }));
    onClearImportedJob();
  }, [importedJob, importedDockTab, activeTabId, onClearImportedJob, updateTabState]);

  // Cancel any in-flight poll or result fetch when authEpoch changes (sign-out/unlock).
  useEffect(() => {
    runGateRef.current.invalidate();
    setRunningTabId(null);
    setRunStartMs(null);
    invalidateTableSummaryCache();
  }, [authEpoch]);

  // Drag resizer for Editor / Output split.
  useEffect(() => {
    if (!draggingSplit) return;
    const onMove = (e: MouseEvent) => {
      const box = splitContainerRef.current?.getBoundingClientRect();
      if (!box || box.height <= 0) return;
      const nextPx = Math.min(Math.round(box.height * 0.72), Math.max(110, Math.round(e.clientY - box.top)));
      setManualEditorPx(nextPx);
    };
    const onUp = () => setDraggingSplit(false);
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    return () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
  }, [draggingSplit]);

  // Drag resizer for right-hand Table Summary side panel.
  useEffect(() => {
    if (!draggingSummarySplit) return;
    const onMove = (e: MouseEvent) => {
      const box = pageContainerRef.current?.getBoundingClientRect();
      if (!box || box.width <= 0) return;
      const maxWidth = Math.min(760, Math.max(380, Math.round(box.width * 0.58)));
      const nextWidth = Math.min(maxWidth, Math.max(340, Math.round(box.right - e.clientX)));
      setSummaryPanelWidth(nextWidth);
    };
    const onUp = () => setDraggingSummarySplit(false);
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    return () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
  }, [draggingSummarySplit]);

  // Close popovers on outside click.
  useEffect(() => {
    if (!templatesOpen && !limitsOpen && !exportOpen) return;
    const close = () => {
      setTemplatesOpen(false);
      setLimitsOpen(false);
      setExportOpen(false);
    };
    window.addEventListener("click", close);
    return () => window.removeEventListener("click", close);
  }, [templatesOpen, limitsOpen, exportOpen]);

  const targetStmt = useMemo(
    () => extractTargetStatement(sql, selection.from, selection.to, false),
    [sql, selection],
  );

  const detectedParams = useMemo(() => extractNamedParams(targetStmt.sql || sql), [targetStmt.sql, sql]);

  const activeLimitsCount = useMemo(() => {
    const l = currentTabState.limits;
    return [l.timeoutMs, l.memoryLimit, l.maxScanBytes].filter((v) => v.trim().length > 0).length;
  }, [currentTabState.limits]);

  const effectiveMaxScanBytes = useMemo(() => {
    const tabScan = parseByteSizeInput(currentTabState.limits.maxScanBytes);
    const sandboxScan = sandbox?.default_max_scan_bytes ?? null;
    if (tabScan != null && tabScan > 0 && sandboxScan != null && sandboxScan > 0) {
      return Math.min(tabScan, sandboxScan);
    }
    if (tabScan != null && tabScan > 0) return tabScan;
    if (sandboxScan != null && sandboxScan > 0) return sandboxScan;
    return null;
  }, [currentTabState.limits.maxScanBytes, sandbox?.default_max_scan_bytes]);

  const catalogGroups = useMemo<CatalogGroup[]>(() => {
    const map = new Map<string, CatalogGroup["items"]>();
    const add = (
      fq: string,
      kind: string,
      opts: {
        recordName?: string;
        rows?: number | null;
        bytes?: number | null;
        location?: string | null;
        paths?: string[];
        partitionBy?: string[];
        snapshotId?: number | null;
        formatVersion?: number | null;
        fields?: FieldDto[];
      } = {},
    ) => {
      const parts = fq.split(".");
      const ns = parts.length > 1 ? parts.slice(0, -1).join(".") : "default";
      const name = parts[parts.length - 1] ?? fq;
      const list = map.get(ns) ?? [];
      if (!list.some((x) => x.fq === fq)) {
        list.push({
          name,
          fq,
          namespace: ns,
          kind,
          recordName: opts.recordName,
          rows: opts.rows,
          bytes: opts.bytes,
          location: opts.location,
          paths: opts.paths ?? [],
          partitionBy: opts.partitionBy ?? [],
          snapshotId: opts.snapshotId,
          formatVersion: opts.formatVersion,
          fields: opts.fields ?? [],
        });
        map.set(ns, list);
      }
    };
    if (catalog) {
      for (const t of catalog.tables) {
        const fq = t.namespace && !t.name.includes(".") ? `${t.namespace}.${t.name}` : t.name;
        add(fq, t.kind, {
          recordName: t.name,
          rows: t.estimated_rows,
          bytes: t.estimated_bytes,
          location: t.location,
          paths: t.paths ?? [],
          partitionBy: t.partition_by ?? [],
          snapshotId: t.snapshot_id,
          formatVersion: t.format_version,
          fields: t.schema_fields ?? [],
        });
      }
      for (const [catName, members] of Object.entries(catalog.catalogs || {})) {
        for (const m of members) {
          const fq = m.includes(".") ? m : `${catName}.${m}`;
          add(fq, catName === "sample" ? "sample" : "mount");
        }
      }
    }
    if (wsPlan?.mounts.length) {
      for (const mount of wsPlan.mounts) {
        const list = map.get("workspace") ?? [];
        const fq = `workspace.${mount.name}`;
        if (!list.some((x) => x.fq === fq)) {
          list.push({
            name: mount.name,
            fq,
            namespace: "workspace",
            kind: mount.kind,
            location: mount.uri,
            paths: mount.tables?.map((t) => `${mount.name}.${t}`) ?? [],
            partitionBy: [],
            fields: [],
          });
          map.set("workspace", list);
        }
      }
    }
    const q = explorerFilter.trim().toLowerCase();
    return Array.from(map.entries())
      .map(([ns, items]) => ({
        ns,
        items: items.filter(
          (it) =>
            !q ||
            it.fq.toLowerCase().includes(q) ||
            (it.location?.toLowerCase().includes(q) ?? false) ||
            it.paths.some((p) => p.toLowerCase().includes(q)) ||
            it.fields.some((f) => f.name.toLowerCase().includes(q)),
        ),
      }))
      .filter((g) => g.items.length > 0);
  }, [catalog, wsPlan, explorerFilter]);

  // Keep inspected table metadata fresh when catalog refreshes (e.g. new snapshot_id).
  const activeInspectedTable = useMemo<TableSummaryTarget | null>(() => {
    if (!inspectedTable) return null;
    for (const grp of catalogGroups) {
      const fresh = grp.items.find((it) => it.fq === inspectedTable.fq);
      if (fresh) return fresh;
    }
    return inspectedTable;
  }, [inspectedTable, catalogGroups]);

  const historyItems = useMemo(() => {
    const q = explorerFilter.trim().toLowerCase();
    const matchTone = (status: string) => {
      if (historyFilter === "ALL") return true;
      const s = status.toUpperCase();
      if (historyFilter === "OK") return s === "OK" || s === "SUCCEEDED";
      return s === "ERROR" || s === "FAILED" || s === "CANCELLED";
    };
    if (queries.length > 0) {
      return queries
        .slice(0, 100)
        .filter((r) => matchTone(r.status) && (!q || r.sql.toLowerCase().includes(q) || String(r.query_id).includes(q)))
        .map((r) => ({
          id: `q-${r.query_id}`,
          queryId: r.query_id,
          label: `#${r.query_id}`,
          sql: r.sql,
          status: r.status,
          wall: fmtMs(r.wall_ms),
          rows: r.rows_out,
        }));
    }
    return jobs
      .slice(0, 100)
      .filter((j) => matchTone(j.state) && (!q || j.sql.toLowerCase().includes(q) || String(j.job_id).includes(q)))
      .map((j) => ({
        id: `j-${j.job_id}`,
        queryId: j.job_id,
        label: `#${j.job_id}`,
        sql: j.sql,
        status: j.state,
        wall: fmtMs(j.wall_ms),
        rows: j.total_rows,
      }));
  }, [queries, jobs, explorerFilter, historyFilter]);

  const filteredSavedQueries = useMemo(() => {
    const q = explorerFilter.trim().toLowerCase();
    return savedQueries.filter(
      (s) => !q || s.title.toLowerCase().includes(q) || s.sql.toLowerCase().includes(q),
    );
  }, [savedQueries, explorerFilter]);

  const executeQuery = useCallback(
    async (mode: "run" | "explain" | "async", sqlOverride?: string, forceAll = false) => {
      const targetTabId = activeTabId;
      const sel = editorRef.current?.getSelection() ?? selection;
      const docSnapshot = sql;
      const spans = splitSqlStatements(docSnapshot);
      const runSequence =
        !sqlOverride && mode === "run" && forceAll && spans.length > 1
          ? spans.map((sp, idx) => ({
              sql: sp.sql,
              from: docSnapshot.indexOf(sp.sql, sp.from),
              index: idx + 1,
              total: spans.length,
            }))
          : (() => {
              const extracted = sqlOverride
                ? {
                    from: sqlOverride.trim() === docSnapshot.trim() ? docSnapshot.indexOf(sqlOverride.trim()) : -1,
                    sql: sqlOverride.trim(),
                    mode: "all" as const,
                    statementCount: 1,
                    statementIndex: 1,
                  }
                : extractTargetStatement(docSnapshot, sel.from, sel.to, forceAll);
              const trimmed = extracted.sql.trim();
              return trimmed
                ? [
                    {
                      sql: trimmed,
                      from: extracted.from,
                      index: extracted.statementIndex,
                      total: Math.max(1, extracted.statementCount),
                    },
                  ]
                : [];
            })();

      if (runSequence.length === 0) {
        onToast("Enter a SQL statement first.", "warn");
        return;
      }

      // Build typed $params map if parameters are present
      const allParamNames = Array.from(new Set(runSequence.flatMap((s) => extractNamedParams(s.sql))));
      let paramsPayload: Record<string, unknown> | undefined;
      if (allParamNames.length > 0) {
        const parsedMap: Record<string, unknown> = {};
        for (const name of allParamNames) {
          const entry = currentTabState.params[name] ?? { raw: "", kind: "string" as ParamKind };
          const res = parseParamValue(entry);
          if (!res.ok) {
            onToast(`Parameter $${name}: ${res.error}`, "err");
            return;
          }
          parsedMap[name] = res.value;
        }
        paramsPayload = parsedMap;
      }

      // Parse optional per-query limits
      const { timeoutMs, memoryLimit, maxScanBytes } = currentTabState.limits;
      let parsedTimeout: number | undefined;
      if (timeoutMs.trim()) {
        const n = Number(timeoutMs.trim());
        if (!Number.isFinite(n) || n <= 0) {
          onToast("Timeout must be a positive number of milliseconds.", "err");
          return;
        }
        parsedTimeout = Math.round(n);
      }
      let parsedMem: number | undefined;
      if (memoryLimit.trim()) {
        const n = parseByteSizeInput(memoryLimit);
        if (n == null || n <= 0) {
          onToast('Invalid memory limit (e.g. "2 GiB", "512 MiB").', "err");
          return;
        }
        parsedMem = n;
      }
      let parsedScan: number | undefined;
      if (maxScanBytes.trim()) {
        const n = parseByteSizeInput(maxScanBytes);
        if (n == null || n <= 0) {
          onToast('Invalid max scan limit (e.g. "10 GiB").', "err");
          return;
        }
        parsedScan = n;
      }

      const ticket = runGateRef.current.begin();

      setRunningTabId(targetTabId);
      setRunStartMs(Date.now());
      updateTabState(targetTabId, (p) => ({
        ...p,
        activeJob: null,
        dockTab: "results",
        runError: null,
        issue: null,
        failedStatement: null,
        lastSucceeded: runSequence.length > 1 ? null : p.lastSucceeded,
      }));

      const wsTrim = workspace.trim();
      let lastOk: SucceededStatementResult | null = null;

      try {
        for (const step of runSequence) {
          let querySql = step.sql;
          const explainPrefix = mode === "explain" && !/^explain\b/i.test(querySql) ? 16 : 0;
          if (explainPrefix > 0) {
            querySql = `EXPLAIN VERBOSE ${querySql}`;
          }
          const issueFor = (message: string, location?: SqlLocation | null) =>
            makeEditorIssue(docSnapshot, querySql, step.from, explainPrefix, message, location);

          try {
            let job = await api.submitJob(
              {
                sql: querySql,
                workspace: wsTrim ? wsTrim : undefined,
                wait_ms: 0,
                params: paramsPayload,
                stage_execution_mode:
                  currentTabState.stageMode !== "auto" ? currentTabState.stageMode : undefined,
                timeout_ms: parsedTimeout,
                memory_limit: parsedMem,
                max_scan_bytes: parsedScan,
              },
              ticket.signal,
            );
            if (!ticket.isCurrent()) return;
            updateTabState(targetTabId, (p) => ({ ...p, activeJob: job }));

            if (mode === "async") {
              setRunningTabId(null);
              setRunStartMs(null);
              onJobFinished();
              onToast(`Submitted async job #${job.job_id}`);
              onNavigateJobs(job.job_id);
              return;
            }

            const finished = await pollUntilTerminal(
              job,
              (jobId, signal) => api.pollJob(jobId, 1000, signal),
              ticket,
              (update) => updateTabState(targetTabId, (p) => ({ ...p, activeJob: update })),
            );
            if (!finished) return;
            job = finished;

            if (job.state.toUpperCase() === "FAILED") {
              const errMsg = job.error || "Query failed.";
              const issue = issueFor(errMsg, job.sql_location);
              const line = lineNumberAtOffset(docSnapshot, issue.from ?? (step.from >= 0 ? step.from : null));
              updateTabState(targetTabId, (p) => ({
                ...p,
                runError: errMsg,
                issue,
                failedStatement: { index: step.index, total: step.total, line, message: issue.summary },
                lastSucceeded: lastOk ?? (p.lastSucceeded && p.lastSucceeded.statementIndex !== step.index ? p.lastSucceeded : null),
                executedSql: docSnapshot,
                ranAtMs: Date.now(),
              }));
              onJobFinished();
              return;
            }
            if (job.state.toUpperCase() === "CANCELLED") {
              onToast(`Job #${job.job_id} cancelled`, "warn");
              onJobFinished();
              return;
            }

            lastOk = {
              job,
              statementIndex: step.index,
              statementTotal: step.total,
              ranAtMs: Date.now(),
            };
            updateTabState(targetTabId, (p) => ({
              ...p,
              activeJob: job,
              lastSucceeded: lastOk,
              failedStatement: null,
              executedSql: docSnapshot,
              ranAtMs: lastOk!.ranAtMs,
              dockTab: mode === "explain" && !job.explain_text ? "plans" : "results",
            }));
          } catch (err) {
            if (!ticket.isCurrent()) return;
            const msg = err instanceof ApiError ? err.message : err instanceof Error ? err.message : String(err);
            const issue = issueFor(msg, err instanceof ApiError ? err.location : null);
            const line = lineNumberAtOffset(docSnapshot, issue.from ?? (step.from >= 0 ? step.from : null));
            updateTabState(targetTabId, (p) => ({
              ...p,
              runError: msg,
              issue,
              failedStatement: { index: step.index, total: step.total, line, message: issue.summary },
              lastSucceeded: lastOk ?? (p.lastSucceeded && p.lastSucceeded.statementIndex !== step.index ? p.lastSucceeded : null),
              executedSql: docSnapshot,
              ranAtMs: Date.now(),
            }));
            return;
          }
        }
        onJobFinished();
      } finally {
        if (ticket.isLatest()) {
          setRunningTabId(null);
          setRunStartMs(null);
        }
      }
    },
    [
      activeTabId,
      sql,
      selection,
      workspace,
      currentTabState.params,
      currentTabState.limits,
      currentTabState.stageMode,
      onJobFinished,
      onNavigateJobs,
      onToast,
      updateTabState,
    ],
  );

  const activeJob = currentTabState.activeJob;
  const runError = currentTabState.runError;
  const dockTab = currentTabState.dockTab;

  const extraCells = tabExtraCells[activeTabId] ?? [];
  const activeNbMeta = tabNotebookMeta[activeTabId] ?? {};
  const notebookMode = extraCells.length > 0 || Boolean(activeNbMeta.forceNotebook);
  const allNotebookCells: NotebookCell[] = useMemo(
    () =>
      notebookMode
        ? [{ id: `${activeTabId}:cell-0`, kind: "sql", name: activeNbMeta.firstCellName, sql }, ...extraCells]
        : [],
    [notebookMode, activeTabId, activeNbMeta.firstCellName, sql, extraCells],
  );
  const existingTableNames = useMemo(
    () => collectWorkspaceTableNames(catalog, wsPlan),
    [catalog, wsPlan],
  );
  const notebookAnalyses = useMemo(
    () => analyzeNotebook(allNotebookCells, cellStates, existingTableNames),
    [allNotebookCells, cellStates, existingTableNames],
  );
  const notebookTitle = activeNbMeta.title ?? activeTab.title;
  const notebookName = activeNbMeta.filename ?? normalizeNotebookFilename(activeTab.title);
  const activeVersionDrifts = versionDriftsByTab[activeTabId] ?? [];

  const updateNotebookMeta = useCallback(
    (tabId: string, patch: Partial<TabNotebookMeta>) => {
      setTabNotebookMeta((prev) => ({
        ...prev,
        [tabId]: { ...(prev[tabId] ?? {}), ...patch },
      }));
    },
    [],
  );

  const updateCellState = useCallback(
    (cellId: string, updater: (prev: NotebookCellState) => NotebookCellState) => {
      setCellStates((prev) => {
        const next = {
          ...prev,
          [cellId]: updater(prev[cellId] ?? defaultCellState()),
        };
        cellStatesRef.current = next;
        return next;
      });
    },
    [],
  );

  function handleAddCell(kind: NotebookCellKind = "sql") {
    const newId = `${activeTabId}:cell-${Date.now()}-${cellSeqRef.current++}`;
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: [...(prev[activeTabId] ?? []), { id: newId, kind, sql: "" }],
    }));
    // Carry existing primary result into Cell 1 state so nothing is lost on transition.
    if (!notebookMode && (activeJob || runError)) {
      const firstId = `${activeTabId}:cell-0`;
      setCellStates((prev) => {
        const next = {
          ...prev,
          [firstId]: {
            running: false,
            job: activeJob,
            runError,
            runErrorCode: activeJob?.error_code ?? null,
            issue: currentTabState.issue,
            executedSql: currentTabState.executedSql,
            ranAtMs: currentTabState.ranAtMs,
            usedUpstreamJobs: {},
          },
        };
        cellStatesRef.current = next;
        return next;
      });
    }
    setFocusCellId(newId);
  }

  function handleChangeNotebookCellSql(cellId: string, nextSql: string) {
    if (cellId === `${activeTabId}:cell-0`) {
      onSqlChange(nextSql);
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).map((c) => (c.id === cellId ? { ...c, sql: nextSql } : c)),
    }));
  }

  function handleChangeNotebookCellName(cellId: string, nextName: string) {
    if (cellId === `${activeTabId}:cell-0`) {
      updateNotebookMeta(activeTabId, { firstCellName: nextName });
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).map((c) => (c.id === cellId ? { ...c, name: nextName } : c)),
    }));
  }

  function handleDeleteNotebookCell(cellId: string) {
    cellAbortsRef.current[cellId]?.abort();
    delete cellAbortsRef.current[cellId];
    if (cellId === `${activeTabId}:cell-0`) {
      const [promoted, ...rest] = extraCells;
      if (promoted) {
        onSqlChange(promoted.sql);
        updateNotebookMeta(activeTabId, { firstCellName: promoted.name });
        setTabExtraCells((prev) => ({ ...prev, [activeTabId]: rest }));
      }
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).filter((c) => c.id !== cellId),
    }));
  }

  function handleMoveNotebookCell(cellId: string, delta: -1 | 1) {
    const list = allNotebookCells.map((c) => ({ ...c }));
    const idx = list.findIndex((c) => c.id === cellId);
    const target = idx + delta;
    if (idx < 0 || target < 0 || target >= list.length) return;
    [list[idx], list[target]] = [list[target], list[idx]];
    onSqlChange(list[0].sql);
    updateNotebookMeta(activeTabId, { firstCellName: list[0].name });
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: list.slice(1).map((c, i) => ({
        ...c,
        id: c.id === `${activeTabId}:cell-0` ? `${activeTabId}:cell-${Date.now()}-${i}` : c.id,
      })),
    }));
  }

  const runCellSequence = useCallback(
    async (indices: number[], clearDriftOnComplete = false) => {
      const liveStates: Record<string, NotebookCellState> = { ...cellStatesRef.current };
      const collectedVersions: SourceVersionDto[] = [];
      let allSucceeded = true;

      for (const idx of indices) {
        const targetCell = allNotebookCells[idx];
        if (!targetCell || !isSqlCell(targetCell)) continue;
        const cellSql = targetCell.sql ?? "";
        const trimmed = cellSql.trim();
        if (!trimmed) {
          if (indices.length === 1) {
            onToast("Enter a SQL statement first.", "warn");
          }
          continue;
        }
        const liveAnalyses = analyzeNotebook(allNotebookCells, liveStates, existingTableNames);
        const info = liveAnalyses[idx];
        if (info.nameError) {
          onToast(info.nameError, "err");
          allSucceeded = false;
          break;
        }
        if (info.forwardRefs.length > 0) {
          onToast(`Cell ${idx + 1} references later cell(s): ${info.forwardRefs.join(", ")}`, "err");
          allSucceeded = false;
          break;
        }
        const { inputs, usedUpstreamJobs, missingUpstream } = buildCellInputs(
          idx,
          allNotebookCells,
          liveAnalyses,
          liveStates,
        );
        if (missingUpstream.length > 0) {
          const msg = `Upstream cell(s) must run first: ${missingUpstream.join(", ")}`;
          updateCellState(targetCell.id, (p) => ({
            ...p,
            running: false,
            runError: msg,
            runErrorCode: "MISSING_UPSTREAM",
          }));
          onToast(msg, "warn");
          allSucceeded = false;
          break;
        }

        cellAbortsRef.current[targetCell.id]?.abort();
        const ctrl = new AbortController();
        cellAbortsRef.current[targetCell.id] = ctrl;
        updateCellState(targetCell.id, (p) => ({
          ...p,
          running: true,
          runError: null,
          runErrorCode: null,
          issue: null,
        }));
        const wsTrim = workspace.trim();
        const startOffset = cellSql.indexOf(trimmed);
        try {
          let job = await api.submitJob(
            {
              sql: trimmed,
              workspace: wsTrim ? wsTrim : undefined,
              wait_ms: 0,
              stage_execution_mode:
                currentTabState.stageMode !== "auto" ? currentTabState.stageMode : undefined,
              inputs: Object.keys(inputs).length > 0 ? inputs : undefined,
            },
            ctrl.signal,
          );
          while (!isTerminalJobState(job.state)) {
            job = await api.pollJob(job.job_id, 1000, ctrl.signal);
          }
          if (ctrl.signal.aborted) {
            allSucceeded = false;
            break;
          }
          if (job.state.toUpperCase() === "FAILED") {
            const errMsg = job.error || "Query failed.";
            const failedState: NotebookCellState = {
              running: false,
              job,
              runError: errMsg,
              runErrorCode: job.error_code ?? null,
              issue: makeEditorIssue(cellSql, trimmed, startOffset, 0, errMsg, job.sql_location),
              executedSql: cellSql,
              ranAtMs: Date.now(),
              usedUpstreamJobs,
            };
            liveStates[targetCell.id] = failedState;
            updateCellState(targetCell.id, () => failedState);
            onJobFinished();
            allSucceeded = false;
            break;
          }
          const okState: NotebookCellState = {
            running: false,
            job,
            runError: null,
            runErrorCode: null,
            issue: null,
            executedSql: cellSql,
            ranAtMs: Date.now(),
            usedUpstreamJobs,
          };
          liveStates[targetCell.id] = okState;
          updateCellState(targetCell.id, () => okState);
          if (job.source_versions && job.source_versions.length > 0) {
            collectedVersions.push(...job.source_versions);
          }
          onJobFinished();
        } catch (err) {
          if (ctrl.signal.aborted) {
            allSucceeded = false;
            break;
          }
          const msg = err instanceof ApiError ? err.message : err instanceof Error ? err.message : String(err);
          const errCode = err instanceof ApiError ? err.code ?? (err.status === 410 ? "EXPIRED" : null) : null;
          const errState: NotebookCellState = {
            ...(liveStates[targetCell.id] ?? defaultCellState()),
            running: false,
            runError: msg,
            runErrorCode: errCode,
            issue: makeEditorIssue(cellSql, trimmed, startOffset, 0, msg, err instanceof ApiError ? err.location : null),
            executedSql: cellSql,
            ranAtMs: Date.now(),
            usedUpstreamJobs,
          };
          liveStates[targetCell.id] = errState;
          updateCellState(targetCell.id, () => errState);
          allSucceeded = false;
          break;
        }
      }

      // Collect latest source versions across all succeeded cells in this notebook and persist in local run record.
      const allLatestVersions: SourceVersionDto[] = [...collectedVersions];
      for (const c of allNotebookCells) {
        const sv = liveStates[c.id]?.job?.source_versions;
        if (sv && sv.length > 0) allLatestVersions.push(...sv);
      }
      if (allLatestVersions.length > 0) {
        const runKey = normalizeNotebookFilename(notebookName);
        writeNotebookRunRecord(runKey, allLatestVersions);
      }
      if (clearDriftOnComplete && allSucceeded) {
        setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] }));
      }
    },
    [
      activeTabId,
      allNotebookCells,
      currentTabState.stageMode,
      existingTableNames,
      notebookName,
      onJobFinished,
      onToast,
      updateCellState,
      workspace,
    ],
  );

  const runNotebookCell = useCallback(
    async (cellId: string, includeStaleUpstream = false) => {
      const idx = allNotebookCells.findIndex((c) => c.id === cellId);
      if (idx < 0) return;
      const plan = executionPlanForCell(idx, notebookAnalyses, cellStatesRef.current, includeStaleUpstream);
      await runCellSequence(plan, false);
    },
    [allNotebookCells, notebookAnalyses, runCellSequence],
  );

  async function runAllNotebookCells() {
    const indices = allNotebookCells
      .map((c, idx) => (isSqlCell(c) && c.sql.trim() ? idx : -1))
      .filter((idx) => idx >= 0);
    await runCellSequence(indices, true);
  }

  async function runStaleNotebookCells() {
    const indices = executionPlanForStaleCells(allNotebookCells, notebookAnalyses, cellStatesRef.current);
    if (indices.length === 0) {
      onToast("All cells are up to date.", "ok");
      return;
    }
    await runCellSequence(indices, false);
  }

  function downloadNotebookFile(filename: string, content: string) {
    const blob = new Blob([content], { type: "text/plain;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  }

  async function handleSaveNotebook() {
    const filename = normalizeNotebookFilename(notebookName);
    updateNotebookMeta(activeTabId, { filename, title: notebookTitle, forceNotebook: true });
    const content = serializeNotebookSql({
      title: notebookTitle,
      workspace,
      cells: allNotebookCells,
    });
    if (!notebooksEnabled) {
      downloadNotebookFile(filename, content);
      onToast(`Downloaded ${filename}`, "ok");
      return;
    }
    try {
      await api.saveNotebook(filename, content);
      await refreshServerNotebooks();
      onToast(`Saved ${filename} to Workspace notebooks/`, "ok");
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Failed to save notebook";
      onToast(msg, "err");
    }
  }

  function handleExportNotebookFile() {
    const filename = normalizeNotebookFilename(notebookName);
    const content = serializeNotebookSql({
      title: notebookTitle,
      workspace,
      cells: allNotebookCells,
    });
    downloadNotebookFile(filename, content);
    onToast(`Exported ${filename}`, "ok");
  }

  const loadParsedNotebook = useCallback(
    async (filename: string, rawText: string) => {
      const parsed = parseNotebookSql(rawText, activeTabId);
      const first = parsed.cells[0];
      const rest = parsed.cells.slice(1);
      onSqlChange(first?.sql ?? "");
      if (parsed.workspace !== undefined) {
        onWorkspaceChange(parsed.workspace);
      }
      if (parsed.title) {
        onRenameTab(activeTabId, parsed.title);
      }
      updateNotebookMeta(activeTabId, {
        firstCellName: first?.name,
        title: parsed.title ?? filename.replace(/\.goose\.sql$/i, ""),
        filename,
        forceNotebook: true,
      });
      setTabExtraCells((prev) => ({ ...prev, [activeTabId]: rest }));
      // Clear stale runtime state from previous notebook in this tab.
      setCellStates((prev) => {
        const next = { ...prev };
        for (const k of Object.keys(next)) {
          if (k.startsWith(`${activeTabId}:`)) delete next[k];
        }
        cellStatesRef.current = next;
        return next;
      });
      setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] }));

      const prior = readNotebookRunRecord(normalizeNotebookFilename(filename));
      if (prior && prior.sourceVersions.length > 0) {
        try {
          const check = await api.checkNotebookVersions({
            workspace: parsed.workspace.trim() || undefined,
            versions: prior.sourceVersions,
          });
          if (check.changed && check.changed.length > 0) {
            setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: check.changed }));
          }
        } catch {
          // Ignore version probe errors if workspace/sources are temporarily unreachable.
        }
      }
    },
    [activeTabId, onRenameTab, onSqlChange, onWorkspaceChange, updateNotebookMeta],
  );

  async function handleOpenServerNotebook(name: string) {
    try {
      const res = await api.getNotebook(name);
      await loadParsedNotebook(res.name, res.content);
      onToast(`Opened ${res.name}`, "ok");
    } catch (err) {
      onToast(err instanceof Error ? err.message : `Failed to open ${name}`, "err");
    }
  }

  async function handleDeleteServerNotebook(name: string) {
    try {
      await api.deleteNotebook(name);
      await refreshServerNotebooks();
      onToast(`Deleted ${name}`, "ok");
    } catch (err) {
      onToast(err instanceof Error ? err.message : `Failed to delete ${name}`, "err");
    }
  }

  function handleImportNotebookFile(file: File) {
    const reader = new FileReader();
    reader.onload = () => {
      const text = typeof reader.result === "string" ? reader.result : "";
      void loadParsedNotebook(normalizeNotebookFilename(file.name), text).then(() => {
        onToast(`Imported ${file.name}`, "ok");
      });
    };
    reader.readAsText(file);
  }

  function handleCancelNotebookCell(cellId: string) {
    const job = cellStates[cellId]?.job;
    cellAbortsRef.current[cellId]?.abort();
    if (job && !isTerminalJobState(job.state)) {
      void api.cancelJob(job.job_id).catch(() => {});
    }
    updateCellState(cellId, (p) => ({ ...p, running: false }));
  }

  async function handleCancel() {
    if (!activeJob) return;
    const tabId = activeTabId;
    const jobId = activeJob.job_id;
    // A run started while the cancel request is in flight owns the tab and the run state.
    const stillCurrent = runGateRef.current.snapshot();
    try {
      const updated = await api.cancelJob(jobId);
      if (!stillCurrent()) return;
      updateTabState(tabId, (p) => (p.activeJob?.job_id === jobId ? { ...p, activeJob: updated } : p));
      runGateRef.current.invalidate();
      setRunningTabId(null);
      setRunStartMs(null);
      onToast(`Cancelled job #${jobId}`, "warn");
      onJobFinished();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cancel failed", "err");
    }
  }

  async function handleInspectWorkspace(showPlan: boolean) {
    const trimmed = workspace.trim();
    if (!trimmed) {
      setWsStatus({ text: "Workspace is empty", tone: "" });
      setWsPlan(null);
      setWsFormatted(null);
      setWsPlanOpen(false);
      return;
    }
    try {
      const res = await api.validateWorkspace(trimmed);
      setWsStatus({ text: `OK · ${res.declarations} declarations`, tone: "ok" });
      setWsPlan(res.plan ?? null);
      setWsFormatted(res.formatted ?? null);
      setWsPlanOpen(showPlan && Boolean(res.plan));
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Check failed";
      setWsStatus({ text: msg, tone: "err" });
      setWsPlan(null);
      setWsFormatted(null);
      setWsPlanOpen(false);
    }
  }

  async function handleExportJob(
    jobId: number,
    format: "csv" | "tsv" | "jsonl" | "json",
    view?: ResultViewQuery | null,
  ) {
    const hasView = Boolean(view && (view.sort || (view.filters && view.filters.length > 0)));
    try {
      const blob = await api.exportJobResults(jobId, format, view);
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `goose-job-${jobId}${hasView ? "-view" : ""}.${format}`;
      a.click();
      URL.revokeObjectURL(url);
      onToast(
        hasView
          ? `Exported filtered/sorted view for job #${jobId} as ${format.toUpperCase()}`
          : `Exported job #${jobId} as ${format.toUpperCase()}`,
      );
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Export failed", "err");
    }
  }

  async function handleExport(format: "csv" | "tsv" | "jsonl" | "json") {
    const exportTarget =
      activeJob?.state.toUpperCase() === "SUCCEEDED"
        ? activeJob
        : currentTabState.lastSucceeded?.job ?? activeJob;
    if (!exportTarget) return;
    await handleExportJob(exportTarget.job_id, format, activeResultView);
  }

  function handleSaveCurrentQuery() {
    const body = sql.trim();
    if (!body) {
      onToast("Nothing to save in active worksheet.", "warn");
      return;
    }
    const title = activeTab?.title || `Query ${savedQueries.length + 1}`;
    const existing = savedQueries.find((s) => s.title === title);
    const now = Date.now();
    if (existing) {
      setSavedQueries((prev) =>
        prev.map((s) => (s.id === existing.id ? { ...s, sql: body, updatedAtMs: now } : s)),
      );
      onToast(`Updated saved query "${title}"`);
    } else {
      setSavedQueries((prev) => [
        { id: `sq-${now}`, title, sql: body, updatedAtMs: now },
        ...prev,
      ]);
      onToast(`Saved "${title}" to Saved Queries`);
    }
  }

  function handleExportSavedQueries() {
    const blob = new Blob([JSON.stringify(savedQueries, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = "goose-saved-queries.json";
    a.click();
    URL.revokeObjectURL(url);
    onToast(`Exported ${savedQueries.length} saved queries`);
  }

  function handleImportSavedQueries(file: File) {
    file
      .text()
      .then((txt) => {
        const parsed = JSON.parse(txt) as SavedQueryItem[];
        if (!Array.isArray(parsed)) throw new Error("Expected a JSON array of saved queries");
        const valid = parsed.filter(
          (x) => x && typeof x.title === "string" && typeof x.sql === "string",
        );
        setSavedQueries((prev) => {
          const byTitle = new Map(prev.map((q) => [q.title, q]));
          for (const item of valid) {
            byTitle.set(item.title, {
              id: item.id || `sq-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
              title: item.title,
              sql: item.sql,
              updatedAtMs: item.updatedAtMs || Date.now(),
            });
          }
          return Array.from(byTitle.values());
        });
        onToast(`Imported ${valid.length} saved queries`);
      })
      .catch((err) => {
        onToast(err instanceof Error ? err.message : "Failed to import saved queries", "err");
      });
  }

  function applySnippet(snippet: (typeof SQL_SNIPPETS)[number]) {
    onSqlChange(snippet.sql);
    closeWorkbenchMenus();
    if (snippet.isTemplate && sandbox?.local_path_confinement) {
      onToast("Local path confinement is active — adjust URI or configure a workspace mount.", "warn");
    }
  }

  const modKey = /Mac/.test(navigator.platform) ? "⌘" : "Ctrl";
  const maxVisibleTabs = Math.max(1, Math.floor((tabStripWidth - 110) / 116));
  const { visibleTabs, overflowTabs } = useMemo(() => {
    if (tabs.length <= maxVisibleTabs) {
      return { visibleTabs: tabs, overflowTabs: [] as SqlWorksheetTab[] };
    }
    const visible = tabs.slice(0, maxVisibleTabs);
    const activeIdx = tabs.findIndex((t) => t.id === activeTabId);
    if (activeIdx >= maxVisibleTabs) {
      visible[maxVisibleTabs - 1] = tabs[activeIdx];
    }
    const visibleIds = new Set(visible.map((t) => t.id));
    return {
      visibleTabs: visible,
      overflowTabs: tabs.filter((t) => !visibleIds.has(t.id)),
    };
  }, [tabs, activeTabId, maxVisibleTabs]);

  const prog = activeJob?.progress;
  const displayJob =
    activeJob?.state.toUpperCase() === "SUCCEEDED"
      ? activeJob
      : currentTabState.lastSucceeded?.job ?? null;
  const showInsight =
    (prog?.active_workers ?? 0) > 1 ||
    (displayJob?.state === "SUCCEEDED" &&
      (displayJob.needed_workers ?? 0) > 1 &&
      displayJob.routing_mode?.toLowerCase().includes("distributed")) ||
    (displayJob?.profile?.shuffle?.edges?.length ?? 0) > 0
      ? "Multiple workers"
      : (prog?.spilled_bytes ?? 0) > 0 || Boolean(displayJob?.result?.spilled)
        ? "Spilled to disk"
        : (displayJob?.wall_ms ?? 0) >= 2000
          ? "Slow query"
          : "";
  const resultStale = Boolean(
    currentTabState.executedSql !== null && sql.trim() !== currentTabState.executedSql.trim(),
  );
  const splitPct =
    prog && prog.splits_total > 0
      ? Math.min(100, Math.round((prog.splits_done / prog.splits_total) * 100))
      : null;

  const hasVisibleResult = Boolean(displayJob && !displayJob.explain_text && !running && dockTab === "results");
  const inlineIssueVisible = Boolean(
    currentTabState.issue && currentTabState.issue.document === sql && currentTabState.issue.from !== null,
  );
  const sqlLineCount = Math.max(1, sql.split("\n").length);
  const issueLines = currentTabState.issue?.document === sql ? 2 : 0;
  const extraChromePx = (workspaceOpen ? (wsPlanOpen ? 260 : 164) : 0) + (detectedParams.length > 0 ? 38 : 0);
  const autoEditorBodyPx = hasVisibleResult
    ? Math.min(240, Math.max(66, (sqlLineCount + issueLines) * 22 + 30))
    : Math.min(310, Math.max(154, Math.max(6, sqlLineCount + issueLines) * 22 + 24));
  const editorCardHeightPx = manualEditorPx ?? 38 + autoEditorBodyPx + extraChromePx;

  const dockTabsLeft = (
    <div className="flex h-full items-center gap-1.5">
      <button
        className={`tab-btn ${dockTab === "results" ? "active" : ""}`}
        onClick={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "results" }))}
      >
        Results
      </button>
      {(activeJob || displayJob) && (dockTab !== "results" || showInsight) && (
        <details className="workbench-menu">
          <summary className={showInsight ? "insight-trigger" : ""}>
            {showInsight ? `${showInsight} · Profile & plan ▾` : "Query details ▾"}
          </summary>
          <div
            className="menu-body menu-body-left"
            onClick={(e) => {
              const d = e.currentTarget.closest("details");
              if (d) d.open = false;
            }}
          >
            <button
              className={`soft-btn w-full justify-start ${dockTab === "profile" ? "font-semibold" : ""}`}
              onClick={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "profile" }))}
            >
              Query profile
            </button>
            <button
              className={`soft-btn w-full justify-between ${dockTab === "rbo" ? "font-semibold" : ""}`}
              onClick={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "rbo" }))}
            >
              <span>Optimizer trace</span>
              {(activeJob ?? displayJob)?.rbo_trace && (activeJob ?? displayJob)!.rbo_trace!.length > 0 && (
                <span className="pill">{(activeJob ?? displayJob)!.rbo_trace!.length}</span>
              )}
            </button>
            <button
              className={`soft-btn w-full justify-start ${dockTab === "plans" ? "font-semibold" : ""}`}
              onClick={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "plans" }))}
            >
              Query plans
            </button>
          </div>
        </details>
      )}
    </div>
  );

  const hasActiveResultView = Boolean(
    activeResultView &&
      (activeResultView.sort || (activeResultView.filters && activeResultView.filters.length > 0)),
  );

  const exportControl = displayJob && !displayJob.explain_text && (
    <div className="flex items-center gap-1">
      <button
        id="export-csv"
        className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
        title={
          hasActiveResultView
            ? "Export active sorted/filtered full result as CSV"
            : "Export full result as CSV"
        }
        onClick={() => void handleExport("csv")}
      >
        <Download size={11} />
        {hasActiveResultView ? "Export view CSV" : "Export CSV"}
      </button>
      <div className="relative">
        <button
          className="soft-btn soft-btn-outlined !h-6 !px-1.5 !text-[11px]"
          onClick={(e) => {
            e.stopPropagation();
            setExportOpen((v) => !v);
          }}
        >
          <span className="sr-only">Other export formats</span>
          <ChevronDown size={11} />
        </button>
        {exportOpen && (
          <div
            className="nb-modal absolute top-[calc(100%+4px)] right-0 z-30 flex w-[160px] flex-col gap-0.5 p-1"
            onClick={(e) => e.stopPropagation()}
          >
            <button
              id="export-jsonl"
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                setExportOpen(false);
                void handleExport("jsonl");
              }}
            >
              <Download size={11} />
              Download JSONL
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                setExportOpen(false);
                void handleExport("tsv");
              }}
            >
              <Download size={11} />
              Download TSV
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                setExportOpen(false);
                void handleExport("json");
              }}
            >
              <Download size={11} />
              Download JSON
            </button>
          </div>
        )}
      </div>
    </div>
  );

  return (
    <section
      id="page-sql"
      ref={pageContainerRef}
      className="flex h-full w-full gap-2 overflow-hidden p-2"
      style={{ background: "var(--bg)" }}
    >
      {/* Left Schema / Saved / History / Snippets Explorer Container */}
      {explorerOpen && (
        <aside className="nb-card h-full w-[280px] shrink-0">
          <div
            className="grid grid-cols-4 gap-0.5 px-2 pt-2"
            style={{ borderBottom: "1px solid var(--border-soft)", background: "var(--surface-subtle)" }}
          >
            {(["catalog", "saved", "history", "snippets"] as const).map((t) => (
              <button
                key={t}
                className={`tab-btn justify-center !px-1 pb-2 !text-[11.5px] capitalize ${explorerTab === t ? "active" : ""}`}
                onClick={() => setExplorerTab(t)}
              >
                {t}
              </button>
            ))}
          </div>

          <div className="flex flex-col gap-1.5 p-2.5" style={{ borderBottom: "1px solid var(--border-faint)" }}>
            <input
              className="nb-input"
              placeholder={`Filter ${explorerTab}...`}
              value={explorerFilter}
              onChange={(e) => setExplorerFilter(e.target.value)}
            />
            {explorerTab === "history" && (
              <div className="nb-seg w-full">
                {(["ALL", "OK", "ERR"] as const).map((st) => (
                  <button
                    key={st}
                    className={`flex-1 justify-center ${historyFilter === st ? "active" : ""}`}
                    onClick={() => setHistoryFilter(st)}
                  >
                    {st}
                  </button>
                ))}
              </div>
            )}
            {explorerTab === "saved" && (
              <div className="flex items-center justify-between gap-1.5">
                <button
                  className="soft-btn soft-btn-outlined !h-6 flex-1 !text-[11px]"
                  onClick={handleSaveCurrentQuery}
                >
                  <Bookmark size={11} />
                  Save Active
                </button>
                <button
                  className="icon-btn !h-6 !w-6"
                  title="Export saved queries JSON"
                  onClick={handleExportSavedQueries}
                >
                  <Download size={12} />
                </button>
                <button
                  className="icon-btn !h-6 !w-6"
                  title="Import saved queries JSON"
                  onClick={() => importInputRef.current?.click()}
                >
                  <Upload size={12} />
                </button>
                <input
                  ref={importInputRef}
                  type="file"
                  accept=".json,application/json"
                  className="hidden"
                  onChange={(e) => {
                    const f = e.target.files?.[0];
                    if (f) handleImportSavedQueries(f);
                    e.target.value = "";
                  }}
                />
              </div>
            )}
          </div>

          <div className="flex-1 overflow-y-auto p-2">
            {explorerTab === "catalog" && (
              <div id="sql-catalog-list" className="flex flex-col gap-1.5">
                {catalogGroups.length === 0 ? (
                  <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                    No tables available.
                  </div>
                ) : (
                  catalogGroups.map((grp) => {
                    const collapsed = !!collapsedNs[grp.ns];
                    return (
                      <div key={grp.ns}>
                        <button
                          className="flex w-full items-center gap-1.5 rounded px-2 py-1 text-left text-[12px] font-bold"
                          style={{ color: "var(--ink)" }}
                          onClick={() =>
                            setCollapsedNs((prev) => ({ ...prev, [grp.ns]: !prev[grp.ns] }))
                          }
                        >
                          {collapsed ? <ChevronRight size={13} /> : <ChevronDown size={13} />}
                          <span className="truncate">{grp.ns}</span>
                          <span className="mono ml-auto text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                            {grp.items.length}
                          </span>
                        </button>
                        {!collapsed && (
                          <div className="mt-0.5 flex flex-col gap-0.5 pl-3">
                            {grp.items.map((item) => {
                              const hasDetails =
                                item.fields.length > 0 ||
                                Boolean(item.location) ||
                                item.paths.length > 0;
                              const isExp = !!expandedTables[item.fq];
                              const isInspected = activeInspectedTable?.fq === item.fq;
                              const storage = storageBadgeForUri(item.location ?? item.paths[0]);
                              const previewSql = `SELECT *\nFROM ${quoteIdent(item.fq)}\nLIMIT 100;`;
                              return (
                                <div key={item.fq}>
                                  <div
                                    className={`group flex w-full min-w-0 items-center gap-1 rounded px-1.5 py-1 ${
                                      isInspected ? "catalog-row-selected" : "hover:bg-[var(--surface-subtle)]"
                                    }`}
                                  >
                                    {hasDetails ? (
                                      <button
                                        className="flex h-4 w-4 shrink-0 items-center justify-center rounded hover:bg-[var(--surface-hover)]"
                                        title={isExp ? "Collapse columns and paths" : "Expand columns and paths"}
                                        aria-label={isExp ? `Collapse ${item.name}` : `Expand ${item.name}`}
                                        aria-expanded={isExp}
                                        onClick={(e) => {
                                          e.stopPropagation();
                                          setExpandedTables((prev) => ({ ...prev, [item.fq]: !prev[item.fq] }));
                                        }}
                                      >
                                        {isExp ? (
                                          <ChevronDown size={12} style={{ color: "var(--ink-muted)" }} />
                                        ) : (
                                          <ChevronRight size={12} style={{ color: "var(--ink-muted)" }} />
                                        )}
                                      </button>
                                    ) : (
                                      <Table2
                                        size={13}
                                        className="ml-0.5 shrink-0"
                                        style={{ color: isInspected ? "var(--accent)" : "var(--ink-muted)" }}
                                      />
                                    )}
                                    <button
                                      data-catalog-table={item.fq}
                                      className="flex min-w-0 flex-1 items-center gap-1.5 text-left"
                                      title={`Inspect table summary for ${item.fq}`}
                                      onClick={() => setInspectedTable(item)}
                                    >
                                      <span
                                        className="mono min-w-0 flex-1 truncate text-[12px]"
                                        style={{
                                          color: isInspected ? "var(--ink)" : "var(--ink-2)",
                                          fontWeight: isInspected ? 650 : undefined,
                                        }}
                                      >
                                        {item.name}
                                      </span>
                                    </button>
                                    <div className="flex shrink-0 items-center gap-1 group-hover:hidden">
                                      {storage && (
                                        <span className="pill !px-1 !py-0 !text-[9px]" title={item.location ?? item.paths[0]}>
                                          {storage.remote ? <Cloud size={9} /> : <HardDrive size={9} />}
                                          {storage.scheme}
                                        </span>
                                      )}
                                      <span
                                        className={`pill !px-1.5 !py-0 !text-[9px] ${
                                          item.kind === "iceberg"
                                            ? "info"
                                            : item.kind === "goose"
                                              ? "accent"
                                              : ""
                                        }`}
                                      >
                                        {item.kind === "iceberg" && item.formatVersion
                                          ? `ICEBERG v${item.formatVersion}`
                                          : item.kind.toUpperCase()}
                                      </span>
                                    </div>
                                    <div className="hidden shrink-0 items-center gap-1 group-hover:inline-flex">
                                      <button
                                        className="rounded px-1.5 py-0.5 text-[10px] font-semibold"
                                        style={{
                                          background: "var(--surface)",
                                          border: "1px solid var(--border-soft)",
                                          color: "var(--ink-2)",
                                        }}
                                        title={`Insert ${quoteIdent(item.fq)} at cursor`}
                                        onClick={(e) => {
                                          e.stopPropagation();
                                          editorRef.current?.insertAtCursor(quoteIdent(item.fq));
                                          onToast(`Inserted ${item.fq}`);
                                        }}
                                      >
                                        Insert
                                      </button>
                                    </div>
                                  </div>
                                  {hasDetails && isExp && (
                                    <div className="mb-1 flex flex-col gap-0.5 pl-5">
                                      {(item.location || item.paths.length > 0 || item.snapshotId != null) && (
                                        <div className="catalog-storage-box">
                                          {item.location && (
                                            <button
                                              className="catalog-path-btn"
                                              title={`Click to insert query for ${item.location}`}
                                              onClick={() => {
                                                const q =
                                                  item.kind === "parquet"
                                                    ? `SELECT * FROM read_parquet('${item.location}') LIMIT 100;`
                                                    : previewSql;
                                                onSqlChange(q);
                                              }}
                                            >
                                              {item.location}
                                            </button>
                                          )}
                                          {item.paths
                                            .filter((p) => p !== item.location)
                                            .slice(0, 3)
                                            .map((p) => (
                                              <button
                                                key={p}
                                                className="catalog-path-btn"
                                                title={`Click to query ${p}`}
                                                onClick={() =>
                                                  onSqlChange(
                                                    p.endsWith(".parquet")
                                                      ? `SELECT * FROM read_parquet('${p}') LIMIT 100;`
                                                      : previewSql,
                                                  )
                                                }
                                              >
                                                {p}
                                              </button>
                                            ))}
                                          {(item.snapshotId != null || item.bytes != null) && (
                                            <div className="catalog-storage-meta">
                                              {item.snapshotId != null && <span>snap #{item.snapshotId}</span>}
                                              {item.rows != null && <span>{fmtNum(item.rows)} rows</span>}
                                              {item.bytes != null && <span>{fmtBytes(item.bytes)}</span>}
                                            </div>
                                          )}
                                        </div>
                                      )}
                                      {item.fields.map((f) => (
                                        <button
                                          key={f.name}
                                          className="mono flex w-full items-center justify-between gap-2 rounded px-1.5 py-0.5 text-left text-[11px] hover:bg-[var(--surface-subtle)]"
                                          style={{ color: "var(--ink-3)" }}
                                          title={`Click to insert ${quoteIdent(f.name)} at cursor`}
                                          onClick={() => {
                                            editorRef.current?.insertAtCursor(quoteIdent(f.name));
                                            onToast(`Inserted ${f.name}`);
                                          }}
                                        >
                                          <span className="truncate">{f.name}</span>
                                          <span className="shrink-0 text-[10px]" style={{ color: "var(--syn-fn)" }}>
                                            {f.data_type}
                                          </span>
                                        </button>
                                      ))}
                                    </div>
                                  )}
                                </div>
                              );
                            })}
                          </div>
                        )}
                      </div>
                    );
                  })
                )}
              </div>
            )}

            {explorerTab === "saved" && (
              <div className="flex flex-col gap-1">
                {filteredSavedQueries.length === 0 ? (
                  <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                    No saved queries yet. Click <strong>Save Active</strong> to bookmark the current worksheet.
                  </div>
                ) : (
                  filteredSavedQueries.map((s) => (
                    <div
                      key={s.id}
                      className="group flex flex-col gap-1 rounded px-2.5 py-2 hover:bg-[var(--surface-subtle)]"
                    >
                      <div className="flex items-center justify-between gap-1.5">
                        <button
                          className="truncate text-left text-[12px] font-bold"
                          style={{ color: "var(--ink)" }}
                          onClick={() => {
                            onSqlChange(s.sql);
                            onToast(`Loaded "${s.title}"`);
                          }}
                        >
                          {s.title}
                        </button>
                        <div className="flex shrink-0 items-center gap-1 opacity-75 group-hover:opacity-100">
                          <button
                            className="icon-btn !h-5 !w-5"
                            title={`Run "${s.title}"`}
                            onClick={() => {
                              onSqlChange(s.sql);
                              void executeQuery("run", s.sql);
                            }}
                          >
                            <Play size={10} fill="currentColor" />
                          </button>
                          <button
                            className="icon-btn !h-5 !w-5"
                            title={`Delete "${s.title}"`}
                            onClick={() => {
                              setSavedQueries((prev) => prev.filter((x) => x.id !== s.id));
                              onToast(`Deleted "${s.title}"`, "warn");
                            }}
                          >
                            <Trash2 size={10} />
                          </button>
                        </div>
                      </div>
                      <div className="mono truncate text-[11px]" style={{ color: "var(--ink-3)" }}>
                        {s.sql}
                      </div>
                    </div>
                  ))
                )}
              </div>
            )}

            {explorerTab === "history" && (
              <div id="sql-history-list" className="flex flex-col gap-1">
                {historyItems.length === 0 ? (
                  <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                    No matching queries.
                  </div>
                ) : (
                  historyItems.map((h) => (
                    <div
                      key={h.id}
                      className="group flex w-full flex-col gap-1 rounded px-2.5 py-2 hover:bg-[var(--surface-subtle)]"
                    >
                      <button
                        className="mono truncate text-left text-[11.5px] font-medium"
                        style={{ color: "var(--ink)" }}
                        title="Click to inspect query & profile"
                        onClick={() => onInspectQueryId(h.queryId)}
                      >
                        {h.sql}
                      </button>
                      <div className="mono flex items-center justify-between gap-1.5 text-[10.5px]" style={{ color: "var(--ink-3)" }}>
                        <div className="flex items-center gap-1.5">
                          <span className={`pill !px-1 !py-0 !text-[9px] ${statePillTone(h.status)}`}>
                            {h.label}
                          </span>
                          <span>{h.wall}</span>
                          <span>·</span>
                          <span>{fmtNum(h.rows)} rows</span>
                        </div>
                        <button
                          className="hidden text-[10px] font-bold underline group-hover:inline"
                          onClick={() => onSqlChange(h.sql)}
                        >
                          Edit
                        </button>
                      </div>
                    </div>
                  ))
                )}
              </div>
            )}

            {explorerTab === "snippets" && (
              <div className="flex flex-col gap-2">
                {(["Quick Start", "Analytics", "External Files"] as const).map((cat) => {
                  const q = explorerFilter.trim().toLowerCase();
                  const rows = SQL_SNIPPETS.filter(
                    (s) =>
                      s.category === cat &&
                      (!q ||
                        s.label.toLowerCase().includes(q) ||
                        s.description.toLowerCase().includes(q)),
                  );
                  if (rows.length === 0) return null;
                  return (
                    <div key={cat}>
                      <div
                        className="mono px-2 pb-1 text-[10px] font-bold uppercase tracking-wider"
                        style={{ color: "var(--ink-muted)" }}
                      >
                        {cat}
                      </div>
                      {rows.map((s) => (
                        <button
                          key={s.id}
                          data-template={s.isTemplate ? "true" : undefined}
                          className="flex w-full flex-col gap-0.5 rounded px-2.5 py-1.5 text-left hover:bg-[var(--surface-subtle)]"
                          onClick={() => applySnippet(s)}
                        >
                          <div className="flex items-center justify-between gap-2 text-[12px] font-semibold" style={{ color: "var(--ink)" }}>
                            <span>{s.label}</span>
                            {s.isTemplate && <span className="pill">TEMPLATE</span>}
                          </div>
                          <div className="text-[11px]" style={{ color: "var(--ink-3)" }}>
                            {s.description}
                          </div>
                        </button>
                      ))}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </aside>
      )}

      {/* Right Full-Height Split Workbench */}
      <div ref={splitContainerRef} className="flex min-w-0 flex-1 flex-col overflow-hidden">
        {/* Top Editor Card Container */}
        <div
          className="nb-card nb-card-overflow shrink-0"
          style={notebookMode ? undefined : { height: editorCardHeightPx }}
        >
          {/* Multi-Tab Worksheet Bar + Action Toolbar */}
          <div
            className="flex h-[38px] shrink-0 items-center justify-between gap-2 rounded-t-[5px] px-3"
            style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-soft)" }}
          >
            <div ref={tabStripRef} className="flex min-w-0 flex-1 items-center gap-1.5">
              <button
                className="icon-btn shrink-0"
                title="Toggle schema explorer"
                onClick={() => setExplorerOpen((v) => !v)}
              >
                <PanelLeft size={15} />
              </button>

              {/* Worksheet Tabs (double-click to rename, duplicate button, overflow menu when narrow) */}
              <div className="flex min-w-0 items-center gap-1">
                {visibleTabs.map((t) => {
                  const active = t.id === activeTabId;
                  const isEditing = editingTabId === t.id;
                  return (
                    <div
                      key={t.id}
                      className="flex h-[28px] shrink-0 items-center gap-1 rounded px-2 text-[12px]"
                      style={{
                        background: active ? "var(--surface)" : "transparent",
                        border: active ? "1px solid var(--border)" : "1px solid transparent",
                        color: active ? "var(--ink)" : "var(--ink-3)",
                        fontWeight: active ? 650 : 500,
                      }}
                    >
                      {isEditing ? (
                        <input
                          autoFocus
                          className="w-[96px] bg-transparent text-[12px] font-semibold outline-none"
                          value={editingTitle}
                          onChange={(e) => setEditingTitle(e.target.value)}
                          onBlur={() => {
                            onRenameTab(t.id, editingTitle);
                            setEditingTabId(null);
                          }}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") {
                              onRenameTab(t.id, editingTitle);
                              setEditingTabId(null);
                            } else if (e.key === "Escape") {
                              setEditingTabId(null);
                            }
                          }}
                        />
                      ) : (
                        <button
                          className="max-w-[140px] truncate whitespace-nowrap"
                          title="Click to select; double-click to rename"
                          onClick={() => onSelectTab(t.id)}
                          onDoubleClick={() => {
                            setEditingTabId(t.id);
                            setEditingTitle(t.title);
                          }}
                        >
                          {t.title}
                        </button>
                      )}
                      {active && !isEditing && (
                        <button
                          className="rounded p-0.5 opacity-60 hover:opacity-100"
                          title={`Duplicate ${t.title}`}
                          onClick={() => onDuplicateTab(t.id)}
                        >
                          <Files size={10} />
                        </button>
                      )}
                      {tabs.length > 1 && (
                        <button
                          className="rounded p-0.5 opacity-60 hover:opacity-100"
                          title={`Close ${t.title}`}
                          onClick={() => onCloseTab(t.id)}
                        >
                          <X size={11} />
                        </button>
                      )}
                    </div>
                  );
                })}
                {overflowTabs.length > 0 && (
                  <details className="workbench-menu shrink-0">
                    <summary className="text-[11.5px] font-medium" aria-label="More query tabs">
                      +{overflowTabs.length} ▾
                    </summary>
                    <div
                      className="menu-body menu-body-left"
                      onClick={(e) => {
                        const d = e.currentTarget.closest("details");
                        if (d) d.open = false;
                      }}
                    >
                      {overflowTabs.map((t) => (
                        <div key={t.id} className="flex items-center justify-between gap-1">
                          <button
                            className="soft-btn flex-1 justify-start !h-7 !text-[12px]"
                            onClick={() => onSelectTab(t.id)}
                          >
                            <span className="truncate">{t.title}</span>
                          </button>
                          {tabs.length > 1 && (
                            <button
                              className="icon-btn !h-6 !w-6 shrink-0"
                              title={`Close ${t.title}`}
                              onClick={(e) => {
                                e.stopPropagation();
                                onCloseTab(t.id);
                              }}
                            >
                              <X size={11} />
                            </button>
                          )}
                        </div>
                      ))}
                    </div>
                  </details>
                )}
                <button className="icon-btn shrink-0 !h-7 !w-7" title="New query tab" onClick={onAddTab}>
                  <Plus size={13} />
                </button>
              </div>
            </div>

            <div className="flex shrink-0 items-center gap-2">
              <details className="workbench-menu">
                <summary aria-label="Query options">•••</summary>
                <div className="menu-body">
                  <div className="relative shrink-0">
                    <button
                      className="soft-btn menu-split"
                      onClick={(e) => {
                        e.stopPropagation();
                        setTemplatesOpen((v) => !v);
                        setLimitsOpen(false);
                      }}
                    >
                      <span>Templates</span>
                      <ChevronDown size={13} />
                    </button>
                    {templatesOpen && (
                      <div
                        className="nb-modal mt-1 max-h-[260px] w-[280px] overflow-y-auto p-1"
                        onClick={(e) => e.stopPropagation()}
                      >
                        {SQL_SNIPPETS.map((s) => (
                          <button
                            key={s.id}
                            data-template={s.isTemplate ? "true" : undefined}
                            className="flex w-full flex-col gap-0.5 rounded px-2.5 py-1.5 text-left hover:bg-[var(--surface-subtle)]"
                            onClick={() => applySnippet(s)}
                          >
                            <div className="flex items-center justify-between gap-2 text-[12px] font-semibold">
                              <span>{s.label}</span>
                              <span className="pill">{s.category}</span>
                            </div>
                            <div className="text-[11px]" style={{ color: "var(--ink-3)" }}>
                              {s.description}
                            </div>
                          </button>
                        ))}
                      </div>
                    )}
                  </div>

                  <button
                    className="soft-btn w-full justify-start"
                    onClick={() => {
                      onWorkspaceOpenChange(!workspaceOpen);
                      closeWorkbenchMenus();
                    }}
                  >
                    <FolderOpen size={13} />
                    <span>Workspace</span>
                    {workspace.trim() && <span className="pill ok ml-auto !py-0">Active</span>}
                  </button>

                  <button
                    className="soft-btn w-full justify-start"
                    title="Save active query to Saved Queries"
                    onClick={() => {
                      handleSaveCurrentQuery();
                      closeWorkbenchMenus();
                    }}
                  >
                    <Bookmark size={13} />
                    <span>Save query</span>
                  </button>

                  {activeJob?.profile && (
                    <button
                      className="soft-btn w-full justify-start"
                      onClick={() => {
                        updateTabState(activeTabId, (p) => ({ ...p, dockTab: "profile" }));
                        closeWorkbenchMenus();
                      }}
                    >
                      Inspect query profile
                    </button>
                  )}

                  <div className="my-0.5 border-t" style={{ borderColor: "var(--border-faint)" }} />

                  {/* Stage Execution Mode */}
                  <select
                    className="nb-select w-full"
                    value={currentTabState.stageMode}
                    onChange={(e) =>
                      updateTabState(activeTabId, (p) => ({
                        ...p,
                        stageMode: e.target.value as StageExecutionMode,
                      }))
                    }
                    aria-label="Stage Execution Mode"
                    title="Distributed stage execution policy (auto / interactive pipelined / batch materialized)"
                  >
                    <option value="auto">Mode: auto</option>
                    <option value="interactive">Mode: interactive</option>
                    <option value="batch">Mode: batch</option>
                  </select>

                  {/* Limits Popover */}
                  <div className="relative">
                    <button
                      className="soft-btn w-full justify-start"
                      title="Per-query timeout, memory & scan byte limits"
                      onClick={(e) => {
                        e.stopPropagation();
                        setLimitsOpen((v) => !v);
                        setTemplatesOpen(false);
                      }}
                    >
                      <SlidersHorizontal size={12} />
                      <span>Limits</span>
                      {activeLimitsCount > 0 && <span className="pill info ml-auto !py-0">{activeLimitsCount}</span>}
                    </button>
                    {limitsOpen && (
                      <div
                        className="nb-modal mt-1 flex w-[250px] flex-col gap-2.5 p-3"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <div className="flex items-center justify-between">
                          <span className="mono text-[11px] font-bold uppercase">Per-Query Overrides</span>
                          <button
                            className="text-[11px] underline"
                            style={{ color: "var(--ink-3)" }}
                            onClick={() =>
                              updateTabState(activeTabId, (p) => ({ ...p, limits: { ...DEFAULT_LIMITS } }))
                            }
                          >
                            Reset
                          </button>
                        </div>
                        <label className="flex flex-col gap-1 text-[11.5px]">
                          <span style={{ color: "var(--ink-3)" }}>
                            Timeout (ms){sandbox?.default_timeout_ms ? ` · default ${fmtMs(sandbox.default_timeout_ms)}` : ""}
                          </span>
                          <input
                            className="nb-input mono !h-7 text-[11.5px]"
                            placeholder="e.g. 30000"
                            value={currentTabState.limits.timeoutMs}
                            onChange={(e) =>
                              updateTabState(activeTabId, (p) => ({
                                ...p,
                                limits: { ...p.limits, timeoutMs: e.target.value },
                              }))
                            }
                          />
                        </label>
                        <label className="flex flex-col gap-1 text-[11.5px]">
                          <span style={{ color: "var(--ink-3)" }}>
                            Memory limit{sandbox?.memory_limit_bytes ? ` · default ${fmtBytes(sandbox.memory_limit_bytes)}` : ""}
                          </span>
                          <input
                            className="nb-input mono !h-7 text-[11.5px]"
                            placeholder="e.g. 2 GiB"
                            value={currentTabState.limits.memoryLimit}
                            onChange={(e) =>
                              updateTabState(activeTabId, (p) => ({
                                ...p,
                                limits: { ...p.limits, memoryLimit: e.target.value },
                              }))
                            }
                          />
                        </label>
                        <label className="flex flex-col gap-1 text-[11.5px]">
                          <span style={{ color: "var(--ink-3)" }}>
                            Max scan bytes{sandbox?.default_max_scan_bytes ? ` · default ${fmtBytes(sandbox.default_max_scan_bytes)}` : ""}
                          </span>
                          <input
                            className="nb-input mono !h-7 text-[11.5px]"
                            placeholder="e.g. 10 GiB"
                            value={currentTabState.limits.maxScanBytes}
                            onChange={(e) =>
                              updateTabState(activeTabId, (p) => ({
                                ...p,
                                limits: { ...p.limits, maxScanBytes: e.target.value },
                              }))
                            }
                          />
                        </label>
                      </div>
                    )}
                  </div>

                  <button
                    className="soft-btn w-full justify-start"
                    disabled={running}
                    onClick={() => {
                      closeWorkbenchMenus();
                      void executeQuery("explain");
                    }}
                  >
                    Explain
                  </button>
                  <button
                    className="soft-btn w-full justify-start"
                    disabled={running}
                    onClick={() => {
                      closeWorkbenchMenus();
                      void executeQuery("async");
                    }}
                  >
                    Run in background
                  </button>
                </div>
              </details>

              {notebookMode ? (
                <button
                  className="nb-btn nb-btn-run"
                  title="Run all notebook cells in order"
                  onClick={() => void runAllNotebookCells()}
                >
                  <Play size={12} fill="currentColor" />
                  Run all
                </button>
              ) : running ? (
                <button id="btn-cancel-sql" className="nb-btn nb-btn-danger" onClick={() => void handleCancel()}>
                  <Square size={12} fill="currentColor" />
                  Cancel
                </button>
              ) : (
                <button
                  className="nb-btn nb-btn-run"
                  title={`Run statement or selection (${modKey}+Enter); Shift+${modKey}+Enter runs all statements`}
                  onClick={() => void executeQuery("run")}
                >
                  <Play size={12} fill="currentColor" />
                  Run
                  <kbd>{modKey} ↵</kbd>
                </button>
              )}
            </div>
          </div>

          {/* Collapsible Workspace Drawer (Goosefile Check & Plan) */}
          <details
            id="workspace-drawer"
            open={workspaceOpen}
            onToggle={(e) => onWorkspaceOpenChange((e.currentTarget as HTMLDetailsElement).open)}
            className={workspaceOpen ? "shrink-0" : "hidden"}
            style={{ background: "var(--bg)", borderBottom: "1px solid var(--border-soft)" }}
          >
            <summary className="hidden">Workspace</summary>
            <div className="flex flex-col gap-2 px-3.5 py-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-1.5">
                  <span className="text-[11.5px] font-semibold" style={{ color: "var(--ink-2)" }}>
                    Goosefile Workspace
                  </span>
                  {WORKSPACE_TEMPLATES.map((tpl) => (
                    <button
                      key={tpl.label}
                      className="pill cursor-pointer hover:opacity-80"
                      onClick={() => {
                        const prefix = workspace.trim() ? `${workspace.trimEnd()}\n` : "";
                        onWorkspaceChange(`${prefix}${tpl.dsl}`);
                      }}
                    >
                      {tpl.label}
                    </button>
                  ))}
                </div>
                <div className="flex items-center gap-1.5">
                  <span className={`pill ${wsStatus.tone}`}>{wsStatus.text}</span>
                  <button
                    id="btn-workspace-check"
                    className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                    onClick={() => void handleInspectWorkspace(false)}
                  >
                    Check
                  </button>
                  <button
                    id="btn-workspace-plan"
                    className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                    onClick={() => void handleInspectWorkspace(true)}
                  >
                    Plan
                  </button>
                  {wsFormatted && wsFormatted.trim() !== workspace.trim() && (
                    <button
                      className="soft-btn soft-btn-outlined !h-6 !text-[11px]"
                      onClick={() => {
                        onWorkspaceChange(wsFormatted);
                        setWsFormatted(null);
                      }}
                    >
                      Format
                    </button>
                  )}
                  <button
                    className="soft-btn !h-6 !text-[11px]"
                    onClick={() => {
                      onWorkspaceChange("");
                      setWsPlan(null);
                      setWsFormatted(null);
                      setWsPlanOpen(false);
                      setWsStatus({ text: "Cleared", tone: "" });
                    }}
                  >
                    Clear
                  </button>
                </div>
              </div>
              {workspaceOpen && (
                <WorkspaceEditor
                  id="workspace-input"
                  value={workspace}
                  onChange={onWorkspaceChange}
                  onCheck={() => void handleInspectWorkspace(false)}
                  placeholderText='mount lake iceberg "s3://bucket/warehouse"'
                />
              )}
              {wsPlanOpen && wsPlan && (
                <div id="workspace-plan-view" className="workspace-plan-box">
                  <div className="workspace-plan-head">
                    <span>
                      Default database: <code>{wsPlan.database ?? "(session default)"}</code>
                    </span>
                    <button className="soft-btn !h-5 !px-1.5 !text-[11px]" onClick={() => setWsPlanOpen(false)}>
                      Hide plan
                    </button>
                  </div>
                  {wsPlan.mounts.length === 0 && wsPlan.secrets.length === 0 ? (
                    <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                      No mounts or credentials declared.
                    </div>
                  ) : (
                    <div className="workspace-plan-list">
                      {wsPlan.mounts.map((m) => (
                        <div key={m.name} className="workspace-plan-row">
                          <span className="pill info !py-0">mount</span>
                          <code className="font-semibold">{m.name}</code>
                          <span className="pill !py-0">{m.kind}</span>
                          <code className="truncate text-[11px]" style={{ color: "var(--ink-2)" }}>
                            {m.uri}
                          </code>
                          <span className="ml-auto text-[11px]" style={{ color: "var(--ink-3)" }}>
                            auth={m.auth} · {m.tables ? m.tables.join(", ") : "runtime discovery"}
                          </span>
                        </div>
                      ))}
                      {wsPlan.secrets.map((sec) => (
                        <div key={sec.name} className="workspace-plan-row">
                          <span className="pill warn !py-0">secret</span>
                          <code className="font-semibold">{sec.name}</code>
                          <span className="pill !py-0">{sec.kind}</span>
                          <span className="text-[11px]" style={{ color: "var(--ink-2)" }}>
                            scope={sec.scope ?? "(unscoped)"}
                          </span>
                          <span className="ml-auto text-[11px]" style={{ color: "var(--ink-3)" }}>
                            sources={sec.sources.join(" → ") || "default"}
                          </span>
                        </div>
                      ))}
                    </div>
                  )}
                </div>
              )}
            </div>
          </details>

          {/* Auto-Detected $param Parameter Bar */}
          {detectedParams.length > 0 && (
            <div
              className="flex shrink-0 flex-wrap items-center gap-2 px-3 py-1.5"
              style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-faint)" }}
            >
              <span className="mono text-[10.5px] font-bold uppercase" style={{ color: "var(--ink-3)" }}>
                Params
              </span>
              {detectedParams.map((name) => {
                const entry = currentTabState.params[name] ?? { raw: "", kind: "string" as ParamKind };
                return (
                  <div
                    key={name}
                    className="flex items-center gap-1 rounded px-1.5 py-0.5"
                    style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
                  >
                    <span className="mono text-[11px] font-bold" style={{ color: "var(--syn-fn)" }}>
                      ${name}
                    </span>
                    <select
                      className="mono bg-transparent text-[10.5px] outline-none"
                      style={{ color: "var(--ink-3)" }}
                      value={entry.kind}
                      onChange={(e) =>
                        updateTabState(activeTabId, (p) => ({
                          ...p,
                          params: {
                            ...p.params,
                            [name]: { ...entry, kind: e.target.value as ParamKind },
                          },
                        }))
                      }
                    >
                      <option value="string">str</option>
                      <option value="number">num</option>
                      <option value="boolean">bool</option>
                      <option value="json">json</option>
                    </select>
                    <input
                      className="mono w-[108px] bg-transparent text-[11.5px] outline-none"
                      style={{ color: "var(--ink)" }}
                      placeholder={entry.kind === "boolean" ? "true" : entry.kind === "number" ? "0" : "value"}
                      value={entry.raw}
                      onChange={(e) =>
                        updateTabState(activeTabId, (p) => ({
                          ...p,
                          params: {
                            ...p.params,
                            [name]: { ...entry, raw: e.target.value },
                          },
                        }))
                      }
                    />
                  </div>
                );
              })}
            </div>
          )}

          {!notebookMode && (
            <>
              {/* CodeMirror 6 SQL Editor */}
              <div className="min-h-0 flex-1 overflow-hidden rounded-b-[5px]">
                <SqlEditor
                  ref={editorRef}
                  value={sql}
                  issue={currentTabState.issue?.document === sql ? currentTabState.issue : null}
                  onChange={onSqlChange}
                  onRun={(forceAll) => void executeQuery("run", undefined, forceAll)}
                  onSelectionChange={setSelection}
                  catalog={catalog}
                />
              </div>
              {runError &&
                (!currentTabState.issue ||
                  (currentTabState.issue.document === sql && currentTabState.issue.from === null)) && (
                  <details className="query-error">
                    <summary>
                      <span className="query-error-msg">{runError.split("\n")[0]}</span>
                      <span className="query-error-toggle">Details</span>
                    </summary>
                    <pre>{runError}</pre>
                  </details>
                )}
            </>
          )}
        </div>

        {notebookMode ? (
          <div className="mt-2 min-h-0 flex-1 overflow-y-auto pr-0.5">
            <NotebookCellsView
              cells={allNotebookCells}
              cellStates={cellStates}
              analyses={notebookAnalyses}
              focusCellId={focusCellId}
              catalog={catalog}
              sandbox={sandbox}
              modKey={modKey}
              notebookName={notebookName}
              notebookTitle={notebookTitle}
              serverNotebooks={serverNotebooks}
              notebooksEnabled={notebooksEnabled}
              versionDrifts={activeVersionDrifts}
              onChangeNotebookTitle={(title) => updateNotebookMeta(activeTabId, { title })}
              onChangeNotebookName={(filename) => updateNotebookMeta(activeTabId, { filename })}
              onSaveNotebook={() => void handleSaveNotebook()}
              onExportNotebookFile={handleExportNotebookFile}
              onImportNotebookFile={handleImportNotebookFile}
              onOpenServerNotebook={(name) => void handleOpenServerNotebook(name)}
              onDeleteServerNotebook={(name) => void handleDeleteServerNotebook(name)}
              onRefreshServerNotebooks={() => void refreshServerNotebooks()}
              onDismissVersionDrifts={() =>
                setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] }))
              }
              onChangeCellSql={handleChangeNotebookCellSql}
              onChangeCellName={handleChangeNotebookCellName}
              onRunCell={(id) => void runNotebookCell(id, false)}
              onRunCellWithUpstream={(id) => void runNotebookCell(id, true)}
              onCancelCell={handleCancelNotebookCell}
              onRunAllCells={() => void runAllNotebookCells()}
              onRunStaleCells={() => void runStaleNotebookCells()}
              onAddCell={handleAddCell}
              onMoveCell={handleMoveNotebookCell}
              onDeleteCell={handleDeleteNotebookCell}
              onExportCsv={(jobId, view) => void handleExportJob(jobId, "csv", view)}
              onToast={onToast}
            />
          </div>
        ) : (
          <>
            {/* Drag Resizer */}
            <div
              className={`split-handle ${draggingSplit ? "dragging" : ""}`}
              onMouseDown={() => setDraggingSplit(true)}
              onDoubleClick={() => setManualEditorPx(null)}
              title="Drag to resize editor and output (double-click to auto-fit)"
            />

            {/* Bottom Output & White-Box Profile Dock Container */}
            <div className="nb-card min-h-0 flex-1">
              {!hasVisibleResult && (
                <div
                  className="flex h-[38px] shrink-0 items-center justify-between gap-3 px-3.5"
                  style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-soft)" }}
                >
                  {dockTabsLeft}
                  <div className="flex items-center gap-1.5">
                    {running ? (
                      <span className="pill info">
                        {activeJob?.progress?.phase || activeJob?.state || "RUNNING"} · {(elapsedMs / 1000).toFixed(1)}s
                        {activeJob?.progress?.bytes_scanned
                          ? ` · ${fmtBytes(activeJob.progress.bytes_scanned)}`
                          : ""}
                      </span>
                    ) : activeJob ? (
                      <>
                        {activeJob.state.toUpperCase() !== "SUCCEEDED" && (
                          <span className={`pill ${statePillTone(activeJob.state)}`}>{activeJob.state}</span>
                        )}
                        {exportControl}
                      </>
                    ) : null}
                  </div>
                </div>
              )}

              <div className="min-h-0 flex-1 overflow-auto">
                {dockTab === "results" && (
                  <div className="flex h-full flex-col">
                    {/* Live Running Progress Banner */}
                    {running && (
                      <div
                        className="mx-3 mt-3 flex flex-col gap-2 rounded px-3.5 py-2.5 text-[12px]"
                        style={{
                          background: "var(--info-soft)",
                          color: "var(--info-text)",
                          border: "1px solid var(--info)",
                        }}
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <div className="flex flex-wrap items-center gap-2 font-bold">
                            <span>{prog?.phase || activeJob?.state || "RUNNING"}</span>
                            <span className="mono">{(elapsedMs / 1000).toFixed(1)}s</span>
                            {prog && prog.total_stages > 0 && (
                              <span className="mono">
                                · Stage {prog.current_stage}/{prog.total_stages}
                              </span>
                            )}
                            {prog && prog.active_workers > 0 && (
                              <span className="mono">· {prog.active_workers} workers</span>
                            )}
                          </div>
                          <div className="mono flex flex-wrap items-center gap-2 text-[11px]">
                            {prog && prog.bytes_scanned > 0 && (
                              <span>
                                Scan {fmtBytes(prog.bytes_scanned)}
                                {prog.estimated_scan_bytes > 0 ? ` / ~${fmtBytes(prog.estimated_scan_bytes)}` : ""}
                              </span>
                            )}
                            {prog && prog.rows_scanned > 0 && <span>· {fmtNum(prog.rows_scanned)} rows</span>}
                            {prog && prog.spilled_bytes > 0 && (
                              <span className="pill warn">Spill {fmtBytes(prog.spilled_bytes)}</span>
                            )}
                          </div>
                        </div>
                        {splitPct != null && (
                          <div className="flex items-center gap-2">
                            <div className="bar-track flex-1" style={{ height: 6 }}>
                              <div className="bar-seg" style={{ width: `${splitPct}%`, background: "var(--info)" }} />
                            </div>
                            <span className="mono text-[10.5px] font-bold">
                              {prog?.splits_done}/{prog?.splits_total} splits ({splitPct}%)
                            </span>
                          </div>
                        )}
                      </div>
                    )}

                    {currentTabState.failedStatement && displayJob && !running && (
                      <div className="statement-fail-banner" role="alert">
                        <span className="statement-fail-title">
                          {currentTabState.failedStatement.total > 1
                            ? `Statement ${currentTabState.failedStatement.index} of ${currentTabState.failedStatement.total} failed`
                            : "Statement failed"}
                          {inlineIssueVisible ? "" : ":"}
                        </span>
                        {!inlineIssueVisible && (
                          <span className="statement-fail-msg">{currentTabState.failedStatement.message}</span>
                        )}
                        {currentTabState.lastSucceeded && currentTabState.lastSucceeded.statementTotal > 1 && (
                          <>
                            <span className="statement-fail-sep" aria-hidden="true">
                              ·
                            </span>
                            <span className="statement-fail-note">
                              Showing Statement {currentTabState.lastSucceeded.statementIndex} result below
                            </span>
                          </>
                        )}
                        {currentTabState.failedStatement.line != null && (
                          <>
                            <span className="statement-fail-sep" aria-hidden="true">
                              ·
                            </span>
                            <button
                              className="statement-fail-jump"
                              onClick={() => editorRef.current?.jumpToLine(currentTabState.failedStatement!.line!)}
                            >
                              Jump to line {currentTabState.failedStatement.line}
                            </button>
                          </>
                        )}
                      </div>
                    )}

                    {activeJob?.sink_summary && (
                      <div
                        className="mx-3 mt-3 flex flex-wrap items-center gap-3 rounded px-3.5 py-2 text-[12px]"
                        style={{ background: "var(--ok-soft)", color: "var(--ok-text)" }}
                      >
                        <strong>Sink Committed</strong>
                        {activeJob.sink_summary.location && (
                          <span className="mono">{activeJob.sink_summary.location}</span>
                        )}
                        {activeJob.sink_summary.rows_written != null && (
                          <span className="mono">{fmtNum(activeJob.sink_summary.rows_written)} rows</span>
                        )}
                        {activeJob.sink_summary.bytes_written != null && (
                          <span className="mono">{fmtBytes(activeJob.sink_summary.bytes_written)}</span>
                        )}
                      </div>
                    )}

                    {activeJob?.explain_text ? (
                      <div className="p-3.5">
                        <HighlightedPlan text={activeJob.explain_text} />
                      </div>
                    ) : displayJob && !running ? (
                      <ResultGrid
                        key={displayJob.job_id}
                        job={displayJob}
                        runTitle={
                          currentTabState.lastSucceeded && currentTabState.lastSucceeded.statementTotal > 1
                            ? `${activeTab?.title ?? "Query"} · Statement ${currentTabState.lastSucceeded.statementIndex}`
                            : activeTab?.title
                        }
                        ranAtMs={currentTabState.lastSucceeded?.ranAtMs ?? currentTabState.ranAtMs}
                        stale={resultStale}
                        headerLeft={dockTabsLeft}
                        headerRight={exportControl}
                        onViewChange={setActiveResultView}
                        toast={onToast}
                      />
                    ) : currentTabState.failedStatement && !running ? (
                      <div className="statement-fail-card" role="alert">
                        <div className="statement-fail-card-title">
                          {currentTabState.failedStatement.total > 1
                            ? `Statement ${currentTabState.failedStatement.index} of ${currentTabState.failedStatement.total} failed`
                            : "Statement failed"}
                        </div>
                        <div className="statement-fail-card-msg">
                          {inlineIssueVisible
                            ? "Error details are highlighted inline in the SQL editor above."
                            : currentTabState.failedStatement.message}
                        </div>
                        <div className="flex items-center gap-2 pt-1">
                          {currentTabState.failedStatement.line != null && (
                            <button
                              className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                              onClick={() => editorRef.current?.jumpToLine(currentTabState.failedStatement!.line!)}
                            >
                              Jump to line {currentTabState.failedStatement.line}
                            </button>
                          )}
                          {currentTabState.failedStatement.total > 1 && (
                            <button
                              className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                              onClick={() => void executeQuery("run", undefined, true)}
                            >
                              Run all statements
                            </button>
                          )}
                        </div>
                      </div>
                    ) : !runError && !running ? (
                      <div className="flex flex-1 flex-col items-center justify-center gap-2 p-8 text-center">
                        <div className="text-[13px] font-semibold" style={{ color: "var(--ink-2)" }}>
                          No results yet
                        </div>
                        <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                          Press <span className="pill">{modKey} + Enter</span> to run the active statement or selection, or{" "}
                          <span className="pill">Shift + {modKey} + Enter</span> to run all statements.
                        </div>
                      </div>
                    ) : null}
                  </div>
                )}

                {dockTab === "profile" && (
                  <ProfileDag profile={(activeJob ?? displayJob)?.profile} job={activeJob ?? displayJob} running={running} />
                )}
                {dockTab === "rbo" && <RboTraceView trace={(activeJob ?? displayJob)?.rbo_trace} />}
                {dockTab === "plans" && (
                  <PlansTabs
                    logical={(activeJob ?? displayJob)?.logical_plan}
                    optimized={(activeJob ?? displayJob)?.optimized_plan}
                    physical={(activeJob ?? displayJob)?.physical_plan}
                  />
                )}
              </div>
            </div>

            <div className="add-cell-strip flex items-center gap-2">
              <button id="btn-add-cell" className="add-cell-btn" onClick={() => handleAddCell("sql")}>
                <Plus size={12} />
                Add cell
              </button>
              <button
                id="btn-open-notebook"
                className="add-cell-btn"
                onClick={() => updateNotebookMeta(activeTabId, { forceNotebook: true })}
              >
                <FolderOpen size={12} />
                Notebook{notebooksEnabled && serverNotebooks.length > 0 ? ` (${serverNotebooks.length})` : ""}
              </button>
            </div>
          </>
        )}
      </div>

      {/* Right Table Summary Side Panel (Non-destructive catalog inspection) */}
      {activeInspectedTable && (
        <>
          <div
            className={`split-handle-col ${draggingSummarySplit ? "dragging" : ""}`}
            onMouseDown={() => setDraggingSummarySplit(true)}
            onDoubleClick={() => setSummaryPanelWidth(500)}
            title="Drag to resize table summary panel (double-click to reset)"
          />
          <TableSummaryPanel
            target={activeInspectedTable}
            workspace={workspace}
            authEpoch={authEpoch}
            widthPx={summaryPanelWidth}
            maxScanBytes={effectiveMaxScanBytes}
            onQueryInEditor={(nextSql, label) => {
              onSqlChange(nextSql);
              onToast(label ? `Loaded query for ${label}` : "Loaded query in editor");
            }}
            onInsertColumn={(colName) => {
              editorRef.current?.insertAtCursor(quoteIdent(colName));
              onToast(`Inserted ${colName}`);
            }}
            onClose={() => setInspectedTable(null)}
            onToast={onToast}
          />
        </>
      )}
    </section>
  );
}
