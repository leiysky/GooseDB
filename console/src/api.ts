import type {
  CacheStatsResponse,
  CatalogView,
  ClusterResponse,
  HealthResponse,
  JobColumnStatsResponse,
  JobRecord,
  JobsListResponse,
  NotebookFileResponse,
  NotebookListResponse,
  QueryRecord,
  ResultChunkResponse,
  ResultFilterSpec,
  ResultViewQuery,
  SourceVersionDriftDto,
  SourceVersionDto,
  StageExecutionMode,
  SqlLocation,
  TableMaintenanceReport,
  WorkerEntry,
  WorkerSlotsResponse,
  WorkspaceValidationResponse,
} from "./types";

const BEARER_KEY = "goose_console_bearer";
// Bound the raw body echoed in an error; a proxy can answer with a whole HTML page.
const MAX_ERROR_TEXT = 300;

export class ApiError extends Error {
  readonly status: number;
  readonly code?: string;
  readonly location?: SqlLocation;
  constructor(status: number, message: string, code?: string, location?: SqlLocation) {
    super(message);
    this.status = status;
    this.code = code;
    this.location = location;
  }
}

export function getBearerToken(): string {
  try {
    return window.sessionStorage.getItem(BEARER_KEY) ?? "";
  } catch {
    return "";
  }
}

export function setBearerToken(token: string): void {
  try {
    if (token) window.sessionStorage.setItem(BEARER_KEY, token);
    else window.sessionStorage.removeItem(BEARER_KEY);
  } catch {
    // Ignore restricted sessionStorage contexts.
  }
}

export function clearBearerToken(): void {
  try {
    window.sessionStorage.removeItem(BEARER_KEY);
  } catch {
    // Ignore.
  }
}

export function isValidBearerAscii(token: string): boolean {
  return /^[!-~]+$/.test(token);
}

let onUnauthorizedHandler: (() => void) | null = null;
export function registerUnauthorizedHandler(fn: () => void): void {
  onUnauthorizedHandler = fn;
}

function authHeaders(extra?: Record<string, string>, tokenOverride?: string): Record<string, string> {
  const headers: Record<string, string> = { ...extra };
  const tok = tokenOverride !== undefined ? tokenOverride : getBearerToken();
  if (tok) headers["Authorization"] = `Bearer ${tok}`;
  return headers;
}

function parseJsonObject(text: string): Record<string, unknown> | null {
  try {
    const parsed: unknown = text ? JSON.parse(text) : null;
    return parsed !== null && typeof parsed === "object" ? (parsed as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

/** Build the error for a non-2xx response from its JSON detail, else a bounded excerpt of its body. */
export function errorFromResponse(status: number, text: string): ApiError {
  const parsed = parseJsonObject(text);
  const excerpt = text.trim();
  const msg =
    (parsed && typeof parsed.error === "string" && parsed.error) ||
    (excerpt.length > MAX_ERROR_TEXT ? `${excerpt.slice(0, MAX_ERROR_TEXT)}…` : excerpt) ||
    `HTTP ${status}`;
  const code = parsed && typeof parsed.error_code === "string" ? parsed.error_code : undefined;
  return new ApiError(status, msg, code, parsed?.sql_location as SqlLocation | undefined);
}

async function requestJson<T>(
  url: string,
  init: RequestInit & { tokenOverride?: string; suppressAuthPrompt?: boolean } = {},
): Promise<T> {
  const { tokenOverride, suppressAuthPrompt, headers, ...rest } = init;
  const merged = authHeaders(headers as Record<string, string> | undefined, tokenOverride);
  const res = await fetch(url, { ...rest, headers: merged });
  const text = await res.text();
  if (res.status === 401 && !suppressAuthPrompt && !url.startsWith("/api/v1/internal/")) {
    onUnauthorizedHandler?.();
  }
  if (!res.ok) throw errorFromResponse(res.status, text);
  const parsed = parseJsonObject(text);
  // A proxy or static host can answer 200 with HTML; surface that here instead of handing
  // callers a null record that fails later as a property access on null.
  if (parsed === null && text.trim()) {
    throw new ApiError(res.status, `Expected a JSON response from ${url} (HTTP ${res.status})`);
  }
  return parsed as T;
}

export const api = {
  healthz(signal?: AbortSignal): Promise<HealthResponse> {
    return requestJson("/healthz", { signal, suppressAuthPrompt: true });
  },
  readyz(signal?: AbortSignal): Promise<HealthResponse> {
    return requestJson("/readyz", { signal, suppressAuthPrompt: true });
  },
  verifyToken(token: string): Promise<JobsListResponse> {
    return requestJson("/api/v1/jobs?limit=0", { tokenOverride: token, suppressAuthPrompt: true });
  },
  cluster(signal?: AbortSignal): Promise<ClusterResponse> {
    return requestJson("/api/v1/cluster", { signal });
  },
  tables(signal?: AbortSignal): Promise<CatalogView> {
    return requestJson("/api/v1/tables", { signal });
  },
  tableMaintenance(name: string, signal?: AbortSignal): Promise<TableMaintenanceReport> {
    return requestJson(`/api/v1/tables/${encodeURIComponent(name)}/maintenance`, { signal });
  },
  queries(limit = 30, signal?: AbortSignal): Promise<{ queries: QueryRecord[] }> {
    return requestJson(`/api/v1/queries?limit=${limit}`, { signal });
  },
  jobs(limit = 1000, signal?: AbortSignal): Promise<JobsListResponse> {
    return requestJson(`/api/v1/jobs?limit=${limit}`, { signal });
  },
  submitJob(
    body: {
      sql: string;
      workspace?: string;
      wait_ms?: number;
      params?: Record<string, unknown>;
      stage_execution_mode?: StageExecutionMode;
      timeout_ms?: number;
      memory_limit?: number;
      max_scan_bytes?: number;
      inputs?: Record<string, number>;
    },
    signal?: AbortSignal,
  ): Promise<JobRecord> {
    return requestJson("/api/v1/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal,
    });
  },
  pollJob(jobId: number, waitMs = 1000, signal?: AbortSignal): Promise<JobRecord> {
    return requestJson(`/api/v1/jobs/${jobId}?wait_ms=${waitMs}`, { signal });
  },
  cancelJob(jobId: number): Promise<JobRecord> {
    return requestJson(`/api/v1/jobs/${jobId}`, { method: "DELETE" });
  },
  validateWorkspace(dsl: string, signal?: AbortSignal): Promise<WorkspaceValidationResponse> {
    return requestJson("/api/v1/jobs/validate-workspace", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(dsl),
      signal,
    });
  },
  listNotebooks(signal?: AbortSignal): Promise<NotebookListResponse> {
    return requestJson("/api/v1/notebooks", { signal });
  },
  getNotebook(name: string, signal?: AbortSignal): Promise<NotebookFileResponse> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, { signal });
  },
  saveNotebook(
    name: string,
    content: string,
    signal?: AbortSignal,
  ): Promise<{ name: string; updated_at_ms: number; size_bytes: number }> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ content }),
      signal,
    });
  },
  deleteNotebook(name: string, signal?: AbortSignal): Promise<{ deleted: boolean; name: string }> {
    return requestJson(`/api/v1/notebooks/${encodeURIComponent(name)}`, {
      method: "DELETE",
      signal,
    });
  },
  checkNotebookVersions(
    body: { workspace?: string; versions: SourceVersionDto[] },
    signal?: AbortSignal,
  ): Promise<{ changed: SourceVersionDriftDto[] }> {
    return requestJson("/api/v1/notebooks/check-versions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal,
    });
  },
  jobResultRows(
    jobId: number,
    offset: number,
    limit: number,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results?offset=${offset}&limit=${limit}`, {
      headers: { Accept: "application/json" },
      signal,
    });
  },
  jobResultView(
    jobId: number,
    offset: number,
    limit: number,
    view: ResultViewQuery,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results`, {
      method: "POST",
      headers: {
        Accept: "application/json",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        offset,
        limit,
        sort: view.sort ?? undefined,
        filters: view.filters ?? [],
      }),
      signal,
    });
  },
  jobColumnStats(
    jobId: number,
    signal?: AbortSignal,
    filters?: ResultFilterSpec[],
  ): Promise<JobColumnStatsResponse> {
    if (filters && filters.length > 0) {
      return requestJson(`/api/v1/jobs/${jobId}/column-stats`, {
        method: "POST",
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ filters }),
        signal,
      });
    }
    return requestJson(`/api/v1/jobs/${jobId}/column-stats`, {
      headers: { Accept: "application/json" },
      signal,
    });
  },
  jobResultChunk(
    jobId: number,
    chunk: number,
    limit: number,
    signal?: AbortSignal,
  ): Promise<ResultChunkResponse> {
    return requestJson(`/api/v1/jobs/${jobId}/results?chunk=${chunk}&limit=${limit}`, {
      headers: { Accept: "application/json" },
      signal,
    });
  },
  async exportJobResults(
    jobId: number,
    format: "csv" | "tsv" | "jsonl" | "json",
    view?: ResultViewQuery | null,
  ): Promise<Blob> {
    const accept =
      format === "csv"
        ? "text/csv"
        : format === "tsv"
          ? "text/tab-separated-values"
          : format === "json"
            ? "application/json"
            : "application/x-ndjson";
    const hasView = Boolean(view && (view.sort || (view.filters && view.filters.length > 0)));
    const res = await fetch(`/api/v1/jobs/${jobId}/results`, {
      method: hasView ? "POST" : "GET",
      headers: authHeaders(
        hasView ? { Accept: accept, "Content-Type": "application/json" } : { Accept: accept },
      ),
      body: hasView
        ? JSON.stringify({
            sort: view?.sort ?? undefined,
            filters: view?.filters ?? [],
          })
        : undefined,
    });
    if (res.status === 401) onUnauthorizedHandler?.();
    if (!res.ok) throw errorFromResponse(res.status, await res.text());
    return res.blob();
  },
  cacheStats(signal?: AbortSignal): Promise<CacheStatsResponse> {
    return requestJson("/api/v1/cache/stats", { signal });
  },
  drainWorker({ worker_id, generation }: Pick<WorkerEntry, "worker_id" | "generation">): Promise<WorkerEntry> {
    if (!generation || !/^\d+$/.test(generation)) {
      throw new Error("Refresh the worker list to get its current registration.");
    }
    return requestJson(`/api/v1/admin/workers/${encodeURIComponent(worker_id)}/drain`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ generation }),
    });
  },
  workerSlots(workerId: string, after?: number, signal?: AbortSignal): Promise<WorkerSlotsResponse> {
    const qs = new URLSearchParams({ worker_id: workerId });
    if (after !== undefined) qs.set("after", String(after));
    return requestJson(`/api/v1/cluster/worker-slots?${qs.toString()}`, { signal });
  },
};
