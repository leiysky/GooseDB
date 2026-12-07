import { Download, Square } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useMemo, useState } from "react";
import { api } from "../api";
import { HighlightedSql, PlansTabs, ProfileDag, RboTraceView } from "../components/ProfileDag";
import { fmtBytes, fmtMs, fmtNum, formatCell, statePillTone } from "../lib/format";
import type { JobRecord, ResultChunkResponse } from "../types";

interface JobsPageProps {
  jobs: JobRecord[];
  totalCount: number;
  selectedJobId: number | null;
  onSelectJob: (jobId: number) => void;
  authEpoch: number;
  refreshControl: ReactNode;
  onReload: () => void;
  onOpenJobInStudio: (job: JobRecord) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

const JOB_STATES = ["ALL", "RUNNING", "QUEUED", "PROVISIONING", "SUCCEEDED", "FAILED", "CANCELLED"] as const;

export function JobsPage({
  jobs,
  totalCount,
  selectedJobId,
  onSelectJob,
  authEpoch,
  refreshControl,
  onReload,
  onOpenJobInStudio,
  onToast,
}: JobsPageProps) {
  const [stateFilter, setStateFilter] = useState<(typeof JOB_STATES)[number]>("ALL");
  const [search, setSearch] = useState("");
  const [tab, setTab] = useState<"lineage" | "results" | "profile" | "rbo" | "plans">(() => {
    try {
      const t = new URLSearchParams(window.location.search).get("tab");
      if (t === "lineage" || t === "results" || t === "profile" || t === "rbo" || t === "plans") return t;
    } catch {
      // Ignore.
    }
    return "lineage";
  });

  const [previewChunkIdx, setPreviewChunkIdx] = useState(0);
  const [previewData, setPreviewData] = useState<ResultChunkResponse | null>(null);
  const [previewLoading, setPreviewLoading] = useState(false);
  const [previewError, setPreviewError] = useState<string | null>(null);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return jobs.filter((j) => {
      if (stateFilter !== "ALL" && j.state.toUpperCase() !== stateFilter) return false;
      if (!q) return true;
      return j.sql.toLowerCase().includes(q) || String(j.job_id).includes(q);
    });
  }, [jobs, stateFilter, search]);

  const activeJob = useMemo(() => {
    if (selectedJobId != null) {
      const found = jobs.find((j) => j.job_id === selectedJobId);
      if (found) return found;
    }
    return filtered[0] ?? jobs[0] ?? null;
  }, [jobs, filtered, selectedJobId]);

  const fetchPreview = useCallback(
    async (job: JobRecord, chunk: number, signal?: AbortSignal) => {
      setPreviewLoading(true);
      setPreviewError(null);
      try {
        const res = await api.jobResultChunk(job.job_id, chunk, 50, signal);
        if (!signal?.aborted) {
          setPreviewChunkIdx(chunk);
          setPreviewData(res);
        }
      } catch (err) {
        if (!signal?.aborted) {
          setPreviewData(null);
          setPreviewError(err instanceof Error ? err.message : "Failed to fetch result chunk.");
        }
      } finally {
        if (!signal?.aborted) setPreviewLoading(false);
      }
    },
    [],
  );

  // Reset preview & abort in-flight preview fetches when switching jobs or auth epoch.
  useEffect(() => {
    setPreviewData(null);
    setPreviewError(null);
    setPreviewChunkIdx(0);
    if (!activeJob || tab !== "results" || activeJob.state.toUpperCase() !== "SUCCEEDED") return;
    const ctrl = new AbortController();
    void fetchPreview(activeJob, 0, ctrl.signal);
    return () => ctrl.abort();
  }, [activeJob?.job_id, tab, authEpoch, fetchPreview]);

  async function handleCancel(jobId: number) {
    try {
      await api.cancelJob(jobId);
      onToast(`Cancelled job #${jobId}`, "warn");
      onReload();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cancel failed", "err");
    }
  }

  async function handleExport(jobId: number, format: "csv" | "tsv" | "jsonl") {
    try {
      const blob = await api.exportJobResults(jobId, format);
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `goose-job-${jobId}.${format}`;
      a.click();
      URL.revokeObjectURL(url);
      onToast(`Exported job #${jobId} as ${format.toUpperCase()}`);
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Export failed", "err");
    }
  }

  return (
    <section id="page-jobs" className="nb-page-scroll">
      <div id="panel-jobs" className="nb-page-inner">
        {/* Framed Toolbar Strip */}
        <div className="nb-toolbar-strip">
          <div className="nb-seg flex-wrap">
            {JOB_STATES.map((st) => (
              <button
                key={st}
                className={stateFilter === st ? "active" : ""}
                onClick={() => setStateFilter(st)}
              >
                {st}
              </button>
            ))}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <input
              className="nb-input w-[200px]"
              placeholder="Filter by SQL or Job ID..."
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
            <span className="pill">
              {fmtNum(filtered.length)} / {fmtNum(totalCount)}
            </span>
            {refreshControl}
          </div>
        </div>

        {/* Queue Table Container */}
        <div className="nb-card">
          <div className="nb-scroll-body max-h-[300px]">
            <table className="goose-table">
              <thead>
                <tr>
                  <th>ID</th>
                  <th>State</th>
                  <th>SQL</th>
                  <th>Routing</th>
                  <th className="num">Wall</th>
                  <th className="num">Rows</th>
                  <th className="num">Scan Out / Charged</th>
                  <th className="num">Spill</th>
                  <th className="text-right">Action</th>
                </tr>
              </thead>
              <tbody>
                {filtered.length === 0 ? (
                  <tr>
                    <td colSpan={9} className="py-8 text-center" style={{ color: "var(--ink-3)" }}>
                      No matching jobs.
                    </td>
                  </tr>
                ) : (
                  filtered.map((j) => {
                    const active = ["QUEUED", "PROVISIONING", "RUNNING"].includes(j.state.toUpperCase());
                    const charged = j.progress?.charged_scan_bytes;
                    const spill = j.progress?.spilled_bytes ?? 0;
                    return (
                      <tr
                        key={j.job_id}
                        className={`cursor-pointer ${activeJob?.job_id === j.job_id ? "selected" : ""}`}
                        onClick={() => onSelectJob(j.job_id)}
                      >
                        <td className="mono font-bold" style={{ color: "var(--ink)" }}>#{j.job_id}</td>
                        <td>
                          <span className={`pill ${statePillTone(j.state)}`}>{j.state}</span>
                        </td>
                        <td className="mono max-w-[360px] truncate" style={{ color: "var(--ink)" }}>
                          {j.sql}
                        </td>
                        <td>
                          <span className="pill">{j.routing_mode ?? "—"}</span>
                        </td>
                        <td className="mono num">{fmtMs(j.wall_ms)}</td>
                        <td className="mono num">{fmtNum(j.total_rows)}</td>
                        <td className="mono num">
                          {fmtBytes(j.bytes_scanned)}
                          {charged != null ? ` / ${fmtBytes(charged)}` : ""}
                        </td>
                        <td className="mono num" style={{ color: spill > 0 ? "var(--warn-text)" : "var(--ink-3)" }}>
                          {fmtBytes(spill)}
                        </td>
                        <td className="text-right">
                          {active && (
                            <button
                              className="nb-btn nb-btn-sm nb-btn-danger"
                              onClick={(e) => {
                                e.stopPropagation();
                                void handleCancel(j.job_id);
                              }}
                            >
                              <Square size={10} fill="currentColor" />
                              Cancel
                            </button>
                          )}
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </div>

        {/* Job Inspector */}
        {activeJob && (
          <div className="nb-card">
            <div className="nb-card-head flex-wrap">
              <div className="flex flex-wrap items-center gap-2.5">
                <span className="mono text-[13.5px] font-extrabold">Job #{activeJob.job_id}</span>
                <span className={`pill ${statePillTone(activeJob.state)}`}>{activeJob.state}</span>
                {activeJob.routing_mode && <span className="pill accent">{activeJob.routing_mode}</span>}
                {activeJob.stage_execution_mode && (
                  <span className="pill info">stage:{String(activeJob.stage_execution_mode)}</span>
                )}
                {activeJob.progress?.distributed_execution_id != null && (
                  <span className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                    exec_id={activeJob.progress.distributed_execution_id}
                  </span>
                )}
              </div>
              <button className="nb-btn nb-btn-sm" onClick={() => onOpenJobInStudio(activeJob)}>
                Open in SQL Studio
              </button>
            </div>

            <div
              className="flex h-[38px] items-center justify-between gap-3 px-4"
              style={{ borderBottom: "1px solid var(--border-soft)", background: "var(--bg)" }}
            >
              <div className="flex h-full items-center gap-1">
                <button className={`tab-btn ${tab === "lineage" ? "active" : ""}`} onClick={() => setTab("lineage")}>
                  Summary &amp; Fragment Lineage
                </button>
                <button className={`tab-btn ${tab === "results" ? "active" : ""}`} onClick={() => setTab("results")}>
                  Results Preview
                </button>
                <button className={`tab-btn ${tab === "profile" ? "active" : ""}`} onClick={() => setTab("profile")}>
                  Profile DAG
                </button>
                <button className={`tab-btn ${tab === "rbo" ? "active" : ""}`} onClick={() => setTab("rbo")}>
                  RBO Trace
                </button>
                <button className={`tab-btn ${tab === "plans" ? "active" : ""}`} onClick={() => setTab("plans")}>
                  Plans
                </button>
              </div>
              <div className="mono hidden items-center gap-2 text-[11px] md:flex" style={{ color: "var(--ink-3)" }}>
                <span>{fmtMs(activeJob.wall_ms)}</span>
                <span>·</span>
                <span>{fmtNum(activeJob.total_rows)} rows</span>
                <span>·</span>
                <span>Scan {fmtBytes(activeJob.bytes_scanned)}</span>
              </div>
            </div>

            <div className="p-4">
              {tab === "lineage" && (
                <div className="flex flex-col gap-4">
                  {activeJob.error && (
                    <div
                      className="mono rounded px-3.5 py-2.5 text-[12px]"
                      style={{ background: "var(--err-soft)", color: "var(--err-text)", border: "1px solid var(--err)" }}
                    >
                      {activeJob.error}
                    </div>
                  )}

                  <HighlightedSql sql={activeJob.sql} />

                  <div>
                    <div className="mb-2 text-[12.5px] font-bold">Fragment Attempts &amp; Lineage</div>
                    {activeJob.progress?.fragment_attempts && activeJob.progress.fragment_attempts.length > 0 ? (
                      <div className="overflow-x-auto rounded" style={{ border: "1px solid var(--border-soft)" }}>
                        <table className="goose-table">
                          <thead>
                            <tr>
                              <th>Stage</th>
                              <th>Shard</th>
                              <th>Attempt</th>
                              <th>Worker</th>
                              <th>Status</th>
                              <th className="num">Splits</th>
                              <th className="num">Output Chunks</th>
                            </tr>
                          </thead>
                          <tbody>
                            {activeJob.progress.fragment_attempts.map((f, idx) => (
                              <tr key={idx}>
                                <td className="mono">Stage {f.stage}</td>
                                <td className="mono">{f.shard}/{f.width}</td>
                                <td>
                                  <span className={`pill ${f.replay ? "warn" : ""}`}>
                                    #{f.attempt}{f.replay ? " · Replay" : ""}
                                  </span>
                                </td>
                                <td className="mono font-semibold" style={{ color: "var(--ink)" }}>{f.worker}</td>
                                <td>
                                  <span className={`pill ${f.committed ? "ok" : "err"}`}>
                                    {f.committed ? "Committed" : "Superseded"}
                                  </span>
                                </td>
                                <td className="mono num">{fmtNum(f.scanned_splits)}</td>
                                <td className="mono num">{fmtNum(f.output_chunks)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    ) : (
                      <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                        Executed locally on coordinator (no distributed fragment attempts).
                      </div>
                    )}
                  </div>
                </div>
              )}

              {tab === "results" && (
                <div className="flex flex-col gap-3">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span className="mono text-[12px]" style={{ color: "var(--ink-3)" }}>
                      {previewData
                        ? `Chunk ${previewData.chunk_index + 1} / ${Math.max(1, previewData.chunk_count)} · Showing ${fmtNum(previewData.rows.length)} preview rows (max 50/chunk)`
                        : previewLoading
                          ? "Loading result chunk..."
                          : "Result preview"}
                    </span>
                    <div className="flex items-center gap-1.5">
                      {activeJob.state.toUpperCase() === "SUCCEEDED" && !activeJob.explain_text && (
                        <>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "csv")}
                          >
                            <Download size={11} />
                            CSV
                          </button>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "tsv")}
                          >
                            <Download size={11} />
                            TSV
                          </button>
                          <button
                            className="soft-btn soft-btn-outlined !h-7 !text-[11px]"
                            onClick={() => void handleExport(activeJob.job_id, "jsonl")}
                          >
                            <Download size={11} />
                            JSONL
                          </button>
                        </>
                      )}
                      <button
                        data-job-prev
                        className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                        disabled={previewLoading || previewChunkIdx <= 0}
                        onClick={() => void fetchPreview(activeJob, previewChunkIdx - 1)}
                      >
                        ‹ Previous chunk
                      </button>
                      <button
                        data-job-next
                        className="soft-btn soft-btn-outlined !h-7 !text-[11.5px]"
                        disabled={
                          previewLoading ||
                          !previewData ||
                          previewChunkIdx + 1 >= previewData.chunk_count
                        }
                        onClick={() => void fetchPreview(activeJob, previewChunkIdx + 1)}
                      >
                        Next chunk ›
                      </button>
                    </div>
                  </div>

                  {previewError && (
                    <div className="rounded px-3 py-2 text-[12px]" style={{ background: "var(--err-soft)", color: "var(--err-text)" }}>
                      {previewError}
                    </div>
                  )}

                  {previewData && (
                    <div className="overflow-x-auto rounded" style={{ border: "1px solid var(--border-soft)" }}>
                      <table className="goose-table">
                        <thead>
                          <tr>
                            {activeJob.schema.map((c, idx) => (
                              <th key={idx}>{c.name}</th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {previewData.rows.length === 0 ? (
                            <tr>
                              <td colSpan={Math.max(1, activeJob.schema.length)} className="py-5 text-center" style={{ color: "var(--ink-3)" }}>
                                0 rows in this chunk.
                              </td>
                            </tr>
                          ) : (
                            previewData.rows.map((r, rIdx) => (
                              <tr key={rIdx}>
                                {r.map((cell, cIdx) => {
                                  const f = formatCell(cell, activeJob.schema[cIdx]?.data_type);
                                  return (
                                    <td key={cIdx} className={`mono ${f.kind === "num" ? "num" : ""}`}>
                                      {f.kind === "null" ? <span className="italic opacity-60">NULL</span> : f.text}
                                    </td>
                                  );
                                })}
                              </tr>
                            ))
                          )}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              )}

              {tab === "profile" && (
                <div className="h-[520px] overflow-hidden rounded" style={{ border: "1px solid var(--border-soft)" }}>
                  <ProfileDag profile={activeJob.profile} job={activeJob} />
                </div>
              )}
              {tab === "rbo" && <RboTraceView trace={activeJob.rbo_trace} />}
              {tab === "plans" && (
                <PlansTabs
                  logical={activeJob.logical_plan}
                  optimized={activeJob.optimized_plan}
                  physical={activeJob.physical_plan}
                />
              )}
            </div>
          </div>
        )}
      </div>
    </section>
  );
}
