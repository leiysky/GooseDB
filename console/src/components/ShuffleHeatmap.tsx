import { useMemo, useState } from "react";
import type { ShuffleProfileDto } from "../types";
import { fmtBytes, fmtMs, fmtNum } from "../lib/format";
import {
  buildShuffleMatrix,
  buildWorkerSummary,
  endpointLabel,
  heatCellBg,
  heatStrokeColor,
  summarizeShuffle,
  type ShuffleHeatMetric,
  type ShuffleMatrixCell,
} from "../lib/shuffleHeatmap";

function fmtMetric(metric: ShuffleHeatMetric, val: number): string {
  if (val <= 0) return "0";
  return metric === "time_ms" ? fmtMs(val) : fmtBytes(val);
}

export function ShuffleHeatmap({ shuffle }: { shuffle: ShuffleProfileDto }) {
  const [metric, setMetric] = useState<ShuffleHeatMetric>("wire_bytes");
  const [exchangeFilter, setExchangeFilter] = useState<string>("all");
  const [layoutMode, setLayoutMode] = useState<"auto" | "workers" | "matrix">("auto");
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  const summary = useMemo(() => summarizeShuffle(shuffle), [shuffle]);
  const activeExchange =
    exchangeFilter !== "all" && summary && !summary.byExchange.has(exchangeFilter)
      ? "all"
      : exchangeFilter;

  const matrix = useMemo(
    () => buildShuffleMatrix(shuffle, metric, activeExchange),
    [shuffle, metric, activeExchange],
  );

  const workerSummary = useMemo(() => buildWorkerSummary(matrix), [matrix]);
  const effectiveLayout: "workers" | "matrix" =
    layoutMode === "auto"
      ? Math.max(matrix.senders.length, matrix.receivers.length) > 8
        ? "workers"
        : "matrix"
      : layoutMode;

  const selectedCell: ShuffleMatrixCell | null = useMemo(() => {
    if (selectedKey && matrix.cells.has(selectedKey)) {
      return matrix.cells.get(selectedKey) ?? null;
    }
    return workerSummary.topPairs[0] ?? null;
  }, [matrix, workerSummary, selectedKey]);

  if (!summary) {
    return (
      <div className="p-6 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
        No distributed shuffle metrics recorded for this query.
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-3 p-4">
      {/* Top KPI Strip + Layout & Metric Switchers */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2 text-[11.5px]">
          <span className="pill info">Wire {fmtBytes(summary.totalWireBytes)}</span>
          {summary.totalRawBytes > 0 && (
            <span className="pill">
              Raw {fmtBytes(summary.totalRawBytes)}
              {summary.compressionRatio != null && summary.compressionRatio > 1.05
                ? ` (${summary.compressionRatio.toFixed(2)}×)`
                : ""}
            </span>
          )}
          {summary.totalTimeMs > 0 && (
            <span className="pill">Shuffle CPU+Wait {fmtMs(summary.totalTimeMs)}</span>
          )}
          {summary.peakSkew != null && (
            <span className={`pill ${summary.peakSkew >= 2.0 ? "warn" : "ok"}`}>
              Peak bucket skew {summary.peakSkew.toFixed(2)}×
            </span>
          )}
          {summary.omittedEdgeCount > 0 && (
            <span
              className="pill warn"
              title="Per-exchange edge detail is capped; totals include overflow counters from omitted edges"
            >
              +{summary.omittedEstimated ? "~" : ""}
              {fmtNum(summary.omittedEdgeCount)} overflow edges ({fmtBytes(summary.omittedWireBytes)})
            </span>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div className="nb-seg" role="group" aria-label="Shuffle view layout">
            <button
              className={effectiveLayout === "workers" ? "active" : ""}
              onClick={() => setLayoutMode("workers")}
              title="Linear O(N) per-worker send/receive heatmap + top hot pairs"
            >
              Workers (O(N))
            </button>
            <button
              className={effectiveLayout === "matrix" ? "active" : ""}
              onClick={() => setLayoutMode("matrix")}
              title="Sender x Receiver matrix heatmap"
            >
              Matrix
            </button>
          </div>

          <div className="nb-seg" role="group" aria-label="Shuffle heatmap metric">
            <button
              className={metric === "wire_bytes" ? "active" : ""}
              onClick={() => setMetric("wire_bytes")}
            >
              Wire Bytes
            </button>
            <button
              className={metric === "raw_bytes" ? "active" : ""}
              onClick={() => setMetric("raw_bytes")}
            >
              Raw Bytes
            </button>
            <button
              className={metric === "time_ms" ? "active" : ""}
              onClick={() => setMetric("time_ms")}
            >
              CPU + Wait
            </button>
          </div>
        </div>
      </div>

      {/* Exchange Filter Pills */}
      {summary.exchanges.length > 1 && (
        <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
          <button
            className={`pill cursor-pointer ${activeExchange === "all" ? "accent" : ""}`}
            onClick={() => setExchangeFilter("all")}
          >
            All exchanges ({summary.exchanges.length})
          </button>
          {summary.exchanges.map((exId) => {
            const ex = summary.byExchange.get(exId)!;
            const active = activeExchange === exId;
            return (
              <button
                key={exId}
                className={`pill cursor-pointer ${active ? "accent" : ""}`}
                onClick={() => setExchangeFilter(exId)}
              >
                Ex {exId} · {fmtBytes(ex.wireBytes)}
              </button>
            );
          })}
        </div>
      )}

      {/* Main Heatmap Panel (Workers O(N) or Sender x Receiver Matrix) + Selected Edge Inspector */}
      {matrix.senders.length > 0 && matrix.receivers.length > 0 && (
        <div className="flex flex-col gap-3 lg:flex-row">
          <div
            className="min-w-0 flex-1 overflow-auto rounded"
            style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
          >
            <div
              className="flex items-center justify-between px-3 py-1.5 text-[11px]"
              style={{ borderBottom: "1px solid var(--border-soft)", background: "var(--bg)" }}
            >
              <span className="font-semibold" style={{ color: "var(--ink-2)" }}>
                {effectiveLayout === "workers"
                  ? "Per-Worker Shuffle Heat (O(N))"
                  : "Sender → Receiver Heatmap"}
                {activeExchange === "all" ? " (All recorded exchanges)" : ` (Exchange ${activeExchange})`}
              </span>
              <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
                Peak pair: {fmtMetric(metric, matrix.maxCell)}
                {matrix.omittedValue > 0
                  ? ` · Overflow: ${fmtMetric(metric, matrix.omittedValue)}`
                  : ""}
              </span>
            </div>

            {effectiveLayout === "matrix" ? (
              <table className="goose-table mono w-full text-[11px]">
                <thead>
                  <tr>
                    <th className="text-left" style={{ width: 68 }}>
                      S \ R
                    </th>
                    {matrix.receivers.map((rk) => (
                      <th key={rk} className="num">
                        {endpointLabel(rk)}
                      </th>
                    ))}
                    <th className="num" style={{ borderLeft: "1px solid var(--border-soft)" }}>
                      Send Σ
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {matrix.senders.map((sk) => (
                    <tr key={sk}>
                      <th scope="row" className="text-left font-semibold">
                        {endpointLabel(sk)}
                      </th>
                      {matrix.receivers.map((rk) => {
                        const key = `${sk}->${rk}`;
                        const cell = matrix.cells.get(key);
                        const selected =
                          selectedCell &&
                          `${selectedCell.senderKey}->${selectedCell.receiverKey}` === key;
                        return (
                          <td
                            key={rk}
                            className="num cursor-pointer transition-colors"
                            style={{
                              background: cell ? heatCellBg(cell.intensity) : "transparent",
                              outline: selected ? "2px solid var(--accent)" : undefined,
                              outlineOffset: selected ? "-2px" : undefined,
                              color: cell ? "var(--ink-1)" : "var(--ink-3)",
                              fontWeight: cell && cell.intensity >= 0.65 ? 700 : 500,
                            }}
                            title={
                              cell
                                ? `${endpointLabel(sk)} → ${endpointLabel(rk)}: Wire ${fmtBytes(cell.wireBytes)}, Raw ${fmtBytes(cell.rawBytes)}, Time ${fmtMs(cell.timeMs)}, Frames ${fmtNum(cell.frames)}`
                                : `${endpointLabel(sk)} → ${endpointLabel(rk)}: no recorded edge`
                            }
                            onClick={() => cell && setSelectedKey(key)}
                          >
                            {cell ? fmtMetric(metric, cell.value) : "·"}
                          </td>
                        );
                      })}
                      <td
                        className="num font-semibold"
                        style={{ borderLeft: "1px solid var(--border-soft)", color: "var(--ink-2)" }}
                      >
                        {fmtMetric(metric, matrix.rowTotals.get(sk) ?? 0)}
                      </td>
                    </tr>
                  ))}
                </tbody>
                <tfoot>
                  <tr style={{ borderTop: "1px solid var(--border-soft)" }}>
                    <th scope="row" className="text-left font-semibold">
                      Recv Σ
                    </th>
                    {matrix.receivers.map((rk) => (
                      <td key={rk} className="num font-semibold" style={{ color: "var(--ink-2)" }}>
                        {fmtMetric(metric, matrix.colTotals.get(rk) ?? 0)}
                      </td>
                    ))}
                    <td
                      className="num font-bold"
                      style={{ borderLeft: "1px solid var(--border-soft)" }}
                    >
                      {fmtMetric(metric, matrix.totalVisible)}
                    </td>
                  </tr>
                </tfoot>
              </table>
            ) : (
              <div className="flex flex-col">
                <table className="goose-table mono w-full text-[11px]">
                  <thead>
                    <tr>
                      <th className="text-left" style={{ width: 68 }}>
                        Worker
                      </th>
                      <th className="text-left" style={{ width: 140 }}>
                        Send Heat
                      </th>
                      <th className="num">Send</th>
                      <th className="text-left" style={{ width: 140 }}>
                        Recv Heat
                      </th>
                      <th className="num">Recv</th>
                      <th className="text-left">Top Outgoing</th>
                      <th className="text-left">Top Incoming</th>
                    </tr>
                  </thead>
                  <tbody>
                    {workerSummary.rows.map((row) => (
                      <tr key={row.workerKey}>
                        <th scope="row" className="text-left font-semibold">
                          {endpointLabel(row.workerKey)}
                        </th>
                        <td>
                          <div className="bar-track" style={{ height: 8 }}>
                            <div
                              className="bar-seg"
                              style={{
                                width: `${Math.max(row.sendValue > 0 ? 4 : 0, row.sendIntensity * 100)}%`,
                                background: heatStrokeColor(row.sendIntensity),
                              }}
                            />
                          </div>
                        </td>
                        <td
                          className="num font-semibold"
                          style={{ background: heatCellBg(row.sendIntensity * 0.85) }}
                        >
                          {fmtMetric(metric, row.sendValue)}
                        </td>
                        <td>
                          <div className="bar-track" style={{ height: 8 }}>
                            <div
                              className="bar-seg"
                              style={{
                                width: `${Math.max(row.recvValue > 0 ? 4 : 0, row.recvIntensity * 100)}%`,
                                background: heatStrokeColor(row.recvIntensity),
                              }}
                            />
                          </div>
                        </td>
                        <td
                          className="num font-semibold"
                          style={{ background: heatCellBg(row.recvIntensity * 0.85) }}
                        >
                          {fmtMetric(metric, row.recvValue)}
                        </td>
                        <td>
                          {row.topOutgoing ? (
                            <button
                              className="cursor-pointer underline decoration-dotted"
                              onClick={() =>
                                setSelectedKey(`${row.workerKey}->${row.topOutgoing!.peerKey}`)
                              }
                            >
                              → {endpointLabel(row.topOutgoing.peerKey)} (
                              {fmtMetric(metric, row.topOutgoing.value)})
                            </button>
                          ) : (
                            "—"
                          )}
                        </td>
                        <td>
                          {row.topIncoming ? (
                            <button
                              className="cursor-pointer underline decoration-dotted"
                              onClick={() =>
                                setSelectedKey(`${row.topIncoming!.peerKey}->${row.workerKey}`)
                              }
                            >
                              ← {endpointLabel(row.topIncoming.peerKey)} (
                              {fmtMetric(metric, row.topIncoming.value)})
                            </button>
                          ) : (
                            "—"
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                {workerSummary.topPairs.length > 0 && (
                  <div
                    className="flex flex-wrap items-center gap-1.5 px-3 py-2 text-[10.5px]"
                    style={{ borderTop: "1px solid var(--border-soft)", background: "var(--bg)" }}
                  >
                    <span className="font-semibold" style={{ color: "var(--ink-3)" }}>
                      Hottest pairs:
                    </span>
                    {workerSummary.topPairs.slice(0, 8).map((cell) => {
                      const key = `${cell.senderKey}->${cell.receiverKey}`;
                      const selected =
                        selectedCell &&
                        `${selectedCell.senderKey}->${selectedCell.receiverKey}` === key;
                      return (
                        <button
                          key={key}
                          className="mono cursor-pointer rounded px-1.5 py-0.5"
                          style={{
                            background: heatCellBg(cell.intensity),
                            border: selected
                              ? "1.5px solid var(--accent)"
                              : "1px solid var(--border-soft)",
                          }}
                          onClick={() => setSelectedKey(key)}
                        >
                          {endpointLabel(cell.senderKey)}→{endpointLabel(cell.receiverKey)}{" "}
                          {fmtMetric(metric, cell.value)}
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>
            )}
          </div>

          {/* Selected Edge Inspector */}
          {selectedCell && (
            <div
              className="w-full shrink-0 rounded p-3 lg:w-[270px]"
              style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
            >
              <div className="mb-2 flex items-center justify-between">
                <span className="mono text-[12px] font-bold">
                  {endpointLabel(selectedCell.senderKey)} → {endpointLabel(selectedCell.receiverKey)}
                </span>
                <span className="pill">
                  {selectedCell.edgeCount} edge{selectedCell.edgeCount === 1 ? "" : "s"}
                </span>
              </div>
              <div className="mono grid grid-cols-2 gap-1.5 text-[11px]">
                <div className="rounded p-1.5" style={{ background: "var(--bg)" }}>
                  <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                    Wire
                  </div>
                  <div className="font-bold">{fmtBytes(selectedCell.wireBytes)}</div>
                </div>
                <div className="rounded p-1.5" style={{ background: "var(--bg)" }}>
                  <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                    Raw
                  </div>
                  <div className="font-bold">{fmtBytes(selectedCell.rawBytes)}</div>
                </div>
                <div className="rounded p-1.5" style={{ background: "var(--bg)" }}>
                  <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                    Frames
                  </div>
                  <div className="font-bold">{fmtNum(selectedCell.frames)}</div>
                </div>
                <div className="rounded p-1.5" style={{ background: "var(--bg)" }}>
                  <div className="text-[10px]" style={{ color: "var(--ink-3)" }}>
                    CPU + Wait
                  </div>
                  <div className="font-bold">{fmtMs(selectedCell.timeMs)}</div>
                </div>
              </div>
              <div className="mt-2.5 flex max-h-[180px] flex-col gap-1 overflow-y-auto text-[10.5px]">
                {Object.entries(selectedCell.counters)
                  .filter(([, v]) => v > 0)
                  .sort((a, b) => b[1] - a[1])
                  .map(([k, v]) => {
                    const isNs = k.endsWith("_ns");
                    const isBytes = k.endsWith("_bytes");
                    const label = (isNs ? k.slice(0, -3) : k).replaceAll("_", " ");
                    const formatted = isNs ? fmtMs(v / 1e6) : isBytes ? fmtBytes(v) : fmtNum(v);
                    return (
                      <div key={k} className="flex items-center justify-between gap-2">
                        <span className="truncate" style={{ color: "var(--ink-3)" }}>
                          {label}
                        </span>
                        <span className="mono shrink-0 font-semibold">{formatted}</span>
                      </div>
                    );
                  })}
              </div>
            </div>
          )}
        </div>
      )}

      {/* Stage Bucket Skew Heatmap */}
      {summary.stageSkews.length > 0 && (
        <div
          className="rounded p-3"
          style={{ border: "1px solid var(--border-soft)", background: "var(--surface)" }}
        >
          <div className="mb-2 flex items-center justify-between">
            <span className="text-[11.5px] font-semibold" style={{ color: "var(--ink-2)" }}>
              Stage Partition Bucket Heat (Top Buckets by Bytes)
            </span>
            <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
              {summary.stageSkews.length} stages with bucket stats
            </span>
          </div>
          <div className="flex flex-col gap-2">
            {summary.stageSkews.map((st) => (
              <div
                key={st.stage}
                className="flex flex-wrap items-center gap-2 rounded px-2.5 py-1.5"
                style={{ background: "var(--bg)" }}
              >
                <span className="mono w-[74px] shrink-0 text-[11px] font-bold">
                  Stage {st.stage}
                </span>
                <span
                  className={`pill ${
                    st.byteMaxMean != null && st.byteMaxMean >= 2.0
                      ? "err"
                      : st.byteMaxMean != null && st.byteMaxMean >= 1.3
                        ? "warn"
                        : "ok"
                  }`}
                  title="Max bucket bytes divided by mean bucket bytes"
                >
                  {st.byteMaxMean != null ? `${st.byteMaxMean.toFixed(2)}× skew` : "—"}
                </span>
                <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
                  p50 {fmtBytes(st.p50BucketBytes)} · max {fmtBytes(st.maxBucketBytes)} (
                  {st.bucketCount} buckets)
                </span>
                <div className="flex flex-wrap items-center gap-1">
                  {st.topBuckets.slice(0, 8).map((b) => (
                    <span
                      key={b.bucket}
                      className="mono rounded px-1.5 py-0.5 text-[10px]"
                      style={{
                        background: heatCellBg(b.intensity),
                        border: "1px solid var(--border-soft)",
                      }}
                      title={`Bucket #${b.bucket}: ${fmtBytes(b.bytes)}, ${fmtNum(b.rows)} rows`}
                    >
                      B{b.bucket}: {fmtBytes(b.bytes)}
                    </span>
                  ))}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
}
