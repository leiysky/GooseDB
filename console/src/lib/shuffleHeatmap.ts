import type { ShuffleEdge, ShuffleProfileDto, TaskStage } from "../types.ts";

export type ShuffleHeatMetric = "wire_bytes" | "raw_bytes" | "time_ms";

export interface ExchangeSummary {
  exchange: string;
  edgeCount: number;
  wireBytes: number;
  rawBytes: number;
  timeMs: number;
  frames: number;
  spillBytes: number;
}

export interface StageBucketHotspot {
  bucket: number;
  rows: number;
  bytes: number;
  intensity: number;
}

export interface StageSkewSummary {
  stage: string;
  byteMaxMean: number | null;
  rowMaxMean: number | null;
  maxBucketBytes: number;
  p50BucketBytes: number | null;
  p90BucketBytes: number | null;
  bucketCount: number;
  topBuckets: StageBucketHotspot[];
}

export interface ShuffleSummary {
  totalWireBytes: number;
  totalRawBytes: number;
  totalTimeMs: number;
  compressionRatio: number | null;
  visibleWireBytes: number;
  visibleRawBytes: number;
  visibleTimeMs: number;
  omittedWireBytes: number;
  omittedRawBytes: number;
  omittedTimeMs: number;
  omittedEdgeCount: number;
  omittedEstimated: boolean;
  exchanges: string[];
  byExchange: Map<string, ExchangeSummary>;
  stageSkews: StageSkewSummary[];
  peakSkew: number | null;
}

export interface ShuffleMatrixCell {
  senderKey: string;
  receiverKey: string;
  value: number;
  intensity: number;
  wireBytes: number;
  rawBytes: number;
  timeMs: number;
  frames: number;
  spillBytes: number;
  edgeCount: number;
  counters: Record<string, number>;
}

export interface ShuffleMatrixModel {
  metric: ShuffleHeatMetric;
  exchangeFilter: string;
  senders: string[];
  receivers: string[];
  cells: Map<string, ShuffleMatrixCell>;
  rowTotals: Map<string, number>;
  colTotals: Map<string, number>;
  maxCell: number;
  totalVisible: number;
  omittedValue: number;
  omittedEdgeCount: number;
}

const TIME_NS_KEYS = [
  "encode_cpu_ns",
  "compress_cpu_ns",
  "send_cpu_ns",
  "pull_send_cpu_ns",
  "receive_cpu_ns",
  "pull_receive_cpu_ns",
  "decode_cpu_ns",
  "pull_read_ns",
  "credit_wait_ns",
  "input_wait_ns",
  "object_get_ns",
  "object_put_ns",
  "object_read_wait_ns",
] as const;

export function extractExchangeId(operator: string): string | null {
  const srcMatch = /^ExchangeSourceExec\s*\((\d+)\)/i.exec(operator.trim());
  if (srcMatch) return srcMatch[1];
  const genericMatch = /Exchange\w*\s*\((?:id\s*=\s*)?(\d+)\b/i.exec(operator);
  return genericMatch ? genericMatch[1] : null;
}

export function endpointKey(id: number | null | undefined): string {
  return id == null ? "shared" : String(id);
}

export function endpointLabel(key: string): string {
  return key === "shared" ? "Shared" : `W${key}`;
}

function compareEndpointKey(a: string, b: string): number {
  if (a === b) return 0;
  if (a === "shared") return 1;
  if (b === "shared") return -1;
  const na = Number(a);
  const nb = Number(b);
  if (Number.isFinite(na) && Number.isFinite(nb)) return na - nb;
  return a.localeCompare(b);
}

function compareExchangeId(a: string, b: string): number {
  const na = Number(a);
  const nb = Number(b);
  if (Number.isFinite(na) && Number.isFinite(nb)) return na - nb;
  return a.localeCompare(b);
}

export function countersWireBytes(c: Record<string, number> | undefined): number {
  if (!c) return 0;
  const sent = (c.sent_wire_bytes ?? 0) + (c.object_put_bytes ?? 0);
  if (sent > 0) return sent;
  const recv = (c.received_wire_bytes ?? 0) + (c.object_get_bytes ?? 0);
  if (recv > 0) return recv;
  if ((c.sent_bytes ?? 0) > 0) return c.sent_bytes;
  if ((c.received_bytes ?? 0) > 0) return c.received_bytes;
  if ((c.encoded_bytes ?? 0) > 0) return c.encoded_bytes;
  return c.raw_bytes ?? 0;
}

export function countersRawBytes(c: Record<string, number> | undefined): number {
  if (!c) return 0;
  if ((c.raw_bytes ?? 0) > 0) return c.raw_bytes;
  if ((c.encoded_bytes ?? 0) > 0) return c.encoded_bytes;
  if ((c.sent_bytes ?? 0) > 0) return c.sent_bytes;
  return c.received_bytes ?? 0;
}

export function countersTimeMs(c: Record<string, number> | undefined): number {
  if (!c) return 0;
  let ns = 0;
  for (const key of TIME_NS_KEYS) {
    ns += c[key] ?? 0;
  }
  return ns / 1e6;
}

export function countersFrames(c: Record<string, number> | undefined): number {
  if (!c) return 0;
  return c.sent_frames ?? c.received_frames ?? c.encoded_frames ?? 0;
}

export function countersSpillBytes(c: Record<string, number> | undefined): number {
  if (!c) return 0;
  return (c.inbox_spill_bytes ?? 0) + (c.retained_spill_bytes ?? 0);
}

export function edgeMetricValue(c: Record<string, number> | undefined, metric: ShuffleHeatMetric): number {
  if (metric === "wire_bytes") return countersWireBytes(c);
  if (metric === "raw_bytes") return countersRawBytes(c);
  return countersTimeMs(c);
}

function mergeCounters(dst: Record<string, number>, src: Record<string, number>) {
  for (const [k, v] of Object.entries(src)) {
    dst[k] = (dst[k] ?? 0) + v;
  }
}

function buildStageSkews(stages: TaskStage[] | undefined): StageSkewSummary[] {
  if (!stages?.length) return [];
  const out: StageSkewSummary[] = [];
  for (const st of stages) {
    const b = st.buckets;
    if (!b) continue;
    const maxB = b.bytes?.max ?? 0;
    const topBuckets: StageBucketHotspot[] = (b.largest_by_bytes ?? []).map(([bucket, rows, bytes]) => ({
      bucket,
      rows,
      bytes,
      intensity: maxB > 0 ? Math.min(1, bytes / maxB) : 0,
    }));
    out.push({
      stage: st.stage,
      byteMaxMean: b.byte_max_mean,
      rowMaxMean: b.row_max_mean,
      maxBucketBytes: maxB,
      p50BucketBytes: b.bytes?.p50 ?? null,
      p90BucketBytes: b.bytes?.p90 ?? null,
      bucketCount: b.bytes?.n ?? topBuckets.length,
      topBuckets,
    });
  }
  out.sort((a, b) => compareExchangeId(a.stage, b.stage));
  return out;
}

export function summarizeShuffle(shuffle: ShuffleProfileDto | null | undefined): ShuffleSummary | null {
  if (!shuffle) return null;
  const edges = shuffle.edges ?? [];
  const stageSkews = buildStageSkews(shuffle.stages);
  if (edges.length === 0 && stageSkews.length === 0 && !shuffle.omitted_edge_count) {
    return null;
  }

  const byExchange = new Map<string, ExchangeSummary>();
  let visibleWireBytes = 0;
  let visibleRawBytes = 0;
  let visibleTimeMs = 0;

  for (const e of edges) {
    const wire = countersWireBytes(e.counters);
    const raw = countersRawBytes(e.counters);
    const ms = countersTimeMs(e.counters);
    const frames = countersFrames(e.counters);
    const spill = countersSpillBytes(e.counters);
    visibleWireBytes += wire;
    visibleRawBytes += raw;
    visibleTimeMs += ms;

    const prev = byExchange.get(e.exchange);
    if (prev) {
      prev.edgeCount += 1;
      prev.wireBytes += wire;
      prev.rawBytes += raw;
      prev.timeMs += ms;
      prev.frames += frames;
      prev.spillBytes += spill;
    } else {
      byExchange.set(e.exchange, {
        exchange: e.exchange,
        edgeCount: 1,
        wireBytes: wire,
        rawBytes: raw,
        timeMs: ms,
        frames,
        spillBytes: spill,
      });
    }
  }

  const omittedWireBytes = countersWireBytes(shuffle.omitted_counters);
  const omittedRawBytes = countersRawBytes(shuffle.omitted_counters);
  const omittedTimeMs = countersTimeMs(shuffle.omitted_counters);
  const totalWireBytes = visibleWireBytes + omittedWireBytes;
  const totalRawBytes = visibleRawBytes + omittedRawBytes;
  const totalTimeMs = visibleTimeMs + omittedTimeMs;

  const compressionRatio =
    totalWireBytes > 0 && totalRawBytes > 0 ? totalRawBytes / totalWireBytes : null;

  const exchanges = [...byExchange.keys()].sort(compareExchangeId);
  let peakSkew: number | null = null;
  for (const s of stageSkews) {
    if (s.byteMaxMean != null && (peakSkew == null || s.byteMaxMean > peakSkew)) {
      peakSkew = s.byteMaxMean;
    }
  }

  return {
    totalWireBytes,
    totalRawBytes,
    totalTimeMs,
    compressionRatio,
    visibleWireBytes,
    visibleRawBytes,
    visibleTimeMs,
    omittedWireBytes,
    omittedRawBytes,
    omittedTimeMs,
    omittedEdgeCount: shuffle.omitted_edge_count ?? 0,
    omittedEstimated: Boolean(shuffle.omitted_edge_count_estimated),
    exchanges,
    byExchange,
    stageSkews,
    peakSkew,
  };
}

export function buildShuffleMatrix(
  shuffle: ShuffleProfileDto,
  metric: ShuffleHeatMetric,
  exchangeFilter: string = "all",
): ShuffleMatrixModel {
  const edges: ShuffleEdge[] = (shuffle.edges ?? []).filter(
    (e) => exchangeFilter === "all" || e.exchange === exchangeFilter,
  );
  const senderSet = new Set<string>();
  const receiverSet = new Set<string>();
  const cells = new Map<string, ShuffleMatrixCell>();
  const rowTotals = new Map<string, number>();
  const colTotals = new Map<string, number>();

  for (const e of edges) {
    const sk = endpointKey(e.sender);
    const rk = endpointKey(e.receiver);
    senderSet.add(sk);
    receiverSet.add(rk);
    const key = `${sk}->${rk}`;
    const wire = countersWireBytes(e.counters);
    const raw = countersRawBytes(e.counters);
    const ms = countersTimeMs(e.counters);
    const frames = countersFrames(e.counters);
    const spill = countersSpillBytes(e.counters);
    const val = edgeMetricValue(e.counters, metric);

    const prev = cells.get(key);
    if (prev) {
      prev.value += val;
      prev.wireBytes += wire;
      prev.rawBytes += raw;
      prev.timeMs += ms;
      prev.frames += frames;
      prev.spillBytes += spill;
      prev.edgeCount += 1;
      mergeCounters(prev.counters, e.counters);
    } else {
      const counters: Record<string, number> = {};
      mergeCounters(counters, e.counters);
      cells.set(key, {
        senderKey: sk,
        receiverKey: rk,
        value: val,
        intensity: 0,
        wireBytes: wire,
        rawBytes: raw,
        timeMs: ms,
        frames,
        spillBytes: spill,
        edgeCount: 1,
        counters,
      });
    }
    rowTotals.set(sk, (rowTotals.get(sk) ?? 0) + val);
    colTotals.set(rk, (colTotals.get(rk) ?? 0) + val);
  }

  let maxCell = 0;
  let totalVisible = 0;
  for (const cell of cells.values()) {
    if (cell.value > maxCell) maxCell = cell.value;
    totalVisible += cell.value;
  }
  if (maxCell > 0) {
    for (const cell of cells.values()) {
      cell.intensity = Math.min(1, Math.max(0, cell.value / maxCell));
    }
  }

  const senders = [...senderSet].sort(compareEndpointKey);
  const receivers = [...receiverSet].sort(compareEndpointKey);
  const omittedValue =
    exchangeFilter === "all" ? edgeMetricValue(shuffle.omitted_counters, metric) : 0;

  return {
    metric,
    exchangeFilter,
    senders,
    receivers,
    cells,
    rowTotals,
    colTotals,
    maxCell,
    totalVisible,
    omittedValue,
    omittedEdgeCount: exchangeFilter === "all" ? (shuffle.omitted_edge_count ?? 0) : 0,
  };
}

/**
 * Palette-safe heat cell styling (readable in paper, slate, and dark modes).
 */
export function heatCellBg(intensity: number): string {
  if (!Number.isFinite(intensity) || intensity <= 0) return "transparent";
  const clamped = Math.min(1, Math.max(0, intensity));
  if (clamped < 0.35) {
    const a = 0.08 + (clamped / 0.35) * 0.16;
    return `rgba(217, 119, 6, ${a.toFixed(3)})`;
  }
  if (clamped < 0.72) {
    const a = 0.24 + ((clamped - 0.35) / 0.37) * 0.24;
    return `rgba(234, 88, 12, ${a.toFixed(3)})`;
  }
  const a = 0.44 + ((clamped - 0.72) / 0.28) * 0.32;
  return `rgba(220, 38, 38, ${a.toFixed(3)})`;
}

export function heatStrokeColor(intensity: number): string {
  if (!Number.isFinite(intensity) || intensity <= 0.05) return "var(--border-soft)";
  if (intensity >= 0.7) return "#dc2626";
  if (intensity >= 0.35) return "#ea580c";
  return "#d97706";
}
