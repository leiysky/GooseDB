// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import {
  resolveTimeCursor,
  type FlowFrame,
  type OperatorAggregateAtTime,
  type OperatorSamplePoint,
  type ParsedFlowTrace,
  type SampleGap,
  type WorkerSamplePoint,
  type WorkerSummaryAtTime,
  type WorkerThreadSample,
} from './parser.ts'

export interface InterpolatedOperatorState extends OperatorAggregateAtTime {
  /** Smooth [0, 1] activity factor for fading edge strokes and labels in/out across transitions. */
  activity: number
}

export interface InterpolatedFlowFrame extends Omit<FlowFrame, 'operators'> {
  /** Upper sample index bracket (equals `index` at exact timestamps, boundaries, or gaps). */
  nextIndex: number
  /** Linear interpolation weight in [0, 1] between `frames[index]` and `frames[nextIndex]`. */
  alpha: number
  /** True when `playheadMs` falls strictly inside a global missing-sample gap (> 1.5 * sample_ms). */
  inGlobalGap: boolean
  gap: SampleGap | null
  operators: Record<string, InterpolatedOperatorState>
}

export const FLOW_DASH_PERIOD = 16

/** Gaussian temporal smoothing sigma (FWHM ≈ 294 ms, right in the 280–350 ms window). */
export const SMOOTH_SIGMA_MS = 125

/** Exponential persistence decay tail duration for short bursts (500 ms nominal). */
export const BURST_DECAY_MS = 500
const BURST_DECAY_TAU_MS = 220
const BURST_DECAY_FADE_START_MS = 420
const BURST_DECAY_CUTOFF_MS = 540

export interface SmoothedOperatorVisual {
  bytesOutPerS: number | null
  rowsOutPerS: number | null
  activity: number
  active: boolean
  isDecayTail: boolean
}

interface SmoothedOpPoint {
  bytesOutPerS: number
  rowsOutPerS: number
  activity: number
  rawActive: boolean
  hasGap: boolean
}

interface SmoothedTraceCache {
  segmentIds: number[]
  /** Per-operator Gaussian-smoothed points indexed by frame index. */
  byOp: Record<string, SmoothedOpPoint[]>
}

const smoothedCache = new WeakMap<ParsedFlowTrace, SmoothedTraceCache>()

function tailDecayFactor(dtMs: number): number {
  if (dtMs < 0 || dtMs >= BURST_DECAY_CUTOFF_MS) return 0
  const expDecay = Math.exp(-dtMs / BURST_DECAY_TAU_MS)
  if (dtMs <= BURST_DECAY_FADE_START_MS) return expDecay
  const u = (dtMs - BURST_DECAY_FADE_START_MS) / (BURST_DECAY_CUTOFF_MS - BURST_DECAY_FADE_START_MS)
  const smoothZero = 0.5 * (1 + Math.cos(Math.PI * u))
  return expDecay * smoothZero
}

function getSmoothedCache(trace: ParsedFlowTrace): SmoothedTraceCache {
  const existing = smoothedCache.get(trace)
  if (existing) return existing

  const n = trace.frames.length
  const ts = trace.timestamps
  const segmentIds: number[] = new Array(n).fill(0)
  let seg = 0
  for (let i = 1; i < n; i++) {
    const prevT = ts[i - 1]
    const curT = ts[i]
    const crossesGap = trace.globalGaps.some((g) => g.startMs >= prevT && g.endMs <= curT)
    if (crossesGap) seg++
    segmentIds[i] = seg
  }

  // Scale Gaussian kernel gently with sample cadence so 20 ms traces keep short
  // bursts crisp while 100 ms traces retain the full 125 ms sigma (~294 ms FWHM).
  const sigmaMs = Math.max(55, Math.min(SMOOTH_SIGMA_MS, trace.header.sample_ms * 2.8))
  const maxRadiusMs = sigmaMs * 3
  const twoSigmaSq = 2 * sigmaMs * sigmaMs
  const byOp: Record<string, SmoothedOpPoint[]> = {}

  for (const node of trace.header.plan) {
    const pts: SmoothedOpPoint[] = new Array(n)
    for (let i = 0; i < n; i++) {
      const opI = trace.frames[i].operators[node.id]
      if (!opI || opI.has_gap) {
        pts[i] = {
          bytesOutPerS: 0,
          rowsOutPerS: 0,
          activity: 0,
          rawActive: false,
          hasGap: Boolean(opI?.has_gap),
        }
        continue
      }
      // Keep an idle initial frame cleanly at rest at t = minT so playback
      // ramps smoothly from 0 instead of pre-glowing at t=0.
      if (i === 0 && !opI.active) {
        pts[i] = {
          bytesOutPerS: 0,
          rowsOutPerS: 0,
          activity: 0,
          rawActive: false,
          hasGap: false,
        }
        continue
      }

      const tI = ts[i]
      const segI = segmentIds[i]
      let sumW = 0
      let sumBytes = 0
      let sumRows = 0
      let sumAct = 0

      // Expand left within same gap-free segment and kernel radius.
      for (let j = i; j >= 0; j--) {
        if (segmentIds[j] !== segI) break
        const dt = tI - ts[j]
        if (dt > maxRadiusMs) break
        const opJ = trace.frames[j].operators[node.id]
        if (!opJ || opJ.has_gap) break
        const w = Math.exp(-(dt * dt) / twoSigmaSq)
        sumW += w
        sumBytes += w * (opJ.bytes_out_per_s ?? 0)
        sumRows += w * (opJ.rows_out_per_s ?? 0)
        sumAct += w * (opJ.active ? 1 : 0)
      }

      // Expand right within same gap-free segment and kernel radius.
      for (let j = i + 1; j < n; j++) {
        if (segmentIds[j] !== segI) break
        const dt = ts[j] - tI
        if (dt > maxRadiusMs) break
        const opJ = trace.frames[j].operators[node.id]
        if (!opJ || opJ.has_gap) break
        const w = Math.exp(-(dt * dt) / twoSigmaSq)
        sumW += w
        sumBytes += w * (opJ.bytes_out_per_s ?? 0)
        sumRows += w * (opJ.rows_out_per_s ?? 0)
        sumAct += w * (opJ.active ? 1 : 0)
      }

      const gBytes = sumW > 0 ? sumBytes / sumW : 0
      const gRows = sumW > 0 ? sumRows / sumW : 0
      const gAct = sumW > 0 ? sumAct / sumW : 0
      // Preserve strong visual presence on brief 1-frame bursts while keeping Gaussian smoothness.
      const act = opI.active ? Math.max(gAct, 0.88) : gAct

      pts[i] = {
        bytesOutPerS: gBytes,
        rowsOutPerS: gRows,
        activity: Math.min(1, act),
        rawActive: opI.active,
        hasGap: false,
      }
    }
    byOp[node.id] = pts
  }

  const cache: SmoothedTraceCache = { segmentIds, byOp }
  smoothedCache.set(trace, cache)
  return cache
}

/**
 * Pure, deterministic, gap-safe temporal smoothing + 500 ms persistence decay tail
 * for visual edge widths, opacity, and stream velocity.
 *
 * - Smooths noisy 100 ms sample ticks with a ~294 ms FWHM Gaussian kernel.
 * - Retains brief burst edges (e.g. `nation`, `supplier`, `part`) with a smooth
 *   ~500 ms exponential decay tail after their raw rate returns to 0.
 * - Never blurs or decays across global or per-operator missing-sample gaps.
 */
export function computeSmoothedOperatorVisuals(
  trace: ParsedFlowTrace,
  playheadMs: number,
): Record<string, SmoothedOperatorVisual> {
  const result: Record<string, SmoothedOperatorVisual> = {}
  const n = trace.frames.length
  if (n === 0) return result

  const rawT = Number.isFinite(playheadMs) ? playheadMs : trace.minT
  const t = Math.max(trace.minT, Math.min(trace.maxT, rawT))

  const inGlobalGap = trace.globalGaps.some((g) => t > g.startMs && t < g.endMs)
  if (inGlobalGap) {
    for (const node of trace.header.plan) {
      result[node.id] = {
        bytesOutPerS: null,
        rowsOutPerS: null,
        activity: 0,
        active: false,
        isDecayTail: false,
      }
    }
    return result
  }

  const cache = getSmoothedCache(trace)
  const ts = trace.timestamps

  // Locate bracketing indices [lo, hi] for t.
  let lo = 0
  let hi = n - 1
  if (t <= ts[0]) {
    lo = 0
    hi = 0
  } else if (t >= ts[n - 1]) {
    lo = n - 1
    hi = n - 1
  } else {
    while (lo + 1 < hi) {
      const mid = (lo + hi) >> 1
      if (ts[mid] <= t) lo = mid
      else hi = mid
    }
  }

  const tA = ts[lo]
  const tB = ts[hi]
  const alpha = hi > lo && tB > tA ? (t - tA) / (tB - tA) : 0
  const activeSeg = cache.segmentIds[lo]

  for (const node of trace.header.plan) {
    const series = cache.byOp[node.id]
    if (!series) {
      result[node.id] = {
        bytesOutPerS: null,
        rowsOutPerS: null,
        activity: 0,
        active: false,
        isDecayTail: false,
      }
      continue
    }

    const ptA = series[lo]
    const ptB = series[hi]
    if (ptB.hasGap && alpha > 0) {
      result[node.id] = {
        bytesOutPerS: null,
        rowsOutPerS: null,
        activity: 0,
        active: false,
        isDecayTail: false,
      }
      continue
    }

    const interpBytes = lerp(ptA.bytesOutPerS, ptB.bytesOutPerS, alpha)
    const interpRows = lerp(ptA.rowsOutPerS, ptB.rowsOutPerS, alpha)
    const interpAct = lerp(ptA.activity, ptB.activity, alpha)

    // 500 ms exponential persistence decay tail from recent active smoothed frames.
    let tailBytes = 0
    let tailRows = 0
    let tailAct = 0
    for (let j = lo; j >= 0; j--) {
      if (cache.segmentIds[j] !== activeSeg) break
      const dt = t - ts[j]
      if (dt >= BURST_DECAY_CUTOFF_MS) break
      const ptJ = series[j]
      if (ptJ.hasGap) break
      if (!ptJ.rawActive && ptJ.activity <= 0.01) continue
      const decay = tailDecayFactor(dt)
      if (decay <= 0) continue
      const b = ptJ.bytesOutPerS * decay
      const r = ptJ.rowsOutPerS * decay
      const a = ptJ.activity * decay
      if (b > tailBytes) tailBytes = b
      if (r > tailRows) tailRows = r
      if (a > tailAct) tailAct = a
    }

    const bytesOutPerS = Math.max(interpBytes, tailBytes)
    const rowsOutPerS = Math.max(interpRows, tailRows)
    const activity = Math.min(1, Math.max(interpAct, tailAct))
    const active = activity > 0.02 && (bytesOutPerS > 0 || rowsOutPerS > 0)
    const isDecayTail = active && interpAct < 0.15 && tailAct > interpAct

    result[node.id] = {
      bytesOutPerS: active ? bytesOutPerS : 0,
      rowsOutPerS: active ? rowsOutPerS : 0,
      activity: active ? activity : 0,
      active,
      isDecayTail,
    }
  }

  return result
}

function lerp(a: number, b: number, alpha: number): number {
  return a + (b - a) * alpha
}

function lerpRate(
  a: number | null,
  b: number | null,
  alpha: number,
  bAfterGap: boolean,
): number | null {
  if (bAfterGap) return null
  if (a !== null && b !== null) return lerp(a, b, alpha)
  if (a === null && b !== null) return lerp(0, b, alpha)
  if (a !== null && b === null) return lerp(a, 0, alpha)
  return null
}

function wrapExactFrame(
  frame: FlowFrame,
  tMs: number,
  inGlobalGap: boolean,
  gap: SampleGap | null,
): InterpolatedFlowFrame {
  const operators: Record<string, InterpolatedOperatorState> = {}
  for (const [id, op] of Object.entries(frame.operators)) {
    operators[id] = {
      ...op,
      activity: !inGlobalGap && op.active ? 1 : 0,
    }
  }
  return {
    ...frame,
    t_ms: tMs,
    nextIndex: frame.index,
    alpha: 0,
    inGlobalGap,
    gap,
    operators,
  }
}

function interpolateOperatorSample(
  a: OperatorSamplePoint | null,
  b: OperatorSamplePoint | null,
  tMs: number,
  alpha: number,
): OperatorSamplePoint | null {
  if (!a && !b) return null
  if (b && b.after_gap) return null
  if (a && b) {
    return {
      t_ms: tMs,
      worker: a.worker,
      op: a.op,
      kind: a.kind || b.kind,
      rows_in: lerp(a.rows_in, b.rows_in, alpha),
      rows_out: lerp(a.rows_out, b.rows_out, alpha),
      bytes_in: lerp(a.bytes_in, b.bytes_in, alpha),
      bytes_out: lerp(a.bytes_out, b.bytes_out, alpha),
      rows_in_per_s: lerpRate(a.rows_in_per_s, b.rows_in_per_s, alpha, b.after_gap),
      rows_out_per_s: lerpRate(a.rows_out_per_s, b.rows_out_per_s, alpha, b.after_gap),
      bytes_in_per_s: lerpRate(a.bytes_in_per_s, b.bytes_in_per_s, alpha, b.after_gap),
      bytes_out_per_s: lerpRate(a.bytes_out_per_s, b.bytes_out_per_s, alpha, b.after_gap),
      dt_ms: b.dt_ms ?? a.dt_ms,
      after_gap: false,
    }
  }
  return a ?? b
}

function interpolateWorkerThreads(
  a: WorkerThreadSample[] | undefined,
  b: WorkerThreadSample[] | undefined,
  alpha: number,
): WorkerThreadSample[] | undefined {
  if (!a && !b) return undefined
  if (!a) return b
  if (!b) return a
  const mapB = new Map<string, WorkerThreadSample>()
  for (const th of b) mapB.set(th.id, th)
  const seen = new Set<string>()
  const merged: WorkerThreadSample[] = []
  for (const thA of a) {
    seen.add(thA.id)
    const thB = mapB.get(thA.id)
    if (thB) {
      merged.push({
        id: thA.id,
        cpu_busy: Math.max(0, Math.min(1, lerp(thA.cpu_busy, thB.cpu_busy, alpha))),
        op: alpha < 0.5 ? thA.op : thB.op,
      })
    } else {
      merged.push({
        id: thA.id,
        cpu_busy: Math.max(0, Math.min(1, lerp(thA.cpu_busy, 0, alpha))),
        op: alpha < 0.5 ? thA.op : null,
      })
    }
  }
  for (const thB of b) {
    if (seen.has(thB.id)) continue
    merged.push({
      id: thB.id,
      cpu_busy: Math.max(0, Math.min(1, lerp(0, thB.cpu_busy, alpha))),
      op: alpha < 0.5 ? null : thB.op,
    })
  }
  return merged
}

function interpolateWorkerSample(
  a: WorkerSamplePoint,
  b: WorkerSamplePoint,
  tMs: number,
  alpha: number,
): WorkerSamplePoint {
  const sample: WorkerSamplePoint = {
    t_ms: tMs,
    worker: a.worker,
    mem_bytes: lerp(a.mem_bytes, b.mem_bytes, alpha),
    disk_bytes: lerp(a.disk_bytes, b.disk_bytes, alpha),
    s3_bytes_read: lerp(a.s3_bytes_read, b.s3_bytes_read, alpha),
    cpu_busy: Math.max(0, Math.min(1, lerp(a.cpu_busy, b.cpu_busy, alpha))),
    s3_interval_bytes: lerp(a.s3_interval_bytes, b.s3_interval_bytes, alpha),
    s3_bytes_per_s: lerpRate(a.s3_bytes_per_s, b.s3_bytes_per_s, alpha, b.after_gap),
    dt_ms: b.dt_ms ?? a.dt_ms,
    after_gap: false,
  }
  if (a.prefetch_bytes !== undefined || b.prefetch_bytes !== undefined) {
    sample.prefetch_bytes = lerp(a.prefetch_bytes ?? 0, b.prefetch_bytes ?? 0, alpha)
  }
  const threads = interpolateWorkerThreads(a.threads, b.threads, alpha)
  if (threads !== undefined) {
    sample.threads = threads
  }
  return sample
}

/**
 * Pure 60fps continuous frame interpolator.
 *
 * Given a parsed trace and a continuous floating-point `playheadMs`, linearly
 * interpolates operator counters, instantaneous rates, progress, activity fade,
 * peak edge KPI, and per-worker memory/disk/S3/CPU between neighboring sample
 * frames `(frameA, frameB, alpha)`.
 *
 * Missing-sample gaps (> 1.5 * sample_ms) are never interpolated across.
 */
export function interpolateFrame(
  trace: ParsedFlowTrace,
  playheadMs: number,
): InterpolatedFlowFrame | null {
  const n = trace.frames.length
  if (n === 0) return null

  const rawT = Number.isFinite(playheadMs) ? playheadMs : trace.minT
  const t = Math.max(trace.minT, Math.min(trace.maxT, rawT))

  if (n === 1) {
    return wrapExactFrame(trace.frames[0], trace.frames[0].t_ms, false, null)
  }

  // Never interpolate across a global missing-sample gap.
  const globalGap = trace.globalGaps.find((g) => t > g.startMs && t < g.endMs) ?? null
  if (globalGap !== null) {
    const cursor = resolveTimeCursor(trace, t)
    const boundary = trace.frames[cursor.frameIndex] ?? trace.frames[0]
    return wrapExactFrame(boundary, t, true, globalGap)
  }

  if (t <= trace.timestamps[0]) {
    return wrapExactFrame(trace.frames[0], trace.timestamps[0], false, null)
  }
  if (t >= trace.timestamps[n - 1]) {
    return wrapExactFrame(trace.frames[n - 1], trace.timestamps[n - 1], false, null)
  }

  // Binary search for the largest index lo such that timestamps[lo] <= t.
  let lo = 0
  let hi = n - 1
  while (lo + 1 < hi) {
    const mid = (lo + hi) >> 1
    if (trace.timestamps[mid] <= t) lo = mid
    else hi = mid
  }

  const tA = trace.timestamps[lo]
  const tB = trace.timestamps[hi]
  if (t === tA || tB <= tA) {
    return wrapExactFrame(trace.frames[lo], tA, false, null)
  }
  if (t === tB) {
    return wrapExactFrame(trace.frames[hi], tB, false, null)
  }

  const frameA = trace.frames[lo]
  const frameB = trace.frames[hi]
  const alpha = (t - tA) / (tB - tA)

  const operators: Record<string, InterpolatedOperatorState> = {}
  let totalScanBytesPerS = 0

  for (const node of trace.header.plan) {
    const opA = frameA.operators[node.id]
    const opB = frameB.operators[node.id]
    if (!opA && !opB) continue
    if (!opA || !opB) {
      const single = (opA ?? opB)!
      operators[node.id] = {
        ...single,
        activity: single.active ? (opA ? 1 - alpha : alpha) : 0,
      }
      continue
    }

    const hasGap = opB.has_gap
    const rowsIn = lerp(opA.rows_in, opB.rows_in, alpha)
    const rowsOut = lerp(opA.rows_out, opB.rows_out, alpha)
    const bytesIn = lerp(opA.bytes_in, opB.bytes_in, alpha)
    const bytesOut = lerp(opA.bytes_out, opB.bytes_out, alpha)
    const progress = Math.min(1, Math.max(0, lerp(opA.progress, opB.progress, alpha)))

    const rowsInPerS = lerpRate(opA.rows_in_per_s, opB.rows_in_per_s, alpha, hasGap)
    const rowsOutPerS = lerpRate(opA.rows_out_per_s, opB.rows_out_per_s, alpha, hasGap)
    const bytesInPerS = lerpRate(opA.bytes_in_per_s, opB.bytes_in_per_s, alpha, hasGap)
    const bytesOutPerS = lerpRate(opA.bytes_out_per_s, opB.bytes_out_per_s, alpha, hasGap)

    const activity = hasGap ? 0 : lerp(opA.active ? 1 : 0, opB.active ? 1 : 0, alpha)
    const active =
      !hasGap &&
      activity > 0 &&
      ((bytesOutPerS !== null && bytesOutPerS > 0) ||
        (bytesInPerS !== null && bytesInPerS > 0) ||
        (rowsOutPerS !== null && rowsOutPerS > 0) ||
        (rowsInPerS !== null && rowsInPerS > 0))

    if (node.children.length === 0 && bytesOutPerS !== null) {
      totalScanBytesPerS += bytesOutPerS
    }

    const byWorker: Record<string, OperatorSamplePoint | null> = {}
    for (const w of trace.header.workers) {
      byWorker[w] = interpolateOperatorSample(
        opA.by_worker[w] ?? null,
        opB.by_worker[w] ?? null,
        t,
        alpha,
      )
    }

    operators[node.id] = {
      op: opA.op,
      kind: opA.kind,
      table: opA.table,
      pipeline: opA.pipeline,
      rows_in: rowsIn,
      rows_out: rowsOut,
      bytes_in: bytesIn,
      bytes_out: bytesOut,
      final_rows_in: opA.final_rows_in,
      final_rows_out: opA.final_rows_out,
      final_bytes_out: opA.final_bytes_out,
      progress,
      rows_in_per_s: rowsInPerS,
      rows_out_per_s: rowsOutPerS,
      bytes_in_per_s: bytesInPerS,
      bytes_out_per_s: bytesOutPerS,
      active,
      has_gap: hasGap,
      by_worker: byWorker,
      activity,
    }
  }

  // Recompute peak directed edge strictly from interpolated upstream rates.
  let peakEdgeBytesPerS = 0
  let peakEdgeFrom: string | null = null
  let peakEdgeTo: string | null = null
  for (const dstNode of trace.header.plan) {
    for (const srcId of dstNode.children) {
      const srcRate = operators[srcId]?.bytes_out_per_s ?? 0
      if (srcRate > peakEdgeBytesPerS) {
        peakEdgeBytesPerS = srcRate
        peakEdgeFrom = srcId
        peakEdgeTo = dstNode.id
      }
    }
  }

  const workers: Record<string, WorkerSummaryAtTime> = {}
  let totalMem = 0
  let totalDisk = 0
  let totalS3Read = 0
  let totalS3Interval = 0
  let totalPrefetch = 0
  let sumS3Rate = 0
  let validS3Count = 0
  let sumCpu = 0
  let cpuCount = 0

  for (const w of trace.header.workers) {
    const wA = frameA.workers[w]
    const wB = frameB.workers[w]
    const sA = wA?.sample ?? null
    const sB = wB?.sample ?? null
    const workerGaps = trace.workerGaps[w] ?? []
    const insideWorkerGap =
      Boolean(wA?.in_gap) ||
      Boolean(wB?.in_gap) ||
      Boolean(sB?.after_gap) ||
      workerGaps.some((g) => t > g.startMs && t < g.endMs)

    let sample: WorkerSamplePoint | null = null
    if (!insideWorkerGap) {
      if (sA && sB) {
        sample = interpolateWorkerSample(sA, sB, t, alpha)
      } else {
        sample = alpha < 0.5 ? sA : sB
      }
    }

    workers[w] = { worker: w, sample, in_gap: insideWorkerGap }
    if (sample) {
      totalMem += sample.mem_bytes
      totalDisk += sample.disk_bytes
      totalS3Read += sample.s3_bytes_read
      totalS3Interval += sample.s3_interval_bytes
      totalPrefetch += sample.prefetch_bytes ?? 0
      if (sample.s3_bytes_per_s !== null) {
        sumS3Rate += sample.s3_bytes_per_s
        validS3Count++
      }
      sumCpu += sample.cpu_busy
      cpuCount++
    }
  }

  return {
    t_ms: t,
    index: lo,
    nextIndex: hi,
    alpha,
    inGlobalGap: false,
    gap: null,
    operators,
    workers,
    total_mem_bytes: totalMem,
    total_disk_bytes: totalDisk,
    total_s3_bytes_read: totalS3Read,
    total_s3_interval_bytes: totalS3Interval,
    total_s3_bytes_per_s: validS3Count > 0 ? sumS3Rate : null,
    total_prefetch_bytes: totalPrefetch,
    mean_cpu_busy: cpuCount > 0 ? sumCpu / cpuCount : 0,
    cpu_worker_count: cpuCount,
    peak_edge_bytes_per_s: peakEdgeBytesPerS,
    peak_edge_from: peakEdgeFrom,
    peak_edge_to: peakEdgeTo,
    total_scan_bytes_per_s: totalScanBytesPerS,
  }
}

/**
 * Computes directional dash velocity (SVG units per second) for an active edge.
 *
 * - Strictly 0 when rate is null or <= 0 (zero motion on inactive edges).
 * - Strictly monotonically increasing with `bytesPerS` (falling back to
 *   `rowsPerS` when byte throughput is unavailable).
 * - Bounded below half the dash period per 60fps frame to prevent visual aliasing.
 */
export function computeEdgeFlowSpeed(
  bytesPerS: number | null,
  rowsPerS: number | null,
  maxBytesPerS: number,
  maxRowsPerS: number,
): number {
  const MIN_SPEED = 18
  const MAX_SPEED = 138

  let ratio = 0
  if (bytesPerS !== null && bytesPerS > 0) {
    const denom = maxBytesPerS > 0 ? maxBytesPerS : bytesPerS
    ratio = Math.min(1, bytesPerS / denom)
  } else if (rowsPerS !== null && rowsPerS > 0) {
    const denom = maxRowsPerS > 0 ? maxRowsPerS : rowsPerS
    ratio = Math.min(1, rowsPerS / denom)
  } else {
    return 0
  }

  // Power curve (0.45) preserves clear visual separation across 2+ orders of magnitude
  // (e.g., 52.3 MB/s vs 464 MB/s vs 1.11 GB/s vs 5.92 GB/s).
  const norm = Math.pow(ratio, 0.45)
  return MIN_SPEED + norm * (MAX_SPEED - MIN_SPEED)
}
