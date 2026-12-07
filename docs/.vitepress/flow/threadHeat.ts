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

import type { ParsedFlowTrace } from './parser.ts'

export type HeatColorMode = 'light' | 'dark'

/** CPU busy threshold for counting a thread as active (matches pacing.ts stall detector). */
export const THREAD_ACTIVE_CPU_THRESHOLD = 0.25

/** CPU busy threshold for attributing a thread's work to its reported operator. */
const OP_THREAD_CPU_THRESHOLD = 0.15

const GAP_MULTIPLIER = 1.5

export interface ThreadRowMeta {
  /** Unique row key (`threadId` on single-worker traces, `${worker}:${threadId}` on multi-worker). */
  key: string
  /** Raw thread ID from trace telemetry (e.g. `main`, `goose-worker-7`). */
  id: string
  /** Worker that owns this thread (e.g. `w0`). */
  worker: string
  /** Concise left-rail label (e.g. `main`, `w0`..`w15`). */
  shortLabel: string
  /** True for coordinator/main thread rows, separated visually from the worker pool. */
  isMain: boolean
}

export interface ThreadHeatMatrix {
  rows: ThreadRowMeta[]
  /** Number of leading coordinator/main rows (typically 1). */
  mainRowCount: number
  /** Number of non-main worker pool threads (falls back to rowCount if no main row exists). */
  workerThreadCount: number
  timestamps: number[]
  minT: number
  maxT: number
  durationMs: number
  sampleMs: number
  rowCount: number
  colCount: number
  /** Row-major flat arrays (`idx = rowIdx * colCount + colIdx`) for fast canvas painting & lookup. */
  cpuBusy: Float32Array
  present: Uint8Array
  ops: Array<string | null>
  /** Normalized [0, 1] horizontal intervals per column aligned linearly to [minT, maxT]. */
  colStartFrac: Float32Array
  colEndFrac: Float32Array
  /** Gap-free segment IDs per column so temporal smoothing never bleeds across sample gaps. */
  segmentIds: Int32Array
}

export interface ThreadActivitySummary {
  activeThreads: number
  totalThreads: number
  activeMainThreads: number
  activeWorkerThreads: number
  isSingleThreadStall: boolean
  colIndex: number
}

export interface OperatorThreadHeat {
  op: string
  /** Active thread share in [0, 1] (`busySum / totalThreads`; sum across all ops <= 1). */
  share: number
  /** Perceptual visual intensity in [0, 1] for card background tinting. */
  visualHeat: number
  /** Active thread count attributed to this operator (rounded integer when smoothed). */
  threadCount: number
  /** Fractional busy-weighted thread equivalent on this operator. */
  busyThreads: number
  /** True when this operator is the sole hot operator during a single-thread stall. */
  isSingleThreadHot: boolean
}

export interface OperatorCardHeatColors {
  fill: string
  stroke: string
  badgeFill: string
  badgeStroke: string
  badgeText: string
}

export interface HeatStripRowGeometry {
  mainRowH: number
  workerRowH: number
  mainGapH: number
  totalHeight: number
  separatorY: number | null
  rowTops: number[]
  rowHeights: number[]
}

export interface ThreadHeatHit {
  rowIdx: number
  colIdx: number
  row: ThreadRowMeta
  tMs: number
  cpuBusy: number
  op: string | null
  present: boolean
}

interface ParsedThreadKey {
  isMain: boolean
  prefix: string
  num: number | null
  raw: string
}

function parseThreadSortKey(id: string): ParsedThreadKey {
  const lower = id.toLowerCase()
  if (lower === 'main') {
    return { isMain: true, prefix: '', num: -1, raw: id }
  }
  const trailingNum = id.match(/^(.*?)(\d+)$/)
  if (trailingNum) {
    return {
      isMain: false,
      prefix: trailingNum[1].toLowerCase(),
      num: Number.parseInt(trailingNum[2], 10),
      raw: id,
    }
  }
  return { isMain: false, prefix: lower, num: null, raw: id }
}

/**
 * Deterministic thread ordering:
 * - `main` always first.
 * - Indexed worker threads (`goose-worker-0`, `goose-worker-1`, ..., `goose-worker-15`)
 *   sorted by prefix then numeric index (never lexicographic `0, 1, 10, 11...`).
 * - Any remaining threads sorted naturally by name.
 */
export function compareThreadIds(a: string, b: string): number {
  if (a === b) return 0
  const ka = parseThreadSortKey(a)
  const kb = parseThreadSortKey(b)
  if (ka.isMain !== kb.isMain) return ka.isMain ? -1 : 1
  if (ka.prefix !== kb.prefix) {
    return ka.prefix < kb.prefix ? -1 : 1
  }
  if (ka.num !== null && kb.num !== null && ka.num !== kb.num) {
    return ka.num - kb.num
  }
  if (ka.num !== null && kb.num === null) return -1
  if (ka.num === null && kb.num !== null) return 1
  return ka.raw < kb.raw ? -1 : ka.raw > kb.raw ? 1 : 0
}

export function sortThreadIds(ids: Iterable<string>): string[] {
  return Array.from(new Set(ids)).sort(compareThreadIds)
}

/**
 * Formats a concise, readable left-rail label for a thread ID while keeping full IDs
 * available for tooltips.
 */
export function formatThreadShortLabel(threadId: string, workerPrefix?: string): string {
  let short = threadId
  if (threadId.toLowerCase() === 'main') {
    short = 'main'
  } else {
    const gooseMatch = threadId.match(/^goose-worker-(\d+)$/i)
    if (gooseMatch) {
      short = `w${gooseMatch[1]}`
    } else {
      const workerMatch = threadId.match(/^worker[-_]?(\d+)$/i)
      if (workerMatch) {
        short = `w${workerMatch[1]}`
      } else if (threadId.length > 8) {
        short = `${threadId.slice(0, 7)}…`
      }
    }
  }
  if (workerPrefix) {
    return `${workerPrefix}:${short === 'main' ? 'm' : short}`
  }
  return short
}

/**
 * Builds a compact, row-major thread × time heat matrix from a parsed flow trace.
 * Returns `null` cleanly whenever the trace contains no per-thread telemetry (`threads[]`).
 */
export function buildThreadHeatMatrix(trace: ParsedFlowTrace): ThreadHeatMatrix | null {
  const colCount = trace.frames.length
  if (colCount === 0) return null

  const workersWithThreads: string[] = []
  const perWorkerIds = new Map<string, Set<string>>()

  for (const w of trace.header.workers) {
    const ids = new Set<string>()
    const series = trace.workerSeries[w] ?? []
    for (const pt of series) {
      if (!pt.threads || pt.threads.length === 0) continue
      for (const th of pt.threads) {
        ids.add(th.id)
      }
    }
    if (ids.size > 0) {
      workersWithThreads.push(w)
      perWorkerIds.set(w, ids)
    }
  }

  if (workersWithThreads.length === 0) return null

  const multiWorker = workersWithThreads.length > 1
  const rows: ThreadRowMeta[] = []
  for (const w of workersWithThreads) {
    const sortedIds = sortThreadIds(perWorkerIds.get(w) ?? [])
    for (const id of sortedIds) {
      const key = multiWorker ? `${w}:${id}` : id
      rows.push({
        key,
        id,
        worker: w,
        shortLabel: formatThreadShortLabel(id, multiWorker ? w : undefined),
        isMain: id.toLowerCase() === 'main',
      })
    }
  }

  // On multi-worker traces, keep main rows grouped at top only when single-worker;
  // on single-worker traces, `sortThreadIds` already placed `main` strictly first.
  const mainRowCount = !multiWorker ? rows.filter((r) => r.isMain).length : 0
  const nonMainCount = rows.filter((r) => !r.isMain).length
  const workerThreadCount = nonMainCount > 0 ? nonMainCount : rows.length

  const rowCount = rows.length
  const rowIndexByKey = new Map<string, number>()
  for (let r = 0; r < rowCount; r++) {
    rowIndexByKey.set(rows[r].key, r)
  }

  const totalCells = rowCount * colCount
  const cpuBusy = new Float32Array(totalCells)
  const present = new Uint8Array(totalCells)
  const ops: Array<string | null> = new Array(totalCells).fill(null)

  for (let c = 0; c < colCount; c++) {
    const frame = trace.frames[c]
    for (const w of workersWithThreads) {
      const threads = frame.workers[w]?.sample?.threads
      if (!threads) continue
      for (const th of threads) {
        const key = multiWorker ? `${w}:${th.id}` : th.id
        const r = rowIndexByKey.get(key)
        if (r === undefined) continue
        const idx = r * colCount + c
        cpuBusy[idx] = Math.max(0, Math.min(1, th.cpu_busy))
        present[idx] = 1
        ops[idx] = th.op
      }
    }
  }

  const timestamps = trace.timestamps
  const minT = trace.minT
  const maxT = trace.maxT
  const sampleMs = trace.header.sample_ms
  const durationMs = trace.durationMs
  const span = durationMs > 0 ? durationMs : Math.max(1, sampleMs)

  const colStartFrac = new Float32Array(colCount)
  const colEndFrac = new Float32Array(colCount)
  const segmentIds = new Int32Array(colCount)

  let seg = 0
  for (let c = 0; c < colCount; c++) {
    const t = timestamps[c]
    if (c > 0 && t - timestamps[c - 1] > sampleMs * GAP_MULTIPLIER) {
      seg++
    }
    segmentIds[c] = seg

    let startT = minT
    if (c > 0) {
      const dtPrev = t - timestamps[c - 1]
      startT =
        dtPrev > sampleMs * GAP_MULTIPLIER
          ? Math.max(timestamps[c - 1], t - sampleMs * 0.5)
          : (timestamps[c - 1] + t) * 0.5
    }

    let endT = maxT
    if (c < colCount - 1) {
      const dtNext = timestamps[c + 1] - t
      endT =
        dtNext > sampleMs * GAP_MULTIPLIER
          ? Math.min(timestamps[c + 1], t + sampleMs * 0.5)
          : (t + timestamps[c + 1]) * 0.5
    } else if (durationMs <= 0) {
      endT = minT + span
    }

    colStartFrac[c] = Math.max(0, Math.min(1, (startT - minT) / span))
    colEndFrac[c] = Math.max(colStartFrac[c], Math.min(1, (endT - minT) / span))
  }

  return {
    rows,
    mainRowCount,
    workerThreadCount,
    timestamps,
    minT,
    maxT,
    durationMs,
    sampleMs,
    rowCount,
    colCount,
    cpuBusy,
    present,
    ops,
    colStartFrac,
    colEndFrac,
    segmentIds,
  }
}

// ============================================================================
// Sequential Cold -> Hot Perceptual Color Ramp (Light & Dark)
// ============================================================================

interface RgbStop {
  t: number
  r: number
  g: number
  b: number
}

const LIGHT_HEAT_STOPS: RgbStop[] = [
  { t: 0.0, r: 238, g: 242, b: 246 }, // #eef2f6 cool pale slate (idle)
  { t: 0.08, r: 226, g: 234, b: 242 }, // #e2eaf2 cool slate
  { t: 0.24, r: 253, g: 229, b: 162 }, // #fde5a2 warm pale gold
  { t: 0.52, r: 245, g: 166, b: 35 }, // #f5a623 warm amber
  { t: 0.78, r: 234, g: 94, b: 18 }, // #ea5e12 vivid orange
  { t: 1.0, r: 217, g: 38, b: 38 }, // #d92626 hot vermilion
]

const DARK_HEAT_STOPS: RgbStop[] = [
  { t: 0.0, r: 26, g: 33, b: 46 }, // #1a212e deep cool slate (idle)
  { t: 0.08, r: 34, g: 45, b: 62 }, // #222d3e cool slate
  { t: 0.26, r: 108, g: 72, b: 38 }, // #6c4826 warm bronze bridge
  { t: 0.52, r: 218, g: 135, b: 22 }, // #da8716 rich amber
  { t: 0.78, r: 249, g: 115, b: 22 }, // #f97316 vivid orange
  { t: 1.0, r: 244, g: 63, b: 63 }, // #f43f3f hot coral-vermilion
]

export function sampleThreadHeatRgb(
  cpuBusy: number,
  mode: HeatColorMode,
): [number, number, number] {
  const v = Number.isFinite(cpuBusy) ? Math.max(0, Math.min(1, cpuBusy)) : 0
  const stops = mode === 'dark' ? DARK_HEAT_STOPS : LIGHT_HEAT_STOPS
  if (v <= stops[0].t) return [stops[0].r, stops[0].g, stops[0].b]
  const last = stops[stops.length - 1]
  if (v >= last.t) return [last.r, last.g, last.b]

  for (let i = 0; i < stops.length - 1; i++) {
    const a = stops[i]
    const b = stops[i + 1]
    if (v <= b.t) {
      const u = b.t > a.t ? (v - a.t) / (b.t - a.t) : 0
      return [
        Math.round(a.r + (b.r - a.r) * u),
        Math.round(a.g + (b.g - a.g) * u),
        Math.round(a.b + (b.b - a.b) * u),
      ]
    }
  }
  return [last.r, last.g, last.b]
}

export function sampleThreadHeatColor(cpuBusy: number, mode: HeatColorMode): string {
  const [r, g, b] = sampleThreadHeatRgb(cpuBusy, mode)
  return `rgb(${r}, ${g}, ${b})`
}

export function buildHeatLegendGradient(mode: HeatColorMode): string {
  const stops = mode === 'dark' ? DARK_HEAT_STOPS : LIGHT_HEAT_STOPS
  const parts = stops.map((s) => `rgb(${s.r}, ${s.g}, ${s.b}) ${Math.round(s.t * 100)}%`)
  return `linear-gradient(90deg, ${parts.join(', ')})`
}

// ============================================================================
// Cursor Lookup, Active Thread Count & Per-Operator Thread Heat
// ============================================================================

function findNearestCol(timestamps: number[], tMs: number): number {
  const n = timestamps.length
  if (n <= 1) return 0
  if (tMs <= timestamps[0]) return 0
  if (tMs >= timestamps[n - 1]) return n - 1
  let lo = 0
  let hi = n - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (timestamps[mid] < tMs) lo = mid + 1
    else hi = mid
  }
  if (lo > 0) {
    const dPrev = Math.abs(tMs - timestamps[lo - 1])
    const dCur = Math.abs(timestamps[lo] - tMs)
    if (dPrev <= dCur) return lo - 1
  }
  return lo
}

function findBracketingCols(timestamps: number[], tMs: number): { lo: number; hi: number; alpha: number } {
  const n = timestamps.length
  if (n <= 1 || tMs <= timestamps[0]) return { lo: 0, hi: 0, alpha: 0 }
  if (tMs >= timestamps[n - 1]) return { lo: n - 1, hi: n - 1, alpha: 0 }
  let lo = 0
  let hi = n - 1
  while (lo + 1 < hi) {
    const mid = (lo + hi) >> 1
    if (timestamps[mid] <= tMs) lo = mid
    else hi = mid
  }
  const tA = timestamps[lo]
  const tB = timestamps[hi]
  const alpha = tB > tA ? (tMs - tA) / (tB - tA) : 0
  return { lo, hi, alpha }
}

/**
 * Counts active threads (cpu_busy >= 0.25) at `playheadMs` and identifies
 * single-threaded stall frames cleanly.
 */
export function computeThreadActivityAtTime(
  matrix: ThreadHeatMatrix,
  playheadMs: number,
  inGlobalGap = false,
): ThreadActivitySummary {
  const colIndex = findNearestCol(matrix.timestamps, playheadMs)
  if (inGlobalGap || matrix.colCount === 0) {
    return {
      activeThreads: 0,
      totalThreads: matrix.rowCount,
      activeMainThreads: 0,
      activeWorkerThreads: 0,
      isSingleThreadStall: false,
      colIndex,
    }
  }

  let activeMainThreads = 0
  let activeWorkerThreads = 0
  for (let r = 0; r < matrix.rowCount; r++) {
    const idx = r * matrix.colCount + colIndex
    if (!matrix.present[idx]) continue
    if (matrix.cpuBusy[idx] >= THREAD_ACTIVE_CPU_THRESHOLD) {
      if (matrix.rows[r].isMain) activeMainThreads++
      else activeWorkerThreads++
    }
  }

  const activeThreads = activeMainThreads + activeWorkerThreads
  const isSingleThreadStall =
    activeThreads >= 1 &&
    activeThreads <= 1 &&
    activeMainThreads === 1 &&
    activeWorkerThreads === 0 &&
    matrix.workerThreadCount >= 4

  return {
    activeThreads,
    totalThreads: matrix.rowCount,
    activeMainThreads,
    activeWorkerThreads,
    isSingleThreadStall,
    colIndex,
  }
}

interface PerOpFrameStats {
  /** Per-frame busy sum keyed by opId (`Float32Array` of length `colCount`). */
  busySumByOp: Record<string, Float32Array>
  /** Per-frame active thread count keyed by opId (`Float32Array` of length `colCount`). */
  threadCountByOp: Record<string, Float32Array>
  /** Smoothed busy sum keyed by opId (`Float32Array` of length `colCount`). */
  smoothBusyByOp: Record<string, Float32Array>
  /** Smoothed thread count keyed by opId (`Float32Array` of length `colCount`). */
  smoothCountByOp: Record<string, Float32Array>
  /** Per-frame total active thread count (`Uint16Array` of length `colCount`). */
  frameActiveTotal: Uint16Array
}

const opHeatCache = new WeakMap<ThreadHeatMatrix, PerOpFrameStats>()

function getPerOpFrameStats(trace: ParsedFlowTrace, matrix: ThreadHeatMatrix): PerOpFrameStats {
  const existing = opHeatCache.get(matrix)
  if (existing) return existing

  const { rowCount, colCount, cpuBusy, present, ops, timestamps, segmentIds, sampleMs } = matrix
  const opIds = trace.header.plan.map((n) => n.id)
  const busySumByOp: Record<string, Float32Array> = {}
  const threadCountByOp: Record<string, Float32Array> = {}
  const smoothBusyByOp: Record<string, Float32Array> = {}
  const smoothCountByOp: Record<string, Float32Array> = {}

  for (const id of opIds) {
    busySumByOp[id] = new Float32Array(colCount)
    threadCountByOp[id] = new Float32Array(colCount)
    smoothBusyByOp[id] = new Float32Array(colCount)
    smoothCountByOp[id] = new Float32Array(colCount)
  }

  const frameActiveTotal = new Uint16Array(colCount)
  for (let c = 0; c < colCount; c++) {
    let activeCnt = 0
    for (let r = 0; r < rowCount; r++) {
      const idx = r * colCount + c
      if (!present[idx]) continue
      const busy = cpuBusy[idx]
      if (busy >= THREAD_ACTIVE_CPU_THRESHOLD) activeCnt++
      const opId = ops[idx]
      if (opId && busySumByOp[opId]) {
        if (busy >= OP_THREAD_CPU_THRESHOLD) {
          busySumByOp[opId][c] += busy
          threadCountByOp[opId][c] += 1
        }
      }
    }
    frameActiveTotal[c] = activeCnt
  }

  // Short local Gaussian kernel (~36 ms sigma on 20 ms traces) keeps playback heat smooth
  // without smearing across phase transitions or missing-sample gaps.
  const sigmaMs = Math.max(28, Math.min(55, sampleMs * 1.8))
  const maxRadiusMs = sigmaMs * 2.5
  const twoSigmaSq = 2 * sigmaMs * sigmaMs

  for (const id of opIds) {
    const rawBusy = busySumByOp[id]
    const rawCnt = threadCountByOp[id]
    const sBusy = smoothBusyByOp[id]
    const sCnt = smoothCountByOp[id]

    for (let i = 0; i < colCount; i++) {
      const tI = timestamps[i]
      const segI = segmentIds[i]
      let sumW = 0
      let accBusy = 0
      let accCnt = 0

      for (let j = i; j >= 0; j--) {
        if (segmentIds[j] !== segI) break
        const dt = tI - timestamps[j]
        if (dt > maxRadiusMs) break
        const w = Math.exp(-(dt * dt) / twoSigmaSq)
        sumW += w
        accBusy += w * rawBusy[j]
        accCnt += w * rawCnt[j]
      }
      for (let j = i + 1; j < colCount; j++) {
        if (segmentIds[j] !== segI) break
        const dt = timestamps[j] - tI
        if (dt > maxRadiusMs) break
        const w = Math.exp(-(dt * dt) / twoSigmaSq)
        sumW += w
        accBusy += w * rawBusy[j]
        accCnt += w * rawCnt[j]
      }

      sBusy[i] = sumW > 0 ? accBusy / sumW : rawBusy[i]
      sCnt[i] = sumW > 0 ? accCnt / sumW : rawCnt[i]
    }
  }

  const stats: PerOpFrameStats = {
    busySumByOp,
    threadCountByOp,
    smoothBusyByOp,
    smoothCountByOp,
    frameActiveTotal,
  }
  opHeatCache.set(matrix, stats)
  return stats
}

/**
 * Computes per-operator thread share, visual heat intensity, and active thread counts
 * at `playheadMs`.
 *
 * - `smooth: false` snaps crisply to exact nearest-frame thread telemetry (used when
 *   paused, stepped, or scrubbing).
 * - `smooth: true` uses a short local Gaussian window + linear bracket interpolation
 *   so operator card heat glides smoothly at 60fps during playback without 20 ms flicker.
 */
export function computeOperatorThreadHeat(
  trace: ParsedFlowTrace,
  matrix: ThreadHeatMatrix,
  playheadMs: number,
  options?: { smooth?: boolean; inGlobalGap?: boolean },
): Record<string, OperatorThreadHeat> {
  const result: Record<string, OperatorThreadHeat> = {}
  const inGap = options?.inGlobalGap === true
  const smooth = options?.smooth === true
  const denom = Math.max(1, matrix.rowCount)

  if (inGap || matrix.colCount === 0) {
    for (const node of trace.header.plan) {
      result[node.id] = {
        op: node.id,
        share: 0,
        visualHeat: 0,
        threadCount: 0,
        busyThreads: 0,
        isSingleThreadHot: false,
      }
    }
    return result
  }

  const stats = getPerOpFrameStats(trace, matrix)
  const activity = computeThreadActivityAtTime(matrix, playheadMs, false)
  const { lo, hi, alpha } = findBracketingCols(matrix.timestamps, playheadMs)
  const sameSegment = matrix.segmentIds[lo] === matrix.segmentIds[hi]

  for (const node of trace.header.plan) {
    let busyThreads = 0
    let countVal = 0

    if (smooth) {
      const sBusy = stats.smoothBusyByOp[node.id]
      const sCnt = stats.smoothCountByOp[node.id]
      if (sBusy && sCnt) {
        if (sameSegment && hi > lo) {
          busyThreads = sBusy[lo] + (sBusy[hi] - sBusy[lo]) * alpha
          countVal = sCnt[lo] + (sCnt[hi] - sCnt[lo]) * alpha
        } else {
          busyThreads = sBusy[activity.colIndex]
          countVal = sCnt[activity.colIndex]
        }
      }
    } else {
      const rBusy = stats.busySumByOp[node.id]
      const rCnt = stats.threadCountByOp[node.id]
      if (rBusy && rCnt) {
        busyThreads = rBusy[activity.colIndex]
        countVal = rCnt[activity.colIndex]
      }
    }

    const share = Math.max(0, Math.min(1, busyThreads / denom))
    const threadCount = countVal >= 0.45 ? Math.max(1, Math.round(countVal)) : 0
    const isSingleThreadHot =
      activity.isSingleThreadStall && threadCount === 1 && busyThreads >= 0.45

    // Perceptual curve keeps single-thread stalls and mid-share probe operators clearly legible
    // while reserving highest intensity for full-pool parallel saturation.
    let visualHeat = 0
    if (isSingleThreadHot) {
      visualHeat = 0.62
    } else if (share > 0.005 || threadCount > 0) {
      visualHeat = Math.min(1, Math.max(0.16, Math.pow(share, 0.52) * 1.05))
    }

    result[node.id] = {
      op: node.id,
      share,
      visualHeat,
      threadCount,
      busyThreads,
      isSingleThreadHot,
    }
  }

  return result
}

/**
 * Resolves high-contrast background tint and badge colors for a heated DAG operator card
 * in both Light and Dark themes. Returns `null` when the operator is cold/idle.
 */
export function sampleOperatorCardHeatColors(
  heat: OperatorThreadHeat | undefined,
  mode: HeatColorMode,
): OperatorCardHeatColors | null {
  if (!heat || (heat.visualHeat <= 0.02 && heat.threadCount === 0)) {
    return null
  }
  const h = Math.max(0, Math.min(1, heat.visualHeat))

  if (heat.isSingleThreadHot) {
    if (mode === 'dark') {
      return {
        fill: 'rgba(245, 158, 11, 0.22)',
        stroke: '#f59e0b',
        badgeFill: '#451a03',
        badgeStroke: '#f59e0b',
        badgeText: '#fcd34d',
      }
    }
    return {
      fill: 'rgba(245, 158, 11, 0.17)',
      stroke: '#d97706',
      badgeFill: '#fef3c7',
      badgeStroke: '#d97706',
      badgeText: '#92400e',
    }
  }

  if (mode === 'dark') {
    // Interpolate dark card fill subtly from warm amber to glowing orange-coral
    // while keeping white/light label ink high-contrast (>= 7:1).
    const r = Math.round(218 + (249 - 218) * h)
    const g = Math.round(145 + (100 - 145) * h)
    const b = Math.round(30 + (28 - 30) * h)
    const alpha = (0.09 + 0.21 * h).toFixed(3)
    const strokeAlpha = (0.45 + 0.45 * h).toFixed(3)
    return {
      fill: `rgba(${r}, ${g}, ${b}, ${alpha})`,
      stroke: `rgba(${r}, ${g}, ${b}, ${strokeAlpha})`,
      badgeFill: h >= 0.65 ? '#431407' : '#2e1d0d',
      badgeStroke: h >= 0.65 ? '#f97316' : '#d97706',
      badgeText: h >= 0.65 ? '#fdba74' : '#fde68a',
    }
  }

  // Light mode: subtle warm apricot -> amber-orange wash over white card base
  // keeping dark ink text crisp and legible.
  const r = Math.round(245 + (225 - 245) * h)
  const g = Math.round(170 + (78 - 170) * h)
  const b = Math.round(45 + (24 - 45) * h)
  const alpha = (0.07 + 0.17 * h).toFixed(3)
  const strokeAlpha = (0.38 + 0.5 * h).toFixed(3)
  return {
    fill: `rgba(${r}, ${g}, ${b}, ${alpha})`,
    stroke: `rgba(${r}, ${g}, ${b}, ${strokeAlpha})`,
    badgeFill: h >= 0.65 ? '#ffedd5' : '#fef9c3',
    badgeStroke: h >= 0.65 ? '#ea580c' : '#ca8a04',
    badgeText: h >= 0.65 ? '#9a3412' : '#854d0e',
  }
}

// ============================================================================
// Heat Strip Row Geometry & Pointer Hit-Testing
// ============================================================================

export function computeHeatStripRowGeometry(
  rowCount: number,
  mainRowCount: number,
  options?: { mainRowH?: number; workerRowH?: number; mainGapH?: number },
): HeatStripRowGeometry {
  const mainRowH = options?.mainRowH ?? 13
  const workerRowH = options?.workerRowH ?? 10
  const hasSeparator = mainRowCount > 0 && mainRowCount < rowCount
  const mainGapH = hasSeparator ? (options?.mainGapH ?? 7) : 0

  const rowTops: number[] = new Array(rowCount)
  const rowHeights: number[] = new Array(rowCount)
  let y = 0
  let separatorY: number | null = null

  for (let r = 0; r < rowCount; r++) {
    if (hasSeparator && r === mainRowCount) {
      separatorY = y + mainGapH * 0.5
      y += mainGapH
    }
    const h = r < mainRowCount ? mainRowH : workerRowH
    rowTops[r] = y
    rowHeights[r] = h
    y += h
  }

  return {
    mainRowH,
    workerRowH,
    mainGapH,
    totalHeight: y,
    separatorY,
    rowTops,
    rowHeights,
  }
}

/**
 * Pure pointer hit-test over the heat strip canvas plot area.
 * Maps normalized horizontal fraction `normX` in [0, 1] and vertical pixel offset `yPx`
 * into the exact `(rowIdx, colIdx)` thread telemetry cell.
 */
export function hitTestThreadHeatMatrix(
  matrix: ThreadHeatMatrix,
  geom: HeatStripRowGeometry,
  normX: number,
  yPx: number,
): ThreadHeatHit | null {
  if (matrix.rowCount === 0 || matrix.colCount === 0) return null
  if (!Number.isFinite(normX) || !Number.isFinite(yPx)) return null
  if (normX < 0 || normX > 1 || yPx < 0 || yPx >= geom.totalHeight) return null

  let rowIdx = -1
  for (let r = 0; r < matrix.rowCount; r++) {
    const top = geom.rowTops[r]
    const bottom = top + geom.rowHeights[r]
    if (yPx >= top && yPx < bottom) {
      rowIdx = r
      break
    }
  }
  if (rowIdx === -1) return null

  // Binary search column whose interval contains normX, falling back to nearest timestamp.
  const tMsApprox = matrix.minT + normX * Math.max(0, matrix.durationMs)
  let colIdx = findNearestCol(matrix.timestamps, tMsApprox)

  // Refine against exact column intervals [colStartFrac, colEndFrac] if neighboring matches better.
  if (normX < matrix.colStartFrac[colIdx] && colIdx > 0) {
    if (normX <= matrix.colEndFrac[colIdx - 1]) colIdx = colIdx - 1
  } else if (normX > matrix.colEndFrac[colIdx] && colIdx < matrix.colCount - 1) {
    if (normX >= matrix.colStartFrac[colIdx + 1]) colIdx = colIdx + 1
  }

  const idx = rowIdx * matrix.colCount + colIdx
  return {
    rowIdx,
    colIdx,
    row: matrix.rows[rowIdx],
    tMs: matrix.timestamps[colIdx],
    cpuBusy: matrix.cpuBusy[idx],
    op: matrix.ops[idx],
    present: matrix.present[idx] === 1,
  }
}
