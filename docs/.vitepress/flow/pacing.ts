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

import type { FlowFrame, FlowPlanNode, ParsedFlowTrace } from './parser.ts'

export type PacingRegime = 'slowmo' | 'normal' | 'cruise' | 'fastfwd'

export interface PacingSegment {
  startMs: number
  endMs: number
  speed: number
  regime: PacingRegime
}

export interface SlowMoBand {
  startMs: number
  endMs: number
  speed: number
}

export interface SmartPacingSchedule {
  segments: PacingSegment[]
  slowMoBands: SlowMoBand[]
  realDurationMs: number
  virtualDurationMs: number
}

export type QueryPhaseKind = 'build' | 'stall' | 'flatline' | 'probe' | 'scan' | 'finish'

export interface QueryPhase {
  id: string
  kind: QueryPhaseKind
  labelEn: string
  labelZh: string
  startMs: number
  endMs: number
  jumpMs: number
}

export const SMART_SLOWMO_SPEED = 0.35
export const SMART_NORMAL_SPEED = 1.0
export const SMART_CRUISE_SPEED = 2.4
export const SMART_FASTFWD_SPEED = 3.8

const BRIEF_BURST_MAX_MS = 700
const SURGE_HOLD_MS = 700
const IDLE_MIN_STRETCH_MS = 350
const STALL_MIN_STRETCH_MS = 400
const STEADY_LONG_TRACE_MS = 4000
const SLOWMO_GAP_MERGE_MS = 150

interface FrameThreadHeat {
  hasThreads: boolean
  totalThreads: number
  hotThreads: number
  coldThreads: number
  dominantHotOp: string | null
}

function analyzeFrameThreadHeat(frame: FlowFrame): FrameThreadHeat {
  let totalThreads = 0
  let hotThreads = 0
  let coldThreads = 0
  const hotOpCounts = new Map<string, number>()

  for (const w of Object.values(frame.workers)) {
    const threads = w.sample?.threads
    if (!threads || threads.length === 0) continue
    totalThreads += threads.length
    for (const th of threads) {
      if (th.cpu_busy >= 0.25) {
        hotThreads++
        if (th.op) {
          hotOpCounts.set(th.op, (hotOpCounts.get(th.op) ?? 0) + 1)
        }
      } else if (th.cpu_busy < 0.05) {
        coldThreads++
      }
    }
  }

  let dominantHotOp: string | null = null
  let dominantCount = 0
  for (const [op, cnt] of hotOpCounts.entries()) {
    if (cnt > dominantCount) {
      dominantCount = cnt
      dominantHotOp = op
    }
  }

  return {
    hasThreads: totalThreads > 0,
    totalThreads,
    hotThreads,
    coldThreads,
    dominantHotOp,
  }
}

/**
 * Returns true when a frame exhibits a single-threaded / low-parallelism stall
 * (near-zero edge flow with 1–2 hot threads + the rest cold, or fallback
 * `0.02 < cpu_busy < 0.15` when per-thread samples are absent).
 */
function isSingleThreadStallCandidate(
  frame: FlowFrame,
  hasEdgeFlow: boolean,
  maxEdgeBytesPerS: number,
  heat: FrameThreadHeat,
): boolean {
  const nearZeroEdge =
    !hasEdgeFlow || frame.peak_edge_bytes_per_s < Math.max(1e6, maxEdgeBytesPerS * 0.002)
  if (!nearZeroEdge) return false

  if (heat.hasThreads && heat.totalThreads >= 4) {
    return (
      heat.hotThreads >= 1 &&
      heat.hotThreads <= 2 &&
      heat.coldThreads >= Math.max(3, heat.totalThreads - 2)
    )
  }
  return frame.mean_cpu_busy > 0.02 && frame.mean_cpu_busy < 0.15
}

/**
 * Returns true when a frame is truly idle (zero edge flow, not a single-thread
 * stall, and near-zero CPU / zero hot threads).
 */
function isTrueIdleCandidate(
  frame: FlowFrame,
  hasEdgeFlow: boolean,
  isStall: boolean,
  heat: FrameThreadHeat,
): boolean {
  if (hasEdgeFlow || isStall) return false
  if (heat.hasThreads && heat.totalThreads >= 4) {
    return heat.hotThreads === 0 && frame.mean_cpu_busy <= 0.02
  }
  return frame.mean_cpu_busy <= 0.02
}

/**
 * Detects contiguous single-threaded stall stretches (`>= STALL_MIN_STRETCH_MS`).
 */
function detectSingleThreadStallFrames(
  trace: ParsedFlowTrace,
  frameHasEdgeFlow: boolean[],
  frameHeat: FrameThreadHeat[],
): boolean[] {
  const n = trace.frames.length
  const ts = trace.timestamps
  const isStall = new Array<boolean>(n).fill(false)
  let runStart = -1

  for (let i = 0; i <= n; i++) {
    const cand =
      i < n &&
      isSingleThreadStallCandidate(
        trace.frames[i],
        frameHasEdgeFlow[i],
        trace.maxEdgeBytesPerS,
        frameHeat[i],
      )
    if (cand && runStart === -1) {
      runStart = i
    } else if (!cand && runStart !== -1) {
      const runEnd = i - 1
      const startIdx = runStart === 0 && runEnd > 0 ? 1 : runStart
      if (ts[runEnd] - ts[startIdx] >= STALL_MIN_STRETCH_MS) {
        for (let k = startIdx; k <= runEnd; k++) isStall[k] = true
      }
      runStart = -1
    }
  }
  return isStall
}

interface DirectedEdgeRef {
  id: string
  from: string
  to: string
}

function collectDirectedEdges(plan: FlowPlanNode[]): DirectedEdgeRef[] {
  const edges: DirectedEdgeRef[] = []
  for (const dst of plan) {
    for (const srcId of dst.children) {
      edges.push({ id: `${srcId}->${dst.id}`, from: srcId, to: dst.id })
    }
  }
  return edges
}

/**
 * Computes a deterministic per-segment smart pacing schedule over the trace's
 * real timeline:
 * - High-activity surges, brief bursts (<= 700 ms), and sharp phase transitions
 *   automatically play at 0.35x slow-motion.
 * - Single-threaded stall / low-parallelism coordinator stretches (>= 400 ms)
 *   play strictly at 1.0x normal speed so viewers feel the real stall duration.
 * - Truly idle flatline stretches (zero edge flow + near-zero CPU) fast-forward
 *   at 3.8x.
 * - Long single-edge steady stretches cruise smoothly at 2.4x on longer traces.
 */
export function computeSmartPacingSchedule(trace: ParsedFlowTrace): SmartPacingSchedule {
  const n = trace.frames.length
  if (n <= 1 || trace.durationMs <= 0) {
    return {
      segments:
        n === 1
          ? [{ startMs: trace.minT, endMs: trace.maxT, speed: SMART_NORMAL_SPEED, regime: 'normal' }]
          : [],
      slowMoBands: [],
      realDurationMs: trace.durationMs,
      virtualDurationMs: trace.durationMs,
    }
  }

  const ts = trace.timestamps
  const edges = collectDirectedEdges(trace.header.plan)
  const intervalCount = n - 1

  // Per-frame edge activity metrics.
  const totalBytesRate = new Array<number>(n).fill(0)
  const totalRowsRate = new Array<number>(n).fill(0)
  const activeEdgeCount = new Array<number>(n).fill(0)
  const activeSignature = new Array<string>(n).fill('')

  let maxTotalBytesRate = 0
  let maxTotalRowsRate = 0

  for (let i = 0; i < n; i++) {
    const f = trace.frames[i]
    let sumB = 0
    let sumR = 0
    let cnt = 0
    const activeIds: string[] = []
    for (const e of edges) {
      const src = f.operators[e.from]
      if (!src || src.has_gap) continue
      const b = src.bytes_out_per_s ?? 0
      const r = src.rows_out_per_s ?? 0
      if (b > 0 || r > 0) {
        sumB += b
        sumR += r
        cnt++
        activeIds.push(e.id)
      }
    }
    totalBytesRate[i] = sumB
    totalRowsRate[i] = sumR
    activeEdgeCount[i] = cnt
    activeSignature[i] = activeIds.join('|')
    if (sumB > maxTotalBytesRate) maxTotalBytesRate = sumB
    if (sumR > maxTotalRowsRate) maxTotalRowsRate = sumR
  }

  // Mark intervals [i, i+1] as slow-mo based on:
  // 1) Brief burst runs of any edge (<= 650 ms contiguous duration)
  // 2) Multi-edge surge onset (e.g. >= 3 edges lighting up after idle/low count)
  // 3) Sharp upward total-rate jumps (>= 25% of trace peak total flow)
  const isSlowMo = new Array<boolean>(intervalCount).fill(false)

  function markTimeWindowSlowMo(startMs: number, endMs: number) {
    for (let i = 0; i < intervalCount; i++) {
      if (ts[i + 1] > startMs && ts[i] < endMs) {
        isSlowMo[i] = true
      }
    }
  }

  // 1) Brief burst detector per directed edge.
  for (const e of edges) {
    let runStartIdx = -1
    let runPeakBytes = 0
    for (let i = 0; i <= n; i++) {
      const op = i < n ? trace.frames[i].operators[e.from] : null
      const bytesRate = op && !op.has_gap ? (op.bytes_out_per_s ?? 0) : 0
      const rowsRate = op && !op.has_gap ? (op.rows_out_per_s ?? 0) : 0
      const active = bytesRate > 0 || rowsRate > 0
      if (active && runStartIdx === -1) {
        runStartIdx = i
        runPeakBytes = bytesRate
      } else if (active) {
        if (bytesRate > runPeakBytes) runPeakBytes = bytesRate
      } else if (!active && runStartIdx !== -1) {
        const runEndIdx = i - 1
        const runStartMs = ts[runStartIdx]
        const runEndMs = ts[runEndIdx]
        const runDurMs = runEndMs - runStartMs
        // Ignore sub-100ms end-of-trace 0-MB/s finalization slivers (e.g. 4-row Sort flush)
        // on long traces so the scrubber doesn't get a 1px sliver at maxT.
        const isTinyTerminalSliver =
          runEndIdx === n - 1 &&
          runStartIdx === n - 1 &&
          trace.durationMs > 2000 &&
          runPeakBytes < Math.max(1e6, trace.maxEdgeBytesPerS * 0.001)
        if (runDurMs <= BRIEF_BURST_MAX_MS && !isTinyTerminalSliver) {
          // Include the lead-in interval right before the burst so the edge ramp-in is seen in slow-mo.
          const padBefore = runStartIdx > 0 ? ts[runStartIdx - 1] : runStartMs
          const padAfter = Math.min(trace.maxT, runEndMs + Math.min(100, trace.header.sample_ms))
          markTimeWindowSlowMo(padBefore, padAfter)
        }
        runStartIdx = -1
        runPeakBytes = 0
      }
    }
  }

  // 2) Multi-edge surge onset & sharp upward throughput jumps.
  const useBytes = maxTotalBytesRate > 0
  const maxTotal = useBytes ? maxTotalBytesRate : Math.max(1, maxTotalRowsRate)

  for (let i = 1; i < n; i++) {
    const prevCnt = activeEdgeCount[i - 1]
    const curCnt = activeEdgeCount[i]
    const prevRate = useBytes ? totalBytesRate[i - 1] : totalRowsRate[i - 1]
    const curRate = useBytes ? totalBytesRate[i] : totalRowsRate[i]
    const deltaFrac = (curRate - prevRate) / maxTotal

    // Multi-edge surge onset (e.g. probe pipeline lighting up 3+ edges from idle/single-edge
    // with rising flow). Hold slow-mo only while multi-edge activity persists (up to SURGE_HOLD_MS).
    if (curCnt >= 3 && prevCnt <= 2 && curCnt - prevCnt >= 2 && curRate > prevRate) {
      const startMs = ts[Math.max(0, i - 1)]
      let holdEndMs = ts[i]
      for (let k = i; k < n && ts[k] - ts[i] <= SURGE_HOLD_MS; k++) {
        if (activeEdgeCount[k] < 3) break
        holdEndMs = ts[k]
      }
      markTimeWindowSlowMo(startMs, Math.max(ts[i] + trace.header.sample_ms, holdEndMs))
    } else if (deltaFrac >= 0.28 && curRate > prevRate) {
      // Sharp upward rate surge (e.g. scan startup or burst ramp).
      const startMs = ts[Math.max(0, i - 1)]
      markTimeWindowSlowMo(startMs, ts[i] + 200)
    }
  }

  // Detect single-threaded stall stretches (>= 400 ms): always play at 1.0x normal speed!
  const frameHasEdgeFlow = activeEdgeCount.map((c) => c > 0)
  const frameHeat = trace.frames.map((f) => analyzeFrameThreadHeat(f))
  const isStallFrame = detectSingleThreadStallFrames(trace, frameHasEdgeFlow, frameHeat)
  const isStallInterval = new Array<boolean>(intervalCount).fill(false)
  for (let i = 0; i < intervalCount; i++) {
    isStallInterval[i] = isStallFrame[i] && isStallFrame[i + 1]
  }

  // Never mark a single-threaded stall interval as slow-mo or fast-forward.
  for (let i = 0; i < intervalCount; i++) {
    if (isStallInterval[i]) isSlowMo[i] = false
  }

  // Merge tiny gaps (<= SLOWMO_GAP_MERGE_MS) between adjacent slow-mo windows for crisp bands,
  // without ever bridging across a single-threaded stall interval.
  for (let i = 0; i < intervalCount; i++) {
    if (isSlowMo[i] || isStallInterval[i]) continue
    let prevSlow = i - 1
    while (prevSlow >= 0 && !isSlowMo[prevSlow]) prevSlow--
    let nextSlow = i + 1
    while (nextSlow < intervalCount && !isSlowMo[nextSlow]) nextSlow++
    if (prevSlow >= 0 && nextSlow < intervalCount) {
      const gapMs = ts[nextSlow] - ts[prevSlow + 1]
      let crossesStall = false
      for (let k = prevSlow + 1; k < nextSlow; k++) {
        if (isStallInterval[k]) {
          crossesStall = true
          break
        }
      }
      if (!crossesStall && gapMs <= SLOWMO_GAP_MERGE_MS) {
        for (let k = prevSlow + 1; k < nextSlow; k++) isSlowMo[k] = true
      }
    }
  }

  // Identify contiguous truly-idle stretches >= IDLE_MIN_STRETCH_MS (never fast-forward
  // single-threaded stalls or high-CPU parallel hash-table build phases!).
  const isIdleInterval = new Array<boolean>(intervalCount).fill(false)
  for (let i = 0; i < intervalCount; i++) {
    if (isStallInterval[i]) continue
    const idleA = isTrueIdleCandidate(trace.frames[i], frameHasEdgeFlow[i], isStallFrame[i], frameHeat[i])
    const idleB = isTrueIdleCandidate(
      trace.frames[i + 1],
      frameHasEdgeFlow[i + 1],
      isStallFrame[i + 1],
      frameHeat[i + 1],
    )
    isIdleInterval[i] = idleA && idleB
  }

  const isLongIdle = new Array<boolean>(intervalCount).fill(false)
  {
    let runStart = -1
    for (let i = 0; i <= intervalCount; i++) {
      const idle = i < intervalCount && isIdleInterval[i] && !isSlowMo[i] && !isStallInterval[i]
      if (idle && runStart === -1) {
        runStart = i
      } else if (!idle && runStart !== -1) {
        const durMs = ts[i] - ts[runStart]
        if (durMs >= IDLE_MIN_STRETCH_MS) {
          for (let k = runStart; k < i; k++) isLongIdle[k] = true
        }
        runStart = -1
      }
    }
  }

  // Identify long monotonous single/dual-edge steady runs on longer traces (> 4.0s).
  const isSteadyCruise = new Array<boolean>(intervalCount).fill(false)
  if (trace.durationMs > STEADY_LONG_TRACE_MS) {
    let runStart = -1
    let runSig = ''
    for (let i = 0; i <= intervalCount; i++) {
      const eligible =
        i < intervalCount &&
        !isSlowMo[i] &&
        !isStallInterval[i] &&
        !isLongIdle[i] &&
        activeEdgeCount[i + 1] > 0 &&
        activeEdgeCount[i + 1] <= 2
      const sig = eligible ? activeSignature[i + 1] : ''
      if (eligible && runStart === -1) {
        runStart = i
        runSig = sig
      } else if ((!eligible || sig !== runSig) && runStart !== -1) {
        const durMs = ts[i] - ts[runStart]
        if (durMs >= 800) {
          for (let k = runStart; k < i; k++) isSteadyCruise[k] = true
        }
        if (eligible) {
          runStart = i
          runSig = sig
        } else {
          runStart = -1
          runSig = ''
        }
      }
    }
  }

  // Assemble merged pacing segments.
  const segments: PacingSegment[] = []
  for (let i = 0; i < intervalCount; i++) {
    const startMs = ts[i]
    const endMs = ts[i + 1]
    if (endMs <= startMs) continue

    let regime: PacingRegime = 'normal'
    let speed = SMART_NORMAL_SPEED
    if (isStallInterval[i]) {
      regime = 'normal'
      speed = SMART_NORMAL_SPEED
    } else if (isSlowMo[i]) {
      regime = 'slowmo'
      speed = SMART_SLOWMO_SPEED
    } else if (isLongIdle[i]) {
      regime = 'fastfwd'
      speed = SMART_FASTFWD_SPEED
    } else if (isSteadyCruise[i]) {
      regime = 'cruise'
      speed = SMART_CRUISE_SPEED
    }

    const prev = segments[segments.length - 1]
    if (prev && prev.regime === regime && prev.speed === speed) {
      prev.endMs = endMs
    } else {
      segments.push({ startMs, endMs, speed, regime })
    }
  }

  const slowMoBands: SlowMoBand[] = segments
    .filter((s) => s.regime === 'slowmo')
    .map((s) => ({ startMs: s.startMs, endMs: s.endMs, speed: s.speed }))

  let virtualDurationMs = 0
  for (const seg of segments) {
    virtualDurationMs += (seg.endMs - seg.startMs) / seg.speed
  }

  return {
    segments,
    slowMoBands,
    realDurationMs: trace.durationMs,
    virtualDurationMs,
  }
}

/**
 * Looks up the smart pacing multiplier and regime at real timestamp `tMs`.
 */
export function getPacingAtTime(
  schedule: SmartPacingSchedule,
  tMs: number,
): { speed: number; regime: PacingRegime } {
  const segs = schedule.segments
  if (segs.length === 0) {
    return { speed: SMART_NORMAL_SPEED, regime: 'normal' }
  }
  if (tMs <= segs[0].startMs) {
    return { speed: segs[0].speed, regime: segs[0].regime }
  }
  for (let i = 0; i < segs.length; i++) {
    const s = segs[i]
    if (tMs < s.endMs || i === segs.length - 1) {
      return { speed: s.speed, regime: s.regime }
    }
  }
  const last = segs[segs.length - 1]
  return { speed: last.speed, regime: last.regime }
}

/**
 * Advances `currentMs` by `dtWallMs` of wall-clock time using piecewise exact
 * integration across smart pacing segment boundaries so fast-forward ticks
 * never overshoot into or past a slow-motion burst window.
 */
export function advanceSmartPlayhead(
  schedule: SmartPacingSchedule,
  currentMs: number,
  dtWallMs: number,
  baseSpeed: number,
  smartEnabled: boolean,
): number {
  const segs = schedule.segments
  if (segs.length === 0 || dtWallMs <= 0 || baseSpeed <= 0) return currentMs
  const maxT = segs[segs.length - 1].endMs
  if (!smartEnabled) {
    return Math.min(maxT, currentMs + dtWallMs * baseSpeed)
  }

  let t = Math.max(segs[0].startMs, Math.min(maxT, currentMs))
  let remWall = dtWallMs

  // Find starting segment index.
  let idx = 0
  while (idx < segs.length - 1 && t >= segs[idx].endMs) {
    idx++
  }

  while (remWall > 1e-6 && idx < segs.length) {
    const seg = segs[idx]
    const effSpeed = seg.speed * baseSpeed
    const availReal = seg.endMs - t
    const neededWall = availReal / effSpeed
    if (remWall < neededWall) {
      t += remWall * effSpeed
      remWall = 0
      break
    }
    t = seg.endMs
    remWall -= neededWall
    idx++
  }

  return Math.min(maxT, t)
}

/**
 * Formats a concise second range with real en-dash, e.g. `0–8.8s` or `11.8–14.6s`.
 */
export function formatPhaseRangeSec(startMs: number, endMs: number): string {
  const s1 = startMs / 1000
  const s2 = endMs / 1000
  const fmt = (s: number) => (s === 0 ? '0' : s < 10 ? s.toFixed(1) : s.toFixed(1))
  const a = fmt(s1)
  const b = fmt(s2)
  if (a === b) return `${a}s`
  return `${a}\u2013${b}s`
}

/**
 * Automatically detects major execution phases (e.g. Build / Flatline / Probe surge
 * for hash-join plans, or Scan & Agg / Finish for scan-aggregate plans) so viewers
 * can jump straight to interesting regions with one click.
 */
export function detectQueryPhases(trace: ParsedFlowTrace): QueryPhase[] {
  const n = trace.frames.length
  if (n < 2 || trace.durationMs <= 0) return []

  const plan = trace.header.plan
  const nodeById = new Map<string, FlowPlanNode>()
  for (const node of plan) nodeById.set(node.id, node)

  // Identify build pipelines & probe pipelines for join queries.
  const buildPipelines = new Set<number>()
  const probePipelines = new Set<number>()
  for (const dst of plan) {
    const dstIsJoin = dst.kind.toLowerCase().includes('join')
    for (const srcId of dst.children) {
      const src = nodeById.get(srcId)
      if (!src) continue
      const isBuildEdge =
        src.pipeline !== dst.pipeline &&
        (src.kind.toLowerCase().includes('build') || dstIsJoin)
      if (isBuildEdge) {
        buildPipelines.add(src.pipeline)
        probePipelines.add(dst.pipeline)
      }
    }
  }
  // Propagate build-pipeline ancestry (e.g. nation -> supplier join -> probe join).
  let changed = true
  while (changed) {
    changed = false
    for (const dst of plan) {
      if (!buildPipelines.has(dst.pipeline)) continue
      for (const srcId of dst.children) {
        const src = nodeById.get(srcId)
        if (src && !buildPipelines.has(src.pipeline)) {
          buildPipelines.add(src.pipeline)
          changed = true
        }
      }
    }
  }
  // Exclude intermediate build pipelines (e.g. supplier x nation join feeding another join's build side)
  // from probePipelines so only true probe spines are classified as probe phases.
  for (const bp of buildPipelines) {
    probePipelines.delete(bp)
  }

  const buildOpIds = plan.filter((p) => buildPipelines.has(p.pipeline)).map((p) => p.id)
  const probeOpIds = plan.filter((p) => probePipelines.has(p.pipeline)).map((p) => p.id)
  const hasJoinPhases = buildOpIds.length > 0 && probeOpIds.length > 0

  const ts = trace.timestamps
  const edges = collectDirectedEdges(plan)

  // Per-frame edge activity, single-threaded stall, and true-idle flatline detection.
  const frameHasEdgeFlow = new Array<boolean>(n).fill(false)
  const frameHeat = new Array<FrameThreadHeat>(n)
  for (let i = 0; i < n; i++) {
    const f = trace.frames[i]
    let anyEdge = false
    for (const e of edges) {
      const op = f.operators[e.from]
      if (op && !op.has_gap && ((op.bytes_out_per_s ?? 0) > 0 || (op.rows_out_per_s ?? 0) > 0)) {
        anyEdge = true
        break
      }
    }
    frameHasEdgeFlow[i] = anyEdge
    frameHeat[i] = analyzeFrameThreadHeat(f)
  }

  const isStallFrame = detectSingleThreadStallFrames(trace, frameHasEdgeFlow, frameHeat)

  const frameFlatlineCandidate = new Array<boolean>(n).fill(false)
  for (let i = 0; i < n; i++) {
    frameFlatlineCandidate[i] = isTrueIdleCandidate(
      trace.frames[i],
      frameHasEdgeFlow[i],
      isStallFrame[i],
      frameHeat[i],
    )
  }

  // Mark long truly-idle flatline stretches (>= 900 ms) so brief pauses don't split phases.
  const isFlatlineFrame = new Array<boolean>(n).fill(false)
  {
    let runStart = -1
    for (let i = 0; i <= n; i++) {
      const cand = i < n && frameFlatlineCandidate[i]
      if (cand && runStart === -1) {
        runStart = i
      } else if (!cand && runStart !== -1) {
        const runEnd = i - 1
        // Do not classify frame 0 alone as flatline if build starts immediately.
        const startIdx = runStart === 0 && runEnd > 0 ? 1 : runStart
        if (ts[runEnd] - ts[startIdx] >= 900) {
          for (let k = startIdx; k <= runEnd; k++) isFlatlineFrame[k] = true
        }
        runStart = -1
      }
    }
  }

  if (hasJoinPhases) {
    const frameKind = new Array<QueryPhaseKind>(n).fill('build')
    let probeStarted = false

    for (let i = 0; i < n; i++) {
      const f = trace.frames[i]
      // Check probe *output* activity (not build-side rows_in arriving at a HashJoin during build!).
      const probeEmitting = probeOpIds.some((id) => {
        const op = f.operators[id]
        if (!op || op.has_gap) return false
        return (op.bytes_out_per_s ?? 0) > 0 || (op.rows_out_per_s ?? 0) > 0
      })
      const probeHasOutput = probeOpIds.some((id) => {
        const op = f.operators[id]
        return Boolean(op && (op.rows_out > 0 || op.bytes_out > 0))
      })
      if (probeEmitting || probeHasOutput) {
        probeStarted = true
      }

      if (isStallFrame[i]) {
        frameKind[i] = 'stall'
      } else if (isFlatlineFrame[i]) {
        frameKind[i] = 'flatline'
      } else if (!probeStarted) {
        frameKind[i] = 'build'
      } else {
        const probeAllDone = probeOpIds.every((id) => (f.operators[id]?.progress ?? 0) >= 0.999)
        frameKind[i] = probeAllDone && !probeEmitting ? 'finish' : 'probe'
      }
    }

    // Group contiguous runs.
    const rawRuns: Array<{ kind: QueryPhaseKind; startIdx: number; endIdx: number }> = []
    for (let i = 0; i < n; i++) {
      const k = frameKind[i]
      const prev = rawRuns[rawRuns.length - 1]
      if (prev && prev.kind === k) {
        prev.endIdx = i
      } else {
        rawRuns.push({ kind: k, startIdx: i, endIdx: i })
      }
    }

    // Absorb tiny <= 200 ms slivers into neighbors.
    const merged: Array<{ kind: QueryPhaseKind; startIdx: number; endIdx: number }> = []
    for (const run of rawRuns) {
      const dur = ts[run.endIdx] - ts[run.startIdx]
      if (merged.length > 0 && dur < 200 && run.kind !== 'probe' && run.kind !== 'stall') {
        merged[merged.length - 1].endIdx = run.endIdx
      } else {
        merged.push({ ...run })
      }
    }

    // Compute clean contiguous phase boundaries [minT, maxT]. Because each probe frame's
    // rate represents the interval (ts[startIdx - 1], ts[startIdx]], anchor a probe
    // phase's start boundary to ts[startIdx - 1] so a preceding build or stall ends
    // cleanly at its last observed tick (e.g. 3.8–5.2s on before251).
    const planHasAgg = plan.some((p) => p.kind.toLowerCase().includes('agg'))
    const boundaries: number[] = merged.map((run, idx) => {
      if (idx === 0) return trace.minT
      if (run.kind === 'probe' && run.startIdx > 0) {
        const prevStartMs = ts[merged[idx - 1].startIdx]
        const candidate = ts[run.startIdx - 1]
        if (candidate > prevStartMs) return candidate
      }
      return ts[run.startIdx]
    })

    const phases: QueryPhase[] = merged.map((run, idx) => {
      const startMs = boundaries[idx]
      const endMs = idx === merged.length - 1 ? trace.maxT : boundaries[idx + 1]
      let jumpMs = startMs
      if (run.kind === 'probe') {
        // Jump straight to the first frame with active probe edges so the user sees live flow.
        for (let i = run.startIdx; i <= run.endIdx; i++) {
          if (frameHasEdgeFlow[i]) {
            jumpMs = ts[i]
            break
          }
        }
      } else if (run.kind === 'stall') {
        // Land cleanly inside the stall at 1.0x normal speed.
        jumpMs = ts[Math.min(run.endIdx, run.startIdx + 1)]
      }

      // Label single-threaded stalls accurately when the active thread runs an aggregate.
      let stallLabel = { en: 'Single-thread stall', zh: '单线程阻塞' }
      if (run.kind === 'stall') {
        const opHits = new Map<string, number>()
        for (let i = run.startIdx; i <= run.endIdx; i++) {
          const dom = frameHeat[i].dominantHotOp
          if (dom) opHits.set(dom, (opHits.get(dom) ?? 0) + 1)
        }
        let topOp: string | null = null
        let topCnt = 0
        for (const [op, cnt] of opHits.entries()) {
          if (cnt > topCnt) {
            topCnt = cnt
            topOp = op
          }
        }
        const topKind = topOp ? (nodeById.get(topOp)?.kind.toLowerCase() ?? '') : ''
        if (topKind.includes('agg') || (!topOp && planHasAgg)) {
          stallLabel = { en: 'Single-thread agg', zh: '单线程聚合' }
        }
      }

      const labels: Record<QueryPhaseKind, { en: string; zh: string }> = {
        build: { en: 'Build', zh: '构建' },
        stall: stallLabel,
        flatline: { en: 'Flatline', zh: '静默期' },
        probe: { en: 'Probe surge', zh: '探测爆发' },
        scan: { en: 'Scan', zh: '扫描' },
        finish: { en: 'Finish', zh: '收尾' },
      }
      return {
        id: `phase-${idx}-${run.kind}`,
        kind: run.kind,
        labelEn: labels[run.kind].en,
        labelZh: labels[run.kind].zh,
        startMs,
        endMs,
        jumpMs,
      }
    })

    return phases
  }

  // Non-join trace (e.g. TPC-H Q1 Scan -> HashAgg -> Project -> Sort):
  // Split by distinct pipelines / peak / finish so viewers still get useful chapter jumps.
  const pipelines = Array.from(new Set(plan.map((p) => p.pipeline))).sort((a, b) => a - b)
  if (pipelines.length >= 2) {
    const finalPipe = pipelines[pipelines.length - 1]
    const finalOps = plan.filter((p) => p.pipeline === finalPipe).map((p) => p.id)
    let finishStartIdx = n - 1
    for (let i = 0; i < n; i++) {
      if (finalOps.some((id) => Boolean(trace.frames[i].operators[id]?.active))) {
        finishStartIdx = i
        break
      }
    }

    // Find peak flow frame during scan/agg phase.
    let peakIdx = 0
    let peakRate = -1
    for (let i = 0; i < finishStartIdx; i++) {
      if (trace.frames[i].peak_edge_bytes_per_s > peakRate) {
        peakRate = trace.frames[i].peak_edge_bytes_per_s
        peakIdx = i
      }
    }

    const phases: QueryPhase[] = []
    const finishStartMs = ts[finishStartIdx]
    const midSplitMs = Math.round((trace.minT + finishStartMs) / 2)

    if (finishStartMs - trace.minT >= 1200 && peakIdx > 1 && peakIdx < finishStartIdx - 1) {
      phases.push({
        id: 'phase-0-scan',
        kind: 'scan',
        labelEn: 'Scan ramp',
        labelZh: '扫描启动',
        startMs: trace.minT,
        endMs: midSplitMs,
        jumpMs: trace.minT,
      })
      phases.push({
        id: 'phase-1-probe',
        kind: 'probe',
        labelEn: 'Peak scan',
        labelZh: '峰值扫描',
        startMs: midSplitMs,
        endMs: finishStartMs,
        jumpMs: ts[peakIdx],
      })
      phases.push({
        id: 'phase-2-finish',
        kind: 'finish',
        labelEn: 'Output',
        labelZh: '输出收尾',
        startMs: finishStartMs,
        endMs: trace.maxT,
        jumpMs: finishStartMs,
      })
    } else {
      phases.push({
        id: 'phase-0-scan',
        kind: 'scan',
        labelEn: 'Scan & Agg',
        labelZh: '扫描归约',
        startMs: trace.minT,
        endMs: finishStartMs,
        jumpMs: trace.minT,
      })
      phases.push({
        id: 'phase-1-finish',
        kind: 'finish',
        labelEn: 'Output',
        labelZh: '输出收尾',
        startMs: finishStartMs,
        endMs: trace.maxT,
        jumpMs: finishStartMs,
      })
    }
    return phases
  }

  return [
    {
      id: 'phase-0-scan',
      kind: 'scan',
      labelEn: 'Execution',
      labelZh: '执行全程',
      startMs: trace.minT,
      endMs: trace.maxT,
      jumpMs: trace.minT,
    },
  ]
}
