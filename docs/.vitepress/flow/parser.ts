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

export interface FlowPlanNode {
  id: string
  kind: string
  table?: string
  pipeline: number
  children: string[]
}

export interface FlowHeader {
  format: string
  synthetic: boolean
  query?: string
  queryHash?: string
  commit?: string
  sample_ms: number
  workers: string[]
  plan: FlowPlanNode[]
}

export interface RawOperatorSample {
  t_ms: number
  worker: string
  op: string
  kind: string
  rows_in: number
  rows_out: number
  bytes_in: number
  bytes_out: number
}

export interface WorkerThreadSample {
  id: string
  cpu_busy: number
  op: string | null
}

export interface RawWorkerSample {
  t_ms: number
  worker: string
  op: null
  mem_bytes: number
  disk_bytes: number
  s3_bytes_read: number
  prefetch_bytes?: number
  cpu_busy: number
  threads?: WorkerThreadSample[]
}

/**
 * Computed operator state for one (worker, op, t_ms).
 * Raw cumulative counters are preserved untouched; instantaneous rates are
 * computed from adjacent samples and set to `null` when no adjacent prior
 * sample exists (first sample or immediately after a missing-sample gap).
 */
export interface OperatorSamplePoint {
  t_ms: number
  worker: string
  op: string
  kind: string
  // Raw cumulative counters (never mutated)
  rows_in: number
  rows_out: number
  bytes_in: number
  bytes_out: number
  // Instantaneous rates computed from adjacent non-gap sample (null if unavailable)
  rows_in_per_s: number | null
  rows_out_per_s: number | null
  bytes_in_per_s: number | null
  bytes_out_per_s: number | null
  dt_ms: number | null
  after_gap: boolean
}

/**
 * Computed worker resource sample for one (worker, t_ms).
 * Raw values are preserved untouched alongside derived S3 interval bytes/rate.
 */
export interface WorkerSamplePoint {
  t_ms: number
  worker: string
  // Raw measurements (never mutated)
  mem_bytes: number
  disk_bytes: number
  s3_bytes_read: number
  prefetch_bytes?: number
  cpu_busy: number
  threads?: WorkerThreadSample[]
  // Derived S3 interval volume & rate (from adjacent non-gap sample)
  s3_interval_bytes: number
  s3_bytes_per_s: number | null
  dt_ms: number | null
  after_gap: boolean
}

export interface SampleGap {
  startMs: number
  endMs: number
  durationMs: number
}

export interface OperatorAggregateAtTime {
  op: string
  kind: string
  table?: string
  pipeline: number
  // Raw cumulative totals summed across workers that have reported up to t_ms
  rows_in: number
  rows_out: number
  bytes_in: number
  bytes_out: number
  // Final totals at end of trace (for progress calculation)
  final_rows_in: number
  final_rows_out: number
  final_bytes_out: number
  progress: number
  // Instantaneous aggregate rates across workers with valid adjacent intervals
  rows_in_per_s: number | null
  rows_out_per_s: number | null
  bytes_in_per_s: number | null
  bytes_out_per_s: number | null
  active: boolean
  has_gap: boolean
  by_worker: Record<string, OperatorSamplePoint | null>
}

export interface WorkerSummaryAtTime {
  worker: string
  sample: WorkerSamplePoint | null
  in_gap: boolean
}

export interface FlowFrame {
  t_ms: number
  index: number
  operators: Record<string, OperatorAggregateAtTime>
  workers: Record<string, WorkerSummaryAtTime>
  total_mem_bytes: number
  total_disk_bytes: number
  total_s3_bytes_read: number
  total_s3_interval_bytes: number
  total_s3_bytes_per_s: number | null
  total_prefetch_bytes: number
  mean_cpu_busy: number
  cpu_worker_count: number
  peak_edge_bytes_per_s: number
  peak_edge_from: string | null
  peak_edge_to: string | null
  total_scan_bytes_per_s: number
}

export interface ParsedFlowTrace {
  header: FlowHeader
  timestamps: number[]
  minT: number
  maxT: number
  durationMs: number
  /** Global timeline gaps where consecutive timestamps exceed 1.5 * sample_ms. */
  globalGaps: SampleGap[]
  /** Per-worker missing-sample gaps where consecutive worker samples exceed 1.5 * sample_ms. */
  workerGaps: Record<string, SampleGap[]>
  /** Ordered worker sample points per worker. */
  workerSeries: Record<string, WorkerSamplePoint[]>
  /** Ordered operator sample points per operator -> worker. */
  operatorSeries: Record<string, Record<string, OperatorSamplePoint[]>>
  /** Pre-indexed frames aligned to `timestamps`. */
  frames: FlowFrame[]
  /** Global maxima for stable cross-frame / cross-worker scaling. */
  maxWorkerTotalBytes: number
  maxMemoryBytes: number
  maxDiskBytes: number
  maxS3Bytes: number
  maxEdgeBytesPerS: number
  maxEdgeRowsPerS: number
  /** Observed worker thread count when per-thread samples are present (0 if absent). */
  workerCoreCount: number
  /** Final cumulative operator totals across all workers. */
  operatorFinals: Record<string, { rows_in: number; rows_out: number; bytes_in: number; bytes_out: number }>
}

const GAP_MULTIPLIER = 1.5
const UNICODE_MINUS = '\u2212'

function asFiniteNumber(value: unknown, fallback = 0): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback
}

function asNonNegative(value: unknown, fallback = 0): number {
  const n = asFiniteNumber(value, fallback)
  return n < 0 ? 0 : n
}

function parseThreadSamples(raw: unknown): WorkerThreadSample[] | undefined {
  if (!Array.isArray(raw)) return undefined
  const out: WorkerThreadSample[] = []
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue
    const obj = item as Record<string, unknown>
    if (typeof obj.id !== 'string' || obj.id.length === 0) continue
    const cpuBusy = Math.max(0, Math.min(1, asFiniteNumber(obj.cpu_busy, 0)))
    const op = typeof obj.op === 'string' && obj.op.length > 0 ? obj.op : null
    out.push({ id: obj.id, cpu_busy: cpuBusy, op })
  }
  return out
}

function parsePlanNode(raw: unknown, idx: number): FlowPlanNode {
  if (!raw || typeof raw !== 'object') {
    throw new Error(`Invalid plan node at index ${idx}`)
  }
  const obj = raw as Record<string, unknown>
  if (typeof obj.id !== 'string' || !obj.id) {
    throw new Error(`Plan node at index ${idx} is missing string "id"`)
  }
  if (typeof obj.kind !== 'string' || !obj.kind) {
    throw new Error(`Plan node "${obj.id}" is missing string "kind"`)
  }
  const children = Array.isArray(obj.children)
    ? obj.children.filter((c): c is string => typeof c === 'string')
    : []
  const node: FlowPlanNode = {
    id: obj.id,
    kind: obj.kind,
    pipeline: asNonNegative(obj.pipeline, 0),
    children,
  }
  if (typeof obj.table === 'string' && obj.table.length > 0) {
    node.table = obj.table
  }
  return node
}

function parseHeader(raw: unknown): FlowHeader {
  if (!raw || typeof raw !== 'object') {
    throw new Error('First JSONL line must contain a "header" object')
  }
  const obj = raw as Record<string, unknown>
  const format = typeof obj.format === 'string' ? obj.format : ''
  if (!format.startsWith('goose-flow-')) {
    throw new Error(`Unsupported flow format "${format || '(missing)'}" (expected "goose-flow-v0")`)
  }
  const sampleMs = asFiniteNumber(obj.sample_ms, 100)
  if (sampleMs <= 0) {
    throw new Error(`Invalid header.sample_ms: ${String(obj.sample_ms)}`)
  }
  if (!Array.isArray(obj.plan) || obj.plan.length === 0) {
    throw new Error('header.plan must be a non-empty array of plan nodes')
  }
  const plan = obj.plan.map((n, i) => parsePlanNode(n, i))
  const workers = Array.isArray(obj.workers)
    ? obj.workers.filter((w): w is string => typeof w === 'string' && w.length > 0)
    : []
  const header: FlowHeader = {
    format,
    synthetic: obj.synthetic === true,
    sample_ms: sampleMs,
    workers,
    plan,
  }
  if (typeof obj.query === 'string' && obj.query.length > 0) {
    header.query = obj.query
  }
  if (typeof obj.query_hash === 'string' && obj.query_hash.length > 0) {
    header.queryHash = obj.query_hash
  }
  if (typeof obj.commit === 'string' && obj.commit.length > 0) {
    header.commit = obj.commit
  }
  return header
}

function isGapInterval(dtMs: number, sampleMs: number): boolean {
  return dtMs > sampleMs * GAP_MULTIPLIER
}

/**
 * Parses a `goose-flow-v0` JSONL document into an indexed, immutable trace
 * structure with adjacent-sample instantaneous rates and explicit gap detection.
 */
export function parseFlowJsonl(text: string): ParsedFlowTrace {
  const lines = text.split(/\r?\n/)
  let header: FlowHeader | null = null
  const rawOps: RawOperatorSample[] = []
  const rawWorkers: RawWorkerSample[] = []
  const observedWorkers = new Set<string>()
  const timestampSet = new Set<number>()

  for (let lineIdx = 0; lineIdx < lines.length; lineIdx++) {
    const trimmed = lines[lineIdx].trim()
    if (!trimmed) continue
    let parsed: unknown
    try {
      parsed = JSON.parse(trimmed)
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      throw new Error(`Malformed JSON on line ${lineIdx + 1}: ${msg}`)
    }
    if (!parsed || typeof parsed !== 'object') {
      throw new Error(`Expected JSON object on line ${lineIdx + 1}`)
    }
    const rec = parsed as Record<string, unknown>

    if ('header' in rec && rec.header !== undefined) {
      if (header !== null) {
        throw new Error(`Duplicate header object on line ${lineIdx + 1}`)
      }
      header = parseHeader(rec.header)
      continue
    }

    if (header === null) {
      throw new Error(`Expected header object before sample rows (line ${lineIdx + 1})`)
    }

    const tMs = asFiniteNumber(rec.t_ms, Number.NaN)
    if (!Number.isFinite(tMs) || tMs < 0) {
      throw new Error(`Invalid t_ms on line ${lineIdx + 1}`)
    }
    const worker = typeof rec.worker === 'string' && rec.worker.length > 0 ? rec.worker : ''
    if (!worker) {
      throw new Error(`Missing worker on line ${lineIdx + 1}`)
    }
    observedWorkers.add(worker)
    timestampSet.add(tMs)

    if (rec.op === null || rec.op === undefined) {
      const sample: RawWorkerSample = {
        t_ms: tMs,
        worker,
        op: null,
        mem_bytes: asNonNegative(rec.mem_bytes),
        disk_bytes: asNonNegative(rec.disk_bytes),
        s3_bytes_read: asNonNegative(rec.s3_bytes_read),
        cpu_busy: Math.max(0, Math.min(1, asFiniteNumber(rec.cpu_busy, 0))),
      }
      if (typeof rec.prefetch_bytes === 'number' && Number.isFinite(rec.prefetch_bytes)) {
        sample.prefetch_bytes = asNonNegative(rec.prefetch_bytes)
      }
      const threads = parseThreadSamples(rec.threads)
      if (threads !== undefined) {
        sample.threads = threads
      }
      rawWorkers.push(sample)
    } else if (typeof rec.op === 'string' && rec.op.length > 0) {
      rawOps.push({
        t_ms: tMs,
        worker,
        op: rec.op,
        kind: typeof rec.kind === 'string' ? rec.kind : '',
        rows_in: asNonNegative(rec.rows_in),
        rows_out: asNonNegative(rec.rows_out),
        bytes_in: asNonNegative(rec.bytes_in),
        bytes_out: asNonNegative(rec.bytes_out),
      })
    } else {
      throw new Error(`Invalid op field on line ${lineIdx + 1}`)
    }
  }

  if (header === null) {
    throw new Error('Empty JSONL input: missing header line')
  }

  // Merge header workers with any workers seen in sample lines (preserving header order).
  const workerList = [...header.workers]
  for (const w of Array.from(observedWorkers).sort()) {
    if (!workerList.includes(w)) {
      workerList.push(w)
    }
  }
  const finalHeader: FlowHeader = { ...header, workers: workerList }
  const sampleMs = finalHeader.sample_ms

  const timestamps = Array.from(timestampSet).sort((a, b) => a - b)
  const minT = timestamps.length > 0 ? timestamps[0] : 0
  const maxT = timestamps.length > 0 ? timestamps[timestamps.length - 1] : 0
  const durationMs = Math.max(0, maxT - minT)

  // Global gaps across timeline timestamps.
  const globalGaps: SampleGap[] = []
  for (let i = 1; i < timestamps.length; i++) {
    const dt = timestamps[i] - timestamps[i - 1]
    if (isGapInterval(dt, sampleMs)) {
      globalGaps.push({
        startMs: timestamps[i - 1],
        endMs: timestamps[i],
        durationMs: dt,
      })
    }
  }

  // Group and sort worker samples, compute derived S3 deltas/rates and per-worker gaps.
  const rawWorkerByWorker = new Map<string, RawWorkerSample[]>()
  for (const w of workerList) rawWorkerByWorker.set(w, [])
  for (const s of rawWorkers) {
    const arr = rawWorkerByWorker.get(s.worker)
    if (arr) arr.push(s)
  }

  const workerSeries: Record<string, WorkerSamplePoint[]> = {}
  const workerGaps: Record<string, SampleGap[]> = {}
  const workerByTime = new Map<string, Map<number, WorkerSamplePoint>>()
  let maxWorkerTotalBytes = 0
  let maxDiskBytes = 0
  let maxS3Bytes = 0

  for (const w of workerList) {
    const list = (rawWorkerByWorker.get(w) ?? []).sort((a, b) => a.t_ms - b.t_ms)
    // Deduplicate identical t_ms by keeping the last sample at that timestamp.
    const deduped: RawWorkerSample[] = []
    for (const s of list) {
      if (deduped.length > 0 && deduped[deduped.length - 1].t_ms === s.t_ms) {
        deduped[deduped.length - 1] = s
      } else {
        deduped.push(s)
      }
    }

    // Detect if s3_bytes_read behaves as a monotonic cumulative counter on this worker.
    let s3Monotonic = true
    for (let i = 1; i < deduped.length; i++) {
      if (deduped[i].s3_bytes_read < deduped[i - 1].s3_bytes_read) {
        s3Monotonic = false
        break
      }
    }

    const points: WorkerSamplePoint[] = []
    const gaps: SampleGap[] = []
    const byTime = new Map<number, WorkerSamplePoint>()

    for (let i = 0; i < deduped.length; i++) {
      const cur = deduped[i]
      let dtMs: number | null = null
      let afterGap = false
      let s3IntervalBytes = 0
      let s3BytesPerS: number | null = null

      if (i > 0) {
        const prev = deduped[i - 1]
        const dt = cur.t_ms - prev.t_ms
        if (isGapInterval(dt, sampleMs)) {
          gaps.push({ startMs: prev.t_ms, endMs: cur.t_ms, durationMs: dt })
          afterGap = true
          dtMs = null
          // Never interpolate across a gap.
          s3IntervalBytes = 0
          s3BytesPerS = null
        } else if (dt > 0) {
          dtMs = dt
          const deltaS3 = s3Monotonic ? Math.max(0, cur.s3_bytes_read - prev.s3_bytes_read) : cur.s3_bytes_read
          s3IntervalBytes = deltaS3
          s3BytesPerS = deltaS3 / (dt / 1000)
        }
      } else {
        // First sample: raw cumulative retained, no adjacent prior interval for rate.
        s3IntervalBytes = s3Monotonic ? 0 : cur.s3_bytes_read
        s3BytesPerS = null
      }

      const point: WorkerSamplePoint = {
        t_ms: cur.t_ms,
        worker: cur.worker,
        mem_bytes: cur.mem_bytes,
        disk_bytes: cur.disk_bytes,
        s3_bytes_read: cur.s3_bytes_read,
        cpu_busy: cur.cpu_busy,
        s3_interval_bytes: s3IntervalBytes,
        s3_bytes_per_s: s3BytesPerS,
        dt_ms: dtMs,
        after_gap: afterGap,
      }
      if (cur.prefetch_bytes !== undefined) {
        point.prefetch_bytes = cur.prefetch_bytes
      }
      if (cur.threads !== undefined) {
        point.threads = cur.threads
      }
      points.push(point)
      byTime.set(cur.t_ms, point)

      const stacked = point.mem_bytes + point.disk_bytes + point.s3_interval_bytes
      if (stacked > maxWorkerTotalBytes) {
        maxWorkerTotalBytes = stacked
      }
      if (point.disk_bytes > maxDiskBytes) {
        maxDiskBytes = point.disk_bytes
      }
      if (point.s3_bytes_read > maxS3Bytes) {
        maxS3Bytes = point.s3_bytes_read
      }
      if (point.s3_interval_bytes > maxS3Bytes) {
        maxS3Bytes = point.s3_interval_bytes
      }
    }

    workerSeries[w] = points
    workerGaps[w] = gaps
    workerByTime.set(w, byTime)
  }

  // Group and sort operator samples per (op, worker) and compute adjacent-sample rates.
  const planById = new Map<string, FlowPlanNode>()
  for (const node of finalHeader.plan) planById.set(node.id, node)

  const rawOpMap = new Map<string, Map<string, RawOperatorSample[]>>()
  for (const node of finalHeader.plan) {
    const wMap = new Map<string, RawOperatorSample[]>()
    for (const w of workerList) wMap.set(w, [])
    rawOpMap.set(node.id, wMap)
  }
  for (const s of rawOps) {
    let wMap = rawOpMap.get(s.op)
    if (!wMap) {
      wMap = new Map<string, RawOperatorSample[]>()
      for (const w of workerList) wMap.set(w, [])
      rawOpMap.set(s.op, wMap)
    }
    let arr = wMap.get(s.worker)
    if (!arr) {
      arr = []
      wMap.set(s.worker, arr)
    }
    arr.push(s)
  }

  const operatorSeries: Record<string, Record<string, OperatorSamplePoint[]>> = {}
  const opByWorkerTime = new Map<string, Map<string, Map<number, OperatorSamplePoint>>>()
  const operatorFinals: Record<string, { rows_in: number; rows_out: number; bytes_in: number; bytes_out: number }> = {}

  for (const [opId, wMap] of rawOpMap.entries()) {
    operatorSeries[opId] = {}
    const wtMap = new Map<string, Map<number, OperatorSamplePoint>>()
    opByWorkerTime.set(opId, wtMap)

    let finalRowsIn = 0
    let finalRowsOut = 0
    let finalBytesIn = 0
    let finalBytesOut = 0

    for (const w of workerList) {
      const list = (wMap.get(w) ?? []).sort((a, b) => a.t_ms - b.t_ms)
      const deduped: RawOperatorSample[] = []
      for (const s of list) {
        if (deduped.length > 0 && deduped[deduped.length - 1].t_ms === s.t_ms) {
          deduped[deduped.length - 1] = s
        } else {
          deduped.push(s)
        }
      }

      const points: OperatorSamplePoint[] = []
      const tMap = new Map<number, OperatorSamplePoint>()

      for (let i = 0; i < deduped.length; i++) {
        const cur = deduped[i]
        let dtMs: number | null = null
        let afterGap = false
        let rowsInPerS: number | null = null
        let rowsOutPerS: number | null = null
        let bytesInPerS: number | null = null
        let bytesOutPerS: number | null = null

        if (i > 0) {
          const prev = deduped[i - 1]
          const dt = cur.t_ms - prev.t_ms
          if (isGapInterval(dt, sampleMs)) {
            afterGap = true
            dtMs = null
          } else if (dt > 0) {
            dtMs = dt
            const sec = dt / 1000
            rowsInPerS = Math.max(0, cur.rows_in - prev.rows_in) / sec
            rowsOutPerS = Math.max(0, cur.rows_out - prev.rows_out) / sec
            bytesInPerS = Math.max(0, cur.bytes_in - prev.bytes_in) / sec
            bytesOutPerS = Math.max(0, cur.bytes_out - prev.bytes_out) / sec
          }
        }

        const point: OperatorSamplePoint = {
          t_ms: cur.t_ms,
          worker: cur.worker,
          op: cur.op,
          kind: cur.kind || planById.get(opId)?.kind || '',
          rows_in: cur.rows_in,
          rows_out: cur.rows_out,
          bytes_in: cur.bytes_in,
          bytes_out: cur.bytes_out,
          rows_in_per_s: rowsInPerS,
          rows_out_per_s: rowsOutPerS,
          bytes_in_per_s: bytesInPerS,
          bytes_out_per_s: bytesOutPerS,
          dt_ms: dtMs,
          after_gap: afterGap,
        }
        points.push(point)
        tMap.set(cur.t_ms, point)
      }

      if (points.length > 0) {
        const last = points[points.length - 1]
        finalRowsIn += last.rows_in
        finalRowsOut += last.rows_out
        finalBytesIn += last.bytes_in
        finalBytesOut += last.bytes_out
      }

      operatorSeries[opId][w] = points
      wtMap.set(w, tMap)
    }

    operatorFinals[opId] = {
      rows_in: finalRowsIn,
      rows_out: finalRowsOut,
      bytes_in: finalBytesIn,
      bytes_out: finalBytesOut,
    }
  }

  // Build pre-indexed frames for O(1) timeline scrubbing.
  let maxMemoryBytes = 0
  let maxEdgeBytesPerS = 0
  let maxEdgeRowsPerS = 0
  const frames: FlowFrame[] = timestamps.map((tMs, index) => {
    const operators: Record<string, OperatorAggregateAtTime> = {}
    let totalScanBytesPerS = 0

    for (const node of finalHeader.plan) {
      const wtMap = opByWorkerTime.get(node.id)
      const finals = operatorFinals[node.id] ?? { rows_in: 0, rows_out: 0, bytes_in: 0, bytes_out: 0 }

      let rowsIn = 0
      let rowsOut = 0
      let bytesIn = 0
      let bytesOut = 0

      let sumRowsInRate = 0
      let sumRowsOutRate = 0
      let sumBytesInRate = 0
      let sumBytesOutRate = 0
      let validRateCount = 0
      let hasGap = false
      const byWorker: Record<string, OperatorSamplePoint | null> = {}

      for (const w of workerList) {
        const pt = wtMap?.get(w)?.get(tMs) ?? null
        byWorker[w] = pt
        if (pt) {
          rowsIn += pt.rows_in
          rowsOut += pt.rows_out
          bytesIn += pt.bytes_in
          bytesOut += pt.bytes_out
          if (pt.after_gap) hasGap = true
          if (pt.bytes_out_per_s !== null && pt.rows_out_per_s !== null) {
            sumRowsInRate += pt.rows_in_per_s ?? 0
            sumRowsOutRate += pt.rows_out_per_s
            sumBytesInRate += pt.bytes_in_per_s ?? 0
            sumBytesOutRate += pt.bytes_out_per_s
            validRateCount++
          }
        }
      }

      const rowsInPerS = validRateCount > 0 ? sumRowsInRate : null
      const rowsOutPerS = validRateCount > 0 ? sumRowsOutRate : null
      const bytesInPerS = validRateCount > 0 ? sumBytesInRate : null
      const bytesOutPerS = validRateCount > 0 ? sumBytesOutRate : null

      let progress = 0
      if (finals.rows_out > 0) {
        progress = Math.min(1, Math.max(0, rowsOut / finals.rows_out))
      } else if (finals.bytes_out > 0) {
        progress = Math.min(1, Math.max(0, bytesOut / finals.bytes_out))
      } else if (finals.rows_in > 0) {
        progress = Math.min(1, Math.max(0, rowsIn / finals.rows_in))
      }

      const active =
        (bytesOutPerS !== null && bytesOutPerS > 0) ||
        (bytesInPerS !== null && bytesInPerS > 0) ||
        (rowsOutPerS !== null && rowsOutPerS > 0) ||
        (rowsInPerS !== null && rowsInPerS > 0)

      if (bytesOutPerS !== null && bytesOutPerS > maxEdgeBytesPerS) {
        maxEdgeBytesPerS = bytesOutPerS
      }
      if (rowsOutPerS !== null && rowsOutPerS > maxEdgeRowsPerS) {
        maxEdgeRowsPerS = rowsOutPerS
      }
      if (node.children.length === 0 && bytesOutPerS !== null) {
        totalScanBytesPerS += bytesOutPerS
      }

      operators[node.id] = {
        op: node.id,
        kind: node.kind,
        table: node.table,
        pipeline: node.pipeline,
        rows_in: rowsIn,
        rows_out: rowsOut,
        bytes_in: bytesIn,
        bytes_out: bytesOut,
        final_rows_in: finals.rows_in,
        final_rows_out: finals.rows_out,
        final_bytes_out: finals.bytes_out,
        progress,
        rows_in_per_s: rowsInPerS,
        rows_out_per_s: rowsOutPerS,
        bytes_in_per_s: bytesInPerS,
        bytes_out_per_s: bytesOutPerS,
        active,
        has_gap: hasGap,
        by_worker: byWorker,
      }
    }

    // Identify the highest-throughput directed edge (src -> dst) strictly from
    // upstream operator output rates so probe and build sides are never conflated.
    let peakEdgeBytesPerS = 0
    let peakEdgeFrom: string | null = null
    let peakEdgeTo: string | null = null
    for (const dstNode of finalHeader.plan) {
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

    for (const w of workerList) {
      const sample = workerByTime.get(w)?.get(tMs) ?? null
      const gaps = workerGaps[w] ?? []
      const inGap =
        sample === null && gaps.some((g) => tMs > g.startMs && tMs < g.endMs)
      workers[w] = { worker: w, sample, in_gap: inGap }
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

    if (totalMem > maxMemoryBytes) {
      maxMemoryBytes = totalMem
    }

    return {
      t_ms: tMs,
      index,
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
  })

  // Derive worker core count from per-thread samples when available.
  const observedThreadIds = new Set<string>()
  for (const pts of Object.values(workerSeries)) {
    for (const pt of pts) {
      if (pt.threads) {
        for (const th of pt.threads) observedThreadIds.add(th.id)
      }
    }
  }
  let workerCoreCount = 0
  if (observedThreadIds.size > 0) {
    const gooseWorkers = Array.from(observedThreadIds).filter((id) => id.startsWith('goose-worker-'))
    if (gooseWorkers.length > 0) {
      workerCoreCount = gooseWorkers.length
    } else {
      const nonMain = Array.from(observedThreadIds).filter((id) => id !== 'main')
      workerCoreCount = nonMain.length > 0 ? nonMain.length : observedThreadIds.size
    }
  }

  return {
    header: finalHeader,
    timestamps,
    minT,
    maxT,
    durationMs,
    globalGaps,
    workerGaps,
    workerSeries,
    operatorSeries,
    frames,
    maxWorkerTotalBytes,
    maxMemoryBytes,
    maxDiskBytes,
    maxS3Bytes,
    maxEdgeBytesPerS,
    maxEdgeRowsPerS,
    workerCoreCount,
    operatorFinals,
  }
}

/**
 * Resolves display input rates for an operator at a given frame:
 * - For leaf scan operators (`children.length === 0`), input byte counters often stay
 *   fixed at the compressed file size (`bytes_in_per_s === 0`) rather than streaming
 *   instantaneously; return `null` so the UI displays `—` instead of a misleading `0 B/s`.
 * - For single-input operators, clamp lock-free mid-frame snapshot rates to the
 *   upstream child's output rate so instantaneous input never exceeds upstream output.
 */
export function resolveOperatorInputRates(
  op: OperatorAggregateAtTime,
  plan: FlowPlanNode[],
  frame: FlowFrame,
): { bytesInPerS: number | null; rowsInPerS: number | null } {
  let bytesInPerS = op.bytes_in_per_s
  let rowsInPerS = op.rows_in_per_s
  const planNode = plan.find((n) => n.id === op.op)
  if (!planNode) return { bytesInPerS, rowsInPerS }
  if (planNode.children.length === 0) {
    if (bytesInPerS !== null && bytesInPerS === 0) {
      bytesInPerS = null
    }
    return { bytesInPerS, rowsInPerS }
  }
  if (planNode.children.length === 1) {
    const upstream = frame.operators[planNode.children[0]]
    if (upstream) {
      if (bytesInPerS !== null && upstream.bytes_out_per_s !== null && bytesInPerS > upstream.bytes_out_per_s) {
        bytesInPerS = upstream.bytes_out_per_s
      }
      if (rowsInPerS !== null && upstream.rows_out_per_s !== null && rowsInPerS > upstream.rows_out_per_s) {
        rowsInPerS = upstream.rows_out_per_s
      }
    }
  }
  return { bytesInPerS, rowsInPerS }
}

/**
 * Finds the frame index closest to `tMs` without crossing a missing-sample gap
 * invisibly: returns the nearest existing frame index and whether `tMs` falls
 * strictly inside a global missing-sample gap.
 */
export function resolveTimeCursor(
  trace: ParsedFlowTrace,
  tMs: number,
): { frameIndex: number; inGlobalGap: boolean; gap: SampleGap | null } {
  const gap = trace.globalGaps.find((g) => tMs > g.startMs && tMs < g.endMs) ?? null
  if (trace.timestamps.length === 0) {
    return { frameIndex: 0, inGlobalGap: false, gap: null }
  }
  let lo = 0
  let hi = trace.timestamps.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (trace.timestamps[mid] < tMs) lo = mid + 1
    else hi = mid
  }
  if (lo > 0) {
    const dPrev = Math.abs(tMs - trace.timestamps[lo - 1])
    const dCur = Math.abs(trace.timestamps[lo] - tMs)
    if (dPrev <= dCur) lo = lo - 1
  }
  return { frameIndex: lo, inGlobalGap: gap !== null, gap }
}

// ============================================================================
// Unified Number & Unit Formatting (en-US, tabular-friendly, Unicode minus U+2212)
// ============================================================================

const intFmt = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 })

function signPrefix(n: number): string {
  return n < 0 ? UNICODE_MINUS : ''
}

export function formatSignedNumber(n: number, decimals = 0): string {
  if (!Number.isFinite(n)) return '—'
  const prefix = signPrefix(n)
  const abs = Math.abs(n)
  const formatted = new Intl.NumberFormat('en-US', {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  }).format(abs)
  return `${prefix}${formatted}`
}

export function formatExactInt(n: number): string {
  if (!Number.isFinite(n)) return '—'
  return `${signPrefix(n)}${intFmt.format(Math.round(Math.abs(n)))}`
}

export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes)) return '—'
  const prefix = signPrefix(bytes)
  const abs = Math.abs(bytes)
  if (abs === 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let idx = 0
  let val = abs
  while (val >= 1000 && idx < units.length - 1) {
    val /= 1000
    idx++
  }
  const decimals = idx === 0 ? 0 : val >= 100 ? 0 : val >= 10 ? 1 : 2
  const num = new Intl.NumberFormat('en-US', {
    minimumFractionDigits: 0,
    maximumFractionDigits: decimals,
  }).format(val)
  return `${prefix}${num} ${units[idx]}`
}

export function formatByteRate(bytesPerSec: number | null): string {
  if (bytesPerSec === null || !Number.isFinite(bytesPerSec)) return '—'
  if (Math.abs(bytesPerSec) < 0.5) return '0 B/s'
  return `${formatBytes(bytesPerSec)}/s`
}

export function formatCompactRows(rows: number): string {
  if (!Number.isFinite(rows)) return '—'
  const prefix = signPrefix(rows)
  const abs = Math.abs(rows)
  if (abs === 0) return '0'
  if (abs < 1000) return `${prefix}${intFmt.format(Math.round(abs))}`
  const units = [
    { v: 1e9, s: 'B' },
    { v: 1e6, s: 'M' },
    { v: 1e3, s: 'K' },
  ]
  for (const u of units) {
    if (abs >= u.v) {
      const scaled = abs / u.v
      const decimals = scaled >= 100 ? 0 : scaled >= 10 ? 1 : 2
      const num = new Intl.NumberFormat('en-US', {
        minimumFractionDigits: 0,
        maximumFractionDigits: decimals,
      }).format(scaled)
      return `${prefix}${num}${u.s}`
    }
  }
  return `${prefix}${intFmt.format(Math.round(abs))}`
}

export function formatRowRate(rowsPerSec: number | null): string {
  if (rowsPerSec === null || !Number.isFinite(rowsPerSec)) return '—'
  if (Math.abs(rowsPerSec) < 0.5) return '0 rows/s'
  return `${formatCompactRows(rowsPerSec)} rows/s`
}

export function formatTimeMs(ms: number): string {
  if (!Number.isFinite(ms)) return '—'
  return `${signPrefix(ms)}${intFmt.format(Math.round(Math.abs(ms)))} ms`
}

export function formatPercent(ratio: number, decimals = 0): string {
  if (!Number.isFinite(ratio)) return '—'
  const pct = ratio * 100
  return `${formatSignedNumber(pct, decimals)}%`
}
