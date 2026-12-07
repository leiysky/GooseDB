<!--
  Copyright 2026 GooseDB Developers

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->
<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, useId } from 'vue'
import {
  computeEdgeStrokeWidth,
  layoutOperatorDag,
  type DagLayoutResult,
  type PositionedEdge,
  type PositionedNode,
} from '../../flow/dagLayout'
import {
  formatByteRate,
  formatBytes,
  formatCompactRows,
  formatExactInt,
  formatPercent,
  formatRowRate,
  formatTimeMs,
  parseFlowJsonl,
  resolveTimeCursor,
  type FlowFrame,
  type OperatorAggregateAtTime,
  type ParsedFlowTrace,
  type SampleGap,
  type WorkerSamplePoint,
} from '../../flow/parser'

type PresetKey = 'q1' | 'q9'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
    initialQuery?: PresetKey
  }>(),
  {
    lang: 'en',
    initialQuery: 'q1',
  },
)

const isZh = computed(() => props.lang === 'zh')
const svgUid = useId().replace(/[^a-zA-Z0-9_-]/g, '')
const arrowIdleId = `${svgUid}-arrow-idle`
const arrowActiveId = `${svgUid}-arrow-active`
const gapPatternId = `${svgUid}-gap-hatch`
const nodeShadowId = `${svgUid}-node-shadow`

const PRESETS: Record<
  PresetKey,
  { path: string; labelEn: string; labelZh: string; queryLabel: string; defaultT: number }
> = {
  q1: {
    path: '/samples/flow/q1.real.jsonl',
    labelEn: 'TPC-H Q1',
    labelZh: 'TPC-H Q1',
    queryLabel: 'TPC-H Q1 (SF100)',
    defaultT: 1519,
  },
  q9: {
    path: '/samples/flow/q9.real.jsonl',
    labelEn: 'TPC-H Q9',
    labelZh: 'TPC-H Q9',
    queryLabel: 'TPC-H Q9 (SF100)',
    defaultT: 13423,
  },
}

const activeSource = ref<PresetKey | 'custom'>(props.initialQuery)
const customFileName = ref<string>('')
const trace = ref<ParsedFlowTrace | null>(null)
const loadError = ref<string>('')
const loading = ref<boolean>(true)
const dragOver = ref<boolean>(false)

const currentTimeMs = ref<number>(0)
const isPlaying = ref<boolean>(false)
const speed = ref<number>(1)
const selectedOpId = ref<string | null>(null)
const hoveredOpId = ref<string | null>(null)

const fileInputRef = ref<HTMLInputElement | null>(null)
const swimlaneSvgRef = ref<SVGSVGElement | null>(null)
const isScrubbing = ref<boolean>(false)

let rafId: number | null = null
let lastRafTs = 0

function stopPlayback() {
  isPlaying.value = false
  if (rafId !== null && typeof cancelAnimationFrame !== 'undefined') {
    cancelAnimationFrame(rafId)
    rafId = null
  }
}

function tickPlayback(now: number) {
  if (!isPlaying.value || !trace.value) {
    rafId = null
    return
  }
  const dtWall = lastRafTs > 0 ? Math.min(80, now - lastRafTs) : 16
  lastRafTs = now
  const nextT = currentTimeMs.value + dtWall * speed.value
  if (nextT >= trace.value.maxT) {
    currentTimeMs.value = trace.value.maxT
    stopPlayback()
    return
  }
  currentTimeMs.value = nextT
  rafId = requestAnimationFrame(tickPlayback)
}

function togglePlay() {
  if (!trace.value) return
  if (isPlaying.value) {
    stopPlayback()
    return
  }
  if (currentTimeMs.value >= trace.value.maxT) {
    currentTimeMs.value = trace.value.minT
  }
  isPlaying.value = true
  lastRafTs = 0
  rafId = requestAnimationFrame(tickPlayback)
}

function stepBy(deltaSteps: number) {
  if (!trace.value) return
  stopPlayback()
  const stepMs = trace.value.header.sample_ms
  if (!cursorState.value.inGlobalGap && trace.value.timestamps.length > 0) {
    const curIdx = cursorState.value.frameIndex
    const nextIdx = curIdx + deltaSteps
    if (nextIdx >= 0 && nextIdx < trace.value.timestamps.length) {
      const dt = Math.abs(trace.value.timestamps[nextIdx] - trace.value.timestamps[curIdx])
      if (dt <= stepMs * 1.5) {
        currentTimeMs.value = trace.value.timestamps[nextIdx]
        return
      }
    }
  }
  const snapped = Math.round(currentTimeMs.value / stepMs) * stepMs
  const target = Math.max(trace.value.minT, Math.min(trace.value.maxT, snapped + deltaSteps * stepMs))
  currentTimeMs.value = target
}

function setSpeed(nextSpeed: number) {
  speed.value = nextSpeed
}

function defaultStartTime(parsed: ParsedFlowTrace, preset?: PresetKey): number {
  if (preset && PRESETS[preset]) {
    const t = PRESETS[preset].defaultT
    if (t >= parsed.minT && t <= parsed.maxT) return t
  }
  if (parsed.timestamps.length === 0) return 0
  const idx = Math.floor(parsed.timestamps.length * 0.45)
  return parsed.timestamps[Math.min(parsed.timestamps.length - 1, Math.max(0, idx))]
}

function applyParsedTrace(parsed: ParsedFlowTrace, source: PresetKey | 'custom', explicitT?: number) {
  stopPlayback()
  trace.value = parsed
  activeSource.value = source
  selectedOpId.value = null
  hoveredOpId.value = null
  loadError.value = ''
  if (typeof explicitT === 'number' && Number.isFinite(explicitT)) {
    currentTimeMs.value = Math.max(parsed.minT, Math.min(parsed.maxT, explicitT))
  } else {
    currentTimeMs.value = defaultStartTime(parsed, source === 'custom' ? undefined : source)
  }
}

async function loadPreset(key: PresetKey, explicitT?: number) {
  loading.value = true
  loadError.value = ''
  try {
    const res = await fetch(withBase(PRESETS[key].path))
    if (!res.ok) {
      throw new Error(`HTTP ${res.status} loading ${PRESETS[key].path}`)
    }
    const text = await res.text()
    const parsed = parseFlowJsonl(text)
    customFileName.value = ''
    applyParsedTrace(parsed, key, explicitT)
  } catch (err) {
    loadError.value = err instanceof Error ? err.message : String(err)
  } finally {
    loading.value = false
  }
}

async function loadLocalFile(file: File) {
  loading.value = true
  loadError.value = ''
  try {
    const text = await file.text()
    const parsed = parseFlowJsonl(text)
    customFileName.value = file.name
    applyParsedTrace(parsed, 'custom')
  } catch (err) {
    loadError.value = err instanceof Error ? err.message : String(err)
  } finally {
    loading.value = false
  }
}

function triggerFilePicker() {
  fileInputRef.value?.click()
}

function onFileChange(event: Event) {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (file) {
    void loadLocalFile(file)
  }
  input.value = ''
}

function onDrop(event: DragEvent) {
  dragOver.value = false
  const file = event.dataTransfer?.files?.[0]
  if (file) {
    void loadLocalFile(file)
  }
}

onMounted(() => {
  let preset: PresetKey = props.initialQuery
  let explicitT: number | undefined
  if (typeof window !== 'undefined') {
    const params = new URLSearchParams(window.location.search)
    const qParam = params.get('query')?.toLowerCase()
    if (qParam === 'q1' || qParam === 'q9') {
      preset = qParam
    }
    const tParam = params.get('t')
    if (tParam !== null && tParam.trim() !== '') {
      const parsedT = Number(tParam)
      if (Number.isFinite(parsedT)) explicitT = parsedT
    }
  }
  void loadPreset(preset, explicitT)
})

onBeforeUnmount(() => {
  stopPlayback()
})

// ============================================================================
// Derived frame, DAG layout, and operator inspector state
// ============================================================================

const cursorState = computed(() => {
  if (!trace.value) return { frameIndex: 0, inGlobalGap: false, gap: null as SampleGap | null }
  return resolveTimeCursor(trace.value, currentTimeMs.value)
})

const currentFrame = computed<FlowFrame | null>(() => {
  if (!trace.value || trace.value.frames.length === 0) return null
  return trace.value.frames[cursorState.value.frameIndex] ?? null
})

const dagLayout = computed<DagLayoutResult>(() => {
  if (!trace.value) return layoutOperatorDag([])
  return layoutOperatorDag(trace.value.header.plan)
})

const activePipelines = computed<Set<number>>(() => {
  const set = new Set<number>()
  if (!currentFrame.value || cursorState.value.inGlobalGap) return set
  for (const op of Object.values(currentFrame.value.operators)) {
    if (op.active) set.add(op.pipeline)
  }
  return set
})

function opState(opId: string): OperatorAggregateAtTime | null {
  return currentFrame.value?.operators[opId] ?? null
}

function isOpCompleted(op: OperatorAggregateAtTime | null): boolean {
  if (!op) return false
  return op.progress >= 0.999 && !op.active
}

const headerQueryLabel = computed(() => {
  if (customFileName.value) return customFileName.value
  if (trace.value?.header.query) return trace.value.header.query
  if (activeSource.value !== 'custom') return PRESETS[activeSource.value].queryLabel
  if (trace.value?.header.queryHash) return `query ${trace.value.header.queryHash.slice(0, 8)}`
  return 'query'
})

function effectiveSingleInputRates(op: OperatorAggregateAtTime): {
  bytesInPerS: number | null
  rowsInPerS: number | null
} {
  let bytesInPerS = op.bytes_in_per_s
  let rowsInPerS = op.rows_in_per_s
  if (!trace.value || !currentFrame.value) return { bytesInPerS, rowsInPerS }
  const planNode = trace.value.header.plan.find((n) => n.id === op.op)
  if (!planNode || planNode.children.length !== 1) return { bytesInPerS, rowsInPerS }
  const upstream = currentFrame.value.operators[planNode.children[0]]
  if (!upstream) return { bytesInPerS, rowsInPerS }
  if (bytesInPerS !== null && upstream.bytes_out_per_s !== null && bytesInPerS > upstream.bytes_out_per_s) {
    bytesInPerS = upstream.bytes_out_per_s
  }
  if (rowsInPerS !== null && upstream.rows_out_per_s !== null && rowsInPerS > upstream.rows_out_per_s) {
    rowsInPerS = upstream.rows_out_per_s
  }
  return { bytesInPerS, rowsInPerS }
}

function nodeRateLabel(op: OperatorAggregateAtTime | null): string {
  if (!op) return ''
  if (cursorState.value.inGlobalGap || op.has_gap) return isZh.value ? '采样缺口' : 'sample gap'
  const outRate = op.bytes_out_per_s
  const inRate = effectiveSingleInputRates(op).bytesInPerS
  if (outRate !== null && outRate >= 1000) {
    return formatByteRate(outRate)
  }
  if (inRate !== null && inRate >= 1000) {
    return `in ${formatByteRate(inRate)}`
  }
  if (op.rows_out_per_s !== null && op.rows_out_per_s >= 1) {
    return formatRowRate(op.rows_out_per_s)
  }
  if (op.progress >= 0.999) return isZh.value ? '已完成' : 'done'
  if (op.progress > 0) return isZh.value ? '活跃' : 'active'
  return isZh.value ? '等待中' : 'waiting'
}

function edgeMetrics(edge: PositionedEdge) {
  const src = opState(edge.from)
  const inGap = cursorState.value.inGlobalGap || Boolean(src?.has_gap)
  const bytesPerS = inGap ? null : (src?.bytes_out_per_s ?? null)
  const rowsPerS = inGap ? null : (src?.rows_out_per_s ?? null)
  const active = !inGap && ((bytesPerS !== null && bytesPerS > 0) || (rowsPerS !== null && rowsPerS > 0))
  const width = active && trace.value
    ? computeEdgeStrokeWidth(bytesPerS, rowsPerS, trace.value.maxEdgeBytesPerS, trace.value.maxEdgeRowsPerS)
    : 1.5
  return { active, width, bytesPerS, rowsPerS }
}

const inspectedOp = computed<{ op: OperatorAggregateAtTime; mode: 'pinned' | 'hover' | 'auto' } | null>(() => {
  if (!currentFrame.value) return null
  if (hoveredOpId.value && currentFrame.value.operators[hoveredOpId.value]) {
    return { op: currentFrame.value.operators[hoveredOpId.value], mode: 'hover' }
  }
  if (selectedOpId.value && currentFrame.value.operators[selectedOpId.value]) {
    return { op: currentFrame.value.operators[selectedOpId.value], mode: 'pinned' }
  }
  // Auto-select the busiest active operator at the current timestamp (or first scan).
  const ops = Object.values(currentFrame.value.operators)
  let best: OperatorAggregateAtTime | null = null
  let bestScore = -1
  for (const op of ops) {
    const score = Math.max(op.bytes_out_per_s ?? 0, op.bytes_in_per_s ?? 0)
    if (score > bestScore) {
      bestScore = score
      best = op
    }
  }
  if (!best && ops.length > 0) best = ops[0]
  return best ? { op: best, mode: 'auto' } : null
})

const inspectedSplitInputs = computed<{
  probe: OperatorAggregateAtTime | null
  builds: OperatorAggregateAtTime[]
} | null>(() => {
  if (!inspectedOp.value || !trace.value || !currentFrame.value) return null
  const op = inspectedOp.value.op
  const planNode = trace.value.header.plan.find((n) => n.id === op.op)
  if (!planNode || planNode.children.length < 2) return null

  const childOps = planNode.children
    .map((id) => currentFrame.value!.operators[id])
    .filter((c): c is OperatorAggregateAtTime => Boolean(c))
  if (childOps.length < 2) return null

  // Probe input shares the join's pipeline (or first non-build child); build inputs come from HashBuild / other pipelines.
  let probe: OperatorAggregateAtTime | null =
    childOps.find((c) => c.pipeline === op.pipeline && !c.kind.toLowerCase().includes('build')) ??
    childOps.find((c) => !c.kind.toLowerCase().includes('build')) ??
    childOps[0]
  const builds = childOps.filter((c) => c.op !== probe?.op)
  if (builds.length === 0) return null
  return { probe, builds }
})

const inspectedSingleInputRates = computed(() => {
  if (!inspectedOp.value || cursorState.value.inGlobalGap) {
    return { bytesInPerS: null as number | null, rowsInPerS: null as number | null }
  }
  return effectiveSingleInputRates(inspectedOp.value.op)
})

function toggleSelectOp(node: PositionedNode) {
  selectedOpId.value = selectedOpId.value === node.id ? null : node.id
}

// ============================================================================
// Worker Storage-Tier Swimlane Geometry & Scrubbing
// ============================================================================

const SWIM_W = 1140
const SWIM_PAD_L = 56
const SWIM_PAD_R = 148
const SWIM_PAD_T = 34
const SWIM_PAD_B = 14
const SWIM_PLOT_W = SWIM_W - SWIM_PAD_L - SWIM_PAD_R

const workerCount = computed(() => trace.value?.header.workers.length ?? 0)

const laneHeight = computed(() => {
  const n = workerCount.value
  if (n <= 1) return 84
  if (n <= 2) return 60
  if (n <= 4) return 44
  if (n <= 8) return 34
  return 26
})

const laneGap = computed(() => (workerCount.value <= 8 ? 8 : 5))

const swimHeight = computed(() => {
  const n = Math.max(1, workerCount.value)
  return SWIM_PAD_T + n * laneHeight.value + Math.max(0, n - 1) * laneGap.value + SWIM_PAD_B
})

const timeDomainEnd = computed(() => {
  if (!trace.value) return 1000
  return trace.value.maxT + trace.value.header.sample_ms
})

const timeDomainStart = computed(() => trace.value?.minT ?? 0)

function xForTime(tMs: number): number {
  const span = Math.max(1, timeDomainEnd.value - timeDomainStart.value)
  const clamped = Math.max(timeDomainStart.value, Math.min(timeDomainEnd.value, tMs))
  return SWIM_PAD_L + ((clamped - timeDomainStart.value) / span) * SWIM_PLOT_W
}

function niceByteCeiling(maxBytes: number): number {
  if (maxBytes <= 0) return 1_000_000
  const exp = Math.pow(10, Math.floor(Math.log10(maxBytes)))
  const norm = maxBytes / exp
  let step = 1
  if (norm <= 1.2) step = 1.2
  else if (norm <= 1.5) step = 1.5
  else if (norm <= 2) step = 2
  else if (norm <= 2.5) step = 2.5
  else if (norm <= 3) step = 3
  else if (norm <= 4) step = 4
  else if (norm <= 5) step = 5
  else if (norm <= 6) step = 6
  else if (norm <= 8) step = 8
  else step = 10
  return Math.ceil(step * exp)
}

const workerByteScale = computed(() => niceByteCeiling(trace.value?.maxWorkerTotalBytes ?? 0))

const timeTicks = computed<number[]>(() => {
  if (!trace.value) return []
  const start = trace.value.minT
  const end = trace.value.maxT
  const span = end - start
  if (span <= 0) return [start]
  const targetTicks = 6
  const rawStep = span / targetTicks
  const niceSteps = [100, 200, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000]
  const step = niceSteps.find((s) => s >= rawStep) ?? Math.ceil(rawStep / 1000) * 1000
  const ticks: number[] = []
  for (let t = start; t <= end; t += step) {
    ticks.push(t)
  }
  if (ticks[ticks.length - 1] !== end && end - ticks[ticks.length - 1] > step * 0.45) {
    ticks.push(end)
  }
  return ticks
})

interface StackedBucketRects {
  key: string
  x: number
  w: number
  opacity: number
  memY: number
  memH: number
  diskY: number
  diskH: number
  s3Y: number
  s3H: number
  capY: number
  capColor: string
  hasData: boolean
  point: WorkerSamplePoint
}

function buildWorkerBuckets(worker: string, laneY: number, laneH: number): StackedBucketRects[] {
  if (!trace.value) return []
  const series = trace.value.workerSeries[worker] ?? []
  const sampleMs = trace.value.header.sample_ms
  const scale = workerByteScale.value
  const padV = 3
  const innerH = Math.max(8, laneH - padV * 2)
  const baselineY = laneY + laneH - padV

  return series.map((pt) => {
    const x1 = xForTime(pt.t_ms)
    const x2 = xForTime(pt.t_ms + sampleMs)
    const rawW = Math.max(1.5, x2 - x1)
    const inset = rawW >= 8 ? 1 : 0.3
    const w = Math.max(1, rawW - inset)

    const memH = pt.mem_bytes > 0 ? Math.max(1.5, (pt.mem_bytes / scale) * innerH) : 0
    const diskH = pt.disk_bytes > 0 ? Math.max(1.5, (pt.disk_bytes / scale) * innerH) : 0
    const s3H = pt.s3_interval_bytes > 0 ? Math.max(1.5, (pt.s3_interval_bytes / scale) * innerH) : 0

    // Clamp stacked height to innerH
    const totalH = memH + diskH + s3H
    const clampScale = totalH > innerH ? innerH / totalH : 1
    const cMemH = memH * clampScale
    const cDiskH = diskH * clampScale
    const cS3H = s3H * clampScale

    const memY = baselineY - cMemH
    const diskY = memY - cDiskH
    const s3Y = diskY - cS3H

    const topY = cS3H > 0 ? s3Y : cDiskH > 0 ? diskY : memY
    const capColor = cS3H > 0 ? 'var(--flow-s3)' : cDiskH > 0 ? 'var(--flow-disk)' : 'var(--flow-mem)'
    const opacity = Number((0.28 + 0.72 * Math.max(0, Math.min(1, pt.cpu_busy))).toFixed(3))

    return {
      key: `${worker}-${pt.t_ms}`,
      x: x1,
      w,
      opacity,
      memY,
      memH: cMemH,
      diskY,
      diskH: cDiskH,
      s3Y,
      s3H: cS3H,
      capY: topY,
      capColor,
      hasData: cMemH + cDiskH + cS3H > 0,
      point: pt,
    }
  })
}

function buildWorkerGapRects(worker: string): Array<{ key: string; x: number; w: number; gap: SampleGap }> {
  if (!trace.value) return []
  const sampleMs = trace.value.header.sample_ms
  const gaps = trace.value.workerGaps[worker] ?? []
  return gaps
    .map((gap) => {
      const start = gap.startMs + sampleMs
      const end = gap.endMs
      if (end <= start) return null
      const x = xForTime(start)
      const w = Math.max(2, xForTime(end) - x)
      return { key: `${worker}-gap-${gap.startMs}-${gap.endMs}`, x, w, gap }
    })
    .filter((item): item is { key: string; x: number; w: number; gap: SampleGap } => item !== null)
}

const workerLanes = computed(() => {
  if (!trace.value) return []
  const h = laneHeight.value
  const gap = laneGap.value
  return trace.value.header.workers.map((worker, idx) => {
    const y = SWIM_PAD_T + idx * (h + gap)
    const buckets = buildWorkerBuckets(worker, y, h)
    const gapRects = buildWorkerGapRects(worker)
    const cur = currentFrame.value?.workers[worker] ?? null
    const sample = cursorState.value.inGlobalGap ? null : (cur?.sample ?? null)
    const inGap = cursorState.value.inGlobalGap || Boolean(cur?.in_gap)
    const totalBytes = sample ? sample.mem_bytes + sample.disk_bytes + sample.s3_interval_bytes : 0
    return {
      worker,
      idx,
      y,
      h,
      buckets,
      gapRects,
      sample,
      inGap,
      totalBytes,
    }
  })
})

const playheadX = computed(() => {
  if (!trace.value) return SWIM_PAD_L
  // Position playhead at the center of the current sample bucket (clamped to plot bounds).
  const halfBucket = trace.value.header.sample_ms * 0.5
  return xForTime(Math.min(timeDomainEnd.value, currentTimeMs.value + halfBucket))
})

function scrubFromPointer(event: PointerEvent) {
  if (!trace.value || !swimlaneSvgRef.value) return
  const rect = swimlaneSvgRef.value.getBoundingClientRect()
  if (rect.width <= 0) return
  const svgX = ((event.clientX - rect.left) / rect.width) * SWIM_W
  const rel = Math.max(0, Math.min(1, (svgX - SWIM_PAD_L) / SWIM_PLOT_W))
  const span = Math.max(1, timeDomainEnd.value - timeDomainStart.value)
  const rawT = timeDomainStart.value + rel * span - trace.value.header.sample_ms * 0.5
  const clamped = Math.max(trace.value.minT, Math.min(trace.value.maxT, rawT))
  currentTimeMs.value = Math.round(clamped)
}

function onSwimPointerDown(event: PointerEvent) {
  if (!trace.value) return
  stopPlayback()
  isScrubbing.value = true
  ;(event.currentTarget as Element).setPointerCapture(event.pointerId)
  scrubFromPointer(event)
}

function onSwimPointerMove(event: PointerEvent) {
  if (!isScrubbing.value) return
  scrubFromPointer(event)
}

function onSwimPointerUp(event: PointerEvent) {
  if (!isScrubbing.value) return
  isScrubbing.value = false
  try {
    ;(event.currentTarget as Element).releasePointerCapture(event.pointerId)
  } catch {
    // Ignore if capture was already released.
  }
}

function onSliderInput(event: Event) {
  stopPlayback()
  const val = Number((event.target as HTMLInputElement).value)
  if (Number.isFinite(val)) currentTimeMs.value = val
}

function onKeyDown(event: KeyboardEvent) {
  if (event.target instanceof HTMLInputElement && event.target.type !== 'range') return
  if (event.code === 'Space') {
    event.preventDefault()
    togglePlay()
  } else if (event.key === 'ArrowLeft') {
    event.preventDefault()
    stepBy(-1)
  } else if (event.key === 'ArrowRight') {
    event.preventDefault()
    stepBy(1)
  }
}

const stepLabelBack = computed(() => {
  const ms = trace.value?.header.sample_ms ?? 100
  return `\u2212${ms} ms`
})

const stepLabelFwd = computed(() => {
  const ms = trace.value?.header.sample_ms ?? 100
  return `+${ms} ms`
})

const perWorkerPeakMem = computed(() => {
  if (!trace.value) return 0
  let peak = 0
  for (const pts of Object.values(trace.value.workerSeries)) {
    for (const pt of pts) {
      if (pt.mem_bytes > peak) peak = pt.mem_bytes
    }
  }
  return peak
})
</script>

<template>
  <section
    class="flow-widget"
    :class="{ 'is-drag-over': dragOver }"
    tabindex="0"
    :aria-label="isZh ? 'GooseDB 执行数据流可视化回放' : 'GooseDB execution dataflow replay'"
    @keydown="onKeyDown"
    @dragover.prevent="dragOver = true"
    @dragleave="dragOver = false"
    @drop.prevent="onDrop"
  >
    <!-- Header Bar -->
    <header class="flow-hd">
      <div class="flow-hd-title">
        <div class="flow-title-row">
          <h2 class="card-title">
            {{ isZh ? '执行数据流与 Worker 泳道回放' : 'Execution Dataflow & Worker Replay' }}
          </h2>
          <span v-if="trace && !trace.header.synthetic" class="pill accent">
            {{ isZh ? '实测采样' : 'Real trace' }}
          </span>
        </div>
        <p v-if="trace" class="bench-sub">
          <span>{{ headerQueryLabel }}</span>
          <template v-if="trace.header.commit">
            <span>·</span>
            <span>commit {{ trace.header.commit }}</span>
          </template>
          <span>·</span>
          <span>{{ trace.header.format }}</span>
          <span>·</span>
          <span>
            {{ isZh ? `${trace.header.plan.length} 个算子` : `${trace.header.plan.length} ops` }}
          </span>
          <span>·</span>
          <span>
            {{
              isZh
                ? `${trace.header.workers.length} 个 worker`
                : trace.header.workers.length === 1
                  ? '1 worker'
                  : `${trace.header.workers.length} workers`
            }}
          </span>
          <span>·</span>
          <span>{{ trace.header.sample_ms }} ms {{ isZh ? '采样' : 'cadence' }}</span>
        </p>
        <p v-else class="bench-sub">
          {{ isZh ? '正在加载 goose-flow-v0 采样数据…' : 'Loading goose-flow-v0 sample trace…' }}
        </p>
      </div>

      <div class="flow-source-bar">
        <div class="filter-pills" role="tablist" :aria-label="isZh ? '内置示例查询' : 'Built-in sample queries'">
          <button
            type="button"
            class="filter-pill"
            :class="{ active: activeSource === 'q1' }"
            @click="loadPreset('q1')"
          >
            {{ isZh ? PRESETS.q1.labelZh : PRESETS.q1.labelEn }}
          </button>
          <button
            type="button"
            class="filter-pill"
            :class="{ active: activeSource === 'q9' }"
            @click="loadPreset('q9')"
          >
            {{ isZh ? PRESETS.q9.labelZh : PRESETS.q9.labelEn }}
          </button>
        </div>

        <button type="button" class="flow-upload-btn" @click="triggerFilePicker">
          <svg viewBox="0 0 16 16" width="13" height="13" aria-hidden="true">
            <path
              d="M8 2.25v7.5M5 5.25 8 2.25l3 3M2.75 11.25v1.5c0 .55.45 1 1 1h8.5c.55 0 1-.45 1-1v-1.5"
              fill="none"
              stroke="currentColor"
              stroke-width="1.6"
              stroke-linecap="round"
              stroke-linejoin="round"
            />
          </svg>
          <span>{{ isZh ? '加载 .jsonl' : 'Load .jsonl' }}</span>
        </button>
        <input
          ref="fileInputRef"
          type="file"
          accept=".jsonl,.ndjson,.json,text/plain"
          class="flow-sr-only"
          @change="onFileChange"
        />
      </div>
    </header>

    <!-- Mandatory Synthetic Data Banner (disappears automatically on real samples) -->
    <div v-if="trace && trace.header.synthetic" class="flow-synthetic-banner" role="note">
      <span class="flow-synthetic-pill">SYNTHETIC</span>
      <span class="flow-synthetic-text">
        {{
          isZh
            ? '模拟数据（synthetic）— 仅展示形态，数值非实测'
            : 'Simulated data (synthetic) — shape preview only, numbers not real'
        }}
      </span>
    </div>

    <!-- Error notice -->
    <div v-if="loadError" class="flow-error-banner" role="alert">
      <strong>{{ isZh ? '无法解析 JSONL：' : 'Failed to load JSONL:' }}</strong>
      <span>{{ loadError }}</span>
    </div>

    <template v-if="trace && currentFrame">
      <!-- Shared Playback Controls -->
      <div class="flow-controls">
        <div class="flow-btn-group">
          <button
            type="button"
            class="flow-ctrl-btn flow-ctrl-primary"
            :aria-label="isPlaying ? (isZh ? '暂停' : 'Pause') : (isZh ? '播放' : 'Play')"
            @click="togglePlay"
          >
            <svg v-if="!isPlaying" viewBox="0 0 14 14" width="12" height="12" aria-hidden="true">
              <path d="M3 2.2v9.6L11.5 7 3 2.2z" fill="currentColor" />
            </svg>
            <svg v-else viewBox="0 0 14 14" width="12" height="12" aria-hidden="true">
              <rect x="2.6" y="2.2" width="3.1" height="9.6" rx="0.6" fill="currentColor" />
              <rect x="8.3" y="2.2" width="3.1" height="9.6" rx="0.6" fill="currentColor" />
            </svg>
            <span>{{ isPlaying ? (isZh ? '暂停' : 'Pause') : (isZh ? '播放' : 'Play') }}</span>
          </button>

          <button type="button" class="flow-ctrl-btn" @click="stepBy(-1)">
            {{ stepLabelBack }}
          </button>
          <button type="button" class="flow-ctrl-btn" @click="stepBy(1)">
            {{ stepLabelFwd }}
          </button>
        </div>

        <div class="flow-scrubber-wrap">
          <input
            type="range"
            class="flow-range"
            :min="trace.minT"
            :max="trace.maxT"
            :step="trace.header.sample_ms"
            :value="Math.round(currentTimeMs)"
            :aria-label="isZh ? '回放时间轴' : 'Playback timeline cursor'"
            @input="onSliderInput"
          />
        </div>

        <div class="flow-controls-right">
          <div class="flow-speed-group" role="group" :aria-label="isZh ? '播放倍速' : 'Playback speed'">
            <button
              v-for="s in [0.5, 1, 2]"
              :key="s"
              type="button"
              class="flow-speed-btn"
              :class="{ active: speed === s }"
              @click="setSpeed(s)"
            >
              {{ s }}×
            </button>
          </div>

          <div class="flow-time-readout">
            <span class="flow-time-cur">{{ formatTimeMs(currentTimeMs) }}</span>
            <span class="flow-time-sep">/</span>
            <span class="flow-time-max">{{ formatTimeMs(trace.maxT) }}</span>
            <span v-if="cursorState.inGlobalGap" class="flow-gap-chip">
              {{ isZh ? '缺口' : 'GAP' }}
            </span>
          </div>
        </div>
      </div>

      <!-- Aggregate KPI Summary Strip -->
      <dl class="bench-kpis flow-kpis">
        <div class="bench-kpi">
          <dt>
            <span class="swatch swatch-mem" />
            {{ isZh ? '内存预留（pool reserved）' : 'Memory (pool reserved)' }}
          </dt>
          <dd class="bench-kpi-val">
            <span>{{ cursorState.inGlobalGap ? '—' : formatBytes(currentFrame.total_mem_bytes) }}</span>
          </dd>
          <dd class="bench-kpi-note">
            <template v-if="!cursorState.inGlobalGap && currentFrame.total_prefetch_bytes > 0">
              {{
                isZh
                  ? `单 worker 峰值 ${formatBytes(perWorkerPeakMem)} · 预取 ${formatBytes(currentFrame.total_prefetch_bytes)} · 不含扫描缓冲与 RSS`
                  : `per-worker peak ${formatBytes(perWorkerPeakMem)} · prefetch ${formatBytes(currentFrame.total_prefetch_bytes)} · excludes scan/RSS`
              }}
            </template>
            <template v-else>
              {{
                isZh
                  ? `单 worker 峰值 ${formatBytes(perWorkerPeakMem)} · 不含扫描缓冲与 RSS`
                  : `per-worker peak ${formatBytes(perWorkerPeakMem)} · excludes scan/RSS`
              }}
            </template>
          </dd>
        </div>

        <div class="bench-kpi">
          <dt>
            <span class="swatch swatch-disk" />
            {{ isZh ? '本地盘 / 落盘 (Disk)' : 'Local disk / spill' }}
          </dt>
          <dd class="bench-kpi-val">
            <span>{{ cursorState.inGlobalGap ? '—' : formatBytes(currentFrame.total_disk_bytes) }}</span>
          </dd>
          <dd class="bench-kpi-note">
            {{ isZh ? '当前在盘活跃字节' : 'active bytes on disk' }}
          </dd>
        </div>

        <div class="bench-kpi">
          <dt>
            <span class="swatch swatch-s3" />
            {{ isZh ? 'S3 对象存储读取' : 'S3 / object store' }}
          </dt>
          <dd class="bench-kpi-val">
            <span>
              {{ cursorState.inGlobalGap ? '—' : formatByteRate(currentFrame.total_s3_bytes_per_s) }}
            </span>
          </dd>
          <dd class="bench-kpi-note">
            {{ isZh ? `累计 ${formatBytes(currentFrame.total_s3_bytes_read)}` : `cumul. ${formatBytes(currentFrame.total_s3_bytes_read)}` }}
          </dd>
        </div>

        <div class="bench-kpi">
          <dt>
            <span class="swatch swatch-goose" />
            <template v-if="!cursorState.inGlobalGap && currentFrame.peak_edge_from && currentFrame.peak_edge_to">
              {{
                isZh
                  ? `最大边流量（${currentFrame.peak_edge_from} → ${currentFrame.peak_edge_to}）`
                  : `Peak edge flow (${currentFrame.peak_edge_from} → ${currentFrame.peak_edge_to})`
              }}
            </template>
            <template v-else>
              {{ isZh ? '最大边流量' : 'Peak edge flow' }}
            </template>
          </dt>
          <dd class="bench-kpi-val">
            <span class="accent-num">
              {{ cursorState.inGlobalGap ? '—' : formatByteRate(currentFrame.peak_edge_bytes_per_s) }}
            </span>
          </dd>
          <dd class="bench-kpi-note">
            {{
              isZh
                ? `${currentFrame.cpu_worker_count === 1 ? '单 worker' : `${currentFrame.cpu_worker_count} worker 均值`} CPU ${formatPercent(currentFrame.mean_cpu_busy)}（${trace.header.sample_ms} ms）· 扫描 ${formatByteRate(currentFrame.total_scan_bytes_per_s)}`
                : `${currentFrame.cpu_worker_count === 1 ? '1-worker' : `${currentFrame.cpu_worker_count}-worker mean`} CPU ${formatPercent(currentFrame.mean_cpu_busy)} (${trace.header.sample_ms} ms) · scan ${formatByteRate(currentFrame.total_scan_bytes_per_s)}`
            }}
          </dd>
        </div>
      </dl>

      <!-- Main Body: Top DAG + Bottom Worker Swimlane -->
      <div class="bench-body flow-body">
        <!-- Top Panel: Operator DAG -->
        <div class="flow-panel">
          <div class="panel-hd panel-hd-wrap">
            <h3>
              {{
                isZh
                  ? `算子数据流 DAG（${trace.header.plan.length} 个算子 · ${dagLayout.pipelines.length} 条流水线）`
                  : `Operator Dataflow DAG (${trace.header.plan.length} ops · ${dagLayout.pipelines.length} pipelines)`
              }}
            </h3>
            <div class="bench-legend">
              <span class="legend-item">
                <span class="flow-line-sample active" />
                {{ isZh ? '边宽 = 当前字节吞吐' : 'Edge width = bytes/s' }}
              </span>
              <span class="legend-item">
                <span class="flow-line-sample build" />
                {{ isZh ? '虚线 = Build 侧输入' : 'Dashed = build edge' }}
              </span>
              <span class="legend-item">
                <span class="flow-prog-sample" />
                {{ isZh ? '底条 = 累计进度' : 'Bar = cumulative progress' }}
              </span>
            </div>
          </div>

          <div class="flow-svg-wrap flow-dag-canvas">
            <svg
              class="flow-dag-svg"
              :viewBox="`0 0 ${dagLayout.width} ${dagLayout.height}`"
              role="img"
              :aria-label="isZh ? '算子执行 DAG 图' : 'Query execution operator DAG'"
            >
              <defs>
                <filter :id="nodeShadowId" x="-12%" y="-12%" width="124%" height="136%">
                  <feDropShadow dx="0" dy="1" stdDeviation="1.1" flood-color="#0f172a" flood-opacity="0.07" />
                  <feDropShadow dx="0" dy="4" stdDeviation="4" flood-color="#0f172a" flood-opacity="0.05" />
                </filter>
                <marker
                  :id="arrowIdleId"
                  markerUnits="userSpaceOnUse"
                  markerWidth="6"
                  markerHeight="5.5"
                  refX="5.5"
                  refY="2.75"
                  orient="auto"
                >
                  <path d="M0.5,0.6 L5.5,2.75 L0.5,4.9 z" class="dag-arrow-idle" />
                </marker>
                <marker
                  :id="arrowActiveId"
                  markerUnits="userSpaceOnUse"
                  markerWidth="7"
                  markerHeight="6"
                  refX="6.2"
                  refY="3"
                  orient="auto"
                >
                  <path d="M0.5,0.6 L6.2,3 L0.5,5.4 z" class="dag-arrow-active" />
                </marker>
              </defs>

              <!-- Pipeline group containers -->
              <g class="dag-pipelines">
                <g
                  v-for="p in dagLayout.pipelines"
                  :key="`pipe-${p.pipeline}`"
                  :class="{ 'pipe-active': activePipelines.has(p.pipeline) }"
                >
                  <rect
                    class="dag-pipe-box"
                    :x="p.x"
                    :y="p.y"
                    :width="p.width"
                    :height="p.height"
                    rx="10"
                  />
                  <text class="dag-pipe-label" :x="p.labelX" :y="p.labelY">
                    P{{ p.pipeline }}
                  </text>
                </g>
              </g>

              <!-- Edges (base + dynamic flow stroke) -->
              <g class="dag-edges">
                <g v-for="edge in dagLayout.edges" :key="edge.id">
                  <path
                    class="dag-edge-base"
                    :class="{ 'is-build': edge.isBuildEdge }"
                    :d="edge.path"
                    :marker-end="edgeMetrics(edge).active ? undefined : `url(#${arrowIdleId})`"
                  />
                  <path
                    v-if="edgeMetrics(edge).active"
                    class="dag-edge-flow"
                    :d="edge.path"
                    :stroke-width="edgeMetrics(edge).width"
                    :marker-end="`url(#${arrowActiveId})`"
                  />
                  <path
                    v-if="edgeMetrics(edge).active && edgeMetrics(edge).width >= 3.8"
                    class="dag-edge-pulse"
                    :d="edge.path"
                  />
                </g>
              </g>

              <!-- Operator nodes -->
              <g class="dag-nodes">
                <g
                  v-for="node in dagLayout.nodes"
                  :key="node.id"
                  class="dag-node"
                  :class="{
                    'is-active': Boolean(opState(node.id)?.active) && !cursorState.inGlobalGap,
                    'is-done': isOpCompleted(opState(node.id)),
                    'is-idle': (opState(node.id)?.progress ?? 0) === 0 && !opState(node.id)?.active,
                    'is-selected': selectedOpId === node.id,
                    'is-hovered': hoveredOpId === node.id,
                  }"
                  tabindex="0"
                  role="button"
                  :aria-pressed="selectedOpId === node.id"
                  :aria-label="`${node.id} ${node.kind} ${node.table ?? ''} ${formatPercent(opState(node.id)?.progress ?? 0)}`"
                  @mouseenter="hoveredOpId = node.id"
                  @mouseleave="hoveredOpId = null"
                  @focus="hoveredOpId = node.id"
                  @blur="hoveredOpId = null"
                  @click="toggleSelectOp(node)"
                  @keydown.enter.prevent="toggleSelectOp(node)"
                >
                  <rect
                    class="dag-node-bg"
                    :x="node.x"
                    :y="node.y"
                    :width="node.width"
                    :height="node.height"
                    rx="8"
                    :filter="`url(#${nodeShadowId})`"
                  />

                  <!-- Top row: id + pipeline chip + progress % -->
                  <text class="dag-node-id" :x="node.x + 7" :y="node.y + 13">
                    {{ node.id }}
                  </text>
                  <text class="dag-node-pipe" :x="node.x + 30" :y="node.y + 13">
                    p{{ node.pipeline }}
                  </text>
                  <text
                    class="dag-node-pct"
                    :x="node.x + node.width - 7"
                    :y="node.y + 13"
                    text-anchor="end"
                  >
                    {{ formatPercent(opState(node.id)?.progress ?? 0) }}
                  </text>

                  <!-- Operator title + optional subtitle -->
                  <text
                    class="dag-node-title"
                    :x="node.x + 7"
                    :y="node.subtitle ? node.y + 28 : node.y + 33"
                  >
                    {{ node.title }}
                  </text>
                  <text
                    v-if="node.subtitle"
                    class="dag-node-sub"
                    :x="node.x + 7"
                    :y="node.y + 40"
                  >
                    {{ node.subtitle }}
                  </text>

                  <!-- Instantaneous throughput or status -->
                  <text class="dag-node-rate" :x="node.x + 7" :y="node.y + 52">
                    {{ nodeRateLabel(opState(node.id)) }}
                  </text>

                  <!-- Bottom embedded progress track -->
                  <rect
                    class="dag-prog-track"
                    :x="node.x + 6"
                    :y="node.y + node.height - 6.5"
                    :width="node.width - 12"
                    height="3.5"
                    rx="1.5"
                  />
                  <rect
                    v-if="(opState(node.id)?.progress ?? 0) > 0"
                    class="dag-prog-fill"
                    :x="node.x + 6"
                    :y="node.y + node.height - 6.5"
                    :width="Math.max(2, (node.width - 12) * (opState(node.id)?.progress ?? 0))"
                    height="3.5"
                    rx="1.5"
                  />
                </g>
              </g>
            </svg>
          </div>

          <!-- Operator Inspector Readout Bar (Raw Cumulative + Instantaneous Rates per Worker) -->
          <div v-if="inspectedOp" class="flow-readout">
            <div class="flow-readout-top">
              <span class="readout-id">{{ inspectedOp.op.op }}</span>
              <strong class="flow-readout-kind">{{ inspectedOp.op.kind }}</strong>
              <span v-if="inspectedOp.op.table" class="flow-readout-tag">{{ inspectedOp.op.table }}</span>
              <span class="flow-readout-tag">P{{ inspectedOp.op.pipeline }}</span>
              <span class="flow-readout-mode">
                <template v-if="inspectedOp.mode === 'pinned'">
                  {{ isZh ? '已固定 · 再次点击取消' : 'Pinned · click to unpin' }}
                </template>
                <template v-else-if="inspectedOp.mode === 'hover'">
                  {{ isZh ? '悬停预览 · 点击固定' : 'Hover · click to pin' }}
                </template>
                <template v-else>
                  {{ isZh ? '当前最活跃 · 点击任意算子固定' : 'Most active · click any node to pin' }}
                </template>
              </span>
            </div>

            <div class="flow-readout-metrics">
              <template v-if="inspectedSplitInputs">
                <span v-if="inspectedSplitInputs.probe" class="readout-metric">
                  {{ isZh ? `Probe 输入 (${inspectedSplitInputs.probe.op})` : `Probe in (${inspectedSplitInputs.probe.op})` }}
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : inspectedSplitInputs.probe.bytes_out_per_s) }}</strong>
                  ({{ formatExactInt(inspectedSplitInputs.probe.rows_out) }} {{ isZh ? '行' : 'rows' }}, {{ formatBytes(inspectedSplitInputs.probe.bytes_out) }})
                </span>
                <span
                  v-for="b in inspectedSplitInputs.builds"
                  :key="b.op"
                  class="readout-metric"
                >
                  {{ isZh ? `Build 输入 (${b.op})` : `Build in (${b.op})` }}
                  <strong>{{ formatExactInt(b.rows_out) }}</strong>
                  {{ isZh ? '行' : 'rows' }}
                  ({{ formatBytes(b.bytes_out) }} ·
                  <template v-if="!cursorState.inGlobalGap && b.active && b.bytes_out_per_s !== null">
                    {{ formatByteRate(b.bytes_out_per_s) }}
                  </template>
                  <template v-else-if="isOpCompleted(b)">
                    {{ isZh ? '已完成' : 'done' }}
                  </template>
                  <template v-else>
                    {{ isZh ? '等待中' : 'idle' }}
                  </template>)
                </span>
                <span class="readout-metric">
                  {{ isZh ? '输出' : 'Out' }}
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : inspectedOp.op.bytes_out_per_s) }}</strong>
                  ({{ formatExactInt(inspectedOp.op.rows_out) }} {{ isZh ? '行' : 'rows' }}, {{ formatBytes(inspectedOp.op.bytes_out) }})
                </span>
              </template>
              <template v-else>
                <span class="readout-metric">
                  {{ isZh ? '累计输入' : 'Cumul. in' }}
                  <strong>{{ formatExactInt(inspectedOp.op.rows_in) }}</strong>
                  {{ isZh ? '行' : 'rows' }}
                  ({{ formatBytes(inspectedOp.op.bytes_in) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '累计输出' : 'Cumul. out' }}
                  <strong>{{ formatExactInt(inspectedOp.op.rows_out) }}</strong>
                  {{ isZh ? '行' : 'rows' }}
                  ({{ formatBytes(inspectedOp.op.bytes_out) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '瞬时入速' : 'In rate' }}
                  <strong class="accent-num">{{ formatByteRate(inspectedSingleInputRates.bytesInPerS) }}</strong>
                  ({{ formatRowRate(inspectedSingleInputRates.rowsInPerS) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '瞬时出速' : 'Out rate' }}
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : inspectedOp.op.bytes_out_per_s) }}</strong>
                  ({{ formatRowRate(cursorState.inGlobalGap ? null : inspectedOp.op.rows_out_per_s) }})
                </span>
              </template>
            </div>

            <div class="flow-worker-chips">
              <div
                v-for="w in trace.header.workers"
                :key="w"
                class="flow-worker-chip"
              >
                <span class="flow-w-name">{{ w }}</span>
                <template v-if="!cursorState.inGlobalGap && inspectedOp.op.by_worker[w]">
                  <span class="flow-w-dir">{{ isZh ? '输出' : 'out' }}</span>
                  <span>{{ formatCompactRows(inspectedOp.op.by_worker[w]!.rows_out) }} {{ isZh ? '行' : 'rows' }}</span>
                  <span class="flow-w-sep">·</span>
                  <strong class="flow-w-rate">
                    {{
                      inspectedOp.op.by_worker[w]!.after_gap
                        ? (isZh ? '缺口' : 'gap')
                        : formatByteRate(inspectedOp.op.by_worker[w]!.bytes_out_per_s)
                    }}
                  </strong>
                </template>
                <template v-else>
                  <span class="flow-w-gap">{{ isZh ? '无样本' : 'gap' }}</span>
                </template>
              </div>
            </div>
          </div>
        </div>

        <!-- Bottom Panel: Worker Storage-Tier Swimlane -->
        <div class="flow-panel">
          <div class="panel-hd panel-hd-wrap">
            <h3>
              {{ isZh ? 'Worker 存储层泳道（拖动或点击以定位时间轴）' : 'Worker Storage-Tier Swimlane (click or drag to scrub)' }}
            </h3>
            <div class="bench-legend">
              <span class="legend-item">
                <span class="swatch swatch-mem" />
                {{ isZh ? '内存（pool）' : 'Memory (pool)' }}
              </span>
              <span class="legend-item">
                <span class="swatch swatch-disk" />
                {{ isZh ? '本地盘 / 落盘' : 'Local disk' }}
              </span>
              <span class="legend-item">
                <span class="swatch swatch-s3" />
                {{ isZh ? 'S3 读取' : 'S3 read' }}
              </span>
              <span class="legend-item">
                <span class="swatch swatch-gap" />
                {{ isZh ? '采样缺口' : 'Sample gap' }}
              </span>
              <span class="legend-item flow-legend-scale">
                {{
                  isZh
                    ? `纵轴 0 – ${formatBytes(workerByteScale)}/worker · 透明度 = CPU 忙度`
                    : `Scale 0 – ${formatBytes(workerByteScale)}/worker · opacity = CPU busy`
                }}
              </span>
            </div>
          </div>

          <div class="flow-svg-wrap flow-swimlane-wrap">
            <svg
              ref="swimlaneSvgRef"
              class="flow-swimlane-svg"
              :viewBox="`0 0 ${SWIM_W} ${swimHeight}`"
              role="application"
              :aria-label="isZh ? 'Worker 存储层时间轴泳道' : 'Worker storage-tier timeline swimlane'"
              @pointerdown="onSwimPointerDown"
              @pointermove="onSwimPointerMove"
              @pointerup="onSwimPointerUp"
              @pointercancel="onSwimPointerUp"
            >
              <defs>
                <pattern
                  :id="gapPatternId"
                  patternUnits="userSpaceOnUse"
                  width="8"
                  height="8"
                  patternTransform="rotate(45)"
                >
                  <rect width="8" height="8" class="gap-pattern-bg" />
                  <line x1="0" y1="0" x2="0" y2="8" class="gap-pattern-stripe" stroke-width="2.2" />
                </pattern>
              </defs>

              <!-- Time axis ticks & vertical gridlines -->
              <g class="swim-grid">
                <template v-for="t in timeTicks" :key="`tick-${t}`">
                  <line
                    class="grid-line"
                    :x1="xForTime(t)"
                    :y1="SWIM_PAD_T - 4"
                    :x2="xForTime(t)"
                    :y2="swimHeight - SWIM_PAD_B"
                  />
                  <text
                    class="axis-label"
                    :x="xForTime(t)"
                    :y="13"
                    text-anchor="middle"
                  >
                    {{ formatTimeMs(t) }}
                  </text>
                </template>
              </g>

              <!-- Worker Lanes -->
              <g v-for="lane in workerLanes" :key="lane.worker" class="swim-lane">
                <!-- Left worker label -->
                <text
                  class="swim-worker-label"
                  :x="SWIM_PAD_L - 10"
                  :y="lane.y + lane.h / 2 + 4"
                  text-anchor="end"
                >
                  {{ lane.worker }}
                </text>

                <!-- Lane backdrop -->
                <rect
                  class="swim-lane-bg"
                  :x="SWIM_PAD_L"
                  :y="lane.y"
                  :width="SWIM_PLOT_W"
                  :height="lane.h"
                  rx="3"
                />

                <!-- 50% horizontal guide -->
                <line
                  class="swim-mid-guide"
                  :x1="SWIM_PAD_L"
                  :y1="lane.y + lane.h / 2"
                  :x2="SWIM_PAD_L + SWIM_PLOT_W"
                  :y2="lane.y + lane.h / 2"
                />

                <!-- Hatched missing-sample gaps (ScopeView Principle 6: never interpolate) -->
                <rect
                  v-for="g in lane.gapRects"
                  :key="g.key"
                  :x="g.x"
                  :y="lane.y + 1"
                  :width="g.w"
                  :height="lane.h - 2"
                  :fill="`url(#${gapPatternId})`"
                  class="swim-gap-rect"
                >
                  <title>
                    {{ isZh ? '采样缺口' : 'Sample gap' }}: {{ formatTimeMs(g.gap.startMs) }} – {{ formatTimeMs(g.gap.endMs) }}
                  </title>
                </rect>

                <!-- Stacked storage-tier blocks (Memory -> Disk -> S3) -->
                <g v-for="b in lane.buckets" :key="b.key">
                  <rect
                    v-if="b.memH > 0"
                    class="tier-mem"
                    :x="b.x"
                    :y="b.memY"
                    :width="b.w"
                    :height="b.memH"
                    :fill-opacity="b.opacity"
                  />
                  <rect
                    v-if="b.diskH > 0"
                    class="tier-disk"
                    :x="b.x"
                    :y="b.diskY"
                    :width="b.w"
                    :height="b.diskH"
                    :fill-opacity="b.opacity"
                  />
                  <rect
                    v-if="b.s3H > 0"
                    class="tier-s3"
                    :x="b.x"
                    :y="b.s3Y"
                    :width="b.w"
                    :height="b.s3H"
                    :fill-opacity="b.opacity"
                  />
                  <line
                    v-if="b.hasData"
                    :x1="b.x"
                    :y1="b.capY"
                    :x2="b.x + b.w"
                    :y2="b.capY"
                    :stroke="b.capColor"
                    stroke-width="1.5"
                    stroke-opacity="0.95"
                  />
                </g>

                <!-- Right-side live worker readout at playhead -->
                <text
                  class="swim-worker-val"
                  :x="SWIM_PAD_L + SWIM_PLOT_W + 10"
                  :y="lane.y + lane.h / 2 + 4"
                >
                  <title v-if="lane.sample && (lane.sample.prefetch_bytes ?? 0) > 0">
                    {{
                      isZh
                        ? `内存预留 ${formatBytes(lane.sample.mem_bytes)} · 预取 ${formatBytes(lane.sample.prefetch_bytes ?? 0)} · CPU ${formatPercent(lane.sample.cpu_busy)}`
                        : `Pool reserved ${formatBytes(lane.sample.mem_bytes)} · prefetch ${formatBytes(lane.sample.prefetch_bytes ?? 0)} · CPU ${formatPercent(lane.sample.cpu_busy)}`
                    }}
                  </title>
                  <template v-if="lane.inGap">
                    {{ isZh ? '采样缺口' : 'sample gap' }}
                  </template>
                  <template v-else-if="lane.sample">
                    {{ formatBytes(lane.totalBytes) }} · {{ formatPercent(lane.sample.cpu_busy) }} CPU
                  </template>
                  <template v-else>—</template>
                </text>
              </g>

              <!-- Synchronized Playhead Scrubber -->
              <g class="swim-playhead" pointer-events="none">
                <line
                  class="playhead-line"
                  :x1="playheadX"
                  :y1="SWIM_PAD_T - 5"
                  :x2="playheadX"
                  :y2="swimHeight - SWIM_PAD_B + 2"
                />
                <polygon
                  class="playhead-head"
                  :points="`${playheadX - 5.5},${SWIM_PAD_T - 12} ${playheadX + 5.5},${SWIM_PAD_T - 12} ${playheadX},${SWIM_PAD_T - 4}`"
                />
              </g>
            </svg>
          </div>
        </div>
      </div>

      <!-- Footer -->
      <footer class="bench-foot">
        <p class="bench-method">
          <template v-if="isZh">
            格式 <code>goose-flow-v0</code>：累计计数保留原值，瞬时速率在浏览器端由相邻样本计算；查询中途采样为无锁非原子快照（单输入算子瞬时入速以上游出速为界，查询结束时总行数与总字节数严格守恒）。超过 <code>1.5 × sample_ms</code> 的采样空窗以斜线缺口渲染，不做插值。支持拖放或点击「加载 .jsonl」导入任意采样文件。
          </template>
          <template v-else>
            Format <code>goose-flow-v0</code>: raw cumulative counters stay intact and instantaneous rates are derived client-side from adjacent samples. Mid-frame ticks are lock-free non-atomic snapshots (single-input rates are bounded by upstream output; end-of-query totals conserve rows and bytes exactly). Intervals wider than <code>1.5 × sample_ms</code> render as hatched gaps without interpolation. Drop or load any local <code>.jsonl</code> trace to inspect runs.
          </template>
        </p>
      </footer>
    </template>
  </section>
</template>
