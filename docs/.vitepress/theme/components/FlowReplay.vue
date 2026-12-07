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
  formatOperatorLabel,
  layoutOperatorDag,
  type DagLayoutResult,
  type PositionedEdge,
  type PositionedNode,
} from '../../flow/dagLayout'
import {
  computeEdgeFlowSpeed,
  FLOW_DASH_PERIOD,
  interpolateFrame,
  type InterpolatedFlowFrame,
  type InterpolatedOperatorState,
} from '../../flow/interpolate'
import {
  formatByteRate,
  formatBytes,
  formatCompactRows,
  formatExactInt,
  formatPercent,
  formatRowRate,
  formatTimeMs,
  parseFlowJsonl,
  resolveOperatorInputRates,
  resolveTimeCursor,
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
const arrowCalloutId = `${svgUid}-arrow-callout`
const gapPatternId = `${svgUid}-gap-hatch`
const inlineGapPatternId = `${svgUid}-inline-gap-hatch`
const nodeShadowId = `${svgUid}-node-shadow`

const REAL_Q1_HASH = 'c408818053fac6b2'
const REAL_Q9_HASH = '8175b3ed4b294be0'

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

const playheadMs = ref<number>(0)
const isPlaying = ref<boolean>(false)
const speed = ref<number>(1)
const selectedOpId = ref<string | null>(null)
const hoveredOpId = ref<string | null>(null)
const prefersReducedMotion = ref<boolean>(false)

const fileInputRef = ref<HTMLInputElement | null>(null)
const swimlaneSvgRef = ref<SVGSVGElement | null>(null)
const inlineTimelineSvgRef = ref<SVGSVGElement | null>(null)
const isScrubbing = ref<boolean>(false)
const scrubTarget = ref<'swim' | 'inline'>('swim')

// Per-edge accumulated dash phases (in SVG units, modulo FLOW_DASH_PERIOD).
// Accumulated continuously inside the RAF loop so smooth rate changes never
// reset or jitter dash positions.
const edgeFlowPhases: Record<string, number> = {}
const flowPhaseTick = ref<number>(0)

let rafId: number | null = null
let lastRafTs = 0
let reducedMotionAccumMs = 0
let reducedMotionMql: MediaQueryList | null = null

function onReducedMotionChange(event: MediaQueryListEvent) {
  prefersReducedMotion.value = event.matches
  reducedMotionAccumMs = 0
}

function resetEdgeFlowPhases() {
  for (const key of Object.keys(edgeFlowPhases)) {
    delete edgeFlowPhases[key]
  }
  flowPhaseTick.value++
}

function stopPlayback() {
  isPlaying.value = false
  reducedMotionAccumMs = 0
  if (rafId !== null && typeof cancelAnimationFrame !== 'undefined') {
    cancelAnimationFrame(rafId)
    rafId = null
  }
}

function advanceEdgeFlowPhases(dtWallMs: number) {
  if (prefersReducedMotion.value || !trace.value) return
  const frame = currentFrame.value
  if (!frame || frame.inGlobalGap) return
  const dtSec = dtWallMs / 1000
  if (dtSec <= 0) return
  const speedScale = Math.sqrt(speed.value)
  let moved = false
  for (const edge of dagLayout.value.edges) {
    const src = frame.operators[edge.from]
    if (!src || src.has_gap || !src.active) continue
    const velocity = computeEdgeFlowSpeed(
      src.bytes_out_per_s,
      src.rows_out_per_s,
      trace.value.maxEdgeBytesPerS,
      trace.value.maxEdgeRowsPerS,
    )
    if (velocity > 0) {
      const prev = edgeFlowPhases[edge.id] ?? 0
      edgeFlowPhases[edge.id] = (prev + velocity * speedScale * dtSec) % FLOW_DASH_PERIOD
      moved = true
    }
  }
  if (moved) {
    flowPhaseTick.value++
  }
}

function tickPlayback(now: number) {
  if (!isPlaying.value || !trace.value) {
    rafId = null
    return
  }
  const dtWall = lastRafTs > 0 ? Math.min(80, Math.max(0, now - lastRafTs)) : 16.667
  lastRafTs = now

  if (prefersReducedMotion.value) {
    // Reduced motion: step cleanly frame-to-frame without sub-frame interpolation or dash motion.
    reducedMotionAccumMs += dtWall * speed.value
    const stepMs = trace.value.header.sample_ms
    if (reducedMotionAccumMs >= stepMs) {
      const steps = Math.floor(reducedMotionAccumMs / stepMs)
      reducedMotionAccumMs -= steps * stepMs
      const curIdx = cursorState.value.frameIndex
      const nextIdx = Math.min(trace.value.timestamps.length - 1, curIdx + steps)
      playheadMs.value = trace.value.timestamps[nextIdx] ?? trace.value.maxT
      if (nextIdx >= trace.value.timestamps.length - 1 || playheadMs.value >= trace.value.maxT) {
        playheadMs.value = trace.value.maxT
        stopPlayback()
        return
      }
    }
    rafId = requestAnimationFrame(tickPlayback)
    return
  }

  const nextT = playheadMs.value + dtWall * speed.value
  if (nextT >= trace.value.maxT) {
    playheadMs.value = trace.value.maxT
    stopPlayback()
    return
  }
  playheadMs.value = nextT
  advanceEdgeFlowPhases(dtWall)
  rafId = requestAnimationFrame(tickPlayback)
}

function togglePlay() {
  if (!trace.value) return
  if (isPlaying.value) {
    stopPlayback()
    return
  }
  if (playheadMs.value >= trace.value.maxT) {
    playheadMs.value = trace.value.minT
    resetEdgeFlowPhases()
  }
  isPlaying.value = true
  lastRafTs = 0
  reducedMotionAccumMs = 0
  rafId = requestAnimationFrame(tickPlayback)
}

function stepBy(deltaSteps: number) {
  if (!trace.value) return
  stopPlayback()
  const stepMs = trace.value.header.sample_ms
  if (prefersReducedMotion.value && !cursorState.value.inGlobalGap && trace.value.timestamps.length > 0) {
    const curIdx = cursorState.value.frameIndex
    const nextIdx = Math.max(0, Math.min(trace.value.timestamps.length - 1, curIdx + deltaSteps))
    playheadMs.value = trace.value.timestamps[nextIdx]
    return
  }
  const target = Math.max(
    trace.value.minT,
    Math.min(trace.value.maxT, playheadMs.value + deltaSteps * stepMs),
  )
  playheadMs.value = target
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
  resetEdgeFlowPhases()
  trace.value = parsed
  activeSource.value = source
  selectedOpId.value = null
  hoveredOpId.value = null
  loadError.value = ''
  if (typeof explicitT === 'number' && Number.isFinite(explicitT)) {
    playheadMs.value = Math.max(parsed.minT, Math.min(parsed.maxT, explicitT))
  } else {
    playheadMs.value = defaultStartTime(parsed, source === 'custom' ? undefined : source)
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
    if (typeof window.matchMedia === 'function') {
      reducedMotionMql = window.matchMedia('(prefers-reduced-motion: reduce)')
      prefersReducedMotion.value = reducedMotionMql.matches
      reducedMotionMql.addEventListener('change', onReducedMotionChange)
    }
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
  if (reducedMotionMql) {
    reducedMotionMql.removeEventListener('change', onReducedMotionChange)
    reducedMotionMql = null
  }
})

// ============================================================================
// Derived frame, DAG layout, editorial takeaway, and operator inspector state
// ============================================================================

const cursorState = computed(() => {
  if (!trace.value) return { frameIndex: 0, inGlobalGap: false, gap: null as SampleGap | null }
  return resolveTimeCursor(trace.value, playheadMs.value)
})

const currentFrame = computed<InterpolatedFlowFrame | null>(() => {
  if (!trace.value || trace.value.frames.length === 0) return null
  if (prefersReducedMotion.value) {
    const cursor = cursorState.value
    const discrete = trace.value.frames[cursor.frameIndex]
    if (!discrete) return null
    const operators: Record<string, InterpolatedOperatorState> = {}
    for (const [id, op] of Object.entries(discrete.operators)) {
      operators[id] = {
        ...op,
        activity: !cursor.inGlobalGap && op.active ? 1 : 0,
      }
    }
    return {
      ...discrete,
      nextIndex: discrete.index,
      alpha: 0,
      inGlobalGap: cursor.inGlobalGap,
      gap: cursor.gap,
      operators,
    }
  }
  return interpolateFrame(trace.value, playheadMs.value)
})

const displayTimeMs = computed<number>(() => {
  if (!trace.value) return 0
  if (prefersReducedMotion.value && currentFrame.value) {
    return currentFrame.value.t_ms
  }
  return playheadMs.value
})

const maxTimeMinWidth = computed<string>(() => {
  const maxStr = trace.value ? formatTimeMs(trace.value.maxT) : '10,000 ms'
  return `${Math.max(maxStr.length, 6)}ch`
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

const hasActivePipeline = computed(() => activePipelines.value.size > 0)

function opState(opId: string): InterpolatedOperatorState | null {
  return currentFrame.value?.operators[opId] ?? null
}

function isOpCompleted(op: OperatorAggregateAtTime | null): boolean {
  if (!op) return false
  return op.progress >= 0.999 && !op.active
}

function opStatusText(op: OperatorAggregateAtTime | null): string {
  if (!op) return ''
  if (cursorState.value.inGlobalGap || op.has_gap) return isZh.value ? '采样缺口' : 'sample gap'
  if (op.active) return isZh.value ? '活跃' : 'active'
  if (isOpCompleted(op)) return isZh.value ? '已完成' : 'done'
  if (op.progress > 0) return isZh.value ? '进行中' : 'in progress'
  return isZh.value ? '等待中' : 'waiting'
}

const headerQueryLabel = computed(() => {
  if (customFileName.value) return customFileName.value
  if (trace.value?.header.query) return trace.value.header.query
  if (activeSource.value !== 'custom') return PRESETS[activeSource.value].queryLabel
  if (trace.value?.header.queryHash) return `query ${trace.value.header.queryHash.slice(0, 8)}`
  return 'query'
})

const hasDiskActivity = computed(() => (trace.value?.maxDiskBytes ?? 0) > 0)
const hasS3Activity = computed(() => (trace.value?.maxS3Bytes ?? 0) > 0)
const kpiCount = computed(() => 2 + (hasDiskActivity.value ? 1 : 0) + (hasS3Activity.value ? 1 : 0))

const isRealQ9 = computed(
  () =>
    trace.value?.header.queryHash === REAL_Q9_HASH ||
    (activeSource.value === 'q9' && trace.value?.header.synthetic === false),
)

const isRealQ1 = computed(
  () =>
    trace.value?.header.queryHash === REAL_Q1_HASH ||
    (activeSource.value === 'q1' && trace.value?.header.synthetic === false),
)

function opLabelById(opId: string): string {
  const planNode = trace.value?.header.plan.find((n) => n.id === opId)
  if (!planNode) return opId
  return formatOperatorLabel(planNode.kind, planNode.table)
}

const peakEdgeLabel = computed<string>(() => {
  const f = currentFrame.value
  if (!f || cursorState.value.inGlobalGap || !f.peak_edge_from || !f.peak_edge_to) return ''
  return `${opLabelById(f.peak_edge_from)} → ${opLabelById(f.peak_edge_to)}`
})

function incomingProbeOp(opId: string): OperatorAggregateAtTime | null {
  if (!trace.value || !currentFrame.value) return null
  const planNode = trace.value.header.plan.find((n) => n.id === opId)
  if (!planNode || planNode.children.length === 0) return null
  if (planNode.children.length === 1) {
    return currentFrame.value.operators[planNode.children[0]] ?? null
  }
  const op = currentFrame.value.operators[opId]
  if (!op) return null
  const split = splitInputsForOp(op)
  if (split?.probe) return split.probe
  return currentFrame.value.operators[planNode.children[0]] ?? null
}

const headlineTakeaway = computed<string>(() => {
  if (!trace.value || !currentFrame.value) return ''
  if (cursorState.value.inGlobalGap) {
    return isZh.value
      ? '采样缺口 — 瞬时速率暂停，不做插值。'
      : 'Sample gap — instantaneous rates paused without interpolation.'
  }
  const f = currentFrame.value
  if (isRealQ9.value && f.peak_edge_from === 'n9' && f.peak_edge_to === 'n10') {
    const probeIn = incomingProbeOp('n9')
    const inBytesPerS = probeIn?.bytes_out_per_s ?? f.operators.n8?.bytes_out_per_s ?? null
    const peakBytesPerS = f.operators.n9?.bytes_out_per_s ?? null
    const startRate = formatByteRate(inBytesPerS)
    const peakRate = formatByteRate(peakBytesPerS)
    const endRate = formatByteRate(f.operators.n11?.bytes_out_per_s ?? null)
    const mult =
      inBytesPerS !== null && inBytesPerS > 0 && peakBytesPerS !== null && peakBytesPerS > 0
        ? Math.round(peakBytesPerS / inBytesPerS)
        : 0
    const multEn = mult >= 2 ? ` (~${mult}×)` : ''
    const multZh = mult >= 2 ? `（约 ${mult}×）` : ''
    return isZh.value
      ? `关联 lineitem 使数据流从 ${startRate} 扩增到 ${peakRate}${multZh}，Project 投影后收窄到 ${endRate}。`
      : `Joining lineitem expands flow from ${startRate} to ${peakRate}${multEn}; Project shrinks it to ${endRate}.`
  }
  if (isRealQ1.value && f.peak_edge_from === 'n0' && f.peak_edge_to === 'n1') {
    const scanRate = formatByteRate(f.operators.n0?.bytes_out_per_s ?? null)
    return isZh.value
      ? `ParquetScan 以 ${scanRate} 解码，HashAgg 全部吞并归约。`
      : `ParquetScan decodes at ${scanRate} and HashAgg absorbs it all.`
  }
  if (f.peak_edge_from && f.peak_edge_to && f.peak_edge_bytes_per_s > 0) {
    const rate = formatByteRate(f.peak_edge_bytes_per_s)
    const edgeName = peakEdgeLabel.value || `${f.peak_edge_from} → ${f.peak_edge_to}`
    return isZh.value
      ? `峰值流速 ${rate}（${edgeName}）。`
      : `Peak flow ${rate} on ${edgeName}.`
  }
  const ops = Object.values(f.operators)
  if (ops.length > 0 && ops.every((o) => o.progress >= 0.999)) {
    return isZh.value ? '查询执行完毕 — 所有算子已收尾。' : 'Query complete — all operators finished.'
  }
  return isZh.value ? '等待算子数据流启动。' : 'Waiting for active operator dataflow.'
})

function effectiveSingleInputRates(op: OperatorAggregateAtTime): {
  bytesInPerS: number | null
  rowsInPerS: number | null
} {
  if (!trace.value || !currentFrame.value || cursorState.value.inGlobalGap) {
    return { bytesInPerS: null, rowsInPerS: null }
  }
  return resolveOperatorInputRates(op, trace.value.header.plan, currentFrame.value)
}

function splitInputsForOp(op: OperatorAggregateAtTime): {
  probe: OperatorAggregateAtTime | null
  builds: OperatorAggregateAtTime[]
} | null {
  if (!trace.value || !currentFrame.value) return null
  const planNode = trace.value.header.plan.find((n) => n.id === op.op)
  if (!planNode || planNode.children.length < 2) return null

  const childOps = planNode.children
    .map((id) => currentFrame.value!.operators[id])
    .filter((c): c is OperatorAggregateAtTime => Boolean(c))
  if (childOps.length < 2) return null

  const probe: OperatorAggregateAtTime | null =
    childOps.find((c) => c.pipeline === op.pipeline && !c.kind.toLowerCase().includes('build')) ??
    childOps.find((c) => !c.kind.toLowerCase().includes('build')) ??
    childOps[0]
  const builds = childOps.filter((c) => c.op !== probe?.op)
  if (builds.length === 0) return null
  return { probe, builds }
}

const frameActivePeak = computed(() => {
  const f = currentFrame.value
  if (!f || cursorState.value.inGlobalGap) {
    return { bytesPerS: 0, rowsPerS: 0 }
  }
  let maxRows = 0
  if (trace.value) {
    for (const dst of trace.value.header.plan) {
      for (const srcId of dst.children) {
        const r = f.operators[srcId]?.rows_out_per_s ?? 0
        if (r > maxRows) maxRows = r
      }
    }
  }
  return {
    bytesPerS: f.peak_edge_bytes_per_s,
    rowsPerS: maxRows,
  }
})

function edgeMetrics(edge: PositionedEdge) {
  const src = opState(edge.from)
  const inGap = cursorState.value.inGlobalGap || Boolean(src?.has_gap)
  const bytesPerS = inGap ? null : (src?.bytes_out_per_s ?? null)
  const rowsPerS = inGap ? null : (src?.rows_out_per_s ?? null)
  const activity = inGap ? 0 : (src?.activity ?? 0)
  const active =
    !inGap &&
    activity > 0.01 &&
    ((bytesPerS !== null && bytesPerS > 0) || (rowsPerS !== null && rowsPerS > 0))
  const width =
    active && trace.value
      ? computeEdgeStrokeWidth(
          bytesPerS,
          rowsPerS,
          trace.value.maxEdgeBytesPerS,
          trace.value.maxEdgeRowsPerS,
          frameActivePeak.value,
        )
      : 1.5
  const isPeak =
    active &&
    currentFrame.value?.peak_edge_from === edge.from &&
    currentFrame.value?.peak_edge_to === edge.to
  const flowSpeed =
    active && trace.value
      ? computeEdgeFlowSpeed(
          bytesPerS,
          rowsPerS,
          trace.value.maxEdgeBytesPerS,
          trace.value.maxEdgeRowsPerS,
        )
      : 0
  let rateLabel = ''
  if (active) {
    if (bytesPerS !== null && bytesPerS >= 1000) {
      rateLabel = formatByteRate(bytesPerS)
    } else if (rowsPerS !== null && rowsPerS >= 1) {
      rateLabel = formatRowRate(rowsPerS)
    }
  }
  return { active, activity, width, bytesPerS, rowsPerS, isPeak, rateLabel, flowSpeed }
}

function edgeDashArray(width: number): string {
  const dash = width >= 6 ? 6.5 : 5
  const gap = FLOW_DASH_PERIOD - dash
  return `${dash} ${gap}`
}

function edgeDashOffset(edgeId: string): number {
  // Touch flowPhaseTick so Vue updates stroke-dashoffset in lockstep with RAF.
  void flowPhaseTick.value
  return -(edgeFlowPhases[edgeId] ?? 0)
}

const renderedEdges = computed(() =>
  dagLayout.value.edges.map((edge) => {
    const metrics = edgeMetrics(edge)
    const labelY =
      edge.orientation === 'horizontal'
        ? edge.midY - (metrics.active ? Math.max(13.5, metrics.width / 2 + 9) : 13.5)
        : edge.labelY
    return {
      edge,
      metrics,
      labelY,
      dashArray: edgeDashArray(metrics.width),
      streamWidth: Math.max(1.15, Math.min(2.6, metrics.width * 0.24)).toFixed(2),
    }
  }),
)

function edgeTooltipText(edge: PositionedEdge): string {
  const m = edgeMetrics(edge)
  const kindText = edge.isBuildEdge
    ? isZh.value
      ? 'Build 侧输入（虚线）'
      : 'build input (dashed)'
    : isZh.value
      ? '主数据流边'
      : 'dataflow edge'
  if (m.active) {
    return `${edge.from} → ${edge.to} · ${kindText} · ${formatByteRate(m.bytesPerS)} (${formatRowRate(m.rowsPerS)})`
  }
  return `${edge.from} → ${edge.to} · ${kindText}`
}

function nodeTooltipText(node: PositionedNode): string {
  const op = opState(node.id)
  if (!op) return `${node.id} · P${node.pipeline} · ${node.kind}`
  const pct = formatPercent(op.progress)
  const status = opStatusText(op)
  const split = splitInputsForOp(op)
  const progressCue = isZh.value ? '底条 = 累计进度' : 'bar = cumulative progress'
  if (split) {
    const probeText = split.probe
      ? `Probe ${formatByteRate(cursorState.value.inGlobalGap ? null : split.probe.bytes_out_per_s)}`
      : ''
    const buildText = split.builds
      .map((b) => `Build(${b.op}) ${formatBytes(b.bytes_out)}`)
      .join(', ')
    const outText = `Out ${formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)}`
    return `${node.id} · P${node.pipeline} · ${pct} · ${status} · ${probeText} · ${buildText} · ${outText} (${progressCue})`
  }
  const singleIn = effectiveSingleInputRates(op)
  const inText = `In ${formatByteRate(singleIn.bytesInPerS)}`
  const outText = `Out ${formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)}`
  return `${node.id} · P${node.pipeline} · ${pct} · ${status} · ${inText} · ${outText} (${progressCue})`
}

const heroCallout = computed<{
  edge: PositionedEdge
  tipY: number
  pillX: number
  pillY: number
  pillW: number
  label: string
  opacity: number
} | null>(() => {
  if (!trace.value || !currentFrame.value || cursorState.value.inGlobalGap) return null
  const f = currentFrame.value
  if (!f.peak_edge_from || !f.peak_edge_to || f.peak_edge_bytes_per_s <= 0) return null
  const edge = dagLayout.value.edges.find((e) => e.from === f.peak_edge_from && e.to === f.peak_edge_to)
  if (!edge || edge.orientation !== 'horizontal') return null

  const cardBottom = edge.midY + dagLayout.value.nodeHeight / 2
  // Ensure space directly underneath this horizontal edge is unobstructed by lower nodes.
  const blockedBelow = dagLayout.value.nodes.some(
    (n) => n.y >= cardBottom - 2 && n.x < edge.midX + 60 && n.x + n.width > edge.midX - 60,
  )
  if (blockedBelow) return null

  const m = edgeMetrics(edge)
  if (!m.active || m.activity <= 0.04) return null
  const rateText = formatByteRate(f.peak_edge_bytes_per_s)
  let label = isZh.value ? `峰值 · ${rateText}` : `Peak · ${rateText}`
  const probeIn = incomingProbeOp(edge.from)
  const baseRate = probeIn?.bytes_out_per_s ?? 0
  if (baseRate > 0) {
    const mult = Math.round(f.peak_edge_bytes_per_s / baseRate)
    if (mult >= 2) {
      label = isZh.value ? `峰值 · ${rateText} (${mult}×)` : `Peak · ${rateText} (${mult}×)`
    }
  }
  const pillW = Math.max(96, Math.round(label.length * 6.4 + 20))
  const halfW = pillW / 2
  const pillX = Math.max(halfW + 8, Math.min(dagLayout.value.width - halfW - 8, edge.midX))
  const pillY = cardBottom + 21
  const tipY = edge.midY + m.width / 2 + 4
  return { edge, tipY, pillX, pillY, pillW, label, opacity: m.activity }
})

// Click-to-open operator detail drawer (hidden by default until a node is clicked)
const selectedOp = computed<OperatorAggregateAtTime | null>(() => {
  if (!currentFrame.value || !selectedOpId.value) return null
  return currentFrame.value.operators[selectedOpId.value] ?? null
})

const selectedSplitInputs = computed(() => {
  if (!selectedOp.value) return null
  return splitInputsForOp(selectedOp.value)
})

const selectedSingleInputRates = computed(() => {
  if (!selectedOp.value) return { bytesInPerS: null as number | null, rowsInPerS: null as number | null }
  return effectiveSingleInputRates(selectedOp.value)
})

// Lightweight hover tooltip (floating over canvas, no layout shift)
const hoveredNodeData = computed<{
  node: PositionedNode
  op: OperatorAggregateAtTime
  leftPct: number
  topPct: number
  placeBelow: boolean
  summary: string
} | null>(() => {
  if (!hoveredOpId.value || !currentFrame.value) return null
  const node = dagLayout.value.nodes.find((n) => n.id === hoveredOpId.value)
  const op = currentFrame.value.operators[hoveredOpId.value]
  if (!node || !op) return null

  const rawLeft = ((node.x + node.width / 2) / dagLayout.value.width) * 100
  const leftPct = Math.max(12, Math.min(88, rawLeft))
  const placeBelow = node.row === 0 && dagLayout.value.height > 180
  const topPct = placeBelow
    ? ((node.y + node.height + 6) / dagLayout.value.height) * 100
    : ((node.y - 6) / dagLayout.value.height) * 100

  const split = splitInputsForOp(op)
  let summary = ''
  if (split) {
    const probeR = split.probe
      ? formatByteRate(cursorState.value.inGlobalGap ? null : split.probe.bytes_out_per_s)
      : '—'
    const outR = formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)
    summary = isZh.value ? `Probe ${probeR} → 输出 ${outR}` : `Probe ${probeR} → Out ${outR}`
  } else {
    const singleIn = effectiveSingleInputRates(op)
    const inR = formatByteRate(singleIn.bytesInPerS)
    const outR = formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)
    summary = isZh.value ? `入 ${inR} · 出 ${outR}` : `In ${inR} · Out ${outR}`
  }

  return { node, op, leftPct, topPct, placeBelow, summary }
})

function toggleSelectOp(node: PositionedNode) {
  selectedOpId.value = selectedOpId.value === node.id ? null : node.id
}

function closeSelectedOp() {
  selectedOpId.value = null
}

// ============================================================================
// Worker Storage-Tier Timeline (Inline Single-Worker Scrubber + Multi-Worker Swimlane)
// ============================================================================

const SWIM_W = 1140
const SWIM_PAD_L = 56
const SWIM_PAD_R = 148
const SWIM_PAD_T = 34
const SWIM_PAD_B = 14
const SWIM_PLOT_W = SWIM_W - SWIM_PAD_L - SWIM_PAD_R

const INLINE_W = 280
const INLINE_H = 46
const INLINE_PAD_L = 6
const INLINE_PAD_R = 6
const INLINE_PAD_T = 15
const INLINE_PAD_B = 3
const INLINE_PLOT_W = INLINE_W - INLINE_PAD_L - INLINE_PAD_R
const INLINE_BAR_H = INLINE_H - INLINE_PAD_T - INLINE_PAD_B

const workerCount = computed(() => trace.value?.header.workers.length ?? 0)
const isSingleWorker = computed(() => workerCount.value === 1)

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

const timeDomainStart = computed(() => trace.value?.minT ?? 0)

const timeDomainEnd = computed(() => {
  if (!trace.value) return 1000
  return trace.value.durationMs > 0
    ? trace.value.maxT
    : trace.value.minT + trace.value.header.sample_ms
})

const playheadFrac = computed(() => {
  if (!trace.value || trace.value.durationMs <= 0) return 0
  return Math.max(0, Math.min(1, (displayTimeMs.value - trace.value.minT) / trace.value.durationMs))
})

function mapTimeToX(tMs: number, padL: number, plotW: number): number {
  const span = Math.max(1, timeDomainEnd.value - timeDomainStart.value)
  const clamped = Math.max(timeDomainStart.value, Math.min(timeDomainEnd.value, tMs))
  return padL + ((clamped - timeDomainStart.value) / span) * plotW
}

function xForTime(tMs: number): number {
  return mapTimeToX(tMs, SWIM_PAD_L, SWIM_PLOT_W)
}

function inlineXForTime(tMs: number): number {
  return mapTimeToX(tMs, INLINE_PAD_L, INLINE_PLOT_W)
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

function computeTimeTicks(targetTicks: number, endSnapFactor = 0.45): number[] {
  if (!trace.value) return []
  const start = trace.value.minT
  const end = trace.value.maxT
  const span = end - start
  if (span <= 0) return [start]
  const rawStep = span / targetTicks
  const niceSteps = [100, 200, 250, 500, 1000, 2000, 3000, 4000, 5000, 10000, 30000, 60000]
  const step = niceSteps.find((s) => s >= rawStep) ?? Math.ceil(rawStep / 1000) * 1000
  const ticks: number[] = []
  for (let t = start; t <= end; t += step) {
    ticks.push(t)
  }
  if (ticks[ticks.length - 1] !== end && end - ticks[ticks.length - 1] > step * endSnapFactor) {
    ticks.push(end)
  }
  return ticks
}

const timeTicks = computed<number[]>(() => computeTimeTicks(6, 0.45))
const inlineTimeTicks = computed<number[]>(() => computeTimeTicks(4, 0.72))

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

function buildWorkerBucketsForGeometry(
  worker: string,
  laneY: number,
  laneH: number,
  padL: number,
  plotW: number,
  padV: number,
): StackedBucketRects[] {
  if (!trace.value) return []
  const series = trace.value.workerSeries[worker] ?? []
  const sampleMs = trace.value.header.sample_ms
  const scale = workerByteScale.value
  const innerH = Math.max(8, laneH - padV * 2)
  const baselineY = laneY + laneH - padV

  const span = Math.max(1, timeDomainEnd.value - timeDomainStart.value)
  const defaultBucketW = Math.max(1.4, (sampleMs / span) * plotW)
  const plotRight = padL + plotW

  return series.map((pt, i) => {
    const rawX1 = mapTimeToX(pt.t_ms, padL, plotW)
    const nextPt = series[i + 1]
    const nextT = nextPt ? Math.min(nextPt.t_ms, pt.t_ms + sampleMs) : pt.t_ms + sampleMs
    const rawX2 = nextPt ? mapTimeToX(nextT, padL, plotW) : Math.min(plotRight, rawX1 + defaultBucketW)
    let x1 = rawX1
    let rawW = Math.max(1.4, rawX2 - rawX1)
    if (x1 + rawW > plotRight) {
      x1 = Math.max(padL, plotRight - rawW)
      rawW = Math.min(rawW, plotRight - x1)
    }
    const inset = rawW >= 8 ? 1 : 0.25
    const w = Math.max(1, rawW - inset)

    const memH = pt.mem_bytes > 0 ? Math.max(1.5, (pt.mem_bytes / scale) * innerH) : 0
    const diskH = pt.disk_bytes > 0 ? Math.max(1.5, (pt.disk_bytes / scale) * innerH) : 0
    const s3H = pt.s3_interval_bytes > 0 ? Math.max(1.5, (pt.s3_interval_bytes / scale) * innerH) : 0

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

function buildWorkerGapRectsForGeometry(
  worker: string,
  padL: number,
  plotW: number,
): Array<{ key: string; x: number; w: number; gap: SampleGap }> {
  if (!trace.value) return []
  const sampleMs = trace.value.header.sample_ms
  const gaps = trace.value.workerGaps[worker] ?? []
  return gaps
    .map((gap) => {
      const start = gap.startMs + sampleMs
      const end = gap.endMs
      if (end <= start) return null
      const x = mapTimeToX(start, padL, plotW)
      const w = Math.max(2, mapTimeToX(end, padL, plotW) - x)
      return { key: `${worker}-gap-${gap.startMs}-${gap.endMs}`, x, w, gap }
    })
    .filter((item): item is { key: string; x: number; w: number; gap: SampleGap } => item !== null)
}

// Precompute static storage-tier bucket geometry once per trace/layout so 60fps
// playback only updates the playhead position and live interpolated readouts.
const workerLaneGeometry = computed(() => {
  if (!trace.value) return []
  const h = laneHeight.value
  const gap = laneGap.value
  return trace.value.header.workers.map((worker, idx) => {
    const y = SWIM_PAD_T + idx * (h + gap)
    const buckets = buildWorkerBucketsForGeometry(worker, y, h, SWIM_PAD_L, SWIM_PLOT_W, 3)
    const gapRects = buildWorkerGapRectsForGeometry(worker, SWIM_PAD_L, SWIM_PLOT_W)
    return { worker, idx, y, h, buckets, gapRects }
  })
})

const workerLanes = computed(() => {
  const scale = workerByteScale.value
  return workerLaneGeometry.value.map((lane) => {
    const cur = currentFrame.value?.workers[lane.worker] ?? null
    const sample = cursorState.value.inGlobalGap ? null : (cur?.sample ?? null)
    const inGap = cursorState.value.inGlobalGap || Boolean(cur?.in_gap)
    const totalBytes = sample ? sample.mem_bytes + sample.disk_bytes + sample.s3_interval_bytes : 0
    const innerH = Math.max(8, lane.h - 6)
    const baselineY = lane.y + lane.h - 3
    const cursorH =
      !inGap && totalBytes > 0 ? Math.min(innerH, Math.max(1.5, (totalBytes / scale) * innerH)) : 0
    const cursorTopY = baselineY - cursorH
    return {
      ...lane,
      sample,
      inGap,
      totalBytes,
      baselineY,
      cursorH,
      cursorTopY,
    }
  })
})

const inlineTrackGeometry = computed(() => {
  if (!trace.value || !isSingleWorker.value) return null
  const worker = trace.value.header.workers[0]
  const buckets = buildWorkerBucketsForGeometry(
    worker,
    INLINE_PAD_T,
    INLINE_BAR_H,
    INLINE_PAD_L,
    INLINE_PLOT_W,
    2,
  )
  const gapRects = buildWorkerGapRectsForGeometry(worker, INLINE_PAD_L, INLINE_PLOT_W)
  return { worker, buckets, gapRects }
})

const inlineWorkerTrack = computed(() => {
  const geom = inlineTrackGeometry.value
  if (!geom) return null
  const cur = currentFrame.value?.workers[geom.worker] ?? null
  const sample = cursorState.value.inGlobalGap ? null : (cur?.sample ?? null)
  const inGap = cursorState.value.inGlobalGap || Boolean(cur?.in_gap)
  const totalBytes = sample ? sample.mem_bytes + sample.disk_bytes + sample.s3_interval_bytes : 0
  const innerH = Math.max(8, INLINE_BAR_H - 4)
  const baselineY = INLINE_PAD_T + INLINE_BAR_H - 2
  const cursorH =
    !inGap && totalBytes > 0
      ? Math.min(innerH, Math.max(1.5, (totalBytes / workerByteScale.value) * innerH))
      : 0
  const cursorTopY = baselineY - cursorH
  return {
    ...geom,
    sample,
    inGap,
    totalBytes,
    baselineY,
    cursorH,
    cursorTopY,
  }
})

const playheadX = computed(() => {
  if (!trace.value) return SWIM_PAD_L
  return SWIM_PAD_L + playheadFrac.value * SWIM_PLOT_W
})

const inlinePlayheadX = computed(() => {
  if (!trace.value) return INLINE_PAD_L
  return INLINE_PAD_L + playheadFrac.value * INLINE_PLOT_W
})

function scrubFromPointer(event: PointerEvent, mode: 'swim' | 'inline') {
  if (!trace.value) return
  const svgEl = mode === 'inline' ? inlineTimelineSvgRef.value : swimlaneSvgRef.value
  if (!svgEl) return
  const rect = svgEl.getBoundingClientRect()
  if (rect.width <= 0) return
  const viewW = mode === 'inline' ? INLINE_W : SWIM_W
  const padL = mode === 'inline' ? INLINE_PAD_L : SWIM_PAD_L
  const plotW = mode === 'inline' ? INLINE_PLOT_W : SWIM_PLOT_W
  const svgX = ((event.clientX - rect.left) / rect.width) * viewW
  const rel = Math.max(0, Math.min(1, (svgX - padL) / plotW))
  const rawT = trace.value.minT + rel * trace.value.durationMs
  playheadMs.value = Math.max(trace.value.minT, Math.min(trace.value.maxT, rawT))
}

function onTrackPointerDown(event: PointerEvent, mode: 'swim' | 'inline') {
  if (!trace.value) return
  stopPlayback()
  isScrubbing.value = true
  scrubTarget.value = mode
  ;(event.currentTarget as Element).setPointerCapture(event.pointerId)
  scrubFromPointer(event, mode)
}

function onTrackPointerMove(event: PointerEvent) {
  if (!isScrubbing.value) return
  scrubFromPointer(event, scrubTarget.value)
}

function onTrackPointerUp(event: PointerEvent) {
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
  if (Number.isFinite(val)) playheadMs.value = val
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
  } else if (event.key === 'Escape' && selectedOpId.value) {
    selectedOpId.value = null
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

const peakEdgeKpiTooltip = computed(() => {
  if (!trace.value || !currentFrame.value) return ''
  const f = currentFrame.value
  return isZh.value
    ? `${f.cpu_worker_count === 1 ? '单 worker' : `${f.cpu_worker_count} worker 均值`} CPU ${formatPercent(f.mean_cpu_busy)}（${trace.value.header.sample_ms} ms）· 扫描 ${formatByteRate(f.total_scan_bytes_per_s)}`
    : `${f.cpu_worker_count === 1 ? '1-worker' : `${f.cpu_worker_count}-worker mean`} CPU ${formatPercent(f.mean_cpu_busy)} (${trace.value.header.sample_ms} ms) · scan ${formatByteRate(f.total_scan_bytes_per_s)}`
})

const memoryKpiTooltip = computed(() => {
  if (!trace.value || !currentFrame.value) return ''
  const f = currentFrame.value
  if (!cursorState.value.inGlobalGap && f.total_prefetch_bytes > 0) {
    return isZh.value
      ? `单 worker 峰值 ${formatBytes(perWorkerPeakMem.value)} · 预取 ${formatBytes(f.total_prefetch_bytes)} · MemoryPool 预留字节，不含扫描缓冲与进程 RSS`
      : `Per-worker peak ${formatBytes(perWorkerPeakMem.value)} · prefetch ${formatBytes(f.total_prefetch_bytes)} · MemoryPool reservations, excludes scan buffers and process RSS`
  }
  return isZh.value
    ? `单 worker 峰值 ${formatBytes(perWorkerPeakMem.value)} · MemoryPool 预留字节，不含扫描缓冲与进程 RSS`
    : `Per-worker peak ${formatBytes(perWorkerPeakMem.value)} · MemoryPool reservations, excludes scan buffers and process RSS`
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
            {{ isZh ? '执行数据流' : 'Execution Dataflow' }}
          </h2>
          <span v-if="trace && !trace.header.synthetic" class="pill accent">
            {{ isZh ? '实测采样' : 'Real trace' }}
          </span>
        </div>
        <p v-if="trace" class="bench-sub">
          <span>{{ headerQueryLabel }}</span>
          <span>·</span>
          <span>{{ isZh ? `${trace.header.plan.length} 个算子` : `${trace.header.plan.length} ops` }}</span>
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
          <span>{{ trace.header.sample_ms }} ms</span>
        </p>
        <p v-else class="bench-sub">
          {{ isZh ? '正在加载采样数据…' : 'Loading sample trace…' }}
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
      <!-- Compact 2-KPI Strip (Peak edge flow + Memory by default; Disk/S3 only when > 0) -->
      <dl class="bench-kpis flow-kpis" :style="{ '--kpi-cols': String(kpiCount) }">
        <div class="bench-kpi">
          <dt :title="peakEdgeKpiTooltip">
            <span class="swatch swatch-goose" />
            <span>{{ isZh ? '最大边流量' : 'Peak edge flow' }}</span>
            <span
              class="flow-kpi-edge"
              :class="{ 'is-empty': !peakEdgeLabel }"
            >
              {{ peakEdgeLabel || '\u00A0' }}
            </span>
            <span class="flow-kpi-info" :title="peakEdgeKpiTooltip" aria-hidden="true">?</span>
          </dt>
          <dd class="bench-kpi-val">
            <span class="accent-num">
              {{ cursorState.inGlobalGap ? '—' : formatByteRate(currentFrame.peak_edge_bytes_per_s) }}
            </span>
          </dd>
        </div>

        <div class="bench-kpi">
          <dt :title="memoryKpiTooltip">
            <span class="swatch swatch-mem" />
            <span>{{ isZh ? '当前帧内存' : 'Memory at cursor' }}</span>
            <span v-if="trace.maxMemoryBytes > 0" class="flow-kpi-mem-peak">
              {{ isZh ? `峰值 ${formatBytes(trace.maxMemoryBytes)}` : `peak ${formatBytes(trace.maxMemoryBytes)}` }}
            </span>
            <span class="flow-kpi-info" :title="memoryKpiTooltip" aria-hidden="true">?</span>
          </dt>
          <dd class="bench-kpi-val">
            <span>{{ cursorState.inGlobalGap ? '—' : formatBytes(currentFrame.total_mem_bytes) }}</span>
          </dd>
        </div>

        <div v-if="hasDiskActivity" class="bench-kpi">
          <dt :title="isZh ? '当前在盘活跃字节' : 'Active bytes currently on local disk / spill'">
            <span class="swatch swatch-disk" />
            <span>{{ isZh ? '本地盘 / 落盘' : 'Local disk / spill' }}</span>
            <span
              class="flow-kpi-info"
              :title="isZh ? '当前在盘活跃字节' : 'Active bytes currently on local disk / spill'"
              aria-hidden="true"
            >?</span>
          </dt>
          <dd class="bench-kpi-val">
            <span>{{ cursorState.inGlobalGap ? '—' : formatBytes(currentFrame.total_disk_bytes) }}</span>
          </dd>
        </div>

        <div v-if="hasS3Activity" class="bench-kpi">
          <dt
            :title="
              isZh
                ? `累计读取 ${formatBytes(currentFrame.total_s3_bytes_read)}`
                : `Cumulative read ${formatBytes(currentFrame.total_s3_bytes_read)}`
            "
          >
            <span class="swatch swatch-s3" />
            <span>{{ isZh ? 'S3 对象存储' : 'S3 / object store' }}</span>
            <span
              class="flow-kpi-info"
              :title="
                isZh
                  ? `累计读取 ${formatBytes(currentFrame.total_s3_bytes_read)}`
                  : `Cumulative read ${formatBytes(currentFrame.total_s3_bytes_read)}`
              "
              aria-hidden="true"
            >?</span>
          </dt>
          <dd class="bench-kpi-val">
            <span>
              {{ cursorState.inGlobalGap ? '—' : formatByteRate(currentFrame.total_s3_bytes_per_s) }}
            </span>
          </dd>
        </div>
      </dl>

      <!-- Hero Body: DAG Stage (+ Multi-worker Swimlane only when workers > 1) -->
      <div class="bench-body flow-body">
        <!-- Hero Operator DAG Stage -->
        <div class="flow-panel flow-dag-panel">
          <div class="flow-stage-hd">
            <p class="flow-takeaway">{{ headlineTakeaway }}</p>
            <div class="bench-legend">
              <span
                class="legend-item"
                :title="
                  isZh
                    ? '边宽映射上游瞬时字节流速；虚线表示 Build 侧输入；节点底条表示累计进度'
                    : 'Edge width encodes upstream bytes/s; dashed lines mark build inputs; bottom bars track cumulative progress'
                "
              >
                <span class="flow-line-sample active" />
                {{ isZh ? '边宽 = 字节流速' : 'Edge width = bytes/s' }}
              </span>
            </div>
          </div>

          <div class="flow-svg-wrap flow-dag-canvas">
            <div class="flow-dag-stage-inner">
              <svg
                class="flow-dag-svg"
                :viewBox="`0 0 ${dagLayout.width} ${dagLayout.height}`"
                role="img"
                :aria-label="isZh ? '算子执行 DAG 图' : 'Query execution operator DAG'"
              >
                <defs>
                  <filter :id="nodeShadowId" x="-14%" y="-14%" width="128%" height="142%">
                    <feDropShadow dx="0" dy="1" stdDeviation="1.1" flood-color="#0f172a" flood-opacity="0.06" />
                    <feDropShadow dx="0" dy="4" stdDeviation="4" flood-color="#0f172a" flood-opacity="0.045" />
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
                  <marker
                    :id="arrowCalloutId"
                    markerUnits="userSpaceOnUse"
                    markerWidth="6.5"
                    markerHeight="6"
                    refX="5.5"
                    refY="3"
                    orient="auto"
                  >
                    <path d="M0.5,0.7 L5.8,3 L0.5,5.3 z" class="dag-arrow-callout" />
                  </marker>
                </defs>

                <!-- Pipeline group containers -->
                <g class="dag-pipelines">
                  <g
                    v-for="p in dagLayout.pipelines"
                    :key="`pipe-${p.pipeline}`"
                    class="dag-pipe-group"
                    :class="{
                      'pipe-active': activePipelines.has(p.pipeline),
                      'pipe-dimmed': hasActivePipeline && !activePipelines.has(p.pipeline),
                    }"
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

                <!-- Edges (base + dynamic flow stroke + subtle glow + rate-driven directional stream) -->
                <g class="dag-edges">
                  <g
                    v-for="item in renderedEdges"
                    :key="item.edge.id"
                    class="dag-edge-group"
                    :class="{ 'edge-dimmed': hasActivePipeline && !item.metrics.active }"
                  >
                    <title>{{ edgeTooltipText(item.edge) }}</title>
                    <path
                      class="dag-edge-base"
                      :class="{ 'is-build': item.edge.isBuildEdge }"
                      :d="item.edge.path"
                      :marker-end="item.metrics.active && item.metrics.activity > 0.35 ? undefined : `url(#${arrowIdleId})`"
                    />
                    <path
                      v-if="item.metrics.active && (item.metrics.isPeak || item.metrics.width >= 4.5)"
                      class="dag-edge-glow"
                      :class="{ 'is-peak': item.metrics.isPeak }"
                      :d="item.edge.path"
                      :stroke-width="item.metrics.width + (item.metrics.isPeak ? 6 : 4)"
                      :stroke-opacity="((item.metrics.isPeak ? 0.22 : 0.14) * item.metrics.activity).toFixed(3)"
                    />
                    <path
                      v-if="item.metrics.active"
                      class="dag-edge-flow"
                      :class="{ 'is-peak': item.metrics.isPeak }"
                      :d="item.edge.path"
                      :stroke-width="item.metrics.width"
                      :stroke-opacity="((item.metrics.isPeak ? 0.98 : 0.9) * item.metrics.activity).toFixed(3)"
                      :marker-end="item.metrics.width < 6.5 ? `url(#${arrowActiveId})` : undefined"
                    />
                    <path
                      v-if="!prefersReducedMotion && item.metrics.active && item.metrics.flowSpeed > 0 && item.metrics.activity > 0.02"
                      class="dag-edge-stream"
                      :d="item.edge.path"
                      :stroke-width="item.streamWidth"
                      :stroke-dasharray="item.dashArray"
                      :stroke-dashoffset="edgeDashOffset(item.edge.id).toFixed(2)"
                      :stroke-opacity="(0.78 * item.metrics.activity).toFixed(3)"
                    />
                  </g>
                </g>

                <!-- Operator nodes (pure visual essentials: title, table/subtype, bottom progress bar) -->
                <g class="dag-nodes">
                  <g
                    v-for="node in dagLayout.nodes"
                    :key="node.id"
                    class="dag-node"
                    :class="{
                      'is-active': Boolean(opState(node.id)?.active) && !cursorState.inGlobalGap,
                      'is-done': isOpCompleted(opState(node.id)),
                      'is-idle': (opState(node.id)?.progress ?? 0) === 0 && !opState(node.id)?.active,
                      'is-dimmed':
                        hasActivePipeline &&
                        !opState(node.id)?.active &&
                        selectedOpId !== node.id &&
                        hoveredOpId !== node.id,
                      'is-selected': selectedOpId === node.id,
                      'is-hovered': hoveredOpId === node.id,
                    }"
                    tabindex="0"
                    role="button"
                    :aria-pressed="selectedOpId === node.id"
                    :aria-label="nodeTooltipText(node)"
                    @mouseenter="hoveredOpId = node.id"
                    @mouseleave="hoveredOpId = null"
                    @focus="hoveredOpId = node.id"
                    @blur="hoveredOpId = null"
                    @click="toggleSelectOp(node)"
                    @keydown.enter.prevent="toggleSelectOp(node)"
                  >
                    <title>{{ nodeTooltipText(node) }}</title>
                    <rect
                      class="dag-node-bg"
                      :x="node.x"
                      :y="node.y"
                      :width="node.width"
                      :height="node.height"
                      rx="8"
                      :filter="`url(#${nodeShadowId})`"
                    />

                    <!-- Operator title + optional table/subtype -->
                    <text
                      class="dag-node-title"
                      :x="node.x + node.width / 2"
                      :y="node.subtitle ? node.y + 20.5 : node.y + 26.5"
                      text-anchor="middle"
                    >
                      {{ node.title }}
                    </text>
                    <text
                      v-if="node.subtitle"
                      class="dag-node-sub"
                      :x="node.x + node.width / 2"
                      :y="node.y + 33.5"
                      text-anchor="middle"
                    >
                      {{ node.subtitle }}
                    </text>

                    <!-- Bottom embedded cumulative progress track -->
                    <rect
                      class="dag-prog-track"
                      :x="node.x + 8"
                      :y="node.y + node.height - 7.5"
                      :width="node.width - 16"
                      height="3.5"
                      rx="1.75"
                    />
                    <rect
                      v-if="(opState(node.id)?.progress ?? 0) > 0"
                      class="dag-prog-fill"
                      :x="node.x + 8"
                      :y="node.y + node.height - 7.5"
                      :width="Math.max(2, (node.width - 16) * (opState(node.id)?.progress ?? 0))"
                      height="3.5"
                      rx="1.75"
                    />
                  </g>
                </g>

                <!-- Crisp tabular rate labels directly above active edges -->
                <g class="dag-edge-labels" pointer-events="none">
                  <template v-for="item in renderedEdges" :key="`lbl-${item.edge.id}`">
                    <text
                      v-if="item.metrics.active && item.metrics.rateLabel && item.metrics.activity > 0.04"
                      class="dag-edge-rate"
                      :class="{ 'is-peak': item.metrics.isPeak }"
                      :x="item.edge.labelX"
                      :y="item.labelY"
                      :opacity="item.metrics.activity.toFixed(3)"
                      :text-anchor="item.edge.orientation === 'horizontal' ? 'middle' : 'start'"
                    >
                      {{ item.metrics.rateLabel }}
                    </text>
                  </template>
                </g>

                <!-- Subtle editorial callout arrow pointing directly at the hero thick edge -->
                <g
                  v-if="heroCallout"
                  class="dag-hero-callout"
                  :opacity="heroCallout.opacity.toFixed(3)"
                  pointer-events="none"
                >
                  <line
                    class="dag-callout-line"
                    :x1="heroCallout.edge.midX"
                    :y1="heroCallout.pillY - 1"
                    :x2="heroCallout.edge.midX"
                    :y2="heroCallout.tipY"
                    :marker-end="`url(#${arrowCalloutId})`"
                  />
                  <rect
                    class="dag-callout-pill"
                    :x="heroCallout.pillX - heroCallout.pillW / 2"
                    :y="heroCallout.pillY"
                    :width="heroCallout.pillW"
                    height="20"
                    rx="10"
                  />
                  <text
                    class="dag-callout-text"
                    :x="heroCallout.pillX"
                    :y="heroCallout.pillY + 13.5"
                    text-anchor="middle"
                  >
                    {{ heroCallout.label }}
                  </text>
                </g>
              </svg>

              <!-- Lightweight floating hover tooltip (no canvas clutter at rest) -->
              <div
                v-if="hoveredNodeData"
                class="flow-hover-tip"
                :class="{ 'is-below': hoveredNodeData.placeBelow }"
                :style="{
                  left: `${hoveredNodeData.leftPct}%`,
                  top: `${hoveredNodeData.topPct}%`,
                }"
                role="tooltip"
              >
                <div class="flow-hover-tip-hd">
                  <span class="flow-hover-tip-id">{{ hoveredNodeData.node.id }}</span>
                  <span>P{{ hoveredNodeData.node.pipeline }}</span>
                  <span>·</span>
                  <span>{{ formatPercent(hoveredNodeData.op.progress) }}</span>
                  <span>·</span>
                  <span>{{ opStatusText(hoveredNodeData.op) }}</span>
                </div>
                <div class="flow-hover-tip-rates">{{ hoveredNodeData.summary }}</div>
              </div>
            </div>
          </div>

          <!-- Click-to-Open Operator Detail Drawer (hidden by default until a node is clicked) -->
          <div v-if="selectedOp" class="flow-readout">
            <div class="flow-readout-top">
              <span class="readout-id">{{ selectedOp.op }}</span>
              <strong class="flow-readout-kind">{{ selectedOp.kind }}</strong>
              <span v-if="selectedOp.table" class="flow-readout-tag">{{ selectedOp.table }}</span>
              <span class="flow-readout-tag">P{{ selectedOp.pipeline }}</span>
              <span class="flow-readout-tag">{{ formatPercent(selectedOp.progress) }} · {{ opStatusText(selectedOp) }}</span>
              <button
                type="button"
                class="flow-readout-close"
                :aria-label="isZh ? '关闭算子详情' : 'Close operator details'"
                @click="closeSelectedOp"
              >
                ×
              </button>
            </div>

            <div class="flow-readout-metrics">
              <template v-if="selectedSplitInputs">
                <span v-if="selectedSplitInputs.probe" class="readout-metric">
                  {{ isZh ? `Probe 输入 (${selectedSplitInputs.probe.op})` : `Probe in (${selectedSplitInputs.probe.op})` }}
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : selectedSplitInputs.probe.bytes_out_per_s) }}</strong>
                  ({{ formatExactInt(selectedSplitInputs.probe.rows_out) }} {{ isZh ? '行' : 'rows' }}, {{ formatBytes(selectedSplitInputs.probe.bytes_out) }})
                </span>
                <span
                  v-for="b in selectedSplitInputs.builds"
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
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : selectedOp.bytes_out_per_s) }}</strong>
                  ({{ formatExactInt(selectedOp.rows_out) }} {{ isZh ? '行' : 'rows' }}, {{ formatBytes(selectedOp.bytes_out) }})
                </span>
              </template>
              <template v-else>
                <span class="readout-metric">
                  {{ isZh ? '累计输入' : 'Cumul. in' }}
                  <strong>{{ formatExactInt(selectedOp.rows_in) }}</strong>
                  {{ isZh ? '行' : 'rows' }}
                  ({{ formatBytes(selectedOp.bytes_in) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '累计输出' : 'Cumul. out' }}
                  <strong>{{ formatExactInt(selectedOp.rows_out) }}</strong>
                  {{ isZh ? '行' : 'rows' }}
                  ({{ formatBytes(selectedOp.bytes_out) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '瞬时入速' : 'In rate' }}
                  <strong class="accent-num">{{ formatByteRate(selectedSingleInputRates.bytesInPerS) }}</strong>
                  ({{ formatRowRate(selectedSingleInputRates.rowsInPerS) }})
                </span>
                <span class="readout-metric">
                  {{ isZh ? '瞬时出速' : 'Out rate' }}
                  <strong class="accent-num">{{ formatByteRate(cursorState.inGlobalGap ? null : selectedOp.bytes_out_per_s) }}</strong>
                  ({{ formatRowRate(cursorState.inGlobalGap ? null : selectedOp.rows_out_per_s) }})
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
                <template v-if="!cursorState.inGlobalGap && selectedOp.by_worker[w]">
                  <span class="flow-w-dir">{{ isZh ? '输出' : 'out' }}</span>
                  <span>{{ formatCompactRows(selectedOp.by_worker[w]!.rows_out) }} {{ isZh ? '行' : 'rows' }}</span>
                  <span class="flow-w-sep">·</span>
                  <strong class="flow-w-rate">
                    {{
                      selectedOp.by_worker[w]!.after_gap
                        ? (isZh ? '缺口' : 'gap')
                        : formatByteRate(selectedOp.by_worker[w]!.bytes_out_per_s)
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

        <!-- Multi-Worker Storage-Tier Swimlane (ONLY rendered when workers.length > 1) -->
        <div v-if="!isSingleWorker" class="flow-panel">
          <div class="panel-hd panel-hd-wrap">
            <h3>
              {{ isZh ? 'Worker 存储层泳道（拖动或点击以定位时间轴）' : 'Worker Storage-Tier Swimlane (click or drag to scrub)' }}
            </h3>
            <div class="bench-legend">
              <span class="legend-item">
                <span class="swatch swatch-mem" />
                {{ isZh ? '内存（pool）' : 'Memory (pool)' }}
              </span>
              <span v-if="hasDiskActivity" class="legend-item">
                <span class="swatch swatch-disk" />
                {{ isZh ? '本地盘 / 落盘' : 'Local disk' }}
              </span>
              <span v-if="hasS3Activity" class="legend-item">
                <span class="swatch swatch-s3" />
                {{ isZh ? 'S3 读取' : 'S3 read' }}
              </span>
              <span v-if="trace.globalGaps.length > 0" class="legend-item">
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
              @pointerdown="onTrackPointerDown($event, 'swim')"
              @pointermove="onTrackPointerMove"
              @pointerup="onTrackPointerUp"
              @pointercancel="onTrackPointerUp"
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
                <text
                  class="swim-worker-label"
                  :x="SWIM_PAD_L - 10"
                  :y="lane.y + lane.h / 2 + 4"
                  text-anchor="end"
                >
                  {{ lane.worker }}
                </text>

                <rect
                  class="swim-lane-bg"
                  :x="SWIM_PAD_L"
                  :y="lane.y"
                  :width="SWIM_PLOT_W"
                  :height="lane.h"
                  rx="3"
                />

                <line
                  class="swim-mid-guide"
                  :x1="SWIM_PAD_L"
                  :y1="lane.y + lane.h / 2"
                  :x2="SWIM_PAD_L + SWIM_PLOT_W"
                  :y2="lane.y + lane.h / 2"
                />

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

              <g
                class="swim-playhead"
                :transform="`translate(${playheadX.toFixed(3)} 0)`"
                pointer-events="none"
              >
                <line
                  class="playhead-line"
                  x1="0"
                  :y1="SWIM_PAD_T - 5"
                  x2="0"
                  :y2="swimHeight - SWIM_PAD_B + 2"
                />
                <template v-for="lane in workerLanes" :key="`cur-${lane.worker}`">
                  <line
                    v-if="lane.cursorH > 0"
                    class="playhead-level-bar"
                    x1="0"
                    :y1="lane.cursorTopY"
                    x2="0"
                    :y2="lane.baselineY"
                  />
                  <circle
                    v-if="lane.cursorH > 0"
                    class="playhead-level-dot"
                    cx="0"
                    :cy="lane.cursorTopY"
                    r="2.4"
                  />
                </template>
                <polygon
                  class="playhead-head"
                  :points="`-5.5,${SWIM_PAD_T - 12} 5.5,${SWIM_PAD_T - 12} 0,${SWIM_PAD_T - 4}`"
                />
              </g>
            </svg>
          </div>
        </div>
      </div>

      <!-- Shared Playback Controls (with embedded single-worker storage-tier timeline when workers === 1) -->
      <div class="flow-controls" :class="{ 'is-single-worker': isSingleWorker }">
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

        <!-- Single-worker mode: storage-tier bar timeline IS the scrubber track -->
        <div v-if="isSingleWorker && inlineWorkerTrack" class="flow-inline-scrubber">
          <svg
            ref="inlineTimelineSvgRef"
            class="flow-inline-svg"
            :viewBox="`0 0 ${INLINE_W} ${INLINE_H}`"
            role="slider"
            :aria-label="isZh ? '回放与存储层时间轴' : 'Playback and worker memory timeline'"
            :aria-valuemin="trace.minT"
            :aria-valuemax="trace.maxT"
            :aria-valuenow="Math.round(displayTimeMs)"
            @pointerdown="onTrackPointerDown($event, 'inline')"
            @pointermove="onTrackPointerMove"
            @pointerup="onTrackPointerUp"
            @pointercancel="onTrackPointerUp"
          >
            <title>
              {{
                isZh
                  ? `${inlineWorkerTrack.worker} 存储层时间轴（纵轴 0 – ${formatBytes(workerByteScale)} · 透明度 = CPU 忙度 · 点击或拖动定位）`
                  : `${inlineWorkerTrack.worker} storage-tier timeline (0 – ${formatBytes(workerByteScale)} · opacity = CPU busy · click or drag to scrub)`
              }}
            </title>
            <defs>
              <pattern
                :id="inlineGapPatternId"
                patternUnits="userSpaceOnUse"
                width="6"
                height="6"
                patternTransform="rotate(45)"
              >
                <rect width="6" height="6" class="gap-pattern-bg" />
                <line x1="0" y1="0" x2="0" y2="6" class="gap-pattern-stripe" stroke-width="1.8" />
              </pattern>
            </defs>

            <!-- Time ticks along top of compact scrubber track -->
            <g class="inline-grid">
              <template v-for="(t, i) in inlineTimeTicks" :key="`itick-${t}`">
                <line
                  class="inline-grid-line"
                  :x1="inlineXForTime(t)"
                  :y1="INLINE_PAD_T"
                  :x2="inlineXForTime(t)"
                  :y2="INLINE_H - INLINE_PAD_B"
                />
                <text
                  class="inline-axis-label"
                  :x="inlineXForTime(t)"
                  :y="8.5"
                  :text-anchor="i === 0 ? 'start' : i === inlineTimeTicks.length - 1 && t === trace.maxT ? 'end' : 'middle'"
                >
                  {{ formatTimeMs(t) }}
                </text>
              </template>
            </g>

            <!-- Track backdrop -->
            <rect
              class="swim-lane-bg"
              :x="INLINE_PAD_L"
              :y="INLINE_PAD_T"
              :width="INLINE_PLOT_W"
              :height="INLINE_BAR_H"
              rx="4"
            />

            <!-- Hatched gaps (never interpolated) -->
            <rect
              v-for="g in inlineWorkerTrack.gapRects"
              :key="g.key"
              :x="g.x"
              :y="INLINE_PAD_T + 1"
              :width="g.w"
              :height="INLINE_BAR_H - 2"
              :fill="`url(#${inlineGapPatternId})`"
              class="swim-gap-rect"
            />

            <!-- Stacked memory/disk/S3 bars with CPU opacity -->
            <g v-for="b in inlineWorkerTrack.buckets" :key="b.key">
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
                stroke-width="1.2"
                stroke-opacity="0.95"
              />
            </g>

            <!-- Smooth played-region fill & progress track -->
            <rect
              v-if="playheadFrac > 0"
              class="scrubber-played-fill"
              :x="INLINE_PAD_L"
              :y="INLINE_PAD_T"
              :width="(playheadFrac * INLINE_PLOT_W).toFixed(3)"
              :height="INLINE_BAR_H"
              rx="3"
            />
            <rect
              v-if="playheadFrac > 0"
              class="scrubber-played-rail"
              :x="INLINE_PAD_L"
              :y="INLINE_PAD_T + INLINE_BAR_H - 2"
              :width="(playheadFrac * INLINE_PLOT_W).toFixed(3)"
              height="2"
              rx="1"
            />

            <!-- Playhead indicator (smooth continuous fractional transform + interpolated level cue) -->
            <g
              class="swim-playhead"
              :transform="`translate(${inlinePlayheadX.toFixed(3)} 0)`"
              pointer-events="none"
            >
              <line
                class="playhead-line"
                x1="0"
                :y1="INLINE_PAD_T - 2"
                x2="0"
                :y2="INLINE_H - INLINE_PAD_B + 1"
              />
              <line
                v-if="inlineWorkerTrack.cursorH > 0"
                class="playhead-level-bar"
                x1="0"
                :y1="inlineWorkerTrack.cursorTopY"
                x2="0"
                :y2="inlineWorkerTrack.baselineY"
              />
              <circle
                v-if="inlineWorkerTrack.cursorH > 0"
                class="playhead-level-dot"
                cx="0"
                :cy="inlineWorkerTrack.cursorTopY"
                r="2.4"
              />
              <polygon
                class="playhead-head"
                :points="`-4,${INLINE_PAD_T - 6} 4,${INLINE_PAD_T - 6} 0,${INLINE_PAD_T - 1}`"
              />
            </g>
          </svg>

          <!-- Live single-worker readout inside the scrubber bar -->
          <div
            class="flow-inline-readout"
            :title="
              isZh
                ? `${inlineWorkerTrack.worker} · 蓝色 = 内存预留（pool） · 透明度 = CPU 忙度`
                : `${inlineWorkerTrack.worker} · Blue = memory (pool) · opacity = CPU busy`
            "
          >
            <span class="swatch swatch-mem" />
            <template v-if="inlineWorkerTrack.inGap">
              <span>{{ isZh ? '采样缺口' : 'sample gap' }}</span>
            </template>
            <template v-else-if="inlineWorkerTrack.sample">
              <span>{{ formatBytes(inlineWorkerTrack.totalBytes) }} · {{ formatPercent(inlineWorkerTrack.sample.cpu_busy) }} CPU</span>
            </template>
            <template v-else>—</template>
          </div>
        </div>

        <!-- Multi-worker mode: classic range slider synced with the multi-worker swimlane above -->
        <div v-else class="flow-scrubber-wrap">
          <input
            type="range"
            class="flow-range"
            :min="trace.minT"
            :max="trace.maxT"
            :step="prefersReducedMotion ? trace.header.sample_ms : 1"
            :value="Math.round(displayTimeMs)"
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
            <span class="flow-time-cur" :style="{ minWidth: maxTimeMinWidth }">{{ formatTimeMs(displayTimeMs) }}</span>
            <span class="flow-time-sep">/</span>
            <span class="flow-time-max">{{ formatTimeMs(trace.maxT) }}</span>
            <span v-if="cursorState.inGlobalGap" class="flow-gap-chip">
              {{ isZh ? '缺口' : 'GAP' }}
            </span>
          </div>
        </div>
      </div>

      <!-- Quiet collapsed-by-default methodology footer -->
      <footer class="bench-foot flow-foot">
        <details class="flow-about">
          <summary>{{ isZh ? '关于采样数据' : 'About the data' }}</summary>
          <p class="bench-method">
            <template v-if="isZh">
              格式 <code>{{ trace.header.format }}</code><template v-if="trace.header.commit">（commit <code>{{ trace.header.commit }}</code>）</template>：累计计数保留原值，瞬时速率在浏览器端由相邻样本计算；查询中途采样为无锁非原子快照（单输入算子瞬时入速以上游出速为界，查询结束时总行数与总字节数严格守恒）。超过 <code>1.5 × sample_ms</code> 的采样空窗以斜线缺口渲染，不做插值。支持拖放或点击「加载 .jsonl」导入任意采样文件。
            </template>
            <template v-else>
              Format <code>{{ trace.header.format }}</code><template v-if="trace.header.commit"> (commit <code>{{ trace.header.commit }}</code>)</template>: raw cumulative counters stay intact and instantaneous rates are derived client-side from adjacent samples. Mid-frame ticks are lock-free non-atomic snapshots (single-input rates are bounded by upstream output; end-of-query totals conserve rows and bytes exactly). Intervals wider than <code>1.5 × sample_ms</code> render as hatched gaps without interpolation. Drop or load any local <code>.jsonl</code> trace to inspect runs.
            </template>
          </p>
        </details>
      </footer>
    </template>
  </section>
</template>
