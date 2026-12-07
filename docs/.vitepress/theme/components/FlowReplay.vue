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
import { computed, onBeforeUnmount, onMounted, ref, useId, watch } from 'vue'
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
  computeSmoothedOperatorVisuals,
  FLOW_DASH_PERIOD,
  interpolateFrame,
  type InterpolatedFlowFrame,
  type InterpolatedOperatorState,
  type SmoothedOperatorVisual,
} from '../../flow/interpolate'
import {
  advanceSmartPlayhead,
  computeSmartPacingSchedule,
  detectQueryPhases,
  formatPhaseRangeSec,
  getPacingAtTime,
  SMART_SLOWMO_SPEED,
  type PacingRegime,
  type QueryPhase,
  type SmartPacingSchedule,
} from '../../flow/pacing'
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
import {
  buildHeatLegendGradient,
  buildThreadHeatMatrix,
  computeHeatStripRowGeometry,
  computeOperatorThreadHeat,
  computeThreadActivityAtTime,
  hitTestThreadHeatMatrix,
  sampleOperatorCardHeatColors,
  sampleThreadHeatColor,
  type HeatColorMode,
  type HeatStripRowGeometry,
  type OperatorCardHeatColors,
  type OperatorThreadHeat,
  type ThreadActivitySummary,
  type ThreadHeatHit,
  type ThreadHeatMatrix,
} from '../../flow/threadHeat'

type PresetKey = 'q1' | 'q9' | 'q9-before'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
    initialQuery?: PresetKey
  }>(),
  {
    lang: 'en',
    initialQuery: 'q9',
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
const REAL_Q9_HASHES = new Set(['339a45928fc0e199', '8175b3ed4b294be0'])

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
    labelEn: 'Q9 (after)',
    labelZh: 'Q9 (修复后)',
    queryLabel: 'TPC-H Q9 · after #251 (SF100)',
    defaultT: 4059,
  },
  'q9-before': {
    path: '/samples/flow/q9-before251.real.jsonl',
    labelEn: 'Q9 (before)',
    labelZh: 'Q9 (修复前)',
    queryLabel: 'TPC-H Q9 · before #251 (SF100)',
    defaultT: 5520,
  },
}

const activeSource = ref<PresetKey | 'custom'>(props.initialQuery)
const customFileName = ref<string>('')
const trace = ref<ParsedFlowTrace | null>(null)
const loadError = ref<string>('')
const loading = ref<boolean>(true)
const dragOver = ref<boolean>(false)

const playheadMs = ref<number>(0)
const throttledTextMs = ref<number>(0)
const isPlaying = ref<boolean>(false)
const speed = ref<number>(1)
const smartPacing = ref<boolean>(true)
const selectedOpId = ref<string | null>(null)
const hoveredOpId = ref<string | null>(null)
const heatHoveredOpId = ref<string | null>(null)
const prefersReducedMotion = ref<boolean>(false)
const isDarkMode = ref<boolean>(false)

const fileInputRef = ref<HTMLInputElement | null>(null)
const swimlaneSvgRef = ref<SVGSVGElement | null>(null)
const inlineTimelineSvgRef = ref<SVGSVGElement | null>(null)
const heatCanvasRef = ref<HTMLCanvasElement | null>(null)
const heatPlotWrapRef = ref<HTMLDivElement | null>(null)
const heatCanvasWidth = ref<number>(0)
const hoveredHeatCell = ref<ThreadHeatHit | null>(null)
const heatHoverPointer = ref<{ x: number; y: number } | null>(null)
const isScrubbing = ref<boolean>(false)
const scrubTarget = ref<'swim' | 'inline' | 'heat'>('swim')

// Per-edge accumulated dash phases (in SVG units, modulo FLOW_DASH_PERIOD).
// Accumulated continuously inside the RAF loop so smooth rate changes never
// reset or jitter dash positions.
const edgeFlowPhases: Record<string, number> = {}
const flowPhaseTick = ref<number>(0)

// Throttle numeric rate & KPI text updates to ~4.5 Hz (~220 ms) during active playback
// so numbers stay calm and readable without 60fps digit flicker.
const TEXT_THROTTLE_MS = 220

let rafId: number | null = null
let lastRafTs = 0
let lastTextFlushTs = 0
let reducedMotionAccumMs = 0
let reducedMotionMql: MediaQueryList | null = null
let themeObserver: MutationObserver | null = null
let heatResizeObserver: ResizeObserver | null = null

function syncDarkMode() {
  if (typeof document === 'undefined') return
  const el = document.documentElement
  isDarkMode.value = el.classList.contains('dark') || el.dataset.palette === 'dark'
}

function syncPlayheadImmediate(nextMs: number) {
  playheadMs.value = nextMs
  throttledTextMs.value = nextMs
  lastTextFlushTs = 0
}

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
  throttledTextMs.value = playheadMs.value
  lastTextFlushTs = 0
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
  const visuals = smoothedVisuals.value
  const effScale = Math.pow(Math.max(0.35, Math.min(3.5, effectiveSpeed.value)), 0.35)
  let moved = false
  for (const edge of dagLayout.value.edges) {
    const vis = visuals[edge.from]
    if (!vis || !vis.active) continue
    const velocity = computeEdgeFlowSpeed(
      vis.bytesOutPerS,
      vis.rowsOutPerS,
      trace.value.maxEdgeBytesPerS,
      trace.value.maxEdgeRowsPerS,
    )
    if (velocity > 0) {
      const prev = edgeFlowPhases[edge.id] ?? 0
      edgeFlowPhases[edge.id] = (prev + velocity * effScale * dtSec) % FLOW_DASH_PERIOD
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
    reducedMotionAccumMs += dtWall * effectiveSpeed.value
    const stepMs = trace.value.header.sample_ms
    if (reducedMotionAccumMs >= stepMs) {
      const steps = Math.floor(reducedMotionAccumMs / stepMs)
      reducedMotionAccumMs -= steps * stepMs
      const curIdx = cursorState.value.frameIndex
      const nextIdx = Math.min(trace.value.timestamps.length - 1, curIdx + steps)
      const nextT = trace.value.timestamps[nextIdx] ?? trace.value.maxT
      syncPlayheadImmediate(nextT)
      if (nextIdx >= trace.value.timestamps.length - 1 || playheadMs.value >= trace.value.maxT) {
        syncPlayheadImmediate(trace.value.maxT)
        stopPlayback()
        return
      }
    }
    rafId = requestAnimationFrame(tickPlayback)
    return
  }

  const sched = pacingSchedule.value
  const nextT = sched
    ? advanceSmartPlayhead(sched, playheadMs.value, dtWall, speed.value, smartPacing.value)
    : playheadMs.value + dtWall * speed.value

  if (nextT >= trace.value.maxT) {
    syncPlayheadImmediate(trace.value.maxT)
    stopPlayback()
    return
  }
  playheadMs.value = nextT
  if (lastTextFlushTs === 0 || now - lastTextFlushTs >= TEXT_THROTTLE_MS) {
    throttledTextMs.value = nextT
    lastTextFlushTs = now
  }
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
    syncPlayheadImmediate(trace.value.minT)
    resetEdgeFlowPhases()
  } else {
    throttledTextMs.value = playheadMs.value
  }
  isPlaying.value = true
  lastRafTs = 0
  lastTextFlushTs = 0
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
    syncPlayheadImmediate(trace.value.timestamps[nextIdx])
    return
  }
  const target = Math.max(
    trace.value.minT,
    Math.min(trace.value.maxT, playheadMs.value + deltaSteps * stepMs),
  )
  syncPlayheadImmediate(target)
}

function setSpeed(nextSpeed: number) {
  speed.value = nextSpeed
}

function setSmartPacing(enabled: boolean) {
  smartPacing.value = enabled
}

function jumpToPhase(phase: QueryPhase) {
  if (!trace.value) return
  const target = Math.max(trace.value.minT, Math.min(trace.value.maxT, phase.jumpMs))
  syncPlayheadImmediate(target)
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
  heatHoveredOpId.value = null
  hoveredHeatCell.value = null
  heatHoverPointer.value = null
  loadError.value = ''
  if (typeof explicitT === 'number' && Number.isFinite(explicitT)) {
    syncPlayheadImmediate(Math.max(parsed.minT, Math.min(parsed.maxT, explicitT)))
  } else {
    syncPlayheadImmediate(defaultStartTime(parsed, source === 'custom' ? undefined : source))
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
  syncDarkMode()
  if (typeof MutationObserver !== 'undefined' && typeof document !== 'undefined') {
    themeObserver = new MutationObserver(syncDarkMode)
    themeObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ['class', 'data-palette'],
    })
  }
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
    if (qParam === 'q1') {
      preset = 'q1'
    } else if (qParam === 'q9' || qParam === 'q9-after' || qParam === 'q9-after251' || qParam === 'after251') {
      preset = 'q9'
    } else if (qParam === 'q9-before' || qParam === 'q9-before251' || qParam === 'before251') {
      preset = 'q9-before'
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
  if (themeObserver) {
    themeObserver.disconnect()
    themeObserver = null
  }
  if (heatResizeObserver) {
    heatResizeObserver.disconnect()
    heatResizeObserver = null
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
  return `${Math.max(maxStr.length + 1, 8)}ch`
})

const dagLayout = computed<DagLayoutResult>(() => {
  if (!trace.value) return layoutOperatorDag([])
  return layoutOperatorDag(trace.value.header.plan)
})

const pacingSchedule = computed<SmartPacingSchedule | null>(() => {
  if (!trace.value) return null
  return computeSmartPacingSchedule(trace.value)
})

const queryPhases = computed<QueryPhase[]>(() => {
  if (!trace.value) return []
  return detectQueryPhases(trace.value)
})

const activePhaseId = computed<string | null>(() => {
  const phases = queryPhases.value
  if (phases.length === 0) return null
  const t = playheadMs.value
  for (let i = 0; i < phases.length; i++) {
    const p = phases[i]
    if (t < p.endMs || i === phases.length - 1) {
      return p.id
    }
  }
  return phases[phases.length - 1].id
})

const activePacing = computed<{ speed: number; regime: PacingRegime }>(() => {
  if (!smartPacing.value || !pacingSchedule.value) {
    return { speed: 1, regime: 'normal' }
  }
  return getPacingAtTime(pacingSchedule.value, playheadMs.value)
})

const effectiveSpeed = computed<number>(() => activePacing.value.speed * speed.value)

const pacingChipState = computed<{
  label: string
  tone: 'slowmo' | 'fastfwd' | 'normal'
  title: string
}>(() => {
  const eff = effectiveSpeed.value
  const speedText = eff < 1 ? `${eff.toFixed(2)}×` : `${eff.toFixed(1)}×`
  if (!smartPacing.value) {
    return {
      label: isZh.value ? `${speedText} 原速` : `${speedText} real`,
      tone: 'normal',
      title: isZh.value
        ? '均匀真实时间倍速回放'
        : 'Uniform real-time playback speed',
    }
  }
  const regime = activePacing.value.regime
  if (regime === 'slowmo') {
    return {
      label: isZh.value ? `${speedText} 慢放` : `${speedText} slow-mo`,
      tone: 'slowmo',
      title: isZh.value
        ? '智能变速：突发/阶段切换自动慢放'
        : 'Smart pacing: automatic slow-motion on bursts & phase transitions',
    }
  }
  if (regime === 'fastfwd' || regime === 'cruise') {
    return {
      label: isZh.value ? `${speedText} 快进` : `${speedText} fast-fwd`,
      tone: 'fastfwd',
      title: isZh.value
        ? '智能变速：静默/平稳段自动快进'
        : 'Smart pacing: automatic fast-forward across flatline / steady stretches',
    }
  }
  return {
    label: isZh.value ? `${speedText} 常速` : `${speedText} normal`,
    tone: 'normal',
    title: isZh.value
      ? '智能变速：常规活跃流速'
      : 'Smart pacing: normal speed on sustained multi-edge flow',
  }
})

const smoothedVisuals = computed<Record<string, SmoothedOperatorVisual>>(() => {
  if (!trace.value || trace.value.frames.length === 0) return {}
  if (prefersReducedMotion.value && currentFrame.value) {
    const out: Record<string, SmoothedOperatorVisual> = {}
    const inGap = currentFrame.value.inGlobalGap
    for (const [id, op] of Object.entries(currentFrame.value.operators)) {
      out[id] = {
        bytesOutPerS: inGap ? null : op.bytes_out_per_s,
        rowsOutPerS: inGap ? null : op.rows_out_per_s,
        activity: !inGap && op.active ? 1 : 0,
        active: !inGap && op.active,
        isDecayTail: false,
      }
    }
    return out
  }
  return computeSmoothedOperatorVisuals(trace.value, playheadMs.value)
})

const useThrottledText = computed(() => isPlaying.value && !isScrubbing.value && !prefersReducedMotion.value)

const textDisplayFrame = computed<InterpolatedFlowFrame | null>(() => {
  if (!trace.value || trace.value.frames.length === 0) return null
  if (!useThrottledText.value) return currentFrame.value
  return interpolateFrame(trace.value, throttledTextMs.value)
})

const throttledVisuals = computed<Record<string, SmoothedOperatorVisual>>(() => {
  if (!trace.value || trace.value.frames.length === 0) return {}
  if (!useThrottledText.value) return smoothedVisuals.value
  return computeSmoothedOperatorVisuals(trace.value, throttledTextMs.value)
})

const heatColorMode = computed<HeatColorMode>(() => (isDarkMode.value ? 'dark' : 'light'))

const threadHeatMatrix = computed<ThreadHeatMatrix | null>(() => {
  if (!trace.value) return null
  return buildThreadHeatMatrix(trace.value)
})

const heatRowGeom = computed<HeatStripRowGeometry>(() => {
  const mat = threadHeatMatrix.value
  if (!mat) return computeHeatStripRowGeometry(0, 0)
  return computeHeatStripRowGeometry(mat.rowCount, mat.mainRowCount, {
    mainRowH: 13,
    workerRowH: 10,
    mainGapH: 7,
  })
})

const heatLegendGradient = computed<string>(() => buildHeatLegendGradient(heatColorMode.value))

const threadActivity = computed<ThreadActivitySummary | null>(() => {
  const mat = threadHeatMatrix.value
  if (!mat) return null
  const t = useThrottledText.value ? throttledTextMs.value : displayTimeMs.value
  return computeThreadActivityAtTime(mat, t, cursorState.value.inGlobalGap)
})

const threadActivityLabel = computed<string>(() => {
  const act = threadActivity.value
  if (!act) return ''
  if (cursorState.value.inGlobalGap) {
    return isZh.value ? '采样缺口' : 'sample gap'
  }
  return isZh.value
    ? `${act.activeThreads} / ${act.totalThreads} 活跃`
    : `${act.activeThreads} / ${act.totalThreads} active`
})

const operatorThreadHeat = computed<Record<string, OperatorThreadHeat>>(() => {
  const tr = trace.value
  const mat = threadHeatMatrix.value
  if (!tr || !mat) return {}
  return computeOperatorThreadHeat(tr, mat, playheadMs.value, {
    smooth: isPlaying.value && !isScrubbing.value && !prefersReducedMotion.value,
    inGlobalGap: cursorState.value.inGlobalGap,
  })
})

const throttledOperatorThreadHeat = computed<Record<string, OperatorThreadHeat>>(() => {
  const tr = trace.value
  const mat = threadHeatMatrix.value
  if (!tr || !mat) return {}
  if (!useThrottledText.value) return operatorThreadHeat.value
  return computeOperatorThreadHeat(tr, mat, throttledTextMs.value, {
    smooth: true,
    inGlobalGap: cursorState.value.inGlobalGap,
  })
})

const operatorHeatColorsMap = computed<Record<string, OperatorCardHeatColors | null>>(() => {
  const out: Record<string, OperatorCardHeatColors | null> = {}
  const heatMap = operatorThreadHeat.value
  const mode = heatColorMode.value
  for (const [id, heat] of Object.entries(heatMap)) {
    out[id] = sampleOperatorCardHeatColors(heat, mode)
  }
  return out
})

function opHeatColors(opId: string): OperatorCardHeatColors | null {
  return operatorHeatColorsMap.value[opId] ?? null
}

function nodeThreadBadge(opId: string): {
  label: string
  width: number
  fill: string
  stroke: string
  text: string
  isStall: boolean
} | null {
  const heat = throttledOperatorThreadHeat.value[opId]
  if (!heat || heat.threadCount <= 0) return null
  const colors = sampleOperatorCardHeatColors(heat, heatColorMode.value)
  if (!colors) return null
  const label = `${heat.threadCount}t`
  const width = label.length >= 3 ? 25 : 20
  return {
    label,
    width,
    fill: colors.badgeFill,
    stroke: colors.badgeStroke,
    text: colors.badgeText,
    isStall: heat.isSingleThreadHot,
  }
}

const activePipelines = computed<Set<number>>(() => {
  const set = new Set<number>()
  if (!currentFrame.value || cursorState.value.inGlobalGap) return set
  for (const [id, op] of Object.entries(currentFrame.value.operators)) {
    const heat = operatorThreadHeat.value[id]
    if (op.active || smoothedVisuals.value[id]?.active || (heat && heat.threadCount > 0)) {
      set.add(op.pipeline)
    }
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

const headerDurationLabel = computed(() => {
  if (!trace.value) return ''
  const ms = trace.value.durationMs
  return ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${Math.round(ms)} ms`
})

const headerCapacityLabel = computed(() => {
  if (!trace.value) return ''
  const wCount = trace.value.header.workers.length
  const cores = trace.value.workerCoreCount
  if (cores > 0) {
    if (wCount <= 1) {
      return isZh.value ? `${cores} 核` : `${cores} cores`
    }
    return isZh.value ? `${wCount} 个 worker · ${cores} 核` : `${wCount} workers · ${cores} cores`
  }
  if (isZh.value) return `${wCount} 个 worker`
  return wCount === 1 ? '1 worker' : `${wCount} workers`
})

const hasDiskActivity = computed(() => (trace.value?.maxDiskBytes ?? 0) > 0)
const hasS3Activity = computed(() => (trace.value?.maxS3Bytes ?? 0) > 0)
const kpiCount = computed(() => 2 + (hasDiskActivity.value ? 1 : 0) + (hasS3Activity.value ? 1 : 0))

const isRealQ9 = computed(
  () =>
    REAL_Q9_HASHES.has(trace.value?.header.queryHash ?? '') ||
    ((activeSource.value === 'q9' || activeSource.value === 'q9-before') &&
      trace.value?.header.synthetic === false),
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

const kpiPeakEdge = computed<{
  rate: number | null
  from: string | null
  to: string | null
  label: string
}>(() => {
  const f = textDisplayFrame.value
  if (!trace.value || !f || f.inGlobalGap) {
    return { rate: null, from: null, to: null, label: '' }
  }
  if (!useThrottledText.value) {
    const label =
      f.peak_edge_from && f.peak_edge_to
        ? `${opLabelById(f.peak_edge_from)} → ${opLabelById(f.peak_edge_to)}`
        : ''
    return {
      rate: f.peak_edge_bytes_per_s,
      from: f.peak_edge_from,
      to: f.peak_edge_to,
      label,
    }
  }
  const vis = throttledVisuals.value
  let bestRate = 0
  let bestFrom: string | null = null
  let bestTo: string | null = null
  for (const dst of trace.value.header.plan) {
    for (const srcId of dst.children) {
      const r = vis[srcId]?.bytesOutPerS ?? 0
      if (r > bestRate) {
        bestRate = r
        bestFrom = srcId
        bestTo = dst.id
      }
    }
  }
  const label = bestFrom && bestTo ? `${opLabelById(bestFrom)} → ${opLabelById(bestTo)}` : ''
  return { rate: bestRate, from: bestFrom, to: bestTo, label }
})

const peakEdgeLabel = computed<string>(() => kpiPeakEdge.value.label)

interface PrimaryHeroEdgeInfo {
  edge: PositionedEdge
  maxRawBytesPerS: number
  maxSmoothedBytesPerS: number
  peakFrameIdx: number
  peakMult: number
  fixedPillW: number
  edgeLabel: string
}

/**
 * Anchors the primary hero edge & `Peak · ...` callout pill stably once per trace
 * so it never teleports between unrelated edges during playback.
 */
const primaryHeroEdgeInfo = computed<PrimaryHeroEdgeInfo | null>(() => {
  if (!trace.value || trace.value.frames.length === 0) return null
  const layout = dagLayout.value
  const frames = trace.value.frames

  let best: PrimaryHeroEdgeInfo | null = null
  for (const edge of layout.edges) {
    if (edge.orientation !== 'horizontal') continue
    const cardBottom = edge.midY + layout.nodeHeight / 2
    const blockedBelow = layout.nodes.some(
      (n) => n.y >= cardBottom - 2 && n.x < edge.midX + 60 && n.x + n.width > edge.midX - 60,
    )
    if (blockedBelow) continue

    let maxRaw = 0
    let peakIdx = 0
    for (let i = 0; i < frames.length; i++) {
      const r = frames[i].operators[edge.from]?.bytes_out_per_s ?? 0
      if (r > maxRaw) {
        maxRaw = r
        peakIdx = i
      }
    }
    if (maxRaw <= 0) continue

    if (!best || maxRaw > best.maxRawBytesPerS) {
      const peakVis = computeSmoothedOperatorVisuals(trace.value, frames[peakIdx].t_ms)[edge.from]
      const maxSmoothed = Math.max(peakVis?.bytesOutPerS ?? 0, maxRaw * 0.5)
      const peakFrame = frames[peakIdx]
      const planNode = trace.value.header.plan.find((n) => n.id === edge.from)
      let baseRate = 0
      if (planNode && planNode.children.length > 0) {
        const probeChild =
          planNode.children.find((cid) => {
            const cn = trace.value!.header.plan.find((p) => p.id === cid)
            return cn && cn.pipeline === planNode.pipeline
          }) ?? planNode.children[0]
        baseRate = peakFrame.operators[probeChild]?.bytes_out_per_s ?? 0
      }
      const peakMult = baseRate > 0 ? Math.round(maxRaw / baseRate) : 0
      const peakRateText = formatByteRate(maxRaw)
      const sampleLabel =
        peakMult >= 2
          ? isZh.value
            ? `峰值 · ${peakRateText} (${peakMult}×)`
            : `Peak · ${peakRateText} (${peakMult}×)`
          : isZh.value
            ? `峰值 · ${peakRateText}`
            : `Peak · ${peakRateText}`
      const fixedPillW = Math.max(106, Math.round(sampleLabel.length * 6.5 + 22))
      best = {
        edge,
        maxRawBytesPerS: maxRaw,
        maxSmoothedBytesPerS: maxSmoothed,
        peakFrameIdx: peakIdx,
        peakMult,
        fixedPillW,
        edgeLabel: `${opLabelById(edge.from)} → ${opLabelById(edge.to)}`,
      }
    }
  }
  return best
})

/**
 * Overall query headline takeaway anchored stably to the full trace story
 * (never flips sentences back and forth mid-playback).
 */
const headlineTakeaway = computed<string>(() => {
  if (!trace.value) return ''
  const t = trace.value
  const frames = t.frames
  if (frames.length === 0) return ''

  if (isRealQ9.value) {
    let peakIdx = 0
    let peakRate = 0
    for (let i = 0; i < frames.length; i++) {
      const r = frames[i].operators.n9?.bytes_out_per_s ?? 0
      if (r > peakRate) {
        peakRate = r
        peakIdx = i
      }
    }
    const pf = frames[peakIdx]
    const inRate = pf?.operators.n8?.bytes_out_per_s ?? null
    const endRate = pf?.operators.n11?.bytes_out_per_s ?? null
    const mult = inRate && inRate > 0 && peakRate > 0 ? Math.round(peakRate / inRate) : 0
    const memPeak = formatBytes(t.maxMemoryBytes)
    const peakStr = formatByteRate(peakRate)
    const endStr = formatByteRate(endRate)
    const multEn = mult >= 2 ? ` ~${mult}×` : ''
    const multZh = mult >= 2 ? `约 ${mult}×` : ''
    const stallPhase = queryPhases.value.find((p) => p.kind === 'stall')
    if (stallPhase) {
      const stallSec = ((stallPhase.endMs - stallPhase.startMs) / 1000).toFixed(1)
      const stallRange = formatPhaseRangeSec(stallPhase.startMs, stallPhase.endMs)
      const multParen = mult >= 2 ? ` (${mult}×)` : ''
      return isZh.value
        ? `构建 5 张哈希表（${memPeak}）；${stallSec}s 单线程阻塞（${stallRange}）后探测达 ${peakStr}${multParen}。`
        : `5 build tables (${memPeak}); ${stallSec}s single-thread stall (${stallRange}) before ${peakStr} probe${multParen}.`
    }
    return isZh.value
      ? `构建 5 张哈希表（${memPeak}）；lineitem 探测扩增${multZh}至 ${peakStr}，Project 收窄至 ${endStr}。`
      : `5 build tables (${memPeak}); lineitem probe expands${multEn} to ${peakStr}, Project trims to ${endStr}.`
  }

  if (isRealQ1.value) {
    const peakStr = formatByteRate(t.maxEdgeBytesPerS)
    const lastRows = frames[frames.length - 1]?.operators.n3?.rows_out ?? 4
    return isZh.value
      ? `ParquetScan 最高以 ${peakStr} 解码 lineitem，HashAgg 将全量数据流归约为 ${formatExactInt(lastRows)} 行结果。`
      : `ParquetScan decodes lineitem up to ${peakStr}; HashAgg absorbs the entire stream into ${formatExactInt(lastRows)} output rows.`
  }

  const hero = primaryHeroEdgeInfo.value
  if (hero) {
    const peakStr = formatByteRate(hero.maxRawBytesPerS)
    return isZh.value
      ? `全程峰值流速 ${peakStr}（${hero.edgeLabel}），共 ${t.header.plan.length} 个算子 · ${formatTimeMs(t.durationMs)}。`
      : `Peak dataflow ${peakStr} on ${hero.edgeLabel} across ${t.header.plan.length} ops · ${formatTimeMs(t.durationMs)}.`
  }

  return isZh.value
    ? `${t.header.plan.length} 个算子执行轨迹 · 总耗时 ${formatTimeMs(t.durationMs)}。`
    : `${t.header.plan.length}-operator execution trace · ${formatTimeMs(t.durationMs)} total.`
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

function edgeMetrics(edge: PositionedEdge) {
  const src = opState(edge.from)
  const inGap = cursorState.value.inGlobalGap || Boolean(src?.has_gap)
  const vis = inGap ? null : (smoothedVisuals.value[edge.from] ?? null)
  const visualBytesPerS = vis?.bytesOutPerS ?? null
  const visualRowsPerS = vis?.rowsOutPerS ?? null
  const activity = vis?.activity ?? 0
  const active =
    !inGap &&
    Boolean(vis?.active) &&
    activity > 0.02 &&
    ((visualBytesPerS !== null && visualBytesPerS > 0) || (visualRowsPerS !== null && visualRowsPerS > 0))

  // Strictly global fixed edge width scale (NEVER re-normalized per frame!).
  const width =
    active && trace.value
      ? computeEdgeStrokeWidth(
          visualBytesPerS,
          visualRowsPerS,
          trace.value.maxEdgeBytesPerS,
          trace.value.maxEdgeRowsPerS,
        )
      : 1.5

  // Highlight the primary peak edge (or current active peak when above 15% of global max).
  const isPrimaryHero =
    primaryHeroEdgeInfo.value !== null &&
    primaryHeroEdgeInfo.value.edge.from === edge.from &&
    primaryHeroEdgeInfo.value.edge.to === edge.to
  const isPeak =
    active &&
    (isPrimaryHero ||
      (visualBytesPerS !== null &&
        trace.value !== null &&
        trace.value.maxEdgeBytesPerS > 0 &&
        visualBytesPerS >= trace.value.maxEdgeBytesPerS * 0.45))

  const flowSpeed =
    active && trace.value
      ? computeEdgeFlowSpeed(
          visualBytesPerS,
          visualRowsPerS,
          trace.value.maxEdgeBytesPerS,
          trace.value.maxEdgeRowsPerS,
        )
      : 0

  // Displayed edge rate text: throttled at ~4.5 Hz during playback using smoothed values;
  // exact instantaneous values when paused or manually scrubbing.
  let displayBytesPerS: number | null = null
  let displayRowsPerS: number | null = null
  if (!inGap) {
    if (useThrottledText.value) {
      const tVis = throttledVisuals.value[edge.from]
      displayBytesPerS = tVis?.bytesOutPerS ?? null
      displayRowsPerS = tVis?.rowsOutPerS ?? null
    } else {
      const rawBytes = src?.bytes_out_per_s ?? null
      const rawRows = src?.rows_out_per_s ?? null
      displayBytesPerS = rawBytes !== null && rawBytes > 0 ? rawBytes : vis?.isDecayTail ? visualBytesPerS : rawBytes
      displayRowsPerS = rawRows !== null && rawRows > 0 ? rawRows : vis?.isDecayTail ? visualRowsPerS : rawRows
    }
  }

  let rateLabel = ''
  if (active && activity >= 0.16) {
    if (displayBytesPerS !== null && displayBytesPerS >= 1000) {
      rateLabel = formatByteRate(displayBytesPerS)
    } else if (displayRowsPerS !== null && displayRowsPerS >= 1) {
      rateLabel = formatRowRate(displayRowsPerS)
    }
  }
  return {
    active,
    activity,
    width,
    bytesPerS: displayBytesPerS,
    rowsPerS: displayRowsPerS,
    isPeak,
    rateLabel,
    flowSpeed,
  }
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
  if (split) {
    const probeText = split.probe
      ? `Probe ${formatByteRate(cursorState.value.inGlobalGap ? null : split.probe.bytes_out_per_s)}`
      : ''
    const buildText = split.builds
      .map((b) => `Build(${b.op}) ${formatBytes(b.bytes_out)}`)
      .join(', ')
    const outText = `Out ${formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)}`
    return `${node.id} · P${node.pipeline} · ${pct} · ${status} · ${probeText} · ${buildText} · ${outText}`
  }
  const singleIn = effectiveSingleInputRates(op)
  const inText = `In ${formatByteRate(singleIn.bytesInPerS)}`
  const outText = `Out ${formatByteRate(cursorState.value.inGlobalGap ? null : op.bytes_out_per_s)}`
  return `${node.id} · P${node.pipeline} · ${pct} · ${status} · ${inText} · ${outText}`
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
  const hero = primaryHeroEdgeInfo.value
  if (!hero) return null

  const { edge, maxSmoothedBytesPerS, fixedPillW } = hero
  const vis = smoothedVisuals.value[edge.from]
  const visRate = vis?.bytesOutPerS ?? 0
  if (!vis?.active || visRate <= 0 || maxSmoothedBytesPerS <= 0) return null

  // Smoothly fade in as the primary hero edge ramps toward its peak (never teleports!).
  const ratioToOwnPeak = visRate / maxSmoothedBytesPerS
  const opacity = Math.max(0, Math.min(1, (ratioToOwnPeak - 0.12) / 0.43))
  if (opacity <= 0.02) return null

  const dispRate = useThrottledText.value
    ? (throttledVisuals.value[edge.from]?.bytesOutPerS ?? visRate)
    : (currentFrame.value.operators[edge.from]?.bytes_out_per_s ?? visRate)
  const rateText = formatByteRate(dispRate > 0 ? dispRate : visRate)

  let label = isZh.value ? `峰值 · ${rateText}` : `Peak · ${rateText}`
  if (hero.peakMult >= 2) {
    label = isZh.value
      ? `峰值 · ${rateText} (${hero.peakMult}×)`
      : `Peak · ${rateText} (${hero.peakMult}×)`
  }

  const m = edgeMetrics(edge)
  const cardBottom = edge.midY + dagLayout.value.nodeHeight / 2
  const halfW = fixedPillW / 2
  const pillX = Math.max(halfW + 8, Math.min(dagLayout.value.width - halfW - 8, edge.midX))
  const pillY = cardBottom + 21
  const tipY = edge.midY + m.width / 2 + 4
  return { edge, tipY, pillX, pillY, pillW: fixedPillW, label, opacity }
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
  threadSuffix: string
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

  const threadHeat = throttledOperatorThreadHeat.value[node.id]
  const threadSuffix =
    threadHeat && threadHeat.threadCount > 0
      ? isZh.value
        ? ` · ${threadHeat.threadCount} 线程`
        : ` · ${threadHeat.threadCount}t`
      : ''

  return { node, op, leftPct, topPct, placeBelow, summary, threadSuffix }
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

const INLINE_W = 480
const INLINE_H = 46
const INLINE_PAD_L = 8
const INLINE_PAD_R = 8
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
const inlineTimeTicks = computed<number[]>(() => computeTimeTicks(5, 0.55))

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

function buildSlowMoRectsForGeometry(
  padL: number,
  plotW: number,
): Array<{ key: string; x: number; w: number; startMs: number; endMs: number }> {
  const sched = pacingSchedule.value
  if (!sched || sched.slowMoBands.length === 0) return []
  return sched.slowMoBands.map((band, idx) => {
    const x1 = mapTimeToX(band.startMs, padL, plotW)
    const x2 = mapTimeToX(band.endMs, padL, plotW)
    const w = Math.max(2.5, x2 - x1)
    return {
      key: `slowmo-${idx}-${band.startMs}-${band.endMs}`,
      x: x1,
      w,
      startMs: band.startMs,
      endMs: band.endMs,
    }
  })
}

const swimSlowMoRects = computed(() => buildSlowMoRectsForGeometry(SWIM_PAD_L, SWIM_PLOT_W))
const inlineSlowMoRects = computed(() => buildSlowMoRectsForGeometry(INLINE_PAD_L, INLINE_PLOT_W))

const workerLanes = computed(() => {
  const scale = workerByteScale.value
  const f = textDisplayFrame.value
  return workerLaneGeometry.value.map((lane) => {
    const cur = f?.workers[lane.worker] ?? null
    const sample = !f || f.inGlobalGap ? null : (cur?.sample ?? null)
    const inGap = Boolean(f?.inGlobalGap) || Boolean(cur?.in_gap)
    const totalBytes = sample ? sample.mem_bytes + sample.disk_bytes + sample.s3_interval_bytes : 0
    // Keep playhead level bar synced to exact 60fps cursor position.
    const liveCur = currentFrame.value?.workers[lane.worker] ?? null
    const liveSample = cursorState.value.inGlobalGap ? null : (liveCur?.sample ?? null)
    const liveTotal = liveSample
      ? liveSample.mem_bytes + liveSample.disk_bytes + liveSample.s3_interval_bytes
      : 0
    const innerH = Math.max(8, lane.h - 6)
    const baselineY = lane.y + lane.h - 3
    const cursorH =
      !cursorState.value.inGlobalGap && liveTotal > 0
        ? Math.min(innerH, Math.max(1.5, (liveTotal / scale) * innerH))
        : 0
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
  const f = textDisplayFrame.value
  const cur = f?.workers[geom.worker] ?? null
  const sample = !f || f.inGlobalGap ? null : (cur?.sample ?? null)
  const inGap = Boolean(f?.inGlobalGap) || Boolean(cur?.in_gap)
  const totalBytes = sample ? sample.mem_bytes + sample.disk_bytes + sample.s3_interval_bytes : 0
  const liveCur = currentFrame.value?.workers[geom.worker] ?? null
  const liveSample = cursorState.value.inGlobalGap ? null : (liveCur?.sample ?? null)
  const liveTotal = liveSample
    ? liveSample.mem_bytes + liveSample.disk_bytes + liveSample.s3_interval_bytes
    : 0
  const innerH = Math.max(8, INLINE_BAR_H - 4)
  const baselineY = INLINE_PAD_T + INLINE_BAR_H - 2
  const cursorH =
    !cursorState.value.inGlobalGap && liveTotal > 0
      ? Math.min(innerH, Math.max(1.5, (liveTotal / workerByteScale.value) * innerH))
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

// ============================================================================
// Per-Thread CPU Heat Strip (HiDPI Canvas + 60fps Playhead Hairline + Hit-Test)
// ============================================================================

const heatColorLutCache: Record<HeatColorMode, string[]> = {
  light: Array.from({ length: 256 }, (_, i) => sampleThreadHeatColor(i / 255, 'light')),
  dark: Array.from({ length: 256 }, (_, i) => sampleThreadHeatColor(i / 255, 'dark')),
}

const heatPlayheadPx = computed<number>(() => {
  if (heatCanvasWidth.value <= 0) return 0
  return playheadFrac.value * heatCanvasWidth.value
})

const heatAxisTicks = computed<Array<{ t: number; pct: number; align: 'start' | 'mid' | 'end' }>>(() => {
  const mat = threadHeatMatrix.value
  if (!mat) return []
  const span = Math.max(1, timeDomainEnd.value - timeDomainStart.value)
  const ticks = timeTicks.value
  return ticks.map((t, idx) => {
    const pct = Math.max(0, Math.min(100, ((t - timeDomainStart.value) / span) * 100))
    const align: 'start' | 'mid' | 'end' =
      idx === 0 ? 'start' : idx === ticks.length - 1 && t === mat.maxT ? 'end' : 'mid'
    return { t, pct, align }
  })
})

function drawHeatCanvas() {
  const canvas = heatCanvasRef.value
  const mat = threadHeatMatrix.value
  const cssW = heatCanvasWidth.value
  if (!canvas || !mat || cssW <= 0) return

  const geom = heatRowGeom.value
  const cssH = geom.totalHeight
  if (cssH <= 0) return

  const dpr = typeof window !== 'undefined' ? Math.max(1, Math.min(3, window.devicePixelRatio || 1)) : 1
  const targetW = Math.round(cssW * dpr)
  const targetH = Math.round(cssH * dpr)
  if (canvas.width !== targetW || canvas.height !== targetH) {
    canvas.width = targetW
    canvas.height = targetH
  }

  const ctx = canvas.getContext('2d')
  if (!ctx) return
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)

  const mode = heatColorMode.value
  const dark = mode === 'dark'
  const lut = heatColorLutCache[mode]

  ctx.fillStyle = dark ? '#11161f' : '#f4f7fb'
  ctx.fillRect(0, 0, cssW, cssH)

  const { rowCount, colCount, cpuBusy, present, colStartFrac, colEndFrac, mainRowCount } = mat
  const colX1 = new Int32Array(colCount)
  const colW = new Int32Array(colCount)
  for (let c = 0; c < colCount; c++) {
    const x1 = Math.floor(colStartFrac[c] * cssW)
    const x2 = Math.ceil(colEndFrac[c] * cssW)
    colX1[c] = x1
    colW[c] = Math.max(1, x2 - x1)
  }

  for (let r = 0; r < rowCount; r++) {
    const y = geom.rowTops[r]
    const h = geom.rowHeights[r]
    const rowOffset = r * colCount
    for (let c = 0; c < colCount; c++) {
      const idx = rowOffset + c
      if (!present[idx]) continue
      const bucket = Math.max(0, Math.min(255, Math.round(cpuBusy[idx] * 255)))
      ctx.fillStyle = lut[bucket]
      ctx.fillRect(colX1[c], y, colW[c], h)
    }

    // Subtle scanline divider between worker rows for crisp row separation
    if (r >= mainRowCount && r < rowCount - 1) {
      ctx.fillStyle = dark ? 'rgba(9, 13, 20, 0.42)' : 'rgba(255, 255, 255, 0.45)'
      ctx.fillRect(0, y + h - 0.75, cssW, 0.75)
    }
  }

  // Subtle dashed separator between coordinator (`main`) and worker pool
  if (geom.separatorY !== null) {
    ctx.save()
    ctx.fillStyle = dark ? '#0d1016' : '#ffffff'
    ctx.fillRect(0, geom.rowTops[mainRowCount] - geom.mainGapH, cssW, geom.mainGapH)
    ctx.strokeStyle = dark ? 'rgba(148, 163, 184, 0.34)' : 'rgba(100, 116, 139, 0.35)'
    ctx.lineWidth = 1
    ctx.setLineDash([4, 3])
    ctx.beginPath()
    ctx.moveTo(0, geom.separatorY)
    ctx.lineTo(cssW, geom.separatorY)
    ctx.stroke()
    ctx.restore()
  }

  // Highlight missing-sample global gaps if present
  if (trace.value && trace.value.globalGaps.length > 0 && mat.durationMs > 0) {
    ctx.save()
    ctx.fillStyle = dark ? 'rgba(148, 163, 184, 0.14)' : 'rgba(100, 116, 139, 0.14)'
    for (const g of trace.value.globalGaps) {
      const gx1 = ((g.startMs - mat.minT) / mat.durationMs) * cssW
      const gx2 = ((g.endMs - mat.minT) / mat.durationMs) * cssW
      if (gx2 > gx1) {
        ctx.fillRect(gx1, 0, gx2 - gx1, cssH)
      }
    }
    ctx.restore()
  }

  // Subtle focus outline on hovered cell & row
  const hover = hoveredHeatCell.value
  if (hover && hover.rowIdx < rowCount && hover.colIdx < colCount) {
    const ry = geom.rowTops[hover.rowIdx]
    const rh = geom.rowHeights[hover.rowIdx]
    ctx.fillStyle = dark ? 'rgba(255, 255, 255, 0.08)' : 'rgba(15, 23, 42, 0.06)'
    ctx.fillRect(0, ry, cssW, rh)

    const cx = colX1[hover.colIdx]
    const cw = Math.max(3, colW[hover.colIdx])
    ctx.save()
    ctx.strokeStyle = dark ? '#f8fafc' : '#0f172a'
    ctx.lineWidth = 1.5
    ctx.strokeRect(
      Math.max(0.75, Math.min(cssW - cw - 0.75, cx)) + 0.25,
      ry + 0.75,
      Math.max(2, cw - 0.5),
      Math.max(2, rh - 1.5),
    )
    ctx.restore()
  }
}

watch(
  heatPlotWrapRef,
  (el) => {
    if (heatResizeObserver) {
      heatResizeObserver.disconnect()
      heatResizeObserver = null
    }
    if (!el) {
      heatCanvasWidth.value = 0
      return
    }
    const updateWidth = () => {
      const rect = el.getBoundingClientRect()
      const w = Math.floor(rect.width)
      if (w > 0 && w !== heatCanvasWidth.value) {
        heatCanvasWidth.value = w
      }
    }
    updateWidth()
    if (typeof ResizeObserver !== 'undefined') {
      heatResizeObserver = new ResizeObserver(updateWidth)
      heatResizeObserver.observe(el)
    }
  },
  { flush: 'post' },
)

watch(
  [threadHeatMatrix, heatColorMode, heatCanvasWidth, hoveredHeatCell],
  () => {
    drawHeatCanvas()
  },
  { flush: 'post' },
)

function updateHeatHoverFromPointer(event: PointerEvent) {
  const mat = threadHeatMatrix.value
  const wrap = heatPlotWrapRef.value
  if (!mat || !wrap) return
  const rect = wrap.getBoundingClientRect()
  if (rect.width <= 0 || rect.height <= 0) return
  const xPx = event.clientX - rect.left
  const yPx = event.clientY - rect.top
  const normX = Math.max(0, Math.min(1, xPx / rect.width))
  const hit = hitTestThreadHeatMatrix(mat, heatRowGeom.value, normX, yPx)
  hoveredHeatCell.value = hit
  heatHoveredOpId.value = hit && hit.present ? hit.op : null
  heatHoverPointer.value = hit ? { x: xPx, y: yPx } : null
}

function scrubFromHeatPointer(event: PointerEvent) {
  if (!trace.value || !heatPlotWrapRef.value) return
  const rect = heatPlotWrapRef.value.getBoundingClientRect()
  if (rect.width <= 0) return
  const rel = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width))
  const rawT = trace.value.minT + rel * trace.value.durationMs
  syncPlayheadImmediate(Math.max(trace.value.minT, Math.min(trace.value.maxT, rawT)))
}

function onHeatPointerDown(event: PointerEvent) {
  if (!trace.value || !threadHeatMatrix.value) return
  stopPlayback()
  isScrubbing.value = true
  scrubTarget.value = 'heat'
  ;(event.currentTarget as Element).setPointerCapture(event.pointerId)
  scrubFromHeatPointer(event)
  updateHeatHoverFromPointer(event)
}

function onHeatPointerMove(event: PointerEvent) {
  if (isScrubbing.value && scrubTarget.value === 'heat') {
    scrubFromHeatPointer(event)
  }
  updateHeatHoverFromPointer(event)
}

function onHeatPointerUp(event: PointerEvent) {
  if (isScrubbing.value && scrubTarget.value === 'heat') {
    isScrubbing.value = false
    try {
      ;(event.currentTarget as Element).releasePointerCapture(event.pointerId)
    } catch {
      // Ignore if capture was already released.
    }
  }
}

function onHeatPointerLeave() {
  if (isScrubbing.value && scrubTarget.value === 'heat') return
  hoveredHeatCell.value = null
  heatHoveredOpId.value = null
  heatHoverPointer.value = null
}

const hoveredHeatTooltip = computed<{
  threadId: string
  timeLabel: string
  cpuLabel: string
  opLabel: string
  isIdle: boolean
  swatchColor: string
  style: Record<string, string>
} | null>(() => {
  const hit = hoveredHeatCell.value
  const ptr = heatHoverPointer.value
  const plotW = heatCanvasWidth.value
  const plotH = heatRowGeom.value.totalHeight
  if (!hit || !ptr || plotW <= 0 || plotH <= 0) return null

  const opLabel = hit.op
    ? `${opLabelById(hit.op)} (${hit.op})`
    : isZh.value
      ? '空闲'
      : 'idle'

  const estTipW = 224
  const estTipH = 54
  const pad = 8
  const preferRight = ptr.x + 12 + estTipW <= plotW - pad

  const rowTop = heatRowGeom.value.rowTops[hit.rowIdx]
  const rowBottom = rowTop + heatRowGeom.value.rowHeights[hit.rowIdx]
  const placeBelow = rowTop < estTipH + pad + 4
  const rawTop = placeBelow ? rowBottom + 8 : rowTop - estTipH - 8
  const topPx = Math.max(4, Math.min(Math.max(4, plotH - estTipH - 4), rawTop))

  const style: Record<string, string> = {
    top: `${Math.round(topPx)}px`,
  }
  if (preferRight) {
    style.left = `${Math.round(Math.max(pad, ptr.x + 12))}px`
  } else {
    style.right = `${Math.round(Math.max(pad, plotW - ptr.x + 12))}px`
  }

  return {
    threadId: hit.row.id,
    timeLabel: formatTimeMs(hit.tMs),
    cpuLabel: `${formatPercent(hit.cpuBusy)} CPU`,
    opLabel,
    isIdle: hit.op === null,
    swatchColor: sampleThreadHeatColor(hit.cpuBusy, heatColorMode.value),
    style,
  }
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
  syncPlayheadImmediate(Math.max(trace.value.minT, Math.min(trace.value.maxT, rawT)))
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
  if (!isScrubbing.value || scrubTarget.value === 'heat') return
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
  if (Number.isFinite(val)) syncPlayheadImmediate(val)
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
          <span>{{ headerCapacityLabel }}</span>
          <span>·</span>
          <span>{{ trace.header.sample_ms }} ms</span>
          <span>·</span>
          <span>{{ headerDurationLabel }}</span>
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
          <button
            type="button"
            class="filter-pill"
            :class="{ active: activeSource === 'q9-before' }"
            @click="loadPreset('q9-before')"
          >
            {{ isZh ? PRESETS['q9-before'].labelZh : PRESETS['q9-before'].labelEn }}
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
      <!-- Compact 2-KPI Strip (Active edge flow + Memory by default; Disk/S3 only when > 0) -->
      <dl class="bench-kpis flow-kpis" :style="{ '--kpi-cols': String(kpiCount) }">
        <div class="bench-kpi">
          <dt :title="peakEdgeKpiTooltip">
            <span class="swatch swatch-goose" />
            <span>{{ isZh ? '当前边流量' : 'Active edge flow' }}</span>
            <span v-if="trace.maxEdgeBytesPerS > 0" class="flow-kpi-edge-peak">
              {{ isZh ? `峰值 ${formatByteRate(trace.maxEdgeBytesPerS)}` : `peak ${formatByteRate(trace.maxEdgeBytesPerS)}` }}
            </span>
            <span class="flow-kpi-info" :title="peakEdgeKpiTooltip" aria-hidden="true">?</span>
          </dt>
          <dd class="bench-kpi-val flow-kpi-val-row">
            <span class="accent-num">
              {{ kpiPeakEdge.rate === null ? '—' : formatByteRate(kpiPeakEdge.rate) }}
            </span>
            <span
              class="flow-kpi-edge"
              :class="{ 'is-empty': !peakEdgeLabel }"
              :title="peakEdgeLabel"
            >
              {{ peakEdgeLabel || '\u00A0' }}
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
            <span>
              {{ !textDisplayFrame || textDisplayFrame.inGlobalGap ? '—' : formatBytes(textDisplayFrame.total_mem_bytes) }}
            </span>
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
            <span>
              {{ !textDisplayFrame || textDisplayFrame.inGlobalGap ? '—' : formatBytes(textDisplayFrame.total_disk_bytes) }}
            </span>
          </dd>
        </div>

        <div v-if="hasS3Activity" class="bench-kpi">
          <dt
            :title="
              isZh
                ? `累计读取 ${formatBytes((textDisplayFrame ?? currentFrame).total_s3_bytes_read)}`
                : `Cumulative read ${formatBytes((textDisplayFrame ?? currentFrame).total_s3_bytes_read)}`
            "
          >
            <span class="swatch swatch-s3" />
            <span>{{ isZh ? 'S3 对象存储' : 'S3 / object store' }}</span>
            <span
              class="flow-kpi-info"
              :title="
                isZh
                  ? `累计读取 ${formatBytes((textDisplayFrame ?? currentFrame).total_s3_bytes_read)}`
                  : `Cumulative read ${formatBytes((textDisplayFrame ?? currentFrame).total_s3_bytes_read)}`
              "
              aria-hidden="true"
            >?</span>
          </dt>
          <dd class="bench-kpi-val">
            <span>
              {{ !textDisplayFrame || textDisplayFrame.inGlobalGap ? '—' : formatByteRate(textDisplayFrame.total_s3_bytes_per_s) }}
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
                    ? '边宽映射上游瞬时字节流速；虚线表示 Build 侧输入'
                    : 'Edge width encodes upstream bytes/s; dashed lines mark build inputs'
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

                <!-- Operator nodes (pure visual essentials: title + optional table/subtype) -->
                <g class="dag-nodes">
                  <g
                    v-for="node in dagLayout.nodes"
                    :key="node.id"
                    class="dag-node"
                    :class="{
                      'is-active':
                        (Boolean(opState(node.id)?.active) || Boolean(smoothedVisuals[node.id]?.active)) &&
                        !cursorState.inGlobalGap,
                      'is-thread-hot': Boolean(opHeatColors(node.id)),
                      'is-heat-hovered': heatHoveredOpId === node.id,
                      'is-done':
                        isOpCompleted(opState(node.id)) &&
                        !smoothedVisuals[node.id]?.active &&
                        !opHeatColors(node.id),
                      'is-idle':
                        (opState(node.id)?.progress ?? 0) === 0 &&
                        !opState(node.id)?.active &&
                        !smoothedVisuals[node.id]?.active &&
                        !opHeatColors(node.id),
                      'is-dimmed':
                        hasActivePipeline &&
                        !opState(node.id)?.active &&
                        !smoothedVisuals[node.id]?.active &&
                        !opHeatColors(node.id) &&
                        selectedOpId !== node.id &&
                        hoveredOpId !== node.id &&
                        heatHoveredOpId !== node.id,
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
                    <rect
                      v-if="opHeatColors(node.id)"
                      class="dag-node-heat-tint"
                      :x="node.x + 0.5"
                      :y="node.y + 0.5"
                      :width="node.width - 1"
                      :height="node.height - 1"
                      rx="7.5"
                      :fill="opHeatColors(node.id)!.fill"
                      :stroke="opHeatColors(node.id)!.stroke"
                      stroke-width="1.25"
                      pointer-events="none"
                    />

                    <!-- Operator title + optional table/subtype -->
                    <text
                      class="dag-node-title"
                      :x="node.x + node.width / 2"
                      :y="node.subtitle ? node.y + node.height / 2 - 3 : node.y + node.height / 2 + 4"
                      text-anchor="middle"
                    >
                      {{ node.title }}
                    </text>
                    <text
                      v-if="node.subtitle"
                      class="dag-node-sub"
                      :x="node.x + node.width / 2"
                      :y="node.y + node.height / 2 + 11"
                      text-anchor="middle"
                    >
                      {{ node.subtitle }}
                    </text>

                    <!-- Non-shifting thread-activity pill straddling top-right corner -->
                    <g
                      v-if="nodeThreadBadge(node.id)"
                      class="dag-node-thread-badge"
                      :class="{ 'is-stall': nodeThreadBadge(node.id)!.isStall }"
                      pointer-events="none"
                    >
                      <rect
                        :x="node.x + node.width - nodeThreadBadge(node.id)!.width + 2"
                        :y="node.y - 7"
                        :width="nodeThreadBadge(node.id)!.width"
                        height="14"
                        rx="7"
                        :fill="nodeThreadBadge(node.id)!.fill"
                        :stroke="nodeThreadBadge(node.id)!.stroke"
                        stroke-width="1"
                      />
                      <text
                        class="dag-thread-badge-text"
                        :x="node.x + node.width - nodeThreadBadge(node.id)!.width / 2 + 2"
                        :y="node.y + 3"
                        text-anchor="middle"
                        :fill="nodeThreadBadge(node.id)!.text"
                      >
                        {{ nodeThreadBadge(node.id)!.label }}
                      </text>
                    </g>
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
                  <span>{{ opStatusText(hoveredNodeData.op) }}{{ hoveredNodeData.threadSuffix }}</span>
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
              <span
                v-if="throttledOperatorThreadHeat[selectedOp.op]?.threadCount"
                class="flow-readout-tag flow-readout-thread-tag"
              >
                {{
                  isZh
                    ? `${throttledOperatorThreadHeat[selectedOp.op].threadCount} 活跃线程`
                    : `${throttledOperatorThreadHeat[selectedOp.op].threadCount} active thread${throttledOperatorThreadHeat[selectedOp.op].threadCount === 1 ? '' : 's'}`
                }}
              </span>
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

        <!-- Per-Thread CPU Heat Strip (ONLY rendered when trace contains per-thread telemetry) -->
        <div v-if="threadHeatMatrix" class="flow-panel flow-heat-panel">
          <div class="flow-heat-hd">
            <div class="flow-heat-hd-left">
              <h3 class="flow-heat-title">
                {{ isZh ? '线程 CPU 热度' : 'Worker / Thread CPU Heat' }}
              </h3>
              <span
                class="flow-heat-active-pill"
                :class="{
                  'is-stall': threadActivity?.isSingleThreadStall,
                  'is-zh': isZh,
                }"
                :title="
                  isZh
                    ? '当前时刻 CPU 忙度 ≥ 25% 的活跃线程数'
                    : 'Active threads (CPU busy >= 25%) at the playhead'
                "
              >
                {{ threadActivityLabel }}
              </span>
            </div>

            <div
              class="flow-heat-legend"
              :title="
                isZh
                  ? '点击或拖动热力图定位时间轴；悬停单元格查看线程、耗时与算子'
                  : 'Click or drag to scrub; hover any cell to inspect thread, timestamp, CPU, and operator'
              "
            >
              <span class="flow-heat-legend-bound">0%</span>
              <span class="flow-heat-legend-bar" :style="{ background: heatLegendGradient }" />
              <span class="flow-heat-legend-bound">100% CPU</span>
            </div>
          </div>

          <div class="flow-heat-body">
            <!-- Linear time axis ticks aligned 1:1 with canvas plot -->
            <div class="flow-heat-axis-row" aria-hidden="true">
              <div class="flow-heat-rail-spacer" />
              <div class="flow-heat-axis">
                <span
                  v-for="tick in heatAxisTicks"
                  :key="`htick-${tick.t}`"
                  class="flow-heat-tick"
                  :class="`is-${tick.align}`"
                  :style="{ left: `${tick.pct.toFixed(3)}%` }"
                >
                  {{ formatTimeMs(tick.t) }}
                </span>
              </div>
            </div>

            <!-- Rail + HiDPI Canvas + Continuous 60fps Playhead + Bounded Tooltip -->
            <div class="flow-heat-grid">
              <div
                class="flow-heat-rail"
                :style="{ height: `${heatRowGeom.totalHeight}px` }"
              >
                <span
                  v-for="(row, rIdx) in threadHeatMatrix.rows"
                  :key="row.key"
                  class="flow-heat-rail-label"
                  :class="{
                    'is-main': row.isMain,
                    'is-hovered': hoveredHeatCell?.rowIdx === rIdx,
                  }"
                  :style="{
                    top: `${heatRowGeom.rowTops[rIdx]}px`,
                    height: `${heatRowGeom.rowHeights[rIdx]}px`,
                  }"
                  :title="row.id"
                >
                  {{ row.shortLabel }}
                </span>
                <span
                  v-if="heatRowGeom.separatorY !== null"
                  class="flow-heat-rail-sep"
                  :style="{ top: `${heatRowGeom.separatorY}px` }"
                  aria-hidden="true"
                />
              </div>

              <div
                ref="heatPlotWrapRef"
                class="flow-heat-plot-wrap"
                :style="{ height: `${heatRowGeom.totalHeight}px` }"
                role="application"
                :aria-label="
                  isZh
                    ? '线程 CPU 热度时间轴矩阵（点击或拖动以定位，悬停查看单元格详情）'
                    : 'Per-thread CPU heat timeline matrix (click or drag to scrub, hover to inspect)'
                "
                @pointerdown="onHeatPointerDown"
                @pointermove="onHeatPointerMove"
                @pointerup="onHeatPointerUp"
                @pointercancel="onHeatPointerUp"
                @pointerleave="onHeatPointerLeave"
              >
                <canvas
                  ref="heatCanvasRef"
                  class="flow-heat-canvas"
                  :style="{ height: `${heatRowGeom.totalHeight}px` }"
                />

                <!-- Continuous 60fps playhead hairline (GPU-composited, zero canvas redraws) -->
                <div
                  class="flow-heat-playhead"
                  :style="{ transform: `translate3d(${heatPlayheadPx.toFixed(2)}px, 0, 0)` }"
                  aria-hidden="true"
                >
                  <span class="flow-heat-playhead-cap" />
                </div>

                <!-- Bounded cell hover tooltip (clamped inside container, never clips or shifts) -->
                <div
                  v-if="hoveredHeatTooltip"
                  class="flow-heat-tip"
                  :style="hoveredHeatTooltip.style"
                  role="tooltip"
                >
                  <div class="flow-heat-tip-top">
                    <span
                      class="flow-heat-tip-swatch"
                      :style="{ background: hoveredHeatTooltip.swatchColor }"
                    />
                    <strong class="flow-heat-tip-thread">{{ hoveredHeatTooltip.threadId }}</strong>
                    <span class="flow-heat-tip-sep">·</span>
                    <span class="flow-heat-tip-time">{{ hoveredHeatTooltip.timeLabel }}</span>
                  </div>
                  <div class="flow-heat-tip-bot">
                    <span class="flow-heat-tip-cpu">{{ hoveredHeatTooltip.cpuLabel }}</span>
                    <span class="flow-heat-tip-sep">·</span>
                    <span
                      class="flow-heat-tip-op"
                      :class="{ 'is-idle': hoveredHeatTooltip.isIdle }"
                    >
                      {{ hoveredHeatTooltip.opLabel }}
                    </span>
                  </div>
                </div>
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

                <!-- Smart-pacing slow-motion highlight bands (strictly linear in real time) -->
                <g v-if="smartPacing && swimSlowMoRects.length > 0" class="swim-slowmo-bands">
                  <template v-for="band in swimSlowMoRects" :key="`${lane.worker}-${band.key}`">
                    <rect
                      class="scrubber-slowmo-band"
                      :x="band.x"
                      :y="lane.y + 0.5"
                      :width="band.w"
                      :height="lane.h - 1"
                    >
                      <title>
                        {{
                          isZh
                            ? `高亮区 = ${SMART_SLOWMO_SPEED}× 慢放（${formatTimeMs(band.startMs)} – ${formatTimeMs(band.endMs)}）`
                            : `Highlighted = ${SMART_SLOWMO_SPEED}× slow-mo (${formatTimeMs(band.startMs)} – ${formatTimeMs(band.endMs)})`
                        }}
                      </title>
                    </rect>
                    <rect
                      class="scrubber-slowmo-cap"
                      :x="band.x"
                      :y="lane.y"
                      :width="band.w"
                      height="2"
                    />
                  </template>
                </g>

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

      <!-- Phase Chapter Jump Chips + Slow-Mo Track Legend -->
      <div v-if="queryPhases.length > 0" class="flow-phase-bar">
        <div
          class="flow-phase-chips"
          role="group"
          :aria-label="isZh ? '查询执行阶段跳转' : 'Query execution phase chapters'"
        >
          <span class="flow-phase-prefix">{{ isZh ? '阶段' : 'Phases' }}</span>
          <button
            v-for="phase in queryPhases"
            :key="phase.id"
            type="button"
            class="flow-phase-chip"
            :class="{ active: activePhaseId === phase.id, 'is-stall': phase.kind === 'stall' }"
            @click="jumpToPhase(phase)"
          >
            <span class="flow-phase-name">{{ isZh ? phase.labelZh : phase.labelEn }}</span>
            <span class="flow-phase-range">({{ formatPhaseRangeSec(phase.startMs, phase.endMs) }})</span>
          </button>
        </div>

        <span
          class="flow-slowmo-legend"
          :class="{ 'is-hidden': !smartPacing || !pacingSchedule || pacingSchedule.slowMoBands.length === 0 }"
          :title="
            isZh
              ? '时间轴保持真实毫秒线性刻度；高亮区间自动以 0.35× 慢放，静默段自动快进'
              : 'Scrubber axis stays linear in real milliseconds; highlighted bands auto-play at 0.35× slow-mo while flatlines fast-forward'
          "
        >
          <span class="swatch-slowmo" />
          {{
            isZh
              ? `高亮区 = ${SMART_SLOWMO_SPEED}× 慢放`
              : `Highlighted = ${SMART_SLOWMO_SPEED}× slow-mo`
          }}
        </span>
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

            <!-- Smart-pacing slow-motion highlight bands (strictly linear in real time) -->
            <g v-if="smartPacing && inlineSlowMoRects.length > 0" class="inline-slowmo-bands">
              <template v-for="band in inlineSlowMoRects" :key="band.key">
                <rect
                  class="scrubber-slowmo-band"
                  :x="band.x"
                  :y="INLINE_PAD_T + 0.5"
                  :width="band.w"
                  :height="INLINE_BAR_H - 1"
                >
                  <title>
                    {{
                      isZh
                        ? `高亮区 = ${SMART_SLOWMO_SPEED}× 慢放（${formatTimeMs(band.startMs)} – ${formatTimeMs(band.endMs)}）`
                        : `Highlighted = ${SMART_SLOWMO_SPEED}× slow-mo (${formatTimeMs(band.startMs)} – ${formatTimeMs(band.endMs)})`
                    }}
                  </title>
                </rect>
                <rect
                  class="scrubber-slowmo-cap"
                  :x="band.x"
                  :y="INLINE_PAD_T"
                  :width="band.w"
                  height="2.2"
                />
              </template>
            </g>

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
          <div
            class="flow-pacing-toggle"
            role="group"
            :aria-label="isZh ? '回放变速模式' : 'Playback pacing mode'"
          >
            <button
              type="button"
              class="flow-pacing-btn"
              :class="{ active: smartPacing }"
              :title="
                isZh
                  ? '智能变速：突发/阶段切换自动 0.35× 慢放，单线程阻塞保持 1.0× 原速，平稳段平滑快进'
                  : 'Smart pacing: 0.35× slow-mo on bursts & surges, 1.0× normal speed on single-thread stalls, smooth cruise on steady stretches'
              "
              @click="setSmartPacing(true)"
            >
              {{ isZh ? '智能变速' : 'Smart' }}
            </button>
            <button
              type="button"
              class="flow-pacing-btn"
              :class="{ active: !smartPacing }"
              :title="
                isZh
                  ? '原速模式：严格按真实墙钟 1× 匀速回放'
                  : 'Real-time mode: uniform 1× wall-clock playback'
              "
              @click="setSmartPacing(false)"
            >
              {{ isZh ? '原速' : 'Real-time' }}
            </button>
          </div>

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
            <span class="flow-time-cur" :style="{ width: maxTimeMinWidth }">{{ formatTimeMs(displayTimeMs) }}</span>
            <span class="flow-time-sep">/</span>
            <span class="flow-time-max">{{ formatTimeMs(trace.maxT) }}</span>
            <span
              class="flow-pacing-chip"
              :class="`is-${pacingChipState.tone}`"
              :title="pacingChipState.title"
            >
              {{ pacingChipState.label }}
            </span>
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
              格式 <code>{{ trace.header.format }}</code><template v-if="trace.header.commit && trace.header.commit !== 'unknown'">（commit <code>{{ trace.header.commit }}</code>）</template>：累计计数保留原值，瞬时速率在浏览器端由相邻样本计算；查询中途采样为无锁非原子快照（单输入算子瞬时入速以上游出速为界，查询结束时总行数与总字节数严格守恒）。超过 <code>1.5 × sample_ms</code> 的采样空窗以斜线缺口渲染，不做插值。支持拖放或点击「加载 .jsonl」导入任意采样文件。
            </template>
            <template v-else>
              Format <code>{{ trace.header.format }}</code><template v-if="trace.header.commit && trace.header.commit !== 'unknown'"> (commit <code>{{ trace.header.commit }}</code>)</template>: raw cumulative counters stay intact and instantaneous rates are derived client-side from adjacent samples. Mid-frame ticks are lock-free non-atomic snapshots (single-input rates are bounded by upstream output; end-of-query totals conserve rows and bytes exactly). Intervals wider than <code>1.5 × sample_ms</code> render as hatched gaps without interpolation. Drop or load any local <code>.jsonl</code> trace to inspect runs.
            </template>
          </p>
        </details>
      </footer>
    </template>
  </section>
</template>
