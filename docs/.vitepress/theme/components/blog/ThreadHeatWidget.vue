<script setup lang="ts">
// Thin blog wrapper around the flow replay's per-thread heat strip: it loads the two real
// Q9 traces shipped under /samples/flow/ and paints them with the same matrix, color ramp,
// row geometry, hit-test and operator-heat helpers that FlowReplay.vue uses.
import { useData, withBase } from 'vitepress'
import { computed, nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import { parseFlowJsonl, type ParsedFlowTrace } from '../../../flow/parser'
import {
  buildHeatLegendGradient,
  buildThreadHeatMatrix,
  computeHeatStripRowGeometry,
  computeOperatorThreadHeat,
  computeThreadActivityAtTime,
  hitTestThreadHeatMatrix,
  sampleThreadHeatColor,
  type HeatColorMode,
  type HeatStripRowGeometry,
  type ThreadHeatMatrix,
} from '../../../flow/threadHeat'

type TraceKey = 'before' | 'after'
type ViewMode = TraceKey | 'both'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const SOURCES: Record<TraceKey, { path: string; zh: string; en: string; replayQuery: string }> = {
  before: { path: '/samples/flow/q9-before251.real.jsonl', zh: '修复前', en: 'Before #251', replayQuery: 'q9-before' },
  after: { path: '/samples/flow/q9.real.jsonl', zh: '修复后', en: 'After #251', replayQuery: 'q9' },
}

/** A single-thread stall shorter than this is not annotated (10 frames at 20 ms). */
const MIN_STALL_FRAMES = 10

interface StallRun {
  startT: number
  endT: number
  frames: number
  op: string | null
}

interface Loaded {
  trace: ParsedFlowTrace
  matrix: ThreadHeatMatrix
  geom: HeatStripRowGeometry
  stalls: StallRun[]
}

const loaded = shallowRef<Partial<Record<TraceKey, Loaded>>>({})
const loadError = ref<string>('')
const mode = ref<ViewMode>('before')
const cursorT = ref<number>(4500)
const hoverRow = ref<number>(0)
const focusKey = ref<TraceKey>('before')
const isDark = ref(false)
const plotWidth = ref(0)

const canvasRefs: Partial<Record<TraceKey, HTMLCanvasElement | null>> = {}
const wrapRefs: Partial<Record<TraceKey, HTMLDivElement | null>> = {}
let resizeObserver: ResizeObserver | null = null
let themeObserver: MutationObserver | null = null

const visibleKeys = computed<TraceKey[]>(() => (mode.value === 'both' ? ['before', 'after'] : [mode.value]))
const colorMode = computed<HeatColorMode>(() => (isDark.value ? 'dark' : 'light'))
const legendGradient = computed(() => buildHeatLegendGradient(colorMode.value))

/** Shared time domain so the shorter "after" strip is visibly shorter. */
const domainMs = computed(() => {
  let max = 0
  for (const l of Object.values(loaded.value)) if (l) max = Math.max(max, l.trace.maxT)
  return max > 0 ? max : 6000
})

const axisTicks = computed(() => {
  const out: number[] = []
  for (let s = 0; s * 1000 <= domainMs.value; s++) out.push(s * 1000)
  return out
})

function opLabel(trace: ParsedFlowTrace, opId: string | null): string {
  if (!opId) return isZh.value ? '（无算子）' : '(no operator)'
  const node = trace.header.plan.find((n) => n.id === opId)
  if (!node) return opId
  return node.table && !node.kind.includes('(') ? `${node.kind}(${node.table})` : node.kind
}

function findStalls(matrix: ThreadHeatMatrix): StallRun[] {
  const runs: StallRun[] = []
  let start = -1
  const mainRow = matrix.rows.findIndex((r) => r.isMain)
  const close = (endCol: number) => {
    const frames = endCol - start + 1
    if (frames >= MIN_STALL_FRAMES) {
      const counts = new Map<string, number>()
      for (let c = start; c <= endCol; c++) {
        const op = mainRow >= 0 ? matrix.ops[mainRow * matrix.colCount + c] : null
        if (op) counts.set(op, (counts.get(op) ?? 0) + 1)
      }
      let op: string | null = null
      let best = 0
      for (const [k, v] of counts) if (v > best) [op, best] = [k, v]
      runs.push({ startT: matrix.timestamps[start], endT: matrix.timestamps[endCol], frames, op })
    }
    start = -1
  }
  for (let c = 0; c < matrix.colCount; c++) {
    const stall = computeThreadActivityAtTime(matrix, matrix.timestamps[c]).isSingleThreadStall
    if (stall && start < 0) start = c
    if (!stall && start >= 0) close(c - 1)
  }
  if (start >= 0) close(matrix.colCount - 1)
  return runs
}

async function loadAll() {
  const next: Partial<Record<TraceKey, Loaded>> = {}
  try {
    for (const key of Object.keys(SOURCES) as TraceKey[]) {
      const res = await fetch(withBase(SOURCES[key].path))
      if (!res.ok) throw new Error(`${SOURCES[key].path}: HTTP ${res.status}`)
      const trace = parseFlowJsonl(await res.text())
      const matrix = buildThreadHeatMatrix(trace)
      if (!matrix) throw new Error(`${SOURCES[key].path}: no per-thread samples`)
      const geom = computeHeatStripRowGeometry(matrix.rowCount, matrix.mainRowCount, {
        mainRowH: 12,
        workerRowH: 8,
        mainGapH: 6,
      })
      next[key] = { trace, matrix, geom, stalls: findStalls(matrix) }
    }
    loaded.value = next
  } catch (err) {
    loadError.value = err instanceof Error ? err.message : String(err)
  }
}

// ---------------------------------------------------------------------------
// Painting (same cell layout as FlowReplay's heat strip, scaled to a shared axis)
// ---------------------------------------------------------------------------

const lutCache: Record<HeatColorMode, string[]> = {
  light: Array.from({ length: 256 }, (_, i) => sampleThreadHeatColor(i / 255, 'light')),
  dark: Array.from({ length: 256 }, (_, i) => sampleThreadHeatColor(i / 255, 'dark')),
}

function traceWidthPx(l: Loaded): number {
  return plotWidth.value * (l.trace.maxT / domainMs.value)
}

function draw(key: TraceKey) {
  const canvas = canvasRefs[key]
  const l = loaded.value[key]
  const cssW = plotWidth.value
  if (!canvas || !l || cssW <= 0) return
  const { matrix: mat, geom } = l
  const cssH = geom.totalHeight
  const dpr = Math.max(1, Math.min(3, window.devicePixelRatio || 1))
  const tw = Math.round(cssW * dpr)
  const th = Math.round(cssH * dpr)
  if (canvas.width !== tw || canvas.height !== th) {
    canvas.width = tw
    canvas.height = th
  }
  const ctx = canvas.getContext('2d')
  if (!ctx) return
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  ctx.clearRect(0, 0, cssW, cssH)

  const dark = colorMode.value === 'dark'
  const lut = lutCache[colorMode.value]
  const w = traceWidthPx(l)
  ctx.fillStyle = dark ? '#11161f' : '#f4f7fb'
  ctx.fillRect(0, 0, w, cssH)

  const { rowCount, colCount, cpuBusy, present, colStartFrac, colEndFrac, mainRowCount } = mat
  for (let r = 0; r < rowCount; r++) {
    const y = geom.rowTops[r]
    const h = geom.rowHeights[r]
    for (let c = 0; c < colCount; c++) {
      const idx = r * colCount + c
      if (!present[idx]) continue
      const x1 = Math.floor(colStartFrac[c] * w)
      const x2 = Math.ceil(colEndFrac[c] * w)
      ctx.fillStyle = lut[Math.max(0, Math.min(255, Math.round(cpuBusy[idx] * 255)))]
      ctx.fillRect(x1, y, Math.max(1, x2 - x1), h)
    }
    if (r >= mainRowCount && r < rowCount - 1) {
      ctx.fillStyle = dark ? 'rgba(9, 13, 20, 0.42)' : 'rgba(255, 255, 255, 0.45)'
      ctx.fillRect(0, y + h - 0.75, w, 0.75)
    }
  }

  // Sample gaps (> 1.5 × sample_ms): hatched, never interpolated.
  if (l.trace.globalGaps.length > 0 && mat.durationMs > 0) {
    ctx.save()
    ctx.strokeStyle = dark ? 'rgba(148, 163, 184, 0.45)' : 'rgba(100, 116, 139, 0.45)'
    ctx.lineWidth = 1
    for (const g of l.trace.globalGaps) {
      const gx1 = ((g.startMs - mat.minT) / mat.durationMs) * w
      const gx2 = ((g.endMs - mat.minT) / mat.durationMs) * w
      ctx.save()
      ctx.beginPath()
      ctx.rect(gx1, 0, gx2 - gx1, cssH)
      ctx.clip()
      ctx.fillStyle = dark ? '#181d23' : '#ffffff'
      ctx.fillRect(gx1, 0, gx2 - gx1, cssH)
      ctx.beginPath()
      for (let x = gx1 - cssH; x < gx2; x += 5) {
        ctx.moveTo(x, cssH)
        ctx.lineTo(x + cssH, 0)
      }
      ctx.stroke()
      ctx.restore()
    }
    ctx.restore()
  }

  // Selected thread row.
  const row = hoverRow.value
  if (row >= 0 && row < rowCount) {
    ctx.fillStyle = dark ? 'rgba(255, 255, 255, 0.10)' : 'rgba(15, 23, 42, 0.07)'
    ctx.fillRect(0, geom.rowTops[row], w, geom.rowHeights[row])
  }
}

function drawAll() {
  for (const k of visibleKeys.value) draw(k)
}

function setCanvas(key: TraceKey, el: unknown) {
  canvasRefs[key] = (el as HTMLCanvasElement | null) ?? null
}
function setWrap(key: TraceKey, el: unknown) {
  const node = (el as HTMLDivElement | null) ?? null
  const prev = wrapRefs[key]
  if (prev && prev !== node && resizeObserver) resizeObserver.unobserve(prev)
  wrapRefs[key] = node
  if (node) {
    if (resizeObserver) resizeObserver.observe(node)
    const w = Math.floor(node.getBoundingClientRect().width)
    if (w > 0) plotWidth.value = w
  }
}

watch([loaded, colorMode, plotWidth, hoverRow, visibleKeys], () => nextTick(drawAll), { flush: 'post' })

// ---------------------------------------------------------------------------
// Interaction: hover/tap/drag a cell, or use the slider
// ---------------------------------------------------------------------------

let dragging = false

function pointAt(key: TraceKey, e: PointerEvent) {
  const l = loaded.value[key]
  const wrap = wrapRefs[key]
  if (!l || !wrap) return
  const rect = wrap.getBoundingClientRect()
  const x = e.clientX - rect.left
  const y = e.clientY - rect.top
  const t = Math.max(0, Math.min(domainMs.value, (x / rect.width) * domainMs.value))
  cursorT.value = Math.round(t)
  focusKey.value = key
  const w = traceWidthPx(l)
  if (w <= 0) return
  const hit = hitTestThreadHeatMatrix(l.matrix, l.geom, Math.min(1, x / w), y)
  if (hit) hoverRow.value = hit.rowIdx
}

function onDown(key: TraceKey, e: PointerEvent) {
  dragging = true
  ;(e.currentTarget as Element).setPointerCapture?.(e.pointerId)
  pointAt(key, e)
}
function onMove(key: TraceKey, e: PointerEvent) {
  if (dragging || e.pointerType === 'mouse') pointAt(key, e)
}
function onUp() {
  dragging = false
}
function onSlider(e: Event) {
  cursorT.value = Number((e.target as HTMLInputElement).value)
}
function setMode(m: ViewMode) {
  mode.value = m
  if (m !== 'both') focusKey.value = m
}

function playheadPx(): number {
  return (cursorT.value / domainMs.value) * plotWidth.value
}

function stallBox(l: Loaded, s: StallRun) {
  const left = (s.startT / domainMs.value) * 100
  const width = ((s.endT - s.startT + l.matrix.sampleMs) / domainMs.value) * 100
  return { left: `${left}%`, width: `${width}%` }
}

/** Keep the stall label inside the figure: right-align it when the run sits in the right half. */
function stallTextClass(s: StallRun): string {
  const mid = (s.startT + s.endT) / 2 / domainMs.value
  return mid > 0.55 ? 'is-right' : mid < 0.3 ? 'is-left' : ''
}

function stallLabel(l: Loaded, s: StallRun): string {
  const sec = (Math.round((s.endT - s.startT) / 10) / 100).toFixed(2)
  const op = opLabel(l.trace, s.op)
  return isZh.value ? `${sec} s：只有 main 在跑 ${op}` : `${sec} s: only main runs ${op}`
}

function fmtPct(v: number): string {
  return `${(v * 100).toFixed(1)}%`
}

interface Readout {
  key: TraceKey
  name: string
  ended: boolean
  t: number
  active: string
  stall: boolean
  thread: string
  threadOp: string
  threadCpu: string
  ops: string
}

const readouts = computed<Readout[]>(() => {
  const out: Readout[] = []
  for (const key of visibleKeys.value) {
    const l = loaded.value[key]
    if (!l) continue
    const name = isZh.value ? SOURCES[key].zh : SOURCES[key].en
    const ended = cursorT.value > l.trace.maxT
    const t = Math.min(cursorT.value, l.trace.maxT)
    const act = computeThreadActivityAtTime(l.matrix, t)
    const c = act.colIndex
    const row = Math.max(0, Math.min(l.matrix.rowCount - 1, hoverRow.value))
    const idx = row * l.matrix.colCount + c
    const heat = computeOperatorThreadHeat(l.trace, l.matrix, t, { smooth: false })
    const ops = Object.values(heat)
      .filter((h) => h.threadCount > 0)
      .sort((a, b) => b.busyThreads - a.busyThreads)
      .slice(0, 3)
      .map((h) => `${opLabel(l.trace, h.op)} ${h.threadCount}t`)
      .join(', ')
    out.push({
      key,
      name,
      ended,
      t: l.matrix.timestamps[c],
      active: `${act.activeThreads} / ${act.totalThreads}`,
      stall: act.isSingleThreadStall,
      thread: l.matrix.rows[row].id,
      threadOp: l.matrix.present[idx] ? opLabel(l.trace, l.matrix.ops[idx]) : '—',
      threadCpu: l.matrix.present[idx] ? fmtPct(l.matrix.cpuBusy[idx]) : '—',
      ops: ops || (isZh.value ? '无' : 'none'),
    })
  }
  return out
})

const replayHref = computed(() => {
  const q = SOURCES[focusKey.value].replayQuery
  const t = Math.round(Math.min(cursorT.value, loaded.value[focusKey.value]?.trace.maxT ?? cursorT.value))
  return withBase(`${isZh.value ? '/zh' : ''}/benchmarks/flow?query=${q}&t=${t}`)
})

function railLabelVisible(l: Loaded, r: number): boolean {
  const row = l.matrix.rows[r]
  if (row.isMain) return true
  const n = Number(row.shortLabel.replace(/^w/, ''))
  return Number.isFinite(n) && (n % 5 === 0 || n === l.matrix.workerThreadCount - 1)
}

function syncTheme() {
  const el = document.documentElement
  isDark.value = el.classList.contains('dark') || el.dataset.palette === 'dark'
}

onMounted(() => {
  syncTheme()
  themeObserver = new MutationObserver(syncTheme)
  themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-palette'] })
  if (typeof ResizeObserver !== 'undefined') {
    resizeObserver = new ResizeObserver((entries) => {
      for (const e of entries) {
        const w = Math.floor(e.contentRect.width)
        if (w > 0 && w !== plotWidth.value) plotWidth.value = w
      }
    })
    for (const el of Object.values(wrapRefs)) if (el) resizeObserver.observe(el)
  }
  window.addEventListener('pointerup', onUp)
  void loadAll()
})

onBeforeUnmount(() => {
  resizeObserver?.disconnect()
  themeObserver?.disconnect()
  window.removeEventListener('pointerup', onUp)
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget th-widget">
      <div class="blog-ctrl">
        <span class="blog-seg" role="group" :aria-label="isZh ? '选择 trace' : 'trace'">
          <button type="button" :aria-pressed="mode === 'before'" @click="setMode('before')">
            {{ isZh ? '修复前' : 'Before' }}
          </button>
          <button type="button" :aria-pressed="mode === 'after'" @click="setMode('after')">
            {{ isZh ? '修复后' : 'After' }}
          </button>
          <button type="button" :aria-pressed="mode === 'both'" @click="setMode('both')">
            {{ isZh ? '上下对比' : 'Compare' }}
          </button>
        </span>
        <span class="blog-tag">{{ isZh ? '真实 trace · 20 ms 一帧' : 'real trace · 20 ms frames' }}</span>
      </div>

      <div v-if="loadError" class="th-error">{{ loadError }}</div>

      <div
        v-for="key in visibleKeys"
        :key="key"
        class="th-strip"
        :class="{ 'is-focus': mode === 'both' && focusKey === key }"
      >
        <div class="th-strip-hd">
          <b>{{ isZh ? SOURCES[key].zh : SOURCES[key].en }}</b>
          <span v-if="loaded[key]" class="th-m">
            {{ loaded[key]!.matrix.colCount }} {{ isZh ? '帧' : 'frames' }} ·
            {{ isZh ? '末帧' : 'last frame' }} {{ (loaded[key]!.trace.maxT / 1000).toFixed(2) }} s ·
            {{ loaded[key]!.matrix.rowCount }} {{ isZh ? '个线程' : 'threads' }}
          </span>
        </div>
        <div class="th-grid">
          <div class="th-rail" :style="{ height: `${loaded[key]?.geom.totalHeight ?? 146}px` }" aria-hidden="true">
            <template v-if="loaded[key]">
              <span
                v-for="(row, r) in loaded[key]!.matrix.rows"
                v-show="railLabelVisible(loaded[key]!, r)"
                :key="row.key"
                class="th-rail-label"
                :class="{ 'is-main': row.isMain, 'is-sel': r === hoverRow }"
                :style="{
                  top: `${loaded[key]!.geom.rowTops[r]}px`,
                  height: `${loaded[key]!.geom.rowHeights[r]}px`,
                  lineHeight: `${loaded[key]!.geom.rowHeights[r]}px`,
                }"
              >{{ row.shortLabel }}</span>
            </template>
          </div>
          <div class="th-plot-col">
            <div class="th-anno">
              <template v-if="loaded[key]">
                <span
                  v-for="(s, i) in loaded[key]!.stalls"
                  :key="i"
                  class="th-anno-mark"
                  :style="stallBox(loaded[key]!, s)"
                >
                  <span class="th-anno-text" :class="stallTextClass(s)">{{ stallLabel(loaded[key]!, s) }}</span>
                </span>
              </template>
            </div>
            <div
              :ref="(el) => setWrap(key, el)"
              class="th-plot"
              :style="{ height: `${loaded[key]?.geom.totalHeight ?? 146}px` }"
              role="img"
              :aria-label="
                isZh
                  ? `${SOURCES[key].zh}的线程 × 时间热力图：每行一个线程（main 和 goose-worker-0 到 15），每列 20 ms，颜色是 CPU busy。点击或拖动查看某一时刻。`
                  : `${SOURCES[key].en}: thread × time heat map. One row per thread (main and goose-worker-0 to 15), one column per 20 ms, color is CPU busy. Tap or drag to inspect a moment.`
              "
              @pointerdown="onDown(key, $event)"
              @pointermove="onMove(key, $event)"
            >
              <canvas :ref="(el) => setCanvas(key, el)" class="th-canvas" />
              <span
                v-for="s in loaded[key]?.stalls ?? []"
                :key="'box-' + s.startT"
                class="th-stall-box"
                :style="{ ...stallBox(loaded[key]!, s), height: `${loaded[key]!.geom.totalHeight}px` }"
              />
              <span
                v-if="loaded[key]"
                class="th-end"
                :style="{ left: `${(loaded[key]!.trace.maxT / domainMs) * 100}%` }"
              />
              <span class="th-playhead" :style="{ transform: `translateX(${playheadPx().toFixed(1)}px)` }" />
            </div>
          </div>
        </div>
      </div>

      <div class="th-grid th-axis-row" aria-hidden="true">
        <div class="th-rail" />
        <div class="th-axis">
          <span v-for="t in axisTicks" :key="t" class="th-tick" :style="{ left: `${(t / domainMs) * 100}%` }">
            {{ t / 1000 }}s
          </span>
        </div>
      </div>

      <div class="blog-ctrl th-ctrl2">
        <input
          class="wide"
          type="range"
          min="0"
          :max="domainMs"
          step="20"
          :value="cursorT"
          :aria-label="isZh ? '时间' : 'time'"
          @input="onSlider"
        />
        <span class="th-legend">
          0% <span class="th-legend-bar" :style="{ background: legendGradient }" /> 100% CPU
        </span>
      </div>

      <div class="blog-readout" aria-live="polite">
        <div v-for="r in readouts" :key="r.key" class="th-ro">
          <span class="m">{{ r.name }} ·</span> t = {{ (r.t / 1000).toFixed(2) }} s
          <span v-if="r.ended" class="m">{{ isZh ? '（查询已结束）' : '(query finished)' }}</span>
          <span class="m"> · {{ isZh ? '活跃线程' : 'active threads' }}</span> {{ r.active }}
          <span v-if="r.stall" class="th-warn"> · {{ isZh ? '单线程' : 'single thread' }}</span>
          <br />
          <span class="m">{{ r.thread }}:</span> {{ r.threadOp }} <span class="m">·</span> {{ r.threadCpu }}
          <span class="m"> · {{ isZh ? '算子' : 'operators' }}:</span> {{ r.ops }}
        </div>
        <div v-if="!readouts.length" class="m">{{ isZh ? '加载 trace…' : 'Loading traces…' }}</div>
      </div>
      <div class="th-foot">
        <a :href="replayHref">{{ isZh ? '在完整回放里打开这一刻 →' : 'Open this moment in the full replay →' }}</a>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.th-widget {
  font-family: var(--font-mono);
}
.th-error {
  color: var(--blog-fig-orange);
  font-size: 12px;
  margin: 6px 0;
}
.th-strip {
  margin-top: 6px;
}
.th-strip + .th-strip {
  margin-top: 14px;
}
.th-strip-hd {
  display: flex;
  flex-wrap: wrap;
  gap: 2px 10px;
  align-items: baseline;
  font-size: 12px;
  color: var(--blog-fig-fg);
}
.th-strip-hd b {
  font-weight: 600;
}
.th-m,
.m {
  color: var(--blog-fig-muted);
}
.th-grid {
  display: grid;
  grid-template-columns: 38px minmax(0, 1fr);
  column-gap: 6px;
}
.th-rail {
  position: relative;
  margin-top: 18px;
}
.th-axis-row .th-rail {
  margin-top: 0;
}
.th-rail-label {
  position: absolute;
  right: 0;
  font-size: 9.5px;
  color: var(--blog-fig-muted);
  white-space: nowrap;
}
.th-rail-label.is-main {
  font-weight: 600;
  color: var(--blog-fig-fg);
}
.th-rail-label.is-sel {
  color: var(--blog-fig-orange);
}
.th-plot-col {
  min-width: 0;
}
.th-anno {
  position: relative;
  height: 18px;
}
.th-anno-mark {
  position: absolute;
  bottom: 2px;
  height: 6px;
  border: 1.5px solid var(--blog-fig-fg);
  border-bottom: 0;
  box-sizing: border-box;
}
.th-anno-text {
  position: absolute;
  bottom: 6px;
  left: 50%;
  transform: translateX(-50%);
  font-size: 11px;
  line-height: 1.2;
  white-space: nowrap;
  color: var(--blog-fig-fg);
}
.th-anno-text.is-right {
  left: auto;
  right: 0;
  transform: none;
}
.th-anno-text.is-left {
  left: 0;
  transform: none;
}
.th-plot {
  position: relative;
  cursor: crosshair;
  touch-action: none;
  user-select: none;
}
.th-canvas {
  display: block;
  width: 100%;
  height: 100%;
}
.th-stall-box {
  position: absolute;
  top: 0;
  border: 1.5px dashed var(--blog-fig-fg);
  box-sizing: border-box;
  border-radius: 2px;
  pointer-events: none;
}
.th-end {
  position: absolute;
  top: -3px;
  bottom: -3px;
  width: 0;
  border-left: 1px solid var(--blog-fig-muted);
  pointer-events: none;
}
.th-playhead {
  position: absolute;
  top: -4px;
  bottom: -4px;
  left: 0;
  width: 0;
  border-left: 1.5px solid var(--blog-fig-blue);
  pointer-events: none;
}
.th-axis {
  position: relative;
  height: 16px;
  margin-top: 4px;
}
.th-tick {
  position: absolute;
  transform: translateX(-50%);
  font-size: 10.5px;
  color: var(--blog-fig-muted);
}
.th-tick:first-child {
  transform: none;
}
.th-ctrl2 {
  margin-top: 6px;
  margin-bottom: 0;
}
.th-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 11px;
  color: var(--blog-fig-muted);
  white-space: nowrap;
}
.th-legend-bar {
  display: inline-block;
  width: 96px;
  height: 8px;
  border-radius: 2px;
}
.th-ro + .th-ro {
  margin-top: 6px;
}
.th-warn {
  color: var(--blog-fig-orange);
}
.th-foot {
  margin-top: 6px;
  font-size: 12px;
}
.th-foot a {
  color: var(--blog-fig-blue);
  text-decoration: none;
}
.th-foot a:hover {
  text-decoration: underline;
}
@media (max-width: 520px) {
  .th-anno-text {
    font-size: 10px;
  }
}
</style>
