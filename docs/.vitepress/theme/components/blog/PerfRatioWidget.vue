<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { PERF_CALLOUTS, PERF_ROWS } from './data/perfData'
import PerfSqlButton from './PerfSqlButton.vue'
import { plotPointer } from './plotPointer'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const root = ref<HTMLElement | null>(null)
const narrow = ref(false)
let ro: ResizeObserver | null = null
onMounted(() => {
  if (!root.value || typeof ResizeObserver === 'undefined') return
  ro = new ResizeObserver((e) => (narrow.value = e[0].contentRect.width < 520))
  ro.observe(root.value)
})
onBeforeUnmount(() => ro?.disconnect())

const suite = ref<'all' | 'h' | 'ds'>('all')
const selName = ref('DS88')

const pts = PERF_ROWS.map((r) => ({
  name: r[0],
  ds: r[0].startsWith('DS'),
  g: r[1],
  d: r[2],
  ratio: r[1] / r[2],
})).sort((a, b) => a.ratio - b.ratio)

const RMIN = 0.07
const RMAX = 1.15
const yTicks = [0.1, 0.2, 0.3, 0.5, 0.7, 1]

const geo = computed(() => {
  const W = narrow.value ? 360 : 680
  const H = narrow.value ? 250 : 270
  const X0 = narrow.value ? 38 : 48
  const X1 = W - 10
  const Y1 = 30
  const Y0 = H - 34
  const step = (X1 - X0) / pts.length
  const x = (i: number) => X0 + (i + 0.5) * step
  const y = (r: number) => Y0 - (Math.log(r / RMIN) / Math.log(RMAX / RMIN)) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, step, x, y }
})

const dot = computed(() => (narrow.value ? 2.4 : 3.2))
const sq = computed(() => (narrow.value ? 4.4 : 6))

function inSuite(ds: boolean): boolean {
  return suite.value === 'all' || (suite.value === 'ds') === ds
}

const marks = computed(() => {
  const { x, y } = geo.value
  return pts.map((p, i) => ({
    ...p,
    i,
    cx: x(i),
    cy: y(p.ratio),
    on: inSuite(p.ds),
    callout: PERF_CALLOUTS.includes(p.name),
  }))
})

// Callout labels: fixed offsets chosen per query so neighbours don't collide.
const LABEL_POS: Record<string, [number, number, 'start' | 'middle' | 'end']> = {
  DS88: [12, 4, 'start'],
  DS67: [0, 19, 'middle'],
  DS78: [0, -11, 'middle'],
  Q21: [0, 19, 'middle'],
  Q01: [0, 19, 'middle'],
  Q16: [-9, -10, 'end'],
}
const callouts = computed(() =>
  marks.value
    .filter((m) => m.callout)
    .map((m) => {
      const [dx, dy, anchor] = LABEL_POS[m.name] ?? [0, -11, 'middle']
      return { ...m, lx: m.cx + dx, ly: m.cy + dy, anchor }
    }),
)

const sel = computed(() => marks.value.find((m) => m.name === selName.value) ?? null)

const summary = computed(() => {
  const s = pts.filter((p) => inSuite(p.ds))
  const gm = Math.exp(s.reduce((a, p) => a + Math.log(p.ratio), 0) / s.length)
  const g = s.reduce((a, p) => a + p.g, 0)
  const d = s.reduce((a, p) => a + p.d, 0)
  return { n: s.length, gm, g, d, below: s.filter((p) => p.ratio < 1).length }
})

function fmtS(v: number): string {
  return v < 1 ? v.toFixed(3) : v.toFixed(2)
}

function fmtTick(r: number): string {
  return r === 1 ? '1.0×' : `${r}×`
}

// Nearest in-suite query by x. Faded (other-suite) points are not pickable, so the
// readout always describes something the current filter shows.
function nearestIdx(i: number): number {
  let best = -1
  for (let k = 0; k < pts.length; k++) {
    if (!inSuite(pts[k].ds)) continue
    if (best < 0 || Math.abs(k - i) < Math.abs(best - i)) best = k
  }
  return best
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const i = Math.max(0, Math.min(pts.length - 1, Math.floor((vx - geo.value.X0) / geo.value.step)))
  // Ignore hovers far outside the plot area (axis labels, margins); touches always pick.
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < geo.value.X0 - 8 || vx > geo.value.X1 + 8) return
  }
  const k = nearestIdx(i)
  if (k >= 0) selName.value = pts[k].name
}

const ptr = plotPointer(pick)

// Switching the suite moves the selection onto a visible query.
watch(suite, () => {
  const i = pts.findIndex((p) => p.name === selName.value)
  if (i >= 0 && inSuite(pts[i].ds)) return
  const k = nearestIdx(i)
  if (k >= 0) selName.value = pts[k].name
})

function onKey(evt: KeyboardEvent) {
  const i = pts.findIndex((p) => p.name === selName.value)
  let k = -1
  if (evt.key === 'ArrowRight') {
    for (let j = i + 1; j < pts.length; j++) if (inSuite(pts[j].ds)) { k = j; break }
  } else if (evt.key === 'ArrowLeft') {
    for (let j = i - 1; j >= 0; j--) if (inSuite(pts[j].ds)) { k = j; break }
  } else return
  evt.preventDefault()
  if (k >= 0) selName.value = pts[k].name
}

const suiteLabels = computed(() =>
  isZh.value
    ? [
        ['all', '全部 121'],
        ['h', 'TPC-H 22'],
        ['ds', 'TPC-DS 99'],
      ]
    : [
        ['all', 'all 121'],
        ['h', 'TPC-H 22'],
        ['ds', 'TPC-DS 99'],
      ],
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-perf-ratio">
      <div class="blog-ctrl">
        <span class="blog-seg" role="group" :aria-label="isZh ? '题集' : 'suite'">
          <button
            v-for="[k, lbl] in suiteLabels"
            :key="k"
            type="button"
            :aria-pressed="suite === k ? 'true' : 'false'"
            @click="suite = k as 'all' | 'h' | 'ds'"
          >
            {{ lbl }}
          </button>
        </span>
        <span class="pr-legend">
          <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">
            <rect x="1.5" y="1.5" width="7" height="7" fill="var(--blog-fig-fg)" />
          </svg>
          TPC-H
          <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">
            <circle cx="5" cy="5" r="4" fill="var(--blog-fig-blue)" />
          </svg>
          TPC-DS
        </span>
      </div>
      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        tabindex="0"
        class="pr-plot"
        :aria-label="
          isZh
            ? '121 道题按 GooseDB 与 DuckDB 墙钟时间之比从小到大排列，纵轴是对数坐标的比值，虚线是 1.0。所有点都在 1.0 以下，最低的是 TPC-DS Q88 的 0.07，最高的是 TPC-H Q16 的 0.97。方块是 TPC-H，圆点是 TPC-DS。'
            : 'All 121 queries sorted by the ratio of GooseDB to DuckDB wall time, on a log y axis, with a dashed line at 1.0. Every point is below 1.0, from TPC-DS Q88 at 0.07 to TPC-H Q16 at 0.97. Squares are TPC-H, circles are TPC-DS.'
        "
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        @keydown="onKey"
      >
        <g v-for="t in yTicks" :key="'yt-' + t">
          <line v-if="t !== 1" class="bf-grid" :x1="geo.X0" :x2="geo.X1" :y1="geo.y(t)" :y2="geo.y(t)" />
          <text :x="geo.X0 - 6" :y="geo.y(t) + 4" text-anchor="end">{{ fmtTick(t) }}</text>
        </g>
        <line
          :x1="geo.X0"
          :x2="geo.X1"
          :y1="geo.y(1)"
          :y2="geo.y(1)"
          stroke="var(--blog-fig-fg)"
          stroke-width="1.2"
          stroke-dasharray="5 4"
        />
        <text class="bf-t-fg" :x="geo.X0 + 4" :y="geo.y(1) - 6">
          {{ isZh ? '1.0× = 和 DuckDB 一样快' : '1.0× = same as DuckDB' }}
        </text>
        <text :x="geo.X0 - 6" y="12" text-anchor="start">
          {{ isZh ? 'GooseDB / DuckDB 墙钟时间（对数）' : 'GooseDB / DuckDB wall time (log)' }}
        </text>
        <line class="bf-axis" :x1="geo.X0" :x2="geo.X1" :y1="geo.Y0" :y2="geo.Y0" />
        <text :x="geo.X1" :y="geo.Y0 + 18" text-anchor="end">
          {{ isZh ? '121 道题，按比值从小到大 →' : '121 queries, sorted by ratio →' }}
        </text>
        <text :x="geo.X0" :y="geo.Y0 + 18">{{ isZh ? '← 快得多' : '← much faster' }}</text>

        <line
          v-if="sel"
          class="bf-grid"
          stroke-dasharray="2 3"
          :x1="sel.cx"
          :x2="sel.cx"
          :y1="geo.Y1 - 6"
          :y2="geo.Y0"
        />
        <template v-for="m in marks" :key="m.name">
          <rect
            v-if="!m.ds"
            :x="m.cx - (m.callout ? 4 : sq / 2)"
            :y="m.cy - (m.callout ? 4 : sq / 2)"
            :width="m.callout ? 8 : sq"
            :height="m.callout ? 8 : sq"
            fill="var(--blog-fig-fg)"
            :fill-opacity="m.on ? 0.9 : 0.12"
            :stroke="m.callout ? 'var(--blog-fig-fg)' : 'none'"
            stroke-width="1.2"
          />
          <circle
            v-else
            :cx="m.cx"
            :cy="m.cy"
            :r="m.callout ? 4.5 : dot"
            fill="var(--blog-fig-blue)"
            :fill-opacity="m.on ? 0.9 : 0.15"
            :stroke="m.callout ? 'var(--blog-fig-fg)' : 'none'"
            stroke-width="1.2"
          />
        </template>
        <text
          v-for="c in callouts"
          :key="'cl-' + c.name"
          class="bf-t-fg bf-halo"
          :x="c.lx"
          :y="c.ly"
          :text-anchor="c.anchor"
          :opacity="c.on ? 1 : 0.35"
          font-weight="600"
        >
          {{ c.name }}
        </text>
        <circle
          v-if="sel"
          :cx="sel.cx"
          :cy="sel.cy"
          r="7.5"
          fill="none"
          stroke="var(--blog-fig-fg)"
          stroke-width="1.5"
        />
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="sel">
          <b>{{ sel.name }}</b>
          <span class="m"> · GooseDB </span>{{ fmtS(sel.g) }} s <span class="m">· DuckDB </span>{{ fmtS(sel.d) }} s
          <span class="m">→ </span><b>{{ sel.ratio.toFixed(2) }}×</b>
          <PerfSqlButton :name="sel.name" :zh="isZh" />
        </template>
        <br />
        <span class="m">
          <template v-if="isZh">
            {{ summary.n }} 道：合计 {{ summary.g.toFixed(1) }} s 对 {{ summary.d.toFixed(1) }} s，几何平均
            {{ summary.gm.toFixed(2) }}×，{{ summary.below }}/{{ summary.n }} 低于 1.0 · 悬停、点按或横向拖动看单题
          </template>
          <template v-else>
            {{ summary.n }} queries: {{ summary.g.toFixed(1) }} s vs {{ summary.d.toFixed(1) }} s total, geomean
            {{ summary.gm.toFixed(2) }}×, {{ summary.below }}/{{ summary.n }} below 1.0 · hover, tap or drag sideways for a query
          </template>
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.pr-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
}

.pr-legend svg {
  display: inline-block;
  width: 10px;
  height: 10px;
}

.pr-legend svg + svg {
  margin-left: 8px;
}

.pr-plot {
  cursor: crosshair;
  touch-action: pan-y;
  -webkit-user-select: none;
  user-select: none;
  -webkit-touch-callout: none;
  -webkit-tap-highlight-color: transparent;
  outline: none;
}

.pr-plot:focus-visible {
  outline: 2px solid var(--blog-fig-blue);
  outline-offset: 2px;
}
</style>
