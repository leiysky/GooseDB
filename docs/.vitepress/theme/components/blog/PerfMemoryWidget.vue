<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { PERF_ROWS } from './data/perfData'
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

const LABELED = ['DS75', 'DS14', 'DS23', 'DS78', 'DS67', 'Q18']
const pts = PERF_ROWS.map((r) => ({
  name: r[0],
  ds: r[0].startsWith('DS'),
  g: r[5] / 1024,
  d: r[6] / 1024,
  above: r[5] > r[6],
  labeled: LABELED.includes(r[0]),
}))

const nBelow = pts.filter((p) => !p.above).length
const gmean = Math.exp(pts.reduce((a, p) => a + Math.log(p.g / p.d), 0) / pts.length)

const LMIN = Math.log2(0.125)
const LMAX = Math.log2(32)
const ticks = [0.125, 0.5, 2, 8, 32]

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 330 : 320
  const X0 = n ? 34 : 64
  const X1 = W - 12
  const Y0 = H - 40
  const Y1 = 26
  const x = (v: number) => X0 + ((Math.log2(v) - LMIN) / (LMAX - LMIN)) * (X1 - X0)
  const y = (v: number) => Y0 - ((Math.log2(v) - LMIN) / (LMAX - LMIN)) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, x, y }
})

const marks = computed(() => pts.map((p) => ({ ...p, cx: geo.value.x(p.d), cy: geo.value.y(p.g) })))

// Diagonals y = k·x clipped to the plot box.
function diag(k: number) {
  const lo = Math.pow(2, LMIN)
  const hi = Math.pow(2, LMAX)
  const x0 = Math.max(lo, lo / k)
  const x1 = Math.min(hi, hi / k)
  const { x, y } = geo.value
  return { x1: x(x0), y1: y(x0 * k), x2: x(x1), y2: y(x1 * k) }
}

const selName = ref('DS75')
const sel = computed(() => marks.value.find((m) => m.name === selName.value) ?? null)

// Nearest point within a radius given in CSS px (so it doesn't shrink on phones, where the
// 360-unit viewBox is drawn at ~340 px). Touch gets a fingertip-sized radius.
function pick(evt: PointerEvent | MouseEvent, touch: boolean) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const s = geo.value.W / rect.width
  const vx = (evt.clientX - rect.left) * s
  const vy = (evt.clientY - rect.top) * s
  const r = (touch ? 28 : 20) * s
  let best = ''
  let bd = r * r
  for (const m of marks.value) {
    const dd = (m.cx - vx) ** 2 + (m.cy - vy) ** 2
    if (dd < bd) {
      bd = dd
      best = m.name
    }
  }
  if (best) selName.value = best
}

const ptr = plotPointer(pick)

function fmtTick(v: number): string {
  if (narrow.value) return v < 1 ? `${v * 1024}M` : `${v}G`
  return v < 1 ? `${v * 1024} MiB` : `${v} GiB`
}

function fmtG(v: number): string {
  return `${v.toFixed(2)} GiB`
}

function labelPos(m: { name: string; cx: number; cy: number }) {
  // DS75 sits just above the diagonal: put its label up-left, away from the cloud.
  if (m.name === 'DS75') return { x: m.cx - 8, y: m.cy - 8, anchor: 'end' }
  if (m.name === 'DS67') return { x: m.cx - 8, y: m.cy + 4, anchor: 'end' }
  return { x: m.cx + 7, y: m.cy + 4, anchor: 'start' }
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-perf-mem">
      <div class="blog-ctrl">
        <span class="pm-legend">
          <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">
            <rect x="1.5" y="1.5" width="7" height="7" fill="var(--blog-fig-fg)" />
          </svg>
          TPC-H
          <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">
            <circle cx="5" cy="5" r="4" fill="var(--blog-fig-blue)" />
          </svg>
          TPC-DS
          <svg width="10" height="10" viewBox="0 0 10 10" aria-hidden="true">
            <circle cx="5" cy="5" r="4" fill="var(--blog-fig-orange)" />
          </svg>
          {{ isZh ? '高于 DuckDB' : 'above DuckDB' }}
        </span>
      </div>
      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="pm-plot"
        :aria-label="
          isZh
            ? '双对数散点图：横轴 DuckDB 峰值 RSS，纵轴 GooseDB 峰值 RSS，每个点一道题。实线是两边相等，虚线是一半。121 道题里 117 道在实线下方或相等，4 道在上方，差距最大的是 TPC-DS Q75（3.91 GiB 对 2.56 GiB）。'
            : 'Log-log scatter: DuckDB peak RSS on the x axis, GooseDB peak RSS on the y axis, one point per query. The solid line is equal memory, the dashed line is half. 117 of 121 points are at or below the solid line; 4 are above it, led by TPC-DS Q75 (3.91 GiB vs 2.56 GiB).'
        "
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
      >
        <g v-for="t in ticks" :key="'t-' + t">
          <line class="bf-grid" :x1="geo.x(t)" :x2="geo.x(t)" :y1="geo.Y1" :y2="geo.Y0" />
          <line class="bf-grid" :x1="geo.X0" :x2="geo.X1" :y1="geo.y(t)" :y2="geo.y(t)" />
          <text :x="geo.x(t)" :y="geo.Y0 + 15" :text-anchor="t === 32 ? 'end' : t === 0.125 ? 'start' : 'middle'">{{ fmtTick(t) }}</text>
          <text :x="geo.X0 - 6" :y="geo.y(t) + 4" text-anchor="end">{{ fmtTick(t) }}</text>
        </g>
        <line class="bf-axis" :x1="geo.X0" :x2="geo.X1" :y1="geo.Y0" :y2="geo.Y0" />
        <text :x="geo.X1" :y="geo.Y0 + 32" text-anchor="end">
          {{ isZh ? 'DuckDB 峰值 RSS（对数）→' : 'DuckDB peak RSS (log) →' }}
        </text>
        <text :x="geo.X0 - 6" y="12">{{ isZh ? 'GooseDB 峰值 RSS（对数）' : 'GooseDB peak RSS (log)' }}</text>

        <line v-bind="diag(1)" stroke="var(--blog-fig-fg)" stroke-width="1.2" />
        <line v-bind="diag(0.5)" stroke="var(--blog-fig-muted)" stroke-width="1" stroke-dasharray="5 4" />
        <text
          class="bf-t-fg bf-halo"
          :x="geo.x(11)"
          :y="geo.y(11) - 8"
          text-anchor="end"
        >
          {{ isZh ? '一样多' : 'same peak' }}
        </text>
        <text class="bf-halo" :x="geo.X1 - 2" :y="geo.y(16) + 16" text-anchor="end">
          {{ isZh ? '一半' : 'half' }}
        </text>

        <template v-for="m in marks" :key="m.name">
          <rect
            v-if="!m.ds"
            :x="m.cx - 3"
            :y="m.cy - 3"
            width="6"
            height="6"
            fill="var(--blog-fig-fg)"
            fill-opacity="0.85"
          />
          <circle
            v-else
            :cx="m.cx"
            :cy="m.cy"
            :r="m.above ? 5 : 3.2"
            :fill="m.above ? 'var(--blog-fig-orange)' : 'var(--blog-fig-blue)'"
            :fill-opacity="m.above ? 1 : 0.8"
            :stroke="m.above ? 'var(--blog-fig-bg)' : 'none'"
            stroke-width="1.5"
          />
        </template>
        <text
          v-for="m in marks.filter((q) => q.labeled)"
          :key="'l-' + m.name"
          :class="['bf-halo', m.above ? 'bf-t-warn' : 'bf-t-fg']"
          :x="labelPos(m).x"
          :y="labelPos(m).y"
          :text-anchor="labelPos(m).anchor"
          font-weight="600"
        >
          {{ m.name }}
        </text>
        <circle
          v-if="sel"
          :cx="sel.cx"
          :cy="sel.cy"
          r="8"
          fill="none"
          stroke="var(--blog-fig-fg)"
          stroke-width="1.5"
        />
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="sel">
          <b>{{ sel.name }}</b>
          <span class="m"> · GooseDB </span>{{ fmtG(sel.g) }} <span class="m">· DuckDB </span>{{ fmtG(sel.d) }}
          <span class="m">→ </span><b>{{ (sel.g / sel.d).toFixed(2) }}×</b>
          <PerfSqlButton :name="sel.name" :zh="isZh" />
        </template>
        <br />
        <span class="m">{{
          isZh
            ? `${nBelow} / ${pts.length} 道不高于实线 · 几何平均 ${gmean.toFixed(2)}× · 悬停、点按或拖动看单题`
            : `${nBelow} / ${pts.length} at or below the solid line · geomean ${gmean.toFixed(2)}× · hover, tap or drag for a query`
        }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.pm-legend {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}

.pm-legend svg {
  display: inline-block;
  width: 10px;
  height: 10px;
}

.pm-legend svg + svg {
  margin-left: 8px;
}

.pm-plot {
  cursor: crosshair;
  touch-action: pan-y;
  -webkit-user-select: none;
  user-select: none;
  -webkit-touch-callout: none;
  -webkit-tap-highlight-color: transparent;
}
</style>
