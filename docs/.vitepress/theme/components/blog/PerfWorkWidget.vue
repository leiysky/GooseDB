<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { PERF_DEEP_DIVE, PERF_ROWS } from './data/perfData'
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

const rows = PERF_DEEP_DIVE.map((name) => {
  const r = PERF_ROWS.find((x) => x[0] === name)!
  return { name, gw: r[1], dw: r[2], gc: r[3], dc: r[4] }
})

const totals = (() => {
  const s = (k: number) => PERF_ROWS.reduce((a, r) => a + (r[k] as number), 0)
  return { gw: s(1), dw: s(2), gc: s(3), dc: s(4) }
})()

const selIdx = ref(-1)

const ROW = 34
const BAR = 10
const TOP = 26
const LBL = 46

interface Panel {
  key: 'wall' | 'cpu'
  ox: number
  oy: number
  w: number
  max: number
  ticks: number[]
}

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const PH = TOP + rows.length * ROW + 22
  const pw = n ? W - 8 : (W - 28) / 2
  const panels: Panel[] = [
    { key: 'wall', ox: 4, oy: 0, w: pw, max: 8, ticks: [0, 2, 4, 6, 8] },
    {
      key: 'cpu',
      ox: n ? 4 : 4 + pw + 20,
      oy: n ? PH + 8 : 0,
      w: pw,
      max: 120,
      ticks: [0, 40, 80, 120],
    },
  ]
  return { W, H: n ? 2 * PH + 8 : PH, PH, panels }
})

function bx(p: Panel, v: number): number {
  return p.ox + LBL + (v / p.max) * (p.w - LBL - 34)
}

function val(p: Panel, r: (typeof rows)[number], goose: boolean): number {
  return p.key === 'wall' ? (goose ? r.gw : r.dw) : goose ? r.gc : r.dc
}

function fmt(p: Panel, v: number): string {
  return p.key === 'wall' ? v.toFixed(2) : v.toFixed(1)
}

function title(p: Panel): string {
  if (p.key === 'wall') return isZh.value ? '墙钟时间（秒）' : 'wall time (s)'
  return isZh.value ? 'CPU 时间（核·秒）' : 'CPU time (core-seconds)'
}

const sel = computed(() => (selIdx.value >= 0 ? rows[selIdx.value] : null))

// Pick a row from anywhere in the plot (gaps between rows, the other panel's band), so a
// tap doesn't have to land on a bar. Mouse hover only reacts inside the row bands.
function pick(evt: PointerEvent | MouseEvent, touch: boolean) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const s = geo.value.W / rect.width
  const vx = (evt.clientX - rect.left) * s
  const vy = (evt.clientY - rect.top) * s
  const { PH, panels } = geo.value
  const p = panels.find((q) => vy >= q.oy && vy < q.oy + PH && vx >= q.ox - 4 && vx <= q.ox + q.w + 4) ??
    panels.find((q) => vy >= q.oy && vy < q.oy + PH)
  if (!p) return
  const f = (vy - p.oy - TOP + 3) / ROW
  if (evt.type === 'pointermove' && !touch && (f < 0 || f >= rows.length)) return
  selIdx.value = Math.max(0, Math.min(rows.length - 1, Math.floor(f)))
}

const ptr = plotPointer(pick)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-perf-work">
      <div class="blog-ctrl">
        <span class="pw-legend">
          <i class="pw-sw pw-g" aria-hidden="true" />GooseDB <i class="pw-sw pw-d" aria-hidden="true" />DuckDB 2.0.1
        </span>
      </div>
      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="pw-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? '五道题的墙钟时间和 CPU 核·秒，GooseDB 与 DuckDB 对比。TPC-DS Q88 0.26 对 3.47 秒、3.1 对 34.8 核·秒；Q78 2.19 对 3.51 秒；TPC-H Q21 3.60 对 4.26 秒；Q01 1.46 对 1.92 秒；TPC-DS Q67 3.24 对 6.81 秒。'
            : 'Wall time and CPU core-seconds for five queries, GooseDB vs DuckDB. TPC-DS Q88: 0.26 vs 3.47 s and 3.1 vs 34.8 core-s; Q78: 2.19 vs 3.51 s; TPC-H Q21: 3.60 vs 4.26 s; Q01: 1.46 vs 1.92 s; TPC-DS Q67: 3.24 vs 6.81 s.'
        "
      >
        <g v-for="p in geo.panels" :key="p.key" :transform="`translate(0 ${p.oy})`">
          <text class="bf-t-fg" :x="p.ox" y="12" font-weight="600">{{ title(p) }}</text>
          <g v-for="t in p.ticks" :key="p.key + '-t' + t">
            <line
              class="bf-grid"
              :x1="bx(p, t)"
              :x2="bx(p, t)"
              :y1="TOP - 4"
              :y2="TOP + rows.length * ROW"
            />
            <text :x="bx(p, t)" :y="TOP + rows.length * ROW + 14" text-anchor="middle">{{ t }}</text>
          </g>
          <g
            v-for="(r, i) in rows"
            :key="p.key + r.name"
            role="button"
            tabindex="0"
            :aria-label="r.name"
            @focus="selIdx = i"
          >
            <rect
              :x="p.ox"
              :y="TOP + i * ROW - 3"
              :width="p.w"
              :height="ROW - 2"
              rx="4"
              :fill="selIdx === i ? 'var(--blog-fig-neutral)' : 'transparent'"
              :fill-opacity="selIdx === i ? 0.6 : 1"
            />
            <text class="bf-t-fg" :x="p.ox + 4" :y="TOP + i * ROW + BAR + 6" font-weight="600">{{ r.name }}</text>
            <template v-for="(goose, j) in [true, false]" :key="'b' + j">
              <rect
                :x="bx(p, 0)"
                :y="TOP + i * ROW + j * (BAR + 3)"
                :width="Math.max(1.5, bx(p, val(p, r, goose)) - bx(p, 0))"
                :height="BAR"
                rx="2"
                :class="goose ? 'pw-g-fill' : 'pw-d-fill'"
              />
              <text
                :class="goose ? 'bf-t-fg bf-halo' : 'bf-halo'"
                :x="bx(p, val(p, r, goose)) + 4"
                :y="TOP + i * ROW + j * (BAR + 3) + 9"
                font-size="10"
              >
                {{ fmt(p, val(p, r, goose)) }}
              </text>
            </template>
          </g>
        </g>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="sel">
          <b>{{ sel.name }}</b>
          <span class="m">{{ isZh ? ' · 墙钟 ' : ' · wall ' }}</span>{{ (sel.gw / sel.dw).toFixed(2) }}×
          <span class="m">· CPU </span>{{ (sel.gc / sel.dc).toFixed(2) }}×
          <span class="m">{{ isZh ? ' · 平均在用核数 ' : ' · avg cores in use ' }}</span>{{ (sel.gc / sel.gw).toFixed(1) }}
          <span class="m">{{ isZh ? '对' : 'vs' }}</span> {{ (sel.dc / sel.dw).toFixed(1) }}
          <PerfSqlButton :name="sel.name" :zh="isZh" />
        </template>
        <span v-else class="m">{{ isZh ? '悬停或点按任意一行看比值' : 'Hover or tap a row for ratios' }}</span>
        <br />
        <span class="m">
          {{ isZh ? '全部 121 道：墙钟 ' : 'All 121: wall ' }}{{ (totals.gw / totals.dw).toFixed(2) }}× · CPU
          {{ (totals.gc / totals.dc).toFixed(2) }}× · {{ isZh ? '平均在用核数 ' : 'avg cores ' }}{{
            (totals.gc / totals.gw).toFixed(1)
          }}
          {{ isZh ? '对' : 'vs' }} {{ (totals.dc / totals.dw).toFixed(1) }}
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.pw-plot {
  cursor: pointer;
  touch-action: pan-y;
  -webkit-user-select: none;
  user-select: none;
  -webkit-touch-callout: none;
  -webkit-tap-highlight-color: transparent;
}

.pw-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}

.pw-sw {
  display: inline-block;
  width: 12px;
  height: 10px;
  border-radius: 2px;
}

.pw-sw + .pw-sw,
.pw-d {
  margin-left: 8px;
}

.pw-g,
.pw-g-fill {
  background: var(--blog-fig-blue);
  fill: var(--blog-fig-blue);
}

.pw-d,
.pw-d-fill {
  background: var(--blog-fig-muted);
  fill: var(--blog-fig-muted);
  opacity: 0.55;
}
</style>
