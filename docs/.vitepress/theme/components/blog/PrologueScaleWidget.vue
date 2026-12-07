<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { PROLOGUE_SCALE_PARAMS } from './data/prologueData'

type RegimeKey = 'mem' | 'spill' | 'tcp' | 'obj'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const slider = ref<number>(PROLOGUE_SCALE_PARAMS.DEFAULT_SLIDER)

const W = 680
const H = 300
const ml = 52
const mr = 16
const mt = 14
const mb = 34
const pw = W - ml - mr
const ph = H - mt - mb
const { X0, X1, Y0, Y1, R, MEM_LIMIT_GB, SPILL_LIMIT_GB, TCP_LIMIT_GB, SLIDER_MAX } = PROLOGUE_SCALE_PARAMS

function xPos(v: number): number {
  return ml + ((v - X0) / (X1 - X0)) * pw
}
function yPos(v: number): number {
  return mt + (1 - (v - Y0) / (Y1 - Y0)) * ph
}

function nodes(s: number, lo: number, hi: number): number {
  return Math.min(hi, Math.max(lo, s / 128))
}

function evalRegime(k: RegimeKey, s: number): number {
  if (k === 'mem') return 0.02 + s / R
  if (k === 'spill') return 0.02 + (1.15 * s) / R
  if (k === 'tcp') return 0.05 + s / (R * nodes(s, 1, 64) * 0.85)
  return 0.6 + s / (R * nodes(s, 32, 1024) * 0.85)
}

function pickRegime(s: number): RegimeKey {
  if (s <= MEM_LIMIT_GB) return 'mem'
  if (s <= SPILL_LIMIT_GB) return 'spill'
  if (s <= TCP_LIMIT_GB) return 'tcp'
  return 'obj'
}

function evalOurs(s: number): { k: RegimeKey; t: number } {
  const k = pickRegime(s)
  return { k, t: evalRegime(k, s) }
}

function evalSingle(s: number): number | null {
  return s <= MEM_LIMIT_GB ? 0.02 + s / R : null
}

function evalWarehouse(s: number): number {
  return 3 + s / (R * nodes(s, 1, 1024) * 0.85)
}

function fmtS(g: number): string {
  if (g >= 1e6) return `${g / 1e6} PB`
  if (g >= 1e3) return `${+(g / 1e3).toPrecision(2)} TB`
  return `${+g.toPrecision(2)} GB`
}

function fmtT(t: number): string {
  if (t >= 3600) return `${(t / 3600).toFixed(1)} h`
  if (t >= 60) return `${(t / 60).toFixed(1)} min`
  if (t >= 1) return `${t.toFixed(1)} s`
  return `${Math.round(t * 1000)} ms`
}

function buildPath(fn: (s: number) => number | null): string {
  let d = ''
  let pen = false
  for (let i = 0; i <= SLIDER_MAX; i++) {
    const v = X0 + ((X1 - X0) * i) / SLIDER_MAX
    const t = fn(Math.pow(10, v))
    if (t == null) {
      pen = false
      continue
    }
    const ly = Math.log10(t)
    d += `${pen ? 'L' : 'M'}${xPos(v).toFixed(1)} ${yPos(ly).toFixed(1)}`
    pen = true
  }
  return d
}

const xTicks = Array.from({ length: X1 - X0 + 1 }, (_, i) => X0 + i)
const yTicks = Array.from({ length: Y1 - Y0 + 1 }, (_, i) => Y0 + i)

const bands = (() => {
  let prev: RegimeKey | null = null
  let start: number = X0
  const res: Array<{ k: RegimeKey; a: number; b: number; odd: boolean }> = []
  for (let i = 0; i <= SLIDER_MAX; i++) {
    const v = X0 + ((X1 - X0) * i) / SLIDER_MAX
    const k = evalOurs(Math.pow(10, v)).k
    if (k !== prev) {
      if (prev) res.push({ k: prev, a: start, b: v, odd: res.length % 2 === 1 })
      prev = k
      start = v
    }
  }
  if (prev) res.push({ k: prev, a: start, b: X1, odd: res.length % 2 === 1 })
  return res
})()

const pathWh = buildPath(evalWarehouse)
const pathOurs = buildPath((s) => evalOurs(s).t)
const pathSingle = buildPath(evalSingle)

const wallX = xPos(Math.log10(MEM_LIMIT_GB))
const wallY = yPos(Math.log10(evalSingle(MEM_LIMIT_GB)!))

const labels = computed(() =>
  isZh.value
    ? {
        ours: '我们设想的引擎',
        single: '单机库',
        wh: '数仓（固定开销）',
        wall: '超出内存，失败',
        reg: { mem: '单机内存', spill: '溢写', tcp: '多机直连', obj: '对象存储' } as Record<RegimeKey, string>,
        regLong: {
          mem: '单机，全在内存里',
          spill: '同一台机器，逐级溢写到本地盘',
          tcp: '多台机器，直连 shuffle',
          obj: '大规模，对象存储 shuffle，可重放',
        } as Record<RegimeKey, string>,
      }
    : {
        ours: 'The engine we imagine',
        single: 'Single-node database',
        wh: 'Warehouse (fixed overhead)',
        wall: 'out of memory, fails',
        reg: { mem: 'in memory', spill: 'spill', tcp: 'direct shuffle', obj: 'object store' } as Record<
          RegimeKey,
          string
        >,
        regLong: {
          mem: 'one machine, all in memory',
          spill: 'same machine, spilling step by step to local disk',
          tcp: 'several machines, direct shuffle',
          obj: 'large scale, object-store shuffle, replayable',
        } as Record<RegimeKey, string>,
      },
)

const state = computed(() => {
  const v = X0 + ((X1 - X0) * slider.value) / SLIDER_MAX
  const s = Math.pow(10, v)
  const o = evalOurs(s)
  const si = evalSingle(s)
  const w = evalWarehouse(s)
  return {
    v,
    s,
    sizeText: fmtS(s),
    o,
    si,
    w,
    px: xPos(v),
    dotY: yPos(Math.log10(o.t)),
  }
})
</script>

<template>
  <figure class="blog-figure-wide" id="fig-scale">
    <div class="blog-widget">
      <div class="blog-ctrl">
        <label style="flex: 1 1 260px">
          {{ isZh ? '数据规模' : 'Data size' }}
          <input
            v-model.number="slider"
            type="range"
            min="0"
            :max="SLIDER_MAX"
            class="wide"
            :aria-label="isZh ? '数据规模' : 'Data size'"
          />
          <b>{{ state.sizeText }}</b>
        </label>
        <span class="blog-tag">{{ isZh ? '示意，非实测' : 'illustrative, not measured' }}</span>
      </div>
      <svg
        viewBox="0 0 680 300"
        role="img"
        :aria-label="
          isZh
            ? '示意图：横轴是查询要处理的数据量（对数），纵轴是查询耗时（对数）。蓝线是我们设想的引擎，按数据量依次经过单机内存、单机溢写、多机直连、多机对象存储四段；橙色虚线是单机库，在内存上限处撞墙；灰色虚线是带固定开销的数仓。'
            : 'Illustration: x axis is the data a query processes (log scale), y axis is query latency (log scale). The blue line is the engine we imagine, moving through four regimes as data grows: single-node in memory, single-node spill, multi-node direct shuffle, multi-node object-store shuffle. The orange dotted line is a single-node database that hits a wall at the memory limit; the grey dashed line is a warehouse with a fixed per-query overhead.'
        "
      >
        <g v-for="v in xTicks" :key="'x-' + v">
          <line class="bf-grid" :x1="xPos(v)" :x2="xPos(v)" :y1="mt" :y2="mt + ph" />
          <text :x="xPos(v)" :y="H - 14" text-anchor="middle">{{ fmtS(Math.pow(10, v)) }}</text>
        </g>
        <g v-for="v in yTicks" :key="'y-' + v">
          <line class="bf-grid" :x1="ml" :x2="ml + pw" :y1="yPos(v)" :y2="yPos(v)" />
          <text :x="ml - 6" :y="yPos(v) + 4" text-anchor="end">{{ fmtT(Math.pow(10, v)) }}</text>
        </g>

        <g v-for="b in bands" :key="b.k">
          <rect
            :x="xPos(b.a)"
            :y="mt"
            :width="xPos(b.b) - xPos(b.a)"
            :height="ph"
            :fill="b.odd ? 'var(--blog-fig-neutral)' : 'transparent'"
            opacity="0.5"
          />
          <text
            v-if="xPos(b.b) - xPos(b.a) > 26"
            :x="(xPos(b.a) + xPos(b.b)) / 2"
            :y="mt + 12"
            text-anchor="middle"
          >
            {{ labels.reg[b.k] }}
          </text>
        </g>

        <path :d="pathWh" fill="none" stroke="var(--blog-fig-muted)" stroke-width="1.4" stroke-dasharray="5 4" />
        <path :d="pathOurs" fill="none" stroke="var(--blog-fig-blue)" stroke-width="2.4" />
        <path :d="pathSingle" fill="none" stroke="var(--blog-fig-orange)" stroke-width="1.4" stroke-dasharray="2 3" />

        <!-- Wall X marker -->
        <line :x1="wallX - 5" :y1="wallY - 5" :x2="wallX + 5" :y2="wallY + 5" stroke="var(--blog-fig-orange)" stroke-width="2" />
        <line :x1="wallX - 5" :y1="wallY + 5" :x2="wallX + 5" :y2="wallY - 5" stroke="var(--blog-fig-orange)" stroke-width="2" />

        <!-- Legend -->
        <line :x1="ml + pw - 190" :x2="ml + pw - 166" :y1="mt + ph - 44" :y2="mt + ph - 44" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <text :x="ml + pw - 160" :y="mt + ph - 40" class="bf-t-fg">{{ labels.ours }}</text>
        <line :x1="ml + pw - 190" :x2="ml + pw - 166" :y1="mt + ph - 29" :y2="mt + ph - 29" stroke="var(--blog-fig-orange)" stroke-width="2" stroke-dasharray="2 3" />
        <text :x="ml + pw - 160" :y="mt + ph - 25" class="bf-t-fg">{{ labels.single }}</text>
        <line :x1="ml + pw - 190" :x2="ml + pw - 166" :y1="mt + ph - 14" :y2="mt + ph - 14" stroke="var(--blog-fig-muted)" stroke-width="2" stroke-dasharray="5 4" />
        <text :x="ml + pw - 160" :y="mt + ph - 10" class="bf-t-fg">{{ labels.wh }}</text>

        <!-- Playhead + active dot -->
        <line class="bf-playhead" :x1="state.px" :x2="state.px" :y1="mt" :y2="mt + ph" />
        <circle r="4" :cx="state.px" :cy="state.dotY" fill="var(--blog-fig-blue)" />
      </svg>
      <div class="blog-readout" aria-live="polite">
        <span class="m">{{ labels.ours }}:</span> {{ fmtT(state.o.t) }} · {{ labels.regLong[state.o.k] }}<br />
        <span class="m">{{ labels.single }}:</span> {{ state.si == null ? labels.wall : fmtT(state.si) }} &nbsp;
        <span class="m">{{ labels.wh }}:</span> {{ fmtT(state.w) }}
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
