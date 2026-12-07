<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { CARD_Q05_CASES } from './data/cardinalityData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const caseIdx = ref(0)

const X0 = 224
const X1 = 660
const LMIN = 5
const LMAX = 12
const gridExps = [5, 6, 7, 8, 9, 10, 11, 12]

function xPos(v: number): number {
  return X0 + ((Math.log10(v) - LMIN) / (LMAX - LMIN)) * (X1 - X0)
}

function trimNum(x: number): string {
  const s = x >= 100 ? String(Math.round(x)) : x >= 10 ? x.toFixed(1) : x.toFixed(2)
  return s.indexOf('.') >= 0 ? s.replace(/0+$/, '').replace(/\.$/, '') : s
}

function fmtN(n: number): string {
  if (isZh.value) {
    if (n >= 1e8) return `${trimNum(n / 1e8)} 亿`
    if (n >= 1e4) return `${trimNum(n / 1e4)} 万`
    return n >= 10 ? String(Math.round(n)) : trimNum(n)
  }
  if (n >= 1e9) return `${trimNum(n / 1e9)}B`
  if (n >= 1e6) return `${trimNum(n / 1e6)}M`
  if (n >= 1e3) return `${trimNum(n / 1e3)}K`
  return n >= 10 ? String(Math.round(n)) : trimNum(n)
}

function fmtInt(n: number): string {
  return Math.round(n).toLocaleString('en-US')
}

function qerr(e: number, a: number): number {
  const ee = Math.max(e, 1)
  const aa = Math.max(a, 1)
  return Math.max(ee / aa, aa / ee)
}

function fmtQ(q: number): string {
  if (q < 1.0000005) return '1'
  if (q < 1.01) return q.toFixed(6).replace(/0+$/, '')
  if (q < 10) return q.toFixed(2)
  if (q < 1e6) return fmtInt(q)
  return q.toExponential(1).replace('e+', 'e')
}

const tabLabels = computed(() => (isZh.value ? ['C⋈S', 'orders 日期', '+ASIA'] : ['C⋈S', 'orders date', '+ASIA']))

const current = computed(() => {
  const c = CARD_Q05_CASES[isZh.value ? 'zh' : 'en'][caseIdx.value]
  const bars = c.bars.map((b, j) => {
    const y = 20 + j * 44
    const q = qerr(b.v, c.actual)
    const under = b.v < c.actual
    return {
      ...b,
      y,
      q,
      under,
      width: xPos(b.v) - X0,
      endX: xPos(b.v) + 6,
      valText: `${fmtN(b.v)} · q ${fmtQ(q)}${under ? ' ↓' : ' ↑'}`,
      dirText: under ? (isZh.value ? '低估' : 'under') : isZh.value ? '高估' : 'over',
    }
  })
  return {
    actual: c.actual,
    actualX: xPos(c.actual),
    ub: c.ub,
    ubX: c.ub ? xPos(c.ub) : null,
    bars,
  }
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-q05">
      <div class="blog-ctrl">
        <span>subset</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? 'Q05 的子集' : 'Q05 subset'">
          <button
            v-for="(lbl, i) in tabLabels"
            :key="lbl"
            type="button"
            :aria-pressed="caseIdx === i ? 'true' : 'false'"
            @click="caseIdx = i"
          >
            {{ lbl }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 196"
        role="img"
        :aria-label="
          isZh
            ? 'Q05 在 SF10 上的真实估计值与实际行数，对数坐标。customer⋈supplier：无 NDV 估 150 万，Parquet 封顶估 15 亿，Puffin theta 不封顶估 60 亿，实际 5,999,974,575。'
            : 'Real Q05 estimates and actual row counts at SF10, log scale. customer⋈supplier: 1.5 million with no NDV, 1.5 billion with the Parquet cap, 6 billion with an uncapped Puffin theta NDV; actual 5,999,974,575.'
        "
      >
        <g v-for="e in gridExps" :key="'q05e-' + e">
          <line class="bf-grid" :x1="xPos(Math.pow(10, e))" :x2="xPos(Math.pow(10, e))" y1="10" y2="170" />
          <text :x="xPos(Math.pow(10, e))" y="186" text-anchor="middle">1e{{ e }}</text>
        </g>

        <g v-for="(b, idx) in current.bars" :key="'bar-' + idx">
          <text class="bf-t-fg" :x="X0 - 8" :y="b.y + 13" text-anchor="end">{{ b.l }}</text>
          <rect class="bf-b-est" :x="X0" :y="b.y" :width="b.width" height="18" rx="3" />
          <text :x="X0 - 8" :y="b.y + 28" text-anchor="end">{{ b.n }}</text>
          <text :class="[b.q >= 10 ? 'bf-t-warn' : 'bf-t-fg', 'bf-halo']" :x="b.endX" :y="b.y + 13">
            {{ b.valText }}
          </text>
        </g>

        <line class="bf-l-true" :x1="current.actualX" :x2="current.actualX" y1="10" y2="162" />
        <text class="bf-t-fg bf-halo" :x="current.actualX + 4" y="160">
          {{ isZh ? '实际' : 'actual' }} {{ fmtInt(current.actual) }}
        </text>
        <template v-if="current.ubX !== null">
          <line class="bf-l-ub" :x1="current.ubX" :x2="current.ubX" y1="16" y2="162" />
          <text class="bf-halo" :x="current.ubX - 4" y="12" text-anchor="end">
            {{ isZh ? '可证明上界 |C|×|S|' : 'provable bound |C|×|S|' }}
          </text>
        </template>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-for="(b, idx) in current.bars" :key="'ro-' + idx">
          <br v-if="idx > 0" />
          <span class="m">{{ b.l }}:</span> {{ fmtInt(b.v) }} (q-error {{ fmtQ(b.q) }}, {{ b.dirText }})
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
