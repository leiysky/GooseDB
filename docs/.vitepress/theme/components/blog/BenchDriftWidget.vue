<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { BENCH_ANCHORS, BENCH_NAGG, createDeterministicRng } from './data/benchmarkData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const drift = ref(0)
const paired = ref(0)

const LO = -8
const HI = 20
const X0 = 40
const X1 = 660
const xTicks = [-5, 0, 5, 10, 15, 20]

function xPos(v: number): number {
  return X0 + ((Math.max(LO, Math.min(HI, v)) - LO) / (HI - LO)) * (X1 - X0)
}

function sgn(x: number, d = 2): string {
  return (x > 0 ? '+' : x < 0 ? '−' : '') + Math.abs(x).toFixed(d)
}

const rng = createDeterministicRng(7)
const jitters = BENCH_NAGG.map(() => 116 + rng() * 76)

const computedState = computed(() => {
  const eff = paired.value ? 0 : drift.value
  let n = 0
  let nsmall = 0
  let mx = 0

  const anchors = BENCH_ANCHORS.map((a, i) => {
    const v = ((1 + a[1] / 100) * (1 + eff / 100) - 1) * 100
    mx = Math.max(mx, Math.abs(v))
    const bad = Math.abs(v) > 3
    return {
      name: a[0],
      v,
      bad,
      cx: xPos(v),
      cy: 30 + i * 8,
    }
  })

  const queries = BENCH_NAGG.map((q, i) => {
    const v = ((1 + q[0] / 100) * (1 + eff / 100) - 1) * 100
    const ms = (q[1] * v) / 100
    const big = ms > 20
    const flagged = v > 3 && big
    if (flagged) n++
    else if (v > 3) nsmall++
    return {
      cx: xPos(v),
      cy: jitters[i],
      big,
      flagged,
    }
  })

  return { anchors, queries, n, nsmall, mx, valid: mx <= 3 }
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-drift">
      <div class="blog-ctrl">
        <label>
          machine drift
          <input
            v-model.number="drift"
            type="range"
            min="-5"
            max="5"
            step="0.25"
            :aria-label="isZh ? '机器漂移' : 'machine drift'"
          />
          <b>{{ sgn(drift, 2) }}%</b>
        </label>
        <span class="blog-seg" role="group" :aria-label="isZh ? '比较方式' : 'comparison'">
          <button type="button" :aria-pressed="paired === 0 ? 'true' : 'false'" @click="paired = 0">
            {{ isZh ? '固化 baseline' : 'pinned baseline' }}
          </button>
          <button type="button" :aria-pressed="paired === 1 ? 'true' : 'false'" @click="paired = 1">
            {{ isZh ? '交替配对' : 'alternating pairs' }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 224"
        role="img"
        :aria-label="
          isZh
            ? '上排：5 道锚点题 live base 相对固化 baseline 的偏移，灰带是 ±3%。下排：121 道题 cand 相对 baseline 的 Δ，橙色是被判回退的题。'
            : 'Top row: drift of the 5 anchor queries\' live base against the pinned baseline, with a gray ±3% band. Bottom row: Δ of all 121 queries against the baseline, orange where flagged as regressions.'
        "
      >
        <g v-for="v in xTicks" :key="'dt-' + v">
          <line class="bf-grid" :x1="xPos(v)" :x2="xPos(v)" y1="20" y2="200" />
          <text :x="xPos(v)" y="216" text-anchor="middle">{{ (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(v) }}%</text>
        </g>
        <text class="bf-t-fg" :x="X0" y="14">
          {{ isZh ? '5 道锚点：live base 相对固化基线' : '5 anchors: live base vs pinned' }}
        </text>
        <rect :x="xPos(-3)" y="22" :width="xPos(3) - xPos(-3)" height="44" fill="var(--blog-fig-neutral)" />
        <text class="bf-t-fg" :x="X0" y="92">
          {{ isZh ? '121 题：cand 相对基线的 Δ' : '121 queries: cand Δ vs baseline' }}
        </text>
        <line
          :x1="xPos(3)"
          :x2="xPos(3)"
          y1="98"
          y2="200"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.5"
          stroke-dasharray="5 4"
        />
        <text :x="xPos(3) + 4" y="108">gate +3% &amp; &gt; 20 ms</text>
        <line class="bf-axis" :x1="X0" :x2="X1" y1="200" y2="200" />
        <g v-for="a in computedState.anchors" :key="a.name">
          <circle :cx="a.cx" :cy="a.cy" r="4" :fill="a.bad ? 'var(--blog-fig-orange)' : 'var(--blog-fig-blue)'" />
          <text
            :x="a.cx + (a.v > 14 ? -7 : 7)"
            :y="a.cy + 4"
            :text-anchor="a.v > 14 ? 'end' : 'start'"
            font-size="9.5"
          >
            {{ a.name }}
          </text>
        </g>
        <circle
          v-for="(q, idx) in computedState.queries"
          :key="'q-' + idx"
          :cx="q.cx"
          :cy="q.cy"
          r="3"
          :fill="q.flagged ? 'var(--blog-fig-orange)' : q.big ? 'var(--blog-fig-blue)' : 'none'"
          :stroke="q.flagged ? 'var(--blog-fig-orange)' : 'var(--blog-fig-blue)'"
          stroke-width="1"
          :fill-opacity="q.flagged ? 0.95 : 0.55"
        />
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="paired">
          <span class="m">{{
            isZh
              ? '交替配对：漂移同时作用在一对里的 base 和 cand 上，相除就消掉了'
              : 'Alternating pairs: drift hits base and cand in the same pair, so it divides out'
          }}</span><br />
        </template>
        <span class="m">{{ isZh ? '被判回退：' : 'flagged: ' }}</span><b>{{ computedState.n }}</b>/121
        <span v-if="computedState.nsmall" class="m">
          {{
            isZh
              ? `（另有 ${computedState.nsmall} 题 Δ > 3% 但不到 20 ms，不算）`
              : ` (plus ${computedState.nsmall} over 3% but under 20 ms, which don't count)`
          }}
        </span>
        <template v-if="!paired">
          <br />
          <span class="m">{{ isZh ? '锚点最大偏移：' : 'largest anchor drift: ' }}</span>
          {{ computedState.mx.toFixed(2) }}% →
          <template v-if="computedState.valid">{{ isZh ? '本轮有效' : 'run is valid' }}</template>
          <b v-else>{{ isZh ? '本轮作废，重跑' : 'run is void, rerun' }}</b>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
