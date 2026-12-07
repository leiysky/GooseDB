<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { BENCH_NOISE_PARAMS, createDeterministicRng, sampleGaussian } from './data/benchmarkData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const sigPct = ref(1.0)
const effPct = ref(0.0)
const tail = ref(0)

const { N, GATE, LO, HI, BW, SEED, SPIKE_PROB, SPIKE_MULT } = BENCH_NOISE_PARAMS
const NB = Math.round((HI - LO) / BW)
const X0 = 40
const X1 = 660
const Y0 = 200
const Y1 = 24
const xTicks = [-0.1, -0.05, 0, 0.05, 0.1, 0.15]

function xPos(v: number): number {
  return X0 + ((v - LO) / (HI - LO)) * (X1 - X0)
}

function sgn(x: number, d = 2): string {
  return (x > 0 ? '+' : x < 0 ? '−' : '') + Math.abs(x).toFixed(d)
}

function pct(p: number): string {
  if (p < 0.0005) return '<0.05%'
  if (p >= 0.995) return '>99.5%'
  return `${(p * 100).toFixed(p < 0.01 ? 2 : 1)}%`
}

function runSample(r: () => number, mu: number, sig: number, withTail: number): number {
  let v = mu * (1 + sig * sampleGaussian(r))
  if (withTail && r() < SPIKE_PROB) v *= SPIKE_MULT
  return v
}

function simulate(sig: number, eff: number, withTail: number): { one: number[]; med: number[] } {
  const r = createDeterministicRng(SEED)
  const one: number[] = []
  const med: number[] = []
  for (let i = 0; i < N; i++) {
    const d: number[] = []
    for (let k = 0; k < 3; k++) {
      let b: number
      let c: number
      if (k & 1) {
        c = runSample(r, 1 + eff, sig, withTail)
        b = runSample(r, 1, sig, withTail)
      } else {
        b = runSample(r, 1, sig, withTail)
        c = runSample(r, 1 + eff, sig, withTail)
      }
      d.push(c / b - 1)
    }
    one.push(d[0])
    d.sort((a, b) => a - b)
    med.push(d[1])
  }
  return { one, med }
}

function exceedRate(a: number[]): number {
  let n = 0
  for (let i = 0; i < a.length; i++) if (a[i] > GATE) n++
  return n / a.length
}

function histogram(a: number[]): number[] {
  const h = new Array<number>(NB).fill(0)
  for (let idx = 0; idx < a.length; idx++) {
    const i = Math.floor((a[idx] - LO) / BW)
    if (i >= 0 && i < NB) h[i]++
  }
  return h
}

function polyLine(h: number[], mx: number): string {
  const pts: string[] = []
  for (let i = 0; i < NB; i++) {
    const y = Y0 - (h[i] / mx) * (Y0 - Y1 - 14)
    pts.push(`${xPos(LO + i * BW)},${y}`, `${xPos(LO + (i + 1) * BW)},${y}`)
  }
  return pts.join(' ')
}

const state = computed(() => {
  const sig = sigPct.value / 100
  const eff = effPct.value / 100
  const s = simulate(sig, eff, tail.value)
  const z = eff === 0 ? s : simulate(sig, 0, tail.value)
  const h1 = histogram(s.one)
  const h3 = histogram(s.med)
  const mx = Math.max(...h1, ...h3) || 1
  const r1 = exceedRate(s.one)
  const r3 = exceedRate(s.med)
  const n1 = exceedRate(z.one)
  const n3 = exceedRate(z.med)
  return {
    eff,
    p1: polyLine(h1, mx),
    p3: polyLine(h3, mx),
    tx: xPos(Math.max(LO, Math.min(HI, eff))),
    r1,
    r3,
    n1,
    n3,
  }
})

const labels = computed(() =>
  isZh.value
    ? {
        pair1: '1 对',
        med3: '3 对中位',
        gate: 'gate +3%',
        truth: '真实 Δ',
        axisD: '测出来的 Δ',
        flag: '判回退',
        nullHead: '如果这题其实没变（Δ = 0）',
        perT2: '121 题平均误报',
        atLeast: '至少误报一题',
        miss: '漏报',
        fa: '这时判回退也算误报',
        col: '：',
      }
    : {
        pair1: '1 pair',
        med3: 'median of 3',
        gate: 'gate +3%',
        truth: 'true Δ',
        axisD: 'measured Δ',
        flag: 'flagged',
        nullHead: "If the query didn't actually change (Δ = 0)",
        perT2: 'false alarms per 121-query run',
        atLeast: 'at least one false alarm',
        miss: 'missed',
        fa: 'any flag here is a false alarm',
        col: ': ',
      },
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-noise">
      <div class="blog-ctrl">
        <label>
          σ / run
          <input
            v-model.number="sigPct"
            type="range"
            min="0.2"
            max="4"
            step="0.1"
            :aria-label="isZh ? '单次运行噪声' : 'per-run noise'"
          />
          <b>{{ sigPct.toFixed(1) }}%</b>
        </label>
        <label>
          true Δ
          <input
            v-model.number="effPct"
            type="range"
            min="-4"
            max="12"
            step="0.5"
            :aria-label="isZh ? '真实效应' : 'true effect'"
          />
          <b>{{ sgn(effPct, 1) }}%</b>
        </label>
        <span class="blog-seg" role="group" :aria-label="isZh ? '噪声形状' : 'noise shape'">
          <button type="button" :aria-pressed="tail === 0 ? 'true' : 'false'" @click="tail = 0">
            {{ isZh ? '正态' : 'normal' }}
          </button>
          <button type="button" :aria-pressed="tail === 1 ? 'true' : 'false'" @click="tail = 1">
            {{ isZh ? '偶发尖刺' : 'occasional spikes' }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 236"
        role="img"
        :aria-label="
          isZh
            ? '模拟：测出来的 Δ 的分布。虚线是只跑 1 对，蓝线是 3 对取中位数，橙色虚线是 +3% 的闸门。'
            : 'Simulation: distribution of the measured Δ. Dashed line is a single pair, blue line is the median of 3 pairs, the orange dashed line is the +3% gate.'
        "
      >
        <g v-for="v in xTicks" :key="'xt-' + v">
          <line class="bf-grid" :x1="xPos(v)" :x2="xPos(v)" :y1="Y1" :y2="Y0" />
          <text :x="xPos(v)" :y="Y0 + 16" text-anchor="middle">
            {{ (v > 0 ? '+' : v < 0 ? '−' : '') + Math.abs(Math.round(v * 100)) }}%
          </text>
        </g>
        <line class="bf-axis" :x1="X0" :x2="X1" :y1="Y0" :y2="Y0" />
        <text :x="X1" :y="Y0 + 32" text-anchor="end">{{ labels.axisD }}</text>
        <rect
          :x="xPos(GATE)"
          :y="Y1"
          :width="X1 - xPos(GATE)"
          :height="Y0 - Y1"
          fill="var(--blog-fig-orange)"
          fill-opacity="0.08"
        />
        <line
          :x1="xPos(GATE)"
          :x2="xPos(GATE)"
          :y1="Y1 - 6"
          :y2="Y0"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.5"
          stroke-dasharray="5 4"
        />
        <text :x="xPos(GATE) + 4" :y="Y1 - 8">{{ labels.gate }}</text>
        <polyline
          :points="state.p1"
          fill="none"
          stroke="var(--blog-fig-muted)"
          stroke-width="1.5"
          stroke-dasharray="3 3"
        />
        <polyline :points="state.p3" fill="none" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <line
          :x1="state.tx"
          :x2="state.tx"
          :y1="Y1"
          :y2="Y0"
          stroke="currentColor"
          stroke-width="1"
          opacity="0.6"
        />
        <text
          class="bf-t-fg"
          :x="state.tx + (state.eff > 0.1 ? -4 : 4)"
          :y="Y1 + 10"
          :text-anchor="state.eff > 0.1 ? 'end' : 'start'"
        >
          {{ labels.truth }}
        </text>
        <line :x1="X0 + 4" :x2="X0 + 24" y1="14" y2="14" stroke="var(--blog-fig-muted)" stroke-width="1.5" stroke-dasharray="3 3" />
        <text :x="X0 + 28" y="18">{{ labels.pair1 }}</text>
        <line :x1="X0 + 84" :x2="X0 + 104" y1="14" y2="14" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <text :x="X0 + 108" y="18">{{ labels.med3 }}</text>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <span class="m">{{ isZh ? '真实 Δ' : 'true Δ' }} {{ sgn(state.eff * 100, 1) }}% →</span>
        <template v-if="state.eff > GATE">
          {{ ' ' }}{{ labels.miss }}{{ labels.col }}{{ labels.pair1 }} {{ pct(1 - state.r1) }} ·
          {{ labels.med3 }} {{ pct(1 - state.r3) }}
        </template>
        <template v-else>
          {{ ' ' }}{{ labels.flag }}{{ labels.col }}{{ labels.pair1 }} {{ pct(state.r1) }} ·
          {{ labels.med3 }} {{ pct(state.r3) }}
          <span v-if="state.eff !== 0" class="m"> ({{ labels.fa }})</span>
        </template>
        <br />
        <span class="m">{{ labels.nullHead }} · {{ labels.perT2 }}{{ labels.col }}</span>
        {{ labels.pair1 }} {{ (121 * state.n1).toFixed(2) }} · {{ labels.med3 }} {{ (121 * state.n3).toFixed(2) }}
        <span class="m"> · {{ labels.atLeast }}{{ labels.col }}</span>
        {{ pct(1 - Math.pow(1 - state.n1, 121)) }} / {{ pct(1 - Math.pow(1 - state.n3, 121)) }}
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
