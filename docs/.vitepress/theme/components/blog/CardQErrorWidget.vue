<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { createDeterministicRng } from './data/benchmarkData'
import { CARD_QERR_KMAX, CARD_QERR_NSIM, CARD_QERR_QS, CARD_QERR_SEED } from './data/cardinalityData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const qIdx = ref(2)
const kVal = ref(5)

const X0 = 60
const X1 = 650
const Y0 = 210
const Y1 = 14
const YMAX = 10
const yExps = [0, 2, 4, 6, 8, 10]
const ks = Array.from({ length: CARD_QERR_KMAX }, (_, i) => i + 1)

function xPos(k: number): number {
  return X0 + ((k - 1) / (CARD_QERR_KMAX - 1)) * (X1 - X0)
}

function yPos(q: number): number {
  return Y0 - (Math.min(YMAX, Math.log10(q)) / YMAX) * (Y0 - Y1)
}

function fmtInt(n: number): string {
  return Math.round(n).toLocaleString('en-US')
}

function fmtQ(q: number): string {
  if (q < 1.0000005) return '1'
  if (q < 1.01) return q.toFixed(6).replace(/0+$/, '')
  if (q < 10) return q.toFixed(2)
  if (q < 1e6) return fmtInt(q)
  return q.toExponential(1).replace('e+', 'e')
}

interface SimStep {
  med: number
  p90: number
}

const simCache = new Map<number, SimStep[]>()
function runSim(q: number): SimStep[] {
  const cached = simCache.get(q)
  if (cached) return cached
  const r = createDeterministicRng(CARD_QERR_SEED)
  const lq = Math.log(q)
  const acc = new Float64Array(CARD_QERR_NSIM)
  const res: SimStep[] = []
  for (let k = 1; k <= CARD_QERR_KMAX; k++) {
    const a: number[] = []
    for (let i = 0; i < CARD_QERR_NSIM; i++) {
      acc[i] += (2 * r() - 1) * lq
      a.push(Math.abs(acc[i]))
    }
    a.sort((u, v) => u - v)
    res.push({
      med: Math.exp(a[Math.floor(CARD_QERR_NSIM * 0.5)]),
      p90: Math.exp(a[Math.floor(CARD_QERR_NSIM * 0.9)]),
    })
  }
  simCache.set(q, res)
  return res
}

const state = computed(() => {
  const q = CARD_QERR_QS[qIdx.value]
  const kk = kVal.value
  const s = runSim(q)
  const sysPts = ks.map((k) => `${xPos(k)},${yPos(Math.pow(q, k))}`).join(' ')
  const medPts = ks.map((k) => `${xPos(k)},${yPos(s[k - 1].med)}`).join(' ')
  const p90Pts = ks.map((k) => `${xPos(k)},${yPos(s[k - 1].p90)}`).join(' ')
  const up = ks.map((k) => `${xPos(k)},${yPos(s[k - 1].p90)}`)
  const dn = [...ks].reverse().map((k) => `${xPos(k)},${yPos(s[k - 1].med)}`)
  const bandPath = `M${up.join('L')}L${dn.join('L')}Z`
  const sv = Math.pow(q, kk)
  return {
    q,
    kk,
    sysPts,
    medPts,
    p90Pts,
    bandPath,
    sv,
    med: s[kk - 1].med,
    p90: s[kk - 1].p90,
  }
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-qerr">
      <div class="blog-ctrl">
        <label>
          {{ isZh ? '每层 q-error' : 'q-error per join' }}
          <input
            v-model.number="qIdx"
            type="range"
            min="0"
            max="5"
            :aria-label="isZh ? '每层 join 的最大 q-error' : 'maximum q-error per join'"
          />
          <b>{{ state.q }}×</b>
        </label>
        <label>
          {{ isZh ? 'join 层数' : 'joins' }}
          <input
            v-model.number="kVal"
            type="range"
            min="1"
            max="10"
            :aria-label="isZh ? 'join 层数' : 'number of joins'"
          />
          <b>{{ state.kk }}</b>
        </label>
      </div>
      <svg
        viewBox="0 0 680 250"
        role="img"
        :aria-label="
          isZh
            ? '横轴 join 层数 1 到 10，纵轴总 q-error 对数坐标。橙色虚线是每层误差同向时的 q 的 k 次方；蓝线和阴影是误差方向随机时模拟出的中位数和 50 到 90 分位。'
            : 'x axis: join depth 1 to 10; y axis: total q-error, log scale. Dashed orange line: q to the power k when every error points the same way. Blue line and band: simulated median and 50th to 90th percentile when directions are random.'
        "
      >
        <g v-for="e in yExps" :key="'qe-' + e">
          <line class="bf-grid" :x1="X0" :x2="X1" :y1="yPos(Math.pow(10, e))" :y2="yPos(Math.pow(10, e))" />
          <text :x="X0 - 8" :y="yPos(Math.pow(10, e)) + 4" text-anchor="end">{{ e === 0 ? '1' : `1e${e}` }}</text>
        </g>
        <line class="bf-axis" :x1="X0" :x2="X1" :y1="Y0" :y2="Y0" />
        <text v-for="k in ks" :key="'xk-' + k" :x="xPos(k)" :y="Y0 + 16" text-anchor="middle">{{ k }}</text>
        <text :x="X1" :y="Y0 + 32" text-anchor="end">{{ isZh ? 'join 层数' : 'join depth' }}</text>
        <text :x="X0" y="10">total q-error (log)</text>

        <path class="bf-band" :d="state.bandPath" />
        <polyline class="bf-l-sys" :points="state.sysPts" />
        <polyline class="bf-l-med" :points="state.medPts" />
        <polyline class="bf-l-p90" :points="state.p90Pts" />

        <line
          class="bf-grid"
          stroke-dasharray="2 3"
          :x1="xPos(state.kk)"
          :x2="xPos(state.kk)"
          :y1="Y1"
          :y2="Y0"
        />
        <circle class="bf-d-sys" r="5" :cx="xPos(state.kk)" :cy="yPos(state.sv)" />
        <circle class="bf-d-med" r="5" :cx="xPos(state.kk)" :cy="yPos(state.med)" />

        <line class="bf-l-sys" :x1="X0 + 10" :x2="X0 + 34" :y1="Y1 + 6" :y2="Y1 + 6" />
        <text class="bf-t-fg" :x="X0 + 40" :y="Y1 + 10">
          {{ isZh ? '同向（系统性）: q^k' : 'same direction (systematic): q^k' }}
        </text>
        <rect class="bf-band" :x="X0 + 10" :y="Y1 + 18" width="24" height="10" />
        <line class="bf-l-med" :x1="X0 + 10" :x2="X0 + 34" :y1="Y1 + 28" :y2="Y1 + 28" />
        <text class="bf-t-fg" :x="X0 + 40" :y="Y1 + 28">
          {{ isZh ? '方向随机: median, p50–p90' : 'random direction: median, p50–p90' }}
        </text>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <span class="m">{{ state.kk }} 层 join，每层 q-error 最多 {{ state.q }} 倍 ·</span>
          同向：{{ fmtQ(state.sv) }}<span class="m"> · 方向随机：中位数 </span>{{ fmtQ(state.med)
          }}<span class="m">，p90 </span>{{ fmtQ(state.p90) }}
        </template>
        <template v-else>
          <span class="m">{{ state.kk }} joins, each off by up to {{ state.q }}× ·</span>
          same direction: {{ fmtQ(state.sv) }}<span class="m"> · random direction: median </span>{{ fmtQ(state.med)
          }}<span class="m">, p90 </span>{{ fmtQ(state.p90) }}
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
