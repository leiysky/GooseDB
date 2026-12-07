<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { HEART_CC_PARAMS } from './data/heartMonitorData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const period = ref(100)
const dropped = ref(false)

const { TEND, STEP, BURST, PH, AVG } = HEART_CC_PARAMS
const X0 = 56
const X1 = 660
const Y0 = 200
const Y1 = 24
const xTicks = [0, 500, 1000, 1500, 2000]

function xPos(t: number): number {
  return X0 + (t / TEND) * (X1 - X0)
}

const chart = computed(() => {
  const P = period.value
  const Hh = (AVG * P) / BURST
  const ymax = Hh * 1.08
  const yPos = (v: number) => Y0 - (v / ymax) * (Y0 - Y1)

  const bursts: number[] = []
  for (let b = PH; b < TEND; b += P) bursts.push(b)

  const r = (t: number) => {
    for (let i = 0; i < bursts.length; i++) {
      if (t >= bursts[i] && t < bursts[i] + BURST) return Hh
    }
    return 0
  }

  const C = (t: number) => {
    let c = 0
    for (const b of bursts) {
      const o = Math.max(0, Math.min(t, b + BURST) - b)
      c += (o * Hh) / 1000
    }
    return c
  }

  const yTicks = [1, Math.round(Hh)].filter((v, i, a) => v > 0 && a.indexOf(v) === i)

  const burstRects = bursts.map((b) => ({
    x: xPos(b),
    y: yPos(Hh),
    width: Math.max(1, xPos(Math.min(TEND, b + BURST)) - xPos(b)),
    height: Y0 - yPos(Hh),
  }))

  const ks: number[] = []
  for (let k = 0; k * STEP <= TEND; k++) {
    if (!(dropped.value && k === 10)) ks.push(k * STEP)
  }

  let gaugeTot = 0
  let ctrTot = 0
  const gpts: string[] = []
  const dots: { cx: number; cy: number }[] = []
  const steps: string[] = []
  const gaps: { x: number; width: number; dt: number }[] = []

  ks.forEach((t, i) => {
    const g = r(t)
    gpts.push(`${xPos(t)},${yPos(g)}`)
    dots.push({ cx: xPos(t), cy: yPos(g) })
    if (i > 0) {
      const a = ks[i - 1]
      const dt = t - a
      const d = (C(t) - C(a)) / (dt / 1000)
      ctrTot += C(t) - C(a)
      gaugeTot += (g * dt) / 1000
      if (dt > 1.5 * STEP) {
        gaps.push({ x: xPos(a), width: xPos(t) - xPos(a), dt })
      } else {
        steps.push(`M${xPos(a)} ${Y0} V${yPos(d)} H${xPos(t)} V${Y0}`)
      }
    }
  })

  const truth = C(TEND) - C(0)
  const gerr = ((gaugeTot - truth) / truth) * 100
  const gapAmount = C(1100) - C(900)

  return {
    yPos,
    yTicks,
    burstRects,
    avgY: yPos(AVG),
    gpts: gpts.join(' '),
    dots,
    steps,
    gaps,
    truth,
    gaugeTot,
    ctrTot,
    gerr,
    gapAmount,
  }
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-cc">
      <div class="blog-ctrl">
        <label>
          {{ isZh ? '每批间隔' : 'batch period' }}
          <input
            v-model.number="period"
            type="range"
            min="30"
            max="250"
            step="10"
            :aria-label="isZh ? '每批间隔' : 'batch period'"
          />
          <b>{{ period }} ms</b>
        </label>
        <button
          type="button"
          class="blog-btn"
          :aria-pressed="dropped ? 'true' : 'false'"
          @click="dropped = !dropped"
        >
          {{ isZh ? '漏掉 1.0 s 那一帧' : 'drop the 1.0 s sample' }}
        </button>
        <span class="blog-tag">{{ isZh ? '示意 · 合成数据' : 'illustrative · synthetic data' }}</span>
      </div>
      <svg
        viewBox="0 0 680 220"
        role="img"
        :aria-label="
          isZh
            ? '示意图：一个算子每隔一段时间吐一批数据，灰色竖条是真实速率。橙色点是每 100 ms 读一次瞬时速率，蓝色台阶是累计计数器相减得到的窗口平均速率。'
            : 'Illustration: an operator emits a batch at a fixed period; grey bars are the true rate. Orange dots read the instantaneous rate every 100 ms; blue steps are window averages from differencing a cumulative counter.'
        "
      >
        <defs>
          <pattern id="cchatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <line x1="0" y1="0" x2="0" y2="6" class="bf-hatch" />
          </pattern>
        </defs>
        <line class="bf-axis" :x1="X0" :x2="X1" :y1="Y0" :y2="Y0" />
        <text v-for="s in xTicks" :key="'x-' + s" :x="xPos(s)" :y="Y0 + 16" text-anchor="middle">
          {{ (s / 1000).toFixed(1) }}s
        </text>
        <g v-for="v in chart.yTicks" :key="'y-' + v">
          <line class="bf-grid" :x1="X0" :x2="X1" :y1="chart.yPos(v)" :y2="chart.yPos(v)" />
          <text :x="X0 - 6" :y="chart.yPos(v) + 4" text-anchor="end">{{ v }}</text>
        </g>
        <text x="4" :y="Y1 - 8">GB/s</text>
        <rect
          v-for="(b, idx) in chart.burstRects"
          :key="'b-' + idx"
          :x="b.x"
          :y="b.y"
          :width="b.width"
          :height="b.height"
          class="bf-truth"
        />
        <line :x1="X0" :x2="X1" :y1="chart.avgY" :y2="chart.avgY" class="bf-avgL" />
        <path v-for="(d, idx) in chart.steps" :key="'s-' + idx" :d="d" class="bf-ctrS" />
        <g v-for="(g, idx) in chart.gaps" :key="'g-' + idx">
          <rect :x="g.x" :y="Y1" :width="g.width" :height="Y0 - Y1" fill="url(#cchatch)" />
          <text :x="g.x + g.width / 2" :y="Y1 - 8" text-anchor="middle" class="bf-t-fg">
            {{ isZh ? `断档 ${g.dt} ms` : `gap ${g.dt} ms` }}
          </text>
        </g>
        <polyline :points="chart.gpts" class="bf-gaugeL" />
        <circle
          v-for="(d, idx) in chart.dots"
          :key="'d-' + idx"
          :cx="d.cx"
          :cy="d.cy"
          r="3.2"
          class="bf-gaugeD"
        />
      </svg>
      <div class="blog-readout" aria-live="polite">
        <span class="m">{{ isZh ? '真实总量' : 'true total' }}</span> {{ chart.truth.toFixed(2) }} GB
        <span class="m"> · {{ isZh ? '瞬时速率采样估出' : 'gauge sampling estimates' }}</span>
        {{ chart.gaugeTot.toFixed(2) }} GB
        <span class="m">({{ chart.gerr >= 0 ? '+' : '' }}{{ chart.gerr.toFixed(0) }}%)</span>
        <span class="m"> · {{ isZh ? '累计计数器相减' : 'counter differencing' }}</span>
        {{ chart.ctrTot.toFixed(2) }} GB
        <span class="m">({{ isZh ? '误差 0' : '0 error' }})</span>
        <template v-if="dropped">
          <br />
          <span class="m">
            {{
              isZh
                ? `丢了 1.0 s 那一帧：计数器照样知道 0.9–1.1 s 一共流过 ${chart.gapAmount.toFixed(2)} GB，只是不知道这 200 ms 里怎么分布，所以画成斜线，不插值`
                : `Sample at 1.0 s missing: the counter still knows exactly ${chart.gapAmount.toFixed(2)} GB passed in 0.9–1.1 s, just not how it was spread, so the gap is hatched, not interpolated`
            }}
          </span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
