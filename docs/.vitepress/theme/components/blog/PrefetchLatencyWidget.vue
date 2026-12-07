<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { PREFETCH_LAD, prefetchKLabel } from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const bsIdx = ref(5)

const X0 = 70
const X1 = 640
const Y0 = 240
const Y1 = 20
const LMIN = Math.log(20)
const LMAX = Math.log(20000)

function xPos(k: number): number {
  return X0 + (Math.log(k / 4) / Math.log(256)) * (X1 - X0)
}

function yPos(us: number): number {
  return Y0 - ((Math.log(us) - LMIN) / (LMAX - LMIN)) * (Y0 - Y1)
}

const yTicks = [100, 1000, 10000]
const measuredPoints = PREFETCH_LAD.map((r) => `${xPos(r.k)},${yPos(r.avg)}`).join(' ')
const current = computed(() => PREFETCH_LAD[bsIdx.value])
const mult = computed(() => current.value.k / 4)
const latMult = computed(() => current.value.avg / PREFETCH_LAD[0].avg)
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-lat">
      <div class="blog-ctrl">
        <label>
          block
          <input v-model.number="bsIdx" type="range" min="0" max="5" :aria-label="isZh ? '块大小' : 'block size'" />
          <b>{{ prefetchKLabel(current.k) }}</b>
        </label>
      </div>
      <svg
        viewBox="0 0 680 280"
        role="img"
        :aria-label="
          isZh
            ? '双对数坐标：横轴块大小 4K 到 1M，纵轴 QD1 平均 latency。实测曲线从 67.5 微秒涨到 378 微秒，远低于从 4K 线性外推的直线。'
            : 'Log-log plot: block size from 4K to 1M on the x axis, QD1 average latency on the y axis. The measured curve rises from 67.5 µs to 378 µs, far below a straight-line extrapolation from 4K.'
        "
      >
        <g v-for="v in yTicks" :key="'yt-' + v">
          <line class="bf-grid" :x1="X0" :x2="X1" :y1="yPos(v)" :y2="yPos(v)" />
          <text :x="X0 - 8" :y="yPos(v) + 4" text-anchor="end">{{ v >= 1000 ? `${v / 1000} ms` : `${v} µs` }}</text>
        </g>
        <line class="bf-axis" :x1="X0" :x2="X1" :y1="Y0" :y2="Y0" />
        <text
          v-for="r in PREFETCH_LAD"
          :key="'xl-' + r.k"
          :x="xPos(r.k)"
          :y="Y0 + 16"
          text-anchor="middle"
        >
          {{ prefetchKLabel(r.k) }}
        </text>
        <text :x="X1" :y="Y0 + 32" text-anchor="end">block size (log)</text>
        <text :x="X0" y="12">QD1 avg latency (log)</text>
        <line
          :x1="xPos(4)"
          :y1="yPos(PREFETCH_LAD[0].avg)"
          :x2="xPos(1024)"
          :y2="yPos(PREFETCH_LAD[0].avg * 256)"
          stroke="var(--blog-fig-orange)"
          stroke-width="2"
          stroke-dasharray="5 4"
        />
        <text :x="xPos(1024) - 6" :y="yPos(PREFETCH_LAD[0].avg * 256) + 16" text-anchor="end">
          {{ isZh ? '线性外推 ×256 → 17.3 ms' : 'linear ×256 → 17.3 ms' }}
        </text>
        <polyline :points="measuredPoints" fill="none" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <text :x="xPos(1024) - 6" :y="yPos(PREFETCH_LAD[5].avg) + 20" text-anchor="end">
          {{ isZh ? '实测 ×5.6 → 378 µs' : 'measured ×5.6 → 378 µs' }}
        </text>
        <line
          class="bf-grid"
          :x1="xPos(current.k)"
          :x2="xPos(current.k)"
          :y1="Y1"
          :y2="Y0"
          stroke-dasharray="2 3"
        />
        <g
          v-for="(r, i) in PREFETCH_LAD"
          :key="'dot-' + r.k"
          style="cursor: pointer"
          @mouseenter="bsIdx = i"
          @click="bsIdx = i"
        >
          <circle :cx="xPos(r.k)" :cy="yPos(r.avg)" r="12" fill="transparent" />
          <circle
            :cx="xPos(r.k)"
            :cy="yPos(r.avg)"
            :r="i === bsIdx ? 6 : 4.5"
            fill="var(--blog-fig-blue)"
            stroke="var(--blog-fig-bg)"
            stroke-width="2"
          />
        </g>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          {{ prefetchKLabel(current.k) }} <span class="m">avg / p50 / p99</span>
          {{ current.avg.toFixed(1) }} / {{ current.p50.toFixed(1) }} / {{ current.p99.toFixed(1) }} µs
          <span class="m">· QD1 带宽</span> {{ current.bw }} GB/s<br />
          <span class="m">数据量 ×</span>{{ mult }} <span class="m">→ latency ×</span>{{ latMult.toFixed(1) }}
          <span class="m">（线性外推应为 ×{{ mult }}）</span>
        </template>
        <template v-else>
          {{ prefetchKLabel(current.k) }} <span class="m">avg / p50 / p99</span>
          {{ current.avg.toFixed(1) }} / {{ current.p50.toFixed(1) }} / {{ current.p99.toFixed(1) }} µs
          <span class="m">· QD1 bandwidth</span> {{ current.bw }} GB/s<br />
          <span class="m">data ×</span>{{ mult }} <span class="m">→ latency ×</span>{{ latMult.toFixed(1) }}
          <span class="m">(linear would be ×{{ mult }})</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
