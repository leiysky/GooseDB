<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { PREFETCH_SAT_DATA } from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const selIdx = ref(2)

const Y0 = 180
const Y1 = 30
const ticks = [1, 2, 3]

function xPos(ox: number, t: number): number {
  const X0 = ox + 44
  const X1 = ox + 300
  return X0 + ((t - 1) / 15) * (X1 - X0)
}

function yPos(v: number, max: number): number {
  return Y0 - (v / max) * (Y0 - Y1)
}

const bwPoints = PREFETCH_SAT_DATA.map((d) => `${xPos(10, d.t)},${yPos(d.bw, 3.5)}`).join(' ')
const latPoints = PREFETCH_SAT_DATA.map((d) => `${xPos(360, d.t)},${yPos(d.lat / 1000, 3)}`).join(' ')

const current = computed(() => PREFETCH_SAT_DATA[selIdx.value])
const estBw = computed(() => (current.value.t * 524288) / (current.value.lat * 1e-6) / 1e9)

function fmtLat(us: number): string {
  return us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${Math.round(us)} µs`
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-sat">
      <div class="blog-ctrl">
        <span>threads × 512K, QD1 each</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? '线程数' : 'threads'">
          <button
            v-for="(d, i) in PREFETCH_SAT_DATA"
            :key="d.t"
            type="button"
            :aria-pressed="selIdx === i ? 'true' : 'false'"
            @click="selIdx = i"
          >
            {{ d.t }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 220"
        role="img"
        :aria-label="
          isZh
            ? '两个小图：左为带宽，1 线程 2.116 GB/s，8 线程 3.145，16 线程 3.145，贴着 3.1 GB/s 上限；右为平均 latency，0.232 ms、1.32 ms、2.65 ms。'
            : 'Two small charts. Left, bandwidth: 2.116 GB/s at 1 thread, 3.145 at 8, 3.145 at 16, flat against the 3.1 GB/s ceiling. Right, average latency: 0.232 ms, 1.32 ms, 2.65 ms.'
        "
      >
        <!-- Left Panel: Bandwidth -->
        <text class="bf-t-fg" x="10" y="14">bandwidth (GB/s)</text>
        <g v-for="v in ticks" :key="'bw-t-' + v">
          <line class="bf-grid" x1="54" x2="310" :y1="yPos(v, 3.5)" :y2="yPos(v, 3.5)" />
          <text x="48" :y="yPos(v, 3.5) + 4" text-anchor="end">{{ v }}</text>
        </g>
        <line class="bf-axis" x1="54" x2="310" :y1="Y0" :y2="Y0" />
        <text v-for="d in PREFETCH_SAT_DATA" :key="'bw-x-' + d.t" :x="xPos(10, d.t)" :y="Y0 + 16" text-anchor="middle">
          {{ d.t }}
        </text>
        <text x="310" :y="Y0 + 32" text-anchor="end">threads</text>
        <line
          x1="54"
          x2="310"
          :y1="yPos(3.1, 3.5)"
          :y2="yPos(3.1, 3.5)"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.5"
          stroke-dasharray="5 4"
        />
        <text x="58" :y="yPos(3.1, 3.5) - 6">device ceiling ≈ 3.1 GB/s</text>
        <polyline :points="bwPoints" fill="none" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <g v-for="(d, i) in PREFETCH_SAT_DATA" :key="'bw-d-' + d.t" style="cursor: pointer" @mouseenter="selIdx = i" @click="selIdx = i">
          <circle
            :cx="xPos(10, d.t)"
            :cy="yPos(d.bw, 3.5)"
            :r="selIdx === i ? 6 : 4.5"
            fill="var(--blog-fig-blue)"
            stroke="var(--blog-fig-bg)"
            stroke-width="2"
          />
          <circle :cx="xPos(10, d.t)" :cy="yPos(d.bw, 3.5)" r="12" fill="transparent" />
        </g>
        <text
          class="bf-t-fg"
          :x="xPos(10, current.t) + (selIdx === 2 ? -8 : 8)"
          :y="yPos(current.bw, 3.5) + 18"
          :text-anchor="selIdx === 2 ? 'end' : 'start'"
        >
          {{ current.bw.toFixed(3) }}
        </text>

        <!-- Right Panel: Latency -->
        <text class="bf-t-fg" x="360" y="14">avg latency (ms)</text>
        <g v-for="v in ticks" :key="'lat-t-' + v">
          <line class="bf-grid" x1="404" x2="660" :y1="yPos(v, 3)" :y2="yPos(v, 3)" />
          <text x="398" :y="yPos(v, 3) + 4" text-anchor="end">{{ v }}</text>
        </g>
        <line class="bf-axis" x1="404" x2="660" :y1="Y0" :y2="Y0" />
        <text v-for="d in PREFETCH_SAT_DATA" :key="'lat-x-' + d.t" :x="xPos(360, d.t)" :y="Y0 + 16" text-anchor="middle">
          {{ d.t }}
        </text>
        <text x="660" :y="Y0 + 32" text-anchor="end">threads</text>
        <polyline :points="latPoints" fill="none" stroke="var(--blog-fig-blue)" stroke-width="2" />
        <g v-for="(d, i) in PREFETCH_SAT_DATA" :key="'lat-d-' + d.t" style="cursor: pointer" @mouseenter="selIdx = i" @click="selIdx = i">
          <circle
            :cx="xPos(360, d.t)"
            :cy="yPos(d.lat / 1000, 3)"
            :r="selIdx === i ? 6 : 4.5"
            fill="var(--blog-fig-blue)"
            stroke="var(--blog-fig-bg)"
            stroke-width="2"
          />
          <circle :cx="xPos(360, d.t)" :cy="yPos(d.lat / 1000, 3)" r="12" fill="transparent" />
        </g>
        <text
          class="bf-t-fg"
          :x="xPos(360, current.t) + (selIdx === 2 ? -8 : 8)"
          :y="yPos(current.lat / 1000, 3) - 10"
          :text-anchor="selIdx === 2 ? 'end' : 'start'"
        >
          {{ (current.lat / 1000).toFixed(2) }} ms
        </text>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <span class="m">Little's law:</span> {{ current.t }} × 512 KiB / {{ fmtLat(current.lat) }} ≈
          {{ estBw.toFixed(2) }} GB/s <span class="m">· fio 实测</span> {{ current.bw.toFixed(3) }} GB/s<template
            v-if="selIdx === 2"
            ><br /><span class="m">比 8 线程：带宽 ×</span
            >{{ (PREFETCH_SAT_DATA[2].bw / PREFETCH_SAT_DATA[1].bw).toFixed(2)
            }}<span class="m">，latency ×</span
            >{{ (PREFETCH_SAT_DATA[2].lat / PREFETCH_SAT_DATA[1].lat).toFixed(2) }}</template
          >
        </template>
        <template v-else>
          <span class="m">Little's law:</span> {{ current.t }} × 512 KiB / {{ fmtLat(current.lat) }} ≈
          {{ estBw.toFixed(2) }} GB/s <span class="m">· fio measured</span> {{ current.bw.toFixed(3) }} GB/s<template
            v-if="selIdx === 2"
            ><br /><span class="m">vs 8 threads: bandwidth ×</span
            >{{ (PREFETCH_SAT_DATA[2].bw / PREFETCH_SAT_DATA[1].bw).toFixed(2)
            }}<span class="m">, latency ×</span
            >{{ (PREFETCH_SAT_DATA[2].lat / PREFETCH_SAT_DATA[1].lat).toFixed(2) }}</template
          >
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
