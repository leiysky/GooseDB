<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import {
  PREFETCH_CAP_BW,
  PREFETCH_SSD_BS,
  PREFETCH_SSD_CH,
  PREFETCH_SSD_DIE,
  PREFETCH_SSD_PAGE,
  prefetchIsMeasured,
  prefetchKLabel,
  prefetchQd1Lat,
} from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const qd = ref(1)
const bsIdx = ref(0)
const totalDies = PREFETCH_SSD_CH * PREFETCH_SSD_DIE
const dieLoad = ref<number[]>(new Array(totalDies).fill(0))

function computeLoad(qdVal: number, kVal: number, randomized: boolean): number[] {
  const pages = Math.ceil(kVal / PREFETCH_SSD_PAGE)
  const load = new Array<number>(totalDies).fill(0)
  for (let r = 0; r < qdVal; r++) {
    const start = randomized ? Math.floor(Math.random() * totalDies) : (r * 7) % totalDies
    for (let p = 0; p < pages; p++) {
      load[(start + p) % totalDies]++
    }
  }
  return load
}

// Deterministic initial paint for SSR hydration parity
dieLoad.value = computeLoad(qd.value, PREFETCH_SSD_BS[bsIdx.value], false)

const k = computed(() => PREFETCH_SSD_BS[bsIdx.value])
const busyCount = computed(() => dieLoad.value.filter((x) => x > 0).length)
const queuedCount = computed(() => dieLoad.value.filter((x) => x > 1).length)

const model = computed(() => {
  const lat = prefetchQd1Lat(k.value)
  const bytes = k.value * 1024
  let bw = (qd.value * bytes) / (lat * 1e-6)
  let lim = ''
  if (bw > PREFETCH_CAP_BW) {
    bw = PREFETCH_CAP_BW
    lim = isZh.value ? '带宽上限' : 'bandwidth ceiling'
  }
  return {
    lat: ((qd.value * bytes) / bw) * 1e6,
    bw: bw / 1e9,
    lim,
    qd1: lat,
  }
})

function fmtBw(g: number): string {
  return g >= 1 ? g.toFixed(2) : g.toFixed(3)
}

function fmtLat(us: number): string {
  return us >= 1000 ? `${(us / 1000).toFixed(2)} ms` : `${Math.round(us)} µs`
}

function repaint() {
  dieLoad.value = computeLoad(qd.value, k.value, true)
}

watch([qd, bsIdx], () => {
  repaint()
})

let timer: ReturnType<typeof setInterval> | null = null
onMounted(() => {
  const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches
  repaint()
  if (!reduced) {
    timer = setInterval(repaint, 700)
  }
})
onBeforeUnmount(() => {
  if (timer) clearInterval(timer)
})

const sqIndices = Array.from({ length: 32 }, (_, i) => i)
const channels = Array.from({ length: PREFETCH_SSD_CH }, (_, c) => c)
const diesPerCh = Array.from({ length: PREFETCH_SSD_DIE }, (_, d) => d)
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-ssd">
      <div class="blog-ctrl">
        <label>
          QD
          <input v-model.number="qd" type="range" min="1" max="32" :aria-label="isZh ? 'queue depth' : 'queue depth'" />
          <b>{{ qd }}</b>
        </label>
        <label>
          block
          <input v-model.number="bsIdx" type="range" min="0" max="8" :aria-label="isZh ? '块大小' : 'block size'" />
          <b>{{ prefetchKLabel(k) }}</b>
        </label>
      </div>
      <svg
        viewBox="0 0 680 236"
        role="img"
        :aria-label="
          isZh
            ? 'SSD 内部示意：主机的 submission queue，controller 与 FTL，8 个 channel 各挂 4 颗 die。随 QD 与块大小变化，被点亮的 die 数量变化。'
            : 'SSD internals: the host\'s submission queue, the controller and FTL, and 8 channels with 4 dies each. The number of lit dies changes with QD and block size.'
        "
      >
        <text x="10" y="14">host · NVMe SQ</text>
        <rect
          v-for="i in sqIndices"
          :key="'sq-' + i"
          :class="['bf-sq', { on: i < qd }]"
          :x="10 + (i % 8) * 14"
          :y="22 + Math.floor(i / 8) * 14"
          width="11"
          height="11"
          rx="2"
        />
        <text x="10" y="94">{{ isZh ? 'QD = 在途命令数' : 'QD = in-flight cmds' }}</text>
        <line class="bf-wire" x1="126" y1="48" x2="160" y2="48" />
        <rect class="bf-box" x="160" y="20" width="110" height="196" rx="8" />
        <text class="bf-t-fg" x="215" y="108" text-anchor="middle">controller</text>
        <text x="215" y="124" text-anchor="middle">FTL: LBA→page</text>
        <g v-for="c in channels" :key="'ch-' + c">
          <line class="bf-wire" x1="270" :y1="20 + c * 25 + 10" x2="330" :y2="20 + c * 25 + 10" />
          <text x="280" :y="20 + c * 25 + 7">ch{{ c }}</text>
          <rect
            v-for="d in diesPerCh"
            :key="'die-' + c + '-' + d"
            :class="[
              'bf-die',
              {
                q: dieLoad[c * PREFETCH_SSD_DIE + d] > 1,
                on: dieLoad[c * PREFETCH_SSD_DIE + d] === 1,
              },
            ]"
            :x="336 + d * 80"
            :y="20 + c * 25"
            width="72"
            height="20"
            rx="3"
          />
        </g>
        <text x="336" y="232">{{ isZh ? 'die × 4 / channel（示意）' : 'die × 4 / channel (illustrative)' }}</text>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <span class="m">busy dies</span> {{ busyCount }}/32
          <span class="m">· 有排队的 die（橙）</span> {{ queuedCount }}<br />
          <span class="m">QD1 latency</span> {{ fmtLat(model.qd1)
          }}<template v-if="!prefetchIsMeasured(k)"> <span class="m">(插值)</span></template>
          <span class="m"> · 带宽 ≈ {{ qd }} × {{ prefetchKLabel(k) }} / latency =</span>
          {{ fmtBw(model.bw) }} GB/s<template v-if="model.lim">
            <span class="m"> · 已触</span>{{ model.lim }}<span class="m">，latency 被排队拉长到</span>
            {{ fmtLat(model.lat) }}</template
          >
        </template>
        <template v-else>
          <span class="m">busy dies</span> {{ busyCount }}/32
          <span class="m">· dies with a queue (orange)</span> {{ queuedCount }}<br />
          <span class="m">QD1 latency</span> {{ fmtLat(model.qd1)
          }}<template v-if="!prefetchIsMeasured(k)"> <span class="m">(interpolated)</span></template>
          <span class="m"> · bandwidth ≈ {{ qd }} × {{ prefetchKLabel(k) }} / latency =</span>
          {{ fmtBw(model.bw) }} GB/s<template v-if="model.lim">
            <span class="m"> · hit the </span>{{ model.lim
            }}<span class="m">; queueing stretches latency to</span> {{ fmtLat(model.lat) }}</template
          >
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
