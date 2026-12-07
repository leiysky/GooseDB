<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { PREFETCH_TIMELINE_SCENARIOS, type TimelineIoItem } from './data/prefetchData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const scenarioIdx = ref(0)
const playheadX = ref(96)
const showPlayhead = ref(false)

const U = 30
const X0 = 96

const scenarios = computed(() => PREFETCH_TIMELINE_SCENARIOS[isZh.value ? 'zh' : 'en'])
const scenario = computed(() => scenarios.value[scenarioIdx.value])
const tabLabels = computed(() =>
  isZh.value
    ? ['盘有空闲', '盘已满 · DS75', 'kernel readahead · Q01']
    : ['disk has headroom', 'disk full · DS75', 'kernel readahead · Q01'],
)

function ioLabel(b: TimelineIoItem): string {
  if (b.length === 4 && b[3]) return b[3]
  if (b[2] === 'dem') return isZh.value ? '读' : 'read'
  if (b[2] === 'pre') return b[1] > 1 ? 'prefetch' : 'pf'
  if (b[2] === 'ker') return 'readahead'
  return ''
}

let raf: number | null = null
let t0: number | null = null
let reducedMotion = false

function startAnim() {
  if (reducedMotion) {
    showPlayhead.value = false
    return
  }
  showPlayhead.value = true
  if (raf !== null) cancelAnimationFrame(raf)
  t0 = null
  const step = (ts: number) => {
    if (t0 === null) t0 = ts
    const u = ((ts - t0) / 400) % 17
    playheadX.value = X0 + u * U
    raf = requestAnimationFrame(step)
  }
  raf = requestAnimationFrame(step)
}

watch(scenarioIdx, () => {
  if (typeof window !== 'undefined') startAnim()
})

onMounted(() => {
  reducedMotion = !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches)
  startAnim()
})

onBeforeUnmount(() => {
  if (raf !== null) cancelAnimationFrame(raf)
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-tl">
      <div class="blog-ctrl">
        <span>scenario</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? '场景' : 'scenario'">
          <button
            v-for="(lbl, i) in tabLabels"
            :key="lbl"
            type="button"
            :aria-pressed="scenarioIdx === i ? 'true' : 'false'"
            @click="scenarioIdx = i"
          >
            {{ lbl }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 222"
        role="img"
        :aria-label="
          isZh
            ? 'prefetch 时间线：对比不加和加后台 prefetch 线程时，磁盘与 CPU 两条泳道的时间安排。'
            : 'Prefetch timeline: disk and CPU lanes, without and with a background prefetch thread.'
        "
      >
        <g v-for="(r, k) in scenario.rows" :key="k">
          <text class="bf-t-fg" x="0" :y="k * 104 + 16">{{ r.label }}</text>
          <text x="0" :y="k * 104 + 44">{{ scenarioIdx === 1 ? 'disk queue' : 'disk' }}</text>
          <text x="0" :y="k * 104 + 76">CPU</text>
          <g v-for="(b, bi) in r.io" :key="'io-' + bi">
            <rect
              :class="'bf-b-' + b[2]"
              :x="X0 + b[0] * U + 1"
              :y="k * 104 + 28"
              :width="b[1] * U - 2"
              height="24"
              rx="3"
            />
            <text
              v-if="ioLabel(b)"
              :class="b[2] === 'dem' || b[2] === 'pre' ? 'bf-t-w' : 'bf-t-fg'"
              :x="X0 + (b[0] + b[1] / 2) * U"
              :y="k * 104 + 44"
              text-anchor="middle"
            >
              {{ ioLabel(b) }}
            </text>
          </g>
          <text v-if="r.dup" :x="X0 + 2 * U" :y="k * 104 + 16">
            {{
              isZh
                ? 'prefetch 线程读到的都已在 page cache：不碰盘，只多占一个核'
                : 'prefetcher hits page cache: no disk I/O, one more busy core'
            }}
          </text>
          <g v-for="(b, ci) in r.cpu" :key="'cpu-' + ci">
            <rect
              class="bf-b-cpu"
              :x="X0 + b[0] * U + 1"
              :y="k * 104 + 60"
              :width="b[1] * U - 2"
              height="24"
              rx="3"
            />
            <text class="bf-t-fg" :x="X0 + (b[0] + b[1] / 2) * U" :y="k * 104 + 76" text-anchor="middle">
              {{ isZh ? '算' : 'compute' }}
            </text>
          </g>
          <line
            :x1="X0 + r.end * U"
            :x2="X0 + r.end * U"
            :y1="k * 104 + 24"
            :y2="k * 104 + 90"
            stroke="currentColor"
            stroke-width="1.5"
          />
          <text class="bf-t-fg" :x="X0 + r.end * U + 4" :y="k * 104 + 96">done</text>
        </g>
        <line v-if="showPlayhead" class="bf-playhead" :x1="playheadX" :x2="playheadX" y1="6" y2="206" />
      </svg>
      <div class="blog-readout" aria-live="polite">{{ scenario.note }}</div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
