<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { SF1000_SINGLE_ROWS } from './data/scalePart2Data'
import { plotPointer } from './plotPointer'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const root = ref<HTMLElement | null>(null)
const narrow = ref(false)
let ro: ResizeObserver | null = null
onMounted(() => {
  if (!root.value || typeof ResizeObserver === 'undefined') return
  ro = new ResizeObserver((e) => (narrow.value = e[0].contentRect.width < 520))
  ro.observe(root.value)
})
onBeforeUnmount(() => ro?.disconnect())

const metric = ref<'ratio' | 'rss' | 'cliff'>('ratio')
const selIdx = ref(0)

const sortedRows = computed(() => {
  const copy = [...SF1000_SINGLE_ROWS]
  if (metric.value === 'rss') {
    return copy.sort((a, b) => b.duckRssGib - a.duckRssGib)
  }
  if (metric.value === 'cliff') {
    return copy.sort((a, b) => {
      const da = a.initRatio === null ? 99 : a.initRatio / a.ratio
      const db = b.initRatio === null ? 99 : b.initRatio / b.ratio
      return db - da
    })
  }
  return copy.sort((a, b) => a.ratio - b.ratio)
})

const sel = computed(() => sortedRows.value[selIdx.value] ?? sortedRows.value[0])

const RMIN = 0.45
const RMAX = 1.45
const ratioTicks = [0.5, 0.7, 1.0, 1.3]

const CMIN = 0.45
const CMAX = 10.0
const cliffTicks = [0.5, 1.0, 2.0, 4.0, 8.0]

const rssTicks = [0, 25, 50, 75, 100]

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 265 : 285
  const X0 = n ? 40 : 52
  const X1 = W - 12
  const Y1 = 28
  const Y0 = H - 40
  const colW = (X1 - X0) / sortedRows.value.length
  const cx = (i: number) => X0 + (i + 0.5) * colW
  const yRatio = (r: number) => {
    const clamped = Math.max(RMIN, Math.min(RMAX, r))
    return Y0 - (Math.log(clamped / RMIN) / Math.log(RMAX / RMIN)) * (Y0 - Y1)
  }
  const yCliff = (r: number) => {
    const clamped = Math.max(CMIN, Math.min(CMAX, r))
    return Y0 - (Math.log(clamped / CMIN) / Math.log(CMAX / CMIN)) * (Y0 - Y1)
  }
  const yRss = (gib: number) => Y0 - (Math.max(0, Math.min(102, gib)) / 102) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, colW, cx, yRatio, yCliff, yRss }
})

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const { X0, X1, colW } = geo.value
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < X0 - 8 || vx > X1 + 8) return
  }
  const idx = Math.max(0, Math.min(sortedRows.value.length - 1, Math.floor((vx - X0) / colW)))
  selIdx.value = idx
}

const ptr = plotPointer(pick)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-sf1000-single">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '指标切换' : 'Metric'">
          <button type="button" :aria-pressed="metric === 'ratio'" @click="metric = 'ratio'; selIdx = 0">
            {{ isZh ? '墙钟比值 vs DuckDB' : 'Wall Ratio vs DuckDB' }}
          </button>
          <button type="button" :aria-pressed="metric === 'rss'" @click="metric = 'rss'; selIdx = 0">
            {{ isZh ? '峰值内存 (GiB)' : 'Peak RSS (GiB)' }}
          </button>
          <button type="button" :aria-pressed="metric === 'cliff'" @click="metric = 'cliff'; selIdx = 0">
            {{ isZh ? '1 TB 悬崖修复前后' : '1 TB Cliff Before/After' }}
          </button>
        </div>
        <span class="sn-legend">
          <template v-if="metric === 'rss'">
            <i class="sn-sw sn-goose" aria-hidden="true" />GooseDB
            <i class="sn-sw sn-duck" aria-hidden="true" />DuckDB 2.0.1
          </template>
          <template v-else-if="metric === 'cliff'">
            <i class="sn-sw sn-duck" aria-hidden="true" />{{ isZh ? '首轮碰撞' : 'Initial 1 TB' }}
            <i class="sn-sw sn-goose" aria-hidden="true" />{{ isZh ? '修复后' : 'Final' }}
          </template>
          <template v-else>
            <i class="sn-sw sn-goose" aria-hidden="true" />{{ isZh ? '<= 1.0× GooseDB 胜/平 (19)' : '<= 1.0× GooseDB faster/tie (19)' }}
            <i class="sn-sw sn-duck" aria-hidden="true" />{{ isZh ? '> 1.0× (3)' : '> 1.0× (3)' }}
          </template>
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="sn-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? 'SF1000 1 TB 单机 AWS i8g.4xlarge 22 道 TPC-H 冷读对比：GooseDB 总耗时 346.10 秒 vs DuckDB 2.0.1 419.49 秒（0.83×，19 胜/平 3 负），峰值内存 59.39 GiB vs 96.95 GiB，全程 0 spill。'
            : 'SF1000 1 TB single-node AWS i8g.4xlarge 22 TPC-H cold-cache comparison: GooseDB total 346.10 s vs DuckDB 2.0.1 419.49 s (0.83x, 19 wins/tie / 3 losses), peak RSS 59.39 GiB vs 96.95 GiB, zero spill.'
        "
      >
        <!-- Hover column highlight -->
        <rect
          v-for="(r, i) in sortedRows"
          :key="'hb-' + r.q"
          :x="geo.X0 + i * geo.colW + 1"
          :y="geo.Y1"
          :width="Math.max(2, geo.colW - 2)"
          :height="geo.Y0 - geo.Y1"
          rx="3"
          :fill="selIdx === i ? 'var(--blog-fig-neutral)' : 'transparent'"
          :fill-opacity="selIdx === i ? 0.6 : 0"
        />

        <!-- VIEW 1: WALL RATIO -->
        <template v-if="metric === 'ratio'">
          <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
            {{ isZh ? '配对冷读墙钟比值（GooseDB ÷ DuckDB，对数坐标，< 1.0× 更快）' : 'paired cold-cache wall ratio (GooseDB / DuckDB, log scale, < 1.0× faster)' }}
          </text>
          <g v-for="t in ratioTicks" :key="'rt-' + t">
            <line
              :class="t === 1.0 ? 'bf-axis' : 'bf-grid'"
              :stroke-width="t === 1.0 ? 1.5 : 1"
              :stroke-dasharray="t === 1.0 ? '4 3' : undefined"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yRatio(t)"
              :y2="geo.yRatio(t)"
            />
            <text :x="geo.X0 - 6" :y="geo.yRatio(t) + 4" text-anchor="end">{{ t.toFixed(1) }}×</text>
          </g>

          <g v-for="(r, i) in sortedRows" :key="'rb-' + r.q">
            <line
              :x1="geo.cx(i)"
              :x2="geo.cx(i)"
              :y1="geo.yRatio(1.0)"
              :y2="geo.yRatio(r.ratio)"
              :stroke="r.ratio <= 1.0 ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
              :stroke-width="narrow ? 3.5 : 6"
              :stroke-opacity="selIdx === i ? 1 : 0.78"
              stroke-linecap="round"
            />
            <circle
              :cx="geo.cx(i)"
              :cy="geo.yRatio(r.ratio)"
              :r="selIdx === i ? (narrow ? 4 : 5.2) : (narrow ? 3 : 4)"
              :fill="r.ratio <= 1.0 ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
            />
          </g>
        </template>

        <!-- VIEW 2: PEAK RSS -->
        <template v-else-if="metric === 'rss'">
          <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
            {{ isZh ? '逐题峰值驻留内存 RSS（GiB，上限 96 GiB，越低越省）' : 'per-query peak resident memory RSS (GiB, 96 GiB budget, lower is better)' }}
          </text>
          <g v-for="t in rssTicks" :key="'mt-' + t">
            <line
              :class="t === 0 ? 'bf-axis' : 'bf-grid'"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yRss(t)"
              :y2="geo.yRss(t)"
            />
            <text :x="geo.X0 - 6" :y="geo.yRss(t) + 4" text-anchor="end">{{ t }}G</text>
          </g>

          <g v-for="(r, i) in sortedRows" :key="'mb-' + r.q">
            <rect
              :x="geo.cx(i) - (narrow ? 5.5 : 8.5)"
              :y="geo.yRss(r.gooseRssGib)"
              :width="narrow ? 5 : 7.5"
              :height="Math.max(2, geo.Y0 - geo.yRss(r.gooseRssGib))"
              rx="1.5"
              fill="var(--blog-fig-blue)"
              :fill-opacity="selIdx === i ? 0.98 : 0.84"
            />
            <rect
              :x="geo.cx(i) + 0.5"
              :y="geo.yRss(r.duckRssGib)"
              :width="narrow ? 5 : 7.5"
              :height="Math.max(2, geo.Y0 - geo.yRss(r.duckRssGib))"
              rx="1.5"
              fill="var(--blog-fig-orange)"
              :fill-opacity="selIdx === i ? 0.95 : 0.76"
            />
          </g>
        </template>

        <!-- VIEW 3: BEFORE / AFTER 1 TB CLIFFS -->
        <template v-else>
          <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
            {{ isZh ? '1 TB 首轮碰撞 vs 修复后配对比值（× 代表首轮 FD 耗尽退出）' : 'initial 1 TB run vs final paired ratio (× marks initial ulimit -n=1024 FD exhaustion)' }}
          </text>
          <g v-for="t in cliffTicks" :key="'ct-' + t">
            <line
              :class="t === 1.0 ? 'bf-axis' : 'bf-grid'"
              :stroke-width="t === 1.0 ? 1.5 : 1"
              :stroke-dasharray="t === 1.0 ? '4 3' : undefined"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yCliff(t)"
              :y2="geo.yCliff(t)"
            />
            <text :x="geo.X0 - 6" :y="geo.yCliff(t) + 4" text-anchor="end">{{ t < 1 ? t.toFixed(1) : t.toFixed(0) }}×</text>
          </g>

          <g v-for="(r, i) in sortedRows" :key="'cb-' + r.q">
            <line
              :x1="geo.cx(i)"
              :x2="geo.cx(i)"
              :y1="r.initRatio === null ? geo.Y1 + 6 : geo.yCliff(r.initRatio)"
              :y2="geo.yCliff(r.ratio)"
              stroke="var(--blog-fig-muted)"
              stroke-width="1.4"
              stroke-dasharray="2 2"
            />
            <template v-if="r.initRatio === null">
              <text
                :x="geo.cx(i)"
                :y="geo.Y1 + 10"
                text-anchor="middle"
                font-size="11"
                font-weight="700"
                fill="var(--blog-fig-orange)"
              >
                ×
              </text>
            </template>
            <circle
              v-else
              :cx="geo.cx(i)"
              :cy="geo.yCliff(r.initRatio)"
              :r="narrow ? 2.8 : 3.6"
              fill="var(--blog-fig-orange)"
              fill-opacity="0.82"
            />
            <circle
              :cx="geo.cx(i)"
              :cy="geo.yCliff(r.ratio)"
              :r="selIdx === i ? (narrow ? 4 : 5) : (narrow ? 3 : 3.8)"
              fill="var(--blog-fig-blue)"
            />
          </g>
        </template>

        <!-- X-axis query labels -->
        <g v-for="(r, i) in sortedRows" :key="'xl-' + r.q">
          <text
            v-if="!narrow || i % 2 === 0 || selIdx === i"
            :class="selIdx === i ? 'bf-t-fg' : ''"
            :x="geo.cx(i)"
            :y="geo.Y0 + 16"
            text-anchor="middle"
            :font-weight="selIdx === i ? '700' : '500'"
            :font-size="narrow ? 8.5 : 9.5"
          >
            {{ r.q.replace('Q0', 'Q') }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.q }}</b>
          <span class="m"> · GooseDB </span><b style="color: var(--blog-fig-blue)">{{ sel.gooseS.toFixed(2) }}s</b>
          <span class="m"> vs DuckDB </span><b style="color: var(--blog-fig-orange)">{{ sel.duckS.toFixed(2) }}s</b>
          <span class="m">（比值 </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">）</span>
          <span class="m"> · 峰值内存 </span><b>{{ sel.gooseRssGib.toFixed(2) }} GiB</b>
          <span class="m"> vs </span><b>{{ sel.duckRssGib.toFixed(2) }} GiB</b>
          <span class="m"> · CPU </span><b>{{ sel.gooseCpuS.toFixed(0) }}</b><span class="m"> vs </span><b>{{ sel.duckCpuS.toFixed(0) }} 核·秒</b>
          <span class="m"> · NVMe 读 </span><b>{{ sel.gooseReadGib.toFixed(1) }}</b><span class="m"> vs </span><b>{{ sel.duckReadGib.toFixed(1) }} GiB</b>
          <template v-if="sel.initRatio === null">
            <br /><span class="m">1 TB 首轮碰撞：在 <code>ulimit -n=1024</code> 下打开 770 个分片文件触发句柄耗尽，换上有界 Clock FD 池后稳定在 {{ sel.ratio.toFixed(2) }}×。</span>
          </template>
          <template v-else-if="sel.initRssGib !== null && sel.initRssGib > sel.gooseRssGib * 1.5">
            <br /><span class="m">1 TB 演进：配对比值 {{ sel.initRatio.toFixed(2) }}× → {{ sel.ratio.toFixed(2) }}×，峰值内存从 {{ sel.initRssGib.toFixed(2) }} GiB 降至 {{ sel.gooseRssGib.toFixed(2) }} GiB。</span>
          </template>
        </template>
        <template v-else>
          <b>{{ sel.q }}</b>
          <span class="m"> · GooseDB </span><b style="color: var(--blog-fig-blue)">{{ sel.gooseS.toFixed(2) }}s</b>
          <span class="m"> vs DuckDB </span><b style="color: var(--blog-fig-orange)">{{ sel.duckS.toFixed(2) }}s</b>
          <span class="m"> (ratio </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">)</span>
          <span class="m"> · Peak RSS </span><b>{{ sel.gooseRssGib.toFixed(2) }} GiB</b>
          <span class="m"> vs </span><b>{{ sel.duckRssGib.toFixed(2) }} GiB</b>
          <span class="m"> · CPU </span><b>{{ sel.gooseCpuS.toFixed(0) }}</b><span class="m"> vs </span><b>{{ sel.duckCpuS.toFixed(0) }} core-s</b>
          <span class="m"> · NVMe read </span><b>{{ sel.gooseReadGib.toFixed(1) }}</b><span class="m"> vs </span><b>{{ sel.duckReadGib.toFixed(1) }} GiB</b>
          <template v-if="sel.initRatio === null">
            <br /><span class="m">1 TB cliff fix: initially hit <code>EMFILE</code> opening 770 Parquet shards under <code>ulimit -n=1024</code>; bounded Clock FD pool resolved it at {{ sel.ratio.toFixed(2) }}×.</span>
          </template>
          <template v-else-if="sel.initRssGib !== null && sel.initRssGib > sel.gooseRssGib * 1.5">
            <br /><span class="m">1 TB cliff fix: paired ratio {{ sel.initRatio.toFixed(2) }}× → {{ sel.ratio.toFixed(2) }}×, peak RSS dropped from {{ sel.initRssGib.toFixed(2) }} GiB to {{ sel.gooseRssGib.toFixed(2) }} GiB.</span>
          </template>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sn-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: pointer;
}
.sn-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
  font-size: 12px;
}
.sn-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
.sn-goose {
  background: var(--blog-fig-blue);
}
.sn-duck {
  background: var(--blog-fig-orange);
  margin-left: 8px;
}
</style>
