<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { C7GN_WARM_QUERIES, CROSS_AZ_QUERIES } from './data/shuffleCompData'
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

const regime = ref<'crossaz' | 'c7gn'>('crossaz')
const selIdx = ref(10) // default highlights DS04 flip on cross-AZ

const rows = computed(() => {
  const src = regime.value === 'crossaz' ? CROSS_AZ_QUERIES : C7GN_WARM_QUERIES
  return src.map((q) => ({
    ...q,
    alwaysPct: ((q.alwaysS - q.offS) / q.offS) * 100,
    autoPct: ((q.autoS - q.offS) / q.offS) * 100,
  }))
})

watch(regime, () => {
  selIdx.value = rows.value.length - 1
})

const sel = computed(() => rows.value[selIdx.value] ?? rows.value[0])

const ROW_H = 26
const TOP = 26

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = TOP + rows.value.length * ROW_H + 34
  const X0 = n ? 46 : 56
  const X1 = W - (n ? 16 : 24)
  const minPct = regime.value === 'crossaz' ? -30 : -12
  const maxPct = regime.value === 'crossaz' ? 14 : 46
  const x = (pct: number) => X0 + ((pct - minPct) / (maxPct - minPct)) * (X1 - X0)
  const y = (i: number) => TOP + i * ROW_H + ROW_H / 2
  const ticks =
    regime.value === 'crossaz'
      ? [-25, -20, -15, -10, -5, 0, 5, 10]
      : [-10, 0, 10, 20, 30, 40]
  return { W, H, X0, X1, x, y, ticks }
})

function fmtPct(v: number): string {
  return `${v > 0 ? '+' : ''}${v.toFixed(1)}%`
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vy = ((evt.clientY - rect.top) / rect.height) * geo.value.H
  const idx = Math.floor((vy - TOP) / ROW_H)
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (idx < 0 || idx >= rows.value.length) return
  }
  selIdx.value = Math.max(0, Math.min(rows.value.length - 1, idx))
}

const ptr = plotPointer(pick)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-shuffle-query-split">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '拓扑对比' : 'Cluster regime'">
          <button type="button" :aria-pressed="regime === 'crossaz'" @click="regime = 'crossaz'">
            {{ isZh ? '2+2 跨 AZ 混合（11 题）' : '2+2 Cross-AZ Mixed (11q)' }}
          </button>
          <button type="button" :aria-pressed="regime === 'c7gn'" @click="regime = 'c7gn'">
            {{ isZh ? '38G c7gn 热缓存（8 题）' : '38G c7gn Warm Cache (8q)' }}
          </button>
        </div>
        <span class="sq-legend">
          <i class="sq-dot sq-always" aria-hidden="true" />{{ isZh ? '常开 LZ4' : 'Always-On' }}
          <i class="sq-dot sq-auto" aria-hidden="true" />{{ isZh ? '自适应 Auto' : 'Auto' }}
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="sq-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          regime === 'crossaz'
            ? isZh
              ? '4×i8g.xlarge 2+2 跨可用区混合集群 11 题逐题对比：自适应在 10/11 题同时快于全关和常开，并把 DS04（+7.4%→−2.4%）与 DS11（+1.8%→−4.1%）从反噬拉回加速。'
              : '4x i8g.xlarge 2+2 cross-AZ mixed cluster 11 queries: Auto beats both Off and Always-On on 10 of 11 queries and flips DS04 (+7.4% to -2.4%) and DS11 (+1.8% to -4.1%) from regressions into wins.'
            : isZh
              ? '2×c7gn.2xlarge 38G 热缓存 8 题逐题对比：常开 LZ4 让 8 题全慢（+2.2% 到 +40.4%），自适应 8 题均保持 0.00 秒零误压紧贴 0% 基线。'
              : '2x c7gn.2xlarge 38G warm cache 8 queries: Always-On slows all 8 queries (+2.2% to +40.4%), while Auto holds the 0% baseline with 0.00s compression CPU.'
        "
      >
        <!-- Title -->
        <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
          {{
            regime === 'crossaz'
              ? isZh
                ? '单题相对全关耗时变化（1 机 2.33G + 3 机 10G，左快右慢）'
                : 'per-query Δ vs Off (1×2.33G + 3×10G, left = faster)'
              : isZh
                ? '单题相对全关耗时变化（37.7 Gbps 零盘读，左快右慢）'
                : 'per-query Δ vs Off (37.7 Gbps zero-disk, left = faster)'
          }}
        </text>

        <!-- Vertical gridlines -->
        <g v-for="t in geo.ticks" :key="'gt-' + t">
          <line
            :class="t === 0 ? 'bf-axis' : 'bf-grid'"
            :stroke-width="t === 0 ? 1.6 : 1"
            :x1="geo.x(t)"
            :x2="geo.x(t)"
            :y1="TOP - 2"
            :y2="TOP + rows.length * ROW_H"
          />
          <text :x="geo.x(t)" :y="TOP + rows.length * ROW_H + 16" text-anchor="middle">
            {{ t === 0 ? '0% (Off)' : `${t > 0 ? '+' : ''}${t}%` }}
          </text>
        </g>

        <!-- Per-query rows -->
        <g
          v-for="(r, i) in rows"
          :key="regime + '-' + r.name"
          role="button"
          tabindex="0"
          style="cursor: pointer"
          :aria-label="`${r.name}: Always-On ${fmtPct(r.alwaysPct)}, Auto ${fmtPct(r.autoPct)}`"
          @focus="selIdx = i"
        >
          <rect
            :x="4"
            :y="TOP + i * ROW_H + 1"
            :width="geo.W - 8"
            :height="ROW_H - 2"
            rx="4"
            :fill="selIdx === i ? 'var(--blog-fig-neutral)' : 'transparent'"
            :fill-opacity="selIdx === i ? 0.65 : 0"
          />
          <text
            :class="selIdx === i ? 'bf-t-fg' : ''"
            :x="geo.X0 - 8"
            :y="geo.y(i) + 4"
            text-anchor="end"
            :font-weight="selIdx === i ? '700' : '600'"
          >
            {{ r.name }}
          </text>

          <!-- Connector segment from Always-On to Auto showing Auto's gain -->
          <line
            :x1="geo.x(r.alwaysPct)"
            :x2="geo.x(r.autoPct)"
            :y1="geo.y(i)"
            :y2="geo.y(i)"
            stroke="var(--blog-fig-blue)"
            stroke-width="2.4"
            stroke-opacity="0.55"
          />

          <!-- Always-On stem from 0% -->
          <line
            :x1="geo.x(0)"
            :x2="geo.x(r.alwaysPct)"
            :y1="geo.y(i)"
            :y2="geo.y(i)"
            stroke="var(--blog-fig-orange)"
            stroke-width="1.4"
            stroke-opacity="0.4"
            stroke-dasharray="2 2"
          />

          <!-- Always-On dot -->
          <circle
            :cx="geo.x(r.alwaysPct)"
            :cy="geo.y(i)"
            :r="selIdx === i ? 5.2 : 4.2"
            fill="var(--blog-fig-orange)"
            stroke="var(--blog-fig-bg)"
            stroke-width="1.5"
          />

          <!-- Auto dot -->
          <circle
            :cx="geo.x(r.autoPct)"
            :cy="geo.y(i)"
            :r="selIdx === i ? 5.6 : 4.6"
            fill="var(--blog-fig-blue)"
            stroke="var(--blog-fig-bg)"
            stroke-width="1.5"
          />

          <!-- Compact inline readout for selected row or extreme rows -->
          <text
            v-if="selIdx === i || (!narrow && (r.name === 'DS04' || r.name === 'DS11' || r.name === 'DS64'))"
            class="bf-t-fg bf-halo"
            :x="geo.x(r.autoPct) + (r.autoPct <= r.alwaysPct ? -9 : 9)"
            :y="geo.y(i) + 3.5"
            :text-anchor="r.autoPct <= r.alwaysPct ? 'end' : 'start'"
            font-size="9.5"
            font-weight="600"
          >
            {{ fmtPct(r.autoPct) }}
          </text>
          <text
            v-if="selIdx === i || (!narrow && (r.name === 'DS04' || r.name === 'DS11' || r.name === 'DS75'))"
            class="bf-t-warn bf-halo"
            :x="geo.x(r.alwaysPct) + (r.alwaysPct >= r.autoPct ? 9 : -9)"
            :y="geo.y(i) + 3.5"
            :text-anchor="r.alwaysPct >= r.autoPct ? 'start' : 'end'"
            font-size="9.5"
            font-weight="600"
          >
            {{ fmtPct(r.alwaysPct) }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.name }}</b>
          <span class="m">（压缩比 </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">，原始 shuffle {{ sel.rawGb.toFixed(2) }} GB）· 全关 </span>
          <b>{{ sel.offS.toFixed(2) }}s</b>
          <span class="m"> · 常开 </span>
          <b style="color: var(--blog-fig-orange)">{{ sel.alwaysS.toFixed(2) }}s ({{ fmtPct(sel.alwaysPct) }})</b>
          <span class="m"> · 自适应 </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.autoS.toFixed(2) }}s ({{ fmtPct(sel.autoPct) }})</b>
          <br />
          <span class="m">压缩 CPU：常开 </span><b>{{ sel.alwaysCpuS.toFixed(2) }} 核·秒</b>
          <span class="m"> → 自适应 </span><b>{{ sel.autoCpuS.toFixed(2) }} 核·秒</b>
          <span v-if="regime === 'crossaz' && sel.alwaysPct > 0 && sel.autoPct < 0" class="m"> · 临界反转：常开在三条快边上白花 CPU 拖成负优化，自适应只压慢边反赚。</span>
        </template>
        <template v-else>
          <b>{{ sel.name }}</b>
          <span class="m"> (ratio </span><b>{{ sel.ratio.toFixed(2) }}×</b><span class="m">, raw shuffle {{ sel.rawGb.toFixed(2) }} GB) · Off </span>
          <b>{{ sel.offS.toFixed(2) }}s</b>
          <span class="m"> · Always-On </span>
          <b style="color: var(--blog-fig-orange)">{{ sel.alwaysS.toFixed(2) }}s ({{ fmtPct(sel.alwaysPct) }})</b>
          <span class="m"> · Auto </span>
          <b style="color: var(--blog-fig-blue)">{{ sel.autoS.toFixed(2) }}s ({{ fmtPct(sel.autoPct) }})</b>
          <br />
          <span class="m">Compress CPU: Always-On </span><b>{{ sel.alwaysCpuS.toFixed(2) }} core-s</b>
          <span class="m"> → Auto </span><b>{{ sel.autoCpuS.toFixed(2) }} core-s</b>
          <span v-if="regime === 'crossaz' && sel.alwaysPct > 0 && sel.autoPct < 0" class="m"> · Tipping-point flip: Always-On loses on the 3 fast edges; Auto compresses only the slow edge and wins.</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sq-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: pointer;
}
.sq-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
}
.sq-dot {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 999px;
}
.sq-always {
  background: var(--blog-fig-orange);
}
.sq-auto {
  background: var(--blog-fig-blue);
  margin-left: 10px;
}
</style>
