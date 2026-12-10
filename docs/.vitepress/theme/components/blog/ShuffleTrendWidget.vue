<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { CLUSTER_RUNS } from './data/shuffleCompData'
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

const metric = ref<'wall' | 'cpu'>('wall')
const selIdx = ref(0)

const rows = CLUSTER_RUNS.map((r) => ({
  ...r,
  alwaysPct: ((r.alwaysS - r.offS) / r.offS) * 100,
  autoPct: ((r.autoS - r.offS) / r.offS) * 100,
}))

const sel = computed(() => rows[selIdx.value] ?? rows[0])

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 275 : 290
  const X0 = n ? 44 : 56
  const X1 = W - 14
  const Y1 = 28
  const Y0 = H - 56
  const colW = (X1 - X0) / rows.length
  const cx = (i: number) => X0 + (i + 0.5) * colW
  // Wall delta range: -20% (bottom, faster) to +26% (top, slower)
  const yWall = (pct: number) => Y0 - ((pct - -20) / (26 - -20)) * (Y0 - Y1)
  // CPU range: 0 to 135 core-s
  const yCpu = (s: number) => Y0 - (s / 135) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, colW, cx, yWall, yCpu }
})

const wallTicks = [-20, -10, 0, 10, 20]
const cpuTicks = [0, 30, 60, 90, 120]

const alwaysLinePts = computed(() =>
  rows.map((r, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.yWall(r.alwaysPct).toFixed(1)}`).join(' '),
)
const autoLinePts = computed(() =>
  rows.map((r, i) => `${geo.value.cx(i).toFixed(1)},${geo.value.yWall(r.autoPct).toFixed(1)}`).join(' '),
)

function fmtPct(v: number): string {
  return `${v > 0 ? '+' : ''}${v.toFixed(1)}%`
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const { X0, X1, colW } = geo.value
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < X0 - 8 || vx > X1 + 8) return
  }
  const idx = Math.max(0, Math.min(rows.length - 1, Math.floor((vx - X0) / colW)))
  selIdx.value = idx
}

const ptr = plotPointer(pick)
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-shuffle-trend">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '指标切换' : 'Metric'">
          <button type="button" :aria-pressed="metric === 'wall'" @click="metric = 'wall'">
            {{ isZh ? '墙钟变化 vs 全关 (%)' : 'Wall Δ vs Off (%)' }}
          </button>
          <button type="button" :aria-pressed="metric === 'cpu'" @click="metric = 'cpu'">
            {{ isZh ? '压缩 CPU 消耗 (核·秒)' : 'Compress CPU (core-s)' }}
          </button>
        </div>
        <span class="st-legend">
          <i class="st-sw st-always" aria-hidden="true" />{{ isZh ? '常开 LZ4' : 'Always-On' }}
          <i class="st-sw st-auto" aria-hidden="true" />{{ isZh ? '自适应 Auto' : 'Auto' }}
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="st-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? '五组真实 AWS 多机集群按每核带宽从低到高排列：跨可用区限流节点上常开快 10.5%、自适应快 15.4%；跨过 279 MB/s/核 盈亏线后，四组高速集群上常开分别慢 6.4%、15.3%、21.4%、4.2%，自适应紧贴全关基线并省去 82% 到 100% 压缩 CPU。'
            : 'Five real AWS multi-node clusters ordered by per-core bandwidth: on the throttled cross-AZ cluster Always-On speeds up by 10.5% and Auto by 15.4%; past the 279 MB/s/core tipping point, Always-On slows all four fast clusters (+6.4%, +15.3%, +21.4%, +4.2%) while Auto hugs the Off baseline and eliminates 82% to 100% of compression CPU.'
        "
      >
        <!-- Column hover bands -->
        <rect
          v-for="(r, i) in rows"
          :key="'bg-' + r.id"
          :x="geo.X0 + i * geo.colW + 4"
          :y="geo.Y1"
          :width="geo.colW - 8"
          :height="geo.Y0 - geo.Y1"
          rx="5"
          :fill="selIdx === i ? 'var(--blog-fig-neutral)' : 'transparent'"
          :fill-opacity="selIdx === i ? 0.55 : 0"
        />

        <!-- Breakeven divider between col 0 (73 MB/s/c < 279) and col 1..4 (> 279) -->
        <line
          :x1="geo.X0 + geo.colW"
          :x2="geo.X0 + geo.colW"
          :y1="geo.Y1"
          :y2="geo.Y0"
          stroke="var(--blog-fig-muted)"
          stroke-width="1.4"
          stroke-dasharray="4 4"
        />
        <text
          class="bf-halo"
          :x="geo.X0 + geo.colW + 6"
          :y="geo.Y1 + 12"
          text-anchor="start"
          font-size="10"
          font-weight="600"
        >
          {{ isZh ? '← 盈亏线 279 MB/s/核 → 高速区' : '← 279 MB/s/c → fast regime' }}
        </text>

        <!-- WALL-CLOCK DELTA VIEW -->
        <template v-if="metric === 'wall'">
          <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
            {{ isZh ? '相对全关墙钟变化（负值 = 更快，正值 = 反噬）' : 'wall-clock Δ vs Off (negative = faster, positive = slower)' }}
          </text>
          <g v-for="t in wallTicks" :key="'wt-' + t">
            <line
              :class="t === 0 ? 'bf-axis' : 'bf-grid'"
              :stroke-width="t === 0 ? 1.5 : 1"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yWall(t)"
              :y2="geo.yWall(t)"
            />
            <text :x="geo.X0 - 7" :y="geo.yWall(t) + 4" text-anchor="end">
              {{ t === 0 ? '0%' : `${t > 0 ? '+' : ''}${t}%` }}
            </text>
          </g>

          <!-- Faint trend connectors showing sign flip vs flat envelope -->
          <polyline
            :points="alwaysLinePts"
            fill="none"
            stroke="var(--blog-fig-orange)"
            stroke-width="1.6"
            stroke-opacity="0.45"
            stroke-dasharray="4 3"
          />
          <polyline
            :points="autoLinePts"
            fill="none"
            stroke="var(--blog-fig-blue)"
            stroke-width="1.8"
            stroke-opacity="0.55"
          />

          <!-- Paired bars per cluster -->
          <g
            v-for="(r, i) in rows"
            :key="'wb-' + r.id"
            role="button"
            tabindex="0"
            style="cursor: pointer"
            :aria-label="`${isZh ? r.shortZh : r.shortEn}: Always-On ${fmtPct(r.alwaysPct)}, Auto ${fmtPct(r.autoPct)}`"
            @focus="selIdx = i"
          >
            <!-- Always-On bar (left) -->
            <rect
              :x="geo.cx(i) - (narrow ? 14 : 21)"
              :y="Math.min(geo.yWall(0), geo.yWall(r.alwaysPct))"
              :width="narrow ? 12 : 18"
              :height="Math.max(2, Math.abs(geo.yWall(r.alwaysPct) - geo.yWall(0)))"
              rx="2"
              fill="var(--blog-fig-orange)"
              :fill-opacity="selIdx === i ? 0.95 : 0.78"
            />
            <!-- Auto bar (right) -->
            <rect
              :x="geo.cx(i) + (narrow ? 2 : 3)"
              :y="Math.min(geo.yWall(0), geo.yWall(r.autoPct))"
              :width="narrow ? 12 : 18"
              :height="Math.max(2, Math.abs(geo.yWall(r.autoPct) - geo.yWall(0)))"
              rx="2"
              fill="var(--blog-fig-blue)"
              :fill-opacity="selIdx === i ? 0.98 : 0.85"
            />
            <!-- Data labels -->
            <text
              class="bf-t-warn bf-halo"
              :x="geo.cx(i) - (narrow ? 8 : 12)"
              :y="r.alwaysPct >= 0 ? geo.yWall(r.alwaysPct) - 5 : geo.yWall(r.alwaysPct) + 12"
              text-anchor="middle"
              font-size="10"
              font-weight="600"
            >
              {{ fmtPct(r.alwaysPct) }}
            </text>
            <text
              class="bf-t-fg bf-halo"
              :x="geo.cx(i) + (narrow ? 8 : 12)"
              :y="r.autoPct >= 0 ? geo.yWall(r.autoPct) - 5 : geo.yWall(r.autoPct) + 12"
              text-anchor="middle"
              font-size="10"
              font-weight="700"
            >
              {{ fmtPct(r.autoPct) }}
            </text>
          </g>
        </template>

        <!-- COMPRESS CPU VIEW -->
        <template v-else>
          <text class="bf-t-fg" :x="geo.X0" y="14" font-weight="600">
            {{ isZh ? '压缩 CPU 消耗（核·秒，越低越省算力）' : 'compression CPU burned (core-seconds, lower is better)' }}
          </text>
          <g v-for="t in cpuTicks" :key="'ct-' + t">
            <line
              :class="t === 0 ? 'bf-axis' : 'bf-grid'"
              :x1="geo.X0"
              :x2="geo.X1"
              :y1="geo.yCpu(t)"
              :y2="geo.yCpu(t)"
            />
            <text :x="geo.X0 - 7" :y="geo.yCpu(t) + 4" text-anchor="end">{{ t }}s</text>
          </g>

          <g
            v-for="(r, i) in rows"
            :key="'cb-' + r.id"
            role="button"
            tabindex="0"
            style="cursor: pointer"
            :aria-label="`${isZh ? r.shortZh : r.shortEn}: Always-On ${r.alwaysCompCpuS}s, Auto ${r.autoCompCpuS}s`"
            @focus="selIdx = i"
          >
            <rect
              :x="geo.cx(i) - (narrow ? 14 : 21)"
              :y="geo.yCpu(r.alwaysCompCpuS)"
              :width="narrow ? 12 : 18"
              :height="Math.max(2, geo.Y0 - geo.yCpu(r.alwaysCompCpuS))"
              rx="2"
              fill="var(--blog-fig-orange)"
              :fill-opacity="selIdx === i ? 0.95 : 0.78"
            />
            <rect
              :x="geo.cx(i) + (narrow ? 2 : 3)"
              :y="geo.yCpu(r.autoCompCpuS)"
              :width="narrow ? 12 : 18"
              :height="Math.max(2, geo.Y0 - geo.yCpu(r.autoCompCpuS))"
              rx="2"
              fill="var(--blog-fig-blue)"
              :fill-opacity="selIdx === i ? 0.98 : 0.85"
            />
            <text
              class="bf-t-warn bf-halo"
              :x="geo.cx(i) - (narrow ? 8 : 12)"
              :y="geo.yCpu(r.alwaysCompCpuS) - 5"
              text-anchor="middle"
              font-size="10"
              font-weight="600"
            >
              {{ r.alwaysCompCpuS.toFixed(0) }}s
            </text>
            <text
              class="bf-t-fg bf-halo"
              :x="geo.cx(i) + (narrow ? 8 : 12)"
              :y="geo.yCpu(r.autoCompCpuS) - 5"
              text-anchor="middle"
              font-size="10"
              font-weight="700"
            >
              {{ r.autoCompCpuS < 1 ? r.autoCompCpuS.toFixed(2) : r.autoCompCpuS.toFixed(1) }}s
            </text>
          </g>
        </template>

        <!-- X-axis cluster labels -->
        <g v-for="(r, i) in rows" :key="'xl-' + r.id">
          <text
            :class="selIdx === i ? 'bf-t-fg' : ''"
            :x="geo.cx(i)"
            :y="geo.Y0 + 17"
            text-anchor="middle"
            :font-weight="selIdx === i ? '700' : '500'"
            :font-size="narrow ? 9.2 : 10.5"
          >
            {{ isZh ? r.shortZh : r.shortEn }}
          </text>
          <text
            :x="geo.cx(i)"
            :y="geo.Y0 + 31"
            text-anchor="middle"
            :font-size="narrow ? 8.5 : 9.5"
          >
            {{ isZh ? r.subZh : r.subEn }}
          </text>
          <text
            :x="geo.cx(i)"
            :y="geo.Y0 + 44"
            text-anchor="middle"
            :font-size="narrow ? 8.2 : 9"
          >
            {{ isZh ? r.queriesZh : r.queriesEn }}
          </text>
        </g>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ sel.shortZh }}</b>
          <span class="m">（{{ sel.bwLabelZh }}，{{ sel.queriesZh }}）· 全关 </span><b>{{ sel.offS.toFixed(2) }}s</b>
          <span class="m"> · 常开 </span><b style="color: var(--blog-fig-orange)">{{ sel.alwaysS.toFixed(2) }}s ({{ fmtPct(sel.alwaysPct) }})</b>
          <span class="m"> · 自适应 </span><b style="color: var(--blog-fig-blue)">{{ sel.autoS.toFixed(2) }}s ({{ fmtPct(sel.autoPct) }})</b>
          <br />
          <span class="m">{{ sel.noteZh }}</span>
        </template>
        <template v-else>
          <b>{{ sel.shortEn }}</b>
          <span class="m"> ({{ sel.bwLabelEn }}, {{ sel.queriesEn }}) · Off </span><b>{{ sel.offS.toFixed(2) }}s</b>
          <span class="m"> · Always-On </span><b style="color: var(--blog-fig-orange)">{{ sel.alwaysS.toFixed(2) }}s ({{ fmtPct(sel.alwaysPct) }})</b>
          <span class="m"> · Auto </span><b style="color: var(--blog-fig-blue)">{{ sel.autoS.toFixed(2) }}s ({{ fmtPct(sel.autoPct) }})</b>
          <br />
          <span class="m">{{ sel.noteEn }}</span>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.st-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: pointer;
}
.st-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
}
.st-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
.st-always {
  background: var(--blog-fig-orange);
}
.st-auto {
  background: var(--blog-fig-blue);
  margin-left: 10px;
}
</style>
