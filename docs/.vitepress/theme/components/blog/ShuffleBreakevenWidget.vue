<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { CODECS, QUERY_RATIO_REFS, REGIME_ANCHORS } from './data/shuffleCompData'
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

const codecId = ref('lz4-g4')
const probeBw = ref(310) // default pinned at 4x i8g.xlarge (310 MB/s/core)
const activeAnchorId = ref<string | null>('4xxl')

const codec = computed(() => CODECS.find((c) => c.id === codecId.value) ?? CODECS[0])

const XMIN = 0
const XMAX = 660
const YMIN = 1.0
const YMAX = 5.2

const xTicks = computed(() => (narrow.value ? [0, 150, 300, 475, 620] : [0, 100, 200, 300, 400, 475, 600]))
const yTicks = [1.0, 2.0, 3.0, 4.0, 5.0]

const geo = computed(() => {
  const n = narrow.value
  const W = n ? 360 : 680
  const H = n ? 275 : 295
  const X0 = n ? 42 : 54
  const X1 = W - 14
  const Y1 = 26
  const Y0 = H - 40
  const x = (bw: number) => X0 + ((bw - XMIN) / (XMAX - XMIN)) * (X1 - X0)
  const y = (r: number) => Y0 - ((r - YMIN) / (YMAX - YMIN)) * (Y0 - Y1)
  return { W, H, X0, X1, Y0, Y1, x, y }
})

// Breakeven curve r*(bw) = 1 / (1 - bw / rCodec)
function breakevenRatio(bw: number, rCodec: number): number | null {
  if (bw >= rCodec) return null
  return 1 / (1 - bw / rCodec)
}

const meanRatio = 2.42

const tippingBw = computed(() => codec.value.rCodec * (1 - 1 / meanRatio))

const curveData = computed(() => {
  const { x, y, X0, Y1 } = geo.value
  const rc = codec.value.rCodec
  // Maximum bw where r*(bw) <= YMAX: bw_max = rc * (1 - 1 / YMAX)
  const bwEnd = Math.min(XMAX, rc * (1 - 1 / YMAX))
  const steps = 80
  const pts: string[] = []
  for (let i = 0; i <= steps; i++) {
    const bw = (bwEnd * i) / steps
    const r = 1 / (1 - bw / rc)
    pts.push(`${x(bw).toFixed(1)},${y(r).toFixed(1)}`)
  }
  const linePath = pts.length ? `M ${pts.join(' L ')}` : ''
  // Shaded "compression wins" polygon: above the curve up to YMAX
  const winAreaPath = pts.length
    ? `M ${X0.toFixed(1)},${Y1.toFixed(1)} L ${x(bwEnd).toFixed(1)},${Y1.toFixed(1)} L ${[...pts].reverse().join(' L ')} Z`
    : ''
  return { linePath, winAreaPath, bwEnd }
})

const probeRatio = computed(() => breakevenRatio(probeBw.value, codec.value.rCodec))
const probeWinsMean = computed(() => probeRatio.value !== null && meanRatio > probeRatio.value)

const probeQueryCounts = computed(() => {
  const rStar = probeRatio.value
  if (rStar === null) return { win: 0, total: QUERY_RATIO_REFS.length }
  const win = QUERY_RATIO_REFS.filter((q) => q.ratio > rStar).length
  return { win, total: QUERY_RATIO_REFS.length }
})

const activeAnchor = computed(() => REGIME_ANCHORS.find((a) => a.id === activeAnchorId.value) ?? null)

function selectAnchor(id: string) {
  const a = REGIME_ANCHORS.find((x) => x.id === id)
  if (!a) return
  activeAnchorId.value = a.id
  probeBw.value = a.bwPerCore
}

function pick(evt: PointerEvent | MouseEvent) {
  const svg = evt.currentTarget as SVGSVGElement
  const rect = svg.getBoundingClientRect()
  if (!rect.width) return
  const vx = ((evt.clientX - rect.left) / rect.width) * geo.value.W
  const { X0, X1 } = geo.value
  if ((evt as PointerEvent).pointerType !== 'touch' && evt.type === 'pointermove') {
    if (vx < X0 - 8 || vx > X1 + 8) return
  }
  const bw = Math.round(Math.max(10, Math.min(XMAX - 10, ((vx - X0) / (X1 - X0)) * (XMAX - XMIN))))
  // Snap gently when close to a measured AWS anchor
  const snap = REGIME_ANCHORS.find((a) => Math.abs(a.bwPerCore - bw) <= 14)
  if (snap) {
    activeAnchorId.value = snap.id
    probeBw.value = snap.bwPerCore
  } else {
    activeAnchorId.value = null
    probeBw.value = bw
  }
}

const ptr = plotPointer(pick)

function anchorLabelOffset(id: string): [number, number, 'start' | 'middle' | 'end'] {
  if (narrow.value) {
    if (id === 'throttled') return [0, -11, 'start']
    if (id === '4xxl') return [0, 17, 'middle']
    if (id === '2xc7gn') return [-6, -11, 'end']
    return [0, 17, 'end']
  }
  if (id === 'throttled') return [0, -12, 'start']
  if (id === '4xxl') return [8, 17, 'start']
  if (id === '2xc7gn') return [-6, -12, 'end']
  return [0, 17, 'end']
}
</script>

<template>
  <figure class="blog-figure-wide">
    <div ref="root" class="blog-widget" id="w-shuffle-breakeven">
      <div class="blog-ctrl">
        <div class="blog-seg" role="group" :aria-label="isZh ? '压缩算法' : 'Codec'">
          <button
            v-for="c in CODECS"
            :key="c.id"
            type="button"
            :aria-pressed="codecId === c.id"
            @click="codecId = c.id"
          >
            {{ c.id === 'lz4-g4' ? 'LZ4 (475)' : c.id === 'snappy' ? 'Snappy' : c.id === 'zstd1' ? 'Zstd -1' : c.id === 'zstd3' ? 'Zstd -3' : 'gzip -1' }}
          </button>
        </div>
        <span class="sb-legend">
          <i class="sb-sw sb-win" aria-hidden="true" />{{ isZh ? '压缩划算区' : 'Compression wins' }}
          <i class="sb-sw sb-lose" aria-hidden="true" />{{ isZh ? '压缩反噬区' : 'Compression loses' }}
        </span>
      </div>

      <svg
        :viewBox="`0 0 ${geo.W} ${geo.H}`"
        role="img"
        class="sb-plot"
        @pointerdown="ptr.onPointerdown"
        @pointermove="ptr.onPointermove"
        @pointerup="ptr.onPointerup"
        @pointercancel="ptr.onPointercancel"
        @click="ptr.onClick"
        :aria-label="
          isZh
            ? 'Shuffle 压缩盈亏相图：横轴为每核有效带宽 B/c（MB/s/核），纵轴为回本压缩比 r*。Graviton4 实测 LZ4 综合编解码速度 475 MB/s/核，在 SF100 均值压缩比 2.42× 下盈亏临界点位于 279 MB/s/核；超过 475 MB/s/核 进入零字节墙，压成 0 字节也无法回本。'
            : 'Shuffle compression breakeven phase diagram: per-core bandwidth B/c (MB/s/core) vs minimum breakeven ratio r*. At measured Graviton4 LZ4 R_codec = 475 MB/s/core and SF100 mean ratio 2.42x, the tipping point is 279 MB/s/core; past 475 MB/s/core lies the zero-byte wall where even infinite compression loses.'
        "
      >
        <!-- Lose zone background (right/below curve) -->
        <rect
          :x="geo.X0"
          :y="geo.Y1"
          :width="geo.X1 - geo.X0"
          :height="geo.Y0 - geo.Y1"
          fill="var(--blog-fig-orange)"
          fill-opacity="0.06"
        />

        <!-- Win zone fill (above curve) -->
        <path :d="curveData.winAreaPath" fill="var(--blog-fig-band)" />

        <!-- Horizontal gridlines -->
        <g v-for="r in yTicks" :key="'y-' + r">
          <line class="bf-grid" :x1="geo.X0" :x2="geo.X1" :y1="geo.y(r)" :y2="geo.y(r)" />
          <text :x="geo.X0 - 7" :y="geo.y(r) + 4" text-anchor="end">{{ r.toFixed(0) }}×</text>
        </g>

        <!-- Vertical gridlines -->
        <g v-for="bw in xTicks" :key="'x-' + bw">
          <line class="bf-grid" :x1="geo.x(bw)" :x2="geo.x(bw)" :y1="geo.Y1" :y2="geo.Y0" />
          <text :x="geo.x(bw)" :y="geo.Y0 + 16" text-anchor="middle">{{ bw }}</text>
        </g>

        <!-- Axes -->
        <line class="bf-axis" :x1="geo.X0" :x2="geo.X1" :y1="geo.Y0" :y2="geo.Y0" />
        <line class="bf-axis" :x1="geo.X0" :x2="geo.X0" :y1="geo.Y1" :y2="geo.Y0" />

        <!-- Axis titles -->
        <text class="bf-t-fg" :x="geo.X0" :y="14" font-weight="600">
          {{ isZh ? '压缩比 r（回本线 r*）' : 'compression ratio r (breakeven r*)' }}
        </text>
        <text :x="geo.X1" :y="geo.H - 6" text-anchor="end">
          {{ isZh ? '每核有效网络带宽 B/c（MB/s/核）' : 'effective per-core bandwidth B/c (MB/s/core)' }}
        </text>

        <!-- Zero-byte asymptote at B/c = R_codec -->
        <line
          v-if="codec.rCodec < XMAX"
          :x1="geo.x(codec.rCodec)"
          :x2="geo.x(codec.rCodec)"
          :y1="geo.Y1"
          :y2="geo.Y0"
          stroke="var(--blog-fig-orange)"
          stroke-width="1.5"
          stroke-dasharray="5 4"
        />
        <text
          v-if="codec.rCodec < XMAX"
          class="bf-t-warn bf-halo"
          :x="geo.x(codec.rCodec) + (codec.rCodec > 440 ? -6 : 6)"
          :y="geo.Y1 + 15"
          :text-anchor="codec.rCodec > 440 ? 'end' : 'start'"
          font-weight="600"
        >
          {{ isZh ? `零字节墙 R_codec = ${codec.rCodec}` : `zero-byte wall = ${codec.rCodec}` }}
        </text>

        <!-- SF100 mean ratio horizontal reference r = 2.42x -->
        <line
          :x1="geo.X0"
          :x2="geo.X1"
          :y1="geo.y(meanRatio)"
          :y2="geo.y(meanRatio)"
          stroke="var(--blog-fig-muted)"
          stroke-width="1.2"
          stroke-dasharray="3 3"
        />
        <text
          class="bf-halo"
          :x="geo.X0 + 6"
          :y="geo.y(meanRatio) - 5"
          text-anchor="start"
        >
          {{ isZh ? 'SF100 均值 r = 2.42×' : 'SF100 mean r = 2.42×' }}
        </text>

        <!-- Breakeven hyperbola -->
        <path
          :d="curveData.linePath"
          fill="none"
          stroke="var(--blog-fig-blue)"
          stroke-width="2.4"
        />

        <!-- Interactive vertical probe line -->
        <line
          :x1="geo.x(probeBw)"
          :x2="geo.x(probeBw)"
          :y1="geo.Y1"
          :y2="geo.Y0"
          stroke="var(--blog-fig-fg)"
          stroke-width="1"
          stroke-opacity="0.45"
          stroke-dasharray="2 2"
        />

        <!-- Query ratio ticks along the probe vertical line -->
        <g v-for="qr in QUERY_RATIO_REFS" :key="'qr-' + qr.name">
          <circle
            :cx="geo.x(probeBw)"
            :cy="geo.y(qr.ratio)"
            r="2.4"
            :fill="probeRatio !== null && qr.ratio > probeRatio ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
            fill-opacity="0.75"
          />
        </g>

        <!-- Tipping point highlight (B*/c at r = 2.42x) -->
        <circle
          :cx="geo.x(tippingBw)"
          :cy="geo.y(meanRatio)"
          r="5.5"
          fill="var(--blog-fig-bg)"
          stroke="var(--blog-fig-blue)"
          stroke-width="2.5"
        />
        <text
          class="bf-t-fg bf-halo"
          :x="geo.x(tippingBw) + (tippingBw < 160 ? 8 : -8)"
          :y="geo.y(meanRatio) - 10"
          :text-anchor="tippingBw < 160 ? 'start' : 'end'"
          font-weight="700"
        >
          {{ isZh ? `盈亏临界 ${Math.round(tippingBw)} MB/s/核` : `breakeven ${Math.round(tippingBw)} MB/s/c` }}
        </text>

        <!-- Four live AWS regime anchors on r = 2.42x -->
        <g
          v-for="a in REGIME_ANCHORS"
          :key="a.id"
          role="button"
          tabindex="0"
          style="cursor: pointer"
          :aria-label="isZh ? a.detailZh : a.detailEn"
          @click.stop="selectAnchor(a.id)"
          @focus="selectAnchor(a.id)"
        >
          <circle
            :cx="geo.x(a.bwPerCore)"
            :cy="geo.y(a.ratio)"
            :r="activeAnchorId === a.id ? 6 : 4.2"
            :fill="a.bwPerCore < tippingBw ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)'"
            stroke="var(--blog-fig-bg)"
            stroke-width="2"
          />
          <circle :cx="geo.x(a.bwPerCore)" :cy="geo.y(a.ratio)" r="12" fill="transparent" />
          <text
            :class="activeAnchorId === a.id ? 'bf-t-fg bf-halo' : 'bf-halo'"
            :x="geo.x(a.bwPerCore) + anchorLabelOffset(a.id)[0]"
            :y="geo.y(a.ratio) + anchorLabelOffset(a.id)[1]"
            :text-anchor="anchorLabelOffset(a.id)[2]"
            :font-weight="activeAnchorId === a.id ? '700' : '500'"
            font-size="10"
          >
            {{ isZh ? a.shortZh : a.shortEn }}
          </text>
        </g>

        <!-- Zone labels -->
        <text
          v-if="codec.rCodec >= 180"
          class="bf-halo"
          :x="geo.x(Math.min(110, codec.rCodec * 0.25))"
          :y="geo.y(4.55)"
          text-anchor="middle"
          font-weight="600"
          fill="var(--blog-fig-blue)"
        >
          {{ isZh ? '压缩净赚（Δt_net > Δt_cpu）' : 'Compression wins' }}
        </text>
        <text
          v-if="!narrow"
          class="bf-t-warn bf-halo"
          :x="geo.x(Math.max(codec.rCodec + 85, 555))"
          :y="geo.y(4.55)"
          text-anchor="middle"
          font-weight="600"
        >
          {{ isZh ? '压成 0 字节也亏' : 'Loses even at r = ∞' }}
        </text>
      </svg>

      <div class="blog-readout" aria-live="polite">
        <template v-if="isZh">
          <b>{{ codec.labelZh }}</b>
          <span class="m"> · 探测点 </span><b>{{ probeBw }} MB/s/核</b>
          <span class="m">（≈ {{ ((probeBw * 8) / 1000).toFixed(2) }} Gbps/核）· 最低回本压缩比 r* = </span>
          <b :style="{ color: probeWinsMean ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)' }">
            {{ probeRatio !== null ? `${probeRatio.toFixed(2)}×` : '无解（超过 R_codec）' }}
          </b>
          <br />
          <template v-if="activeAnchor">
            <span class="m">{{ activeAnchor.detailZh }} · 实测常开 </span>
            <b>{{ activeAnchor.measuredAlwaysPct > 0 ? `+${activeAnchor.measuredAlwaysPct.toFixed(1)}%` : `${activeAnchor.measuredAlwaysPct.toFixed(1)}%` }}</b>
            <span class="m">，自适应 </span>
            <b>{{ activeAnchor.measuredAutoPct > 0 ? `+${activeAnchor.measuredAutoPct.toFixed(1)}%` : `${activeAnchor.measuredAutoPct.toFixed(1)}%` }}</b>
          </template>
          <template v-else>
            <span class="m">在 SF100 代表重题（1.60×–4.02×）中，此带宽下压缩划算 </span>
            <b>{{ probeQueryCounts.win }} / {{ probeQueryCounts.total }}</b>
            <span class="m">（悬停或拖动画布任意位置、点击切换算法或 AWS 实测点）</span>
          </template>
        </template>
        <template v-else>
          <b>{{ codec.label }}</b>
          <span class="m"> · probe </span><b>{{ probeBw }} MB/s/core</b>
          <span class="m"> (≈ {{ ((probeBw * 8) / 1000).toFixed(2) }} Gbps/c) · min breakeven r* = </span>
          <b :style="{ color: probeWinsMean ? 'var(--blog-fig-blue)' : 'var(--blog-fig-orange)' }">
            {{ probeRatio !== null ? `${probeRatio.toFixed(2)}×` : 'no solution (> R_codec)' }}
          </b>
          <br />
          <template v-if="activeAnchor">
            <span class="m">{{ activeAnchor.detailEn }} · Always-On </span>
            <b>{{ activeAnchor.measuredAlwaysPct > 0 ? `+${activeAnchor.measuredAlwaysPct.toFixed(1)}%` : `${activeAnchor.measuredAlwaysPct.toFixed(1)}%` }}</b>
            <span class="m">, Auto </span>
            <b>{{ activeAnchor.measuredAutoPct > 0 ? `+${activeAnchor.measuredAutoPct.toFixed(1)}%` : `${activeAnchor.measuredAutoPct.toFixed(1)}%` }}</b>
          </template>
          <template v-else>
            <span class="m">Across representative SF100 heavy queries (1.60×–4.02×), compression wins on </span>
            <b>{{ probeQueryCounts.win }} / {{ probeQueryCounts.total }}</b>
            <span class="m"> (hover/scrub the plot, switch codecs, or click an AWS point)</span>
          </template>
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>

<style scoped>
.sb-plot {
  touch-action: pan-y;
  user-select: none;
  cursor: crosshair;
}
.sb-legend {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-left: auto;
}
.sb-sw {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 2px;
}
.sb-sw + .sb-sw {
  margin-left: 8px;
}
.sb-win {
  background: var(--blog-fig-blue);
}
.sb-lose {
  background: var(--blog-fig-orange);
  margin-left: 10px;
}
</style>
