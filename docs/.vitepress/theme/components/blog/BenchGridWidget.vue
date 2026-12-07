<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import { BENCH_QUERY_NAMES, BENCH_SETS, BENCH_V3 } from './data/benchmarkData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const curMode = ref(0)
const selIdx = ref(-1)

const C = 11
const W = 58
const H = 26
const OX = 21
const OY = 8

function sgn(x: number, d = 2): string {
  return (x > 0 ? '+' : x < 0 ? '−' : '') + Math.abs(x).toFixed(d)
}

const activeSet = computed(() => new Set(BENCH_SETS[curMode.value]))

const cells = BENCH_QUERY_NAMES.map((name, i) => {
  const d = BENCH_V3[i]
  const alpha = Math.min(Math.abs(d[0]) / 10, 1) * 0.85 + 0.08
  return {
    i,
    name,
    d,
    cx: OX + (i % C) * W,
    cy: OY + Math.floor(i / C) * (H + 4),
    fill: d[0] > 0 ? 'var(--blog-fig-orange)' : 'var(--blog-fig-blue)',
    fillOpacity: Math.abs(d[0]) < 0.5 ? 0.06 : alpha,
    isDarkText: Math.abs(d[0]) <= 6,
    isReg: Boolean(d[3] & 2),
  }
})

const regMatches = computed(() => {
  const s = BENCH_SETS[curMode.value]
  return s.filter((n) => Boolean(BENCH_V3[BENCH_QUERY_NAMES.indexOf(n)][3] & 2))
})

const selectedCell = computed(() => (selIdx.value >= 0 ? cells[selIdx.value] : null))

const tabLabels = computed(() =>
  isZh.value ? ['v3 的 T1 · 5 题', '扩充后 · 12 题', '锚点 · 5 题'] : ["v3's T1 · 5", 'extended · 12', 'anchors · 5'],
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-grid">
      <div class="blog-ctrl">
        <span>T1 set</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? '题集' : 'query set'">
          <button
            v-for="(lbl, i) in tabLabels"
            :key="lbl"
            type="button"
            :aria-pressed="curMode === i ? 'true' : 'false'"
            @click="curMode = i"
          >
            {{ lbl }}
          </button>
        </span>
      </div>
      <svg
        viewBox="0 0 680 338"
        role="img"
        :aria-label="
          isZh
            ? '121 道题的网格，颜色是 prefetch 改动 v3 在 T2 上测出的 Δ，橙色是变慢、蓝色是变快，带三角的是判为回退的 17 道题；描边的格子是所选题集。'
            : 'Grid of all 121 queries, colored by the prefetch change\'s v3 measured Δ in T2: orange is slower, blue is faster, a triangle marks the 17 regressions. Outlined cells are the selected query set.'
        "
      >
        <g
          v-for="cell in cells"
          :key="cell.name"
          tabindex="0"
          role="button"
          :aria-label="cell.name"
          @mouseenter="selIdx = cell.i"
          @focus="selIdx = cell.i"
          @click="selIdx = cell.i"
        >
          <rect
            class="bf-cell"
            :x="cell.cx"
            :y="cell.cy"
            :width="W - 4"
            :height="H"
            rx="3"
            :fill="cell.fill"
            :fill-opacity="cell.fillOpacity"
          />
          <text
            :class="cell.isDarkText ? 'bf-t-fg' : 'bf-t-w'"
            :x="cell.cx + (W - 4) / 2"
            :y="cell.cy + 17"
            text-anchor="middle"
            :font-weight="cell.isReg ? 700 : 400"
          >
            {{ cell.name }}{{ cell.isReg ? '▲' : '' }}
          </text>
          <rect
            :class="['bf-ring', { on: activeSet.has(cell.name) }]"
            :x="cell.cx - 1.5"
            :y="cell.cy - 1.5"
            :width="W - 1"
            :height="H + 3"
            rx="4"
          />
        </g>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <template v-if="curMode === 0">
          <template v-if="isZh">v3 的 T1 覆盖了 17 道回退中的 <b>{{ regMatches.length }}</b> 道。</template>
          <template v-else>v3's T1 covered <b>{{ regMatches.length }}</b> of the 17 regressions.</template>
        </template>
        <template v-else-if="curMode === 1">
          <template v-if="isZh">扩充后的 T1 覆盖了 {{ regMatches.length }} 道：{{ regMatches.join(', ') }}</template>
          <template v-else>The extended T1 covers {{ regMatches.length }} of them: {{ regMatches.join(', ') }}</template>
        </template>
        <template v-else>
          {{
            isZh
              ? '锚点题：每轮 T2 都要重测 base，和固化基线比漂移'
              : 'Anchors: base is re-measured every T2 run and compared with the pinned baseline'
          }}
        </template>
        <br />
        <template v-if="selectedCell">
          <b>{{ selectedCell.name }}</b> {{ sgn(selectedCell.d[0]) }}% ({{ sgn(selectedCell.d[1], 1) }} ms)
          <span class="m">· CPU</span> {{ sgn(selectedCell.d[2], 1) }}%
          <span class="m">
            ·
            {{
              selectedCell.d[3] & 1
                ? isZh
                  ? '升级为 3 对交替复核'
                  : 'promoted to 3 alternating pairs'
                : isZh
                  ? '单次 vs 固化基线'
                  : 'single run vs pinned baseline'
            }}
          </span>
          <template v-if="selectedCell.isReg"> · <b>{{ isZh ? '判为回退' : 'regression' }}</b></template>
        </template>
        <span v-else class="m">{{ isZh ? '悬停或点一个格子看详情' : 'Hover or tap a cell for details' }}</span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
