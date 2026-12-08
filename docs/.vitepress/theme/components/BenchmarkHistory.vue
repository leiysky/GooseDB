<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from 'vue'
import { latestRun, runs, selectRun, selectedRun, type RunMeta } from '../benchHistory'

const props = withDefaults(defineProps<{ lang?: 'en' | 'zh' }>(), { lang: 'en' })
const isZh = computed(() => props.lang === 'zh')

const metas = runs.map((r) => r.meta)
const n = metas.length
const selectedIdx = computed(() => runs.indexOf(selectedRun.value))
const hoverIdx = ref<number | null>(null)
const shownIdx = computed(() => hoverIdx.value ?? selectedIdx.value)

// Geometry in CSS pixels; the width follows the container so text stays legible on phones.
const wrap = ref<HTMLElement | null>(null)
const width = ref(720)
const H = 168
const PAD_T = 14
const PAD_B = 10
const PAD_L = 44
const narrow = computed(() => width.value < 520)
const PAD_R = computed(() => (narrow.value ? 10 : 92))
const plotW = computed(() => Math.max(60, width.value - PAD_L - PAD_R.value))
const colW = computed(() => plotW.value / n)
const xAt = (i: number) => PAD_L + (i + 0.5) * colW.value

const values = metas.flatMap((m) => [m.total_ratio, m.geomean_ratio])
const Y_MIN = Math.min(0.6, Math.floor((Math.min(...values) - 0.05) * 10) / 10)
const Y_MAX = Math.max(1.0, Math.ceil((Math.max(...values) + 0.02) * 10) / 10)
const yTicks: number[] = []
for (let t = Y_MAX; t >= Y_MIN - 1e-9; t -= 0.1) yTicks.push(Math.round(t * 10) / 10)
const yAt = (r: number) => PAD_T + ((Y_MAX - r) / (Y_MAX - Y_MIN)) * (H - PAD_T - PAD_B)

const series = computed(() => [
  {
    key: 'total',
    cls: 'hist-total',
    label: isZh.value ? '总耗时比' : 'Total time',
    pick: (m: RunMeta) => m.total_ratio,
  },
  {
    key: 'geomean',
    cls: 'hist-geo',
    label: isZh.value ? '几何平均' : 'Geomean',
    pick: (m: RunMeta) => m.geomean_ratio,
  },
])

function linePath(pick: (m: RunMeta) => number): string {
  return metas.map((m, i) => `${i === 0 ? 'M' : 'L'}${xAt(i).toFixed(1)},${yAt(pick(m)).toFixed(1)}`).join('')
}

const chartLabel = computed(() => {
  const parts = metas.map((m) =>
    isZh.value
      ? `${m.revision}（${m.date}）总耗时比 ${m.total_ratio.toFixed(3)}×，几何平均 ${m.geomean_ratio.toFixed(3)}×`
      : `${m.revision} (${m.date}): total ${m.total_ratio.toFixed(3)}x, geomean ${m.geomean_ratio.toFixed(3)}x`,
  )
  return (isZh.value ? 'GooseDB / DuckDB 耗时比历史：' : 'GooseDB / DuckDB time ratio by run: ') + parts.join('; ')
})

const shown = computed(() => metas[shownIdx.value])
const shownPrev = computed(() => (shownIdx.value > 0 ? metas[shownIdx.value - 1] : null))
const totalChange = computed(() => {
  if (!shownPrev.value) return null
  const pct = ((shown.value.goose_total_s - shownPrev.value.goose_total_s) / shownPrev.value.goose_total_s) * 100
  return `${pct > 0 ? '+' : ''}${pct.toFixed(1)}%`
})

// Keep ?run=<revision> in the URL so a selected run can be linked; the latest run has no parameter.
function syncUrl(revision: string) {
  if (typeof window === 'undefined') return
  const url = new URL(window.location.href)
  if (revision === latestRun.meta.revision) url.searchParams.delete('run')
  else url.searchParams.set('run', revision)
  window.history.replaceState(window.history.state, '', url)
}

function choose(i: number) {
  selectRun(metas[i].revision)
  syncUrl(metas[i].revision)
}

const buttons = ref<HTMLButtonElement[]>([])
function onKey(event: KeyboardEvent, i: number) {
  let next = -1
  if (event.key === 'ArrowRight' || event.key === 'ArrowDown') next = Math.min(n - 1, i + 1)
  else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') next = Math.max(0, i - 1)
  else if (event.key === 'Home') next = 0
  else if (event.key === 'End') next = n - 1
  if (next < 0) return
  event.preventDefault()
  choose(next)
  nextTick(() => buttons.value[next]?.focus())
}

let observer: ResizeObserver | null = null
onMounted(() => {
  const requested = new URL(window.location.href).searchParams.get('run')
  selectRun(requested && metas.some((m) => m.revision === requested) ? requested : latestRun.meta.revision)
  if (wrap.value) {
    width.value = wrap.value.clientWidth
    observer = new ResizeObserver(([entry]) => {
      width.value = entry.contentRect.width
    })
    observer.observe(wrap.value)
  }
})
onBeforeUnmount(() => observer?.disconnect())
</script>

<template>
  <section class="bench-widget card bench-history" aria-labelledby="bench-history-title">
    <header class="card-hd bench-hd">
      <div>
        <h2 id="bench-history-title" class="card-title">
          {{ isZh ? `历史 · ${n} 次完整 SF100 运行` : `History · ${n} full SF100 runs` }}
        </h2>
        <p class="bench-sub">
          {{
            isZh
              ? `GooseDB / DuckDB ${latestRun.data.duckdb_version} 耗时比，按 GooseDB 提交顺序，越低越好 · 选择一次运行，下方指标与表格随之切换`
              : `GooseDB / DuckDB ${latestRun.data.duckdb_version} time ratio in commit order, lower is better · pick a run to load it below`
          }}
        </p>
      </div>
      <div class="bench-legend" :aria-label="isZh ? '图例' : 'Series legend'">
        <span class="legend-item"><i class="line-swatch hist-total" aria-hidden="true" />{{ isZh ? '总耗时比' : 'Total time ratio' }}</span>
        <span class="legend-item"><i class="line-swatch hist-geo" aria-hidden="true" />{{ isZh ? '逐条几何平均' : 'Per-query geomean' }}</span>
      </div>
    </header>

    <div class="hist-body">
      <div ref="wrap" class="hist-plot" @mouseleave="hoverIdx = null">
        <svg class="hist-svg" :width="width" :height="H" :viewBox="`0 0 ${width} ${H}`" role="img" :aria-label="chartLabel">
          <rect
            :x="PAD_L + selectedIdx * colW"
            :y="PAD_T - 8"
            :width="colW"
            :height="H - PAD_T - PAD_B + 8"
            class="hist-sel-band"
          />
          <g v-for="tick in yTicks" :key="tick">
            <line
              :x1="PAD_L"
              :x2="PAD_L + plotW"
              :y1="yAt(tick)"
              :y2="yAt(tick)"
              :class="tick === 1 ? 'grid-parity' : 'grid-line'"
            />
            <text :x="PAD_L - 8" :y="yAt(tick) + 4" text-anchor="end" :class="tick === 1 ? 'axis-label axis-parity' : 'axis-label'">
              {{ tick.toFixed(1) }}×
            </text>
          </g>
          <g v-for="s in series" :key="s.key" :class="s.cls">
            <path :d="linePath(s.pick)" class="hist-line" />
            <template v-for="(m, i) in metas" :key="m.revision">
              <rect
                v-if="s.key === 'geomean'"
                :x="xAt(i) - (i === selectedIdx ? 5 : 4)"
                :y="yAt(s.pick(m)) - (i === selectedIdx ? 5 : 4)"
                :width="i === selectedIdx ? 10 : 8"
                :height="i === selectedIdx ? 10 : 8"
                rx="1.5"
                class="hist-dot"
              />
              <circle v-else :cx="xAt(i)" :cy="yAt(s.pick(m))" :r="i === selectedIdx ? 5.5 : 4.5" class="hist-dot" />
            </template>
            <text
              v-if="!narrow"
              :x="xAt(n - 1) + 10"
              :y="yAt(s.pick(metas[n - 1])) + (s.key === 'total' ? -3 : 11)"
              class="hist-direct"
            >
              {{ s.label }} {{ s.pick(metas[n - 1]).toFixed(2) }}×
            </text>
          </g>
          <!-- Pointer targets: one full-height column per run. Keyboard users use the run buttons below. -->
          <rect
            v-for="(m, i) in metas"
            :key="`hit-${m.revision}`"
            :x="PAD_L + i * colW"
            :y="0"
            :width="colW"
            :height="H"
            fill="transparent"
            class="hist-hit"
            @mouseenter="hoverIdx = i"
            @click="choose(i)"
          />
        </svg>
      </div>

      <div
        class="hist-runs"
        role="radiogroup"
        :aria-label="isZh ? '选择运行' : 'Select run'"
        :style="{ paddingLeft: `${PAD_L}px`, paddingRight: `${PAD_R}px`, gridTemplateColumns: `repeat(${n}, minmax(0, 1fr))` }"
      >
        <button
          v-for="(m, i) in metas"
          :key="m.revision"
          :ref="(el) => { if (el) buttons[i] = el as HTMLButtonElement }"
          type="button"
          role="radio"
          class="hist-run"
          :class="{ active: i === selectedIdx, latest: i === n - 1 }"
          :aria-checked="i === selectedIdx"
          :tabindex="i === selectedIdx ? 0 : -1"
          :title="`${m.commit} · ${isZh ? '提交于' : 'committed'} ${m.commit_date}`"
          @click="choose(i)"
          @keydown="onKey($event, i)"
          @mouseenter="hoverIdx = i"
          @focus="hoverIdx = null"
        >
          <span class="hist-run-sha">{{ m.revision }}</span>
          <span class="hist-run-date">{{ m.date.slice(5) }}{{ i === n - 1 ? (isZh ? ' · 最新' : ' · latest') : '' }}</span>
          <span class="hist-run-counts">
            <span :class="{ 'warn-num': m.slower > 0 }">{{ isZh ? `慢 ${m.slower}` : `${m.slower} slower` }}</span>
            <span>{{ isZh ? `内存高 ${m.rss_higher}` : `${m.rss_higher} RSS↑` }}</span>
          </span>
        </button>
      </div>

      <div class="readout-bar hist-readout" aria-live="polite">
        <span class="readout-id">{{ shown.revision }}</span>
        <span class="readout-suite">
          {{ shown.date }}{{ shown.date_source === 'commit' ? (isZh ? '（提交日期）' : ' (commit date)') : '' }}
          · {{ shownIdx === selectedIdx ? (isZh ? '已选中' : 'selected') : (isZh ? '悬停预览' : 'hover preview') }}
        </span>
        <span class="readout-metric">
          {{ isZh ? '总耗时' : 'Total' }} <strong>{{ shown.goose_total_s.toFixed(1) }} s</strong> vs {{ shown.duck_total_s.toFixed(1) }} s
          (<strong class="accent-num">{{ shown.total_ratio.toFixed(3) }}×</strong>)
        </span>
        <span class="readout-metric">{{ isZh ? '几何平均' : 'Geomean' }} <strong class="accent-num">{{ shown.geomean_ratio.toFixed(3) }}×</strong></span>
        <span class="readout-metric">{{ isZh ? '更快' : 'Faster' }} <strong>{{ shown.faster }}/{{ shown.count }}</strong></span>
        <span class="readout-metric">{{ isZh ? '接近持平' : 'Near-tie' }} <strong>{{ shown.near_tie }}</strong></span>
        <span class="readout-metric">{{ isZh ? '内存更高' : 'Higher RSS' }} <strong>{{ shown.rss_higher }}</strong></span>
        <span class="readout-metric">{{ isZh ? '结果一致' : 'Parity' }} <strong>{{ shown.parity.verified_pairs }}/{{ shown.parity.pairs }}</strong></span>
        <span v-if="totalChange" class="readout-metric">
          {{ isZh ? `GooseDB 总耗时较 ${shownPrev!.revision}` : `GooseDB total vs ${shownPrev!.revision}` }} <strong>{{ totalChange }}</strong>
        </span>
      </div>
    </div>
  </section>
</template>
