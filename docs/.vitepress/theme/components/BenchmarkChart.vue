<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref, watch } from 'vue'
import {
  isNearTie,
  isRssHigher,
  latestRun,
  selectedRun,
  isLatestSelected,
  type QueryPoint,
} from '../benchHistory'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
    showTableLink?: boolean
    /** Follow the run picked in BenchmarkHistory instead of always showing the latest run. */
    followHistory?: boolean
  }>(),
  {
    lang: 'en',
    showTableLink: true,
    followHistory: false,
  },
)

type FilterKey = 'all' | 'tpch' | 'tpcds' | 'slower' | 'near' | 'rss'

const run = computed(() => (props.followHistory ? selectedRun.value : latestRun))
const showingLatest = computed(() => !props.followHistory || isLatestSelected.value)
const dataset = computed(() => run.value.data)
const queries = computed(() => dataset.value.queries)
const summary = computed(() => dataset.value.summary)

const slowerCount = computed(() => queries.value.filter((q) => !q.goose_faster).length)
const fasterCount = computed(() => queries.value.length - slowerCount.value)
const nearTies = computed(() => queries.value.filter(isNearTie))
const rssHigherCount = computed(() => queries.value.filter(isRssHigher).length)
const byRatio = computed(() => [...queries.value].sort((a, b) => a.ratio - b.ratio))
const fastestQ = computed(() => byRatio.value[0])
const slowestQ = computed(() => byRatio.value[byRatio.value.length - 1])
const totalPct = computed(() =>
  (((summary.value.all.goose_total_s - summary.value.all.duck_total_s) / summary.value.all.duck_total_s) * 100).toFixed(1),
)
const cpuLowerPct = computed(() => ((1 - summary.value.all.goose_cpu_s / summary.value.all.duck_cpu_s) * 100).toFixed(1))
const parityNote = computed(() => {
  const p = dataset.value.parity
  return props.lang === 'zh'
    ? `0 落盘 · ${p.verified_pairs}/${p.pairs} 组结果一致`
    : `0 spill · ${p.verified_pairs}/${p.pairs} pairs exact parity`
})

const filter = ref<FilterKey>('all')
const activeId = ref<string | null>(null)

const filtered = computed(() => {
  const list = queries.value
  switch (filter.value) {
    case 'tpch':
      return list.filter((q) => q.suite === 'tpch')
    case 'tpcds':
      return list.filter((q) => q.suite === 'tpcds')
    case 'slower':
      return list.filter((q) => !q.goose_faster)
    case 'near':
      return list.filter(isNearTie)
    case 'rss':
      return list.filter(isRssHigher)
    default:
      return list
  }
})

const selectedQuery = computed<QueryPoint | null>(() => {
  if (!activeId.value) return null
  return filtered.value.find((q) => q.id === activeId.value) ?? null
})

const totalRows = computed(() => {
  const isZh = props.lang === 'zh'
  const sum = summary.value
  return [
    {
      key: 'all',
      label: isZh ? '全部 121 条查询' : 'All 121 queries',
      goose: sum.all.goose_total_s,
      duck: sum.all.duck_total_s,
      wins: `${sum.all.goose_wins}/${sum.all.count}`,
      pct: (((sum.all.goose_total_s - sum.all.duck_total_s) / sum.all.duck_total_s) * 100).toFixed(1),
    },
    {
      key: 'tpcds',
      label: isZh ? 'TPC-DS（99 条）' : 'TPC-DS (99)',
      goose: sum.tpcds.goose_total_s,
      duck: sum.tpcds.duck_total_s,
      wins: `${sum.tpcds.goose_wins}/${sum.tpcds.count}`,
      pct: (((sum.tpcds.goose_total_s - sum.tpcds.duck_total_s) / sum.tpcds.duck_total_s) * 100).toFixed(1),
    },
    {
      key: 'tpch',
      label: isZh ? 'TPC-H（22 条）' : 'TPC-H (22)',
      goose: sum.tpch.goose_total_s,
      duck: sum.tpch.duck_total_s,
      wins: `${sum.tpch.goose_wins}/${sum.tpch.count}`,
      pct: (((sum.tpch.goose_total_s - sum.tpch.duck_total_s) / sum.tpch.duck_total_s) * 100).toFixed(1),
    },
  ]
})

const maxWall = computed(() => Math.max(summary.value.all.duck_total_s, summary.value.all.goose_total_s))

// Panel B geometry (SVG viewBox: 0 0 920 220)
const SVG_W = 920
const SVG_H = 220
const PAD_L = 46
const PAD_R = 16
const PAD_T = 20
const PAD_B = 28
const PLOT_W = SVG_W - PAD_L - PAD_R
const PLOT_H = SVG_H - PAD_T - PAD_B
const Y_MIN = 0.0
const Y_MAX = 1.5

function yForRatio(r: number): number {
  const clamped = Math.max(Y_MIN, Math.min(Y_MAX, r))
  return PAD_T + ((Y_MAX - clamped) / (Y_MAX - Y_MIN)) * PLOT_H
}

const baselineY = yForRatio(1.0)
const yTicks = [1.5, 1.25, 1.0, 0.75, 0.5, 0.25]

const bars = computed(() => {
  const list = filtered.value
  const n = list.length
  if (n === 0) return []
  const step = PLOT_W / n
  const barW = Math.max(2.4, Math.min(28, step * 0.74))
  return list.map((q, idx) => {
    const x = PAD_L + idx * step + (step - barW) / 2
    const yVal = yForRatio(q.ratio)
    const y = Math.min(yVal, baselineY)
    const h = Math.max(1.5, Math.abs(baselineY - yVal))
    return { q, idx, x, y, w: barW, h, step, hitX: PAD_L + idx * step }
  })
})

const slowerStartX = computed(() => {
  const idx = filtered.value.findIndex((q) => !q.goose_faster)
  if (idx <= 0) return null
  return PAD_L + (idx / filtered.value.length) * PLOT_W
})

const filterOptions = computed<{ key: FilterKey; label: string }[]>(() => {
  const isZh = props.lang === 'zh'
  const n = queries.value.length
  const slower = slowerCount.value
  const near = nearTies.value.length
  const rss = rssHigherCount.value
  const opts: { key: FilterKey; label: string }[] = [
    { key: 'all', label: isZh ? `全部 ${n}` : `All ${n}` },
    { key: 'tpch', label: `TPC-H ${summary.value.tpch.count}` },
    { key: 'tpcds', label: `TPC-DS ${summary.value.tpcds.count}` },
  ]
  if (slower > 0) opts.push({ key: 'slower', label: isZh ? `较慢 ${slower} 条` : `Slower ${slower}` })
  if (near > 0) opts.push({ key: 'near', label: isZh ? `接近持平 ${near} 条` : `Near-tie ${near}` })
  if (rss > 0) opts.push({ key: 'rss', label: isZh ? `内存更高 ${rss} 条` : `Higher RSS ${rss}` })
  return opts
})

const subtitleNote = computed(() => {
  const isZh = props.lang === 'zh'
  const slower = slowerCount.value
  if (slower > 0) return isZh ? `含全部 ${slower} 条较慢查询` : `includes all ${slower} slower queries`
  const ties = nearTies.value.map((q) => q.id).join(', ')
  const n = queries.value.length
  if (ties === '') return isZh ? `按中位数全部 ${n} 条更快` : `faster by median on all ${n}`
  return isZh
    ? `按中位数全部 ${n} 条更快，其中 ${nearTies.value.length} 条差距在 1% 以内（${ties}）`
    : `faster by median on all ${n}; ${nearTies.value.length} within 1% (${ties})`
})

const idleReadout = computed(() => {
  const isZh = props.lang === 'zh'
  const fastest = fastestQ.value
  const slowest = slowestQ.value
  const geo = summary.value.all.geomean_ratio
  const last = slowerCount.value > 0
    ? (isZh ? `最慢 ${slowest.id} (${slowest.ratio.toFixed(2)}×)` : `Slowest ${slowest.id} (${slowest.ratio.toFixed(2)}×)`)
    : (isZh ? `最接近持平 ${slowest.id} (${slowest.ratio.toFixed(3)}×)` : `Closest to parity ${slowest.id} (${slowest.ratio.toFixed(3)}×)`)
  const ends = isZh
    ? `最快 ${fastest.id} (${fastest.ratio.toFixed(2)}×) · 几何平均 ${geo.toFixed(2)}× · ${last}`
    : `Fastest ${fastest.id} (${fastest.ratio.toFixed(2)}×) · Geomean ${geo.toFixed(2)}× · ${last}`
  const near = isZh
    ? `；${nearTies.value.length} 条差距在 1% 以内，属于运行间噪声范围；${rssHigherCount.value} 条峰值内存高于 DuckDB。将光标移到柱条上查看任意查询。`
    : ` · ${nearTies.value.length} within 1% of parity (run-to-run noise) · ${rssHigherCount.value} with higher peak RSS than DuckDB. Hover or focus any bar to inspect.`
  return ends + near
})

// Switching runs can empty the current view (e.g. "Slower" on a run with none).
watch(run, () => {
  activeId.value = null
  if (!filterOptions.value.some((o) => o.key === filter.value)) filter.value = 'all'
})

function setFilter(next: FilterKey) {
  filter.value = next
  activeId.value = null
}

function handleBarKey(event: KeyboardEvent, idx: number) {
  const list = filtered.value
  if (list.length === 0) return
  let nextIdx = -1
  if (event.key === 'ArrowRight') nextIdx = Math.min(list.length - 1, idx + 1)
  else if (event.key === 'ArrowLeft') nextIdx = Math.max(0, idx - 1)
  else if (event.key === 'Home') nextIdx = 0
  else if (event.key === 'End') nextIdx = list.length - 1
  if (nextIdx >= 0) {
    event.preventDefault()
    activeId.value = list[nextIdx].id
    const el = (event.currentTarget as Element | null)?.parentElement?.querySelector<SVGElement>(
      `[data-qidx="${nextIdx}"]`,
    )
    el?.focus()
  }
}

function fmtSeconds(s: number): string {
  return s >= 10 ? `${s.toFixed(1)} s` : `${s.toFixed(2)} s`
}

function fmtDelta(ms: number): string {
  const sign = ms > 0 ? '+' : ''
  if (Math.abs(ms) >= 1000) return `${sign}${(ms / 1000).toFixed(2)} s`
  return `${sign}${Math.round(ms)} ms`
}

const benchHref = computed(() => withBase(props.lang === 'zh' ? '/zh/benchmarks/' : '/benchmarks/'))
const reproHref = computed(() =>
  withBase(props.lang === 'zh' ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce'),
)
const flowBaseHref = computed(() =>
  withBase(props.lang === 'zh' ? '/zh/benchmarks/flow' : '/benchmarks/flow'),
)
const flowQ9Href = computed(() => `${flowBaseHref.value}?query=q9`)
const flowQ1Href = computed(() => `${flowBaseHref.value}?query=q1`)
</script>

<template>
  <section class="bench-widget card" aria-labelledby="bench-widget-title">
    <header class="card-hd bench-hd">
      <div>
        <h2 id="bench-widget-title" class="card-title">
          {{ lang === 'zh' ? 'SF100 基准测试 · 121 条查询（TPC-H + TPC-DS）' : 'SF100 Benchmark · 121 Queries (TPC-H + TPC-DS)' }}
        </h2>
        <p class="bench-sub">
          <span v-if="followHistory" class="bench-run-tag" :class="{ 'is-old': !showingLatest }">
            {{
              showingLatest
                ? (lang === 'zh' ? '最新一次' : 'Latest run')
                : (lang === 'zh' ? `历史运行 · ${dataset.date}` : `Earlier run · ${dataset.date}`)
            }}
          </span>
          {{
            lang === 'zh'
              ? `GooseDB ${dataset.goose_revision} 对比 DuckDB ${dataset.duckdb_version} · ${subtitleNote}`
              : `GooseDB ${dataset.goose_revision} vs DuckDB ${dataset.duckdb_version} · ${subtitleNote}`
          }}
        </p>
      </div>
      <div class="bench-legend" :aria-label="lang === 'zh' ? '数据系列图例' : 'Series legend'">
        <span class="legend-item"><i class="swatch swatch-goose" aria-hidden="true" />GooseDB</span>
        <span class="legend-item"><i class="swatch swatch-duck" aria-hidden="true" />DuckDB {{ dataset.duckdb_version }}</span>
        <span v-if="slowerCount > 0" class="legend-item"><i class="swatch swatch-slower" aria-hidden="true" />{{ lang === 'zh' ? 'GooseDB 较慢' : 'GooseDB slower' }}</span>
      </div>
    </header>

    <dl class="bench-kpis" :aria-label="lang === 'zh' ? '核心指标' : 'Summary metrics'">
      <div class="bench-kpi">
        <dt>{{ lang === 'zh' ? '121 条总耗时' : 'Total wall time (121q)' }}</dt>
        <dd class="bench-kpi-val">
          <span class="accent-num">{{ summary.all.goose_total_s.toFixed(1) }} s</span>
          <span class="bench-kpi-delta">{{ totalPct }}%</span>
        </dd>
        <dd class="bench-kpi-note">vs {{ summary.all.duck_total_s.toFixed(1) }} s DuckDB</dd>
      </div>
      <div class="bench-kpi">
        <dt>{{ lang === 'zh' ? '更快查询数' : 'Queries faster' }}</dt>
        <dd class="bench-kpi-val">
          <span class="accent-num">{{ summary.all.goose_wins }} / {{ summary.all.count }}</span>
        </dd>
        <dd class="bench-kpi-note">TPC-H {{ summary.tpch.goose_wins }}/{{ summary.tpch.count }} · TPC-DS {{ summary.tpcds.goose_wins }}/{{ summary.tpcds.count }}</dd>
      </div>
      <div class="bench-kpi">
        <dt>{{ lang === 'zh' ? '耗时比几何平均' : 'Geomean time ratio' }}</dt>
        <dd class="bench-kpi-val">
          <span class="accent-num">{{ summary.all.geomean_ratio.toFixed(2) }}×</span>
        </dd>
        <dd class="bench-kpi-note">
          {{ lang === 'zh' ? `总 CPU 时间低 ${cpuLowerPct}%` : `${cpuLowerPct}% lower total CPU time` }}
        </dd>
      </div>
      <div class="bench-kpi">
        <dt>{{ lang === 'zh' ? '峰值内存几何平均' : 'Peak RSS (geomean)' }}</dt>
        <dd class="bench-kpi-val">
          <span class="accent-num">{{ summary.all.rss_geomean_ratio.toFixed(2) }}×</span>
        </dd>
        <dd class="bench-kpi-note">
          {{ parityNote }}
        </dd>
      </div>
    </dl>

    <div class="bench-body">
      <!-- Panel A: Total wall time horizontal bars -->
      <div class="bench-panel">
        <div class="panel-hd">
          <h3>{{ lang === 'zh' ? '总耗时对比（越低越好）' : 'Total wall time (lower is better)' }}</h3>
          <span class="panel-hint">{{ lang === 'zh' ? '各查询冷启动配对中位数之和' : 'Sum of per-query cold medians' }}</span>
        </div>

        <div class="wall-bars" role="list">
          <div v-for="row in totalRows" :key="row.key" class="wall-row" role="listitem">
            <div class="wall-meta">
              <span class="wall-label">{{ row.label }}</span>
              <span class="wall-badge">{{ row.pct }}% · {{ row.wins }}</span>
            </div>
            <div class="wall-tracks">
              <div class="track-line">
                <span class="track-name">GooseDB</span>
                <div class="track-bg">
                  <div class="track-fill fill-goose" :style="{ width: `${(row.goose / maxWall) * 100}%` }" />
                </div>
                <span class="track-num accent-num">{{ row.goose.toFixed(1) }} s</span>
              </div>
              <div class="track-line">
                <span class="track-name">DuckDB</span>
                <div class="track-bg">
                  <div class="track-fill fill-duck" :style="{ width: `${(row.duck / maxWall) * 100}%` }" />
                </div>
                <span class="track-num">{{ row.duck.toFixed(1) }} s</span>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- Panel B: All 121 queries ratio distribution -->
      <div class="bench-panel">
        <div class="panel-hd panel-hd-wrap">
          <div>
            <h3>
              {{
                lang === 'zh'
                  ? '逐条查询耗时比分布（GooseDB / DuckDB，按快到慢排序）'
                  : 'Per-query time ratio (GooseDB / DuckDB, sorted fastest to slowest)'
              }}
            </h3>
            <span class="panel-hint">
              {{
                lang === 'zh'
                  ? '1.00× 以下为 GooseDB 更快，以上为 DuckDB 更快；悬停或方向键查看单条详情'
                  : 'Below 1.00× = GooseDB faster, above 1.00× = DuckDB faster · hover or use arrow keys'
              }}
            </span>
          </div>
          <div class="filter-pills" role="group" :aria-label="lang === 'zh' ? '筛选查询集' : 'Filter query suite'">
            <button
              v-for="opt in filterOptions"
              :key="opt.key"
              type="button"
              class="filter-pill"
              :class="{ active: filter === opt.key }"
              :aria-pressed="filter === opt.key"
              @click="setFilter(opt.key)"
            >
              {{ opt.label }}
            </button>
          </div>
        </div>

        <div class="ratio-chart-wrap" @mouseleave="activeId = null">
          <svg
            class="ratio-svg"
            :viewBox="`0 0 ${SVG_W} ${SVG_H}`"
            role="img"
            :aria-label="
              lang === 'zh'
                ? '121 条 SF100 查询 GooseDB 与 DuckDB 耗时比分布图'
                : 'Distribution of GooseDB over DuckDB time ratio across 121 SF100 queries'
            "
          >
            <!-- Horizontal gridlines -->
            <g v-for="tick in yTicks" :key="tick">
              <line
                :x1="PAD_L"
                :x2="SVG_W - PAD_R"
                :y1="yForRatio(tick)"
                :y2="yForRatio(tick)"
                :class="tick === 1.0 ? 'grid-parity' : 'grid-line'"
              />
              <text
                :x="PAD_L - 8"
                :y="yForRatio(tick) + 4"
                text-anchor="end"
                :class="tick === 1.0 ? 'axis-label axis-parity' : 'axis-label'"
              >
                {{ tick.toFixed(2) }}×
              </text>
            </g>

            <!-- Region labels -->
            <text :x="PAD_L + 6" :y="SVG_H - 8" class="region-label region-faster">
              {{ lang === 'zh' ? `▼ 越低越快（GooseDB 胜出 ${fasterCount} 条）` : `▼ Faster than DuckDB (${fasterCount} queries)` }}
            </text>
            <text :x="SVG_W - PAD_R - 4" :y="PAD_T - 6" text-anchor="end" class="region-label region-slower">
              {{ lang === 'zh' ? `▲ GooseDB 较慢（${slowerCount} 条）` : `▲ Slower than DuckDB (${slowerCount} queries)` }}
            </text>

            <!-- Divider between faster & slower queries -->
            <line
              v-if="slowerStartX !== null"
              :x1="slowerStartX"
              :x2="slowerStartX"
              :y1="PAD_T"
              :y2="PAD_T + PLOT_H"
              class="split-line"
            />

            <!-- Bars -->
            <g v-for="bar in bars" :key="bar.q.id">
              <rect
                :x="bar.x"
                :y="bar.y"
                :width="bar.w"
                :height="bar.h"
                :rx="bar.w > 4 ? 1.5 : 0.75"
                :class="[
                  bar.q.goose_faster ? 'bar-faster' : 'bar-slower',
                  { 'bar-active': activeId === bar.q.id },
                ]"
              />
              <rect
                :x="bar.hitX"
                :y="PAD_T"
                :width="bar.step"
                :height="PLOT_H"
                fill="transparent"
                class="bar-hit"
                tabindex="0"
                :data-qidx="bar.idx"
                :aria-label="
                  lang === 'zh'
                    ? `${bar.q.id}：GooseDB ${bar.q.goose_s}秒，DuckDB ${bar.q.duck_s}秒，比值 ${bar.q.ratio.toFixed(2)}倍`
                    : `${bar.q.id}: GooseDB ${bar.q.goose_s}s, DuckDB ${bar.q.duck_s}s, ratio ${bar.q.ratio.toFixed(2)}x`
                "
                @mouseenter="activeId = bar.q.id"
                @focus="activeId = bar.q.id"
                @click="activeId = bar.q.id"
                @keydown="handleBarKey($event, bar.idx)"
              />
            </g>
          </svg>
        </div>

        <div class="readout-bar" aria-live="polite">
          <template v-if="selectedQuery">
            <span class="readout-id">{{ selectedQuery.id }}</span>
            <span class="readout-suite">{{ selectedQuery.suite.toUpperCase() }}</span>
            <span class="readout-metric">
              GooseDB <strong>{{ fmtSeconds(selectedQuery.goose_s) }}</strong>
            </span>
            <span class="readout-metric">
              DuckDB <strong>{{ fmtSeconds(selectedQuery.duck_s) }}</strong>
            </span>
            <span class="readout-metric">
              {{ lang === 'zh' ? '比值' : 'Ratio' }}
              <strong :class="selectedQuery.goose_faster ? 'accent-num' : 'warn-num'">
                {{ selectedQuery.ratio.toFixed(2) }}×
              </strong>
              ({{ fmtDelta(selectedQuery.delta_ms) }})
            </span>
            <span class="readout-metric">
              RSS <strong>{{ selectedQuery.goose_rss_gib.toFixed(2) }}</strong> vs {{ selectedQuery.duck_rss_gib.toFixed(2) }} GiB
            </span>
          </template>
          <template v-else>
            <span class="readout-idle">
              {{ idleReadout }}
            </span>
          </template>
        </div>
      </div>
    </div>

    <div class="bench-flow-callout">
      <div class="bench-flow-copy">
        <span class="bench-flow-kicker font-tech-label">
          {{ lang === 'zh' ? '执行剖析 · 20 MS 采样' : 'EXECUTION PROFILE · 20 MS TRACE' }}
        </span>
        <span class="bench-flow-desc">
          {{
            lang === 'zh'
              ? '交互式算子数据流 DAG 与 16 核线程热力时间轴实测回放'
              : 'Interactive operator DAG throughput & 16-core thread timeline replay'
          }}
        </span>
      </div>
      <div class="bench-flow-actions">
        <a :href="flowQ9Href" class="bench-flow-btn bench-flow-btn-primary">
          <span class="bench-flow-dot" aria-hidden="true" />
          {{ lang === 'zh' ? '回放 TPC-H Q9 →' : 'Replay TPC-H Q9 →' }}
        </a>
        <a :href="flowQ1Href" class="bench-flow-btn">
          {{ lang === 'zh' ? '回放 TPC-H Q1 →' : 'Replay TPC-H Q1 →' }}
        </a>
      </div>
    </div>

    <footer class="bench-foot">
      <p class="bench-method">
        {{
          lang === 'zh'
            ? `方法：TPC-H（22）+ TPC-DS（99）SF100 本地 Zstd Parquet · ${dataset.threads} 线程、${dataset.memory_gib} GiB 内存、每条 ${dataset.pairs_per_query} 组冷启动交替配对中位数、结果逐行校验一致（${dataset.parity.verified_pairs}/${dataset.parity.pairs} 组）、0 落盘 · GooseDB ${dataset.goose_revision} vs DuckDB ${dataset.duckdb_version}（${dataset.date}）。`
            : `Method: TPC-H (22) + TPC-DS (99) at SF100 on local Zstd Parquet · ${dataset.threads} threads, ${dataset.memory_gib} GiB RAM, ${dataset.pairs_per_query} alternating cold paired runs per query (median), exact row parity (${dataset.parity.verified_pairs}/${dataset.parity.pairs} pairs), 0 spill · GooseDB ${dataset.goose_revision} vs DuckDB ${dataset.duckdb_version} (${dataset.date}).`
        }}
      </p>
      <div class="bench-links">
        <a v-if="showTableLink" :href="benchHref" class="inline-link">
          {{ lang === 'zh' ? '全部 121 条逐条结果 →' : 'All 121 queries →' }}
        </a>
        <a :href="reproHref" class="inline-link">
          {{ lang === 'zh' ? '复现步骤 →' : 'How to reproduce →' }}
        </a>
      </div>
    </footer>
  </section>
</template>
