<script setup lang="ts">
import { computed, ref } from 'vue'
import {
  isLatestSelected,
  isNearTie,
  isRssHigher,
  latestRun,
  queryHistory,
  runLabel,
  runs,
  selectRun,
  selectedRun,
} from '../benchHistory'
import BenchSparkline from './BenchSparkline.vue'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

type SuiteFilter = 'all' | 'tpch' | 'tpcds' | 'faster' | 'slower' | 'near' | 'rss'
type SortKey = 'ratio' | 'id' | 'goose_s' | 'delta_ms'

const queries = computed(() => selectedRun.value.data.queries)
const selectedIdx = computed(() => runs.indexOf(selectedRun.value))
const counts = computed(() => {
  const list = queries.value
  return {
    all: list.length,
    tpch: list.filter((q) => q.suite === 'tpch').length,
    tpcds: list.filter((q) => q.suite === 'tpcds').length,
    faster: list.filter((q) => q.goose_faster).length,
    slower: list.filter((q) => !q.goose_faster).length,
    near: list.filter(isNearTie).length,
    rss: list.filter(isRssHigher).length,
  }
})
const expanded = ref<Set<string>>(new Set())

function toggleExpanded(id: string) {
  const next = new Set(expanded.value)
  if (next.has(id)) next.delete(id)
  else next.add(id)
  expanded.value = next
}

const suiteFilter = ref<SuiteFilter>('all')
const search = ref('')
const sortBy = ref<SortKey>('ratio')
const sortAsc = ref(true)

const rows = computed(() => {
  const qText = search.value.trim().toLowerCase()
  const list = queries.value.filter((q) => {
    if (suiteFilter.value === 'tpch' && q.suite !== 'tpch') return false
    if (suiteFilter.value === 'tpcds' && q.suite !== 'tpcds') return false
    if (suiteFilter.value === 'faster' && !q.goose_faster) return false
    if (suiteFilter.value === 'slower' && q.goose_faster) return false
    if (suiteFilter.value === 'near' && !isNearTie(q)) return false
    if (suiteFilter.value === 'rss' && !isRssHigher(q)) return false
    if (qText && !q.id.toLowerCase().includes(qText) && !q.suite.includes(qText)) return false
    return true
  })
  const dir = sortAsc.value ? 1 : -1
  return [...list].sort((a, b) => {
    if (sortBy.value === 'id') return a.id.localeCompare(b.id, undefined, { numeric: true }) * dir
    return (a[sortBy.value] - b[sortBy.value]) * dir
  })
})

function toggleSort(key: SortKey) {
  if (sortBy.value === key) {
    sortAsc.value = !sortAsc.value
  } else {
    sortBy.value = key
    sortAsc.value = key === 'id' || key === 'ratio'
  }
}

function fmtDelta(ms: number): string {
  const sign = ms > 0 ? '+' : ''
  return `${sign}${Math.round(ms)} ms`
}

const runCaption = computed(() => {
  const m = selectedRun.value.meta
  const isZh = props.lang === 'zh'
  if (isLatestSelected.value) {
    return isZh ? `当前显示最新一次运行 ${m.revision}（${m.date}）` : `Showing the latest run, ${m.revision} (${m.date})`
  }
  return isZh
    ? `当前显示历史运行 ${m.revision}（${m.date}），不是最新结果`
    : `Showing earlier run ${m.revision} (${m.date}), not the latest`
})

function historyLabel(id: string): string {
  const isZh = props.lang === 'zh'
  const parts = queryHistory(id).map((q, i) =>
    q ? `${runs[i].meta.revision} ${q.ratio.toFixed(2)}×` : `${runs[i].meta.revision} –`,
  )
  return (isZh ? `${id} 各次运行比值：` : `${id} ratio by run: `) + parts.join(', ')
}

const filterTabs = computed<{ key: SuiteFilter; label: string }[]>(() => {
  const labels: Record<SuiteFilter, string> =
    props.lang === 'zh'
      ? { all: '全部', tpch: 'TPC-H', tpcds: 'TPC-DS', faster: '更快', slower: '较慢', near: '接近持平', rss: '内存更高' }
      : { all: 'All', tpch: 'TPC-H', tpcds: 'TPC-DS', faster: 'Faster', slower: 'Slower', near: 'Near-tie', rss: 'Higher RSS' }
  // "Slower" stays visible at zero so readers can see the count; empty views are disabled.
  const keys: SuiteFilter[] = ['all', 'tpch', 'tpcds', 'faster', 'slower', 'near', 'rss']
  return keys
    .filter((key) => key === 'slower' || counts.value[key] > 0)
    .map((key) => ({ key, label: `${labels[key]} (${counts.value[key]})` }))
})
</script>

<template>
  <div class="bench-table-shell">
    <p class="bench-run-banner" :class="{ 'is-old': !isLatestSelected }" aria-live="polite">
      <span>{{ runCaption }}</span>
      <button v-if="!isLatestSelected" type="button" class="inline-link bench-run-reset" @click="selectRun(latestRun.meta.revision)">
        {{ lang === 'zh' ? '切换到最新' : 'Show latest' }}
      </button>
    </p>
    <div class="bench-table-controls">
      <div class="filter-pills" role="group" :aria-label="lang === 'zh' ? '筛选表格' : 'Filter table'">
        <button
          v-for="tab in filterTabs"
          :key="tab.key"
          type="button"
          class="filter-pill"
          :class="{ active: suiteFilter === tab.key }"
          :aria-pressed="suiteFilter === tab.key"
          :disabled="counts[tab.key] === 0"
          @click="suiteFilter = tab.key"
        >
          {{ tab.label }}
        </button>
      </div>
      <input
        v-model="search"
        type="search"
        class="bench-search"
        :placeholder="lang === 'zh' ? '按查询号搜索（如 DS88、Q01）…' : 'Filter by query ID (e.g. DS88, Q01)…'"
        :aria-label="lang === 'zh' ? '按查询号搜索' : 'Filter by query ID'"
      />
    </div>

    <div class="bench-table-scroll">
      <table class="bench-data-table">
        <thead>
          <tr>
            <th>
              <button type="button" class="sort-btn" @click="toggleSort('id')">
                {{ lang === 'zh' ? '查询' : 'Query' }}
                <span aria-hidden="true">{{ sortBy === 'id' ? (sortAsc ? '▲' : '▼') : '' }}</span>
              </button>
            </th>
            <th>{{ lang === 'zh' ? '套件' : 'Suite' }}</th>
            <th class="num">
              <button type="button" class="sort-btn" @click="toggleSort('goose_s')">
                GooseDB (s)
                <span aria-hidden="true">{{ sortBy === 'goose_s' ? (sortAsc ? '▲' : '▼') : '' }}</span>
              </button>
            </th>
            <th class="num">DuckDB {{ selectedRun.data.duckdb_version }} (s)</th>
            <th class="num">
              <button type="button" class="sort-btn" @click="toggleSort('ratio')">
                {{ lang === 'zh' ? '比值' : 'Ratio' }}
                <span aria-hidden="true">{{ sortBy === 'ratio' ? (sortAsc ? '▲' : '▼') : '' }}</span>
              </button>
            </th>
            <th class="num">
              <button type="button" class="sort-btn" @click="toggleSort('delta_ms')">
                {{ lang === 'zh' ? '差值' : 'Delta' }}
                <span aria-hidden="true">{{ sortBy === 'delta_ms' ? (sortAsc ? '▲' : '▼') : '' }}</span>
              </button>
            </th>
            <th class="num">GooseDB RSS</th>
            <th class="num">DuckDB RSS</th>
            <th :title="lang === 'zh' ? `${runs.length} 次运行的比值` : `Ratio in each of ${runs.length} runs`">{{ lang === 'zh' ? '历史' : 'History' }}</th>
          </tr>
        </thead>
        <tbody>
          <template v-for="q in rows" :key="q.id">
            <tr :class="{ 'row-slower': !q.goose_faster }">
              <td class="mono-strong">{{ q.id }}</td>
              <td class="mono-muted">{{ q.suite.toUpperCase() }}</td>
              <td class="num mono">{{ q.goose_s.toFixed(3) }}</td>
              <td class="num mono">{{ q.duck_s.toFixed(3) }}</td>
              <td class="num mono">
                <span :class="q.goose_faster ? 'ratio-chip faster' : 'ratio-chip slower'">
                  {{ q.ratio.toFixed(2) }}×
                </span>
              </td>
              <td class="num mono">{{ fmtDelta(q.delta_ms) }}</td>
              <td class="num mono" :class="{ 'warn-num': q.goose_rss_gib > q.duck_rss_gib }">{{ q.goose_rss_gib.toFixed(2) }} GiB</td>
              <td class="num mono">{{ q.duck_rss_gib.toFixed(2) }} GiB</td>
              <td class="spark-cell">
                <button
                  type="button"
                  class="spark-btn"
                  :aria-expanded="expanded.has(q.id)"
                  :aria-controls="`bench-hist-${q.id}`"
                  :aria-label="historyLabel(q.id)"
                  :title="lang === 'zh' ? '展开各次运行明细' : 'Show this query in every run'"
                  @click="toggleExpanded(q.id)"
                >
                  <BenchSparkline :id="q.id" :selected="selectedIdx" />
                  <span class="spark-caret" aria-hidden="true">{{ expanded.has(q.id) ? '▾' : '▸' }}</span>
                </button>
              </td>
            </tr>
            <tr v-if="expanded.has(q.id)" :id="`bench-hist-${q.id}`" class="spark-detail-row">
              <td colspan="9">
                <table class="spark-detail">
                  <thead>
                    <tr>
                      <th>{{ lang === 'zh' ? '运行' : 'Run' }}</th>
                      <th class="num">GooseDB (s)</th>
                      <th class="num">DuckDB (s)</th>
                      <th class="num">{{ lang === 'zh' ? '比值' : 'Ratio' }}</th>
                      <th class="num">GooseDB RSS</th>
                      <th class="num">DuckDB RSS</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr
                      v-for="(h, i) in queryHistory(q.id)"
                      :key="runs[i].meta.revision"
                      :class="{ 'is-selected': i === selectedIdx }"
                    >
                      <td class="mono">
                        <button type="button" class="inline-link spark-run-link" @click="selectRun(runs[i].meta.revision)">
                          {{ runLabel(runs[i].meta) }}
                        </button>
                        <span v-if="i === selectedIdx" class="spark-sel">{{ lang === 'zh' ? '（当前）' : ' (shown)' }}</span>
                      </td>
                      <template v-if="h">
                        <td class="num mono">{{ h.goose_s.toFixed(3) }}</td>
                        <td class="num mono">{{ h.duck_s.toFixed(3) }}</td>
                        <td class="num mono">
                          <span :class="h.goose_faster ? 'ratio-chip faster' : 'ratio-chip slower'">{{ h.ratio.toFixed(2) }}×</span>
                        </td>
                        <td class="num mono" :class="{ 'warn-num': h.goose_rss_gib > h.duck_rss_gib }">{{ h.goose_rss_gib.toFixed(2) }} GiB</td>
                        <td class="num mono">{{ h.duck_rss_gib.toFixed(2) }} GiB</td>
                      </template>
                      <td v-else colspan="5" class="mono-muted">{{ lang === 'zh' ? '该次运行未包含此查询' : 'Not in this run' }}</td>
                    </tr>
                  </tbody>
                </table>
              </td>
            </tr>
          </template>
        </tbody>
      </table>
    </div>
  </div>
</template>
