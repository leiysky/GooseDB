<script setup lang="ts">
import { computed, ref } from 'vue'
import dataset from '../../data/sf100-50f6c53c.json'

interface QueryPoint {
  id: string
  suite: 'tpch' | 'tpcds'
  goose_s: number
  duck_s: number
  ratio: number
  delta_ms: number
  goose_rss_gib: number
  duck_rss_gib: number
  goose_faster: boolean
}

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

type SuiteFilter = 'all' | 'tpch' | 'tpcds' | 'faster' | 'slower' | 'near' | 'rss'
type SortKey = 'ratio' | 'id' | 'goose_s' | 'delta_ms'

const queries = dataset.queries as QueryPoint[]

// A median ratio within 1% of parity is inside run-to-run noise.
const NEAR_TIE_RATIO = 0.99
const isNearTie = (q: QueryPoint) => q.goose_faster && q.ratio >= NEAR_TIE_RATIO
const isRssHigher = (q: QueryPoint) => q.goose_rss_gib > q.duck_rss_gib
const counts = {
  all: queries.length,
  tpch: queries.filter((q) => q.suite === 'tpch').length,
  tpcds: queries.filter((q) => q.suite === 'tpcds').length,
  faster: queries.filter((q) => q.goose_faster).length,
  slower: queries.filter((q) => !q.goose_faster).length,
  near: queries.filter(isNearTie).length,
  rss: queries.filter(isRssHigher).length,
}
const suiteFilter = ref<SuiteFilter>('all')
const search = ref('')
const sortBy = ref<SortKey>('ratio')
const sortAsc = ref(true)

const rows = computed(() => {
  const qText = search.value.trim().toLowerCase()
  const list = queries.filter((q) => {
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

const filterTabs = computed<{ key: SuiteFilter; label: string }[]>(() => {
  const labels: Record<SuiteFilter, string> =
    props.lang === 'zh'
      ? { all: '全部', tpch: 'TPC-H', tpcds: 'TPC-DS', faster: '更快', slower: '较慢', near: '接近持平', rss: '内存更高' }
      : { all: 'All', tpch: 'TPC-H', tpcds: 'TPC-DS', faster: 'Faster', slower: 'Slower', near: 'Near-tie', rss: 'Higher RSS' }
  // "Slower" stays visible at zero so readers can see the count; empty views are disabled.
  const keys: SuiteFilter[] = ['all', 'tpch', 'tpcds', 'faster', 'slower', 'near', 'rss']
  return keys.filter((key) => key === 'slower' || counts[key] > 0).map((key) => ({ key, label: `${labels[key]} (${counts[key]})` }))
})
</script>

<template>
  <div class="bench-table-shell">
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
            <th class="num">DuckDB 2.0.1 (s)</th>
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
          </tr>
        </thead>
        <tbody>
          <tr v-for="q in rows" :key="q.id" :class="{ 'row-slower': !q.goose_faster }">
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
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>
