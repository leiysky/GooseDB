// SF100 run history shared by the homepage widget and the /benchmarks/ page.
// Source of truth: docs/.vitepress/data/sf100-history/ (one file per run plus
// index.json), written by scripts/bench/export_site_json.py.
import { computed, ref } from 'vue'
import index from '../data/sf100-history/index.json'

export interface QueryPoint {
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

interface SuiteSummary {
  count: number
  goose_total_s: number
  duck_total_s: number
  geomean_ratio: number
  goose_wins: number
  duck_wins: number
}

export interface RunDataset {
  date: string
  date_source?: 'measured' | 'commit'
  commit_date: string
  goose_revision: string
  goose_commit: string
  duckdb_version: string
  threads: number
  memory_gib: number
  pairs_per_query: number
  parity: { pairs: number; verified_pairs: number; spill_bytes: number; source: string }
  summary: {
    all: SuiteSummary & { goose_cpu_s: number; duck_cpu_s: number; rss_geomean_ratio: number }
    tpch: SuiteSummary
    tpcds: SuiteSummary
  }
  queries: QueryPoint[]
}

export type RunMeta = (typeof index.runs)[number]

const files = import.meta.glob<RunDataset>('../data/sf100-history/*.json', { eager: true, import: 'default' })

/** Runs in GooseDB commit order (oldest first); the last entry is the latest. */
export const runs: { meta: RunMeta; data: RunDataset }[] = index.runs.map((meta) => {
  const data = files[`../data/sf100-history/${meta.file}`]
  if (!data) throw new Error(`sf100-history/index.json lists ${meta.file}, but the file is missing`)
  return { meta, data }
})
if (runs.length === 0) throw new Error('sf100-history/index.json lists no runs')

export const latestRun = runs[runs.length - 1]

// A median ratio within 1% of parity is inside run-to-run noise.
const NEAR_TIE_RATIO = index.near_tie_ratio
export const isNearTie = (q: QueryPoint) => q.goose_faster && q.ratio >= NEAR_TIE_RATIO
export const isRssHigher = (q: QueryPoint) => q.goose_rss_gib > q.duck_rss_gib

/** Revision selected on the /benchmarks/ page; components without a picker use the latest run. */
export const selectedRevision = ref(latestRun.meta.revision)

export const selectedRun = computed(
  () => runs.find((r) => r.meta.revision === selectedRevision.value) ?? latestRun,
)

export const isLatestSelected = computed(() => selectedRun.value === latestRun)

export function selectRun(revision: string) {
  if (runs.some((r) => r.meta.revision === revision)) selectedRevision.value = revision
}

/** One query's result in every run (null where the run lacks it), in run order. */
export function queryHistory(id: string): (QueryPoint | null)[] {
  return runs.map((run) => run.data.queries.find((q) => q.id === id) ?? null)
}

/** Short x-axis label: revision and month-day. */
export function runLabel(meta: RunMeta): string {
  return `${meta.revision} · ${meta.date.slice(5)}`
}
