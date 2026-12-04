<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'

const examples = [
  {
    label: 'Local Files',
    language: 'Shell',
    code: `goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*)
       FROM read_json('./logs/*.jsonl') GROUP BY 1"`,
  },
  {
    label: '.goose Working Set',
    language: 'Shell',
    code: `goose app.goose -c "CREATE TABLE daily_events AS
  SELECT id, NOW() AS ts FROM range(1000) AS t(id)"
goose app.goose "SELECT COUNT(*) FROM daily_events"`,
  },
  {
    label: 'Goosefile',
    language: 'Goosefile',
    code: `# Relative paths resolve against this Goosefile's directory
use work
mount work goose "./app.goose"
mount raw  directory "./events" { read_only = true }`,
  },
  {
    label: 'Python',
    language: 'Python',
    code: `import pygoose

with pygoose.connect() as db:
    db.sql(
        "SELECT r_name FROM sample.tpch.region WHERE r_regionkey < $k ORDER BY 1",
        params={"k": 3},
    ).show()`,
  },
  {
    label: 'Sample TPC-H',
    language: 'Shell',
    code: 'goose "CALL tpch(6)"',
  },
]

const facts = [
  { label: '01 · Lighter', value: '0 deps', detail: 'Single binary & zero-dep Python; zero knobs' },
  { label: '02 · Faster', value: '~5 ms', detail: 'Cold start, SIMD vectors, CBO & Arrow C Streams' },
  { label: '03 · Stronger', value: '0..N scale', detail: 'Scoped auth, memory budgets & stateless workers' },
]

const sections = [
  { title: 'Guide', detail: 'Run local queries, configure Goosefile workspaces, and explore built-in sample datasets.', link: '/guide/overview' },
  { title: 'SQL', detail: 'Look up types, analytical SQL queries, DDL, DML, and OPTIMIZE.', link: '/sql/data-types' },
  { title: 'Storage', detail: 'Use .goose containers, open formats, object caching, and external spill.', link: '/storage/goose-format' },
  { title: 'Embed', detail: 'Embed via Python, C11 ABI, Rust, or TypeScript and Go clients.', link: '/embed/python' },
  { title: 'Cluster', detail: 'Scale stateless coordinators and workers with scoped auth and HTTP APIs.', link: '/cluster/coordinator-and-workers' },
  { title: 'Architecture', detail: 'Inspect crate boundaries, execution pipelines, and quality gates.', link: '/architecture/overview' },
]

const active = ref(0)
const tabs = ref<HTMLElement>()
const selected = computed(() => examples[active.value])
const copyStatus = ref('')

function selectExample(index: number) {
  active.value = index
  copyStatus.value = ''
}

function moveTab(event: KeyboardEvent, index: number) {
  const n = examples.length
  const targets: Record<string, number> = { ArrowLeft: (index + n - 1) % n, ArrowRight: (index + 1) % n, Home: 0, End: n - 1 }
  const next = targets[event.key]
  if (next === undefined) return
  event.preventDefault()
  selectExample(next)
  tabs.value?.querySelector<HTMLButtonElement>(`#docs-example-tab-${next}`)?.focus()
}

async function copyExample() {
  const index = active.value
  try {
    await navigator.clipboard.writeText(selected.value.code)
    if (active.value === index) copyStatus.value = 'Copied to clipboard'
  } catch {
    if (active.value === index) copyStatus.value = 'Select the example text to copy it'
  }
}
</script>

<template>
  <div class="console-home">
    <div class="home-intro">
      <section class="home-hero" aria-labelledby="home-heading">
        <div class="home-badges">
          <span class="pill accent">Open-data SQL engine</span>
          <span class="pill">CLI · Python · Cluster</span>
        </div>
        <h1 id="home-heading">Lighter. <br />Faster. <br />Stronger.</h1>
        <p>Query Parquet, JSONL, CSV, Iceberg, and .goose files from one zero-dependency binary or Python package, with bounded multi-tenant isolation and stateless worker scale-out.</p>
        <div class="home-actions">
          <a :href="withBase('/guide/quickstart')" class="btn btn-run">Quickstart <span aria-hidden="true">→</span></a>
          <a :href="withBase('/guide/workspace-dsl')" class="btn btn-primary">Workspace DSL</a>
          <a :href="withBase('/embed/python')" class="btn">Python</a>
        </div>
      </section>

      <section class="card example-card" aria-labelledby="examples-heading">
        <header class="card-hd">
          <h2 id="examples-heading" class="card-title">Examples</h2>
          <button class="btn btn-sm" type="button" @click="copyExample">Copy</button>
        </header>
        <div ref="tabs" class="tabs" role="tablist" aria-label="Goose examples">
          <button
            v-for="(example, index) in examples" :id="`docs-example-tab-${index}`" :key="example.label"
            type="button" class="tab-btn" :class="{ active: active === index }" role="tab"
            :aria-selected="active === index" :aria-controls="`docs-example-panel-${index}`"
            :tabindex="active === index ? 0 : -1" @click="selectExample(index)" @keydown="moveTab($event, index)"
          >{{ example.label }}</button>
        </div>
        <div
          v-for="(example, index) in examples" v-show="active === index" :id="`docs-example-panel-${index}`"
          :key="example.label" class="example-panel" role="tabpanel"
          :aria-labelledby="`docs-example-tab-${index}`" tabindex="0"
        >
          <span class="example-language">{{ example.language }}</span>
          <pre><code>{{ example.code }}</code></pre>
        </div>
        <p class="example-status" role="status">{{ copyStatus }}</p>
      </section>
    </div>

    <dl class="kpi-grid" aria-label="Goose pillars">
      <div v-for="fact in facts" :key="fact.label" class="kpi-card">
        <dt class="kpi-label">{{ fact.label }}</dt>
        <dd class="kpi-val">{{ fact.value }}</dd>
        <dd class="kpi-sub">{{ fact.detail }}</dd>
      </div>
    </dl>

    <section class="home-section" aria-labelledby="section-heading">
      <h2 id="section-heading">Explore the docs</h2>
      <div class="section-grid">
        <a v-for="section in sections" :key="section.link" :href="withBase(section.link)" class="card section-card">
          <h3>{{ section.title }} <span aria-hidden="true">→</span></h3>
          <p>{{ section.detail }}</p>
        </a>
      </div>
    </section>
  </div>
</template>
