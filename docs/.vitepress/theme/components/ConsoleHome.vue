<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import BenchmarkChart from './BenchmarkChart.vue'
import { latestRun } from '../benchHistory'

const dataset = latestRun.data

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')

const installModes = [
  { id: 'pypi', label: 'PyPI', cmd: 'pip install pygoose' },
  { id: 'cargo', label: 'Source', cmd: 'cargo build --locked --release -p goose-cli' },
] as const
const activeInstall = ref(0)
const installStatus = ref('')
async function copyInstall() {
  const mode = activeInstall.value
  try {
    await navigator.clipboard.writeText(installModes[mode].cmd)
    if (activeInstall.value === mode) installStatus.value = isZh.value ? '已复制' : 'Copied'
  } catch {
    if (activeInstall.value === mode) installStatus.value = isZh.value ? '请手动复制' : 'Copy manually'
  }
}

const examples = computed(() => [
  {
    label: 'CLI',
    language: 'Shell',
    code: `# Run built-in TPC-H sample data — no files needed
goose "CALL tpch(6)"

# Query Parquet and JSONL directly where they live
goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*)
       FROM read_json('./logs/*.jsonl') GROUP BY 1"`,
  },
  {
    label: 'Python',
    language: 'Python',
    code: `# pip install pygoose  (Python 3.10+, zero Python deps)
import pygoose

pygoose.sql("CALL tpch(6)").show()

with pygoose.connect("app.goose") as db:
    df = db.sql(
        "SELECT * FROM read_parquet('./events/*.parquet')"
    ).to_polars()`,
  },
  {
    label: '.goose',
    language: 'Shell',
    code: `# Persist a local working set in one append-only container
goose app.goose -c "CREATE TABLE daily_events AS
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
    label: 'Cluster',
    language: 'Shell',
    code: `# From the repository root, start a local cluster
# Open the Web Console at http://127.0.0.1:8080
docker compose -f deploy/compose.yaml up --build`,
  },
])

const reproCode = `# 1. Install both engines (GooseDB + exact DuckDB baseline)
pip install duckdb==2.0.1 && cargo x tpchgen --sf 100 --out ./data/tpch-sf100

# 2. Run 3 alternating cold pairs (posix_fadvise + mincore, 0 spill, row parity)
python3 scripts/bench/paired_cold.py \\
  --parquet-dir ./data/tpch-sf100 --queries ./queries.json \\
  --threads 16 --memory-gib 96 --pairs 3 --duckdb-version 2.0.1 \\
  --out ./sf100-paired.json

# 3. Add the run to the site history (chart above shows the latest)
python3 scripts/bench/export_site_json.py \\
  --input ./sf100-paired.json --date ${dataset.date}`

const philosophies = computed(() =>
  isZh.value
    ? [
        {
          index: '01',
          title: '有预算，才可预期',
          body: '稳定性首先是一种架构约束：每条查询都可以设定内存上限、扫描字节预算和截止时间。连接、排序和聚合超出内存上限时优先落盘继续执行，或返回明确的结构化错误，而不是把宿主机拖垮或挤占相邻租户。',
          link: '/guide/caching-and-spill',
          linkText: '缓存、落盘与查询限额 →',
        },
        {
          index: '02',
          title: '从笔记本到集群，是同一个引擎',
          body: '命令行 goose、Python pygoose，以及 goose serve 加无状态 goose worker 共用同一套算子与 SQL 语义；测试集同时覆盖进程内执行和跨 TCP 分布式执行。Worker 在查询之间不保留状态，集群可按负载扩容或缩到零。',
          link: '/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator 与无状态 Worker →',
        },
        {
          index: '03',
          title: '数据在哪，就在哪算',
          body: '直接读写 Parquet、Iceberg、CSV/TSV、JSON Lines 与 .goose 工作集，不强迫先导入也不要求常驻元数据守护进程。结果按 Apache Arrow 流式输出，PyArrow、Polars 与 pandas 可零拷贝衔接。',
          link: '/reference/formats/open-formats',
          linkText: '开放格式与表函数 →',
        },
      ]
    : [
        {
          index: '01',
          title: 'Predictable under budgets',
          body: 'Stability is an execution contract: every query can carry an explicit memory cap, scan-byte budget, and deadline. When a join, sort, or aggregation outgrows memory, it spills to disk or fails with a typed error instead of crashing the host or starving neighbors.',
          link: '/guide/caching-and-spill',
          linkText: 'Memory budgets & external spill →',
        },
        {
          index: '02',
          title: 'One engine from laptop to cluster',
          body: 'The CLI, pygoose, and goose serve + stateless goose worker share the same operators, optimizer, and SQL rules — verified in-process and over TCP by the same SQL suite. Workers hold no state between queries and scale to zero when idle.',
          link: '/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator & stateless workers →',
        },
        {
          index: '03',
          title: 'Direct on open formats',
          body: 'Read and write Parquet, Iceberg, CSV/TSV, JSON Lines, and .goose working sets in place without a mandatory ingest pipeline or catalog daemon. Results stream out as Apache Arrow for pyarrow, Polars, and pandas.',
          link: '/reference/formats/open-formats',
          linkText: 'Open formats & storage →',
        },
      ],
)

const tradeoffs = computed(() =>
  isZh.value
    ? [
        {
          term: '仍在 0.1 阶段',
          detail: '.goose 文件格式与网络协议目前为第 1 版，1.0 前可能调整；Worker 协议变更时 coordinator 与 worker 需同步升级。',
        },
        {
          term: '分析型，非事务库',
          detail: '不支持行级 UPDATE / DELETE / MERGE 与 BEGIN/COMMIT；更新数据通过 INSERT OVERWRITE 或 CREATE OR REPLACE TABLE 重写表或分区。',
        },
        {
          term: '部分常见 SQL 暂未覆盖',
          detail: '尚无 CREATE VIEW、CREATE SCHEMA、ALTER TABLE、TRUNCATE、递归 CTE 与 TIME 类型；时间戳统一存 UTC 微秒，Decimal 最高 38 位。',
        },
        {
          term: '格式与协议边界',
          detail: '聚焦 Parquet、Iceberg、CSV/TSV、JSONL 与 .goose；暂不支持 Delta Lake、ORC、Avro，也没有 PostgreSQL 协议、JDBC 或 ODBC。',
        },
        {
          term: '.goose 为只追加工作集',
          detail: '定位是本地工作集而非高频原地修改数据库；覆盖写后运行 OPTIMIZE 回收空间。',
        },
        {
          term: '平台与集群状态',
          detail: '预编译包覆盖 Linux x86-64/arm64（glibc ≥ 2.28）与 Apple Silicon macOS 14+；Coordinator 作业历史常驻内存，当前公开基准仅覆盖单机。',
        },
      ]
    : [
        {
          term: 'Pre-1.0 (v0.1)',
          detail: 'The .goose container format and worker wire protocol are at v1 and may change before 1.0. Coordinators and workers upgrade together on protocol changes.',
        },
        {
          term: 'Analytical, not OLTP',
          detail: 'No row-level UPDATE, DELETE, MERGE, or multi-statement transactions. Replace tables or partitions with INSERT OVERWRITE or CREATE OR REPLACE TABLE.',
        },
        {
          term: 'Missing SQL features',
          detail: 'No CREATE VIEW, CREATE SCHEMA, ALTER TABLE, TRUNCATE, recursive CTEs, or TIME type. Timestamps store UTC microseconds; DECIMAL supports up to 38 digits.',
        },
        {
          term: 'Focused formats & clients',
          detail: 'Reads/writes Parquet, Iceberg, CSV/TSV, JSONL, and .goose. No Delta Lake, ORC, Avro, PostgreSQL wire protocol, JDBC, or ODBC — connect via HTTP, Python, TS, or Go.',
        },
        {
          term: 'Append-only .goose files',
          detail: 'Built as a working set, not an in-place mutable store. Run OPTIMIZE after overwrites to reclaim space.',
        },
        {
          term: 'Platforms & cluster scope',
          detail: 'Prebuilt releases target Linux x86-64/arm64 (glibc 2.28+) and macOS 14+ Apple silicon. Coordinator job history is in-memory; published benchmarks are single-machine only.',
        },
      ],
)

const active = ref(0)
const tabs = ref<HTMLElement>()
const selected = computed(() => examples.value[active.value])
const copyStatus = ref('')
const reproCopyStatus = ref('')

function selectExample(index: number) {
  active.value = index
  copyStatus.value = ''
}

function moveTab(event: KeyboardEvent, index: number) {
  const n = examples.value.length
  const targets: Record<string, number> = {
    ArrowLeft: (index + n - 1) % n,
    ArrowRight: (index + 1) % n,
    Home: 0,
    End: n - 1,
  }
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
    if (active.value === index) copyStatus.value = isZh.value ? '已复制' : 'Copied'
  } catch {
    if (active.value === index) copyStatus.value = isZh.value ? '请手动选中复制' : 'Select text to copy'
  }
}

async function copyRepro() {
  try {
    await navigator.clipboard.writeText(reproCode)
    reproCopyStatus.value = isZh.value ? '已复制' : 'Copied'
  } catch {
    reproCopyStatus.value = isZh.value ? '请手动选中复制' : 'Select text to copy'
  }
}
</script>

<template>
  <div class="console-home">
    <!-- 1. Full-bleed engineering-grid hero + large GooseDB blueprint focal point -->
    <section class="hero-stage" aria-labelledby="home-heading">
      <div class="hero-grid-mask bg-engineering-grid" aria-hidden="true" />
      <div class="hero-inner">
        <div class="home-hero">
          <div class="hero-kicker font-tech-label">
            <span class="kicker-led" aria-hidden="true" />
            <span>{{ isZh ? 'GEESELABS // 开源分析型 SQL 引擎' : 'GEESELABS // OPEN-SOURCE ANALYTICAL SQL' }}</span>
          </div>
          <h1 id="home-heading" class="hero-headline font-display">
            Goose<span>DB</span>
          </h1>
          <p class="home-lead">
            {{
              isZh
                ? '用 SQL 直接查询 Parquet、Iceberg、CSV、JSONL 和 .goose 文件。嵌入应用、运行命令或部署集群，都用同一个 Rust 引擎。'
                : 'Query Parquet, Iceberg, CSV, JSONL, and .goose files in place. Run the same Rust SQL engine in your app, from the command line, or across a cluster.'
            }}
          </p>
          <div class="home-actions">
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary">
              {{ isZh ? '快速上手' : 'Get Started' }} <span aria-hidden="true">→</span>
            </a>
            <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="btn hero-benchmark">
              {{ isZh ? 'SF100 基准测试' : 'SF100 Benchmarks' }}
            </a>
            <a href="https://github.com/leiysky/GooseDB" class="btn" target="_blank" rel="noopener noreferrer">
              GitHub <span aria-hidden="true">↗</span>
            </a>
          </div>

          <div class="hero-cli-bar" role="region" :aria-label="isZh ? '安装命令' : 'Install command'">
            <div class="cli-modes" role="group" :aria-label="isZh ? '安装方式' : 'Install method'">
              <button
                v-for="(m, idx) in installModes" :key="m.id" type="button"
                class="cli-mode-btn" :class="{ active: activeInstall === idx }" :aria-pressed="activeInstall === idx"
                @click="activeInstall = idx; installStatus = ''"
              >{{ isZh && m.id === 'cargo' ? '源码' : m.label }}</button>
            </div>
            <div class="cli-cmd-wrap">
              <span class="cli-prompt" aria-hidden="true">$</span>
              <code class="cli-cmd">{{ installModes[activeInstall].cmd }}</code>
              <button type="button" class="cli-copy-btn" aria-live="polite" @click="copyInstall">
                {{ installStatus || (isZh ? '复制' : 'Copy') }}
              </button>
            </div>
          </div>
        </div>

        <div class="hero-focal" aria-hidden="true">
            <div class="blueprint-canvas">
              <svg class="blueprint-svg" viewBox="0 0 520 340" fill="none" xmlns="http://www.w3.org/2000/svg">
                <circle cx="260" cy="164" r="126" class="bp-ring-outer" />
                <circle cx="260" cy="164" r="94" class="bp-ring-inner" />
                <line x1="260" y1="18" x2="260" y2="310" class="bp-axis" />
                <line x1="24" y1="164" x2="496" y2="164" class="bp-axis" />
                <path d="M18 26 V18 H26 M494 18 H502 V26 M18 302 V310 H26 M494 310 H502 V302" class="bp-reticle" />
                <path d="M118 72 H158 L182 136 H196 M118 196 H164 L184 174 H196 M118 256 H158 L182 192 H196 M324 142 H346 L368 88 H398" class="bp-trace" />
                <path d="M118 132 H164 L184 154 H196 M324 164 H398 M324 186 H346 L368 240 H398" class="bp-trace-active" />
                <circle cx="118" cy="132" r="3" class="bp-dot-accent" />
                <circle cx="196" cy="154" r="3" class="bp-dot-accent" />
                <circle cx="324" cy="164" r="3" class="bp-dot-accent" />
                <circle cx="398" cy="164" r="3.5" class="bp-dot-accent" />
                <circle cx="398" cy="240" r="3.5" class="bp-dot-accent" />
                <rect x="20" y="54" width="98" height="36" rx="5" class="bp-box" />
                <text x="30" y="70" class="bp-tag">PARQUET</text><text x="30" y="83" class="bp-sub">Row-group prune</text>
                <rect x="20" y="114" width="98" height="36" rx="5" class="bp-box bp-box-active" />
                <text x="30" y="130" class="bp-tag bp-tag-accent">ICEBERG</text><text x="30" y="143" class="bp-sub">Snapshot scan</text>
                <rect x="20" y="178" width="98" height="36" rx="5" class="bp-box" />
                <text x="30" y="194" class="bp-tag">CSV/JSONL</text><text x="30" y="207" class="bp-sub">Streaming parse</text>
                <rect x="20" y="238" width="98" height="36" rx="5" class="bp-box" />
                <text x="30" y="254" class="bp-tag">.GOOSE</text><text x="30" y="267" class="bp-sub">File scan</text>
                <rect x="196" y="100" width="128" height="128" rx="12" class="bp-core-chamber" />
                <path d="M196 116 V100 H212 M308 100 H324 V116 M196 212 V228 H212 M308 228 H324 V212" class="bp-core-corners" />
                <text x="260" y="216" text-anchor="middle" class="bp-core-caption">GooseDB</text>
                <rect x="398" y="66" width="104" height="44" rx="5" class="bp-box" />
                <text x="408" y="84" class="bp-tag">CLI</text><text x="408" y="99" class="bp-sub">goose sql</text>
                <rect x="398" y="142" width="104" height="44" rx="5" class="bp-box bp-box-active" />
                <text x="408" y="160" class="bp-tag bp-tag-accent">EMBEDDED</text><text x="408" y="175" class="bp-sub">pygoose</text>
                <rect x="398" y="218" width="104" height="44" rx="5" class="bp-box bp-box-active" />
                <text x="408" y="236" class="bp-tag bp-tag-accent">CLUSTER</text><text x="408" y="251" class="bp-sub">Workers</text>
              </svg>
              <div class="bp-core-mark">
                <img :src="withBase('/goose-logo-dark.svg')" class="dark-only" width="74" height="74" alt="" />
                <img :src="withBase('/goose-logo.svg')" class="light-only" width="74" height="74" alt="" />
              </div>
            </div>
        </div>
      </div>
    </section>

    <!-- 2. Interactive Quickstart Workbench -->
    <section class="home-section workbench-grid" aria-labelledby="examples-heading">
      <div class="workbench-intro">
        <span class="section-kicker font-tech-label">{{ isZh ? '// 快速上手' : '// QUICKSTART' }}</span>
        <h2 id="examples-heading">{{ isZh ? '运行第一条查询' : 'Run your first query' }}</h2>
        <p class="section-desc">
          {{
            isZh
              ? '用命令行或 Python 查询内置示例数据，无需下载数据集或启动服务。'
              : 'Use the built-in sample data to try SQL from the CLI or Python. You can run it locally without starting a server.'
          }}
        </p>
        <a class="inline-link" :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">
          {{ isZh ? '查看安装指南 →' : 'Installation guide →' }}
        </a>
      </div>

      <section class="card example-card" aria-labelledby="examples-heading">
        <header class="card-hd">
          <div ref="tabs" class="tabs" role="tablist" aria-label="GooseDB quick examples">
            <button
              v-for="(example, index) in examples" :id="`docs-example-tab-${index}`" :key="example.label"
              type="button" class="tab-btn" :class="{ active: active === index }" role="tab"
              :aria-selected="active === index" :aria-controls="`docs-example-panel-${index}`"
              :tabindex="active === index ? 0 : -1" @click="selectExample(index)" @keydown="moveTab($event, index)"
            >{{ example.label }}</button>
          </div>
          <button class="btn btn-sm" type="button" @click="copyExample">
            {{ copyStatus || (isZh ? '复制' : 'Copy') }}
          </button>
        </header>
        <div
          v-for="(example, index) in examples" v-show="active === index"
          :id="`docs-example-panel-${index}`" :key="example.label" class="example-panel"
          role="tabpanel" :aria-labelledby="`docs-example-tab-${index}`" tabindex="0"
        >
          <span class="example-language">{{ example.language }}</span>
          <pre><code>{{ example.code }}</code></pre>
        </div>
      </section>
    </section>

    <!-- 2. Benchmark chart (121q SF100) -->
    <div class="home-section">
      <BenchmarkChart :lang="lang" :show-table-link="true" />
    </div>

    <!-- 3. Reproduce -->
    <section id="reproduce" class="home-section" aria-labelledby="reproduce-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">{{ isZh ? '// 基准测试' : '// BENCHMARKS' }}</span>
          <h2 id="reproduce-heading">{{ isZh ? '复现基准测试' : 'Reproduce' }}</h2>
          <p class="section-desc">
            {{
              isZh
                ? '无需外部服务：一条命令生成本地 Parquet 数据，一条命令跑可重复的基准套件或固定查询清单。'
                : 'No external services required. Generate local Parquet data and run the built-in suite or any pinned query manifest from source.'
            }}
          </p>
        </div>
        <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')" class="inline-link">
          {{ isZh ? '完整复现指南与环境说明 →' : 'Full reproduce guide & protocol →' }}
        </a>
      </div>

      <div class="card repro-card">
        <header class="card-hd">
          <span class="card-title">scripts/bench/paired_cold.py &amp;&amp; export_site_json.py</span>
          <button class="btn btn-sm" type="button" @click="copyRepro">
            {{ reproCopyStatus || (isZh ? '复制' : 'Copy') }}
          </button>
        </header>
        <div class="repro-body">
          <pre class="repro-code"><code>{{ reproCode }}</code></pre>
          <dl class="repro-facts">
            <div>
              <dt>{{ isZh ? '数据与引擎' : 'Dataset & engines' }}</dt>
              <dd>SF100 Zstd Parquet · <code>pygoose</code> vs <code>duckdb==2.0.1</code></dd>
            </div>
            <div>
              <dt>{{ isZh ? '硬件与隔离' : 'Machine & isolation' }}</dt>
              <dd>AWS <code>i8g.4xlarge</code> (Graviton4, 16 physical cores · 128 GiB RAM · Nitro Gen3 NVMe) · 96 GiB cap · 0 swap</dd>
            </div>
            <div>
              <dt>{{ isZh ? '冷启动配对' : 'Cold paired protocol' }}</dt>
              <dd><code>posix_fadvise</code> + <code>mincore == 0</code> · 3 alternating pairs · 0 spill</dd>
            </div>
            <div>
              <dt>{{ isZh ? '图表数据锚点' : 'Chart snapshot' }}</dt>
              <dd>GooseDB <code>{{ dataset.goose_revision }}</code> vs DuckDB <code>{{ dataset.duckdb_version }}</code> ({{ dataset.date }})</dd>
            </div>
          </dl>
        </div>
      </div>
    </section>

    <!-- 4. Architecture Bento & Design Philosophy -->
    <section id="philosophy" class="home-section" aria-labelledby="philosophy-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">{{ isZh ? '// 引擎架构与设计哲学' : '// ENGINE ARCHITECTURE' }}</span>
          <h2 id="philosophy-heading">{{ isZh ? '设计哲学' : 'Design philosophy' }}</h2>
          <p class="section-desc">
            {{
              isZh
                ? '把资源边界、单机与集群同构、开放格式直读作为硬约束，而不是事后补丁。'
                : 'Bounded execution, one engine from embedded to cluster, and direct open-format I/O — with explicit trade-offs.'
            }}
          </p>
        </div>
        <a :href="withBase('/architecture/')" class="inline-link">
          {{ isZh ? '阅读架构文档 →' : 'Read architecture →' }}
        </a>
      </div>

      <div class="arch-bento">
        <article
          v-for="(item, idx) in philosophies"
          :key="item.index"
          class="card philosophy-card"
          :class="{ 'bento-card-wide': idx === 2 }"
        >
          <div class="bento-copy">
            <span class="pillar-idx font-tech-label">{{ item.index }} // {{ idx === 0 ? 'MEMORY & SPILL' : idx === 1 ? 'WORKERS' : 'OPEN FORMATS & ARROW' }}</span>
            <h3>{{ item.title }}</h3>
            <p>{{ item.body }}</p>
            <a :href="withBase(item.link)" class="inline-link">{{ item.linkText }}</a>
          </div>

          <svg v-if="idx === 0" class="bento-diagram" viewBox="0 0 360 82" fill="none" aria-hidden="true">
            <rect x="6" y="18" width="92" height="44" rx="5" class="bd-box" />
            <text x="16" y="37" class="bd-title">GooseFrame</text><text x="16" y="51" class="bd-sub">Columns</text>
            <path d="M98 40 H132 M234 30 H268" class="bd-line-accent" />
            <path d="M234 52 H252 V64 H268" class="bd-line-dashed" />
            <rect x="132" y="18" width="102" height="44" rx="5" class="bd-box bd-box-accent" />
            <text x="142" y="37" class="bd-title bd-accent">MemoryPool</text><text x="142" y="51" class="bd-sub">Reservation</text>
            <rect x="268" y="12" width="86" height="26" rx="4" class="bd-box" /><text x="278" y="29" class="bd-title">In-Memory</text>
            <rect x="268" y="48" width="86" height="26" rx="4" class="bd-box" /><text x="278" y="65" class="bd-sub">Disk spill</text>
          </svg>
          <svg v-else-if="idx === 1" class="bento-diagram" viewBox="0 0 400 108" fill="none" aria-hidden="true">
            <rect x="6" y="32" width="92" height="44" rx="5" class="bd-box" />
            <text x="16" y="51" class="bd-title">SQL + Plan</text><text x="16" y="65" class="bd-sub">Operators</text>
            <path d="M98 54 H134 M244 44 H274 L294 22 H308 M244 54 H308 M244 64 H274 L294 86 H308" class="bd-line-accent" />
            <rect x="134" y="32" width="110" height="44" rx="5" class="bd-box bd-box-accent" />
            <text x="144" y="51" class="bd-title bd-accent">Coordinator</text><text x="144" y="65" class="bd-sub">goose serve</text>
            <rect x="308" y="8" width="86" height="26" rx="4" class="bd-box" /><text x="318" y="25" class="bd-sub">Worker 01</text>
            <rect x="308" y="41" width="86" height="26" rx="4" class="bd-box bd-box-accent" /><text x="318" y="58" class="bd-title bd-accent">Worker 02</text>
            <rect x="308" y="74" width="86" height="26" rx="4" class="bd-box" /><text x="318" y="91" class="bd-sub">Worker 03</text>
          </svg>
          <svg v-else class="bento-diagram" viewBox="0 0 360 82" fill="none" aria-hidden="true">
            <rect x="6" y="12" width="96" height="26" rx="4" class="bd-box" /><text x="16" y="29" class="bd-sub">Parquet / CSV</text>
            <rect x="6" y="44" width="96" height="26" rx="4" class="bd-box" /><text x="16" y="61" class="bd-sub">JSONL / .goose</text>
            <path d="M102 25 H118 L132 40 M102 57 H118 L132 40 M234 40 H264" class="bd-line-accent" />
            <rect x="132" y="18" width="102" height="44" rx="5" class="bd-box bd-box-accent" />
            <text x="142" y="37" class="bd-title bd-accent">File scan</text><text x="142" y="51" class="bd-sub">Prune &amp; cache</text>
            <rect x="264" y="18" width="90" height="44" rx="5" class="bd-box" />
            <text x="274" y="37" class="bd-title">Arrow ABI</text><text x="274" y="51" class="bd-sub">RecordBatch</text>
          </svg>
        </article>
      </div>

      <div class="card tradeoffs-card" aria-labelledby="tradeoffs-heading">
        <header class="card-hd">
          <h3 id="tradeoffs-heading" class="card-title">
            {{ isZh ? '取舍：目前不适合什么场景' : 'Trade-offs: when not to use GooseDB' }}
          </h3>
          <span class="tradeoff-note">
            {{ isZh ? '生产依赖前请核对' : 'Check before relying on v0.1' }}
          </span>
        </header>
        <dl class="tradeoffs-grid">
          <div v-for="t in tradeoffs" :key="t.term" class="tradeoff-item">
            <dt>{{ t.term }}</dt>
            <dd>{{ t.detail }}</dd>
          </div>
        </dl>
      </div>
    </section>

    <!-- 5. GeeseLabs V-Formation Organization Attribution & Site Footer -->
    <footer class="geeselabs-footer" :aria-label="isZh ? '站点页脚' : 'Site footer'">
      <div class="geeselabs-org-panel">
        <div class="geeselabs-lockups">
          <img :src="withBase('/brand/goosedb-lockup-dark.svg')" class="footer-lockup dark-only" height="32" alt="GooseDB by GeeseLabs" />
          <img :src="withBase('/lockup-horizontal.svg')" class="footer-lockup light-only" height="32" alt="GooseDB by GeeseLabs" />
        </div>
        <div class="geeselabs-formation">
          <img :src="withBase('/brand/geeselabs-v-formation-dark.svg')" class="dark-only" width="60" height="42" alt="" />
          <img :src="withBase('/brand/geeselabs-v-formation-light.svg')" class="light-only" width="60" height="42" alt="" />
          <span class="font-tech-label">{{ isZh ? '由 GeeseLabs 构建' : 'Built by GeeseLabs' }} · Apache-2.0</span>
        </div>
      </div>

      <nav class="footer-columns" :aria-label="isZh ? '文档入口' : 'Documentation links'">
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '开始使用' : 'GET STARTED' }}</span>
          <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
          <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')">{{ isZh ? '文档总览' : 'Documentation' }}</a>
          <a :href="withBase('/guide/embed/python')">Python (pygoose)</a>
          <a :href="withBase('/guide/cluster/coordinator-and-workers')">{{ isZh ? '集群部署' : 'Cluster & Workers' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '引擎与基准' : 'ENGINE & SPECS' }}</span>
          <a :href="withBase('/reference/')">{{ isZh ? '参考手册' : 'Reference' }}</a>
          <a :href="withBase('/architecture/')">{{ isZh ? '架构' : 'Architecture' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '实验室与社区' : 'PROJECT' }}</span>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a :href="withBase('/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
          <a href="https://github.com/leiysky/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
          <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')">RSS</a>
        </div>
      </nav>
    </footer>
  </div>
</template>
