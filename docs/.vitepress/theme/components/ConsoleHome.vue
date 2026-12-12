<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, ref } from 'vue'
import BenchmarkChart from './BenchmarkChart.vue'
import BrandDrawing from './BrandDrawing.vue'
import { latestRun } from '../benchHistory'

const dataset = latestRun.data

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')

const installCmd = 'pip install pygoose'
const installState = ref<'idle' | 'ok' | 'err'>('idle')
let installTimer: ReturnType<typeof setTimeout> | undefined
async function copyInstall() {
  clearTimeout(installTimer)
  try {
    await navigator.clipboard.writeText(installCmd)
    installState.value = 'ok'
    installTimer = setTimeout(() => { installState.value = 'idle' }, 2200)
  } catch {
    installState.value = 'err'
  }
}

const examples = computed(() => [
  {
    label: 'Python',
    language: 'Python',
    code: `# pip install pygoose  (Python 3.10+, zero Python dependencies)
import pygoose

# Built-in sample catalog — runs in-process, no local files or server needed
pygoose.sql("CALL tpch(6)").show()
pygoose.sql(
    "SELECT side, COUNT(*) AS trades "
    "FROM sample.market.trades GROUP BY side"
).show()

# With local Parquet files (create ./events/*.parquet first):
# pygoose.sql("SELECT COUNT(*) FROM read_parquet('./events/*.parquet')").show()`,
  },
  {
    label: 'CLI',
    language: 'Shell',
    code: `# Built-in sample catalog — no files needed (see Installation guide to build goose)
goose "CALL tpch(6)"
goose "SELECT * FROM sample.market.trades LIMIT 5"

# With local Parquet and JSONL files:
goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*)
       FROM read_json('./logs/*.jsonl') GROUP BY 1"`,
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
    code: `# Starts a coordinator + stateless workers service (requires Docker & repo checkout)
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
          linkText: '缓存、落盘与查询限额 (EN) →',
        },
        {
          index: '02',
          title: '从笔记本到集群，是同一个引擎',
          body: '命令行 goose、Python pygoose，以及 goose serve 加无状态 goose worker 共用同一套算子与 SQL 语义；测试集同时覆盖进程内执行和跨 TCP 分布式执行。Worker 在查询之间不保留状态，集群可按负载扩容或缩到零。',
          link: '/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator 与无状态 Worker (EN) →',
        },
        {
          index: '03',
          title: '数据在哪，就在哪算',
          body: '直接读写 Parquet、Iceberg、CSV/TSV、JSON Lines 与 .goose 工作集，不强迫先导入也不要求常驻元数据守护进程。结果按 Apache Arrow 流式输出，PyArrow、Polars 与 pandas 可零拷贝衔接。',
          link: '/reference/formats/open-formats',
          linkText: '开放格式与表函数 (EN) →',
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

const archShortcuts = computed(() =>
  isZh.value
    ? [
        { label: 'SQL 前端 (EN)', href: '/architecture/sql' },
        { label: '优化器 (EN)', href: '/architecture/optimizer' },
        { label: '执行引擎 (EN)', href: '/architecture/execution' },
        { label: '内存与落盘 (EN)', href: '/architecture/memory' },
        { label: '分布式执行 (EN)', href: '/architecture/distributed' },
        { label: '存储与格式 (EN)', href: '/architecture/storage' },
      ]
    : [
        { label: 'SQL front end', href: '/architecture/sql' },
        { label: 'Optimizer', href: '/architecture/optimizer' },
        { label: 'Execution engine', href: '/architecture/execution' },
        { label: 'Memory & spill', href: '/architecture/memory' },
        { label: 'Distributed', href: '/architecture/distributed' },
        { label: 'Storage & formats', href: '/architecture/storage' },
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
    <!-- 1. Full-bleed engineering-grid hero + BrandDrawing focal silhouette -->
    <section class="hero-stage" aria-labelledby="home-heading">
      <div class="hero-grid-mask bg-engineering-grid" aria-hidden="true" />
      <div class="hero-inner">
        <div class="home-hero">
          <div class="hero-kicker font-tech-label">
            <span class="kicker-led" aria-hidden="true" />
            <span>{{ isZh ? 'GEESELABS / 开源 SQL 引擎' : 'GEESELABS / OPEN-SOURCE SQL ENGINE' }}</span>
          </div>
          <h1 id="home-heading" class="hero-headline font-display">
            Goose<span>DB</span>
          </h1>
          <p class="home-lead">{{
            isZh
              ? '直接用 SQL 查询 Parquet 和 Iceberg。\n从本地文件到分布式集群，都用同一个引擎。'
              : 'Run SQL directly on Parquet and Iceberg.\nUse one engine from your laptop to a cluster.'
          }}</p>
          <div class="home-actions">
            <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn-goosedb-primary">
              {{ isZh ? '快速上手' : 'Get Started' }} <span aria-hidden="true">→</span>
            </a>
            <a href="https://github.com/GeeseLabs/GooseDB" class="btn" target="_blank" rel="noopener noreferrer">
              GitHub <span aria-hidden="true">↗</span>
            </a>
          </div>

          <div class="pip-line">
            <span aria-hidden="true">$</span>
            <code>{{ installCmd }}</code>
            <button
              type="button"
              class="pip-copy-btn"
              :class="{ 'is-ok': installState === 'ok', 'is-err': installState === 'err' }"
              :aria-label="isZh ? `复制安装命令 ${installCmd}` : `Copy install command: ${installCmd}`"
              @click="copyInstall"
            >
              {{
                installState === 'ok'
                  ? (isZh ? '已复制' : 'Copied')
                  : installState === 'err'
                    ? (isZh ? '请手动复制' : 'Copy manually')
                    : (isZh ? '复制' : 'Copy')
              }}
            </button>
            <span class="sr-only" role="status" aria-live="polite">
              {{
                installState === 'ok'
                  ? (isZh ? '已复制 pip install pygoose' : 'Copied pip install pygoose')
                  : installState === 'err'
                    ? (isZh ? '复制失败，请手动选中命令复制' : 'Clipboard unavailable; select command to copy')
                    : ''
              }}
            </span>
          </div>
        </div>

        <div class="hero-focal">
          <BrandDrawing />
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
              ? 'Python 与 CLI 示例在进程内直接查询内置 sample 数据集，无需下载文件或启动服务；Cluster 示例使用 Docker Compose 启动本地协调与计算服务。'
              : 'Embedded Python and CLI examples query the built-in sample catalog in-process without files or a server; the Cluster tab launches a local coordinator and worker service.'
          }}
        </p>
        <a class="inline-link" :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">
          {{ isZh ? '安装与源码构建指南 →' : 'Installation & source build guide →' }}
        </a>
      </div>

      <div class="card example-card">
        <header class="card-hd">
          <div
            ref="tabs"
            class="tabs"
            role="tablist"
            :aria-label="isZh ? 'GooseDB 快速示例' : 'GooseDB quick examples'"
          >
            <button
              v-for="(example, index) in examples" :id="`docs-example-tab-${index}`" :key="example.label"
              type="button" class="tab-btn" :class="{ active: active === index }" role="tab"
              :aria-selected="active === index" :aria-controls="`docs-example-panel-${index}`"
              :tabindex="active === index ? 0 : -1" @click="selectExample(index)" @keydown="moveTab($event, index)"
            >{{ example.label }}</button>
          </div>
        </header>
        <div
          v-for="(example, index) in examples" v-show="active === index"
          :id="`docs-example-panel-${index}`" :key="example.label" class="example-panel"
          role="tabpanel" :aria-labelledby="`docs-example-tab-${index}`" tabindex="0"
        >
          <div class="example-bar">
            <span class="example-language">{{ example.language }}</span>
            <button
              class="btn btn-sm example-copy-btn"
              type="button"
              :aria-label="isZh ? `复制 ${example.label} 示例代码` : `Copy ${example.label} example code`"
              @click="copyExample"
            >
              {{ copyStatus || (isZh ? '复制' : 'Copy') }}
            </button>
          </div>
          <pre><code>{{ example.code }}</code></pre>
        </div>
        <span class="sr-only" role="status" aria-live="polite">{{ copyStatus }}</span>
      </div>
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
          <button
            class="btn btn-sm"
            type="button"
            :aria-label="isZh ? '复制基准测试复现命令' : 'Copy benchmark reproduction commands'"
            @click="copyRepro"
          >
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
          {{ isZh ? '阅读架构文档 (EN) →' : 'Read architecture →' }}
        </a>
      </div>

      <!-- Moved execution path overview diagram + architecture deep-dive shortcuts -->
      <div class="card exec-overview-card">
        <header class="card-hd">
          <span class="card-title">
            {{ isZh ? '执行路径总览：开放格式输入 → 同一套 Rust SQL 引擎 → 三种运行形态' : 'Execution path overview: open formats through one Rust SQL engine to three runtimes' }}
          </span>
          <span class="font-tech-label">{{ isZh ? '零核心层 I/O' : 'ZERO CORE I/O' }}</span>
        </header>
        <div class="exec-overview-body">
          <svg
            class="blueprint-svg exec-overview-svg"
            viewBox="0 0 720 228"
            role="img"
            :aria-label="
              isZh
                ? 'GooseDB 执行路径：Parquet、Iceberg、CSV/JSONL 与 .goose 经同一套 Rust SQL 引擎输出至嵌入式 pygoose、CLI 与无状态 Worker 集群'
                : 'GooseDB execution path from Parquet, Iceberg, CSV/JSONL, and .goose through one Rust SQL engine to embedded pygoose, CLI, and stateless cluster workers'
            "
          >
            <path d="M168 38 H216 L246 98 H266 M168 142 H222 L248 122 H266 M168 194 H216 L246 134 H266 M454 96 H488 L518 46 H548" class="bp-trace" />
            <path d="M168 90 H222 L248 110 H266 M454 114 H548 M454 132 H488 L518 182 H548" class="bp-trace-active" />
            <circle cx="168" cy="90" r="3" class="bp-dot-accent" />
            <circle cx="266" cy="110" r="3" class="bp-dot-accent" />
            <circle cx="454" cy="114" r="3" class="bp-dot-accent" />
            <circle cx="548" cy="114" r="3.5" class="bp-dot-accent" />
            <circle cx="548" cy="182" r="3.5" class="bp-dot-accent" />

            <rect x="18" y="20" width="150" height="36" rx="5" class="bp-box" />
            <text x="30" y="36" class="bp-tag">PARQUET</text><text x="30" y="49" class="bp-sub">Row-group prune</text>
            <rect x="18" y="72" width="150" height="36" rx="5" class="bp-box bp-box-active" />
            <text x="30" y="88" class="bp-tag bp-tag-accent">ICEBERG</text><text x="30" y="101" class="bp-sub">Snapshot scan</text>
            <rect x="18" y="124" width="150" height="36" rx="5" class="bp-box" />
            <text x="30" y="140" class="bp-tag">CSV / JSONL</text><text x="30" y="153" class="bp-sub">Streaming parse</text>
            <rect x="18" y="176" width="150" height="36" rx="5" class="bp-box" />
            <text x="30" y="192" class="bp-tag">.GOOSE</text><text x="30" y="205" class="bp-sub">Working-set scan</text>

            <rect x="266" y="54" width="188" height="120" rx="10" class="bp-core-chamber" />
            <path d="M266 68 V54 H280 M440 54 H454 V68 M266 160 V174 H280 M440 174 H454 V160" class="bp-core-corners" />
            <text x="360" y="92" text-anchor="middle" class="bp-core-title">GooseDB Core</text>
            <text x="360" y="114" text-anchor="middle" class="bp-sub">SQL · Optimizer · Morsels</text>
            <text x="360" y="134" text-anchor="middle" class="bp-sub">MemoryPool · Arrow ABI</text>
            <text x="360" y="156" text-anchor="middle" class="bp-core-caption">RUST · DETERMINISTIC CORE</text>

            <rect x="548" y="24" width="154" height="44" rx="5" class="bp-box" />
            <text x="560" y="42" class="bp-tag">CLI</text><text x="560" y="57" class="bp-sub">goose sql · REPL</text>
            <rect x="548" y="92" width="154" height="44" rx="5" class="bp-box bp-box-active" />
            <text x="560" y="110" class="bp-tag bp-tag-accent">EMBEDDED</text><text x="560" y="125" class="bp-sub">pygoose · Rust · C11</text>
            <rect x="548" y="160" width="154" height="44" rx="5" class="bp-box bp-box-active" />
            <text x="560" y="178" class="bp-tag bp-tag-accent">CLUSTER</text><text x="560" y="193" class="bp-sub">Stateless workers</text>
          </svg>
        </div>
        <nav class="arch-shortcuts" :aria-label="isZh ? '架构章节快捷入口' : 'Architecture topic shortcuts'">
          <span class="font-tech-label">{{ isZh ? '章节直达：' : 'TOPICS:' }}</span>
          <a v-for="s in archShortcuts" :key="s.href" :href="withBase(s.href)" class="arch-shortcut-link">
            {{ s.label }}
          </a>
        </nav>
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
          <a :href="withBase('/guide/embed/python')">{{ isZh ? 'Python (pygoose) (EN)' : 'Python (pygoose)' }}</a>
          <a :href="withBase('/guide/cluster/coordinator-and-workers')">{{ isZh ? '集群部署 (EN)' : 'Cluster & Workers' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '引擎与基准' : 'ENGINE & SPECS' }}</span>
          <a :href="withBase('/reference/')">{{ isZh ? '参考手册 (EN)' : 'Reference' }}</a>
          <a :href="withBase('/architecture/')">{{ isZh ? '架构 (EN)' : 'Architecture' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '实验室与社区' : 'PROJECT' }}</span>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a :href="withBase('/contributing/')">{{ isZh ? '参与贡献 (EN)' : 'Contributing' }}</a>
          <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
          <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')">RSS</a>
        </div>
      </nav>
    </footer>
  </div>
</template>
