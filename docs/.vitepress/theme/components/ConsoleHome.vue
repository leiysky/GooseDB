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

const installCmd = 'pip install pygoose'
const installCopyStatus = ref('')

async function copyInstall() {
  try {
    await navigator.clipboard.writeText(installCmd)
    installCopyStatus.value = isZh.value ? '已复制' : 'Copied'
  } catch {
    installCopyStatus.value = isZh.value ? '请手动选中复制' : 'Select text to copy'
  }
}

const examples = computed(() => [
  {
    label: 'CLI',
    language: 'Shell',
    code: `# Built-in TPC-H sample — no files needed
goose "CALL tpch(6)"

# Query Parquet & JSONL in place
goose "SELECT COUNT(*)
  FROM read_parquet('./events/*.parquet')"`,
  },
  {
    label: 'Python',
    language: 'Python',
    code: `import pygoose
pygoose.sql("CALL tpch(6)").show()

with pygoose.connect("app.goose") as db:
    df = db.sql(
      "SELECT * FROM read_parquet('./events/*.parquet')"
    ).to_polars()`,
  },
  {
    label: '.goose',
    language: 'Shell',
    code: `# Persist a local working set in one file
goose app.goose -c "CREATE TABLE daily_events AS
  SELECT id, NOW() AS ts FROM range(1000) AS t(id)"
goose app.goose "SELECT COUNT(*) FROM daily_events"`,
  },
  {
    label: 'Goosefile',
    language: 'Goosefile',
    code: `# Relative paths resolve from this Goosefile
use work
mount work goose "./app.goose"
mount raw  directory "./events" { read_only = true }`,
  },
])

const reproCode = `# 1. Install both engines (GooseDB + exact DuckDB baseline)
pip install duckdb==2.0.1 && cargo x tpchgen --sf 100 --out ./data/tpch-sf100

# 2. Run 3 alternating cold pairs (posix_fadvise + mincore, 0 spill, row parity)
taskset -c 0-30:2 python3 scripts/bench/paired_cold.py \\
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
    <!-- 1. Dense editorial hero + logo-style peeking goose + low-chrome quick-try -->
    <section class="home-hero" aria-labelledby="home-heading">
      <div class="hero-main">
        <div class="hero-goose-wrap" aria-hidden="true">
          <svg class="hero-goose" viewBox="0 0 260 200" focusable="false">
            <path
              fill="currentColor"
              fill-rule="evenodd"
              d="M 14 66 C 10 64.5 10 59.8 14 57 L 40 39.5 C 46 30 56 23.5 69 22.5 C 85.5 21.2 99 31.5 102 47 C 104.5 59.5 103 71 108 87 C 114.5 106 130 123 156 132 C 182 141 211 141 236 134 C 242 132.4 245.5 134 246 138 C 246.8 145 242 159 230 174 C 219 187 207 195 198 200 L 46 200 C 47.5 174 55 151 67 133 C 77.5 117 81 101 77.5 85 C 74 70.5 64.5 62.5 50 61.5 L 18 66.8 C 16 67 15 66.6 14 66 Z M 68.5 39.5 a 5.8 5.8 0 1 0 0.01 0 Z"
            />
          </svg>
        </div>

        <p class="hero-kicker">
          {{ isZh ? '开源分析型 SQL 引擎 · Rust · Apache-2.0 · v0.1' : 'Open-source SQL engine · Rust · Apache-2.0 · v0.1' }}
        </p>
        <h1 id="home-heading">GooseDB</h1>
        <p class="home-lead">
          {{
            isZh
              ? '原地查询 Parquet、Iceberg、CSV 与 JSON，支持嵌入、CLI 与集群。'
              : 'SQL on Parquet, Iceberg, CSV & JSON — embedded, CLI, or cluster.'
          }}
        </p>
        <div class="hero-install">
          <code><span>$</span> {{ installCmd }}</code>
          <button class="hero-copy" type="button" @click="copyInstall">
            {{ installCopyStatus || (isZh ? '复制' : 'Copy') }}
          </button>
        </div>
        <div class="home-actions">
          <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')" class="btn btn-run">
            {{ isZh ? '快速上手' : 'Quickstart' }} <span aria-hidden="true">→</span>
          </a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="btn btn-primary">
            {{ isZh ? '基准测试' : 'Benchmarks' }}
          </a>
        </div>
      </div>

      <aside class="hero-try" aria-labelledby="examples-heading">
        <div class="hero-try-bar">
          <h2 id="examples-heading" class="sr-only">
            {{ isZh ? '快速示例' : 'Quick examples' }}
          </h2>
          <div ref="tabs" class="hero-try-tabs" role="tablist" aria-label="GooseDB quick examples">
            <button
              v-for="(example, index) in examples"
              :id="`docs-example-tab-${index}`"
              :key="example.label"
              type="button"
              class="hero-try-tab"
              :class="{ active: active === index }"
              role="tab"
              :aria-selected="active === index"
              :aria-controls="`docs-example-panel-${index}`"
              :tabindex="active === index ? 0 : -1"
              @click="selectExample(index)"
              @keydown="moveTab($event, index)"
            >
              {{ example.label }}
            </button>
          </div>
          <button class="hero-copy" type="button" @click="copyExample">
            {{ copyStatus || (isZh ? '复制' : 'Copy') }}
          </button>
        </div>
        <div
          v-for="(example, index) in examples"
          v-show="active === index"
          :id="`docs-example-panel-${index}`"
          :key="example.label"
          class="hero-try-panel"
          role="tabpanel"
          :aria-labelledby="`docs-example-tab-${index}`"
          tabindex="0"
        >
          <pre><code>{{ example.code }}</code></pre>
        </div>
      </aside>
    </section>

    <!-- 2. Live SF100 benchmark chart (above the fold on desktop; ledge for the goose) -->
    <div class="home-bench">
      <BenchmarkChart :lang="lang" :show-table-link="true" :compact="true" />
    </div>

    <!-- 3. Reproduce -->
    <section id="reproduce" class="home-section" aria-labelledby="reproduce-heading">
      <div class="section-head">
        <div>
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
              <dd>16 physical cores (<code>taskset -c 0-30:2</code>) · 96 GiB · 0 swap</dd>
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

    <!-- 4. Design Philosophy (stability as philosophy + honest trade-offs) -->
    <section id="philosophy" class="home-section" aria-labelledby="philosophy-heading">
      <div class="section-head">
        <div>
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

      <div class="philosophy-grid">
        <article v-for="item in philosophies" :key="item.index" class="card philosophy-card">
          <span class="pillar-idx">{{ item.index }}</span>
          <h3>{{ item.title }}</h3>
          <p>{{ item.body }}</p>
          <a :href="withBase(item.link)" class="inline-link">{{ item.linkText }}</a>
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

    <!-- 5. Compact documentation jump strip -->
    <nav class="home-footer-nav" :aria-label="isZh ? '文档入口' : 'Documentation links'">
      <a :href="withBase(isZh ? '/zh/guide/quickstart' : '/guide/quickstart')">{{ isZh ? '快速上手' : 'Quickstart' }}</a>
      <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
      <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
      <a :href="withBase(isZh ? '/zh/guide/' : '/guide/')">{{ isZh ? '文档总览' : 'Documentation' }}</a>
      <a :href="withBase('/reference/')">{{ isZh ? '参考手册' : 'Reference' }}</a>
      <a :href="withBase('/architecture/')">{{ isZh ? '架构' : 'Architecture' }}</a>
      <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
      <a href="https://github.com/leiysky/GooseDB" target="_blank" rel="noopener noreferrer">GitHub</a>
    </nav>
  </div>
</template>
