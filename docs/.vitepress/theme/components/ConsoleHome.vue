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

const heroStages = computed(() =>
  isZh.value
    ? [
        { tier: '一只鹅 · 笔记本', meta: 'pygoose / CLI 进程内', accent: false },
        { tier: '单机深水区', meta: '内存预算与 NVMe 落盘', accent: false },
        { tier: '一群鹅 · 云端雁阵', meta: '无状态弹性 Worker 集群', accent: true },
      ]
    : [
        { tier: 'ONE GOOSE · LAPTOP', meta: 'pygoose / CLI in-process', accent: false },
        { tier: 'BOUNDED NVME', meta: 'memory cap & disk spill', accent: false },
        { tier: 'A FLOCK · CLOUD SCALE', meta: 'stateless workers', accent: true },
      ],
)

const examples = computed(() => [
  {
    label: 'Laptop (Python)',
    language: 'Python',
    code: `# pip install pygoose  (Python 3.10+, zero Python dependencies)
import pygoose

# Query built-in sample data & write local Parquet — no server needed
pygoose.sql(
    "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'"
)
df = pygoose.sql(
    "SELECT o_orderpriority, COUNT(*) AS orders "
    "FROM './orders.parquet' GROUP BY 1 ORDER BY 1"
).to_arrow()`,
  },
  {
    label: 'Cloud Scale (Python)',
    language: 'Python',
    code: `import os, pygoose

# Point the same Python API at a remote coordinator + stateless workers
cluster = pygoose.connect(
    "http://127.0.0.1:8080", token=os.environ["GOOSE_TOKEN"]
)
arrow_tbl = cluster.query(
    "SELECT o_orderpriority, COUNT(*) AS orders "
    "FROM lake.sales.orders GROUP BY 1 ORDER BY 1"
).to_arrow()`,
  },
  {
    label: 'CLI',
    language: 'Shell',
    code: `# In-process on your laptop (built-in sample catalog or local Parquet/Iceberg)
goose "CALL tpch(6)"
goose "COPY (SELECT * FROM sample.market.trades) TO './trades.parquet'"
goose "SELECT side, COUNT(*) FROM './trades.parquet' GROUP BY 1"

# Same SQL against a remote stateless cluster
goose --remote http://127.0.0.1:8080 --token "$GOOSE_TOKEN" "CALL tpch(6)"`,
  },
  {
    label: 'Goosefile',
    language: 'Goosefile',
    code: `# Explicit scoped credentials & Iceberg mount (host AWS_* env vars are never read implicitly)
secret warehouse_s3 s3 {
  region            = "us-east-1"
  access_key_id     = env("LAKE_AWS_KEY_ID")
  secret_access_key = env("LAKE_AWS_SECRET")
}

use lake
mount lake iceberg "s3://company-warehouse/sales" {
  secret    = warehouse_s3
  read_only = true
}`,
  },
  {
    label: 'Cluster',
    language: 'Shell',
    code: `# Launch a coordinator + elastic stateless workers locally via Docker Compose
# Web Console & Stage DAG inspector: http://127.0.0.1:8080
docker compose -f deploy/compose.yaml up --build`,
  },
])

const continuumPillars = computed(() =>
  isZh.value
    ? [
        {
          index: '01',
          title: '一致 SQL 语义与差分对拍验证',
          body: '每次提交均在同一参考真值下对拍验证进程内执行、磁盘落盘与多 Worker TCP 分布式执行的结果一致性。',
        },
        {
          index: '02',
          title: '真正无状态的弹性扩缩',
          body: 'Worker 在查询之间不驻留任何元数据或表状态——TB 级大表连接时可按需扩容至数十节点，空闲时直接缩容归零。',
        },
        {
          index: '03',
          title: '自适应 Shuffle 与受限落盘',
          body: 'Coordinator 统一完成一次 Iceberg 清单裁剪；Worker 在严格内存上限下流式传输 LZ4 压缩的 TCP 交换数据或经对象存储暂存分片。',
        },
      ]
    : [
        {
          index: '01',
          title: 'Identical SQL & Differential Parity',
          body: 'Every PR verifies the same SQL across in-process, disk-spilling, and multi-worker TCP execution against a reference oracle.',
        },
        {
          index: '02',
          title: 'True Stateless Elasticity',
          body: 'Workers store no catalog or table state between queries — burst to dozens of nodes for terabyte joins and scale to zero when idle.',
        },
        {
          index: '03',
          title: 'Adaptive Shuffle & Bounded Spill',
          body: 'Coordinator prunes Iceberg manifests once; workers stream LZ4-compressed TCP exchanges or stage through object storage under strict memory caps.',
        },
      ],
)

const reproCode = `# 1. Install both engines (GooseDB + exact DuckDB baseline)
pip install duckdb==2.0.1 && cargo x tpchgen --sf 100 --out ./data/tpch-sf100

# 2. Run 3 alternating cold pairs (posix_fadvise + mincore, 0 spill, row parity)
python3 scripts/bench/paired_cold.py \\
  --parquet-dir ./data/tpch-sf100 --queries ./queries.json \\
  --threads 16 --memory-gib 96 --pairs 3 --duckdb-version 2.0.1 \\
  --out ./sf100-paired.json`

const philosophies = computed(() =>
  isZh.value
    ? [
        {
          index: '01',
          title: '有预算，才可预期',
          body: '稳定性首先是一种架构约束：每条查询都可以设定内存上限、扫描字节预算和截止时间。连接、排序和聚合超出内存上限时优先落盘继续执行，或返回明确的结构化错误，而不是把宿主机拖垮或挤占相邻租户。',
          link: '/zh/guide/caching-and-spill',
          linkText: '内存预算、缓存与落盘 →',
        },
        {
          index: '02',
          title: '从笔记本到集群，是同一个引擎',
          body: '命令行 goose、Python pygoose，以及 goose serve 加无状态 goose worker 共用同一套算子与 SQL 语义；测试集同时覆盖进程内执行和跨 TCP 分布式执行。Worker 在查询之间不保留状态，集群可按负载扩容或缩到零。',
          link: '/zh/guide/cluster/coordinator-and-workers',
          linkText: 'Coordinator 与无状态 Worker →',
        },
        {
          index: '03',
          title: '数据在哪，就在哪算',
          body: '直接在本地磁盘或云对象存储上读写 Parquet、Iceberg、CSV/TSV、JSON Lines 与 .goose 工作集，不强迫先导入也不要求常驻元数据守护进程。结果按 Apache Arrow 流式输出，PyArrow、Polars 与 pandas 可零拷贝衔接。',
          link: '/zh/guide/data-sources',
          linkText: 'Parquet、Iceberg 与对象存储 →',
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
          body: 'Read and write Parquet, Iceberg, CSV/TSV, JSON Lines, and .goose working sets directly on local disk or cloud object storage without a mandatory ingest pipeline or catalog daemon. Results stream out as Apache Arrow for pyarrow, Polars, and pandas.',
          link: '/guide/data-sources',
          linkText: 'Parquet, Iceberg & cloud storage →',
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
          detail: 'CI 覆盖 Linux x86-64/arm64（glibc ≥ 2.28）与 Apple Silicon macOS 14+（通过 pygoose、源码编译或 Docker 部署）；Coordinator 作业历史常驻内存，当前公开基准仅覆盖单机。',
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
          detail: 'Tested on Linux x86-64/arm64 (glibc 2.28+) and macOS 14+ Apple silicon via pygoose, source builds, and Docker. Coordinator job history is in-memory; published benchmarks are single-machine only.',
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
    <!-- 1. Full-bleed engineering-grid hero + BrandDrawing distributed blueprint -->
    <section class="hero-stage" aria-labelledby="home-heading">
      <div class="hero-grid-mask bg-engineering-grid" aria-hidden="true" />
      <div class="hero-inner">
        <div class="home-hero">
          <div class="hero-kicker font-tech-label">
            <span class="kicker-led" aria-hidden="true" />
            <span>{{ isZh ? 'GEESELABS / 原生分布式开源 SQL 引擎' : 'GEESELABS / NATIVELY DISTRIBUTED SQL ENGINE' }}</span>
          </div>
          <h1 id="home-heading" class="hero-headline font-display">
            Goose<span>DB</span>
          </h1>
          <p class="home-lead">{{
            isZh
              ? '直接用 SQL 查询 Parquet 与 Iceberg。\n一只鹅在笔记本起飞，一群鹅在云端列阵。'
              : 'Run SQL directly on Parquet and Iceberg.\nOne goose on your laptop. A flock at cloud scale.'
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

          <div
            class="hero-scale-strip"
            role="list"
            :aria-label="isZh ? '从笔记本到云端集群的扩展路径' : 'Scale continuum from laptop to cloud cluster'"
          >
            <template v-for="(stage, idx) in heroStages" :key="stage.tier">
              <div class="hero-scale-step" :class="{ 'is-cloud': stage.accent }" role="listitem">
                <span class="hero-scale-tier">{{ stage.tier }}</span>
                <span class="hero-scale-sep" aria-hidden="true"> · </span>
                <span class="hero-scale-meta">{{ stage.meta }}</span>
              </div>
              <span v-if="idx < heroStages.length - 1" class="hero-scale-arrow" aria-hidden="true">→</span>
            </template>
          </div>
        </div>

        <div class="hero-focal">
          <BrandDrawing :lang="props.lang" />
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
              ? '使用内置 sample 数据集与本地 Parquet 在笔记本进程内直接起步，无需启动服务；随后将同一套 Python API 或 CLI 指向远程 Coordinator 与无状态 Worker 集群。'
              : 'Start in-process on built-in sample data and local Parquet with zero server setup, then point the exact same Python API or CLI at a remote coordinator and stateless worker fleet.'
          }}
        </p>
        <a class="inline-link" :href="withBase(isZh ? '/zh/guide/installation' : '/guide/installation')">
          {{ isZh ? '安装与平台支持指南 →' : 'Installation & platform guide →' }}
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

    <!-- 3. Natively Distributed Architecture Continuum (One Goose -> Coordinator -> A Flock of Geese) -->
    <section id="continuum" class="home-section" aria-labelledby="continuum-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 一只鹅，一群鹅 · 原生分布式架构' : '// ONE GOOSE, A FLOCK OF GEESE · NATIVELY DISTRIBUTED' }}
          </span>
          <h2 id="continuum-heading">
            {{ isZh ? '从笔记本到云端集群' : 'From Laptop to Cloud Scale' }}
          </h2>
          <p class="section-desc">
            {{
              isZh
                ? '在笔记本上，GooseDB 直接在应用进程里执行 SQL。连接云端集群后，协调节点把同一条 SQL 拆成任务，交给多个无状态 Worker 并行读取 S3 上的数据。两端共用同一套 Rust 算子。'
                : 'On your laptop, GooseDB runs SQL inside your application. Connect to a cluster and the coordinator divides the same query among stateless workers that read from S3 in parallel. Both use the same Rust operators.'
            }}
          </p>
        </div>
        <a
          :href="withBase(isZh ? '/zh/guide/cluster/coordinator-and-workers' : '/guide/cluster/coordinator-and-workers')"
          class="inline-link"
        >
          {{ isZh ? '协调节点与工作节点 →' : 'Coordinator and workers →' }}
        </a>
      </div>

      <div class="card continuum-card">
        <header class="card-hd">
          <span class="card-title">
            {{
              isZh
                ? '同一条 SQL，从进程内执行到分布式执行'
                : 'One SQL query, from in-process execution to a distributed plan'
            }}
          </span>
          <span class="font-tech-label">{{ isZh ? '同构算子 · 零改写扩缩' : 'IDENTICAL CORE · 1 → N → 0' }}</span>
        </header>

        <div class="continuum-svg-wrap">
          <svg
            class="blueprint-svg continuum-svg"
            viewBox="0 0 1040 310"
            fill="none"
            role="img"
            :aria-label="
              isZh
                ? 'GooseDB 一只鹅到一群鹅架构连续体：Zone 01 笔记本单鹅进程内引擎经 goose serve 零改写分布式规划器扇出至 Zone 02 云端无状态雁阵集群直读 Iceberg 与 Parquet'
                : 'GooseDB architectural continuum from Zone 01 one goose in-process on laptop through goose serve distributed planner to Zone 02 stateless cloud flock over S3 and Iceberg'
            "
          >
            <defs>
              <symbol id="cp-goose-solid" viewBox="0 0 32 32">
                <path
                  d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                  fill="var(--accent)"
                />
                <path
                  fill-rule="evenodd"
                  clip-rule="evenodd"
                  d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z"
                  fill="var(--ink)"
                />
              </symbol>
              <symbol id="cp-goose-elastic" viewBox="0 0 32 32">
                <path
                  d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                  fill="var(--accent)"
                />
                <path
                  d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z"
                  fill="var(--accent-soft)"
                  stroke="var(--accent)"
                  stroke-width="1.5"
                  stroke-dasharray="2.6 1.8"
                />
                <circle cx="20.45" cy="6.0" r="1.15" fill="var(--accent)" />
              </symbol>
            </defs>

            <!-- Zone outer frames -->
            <rect x="14" y="14" width="288" height="282" rx="8" class="bp-zone" />
            <path d="M14 54H302" class="bp-zone-rule" />

            <rect x="326" y="14" width="296" height="282" rx="8" class="bp-zone bp-zone-bridge" />
            <path d="M326 54H622" class="bp-zone-rule" />

            <rect x="652" y="14" width="374" height="282" rx="8" class="bp-zone bp-zone-cloud" />
            <path d="M652 54H1026" class="bp-zone-rule" />

            <!-- Zone headers + Single Goose vs V-Flock emblems -->
            <use href="#cp-goose-solid" x="266" y="21" width="24" height="24" />
            <text x="26" y="31" class="bp-zone-kicker">
              {{ isZh ? 'ZONE 01 · 一只鹅（笔记本进程内）' : 'ZONE 01 · ONE GOOSE (LAPTOP)' }}
            </text>
            <text x="26" y="46" class="bp-zone-meta">
              {{ isZh ? '1 Process · 0 Daemons（单进程零守护）' : '1 Process · 0 Daemons · Solo Engine' }}
            </text>

            <text x="338" y="31" class="bp-zone-kicker bp-tag-accent">
              {{ isZh ? 'BRIDGE · 分布式查询规划' : 'BRIDGE · DISTRIBUTED PLANNER' }}
            </text>
            <text x="338" y="46" class="bp-zone-meta">
              {{ isZh ? 'goose serve Coordinator · Stage DAG' : 'goose serve Coordinator · Stage DAG' }}
            </text>

            <!-- Mini 3-Goose V-Formation emblem in Zone 02 header -->
            <path d="M970 24L998 34L970 44" stroke="var(--accent)" stroke-width="1.2" opacity=".7" />
            <use href="#cp-goose-elastic" x="959" y="16" width="16" height="16" />
            <use href="#cp-goose-elastic" x="959" y="34" width="16" height="16" />
            <use href="#cp-goose-solid" x="989" y="24" width="20" height="20" />
            <text x="664" y="31" class="bp-zone-kicker bp-tag-accent">
              {{ isZh ? 'ZONE 02 · 一群鹅（云端无状态雁阵）' : 'ZONE 02 · A FLOCK OF GEESE (CLOUD)' }}
            </text>
            <text x="664" y="46" class="bp-zone-meta">
              {{ isZh ? '无状态 Worker · 按需扩缩' : 'Stateless workers · Scale to zero' }}
            </text>

            <!-- Inter-zone & internal routing vectors -->
            <!-- Zone 01 internal + bridge to Coordinator -->
            <path d="M158 112V126M290 89H338M474 112V128" class="bp-trace-active" />
            <path d="M158 218V232M290 154H338M474 180V196M610 253H664" class="bp-trace-dashed" />

            <!-- Coordinator Stage DAG fan-out bus to Zone 02 Workers -->
            <path d="M610 154H637V63H959M719 63V73M839 63V73M959 63V73" class="bp-trace-active" />
            <!-- Peer worker TCP shuffle + vertical data fabric rails -->
            <path d="M774 99H784M894 99H904M719 125V139M839 125V139M959 125V139" class="bp-trace-active" />
            <path d="M719 209V224M839 209V224M959 209V224" class="bp-trace" />

            <!-- Zone 01 Boxes -->
            <rect x="26" y="66" width="264" height="46" rx="5" class="bp-box" />
            <text x="36" y="84" class="bp-tag">pygoose · goose CLI · Rust / C11 ABI</text>
            <text x="36" y="100" class="bp-sub">
              {{ isZh ? '进程内直接调用，无需网络与服务端' : 'In-process calls, zero network hop' }}
            </text>

            <rect x="26" y="126" width="264" height="92" rx="7" class="bp-core-chamber" />
            <path d="M26 138V126H38M278 126H290V138M26 206V218H38M278 218H290V206" class="bp-core-corners" />
            <text x="158" y="148" text-anchor="middle" class="bp-core-title">GooseDB Core</text>
            <text x="158" y="166" text-anchor="middle" class="bp-sub">Morsel Vector Engine</text>
            <text x="158" y="183" text-anchor="middle" class="bp-sub">MemoryPool + NVMe Spill</text>
            <text x="158" y="202" text-anchor="middle" class="bp-core-caption">ZERO-COPY ARROW ABI</text>

            <rect x="26" y="232" width="264" height="50" rx="5" class="bp-box" />
            <text x="36" y="251" class="bp-tag">{{ isZh ? '本地开放文件直读' : 'LOCAL OPEN FORMATS' }}</text>
            <text x="36" y="268" class="bp-sub">Parquet / Iceberg / CSV / JSONL</text>

            <!-- Center Bridge Boxes -->
            <rect x="338" y="66" width="272" height="46" rx="5" class="bp-box bp-box-active" />
            <text x="348" y="84" class="bp-tag bp-tag-accent">
              {{ isZh ? '同一套 SQL 与优化器' : 'SAME SQL & OPTIMIZER' }}
            </text>
            <text x="348" y="100" class="bp-sub">
              {{ isZh ? '代价连接重排 · 子查询解关联' : 'Join order · Subquery decorrelation' }}
            </text>

            <rect x="338" y="128" width="272" height="52" rx="5" class="bp-box bp-box-active" />
            <text x="348" y="147" class="bp-tag bp-tag-accent">STAGE DAG &amp; EXCHANGE CUT</text>
            <text x="348" y="165" class="bp-sub">
              {{ isZh ? 'Hash / Broadcast 切分与分片并发调度' : 'Hash / Broadcast cut · Fragment plan' }}
            </text>

            <rect x="338" y="196" width="272" height="86" rx="5" class="bp-box" />
            <text x="348" y="214" class="bp-tag">
              {{ isZh ? 'COORDINATOR 裁剪与多租户治理' : 'COORDINATOR PRUNING & GOVERNANCE' }}
            </text>
            <text x="348" y="233" class="bp-sub">· Iceberg Snapshot &amp; Manifest Pruning</text>
            <text x="348" y="250" class="bp-sub">· Runtime Bloom Broadcast</text>
            <text x="348" y="267" class="bp-sub">· Multi-Tenant WFQ Admission</text>

            <!-- Zone 02 Cloud Scale Fleet Boxes (Each worker carries a geometric Goose glyph) -->
            <!-- 3 Parallel Stateless Workers -->
            <rect x="664" y="73" width="110" height="52" rx="5" class="bp-box bp-box-active" />
            <use href="#cp-goose-solid" x="750" y="78" width="18" height="18" />
            <text x="674" y="91" class="bp-tag">Worker · 01</text>
            <text x="674" y="106" class="bp-sub-mono">goose worker</text>
            <text x="674" y="118" class="bp-sub">{{ isZh ? '同构无状态算子' : 'Same Morsel Core' }}</text>

            <rect x="784" y="73" width="110" height="52" rx="5" class="bp-box bp-box-active" />
            <use href="#cp-goose-solid" x="870" y="78" width="18" height="18" />
            <text x="794" y="91" class="bp-tag bp-tag-accent">Worker · 02</text>
            <text x="794" y="106" class="bp-sub-mono">goose worker</text>
            <text x="794" y="118" class="bp-sub">{{ isZh ? '同构无状态算子' : 'Same Morsel Core' }}</text>

            <rect x="904" y="73" width="110" height="52" rx="5" class="bp-box bp-box-dashed" />
            <use href="#cp-goose-elastic" x="990" y="78" width="18" height="18" />
            <text x="914" y="91" class="bp-tag bp-tag-accent">Worker · N</text>
            <text x="914" y="106" class="bp-sub-mono">{{ isZh ? '按需扩容' : 'Scale out' }}</text>
            <text x="914" y="118" class="bp-sub">{{ isZh ? '空闲可缩至 0' : 'Scale to 0' }}</text>

            <!-- Dual Exchange & Cache Fabric -->
            <rect x="664" y="139" width="350" height="70" rx="5" class="bp-box bp-box-active" />
            <text x="676" y="158" class="bp-tag bp-tag-accent">
              {{ isZh ? 'ADAPTIVE SHUFFLE 与多级字节缓存' : 'ADAPTIVE SHUFFLE & CACHE FABRIC' }}
            </text>
            <text x="676" y="176" class="bp-sub">
              Direct TCP (LZ4) ⇄ Object-Store Shuffle
            </text>
            <text x="676" y="194" class="bp-sub">
              L1/L2 Byte-Range Cache · Bounded NVMe Spill
            </text>

            <!-- Cloud Object Storage Plane -->
            <rect x="664" y="224" width="350" height="58" rx="5" class="bp-box bp-box-storage" />
            <text x="676" y="245" class="bp-tag">CLOUD OBJECT STORAGE (S3 · GCS · R2 · OSS)</text>
            <text x="676" y="265" class="bp-sub">Apache Iceberg (v1–v3) &amp; Parquet</text>

            <!-- Vector junction dots -->
            <g class="bp-dot-accent">
              <circle cx="290" cy="89" r="3" />
              <circle cx="338" cy="89" r="3" />
              <circle cx="610" cy="154" r="3.2" />
              <circle cx="719" cy="73" r="2.8" />
              <circle cx="839" cy="73" r="2.8" />
              <circle cx="959" cy="73" r="2.8" />
              <circle cx="664" cy="253" r="2.8" />
            </g>
          </svg>
        </div>

        <div class="continuum-pillars">
          <div v-for="pillar in continuumPillars" :key="pillar.index" class="continuum-pillar">
            <span class="pillar-idx font-tech-label">{{ pillar.index }} //</span>
            <h3>{{ pillar.title }}</h3>
            <p>{{ pillar.body }}</p>
          </div>
        </div>

        <nav class="arch-shortcuts" :aria-label="isZh ? '架构章节快捷入口' : 'Architecture topic shortcuts'">
          <span class="font-tech-label">{{ isZh ? '架构深潜：' : 'DEEP DIVES:' }}</span>
          <a v-for="s in archShortcuts" :key="s.href" :href="withBase(s.href)" class="arch-shortcut-link">
            {{ s.label }}
          </a>
        </nav>
      </div>
    </section>

    <!-- 4. Single-Node Engine Baseline (121q SF100) -->
    <section id="benchmarks" class="home-section" aria-labelledby="benchmark-heading">
      <div class="section-head">
        <div>
          <span class="section-kicker font-tech-label">
            {{ isZh ? '// 单机内核性能基线' : '// SINGLE-NODE ENGINE BASELINE' }}
          </span>
          <h2 id="benchmark-heading">
            {{ isZh ? '在横向扩展之前，先把单机单核跑满' : 'Fast per core before you even scale out' }}
          </h2>
          <p class="section-desc">
            {{
              isZh
                ? '原生分布式不意味着牺牲单机效率。在单台 16 核 AWS Graviton4 机器上，GooseDB 冷启动跑完 121 条 SF100 Parquet 查询总耗时 93.8 秒，几何平均提速 1.37×，峰值内存约为基线的一半。'
                : 'Distributed scale should not excuse slow per-node execution. On a single 16-core AWS Graviton4 node, GooseDB runs 121 cold SF100 Parquet queries in 93.8 s total wall time — 1.37× geomean speedup at roughly half the peak RSS.'
            }}
          </p>
        </div>
        <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')" class="inline-link">
          {{ isZh ? '完整基准与历史记录 →' : 'Full benchmark report →' }}
        </a>
      </div>

      <BenchmarkChart :lang="lang" :show-table-link="true" />
    </section>

    <!-- 5. Reproduce -->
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
          <span class="card-title">scripts/bench/paired_cold.py</span>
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

    <!-- 6. Architecture Bento & Design Philosophy -->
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
        <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')" class="inline-link">
          {{ isZh ? '阅读架构总览 →' : 'Read architecture →' }}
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
          <svg v-else class="bento-diagram" viewBox="0 0 398 82" fill="none" aria-hidden="true">
            <rect x="6" y="12" width="138" height="26" rx="4" class="bd-box bd-box-accent" />
            <text x="14" y="29" class="bd-title bd-accent">Iceberg / Parquet</text>
            <rect x="6" y="44" width="138" height="26" rx="4" class="bd-box" />
            <text x="14" y="61" class="bd-sub">CSV / JSONL / .goose</text>
            <path d="M144 25 H158 L170 40 M144 57 H158 L170 40 M272 40 H300" class="bd-line-accent" />
            <rect x="170" y="18" width="102" height="44" rx="5" class="bd-box bd-box-accent" />
            <text x="180" y="37" class="bd-title bd-accent">Table scan</text><text x="180" y="51" class="bd-sub">Prune &amp; cache</text>
            <rect x="300" y="18" width="92" height="44" rx="5" class="bd-box" />
            <text x="310" y="37" class="bd-title">Arrow ABI</text><text x="310" y="51" class="bd-sub">RecordBatch</text>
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

    <!-- 7. GeeseLabs V-Formation Organization Attribution & Site Footer -->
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
          <a :href="withBase(isZh ? '/zh/guide/embed/python' : '/guide/embed/python')">Python (pygoose)</a>
          <a :href="withBase(isZh ? '/zh/guide/cluster/coordinator-and-workers' : '/guide/cluster/coordinator-and-workers')">{{ isZh ? '集群与无状态 Worker' : 'Cluster & Workers' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '引擎与基准' : 'ENGINE & SPECS' }}</span>
          <a :href="withBase(isZh ? '/zh/reference/' : '/reference/')">{{ isZh ? '参考手册' : 'Reference' }}</a>
          <a :href="withBase(isZh ? '/zh/architecture/' : '/architecture/')">{{ isZh ? '系统架构' : 'Architecture' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/' : '/benchmarks/')">{{ isZh ? '基准测试' : 'Benchmarks' }}</a>
          <a :href="withBase(isZh ? '/zh/benchmarks/reproduce' : '/benchmarks/reproduce')">{{ isZh ? '复现指南' : 'Reproduce' }}</a>
        </div>
        <div class="footer-col">
          <span class="font-tech-label">{{ isZh ? '实验室与社区' : 'PROJECT' }}</span>
          <a :href="withBase(isZh ? '/zh/blog/' : '/blog/')">{{ isZh ? '博客' : 'Blog' }}</a>
          <a :href="withBase(isZh ? '/zh/contributing/' : '/contributing/')">{{ isZh ? '参与贡献' : 'Contributing' }}</a>
          <a href="https://github.com/GeeseLabs/GooseDB" target="_blank" rel="noopener noreferrer">GitHub ↗</a>
          <a :href="withBase(isZh ? '/zh/feed.xml' : '/feed.xml')">RSS</a>
        </div>
      </nav>
    </footer>
  </div>
</template>
