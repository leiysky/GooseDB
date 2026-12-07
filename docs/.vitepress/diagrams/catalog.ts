// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { ArchDiagramDef } from './types'

export const ARCH_DIAGRAMS: readonly ArchDiagramDef[] = [
  {
    id: 'query-lifecycle',
    layout: 'pipeline',
    columns: 3,
    title: 'Query Lifecycle: SQL Text to Streaming Results',
    subtitle: 'End-to-end compilation, optimization, vectorized execution, and I/O',
    badge: 'PIPELINE',
    description:
      'Six-stage GooseDB query pipeline: Parse in goose-sql, Bind and Type-Check in goose-sql and goose-function, Rewrite and Topology-Aware Join Order in goose-optimizer, Physical Plan in goose-exec, Vectorized Execution locally or across distributed workers, and Storage I/O plus streaming RowVector results, with an adaptive execution feedback loop in batch mode.',
    caption:
      'Every query follows the same pure front end and optimizer before branching into either local morsel pipelines or distributed coordinator/worker stages.',
    legend: [
      { label: 'Query flow', kind: 'solid' },
      { label: 'Adaptive feedback (batch)', kind: 'dashed' },
      { label: 'Core execution', kind: 'box-accent' },
    ],
    stages: [
      {
        id: 'parse',
        step: '01',
        title: 'Parse',
        tag: 'goose-sql',
        detail: 'Turns SQL text into an AST while retaining exact source spans for diagnostics.',
        tone: 'surface',
      },
      {
        id: 'bind',
        step: '02',
        title: 'Bind & Type-Check',
        tag: 'goose-sql · goose-function',
        detail: 'Resolves catalog names, selects function overloads, and inserts explicit casts.',
        tone: 'surface',
      },
      {
        id: 'optimize',
        step: '03',
        title: 'Rewrite & Join Order',
        tag: 'goose-optimizer',
        detail: 'Folds constants, pushes filters, prunes columns, and picks join order for the target topology.',
        tone: 'subtle',
      },
      {
        id: 'physical',
        step: '04',
        title: 'Physical Plan',
        tag: 'goose-exec',
        tone: 'accent',
        subItems: [
          {
            title: 'Operator strategies',
            detail: 'Selects hash join, sort & aggregation algorithms.',
            tone: 'surface',
          },
          {
            title: 'Properties & exchanges',
            detail: 'Places broadcast, shuffle & pipelining boundaries.',
            tone: 'surface',
          },
        ],
      },
      {
        id: 'execute',
        step: '05',
        title: 'Vectorized Execute',
        tag: 'goose-exec · goose-control',
        tone: 'accent',
        subItems: [
          {
            title: 'Local pipelines',
            detail: 'Shared morsel scheduler; operators spill on pool refusal.',
            tone: 'surface',
          },
          {
            title: 'Distributed stages',
            detail: 'Coordinator dispatches StageDag across stateless workers.',
            tone: 'surface',
          },
        ],
      },
      {
        id: 'io-result',
        step: '06',
        title: 'I/O & Result Stream',
        tag: 'goose-io · dataframe',
        tone: 'storage',
        subItems: [
          {
            title: 'Storage I/O (goose-io)',
            detail: 'Parquet, Iceberg, .goose, CSV/JSON, OpenDAL & cache.',
            tone: 'surface',
          },
          {
            title: 'Result stream',
            detail: 'Streams RowVector batches to CLI, C ABI, Python, or HTTP.',
            tone: 'surface',
          },
        ],
      },
    ],
    feedback: {
      from: 'execute',
      to: 'physical',
      label: 'Adaptive Execution (batch): broadcast promotion · partition coalesce · skew split',
      style: 'dashed',
    },
  },

  {
    id: 'crate-boundaries',
    layout: 'layers',
    title: 'Workspace Crate Boundaries & No-I/O Core',
    subtitle: 'Enforced on normal dependencies by cargo x lint (xtask/src/policy.rs)',
    badge: 'LAYERS',
    description:
      'Six-layer Cargo workspace architecture showing surface crates (goose-cli, goose-control, goose-dataframe), the I/O and grammar edge (goose-io, goose-sql), the strict no-I/O boundary into the five engine core crates (goose-optimizer, goose-exec, goose-vector, goose-function, goose-ir), and unchecked test and benchmark crates.',
    caption:
      'The five engine core crates never depend on goose-io, tokio, serde, Arrow/Parquet, or any of the 11 IO_ONLY crates. Storage and host context are injected via traits.',
    legend: [
      { label: 'Direct dependency', kind: 'solid' },
      { label: 'Bypass / trait boundary', kind: 'accent' },
      { label: 'No-I/O policy wall', kind: 'boundary' },
      { label: 'Storage edge (IO_ONLY)', kind: 'box-storage' },
    ],
    layers: [
      {
        id: 'surface',
        label: 'Surface & Wiring',
        tag: 'EDGE',
        tone: 'surface',
        boxes: [
          {
            id: 'goose-cli',
            title: 'goose-cli',
            tag: 'Forbidden list',
            detail: 'Single goose binary & subcommands; no Arrow or Parquet deps.',
            tone: 'surface',
          },
          {
            id: 'goose-control',
            title: 'goose-control',
            tag: 'Exact policy',
            detail: 'Coordinator HTTP API, membership, metrics & console (tokio, serde).',
            tone: 'surface',
          },
          {
            id: 'goose-dataframe',
            title: 'goose-dataframe',
            tag: 'Exact policy',
            detail: 'Embedded Database / Session, C ABI & pygoose; wires core to goose-io.',
            tone: 'surface',
          },
        ],
      },
      {
        id: 'io-grammar',
        label: 'I/O & SQL Edge',
        tag: 'EDGE',
        tone: 'subtle',
        boxes: [
          {
            id: 'goose-io',
            title: 'goose-io',
            tag: '11 IO_ONLY crates',
            detail: 'Parquet, Iceberg, .goose, OpenDAL, cache & auth; no SQL, optimizer, or exec.',
            weight: 1.35,
            tone: 'storage',
          },
          {
            id: 'goose-sql',
            title: 'goose-sql',
            tag: 'Exact · Pure',
            detail: 'nom parser & binder; kept outside core for grammar dependencies.',
            weight: 1.0,
            tone: 'surface',
          },
        ],
      },
      {
        id: 'plan-exec',
        label: 'Plan & Execute',
        tag: 'CORE',
        tone: 'accent',
        boxes: [
          {
            id: 'goose-optimizer',
            title: 'goose-optimizer',
            tag: 'Exact · No I/O',
            detail: 'Logical rewrites, CTEs & topology-aware join ordering.',
            tone: 'accent',
          },
          {
            id: 'goose-exec',
            title: 'goose-exec',
            tag: 'Exact · No I/O',
            detail: 'Physical plan, morsel scheduler, MemoryPool, spill & stage runtime.',
            weight: 1.25,
            tone: 'accent',
          },
        ],
      },
      {
        id: 'data-fn',
        label: 'Vectors & Functions',
        tag: 'CORE',
        tone: 'accent',
        boxes: [
          {
            id: 'goose-vector',
            title: 'goose-vector',
            tag: 'Exact · No I/O',
            detail: 'Columnar buffers, GooseFrame & storage traits injected at runtime.',
            tone: 'subtle',
          },
          {
            id: 'goose-function',
            title: 'goose-function',
            tag: 'Exact · No I/O',
            detail: 'Single scalar, aggregate & window function registry for binder and exec.',
            tone: 'subtle',
          },
        ],
      },
      {
        id: 'foundation',
        label: 'Vocabulary',
        tag: 'CORE',
        tone: 'accent',
        boxes: [
          {
            id: 'goose-ir',
            title: 'goose-ir',
            tag: 'hashcrew · stacksafe',
            detail: 'Shared logical IR, expressions, schemas, typed errors & GlobalContext (System / Hermetic).',
            tone: 'subtle',
          },
        ],
      },
      {
        id: 'verification',
        label: 'Test & Bench',
        tag: 'UNCHECKED',
        tone: 'dashed',
        boxes: [
          {
            id: 'goose-test-utils',
            title: 'goose-test-utils',
            detail: 'Reference engine, .slt runner & parity tests.',
            tone: 'dashed',
          },
          {
            id: 'goose-bench',
            title: 'goose-bench',
            detail: 'Benchmarks via cargo x bench.',
            tone: 'dashed',
          },
          {
            id: 'goose-test-s3',
            title: 'goose-test-s3',
            detail: 'S3 interop tests (dev-deps only).',
            tone: 'dashed',
          },
        ],
      },
    ],
    dividers: [
      {
        afterLayer: 'io-grammar',
        label: 'NO I/O BELOW THIS LINE · Engine Core (forbids goose-io, tokio, serde, Arrow/Parquet & IO_ONLY)',
        tone: 'warn',
      },
    ],
    edges: [
      { from: 'goose-cli', to: 'goose-control', style: 'solid' },
      { from: 'goose-control', to: 'goose-dataframe', style: 'solid' },
      { from: 'goose-dataframe', to: 'goose-io', style: 'solid' },
      { from: 'goose-dataframe', to: 'goose-sql', style: 'solid' },
      { from: 'goose-dataframe', to: 'goose-exec', side: 'right', style: 'accent', label: 'wires core' },
      { from: 'goose-io', to: 'goose-vector', side: 'left', style: 'accent', label: 'storage traits' },
      { from: 'goose-sql', to: 'goose-function', side: 'right', style: 'dashed', label: 'overloads' },
      { from: 'goose-optimizer', to: 'goose-vector', style: 'solid' },
      { from: 'goose-exec', to: 'goose-vector', style: 'solid' },
      { from: 'goose-exec', to: 'goose-function', style: 'solid' },
      { from: 'goose-function', to: 'goose-vector', style: 'solid' },
      { from: 'goose-vector', to: 'goose-ir', style: 'solid' },
      { from: 'goose-function', to: 'goose-ir', style: 'solid' },
    ],
  },

  {
    id: 'distributed-cluster',
    layout: 'topology',
    cols: 3,
    rows: 3,
    title: 'Distributed Coordinator, Stateless Workers & Shuffle Transports',
    subtitle: 'Control plane (TCP v1), direct TCP multiplexed shuffle, and object-store shuffle',
    badge: 'TOPOLOGY',
    description:
      'Distributed cluster topology showing a client submitting SQL to the Coordinator (goose-control and goose-exec), the Coordinator dispatching StageDag plans over TCP protocol v1 to a stateless worker pool, workers exchanging shuffled rows via credit-paced direct TCP multiplexing or object-store shuffle segments, affinity-pinned table scans from shared storage, and credit-paced StageResultBatch streaming back to the Coordinator.',
    caption:
      'All workers run the same stateless binary and execute any stage on demand: any stage can retry on another worker from a scan checkpoint or materialized shuffle segment.',
    legend: [
      { label: 'Data / shuffle plane', kind: 'solid' },
      { label: 'Control plane (TCP v1)', kind: 'dashed' },
      { label: 'Query & result path', kind: 'accent' },
      { label: 'Object / table store', kind: 'box-storage' },
    ],
    zones: [
      {
        id: 'zone-workers',
        label: 'STATELESS WORKER POOL',
        badge: 'identical workers · any stage',
        col: 0,
        row: 1,
        colSpan: 3,
        rowSpan: 1,
        tone: 'subtle',
      },
      {
        id: 'zone-storage',
        label: 'SHARED STORAGE & OBJECT-STORE SHUFFLE',
        badge: 'goose-io · OpenDAL',
        col: 0,
        row: 2,
        colSpan: 3,
        rowSpan: 1,
        tone: 'dashed',
      },
    ],
    nodes: [
      {
        id: 'client',
        title: 'Client / Session',
        tag: 'HTTP · CLI · SDK',
        detail: 'Submits SQL jobs (auto, interactive, batch) & pulls bounded results.',
        col: 0,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'coordinator',
        title: 'Coordinator',
        tag: 'goose-control · goose-exec',
        detail: 'Compiles StageDag, bounded-load rendezvous placement (c = 1.25), AQE & StorageCredentials.',
        col: 1,
        row: 0,
        colSpan: 2,
        tone: 'accent',
      },
      {
        id: 'worker-scan',
        title: 'Worker (scan stage)',
        tag: 'goose worker · stateless',
        detail: 'Assigned scan stages; keeps local cache warm & zero-copy HotLocal batches.',
        col: 0,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'worker-exec',
        title: 'Worker (join / agg stage)',
        tag: 'goose worker · stateless',
        detail: 'Default 64-bucket hash shuffle; exchanges cross-stage KeyRange & Bloom filters.',
        col: 1,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'worker-root',
        title: 'Worker (root stage)',
        tag: 'goose worker · stateless',
        detail: 'Assigned root stages; emits final GooseFrame batches paced by ResultCredit.',
        col: 2,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'table-store',
        title: 'Table Storage',
        tag: 'Parquet · Iceberg · .goose',
        detail: 'Affinity-pinned ranges via worker_ring; replay_off_owner avoids cache pollution on retry.',
        col: 0,
        row: 2,
        colSpan: 2,
        tone: 'storage',
      },
      {
        id: 'shuffle-store',
        title: 'Object-Store Shuffle',
        tag: 'Segments + Manifests',
        detail: 'Hash-prefixed immutable segments, completion manifest & p95 hedged reads (<=5%).',
        col: 2,
        row: 2,
        tone: 'storage',
      },
    ],
    edges: [
      { from: 'client', to: 'coordinator', style: 'accent', label: 'SQL / Job API' },
      { from: 'coordinator', to: 'worker-scan', fromSide: 'bottom', toSide: 'top', style: 'dashed', label: 'TCP v1: EncodedStageScan' },
      { from: 'coordinator', to: 'worker-exec', fromSide: 'bottom', toSide: 'top', style: 'dashed', label: 'TCP v1: StageDag & AQE' },
      { from: 'worker-root', to: 'coordinator', fromSide: 'top', toSide: 'bottom', style: 'accent', label: 'StageResultBatch / Credit' },
      { from: 'worker-scan', to: 'worker-exec', style: 'solid', bidirectional: true, label: 'Direct TCP Mux' },
      { from: 'worker-exec', to: 'worker-root', style: 'solid', label: 'MuxChunk / KeyRange' },
      { from: 'table-store', to: 'worker-scan', fromSide: 'top', toSide: 'bottom', style: 'solid', label: 'Affinity scans' },
      { from: 'worker-exec', to: 'shuffle-store', fromSide: 'bottom', toSide: 'top', style: 'solid', bidirectional: true, label: 'Segments & manifests' },
    ],
  },

  {
    id: 'memory-and-spill',
    layout: 'topology',
    cols: 3,
    rows: 3,
    title: 'Memory Pool Hierarchy, Reservation Admission & Disk Spill',
    subtitle: 'RAII pool reservations, SpillArbiter, Grace hash join, and DiskSpillRuntime',
    badge: 'TOPOLOGY',
    description:
      'Memory management topology showing the three-level MemoryPool hierarchy (Worker Root backed by cgroup ContainerMemory, Query Pool, Stage Pool), operator reservation admission branching to in-memory execution backed by jemalloc or refusal routed to SpillArbiter, DiskSpillRuntime writing 4 MiB LZ4+CRC32 chunks with Unix flock under --scratch-dir, and partitioned read-back via Grace hash join and external merge.',
    caption:
      'available_bytes() checks every ancestor pool so spill triggers on the tightest limit; dropping any RAII reservation returns bytes immediately.',
    legend: [
      { label: 'Spill & data path', kind: 'solid' },
      { label: 'Budget / control path', kind: 'dashed' },
      { label: 'Admitted fast path', kind: 'accent' },
      { label: 'Spill trigger', kind: 'box-warn' },
    ],
    zones: [
      {
        id: 'zone-pools',
        label: 'MEMORY POOL TREE',
        col: 0,
        row: 0,
        colSpan: 1,
        rowSpan: 3,
        tone: 'subtle',
      },
      {
        id: 'zone-spill',
        label: 'DISK SPILL (--scratch-dir)',
        col: 2,
        row: 1,
        colSpan: 1,
        rowSpan: 2,
        tone: 'dashed',
      },
    ],
    nodes: [
      {
        id: 'root-pool',
        title: 'Worker Root Pool',
        tag: 'ContainerMemory · cgroup',
        detail: 'Node budget shared by stages, shuffle inbox, packed writers & replay frames.',
        col: 0,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'query-pool',
        title: 'Query Pool',
        tag: 'MemoryPool',
        detail: 'Per-query budget under worker root; available_bytes() walks all ancestors.',
        col: 0,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'stage-pool',
        title: 'Stage Pool',
        tag: 'RAII Reservation',
        detail: 'Per-stage budget; dropping a guard returns reserved bytes immediately.',
        col: 0,
        row: 2,
        tone: 'surface',
      },
      {
        id: 'in-memory',
        title: 'In-Memory Execution',
        tag: 'Admitted Path',
        detail: 'Allocates RowVector buffers; buffers shared by multiple vectors are counted once.',
        col: 1,
        row: 0,
        tone: 'info',
      },
      {
        id: 'reserve',
        title: 'Operator Reserve',
        tag: 'goose-exec',
        detail: 'Operators reserve bytes before allocating; refused requests trigger spill.',
        col: 1,
        row: 1,
        tone: 'accent',
      },
      {
        id: 'spill-arbiter',
        title: 'Spill Arbiter',
        tag: 'spill_arbiter.rs',
        detail: 'Spills Sort, Hash Agg (4–64-way), Grace Hash Join, Window & Set Ops / DISTINCT.',
        col: 1,
        row: 2,
        tone: 'warn',
      },
      {
        id: 'allocator',
        title: 'Process Allocator',
        tag: 'jemalloc · Arrow C Data',
        detail: 'Prefixed jemalloc with background purging on Linux glibc; Arrow buffers keep release callbacks.',
        col: 2,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'grace-merge',
        title: 'Grace Join & Merge',
        tag: 'GracePull · SpillKeyRange',
        detail: 'Joins one partition at a time; idle drivers steal work & exact bitsets skip probes.',
        col: 2,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'disk-spill',
        title: 'DiskSpillRuntime',
        tag: 'goose-io/src/spill.rs',
        detail: 'Writes 4 MiB LZ4-compressed chunks with CRC32 checksums; Unix flock cleans crashed files.',
        col: 2,
        row: 2,
        tone: 'storage',
      },
    ],
    edges: [
      { from: 'root-pool', to: 'query-pool', style: 'dashed', label: 'sub-budget' },
      { from: 'query-pool', to: 'stage-pool', style: 'dashed', label: 'sub-budget' },
      { from: 'stage-pool', to: 'reserve', fromSide: 'right', toSide: 'left', style: 'dashed', label: 'available_bytes()' },
      { from: 'reserve', to: 'in-memory', style: 'accent', label: 'Admitted' },
      { from: 'reserve', to: 'spill-arbiter', style: 'solid', label: 'Refused' },
      { from: 'in-memory', to: 'allocator', style: 'dashed', label: 'alloc / purge' },
      { from: 'spill-arbiter', to: 'disk-spill', style: 'solid', label: '4 MiB LZ4 + CRC32' },
      { from: 'disk-spill', to: 'grace-merge', style: 'solid', label: '1 partition' },
      { from: 'grace-merge', to: 'reserve', fromSide: 'left', toSide: 'right', style: 'dashed', label: 're-reserve' },
    ],
  },
]

export const ARCH_DIAGRAM_MAP: Readonly<Record<string, ArchDiagramDef>> = Object.fromEntries(
  ARCH_DIAGRAMS.map((d) => [d.id, d]),
)

export function getArchDiagram(id: string): ArchDiagramDef | undefined {
  return ARCH_DIAGRAM_MAP[id]
}
