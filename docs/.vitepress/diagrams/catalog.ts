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
    title: 'Query Lifecycle',
    subtitle: 'SQL text → streaming RowVector batches',
    badge: 'PIPELINE',
    description:
      'Six-stage GooseDB query pipeline: Parse in goose-sql, Bind and Type-Check in goose-sql and goose-function, Optimize in goose-optimizer, Physical Plan in goose-exec, Vectorized Execute locally or across stateless workers, and I/O and Result Stream, with an adaptive execution feedback loop in batch mode.',
    caption:
      'Same pure front end and optimizer for both local morsel pipelines and distributed stages.',
    legend: [
      { label: 'Query flow', kind: 'solid' },
      { label: 'Adaptive feedback', kind: 'dashed' },
      { label: 'Core execution', kind: 'box-accent' },
    ],
    stages: [
      {
        id: 'parse',
        step: '01',
        title: 'Parse',
        tag: 'goose-sql',
        detail: 'SQL → AST · source spans',
        tone: 'surface',
      },
      {
        id: 'bind',
        step: '02',
        title: 'Bind & Type-Check',
        tag: 'goose-sql · goose-function',
        detail: 'Catalog · overloads · casts',
        tone: 'surface',
      },
      {
        id: 'optimize',
        step: '03',
        title: 'Optimize',
        tag: 'goose-optimizer',
        detail: 'Rewrites · pushdown · join order',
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
            title: 'Operators',
            detail: 'Hash join · sort · agg',
            tone: 'surface',
          },
          {
            title: 'Exchanges',
            detail: 'Broadcast · shuffle · pipelines',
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
            detail: 'Morsel scheduler · disk spill',
            tone: 'surface',
          },
          {
            title: 'Distributed stages',
            detail: 'StageDag · stateless workers',
            tone: 'surface',
          },
        ],
      },
      {
        id: 'io-result',
        step: '06',
        title: 'I/O & Output',
        tag: 'goose-io · dataframe',
        tone: 'storage',
        subItems: [
          {
            title: 'Storage I/O',
            detail: 'Parquet · Iceberg · .goose · OpenDAL',
            tone: 'surface',
          },
          {
            title: 'Result stream',
            detail: 'CLI · C ABI · Python · HTTP',
            tone: 'surface',
          },
        ],
      },
    ],
    feedback: {
      from: 'execute',
      to: 'physical',
      label: 'AQE (batch): broadcast · coalesce · skew split',
      style: 'dashed',
    },
  },

  {
    id: 'crate-boundaries',
    layout: 'layers',
    title: 'Workspace Crate Boundaries',
    subtitle: 'Enforced by cargo x lint (xtask/src/policy.rs)',
    badge: 'LAYERS',
    description:
      'Six-layer Cargo workspace architecture showing surface crates (goose-cli, goose-control, goose-dataframe), the I/O and SQL edge (goose-io, goose-sql), the strict no-I/O boundary into the five engine core crates (goose-optimizer, goose-exec, goose-vector, goose-function, goose-ir), and unchecked test and benchmark crates.',
    caption:
      'Five core crates forbid goose-io, tokio, serde, Arrow/Parquet, and all 11 IO_ONLY crates; storage is trait-injected.',
    legend: [
      { label: 'Dependency', kind: 'solid' },
      { label: 'Trait / wiring', kind: 'accent' },
      { label: 'No-I/O wall', kind: 'boundary' },
      { label: 'Storage edge', kind: 'box-storage' },
    ],
    layers: [
      {
        id: 'surface',
        label: 'Surface',
        tag: 'EDGE',
        tone: 'surface',
        boxes: [
          {
            id: 'goose-cli',
            title: 'goose-cli',
            tag: 'No Arrow/Parquet',
            detail: 'Single goose binary',
            tone: 'surface',
          },
          {
            id: 'goose-control',
            title: 'goose-control',
            tag: 'tokio · serde',
            detail: 'HTTP · members · console',
            tone: 'surface',
          },
          {
            id: 'goose-dataframe',
            title: 'goose-dataframe',
            tag: 'Exact policy',
            detail: 'Session · C ABI · pygoose',
            tone: 'surface',
          },
        ],
      },
      {
        id: 'io-grammar',
        label: 'I/O & SQL',
        tag: 'EDGE',
        tone: 'subtle',
        boxes: [
          {
            id: 'goose-io',
            title: 'goose-io',
            tag: '11 IO_ONLY',
            detail: 'Parquet · Iceberg · .goose · OpenDAL · cache',
            weight: 1.35,
            tone: 'storage',
          },
          {
            id: 'goose-sql',
            title: 'goose-sql',
            tag: 'Pure',
            detail: 'nom parser · binder',
            weight: 1.0,
            tone: 'surface',
          },
        ],
      },
      {
        id: 'plan-exec',
        label: 'Plan & Exec',
        tag: 'CORE',
        tone: 'accent',
        boxes: [
          {
            id: 'goose-optimizer',
            title: 'goose-optimizer',
            tag: 'No I/O',
            detail: 'Rewrites · CTEs · join order',
            tone: 'accent',
          },
          {
            id: 'goose-exec',
            title: 'goose-exec',
            tag: 'No I/O',
            detail: 'Morsel · MemoryPool · spill · stages',
            weight: 1.25,
            tone: 'accent',
          },
        ],
      },
      {
        id: 'data-fn',
        label: 'Vectors & Fn',
        tag: 'CORE',
        tone: 'accent',
        boxes: [
          {
            id: 'goose-vector',
            title: 'goose-vector',
            tag: 'No I/O',
            detail: 'Columnar · GooseFrame · storage traits',
            tone: 'subtle',
          },
          {
            id: 'goose-function',
            title: 'goose-function',
            tag: 'No I/O',
            detail: 'Scalar · aggregate · window registry',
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
            tag: 'No I/O',
            detail: 'Logical IR · expressions · schemas · GlobalContext',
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
            detail: '.slt · parity',
            tone: 'dashed',
          },
          {
            id: 'goose-bench',
            title: 'goose-bench',
            detail: 'cargo x bench',
            tone: 'dashed',
          },
          {
            id: 'goose-test-s3',
            title: 'goose-test-s3',
            detail: 'S3 interop',
            tone: 'dashed',
          },
        ],
      },
    ],
    dividers: [
      {
        afterLayer: 'io-grammar',
        label: 'NO I/O WALL · Forbids goose-io, tokio, serde, Arrow/Parquet & 11 IO_ONLY',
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
    id: 'compute-control-plane',
    layout: 'layers',
    title: 'Local Flock',
    subtitle: 'One Python context · zero or one coordinator · optional workers',
    badge: 'LIFETIME',
    description:
      'The client runs local queries directly. A named Flock lazily starts a coordinator for explicit remote work. A separate worker controller reads the plan. Retained results expire with the coordinator.',
    caption:
      'The Flock name lives in the Python context. After idle exit a new query can start a new coordinator. An old job reference cannot.',
    legend: [
      { label: 'Query and result', kind: 'accent' },
      { label: 'Task', kind: 'solid' },
      { label: 'Capacity', kind: 'dashed' },
    ],
    layers: [
      {
        id: 'client',
        label: 'Client',
        tone: 'surface',
        boxes: [
          { id: 'embedded', title: 'Embedded session', detail: 'Local SQL · catalog routing' },
          { id: 'direct', title: 'Flock session', detail: 'All SQL to one binding' },
        ],
      },
      {
        id: 'control',
        label: 'Python',
        tone: 'subtle',
        boxes: [
          { id: 'flock', title: 'LocalFlock', detail: 'Acquire or attach', tone: 'accent' },
          { id: 'controller', title: 'WorkerController', detail: 'Plan · owned processes' },
        ],
      },
      {
        id: 'compute',
        label: 'Compute',
        tone: 'dashed',
        boxes: [
          { id: 'coordinator', title: 'Coordinator', detail: 'Jobs · retained results' },
          { id: 'workers', title: 'Optional workers', detail: 'Tasks · shuffle' },
        ],
      },
    ],
    dividers: [
      { afterLayer: 'control', label: 'PROCESS BOUNDARY · Loopback only', tone: 'accent' },
    ],
    edges: [
      { from: 'embedded', to: 'flock', style: 'accent', bidirectional: true },
      { from: 'direct', to: 'flock', style: 'accent', bidirectional: true },
      { from: 'flock', to: 'coordinator', style: 'accent', bidirectional: true },
      { from: 'controller', to: 'coordinator', style: 'dashed', bidirectional: true },
      { from: 'controller', to: 'workers', style: 'dashed' },
      { from: 'coordinator', to: 'workers', style: 'solid', bidirectional: true },
    ],
  },

  {
    id: 'distributed-cluster',
    layout: 'topology',
    cols: 3,
    rows: 3,
    title: 'Distributed Cluster & Shuffle',
    subtitle: 'Control plane (TCP v1) · direct TCP mux · object-store shuffle',
    badge: 'TOPOLOGY',
    description:
      'Distributed cluster topology showing a client submitting SQL to the Coordinator (goose-control and goose-exec), the Coordinator dispatching StageDag plans over TCP protocol v1 to a homogeneous stateless worker pool, workers exchanging shuffled rows via direct TCP multiplexing or object-store shuffle segments, affinity-pinned table scans from shared storage, and credit-paced StageResultBatch streaming back to the Coordinator.',
    caption:
      'Identical stateless workers run any stage; failed stages retry from scan checkpoints or shuffle segments.',
    legend: [
      { label: 'Data / shuffle', kind: 'solid' },
      { label: 'Control (TCP v1)', kind: 'dashed' },
      { label: 'Query & result', kind: 'accent' },
      { label: 'Shared storage', kind: 'box-storage' },
    ],
    zones: [
      {
        id: 'zone-workers',
        label: 'STATELESS WORKER POOL',
        badge: 'identical binary · any stage',
        col: 0,
        row: 1,
        colSpan: 3,
        rowSpan: 1,
        tone: 'subtle',
      },
      {
        id: 'zone-storage',
        label: 'SHARED STORAGE',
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
        title: 'Client',
        tag: 'HTTP · CLI · SDK',
        detail: 'SQL jobs · bounded pull',
        col: 0,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'coordinator',
        title: 'Coordinator',
        tag: 'goose-control · goose-exec',
        detail: 'StageDag · rendezvous (c = 1.25) · AQE · credentials',
        col: 1,
        row: 0,
        colSpan: 2,
        tone: 'accent',
      },
      {
        id: 'worker-scan',
        title: 'Worker (scan)',
        tag: 'stateless',
        detail: 'Local cache · HotLocal',
        col: 0,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'worker-exec',
        title: 'Worker (join / agg)',
        tag: 'stateless',
        detail: '64-bucket hash · Bloom / KeyRange',
        col: 1,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'worker-root',
        title: 'Worker (root)',
        tag: 'stateless',
        detail: 'GooseFrame · ResultCredit',
        col: 2,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'table-store',
        title: 'Table Storage',
        tag: 'Parquet · Iceberg · .goose',
        detail: 'worker_ring affinity · replay_off_owner',
        col: 0,
        row: 2,
        colSpan: 2,
        tone: 'storage',
      },
      {
        id: 'shuffle-store',
        title: 'Object-Store Shuffle',
        tag: 'Segments · Manifests',
        detail: 'Immutable · p95 hedge <=5%',
        col: 2,
        row: 2,
        tone: 'storage',
      },
    ],
    edges: [
      { from: 'client', to: 'coordinator', style: 'accent', label: 'SQL / Job API' },
      { from: 'coordinator', to: 'worker-scan', fromSide: 'bottom', toSide: 'top', style: 'dashed', label: 'EncodedStageScan' },
      { from: 'coordinator', to: 'worker-exec', fromSide: 'bottom', toSide: 'top', style: 'dashed', label: 'StageDag · AQE' },
      { from: 'worker-root', to: 'coordinator', fromSide: 'top', toSide: 'bottom', style: 'accent', label: 'ResultBatch / Credit' },
      { from: 'worker-scan', to: 'worker-exec', style: 'solid', bidirectional: true, label: 'TCP Mux' },
      { from: 'worker-exec', to: 'worker-root', style: 'solid', label: 'MuxChunk' },
      { from: 'table-store', to: 'worker-scan', fromSide: 'top', toSide: 'bottom', style: 'solid', label: 'Affinity scans' },
      { from: 'worker-exec', to: 'shuffle-store', fromSide: 'bottom', toSide: 'top', style: 'solid', bidirectional: true, label: 'Segments' },
    ],
  },

  {
    id: 'memory-and-spill',
    layout: 'topology',
    cols: 3,
    rows: 3,
    title: 'Memory Pool & Disk Spill',
    subtitle: 'RAII reservations · SpillArbiter · DiskSpillRuntime',
    badge: 'TOPOLOGY',
    description:
      'Memory management topology showing the three-level MemoryPool hierarchy (Worker Root backed by cgroup ContainerMemory, Query Pool, Stage Pool), operator reservation admission branching to in-memory execution backed by jemalloc or refusal routed to SpillArbiter, DiskSpillRuntime writing 4 MiB LZ4+CRC32 chunks with Unix flock under --scratch-dir, and partitioned read-back via Grace hash join and external merge.',
    caption:
      'available_bytes() walks all ancestor pools; dropping any RAII reservation returns bytes immediately.',
    legend: [
      { label: 'Spill & data', kind: 'solid' },
      { label: 'Budget / control', kind: 'dashed' },
      { label: 'Admitted', kind: 'accent' },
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
        tag: 'cgroup',
        detail: 'Node budget · stages · shuffle',
        col: 0,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'query-pool',
        title: 'Query Pool',
        tag: 'MemoryPool',
        detail: 'Per-query · checks ancestors',
        col: 0,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'stage-pool',
        title: 'Stage Pool',
        tag: 'RAII Guard',
        detail: 'Per-stage · drop frees bytes',
        col: 0,
        row: 2,
        tone: 'surface',
      },
      {
        id: 'in-memory',
        title: 'In-Memory Exec',
        tag: 'Admitted',
        detail: 'RowVector · shared counted once',
        col: 1,
        row: 0,
        tone: 'surface',
      },
      {
        id: 'reserve',
        title: 'Operator Reserve',
        tag: 'goose-exec',
        detail: 'Reserve before alloc',
        col: 1,
        row: 1,
        tone: 'accent',
      },
      {
        id: 'spill-arbiter',
        title: 'Spill Arbiter',
        tag: 'spill_arbiter.rs',
        detail: 'Sort · Agg (4–64-way) · Grace Join',
        col: 1,
        row: 2,
        tone: 'warn',
      },
      {
        id: 'allocator',
        title: 'Allocator',
        tag: 'jemalloc · Arrow',
        detail: 'Background purge · release cb',
        col: 2,
        row: 0,
        tone: 'subtle',
      },
      {
        id: 'grace-merge',
        title: 'Grace Join & Merge',
        tag: 'GracePull',
        detail: '1 partition · work stealing',
        col: 2,
        row: 1,
        tone: 'surface',
      },
      {
        id: 'disk-spill',
        title: 'DiskSpillRuntime',
        tag: 'goose-io',
        detail: '4 MiB LZ4+CRC32 · flock',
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
      { from: 'spill-arbiter', to: 'disk-spill', style: 'solid', label: '4 MiB LZ4+CRC32' },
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
