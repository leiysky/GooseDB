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

export interface CodecSpec {
  id: string
  label: string
  labelZh: string
  rCodec: number // effective single-core encode+decode MB/s
  rComp: number
  rDecomp: number
  typicalRatio: number
}

export const CODECS: CodecSpec[] = [
  {
    id: 'lz4-g4',
    label: 'LZ4 (Graviton4 measured)',
    labelZh: 'LZ4（Graviton4 实测）',
    rCodec: 475,
    rComp: 636,
    rDecomp: 1880,
    typicalRatio: 2.42,
  },
  {
    id: 'snappy',
    label: 'Snappy (~400 MB/s)',
    labelZh: 'Snappy（~400 MB/s）',
    rCodec: 400,
    rComp: 535,
    rDecomp: 1600,
    typicalRatio: 2.08,
  },
  {
    id: 'zstd1',
    label: 'Zstd -1 (~390 MB/s)',
    labelZh: 'Zstd -1（~390 MB/s）',
    rCodec: 390,
    rComp: 520,
    rDecomp: 1600,
    typicalRatio: 2.89,
  },
  {
    id: 'zstd3',
    label: 'Zstd -3 (~230 MB/s)',
    labelZh: 'Zstd -3 默认档（~230 MB/s）',
    rCodec: 230,
    rComp: 270,
    rDecomp: 1550,
    typicalRatio: 3.05,
  },
  {
    id: 'gzip1',
    label: 'gzip -1 (~78 MB/s)',
    labelZh: 'gzip -1（~78 MB/s）',
    rCodec: 78,
    rComp: 100,
    rDecomp: 395,
    typicalRatio: 2.74,
  },
]

export interface RegimeAnchor {
  id: string
  bwPerCore: number // MB/s/core
  ratio: number
  shortEn: string
  shortZh: string
  detailEn: string
  detailZh: string
  measuredAlwaysPct: number
  measuredAutoPct: number
}

export const REGIME_ANCHORS: RegimeAnchor[] = [
  {
    id: 'throttled',
    bwPerCore: 73,
    ratio: 2.42,
    shortEn: '2.33G throttled',
    shortZh: '2.33G 限流节点',
    detailEn: '4×i8g.xlarge 2+2 cross-AZ (Node 0 burst-exhausted 2.33 Gbps, 73 MB/s/core)',
    detailZh: '4×i8g.xlarge 2+2 跨 AZ（Node 0 突发耗尽至 2.33 Gbps，73 MB/s/核）',
    measuredAlwaysPct: -10.5,
    measuredAutoPct: -15.4,
  },
  {
    id: '4xxl',
    bwPerCore: 310,
    ratio: 2.42,
    shortEn: '4×i8g.xl 10G',
    shortZh: '4×i8g.xl 10G',
    detailEn: '4×i8g.xlarge same-AZ (9.93 Gbps, 310 MB/s/core, 121 queries)',
    detailZh: '4×i8g.xlarge 同 AZ（9.93 Gbps，310 MB/s/核，121 题全量）',
    measuredAlwaysPct: 6.4,
    measuredAutoPct: 0.5,
  },
  {
    id: '2xc7gn',
    bwPerCore: 589,
    ratio: 2.42,
    shortEn: '2×c7gn 38G',
    shortZh: '2×c7gn 38G',
    detailEn: '2×c7gn.2xlarge warm cache (37.70 Gbps, 589 MB/s/core, 8 zero-disk queries)',
    detailZh: '2×c7gn.2xlarge 热缓存（37.70 Gbps，589 MB/s/核，8 题零盘读）',
    measuredAlwaysPct: 21.4,
    measuredAutoPct: -1.2,
  },
  {
    id: '8xl',
    bwPerCore: 621,
    ratio: 2.42,
    shortEn: '8×i8g.lg 10G',
    shortZh: '8×i8g.lg 10G',
    detailEn: '8×i8g.large same-AZ (9.93 Gbps / 2 cores = 621 MB/s/core, 80 Gbps agg, 121 queries)',
    detailZh: '8×i8g.large 同 AZ（9.93 Gbps / 2 核 = 621 MB/s/核，聚合 80G，121 题）',
    measuredAlwaysPct: 4.2,
    measuredAutoPct: -1.4,
  },
]

export interface QueryRatioRef {
  name: string
  ratio: number
}

// Measured on 4×i8g.xlarge SF100 Graviton4 (exact LZ4 raw/encoded ratio)
export const QUERY_RATIO_REFS: QueryRatioRef[] = [
  { name: 'Q22', ratio: 1.6 },
  { name: 'DS04', ratio: 1.84 },
  { name: 'Q09', ratio: 2.05 },
  { name: 'DS67', ratio: 2.83 },
  { name: 'DS51', ratio: 3.07 },
  { name: 'DS38', ratio: 4.02 },
]

export interface ClusterRun {
  id: string
  shortEn: string
  shortZh: string
  subEn: string
  subZh: string
  bwLabelEn: string
  bwLabelZh: string
  queriesEn: string
  queriesZh: string
  bwPerCore: number // ordering metric; mixed uses bottleneck 73
  belowBreakeven: boolean
  offS: number
  alwaysS: number
  autoS: number
  alwaysCompCpuS: number
  autoCompCpuS: number
  noteEn: string
  noteZh: string
}

// All five live AWS EC2 multi-node runs on the identical engine binary (all verified row-for-row).
export const CLUSTER_RUNS: ClusterRun[] = [
  {
    id: 'cross-az',
    shortEn: '4×i8g.xl 2+2',
    shortZh: '4×i8g.xl 跨 AZ',
    subEn: '73 + 3×310 MB/s/c',
    subZh: '73 + 3×310 MB/s/核',
    bwLabelEn: '1×2.33G (73) + 3×10G (310 MB/s/c)',
    bwLabelZh: '1 机 2.33G（73）+ 3 机 10G（310 MB/s/核）',
    queriesEn: '11 heavy queries',
    queriesZh: '11 道重题',
    bwPerCore: 73,
    belowBreakeven: true,
    offS: 79.27,
    alwaysS: 70.92,
    autoS: 67.09,
    alwaysCompCpuS: 61.71,
    autoCompCpuS: 29.76,
    noteEn: 'Auto compresses only the throttled edges (−51.8% CPU vs Always-On) and beats both Off (−15.4%) and Always-On (−5.4%).',
    noteZh: '自适应只压被限流的慢边（压缩 CPU 比常开少 51.8%），同时赢下全关（−15.4%）与常开（−5.4%）。',
  },
  {
    id: '4xxl-sameaz',
    shortEn: '4×i8g.xl 10G',
    shortZh: '4×i8g.xl 同 AZ',
    subEn: '310 MB/s/c',
    subZh: '310 MB/s/核',
    bwLabelEn: '9.93 Gbps (310 MB/s/core)',
    bwLabelZh: '9.93 Gbps（310 MB/s/核）',
    queriesEn: '121 queries (SF100)',
    queriesZh: '121 题全量',
    bwPerCore: 310,
    belowBreakeven: false,
    offS: 171.68,
    alwaysS: 182.64,
    autoS: 172.49,
    alwaysCompCpuS: 105.96,
    autoCompCpuS: 0.76,
    noteEn: 'Just past the 279 MB/s/c tipping point: Always-On burns 106 core-s (+6.4%); Auto stays 99.6% off (0.76 core-s).',
    noteZh: '刚越过 279 MB/s/核 盈亏线：常开白烧 106 核·秒慢 6.4%，自适应 99.6% 自动关闭（0.76 核·秒）。',
  },
  {
    id: '2x2xl-sameaz',
    shortEn: '2×i8g.2xl 12G',
    shortZh: '2×i8g.2xl 同 AZ',
    subEn: '11.9G · 50% local',
    subZh: '11.9G · 50% 本机',
    bwLabelEn: '11.91 Gbps (50% local, 5G/flow cap)',
    bwLabelZh: '11.91 Gbps（50% 本机，单流 5G 封顶）',
    queriesEn: '11 heavy queries',
    queriesZh: '11 道重题',
    bwPerCore: 372,
    belowBreakeven: false,
    offS: 73.53,
    alwaysS: 84.8,
    autoS: 76.64,
    alwaysCompCpuS: 53.45,
    autoCompCpuS: 9.52,
    noteEn: 'Always-On regresses +15.3%; Auto cuts compress CPU by 82.2% (residual 9.52 core-s from EC2 5 Gbps single-flow bursts).',
    noteZh: '常开净慢 15.3%；自适应砍掉 82.2% 压缩 CPU（残留 9.52 核·秒来自 EC2 单流 5 Gbps 封顶）。',
  },
  {
    id: '2xc7gn-warm',
    shortEn: '2×c7gn 38G',
    shortZh: '2×c7gn 热缓存',
    subEn: '589 MB/s/c',
    subZh: '589 MB/s/核',
    bwLabelEn: '37.70 Gbps (589 MB/s/core, zero disk)',
    bwLabelZh: '37.70 Gbps（589 MB/s/核，纯零盘读）',
    queriesEn: '8 heavy queries',
    queriesZh: '8 道重题（零盘读）',
    bwPerCore: 589,
    belowBreakeven: false,
    offS: 50.26,
    alwaysS: 61.0,
    autoS: 49.67,
    alwaysCompCpuS: 57.35,
    autoCompCpuS: 0.0,
    noteEn: 'Past the 475 MB/s/c zero-byte wall with disk I/O removed: Always-On slows 8/8 (+21.4%); Auto uses 0.00 core-s.',
    noteZh: '越过 475 MB/s/核 零字节墙且剔除盘读：常开 8 题全慢 +21.4%，自适应 0.00 核·秒零误压。',
  },
  {
    id: '8xl-sameaz',
    shortEn: '8×i8g.lg 10G',
    shortZh: '8×i8g.lg 同 AZ',
    subEn: '621 MB/s/c',
    subZh: '621 MB/s/核',
    bwLabelEn: '9.93 Gbps / 2c (621 MB/s/c, 80G agg)',
    bwLabelZh: '9.93 Gbps / 2 核（621 MB/s/核，聚合 80G）',
    queriesEn: '121 queries (SF100)',
    queriesZh: '121 题全量',
    bwPerCore: 621,
    belowBreakeven: false,
    offS: 167.35,
    alwaysS: 174.32,
    autoS: 165.03,
    alwaysCompCpuS: 123.72,
    autoCompCpuS: 0.02,
    noteEn: 'Highest per-core bandwidth (2.2× breakeven): Always-On burns 123.7 core-s (+4.2%); Auto stays 99.98% off (0.02 core-s).',
    noteZh: '每核带宽最高（盈亏线 2.2 倍）：常开烧 123.7 核·秒慢 4.2%，自适应 99.98% 关闭（0.02 核·秒）。',
  },
]

export interface QuerySplitRow {
  name: string
  offS: number
  alwaysS: number
  autoS: number
  ratio: number
  rawGb: number
  alwaysCpuS: number
  autoCpuS: number
}

// Stage 2B: 4×i8g.xlarge 2+2 cross-AZ (1 node burst-exhausted 2.33 Gbps + 3 nodes 10 Gbps)
export const CROSS_AZ_QUERIES: QuerySplitRow[] = [
  { name: 'DS64', offS: 6.86, alwaysS: 5.22, autoS: 5.1, ratio: 2.54, rawGb: 4.92, alwaysCpuS: 7.28, autoCpuS: 3.55 },
  { name: 'DS78', offS: 8.24, alwaysS: 6.59, autoS: 6.29, ratio: 2.61, rawGb: 6.22, alwaysCpuS: 9.06, autoCpuS: 4.18 },
  { name: 'Q09', offS: 8.38, alwaysS: 7.13, autoS: 6.73, ratio: 2.05, rawGb: 4.73, alwaysCpuS: 7.48, autoCpuS: 3.85 },
  { name: 'DS75', offS: 7.34, alwaysS: 6.35, autoS: 6.22, ratio: 2.78, rawGb: 3.9, alwaysCpuS: 5.65, autoCpuS: 3.14 },
  { name: 'Q10', offS: 6.03, alwaysS: 5.31, autoS: 4.92, ratio: 2.09, rawGb: 3.16, alwaysCpuS: 4.69, autoCpuS: 2.72 },
  { name: 'Q18', offS: 7.69, alwaysS: 6.83, autoS: 6.35, ratio: 3.08, rawGb: 2.71, alwaysCpuS: 3.72, autoCpuS: 1.9 },
  { name: 'DS23', offS: 4.98, alwaysS: 4.5, autoS: 4.54, ratio: 1.97, rawGb: 1.96, alwaysCpuS: 4.25, autoCpuS: 2.17 },
  { name: 'DS67', offS: 14.71, alwaysS: 13.59, autoS: 12.47, ratio: 2.83, rawGb: 4.43, alwaysCpuS: 6.39, autoCpuS: 3.11 },
  { name: 'DS51', offS: 5.79, alwaysS: 5.66, autoS: 5.5, ratio: 3.07, rawGb: 3.04, alwaysCpuS: 4.19, autoCpuS: 1.63 },
  { name: 'DS11', offS: 3.63, alwaysS: 3.7, autoS: 3.48, ratio: 2.01, rawGb: 2.12, alwaysCpuS: 3.57, autoCpuS: 1.4 },
  { name: 'DS04', offS: 5.63, alwaysS: 6.05, autoS: 5.5, ratio: 1.85, rawGb: 3.04, alwaysCpuS: 5.43, autoCpuS: 2.13 },
]

// Stage 2E: 2×c7gn.2xlarge warm cache (37.70 Gbps, 589 MB/s/core, 8 zero-disk queries)
export const C7GN_WARM_QUERIES: QuerySplitRow[] = [
  { name: 'DS51', offS: 9.26, alwaysS: 9.46, autoS: 9.3, ratio: 3.07, rawGb: 3.15, alwaysCpuS: 5.04, autoCpuS: 0.0 },
  { name: 'DS78', offS: 6.94, alwaysS: 7.11, autoS: 6.42, ratio: 2.65, rawGb: 6.89, alwaysCpuS: 12.22, autoCpuS: 0.0 },
  { name: 'DS23', offS: 4.73, alwaysS: 5.31, autoS: 4.69, ratio: 1.93, rawGb: 2.13, alwaysCpuS: 5.53, autoCpuS: 0.0 },
  { name: 'Q18', offS: 8.76, alwaysS: 10.92, autoS: 8.71, ratio: 3.08, rawGb: 3.27, alwaysCpuS: 5.14, autoCpuS: 0.0 },
  { name: 'DS64', offS: 4.39, alwaysS: 5.72, autoS: 4.39, ratio: 2.54, rawGb: 5.6, alwaysCpuS: 10.32, autoCpuS: 0.0 },
  { name: 'DS04', offS: 5.4, alwaysS: 7.43, autoS: 5.41, ratio: 1.84, rawGb: 3.14, alwaysCpuS: 6.84, autoCpuS: 0.0 },
  { name: 'DS75', offS: 7.35, alwaysS: 10.22, autoS: 7.33, ratio: 2.81, rawGb: 4.53, alwaysCpuS: 8.0, autoCpuS: 0.0 },
  { name: 'DS11', offS: 3.44, alwaysS: 4.83, autoS: 3.42, ratio: 2.01, rawGb: 2.09, alwaysCpuS: 4.28, autoCpuS: 0.0 },
]
