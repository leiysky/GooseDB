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

export interface TimelineMilestone {
  x: number
  yLabel: number
  zh: string
  en: string
}

export type FormatScore = 'yes' | 'partly' | 'no'

export interface FormatRow {
  name: string
  scores: [FormatScore, FormatScore, FormatScore, FormatScore]
  noteZh: string
  noteEn: string
  dashedTop?: boolean
}

export const PROLOGUE_TIMELINE_YEARS = [
  2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026, 2027,
] as const

export const PROLOGUE_DUCKDB_MILESTONES: TimelineMilestone[] = [
  { x: 285.0, yLabel: 46, zh: '0.1 预览版', en: '0.1 preview' },
  { x: 400.0, yLabel: 84, zh: '改为推模型', en: 'push-based' },
  { x: 455.0, yLabel: 46, zh: '外存 hash join', en: 'out-of-core join' },
  { x: 522.5, yLabel: 84, zh: '外存聚合', en: 'external agg' },
  { x: 655.0, yLabel: 46, zh: 'Scales', en: 'Scales' },
]

export const PROLOGUE_CLICKHOUSE_MILESTONES: TimelineMilestone[] = [
  { x: 132.5, yLabel: 136, zh: '开源，右表全进内存', en: 'open source, right table in RAM' },
  { x: 300.0, yLabel: 174, zh: 'partial merge / 右表落盘', en: 'partial merge, spill' },
  { x: 457.5, yLabel: 136, zh: 'grace hash（实验）', en: 'grace hash (exp.)' },
  { x: 557.5, yLabel: 174, zh: '两表换序', en: '2-table swap' },
  { x: 595.0, yLabel: 136, zh: '多表重排', en: 'join reorder' },
  { x: 625.0, yLabel: 120, zh: '自动统计', en: 'auto stats' },
]

export const PROLOGUE_SCALE_PARAMS = {
  X0: 0,
  X1: 6,
  Y0: -2,
  Y1: 4,
  R: 2,
  MEM_LIMIT_GB: 64,
  SPILL_LIMIT_GB: 128,
  TCP_LIMIT_GB: 4096,
  DEFAULT_SLIDER: 230,
  SLIDER_MAX: 600,
} as const

export const PROLOGUE_FORMAT_ROWS: FormatRow[] = [
  {
    name: 'CSV',
    scores: ['yes', 'no', 'no', 'partly'],
    noteZh: '没有类型和统计，每次全量解析',
    noteEn: 'no types or stats; full parse every time',
  },
  {
    name: 'JSON',
    scores: ['yes', 'no', 'no', 'partly'],
    noteZh: '字段名每行重复，数字精度看解析器',
    noteEn: 'field names repeated per row; precision up to the parser',
  },
  {
    name: 'Parquet',
    scores: ['yes', 'partly', 'partly', 'no'],
    noteZh: 'footer 在末尾多一次往返；页索引可选',
    noteEn: 'footer at end = extra round trip; page index optional',
  },
  {
    name: 'MergeTree',
    scores: ['no', 'partly', 'yes', 'partly'],
    noteZh: '8,192 行颗粒稀疏索引；Too many parts；格式封闭',
    noteEn: '8,192-row granules; "Too many parts"; closed format',
  },
  {
    name: '?',
    scores: ['yes', 'yes', 'yes', 'yes'],
    noteZh: '今天还没有人做到',
    noteEn: 'nobody has built it yet',
    dashedTop: true,
  },
]
