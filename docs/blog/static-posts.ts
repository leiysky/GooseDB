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

import type { Post } from '../.vitepress/blog'

export const STATIC_POSTS_EN: Post[] = [
  {
    title: 'Why prefetch made our queries slower',
    url: '/blog/prefetch/en.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['performance', 'execution', 'storage'],
    summary:
      'A five-version prefetch PR that looked like free overlap on paper, why 17 queries regressed in a full 121-query re-check, and how NVMe page-cache behavior broke textbook assumptions.',
    translation: '/blog/prefetch/zh.html',
  },
  {
    title: 'How do we know it actually got faster?',
    url: '/blog/benchmark-faster/en.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['benchmarks', 'performance', 'engineering'],
    summary:
      'Why a clean-looking speedup turned up 17 steady regressions in a full 121-query re-check: paired comparisons, heavy-tailed noise, multiple comparisons, machine drift, and the regression gate we built around them.',
    translation: '/blog/benchmark-faster/zh.html',
  },
  {
    title: 'Giving a query a heart monitor',
    url: '/blog/query-heart-monitor/en.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['execution', 'engineering', 'performance'],
    summary:
      'EXPLAIN ANALYZE gives totals, not the heartbeat. How we designed cumulative edge-flow sampling, measured its overhead, and caught a real single-threaded bug in TPC-H Q9.',
    translation: '/blog/query-heart-monitor/zh.html',
  },
  {
    title: 'Cardinality estimation: the annoying part of join ordering',
    url: '/blog/cardinality-estimation/en.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['optimizer', 'storage', 'performance'],
    summary:
      'Same TPC-H Q05 Parquet files, 4,000× apart estimates across entry points: classic independence and containment assumptions, error propagation in join trees, and lakehouse stats.',
    translation: '/blog/cardinality-estimation/zh.html',
  },
]

export const STATIC_POSTS_ZH: Post[] = [
  {
    title: '为什么 prefetch 反而让查询变慢',
    url: '/blog/prefetch/zh.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['performance', 'execution', 'storage'],
    summary:
      '一个改了五版后亲手关闭的预读 PR：教科书里稳赚不赔的后台预读，为什么在全量 121 题复测里让 17 道查询变慢，以及它违背了哪些默认前提。',
    translation: '/blog/prefetch/en.html',
  },
  {
    title: '怎么判定真的变快了',
    url: '/blog/benchmark-faster/zh.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['benchmarks', 'performance', 'engineering'],
    summary:
      '一次看起来很漂亮的提速，为什么在全量复测里冒出 17 个稳定回退：配对比较、长尾噪声、多重比较和机器漂移，以及我们据此定下的回退门槛。',
    translation: '/blog/benchmark-faster/en.html',
  },
  {
    title: '给查询装上心电图',
    url: '/blog/query-heart-monitor/zh.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['execution', 'engineering', 'performance'],
    summary:
      'EXPLAIN ANALYZE 只给出总面积，看不到执行过程中的脉搏：累计计数器采样格式的设计、采样开销实测，以及在真实 TPC-H Q1/Q9 trace 里顺手抓到一个单线程 bug。',
    translation: '/blog/query-heart-monitor/en.html',
  },
  {
    title: 'join order 里烦人的基数估算',
    url: '/blog/cardinality-estimation/zh.html',
    date: '2026-12-07',
    author: ['goosedb-team'],
    tags: ['optimizer', 'storage', 'performance'],
    summary:
      '同一批 TPC-H Q05 Parquet 文件，不同入口的基数估算竟相差 4,000 倍：拆解经典估算假设、误差在 join tree 中的放大，以及湖格式真正能提供的统计信息。',
    translation: '/blog/cardinality-estimation/en.html',
  },
]
