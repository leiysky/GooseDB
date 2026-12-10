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

export interface Sf1000SingleRow {
  q: string
  gooseS: number
  duckS: number
  ratio: number
  gooseRssGib: number
  duckRssGib: number
  gooseCpuS: number
  duckCpuS: number
  gooseReadGib: number
  duckReadGib: number
  /** Initial SF1000 run before 1 TB scale-cliff fixes (null = crashed under ulimit -n 1024). */
  initRatio: number | null
  initRssGib: number | null
}

export interface ClusterScalePoint {
  nodes: number
  cores: number
  memGib: number
  labelZh: string
  labelEn: string
  directTcpTotalS: number
  directTcpMedianS: number
  directTcpQ1S: number
  directTcpSpillGib: number
  s3ShuffleTotalS: number
  s3ShuffleMedianS: number
  s3ShuffleQ1S: number
  s3PutOps: number
  s3GetOps: number
  noteZh: string
  noteEn: string
}

export interface DistCliffCase {
  q: string
  titleZh: string
  titleEn: string
  beforeS: number | null
  beforeStatusZh: string
  beforeStatusEn: string
  beforeShuffleGib: number
  afterDirectTcpS: number
  afterS3ShuffleS?: number
  afterShuffleGib: number
}

export const SF1000_SINGLE_ROWS: Sf1000SingleRow[] = [
  {
    "q": "Q01",
    "gooseS": 16.01,
    "duckS": 18.28,
    "ratio": 0.8759,
    "gooseRssGib": 0.65,
    "duckRssGib": 1.02,
    "gooseCpuS": 238.2,
    "duckCpuS": 291.0,
    "gooseReadGib": 38.78,
    "duckReadGib": 43.3,
    "initRatio": 0.8701,
    "initRssGib": 0.85
  },
  {
    "q": "Q02",
    "gooseS": 2.58,
    "duckS": 4.03,
    "ratio": 0.6413,
    "gooseRssGib": 1.1,
    "duckRssGib": 1.75,
    "gooseCpuS": 30.3,
    "duckCpuS": 61.3,
    "gooseReadGib": 4.18,
    "duckReadGib": 6.43,
    "initRatio": 0.7401,
    "initRssGib": 1.08
  },
  {
    "q": "Q03",
    "gooseS": 16.09,
    "duckS": 21.19,
    "ratio": 0.7595,
    "gooseRssGib": 10.38,
    "duckRssGib": 9.45,
    "gooseCpuS": 232.2,
    "duckCpuS": 333.8,
    "gooseReadGib": 42.63,
    "duckReadGib": 53.46,
    "initRatio": 1.3377,
    "initRssGib": 10.57
  },
  {
    "q": "Q04",
    "gooseS": 8.77,
    "duckS": 14.06,
    "ratio": 0.6236,
    "gooseRssGib": 4.35,
    "duckRssGib": 5.18,
    "gooseCpuS": 101.0,
    "duckCpuS": 221.9,
    "gooseReadGib": 23.47,
    "duckReadGib": 30.89,
    "initRatio": 2.2461,
    "initRssGib": 54.35
  },
  {
    "q": "Q05",
    "gooseS": 19.84,
    "duckS": 25.55,
    "ratio": 0.7765,
    "gooseRssGib": 4.95,
    "duckRssGib": 3.72,
    "gooseCpuS": 273.2,
    "duckCpuS": 404.3,
    "gooseReadGib": 53.55,
    "duckReadGib": 68.87,
    "initRatio": 1.3382,
    "initRssGib": 4.95
  },
  {
    "q": "Q06",
    "gooseS": 8.0,
    "duckS": 9.62,
    "ratio": 0.8315,
    "gooseRssGib": 0.56,
    "duckRssGib": 1.07,
    "gooseCpuS": 104.1,
    "duckCpuS": 139.2,
    "gooseReadGib": 35.32,
    "duckReadGib": 42.74,
    "initRatio": 0.8679,
    "initRssGib": 0.85
  },
  {
    "q": "Q07",
    "gooseS": 23.91,
    "duckS": 25.46,
    "ratio": 0.9391,
    "gooseRssGib": 22.65,
    "duckRssGib": 10.79,
    "gooseCpuS": 320.1,
    "duckCpuS": 401.8,
    "gooseReadGib": 60.18,
    "duckReadGib": 76.57,
    "initRatio": 1.0693,
    "initRssGib": 67.93
  },
  {
    "q": "Q08",
    "gooseS": 34.18,
    "duckS": 27.23,
    "ratio": 1.2555,
    "gooseRssGib": 5.87,
    "duckRssGib": 5.71,
    "gooseCpuS": 456.9,
    "duckCpuS": 428.7,
    "gooseReadGib": 77.6,
    "duckReadGib": 89.76,
    "initRatio": null,
    "initRssGib": null
  },
  {
    "q": "Q09",
    "gooseS": 41.73,
    "duckS": 44.87,
    "ratio": 0.9302,
    "gooseRssGib": 59.39,
    "duckRssGib": 65.36,
    "gooseCpuS": 585.5,
    "duckCpuS": 673.6,
    "gooseReadGib": 80.39,
    "duckReadGib": 89.72,
    "initRatio": null,
    "initRssGib": null
  },
  {
    "q": "Q10",
    "gooseS": 21.46,
    "duckS": 22.91,
    "ratio": 0.9369,
    "gooseRssGib": 19.92,
    "duckRssGib": 19.36,
    "gooseCpuS": 289.0,
    "duckCpuS": 353.8,
    "gooseReadGib": 42.01,
    "duckReadGib": 53.1,
    "initRatio": 1.153,
    "initRssGib": 26.73
  },
  {
    "q": "Q11",
    "gooseS": 2.73,
    "duckS": 5.17,
    "ratio": 0.5288,
    "gooseRssGib": 1.31,
    "duckRssGib": 1.98,
    "gooseCpuS": 28.8,
    "duckCpuS": 62.2,
    "gooseReadGib": 4.57,
    "duckReadGib": 5.13,
    "initRatio": 0.5745,
    "initRssGib": 1.3
  },
  {
    "q": "Q12",
    "gooseS": 10.24,
    "duckS": 12.79,
    "ratio": 0.801,
    "gooseRssGib": 3.57,
    "duckRssGib": 2.86,
    "gooseCpuS": 107.7,
    "duckCpuS": 189.2,
    "gooseReadGib": 32.22,
    "duckReadGib": 38.16,
    "initRatio": 1.1602,
    "initRssGib": 3.62
  },
  {
    "q": "Q13",
    "gooseS": 24.03,
    "duckS": 34.78,
    "ratio": 0.691,
    "gooseRssGib": 23.97,
    "duckRssGib": 57.52,
    "gooseCpuS": 372.4,
    "duckCpuS": 547.4,
    "gooseReadGib": 25.93,
    "duckReadGib": 27.11,
    "initRatio": 0.7003,
    "initRssGib": 23.93
  },
  {
    "q": "Q14",
    "gooseS": 15.79,
    "duckS": 17.93,
    "ratio": 0.8806,
    "gooseRssGib": 7.45,
    "duckRssGib": 16.82,
    "gooseCpuS": 186.8,
    "duckCpuS": 214.8,
    "gooseReadGib": 55.51,
    "duckReadGib": 71.41,
    "initRatio": 0.7637,
    "initRssGib": 7.45
  },
  {
    "q": "Q15",
    "gooseS": 13.1,
    "duckS": 16.15,
    "ratio": 0.8109,
    "gooseRssGib": 6.08,
    "duckRssGib": 13.09,
    "gooseCpuS": 191.4,
    "duckCpuS": 234.5,
    "gooseReadGib": 50.84,
    "duckReadGib": 63.66,
    "initRatio": 0.8186,
    "initRssGib": 6.13
  },
  {
    "q": "Q16",
    "gooseS": 3.68,
    "duckS": 4.93,
    "ratio": 0.7463,
    "gooseRssGib": 4.52,
    "duckRssGib": 14.58,
    "gooseCpuS": 48.3,
    "duckCpuS": 75.1,
    "gooseReadGib": 1.8,
    "duckReadGib": 3.2,
    "initRatio": 8.841,
    "initRssGib": 20.06
  },
  {
    "q": "Q17",
    "gooseS": 17.82,
    "duckS": 21.17,
    "ratio": 0.8418,
    "gooseRssGib": 1.08,
    "duckRssGib": 1.69,
    "gooseCpuS": 178.2,
    "duckCpuS": 316.8,
    "gooseReadGib": 48.54,
    "duckReadGib": 59.43,
    "initRatio": 0.825,
    "initRssGib": 1.08
  },
  {
    "q": "Q18",
    "gooseS": 23.83,
    "duckS": 35.13,
    "ratio": 0.6783,
    "gooseRssGib": 10.62,
    "duckRssGib": 80.94,
    "gooseCpuS": 345.1,
    "duckCpuS": 537.0,
    "gooseReadGib": 21.5,
    "duckReadGib": 23.19,
    "initRatio": 0.7376,
    "initRssGib": 10.65
  },
  {
    "q": "Q19",
    "gooseS": 13.31,
    "duckS": 16.44,
    "ratio": 0.8096,
    "gooseRssGib": 0.96,
    "duckRssGib": 1.18,
    "gooseCpuS": 181.4,
    "duckCpuS": 257.5,
    "gooseReadGib": 54.8,
    "duckReadGib": 65.25,
    "initRatio": 0.8639,
    "initRssGib": 0.96
  },
  {
    "q": "Q20",
    "gooseS": 20.5,
    "duckS": 19.4,
    "ratio": 1.0563,
    "gooseRssGib": 1.46,
    "duckRssGib": 2.51,
    "gooseCpuS": 301.5,
    "duckCpuS": 273.4,
    "gooseReadGib": 61.59,
    "duckReadGib": 74.74,
    "initRatio": 0.8522,
    "initRssGib": 1.74
  },
  {
    "q": "Q21",
    "gooseS": 49.38,
    "duckS": 89.41,
    "ratio": 0.5523,
    "gooseRssGib": 18.47,
    "duckRssGib": 96.94,
    "gooseCpuS": 440.9,
    "duckCpuS": 915.3,
    "gooseReadGib": 97.16,
    "duckReadGib": 115.18,
    "initRatio": 0.562,
    "initRssGib": 34.03
  },
  {
    "q": "Q22",
    "gooseS": 6.04,
    "duckS": 6.33,
    "ratio": 0.9532,
    "gooseRssGib": 5.28,
    "duckRssGib": 8.14,
    "gooseCpuS": 78.0,
    "duckCpuS": 98.4,
    "gooseReadGib": 7.65,
    "duckReadGib": 11.43,
    "initRatio": 1.1428,
    "initRssGib": 5.83
  }
]

// Live 4 -> 8 -> 16 AWS Graviton4 S3 scaling curve (TPC-H SF1000, direct S3 Standard).
export const SF1000_CLUSTER_CURVE: ClusterScalePoint[] = [
  {
    nodes: 4,
    cores: 32,
    memGib: 256,
    labelZh: '4 × i8g.2xlarge',
    labelEn: '4 × i8g.2xlarge',
    directTcpTotalS: 742.94,
    directTcpMedianS: 28.27,
    directTcpQ1S: 21.41,
    directTcpSpillGib: 46.89,
    s3ShuffleTotalS: 957.89,
    s3ShuffleMedianS: 33.26,
    s3ShuffleQ1S: 21.02,
    s3PutOps: 26533,
    s3GetOps: 31550,
    noteZh: '32 物理核 / 256 GiB：直连 TCP 742.94s（落盘 46.89 GiB）；S3 对象 Shuffle 957.89s（+28.9%，全 22 题 0 本地落盘，Q18 85.74s 反超直连 TCP 的 100.64s）',
    noteEn: '32 physical cores / 256 GiB: Direct TCP 742.94 s (46.89 GiB spill); S3 Object Shuffle 957.89 s (+28.9%, 0.00 GiB local spill, Q18 85.74 s beats Direct TCP 100.64 s)',
  },
  {
    nodes: 8,
    cores: 64,
    memGib: 512,
    labelZh: '8 × i8g.2xlarge',
    labelEn: '8 × i8g.2xlarge',
    directTcpTotalS: 409.26,
    directTcpMedianS: 14.47,
    directTcpQ1S: 11.10,
    directTcpSpillGib: 1.00,
    s3ShuffleTotalS: 591.77,
    s3ShuffleMedianS: 21.37,
    s3ShuffleQ1S: 11.59,
    s3PutOps: 27245,
    s3GetOps: 46009,
    noteZh: '64 物理核 / 512 GiB：直连 TCP 409.26s（1.82× 加速 / 91% 效率，中位数 14.47s / 98% 效率，Q01 11.10s / 96% 效率，仅 1.00 GiB 落盘）；S3 对象 Shuffle 591.77s（4.60 万次 GET）',
    noteEn: '64 physical cores / 512 GiB: Direct TCP 409.26 s (1.82× speedup / 91% efficiency, median 14.47 s, Q01 11.10 s / 96% efficiency, 1.00 GiB spill); S3 Object Shuffle 591.77 s (46.0k GETs)',
  },
  {
    nodes: 16,
    cores: 128,
    memGib: 1024,
    labelZh: '16 × i8g.2xlarge',
    labelEn: '16 × i8g.2xlarge',
    directTcpTotalS: 307.20,
    directTcpMedianS: 10.71,
    directTcpQ1S: 7.40,
    directTcpSpillGib: 0.00,
    s3ShuffleTotalS: 516.73,
    s3ShuffleMedianS: 17.77,
    s3ShuffleQ1S: 7.52,
    s3PutOps: 28765,
    s3GetOps: 101145,
    noteZh: '128 物理核 / 1 TiB：直连 TCP 307.20s（5.1 分钟跑完 22 题，2.42× / 60% 效率，全程 0 落盘，Q01 7.40s / 8.11 亿行/秒）；S3 对象 Shuffle 516.73s（总读取量持平但 GET 扇出涨至 10.11 万次）',
    noteEn: '128 physical cores / 1 TiB: Direct TCP 307.20 s (5.1 min for all 22 queries, 2.42× / 60% efficiency, 0.00 GiB spill, Q01 7.40 s / 811M rows/s); S3 Object Shuffle 516.73 s (flat byte volume, GET fan-out climbs to 101.1k)',
  },
]
