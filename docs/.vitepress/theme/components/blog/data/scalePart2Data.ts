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
    "gooseS": 14.74,
    "duckS": 16.79,
    "ratio": 0.8781,
    "gooseRssGib": 0.65,
    "duckRssGib": 1.0,
    "gooseCpuS": 219.0,
    "duckCpuS": 267.6,
    "gooseReadGib": 38.78,
    "duckReadGib": 43.43,
    "initRatio": 0.8701,
    "initRssGib": 0.85
  },
  {
    "q": "Q02",
    "gooseS": 2.29,
    "duckS": 3.51,
    "ratio": 0.6531,
    "gooseRssGib": 1.08,
    "duckRssGib": 1.75,
    "gooseCpuS": 28.1,
    "duckCpuS": 53.1,
    "gooseReadGib": 4.18,
    "duckReadGib": 6.44,
    "initRatio": 0.7401,
    "initRssGib": 1.08
  },
  {
    "q": "Q03",
    "gooseS": 14.41,
    "duckS": 17.09,
    "ratio": 0.8437,
    "gooseRssGib": 10.37,
    "duckRssGib": 9.44,
    "gooseCpuS": 207.8,
    "duckCpuS": 269.6,
    "gooseReadGib": 42.63,
    "duckReadGib": 53.59,
    "initRatio": 1.3377,
    "initRssGib": 10.57
  },
  {
    "q": "Q04",
    "gooseS": 7.95,
    "duckS": 11.4,
    "ratio": 0.6973,
    "gooseRssGib": 4.35,
    "duckRssGib": 5.17,
    "gooseCpuS": 92.5,
    "duckCpuS": 180.5,
    "gooseReadGib": 23.47,
    "duckReadGib": 30.97,
    "initRatio": 2.2461,
    "initRssGib": 54.35
  },
  {
    "q": "Q05",
    "gooseS": 18.44,
    "duckS": 21.16,
    "ratio": 0.8716,
    "gooseRssGib": 4.78,
    "duckRssGib": 3.83,
    "gooseCpuS": 254.2,
    "duckCpuS": 334.5,
    "gooseReadGib": 53.55,
    "duckReadGib": 72.96,
    "initRatio": 1.3382,
    "initRssGib": 4.95
  },
  {
    "q": "Q06",
    "gooseS": 8.0,
    "duckS": 9.67,
    "ratio": 0.8279,
    "gooseRssGib": 0.56,
    "duckRssGib": 1.07,
    "gooseCpuS": 98.8,
    "duckCpuS": 114.3,
    "gooseReadGib": 35.32,
    "duckReadGib": 43.08,
    "initRatio": 0.8679,
    "initRssGib": 0.85
  },
  {
    "q": "Q07",
    "gooseS": 20.98,
    "duckS": 20.9,
    "ratio": 1.0037,
    "gooseRssGib": 22.66,
    "duckRssGib": 10.79,
    "gooseCpuS": 281.4,
    "duckCpuS": 303.2,
    "gooseReadGib": 60.18,
    "duckReadGib": 78.95,
    "initRatio": 1.0693,
    "initRssGib": 67.93
  },
  {
    "q": "Q08",
    "gooseS": 28.42,
    "duckS": 23.26,
    "ratio": 1.222,
    "gooseRssGib": 5.88,
    "duckRssGib": 5.71,
    "gooseCpuS": 381.7,
    "duckCpuS": 351.5,
    "gooseReadGib": 77.6,
    "duckReadGib": 90.11,
    "initRatio": null,
    "initRssGib": null
  },
  {
    "q": "Q09",
    "gooseS": 35.15,
    "duckS": 35.15,
    "ratio": 0.9999,
    "gooseRssGib": 59.39,
    "duckRssGib": 65.38,
    "gooseCpuS": 489.6,
    "duckCpuS": 553.9,
    "gooseReadGib": 80.39,
    "duckReadGib": 89.96,
    "initRatio": null,
    "initRssGib": null
  },
  {
    "q": "Q10",
    "gooseS": 19.46,
    "duckS": 19.44,
    "ratio": 1.0009,
    "gooseRssGib": 19.91,
    "duckRssGib": 19.39,
    "gooseCpuS": 274.3,
    "duckCpuS": 300.3,
    "gooseReadGib": 42.01,
    "duckReadGib": 53.48,
    "initRatio": 1.153,
    "initRssGib": 26.73
  },
  {
    "q": "Q11",
    "gooseS": 2.41,
    "duckS": 4.27,
    "ratio": 0.5633,
    "gooseRssGib": 1.28,
    "duckRssGib": 2.14,
    "gooseCpuS": 26.2,
    "duckCpuS": 52.4,
    "gooseReadGib": 4.57,
    "duckReadGib": 5.14,
    "initRatio": 0.5745,
    "initRssGib": 1.3
  },
  {
    "q": "Q12",
    "gooseS": 9.53,
    "duckS": 11.02,
    "ratio": 0.8645,
    "gooseRssGib": 3.54,
    "duckRssGib": 2.85,
    "gooseCpuS": 98.1,
    "duckCpuS": 164.6,
    "gooseReadGib": 32.22,
    "duckReadGib": 38.31,
    "initRatio": 1.1602,
    "initRssGib": 3.62
  },
  {
    "q": "Q13",
    "gooseS": 22.94,
    "duckS": 30.05,
    "ratio": 0.7635,
    "gooseRssGib": 25.1,
    "duckRssGib": 57.44,
    "gooseCpuS": 352.4,
    "duckCpuS": 471.6,
    "gooseReadGib": 25.93,
    "duckReadGib": 27.34,
    "initRatio": 0.7003,
    "initRssGib": 23.93
  },
  {
    "q": "Q14",
    "gooseS": 15.09,
    "duckS": 17.54,
    "ratio": 0.8607,
    "gooseRssGib": 7.46,
    "duckRssGib": 16.8,
    "gooseCpuS": 174.2,
    "duckCpuS": 195.0,
    "gooseReadGib": 55.51,
    "duckReadGib": 70.51,
    "initRatio": 0.7637,
    "initRssGib": 7.45
  },
  {
    "q": "Q15",
    "gooseS": 12.53,
    "duckS": 15.74,
    "ratio": 0.7957,
    "gooseRssGib": 6.11,
    "duckRssGib": 13.34,
    "gooseCpuS": 174.8,
    "duckCpuS": 201.0,
    "gooseReadGib": 50.84,
    "duckReadGib": 63.97,
    "initRatio": 0.8186,
    "initRssGib": 6.13
  },
  {
    "q": "Q16",
    "gooseS": 3.18,
    "duckS": 4.05,
    "ratio": 0.7868,
    "gooseRssGib": 4.48,
    "duckRssGib": 14.6,
    "gooseCpuS": 41.5,
    "duckCpuS": 61.8,
    "gooseReadGib": 1.8,
    "duckReadGib": 3.19,
    "initRatio": 8.841,
    "initRssGib": 20.06
  },
  {
    "q": "Q17",
    "gooseS": 16.34,
    "duckS": 20.5,
    "ratio": 0.7974,
    "gooseRssGib": 1.07,
    "duckRssGib": 1.65,
    "gooseCpuS": 167.4,
    "duckCpuS": 262.7,
    "gooseReadGib": 48.54,
    "duckReadGib": 62.41,
    "initRatio": 0.825,
    "initRssGib": 1.08
  },
  {
    "q": "Q18",
    "gooseS": 20.28,
    "duckS": 28.09,
    "ratio": 0.7218,
    "gooseRssGib": 10.62,
    "duckRssGib": 80.8,
    "gooseCpuS": 292.4,
    "duckCpuS": 431.5,
    "gooseReadGib": 21.5,
    "duckReadGib": 23.22,
    "initRatio": 0.7376,
    "initRssGib": 10.65
  },
  {
    "q": "Q19",
    "gooseS": 13.3,
    "duckS": 16.03,
    "ratio": 0.8299,
    "gooseRssGib": 0.95,
    "duckRssGib": 1.18,
    "gooseCpuS": 173.4,
    "duckCpuS": 209.4,
    "gooseReadGib": 54.8,
    "duckReadGib": 66.39,
    "initRatio": 0.8639,
    "initRssGib": 0.96
  },
  {
    "q": "Q20",
    "gooseS": 16.04,
    "duckS": 19.58,
    "ratio": 0.8192,
    "gooseRssGib": 1.48,
    "duckRssGib": 2.51,
    "gooseCpuS": 226.8,
    "duckCpuS": 215.7,
    "gooseReadGib": 61.59,
    "duckReadGib": 78.46,
    "initRatio": 0.8522,
    "initRssGib": 1.74
  },
  {
    "q": "Q21",
    "gooseS": 40.49,
    "duckS": 69.46,
    "ratio": 0.5828,
    "gooseRssGib": 18.48,
    "duckRssGib": 96.95,
    "gooseCpuS": 377.2,
    "duckCpuS": 727.5,
    "gooseReadGib": 97.17,
    "duckReadGib": 118.72,
    "initRatio": 0.562,
    "initRssGib": 34.03
  },
  {
    "q": "Q22",
    "gooseS": 4.12,
    "duckS": 4.81,
    "ratio": 0.8571,
    "gooseRssGib": 5.28,
    "duckRssGib": 8.14,
    "gooseCpuS": 50.0,
    "duckCpuS": 74.0,
    "gooseReadGib": 7.65,
    "duckReadGib": 9.38,
    "initRatio": 1.1428,
    "initRssGib": 5.83
  }
]

// Live 4 -> 8 -> 16 AWS Graviton4 S3 scaling curve (TPC-H SF1000, direct S3 Standard, commit 6177eea9).
export const SF1000_CLUSTER_CURVE: ClusterScalePoint[] = [
  {
    nodes: 4,
    cores: 32,
    memGib: 256,
    labelZh: '4 × i8g.2xlarge',
    labelEn: '4 × i8g.2xlarge',
    directTcpTotalS: 719.70,
    directTcpMedianS: 26.99,
    directTcpQ1S: 21.67,
    directTcpSpillGib: 11.10,
    s3ShuffleTotalS: 923.62,
    s3ShuffleMedianS: 32.81,
    s3ShuffleQ1S: 19.79,
    s3PutOps: 26530,
    s3GetOps: 31619,
    noteZh: '32 物理核 / 256 GiB：直连 TCP 719.70s（落盘 11.10 GiB，按核 LZ4 将 233.1 GiB 线缆压至 95.7 GiB）；S3 对象 Shuffle 923.62s（+28.3%，全 22 题 0 本地落盘，Q18 93.02s 胜直连 TCP 101.47s）',
    noteEn: '32 physical cores / 256 GiB: Direct TCP 719.70 s (11.10 GiB spill, core-scaled LZ4 233.1 -> 95.7 GiB wire); S3 Object Shuffle 923.62 s (+28.3%, 0.00 GiB spill, Q18 93.02 s beats Direct TCP 101.47 s)',
  },
  {
    nodes: 8,
    cores: 64,
    memGib: 512,
    labelZh: '8 × i8g.2xlarge',
    labelEn: '8 × i8g.2xlarge',
    directTcpTotalS: 438.78,
    directTcpMedianS: 15.09,
    directTcpQ1S: 12.56,
    directTcpSpillGib: 0.00,
    s3ShuffleTotalS: 543.11,
    s3ShuffleMedianS: 19.51,
    s3ShuffleQ1S: 11.38,
    s3PutOps: 27246,
    s3GetOps: 46053,
    noteZh: '64 物理核 / 512 GiB：直连 TCP 438.78s（1.64× 加速 / 82% 效率，中位数 15.09s / 89% 效率，Q01 12.56s / 86% 效率，0.00 GiB 落盘）；S3 对象 Shuffle 543.11s（+23.8%，4.61 万次 GET，Q18 45.20s 略快于直连 TCP 52.62s）',
    noteEn: '64 physical cores / 512 GiB: Direct TCP 438.78 s (1.64× speedup / 82% efficiency, median 15.09 s / 89%, Q01 12.56 s / 86%, 0.00 GiB spill); S3 Object Shuffle 543.11 s (+23.8%, 46.1k GETs, Q18 45.20 s edges Direct TCP 52.62 s)',
  },
  {
    nodes: 16,
    cores: 128,
    memGib: 1024,
    labelZh: '16 × i8g.2xlarge',
    labelEn: '16 × i8g.2xlarge',
    directTcpTotalS: 288.06,
    directTcpMedianS: 10.33,
    directTcpQ1S: 7.08,
    directTcpSpillGib: 0.00,
    s3ShuffleTotalS: 440.67,
    s3ShuffleMedianS: 14.72,
    s3ShuffleQ1S: 7.53,
    s3PutOps: 28747,
    s3GetOps: 101277,
    noteZh: '128 物理核 / 1 TiB：直连 TCP 288.06s（4 分 48 秒跑完 22 题，2.50× / 62% 效率，全程 0 落盘，Q01 7.08s / 8.48 亿行/秒）；S3 对象 Shuffle 440.67s（+53.0%，总读取量持平 ~129 GiB 但 GET 扇出涨至 10.13 万次）',
    noteEn: '128 physical cores / 1 TiB: Direct TCP 288.06 s (4 min 48 s for all 22 queries, 2.50× / 62% efficiency, 0.00 GiB spill, Q01 7.08 s / 848M rows/s); S3 Object Shuffle 440.67 s (+53.0%, flat ~129 GiB read volume, GET fan-out climbs to 101.3k)',
  },
]
