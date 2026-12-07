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

export interface PrefetchLadPoint {
  k: number
  avg: number
  p50: number
  p99: number
  bw: number
}

export interface PrefetchSatPoint {
  t: number
  bw: number
  lat: number
}

export type TimelineIoItem = [number, number, 'dem' | 'pre' | 'oth' | 'ker'] | [number, number, 'dem' | 'pre' | 'oth' | 'ker', string]
export type TimelineCpuItem = [number, number]

export interface TimelineRow {
  label: string
  io: TimelineIoItem[]
  cpu: TimelineCpuItem[]
  end: number
  dup?: boolean
}

export interface TimelineScenario {
  note: string
  rows: TimelineRow[]
}

/* fio QD1 single-job ladder on written SF100 parquet data region, ecs.i4g.8xlarge */
export const PREFETCH_LAD: PrefetchLadPoint[] = [
  {
    "k": 4,
    "avg": 67.5,
    "p50": 64.3,
    "p99": 75.3,
    "bw": 0.059
  },
  {
    "k": 16,
    "avg": 85.8,
    "p50": 84.5,
    "p99": 96.8,
    "bw": 0.187
  },
  {
    "k": 64,
    "avg": 99.3,
    "p50": 96.8,
    "p99": 107,
    "bw": 0.64
  },
  {
    "k": 256,
    "avg": 157.6,
    "p50": 154.6,
    "p99": 164.9,
    "bw": 1.583
  },
  {
    "k": 512,
    "avg": 232.2,
    "p50": 228.3,
    "p99": 240.6,
    "bw": 2.116
  },
  {
    "k": 1024,
    "avg": 377.8,
    "p50": 374.8,
    "p99": 387.1,
    "bw": 2.604
  }
]

export const PREFETCH_CAP_BW = 3145000000

export const PREFETCH_SSD_BS = [4, 8, 16, 32, 64, 128, 256, 512, 1024] as const
export const PREFETCH_SSD_CH = 8
export const PREFETCH_SSD_DIE = 4
export const PREFETCH_SSD_PAGE = 16

export const PREFETCH_SAT_DATA: PrefetchSatPoint[] = [
  {
    "t": 1,
    "bw": 2.116,
    "lat": 232.2
  },
  {
    "t": 8,
    "bw": 3.145,
    "lat": 1321
  },
  {
    "t": 16,
    "bw": 3.145,
    "lat": 2653.5
  }
]

export const PREFETCH_TIMELINE_SCENARIOS: Record<'zh' | 'en', TimelineScenario[]> = {
  zh: [
  {
    "note": "盘有空闲：prefetch 把“读”塞进 CPU 计算的间隙，读和算重叠，总时间变短。",
    "rows": [
      {
        "label": "无 prefetch",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            5,
            2,
            "dem"
          ],
          [
            10,
            2,
            "dem"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            7,
            3
          ],
          [
            12,
            3
          ]
        ],
        "end": 15
      },
      {
        "label": "+prefetch 线程",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            2,
            "pre"
          ],
          [
            4,
            2,
            "pre"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ]
        ],
        "end": 11
      }
    ]
  },
  {
    "note": "盘已满：每秒能搬的字节数不变。prefetch 块插进同一条队列，有的还用不上，线程真正在等的那次读反而被推后。",
    "rows": [
      {
        "label": "无 prefetch",
        "io": [
          [
            0,
            1,
            "oth"
          ],
          [
            1,
            1,
            "oth"
          ],
          [
            2,
            1,
            "oth"
          ],
          [
            4,
            1,
            "oth"
          ],
          [
            5,
            1,
            "oth"
          ],
          [
            6,
            1,
            "oth"
          ],
          [
            7,
            1,
            "oth"
          ],
          [
            8,
            1,
            "oth"
          ],
          [
            9,
            1,
            "oth"
          ],
          [
            10,
            1,
            "oth"
          ],
          [
            11,
            1,
            "oth"
          ],
          [
            12,
            1,
            "oth"
          ],
          [
            13,
            1,
            "oth"
          ],
          [
            14,
            1,
            "oth"
          ],
          [
            15,
            1,
            "oth"
          ],
          [
            16,
            1,
            "oth"
          ],
          [
            3,
            1,
            "dem"
          ]
        ],
        "cpu": [
          [
            4,
            3
          ]
        ],
        "end": 7
      },
      {
        "label": "+prefetch 线程",
        "io": [
          [
            0,
            1,
            "oth"
          ],
          [
            2,
            1,
            "oth"
          ],
          [
            4,
            1,
            "oth"
          ],
          [
            7,
            1,
            "oth"
          ],
          [
            8,
            1,
            "oth"
          ],
          [
            9,
            1,
            "oth"
          ],
          [
            10,
            1,
            "oth"
          ],
          [
            11,
            1,
            "oth"
          ],
          [
            12,
            1,
            "oth"
          ],
          [
            13,
            1,
            "oth"
          ],
          [
            14,
            1,
            "oth"
          ],
          [
            15,
            1,
            "oth"
          ],
          [
            16,
            1,
            "oth"
          ],
          [
            1,
            1,
            "pre"
          ],
          [
            3,
            1,
            "pre",
            "用不上"
          ],
          [
            5,
            1,
            "dem"
          ],
          [
            6,
            1,
            "pre"
          ]
        ],
        "cpu": [
          [
            6,
            3
          ]
        ],
        "end": 9
      }
    ]
  },
  {
    "note": "kernel readahead：数据早就被内核读进了 page cache，CPU 一直在算。用户态 prefetch 没有等待可藏，Q01 只省下 3.1 ms / 2.36 s。",
    "rows": [
      {
        "label": "无 prefetch",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            3,
            "ker"
          ],
          [
            5,
            3,
            "ker"
          ],
          [
            8,
            3,
            "ker"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ],
          [
            11,
            3
          ]
        ],
        "end": 14
      },
      {
        "label": "+prefetch 线程",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            3,
            "ker"
          ],
          [
            5,
            3,
            "ker"
          ],
          [
            8,
            3,
            "ker"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ],
          [
            11,
            3
          ]
        ],
        "end": 14,
        "dup": true
      }
    ]
  }
],
  en: [
  {
    "note": "Disk has headroom: prefetch tucks reads into the gaps while the CPU computes. Reads and compute overlap, and the total gets shorter.",
    "rows": [
      {
        "label": "no prefetch",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            5,
            2,
            "dem"
          ],
          [
            10,
            2,
            "dem"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            7,
            3
          ],
          [
            12,
            3
          ]
        ],
        "end": 15
      },
      {
        "label": "+prefetcher",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            2,
            "pre"
          ],
          [
            4,
            2,
            "pre"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ]
        ],
        "end": 11
      }
    ]
  },
  {
    "note": "Disk full: bytes per second don't change. Prefetch reads join the same queue, some never get used, and the read the thread is actually waiting for gets pushed back.",
    "rows": [
      {
        "label": "no prefetch",
        "io": [
          [
            0,
            1,
            "oth"
          ],
          [
            1,
            1,
            "oth"
          ],
          [
            2,
            1,
            "oth"
          ],
          [
            4,
            1,
            "oth"
          ],
          [
            5,
            1,
            "oth"
          ],
          [
            6,
            1,
            "oth"
          ],
          [
            7,
            1,
            "oth"
          ],
          [
            8,
            1,
            "oth"
          ],
          [
            9,
            1,
            "oth"
          ],
          [
            10,
            1,
            "oth"
          ],
          [
            11,
            1,
            "oth"
          ],
          [
            12,
            1,
            "oth"
          ],
          [
            13,
            1,
            "oth"
          ],
          [
            14,
            1,
            "oth"
          ],
          [
            15,
            1,
            "oth"
          ],
          [
            16,
            1,
            "oth"
          ],
          [
            3,
            1,
            "dem"
          ]
        ],
        "cpu": [
          [
            4,
            3
          ]
        ],
        "end": 7
      },
      {
        "label": "+prefetcher",
        "io": [
          [
            0,
            1,
            "oth"
          ],
          [
            2,
            1,
            "oth"
          ],
          [
            4,
            1,
            "oth"
          ],
          [
            7,
            1,
            "oth"
          ],
          [
            8,
            1,
            "oth"
          ],
          [
            9,
            1,
            "oth"
          ],
          [
            10,
            1,
            "oth"
          ],
          [
            11,
            1,
            "oth"
          ],
          [
            12,
            1,
            "oth"
          ],
          [
            13,
            1,
            "oth"
          ],
          [
            14,
            1,
            "oth"
          ],
          [
            15,
            1,
            "oth"
          ],
          [
            16,
            1,
            "oth"
          ],
          [
            1,
            1,
            "pre"
          ],
          [
            3,
            1,
            "pre",
            "✗"
          ],
          [
            5,
            1,
            "dem"
          ],
          [
            6,
            1,
            "pre"
          ]
        ],
        "cpu": [
          [
            6,
            3
          ]
        ],
        "end": 9
      }
    ]
  },
  {
    "note": "Kernel readahead: the kernel has already pulled the data into the page cache, and the CPU never stops computing. User-space prefetch has no wait to hide. Q01 saved 3.1 ms out of 2.36 s.",
    "rows": [
      {
        "label": "no prefetch",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            3,
            "ker"
          ],
          [
            5,
            3,
            "ker"
          ],
          [
            8,
            3,
            "ker"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ],
          [
            11,
            3
          ]
        ],
        "end": 14
      },
      {
        "label": "+prefetcher",
        "io": [
          [
            0,
            2,
            "dem"
          ],
          [
            2,
            3,
            "ker"
          ],
          [
            5,
            3,
            "ker"
          ],
          [
            8,
            3,
            "ker"
          ]
        ],
        "cpu": [
          [
            2,
            3
          ],
          [
            5,
            3
          ],
          [
            8,
            3
          ],
          [
            11,
            3
          ]
        ],
        "end": 14,
        "dup": true
      }
    ]
  }
],
}

export function prefetchQd1Lat(kib: number): number {
  for (let i = 0; i < PREFETCH_LAD.length - 1; i++) {
    const a = PREFETCH_LAD[i]
    const b = PREFETCH_LAD[i + 1]
    if (kib <= b.k) {
      const t = (Math.log(kib) - Math.log(a.k)) / (Math.log(b.k) - Math.log(a.k))
      return Math.exp(Math.log(a.avg) + t * (Math.log(b.avg) - Math.log(a.avg)))
    }
  }
  return PREFETCH_LAD[PREFETCH_LAD.length - 1].avg
}

export function prefetchIsMeasured(kib: number): boolean {
  return PREFETCH_LAD.some((r) => r.k === kib)
}

export function prefetchKLabel(k: number): string {
  return k >= 1024 ? `${k / 1024}M` : `${k}K`
}
