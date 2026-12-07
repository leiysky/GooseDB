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

export interface CardQ05Bar {
  l: string
  v: number
  n: string
}

export interface CardQ05Case {
  actual: number
  ub?: number
  bars: CardQ05Bar[]
}

export const CARD_JOIN_NDVS = [2,5,10,25,50,100,250,1000,5000] as const

export const CARD_JOIN_SIZES = {
  C: 1.5e6,
  O: 1.5e7,
  L: 6e7,
  S: 1e5,
} as const

export const CARD_JOIN_CAP = 1000
export const CARD_JOIN_ORDER = ['C', 'O', 'L', 'S'] as const
export const CARD_JOIN_EDGES: ReadonlyArray<readonly ['C' | 'O' | 'L' | 'S', 'C' | 'O' | 'L' | 'S']> = [
  ['C', 'O'],
  ['O', 'L'],
  ['L', 'S'],
  ['C', 'S'],
]

export const CARD_QERR_QS = [1.2, 1.5, 2, 3, 5, 10] as const
export const CARD_QERR_KMAX = 10
export const CARD_QERR_NSIM = 4000
export const CARD_QERR_SEED = 42

export const CARD_Q05_CASES: Record<'zh' | 'en', CardQ05Case[]> = {
  zh: [
  {
    "actual": 5999974575,
    "ub": 150000000000,
    "bars": [
      {
        "l": "Iceberg，无 NDV（默认规则）",
        "v": 1500000,
        "n": "default：max(|C|,|S|) = 150 万"
      },
      {
        "l": "Parquet footer NDV=25，封顶",
        "v": 1500000000,
        "n": "150 万 × min(100,000/25, 1000)"
      },
      {
        "l": "Puffin theta NDV=25，不封顶",
        "v": 6000000000,
        "n": "150 万 × 10 万 / 25（放开封顶后）"
      }
    ]
  },
  {
    "actual": 2275919,
    "bars": [
      {
        "l": "Iceberg，默认选择率 0.33",
        "v": 4950000,
        "n": "1,500 万 × 0.33"
      },
      {
        "l": "manifest 的 lower/upper bound",
        "v": 2275561,
        "n": "按列值域估"
      }
    ]
  },
  {
    "actual": 1203307921,
    "bars": [
      {
        "l": "风险价，放开封顶前",
        "v": 685000000,
        "n": "风险价（排序用，不是点估计）"
      },
      {
        "l": "风险价，放开封顶后",
        "v": 2740000000,
        "n": "风险价（排序用，不是点估计）"
      }
    ]
  }
],
  en: [
  {
    "actual": 5999974575,
    "ub": 150000000000,
    "bars": [
      {
        "l": "Iceberg, no NDV (default rule)",
        "v": 1500000,
        "n": "default: max(|C|,|S|) = 1.5M"
      },
      {
        "l": "Parquet footer NDV=25, capped",
        "v": 1500000000,
        "n": "1.5M × min(100,000/25, 1000)"
      },
      {
        "l": "Puffin theta NDV=25, uncapped",
        "v": 6000000000,
        "n": "1.5M × 100K / 25 (cap lifted)"
      }
    ]
  },
  {
    "actual": 2275919,
    "bars": [
      {
        "l": "Iceberg, default selectivity 0.33",
        "v": 4950000,
        "n": "15M × 0.33"
      },
      {
        "l": "manifest lower/upper bounds",
        "v": 2275561,
        "n": "range estimate"
      }
    ]
  },
  {
    "actual": 1203307921,
    "bars": [
      {
        "l": "risk price, before cap lift",
        "v": 685000000,
        "n": "risk price (for ranking, not a point estimate)"
      },
      {
        "l": "risk price, after cap lift",
        "v": 2740000000,
        "n": "risk price (for ranking, not a point estimate)"
      }
    ]
  }
],
}
