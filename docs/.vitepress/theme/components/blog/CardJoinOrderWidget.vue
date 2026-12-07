<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, ref } from 'vue'
import {
  CARD_JOIN_CAP,
  CARD_JOIN_EDGES,
  CARD_JOIN_NDVS,
  CARD_JOIN_ORDER,
  CARD_JOIN_SIZES,
} from './data/cardinalityData'

type TableKey = (typeof CARD_JOIN_ORDER)[number]

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const mode = ref(0)
const ndvIdx = ref(3)
const rhoPct = ref(0)
const selPct = ref(15)
const hasStats = ref(false)

const N = CARD_JOIN_SIZES

function adj(a: TableKey, b: TableKey): boolean {
  return CARD_JOIN_EDGES.some((e) => (e[0] === a && e[1] === b) || (e[0] === b && e[1] === a))
}

const PLANS: TableKey[][] = []
;(function perm(pre: TableKey[], rest: readonly TableKey[]) {
  if (!rest.length) {
    if (CARD_JOIN_ORDER.indexOf(pre[0]) < CARD_JOIN_ORDER.indexOf(pre[1])) PLANS.push(pre)
    return
  }
  rest.forEach((t, i) => {
    if (pre.length && !pre.some((u) => adj(u, t))) return
    perm(pre.concat([t]), rest.slice(0, i).concat(rest.slice(i + 1)))
  })
})([], CARD_JOIN_ORDER)

function trimNum(x: number): string {
  const s = x >= 100 ? String(Math.round(x)) : x >= 10 ? x.toFixed(1) : x.toFixed(2)
  return s.indexOf('.') >= 0 ? s.replace(/0+$/, '').replace(/\.$/, '') : s
}

function fmtN(n: number): string {
  if (isZh.value) {
    if (n >= 1e8) return `${trimNum(n / 1e8)} 亿`
    if (n >= 1e4) return `${trimNum(n / 1e4)} 万`
    return n >= 10 ? String(Math.round(n)) : trimNum(n)
  }
  if (n >= 1e9) return `${trimNum(n / 1e9)}B`
  if (n >= 1e6) return `${trimNum(n / 1e6)}M`
  if (n >= 1e3) return `${trimNum(n / 1e3)}K`
  return n >= 10 ? String(Math.round(n)) : trimNum(n)
}

function fmtInt(n: number): string {
  return Math.round(n).toLocaleString('en-US')
}

function qerr(e: number, a: number): number {
  const ee = Math.max(e, 1)
  const aa = Math.max(a, 1)
  return Math.max(ee / aa, aa / ee)
}

function fmtQ(q: number): string {
  if (q < 1.0000005) return '1'
  if (q < 1.01) return q.toFixed(6).replace(/0+$/, '')
  if (q < 10) return q.toFixed(2)
  if (q < 1e6) return fmtInt(q)
  return q.toExponential(1).replace('e+', 'e')
}

function selCS(d: number, m: number): number {
  const mn = Math.min(N.C, N.S)
  if (m === 0 || !(d * 2 < N.S && d * 2 < N.C)) return 1 / mn
  let fan = mn / d
  if (fan <= 1.05) return 1 / mn
  if (m === 1) fan = Math.min(fan, CARD_JOIN_CAP)
  return fan / mn
}

function selEdge(a: TableKey, b: TableKey, d: number, m: number): number {
  const k = [a, b].sort().join('') as 'CO' | 'LO' | 'LS' | 'CS'
  const map = { CO: 1 / N.C, LO: 1 / N.O, LS: 1 / N.S, CS: selCS(d, m) }
  return map[k]
}

function setKey(set: TableKey[]): string {
  return CARD_JOIN_ORDER.filter((t) => set.includes(t)).join('')
}

function estRows(set: TableKey[], d: number, fh: number, m: number): number {
  let r = 1
  for (const t of set) r *= t === 'O' ? fh * N.O : N[t]
  for (let i = 0; i < set.length; i++) {
    for (let j = i + 1; j < set.length; j++) {
      if (adj(set[i], set[j])) r *= selEdge(set[i], set[j], d, m)
    }
  }
  return r
}

function trueRows(set: TableKey[], d: number, f: number, p: number): number {
  const table: Record<string, number> = {
    C: N.C,
    O: f * N.O,
    L: N.L,
    S: N.S,
    CO: f * N.O,
    OL: f * N.L,
    LS: N.L,
    CS: (N.C * N.S) / d,
    COL: f * N.L,
    OLS: f * N.L,
    COS: (f * N.O * N.S) / d,
    CLS: (N.L * N.C) / d,
    COLS: f * N.L * p,
  }
  return table[setKey(set)]
}

function planName(pl: TableKey[], n: number): string {
  let s = `${pl[0]}⋈${pl[1]}`
  for (let i = 2; i < n; i++) s = `(${s})⋈${pl[i]}`
  return s
}

const P: Record<TableKey, [number, number]> = { C: [72, 45], O: [178, 45], L: [178, 150], S: [72, 150] }
const NM: Record<TableKey, string> = { C: 'customer', O: 'orders', L: 'lineitem', S: 'supplier' }
const X0 = 320
const X1 = 612
const LMAX = 11
const gridExps = [0, 2, 4, 6, 8, 10]

function xPos(v: number): number {
  return X0 + (Math.max(0, Math.min(LMAX, Math.log10(Math.max(v, 1)))) / LMAX) * (X1 - X0)
}

const modeButtons = computed(() =>
  isZh.value ? ['无 NDV（默认）', 'NDV + 封顶', 'sketch，不封顶'] : ['no NDV (default)', 'NDV + cap', 'sketch, no cap'],
)

const state = computed(() => {
  const d = CARD_JOIN_NDVS[ndvIdx.value]
  const rho = rhoPct.value / 100
  const f = selPct.value / 100
  const fh = hasStats.value ? f : 0.33
  const p = 1 / d + rho * (1 - 1 / d)
  const m = mode.value

  const rows = PLANS.map((pl) => {
    let ec = 0
    let tc = 0
    for (let n = 2; n <= 4; n++) {
      ec += estRows(pl.slice(0, n), d, fh, m)
      tc += trueRows(pl.slice(0, n), d, f, p)
    }
    return { pl, ec, tc }
  })
  const ch = rows.reduce((a, b) => (b.ec < a.ec ? b : a))
  const bs = rows.reduce((a, b) => (b.tc < a.tc ? b : a))

  const buildSteps = (pl: TableKey[], oy: number) =>
    [2, 3, 4].map((n) => {
      const set = pl.slice(0, n)
      const y = oy + 8 + (n - 2) * 32
      const es = estRows(set, d, fh, m)
      const tr = trueRows(set, d, f, p)
      const q = qerr(es, tr)
      const fin = isZh.value ? '最终' : 'final'
      return {
        n,
        y,
        label: n === 4 ? `⋈ ${pl[3]}（${fin}）` : planName(pl, n),
        estW: Math.max(1, xPos(es) - X0),
        trueW: Math.max(1, xPos(tr) - X0),
        q,
        qText: q >= 1.05 ? `q ${fmtQ(q)}` : 'q≈1',
      }
    })

  const csE = N.C * N.S * selCS(d, m)
  const csT = (N.C * N.S) / d
  const full: TableKey[] = ['C', 'O', 'L', 'S']
  const lastE = estRows(full, d, fh, m)
  const lastT = trueRows(full, d, f, p)

  return {
    d,
    rho,
    f,
    ch,
    bs,
    chosenHeader: `${isZh.value ? '按估计选中：' : 'chosen by estimate: '}${planName(ch.pl, 4)}`,
    bestHeader: `${isZh.value ? '真实最优：' : 'actually best: '}${planName(bs.pl, 4)}`,
    chosenSteps: buildSteps(ch.pl, 22),
    bestSteps: buildSteps(bs.pl, 138),
    csE,
    csT,
    lastE,
    lastT,
    same: ch === bs,
    regretRatio: ch.tc / bs.tc,
  }
})

const csNotes = computed(() =>
  isZh.value
    ? ['（默认规则：max(|C|,|S|)，即假设 supplier 一侧的键唯一）', '（fanout 被封在 1000）', '（|C|·|S| / NDV）']
    : [" (default rule: max(|C|,|S|), i.e. assume supplier's key is unique)", ' (fanout capped at 1000)', ' (|C|·|S| / NDV)'],
)
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget" id="w-join">
      <div class="blog-ctrl">
        <span>{{ isZh ? 'C⋈S 的 NDV' : 'NDV for C⋈S' }}</span>
        <span class="blog-seg" role="group" :aria-label="isZh ? '优化器怎么估 customer⋈supplier' : 'How the optimizer estimates customer⋈supplier'">
          <button
            v-for="(lbl, i) in modeButtons"
            :key="lbl"
            type="button"
            :aria-pressed="mode === i ? 'true' : 'false'"
            @click="mode = i"
          >
            {{ lbl }}
          </button>
        </span>
      </div>
      <div class="blog-ctrl">
        <label>
          {{ isZh ? '真实 NDV' : 'true NDV' }}
          <input
            v-model.number="ndvIdx"
            type="range"
            min="0"
            max="8"
            :aria-label="isZh ? 'nationkey 的真实 NDV' : 'true NDV of nationkey'"
          />
          <b>{{ state.d }}</b>
        </label>
        <label>
          {{ isZh ? '相关性 ρ' : 'correlation ρ' }}
          <input
            v-model.number="rhoPct"
            type="range"
            min="0"
            max="100"
            step="5"
            :aria-label="isZh ? '两个等值条件的相关性' : 'correlation between the two equality predicates'"
          />
          <b>{{ state.rho.toFixed(2) }}</b>
        </label>
        <label>
          {{ isZh ? '日期过滤' : 'date filter' }}
          <input
            v-model.number="selPct"
            type="range"
            min="1"
            max="100"
            :aria-label="isZh ? 'orders 日期过滤的真实选择率' : 'true selectivity of the orders date filter'"
          />
          <b>{{ Math.round(state.f * 100) }}%</b>
        </label>
        <label>
          <input v-model="hasStats" type="checkbox" />
          {{ isZh ? '日期列有 min/max' : 'date column has min/max' }}
        </label>
      </div>
      <svg
        viewBox="0 0 680 260"
        role="img"
        :aria-label="
          isZh
            ? '左边是四张表的 join 图：customer、orders、lineitem、supplier，customer 与 supplier 之间是按国家的多对多边。右边是按估计选中的 join 顺序和真实最优顺序，每一步 join 的估计行数（橙色空心）和真实行数（蓝色实心），对数坐标。'
            : 'Left: the join graph of customer, orders, lineitem and supplier, with an M:N nation edge between customer and supplier. Right: the join order chosen by estimate and the truly best order, with estimated rows (orange outline) and true rows (blue fill) for each join step, log scale.'
        "
      >
        <!-- Static query graph -->
        <line
          v-for="e in CARD_JOIN_EDGES"
          :key="e[0] + e[1]"
          :x1="P[e[0]][0]"
          :y1="P[e[0]][1]"
          :x2="P[e[1]][0]"
          :y2="P[e[1]][1]"
          :class="e[0] + e[1] === 'CS' ? 'bf-card-edge mn' : 'bf-card-edge'"
        />
        <text x="125" y="39" text-anchor="middle">custkey</text>
        <text x="172" y="101" text-anchor="end">orderkey</text>
        <text x="125" y="166" text-anchor="middle">suppkey</text>
        <text x="64" y="96" text-anchor="end">nation</text>
        <text x="64" y="110" text-anchor="end">M:N</text>
        <g v-for="t in CARD_JOIN_ORDER" :key="t">
          <circle :cx="P[t][0]" :cy="P[t][1]" r="15" class="bf-card-node" />
          <text class="bf-t-fg" :x="P[t][0]" :y="P[t][1] + 4" text-anchor="middle">{{ t }}</text>
          <text :x="P[t][0]" :y="P[t][1] + (P[t][1] < 100 ? -20 : 30)" text-anchor="middle">
            {{ NM[t] }} {{ fmtN(N[t]) }}
          </text>
        </g>

        <!-- Grid -->
        <g v-for="e in gridExps" :key="'ge-' + e">
          <line class="bf-grid" :x1="xPos(Math.pow(10, e))" :x2="xPos(Math.pow(10, e))" y1="16" y2="236" />
          <text :x="xPos(Math.pow(10, e))" y="250" text-anchor="middle">{{ e === 0 ? '1' : `1e${e}` }}</text>
        </g>

        <!-- Chosen plan -->
        <text class="bf-t-fg" :x="X0 - 70" y="22">{{ state.chosenHeader }}</text>
        <g v-for="st in state.chosenSteps" :key="'ch-' + st.n">
          <text :x="X0 - 6" :y="st.y + 13" text-anchor="end">{{ st.label }}</text>
          <rect class="bf-b-est" :x="X0" :y="st.y" :width="st.estW" height="11" rx="2" />
          <rect class="bf-b-true" :x="X0" :y="st.y + 13" :width="st.trueW" height="11" rx="2" />
          <text :x="X1 + 6" :y="st.y + 16" :class="st.q >= 10 ? 'bf-t-warn' : 'bf-t-fg'">{{ st.qText }}</text>
        </g>

        <!-- Best plan -->
        <text class="bf-t-fg" :x="X0 - 70" y="138">{{ state.bestHeader }}</text>
        <g v-for="st in state.bestSteps" :key="'bs-' + st.n">
          <text :x="X0 - 6" :y="st.y + 13" text-anchor="end">{{ st.label }}</text>
          <rect class="bf-b-est" :x="X0" :y="st.y" :width="st.estW" height="11" rx="2" />
          <rect class="bf-b-true" :x="X0" :y="st.y + 13" :width="st.trueW" height="11" rx="2" />
          <text :x="X1 + 6" :y="st.y + 16" :class="st.q >= 10 ? 'bf-t-warn' : 'bf-t-fg'">{{ st.qText }}</text>
        </g>
      </svg>
      <div class="blog-readout" aria-live="polite">
        <span class="m">{{ isZh ? 'C⋈S 的估计' : 'C⋈S estimate' }}</span> {{ fmtN(state.csE)
        }}<span class="m">{{ csNotes[mode] }} · {{ isZh ? '真实' : 'true' }}</span> {{ fmtN(state.csT) }}
        <span class="m"> · q-error</span> {{ fmtQ(qerr(state.csE, state.csT)) }}<br />
        <span class="m">
          {{ isZh ? '最后一步（两个等值条件）：独立假设估' : 'last step (two equality predicates): independence says' }}
        </span>
        {{ fmtN(state.lastE) }} <span class="m"> · {{ isZh ? '真实' : 'true' }}</span> {{ fmtN(state.lastT) }}<br />
        <span v-if="state.same" class="m">{{ isZh ? '选中的就是真实最优' : 'the chosen plan is the true optimum' }}</span>
        <template v-else>
          <span class="m">
            {{ isZh ? '选中的计划按真实行数比最优计划贵' : 'by true rows, the chosen plan costs more than the best plan by' }}
          </span>
          {{ fmtQ(state.regretRatio) }}{{ isZh ? ' 倍' : '×' }}
        </template>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
