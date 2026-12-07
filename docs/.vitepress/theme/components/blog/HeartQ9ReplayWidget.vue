<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { HEART_Q9, HEART_Q9_EDGES, HEART_Q9_LAYOUT, HEART_Q9_NODES } from './data/heartMonitorData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const N = HEART_Q9.t.length
const { SPINE_Y, W, H } = HEART_Q9_LAYOUT
const startIdx = HEART_Q9.t.indexOf(3805)
const cur = ref(startIdx > 0 ? startIdx : N - 2)
const playing = ref(false)
const svgRef = ref<SVGSVGElement | null>(null)

function colX(c: number): number {
  return 44 + c * 98
}
function nodeCx(id: string): number {
  return colX(HEART_Q9_NODES[id].c)
}
function nodeCy(id: string): number {
  return HEART_Q9_NODES[id].y + H / 2
}

function fmtRate(bps: number): string {
  if (bps >= 1e9) return `${(bps / 1e9).toFixed(2)} GB/s`
  if (bps >= 1e6) return `${(bps / 1e6).toFixed(bps >= 1e8 ? 0 : 1)} MB/s`
  if (bps >= 1e3) return `${(bps / 1e3).toFixed(0)} KB/s`
  return `${Math.round(bps)} B/s`
}

function fmtB(b: number): string {
  if (b >= 1e9) return `${(b / 1e9).toFixed(2)} GB`
  if (b >= 1e6) return `${(b / 1e6).toFixed(1)} MB`
  if (b >= 1e3) return `${(b / 1e3).toFixed(1)} KB`
  return `${b} B`
}

const LOG0 = 7
const LOG1 = 10
function edgeWidth(bps: number): number {
  let v = (Math.log(bps) / Math.LN10 - LOG0) / (LOG1 - LOG0)
  v = Math.max(0, Math.min(1, v))
  return 1.4 + v * 8.6
}

function rate(id: string, i: number): number {
  const dt = (HEART_Q9.t[i] - HEART_Q9.t[i - 1]) / 1000
  return ((HEART_Q9.b[id][i] - HEART_Q9.b[id][i - 1]) * 1e3) / dt
}

function phaseText(t: number): string {
  if (t <= 201) {
    return isZh.value
      ? '建小表：part、nation、supplier（各只占一两帧）'
      : 'Small builds: part, nation, supplier (a frame or two each)'
  }
  if (t <= 2904) {
    return isZh.value ? '扫 lineitem，喂给 hash table' : 'Scanning lineitem into a hash table'
  }
  if (t < 3204) {
    return isZh.value ? '计数器都不动，pool reserved 在涨' : 'No counter moves; pool reserved climbs'
  }
  if (t <= 3405) {
    return isZh.value ? '扫 orders：1.5 亿行' : 'Scanning orders: 150M rows'
  }
  if (t < 3605) {
    return isZh.value
      ? '计数器都不动：orders 建直接数组，pool reserved 涨到 7.9 GB'
      : 'No counter moves; orders builds a direct array, pool reserved climbs to 7.9 GB'
  }
  if (t < 4130) {
    return isZh.value
      ? 'probe pipeline：partsupp 一路 join 到 HashAgg'
      : 'Probe pipeline: partsupp joined all the way into HashAgg'
  }
  return isZh.value ? '结束：HashAgg 吐出 175 行，pool 释放' : 'Done: HashAgg emits 175 rows, pool released'
}

const staticEdges = HEART_Q9_EDGES.map(([from, to, kind]) => {
  const a = HEART_Q9_NODES[from]
  const b = HEART_Q9_NODES[to]
  let d: string
  if (kind === 's') d = `M${colX(a.c) + W / 2} ${nodeCy(from)} H${colX(b.c) - W / 2}`
  else if (kind === 'v') d = `M${nodeCx(from)} ${a.y + H} V${b.y}`
  else if (kind === 'h') d = `M${colX(a.c) - W / 2} ${nodeCy(from)} H${colX(b.c) + W / 2}`
  else d = `M${colX(a.c) + W / 2} ${nodeCy(from)} L${colX(b.c) - W / 2} ${nodeCy(to)}`

  let lx: number
  let ly: number
  let anchor: 'start' | 'middle' | 'end' = 'middle'
  if (kind === 's') {
    lx = (colX(a.c) + colX(b.c)) / 2
    ly = SPINE_Y + H + 16
  } else if (kind === 'v' && to === 'n13') {
    lx = nodeCx(from) - 8
    ly = (a.y + H + b.y) / 2 + 4
    anchor = 'end'
  } else if (kind === 'v') {
    lx = nodeCx(from) + 8
    ly = (a.y + H + b.y) / 2 + 4
    anchor = 'start'
  } else {
    lx = (colX(a.c) + colX(b.c)) / 2
    ly = a.y - 6
  }
  return { id: `${from}-${to}`, from, to, d, lx, ly, anchor }
})

const nodeEntries = Object.entries(HEART_Q9_NODES).map(([id, n]) => ({ id, ...n }))

// Memory + CPU strip geometry
const MX0 = 44
const MX1 = 640
const MY0 = 372
const MY1 = 318
const TMAX = HEART_Q9.t[N - 1]
const MMAX = 8500
const secTicks = [0, 1, 2, 3, 4]

function mx(t: number): number {
  return MX0 + (t / TMAX) * (MX1 - MX0)
}
function my(mb: number): number {
  return MY0 - (mb / MMAX) * (MY0 - MY1)
}

const memAreaPath = (() => {
  let dA = `M${mx(0)} ${MY0}`
  HEART_Q9.t.forEach((t, i) => {
    if (i) dA += ` H${mx(t)}`
    dA += ` V${my(HEART_Q9.mem[i])}`
  })
  dA += ` H${mx(TMAX)} V${MY0} Z`
  return dA
})()

const cpuPolyPoints = HEART_Q9.t
  .map((t, i) => `${mx(t)},${MY0 - (HEART_Q9.cpu[i] / 100) * (MY0 - MY1)}`)
  .join(' ')

const frameState = computed(() => {
  const i = Math.max(1, Math.min(N - 1, cur.value))
  const t = HEART_Q9.t[i]
  const dt = t - HEART_Q9.t[i - 1]

  const edges = staticEdges.map((e) => {
    const r = rate(e.from, i)
    const active = r > 0
    const done = !active && HEART_Q9.st[e.from][i] === '2'
    const gap = dt > 150
    return {
      ...e,
      active,
      done,
      gap,
      strokeWidth: active ? edgeWidth(r) : undefined,
      label: active ? fmtRate(r) : '',
    }
  })

  const nodes = nodeEntries.map((n) => {
    const s = HEART_Q9.st[n.id][i]
    const status = s === '0' ? 'wait' : s === '1' ? 'run' : 'done'
    return {
      ...n,
      status,
      tooltip: `${n.id} · ${n.k}${n.s ? ` ${n.s}` : ''} · bytes_out ${fmtB(HEART_Q9.b[n.id][i] * 1e3)}`,
    }
  })

  const p = rate('n6', i)
  const pr = rate('n8', i)
  const j = rate('n9', i)
  const o = rate('n10', i)
  const pj = rate('n11', i)

  let hl1 = ''
  let hl2 = ''
  let hl3 = ''
  let hl4 = ''
  if (j > 0 && pr > 0 && o > 0) {
    hl1 = `${fmtRate(p)} → ${fmtRate(j)} → ${fmtRate(pj)}`
    hl2 = isZh.value
      ? 'partsupp 输出 → lineitem join 输出 → Project 输出'
      : 'partsupp out → lineitem join out → Project out'
    hl3 = isZh.value
      ? `lineitem join 把字节放大 ×${(j / pr).toFixed(1)}（probe 进来 ${fmtRate(pr)}）`
      : `lineitem join expands bytes ×${(j / pr).toFixed(1)} (probe in: ${fmtRate(pr)})`
    hl4 = isZh.value
      ? `Project 再把它收缩到 ×${(pj / o).toFixed(2)}`
      : `Project then shrinks them to ×${(pj / o).toFixed(2)}`
  } else {
    hl2 = phaseText(t)
  }

  return {
    i,
    t,
    dt,
    phase: phaseText(t),
    memGb: (HEART_Q9.mem[i] / 1000).toFixed(2),
    cpuPct: HEART_Q9.cpu[i],
    playheadX: mx(t),
    edges,
    nodes,
    hl1,
    hl2,
    hl3,
    hl4,
  }
})

let timer: ReturnType<typeof setInterval> | null = null
let reducedMotion = false
let dragging = false

function stopPlay() {
  if (timer) {
    clearInterval(timer)
    timer = null
  }
  playing.value = false
}

function togglePlay() {
  if (timer) {
    stopPlay()
    return
  }
  if (cur.value >= N - 1) cur.value = 1
  playing.value = true
  timer = setInterval(
    () => {
      if (cur.value >= N - 1) {
        stopPlay()
        return
      }
      cur.value = cur.value + 1
    },
    reducedMotion ? 200 : 70,
  )
}

function frameAt(evt: PointerEvent): number {
  const el = svgRef.value
  if (!el) return cur.value
  const r = el.getBoundingClientRect()
  const vx = ((evt.clientX - r.left) / r.width) * 680
  const t = ((vx - MX0) / (MX1 - MX0)) * TMAX
  let best = 1
  for (let i = 1; i < N; i++) {
    if (Math.abs(HEART_Q9.t[i] - t) < Math.abs(HEART_Q9.t[best] - t)) best = i
  }
  return best
}

function onScrubDown(e: PointerEvent) {
  dragging = true
  stopPlay()
  cur.value = frameAt(e)
}

function onPointerMove(e: PointerEvent) {
  if (dragging) cur.value = frameAt(e)
}

function onPointerUp() {
  dragging = false
}

function onRangeInput(e: Event) {
  stopPlay()
  cur.value = Number((e.target as HTMLInputElement).value)
}

onMounted(() => {
  reducedMotion = !!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches)
  window.addEventListener('pointermove', onPointerMove)
  window.addEventListener('pointerup', onPointerUp)
})

onBeforeUnmount(() => {
  stopPlay()
  window.removeEventListener('pointermove', onPointerMove)
  window.removeEventListener('pointerup', onPointerUp)
})
</script>

<template>
  <figure class="blog-figure-wide">
    <div class="blog-widget blog-widget-q9" id="w-q9">
      <div class="blog-ctrl">
        <button type="button" class="blog-btn" :aria-pressed="playing ? 'true' : 'false'" @click="togglePlay">
          {{ playing ? (isZh ? '❚❚ 暂停' : '❚❚ Pause') : isZh ? '▶ 回放' : '▶ Play' }}
        </button>
        <input
          class="wide"
          type="range"
          min="1"
          :max="N - 1"
          :value="cur"
          :aria-label="isZh ? '时间' : 'time'"
          @input="onRangeInput"
        />
        <span class="blog-tag">{{ isZh ? '真实 trace · commit e99c5c41' : 'real trace · commit e99c5c41' }}</span>
      </div>
      <svg
        ref="svgRef"
        viewBox="0 0 680 396"
        role="img"
        :aria-label="
          isZh
            ? 'TPC-H Q9 的算子 DAG 回放：底部一行是 probe pipeline，从 partsupp 经过四个 HashJoin、Project 到 HashAgg；上方是建表的扫描。边的粗细按对数刻度表示字节流速。最下面是 pool reserved 内存和 CPU 的时间曲线，可以拖动。'
            : 'Replay of the TPC-H Q9 operator DAG. The bottom row is the probe pipeline from partsupp through four HashJoins and a Project into HashAgg; the scans above feed the hash table builds. Edge width shows byte rate on a log scale. At the bottom, pool reserved memory and CPU over time, which you can drag.'
        "
      >
        <defs>
          <pattern id="q9dots" width="16" height="16" patternUnits="userSpaceOnUse">
            <circle cx="1" cy="1" r="0.9" class="bf-dot" />
          </pattern>
        </defs>
        <rect x="0" y="0" width="680" height="300" fill="url(#q9dots)" />

        <!-- Directed edges -->
        <g>
          <path
            v-for="e in frameState.edges"
            :key="e.id"
            :d="e.d"
            :class="['bf-q9-edge', { on: e.active, done: e.done, gap: e.gap }]"
            :style="e.strokeWidth ? { strokeWidth: `${e.strokeWidth}px` } : undefined"
          />
        </g>

        <!-- Edge labels -->
        <g>
          <text
            v-for="e in frameState.edges"
            :key="'lbl-' + e.id"
            :x="e.lx"
            :y="e.ly"
            :text-anchor="e.anchor"
            class="bf-elab"
          >
            {{ e.label }}
          </text>
        </g>

        <!-- Operator nodes -->
        <g>
          <g v-for="n in frameState.nodes" :key="n.id" :class="['bf-q9-node', n.status]">
            <title>{{ n.tooltip }}</title>
            <rect :x="colX(n.c) - W / 2" :y="n.y" :width="W" :height="H" rx="7" class="bf-card" />
            <text :x="colX(n.c)" :y="n.y + (n.s ? 14 : 21)" text-anchor="middle" class="bf-ck">{{ n.k }}</text>
            <text v-if="n.s" :x="colX(n.c)" :y="n.y + 27" text-anchor="middle" class="bf-cs">{{ n.s }}</text>
          </g>
        </g>

        <!-- Visual focus headline in top-right -->
        <text x="296" y="24" class="bf-hl">{{ frameState.hl1 }}</text>
        <text x="296" y="42" class="bf-hl2">{{ frameState.hl2 }}</text>
        <text x="296" y="60" class="bf-hl3">{{ frameState.hl3 }}</text>
        <text x="296" y="76" class="bf-hl3">{{ frameState.hl4 }}</text>

        <!-- Memory + CPU strip -->
        <text :x="MX0" y="308">
          {{ isZh ? 'pool reserved（蓝色面积）· CPU busy（橙线）' : 'pool reserved (blue area) · CPU busy (orange line)' }}
        </text>
        <line class="bf-axis" :x1="MX0" :x2="MX1" :y1="MY0" :y2="MY0" />
        <text v-for="s in secTicks" :key="'sec-' + s" :x="mx(s * 1000)" :y="MY0 + 14" text-anchor="middle">
          {{ s }}s
        </text>
        <text :x="MX1 + 4" :y="my(7898) + 4">7.9G</text>
        <path :d="memAreaPath" class="bf-memA" />
        <polyline :points="cpuPolyPoints" class="bf-cpuL" />
        <line class="bf-playhead" :x1="frameState.playheadX" :x2="frameState.playheadX" :y1="MY1 - 6" :y2="MY0" />
        <rect
          :x="MX0"
          :y="MY1 - 8"
          :width="MX1 - MX0"
          :height="MY0 - MY1 + 8"
          fill="transparent"
          style="cursor: pointer"
          @pointerdown="onScrubDown"
        />
      </svg>
      <div class="blog-readout" aria-live="polite">
        t = {{ (frameState.t / 1000).toFixed(2) }} s <span class="m">· {{ frameState.phase }}</span><br />
        <span class="m">pool reserved</span> {{ frameState.memGb }} GB
        <span class="m"> · CPU busy</span> {{ frameState.cpuPct }}%
        <span class="m"> · {{ isZh ? '这一帧间隔' : 'frame interval' }}</span> {{ frameState.dt }} ms
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
