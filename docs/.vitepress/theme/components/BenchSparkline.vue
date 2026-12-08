<script setup lang="ts">
import { computed } from 'vue'
import { queryHistory } from '../benchHistory'

// One query's GooseDB / DuckDB ratio across runs (oldest left). The y-range is
// fitted per row, so the 1.00× parity tick is drawn whenever it is in range.
const props = defineProps<{ id: string; selected: number }>()

const W = 76
const H = 22
const PAD_X = 4
const PAD_Y = 4

const geometry = computed(() => {
  const hist = queryHistory(props.id)
  const values = hist.filter((q) => q !== null).map((q) => q!.ratio)
  let lo = Math.min(...values)
  let hi = Math.max(...values)
  if (hi - lo < 0.1) {
    const mid = (hi + lo) / 2
    lo = mid - 0.05
    hi = mid + 0.05
  }
  const y = (r: number) => PAD_Y + ((hi - r) / (hi - lo)) * (H - 2 * PAD_Y)
  const step = hist.length > 1 ? (W - 2 * PAD_X) / (hist.length - 1) : 0
  const points = hist.map((q, i) =>
    q ? { i, x: PAD_X + i * step, y: y(q.ratio), slower: !q.goose_faster } : null,
  )
  const path = points
    .map((p, i) => (p ? `${i === 0 || !points[i - 1] ? 'M' : 'L'}${p.x.toFixed(1)},${p.y.toFixed(1)}` : ''))
    .join('')
  const parityY = lo <= 1 && hi >= 1 ? y(1) : null
  return { points, path, parityY }
})
</script>

<template>
  <svg class="spark-svg" :viewBox="`0 0 ${W} ${H}`" :width="W" :height="H" aria-hidden="true" focusable="false">
    <line v-if="geometry.parityY !== null" :x1="0" :x2="W" :y1="geometry.parityY" :y2="geometry.parityY" class="spark-parity" />
    <path :d="geometry.path" class="spark-line" />
    <template v-for="(p, k) in geometry.points" :key="k">
      <circle
        v-if="p"
        :cx="p.x"
        :cy="p.y"
        :r="p.i === selected ? 3.4 : 2"
        :class="[p.slower ? 'spark-dot-slower' : 'spark-dot', { 'spark-dot-sel': p.i === selected }]"
      />
    </template>
  </svg>
</template>
