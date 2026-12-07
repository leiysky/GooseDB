<script setup lang="ts">
import { useData } from 'vitepress'
import { computed } from 'vue'
import {
  PROLOGUE_CLICKHOUSE_MILESTONES,
  PROLOGUE_DUCKDB_MILESTONES,
  PROLOGUE_TIMELINE_YEARS,
} from './data/prologueData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const yearLines = PROLOGUE_TIMELINE_YEARS.map((year, i) => ({
  year,
  x: 110 + i * 50,
}))
</script>

<template>
  <figure class="blog-figure-wide" id="fig-timeline">
    <div class="blog-widget">
      <svg
        viewBox="0 0 680 230"
        role="img"
        :aria-label="
          isZh
            ? '时间线：上面一行是 DuckDB 的执行引擎里程碑，下面一行是 ClickHouse 补齐 join 能力的过程，2016 到 2026 年。'
            : 'Timeline: top row is DuckDB execution milestones, bottom row is ClickHouse catching up on joins, 2016 to 2026.'
        "
      >
        <g v-for="yl in yearLines" :key="yl.year">
          <line class="bf-grid" :x1="yl.x" :x2="yl.x" y1="20" y2="200" />
          <text :x="yl.x" y="218" text-anchor="middle">{{ yl.year }}</text>
        </g>

        <text x="8" y="64" class="bf-t-fg" style="font-weight: 600">DuckDB</text>
        <line x1="110" x2="660" y1="60" y2="60" stroke="var(--blog-fig-blue)" stroke-width="1.5" opacity="0.5" />
        <g v-for="m in PROLOGUE_DUCKDB_MILESTONES" :key="m.en">
          <circle :cx="m.x" cy="60" r="4.5" fill="var(--blog-fig-blue)" />
          <text :x="m.x" :y="m.yLabel" text-anchor="middle" class="bf-t-fg" style="font-size: 10.5px">
            {{ isZh ? m.zh : m.en }}
          </text>
        </g>

        <text x="8" y="154" class="bf-t-fg" style="font-weight: 600">ClickHouse join</text>
        <line x1="110" x2="660" y1="150" y2="150" stroke="var(--blog-fig-orange)" stroke-width="1.5" opacity="0.5" />
        <g v-for="m in PROLOGUE_CLICKHOUSE_MILESTONES" :key="m.en">
          <circle :cx="m.x" cy="150" r="4.5" fill="var(--blog-fig-orange)" />
          <text :x="m.x" :y="m.yLabel" text-anchor="middle" class="bf-t-fg" style="font-size: 10.5px">
            {{ isZh ? m.zh : m.en }}
          </text>
        </g>
      </svg>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
