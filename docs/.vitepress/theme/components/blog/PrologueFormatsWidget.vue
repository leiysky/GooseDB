<script setup lang="ts">
import { useData } from 'vitepress'
import { computed } from 'vue'
import { PROLOGUE_FORMAT_ROWS } from './data/prologueData'

const props = defineProps<{ lang?: 'zh' | 'en' }>()
const { lang: vpLang } = useData()
const isZh = computed(() => (props.lang ? props.lang === 'zh' : vpLang.value.startsWith('zh')))

const headers = computed(() =>
  isZh.value
    ? ['开放', '对对象存储友好', '能精确跳读', '能承受小批量写入']
    : ['Open', 'Object-store friendly', 'Precise skipping', 'Absorbs small writes'],
)
</script>

<template>
  <figure class="blog-figure-wide" id="fig-formats">
    <div class="blog-widget">
      <div class="bf-fmt-scroll">
        <table class="bf-fmt-table">
          <thead>
            <tr>
              <th></th>
              <th v-for="h in headers" :key="h">{{ h }}</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="row in PROLOGUE_FORMAT_ROWS" :key="row.name" :class="{ 'bf-fmt-dashed': row.dashedTop }">
              <td class="bf-fmt-name">{{ row.name }}</td>
              <td v-for="(sc, idx) in row.scores" :key="idx" class="bf-fmt-cell">
                <svg v-if="sc === 'yes'" class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12" aria-label="yes">
                  <circle cx="6" cy="6" r="5" fill="var(--blog-fig-blue)" />
                </svg>
                <svg
                  v-else-if="sc === 'partly'"
                  class="bf-fmt-dot"
                  width="12"
                  height="12"
                  viewBox="0 0 12 12"
                  aria-label="partly"
                >
                  <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-muted)" stroke-width="1.2" />
                  <path d="M6 1.5 A4.5 4.5 0 0 1 6 10.5 Z" fill="var(--blog-fig-muted)" />
                </svg>
                <svg v-else class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12" aria-label="no">
                  <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-orange)" stroke-width="1.4" />
                </svg>
              </td>
              <td class="bf-fmt-note">{{ isZh ? row.noteZh : row.noteEn }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <div class="blog-readout bf-fmt-legend">
        <span class="m">
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="5" fill="var(--blog-fig-blue)" />
          </svg>
          {{ isZh ? ' 是' : ' yes' }}&#x3000;
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-muted)" stroke-width="1.2" />
            <path d="M6 1.5 A4.5 4.5 0 0 1 6 10.5 Z" fill="var(--blog-fig-muted)" />
          </svg>
          {{ isZh ? ' 部分' : ' partly' }}&#x3000;
          <svg class="bf-fmt-dot" width="12" height="12" viewBox="0 0 12 12">
            <circle cx="6" cy="6" r="4.5" fill="none" stroke="var(--blog-fig-orange)" stroke-width="1.4" />
          </svg>
          {{ isZh ? ' 否' : ' no' }}
        </span>
      </div>
    </div>
    <figcaption><slot /></figcaption>
  </figure>
</template>
