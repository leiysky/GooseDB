<script setup lang="ts">
import { useData } from 'vitepress'
import { computed, onMounted, watch } from 'vue'
import { defaultPalette, isPalette, paletteKey, palettes, type Palette } from '../palette'

const palette = defineModel<Palette>({ required: true })
const { isDark, lang } = useData()
const isZh = computed(() => lang.value.toLowerCase().startsWith('zh'))

function apply(mode: Palette) {
  palette.value = mode
  isDark.value = mode === 'dark'
  const root = document.documentElement
  root.dataset.palette = mode
  root.classList.toggle('dark', mode === 'dark')
}

function select(mode: Palette) {
  apply(mode)
  try {
    localStorage.setItem(paletteKey, mode)
    localStorage.setItem('vitepress-theme-appearance', mode)
  } catch {
    // The selected palette still applies when browser storage is unavailable.
  }
}

watch(isDark, (dark) => {
  if (dark !== (palette.value === 'dark')) apply(palette.value)
}, { flush: 'post' })

onMounted(() => {
  const saved = document.documentElement.dataset.palette
  apply(isPalette(saved) ? saved : defaultPalette)
})
</script>

<template>
  <div class="palette-group" role="group" :aria-label="isZh ? '主题模式' : 'Color theme'">
    <button
      v-for="mode in palettes"
      :key="mode.id"
      type="button"
      class="palette-btn"
      :class="{ active: palette === mode.id }"
      :aria-pressed="palette === mode.id"
      @click="select(mode.id)"
    >
      {{ isZh ? mode.labelZh : mode.label }}
    </button>
  </div>
</template>
