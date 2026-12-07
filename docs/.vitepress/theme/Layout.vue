<script setup lang="ts">
import { ref } from 'vue'
import DefaultTheme from 'vitepress/theme-without-fonts'
import BrandTitle from './components/BrandTitle.vue'
import PaletteSwitch from './components/PaletteSwitch.vue'
import PostHeader from './components/PostHeader.vue'
import { defaultPalette, type Palette } from './palette'

const palette = ref<Palette>(defaultPalette)
</script>

<template>
  <DefaultTheme.Layout>
    <template #nav-bar-title-before>
      <BrandTitle />
    </template>
    <template #nav-bar-content-after>
      <PaletteSwitch v-model="palette" class="palette-desktop" />
    </template>
    <template #nav-screen-content-after>
      <PaletteSwitch v-model="palette" class="palette-mobile" />
    </template>
    <template #doc-before>
      <PostHeader />
    </template>
  </DefaultTheme.Layout>
</template>
