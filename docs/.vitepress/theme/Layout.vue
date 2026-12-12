<script setup lang="ts">
import { useData, useRoute } from 'vitepress'
import { computed, ref } from 'vue'
import DefaultTheme from 'vitepress/theme-without-fonts'
import BrandTitle from './components/BrandTitle.vue'
import PaletteSwitch from './components/PaletteSwitch.vue'
import MorePosts from './components/MorePosts.vue'
import PostHeader from './components/PostHeader.vue'
import { defaultPalette, type Palette } from './palette'

const palette = ref<Palette>(defaultPalette)
const route = useRoute()
const { lang } = useData()

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const blogLang = computed(() =>
  lang.value === 'zh-CN' || route.path.startsWith('/zh/') ? 'zh' : 'en',
)
</script>

<template>
  <DefaultTheme.Layout
    :class="{ 'is-blog-post': isBlogPost }"
    :data-blog-post="isBlogPost ? 'true' : undefined"
    :data-blog-lang="isBlogPost ? blogLang : undefined"
  >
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
    <template #doc-footer-before>
      <MorePosts v-if="isBlogPost" />
    </template>
  </DefaultTheme.Layout>
</template>
