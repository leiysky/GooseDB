<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed } from 'vue'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'

const { frontmatter, lang } = useData()
const route = useRoute()

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const isZh = computed(() => lang.value === 'zh-CN' || route.path.startsWith('/zh/'))

const dateText = computed(() => {
  const raw = frontmatter.value.date
  if (!raw) return ''
  if (raw instanceof Date) return raw.toISOString().slice(0, 10)
  return String(raw).slice(0, 10)
})

const authors = computed(() => {
  const raw = frontmatter.value.author
  const ids = Array.isArray(raw) ? raw.map(String) : raw ? [String(raw)] : []
  return ids.map((id) => {
    const info = AUTHORS[id]
    return {
      id,
      name: info ? (isZh.value && info.nameZh ? info.nameZh : info.name) : id,
      github: info?.github,
    }
  })
})

const tags = computed(() => {
  const raw = frontmatter.value.tags
  const ids = Array.isArray(raw) ? raw.map(String) : []
  return ids.map((id) => {
    const info = ALLOWED_TAGS[id]
    return {
      id,
      label: info ? (isZh.value ? info.zh : info.en) : id,
      href: withBase(`${isZh.value ? '/zh/blog/tags' : '/blog/tags'}#${id}`),
    }
  })
})

const backHref = computed(() => withBase(isZh.value ? '/zh/blog/' : '/blog/'))
const translationHref = computed(() =>
  frontmatter.value.translation ? withBase(String(frontmatter.value.translation)) : null,
)
</script>

<template>
  <header v-if="isBlogPost" class="blog-post-header">
    <div class="blog-post-crumb">
      <a :href="backHref" class="blog-back-link">
        {{ isZh ? '← 返回博客列表' : '← All posts' }}
      </a>
      <a v-if="translationHref" :href="translationHref" class="blog-lang-link">
        {{ isZh ? 'Read in English →' : '阅读中文版 →' }}
      </a>
    </div>

    <div class="blog-post-meta">
      <time v-if="dateText" :datetime="dateText" class="blog-date">{{ dateText }}</time>
      <span v-if="authors.length" class="blog-meta-sep" aria-hidden="true">·</span>
      <span v-if="authors.length" class="blog-authors">
        <template v-for="(author, idx) in authors" :key="author.id">
          <a v-if="author.github" :href="author.github" target="_blank" rel="noopener noreferrer">
            {{ author.name }}
          </a>
          <span v-else>{{ author.name }}</span>
          <span v-if="idx < authors.length - 1">, </span>
        </template>
      </span>
    </div>

    <div v-if="tags.length" class="blog-tags">
      <a v-for="tag in tags" :key="tag.id" :href="tag.href" class="blog-tag-chip">
        #{{ tag.label }}
      </a>
    </div>
  </header>
</template>
