<script setup lang="ts">
import { useData, useRoute, withBase } from 'vitepress'
import { computed } from 'vue'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'

const { frontmatter, lang } = useData()
const route = useRoute()

const isBlogPost = computed(() => /^\/(zh\/)?blog\/2/.test(route.path))
const isZh = computed(() => lang.value === 'zh-CN' || route.path.startsWith('/zh/'))
const isEditorial = computed(() => Boolean(frontmatter.value.editorial))
const hideAuthor = computed(() => Boolean(frontmatter.value.hideAuthor))

const title = computed(() => String(frontmatter.value.title ?? ''))

const dateText = computed(() => {
  const raw = frontmatter.value.date
  if (!raw) return ''
  if (raw instanceof Date) return raw.toISOString().slice(0, 10)
  return String(raw).slice(0, 10)
})

const readingTime = computed(() =>
  frontmatter.value.readingTime ? String(frontmatter.value.readingTime) : '',
)

const authors = computed(() => {
  if (hideAuthor.value) return []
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
  if (isEditorial.value) return []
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
    <nav class="blog-post-crumb" :aria-label="isZh ? '面包屑导航' : 'Breadcrumb'">
      <a :href="backHref" class="blog-back-link">{{ isZh ? '博客' : 'Blog' }}</a>
      <span class="blog-crumb-sep" aria-hidden="true">›</span>
      <span class="blog-crumb-current">{{ title }}</span>
    </nav>

    <h1 v-if="isEditorial && title" class="blog-post-title">{{ title }}</h1>

    <div class="blog-post-meta">
      <time v-if="dateText" :datetime="dateText" class="blog-date">{{ dateText }}</time>
      <template v-if="readingTime">
        <span class="blog-meta-sep" aria-hidden="true">·</span>
        <span class="blog-reading-time">{{ readingTime }}</span>
      </template>
      <template v-if="authors.length">
        <span class="blog-meta-sep" aria-hidden="true">·</span>
        <span class="blog-authors">
          <template v-for="(author, idx) in authors" :key="author.id">
            <a v-if="author.github" :href="author.github" target="_blank" rel="noopener noreferrer">
              {{ author.name }}
            </a>
            <span v-else>{{ author.name }}</span>
            <span v-if="idx < authors.length - 1">, </span>
          </template>
        </span>
      </template>
      <template v-if="translationHref">
        <span class="blog-meta-sep" aria-hidden="true">·</span>
        <a
          :href="translationHref"
          class="blog-lang-link"
          :hreflang="isZh ? 'en' : 'zh-CN'"
          :lang="isZh ? 'en' : 'zh-CN'"
        >
          {{ isZh ? 'English' : '中文' }}
        </a>
      </template>
    </div>

    <div v-if="tags.length" class="blog-tags">
      <a v-for="tag in tags" :key="tag.id" :href="tag.href" class="blog-tag-chip">
        #{{ tag.label }}
      </a>
    </div>
  </header>
</template>
