<script setup lang="ts">
import { withBase } from 'vitepress'
import { computed, onMounted, ref } from 'vue'
import type { Post } from '../../blog'
import { AUTHORS } from '../../../blog/authors'
import { ALLOWED_TAGS } from '../../../blog/tags'

const props = withDefaults(
  defineProps<{
    posts: Post[]
    lang?: 'en' | 'zh'
    showTagsLink?: boolean
  }>(),
  {
    lang: 'en',
    showTagsLink: true,
  },
)

const isZh = computed(() => props.lang === 'zh')
const activeTag = ref<string | null>(null)

onMounted(() => {
  const params = new URLSearchParams(window.location.search)
  const tag = params.get('tag')
  if (tag) activeTag.value = tag
})

const availableTags = computed(() => {
  const set = new Set<string>()
  for (const post of props.posts) {
    for (const tag of post.tags) set.add(tag)
  }
  return Array.from(set).sort()
})

const visiblePosts = computed(() => {
  if (!activeTag.value) return props.posts
  return props.posts.filter((p) => p.tags.includes(activeTag.value!))
})

function tagLabel(id: string): string {
  const info = ALLOWED_TAGS[id]
  return info ? (isZh.value ? info.zh : info.en) : id
}

function authorNames(ids: string[]): string {
  return ids
    .map((id) => {
      const info = AUTHORS[id]
      return info ? (isZh.value && info.nameZh ? info.nameZh : info.name) : id
    })
    .join(', ')
}

function tagHref(id: string): string {
  return withBase(`${isZh.value ? '/zh/blog/tags' : '/blog/tags'}#${id}`)
}

const feedHref = computed(() => withBase(isZh.value ? '/zh/feed.xml' : '/feed.xml'))
const tagsPageHref = computed(() => withBase(isZh.value ? '/zh/blog/tags' : '/blog/tags'))
</script>

<template>
  <div class="blog-list-shell">
    <div class="blog-toolbar">
      <div
        v-if="availableTags.length"
        class="blog-filter-pills"
        role="group"
        :aria-label="isZh ? '按标签筛选' : 'Filter by tag'"
      >
        <button
          type="button"
          class="filter-pill"
          :class="{ active: activeTag === null }"
          @click="activeTag = null"
        >
          {{ isZh ? '全部' : 'All' }} ({{ posts.length }})
        </button>
        <button
          v-for="tag in availableTags"
          :key="tag"
          type="button"
          class="filter-pill"
          :class="{ active: activeTag === tag }"
          @click="activeTag = activeTag === tag ? null : tag"
        >
          {{ tagLabel(tag) }}
        </button>
      </div>
      <div class="blog-toolbar-links">
        <a v-if="showTagsLink" :href="tagsPageHref" class="inline-link">
          {{ isZh ? '所有标签' : 'All tags' }}
        </a>
        <a :href="feedHref" class="inline-link" target="_blank" rel="noopener">
          RSS
        </a>
      </div>
    </div>

    <div v-if="posts.length === 0" class="blog-empty">
      {{
        isZh
          ? '暂未发布文章，欢迎订阅 RSS 接收后续发布与技术文章。'
          : 'No published posts yet. Subscribe via RSS for release notes and engineering write-ups.'
      }}
    </div>

    <div v-else-if="visiblePosts.length === 0" class="blog-empty">
      {{ isZh ? '暂无符合条件的文章。' : 'No posts match the selected tag.' }}
    </div>

    <ol v-else class="blog-cards">
      <li v-for="post in visiblePosts" :key="post.url" class="card blog-card">
        <div class="blog-card-meta">
          <time :datetime="post.date" class="blog-date">{{ post.date }}</time>
          <template v-if="post.readingTime">
            <span class="blog-meta-sep" aria-hidden="true">·</span>
            <span class="blog-reading-time">{{ post.readingTime }}</span>
          </template>
          <template v-if="!post.hideAuthor && post.author.length">
            <span class="blog-meta-sep" aria-hidden="true">·</span>
            <span class="blog-authors">{{ authorNames(post.author) }}</span>
          </template>
          <a v-if="post.translation" :href="withBase(post.translation)" class="blog-card-translation">
            {{ isZh ? 'EN' : '中文' }}
          </a>
        </div>
        <h2 class="blog-card-title">
          <a :href="withBase(post.url)">{{ post.title }}</a>
        </h2>
        <p class="blog-card-summary">{{ post.summary }}</p>
        <div v-if="post.tags.length" class="blog-tags">
          <a v-for="tag in post.tags" :key="tag" :href="tagHref(tag)" class="blog-tag-chip">
            #{{ tagLabel(tag) }}
          </a>
        </div>
      </li>
    </ol>
  </div>
</template>
