---
title: Blog Tags
description: Browse GooseDB blog posts by tag.
sidebar: false
aside: false
---

<script setup>
import { computed } from 'vue'
import { withBase } from 'vitepress'
import { data as posts } from './posts.data'
import { ALLOWED_TAGS } from './tags'

const grouped = computed(() => {
  const map = new Map()
  for (const post of posts) {
    for (const tag of post.tags) {
      if (!map.has(tag)) map.set(tag, [])
      map.get(tag).push(post)
    }
  }
  return Array.from(map.entries())
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([id, items]) => ({
      id,
      label: ALLOWED_TAGS[id]?.en ?? id,
      items,
    }))
})
</script>

# Tags

[← Back to Blog](/blog/)

<p v-if="grouped.length === 0">No published posts yet.</p>

<div v-for="group in grouped" :key="group.id" class="blog-tag-section">
  <h2 :id="group.id">#{{ group.label }}</h2>
  <ul>
    <li v-for="post in group.items" :key="post.url">
      <span class="blog-date">{{ post.date }}</span> —
      <a :href="withBase(post.url)" :target="post.url.endsWith('.html') ? '_self' : undefined">{{ post.title }}</a>
    </li>
  </ul>
</div>
