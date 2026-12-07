// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { createContentLoader } from 'vitepress'

export interface Post {
  title: string
  url: string
  date: string
  order?: number
  author: string[]
  hideAuthor?: boolean
  readingTime?: string
  tags: string[]
  summary: string
  translation?: string
}

export function normalizeDate(raw: unknown): string {
  if (raw instanceof Date) {
    return raw.toISOString().slice(0, 10)
  }
  return String(raw ?? '').slice(0, 10)
}

export function normalizeList(raw: unknown): string[] {
  if (Array.isArray(raw)) {
    return raw.map((v) => String(v))
  }
  if (typeof raw === 'string' && raw.trim().length > 0) {
    return [raw.trim()]
  }
  return []
}

export function makePostsLoader(glob: string) {
  return createContentLoader(glob, {
    transform(raw): Post[] {
      return raw
        .filter((p) => !p.frontmatter.draft)
        .map((p) => ({
          title: String(p.frontmatter.title ?? ''),
          url: p.url,
          date: normalizeDate(p.frontmatter.date),
          order: typeof p.frontmatter.order === 'number' ? p.frontmatter.order : undefined,
          author: normalizeList(p.frontmatter.author),
          hideAuthor: Boolean(p.frontmatter.hideAuthor),
          readingTime: p.frontmatter.readingTime ? String(p.frontmatter.readingTime) : undefined,
          tags: normalizeList(p.frontmatter.tags),
          summary: String(p.frontmatter.summary ?? '').trim(),
          translation: p.frontmatter.translation ? String(p.frontmatter.translation) : undefined,
        }))
        .sort(
          (a, b) =>
            b.date.localeCompare(a.date) ||
            (a.order ?? 999) - (b.order ?? 999) ||
            a.url.localeCompare(b.url),
        )
    },
  })
}
