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

import { mkdirSync, writeFileSync } from 'node:fs'
import path from 'node:path'
import { createContentLoader, type SiteConfig } from 'vitepress'
import { AUTHORS } from '../blog/authors'
import { normalizeDate, normalizeList } from './blog'

function escapeXml(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;')
}

function toRfc822(isoDate: string): string {
  const parsed = new Date(`${isoDate}T00:00:00Z`)
  return Number.isNaN(parsed.getTime()) ? new Date().toUTCString() : parsed.toUTCString()
}

export async function writeRssFeed(
  config: SiteConfig,
  site: string,
  glob: string,
  outFile: string,
  lang: 'en-US' | 'zh-CN',
): Promise<void> {
  const isZh = lang === 'zh-CN'
  const blogUrl = `${site}${isZh ? '/zh/blog/' : '/blog/'}`
  const selfUrl = `${site}/${outFile}`
  const title = isZh ? 'GooseDB 博客' : 'GooseDB Blog'
  const description = isZh
    ? 'GooseDB 版本发布、工程架构与单机/分布式性能基准文章。'
    : 'GooseDB release announcements, engineering deep dives, and reproducible benchmarks.'

  const raw = await createContentLoader(glob, { excerpt: false }).load()
  const posts = raw
    .filter((p) => !p.frontmatter.draft)
    .map((p) => ({
      title: String(p.frontmatter.title ?? ''),
      url: p.url,
      date: normalizeDate(p.frontmatter.date),
      order: typeof p.frontmatter.order === 'number' ? p.frontmatter.order : undefined,
      author: p.frontmatter.hideAuthor ? [] : normalizeList(p.frontmatter.author),
      tags: normalizeList(p.frontmatter.tags),
      summary: String(p.frontmatter.summary ?? '').trim(),
    }))
    .sort(
      (a, b) =>
        b.date.localeCompare(a.date) ||
        (a.order ?? 999) - (b.order ?? 999) ||
        a.url.localeCompare(b.url),
    )
    .slice(0, 30)

  const itemsXml = posts
    .map((post) => {
      const link = `${site}${post.url}`
      const authorNames = post.author
        .map((id) => {
          const info = AUTHORS[id]
          return info ? (isZh && info.nameZh ? info.nameZh : info.name) : id
        })
        .join(', ')
      const categories = post.tags
        .map((tag) => `      <category>${escapeXml(tag)}</category>`)
        .join('\n')
      return [
        '    <item>',
        `      <title>${escapeXml(post.title)}</title>`,
        `      <link>${escapeXml(link)}</link>`,
        `      <guid isPermaLink="true">${escapeXml(link)}</guid>`,
        `      <pubDate>${escapeXml(toRfc822(post.date))}</pubDate>`,
        `      <description>${escapeXml(post.summary)}</description>`,
        authorNames ? `      <dc:creator>${escapeXml(authorNames)}</dc:creator>` : '',
        categories,
        '    </item>',
      ]
        .filter(Boolean)
        .join('\n')
    })
    .join('\n')

  const lastBuildDate = posts.length > 0 ? toRfc822(posts[0].date) : new Date().toUTCString()
  const xml = `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:dc="http://purl.org/dc/elements/1.1/">
  <channel>
    <title>${escapeXml(title)}</title>
    <link>${escapeXml(blogUrl)}</link>
    <atom:link href="${escapeXml(selfUrl)}" rel="self" type="application/rss+xml" />
    <description>${escapeXml(description)}</description>
    <language>${lang}</language>
    <copyright>Copyright 2026 GooseDB Developers, Apache-2.0</copyright>
    <lastBuildDate>${escapeXml(lastBuildDate)}</lastBuildDate>
${itemsXml}
  </channel>
</rss>
`

  const fullOut = path.join(config.outDir, outFile)
  mkdirSync(path.dirname(fullOut), { recursive: true })
  writeFileSync(fullOut, xml, 'utf8')
}
