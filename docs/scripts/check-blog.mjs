#!/usr/bin/env node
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

import { existsSync, readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const docsRoot = path.resolve(__dirname, '..')

function extractObjectKeys(filePath, constName) {
  const src = readFileSync(filePath, 'utf8')
  const marker = `export const ${constName}`
  const start = src.indexOf(marker)
  if (start === -1) {
    throw new Error(`Could not locate ${marker} in ${filePath}`)
  }
  const braceStart = src.indexOf('{', start)
  let depth = 0
  let braceEnd = -1
  for (let i = braceStart; i < src.length; i++) {
    if (src[i] === '{') depth++
    else if (src[i] === '}') {
      depth--
      if (depth === 0) {
        braceEnd = i
        break
      }
    }
  }
  const block = src.slice(braceStart + 1, braceEnd)
  const keys = new Set()
  let level = 0
  for (const line of block.split('\n')) {
    const trimmed = line.trim()
    if (level === 0) {
      const m = trimmed.match(/^(?:'([^']+)'|"([^"]+)"|([A-Za-z0-9_-]+))\s*:\s*\{/)
      if (m) keys.add(m[1] ?? m[2] ?? m[3])
    }
    for (const ch of trimmed) {
      if (ch === '{') level++
      else if (ch === '}') level--
    }
  }
  return keys
}

function walkPostFiles(baseDir) {
  const results = []
  if (!existsSync(baseDir)) return results
  for (const entry of readdirSync(baseDir, { withFileTypes: true })) {
    const full = path.join(baseDir, entry.name)
    if (entry.isDirectory() && /^2\d{3}$/.test(entry.name)) {
      for (const child of readdirSync(full, { withFileTypes: true })) {
        if (child.isFile() && child.name.endsWith('.md')) {
          results.push(path.join(full, child.name))
        }
      }
    }
  }
  return results.sort()
}

function unquote(val) {
  const trimmed = val.trim()
  if (
    (trimmed.startsWith('"') && trimmed.endsWith('"')) ||
    (trimmed.startsWith("'") && trimmed.endsWith("'"))
  ) {
    return trimmed.slice(1, -1)
  }
  return trimmed
}

function parseFrontmatter(content) {
  const match = content.match(/^---\r?\n([\s\S]*?)\r?\n---\r?\n([\s\S]*)$/)
  if (!match) return null
  const rawYaml = match[1]
  const body = match[2]
  const data = {}
  const lines = rawYaml.split(/\r?\n/)
  let i = 0
  while (i < lines.length) {
    const line = lines[i]
    if (!line.trim() || line.trim().startsWith('#')) {
      i++
      continue
    }
    const kv = line.match(/^([A-Za-z0-9_-]+):\s*(.*)$/)
    if (!kv) {
      i++
      continue
    }
    const key = kv[1]
    const rest = kv[2].trim()
    if (rest === '>' || rest === '>-' || rest === '|' || rest === '|-') {
      const parts = []
      i++
      while (i < lines.length && (/^\s+/.test(lines[i]) || lines[i].trim() === '')) {
        parts.push(lines[i].trim())
        i++
      }
      data[key] = parts.filter(Boolean).join(' ')
      continue
    }
    if (rest === '') {
      const items = []
      i++
      while (i < lines.length && /^\s+-\s+/.test(lines[i])) {
        items.push(unquote(lines[i].replace(/^\s+-\s+/, '')))
        i++
      }
      data[key] = items.length > 0 ? items : ''
      continue
    }
    if (rest.startsWith('[') && rest.endsWith(']')) {
      const inner = rest.slice(1, -1).trim()
      data[key] = inner ? inner.split(',').map((s) => unquote(s)) : []
    } else if (rest === 'true') {
      data[key] = true
    } else if (rest === 'false') {
      data[key] = false
    } else {
      // Strip inline comment outside quotes
      const cleaned = rest.replace(/\s+#.*$/, '')
      data[key] = unquote(cleaned)
    }
    i++
  }
  return { data, body, rawYaml }
}

const validAuthors = extractObjectKeys(path.join(docsRoot, 'blog/authors.ts'), 'AUTHORS')
const validTags = extractObjectKeys(path.join(docsRoot, 'blog/tags.ts'), 'ALLOWED_TAGS')

const postFiles = [
  ...walkPostFiles(path.join(docsRoot, 'blog')),
  ...walkPostFiles(path.join(docsRoot, 'zh/blog')),
]

if (postFiles.length === 0) {
  console.error('check-blog: no blog posts found under docs/blog/2*/ or docs/zh/blog/2*/')
  process.exit(1)
}

const errors = []

for (const file of postFiles) {
  const rel = path.relative(docsRoot, file)
  const content = readFileSync(file, 'utf8')
  const parsed = parseFrontmatter(content)
  if (!parsed) {
    errors.push(`${rel}: missing or malformed YAML frontmatter`)
    continue
  }
  const { data, body } = parsed

  for (const field of ['title', 'date', 'author', 'tags', 'summary']) {
    const val = data[field]
    const empty =
      val === undefined ||
      val === '' ||
      (Array.isArray(val) && val.length === 0)
    if (empty) {
      errors.push(`${rel}: missing required frontmatter field "${field}"`)
    }
  }

  if (typeof data.date === 'string' && !/^\d{4}-\d{2}-\d{2}$/.test(data.date)) {
    errors.push(`${rel}: date "${data.date}" must be YYYY-MM-DD`)
  }

  const authors = Array.isArray(data.author) ? data.author : data.author ? [String(data.author)] : []
  for (const id of authors) {
    if (!validAuthors.has(id)) {
      errors.push(`${rel}: unknown author "${id}" (valid: ${Array.from(validAuthors).join(', ')})`)
    }
  }

  const tags = Array.isArray(data.tags) ? data.tags : []
  for (const tag of tags) {
    if (!validTags.has(tag)) {
      errors.push(`${rel}: unknown tag "${tag}" (valid: ${Array.from(validTags).join(', ')})`)
    }
  }

  const isDraft = data.draft === true
  if (!isDraft && (content.includes('[TODO') || body.includes('[VERIFY'))) {
    errors.push(`${rel}: non-draft post contains unresolved [TODO or [VERIFY marker`)
  }
}

if (errors.length > 0) {
  for (const err of errors) console.error(`check-blog: ${err}`)
  process.exit(1)
}

console.log(`check-blog: OK (${postFiles.length} posts validated against ${validAuthors.size} authors and ${validTags.size} tags)`)
