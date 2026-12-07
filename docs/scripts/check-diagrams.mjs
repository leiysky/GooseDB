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

import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import vm from 'node:vm'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const docsRoot = path.resolve(__dirname, '..')
const catalogPath = path.join(docsRoot, '.vitepress/diagrams/catalog.ts')

async function loadCatalog() {
  try {
    const mod = await import(pathToFileURL(catalogPath).href)
    if (Array.isArray(mod.ARCH_DIAGRAMS)) return mod.ARCH_DIAGRAMS
  } catch {
    // Fallback for Node < 22.6 without native TypeScript stripping
  }
  const raw = readFileSync(catalogPath, 'utf8')
  const marker = 'export const ARCH_DIAGRAMS'
  const start = raw.indexOf(marker)
  if (start === -1) {
    throw new Error(`Could not locate ${marker} in ${catalogPath}`)
  }
  const eqIdx = raw.indexOf('=', start)
  const arrStart = raw.indexOf('[', eqIdx)
  let depth = 0
  let inStr = null
  let escaped = false
  let arrEnd = -1
  for (let i = arrStart; i < raw.length; i++) {
    const ch = raw[i]
    if (inStr) {
      if (escaped) {
        escaped = false
      } else if (ch === '\\') {
        escaped = true
      } else if (ch === inStr) {
        inStr = null
      }
      continue
    }
    if (ch === "'" || ch === '"' || ch === '`') {
      inStr = ch
    } else if (ch === '[') {
      depth++
    } else if (ch === ']') {
      depth--
      if (depth === 0) {
        arrEnd = i
        break
      }
    }
  }
  if (arrEnd === -1) {
    throw new Error(`Could not parse ARCH_DIAGRAMS array in ${catalogPath}`)
  }
  const literal = raw.slice(arrStart, arrEnd + 1)
  return vm.runInNewContext(`(${literal})`, Object.create(null))
}

function walkMarkdownFiles(dir, out = []) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === 'node_modules' || entry.name === '.vitepress') continue
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) {
      walkMarkdownFiles(full, out)
    } else if (entry.isFile() && entry.name.endsWith('.md')) {
      out.push(full)
    }
  }
  return out.sort()
}

function stripFencedCode(md) {
  return md.replace(/^```[\s\S]*?^```/gm, '').replace(/`[^`\n]+`/g, '')
}

function checkLength(errors, prefix, field, value, max) {
  if (typeof value === 'string' && value.length > max) {
    errors.push(`${prefix}: ${field} is ${value.length} chars (max ${max}): "${value}"`)
  }
}

const VALID_LAYOUTS = new Set(['pipeline', 'layers', 'topology'])
const VALID_TONES = new Set(['surface', 'accent', 'subtle', 'dashed', 'storage', 'warn', 'info'])
const VALID_EDGE_STYLES = new Set(['solid', 'dashed', 'accent'])
const VALID_SIDES = new Set(['top', 'right', 'bottom', 'left'])

const diagrams = await loadCatalog()
const errors = []
const diagramIds = new Set()

if (!Array.isArray(diagrams) || diagrams.length === 0) {
  errors.push('catalog.ts: ARCH_DIAGRAMS must be a non-empty array')
}

for (const d of diagrams ?? []) {
  const id = typeof d?.id === 'string' ? d.id.trim() : ''
  const prefix = id ? `diagram "${id}"` : 'diagram <missing-id>'

  if (!id) {
    errors.push(`${prefix}: missing non-empty "id"`)
    continue
  }
  if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(id)) {
    errors.push(`${prefix}: id must be kebab-case`)
  }
  if (diagramIds.has(id)) {
    errors.push(`${prefix}: duplicate diagram id`)
  }
  diagramIds.add(id)

  if (typeof d.title !== 'string' || !d.title.trim()) {
    errors.push(`${prefix}: missing non-empty "title"`)
  } else {
    checkLength(errors, prefix, 'title', d.title, 80)
  }

  if (typeof d.description !== 'string' || d.description.trim().length < 20) {
    errors.push(`${prefix}: "description" must be at least 20 chars for SVG accessibility`)
  }

  if (!VALID_LAYOUTS.has(d.layout)) {
    errors.push(`${prefix}: unknown layout "${d.layout}"`)
    continue
  }

  if (d.layout === 'pipeline') {
    if (!Array.isArray(d.stages) || d.stages.length < 2) {
      errors.push(`${prefix}: pipeline requires at least 2 stages`)
      continue
    }
    const stageIds = new Set()
    for (const s of d.stages) {
      if (typeof s.id !== 'string' || !s.id.trim()) {
        errors.push(`${prefix}: stage missing id`)
        continue
      }
      if (stageIds.has(s.id)) {
        errors.push(`${prefix}: duplicate stage id "${s.id}"`)
      }
      stageIds.add(s.id)
      if (!s.title || typeof s.title !== 'string') {
        errors.push(`${prefix} stage "${s.id}": missing title`)
      }
      checkLength(errors, `${prefix} stage "${s.id}"`, 'title', s.title, 34)
      checkLength(errors, `${prefix} stage "${s.id}"`, 'tag', s.tag, 32)
      checkLength(errors, `${prefix} stage "${s.id}"`, 'detail', s.detail, 130)
      if (s.tone && !VALID_TONES.has(s.tone)) {
        errors.push(`${prefix} stage "${s.id}": invalid tone "${s.tone}"`)
      }
      for (const si of s.subItems ?? []) {
        checkLength(errors, `${prefix} stage "${s.id}" subItem`, 'title', si.title, 32)
        checkLength(errors, `${prefix} stage "${s.id}" subItem`, 'detail', si.detail, 90)
      }
    }
    if (d.feedback) {
      if (!stageIds.has(d.feedback.from)) {
        errors.push(`${prefix}: feedback.from "${d.feedback.from}" not found in stages`)
      }
      if (!stageIds.has(d.feedback.to)) {
        errors.push(`${prefix}: feedback.to "${d.feedback.to}" not found in stages`)
      }
      if (d.feedback.from === d.feedback.to) {
        errors.push(`${prefix}: feedback cannot self-loop on "${d.feedback.from}"`)
      }
      checkLength(errors, `${prefix} feedback`, 'label', d.feedback.label, 96)
    }
  } else if (d.layout === 'layers') {
    if (!Array.isArray(d.layers) || d.layers.length < 2) {
      errors.push(`${prefix}: layers diagram requires at least 2 layers`)
      continue
    }
    const layerIds = new Set()
    const boxIds = new Set()
    for (const layer of d.layers) {
      if (!layer.id || typeof layer.id !== 'string') {
        errors.push(`${prefix}: layer missing id`)
        continue
      }
      if (layerIds.has(layer.id)) {
        errors.push(`${prefix}: duplicate layer id "${layer.id}"`)
      }
      layerIds.add(layer.id)
      checkLength(errors, `${prefix} layer "${layer.id}"`, 'label', layer.label, 28)
      if (!Array.isArray(layer.boxes) || layer.boxes.length === 0) {
        errors.push(`${prefix} layer "${layer.id}": must contain at least 1 box`)
        continue
      }
      for (const box of layer.boxes) {
        if (!box.id || typeof box.id !== 'string') {
          errors.push(`${prefix} layer "${layer.id}": box missing id`)
          continue
        }
        if (boxIds.has(box.id)) {
          errors.push(`${prefix}: duplicate box id "${box.id}"`)
        }
        boxIds.add(box.id)
        if (!box.title) {
          errors.push(`${prefix} box "${box.id}": missing title`)
        }
        checkLength(errors, `${prefix} box "${box.id}"`, 'title', box.title, 30)
        checkLength(errors, `${prefix} box "${box.id}"`, 'tag', box.tag, 28)
        checkLength(errors, `${prefix} box "${box.id}"`, 'detail', box.detail, 120)
        if (box.weight !== undefined && (typeof box.weight !== 'number' || box.weight <= 0)) {
          errors.push(`${prefix} box "${box.id}": weight must be > 0`)
        }
        if (box.tone && !VALID_TONES.has(box.tone)) {
          errors.push(`${prefix} box "${box.id}": invalid tone "${box.tone}"`)
        }
      }
    }
    for (const div of d.dividers ?? []) {
      if (!layerIds.has(div.afterLayer)) {
        errors.push(`${prefix}: divider afterLayer "${div.afterLayer}" not found`)
      }
      checkLength(errors, `${prefix} divider`, 'label', div.label, 105)
    }
    for (const edge of d.edges ?? []) {
      if (!boxIds.has(edge.from)) {
        errors.push(`${prefix}: edge.from "${edge.from}" not found`)
      }
      if (!boxIds.has(edge.to)) {
        errors.push(`${prefix}: edge.to "${edge.to}" not found`)
      }
      if (edge.from === edge.to) {
        errors.push(`${prefix}: edge cannot self-loop on "${edge.from}"`)
      }
      if (edge.style && !VALID_EDGE_STYLES.has(edge.style)) {
        errors.push(`${prefix}: invalid edge style "${edge.style}"`)
      }
      checkLength(errors, `${prefix} edge ${edge.from}->${edge.to}`, 'label', edge.label, 28)
    }
  } else if (d.layout === 'topology') {
    if (!Array.isArray(d.nodes) || d.nodes.length < 2) {
      errors.push(`${prefix}: topology requires at least 2 nodes`)
      continue
    }
    const nodeIds = new Set()
    const zoneIds = new Set()
    const occupied = new Map() // "col,row" -> nodeId

    const maxCols =
      d.cols ??
      Math.max(
        ...d.nodes.map((n) => n.col + (n.colSpan ?? 1)),
        ...(d.zones ?? []).map((z) => z.col + z.colSpan),
      )
    const maxRows =
      d.rows ??
      Math.max(
        ...d.nodes.map((n) => n.row + (n.rowSpan ?? 1)),
        ...(d.zones ?? []).map((z) => z.row + z.rowSpan),
      )

    for (const n of d.nodes) {
      if (!n.id || typeof n.id !== 'string') {
        errors.push(`${prefix}: node missing id`)
        continue
      }
      if (nodeIds.has(n.id)) {
        errors.push(`${prefix}: duplicate node id "${n.id}"`)
      }
      nodeIds.add(n.id)
      const cs = n.colSpan ?? 1
      const rs = n.rowSpan ?? 1
      if (!Number.isInteger(n.col) || n.col < 0 || !Number.isInteger(n.row) || n.row < 0) {
        errors.push(`${prefix} node "${n.id}": col and row must be non-negative integers`)
        continue
      }
      if (!Number.isInteger(cs) || cs < 1 || !Number.isInteger(rs) || rs < 1) {
        errors.push(`${prefix} node "${n.id}": colSpan and rowSpan must be positive integers`)
        continue
      }
      if (n.col + cs > maxCols || n.row + rs > maxRows) {
        errors.push(`${prefix} node "${n.id}": exceeds declared grid (${maxCols}x${maxRows})`)
      }
      for (let c = n.col; c < n.col + cs; c++) {
        for (let r = n.row; r < n.row + rs; r++) {
          const cell = `${c},${r}`
          if (occupied.has(cell)) {
            errors.push(
              `${prefix}: grid cell (${cell}) overlapped by nodes "${occupied.get(cell)}" and "${n.id}"`,
            )
          } else {
            occupied.set(cell, n.id)
          }
        }
      }
      checkLength(errors, `${prefix} node "${n.id}"`, 'title', n.title, 32)
      checkLength(errors, `${prefix} node "${n.id}"`, 'tag', n.tag, 32)
      checkLength(errors, `${prefix} node "${n.id}"`, 'detail', n.detail, 125)
      if (n.tone && !VALID_TONES.has(n.tone)) {
        errors.push(`${prefix} node "${n.id}": invalid tone "${n.tone}"`)
      }
    }

    for (const z of d.zones ?? []) {
      if (!z.id || typeof z.id !== 'string') {
        errors.push(`${prefix}: zone missing id`)
        continue
      }
      if (zoneIds.has(z.id)) {
        errors.push(`${prefix}: duplicate zone id "${z.id}"`)
      }
      zoneIds.add(z.id)
      if (
        !Number.isInteger(z.col) ||
        !Number.isInteger(z.row) ||
        !Number.isInteger(z.colSpan) ||
        !Number.isInteger(z.rowSpan) ||
        z.col < 0 ||
        z.row < 0 ||
        z.colSpan < 1 ||
        z.rowSpan < 1
      ) {
        errors.push(`${prefix} zone "${z.id}": invalid grid bounds`)
      } else if (z.col + z.colSpan > maxCols || z.row + z.rowSpan > maxRows) {
        errors.push(`${prefix} zone "${z.id}": exceeds grid (${maxCols}x${maxRows})`)
      }
      checkLength(errors, `${prefix} zone "${z.id}"`, 'label', z.label, 48)
    }

    for (const e of d.edges ?? []) {
      if (!nodeIds.has(e.from)) {
        errors.push(`${prefix}: edge.from "${e.from}" not found`)
      }
      if (!nodeIds.has(e.to)) {
        errors.push(`${prefix}: edge.to "${e.to}" not found`)
      }
      if (e.from === e.to) {
        errors.push(`${prefix}: edge cannot self-loop on "${e.from}"`)
      }
      if (e.style && !VALID_EDGE_STYLES.has(e.style)) {
        errors.push(`${prefix}: invalid edge style "${e.style}"`)
      }
      if (e.fromSide && !VALID_SIDES.has(e.fromSide)) {
        errors.push(`${prefix}: invalid fromSide "${e.fromSide}"`)
      }
      if (e.toSide && !VALID_SIDES.has(e.toSide)) {
        errors.push(`${prefix}: invalid toSide "${e.toSide}"`)
      }
      checkLength(errors, `${prefix} edge ${e.from}->${e.to}`, 'label', e.label, 30)
    }
  }
}

// Verify every <ArchDiagram id="..." /> referenced across docs/**/*.md exists in catalog
const mdFiles = walkMarkdownFiles(docsRoot)
let refCount = 0
const tagRe = /<ArchDiagram\b[^>]*\bid\s*=\s*(?:"([^"]+)"|'([^']+)')[^>]*\/?>/g

for (const file of mdFiles) {
  const rel = path.relative(docsRoot, file)
  const stripped = stripFencedCode(readFileSync(file, 'utf8'))
  let match
  while ((match = tagRe.exec(stripped)) !== null) {
    const refId = match[1] ?? match[2]
    refCount++
    if (!diagramIds.has(refId)) {
      errors.push(`${rel}: references unknown ArchDiagram id "${refId}"`)
    }
  }
}

if (errors.length > 0) {
  for (const err of errors) console.error(`check-diagrams: ${err}`)
  process.exit(1)
}

console.log(
  `check-diagrams: OK (${diagramIds.size} diagrams validated, ${refCount} markdown references verified across ${mdFiles.length} pages)`,
)
