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

import type {
  ArchDiagramDef,
  EdgeStyle,
  LayersDiagramDef,
  NodeTone,
  PipelineDiagramDef,
  PortSide,
  TopologyDiagramDef,
} from './types'

export interface Rect {
  x: number
  y: number
  w: number
  h: number
}

export interface RenderedZone extends Rect {
  id: string
  label: string
  labelW: number
  badge?: string
  badgeW?: number
  tone: 'subtle' | 'accent' | 'dashed' | 'warn'
}

export interface RenderedBand extends Rect {
  id: string
  labelW: number
  labelLines: string[]
  tag?: string
  tagW?: number
  tone: 'surface' | 'subtle' | 'accent' | 'dashed'
}

export interface RenderedDivider {
  y: number
  x1: number
  x2: number
  label: string
  pillX: number
  pillW: number
  tone: 'warn' | 'accent' | 'border'
}

export interface RenderedSubBox extends Rect {
  titleLines: string[]
  detailLines: string[]
  tone: NodeTone
}

export interface RenderedBox extends Rect {
  id: string
  tone: NodeTone
  step?: string
  titleLines: string[]
  titleY: number
  tag?: string
  tagX?: number
  tagY?: number
  tagW?: number
  tagInHeader?: boolean
  detailLines: string[]
  detailY: number
  items: { lines: string[]; y: number }[]
  subBoxes: RenderedSubBox[]
  isStorage: boolean
}

export interface RenderedEdge {
  id: string
  path: string
  style: EdgeStyle
  bidirectional: boolean
  labelLines?: string[]
  labelX?: number
  labelY?: number
  labelW?: number
  labelH?: number
}

export interface RenderedCallout extends Rect {
  lines: string[]
}

export interface ComputedDiagram {
  width: number
  height: number
  zones: RenderedZone[]
  bands: RenderedBand[]
  dividers: RenderedDivider[]
  boxes: RenderedBox[]
  edges: RenderedEdge[]
  callout?: RenderedCallout
}

/* =========================================================================
 * Text measurement & deterministic wrapping (conservative to avoid clipping)
 * ========================================================================= */

const NARROW_CHARS = new Set([
  'i', 'l', 'I', 'j', 't', 'f', 'r', '1', '.', ',', ':', ';', '!', '|', "'", '(', ')', '[', ']', '·',
])
const WIDE_CHARS = new Set(['m', 'w', 'M', 'W', '@', '%', '&', '#', '—'])

export function measureText(
  text: string,
  fontSize: number,
  opts: { mono?: boolean; bold?: boolean } = {},
): number {
  const { mono = false, bold = false } = opts
  let units = 0
  for (let i = 0; i < text.length; i++) {
    const ch = text[i]
    const code = text.charCodeAt(i)
    if (code >= 0x2e80) {
      units += mono ? 1.04 : 1.02
    } else if (mono) {
      units += 0.635
    } else if (ch === ' ' || ch === '-' || ch === '/') {
      units += 0.35
    } else if (NARROW_CHARS.has(ch)) {
      units += 0.36
    } else if (WIDE_CHARS.has(ch)) {
      units += 0.88
    } else if (code >= 65 && code <= 90) {
      units += 0.68
    } else {
      units += 0.56
    }
  }
  const factor = bold && !mono ? 1.06 : 1.0
  return Math.ceil(units * fontSize * factor)
}

export function wrapText(
  text: string,
  maxWidth: number,
  fontSize: number,
  opts: { mono?: boolean; bold?: boolean } = {},
): string[] {
  const trimmed = text.trim()
  if (!trimmed) return []
  if (measureText(trimmed, fontSize, opts) <= maxWidth) return [trimmed]

  const words = trimmed.split(/\s+/)
  const lines: string[] = []
  let current = ''

  const pushToken = (token: string) => {
    if (!current) {
      if (measureText(token, fontSize, opts) <= maxWidth) {
        current = token
        return
      }
      const parts = token.split(/(?<=[/_-])/)
      if (parts.length > 1) {
        for (const part of parts) {
          if (!current) {
            current = part
          } else if (measureText(current + part, fontSize, opts) <= maxWidth) {
            current += part
          } else {
            lines.push(current)
            current = part
          }
        }
        return
      }
      current = token
      return
    }
    const candidate = `${current} ${token}`
    if (measureText(candidate, fontSize, opts) <= maxWidth) {
      current = candidate
    } else {
      lines.push(current)
      current = token
    }
  }

  for (const word of words) pushToken(word)
  if (current) lines.push(current)
  return lines
}

function measureEdgePill(
  label: string,
  maxPillWidth: number,
  fontSize = 10,
): { lines: string[]; w: number; h: number } {
  const padX = 12
  const innerMax = Math.max(44, maxPillWidth - padX)
  const lines = wrapText(label, innerMax, fontSize, { mono: true })
  const maxLineW = Math.max(...lines.map((l) => measureText(l, fontSize, { mono: true })))
  const w = maxLineW + padX
  const lineH = 13
  const h = lines.length === 1 ? 19 : 8 + lines.length * lineH
  return { lines, w, h }
}

/* =========================================================================
 * SVG Orthogonal Path Helpers
 * ========================================================================= */

interface Pt {
  x: number
  y: number
}

function r1(v: number): number {
  return Math.round(v * 10) / 10
}

function buildRoundedPolyline(pts: Pt[], radius = 5): string {
  if (pts.length === 0) return ''
  const clean: Pt[] = [pts[0]]
  for (let i = 1; i < pts.length; i++) {
    const prev = clean[clean.length - 1]
    if (Math.abs(pts[i].x - prev.x) < 0.5 && Math.abs(pts[i].y - prev.y) < 0.5) continue
    clean.push(pts[i])
  }
  const simplified: Pt[] = []
  for (let i = 0; i < clean.length; i++) {
    if (i > 0 && i < clean.length - 1) {
      const a = clean[i - 1]
      const b = clean[i]
      const c = clean[i + 1]
      const sameX = Math.abs(a.x - b.x) < 0.5 && Math.abs(b.x - c.x) < 0.5
      const sameY = Math.abs(a.y - b.y) < 0.5 && Math.abs(b.y - c.y) < 0.5
      if (sameX || sameY) continue
    }
    simplified.push(clean[i])
  }
  if (simplified.length === 1) return `M ${simplified[0].x} ${simplified[0].y}`
  if (simplified.length === 2) {
    return `M ${r1(simplified[0].x)} ${r1(simplified[0].y)} L ${r1(simplified[1].x)} ${r1(simplified[1].y)}`
  }

  const cmds: string[] = [`M ${r1(simplified[0].x)} ${r1(simplified[0].y)}`]
  for (let i = 1; i < simplified.length - 1; i++) {
    const prev = simplified[i - 1]
    const curr = simplified[i]
    const next = simplified[i + 1]
    const dx1 = curr.x - prev.x
    const dy1 = curr.y - prev.y
    const len1 = Math.hypot(dx1, dy1)
    const dx2 = next.x - curr.x
    const dy2 = next.y - curr.y
    const len2 = Math.hypot(dx2, dy2)
    const cr = Math.min(radius, len1 / 2, len2 / 2)
    if (cr < 1) {
      cmds.push(`L ${r1(curr.x)} ${r1(curr.y)}`)
      continue
    }
    const p1x = curr.x - (dx1 / len1) * cr
    const p1y = curr.y - (dy1 / len1) * cr
    const p2x = curr.x + (dx2 / len2) * cr
    const p2y = curr.y + (dy2 / len2) * cr
    cmds.push(`L ${r1(p1x)} ${r1(p1y)} Q ${r1(curr.x)} ${r1(curr.y)} ${r1(p2x)} ${r1(p2y)}`)
  }
  const last = simplified[simplified.length - 1]
  cmds.push(`L ${r1(last.x)} ${r1(last.y)}`)
  return cmds.join(' ')
}

function rectsOverlap(a: Rect, b: Rect, pad = 2): boolean {
  return !(
    a.x + a.w + pad <= b.x ||
    b.x + b.w + pad <= a.x ||
    a.y + a.h + pad <= b.y ||
    b.y + b.h + pad <= a.y
  )
}

function segmentIntersectsRect(a: Pt, b: Pt, rect: Rect, pad = 4): boolean {
  const minX = Math.min(a.x, b.x)
  const maxX = Math.max(a.x, b.x)
  const minY = Math.min(a.y, b.y)
  const maxY = Math.max(a.y, b.y)
  return !(
    maxX <= rect.x - pad ||
    minX >= rect.x + rect.w + pad ||
    maxY <= rect.y - pad ||
    minY >= rect.y + rect.h + pad
  )
}

function pickLabelAnchor(pts: Pt[]): { x: number; y: number; horizontal: boolean; segLen: number } {
  let bestIdx = 0
  let bestScore = -1
  for (let i = 0; i < pts.length - 1; i++) {
    const a = pts[i]
    const b = pts[i + 1]
    const len = Math.hypot(b.x - a.x, b.y - a.y)
    const isHoriz = Math.abs(a.y - b.y) < 1
    const score = len * (isHoriz ? 1.45 : 1.0)
    if (score > bestScore) {
      bestScore = score
      bestIdx = i
    }
  }
  const a = pts[bestIdx]
  const b = pts[bestIdx + 1]
  return {
    x: (a.x + b.x) / 2,
    y: (a.y + b.y) / 2,
    horizontal: Math.abs(a.y - b.y) < 1,
    segLen: Math.hypot(b.x - a.x, b.y - a.y),
  }
}

/* =========================================================================
 * Node Content Measurement (shared across layouts)
 * ========================================================================= */

const TITLE_FS = 13.5
const TITLE_LH = 17.5
const TAG_FS = 10.5
const TAG_H = 19
const DETAIL_FS = 11.5
const DETAIL_LH = 15.5
const ITEM_FS = 11
const ITEM_LH = 15

interface MeasuredNodeLayout {
  h: number
  titleLines: string[]
  titleY: number
  tag?: string
  tagX?: number
  tagY?: number
  tagW?: number
  tagInHeader: boolean
  detailLines: string[]
  detailY: number
  items: { lines: string[]; y: number }[]
  subBoxes: RenderedSubBox[]
}

function measureBoxContent(opts: {
  w: number
  title: string
  step?: string
  tag?: string
  detail?: string
  items?: string[]
  subItems?: { title: string; detail?: string; tone?: NodeTone }[]
  isStorage?: boolean
  minH?: number
}): MeasuredNodeLayout {
  const padX = 12
  const padTop = 11
  const padBottom = 11
  const innerW = Math.max(60, opts.w - padX * 2)
  let cursorY = padTop

  const stepBadgeW = opts.step ? Math.max(24, measureText(opts.step, 10.5, { mono: true }) + 10) : 0
  const storageIconReserve = opts.isStorage ? 22 : 0
  const tagW = opts.tag ? measureText(opts.tag, TAG_FS, { mono: true }) + 12 : 0
  let tagInHeader = false
  let tagX: number | undefined
  let tagY: number | undefined

  if (opts.step) {
    if (opts.tag && stepBadgeW + 8 + tagW <= innerW - storageIconReserve) {
      tagInHeader = true
      tagX = opts.w - padX - storageIconReserve - tagW
      tagY = cursorY
    }
    cursorY += TAG_H + 7
  }

  const titleMaxW = innerW - (!opts.step ? storageIconReserve : 0)
  const titleLines = wrapText(opts.title, titleMaxW, TITLE_FS, { bold: true })
  const titleY = cursorY
  cursorY += titleLines.length * TITLE_LH

  if (opts.tag && !tagInHeader) {
    cursorY += 5
    tagX = padX
    tagY = cursorY
    cursorY += TAG_H
  }

  const detailLines = opts.detail ? wrapText(opts.detail, innerW, DETAIL_FS) : []
  const detailY = cursorY + (detailLines.length > 0 ? 6 : 0)
  if (detailLines.length > 0) {
    cursorY = detailY + detailLines.length * DETAIL_LH
  }

  const items: { lines: string[]; y: number }[] = []
  if (opts.items && opts.items.length > 0) {
    cursorY += 5
    for (const item of opts.items) {
      const lines = wrapText(item, innerW - 12, ITEM_FS)
      items.push({ lines, y: cursorY })
      cursorY += lines.length * ITEM_LH + 3
    }
    cursorY -= 3
  }

  const subBoxes: RenderedSubBox[] = []
  if (opts.subItems && opts.subItems.length > 0) {
    cursorY += 8
    const subPadX = 9
    const subPadY = 7
    const subInnerW = Math.max(40, innerW - subPadX * 2)
    for (let i = 0; i < opts.subItems.length; i++) {
      const si = opts.subItems[i]
      const sTitleLines = wrapText(si.title, subInnerW, 12, { bold: true })
      const sDetailLines = si.detail ? wrapText(si.detail, subInnerW, 11) : []
      const sh =
        subPadY * 2 +
        sTitleLines.length * 15.5 +
        (sDetailLines.length > 0 ? 3 + sDetailLines.length * 14.5 : 0)
      subBoxes.push({
        x: padX,
        y: cursorY,
        w: innerW,
        h: sh,
        titleLines: sTitleLines,
        detailLines: sDetailLines,
        tone: si.tone ?? 'subtle',
      })
      cursorY += sh + (i < opts.subItems.length - 1 ? 7 : 0)
    }
  }

  const totalH = Math.max(opts.minH ?? 68, Math.ceil(cursorY + padBottom))
  return {
    h: totalH,
    titleLines,
    titleY,
    tag: opts.tag,
    tagX,
    tagY,
    tagW: opts.tag ? tagW : undefined,
    tagInHeader,
    detailLines,
    detailY,
    items,
    subBoxes,
  }
}

function finalizeBox(
  id: string,
  x: number,
  y: number,
  w: number,
  h: number,
  tone: NodeTone,
  measured: MeasuredNodeLayout,
  step?: string,
): RenderedBox {
  return {
    id,
    x,
    y,
    w,
    h,
    tone,
    step,
    titleLines: measured.titleLines,
    titleY: y + measured.titleY,
    tag: measured.tag,
    tagX: measured.tagX !== undefined ? x + measured.tagX : undefined,
    tagY: measured.tagY !== undefined ? y + measured.tagY : undefined,
    tagW: measured.tagW,
    tagInHeader: measured.tagInHeader,
    detailLines: measured.detailLines,
    detailY: y + measured.detailY,
    items: measured.items.map((it) => ({ lines: it.lines, y: y + it.y })),
    subBoxes: measured.subBoxes.map((sb) => ({ ...sb, x: x + sb.x, y: y + sb.y })),
    isStorage: tone === 'storage',
  }
}

/* =========================================================================
 * Engine 1: Pipeline Layout
 * ========================================================================= */

function layoutPipeline(def: PipelineDiagramDef): ComputedDiagram {
  const PAD_X = 20
  const PAD_Y = 20
  const STAGE_GAP_X = 34
  const ROW_GAP_Y = 44
  const CANVAS_W = 840

  const cols = Math.max(1, Math.min(def.columns ?? 4, def.stages.length))
  const rows = Math.ceil(def.stages.length / cols)
  const boxW = (CANVAS_W - PAD_X * 2 - (cols - 1) * STAGE_GAP_X) / cols

  const measuredList = def.stages.map((stage, idx) => {
    const step = stage.step ?? String(idx + 1).padStart(2, '0')
    const measured = measureBoxContent({
      w: boxW,
      title: stage.title,
      step,
      tag: stage.tag,
      detail: stage.detail,
      subItems: stage.subItems,
      isStorage: stage.tone === 'storage',
      minH: 88,
    })
    return { stage, step, measured }
  })

  const rowHeights: number[] = Array(rows).fill(0)
  measuredList.forEach((item, idx) => {
    const r = Math.floor(idx / cols)
    rowHeights[r] = Math.max(rowHeights[r], item.measured.h)
  })

  const rowY: number[] = []
  let curY = PAD_Y
  for (let r = 0; r < rows; r++) {
    rowY.push(curY)
    curY += rowHeights[r] + (r < rows - 1 ? ROW_GAP_Y : 0)
  }

  const boxes: RenderedBox[] = []
  const boxById = new Map<string, RenderedBox>()

  measuredList.forEach(({ stage, step, measured }, idx) => {
    const r = Math.floor(idx / cols)
    const c = idx % cols
    const itemsInRow = r === rows - 1 ? def.stages.length - r * cols : cols
    const rowContentW = itemsInRow * boxW + (itemsInRow - 1) * STAGE_GAP_X
    const startX = PAD_X + (CANVAS_W - PAD_X * 2 - rowContentW) / 2
    const x = startX + c * (boxW + STAGE_GAP_X)
    const y = rowY[r]
    const box = finalizeBox(stage.id, x, y, boxW, rowHeights[r], stage.tone ?? 'surface', measured, step)
    boxes.push(box)
    boxById.set(stage.id, box)
  })

  const edges: RenderedEdge[] = []
  for (let i = 0; i < boxes.length - 1; i++) {
    const a = boxes[i]
    const b = boxes[i + 1]
    const ra = Math.floor(i / cols)
    const rb = Math.floor((i + 1) / cols)
    if (ra === rb) {
      const y = a.y + a.h / 2
      edges.push({
        id: `pipe-${a.id}-${b.id}`,
        path: buildRoundedPolyline([
          { x: a.x + a.w, y },
          { x: b.x - 1, y },
        ]),
        style: 'solid',
        bidirectional: false,
      })
    } else {
      const midY = a.y + a.h + ROW_GAP_Y / 2
      const pts: Pt[] = [
        { x: a.x + a.w / 2, y: a.y + a.h },
        { x: a.x + a.w / 2, y: midY },
        { x: b.x + b.w / 2, y: midY },
        { x: b.x + b.w / 2, y: b.y - 1 },
      ]
      edges.push({
        id: `pipe-wrap-${a.id}-${b.id}`,
        path: buildRoundedPolyline(pts, 7),
        style: 'solid',
        bidirectional: false,
      })
    }
  }

  let bottomY = curY
  if (def.feedback) {
    const fromBox = boxById.get(def.feedback.from)
    const toBox = boxById.get(def.feedback.to)
    if (fromBox && toBox) {
      const gutterY = bottomY + 30
      const startX = fromBox.x + fromBox.w / 2
      const endX = toBox.x + toBox.w / 2
      const pts: Pt[] = [
        { x: startX, y: fromBox.y + fromBox.h },
        { x: startX, y: gutterY },
        { x: endX, y: gutterY },
        { x: endX, y: toBox.y + toBox.h + 1 },
      ]
      const pill = measureEdgePill(def.feedback.label, CANVAS_W - PAD_X * 2, 10.5)
      const rawCenterX = (startX + endX) / 2
      const labelX = Math.max(PAD_X, Math.min(CANVAS_W - PAD_X - pill.w, rawCenterX - pill.w / 2))
      edges.push({
        id: `pipe-feedback-${fromBox.id}-${toBox.id}`,
        path: buildRoundedPolyline(pts, 7),
        style: def.feedback.style ?? 'dashed',
        bidirectional: false,
        labelLines: pill.lines,
        labelX,
        labelY: gutterY - pill.h / 2,
        labelW: pill.w,
        labelH: pill.h,
      })
      bottomY = gutterY + pill.h / 2 + 6
    }
  }

  let callout: RenderedCallout | undefined
  if (def.callout) {
    const calloutY = bottomY + 14
    const calloutW = CANVAS_W - PAD_X * 2
    const lines = wrapText(def.callout, calloutW - 28, 11.5)
    const calloutH = 16 + lines.length * 16
    callout = { x: PAD_X, y: calloutY, w: calloutW, h: calloutH, lines }
    bottomY = calloutY + calloutH
  }

  return {
    width: CANVAS_W,
    height: Math.ceil(bottomY + PAD_Y),
    zones: [],
    bands: [],
    dividers: [],
    boxes,
    edges,
    callout,
  }
}

/* =========================================================================
 * Engine 2: Layers Layout
 * ========================================================================= */

function layoutLayers(def: LayersDiagramDef): ComputedDiagram {
  const PAD_X = 20
  const PAD_Y = 20
  const BAND_LABEL_W = 104
  const BAND_PAD_X = 12
  const BAND_PAD_Y = 12
  const LAYER_GAP_Y = 26
  const DIVIDER_GAP_Y = 56

  const boxLoc = new Map<string, { layerIdx: number; boxIdx: number }>()
  def.layers.forEach((layer, layerIdx) => {
    layer.boxes.forEach((box, boxIdx) => {
      boxLoc.set(box.id, { layerIdx, boxIdx })
    })
  })

  const edgesDef = def.edges ?? []
  const sameLayerGaps = new Set<string>()
  const leftSkipIndices: number[] = []
  const rightSkipIndices: number[] = []

  edgesDef.forEach((e, idx) => {
    const a = boxLoc.get(e.from)
    const b = boxLoc.get(e.to)
    if (!a || !b) return
    if (a.layerIdx === b.layerIdx) {
      const minB = Math.min(a.boxIdx, b.boxIdx)
      sameLayerGaps.add(`${a.layerIdx}:${minB}`)
    } else if (Math.abs(a.layerIdx - b.layerIdx) > 1) {
      const layerA = def.layers[a.layerIdx]
      const autoSide: 'left' | 'right' =
        a.boxIdx <= (layerA.boxes.length - 1) / 2 ? 'left' : 'right'
      const side = e.side ?? autoSide
      if (side === 'left') leftSkipIndices.push(idx)
      else rightSkipIndices.push(idx)
    }
  })

  // Dedicated inner-left rail (between band label column & boxes) so left skip arrows NEVER cross band labels!
  const leftPillMaxW = leftSkipIndices.reduce((m, i) => {
    const lbl = edgesDef[i].label
    return lbl ? Math.max(m, measureEdgePill(lbl, 76, 9.5).w) : m
  }, 0)
  const rightPillMaxW = rightSkipIndices.reduce((m, i) => {
    const lbl = edgesDef[i].label
    return lbl ? Math.max(m, measureEdgePill(lbl, 76, 9.5).w) : m
  }, 0)

  const innerLeftRailW =
    leftSkipIndices.length > 0 ? Math.max(leftPillMaxW + 16, 22 + leftSkipIndices.length * 20) : 0
  const outerRightRailW =
    rightSkipIndices.length > 0 ? Math.max(rightPillMaxW + 20, 24 + rightSkipIndices.length * 24) : 0

  const CANVAS_W = 900
  const bandX = PAD_X
  const bandW = CANVAS_W - PAD_X * 2 - outerRightRailW
  const boxesAreaX = bandX + BAND_LABEL_W + innerLeftRailW + BAND_PAD_X
  const boxesAreaW = bandX + bandW - BAND_PAD_X - boxesAreaX

  const dividerAfter = new Map<string, { label: string; tone: 'warn' | 'accent' | 'border' }>()
  for (const d of def.dividers ?? []) {
    dividerAfter.set(d.afterLayer, { label: d.label, tone: d.tone ?? 'warn' })
  }

  const bands: RenderedBand[] = []
  const dividers: RenderedDivider[] = []
  const boxes: RenderedBox[] = []
  const boxById = new Map<string, RenderedBox>()

  let curY = PAD_Y

  def.layers.forEach((layer, layerIdx) => {
    const n = layer.boxes.length
    const gapWidths: number[] = []
    let totalGaps = 0
    for (let i = 0; i < n - 1; i++) {
      const g = sameLayerGaps.has(`${layerIdx}:${i}`) ? 26 : 12
      gapWidths.push(g)
      totalGaps += g
    }
    const totalWeight = layer.boxes.reduce((sum, b) => sum + (b.weight ?? 1), 0)
    const availW = boxesAreaW - totalGaps

    const measuredBoxes = layer.boxes.map((b) => {
      const w = (availW * (b.weight ?? 1)) / totalWeight
      const measured = measureBoxContent({
        w,
        title: b.title,
        tag: b.tag,
        detail: b.detail,
        isStorage: b.tone === 'storage',
        minH: 60,
      })
      return { def: b, w, measured }
    })

    const labelLines = wrapText(layer.label, BAND_LABEL_W - 18, 12, { bold: true })
    const labelBlockH = labelLines.length * 16 + (layer.tag ? 24 : 0) + 16
    const maxBoxH = Math.max(...measuredBoxes.map((m) => m.measured.h), 58)
    const bandH = Math.max(maxBoxH + BAND_PAD_Y * 2, labelBlockH)
    const boxY = curY + (bandH - maxBoxH) / 2

    bands.push({
      id: layer.id,
      x: bandX,
      y: curY,
      w: bandW,
      h: bandH,
      labelW: BAND_LABEL_W,
      labelLines,
      tag: layer.tag,
      tagW: layer.tag ? measureText(layer.tag, 9.5, { mono: true }) + 12 : undefined,
      tone: layer.tone ?? 'subtle',
    })

    let bx = boxesAreaX
    measuredBoxes.forEach((m, boxIdx) => {
      const box = finalizeBox(
        m.def.id,
        bx,
        boxY,
        m.w,
        maxBoxH,
        m.def.tone ?? 'surface',
        m.measured,
      )
      boxes.push(box)
      boxById.set(m.def.id, box)
      bx += m.w + (gapWidths[boxIdx] ?? 0)
    })

    curY += bandH

    const div = dividerAfter.get(layer.id)
    if (div) {
      const divY = curY + DIVIDER_GAP_Y / 2
      const pillW = Math.min(bandW - 16, measureText(div.label, 10.5, { mono: true }) + 24)
      dividers.push({
        y: divY,
        x1: bandX,
        x2: bandX + bandW,
        label: div.label,
        pillX: bandX + (bandW - pillW) / 2,
        pillW,
        tone: div.tone,
      })
      curY += DIVIDER_GAP_Y
    } else if (layerIdx < def.layers.length - 1) {
      curY += LAYER_GAP_Y
    }
  })

  // Route layer edges
  const edges: RenderedEdge[] = []
  const placedLabels: Rect[] = []
  const outPorts = new Map<string, number[]>()
  const inPorts = new Map<string, number[]>()

  edgesDef.forEach((e, idx) => {
    const aLoc = boxLoc.get(e.from)
    const bLoc = boxLoc.get(e.to)
    if (!aLoc || !bLoc) return
    if (Math.abs(aLoc.layerIdx - bLoc.layerIdx) === 1) {
      const down = bLoc.layerIdx > aLoc.layerIdx
      const outKey = `${e.from}:${down ? 'bottom' : 'top'}`
      const inKey = `${e.to}:${down ? 'top' : 'bottom'}`
      if (!outPorts.has(outKey)) outPorts.set(outKey, [])
      if (!inPorts.has(inKey)) inPorts.set(inKey, [])
      outPorts.get(outKey)!.push(idx)
      inPorts.get(inKey)!.push(idx)
    }
  })

  for (const [, list] of outPorts) {
    list.sort((i1, i2) => {
      const b1 = boxById.get(edgesDef[i1].to)!
      const b2 = boxById.get(edgesDef[i2].to)!
      return b1.x + b1.w / 2 - (b2.x + b2.w / 2)
    })
  }
  for (const [, list] of inPorts) {
    list.sort((i1, i2) => {
      const a1 = boxById.get(edgesDef[i1].from)!
      const a2 = boxById.get(edgesDef[i2].from)!
      return a1.x + a1.w / 2 - (a2.x + a2.w / 2)
    })
  }

  // Order skip-layer edges on each side so inner-spanning edges get inner lanes and outer-spanning get outer lanes
  const sortedLeftSkip = [...leftSkipIndices].sort((i1, i2) => {
    const span1 = Math.abs(boxLoc.get(edgesDef[i1].to)!.layerIdx - boxLoc.get(edgesDef[i1].from)!.layerIdx)
    const span2 = Math.abs(boxLoc.get(edgesDef[i2].to)!.layerIdx - boxLoc.get(edgesDef[i2].from)!.layerIdx)
    return span1 - span2
  })
  const sortedRightSkip = [...rightSkipIndices].sort((i1, i2) => {
    const a1 = boxLoc.get(edgesDef[i1].from)!.layerIdx
    const a2 = boxLoc.get(edgesDef[i2].from)!.layerIdx
    return a2 - a1
  })

  edgesDef.forEach((e, idx) => {
    const a = boxById.get(e.from)
    const b = boxById.get(e.to)
    const aLoc = boxLoc.get(e.from)
    const bLoc = boxLoc.get(e.to)
    if (!a || !b || !aLoc || !bLoc) return

    const style: EdgeStyle = e.style ?? 'solid'
    const bidirectional = e.bidirectional ?? false

    if (aLoc.layerIdx === bLoc.layerIdx) {
      const ltr = b.x > a.x
      const y = a.y + a.h / 2
      const x1 = ltr ? a.x + a.w : a.x
      const x2 = ltr ? b.x - 1 : b.x + b.w + 1
      edges.push({
        id: `layer-edge-${idx}`,
        path: buildRoundedPolyline([
          { x: x1, y },
          { x: x2, y },
        ]),
        style,
        bidirectional,
      })
      return
    }

    if (Math.abs(aLoc.layerIdx - bLoc.layerIdx) === 1) {
      const down = bLoc.layerIdx > aLoc.layerIdx
      const outKey = `${e.from}:${down ? 'bottom' : 'top'}`
      const inKey = `${e.to}:${down ? 'top' : 'bottom'}`
      const outList = outPorts.get(outKey) ?? [idx]
      const inList = inPorts.get(inKey) ?? [idx]
      const x1 = portCoord(a.x, a.w, outList.indexOf(idx), outList.length)
      const x2 = portCoord(b.x, b.w, inList.indexOf(idx), inList.length)
      const y1 = down ? a.y + a.h : a.y
      const y2 = down ? b.y - 1 : b.y + b.h + 1
      const midY = (y1 + y2) / 2
      const pts: Pt[] =
        Math.abs(x1 - x2) < 2
          ? [
              { x: x1, y: y1 },
              { x: x1, y: y2 },
            ]
          : [
              { x: x1, y: y1 },
              { x: x1, y: midY },
              { x: x2, y: midY },
              { x: x2, y: y2 },
            ]
      const edge: RenderedEdge = {
        id: `layer-edge-${idx}`,
        path: buildRoundedPolyline(pts, 5),
        style,
        bidirectional,
      }
      if (e.label) {
        const pill = measureEdgePill(e.label, 120, 10)
        edge.labelLines = pill.lines
        edge.labelW = pill.w
        edge.labelH = pill.h
        edge.labelX = Math.max(bandX, Math.min(bandX + bandW - pill.w, (x1 + x2) / 2 - pill.w / 2))
        edge.labelY = midY - pill.h / 2
      }
      edges.push(edge)
      return
    }

    // Skip-layer edge routed cleanly in dedicated inner-left or outer-right corridor!
    const isLeft = leftSkipIndices.includes(idx)
    const laneIdx = isLeft ? sortedLeftSkip.indexOf(idx) : sortedRightSkip.indexOf(idx)
    const laneCount = isLeft ? sortedLeftSkip.length : sortedRightSkip.length

    let railX: number
    if (isLeft) {
      const corridorL = bandX + BAND_LABEL_W + 6
      const corridorR = boxesAreaX - 6
      railX =
        laneCount === 1
          ? (corridorL + corridorR) / 2
          : corridorR - 10 - (laneIdx * (corridorR - corridorL - 20)) / Math.max(1, laneCount - 1)
    } else {
      const corridorL = bandX + bandW + 8
      const corridorR = CANVAS_W - PAD_X
      railX =
        laneCount === 1
          ? (corridorL + corridorR) / 2
          : corridorL + 10 + (laneIdx * (corridorR - corridorL - 20)) / Math.max(1, laneCount - 1)
    }

    const y1 = a.y + a.h / 2
    const y2 = b.y + b.h / 2
    const x1 = isLeft ? a.x : a.x + a.w
    const x2 = isLeft ? b.x - 1 : b.x + b.w + 1
    const pts: Pt[] = [
      { x: x1, y: y1 },
      { x: railX, y: y1 },
      { x: railX, y: y2 },
      { x: x2, y: y2 },
    ]
    const edge: RenderedEdge = {
      id: `layer-skip-${idx}`,
      path: buildRoundedPolyline(pts, 7),
      style,
      bidirectional,
    }
    if (e.label) {
      const pill = measureEdgePill(e.label, 76, 9.5)
      let lx: number
      if (isLeft) {
        const corridorL = bandX + BAND_LABEL_W + 4
        const corridorR = boxesAreaX - 4
        lx = Math.max(corridorL, Math.min(corridorR - pill.w, railX - pill.w / 2))
      } else {
        const corridorL = bandX + bandW + 4
        const corridorR = CANVAS_W - 6
        lx = Math.max(corridorL, Math.min(corridorR - pill.w, railX - pill.w / 2))
      }
      // Position label along the vertical segment, avoiding other labels, dividers, and horizontal stubs of sibling skip-layer edges
      const baseY = (y1 + y2) / 2 - pill.h / 2
      let ly = baseY
      const dividerRects: Rect[] = dividers.map((d) => ({
        x: d.x1,
        y: d.y - 14,
        w: d.x2 - d.x1,
        h: 28,
      }))
      const siblingStubs: Rect[] = (isLeft ? leftSkipIndices : rightSkipIndices)
        .filter((otherIdx) => otherIdx !== idx)
        .flatMap((otherIdx) => {
          const oa = boxById.get(edgesDef[otherIdx].from)
          const ob = boxById.get(edgesDef[otherIdx].to)
          const res: Rect[] = []
          if (oa) res.push({ x: lx - 6, y: oa.y + oa.h / 2 - 8, w: pill.w + 12, h: 16 })
          if (ob) res.push({ x: lx - 6, y: ob.y + ob.h / 2 - 8, w: pill.w + 12, h: 16 })
          return res
        })
      const candidates = [0, 32, -32, 56, -56, 80, -80]
      for (const oy of candidates) {
        const testY = Math.max(Math.min(y1, y2) + 10, Math.min(Math.max(y1, y2) - pill.h - 10, baseY + oy))
        const rect: Rect = { x: lx, y: testY, w: pill.w, h: pill.h }
        const hitsLabel = placedLabels.some((pl) => rectsOverlap(rect, pl, 4))
        const hitsDivider = isLeft && dividerRects.some((dr) => rectsOverlap(rect, dr, 4))
        const hitsStub = siblingStubs.some((sr) => rectsOverlap(rect, sr, 4))
        if (!hitsLabel && !hitsDivider && !hitsStub) {
          ly = testY
          break
        }
      }
      placedLabels.push({ x: lx, y: ly, w: pill.w, h: pill.h })
      edge.labelLines = pill.lines
      edge.labelW = pill.w
      edge.labelH = pill.h
      edge.labelX = lx
      edge.labelY = ly
    }
    edges.push(edge)
  })

  return {
    width: CANVAS_W,
    height: Math.ceil(curY + PAD_Y),
    zones: [],
    bands,
    dividers,
    boxes,
    edges,
  }
}

/* =========================================================================
 * Engine 3: Topology Layout (Grid-placed Zones, Typed Nodes, Manhattan Routing)
 * ========================================================================= */

function portCoord(start: number, length: number, index: number, count: number): number {
  if (count <= 1) return start + length / 2
  const span = length * 0.56
  const origin = start + (length - span) / 2
  return origin + (span * index) / (count - 1)
}

function layoutTopology(def: TopologyDiagramDef): ComputedDiagram {
  const PAD_X = 22
  const PAD_Y = 22
  const ZONE_PAD_X = 12
  const ZONE_PAD_BOTTOM = 12
  const ZONE_HEADER_H = 30

  const cols =
    def.cols ??
    Math.max(
      1,
      ...def.nodes.map((n) => n.col + (n.colSpan ?? 1)),
      ...(def.zones ?? []).map((z) => z.col + z.colSpan),
    )
  const rows =
    def.rows ??
    Math.max(
      1,
      ...def.nodes.map((n) => n.row + (n.rowSpan ?? 1)),
      ...(def.zones ?? []).map((z) => z.row + z.rowSpan),
    )

  const nodeByIdDef = new Map(def.nodes.map((n) => [n.id, n]))
  const zonesDef = def.zones ?? []

  // Detect labeled horizontal edges so inter-column gaps are guaranteed wide enough for clean non-overlapping pills!
  const hasHorizLabeledEdge = def.edges.some((e) => {
    if (!e.label) return false
    const a = nodeByIdDef.get(e.from)
    const b = nodeByIdDef.get(e.to)
    if (!a || !b) return false
    return a.col !== b.col && (e.fromSide === 'left' || e.fromSide === 'right' || a.row === b.row)
  })

  const BASE_COL_GAP = hasHorizLabeledEdge ? 88 : 54
  const BASE_ROW_GAP = 64

  const colGaps: number[] = []
  for (let c = 0; c < cols - 1; c++) {
    const hasLeftEnd = zonesDef.some((z) => z.col + z.colSpan - 1 === c)
    const hasRightStart = zonesDef.some((z) => z.col === c + 1)
    const extra = (hasLeftEnd ? ZONE_PAD_X : 0) + (hasRightStart ? ZONE_PAD_X : 0)
    colGaps.push(BASE_COL_GAP + extra)
  }

  const hasLeftZone = zonesDef.some((z) => z.col === 0)
  const hasRightZone = zonesDef.some((z) => z.col + z.colSpan === cols)
  const leftMargin = PAD_X + (hasLeftZone ? ZONE_PAD_X : 0)
  const rightMargin = PAD_X + (hasRightZone ? ZONE_PAD_X : 0)
  const totalColGaps = colGaps.reduce((a, b) => a + b, 0)

  const CANVAS_W = Math.max(880, cols * 224 + totalColGaps + leftMargin + rightMargin)

  const weights =
    def.colWeights && def.colWeights.length === cols ? def.colWeights : Array(cols).fill(1)
  const totalWeight = weights.reduce((a, b) => a + b, 0)
  const availW = CANVAS_W - leftMargin - rightMargin - totalColGaps

  const colW = weights.map((w) => (availW * w) / totalWeight)
  const colX: number[] = []
  let cx = leftMargin
  for (let c = 0; c < cols; c++) {
    colX.push(cx)
    cx += colW[c] + (colGaps[c] ?? 0)
  }

  function spanWidth(col: number, colSpan: number): number {
    let w = 0
    for (let c = col; c < col + colSpan; c++) {
      w += colW[c]
      if (c < col + colSpan - 1) w += colGaps[c]
    }
    return w
  }

  const measuredNodes = def.nodes.map((node) => {
    const cs = node.colSpan ?? 1
    const rs = node.rowSpan ?? 1
    const w = spanWidth(node.col, cs)
    const measured = measureBoxContent({
      w,
      title: node.title,
      tag: node.tag,
      detail: node.detail,
      items: node.items,
      isStorage: node.tone === 'storage',
      minH: 82,
    })
    return { node, cs, rs, w, measured }
  })

  const rowH: number[] = Array(rows).fill(82)
  for (const m of measuredNodes) {
    if (m.rs === 1) {
      rowH[m.node.row] = Math.max(rowH[m.node.row], m.measured.h)
    }
  }

  const rowHasZoneStart = (r: number) => zonesDef.some((z) => z.row === r)
  const rowHasZoneEnd = (r: number) => zonesDef.some((z) => z.row + z.rowSpan - 1 === r)

  const rowGaps: number[] = []
  for (let r = 0; r < rows - 1; r++) {
    const extra =
      (rowHasZoneEnd(r) ? ZONE_PAD_BOTTOM : 0) + (rowHasZoneStart(r + 1) ? ZONE_HEADER_H : 0)
    rowGaps.push(BASE_ROW_GAP + extra)
  }

  for (const m of measuredNodes) {
    if (m.rs > 1) {
      let spanned = 0
      for (let r = m.node.row; r < m.node.row + m.rs; r++) {
        spanned += rowH[r]
        if (r < m.node.row + m.rs - 1) spanned += rowGaps[r]
      }
      if (m.measured.h > spanned) {
        const deficit = (m.measured.h - spanned) / m.rs
        for (let r = m.node.row; r < m.node.row + m.rs; r++) {
          rowH[r] += Math.ceil(deficit)
        }
      }
    }
  }

  const topMargin = PAD_Y + (rowHasZoneStart(0) ? ZONE_HEADER_H : 0)
  const rowY: number[] = []
  let cy = topMargin
  for (let r = 0; r < rows; r++) {
    rowY.push(cy)
    cy += rowH[r] + (rowGaps[r] ?? 0)
  }
  const bottomMargin = PAD_Y + (rowHasZoneEnd(rows - 1) ? ZONE_PAD_BOTTOM : 0)

  function spanHeight(row: number, rowSpan: number): number {
    let h = 0
    for (let r = row; r < row + rowSpan; r++) {
      h += rowH[r]
      if (r < row + rowSpan - 1) h += rowGaps[r]
    }
    return h
  }

  const zones: RenderedZone[] = zonesDef.map((z) => {
    const zx = colX[z.col] - ZONE_PAD_X
    const zy = rowY[z.row] - ZONE_HEADER_H
    const zw = spanWidth(z.col, z.colSpan) + ZONE_PAD_X * 2
    const zh = spanHeight(z.row, z.rowSpan) + ZONE_HEADER_H + ZONE_PAD_BOTTOM
    const labelW = measureText(z.label, 10, { mono: true }) + 16
    const rawBadgeW = z.badge ? measureText(z.badge, 9.5, { mono: true }) + 12 : undefined
    // Omit zone badge only if zone is too narrow to hold both pills cleanly
    const fitsBadge = rawBadgeW !== undefined && labelW + rawBadgeW + 30 <= zw
    return {
      id: z.id,
      x: zx,
      y: zy,
      w: zw,
      h: zh,
      label: z.label,
      labelW,
      badge: fitsBadge ? z.badge : undefined,
      badgeW: fitsBadge ? rawBadgeW : undefined,
      tone: z.tone ?? 'subtle',
    }
  })

  // Collect zone header pill & badge rects as obstacles so edge labels never collide with them!
  const zoneHeaderObstacles: Rect[] = []
  for (const z of zones) {
    zoneHeaderObstacles.push({ x: z.x + 10, y: z.y - 10, w: z.labelW, h: 20 })
    if (z.badge && z.badgeW) {
      zoneHeaderObstacles.push({ x: z.x + z.w - z.badgeW - 10, y: z.y - 10, w: z.badgeW, h: 20 })
    }
  }

  const boxes: RenderedBox[] = []
  const boxById = new Map<string, RenderedBox>()
  for (const m of measuredNodes) {
    const x = colX[m.node.col]
    const y = rowY[m.node.row]
    const h = spanHeight(m.node.row, m.rs)
    const box = finalizeBox(m.node.id, x, y, m.w, h, m.node.tone ?? 'surface', m.measured)
    boxes.push(box)
    boxById.set(m.node.id, box)
  }

  interface ResolvedEdge {
    idx: number
    from: RenderedBox
    to: RenderedBox
    fromSide: PortSide
    toSide: PortSide
    style: EdgeStyle
    bidirectional: boolean
    label?: string
  }

  const resolved: ResolvedEdge[] = []
  for (let i = 0; i < def.edges.length; i++) {
    const e = def.edges[i]
    const from = boxById.get(e.from)
    const to = boxById.get(e.to)
    if (!from || !to) continue

    const fcx = from.x + from.w / 2
    const fcy = from.y + from.h / 2
    const tcx = to.x + to.w / 2
    const tcy = to.y + to.h / 2
    const dx = tcx - fcx
    const dy = tcy - fcy

    const horizOverlap = !(from.x + from.w <= to.x + 2 || to.x + to.w <= from.x + 2)
    const vertOverlap = !(from.y + from.h <= to.y + 2 || to.y + to.h <= from.y + 2)

    let fromSide = e.fromSide
    let toSide = e.toSide

    if (!fromSide || !toSide) {
      if (vertOverlap && !horizOverlap) {
        fromSide = fromSide ?? (dx >= 0 ? 'right' : 'left')
        toSide = toSide ?? (dx >= 0 ? 'left' : 'right')
      } else if (horizOverlap && !vertOverlap) {
        fromSide = fromSide ?? (dy >= 0 ? 'bottom' : 'top')
        toSide = toSide ?? (dy >= 0 ? 'top' : 'bottom')
      } else if (Math.abs(dy) >= Math.abs(dx) * 0.7) {
        fromSide = fromSide ?? (dy >= 0 ? 'bottom' : 'top')
        toSide = toSide ?? (dy >= 0 ? 'top' : 'bottom')
      } else {
        fromSide = fromSide ?? (dx >= 0 ? 'right' : 'left')
        toSide = toSide ?? (dx >= 0 ? 'left' : 'right')
      }
    }

    resolved.push({
      idx: i,
      from,
      to,
      fromSide,
      toSide,
      style: e.style ?? 'solid',
      bidirectional: e.bidirectional ?? false,
      label: e.label,
    })
  }

  interface PortRef {
    edgeIdx: number
    isFrom: boolean
    otherCoord: number
  }
  const sideMap = new Map<string, PortRef[]>()
  const addPort = (boxId: string, side: PortSide, ref: PortRef) => {
    const key = `${boxId}:${side}`
    if (!sideMap.has(key)) sideMap.set(key, [])
    sideMap.get(key)!.push(ref)
  }

  for (const r of resolved) {
    const fHoriz = r.fromSide === 'top' || r.fromSide === 'bottom'
    const tHoriz = r.toSide === 'top' || r.toSide === 'bottom'
    addPort(r.from.id, r.fromSide, {
      edgeIdx: r.idx,
      isFrom: true,
      otherCoord: fHoriz ? r.to.x + r.to.w / 2 : r.to.y + r.to.h / 2,
    })
    addPort(r.to.id, r.toSide, {
      edgeIdx: r.idx,
      isFrom: false,
      otherCoord: tHoriz ? r.from.x + r.from.w / 2 : r.from.y + r.from.h / 2,
    })
  }
  for (const [, refs] of sideMap) {
    refs.sort((a, b) => a.otherCoord - b.otherCoord)
  }

  function getPortPoint(box: RenderedBox, side: PortSide, edgeIdx: number, isFrom: boolean, inset = 0): Pt {
    const key = `${box.id}:${side}`
    const refs = sideMap.get(key) ?? []
    const pos = refs.findIndex((r) => r.edgeIdx === edgeIdx && r.isFrom === isFrom)
    const idx = pos >= 0 ? pos : 0
    const count = Math.max(1, refs.length)
    switch (side) {
      case 'top':
        return { x: portCoord(box.x, box.w, idx, count), y: box.y - inset }
      case 'bottom':
        return { x: portCoord(box.x, box.w, idx, count), y: box.y + box.h + inset }
      case 'left':
        return { x: box.x - inset, y: portCoord(box.y, box.h, idx, count) }
      case 'right':
        return { x: box.x + box.w + inset, y: portCoord(box.y, box.h, idx, count) }
    }
  }

  const edges: RenderedEdge[] = []
  const placedLabels: Rect[] = []

  for (const r of resolved) {
    const p1 = getPortPoint(r.from, r.fromSide, r.idx, true, 0)
    const p2 = getPortPoint(r.to, r.toSide, r.idx, false, 1)
    const others = boxes.filter((b) => b.id !== r.from.id && b.id !== r.to.id)

    let pts: Pt[] = []
    const fromVert = r.fromSide === 'top' || r.fromSide === 'bottom'
    const toVert = r.toSide === 'top' || r.toSide === 'bottom'

    if (fromVert && toVert) {
      const overlapL = Math.max(r.from.x + 14, r.to.x + 14)
      const overlapR = Math.min(r.from.x + r.from.w - 14, r.to.x + r.to.w - 14)
      const fromCount = (sideMap.get(`${r.from.id}:${r.fromSide}`) ?? []).length
      const toCount = (sideMap.get(`${r.to.id}:${r.toSide}`) ?? []).length

      if (overlapL <= overlapR && (fromCount === 1 || toCount === 1)) {
        const sharedX =
          toCount === 1 && p2.x >= overlapL && p2.x <= overlapR
            ? p2.x
            : fromCount === 1 && p1.x >= overlapL && p1.x <= overlapR
              ? p1.x
              : (overlapL + overlapR) / 2
        const directBlocked = others.some((o) =>
          segmentIntersectsRect({ x: sharedX, y: p1.y }, { x: sharedX, y: p2.y }, o, 3),
        )
        if (!directBlocked) {
          pts = [
            { x: sharedX, y: p1.y },
            { x: sharedX, y: p2.y },
          ]
        }
      }

      if (pts.length === 0) {
        const midY = (p1.y + p2.y) / 2
        const blockedMid = others.some((o) =>
          segmentIntersectsRect({ x: p1.x, y: midY }, { x: p2.x, y: midY }, o, 3),
        )
        if (!blockedMid) {
          pts = [p1, { x: p1.x, y: midY }, { x: p2.x, y: midY }, p2]
        } else {
          const stubY = r.fromSide === 'bottom' ? p1.y + 18 : p1.y - 18
          const targetStubY = r.toSide === 'top' ? p2.y - 18 : p2.y + 18
          const detourX = p1.x < CANVAS_W / 2 ? leftMargin - 14 : CANVAS_W - rightMargin + 14
          pts = [
            p1,
            { x: p1.x, y: stubY },
            { x: detourX, y: stubY },
            { x: detourX, y: targetStubY },
            { x: p2.x, y: targetStubY },
            p2,
          ]
        }
      }
    } else if (!fromVert && !toVert) {
      const overlapT = Math.max(r.from.y + 14, r.to.y + 14)
      const overlapB = Math.min(r.from.y + r.from.h - 14, r.to.y + r.to.h - 14)
      const fromCount = (sideMap.get(`${r.from.id}:${r.fromSide}`) ?? []).length
      const toCount = (sideMap.get(`${r.to.id}:${r.toSide}`) ?? []).length

      if (overlapT <= overlapB && (fromCount === 1 || toCount === 1)) {
        const sharedY =
          toCount === 1 && p2.y >= overlapT && p2.y <= overlapB
            ? p2.y
            : fromCount === 1 && p1.y >= overlapT && p1.y <= overlapB
              ? p1.y
              : (overlapT + overlapB) / 2
        const directBlocked = others.some((o) =>
          segmentIntersectsRect({ x: p1.x, y: sharedY }, { x: p2.x, y: sharedY }, o, 3),
        )
        if (!directBlocked) {
          pts = [
            { x: p1.x, y: sharedY },
            { x: p2.x, y: sharedY },
          ]
        }
      }

      if (pts.length === 0) {
        const midX = (p1.x + p2.x) / 2
        const blockedMid = others.some((o) =>
          segmentIntersectsRect({ x: midX, y: p1.y }, { x: midX, y: p2.y }, o, 3),
        )
        if (!blockedMid) {
          pts = [p1, { x: midX, y: p1.y }, { x: midX, y: p2.y }, p2]
        } else {
          const stubX = r.fromSide === 'right' ? p1.x + 18 : p1.x - 18
          const targetStubX = r.toSide === 'left' ? p2.x - 18 : p2.x + 18
          const detourY = Math.min(r.from.y, r.to.y) - 22
          pts = [
            p1,
            { x: stubX, y: p1.y },
            { x: stubX, y: detourY },
            { x: targetStubX, y: detourY },
            { x: targetStubX, y: p2.y },
            p2,
          ]
        }
      }
    } else if (fromVert && !toVert) {
      const corner: Pt = { x: p1.x, y: p2.y }
      const blocked = others.some(
        (o) => segmentIntersectsRect(p1, corner, o, 3) || segmentIntersectsRect(corner, p2, o, 3),
      )
      if (!blocked) {
        pts = [p1, corner, p2]
      } else {
        const midY = (p1.y + p2.y) / 2
        const stubX = r.toSide === 'left' ? p2.x - 18 : p2.x + 18
        pts = [p1, { x: p1.x, y: midY }, { x: stubX, y: midY }, { x: stubX, y: p2.y }, p2]
      }
    } else {
      const corner: Pt = { x: p2.x, y: p1.y }
      const blocked = others.some(
        (o) => segmentIntersectsRect(p1, corner, o, 3) || segmentIntersectsRect(corner, p2, o, 3),
      )
      if (!blocked) {
        pts = [p1, corner, p2]
      } else {
        const midX = (p1.x + p2.x) / 2
        const stubY = r.toSide === 'top' ? p2.y - 18 : p2.y + 18
        pts = [p1, { x: midX, y: p1.y }, { x: midX, y: stubY }, { x: p2.x, y: stubY }, p2]
      }
    }

    const edge: RenderedEdge = {
      id: `topo-edge-${r.idx}`,
      path: buildRoundedPolyline(pts, 6),
      style: r.style,
      bidirectional: r.bidirectional,
    }

    if (r.label) {
      const anchor = pickLabelAnchor(pts)
      // Constrain pill width tightly to the inter-column gap for horizontal edges so pills NEVER touch boxes!
      const isHorizGap = !fromVert && !toVert
      const gapWidth = Math.abs(p2.x - p1.x)
      const maxPillW = isHorizGap ? Math.max(58, gapWidth - 10) : 178
      const pill = measureEdgePill(r.label, maxPillW, 9.5)

      let lx = Math.max(8, Math.min(CANVAS_W - 8 - pill.w, anchor.x - pill.w / 2))
      let ly = anchor.y - pill.h / 2

      const collides = (rect: Rect) =>
        boxes.some((b) => rectsOverlap(rect, b, 3)) ||
        zoneHeaderObstacles.some((zo) => rectsOverlap(rect, zo, 4)) ||
        placedLabels.some((pl) => rectsOverlap(rect, pl, 4))

      const candidateOffsets: [number, number][] = [
        [0, 0],
        [0, -14],
        [0, 14],
        [0, -24],
        [0, 24],
        [0, -34],
        [0, 34],
        [-20, 0],
        [20, 0],
        [-20, -16],
        [20, -16],
      ]
      for (const [ox, oy] of candidateOffsets) {
        const test: Rect = {
          x: Math.max(8, Math.min(CANVAS_W - 8 - pill.w, lx + ox)),
          y: Math.max(8, ly + oy),
          w: pill.w,
          h: pill.h,
        }
        if (!collides(test)) {
          lx = test.x
          ly = test.y
          break
        }
      }

      placedLabels.push({ x: lx, y: ly, w: pill.w, h: pill.h })
      edge.labelLines = pill.lines
      edge.labelX = lx
      edge.labelY = ly
      edge.labelW = pill.w
      edge.labelH = pill.h
    }

    edges.push(edge)
  }

  return {
    width: CANVAS_W,
    height: Math.ceil(cy + bottomMargin),
    zones,
    bands: [],
    dividers: [],
    boxes,
    edges,
  }
}

/* =========================================================================
 * Main Dispatcher
 * ========================================================================= */

export function computeDiagramLayout(def: ArchDiagramDef): ComputedDiagram {
  switch (def.layout) {
    case 'pipeline':
      return layoutPipeline(def)
    case 'layers':
      return layoutLayers(def)
    case 'topology':
      return layoutTopology(def)
  }
}
