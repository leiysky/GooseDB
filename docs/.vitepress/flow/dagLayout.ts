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

import type { FlowPlanNode } from './parser.ts'

export interface PositionedNode {
  id: string
  kind: string
  table?: string
  title: string
  subtitle: string
  pipeline: number
  children: string[]
  col: number
  row: number
  x: number
  y: number
  width: number
  height: number
}

export interface PositionedEdge {
  id: string
  from: string
  to: string
  isBuildEdge: boolean
  orientation: 'horizontal' | 'vertical' | 'curved'
  path: string
  midX: number
  midY: number
  labelX: number
  labelY: number
}

export interface PipelineGroupBox {
  pipeline: number
  x: number
  y: number
  width: number
  height: number
  nodeIds: string[]
  labelX: number
  labelY: number
}

export interface DagLayoutResult {
  width: number
  height: number
  nodeWidth: number
  nodeHeight: number
  nodes: PositionedNode[]
  edges: PositionedEdge[]
  pipelines: PipelineGroupBox[]
}

export function splitOperatorLabel(kind: string, table?: string): { title: string; subtitle: string } {
  const parenMatch = kind.match(/^([^(]+)\(([^)]+)\)$/)
  if (parenMatch) {
    let base = parenMatch[1].trim()
    const detail = parenMatch[2].trim()
    if (base === 'HashAggregate') base = 'HashAgg'
    return { title: base, subtitle: detail }
  }
  const base = kind === 'HashAggregate' ? 'HashAgg' : kind
  return { title: base, subtitle: table ?? '' }
}

/**
 * Formats a concise human-readable operator label, e.g.
 * `ParquetScan(lineitem)`, `HashJoin(orders)`, or `HashAgg`.
 */
export function formatOperatorLabel(kind: string, table?: string): string {
  const { title, subtitle } = splitOperatorLabel(kind, table)
  return subtitle ? `${title}(${subtitle})` : title
}

/**
 * Computes stroke width for an active or idle edge from instantaneous rate.
 * When `frameMax` is provided and material (>= 5% of the trace peak), normalizes
 * against the active frame's peak so multi-stage queries (e.g., a probe phase
 * following a faster build scan) preserve clear visual contrast across active
 * edges while keeping tiny tail flows thin.
 */
export function computeEdgeStrokeWidth(
  bytesPerS: number | null,
  rowsPerS: number | null,
  maxBytesPerS: number,
  maxRowsPerS: number,
  frameMax?: { bytesPerS?: number; rowsPerS?: number },
): number {
  const MIN_IDLE = 1.5
  const MIN_ACTIVE = 1.75
  const MAX_ACTIVE = 13.5

  let ratio = 0
  if (bytesPerS !== null && bytesPerS > 0 && maxBytesPerS > 0) {
    const framePeak = frameMax?.bytesPerS ?? 0
    const refMax = framePeak > 0 ? Math.max(framePeak, maxBytesPerS * 0.05) : maxBytesPerS
    ratio = Math.min(1, bytesPerS / refMax)
  } else if (rowsPerS !== null && rowsPerS > 0 && maxRowsPerS > 0) {
    const framePeak = frameMax?.rowsPerS ?? 0
    const refMax = framePeak > 0 ? Math.max(framePeak, maxRowsPerS * 0.05) : maxRowsPerS
    ratio = Math.min(1, rowsPerS / refMax)
  } else {
    return MIN_IDLE
  }

  // Power scaling (gamma = 0.8) gives strong visual separation from thin (~2.8px)
  // low-rate edges through medium (~7.6px) to thick (~13.5px) peak edges.
  const norm = Math.pow(ratio, 0.8)
  return Number((MIN_ACTIVE + norm * (MAX_ACTIVE - MIN_ACTIVE)).toFixed(2))
}

interface GridPos {
  col: number
  row: number
}

/**
 * Deterministic operator DAG layout.
 *
 * Strategy:
 * - Data flows left -> right along the primary probe/execution spine
 *   (from leaf scans to final output root).
 * - Linear secondary branches (such as HashBuild pipelines feeding HashJoin)
 *   stack vertically top -> down directly above their target operator so every
 *   build pipeline sits cleanly over its join with zero edge crossings.
 * - Bushy sub-DAGs or shared nodes fall back to non-overlapping grid rows
 *   with strict occupancy checking, guaranteeing zero box overlaps for any
 *   acyclic plan.
 */
export function layoutOperatorDag(plan: FlowPlanNode[]): DagLayoutResult {
  if (plan.length === 0) {
    return {
      width: 320,
      height: 120,
      nodeWidth: 128,
      nodeHeight: 62,
      nodes: [],
      edges: [],
      pipelines: [],
    }
  }

  const nodeMap = new Map<string, FlowPlanNode>()
  const orderIndex = new Map<string, number>()
  for (let i = 0; i < plan.length; i++) {
    nodeMap.set(plan[i].id, plan[i])
    orderIndex.set(plan[i].id, i)
  }

  // Filter children to existing node IDs and build parent adjacency.
  const childrenOf = new Map<string, string[]>()
  const parentsOf = new Map<string, string[]>()
  for (const n of plan) {
    childrenOf.set(n.id, [])
    parentsOf.set(n.id, [])
  }
  for (const n of plan) {
    const validChildren = n.children.filter((c) => nodeMap.has(c) && c !== n.id)
    childrenOf.set(n.id, validChildren)
    for (const c of validChildren) {
      parentsOf.get(c)!.push(n.id)
    }
  }

  // Compute longest path from leaves (depth) for tie-breaking.
  const depthMemo = new Map<string, number>()
  const visiting = new Set<string>()
  function getDepth(id: string): number {
    const cached = depthMemo.get(id)
    if (cached !== undefined) return cached
    if (visiting.has(id)) return 0
    visiting.add(id)
    let best = 0
    for (const c of childrenOf.get(id) ?? []) {
      best = Math.max(best, getDepth(c) + 1)
    }
    visiting.delete(id)
    depthMemo.set(id, best)
    return best
  }
  for (const n of plan) getDepth(n.id)

  // Check if an unplaced branch rooted at `id` is a pure linear chain (e.g. Scan -> Filter -> HashBuild).
  function collectLinearChain(startId: string, placed: Map<string, GridPos>): string[] | null {
    const chain: string[] = []
    const seen = new Set<string>()
    let cur: string | undefined = startId
    while (cur !== undefined) {
      if (placed.has(cur) || seen.has(cur)) return null
      seen.add(cur)
      const parents = parentsOf.get(cur) ?? []
      if (parents.length > 1) return null
      chain.push(cur)
      const kids = childrenOf.get(cur) ?? []
      if (kids.length > 1) return null
      cur = kids[0]
    }
    return chain
  }

  const placed = new Map<string, GridPos>()
  const occupied = new Map<string, string>()

  function key(col: number, row: number): string {
    return `${col},${row}`
  }

  function reserve(id: string, col: number, row: number): GridPos {
    let r = row
    while (occupied.has(key(col, r))) {
      r -= 1
    }
    const pos = { col, row: r }
    placed.set(id, pos)
    occupied.set(key(col, r), id)
    return pos
  }

  function pickPrimaryChild(nodeId: string, kids: string[]): string {
    if (kids.length === 1) return kids[0]
    const node = nodeMap.get(nodeId)!
    // Prefer child in the same pipeline (e.g., probe side of HashJoin).
    const samePipe = kids.filter((c) => nodeMap.get(c)!.pipeline === node.pipeline)
    if (samePipe.length === 1) return samePipe[0]
    const pool = samePipe.length > 0 ? samePipe : kids
    // Otherwise pick deepest subtree, breaking ties by child order.
    let best = pool[0]
    let bestDepth = getDepth(best)
    for (let i = 1; i < pool.length; i++) {
      const d = getDepth(pool[i])
      if (d > bestDepth) {
        best = pool[i]
        bestDepth = d
      }
    }
    return best
  }

  function placeSubtree(nodeId: string, targetCol: number, targetRow: number): void {
    if (placed.has(nodeId)) return
    const pos = reserve(nodeId, targetCol, targetRow)
    const kids = childrenOf.get(nodeId) ?? []
    if (kids.length === 0) return

    const primary = pickPrimaryChild(nodeId, kids)
    const secondaries = kids.filter((c) => c !== primary)

    // Place primary child horizontally to the left on the same row.
    placeSubtree(primary, pos.col - 1, pos.row)

    // Place secondary (build/side) branches above this node.
    for (let sIdx = 0; sIdx < secondaries.length; sIdx++) {
      const secId = secondaries[sIdx]
      if (placed.has(secId)) continue

      const chain = collectLinearChain(secId, placed)
      if (chain !== null) {
        // Check whether stacking this chain vertically in `pos.col` directly above `pos.row` is free.
        let canStackVertically = true
        for (let i = 0; i < chain.length; i++) {
          const checkRow = pos.row - 1 - i
          if (occupied.has(key(pos.col, checkRow))) {
            canStackVertically = false
            break
          }
        }
        if (canStackVertically) {
          for (let i = 0; i < chain.length; i++) {
            reserve(chain[i], pos.col, pos.row - 1 - i)
          }
          continue
        }
      }

      // General bushy fallback: place above current minimum row at `pos.col - 1`.
      let minRow = pos.row
      for (const p of placed.values()) {
        if (p.row < minRow) minRow = p.row
      }
      placeSubtree(secId, pos.col - 1, minRow - 1 - sIdx)
    }
  }

  // Sinks are nodes with no parents; start from sinks in reverse plan order (usually the root Sort/Output is last).
  const sinks = plan
    .filter((n) => (parentsOf.get(n.id)?.length ?? 0) === 0)
    .sort((a, b) => (orderIndex.get(b.id) ?? 0) - (orderIndex.get(a.id) ?? 0))

  let nextBandRow = 0
  for (const sink of sinks) {
    if (!placed.has(sink.id)) {
      placeSubtree(sink.id, 0, nextBandRow)
      let maxRow = nextBandRow
      for (const p of placed.values()) {
        if (p.row > maxRow) maxRow = p.row
      }
      nextBandRow = maxRow + 2
    }
  }

  // Safety pass: place any remaining unplaced nodes (e.g. cycles in malformed plans).
  for (const n of plan) {
    if (!placed.has(n.id)) {
      reserve(n.id, 0, nextBandRow++)
    }
  }

  // Normalize grid coordinates so minCol = 0 and minRow = 0.
  let minCol = Infinity
  let maxCol = -Infinity
  let minRow = Infinity
  let maxRow = -Infinity
  for (const pos of placed.values()) {
    if (pos.col < minCol) minCol = pos.col
    if (pos.col > maxCol) maxCol = pos.col
    if (pos.row < minRow) minRow = pos.row
    if (pos.row > maxRow) maxRow = pos.row
  }

  const colCount = maxCol - minCol + 1
  const rowCount = maxRow - minRow + 1

  // Adaptive sizing: wide horizontal gaps so tabular edge rate pills fit cleanly above
  // active edges with zero overlap against adjacent operator cards.
  const nodeWidth = colCount <= 6 ? 138 : 102
  const nodeHeight = 52
  const gapX = colCount <= 6 ? 78 : 66
  const gapY = 36
  const padX = 24
  const padTop = 28
  const padBottom = 52

  const width = padX * 2 + colCount * nodeWidth + Math.max(0, colCount - 1) * gapX
  const height = padTop + padBottom + rowCount * nodeHeight + Math.max(0, rowCount - 1) * gapY

  const positionedNodes: PositionedNode[] = plan.map((n) => {
    const rawPos = placed.get(n.id)!
    const col = rawPos.col - minCol
    const row = rawPos.row - minRow
    const x = padX + col * (nodeWidth + gapX)
    const y = padTop + row * (nodeHeight + gapY)
    const { title, subtitle } = splitOperatorLabel(n.kind, n.table)
    return {
      id: n.id,
      kind: n.kind,
      table: n.table,
      title,
      subtitle,
      pipeline: n.pipeline,
      children: childrenOf.get(n.id) ?? [],
      col,
      row,
      x,
      y,
      width: nodeWidth,
      height: nodeHeight,
    }
  })

  const posNodeMap = new Map<string, PositionedNode>()
  for (const item of positionedNodes) posNodeMap.set(item.id, item)

  // Compute edges (data flows from child -> parent).
  const edges: PositionedEdge[] = []
  for (const dst of positionedNodes) {
    for (const childId of dst.children) {
      const src = posNodeMap.get(childId)
      if (!src) continue
      const isBuildEdge =
        src.pipeline !== dst.pipeline &&
        (src.kind.toLowerCase().includes('build') || dst.kind.toLowerCase().includes('join'))

      let orientation: PositionedEdge['orientation'] = 'curved'
      let path = ''
      let midX = 0
      let midY = 0
      let labelX = 0
      let labelY = 0

      if (src.row === dst.row && src.col < dst.col) {
        // Horizontal flow left -> right.
        orientation = 'horizontal'
        const x1 = src.x + src.width
        const y1 = src.y + src.height / 2
        const x2 = dst.x
        const y2 = dst.y + dst.height / 2
        path = `M ${x1} ${y1} L ${x2} ${y2}`
        midX = (x1 + x2) / 2
        midY = y1
        labelX = midX
        labelY = y1 - 13.5
      } else if (src.col === dst.col && src.row < dst.row) {
        // Vertical build-chain flow top -> down.
        orientation = 'vertical'
        const x1 = src.x + src.width / 2
        const y1 = src.y + src.height
        const x2 = dst.x + dst.width / 2
        const y2 = dst.y
        path = `M ${x1} ${y1} L ${x2} ${y2}`
        midX = x1
        midY = (y1 + y2) / 2
        labelX = x1 + 8
        labelY = midY + 3
      } else if (
        isBuildEdge &&
        src.col < dst.col &&
        src.row < dst.row &&
        !positionedNodes.some(
          (n) =>
            (n.row === src.row && n.col > src.col && n.col <= dst.col) ||
            (n.col === dst.col && n.row >= src.row && n.row < dst.row),
        )
      ) {
        // Build branch above-left with clear drop lane: exit right from src and enter dst's top center
        // so it never collides with dst's horizontal probe input on the left edge.
        orientation = 'curved'
        const x1 = src.x + src.width
        const y1 = src.y + src.height / 2
        const x2 = dst.x + dst.width / 2
        const y2 = dst.y
        const ctrlMidY = y1 + (y2 - y1) * 0.55
        path = `M ${x1} ${y1} C ${x2} ${y1}, ${x2} ${ctrlMidY}, ${x2} ${y2}`
        midX = x2
        midY = (y1 + y2) / 2
        labelX = x2 + 8
        labelY = midY + 3
      } else {
        // Smooth cubic Bezier for bushy or multi-row connections.
        orientation = 'curved'
        const x1 = src.x + src.width
        const y1 = src.y + src.height / 2
        const x2 = dst.x
        const y2 = dst.y + dst.height / 2
        const dx = Math.max(24, Math.abs(x2 - x1) * 0.45)
        path = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`
        midX = (x1 + x2) / 2
        midY = (y1 + y2) / 2
        labelX = midX
        labelY = midY - 10
      }

      edges.push({
        id: `${src.id}->${dst.id}`,
        from: src.id,
        to: dst.id,
        isBuildEdge,
        orientation,
        path,
        midX,
        midY,
        labelX,
        labelY,
      })
    }
  }

  // Compute non-overlapping pipeline group boxes.
  const pipeGroups = new Map<number, PositionedNode[]>()
  for (const item of positionedNodes) {
    const list = pipeGroups.get(item.pipeline) ?? []
    list.push(item)
    pipeGroups.set(item.pipeline, list)
  }

  const pipelines: PipelineGroupBox[] = []
  const groupPadX = 7
  const groupPadTop = 18
  const groupPadBottom = 7

  for (const [pipeline, groupNodes] of Array.from(pipeGroups.entries()).sort((a, b) => a[0] - b[0])) {
    const gx1 = Math.min(...groupNodes.map((n) => n.x)) - groupPadX
    const gy1 = Math.min(...groupNodes.map((n) => n.y)) - groupPadTop
    const gx2 = Math.max(...groupNodes.map((n) => n.x + n.width)) + groupPadX
    const gy2 = Math.max(...groupNodes.map((n) => n.y + n.height)) + groupPadBottom

    // Only draw a pipeline box if it doesn't enclose any node from a different pipeline.
    const foreignInside = positionedNodes.some(
      (n) =>
        n.pipeline !== pipeline &&
        n.x < gx2 &&
        n.x + n.width > gx1 &&
        n.y < gy2 &&
        n.y + n.height > gy1,
    )
    if (!foreignInside) {
      pipelines.push({
        pipeline,
        x: gx1,
        y: gy1,
        width: gx2 - gx1,
        height: gy2 - gy1,
        nodeIds: groupNodes.map((n) => n.id),
        labelX: gx1 + 6,
        labelY: gy1 + 12,
      })
    }
  }

  return {
    width,
    height,
    nodeWidth,
    nodeHeight,
    nodes: positionedNodes,
    edges,
    pipelines,
  }
}

/**
 * Verifies that no two positioned nodes overlap (including optional minimum margin).
 * Returns pairs of overlapping node IDs (empty array = valid layout).
 */
export function findOverlappingNodes(
  layout: DagLayoutResult,
  minMargin = 0,
): Array<[string, string]> {
  const overlaps: Array<[string, string]> = []
  for (let i = 0; i < layout.nodes.length; i++) {
    const a = layout.nodes[i]
    for (let j = i + 1; j < layout.nodes.length; j++) {
      const b = layout.nodes[j]
      const sepX = a.x + a.width + minMargin <= b.x || b.x + b.width + minMargin <= a.x
      const sepY = a.y + a.height + minMargin <= b.y || b.y + b.height + minMargin <= a.y
      if (!sepX && !sepY) {
        overlaps.push([a.id, b.id])
      }
    }
  }
  return overlaps
}
