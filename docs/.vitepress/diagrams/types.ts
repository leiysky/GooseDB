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

export type NodeTone =
  | 'surface'
  | 'accent'
  | 'subtle'
  | 'dashed'
  | 'storage'
  | 'warn'
  | 'info'

export type EdgeStyle = 'solid' | 'dashed' | 'accent'

export type PortSide = 'top' | 'right' | 'bottom' | 'left'

export type LegendKind =
  | 'solid'
  | 'dashed'
  | 'accent'
  | 'zone'
  | 'boundary'
  | 'box-accent'
  | 'box-storage'
  | 'box-warn'

export interface LegendItem {
  label: string
  kind: LegendKind
}

export interface DiagramBase {
  id: string
  title: string
  subtitle?: string
  badge?: string
  description: string
  caption?: string
  legend?: LegendItem[]
}

/* =========================================================================
 * Layout 1: Pipeline (ordered stage chain, auto-wrapped into clean rows)
 * ========================================================================= */

export interface PipelineSubItem {
  title: string
  detail?: string
  tone?: NodeTone
}

export interface PipelineStage {
  id: string
  step?: string
  title: string
  tag?: string
  detail?: string
  tone?: NodeTone
  subItems?: PipelineSubItem[]
}

export interface PipelineFeedback {
  from: string
  to: string
  label: string
  style?: EdgeStyle
}

export interface PipelineDiagramDef extends DiagramBase {
  layout: 'pipeline'
  columns?: number
  stages: PipelineStage[]
  feedback?: PipelineFeedback
  callout?: string
}

/* =========================================================================
 * Layout 2: Layers (vertical architectural stack with strict boundaries)
 * ========================================================================= */

export interface LayerBox {
  id: string
  title: string
  tag?: string
  detail?: string
  weight?: number
  tone?: NodeTone
}

export interface LayerBand {
  id: string
  label: string
  tag?: string
  tone?: 'surface' | 'subtle' | 'accent' | 'dashed'
  boxes: LayerBox[]
}

export interface LayerDivider {
  afterLayer: string
  label: string
  tone?: 'warn' | 'accent' | 'border'
}

export interface LayerEdge {
  from: string
  to: string
  label?: string
  style?: EdgeStyle
  side?: 'left' | 'right'
  bidirectional?: boolean
}

export interface LayersDiagramDef extends DiagramBase {
  layout: 'layers'
  layers: LayerBand[]
  dividers?: LayerDivider[]
  edges?: LayerEdge[]
}

/* =========================================================================
 * Layout 3: Topology (grid-placed zones, typed nodes, routed connectors)
 * ========================================================================= */

export interface TopologyZone {
  id: string
  label: string
  badge?: string
  col: number
  row: number
  colSpan: number
  rowSpan: number
  tone?: 'subtle' | 'accent' | 'dashed' | 'warn'
}

export interface TopologyNode {
  id: string
  title: string
  tag?: string
  detail?: string
  items?: string[]
  col: number
  row: number
  colSpan?: number
  rowSpan?: number
  tone?: NodeTone
}

export interface TopologyEdge {
  from: string
  to: string
  label?: string
  style?: EdgeStyle
  fromSide?: PortSide
  toSide?: PortSide
  bidirectional?: boolean
}

export interface TopologyDiagramDef extends DiagramBase {
  layout: 'topology'
  cols?: number
  rows?: number
  colWeights?: number[]
  zones?: TopologyZone[]
  nodes: TopologyNode[]
  edges: TopologyEdge[]
}

export type ArchDiagramDef =
  | PipelineDiagramDef
  | LayersDiagramDef
  | TopologyDiagramDef
