<script setup lang="ts">
import { computed } from 'vue'
import { getArchDiagram } from '../../diagrams/catalog'
import { computeDiagramLayout } from '../../diagrams/layout'

const props = defineProps<{
  id: string
}>()

const diagram = computed(() => getArchDiagram(props.id))
const layout = computed(() => (diagram.value ? computeDiagramLayout(diagram.value) : null))

const safeId = computed(() => props.id.replace(/[^A-Za-z0-9_-]/g, '-'))
const titleElId = computed(() => `arch-diag-title-${safeId.value}`)
const descElId = computed(() => `arch-diag-desc-${safeId.value}`)
const cardShadowId = computed(() => `arch-card-shadow-${safeId.value}`)
const markerSolidEnd = computed(() => `arch-arrow-solid-${safeId.value}`)
const markerDashedEnd = computed(() => `arch-arrow-dashed-${safeId.value}`)
const markerAccentEnd = computed(() => `arch-arrow-accent-${safeId.value}`)
const markerSolidStart = computed(() => `arch-arrow-solid-start-${safeId.value}`)
const markerDashedStart = computed(() => `arch-arrow-dashed-start-${safeId.value}`)
const markerAccentStart = computed(() => `arch-arrow-accent-start-${safeId.value}`)

function markerEndUrl(style: 'solid' | 'dashed' | 'accent'): string {
  if (style === 'accent') return `url(#${markerAccentEnd.value})`
  if (style === 'dashed') return `url(#${markerDashedEnd.value})`
  return `url(#${markerSolidEnd.value})`
}

function markerStartUrl(style: 'solid' | 'dashed' | 'accent', bidirectional: boolean): string | undefined {
  if (!bidirectional) return undefined
  if (style === 'accent') return `url(#${markerAccentStart.value})`
  if (style === 'dashed') return `url(#${markerDashedStart.value})`
  return `url(#${markerSolidStart.value})`
}
</script>

<template>
  <figure v-if="diagram && layout" class="arch-diagram-card" :data-diagram-id="diagram.id">
    <header class="arch-diagram-hd">
      <div class="arch-diagram-hd-main">
        <div class="arch-diagram-title-row">
          <span v-if="diagram.badge" class="arch-diagram-badge">{{ diagram.badge }}</span>
          <strong class="arch-diagram-title">{{ diagram.title }}</strong>
        </div>
        <p v-if="diagram.subtitle" class="arch-diagram-sub">{{ diagram.subtitle }}</p>
      </div>
      <div v-if="diagram.legend && diagram.legend.length > 0" class="arch-diagram-legend" aria-label="Diagram legend">
        <span v-for="item in diagram.legend" :key="item.label" class="arch-legend-item">
          <i class="arch-legend-swatch" :class="`is-${item.kind}`" aria-hidden="true" />
          <span>{{ item.label }}</span>
        </span>
      </div>
    </header>

    <div class="arch-diagram-scroll">
      <svg
        class="arch-diagram-svg"
        :viewBox="`0 0 ${layout.width} ${layout.height}`"
        role="img"
        :aria-labelledby="`${titleElId} ${descElId}`"
        xmlns="http://www.w3.org/2000/svg"
      >
        <title :id="titleElId">{{ diagram.title }}</title>
        <desc :id="descElId">{{ diagram.description }}</desc>

        <defs>
          <filter :id="cardShadowId" x="-12%" y="-12%" width="124%" height="136%">
            <feDropShadow dx="0" dy="1" stdDeviation="1.1" flood-color="#0f172a" flood-opacity="0.07" />
            <feDropShadow dx="0" dy="4" stdDeviation="4" flood-color="#0f172a" flood-opacity="0.05" />
          </filter>

          <marker
            :id="markerSolidEnd"
            markerUnits="userSpaceOnUse"
            markerWidth="6"
            markerHeight="5.5"
            refX="5.5"
            refY="2.75"
            orient="auto"
          >
            <path d="M 0.5 0.6 L 5.5 2.75 L 0.5 4.9 z" class="arch-arrow-fill-solid" />
          </marker>
          <marker
            :id="markerDashedEnd"
            markerUnits="userSpaceOnUse"
            markerWidth="6"
            markerHeight="5.5"
            refX="5.5"
            refY="2.75"
            orient="auto"
          >
            <path d="M 0.5 0.6 L 5.5 2.75 L 0.5 4.9 z" class="arch-arrow-fill-dashed" />
          </marker>
          <marker
            :id="markerAccentEnd"
            markerUnits="userSpaceOnUse"
            markerWidth="6.5"
            markerHeight="5.8"
            refX="6"
            refY="2.9"
            orient="auto"
          >
            <path d="M 0.5 0.6 L 6 2.9 L 0.5 5.2 z" class="arch-arrow-fill-accent" />
          </marker>

          <marker
            :id="markerSolidStart"
            markerUnits="userSpaceOnUse"
            markerWidth="6"
            markerHeight="5.5"
            refX="0.5"
            refY="2.75"
            orient="auto"
          >
            <path d="M 5.5 0.6 L 0.5 2.75 L 5.5 4.9 z" class="arch-arrow-fill-solid" />
          </marker>
          <marker
            :id="markerDashedStart"
            markerUnits="userSpaceOnUse"
            markerWidth="6"
            markerHeight="5.5"
            refX="0.5"
            refY="2.75"
            orient="auto"
          >
            <path d="M 5.5 0.6 L 0.5 2.75 L 5.5 4.9 z" class="arch-arrow-fill-dashed" />
          </marker>
          <marker
            :id="markerAccentStart"
            markerUnits="userSpaceOnUse"
            markerWidth="6.5"
            markerHeight="5.8"
            refX="0.5"
            refY="2.9"
            orient="auto"
          >
            <path d="M 6 0.6 L 0.5 2.9 L 6 5.2 z" class="arch-arrow-fill-accent" />
          </marker>
        </defs>

        <!-- 1. Topology Zone Containers (behind edges) -->
        <g class="arch-layer-zones">
          <g v-for="z in layout.zones" :key="z.id" :class="`arch-zone tone-${z.tone}`">
            <rect :x="z.x" :y="z.y" :width="z.w" :height="z.h" rx="10" class="arch-zone-rect" />
          </g>
        </g>

        <!-- 2. Layer Bands -->
        <g class="arch-layer-bands">
          <g v-for="band in layout.bands" :key="band.id" :class="`arch-band tone-${band.tone}`">
            <rect :x="band.x" :y="band.y" :width="band.w" :height="band.h" rx="10" class="arch-band-rect" />
            <line
              :x1="band.x + band.labelW"
              :y1="band.y + 8"
              :x2="band.x + band.labelW"
              :y2="band.y + band.h - 8"
              class="arch-band-sep"
            />
            <g class="arch-band-label-group">
              <text
                v-for="(line, li) in band.labelLines"
                :key="li"
                :x="band.x + 12"
                :y="
                  band.y +
                  (band.h - (band.labelLines.length * 15.5 + (band.tag ? 22 : 0))) / 2 +
                  12 +
                  li * 15.5
                "
                class="arch-band-title"
              >
                {{ line }}
              </text>
              <template v-if="band.tag && band.tagW">
                <rect
                  :x="band.x + 12"
                  :y="
                    band.y +
                    (band.h - (band.labelLines.length * 15.5 + 22)) / 2 +
                    band.labelLines.length * 15.5 +
                    4
                  "
                  :width="band.tagW"
                  height="17"
                  rx="4"
                  class="arch-band-tag-bg"
                />
                <text
                  :x="band.x + 12 + band.tagW / 2"
                  :y="
                    band.y +
                    (band.h - (band.labelLines.length * 15.5 + 22)) / 2 +
                    band.labelLines.length * 15.5 +
                    15.5
                  "
                  text-anchor="middle"
                  class="arch-band-tag"
                >
                  {{ band.tag }}
                </text>
              </template>
            </g>
          </g>
        </g>

        <!-- 3. Strict Boundary Divider Lines (behind edges) -->
        <g class="arch-layer-dividers">
          <g v-for="(div, di) in layout.dividers" :key="di" :class="`arch-divider tone-${div.tone}`">
            <line :x1="div.x1" :y1="div.y" :x2="div.x2" :y2="div.y" class="arch-divider-line" />
          </g>
        </g>

        <!-- 4. Connectors (Paths behind labels) -->
        <g class="arch-layer-edges">
          <path
            v-for="edge in layout.edges"
            :key="edge.id"
            :d="edge.path"
            fill="none"
            class="arch-edge-path"
            :class="`style-${edge.style}`"
            :marker-end="markerEndUrl(edge.style)"
            :marker-start="markerStartUrl(edge.style, edge.bidirectional)"
          />
        </g>

        <!-- 5. Nodes / Stage Cards -->
        <g class="arch-layer-boxes">
          <g v-for="box in layout.boxes" :key="box.id" :class="`arch-box tone-${box.tone}`">
            <!-- Opaque card backing with soft ambient drop shadow -->
            <rect
              v-if="box.tone !== 'dashed'"
              :x="box.x"
              :y="box.y"
              :width="box.w"
              :height="box.h"
              rx="8"
              class="arch-box-base"
              :filter="`url(#${cardShadowId})`"
            />
            <rect :x="box.x" :y="box.y" :width="box.w" :height="box.h" rx="8" class="arch-box-rect" />

            <!-- Storage cylinder glyph in top-right corner -->
            <g
              v-if="box.isStorage"
              :transform="`translate(${box.x + box.w - 23}, ${box.y + 9})`"
              class="arch-storage-glyph"
              aria-hidden="true"
            >
              <ellipse cx="7" cy="3" rx="6.5" ry="2.4" />
              <path d="M 0.5 3 L 0.5 12 C 0.5 13.4 3.4 14.4 7 14.4 C 10.6 14.4 13.5 13.4 13.5 12 L 13.5 3" />
              <path d="M 0.5 7.5 C 0.5 8.9 3.4 9.9 7 9.9 C 10.6 9.9 13.5 8.9 13.5 7.5" />
            </g>

            <!-- Pipeline step index badge -->
            <template v-if="box.step">
              <rect :x="box.x + 12" :y="box.y + 10" width="26" height="18" rx="5" class="arch-step-bg" />
              <text :x="box.x + 25" :y="box.y + 22.5" text-anchor="middle" class="arch-step-text">
                {{ box.step }}
              </text>
            </template>

            <!-- Title lines -->
            <text
              v-for="(line, li) in box.titleLines"
              :key="`t-${li}`"
              :x="box.x + 12"
              :y="box.titleY + 12.5 + li * 17"
              class="arch-box-title"
            >
              {{ line }}
            </text>

            <!-- Monospace crate/subsystem tag pill -->
            <template v-if="box.tag && box.tagX !== undefined && box.tagY !== undefined && box.tagW">
              <rect
                :x="box.tagX"
                :y="box.tagY"
                :width="box.tagW"
                height="18"
                rx="5"
                class="arch-tag-bg"
              />
              <text
                :x="box.tagX + box.tagW / 2"
                :y="box.tagY + 12.5"
                text-anchor="middle"
                class="arch-tag-text"
              >
                {{ box.tag }}
              </text>
            </template>

            <!-- Detail keyword lines -->
            <text
              v-for="(line, li) in box.detailLines"
              :key="`d-${li}`"
              :x="box.x + 12"
              :y="box.detailY + 11 + li * 15"
              class="arch-box-detail"
            >
              {{ line }}
            </text>

            <!-- Optional bullet items -->
            <g v-for="(item, ii) in box.items" :key="`i-${ii}`">
              <circle :cx="box.x + 16" :cy="item.y + 7.5" r="2" class="arch-item-dot" />
              <text
                v-for="(line, li) in item.lines"
                :key="`il-${li}`"
                :x="box.x + 24"
                :y="item.y + 11 + li * 15"
                class="arch-box-item"
              >
                {{ line }}
              </text>
            </g>

            <!-- Optional parallel sub-items (pipeline stages) -->
            <g v-for="(sb, si) in box.subBoxes" :key="`sb-${si}`" :class="`arch-subbox tone-${sb.tone}`">
              <rect :x="sb.x" :y="sb.y" :width="sb.w" :height="sb.h" rx="6" class="arch-subbox-rect" />
              <text
                v-for="(line, li) in sb.titleLines"
                :key="`st-${li}`"
                :x="sb.x + 9"
                :y="sb.y + 16 + li * 14.5"
                class="arch-subbox-title"
              >
                {{ line }}
              </text>
              <text
                v-for="(line, li) in sb.detailLines"
                :key="`sd-${li}`"
                :x="sb.x + 9"
                :y="sb.y + 16 + sb.titleLines.length * 14.5 + 3 + li * 14"
                class="arch-subbox-detail"
              >
                {{ line }}
              </text>
            </g>
          </g>
        </g>

        <!-- 5b. Zone & Divider Pills (rendered above edge lines so strokes pass cleanly underneath) -->
        <g class="arch-layer-chrome-pills">
          <g v-for="z in layout.zones" :key="`zp-${z.id}`" :class="`arch-zone tone-${z.tone}`">
            <rect
              :x="z.x + 10"
              :y="z.y - 10"
              :width="z.labelW"
              height="20"
              rx="5"
              class="arch-zone-pill"
            />
            <text :x="z.x + 10 + z.labelW / 2" :y="z.y + 3.5" text-anchor="middle" class="arch-zone-label">
              {{ z.label }}
            </text>
            <template v-if="z.badge && z.badgeW">
              <rect
                :x="z.x + z.w - z.badgeW - 10"
                :y="z.y - 10"
                :width="z.badgeW"
                height="20"
                rx="5"
                class="arch-zone-badge-bg"
              />
              <text
                :x="z.x + z.w - z.badgeW / 2 - 10"
                :y="z.y + 3.5"
                text-anchor="middle"
                class="arch-zone-badge"
              >
                {{ z.badge }}
              </text>
            </template>
          </g>
          <g v-for="(div, di) in layout.dividers" :key="`dp-${di}`" :class="`arch-divider tone-${div.tone}`">
            <rect :x="div.pillX" :y="div.y - 12" :width="div.pillW" height="24" rx="6" class="arch-divider-pill" />
            <text :x="div.pillX + div.pillW / 2" :y="div.y + 3.5" text-anchor="middle" class="arch-divider-text">
              {{ div.label }}
            </text>
          </g>
        </g>

        <!-- 6. Edge Label Pills (always above lines and boxes for crisp legibility) -->
        <g class="arch-layer-edge-labels">
          <template v-for="edge in layout.edges" :key="`lbl-${edge.id}`">
            <g
              v-if="
                edge.labelLines &&
                edge.labelLines.length > 0 &&
                edge.labelX !== undefined &&
                edge.labelY !== undefined &&
                edge.labelW &&
                edge.labelH
              "
              :class="`arch-edge-label style-${edge.style}`"
            >
              <rect
                :x="edge.labelX"
                :y="edge.labelY"
                :width="edge.labelW"
                :height="edge.labelH"
                rx="5"
                class="arch-edge-label-bg"
              />
              <text
                v-for="(line, li) in edge.labelLines"
                :key="li"
                :x="edge.labelX + edge.labelW / 2"
                :y="
                  edge.labelLines.length === 1
                    ? edge.labelY + edge.labelH / 2 + 3.5
                    : edge.labelY + 13.5 + li * 13
                "
                text-anchor="middle"
                class="arch-edge-label-text"
              >
                {{ line }}
              </text>
            </g>
          </template>
        </g>

        <!-- 7. Optional Pipeline Callout Banner -->
        <g v-if="layout.callout" class="arch-callout">
          <rect
            :x="layout.callout.x"
            :y="layout.callout.y"
            :width="layout.callout.w"
            :height="layout.callout.h"
            rx="8"
            class="arch-callout-rect"
          />
          <text
            v-for="(line, li) in layout.callout.lines"
            :key="li"
            :x="layout.callout.x + 14"
            :y="layout.callout.y + 19 + li * 16"
            class="arch-callout-text"
          >
            {{ line }}
          </text>
        </g>
      </svg>
    </div>

    <figcaption v-if="diagram.caption" class="arch-diagram-cap">
      {{ diagram.caption }}
    </figcaption>
  </figure>

  <div v-else class="arch-diagram-missing">
    Unknown architecture diagram id: <code>{{ id }}</code>
  </div>
</template>
