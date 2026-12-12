<script setup lang="ts">
import { computed } from 'vue'

const props = withDefaults(
  defineProps<{
    lang?: 'en' | 'zh'
  }>(),
  { lang: 'en' },
)

const isZh = computed(() => props.lang === 'zh')
</script>

<template>
  <svg viewBox="0 0 560 432" fill="none" aria-hidden="true" class="brand-drawing">
    <defs>
      <!-- Official geometric Goose glyph (32x32) adapting automatically to light/dark --ink & --accent -->
      <symbol id="bd-goose-solid" viewBox="0 0 32 32">
        <path
          d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
          fill="var(--accent)"
        />
        <path
          fill-rule="evenodd"
          clip-rule="evenodd"
          d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z"
          fill="var(--ink)"
        />
      </symbol>

      <!-- Elastic scale-out / scale-to-zero blueprint Goose silhouette -->
      <symbol id="bd-goose-elastic" viewBox="0 0 32 32">
        <path
          d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
          fill="var(--accent)"
          opacity=".85"
        />
        <path
          d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z"
          fill="var(--accent-soft)"
          stroke="var(--accent)"
          stroke-width="1.45"
          stroke-dasharray="2.6 1.8"
        />
        <circle cx="20.45" cy="6.0" r="1.15" fill="var(--accent)" />
      </symbol>
    </defs>

    <!-- Architectural drafting grid & dual compass geometry -->
    <g stroke="currentColor" stroke-width=".85">
      <path
        d="M20 96H538M16 172H542M16 212H546M20 296H538M44 348H522M116 74V366M278 74V366M372 78V362M440 78V366M506 86V366"
        opacity=".22"
      />
      <!-- Left compass framing the Single Laptop Goose -->
      <circle cx="116" cy="212" r="84" opacity=".46" />
      <circle cx="116" cy="212" r="99" stroke-dasharray="2.5 5.5" opacity=".42" />
      <!-- Right compass arc framing the V-Formation Flock -->
      <path d="M342 94 A148 148 0 0 1 342 330" stroke-dasharray="3 4.5" opacity=".38" />
      <g stroke-width="1.35" opacity=".6">
        <path
          v-for="(p, i) in [[116, 96], [278, 96], [116, 348], [278, 296], [440, 212]]"
          :key="i"
          :transform="`translate(${p[0]} ${p[1]})`"
          d="M-4.5 0H4.5M0-4.5V4.5"
        />
      </g>
    </g>

    <!-- Data-plane scan & V-formation aerodynamic flight vectors -->
    <g fill="none">
      <!-- Vertical storage I/O scan rails (single goose + flock -> shared data plane) -->
      <path
        d="M116 311V378M372 343V378M440 297V378M506 244V378"
        stroke="var(--ink-muted)"
        stroke-width="1.15"
        stroke-dasharray="4 3"
        opacity=".7"
      />
      <!-- Outer aerodynamic slipstream wake chevron -->
      <path
        d="M342 82L534 212L342 342"
        stroke="var(--accent)"
        stroke-width="1.1"
        stroke-dasharray="3.5 4"
        opacity=".38"
      />
      <!-- Bridge from Single Goose -> Coordinator Stage Cut -> V-Formation Lead & Wings -->
      <path
        d="M116 60V112M276 60V172"
        stroke="var(--accent)"
        stroke-width="1.35"
        stroke-dasharray="3.5 3"
      />
      <path
        d="M192 172H276L318 214H474"
        stroke="var(--accent)"
        stroke-width="1.65"
      />
      <!-- V-Formation primary chevron wing vector -->
      <path
        d="M372 112L440 160L506 214L440 268L372 316"
        stroke="var(--accent)"
        stroke-width="1.75"
      />
      <!-- Peer-to-peer inter-worker TCP/LZ4 shuffle mesh -->
      <path
        d="M440 183V241M372 129V295"
        stroke="var(--accent)"
        stroke-width="1.2"
        stroke-dasharray="3 3"
        opacity=".78"
      />
    </g>

    <!-- Top Architectural Callout Bar: ONE GOOSE -> COORDINATOR -> A FLOCK OF GEESE -->
    <g>
      <!-- 1. One Goose (Laptop) -->
      <rect x="12" y="16" width="172" height="44" rx="5" class="bd-node" />
      <circle cx="24" cy="31" r="2.8" fill="var(--ink)" />
      <text x="33" y="34.5" class="bd-node-title">
        {{ isZh ? '一只鹅 · 笔记本进程内' : 'ONE GOOSE · LAPTOP' }}
      </text>
      <text x="22" y="50" class="bd-node-sub">
        {{ isZh ? 'pygoose · CLI · 零守护进程' : 'pygoose · CLI · 0 daemons' }}
      </text>

      <!-- 2. Zero-Rewrite Stage Planner -->
      <rect x="194" y="16" width="164" height="44" rx="5" class="bd-node bd-node-active" />
      <circle cx="206" cy="31" r="2.8" fill="var(--accent)" />
      <text x="215" y="34.5" class="bd-node-title bd-node-accent">
        {{ isZh ? '零改写切分 · STAGE DAG' : 'ZERO-REWRITE PLANNER' }}
      </text>
      <text x="204" y="50" class="bd-node-sub">
        {{ isZh ? '同一套 SQL · 清单裁剪' : 'Same SQL · Stage DAG cut' }}
      </text>

      <!-- 3. A Flock of Geese (Cloud Scale) -->
      <rect x="368" y="16" width="182" height="44" rx="5" class="bd-node bd-node-flock" />
      <circle cx="380" cy="31" r="2.8" fill="var(--accent)" />
      <text x="389" y="34.5" class="bd-node-title bd-node-accent">
        {{ isZh ? '一群鹅 · 云端无状态雁阵' : 'A FLOCK · CLOUD SCALE' }}
      </text>
      <text x="378" y="50" class="bd-node-sub">
        {{ isZh ? '无状态 Worker · 按需扩缩' : 'Stateless workers · 0..N' }}
      </text>
    </g>

    <!-- LEFT: ONE GOOSE (Single-Process Laptop Engine) -->
    <g>
      <use href="#bd-goose-solid" x="38" y="134" width="156" height="156" />
      <!-- Precision beak reticle -->
      <g stroke="currentColor" stroke-width=".85" opacity=".45">
        <circle cx="148" cy="172" r="24" />
        <path d="M120 172H192M148 142V202" stroke-dasharray="2.5 3.5" />
      </g>
      <rect x="48" y="294" width="136" height="22" rx="4" class="bd-tag-chip" />
      <text x="116" y="308.5" text-anchor="middle" class="bd-chip-text">
        {{ isZh ? '1 GOOSE · 单机内核' : '1 GOOSE · IN-PROCESS' }}
      </text>
    </g>

    <!-- CENTER: Flight Fan-Out Dispatch Badge -->
    <g>
      <rect x="234" y="201" width="88" height="26" rx="13" class="bd-node bd-node-active" />
      <text x="278" y="217.5" text-anchor="middle" class="bd-chip-accent">1 → N GEESE</text>
    </g>

    <!-- RIGHT: A FLOCK OF GEESE (5-Node V-Formation Stateless Worker Fleet) -->
    <g>
      <!-- Outer Upper Wing (Elastic Burst Node) -->
      <circle cx="372" cy="112" r="22" class="bd-pod bd-pod-dashed" />
      <use href="#bd-goose-elastic" x="357" y="97" width="30" height="30" />
      <text x="372" y="82" text-anchor="middle" class="bd-flock-meta">W·N</text>

      <!-- Inner Upper Wing (Active Stateless Worker) -->
      <circle cx="440" cy="160" r="25" class="bd-pod bd-pod-active" />
      <use href="#bd-goose-solid" x="422.5" y="142.5" width="35" height="35" />
      <text x="440" y="128" text-anchor="middle" class="bd-flock-tag">W·02</text>

      <!-- Lead Apex Goose (V-Formation Point Worker) -->
      <circle cx="506" cy="214" r="30" class="bd-pod bd-pod-lead" />
      <use href="#bd-goose-solid" x="484" y="192" width="44" height="44" />
      <text x="506" y="177" text-anchor="middle" class="bd-flock-tag bd-node-accent">W·01</text>

      <!-- Inner Lower Wing (Active Stateless Worker) -->
      <circle cx="440" cy="268" r="25" class="bd-pod bd-pod-active" />
      <use href="#bd-goose-solid" x="422.5" y="250.5" width="35" height="35" />
      <text x="440" y="305" text-anchor="middle" class="bd-flock-tag">W·03</text>

      <!-- Outer Lower Wing (Elastic Scale-to-Zero Node) -->
      <circle cx="372" cy="316" r="22" class="bd-pod bd-pod-dashed" />
      <use href="#bd-goose-elastic" x="357" y="301" width="30" height="30" />
      <text x="372" y="350" text-anchor="middle" class="bd-flock-meta">
        {{ isZh ? '弹性扩缩 0..N' : 'SCALE 0..N' }}
      </text>
    </g>

    <!-- Shared Open Lakehouse Data Plane -->
    <g>
      <rect x="24" y="378" width="522" height="40" rx="6" class="bd-node" />
      <rect x="34" y="387" width="96" height="22" rx="3" class="bd-pill" />
      <text x="82" y="401.5" text-anchor="middle" class="bd-pill-text">DATA PLANE</text>
      <text x="144" y="402" class="bd-plane-text">
        PARQUET · APACHE ICEBERG · S3 / NVME
      </text>
    </g>

    <!-- Vector telemetry junction nodes -->
    <g fill="var(--accent)">
      <circle cx="192" cy="172" r="3" />
      <circle cx="278" cy="172" r="3" />
      <circle cx="474" cy="212" r="3" />
      <circle cx="116" cy="378" r="2.6" />
      <circle cx="372" cy="378" r="2.6" />
      <circle cx="440" cy="378" r="2.6" />
      <circle cx="506" cy="378" r="2.6" />
    </g>
  </svg>
</template>

<style scoped>
.brand-drawing {
  display: block;
  width: 100%;
  color: var(--ink-muted);
}

.bd-node {
  fill: var(--surface);
  stroke: var(--border-strong);
  stroke-width: 1;
}

.bd-node-active {
  stroke: var(--accent);
  stroke-width: 1.2;
}

.bd-node-flock {
  fill: var(--accent-soft);
  stroke: var(--accent);
  stroke-width: 1.25;
}

.bd-pod {
  fill: var(--surface);
  stroke: var(--border-strong);
  stroke-width: 1.1;
}

.bd-pod-active {
  fill: var(--surface);
  stroke: var(--accent);
  stroke-width: 1.3;
}

.bd-pod-lead {
  fill: var(--surface);
  stroke: var(--accent);
  stroke-width: 1.65;
}

.bd-pod-dashed {
  fill: var(--surface);
  stroke: var(--accent);
  stroke-width: 1.15;
  stroke-dasharray: 3.8 2.4;
}

.bd-tag-chip {
  fill: var(--surface);
  stroke: var(--border-strong);
  stroke-width: 0.95;
}

.bd-chip-text {
  fill: var(--ink);
  font: 700 8.8px/1 var(--font-mono);
  letter-spacing: 0.04em;
}

.bd-chip-accent {
  fill: var(--brand-text);
  font: 700 9.5px/1 var(--font-mono);
  letter-spacing: 0.05em;
}

.bd-flock-tag {
  fill: var(--ink);
  font: 700 8.8px/1 var(--font-mono);
  letter-spacing: 0.04em;
}

.bd-flock-meta {
  fill: var(--brand-text);
  font: 700 8.5px/1 var(--font-mono);
  letter-spacing: 0.04em;
}

.bd-node-title {
  fill: var(--ink);
  font: 700 9.5px/1 var(--font-mono);
  letter-spacing: 0.03em;
}

.bd-node-accent {
  fill: var(--brand-text);
}

.bd-node-sub {
  fill: var(--ink-muted);
  font: 500 9.2px/1 var(--font-mono);
}

.bd-pill {
  fill: var(--accent-soft);
  stroke: var(--accent);
  stroke-opacity: 0.5;
  stroke-width: 0.9;
}

.bd-pill-text {
  fill: var(--brand-text);
  font: 700 9px/1 var(--font-mono);
  letter-spacing: 0.06em;
}

.bd-plane-text {
  fill: var(--ink);
  font: 600 10.5px/1 var(--font-mono);
  letter-spacing: 0.04em;
}
</style>
