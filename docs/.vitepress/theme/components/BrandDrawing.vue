<script setup lang="ts">
import { withBase } from 'vitepress'
</script>

<template>
  <svg viewBox="0 0 540 420" fill="none" aria-hidden="true" class="brand-drawing">
    <!-- Architectural drafting grid & compass geometry -->
    <g stroke="currentColor" stroke-width=".85">
      <path
        d="M56 60H484M28 150H502M24 210H512M42 298H488M72 342H468M118 28V356M252 22V360M318 32V356M378 44V352"
        opacity=".26"
      />
      <circle cx="252" cy="206" r="128" opacity=".5" />
      <circle cx="252" cy="206" r="146" stroke-dasharray="2.5 5.5" opacity=".46" />
      <path d="M142 292 364 114M148 134a145 145 0 0 1 208 134" stroke-dasharray="3 4" opacity=".36" />
      <g stroke-width="1.35" opacity=".62">
        <path
          v-for="(p, i) in [[118, 60], [252, 60], [118, 298], [318, 298], [378, 210]]"
          :key="i"
          :transform="`translate(${p[0]} ${p[1]})`"
          d="M-4.5 0H4.5M0-4.5V4.5"
        />
      </g>
    </g>

    <!-- Data-plane & stage-routing blueprint vectors -->
    <g fill="none">
      <!-- Local & cloud storage scan vectors -->
      <path
        d="M78 182V348L104 366M456 260V366M498 260V366"
        stroke="var(--ink-muted)"
        stroke-width="1.15"
        stroke-dasharray="4 3"
        opacity=".72"
      />
      <!-- Laptop -> Coordinator -> Core -> V-Formation worker fan-out -->
      <path
        d="M78 138V100L98 78M174 56H289L330 98"
        stroke="var(--accent)"
        stroke-width="1.45"
        stroke-dasharray="4 3"
      />
      <path
        d="M354 124L370 56H386M374 146H402M354 170L368 238H380"
        stroke="var(--accent)"
        stroke-width="1.55"
      />
      <!-- Inter-worker shuffle exchange bus -->
      <path
        d="M466 78V124M466 168V216"
        stroke="var(--accent)"
        stroke-width="1.25"
        stroke-dasharray="3 3"
        opacity=".85"
      />
    </g>

    <!-- Iconic Goose centerpiece silhouette -->
    <image :href="withBase('/goose-logo-dark.svg')" x="120" y="74" width="264" height="264" class="dark-only" />
    <image :href="withBase('/goose-logo.svg')" x="120" y="74" width="264" height="264" class="light-only" />

    <!-- Head/beak telemetry reticle -->
    <g stroke="currentColor" stroke-width=".85" opacity=".46">
      <circle cx="296" cy="130" r="36" />
      <path d="M178 146H374M289 72V188M136 212a118 118 0 0 0 232 0" stroke-dasharray="3 4" />
    </g>

    <!-- Origin Node: Laptop / In-Process -->
    <g>
      <rect x="10" y="138" width="136" height="44" rx="5" class="bd-node" />
      <circle cx="22" cy="153" r="2.8" fill="var(--accent)" />
      <text x="31" y="156.5" class="bd-node-title">IN-PROCESS</text>
      <text x="20" y="172" class="bd-node-sub">pygoose · goose CLI</text>
    </g>

    <!-- Bridge Node: Coordinator / Distributed Planner -->
    <g>
      <rect x="24" y="34" width="150" height="44" rx="5" class="bd-node bd-node-active" />
      <circle cx="36" cy="49" r="2.8" fill="var(--accent)" />
      <text x="45" y="52.5" class="bd-node-title bd-node-accent">COORDINATOR</text>
      <text x="34" y="68" class="bd-node-sub">Stage DAG · 0 Rewrite</text>
    </g>

    <!-- Elastic V-Formation Cloud Worker Fleet -->
    <g>
      <!-- Upper wing -->
      <rect x="386" y="34" width="144" height="44" rx="5" class="bd-node" />
      <circle cx="398" cy="49" r="2.6" fill="var(--accent)" />
      <text x="407" y="52.5" class="bd-node-title">WORKER 01</text>
      <text x="396" y="68" class="bd-node-sub">Morsels · TCP / LZ4</text>

      <!-- Lead apex -->
      <rect x="402" y="124" width="128" height="44" rx="5" class="bd-node bd-node-active" />
      <circle cx="414" cy="139" r="2.8" fill="var(--accent)" />
      <text x="423" y="142.5" class="bd-node-title bd-node-accent">WORKER 02</text>
      <text x="412" y="158" class="bd-node-sub">Vector Execution</text>

      <!-- Lower wing (elastic N) -->
      <rect x="380" y="216" width="150" height="44" rx="5" class="bd-node bd-node-dashed" />
      <circle cx="392" cy="231" r="2.6" fill="var(--accent)" />
      <text x="401" y="234.5" class="bd-node-title">WORKER N · STATELESS</text>
      <text x="390" y="250" class="bd-node-sub">Elastic · Scale to 0</text>
    </g>

    <!-- Open Lakehouse Data Plane -->
    <g>
      <rect x="76" y="366" width="454" height="40" rx="6" class="bd-node" />
      <rect x="86" y="375" width="94" height="22" rx="3" class="bd-pill" />
      <text x="133" y="389.5" text-anchor="middle" class="bd-pill-text">DATA PLANE</text>
      <text x="194" y="390" class="bd-plane-text">PARQUET · ICEBERG · S3 / NVME</text>
    </g>

    <!-- Vector telemetry junction nodes -->
    <g fill="var(--accent)">
      <circle cx="78" cy="138" r="2.8" />
      <circle cx="174" cy="56" r="2.8" />
      <circle cx="374" cy="146" r="3.2" />
      <circle cx="386" cy="56" r="2.6" />
      <circle cx="402" cy="146" r="2.8" />
      <circle cx="380" cy="238" r="2.6" />
      <circle cx="104" cy="366" r="2.6" />
      <circle cx="456" cy="366" r="2.6" />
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
  stroke-width: 1.15;
}

.bd-node-dashed {
  stroke: var(--accent);
  stroke-width: 1.1;
  stroke-dasharray: 4 2.5;
}

.bd-node-title {
  fill: var(--ink);
  font: 700 9.5px/1 var(--font-mono);
  letter-spacing: 0.04em;
}

.bd-node-accent {
  fill: var(--brand-text);
}

.bd-node-sub {
  fill: var(--ink-muted);
  font: 500 9.5px/1 var(--font-mono);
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
