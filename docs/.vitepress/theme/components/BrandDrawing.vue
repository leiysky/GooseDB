<script setup lang="ts">
import { withBase } from 'vitepress'
</script>

<template>
  <svg viewBox="0 0 520 400" fill="none" aria-hidden="true" class="brand-drawing">
    <g stroke="currentColor" stroke-width=".9">
      <path d="M86 67H438M50 161H454M34 209H476M32 304H478M80 332H440M124 39V362M214 61V354M305 14V370M369 35V364M396 70V347" opacity=".45" />
      <circle cx="260" cy="199" r="150" />
      <circle cx="260" cy="199" r="168" stroke-dasharray="2 6" />
      <path d="M105 315 404 81M101 133 389 297M139 142a175 175 0 0 1 205 130" opacity=".67" />
      <g stroke-width="1.5">
        <path v-for="(p,i) in [[124,67],[214,332],[369,304],[396,161],[124,209],[305,67],[396,332]]"
              :key="i" :transform="`translate(${p[0]} ${p[1]})`" d="M-5 0H5M0-5V5" />
      </g>
      <path d="M41 102h55l27 27m273 117 23 23h74M62 267h22l19-19h28m231-170 35-33h82" stroke-dasharray="4 4" />
    </g>
    <image :href="withBase('/goose-logo-dark.svg')" x="104" y="40" width="320" height="320" class="dark-only" />
    <image :href="withBase('/goose-logo.svg')" x="104" y="40" width="320" height="320" class="light-only" />
    <g stroke="currentColor" stroke-width=".8" opacity=".52">
      <circle cx="306" cy="108" r="42" />
      <path d="M160 103h294M305 36v161M82 244h328M110 206a150 150 0 0 0 298 0M224 169a121 121 0 0 1 94 175" stroke-dasharray="3 4" />
    </g>
    <g fill="var(--accent)">
      <circle cx="41" cy="102" r="3" /><circle cx="493" cy="269" r="3" />
      <circle cx="124" cy="304" r="3" /><circle cx="479" cy="45" r="3" />
    </g>
  </svg>
</template>

<style scoped>
.brand-drawing { display: block; width: 100%; color: #64748b; }
</style>
