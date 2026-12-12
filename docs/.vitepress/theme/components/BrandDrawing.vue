<script setup lang="ts">
const flock = [
  [504, 180], [436, 134], [436, 226], [368, 88], [368, 272],
]
</script>

<template>
  <svg viewBox="0 0 560 360" fill="none" aria-hidden="true" class="brand-drawing">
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
          stroke-width="0.95"
          stroke-dasharray="2.6 1.8"
        />
        <circle cx="20.45" cy="6.0" r="1.15" fill="var(--accent)" />
      </symbol>
    </defs>

    <g stroke="var(--ink-muted)" opacity=".32">
      <circle cx="114" cy="180" r="98" />
      <circle cx="114" cy="180" r="108" stroke-dasharray="2 6" />
      <path d="M114 51v258 M0 180h550 M278 27l258 175 M278 333L536 158" stroke-dasharray="3 5" />
      <path d="M106 72h16 M106 288h16 M6 172v16 M222 172v16" />
    </g>
    <g stroke="var(--accent)" stroke-width="1.6">
      <path d="M194 180h280 M248 180l143-77 M248 180l143 77" />
      <path d="M368 88l136 92-136 92" />
      <path d="M300 42l68 46 M300 318l68-46" stroke-dasharray="4 5" />
      <circle cx="248" cy="180" r="4" fill="var(--accent)" />
      <circle cx="248" cy="180" r="10" fill="none" opacity=".35" />
    </g>
    <use href="#bd-goose-solid" x="31" y="97" width="166" height="166" />
    <g v-for="[x, y] in flock" :key="y" :transform="'translate(' + x + ' ' + y + ')'">
      <circle r="32" fill="var(--bg)" />
      <use href="#bd-goose-solid" x="-29" y="-29" width="58" height="58" />
    </g>
    <use href="#bd-goose-elastic" x="273" y="15" width="54" height="54" />
    <use href="#bd-goose-elastic" x="273" y="291" width="54" height="54" />
  </svg>
</template>
