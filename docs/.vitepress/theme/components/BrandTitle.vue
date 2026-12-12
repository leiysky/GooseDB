<script setup lang="ts">
import { withBase } from 'vitepress'
</script>

<template>
  <span class="brand-title">
    <img :src="withBase('/goose-logo.svg')" class="light-only" width="32" height="32" alt="" />
    <img :src="withBase('/goose-logo-dark.svg')" class="dark-only" width="32" height="32" alt="" />
    <span class="brand-name">Goose<span>DB</span></span>
  </span>
</template>
