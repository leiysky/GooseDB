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

export const palettes = [
  { id: 'light', label: 'Light', labelZh: '浅色' },
  { id: 'dark', label: 'Dark', labelZh: '深色' },
] as const

export type Palette = (typeof palettes)[number]['id']

export const paletteKey = 'goose-docs-palette'
export const defaultPalette: Palette = 'light'

export function isPalette(value: string | undefined): value is Palette {
  return palettes.some(({ id }) => id === value)
}

// VitePress runs its own appearance script immediately after this one.
// Defaults to OS prefers-color-scheme when no explicit choice is saved,
// and migrates legacy 'paper'/'slate' values to 'light'.
export const paletteInitScript = `(() => {
  let palette = 'light'
  try {
    const saved = localStorage.getItem('${paletteKey}')
    if (saved === 'dark' || saved === 'light') {
      palette = saved
    } else if (saved === 'paper' || saved === 'slate') {
      palette = 'light'
      localStorage.setItem('${paletteKey}', 'light')
    } else if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) {
      palette = 'dark'
    }
    localStorage.setItem('vitepress-theme-appearance', palette)
  } catch {}
  document.documentElement.dataset.palette = palette
  document.documentElement.classList.toggle('dark', palette === 'dark')
})()`
