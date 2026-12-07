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

import { defineConfig } from 'vitepress'
import { STATIC_POSTS_EN, STATIC_POSTS_ZH } from '../blog/static-posts'
import { writeRssFeed } from './rss'
import { navEn, sidebarEn } from './sidebar/en'
import { navZh, sidebarZh } from './sidebar/zh'
import { paletteInitScript } from './theme/palette'

const SITE = 'https://goosedb.org'
const DESCRIPTION_EN =
  'Open-source analytical SQL engine in Rust — query Parquet, Iceberg, CSV, and JSON in-process, from the CLI, or across stateless workers'
const DESCRIPTION_ZH =
  '开源分析型 SQL 引擎（Rust）——原地查询 Parquet、Iceberg、CSV 与 JSON，支持进程内嵌入、命令行与无状态集群'

export default defineConfig({
  title: 'GooseDB',
  description: DESCRIPTION_EN,
  cleanUrls: true,
  lastUpdated: false,
  appearance: true,
  sitemap: { hostname: SITE },
  head: [
    ['script', { id: 'goose-docs-palette' }, paletteInitScript],
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/favicon.svg' }],
    ['link', { rel: 'icon', type: 'image/png', sizes: '32x32', href: '/favicon-32.png' }],
    ['link', { rel: 'icon', type: 'image/png', sizes: '16x16', href: '/favicon-16.png' }],
    ['link', { rel: 'apple-touch-icon', sizes: '180x180', href: '/apple-touch-icon-180.png' }],
    ['link', { rel: 'alternate', type: 'application/rss+xml', title: 'GooseDB Blog', href: '/feed.xml' }],
    ['link', { rel: 'alternate', type: 'application/rss+xml', title: 'GooseDB 博客', href: '/zh/feed.xml' }],
    ['meta', { name: 'theme-color', media: '(prefers-color-scheme: light)', content: '#0B6E69' }],
    ['meta', { name: 'theme-color', media: '(prefers-color-scheme: dark)', content: '#0F1215' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:site_name', content: 'GooseDB' }],
    ['meta', { property: 'og:title', content: 'GooseDB' }],
    ['meta', { property: 'og:description', content: DESCRIPTION_EN }],
    ['meta', { property: 'og:image', content: `${SITE}/og-image-1200x630.png` }],
    ['meta', { property: 'og:image:width', content: '1200' }],
    ['meta', { property: 'og:image:height', content: '630' }],
    ['meta', { property: 'og:image:alt', content: 'GooseDB — Analytical SQL engine for open data' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['meta', { name: 'twitter:image', content: `${SITE}/og-image-1200x630.png` }],
  ],
  markdown: {
    theme: { light: 'github-light', dark: 'github-dark' },
  },
  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'GooseDB',
      description: DESCRIPTION_EN,
      themeConfig: {
        nav: navEn,
        sidebar: sidebarEn,
        notFound: {
          code: '404',
          title: 'Page not found',
          quote: 'This page does not exist on goosedb.org. Use search or return to the GooseDB docs home.',
          linkLabel: 'Go to GooseDB home',
          linkText: 'Back to docs',
        },
      },
    },
    zh: {
      label: '简体中文',
      lang: 'zh-CN',
      link: '/zh/',
      title: 'GooseDB',
      description: DESCRIPTION_ZH,
      themeConfig: {
        nav: navZh,
        sidebar: sidebarZh,
        outline: { label: '本页目录' },
        docFooter: { prev: '上一页', next: '下一页' },
        returnToTopLabel: '回到顶部',
        sidebarMenuLabel: '目录',
        darkModeSwitchLabel: '外观',
        langMenuLabel: '切换语言',
        notFound: {
          code: '404',
          title: '页面不存在',
          quote: '该页面在 goosedb.org 上不存在。请使用搜索或返回 GooseDB 文档首页。',
          linkLabel: '返回 GooseDB 首页',
          linkText: '返回文档首页',
        },
      },
    },
  },
  themeConfig: {
    siteTitle: false,
    search: {
      provider: 'local',
      options: {
        locales: {
          zh: {
            translations: {
              button: { buttonText: '搜索文档', buttonAriaLabel: '搜索文档' },
              modal: {
                displayDetails: '显示详细列表',
                resetButtonTitle: '清除查询条件',
                backButtonTitle: '关闭搜索',
                noResultsText: '无法找到相关结果',
                footer: {
                  selectText: '选择',
                  selectKeyAriaLabel: '输入',
                  navigateText: '切换',
                  navigateUpKeyAriaLabel: '上箭头',
                  navigateDownKeyAriaLabel: '下箭头',
                  closeText: '关闭',
                  closeKeyAriaLabel: 'ESC',
                },
              },
            },
          },
        },
      },
    },
    socialLinks: [{ icon: 'github', link: 'https://github.com/leiysky/GooseDB' }],
  },
  transformPageData(pageData) {
    if (/^(zh\/)?blog\//.test(pageData.relativePath)) {
      pageData.frontmatter.sidebar ??= false
      if (/^(zh\/)?blog\/2/.test(pageData.relativePath)) {
        pageData.frontmatter.head ??= []
        pageData.frontmatter.head.push(
          ['meta', { property: 'og:type', content: 'article' }],
          ['meta', { property: 'og:description', content: String(pageData.frontmatter.summary ?? '') }],
        )
      }
    }
  },
  async buildEnd(config) {
    await writeRssFeed(config, SITE, 'blog/2*/**/*.md', 'feed.xml', 'en-US', STATIC_POSTS_EN)
    await writeRssFeed(config, SITE, 'zh/blog/2*/**/*.md', 'zh/feed.xml', 'zh-CN', STATIC_POSTS_ZH)
  },
})
