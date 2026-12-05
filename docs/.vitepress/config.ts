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
import { paletteInitScript } from './theme/palette'

export default defineConfig({
  title: 'goose',
  description: 'Lighter, faster, stronger open-data SQL engine — one zero-dependency Rust binary and Python package, scaling to stateless workers',
  cleanUrls: true,
  lastUpdated: false,
  appearance: true,
  head: [['script', { id: 'goose-docs-palette' }, paletteInitScript]],
  markdown: {
    theme: { light: 'github-light', dark: 'github-dark' },
  },
  themeConfig: {
    siteTitle: false,
    search: { provider: 'local' },
    socialLinks: [{ icon: 'github', link: 'https://github.com/leiysky/GooseDB' }],
    nav: [
      { text: 'Guide', link: '/guide/overview', activeMatch: '^/guide/' },
      { text: 'SQL', link: '/sql/data-types', activeMatch: '^/sql/' },
      { text: 'Storage', link: '/storage/goose-format', activeMatch: '^/storage/' },
      { text: 'Cluster', link: '/cluster/coordinator-and-workers', activeMatch: '^/cluster/' },
      { text: 'Embed', link: '/embed/python', activeMatch: '^/embed/' },
      { text: 'Architecture', link: '/architecture/overview', activeMatch: '^/architecture/' },
    ],
    sidebar: [
      {
        text: 'Guide',
        items: [
          { text: 'Overview', link: '/guide/overview' },
          { text: 'Quickstart', link: '/guide/quickstart' },
          { text: 'Workspace DSL', link: '/guide/workspace-dsl' },
          { text: 'CLI and REPL', link: '/guide/cli-and-repl' },
          { text: 'Sample datasets', link: '/guide/sample-datasets' },
        ],
      },
      {
        text: 'SQL',
        items: [
          { text: 'Data types', link: '/sql/data-types' },
          { text: 'Queries', link: '/sql/queries' },
          { text: 'DML and DDL', link: '/sql/dml-and-ddl' },
        ],
      },
      {
        text: 'Storage',
        items: [
          { text: '.goose format', link: '/storage/goose-format' },
          { text: 'Open formats', link: '/storage/open-formats' },
          { text: 'Caching and spill', link: '/storage/caching-and-spill' },
        ],
      },
      {
        text: 'Cluster',
        items: [
          { text: 'Coordinator and workers', link: '/cluster/coordinator-and-workers' },
          { text: 'Protocols and Console', link: '/cluster/protocols-and-console' },
          { text: 'Security and deployment', link: '/cluster/security-and-deployment' },
          { text: 'Operations runbook', link: '/cluster/operations-runbook' },
        ],
      },
      {
        text: 'Embed',
        items: [
          { text: 'Python', link: '/embed/python' },
          { text: 'C ABI and Rust', link: '/embed/c-abi-and-rust' },
          { text: 'HTTP SDKs (TS & Go)', link: '/embed/sdks' },
        ],
      },
      {
        text: 'Architecture',
        items: [
          { text: 'Overview', link: '/architecture/overview' },
          { text: 'Crate boundaries', link: '/architecture/crates' },
          { text: 'SQL front end', link: '/architecture/sql' },
          { text: 'Types, vectors and functions', link: '/architecture/types' },
          { text: 'Optimizer', link: '/architecture/optimizer' },
          { text: 'Physical planning', link: '/architecture/physical-plan' },
          { text: 'Execution engine', link: '/architecture/execution' },
          { text: 'Memory and spilling', link: '/architecture/memory' },
          { text: 'Distributed execution', link: '/architecture/distributed' },
          { text: 'Storage and formats', link: '/architecture/storage' },
          { text: 'Embedding API', link: '/architecture/embedding' },
          { text: 'Coordinator service and CLI', link: '/architecture/coordinator' },
          { text: 'Security', link: '/architecture/security' },
          { text: 'Observability', link: '/architecture/observability' },
          { text: 'Testing', link: '/architecture/testing' },
          { text: 'Glossary', link: '/architecture/glossary' },
        ],
      },
    ],
  },
})
