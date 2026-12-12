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

import type { DefaultTheme } from 'vitepress'

export const navEn: DefaultTheme.NavItem[] = [
  { text: 'Guide', link: '/guide/', activeMatch: '^/guide/' },
  {
    text: 'Reference',
    activeMatch: '^/reference/',
    items: [
      { text: 'Overview', link: '/reference/' },
      { text: 'SQL', link: '/reference/sql/data-types' },
      { text: 'Workspace DSL', link: '/reference/workspace-dsl' },
      { text: 'File formats', link: '/reference/formats/open-formats' },
      { text: 'HTTP API & Console', link: '/reference/api/protocols-and-console' },
      { text: 'Glossary', link: '/reference/glossary' },
    ],
  },
  { text: 'Architecture', link: '/architecture/', activeMatch: '^/architecture/' },
  { text: 'Benchmarks', link: '/benchmarks/', activeMatch: '^/benchmarks/' },
  { text: 'Blog', link: '/blog/', activeMatch: '^/blog/' },
  {
    text: 'v0.1',
    items: [
      { text: 'Contributing', link: '/contributing/' },
      { text: 'Doc style guide', link: '/contributing/doc-style' },
      { text: 'Changelog (GitHub)', link: 'https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md' },
    ],
  },
]

export const sidebarEn: DefaultTheme.Sidebar = {
  '/guide/': [
    {
      text: 'Get started',
      items: [
        { text: 'What is GooseDB?', link: '/guide/' },
        { text: 'Quickstart', link: '/guide/quickstart' },
        { text: 'Sample datasets', link: '/guide/sample-datasets' },
      ],
    },
    {
      text: 'Run queries',
      items: [
        { text: 'CLI and REPL', link: '/guide/cli-and-repl' },
        { text: 'Caching, memory and spill', link: '/guide/caching-and-spill' },
      ],
    },
    {
      text: 'Embed',
      items: [
        { text: 'Python (pygoose)', link: '/guide/embed/python' },
        { text: 'C ABI and Rust', link: '/guide/embed/c-abi-and-rust' },
        { text: 'TypeScript and Go clients', link: '/guide/embed/sdks' },
      ],
    },
    {
      text: 'Cluster',
      items: [
        { text: 'Coordinator and workers', link: '/guide/cluster/coordinator-and-workers' },
        { text: 'Security and deployment', link: '/guide/cluster/security-and-deployment' },
        { text: 'Operations runbook', link: '/guide/cluster/operations-runbook' },
      ],
    },
  ],
  '/reference/': [
    {
      text: 'Reference',
      items: [{ text: 'Overview', link: '/reference/' }],
    },
    {
      text: 'SQL',
      items: [
        { text: 'Data types & expressions', link: '/reference/sql/data-types' },
        { text: 'SQL type rules', link: '/reference/sql/type-rules' },
        { text: 'Queries & functions', link: '/reference/sql/queries' },
        { text: 'DML, DDL & maintenance', link: '/reference/sql/dml-and-ddl' },
      ],
    },
    {
      text: 'Configuration',
      items: [{ text: 'Workspace DSL (Goosefile)', link: '/reference/workspace-dsl' }],
    },
    {
      text: 'Storage & formats',
      items: [
        { text: 'Open formats (Parquet, Iceberg, CSV, JSON)', link: '/reference/formats/open-formats' },
        { text: 'Native .goose format', link: '/reference/formats/goose-format' },
      ],
    },
    {
      text: 'APIs & tools',
      items: [
        { text: 'Protocols, metrics & Web Console', link: '/reference/api/protocols-and-console' },
        { text: 'Glossary', link: '/reference/glossary' },
      ],
    },
  ],
  '/architecture/': [
    {
      text: 'Overview',
      items: [
        { text: 'Architecture overview', link: '/architecture/' },
        { text: 'Crate boundaries', link: '/architecture/crates' },
      ],
    },
    {
      text: 'Query path',
      items: [
        { text: 'SQL front end', link: '/architecture/sql' },
        { text: 'Types, vectors and functions', link: '/architecture/types' },
        { text: 'Optimizer', link: '/architecture/optimizer' },
        { text: 'Physical planning', link: '/architecture/physical-plan' },
        { text: 'Execution engine', link: '/architecture/execution' },
        { text: 'Memory and spilling', link: '/architecture/memory' },
      ],
    },
    {
      text: 'Distributed',
      items: [
        { text: 'Distributed execution', link: '/architecture/distributed' },
        { text: 'Coordinator service and CLI', link: '/architecture/coordinator' },
      ],
    },
    {
      text: 'Storage & cross-cutting',
      items: [
        { text: 'Storage and formats', link: '/architecture/storage' },
        { text: 'Embedding API', link: '/architecture/embedding' },
        { text: 'Security', link: '/architecture/security' },
        { text: 'Observability', link: '/architecture/observability' },
        { text: 'Testing', link: '/architecture/testing' },
      ],
    },
  ],
  '/benchmarks/': [
    {
      text: 'Benchmarks',
      items: [
        { text: 'SF100 results (121 queries)', link: '/benchmarks/' },
        { text: 'Execution flow (Q9 & Q1)', link: '/benchmarks/flow' },
        { text: 'Reproduce', link: '/benchmarks/reproduce' },
      ],
    },
  ],
  '/contributing/': [
    {
      text: 'Contributing',
      items: [
        { text: 'Contributing guide', link: '/contributing/' },
        { text: 'Documentation style guide', link: '/contributing/doc-style' },
      ],
    },
  ],
}
