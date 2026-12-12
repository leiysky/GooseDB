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

export const navZh: DefaultTheme.NavItem[] = [
  { text: '指南', link: '/zh/guide/', activeMatch: '^/zh/guide/' },
  {
    text: '参考手册',
    items: [
      { text: '参考手册总览 (EN)', link: '/reference/' },
      { text: 'SQL 数据类型与规则 (EN)', link: '/reference/sql/data-types' },
      { text: 'Workspace DSL (EN)', link: '/reference/workspace-dsl' },
      { text: '文件与表格式 (EN)', link: '/reference/formats/open-formats' },
      { text: 'HTTP API 与控制台 (EN)', link: '/reference/api/protocols-and-console' },
      { text: '术语表 (EN)', link: '/reference/glossary' },
    ],
  },
  { text: '架构 (EN)', link: '/architecture/' },
  { text: '基准测试', link: '/zh/benchmarks/', activeMatch: '^/zh/benchmarks/' },
  { text: '博客', link: '/zh/blog/', activeMatch: '^/zh/blog/' },
  {
    text: 'v0.1',
    items: [
      { text: '文档风格规范', link: '/zh/contributing/doc-style' },
      { text: '参与贡献 (EN)', link: '/contributing/' },
      { text: '变更日志 (GitHub)', link: 'https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md' },
    ],
  },
]

export const sidebarZh: DefaultTheme.Sidebar = {
  '/zh/guide/': [
    {
      text: '快速入门',
      items: [
        { text: '什么是 GooseDB', link: '/zh/guide/' },
        { text: '快速上手', link: '/zh/guide/quickstart' },
        { text: '内置示例数据集 (EN)', link: '/guide/sample-datasets' },
      ],
    },
    {
      text: '运行查询',
      items: [
        { text: 'CLI 与 REPL (EN)', link: '/guide/cli-and-repl' },
        { text: '缓存、内存预算与落盘 (EN)', link: '/guide/caching-and-spill' },
      ],
    },
    {
      text: '嵌入与客户端',
      items: [
        { text: 'Python (pygoose) (EN)', link: '/guide/embed/python' },
        { text: 'C ABI 与 Rust (EN)', link: '/guide/embed/c-abi-and-rust' },
        { text: 'TypeScript 与 Go 客户端 (EN)', link: '/guide/embed/sdks' },
      ],
    },
    {
      text: '集群与部署',
      items: [
        { text: 'Coordinator 与 Worker (EN)', link: '/guide/cluster/coordinator-and-workers' },
        { text: '安全与部署 (EN)', link: '/guide/cluster/security-and-deployment' },
        { text: '运维手册 (EN)', link: '/guide/cluster/operations-runbook' },
      ],
    },
    {
      text: '参考与架构 (EN)',
      collapsed: true,
      items: [
        { text: '参考手册 (EN)', link: '/reference/' },
        { text: 'SQL 类型规则 (EN)', link: '/reference/sql/type-rules' },
        { text: 'HTTP API 与控制台 (EN)', link: '/reference/api/protocols-and-console' },
        { text: '系统架构 (EN)', link: '/architecture/' },
      ],
    },
  ],
  '/zh/benchmarks/': [
    {
      text: '基准测试',
      items: [
        { text: 'SF100 完整结果（121 条）', link: '/zh/benchmarks/' },
        { text: '执行数据流回放（Q9 / Q1）', link: '/zh/benchmarks/flow' },
        { text: '复现指南', link: '/zh/benchmarks/reproduce' },
      ],
    },
  ],
  '/zh/contributing/': [
    {
      text: '参与贡献',
      items: [
        { text: '文档风格规范', link: '/zh/contributing/doc-style' },
        { text: '贡献指南 (EN)', link: '/contributing/' },
      ],
    },
  ],
}
