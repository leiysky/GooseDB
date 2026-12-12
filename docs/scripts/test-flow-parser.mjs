#!/usr/bin/env node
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

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import {
  formatByteRate,
  formatBytes,
  formatCompactRows,
  formatExactInt,
  formatPercent,
  formatRowRate,
  formatSignedNumber,
  formatTimeMs,
  parseFlowJsonl,
  resolveOperatorInputRates,
  resolveTimeCursor,
} from '../.vitepress/flow/parser.ts'
import {
  computeEdgeStrokeWidth,
  findOverlappingNodes,
  formatOperatorLabel,
  layoutOperatorDag,
  splitOperatorLabel,
} from '../.vitepress/flow/dagLayout.ts'
import {
  BURST_DECAY_MS,
  computeEdgeFlowSpeed,
  computeSmoothedOperatorVisuals,
  FLOW_DASH_PERIOD,
  interpolateFrame,
} from '../.vitepress/flow/interpolate.ts'
import {
  advanceSmartPlayhead,
  computeSmartPacingSchedule,
  detectQueryPhases,
  formatPhaseRangeSec,
  getPacingAtTime,
  SMART_NORMAL_SPEED,
  SMART_SLOWMO_SPEED,
} from '../.vitepress/flow/pacing.ts'
import {
  buildHeatLegendGradient,
  buildThreadHeatMatrix,
  compareThreadIds,
  computeHeatStripRowGeometry,
  computeOperatorThreadHeat,
  computeThreadActivityAtTime,
  formatThreadShortLabel,
  hitTestThreadHeatMatrix,
  sampleOperatorCardHeatColors,
  sampleThreadHeatColor,
  sampleThreadHeatRgb,
  sortThreadIds,
} from '../.vitepress/flow/threadHeat.ts'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const docsRoot = path.resolve(__dirname, '..')
const samplesDir = path.join(docsRoot, 'public/samples/flow')
const fixturesDir = path.join(__dirname, 'fixtures')

function assertExactConservationAtFinalFrame(trace) {
  const lastFrame = trace.frames[trace.frames.length - 1]
  for (const node of trace.header.plan) {
    const op = lastFrame.operators[node.id]
    assert.equal(op.progress, 1, `${node.id} reaches 100% at end`)
    if (node.children.length > 0) {
      const expectedRowsIn = node.children.reduce((acc, cid) => acc + lastFrame.operators[cid].rows_out, 0)
      const expectedBytesIn = node.children.reduce((acc, cid) => acc + lastFrame.operators[cid].bytes_out, 0)
      assert.equal(op.rows_in, expectedRowsIn, `${node.id} conserves rows_in === sum(children.rows_out)`)
      assert.equal(op.bytes_in, expectedBytesIn, `${node.id} conserves bytes_in === sum(children.bytes_out)`)
    }
  }
}

function assertDisjointPipelines(layout) {
  for (let i = 0; i < layout.pipelines.length; i++) {
    for (let j = i + 1; j < layout.pipelines.length; j++) {
      const a = layout.pipelines[i]
      const b = layout.pipelines[j]
      const sepX = a.x + a.width <= b.x || b.x + b.width <= a.x
      const sepY = a.y + a.height <= b.y || b.y + b.height <= a.y
      assert.ok(sepX || sepY, `pipeline boxes P${a.pipeline} and P${b.pipeline} must not overlap`)
    }
  }
}

function testRealSampleQ1() {
  const text = readFileSync(path.join(samplesDir, 'q1.real.jsonl'), 'utf8')
  const trace = parseFlowJsonl(text)

  assert.equal(trace.header.format, 'goose-flow-v0')
  assert.equal(trace.header.synthetic, false)
  assert.equal(trace.header.commit, '27d0f885')
  assert.equal(trace.header.queryHash, '96d39228818a92b9')
  assert.equal(trace.header.sample_ms, 20)
  assert.deepEqual(trace.header.workers, ['w0'])
  assert.equal(trace.header.plan.length, 4)
  assert.equal(trace.timestamps.length, 94)
  assert.equal(trace.minT, 0)
  assert.equal(trace.maxT, 1868)
  assert.equal(trace.globalGaps.length, 0)
  assert.equal(trace.maxDiskBytes, 0, 'real Q1 has no disk spill')
  assert.equal(trace.maxS3Bytes, 0, 'real Q1 has no S3 reads')
  assert.equal(trace.maxMemoryBytes, 2657408, 'real Q1 peak memory across frames')
  assert.equal(trace.workerSeries.w0[0].prefetch_bytes, 0)

  // Mid-execution frame at t=1516ms
  const cursor = resolveTimeCursor(trace, 1516)
  assert.equal(cursor.inGlobalGap, false)
  const frame = trace.frames[cursor.frameIndex]
  assert.equal(frame.t_ms, 1516)
  assert.ok((frame.operators.n0.bytes_out_per_s ?? 0) > 15e9, 'Q1 SF100 scan exceeds 15 GB/s at t=1516ms')
  assert.equal(frame.peak_edge_from, 'n0')
  assert.equal(frame.peak_edge_to, 'n1')
  assert.equal(frame.cpu_worker_count, 1)

  // Leaf scan n0 reports static compressed file size in bytes_in -> display In rate as '—', not '0 B/s'
  const n0InRates = resolveOperatorInputRates(frame.operators.n0, trace.header.plan, frame)
  assert.equal(n0InRates.bytesInPerS, null, 'leaf scan n0 hides 0 B/s input byte rate')
  assert.equal(formatByteRate(n0InRates.bytesInPerS), '—')
  assert.ok((n0InRates.rowsInPerS ?? 0) > 1e8, 'leaf scan n0 still reports row input rate')

  // Exact row & byte conservation at final frame
  assertExactConservationAtFinalFrame(trace)
  const lastFrame = trace.frames[trace.frames.length - 1]
  assert.equal(lastFrame.operators.n3.rows_out, 4)

  // Layout check for real Q1 (4 ops, 2 pipelines)
  const layout = layoutOperatorDag(trace.header.plan)
  assert.equal(layout.nodes.length, 4)
  assert.equal(layout.edges.length, 3)
  assert.deepEqual(findOverlappingNodes(layout, 16), [])
  assert.equal(layout.pipelines.length, 2)
  assertDisjointPipelines(layout)
}

function testRealSampleQ9() {
  const text = readFileSync(path.join(samplesDir, 'q9.real.jsonl'), 'utf8')
  const trace = parseFlowJsonl(text)

  assert.equal(trace.header.format, 'goose-flow-v0')
  assert.equal(trace.header.synthetic, false)
  assert.equal(trace.header.queryHash, '339a45928fc0e199')
  assert.equal(trace.header.sample_ms, 20)
  assert.deepEqual(trace.header.workers, ['w0'])
  assert.equal(trace.workerCoreCount, 16, '20 ms Q9 (after #251) exposes 16 worker cores via threads[]')
  assert.equal(trace.header.plan.length, 15)
  assert.equal(trace.timestamps.length, 224)
  assert.equal(trace.minT, 0)
  assert.equal(trace.maxT, 4503)
  assert.equal(trace.globalGaps.length, 0)
  assert.equal(trace.maxDiskBytes, 0, 'real Q9 has no disk spill')
  assert.equal(trace.maxS3Bytes, 0, 'real Q9 has no S3 reads')
  assert.ok(trace.maxMemoryBytes > 10.6e9 && trace.maxMemoryBytes < 10.7e9, 'real Q9 peak memory ~10.65 GB')
  assert.ok(trace.maxEdgeBytesPerS > 10.5e9, 'real Q9 peak edge (orders scan) exceeds 10.5 GB/s')
  assert.equal(trace.workerSeries.w0[0].prefetch_bytes, 0)

  // Per-thread samples preserved cleanly on worker rows
  const midWorkerSample = trace.workerSeries.w0[Math.floor(trace.workerSeries.w0.length / 2)]
  assert.ok(Array.isArray(midWorkerSample.threads) && midWorkerSample.threads.length === 17, 'w0 carries main + 16 worker threads')
  assert.ok(
    midWorkerSample.threads.some((th) => th.id === 'main'),
    'threads[] includes main coordinator thread',
  )
  assert.ok(
    midWorkerSample.threads.some((th) => th.id === 'goose-worker-0' && th.cpu_busy > 0.5 && typeof th.op === 'string'),
    'threads[] preserves per-thread cpu_busy and active op ID',
  )

  // Mid-probe frame at t=4059ms: build pipelines done, P5 probe spine streaming
  const cursor = resolveTimeCursor(trace, 4059)
  assert.equal(cursor.inGlobalGap, false)
  const frame = trace.frames[cursor.frameIndex]
  assert.equal(frame.t_ms, 4059)
  for (const buildOp of ['n0', 'n1', 'n2', 'n3', 'n4', 'n5']) {
    assert.equal(frame.operators[buildOp].progress, 1, `build op ${buildOp} done at 4059ms`)
  }
  for (const probeOp of ['n6', 'n7', 'n8', 'n9', 'n10', 'n11']) {
    assert.ok(frame.operators[probeOp].active, `probe op ${probeOp} active at 4059ms`)
  }
  assert.equal(frame.peak_edge_from, 'n9')
  assert.equal(frame.peak_edge_to, 'n10')
  assert.ok(frame.total_mem_bytes > 8e9, 'Q9 holds >8 GB pool memory during probe phase')

  // Exact row & byte conservation across all 15 operators at final frame
  assertExactConservationAtFinalFrame(trace)
  const lastFrame = trace.frames[trace.frames.length - 1]
  assert.equal(lastFrame.operators.n14.rows_out, 175)

  // Layout check for real 15-op Q9: zero node overlaps, zero pipeline box overlaps, clean top-entry curved build edge
  const layout = layoutOperatorDag(trace.header.plan)
  assert.equal(layout.nodes.length, 15)
  assert.equal(layout.edges.length, 14)
  assert.deepEqual(findOverlappingNodes(layout, 16), [])
  assert.equal(layout.pipelines.length, 7, 'all 7 real Q9 pipelines form disjoint group boxes')
  assertDisjointPipelines(layout)
  const n8 = layout.nodes.find((n) => n.id === 'n8')
  const n9 = layout.nodes.find((n) => n.id === 'n9')
  const n10 = layout.nodes.find((n) => n.id === 'n10')
  assert.ok(n10.x - (n9.x + n9.width) >= 60, 'horizontal gap between Q9 cards fits edge rate labels cleanly')
  const buildEdgeN4N8 = layout.edges.find((e) => e.id === 'n4->n8')
  assert.ok(buildEdgeN4N8 && buildEdgeN4N8.isBuildEdge, 'n4->n8 is marked as build edge')
  assert.ok(
    buildEdgeN4N8.path.endsWith(` ${n8.x + n8.width / 2} ${n8.y}`),
    'n4->n8 enters n8 top-center cleanly without colliding with n7->n8 probe edge',
  )
}

function testRealSampleQ9Before251() {
  const text = readFileSync(path.join(samplesDir, 'q9-before251.real.jsonl'), 'utf8')
  const trace = parseFlowJsonl(text)

  assert.equal(trace.header.format, 'goose-flow-v0')
  assert.equal(trace.header.synthetic, false)
  assert.equal(trace.header.queryHash, '339a45928fc0e199')
  assert.equal(trace.header.sample_ms, 20)
  assert.equal(trace.workerCoreCount, 16)
  assert.equal(trace.timestamps.length, 295)
  assert.equal(trace.minT, 0)
  assert.equal(trace.maxT, 5917)
  assert.equal(trace.globalGaps.length, 0)

  // Single-thread stall around t=4500ms: 1 hot thread on n12 (HashAggregate), 16 cold worker threads
  const stallCursor = resolveTimeCursor(trace, 4500)
  const stallFrame = trace.frames[stallCursor.frameIndex]
  const threads = stallFrame.workers.w0?.sample?.threads ?? []
  assert.equal(threads.length, 17)
  const hot = threads.filter((th) => th.cpu_busy >= 0.25)
  const cold = threads.filter((th) => th.cpu_busy < 0.05)
  assert.equal(hot.length, 1, 'exactly 1 thread hot during before251 stall')
  assert.equal(hot[0].op, 'n12', 'hot coordinator thread is pinned in HashAggregate n12')
  assert.equal(cold.length, 16, 'all 16 worker threads are cold during before251 stall')
  assert.equal(stallFrame.peak_edge_bytes_per_s, 0, 'zero edge flow during single-thread stall')

  // Exact conservation at end
  assertExactConservationAtFinalFrame(trace)
  assert.equal(trace.frames[trace.frames.length - 1].operators.n14.rows_out, 175)
}

function testMockMultiWorkerQ1() {
  const text = readFileSync(path.join(fixturesDir, 'q1.mock.jsonl'), 'utf8')
  const trace = parseFlowJsonl(text)

  assert.equal(trace.header.format, 'goose-flow-v0')
  assert.equal(trace.header.synthetic, true)
  assert.equal(trace.header.query, 'tpch-q1')
  assert.equal(trace.header.sample_ms, 100)
  assert.deepEqual(trace.header.workers, ['w0', 'w1', 'w2', 'w3'])
  assert.equal(trace.header.plan.length, 5)
  assert.equal(trace.timestamps.length, 29)
  assert.equal(trace.minT, 0)
  assert.equal(trace.maxT, 2800)
  assert.equal(trace.globalGaps.length, 0)

  // Verify raw cumulative values are preserved untouched AND exact adjacent rate math holds.
  const n0w0 = trace.operatorSeries.n0.w0
  assert.equal(n0w0[0].t_ms, 0)
  assert.equal(n0w0[0].rows_out, 1420724)
  assert.equal(n0w0[0].bytes_out, 68194787)
  assert.equal(n0w0[0].bytes_out_per_s, null, 'first sample has no prior adjacent sample')

  assert.equal(n0w0[1].t_ms, 100)
  assert.equal(n0w0[1].rows_out, 2978068)
  assert.equal(n0w0[1].bytes_out, 142947344)
  const expectedRowsPerS = (2978068 - 1420724) / 0.1
  const expectedBytesPerS = (142947344 - 68194787) / 0.1
  assert.ok(Math.abs((n0w0[1].rows_out_per_s ?? 0) - expectedRowsPerS) < 1e-6)
  assert.ok(Math.abs((n0w0[1].bytes_out_per_s ?? 0) - expectedBytesPerS) < 1e-6)

  // Check mid-execution frame at t=1200ms
  const cursor = resolveTimeCursor(trace, 1200)
  assert.equal(cursor.inGlobalGap, false)
  const frame1200 = trace.frames[cursor.frameIndex]
  assert.equal(frame1200.t_ms, 1200)
  assert.ok(frame1200.operators.n0.progress > 0.45 && frame1200.operators.n0.progress < 0.56)
  assert.ok((frame1200.operators.n0.bytes_out_per_s ?? 0) > 2e9)
  assert.equal(frame1200.operators.n3.progress, 0)

  // Final frame should reach 100% progress even for tiny-row operators (n3, n4 fallback to bytes_out).
  const lastFrame = trace.frames[trace.frames.length - 1]
  for (const node of trace.header.plan) {
    assert.equal(lastFrame.operators[node.id].progress, 1, `${node.id} reaches 100% at end`)
  }

  // Layout check for Q1
  const layout = layoutOperatorDag(trace.header.plan)
  assert.equal(layout.nodes.length, 5)
  assert.equal(layout.edges.length, 4)
  assert.deepEqual(findOverlappingNodes(layout, 16), [])
  assert.equal(layout.pipelines.length, 2)
}

function testMockMultiWorkerQ9() {
  const text = readFileSync(path.join(fixturesDir, 'q9.mock.jsonl'), 'utf8')
  const trace = parseFlowJsonl(text)

  assert.equal(trace.header.format, 'goose-flow-v0')
  assert.equal(trace.header.synthetic, true)
  assert.equal(trace.header.query, 'tpch-q9')
  assert.equal(trace.header.plan.length, 20)
  assert.equal(trace.timestamps.length, 55)
  assert.equal(trace.minT, 0)
  assert.equal(trace.maxT, 5400)
  assert.equal(trace.globalGaps.length, 0)

  // Mid-execution t=2800ms: build pipelines p0..p4 done, probe pipeline p5 active, p6 waiting.
  const cursor = resolveTimeCursor(trace, 2800)
  const frame2800 = trace.frames[cursor.frameIndex]
  assert.equal(frame2800.t_ms, 2800)
  for (const buildOp of ['n0', 'n1', 'n2', 'n3', 'n4', 'n5', 'n6', 'n7', 'n8', 'n9', 'n10']) {
    assert.equal(frame2800.operators[buildOp].progress, 1, `build op ${buildOp} done at 2800ms`)
  }
  assert.ok(frame2800.operators.n11.active, 'lineitem scan active at 2800ms')
  assert.ok(frame2800.operators.n12.progress > 0.3 && frame2800.operators.n12.progress < 0.45)
  assert.equal(frame2800.operators.n18.progress, 0, 'final agg waiting at 2800ms')
  assert.equal(frame2800.peak_edge_from, 'n17', 'peak directed edge at 2800ms is n17 -> n18')
  assert.equal(frame2800.peak_edge_to, 'n18', 'peak directed edge target at 2800ms is n18')
  assert.equal(frame2800.cpu_worker_count, 4, 'mean CPU covers all 4 reporting workers')

  // Layout check for all 20 Q9 nodes — zero overlap with >= 16px margin, zero pipeline box overlap.
  const layout = layoutOperatorDag(trace.header.plan)
  assert.equal(layout.nodes.length, 20)
  assert.equal(layout.edges.length, 19)
  assert.deepEqual(findOverlappingNodes(layout, 16), [])
  assert.equal(layout.pipelines.length, 7, 'all 7 Q9 pipelines form disjoint group boxes')

  // Verify pipeline boxes themselves do not overlap.
  assertDisjointPipelines(layout)
}

function testGapDetectionAndNoInterpolation() {
  // Missing samples between t=200 and t=600 (Δt = 400ms > 1.5 * 100ms), plus synthetic: false, disk & S3 values.
  const lines = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        synthetic: false,
        query: 'real-s3-gap-test',
        sample_ms: 100,
        workers: ['w0'],
        plan: [
          { id: 'n0', kind: 'ParquetScan', table: 'events', pipeline: 0, children: [] },
          { id: 'n1', kind: 'Sort', pipeline: 0, children: ['n0'] },
        ],
      },
    }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 1000, rows_out: 1000, bytes_in: 64000, bytes_out: 48000 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n1', kind: 'Sort', rows_in: 1000, rows_out: 0, bytes_in: 48000, bytes_out: 0 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: null, mem_bytes: 100_000_000, disk_bytes: 0, s3_bytes_read: 50_000_000, cpu_busy: 0.8 }),

    JSON.stringify({ t_ms: 100, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 2000, rows_out: 2000, bytes_in: 128000, bytes_out: 96000 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: 'n1', kind: 'Sort', rows_in: 2000, rows_out: 0, bytes_in: 96000, bytes_out: 0 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: null, mem_bytes: 140_000_000, disk_bytes: 20_000_000, s3_bytes_read: 90_000_000, prefetch_bytes: 16_000_000, cpu_busy: 0.9 }),

    JSON.stringify({ t_ms: 200, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 3000, rows_out: 3000, bytes_in: 192000, bytes_out: 144000 }),
    JSON.stringify({ t_ms: 200, worker: 'w0', op: 'n1', kind: 'Sort', rows_in: 3000, rows_out: 0, bytes_in: 144000, bytes_out: 0 }),
    JSON.stringify({ t_ms: 200, worker: 'w0', op: null, mem_bytes: 160_000_000, disk_bytes: 40_000_000, s3_bytes_read: 130_000_000, cpu_busy: 0.95 }),

    // GAP from 200ms to 600ms (dt = 400ms > 150ms)
    JSON.stringify({ t_ms: 600, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 7000, rows_out: 7000, bytes_in: 448000, bytes_out: 336000 }),
    JSON.stringify({ t_ms: 600, worker: 'w0', op: 'n1', kind: 'Sort', rows_in: 7000, rows_out: 7000, bytes_in: 336000, bytes_out: 336000 }),
    JSON.stringify({ t_ms: 600, worker: 'w0', op: null, mem_bytes: 110_000_000, disk_bytes: 10_000_000, s3_bytes_read: 250_000_000, cpu_busy: 0.6 }),

    JSON.stringify({ t_ms: 700, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 8000, rows_out: 8000, bytes_in: 512000, bytes_out: 384000 }),
    JSON.stringify({ t_ms: 700, worker: 'w0', op: 'n1', kind: 'Sort', rows_in: 8000, rows_out: 8000, bytes_in: 384000, bytes_out: 384000 }),
    JSON.stringify({ t_ms: 700, worker: 'w0', op: null, mem_bytes: 80_000_000, disk_bytes: 0, s3_bytes_read: 270_000_000, cpu_busy: 0.4 }),
  ]

  const trace = parseFlowJsonl(lines.join('\n'))
  assert.equal(trace.header.synthetic, false, 'real trace must not be flagged synthetic')
  assert.ok(trace.maxDiskBytes > 0, 'disk spill activity detected for conditional KPI')
  assert.ok(trace.maxS3Bytes > 0, 'S3 read activity detected for conditional KPI')
  assert.equal(trace.globalGaps.length, 1)
  assert.deepEqual(trace.globalGaps[0], { startMs: 200, endMs: 600, durationMs: 400 })
  assert.equal(trace.workerGaps.w0.length, 1)

  // Verify rate at t=100ms is computed cleanly
  const opSeries = trace.operatorSeries.n0.w0
  assert.equal(opSeries[1].bytes_out_per_s, 480_000)
  assert.equal(opSeries[1].rows_out_per_s, 10_000)

  // Verify rate at t=600ms (immediately after gap) is NULL (never interpolated!)
  assert.equal(opSeries[3].t_ms, 600)
  assert.equal(opSeries[3].after_gap, true)
  assert.equal(opSeries[3].bytes_out_per_s, null)
  assert.equal(opSeries[3].rows_out_per_s, null)
  // Raw cumulative counter still intact
  assert.equal(opSeries[3].rows_out, 7000)
  assert.equal(opSeries[3].bytes_out, 336000)

  // Verify rate resumes cleanly at t=700ms
  assert.equal(opSeries[4].t_ms, 700)
  assert.equal(opSeries[4].after_gap, false)
  assert.equal(opSeries[4].bytes_out_per_s, 480_000)

  // Verify worker S3 delta & rate across gap
  const wSeries = trace.workerSeries.w0
  assert.equal(wSeries[1].s3_interval_bytes, 40_000_000)
  assert.equal(wSeries[1].s3_bytes_per_s, 400_000_000)
  assert.equal(wSeries[1].prefetch_bytes, 16_000_000, 'optional prefetch_bytes preserved on worker point')
  assert.equal(trace.frames[1].total_prefetch_bytes, 16_000_000, 'optional prefetch_bytes aggregated on frame')
  assert.equal(wSeries[0].prefetch_bytes, undefined, 'absent prefetch_bytes stays undefined')
  assert.equal(wSeries[3].after_gap, true)
  assert.equal(wSeries[3].s3_bytes_per_s, null)
  assert.equal(wSeries[3].s3_bytes_read, 250_000_000, 'raw s3_bytes_read preserved')
  assert.equal(wSeries[4].s3_interval_bytes, 20_000_000)
  assert.equal(wSeries[4].s3_bytes_per_s, 200_000_000)

  // Cursor inside gap detects gap explicitly
  const midGap = resolveTimeCursor(trace, 400)
  assert.equal(midGap.inGlobalGap, true)
  assert.equal(midGap.gap?.startMs, 200)
  assert.equal(midGap.gap?.endMs, 600)
}

function testOmittedSyntheticFlag() {
  const text = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        query: 'prod-q1',
        sample_ms: 100,
        workers: ['w0'],
        plan: [{ id: 'n0', kind: 'ParquetScan', table: 't', pipeline: 0, children: [] }],
      },
    }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 10, rows_out: 10, bytes_in: 100, bytes_out: 100 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: null, mem_bytes: 1024, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: 0.2 }),
  ].join('\n')
  const trace = parseFlowJsonl(text)
  assert.equal(trace.header.synthetic, false, 'omitted synthetic defaults to false')
}

function testBushyAndDiamondLayout() {
  const bushyPlan = [
    { id: 'n0', kind: 'ParquetScan', table: 'a', pipeline: 0, children: [] },
    { id: 'n1', kind: 'ParquetScan', table: 'b', pipeline: 1, children: [] },
    { id: 'n2', kind: 'HashJoin(ab)', pipeline: 0, children: ['n0', 'n1'] },
    { id: 'n3', kind: 'ParquetScan', table: 'c', pipeline: 2, children: [] },
    { id: 'n4', kind: 'ParquetScan', table: 'd', pipeline: 3, children: [] },
    { id: 'n5', kind: 'HashJoin(cd)', pipeline: 2, children: ['n3', 'n4'] },
    { id: 'n6', kind: 'HashJoin(abcd)', pipeline: 0, children: ['n2', 'n5'] },
    { id: 'n7', kind: 'Sort', pipeline: 4, children: ['n6'] },
  ]
  const layout = layoutOperatorDag(bushyPlan)
  assert.equal(layout.nodes.length, 8)
  assert.deepEqual(findOverlappingNodes(layout, 12), [])
}

function testFormattersAndHelpers() {
  // Real Unicode minus U+2212
  assert.equal(formatSignedNumber(-100), '\u2212100')
  assert.equal(formatExactInt(-12345), '\u221212,345')
  assert.equal(formatTimeMs(-100), '\u2212100 ms')
  assert.equal(formatTimeMs(1200), '1,200 ms')
  assert.equal(formatBytes(0), '0 B')
  assert.equal(formatBytes(1500), '1.5 KB')
  assert.equal(formatBytes(219_944_981), '220 MB')
  assert.equal(formatBytes(2_850_000_000), '2.85 GB')
  assert.equal(formatByteRate(null), '—')
  assert.equal(formatByteRate(0), '0 B/s')
  assert.equal(formatByteRate(161_400_000), '161 MB/s')
  assert.equal(formatCompactRows(151_215_711), '151M')
  assert.equal(formatRowRate(59_420_000), '59.4M rows/s')
  assert.equal(formatRowRate(null), '—')
  assert.equal(formatPercent(0.376, 1), '37.6%')

  assert.deepEqual(splitOperatorLabel('HashAggregate(partial)'), { title: 'HashAgg', subtitle: 'partial' })
  assert.deepEqual(splitOperatorLabel('HashJoin(partsupp)'), { title: 'HashJoin', subtitle: 'partsupp' })
  assert.deepEqual(splitOperatorLabel('ParquetScan', 'lineitem'), { title: 'ParquetScan', subtitle: 'lineitem' })
  assert.equal(formatOperatorLabel('ParquetScan', 'lineitem'), 'ParquetScan(lineitem)')
  assert.equal(formatOperatorLabel('HashAggregate'), 'HashAgg')
  assert.equal(formatOperatorLabel('HashJoin(lineitem)'), 'HashJoin(lineitem)')
  assert.equal(formatOperatorLabel('HashJoin(orders)'), 'HashJoin(orders)')

  assert.equal(computeEdgeStrokeWidth(0, 0, 1e9, 1e6), 1.5)
  assert.equal(computeEdgeStrokeWidth(null, null, 1e9, 1e6), 1.5)
  assert.ok(computeEdgeStrokeWidth(1e9, 1e6, 1e9, 1e6) > computeEdgeStrokeWidth(1e8, 1e5, 1e9, 1e6))
  // Global fixed edge width scale on Q9 (max 5.92 GB/s): strictly invariant to other edges
  // and well-separated across 52.3 MB/s, 464 MB/s, 1.11 GB/s, and 5.92 GB/s.
  const wLow = computeEdgeStrokeWidth(52.3e6, 1e5, 5.92e9, 1e7)
  const wLowRepeat = computeEdgeStrokeWidth(52.3e6, 1e5, 5.92e9, 1e7)
  const wMid = computeEdgeStrokeWidth(464e6, 1e6, 5.92e9, 1e7)
  const wProbe = computeEdgeStrokeWidth(1.11e9, 2e6, 5.92e9, 1e7)
  const wPeak = computeEdgeStrokeWidth(5.92e9, 1e7, 5.92e9, 1e7)
  assert.equal(wLow, wLowRepeat, 'global edge width is purely deterministic and independent of unrelated edges')
  assert.ok(wLow >= 3.0 && wLow <= 4.5, `52.3 MB/s width (${wLow}) sits cleanly around ~3.5–4px`)
  assert.ok(wMid >= 7.0 && wMid <= 9.0, `464 MB/s width (${wMid}) sits clearly in mid-range (~8px)`)
  assert.ok(wProbe >= 9.0 && wProbe <= 11.5, `1.11 GB/s probe width (${wProbe}) is boldly thicker than 464 MB/s`)
  assert.equal(wPeak, 13.5, 'global max hits 13.5px ceiling')
  assert.ok(wLow < wMid && wMid < wProbe && wProbe < wPeak, 'global edge width is strictly monotonic')
}

function testFrameInterpolation() {
  // 1. Single-frame trace
  const singleText = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        query: 'single-frame',
        sample_ms: 100,
        workers: ['w0'],
        plan: [{ id: 'n0', kind: 'ParquetScan', table: 't', pipeline: 0, children: [] }],
      },
    }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 10, rows_out: 10, bytes_in: 100, bytes_out: 100 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: null, mem_bytes: 2048, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: 0.5 }),
  ].join('\n')
  const singleTrace = parseFlowJsonl(singleText)
  const singleMid = interpolateFrame(singleTrace, 50)
  assert.ok(singleMid !== null)
  assert.equal(singleMid.t_ms, 0)
  assert.equal(singleMid.index, 0)
  assert.equal(singleMid.nextIndex, 0)
  assert.equal(singleMid.alpha, 0)
  assert.equal(singleMid.total_mem_bytes, 2048)
  assert.equal(singleMid.operators.n0.rows_out, 10)

  // Empty trace returns null
  const emptyTrace = { ...singleTrace, frames: [], timestamps: [] }
  assert.equal(interpolateFrame(emptyTrace, 0), null)

  // 2. Real SF100 Q9 boundary, exact timestamp, and midpoint interpolation
  const q9Text = readFileSync(path.join(samplesDir, 'q9.real.jsonl'), 'utf8')
  const q9 = parseFlowJsonl(q9Text)

  // Out-of-range clamping
  const beforeStart = interpolateFrame(q9, -250)
  assert.ok(beforeStart !== null)
  assert.equal(beforeStart.t_ms, q9.minT)
  assert.equal(beforeStart.index, 0)
  assert.equal(beforeStart.alpha, 0)

  const afterEnd = interpolateFrame(q9, q9.maxT + 500)
  assert.ok(afterEnd !== null)
  assert.equal(afterEnd.t_ms, q9.maxT)
  assert.equal(afterEnd.index, q9.frames.length - 1)
  assert.equal(afterEnd.alpha, 0)

  const nanFrame = interpolateFrame(q9, Number.NaN)
  assert.ok(nanFrame !== null)
  assert.equal(nanFrame.t_ms, q9.minT)

  // Exact timestamp matches discrete frame
  const idx = q9.timestamps.indexOf(4059)
  assert.ok(idx > 0 && idx < q9.frames.length - 1, '4059ms exists in real 20ms Q9 trace')
  const fA = q9.frames[idx]
  const fB = q9.frames[idx + 1]
  const exact = interpolateFrame(q9, fA.t_ms)
  assert.ok(exact !== null)
  assert.equal(exact.alpha, 0)
  assert.equal(exact.total_mem_bytes, fA.total_mem_bytes)
  assert.equal(exact.operators.n9.bytes_out_per_s, fA.operators.n9.bytes_out_per_s)
  assert.equal(exact.operators.n9.activity, 1)

  // Midpoint interpolation (alpha = 0.5)
  const midT = (fA.t_ms + fB.t_ms) / 2
  const mid = interpolateFrame(q9, midT)
  assert.ok(mid !== null)
  assert.equal(mid.inGlobalGap, false)
  assert.equal(mid.index, idx)
  assert.equal(mid.nextIndex, idx + 1)
  assert.ok(Math.abs(mid.alpha - 0.5) < 1e-9)
  assert.ok(
    Array.isArray(mid.workers.w0?.sample?.threads) && mid.workers.w0.sample.threads.length === 17,
    'interpolated worker sample preserves per-thread array',
  )

  // Verify operator counters, rates, progress, KPI memory, CPU, peak edge
  const expBytesOutRate = ((fA.operators.n9.bytes_out_per_s ?? 0) + (fB.operators.n9.bytes_out_per_s ?? 0)) / 2
  const expRowsOutRate = ((fA.operators.n9.rows_out_per_s ?? 0) + (fB.operators.n9.rows_out_per_s ?? 0)) / 2
  const expRowsOut = (fA.operators.n9.rows_out + fB.operators.n9.rows_out) / 2
  const expProgress = (fA.operators.n9.progress + fB.operators.n9.progress) / 2
  assert.ok(Math.abs((mid.operators.n9.bytes_out_per_s ?? 0) - expBytesOutRate) < 1e-6)
  assert.ok(Math.abs((mid.operators.n9.rows_out_per_s ?? 0) - expRowsOutRate) < 1e-6)
  assert.ok(Math.abs(mid.operators.n9.rows_out - expRowsOut) < 1e-6)
  assert.ok(Math.abs(mid.operators.n9.progress - expProgress) < 1e-9)
  assert.ok(Math.abs(mid.total_mem_bytes - (fA.total_mem_bytes + fB.total_mem_bytes) / 2) < 1e-6)
  assert.ok(Math.abs(mid.mean_cpu_busy - (fA.mean_cpu_busy + fB.mean_cpu_busy) / 2) < 1e-9)
  assert.ok(Math.abs(mid.peak_edge_bytes_per_s - expBytesOutRate) < 1e-6)
  assert.equal(mid.peak_edge_from, 'n9')
  assert.equal(mid.peak_edge_to, 'n10')

  // 3. Smooth activity fade-in/out & gap non-interpolation
  const fadeAndGapLines = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        synthetic: false,
        query: 'fade-and-gap',
        sample_ms: 100,
        workers: ['w0'],
        plan: [
          { id: 'n0', kind: 'ParquetScan', table: 't', pipeline: 0, children: [] },
          { id: 'n1', kind: 'Project', pipeline: 0, children: ['n0'] },
        ],
      },
    }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 0, rows_out: 0, bytes_in: 0, bytes_out: 0 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n1', kind: 'Project', rows_in: 0, rows_out: 0, bytes_in: 0, bytes_out: 0 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: null, mem_bytes: 1000, disk_bytes: 100, s3_bytes_read: 0, cpu_busy: 0.2 }),

    JSON.stringify({ t_ms: 100, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 100, rows_out: 100, bytes_in: 1000, bytes_out: 1000 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: 'n1', kind: 'Project', rows_in: 100, rows_out: 100, bytes_in: 1000, bytes_out: 800 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: null, mem_bytes: 3000, disk_bytes: 500, s3_bytes_read: 400, cpu_busy: 0.8 }),

    JSON.stringify({ t_ms: 200, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 100, rows_out: 100, bytes_in: 1000, bytes_out: 1000 }),
    JSON.stringify({ t_ms: 200, worker: 'w0', op: 'n1', kind: 'Project', rows_in: 100, rows_out: 100, bytes_in: 1000, bytes_out: 800 }),
    JSON.stringify({ t_ms: 200, worker: 'w0', op: null, mem_bytes: 2000, disk_bytes: 300, s3_bytes_read: 400, cpu_busy: 0.4 }),

    // Global gap 200 -> 600
    JSON.stringify({ t_ms: 600, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 200, rows_out: 200, bytes_in: 2000, bytes_out: 2000 }),
    JSON.stringify({ t_ms: 600, worker: 'w0', op: 'n1', kind: 'Project', rows_in: 200, rows_out: 200, bytes_in: 2000, bytes_out: 1600 }),
    JSON.stringify({ t_ms: 600, worker: 'w0', op: null, mem_bytes: 1500, disk_bytes: 0, s3_bytes_read: 800, cpu_busy: 0.5 }),
  ]
  const fgTrace = parseFlowJsonl(fadeAndGapLines.join('\n'))

  // Fade-in between t=0 (idle) and t=100 (active): activity = 0.25 at t=25ms
  const fadeIn = interpolateFrame(fgTrace, 25)
  assert.ok(fadeIn !== null)
  assert.ok(Math.abs(fadeIn.operators.n0.activity - 0.25) < 1e-9)
  assert.ok(Math.abs((fadeIn.operators.n0.bytes_out_per_s ?? 0) - 2500) < 1e-6)
  assert.ok(Math.abs(fadeIn.total_mem_bytes - 1500) < 1e-6)
  assert.ok(Math.abs(fadeIn.total_disk_bytes - 200) < 1e-6)
  assert.ok(Math.abs(fadeIn.mean_cpu_busy - 0.35) < 1e-9)

  // Fade-out between t=100 (active) and t=200 (idle): activity = 0.5 at t=150ms
  const fadeOut = interpolateFrame(fgTrace, 150)
  assert.ok(fadeOut !== null)
  assert.ok(Math.abs(fadeOut.operators.n0.activity - 0.5) < 1e-9)
  assert.ok(Math.abs((fadeOut.operators.n0.bytes_out_per_s ?? 0) - 5000) < 1e-6)

  // Inside gap [200, 600]: never interpolates!
  const insideGap = interpolateFrame(fgTrace, 400)
  assert.ok(insideGap !== null)
  assert.equal(insideGap.inGlobalGap, true)
  assert.equal(insideGap.alpha, 0)
  assert.equal(insideGap.operators.n0.activity, 0)

  // 4. Rate-proportional edge flow speed
  assert.equal(computeEdgeFlowSpeed(0, 0, 5.92e9, 1e7), 0)
  assert.equal(computeEdgeFlowSpeed(null, null, 5.92e9, 1e7), 0)
  assert.equal(computeEdgeFlowSpeed(-100, -10, 5.92e9, 1e7), 0)
  const sLow = computeEdgeFlowSpeed(52.3e6, 1e5, 5.92e9, 1e7)
  const sMid = computeEdgeFlowSpeed(464e6, 1e6, 5.92e9, 1e7)
  const sHigh = computeEdgeFlowSpeed(1.11e9, 2e6, 5.92e9, 1e7)
  const sMax = computeEdgeFlowSpeed(5.92e9, 1e7, 5.92e9, 1e7)
  assert.ok(sLow > 0 && sLow < sMid && sMid < sHigh && sHigh < sMax, 'edge flow speed scales strictly monotonically with bytes_out_per_s')
  assert.ok(sMax / 60 < FLOW_DASH_PERIOD / 2, 'max dash step per 60fps frame stays below Nyquist aliasing limit')
  assert.ok(computeEdgeFlowSpeed(null, 5e5, 5.92e9, 1e7) > 0, 'falls back to rows/s when byte rate is null')
}

function testSmoothingAndBurstDecayTail() {
  // 1. Temporal smoothing dampens noisy 20ms tick wobble on Q9 probe spine
  const q9Text = readFileSync(path.join(samplesDir, 'q9.real.jsonl'), 'utf8')
  const q9 = parseFlowJsonl(q9Text)

  const probeIndices = []
  for (let i = 0; i < q9.frames.length; i++) {
    if (q9.timestamps[i] >= 3875 && q9.timestamps[i] <= 4486) {
      probeIndices.push(i)
    }
  }
  let rawJitterSum = 0
  let smoothJitterSum = 0
  for (let k = 1; k < probeIndices.length; k++) {
    const iPrev = probeIndices[k - 1]
    const iCur = probeIndices[k]
    const rPrev = q9.frames[iPrev].operators.n9.bytes_out_per_s ?? 0
    const rCur = q9.frames[iCur].operators.n9.bytes_out_per_s ?? 0
    rawJitterSum += Math.abs(rCur - rPrev)

    const sPrev = computeSmoothedOperatorVisuals(q9, q9.timestamps[iPrev]).n9.bytesOutPerS ?? 0
    const sCur = computeSmoothedOperatorVisuals(q9, q9.timestamps[iCur]).n9.bytesOutPerS ?? 0
    smoothJitterSum += Math.abs(sCur - sPrev)
  }
  assert.ok(
    smoothJitterSum < rawJitterSum * 0.45,
    `Gaussian smoothing cuts probe tick wobble by >55% (raw=${Math.round(rawJitterSum / 1e6)}M vs smooth=${Math.round(smoothJitterSum / 1e6)}M)`,
  )

  // 2. 500ms persistence decay tail keeps brief Q9 bursts (supplier n3 active only at t=121ms) visible
  const atStart = computeSmoothedOperatorVisuals(q9, 0).n3
  assert.equal(atStart.active, false, 'n3 starts cleanly idle at t=0')
  const atBurst = computeSmoothedOperatorVisuals(q9, 121).n3
  assert.equal(atBurst.active, true, 'n3 is active during burst at t=121ms')
  assert.ok(atBurst.activity >= 0.8, 'n3 burst has strong visual opacity')
  const atTail200 = computeSmoothedOperatorVisuals(q9, 321).n3
  const atTail350 = computeSmoothedOperatorVisuals(q9, 471).n3
  const atAfterDecay = computeSmoothedOperatorVisuals(q9, 121 + BURST_DECAY_MS + 100).n3
  assert.equal(atTail200.active, true, 'n3 remains visible 200ms after burst drops to 0')
  assert.equal(atTail350.active, true, 'n3 remains visible 350ms after burst drops to 0')
  assert.ok(
    atBurst.activity > atTail200.activity && atTail200.activity > atTail350.activity,
    'burst decay tail fades monotonically over 500ms',
  )
  assert.equal(atAfterDecay.active, false, 'n3 decays cleanly back to idle after 500ms tail')

  // 3. Global fixed edge width invariance: unrelated edge changes never shift another edge's width
  const baseWidthN6 = computeEdgeStrokeWidth(
    computeSmoothedOperatorVisuals(q9, 4059).n6.bytesOutPerS,
    null,
    q9.maxEdgeBytesPerS,
    q9.maxEdgeRowsPerS,
  )
  const alteredTrace = structuredClone(q9)
  alteredTrace.frames.forEach((f) => {
    if (f.operators.n9 && f.operators.n9.bytes_out_per_s !== null) {
      f.operators.n9.bytes_out_per_s *= 0.25
    }
  })
  const afterOtherEdgeDropWidthN6 = computeEdgeStrokeWidth(
    computeSmoothedOperatorVisuals(alteredTrace, 4059).n6.bytesOutPerS,
    null,
    alteredTrace.maxEdgeBytesPerS,
    alteredTrace.maxEdgeRowsPerS,
  )
  assert.equal(
    baseWidthN6,
    afterOtherEdgeDropWidthN6,
    'changing unrelated edge n9 must never change n6 stroke width',
  )

  // 4. Smoothing & decay tail never bleed across a global missing-sample gap
  const gapLines = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        synthetic: false,
        query: 'gap-smooth-check',
        sample_ms: 100,
        workers: ['w0'],
        plan: [{ id: 'n0', kind: 'ParquetScan', table: 't', pipeline: 0, children: [] }],
      },
    }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 0, rows_out: 0, bytes_in: 0, bytes_out: 0 }),
    JSON.stringify({ t_ms: 0, worker: 'w0', op: null, mem_bytes: 1000, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: 0.5 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 1000, rows_out: 1000, bytes_in: 100000, bytes_out: 100000 }),
    JSON.stringify({ t_ms: 100, worker: 'w0', op: null, mem_bytes: 1000, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: 0.9 }),
    // Global gap 100 -> 500
    JSON.stringify({ t_ms: 500, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: 1000, rows_out: 1000, bytes_in: 100000, bytes_out: 100000 }),
    JSON.stringify({ t_ms: 500, worker: 'w0', op: null, mem_bytes: 1000, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: 0.1 }),
  ]
  const gapTrace = parseFlowJsonl(gapLines.join('\n'))
  assert.equal(computeSmoothedOperatorVisuals(gapTrace, 300).n0.active, false, 'inside global gap stays inactive')
  assert.equal(computeSmoothedOperatorVisuals(gapTrace, 500).n0.active, false, 'decay tail does not leak across global gap')
}

function testSmartPacingAndPhases() {
  // 1. Q9 (after #251, 20ms): Build (0–3.8s) · Probe surge (3.8–4.5s)
  const q9AfterText = readFileSync(path.join(samplesDir, 'q9.real.jsonl'), 'utf8')
  const q9After = parseFlowJsonl(q9AfterText)
  const afterSched = computeSmartPacingSchedule(q9After)

  assert.equal(afterSched.realDurationMs, q9After.durationMs)
  assert.ok(
    afterSched.virtualDurationMs >= 4000 && afterSched.virtualDurationMs <= 6500,
    `Q9 after251 virtual duration (${(afterSched.virtualDurationMs / 1000).toFixed(2)}s) stays crisp`,
  )
  assert.ok(afterSched.slowMoBands.length >= 3, 'Q9 after251 highlights initial bursts, orders burst, and probe surge')

  assert.equal(getPacingAtTime(afterSched, 80).regime, 'slowmo', 'initial part/nation/supplier burst plays in 0.35x slow-mo')
  assert.equal(getPacingAtTime(afterSched, 80).speed, SMART_SLOWMO_SPEED)
  assert.equal(getPacingAtTime(afterSched, 3225).regime, 'slowmo', '10.7 GB/s orders burst plays in slow-mo')
  assert.equal(getPacingAtTime(afterSched, 4059).regime, 'slowmo', '6-edge probe surge plays in slow-mo')
  assert.equal(getPacingAtTime(afterSched, 1500).regime, 'cruise', 'long monotonous lineitem scan cruises smoothly')

  const afterPhases = detectQueryPhases(q9After)
  assert.deepEqual(
    afterPhases.map((p) => p.kind),
    ['build', 'probe'],
    'Q9 after251 has no stall phase: Build + Probe surge',
  )
  assert.equal(formatPhaseRangeSec(afterPhases[0].startMs, afterPhases[0].endMs), '0\u20133.8s')
  assert.equal(formatPhaseRangeSec(afterPhases[1].startMs, afterPhases[1].endMs), '3.8\u20134.5s')

  // 2. Q9 (before #251, 20ms): single-thread stall (3.8–5.2s) MUST play at 1.0x normal speed (NEVER fast-forward!)
  const q9BeforeText = readFileSync(path.join(samplesDir, 'q9-before251.real.jsonl'), 'utf8')
  const q9Before = parseFlowJsonl(q9BeforeText)
  const beforeSched = computeSmartPacingSchedule(q9Before)

  assert.equal(beforeSched.realDurationMs, q9Before.durationMs)
  assert.ok(
    beforeSched.virtualDurationMs >= 5500 && beforeSched.virtualDurationMs <= 8000,
    `Q9 before251 virtual duration (${(beforeSched.virtualDurationMs / 1000).toFixed(2)}s) preserves real stall feel`,
  )
  assert.ok(beforeSched.slowMoBands.length >= 3, 'Q9 before251 highlights initial bursts, orders burst, and probe surge')

  for (const stallT of [3851, 4100, 4500, 5000, 5200]) {
    const pac = getPacingAtTime(beforeSched, stallT)
    assert.equal(pac.regime, 'normal', `before251 stall at ${stallT}ms must stay in normal regime (got ${pac.regime})`)
    assert.equal(pac.speed, SMART_NORMAL_SPEED, `before251 stall at ${stallT}ms must play at 1.0x (got ${pac.speed}x)`)
  }
  assert.equal(getPacingAtTime(beforeSched, 5400).regime, 'slowmo', 'before251 probe surge plays in 0.35x slow-mo')

  // Phase chapters on before251: Build (0–3.8s) · Single-thread agg (3.8–5.2s) · Probe surge (5.2–5.9s)
  const beforePhases = detectQueryPhases(q9Before)
  assert.deepEqual(
    beforePhases.map((p) => p.kind),
    ['build', 'stall', 'probe'],
    'Q9 before251 detects Build, Single-thread agg stall, and Probe surge chapters',
  )
  assert.equal(beforePhases[1].labelEn, 'Single-thread agg')
  assert.equal(beforePhases[1].labelZh, '单线程聚合')
  assert.equal(formatPhaseRangeSec(beforePhases[0].startMs, beforePhases[0].endMs), '0\u20133.8s')
  assert.equal(formatPhaseRangeSec(beforePhases[1].startMs, beforePhases[1].endMs), '3.8\u20135.2s')
  assert.equal(formatPhaseRangeSec(beforePhases[2].startMs, beforePhases[2].endMs), '5.2\u20135.9s')
  assert.equal(getPacingAtTime(beforeSched, beforePhases[1].jumpMs).speed, SMART_NORMAL_SPEED)
  assert.ok(beforePhases[2].jumpMs >= 5250 && beforePhases[2].jumpMs <= 5300, 'Probe surge jump lands on active probe start')

  // Composable with baseSpeed & Real-time toggle + piecewise slow-mo boundary deceleration
  const stepSmart1x = advanceSmartPlayhead(beforeSched, 1500, 100, 1, true) - 1500
  const stepSmart2x = advanceSmartPlayhead(beforeSched, 1500, 100, 2, true) - 1500
  const stepReal1x = advanceSmartPlayhead(beforeSched, 1500, 100, 1, false) - 1500
  assert.ok(Math.abs(stepReal1x - 100) < 1e-6, 'Real-time mode advances strictly 1:1 with wall clock')
  assert.ok(stepSmart1x >= 200, 'Smart mode cruises steady single-edge scan at >= 2.0x')
  assert.ok(Math.abs(stepSmart2x - stepSmart1x * 2) < 1e-6, 'Smart pacing composes linearly with 2x base speed')

  // Inside stall, Smart 1x advances strictly 1:1 with wall clock (never fast-forwards!)
  const stallStep = advanceSmartPlayhead(beforeSched, 4200, 100, 1, true) - 4200
  assert.ok(Math.abs(stallStep - 100) < 1e-6, 'Smart 1x advances single-thread stall strictly at 1.0x')

  // Piecewise integration decelerates cleanly right at slow-mo boundary (5236ms)
  const beforeProbe = 5216
  const afterCross = advanceSmartPlayhead(beforeSched, beforeProbe, 100, 1, true)
  // 20ms at 1.0x -> hits 5236ms, remaining 80ms at 0.35x -> +28ms => 5264ms
  assert.ok(afterCross > 5255 && afterCross < 5275, `piecewise step (${afterCross.toFixed(1)}ms) decelerates right at slow-mo boundary`)

  // 3. True zero-CPU idle flatline still fast-forwards at >= 2.5x
  const idleLines = [
    JSON.stringify({
      header: {
        format: 'goose-flow-v0',
        synthetic: false,
        query: 'true-idle-flatline',
        sample_ms: 100,
        workers: ['w0'],
        plan: [
          { id: 'n0', kind: 'ParquetScan', table: 'a', pipeline: 0, children: [] },
          { id: 'n1', kind: 'HashJoin', pipeline: 1, children: ['n0'] },
        ],
      },
    }),
  ]
  for (let t = 0; t <= 2000; t += 100) {
    const n0b = t <= 300 ? t * 1000 : 300_000
    const n1b = t >= 1600 ? (t - 1500) * 1000 : 0
    const cpu = t > 300 && t < 1600 ? 0.0 : 0.8
    idleLines.push(JSON.stringify({ t_ms: t, worker: 'w0', op: 'n0', kind: 'ParquetScan', rows_in: n0b, rows_out: n0b, bytes_in: n0b, bytes_out: n0b }))
    idleLines.push(JSON.stringify({ t_ms: t, worker: 'w0', op: 'n1', kind: 'HashJoin', rows_in: n0b, rows_out: n1b, bytes_in: n0b, bytes_out: n1b }))
    idleLines.push(JSON.stringify({ t_ms: t, worker: 'w0', op: null, mem_bytes: 1_000_000, disk_bytes: 0, s3_bytes_read: 0, cpu_busy: cpu }))
  }
  const idleTrace = parseFlowJsonl(idleLines.join('\n'))
  const idleSched = computeSmartPacingSchedule(idleTrace)
  const pIdle = getPacingAtTime(idleSched, 900)
  assert.equal(pIdle.regime, 'fastfwd', 'true 0%-CPU idle stretch still fast-forwards')
  assert.ok(pIdle.speed >= 2.5)

  // 4. Verify Q1 smart pacing & phase detection
  const q1Text = readFileSync(path.join(samplesDir, 'q1.real.jsonl'), 'utf8')
  const q1 = parseFlowJsonl(q1Text)
  const q1Sched = computeSmartPacingSchedule(q1)
  assert.ok(q1Sched.slowMoBands.length >= 1, 'Q1 highlights startup ramp in slow-mo')
  assert.ok(q1Sched.virtualDurationMs >= 2200 && q1Sched.virtualDurationMs <= 2500, 'Q1 virtual duration stays crisp')
  assert.ok(detectQueryPhases(q1).length >= 2, 'Q1 auto-detects clickable execution phases')
}

function testThreadHeatMatrixAndOperatorHeat() {
  // 1. Numeric sorting: main first, then goose-worker-0..15 numerically (never lexicographic!)
  const shuffled = [
    'goose-worker-10',
    'goose-worker-2',
    'goose-worker-15',
    'goose-worker-1',
    'main',
    'goose-worker-0',
    'goose-worker-11',
    'goose-worker-9',
    'goose-worker-14',
    'goose-worker-3',
  ]
  const sorted = sortThreadIds(shuffled)
  assert.deepEqual(sorted, [
    'main',
    'goose-worker-0',
    'goose-worker-1',
    'goose-worker-2',
    'goose-worker-3',
    'goose-worker-9',
    'goose-worker-10',
    'goose-worker-11',
    'goose-worker-14',
    'goose-worker-15',
  ])
  assert.ok(compareThreadIds('main', 'goose-worker-0') < 0, 'main always precedes worker-0')
  assert.ok(compareThreadIds('goose-worker-2', 'goose-worker-10') < 0, 'numeric sort puts worker-2 before worker-10')
  assert.equal(formatThreadShortLabel('main'), 'main')
  assert.equal(formatThreadShortLabel('goose-worker-0'), 'w0')
  assert.equal(formatThreadShortLabel('goose-worker-15'), 'w15')

  // 2. The 20 ms Q1 recording includes a runtime thread and 16 scan workers.
  const q1Text = readFileSync(path.join(samplesDir, 'q1.real.jsonl'), 'utf8')
  const q1 = parseFlowJsonl(q1Text)
  const q1Mat = buildThreadHeatMatrix(q1)
  assert.ok(q1Mat !== null)
  assert.equal(q1Mat.mainRowCount, 0)
  assert.equal(q1Mat.workerThreadCount, 17)
  assert.equal(q1Mat.colCount, q1.frames.length)

  // Older captures omit per-thread samples.
  const legacy = q1Text.trim().split('\n').map((line) => {
    const row = JSON.parse(line)
    delete row.threads
    return JSON.stringify(row)
  }).join('\n')
  assert.equal(buildThreadHeatMatrix(parseFlowJsonl(legacy)), null, 'no heat matrix without threads[]')

  // 3. Q9 (before #251): single-thread stall around 4,400ms
  const q9Before = parseFlowJsonl(readFileSync(path.join(samplesDir, 'q9-before251.real.jsonl'), 'utf8'))
  const beforeMat = buildThreadHeatMatrix(q9Before)
  assert.ok(beforeMat !== null, 'Q9 before251 builds non-null heat matrix')
  assert.equal(beforeMat.rowCount, 17, '1 main + 16 worker rows')
  assert.equal(beforeMat.mainRowCount, 1)
  assert.equal(beforeMat.workerThreadCount, 16)
  assert.equal(beforeMat.colCount, q9Before.frames.length)
  assert.deepEqual(
    beforeMat.rows.map((r) => r.id),
    ['main', ...Array.from({ length: 16 }, (_, i) => `goose-worker-${i}`)],
    'before251 matrix rows are sorted main first then goose-worker-0..15 numerically',
  )
  assert.deepEqual(
    beforeMat.rows.map((r) => r.shortLabel),
    ['main', ...Array.from({ length: 16 }, (_, i) => `w${i}`)],
  )

  const stallAct = computeThreadActivityAtTime(beforeMat, 4400)
  assert.ok(stallAct.activeThreads <= 2 && stallAct.activeThreads >= 1, `stall active threads (${stallAct.activeThreads}) <= 2`)
  assert.equal(stallAct.activeMainThreads, 1, 'main thread is hot during before251 stall')
  assert.equal(stallAct.activeWorkerThreads, 0, 'worker pool is idle during before251 stall')
  assert.equal(stallAct.isSingleThreadStall, true, 'stall frame flagged as single-thread stall')

  const stallCol = stallAct.colIndex
  const mainCpu = beforeMat.cpuBusy[0 * beforeMat.colCount + stallCol]
  const mainOp = beforeMat.ops[0 * beforeMat.colCount + stallCol]
  assert.ok(mainCpu > 0.7, `main cpu_busy (${mainCpu.toFixed(2)}) > 0.7 during stall`)
  assert.ok(mainOp !== null && mainOp === 'n12', `main active op (${String(mainOp)}) is non-null n12 HashAgg`)
  let coldWorkers = 0
  for (let r = 1; r < beforeMat.rowCount; r++) {
    const wCpu = beforeMat.cpuBusy[r * beforeMat.colCount + stallCol]
    if (wCpu < 0.15) coldWorkers++
  }
  assert.ok(coldWorkers >= 15, `at least 15 workers cold (<0.15 CPU) during stall (got ${coldWorkers})`)

  // Operator card heat during before251 stall: n12 HashAgg is hot with 1t, all shares in [0, 1] and sum <= 1
  const stallOpHeat = computeOperatorThreadHeat(q9Before, beforeMat, 4400, { smooth: false })
  assert.equal(stallOpHeat.n12.threadCount, 1, 'HashAgg n12 shows 1 active thread during stall')
  assert.equal(stallOpHeat.n12.isSingleThreadHot, true, 'HashAgg n12 flagged as single-thread hot during stall')
  assert.ok(stallOpHeat.n12.visualHeat >= 0.5, 'HashAgg n12 has clearly visible card heat during stall')
  assert.ok(sampleOperatorCardHeatColors(stallOpHeat.n12, 'light') !== null)
  assert.ok(sampleOperatorCardHeatColors(stallOpHeat.n12, 'dark') !== null)
  let stallShareSum = 0
  for (const h of Object.values(stallOpHeat)) {
    assert.ok(h.share >= 0 && h.share <= 1, `share ${h.share} bounded in [0, 1]`)
    assert.ok(h.visualHeat >= 0 && h.visualHeat <= 1, `visualHeat ${h.visualHeat} bounded in [0, 1]`)
    stallShareSum += h.share
  }
  assert.ok(stallShareSum <= 1.0001, `sum of operator shares (${stallShareSum.toFixed(4)}) <= 1`)

  // 4. Q9 (after #251): parallel probe window around 4,060ms
  const q9After = parseFlowJsonl(readFileSync(path.join(samplesDir, 'q9.real.jsonl'), 'utf8'))
  const afterMat = buildThreadHeatMatrix(q9After)
  assert.ok(afterMat !== null, 'Q9 after251 builds non-null heat matrix')
  assert.equal(afterMat.rowCount, 17)
  assert.equal(afterMat.colCount, q9After.frames.length)

  const probeAct = computeThreadActivityAtTime(afterMat, 4060)
  assert.ok(
    probeAct.activeWorkerThreads >= 12,
    `Q9 after251 probe at ~4060ms has >= 12 active workers (got ${probeAct.activeWorkerThreads})`,
  )
  assert.equal(probeAct.isSingleThreadStall, false)

  for (const smooth of [false, true]) {
    const probeOpHeat = computeOperatorThreadHeat(q9After, afterMat, 4060, { smooth })
    let sumShare = 0
    let sumThreads = 0
    for (const h of Object.values(probeOpHeat)) {
      assert.ok(h.share >= 0 && h.share <= 1, `probe share (${h.share}) bounded in [0, 1]`)
      assert.ok(h.visualHeat >= 0 && h.visualHeat <= 1, `probe visualHeat (${h.visualHeat}) bounded in [0, 1]`)
      sumShare += h.share
      sumThreads += h.threadCount
    }
    assert.ok(sumShare <= 1.0001 && sumShare > 0.5, `probe share sum (${sumShare.toFixed(3)}) sane (smooth=${smooth})`)
    assert.ok(sumThreads >= 12, `probe operators attribute >= 12 active threads (got ${sumThreads}, smooth=${smooth})`)
  }

  // 5. Color ramp & hit-test lookup sanity
  for (const mode of ['light', 'dark']) {
    const coldRgb = sampleThreadHeatRgb(0, mode)
    const hotRgb = sampleThreadHeatRgb(1, mode)
    const coldWarmth = coldRgb[0] - coldRgb[2]
    const hotWarmth = hotRgb[0] - hotRgb[2]
    assert.ok(hotWarmth > coldWarmth + 100, `${mode} ramp shifts strongly from cool to hot (${coldWarmth} -> ${hotWarmth})`)
    assert.ok(sampleThreadHeatColor(0.5, mode).startsWith('rgb('))
    assert.ok(buildHeatLegendGradient(mode).startsWith('linear-gradient(90deg,'))
  }

  const geom = computeHeatStripRowGeometry(beforeMat.rowCount, beforeMat.mainRowCount)
  assert.ok(geom.separatorY !== null && geom.totalHeight > 150)
  const stallFrac = (beforeMat.timestamps[stallCol] - beforeMat.minT) / beforeMat.durationMs
  const hitMain = hitTestThreadHeatMatrix(beforeMat, geom, stallFrac, geom.rowTops[0] + 4)
  assert.ok(hitMain !== null)
  assert.equal(hitMain.row.id, 'main')
  assert.equal(hitMain.op, 'n12')
  assert.ok(hitMain.cpuBusy > 0.7)

  const hitSep = hitTestThreadHeatMatrix(beforeMat, geom, stallFrac, geom.separatorY)
  assert.equal(hitSep, null, 'clicking inside separator gap returns null')

  const hitWorker7 = hitTestThreadHeatMatrix(beforeMat, geom, stallFrac, geom.rowTops[8] + 4)
  assert.ok(hitWorker7 !== null)
  assert.equal(hitWorker7.row.id, 'goose-worker-7')
  assert.equal(hitWorker7.op, null)
  assert.ok(hitWorker7.cpuBusy < 0.15)
}

testRealSampleQ1()
testRealSampleQ9()
testRealSampleQ9Before251()
testMockMultiWorkerQ1()
testMockMultiWorkerQ9()
testGapDetectionAndNoInterpolation()
testOmittedSyntheticFlag()
testBushyAndDiamondLayout()
testFormattersAndHelpers()
testFrameInterpolation()
testSmoothingAndBurstDecayTail()
testSmartPacingAndPhases()
testThreadHeatMatrixAndOperatorHeat()

console.log('test-flow-parser: OK (real SF100 Q1 & Q9, mock multi-worker Q1 & Q9, gaps/no-interpolation, interpolation & flow speed, global edge width, temporal smoothing + 500ms decay tail, smart pacing & phase chapters, thread heat matrix & operator card heat passed)')
