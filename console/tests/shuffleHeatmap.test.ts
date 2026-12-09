import assert from "node:assert/strict";
import test from "node:test";
import {
  buildShuffleMatrix,
  buildWorkerSummary,
  extractExchangeId,
  heatCellBg,
  summarizeShuffle,
} from "../src/lib/shuffleHeatmap.ts";
import type { ShuffleProfileDto } from "../src/types.ts";

const SAMPLE_SHUFFLE: ShuffleProfileDto = {
  edges: [
    {
      exchange: "1",
      sender: 0,
      receiver: 1,
      counters: {
        raw_bytes: 1_000_000,
        sent_wire_bytes: 500_000,
        sent_frames: 10,
        encode_cpu_ns: 2_000_000,
        pull_read_ns: 3_000_000,
      },
    },
    {
      exchange: "2",
      sender: 0,
      receiver: 1,
      counters: {
        raw_bytes: 3_000_000,
        sent_wire_bytes: 1_500_000,
        sent_frames: 30,
        encode_cpu_ns: 6_000_000,
        pull_read_ns: 9_000_000,
      },
    },
    {
      exchange: "2",
      sender: 2,
      receiver: null,
      counters: {
        raw_bytes: 400_000,
        encoded_bytes: 400_000,
        encoded_frames: 4,
        decode_cpu_ns: 1_000_000,
      },
    },
  ],
  omitted_edge_count: 56,
  omitted_counters: {
    raw_bytes: 16_000_000,
    sent_wire_bytes: 8_000_000,
    pull_read_ns: 40_000_000,
  },
  missing_workers: [],
  stages: [
    {
      stage: "2",
      truncated: false,
      buckets: {
        row_max_mean: 4.5,
        byte_max_mean: 11.43,
        rows: { n: 8, p50: 100, p90: 400, max: 450, approximate: false },
        bytes: { n: 8, p50: 1000, p90: 8000, max: 11430, approximate: false },
        largest_by_bytes: [
          [3, 450, 11430],
          [0, 120, 2000],
        ],
      },
    },
  ],
};

test("extractExchangeId parses ExchangeSourceExec and generic exchange node names", () => {
  assert.equal(extractExchangeId("ExchangeSourceExec (3)"), "3");
  assert.equal(extractExchangeId("ExchangeSourceExec (12) [Hash]"), "12");
  assert.equal(extractExchangeId("ShuffleExchangeExec (id=7, Hash)"), "7");
  assert.equal(extractExchangeId("HashJoinExec (Inner)"), null);
});

test("summarizeShuffle includes omitted_counters overflow totals and stage skew", () => {
  const s = summarizeShuffle(SAMPLE_SHUFFLE);
  assert.ok(s);
  assert.equal(s.visibleWireBytes, 500_000 + 1_500_000 + 400_000);
  assert.equal(s.omittedWireBytes, 8_000_000);
  assert.equal(s.totalWireBytes, 10_400_000);
  assert.equal(s.totalRawBytes, 20_400_000);
  assert.equal(s.omittedEdgeCount, 56);
  assert.deepEqual(s.exchanges, ["1", "2"]);
  assert.equal(s.byExchange.get("2")?.wireBytes, 1_900_000);
  assert.equal(s.peakSkew, 11.43);
  assert.equal(s.stageSkews.length, 1);
  assert.equal(s.stageSkews[0].topBuckets[0].intensity, 1);
});

test("buildShuffleMatrix aggregates across exchanges, filters by exchange, and handles shared endpoint", () => {
  const all = buildShuffleMatrix(SAMPLE_SHUFFLE, "wire_bytes", "all");
  assert.deepEqual(all.senders, ["0", "2"]);
  assert.deepEqual(all.receivers, ["1", "shared"]);
  assert.equal(all.cells.get("0->1")?.value, 2_000_000);
  assert.equal(all.cells.get("0->1")?.intensity, 1);
  assert.equal(all.cells.get("2->shared")?.value, 400_000);
  assert.equal(all.cells.get("2->shared")?.intensity, 0.2);
  assert.equal(all.omittedValue, 8_000_000);

  const ex1 = buildShuffleMatrix(SAMPLE_SHUFFLE, "time_ms", "1");
  assert.deepEqual(ex1.senders, ["0"]);
  assert.deepEqual(ex1.receivers, ["1"]);
  assert.equal(ex1.cells.get("0->1")?.value, 5);
  assert.equal(ex1.omittedValue, 0);
});

test("heatCellBg stays transparent for zero and intensifies smoothly", () => {
  assert.equal(heatCellBg(0), "transparent");
  assert.ok(heatCellBg(0.2).startsWith("rgba(217, 119, 6,"));
  assert.ok(heatCellBg(0.5).startsWith("rgba(234, 88, 12,"));
  assert.ok(heatCellBg(0.95).startsWith("rgba(220, 38, 38,"));
});

test("buildWorkerSummary aggregates O(N) per-worker send/recv totals and hottest pairs", () => {
  const s = summarizeShuffle(SAMPLE_SHUFFLE)!;
  assert.deepEqual(s.byExchange.get("2")?.topPair, {
    senderKey: "0",
    receiverKey: "1",
    wireBytes: 1_500_000,
  });

  const matrix = buildShuffleMatrix(SAMPLE_SHUFFLE, "wire_bytes", "all");
  const workers = buildWorkerSummary(matrix);
  assert.deepEqual(
    workers.rows.map((r) => r.workerKey),
    ["0", "1", "2", "shared"],
  );
  const w0 = workers.rows.find((r) => r.workerKey === "0")!;
  assert.equal(w0.sendValue, 2_000_000);
  assert.equal(w0.recvValue, 0);
  assert.equal(w0.sendIntensity, 1);
  assert.deepEqual(w0.topOutgoing, { peerKey: "1", value: 2_000_000 });
  const w1 = workers.rows.find((r) => r.workerKey === "1")!;
  assert.equal(w1.recvValue, 2_000_000);
  assert.equal(w1.recvIntensity, 1);
  assert.deepEqual(w1.topIncoming, { peerKey: "0", value: 2_000_000 });
  assert.equal(workers.topPairs[0].value, 2_000_000);
  assert.equal(workers.topPairs[1].value, 400_000);
});
