import assert from "node:assert/strict";
import test from "node:test";
import { formatCell, formatNumericText, isNumericDataType, isTerminalJobState } from "../src/lib/format.ts";

test("cells distinguish NULL from text and keep markup as literal text", () => {
  assert.deepEqual(formatCell(null), { text: "NULL", kind: "null" });
  assert.deepEqual(formatCell(undefined), { text: "NULL", kind: "null" });
  assert.deepEqual(formatCell("NULL"), { text: "NULL", kind: "str" });
  assert.deepEqual(formatCell(""), { text: "", kind: "str" });
  // Cells render as React text nodes, so the markup is shown, never parsed.
  assert.deepEqual(formatCell("<img src=x onerror=alert(1)>"), { text: "<img src=x onerror=alert(1)>", kind: "str" });
  assert.deepEqual(formatCell({ k: "</td>" }), { text: '{"k":"</td>"}', kind: "json" });
  assert.deepEqual(formatCell(false), { text: "false", kind: "bool" });
});

test("non-finite floats and exact integers keep their values", () => {
  assert.deepEqual(formatCell(NaN), { text: "NaN", kind: "num" });
  assert.deepEqual(formatCell(-Infinity), { text: "-Infinity", kind: "num" });
  for (const text of ["NaN", "Infinity", "-Infinity"]) {
    assert.deepEqual(formatCell(text, "FLOAT64"), { text, kind: "num" });
  }
  // 64-bit values beyond 2^53 arrive as strings and must not be rounded through Number.
  assert.deepEqual(formatCell("-9223372036854775808", "INT64"), { text: "-9,223,372,036,854,775,808", kind: "num" });
  assert.deepEqual(formatCell("18446744073709551615", "UINT64"), { text: "18,446,744,073,709,551,615", kind: "num" });
  assert.deepEqual(formatCell("-0.0000", "DECIMAL(9,4)"), { text: "0.0000", kind: "num" });
  assert.deepEqual(formatCell("12", "UTF8"), { text: "12", kind: "str" });
  assert.equal(formatNumericText("1e400"), "1e400");
  assert.equal(formatNumericText("12abc"), null);
  assert.ok(isNumericDataType("DECIMAL(38,10)") && isNumericDataType("uint64") && !isNumericDataType("TIMESTAMP"));
});

test("terminal job states are case-insensitive", () => {
  for (const state of ["SUCCEEDED", "failed", "Cancelled"]) assert.ok(isTerminalJobState(state));
  for (const state of ["QUEUED", "RUNNING", "PROVISIONING", ""]) assert.ok(!isTerminalJobState(state));
});
