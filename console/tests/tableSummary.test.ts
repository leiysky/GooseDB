import assert from "node:assert/strict";
import test from "node:test";
import {
  buildDescribeSql,
  buildPreviewSql,
  buildSummarizeSql,
  buildTableDefinitionSql,
  columnTypeGlyph,
  computeNumericBoxGeometry,
  getCachedTableSummary,
  invalidateTableSummaryCache,
  parseDescribeRows,
  parseSummarizeRows,
  storageSchemeForTarget,
  tableSummaryCacheKey,
  updateCachedTableSummary,
} from "../src/lib/tableSummary.ts";

test("tableSummaryCacheKey scopes by table, snapshot, and workspace", () => {
  assert.equal(tableSummaryCacheKey("sample.tpch.orders", null), "sample.tpch.orders::latest");
  assert.equal(tableSummaryCacheKey("sample.tpch.orders", undefined), "sample.tpch.orders::latest");
  assert.equal(tableSummaryCacheKey("lake.events", 42), "lake.events::42");
  assert.notEqual(
    tableSummaryCacheKey("lake.events", 42, 'mount lake iceberg "s3://a/b"'),
    tableSummaryCacheKey("lake.events", 42, 'mount lake iceberg "s3://a/c"'),
  );
  assert.equal(
    tableSummaryCacheKey("lake.events", 42, "   "),
    "lake.events::42",
  );
});

test("in-memory cache supports get, patch update, and per-key/full invalidation", () => {
  invalidateTableSummaryCache();
  const key = tableSummaryCacheKey("sample.tpch.orders", null);
  assert.equal(getCachedTableSummary(key), undefined);

  updateCachedTableSummary(key, { summarizeRowCount: 15000, summarizeWallMs: 12.4 });
  assert.equal(getCachedTableSummary(key)?.summarizeRowCount, 15000);

  updateCachedTableSummary(key, { maintenanceUnavailable: true });
  assert.equal(getCachedTableSummary(key)?.summarizeRowCount, 15000);
  assert.equal(getCachedTableSummary(key)?.maintenanceUnavailable, true);

  invalidateTableSummaryCache(key);
  assert.equal(getCachedTableSummary(key), undefined);
});

test("SQL builders quote special identifiers safely", () => {
  assert.equal(buildSummarizeSql("sample.tpch.orders"), "SUMMARIZE sample.tpch.orders;");
  assert.equal(
    buildSummarizeSql('my catalog.weird-table."q"'),
    'SUMMARIZE "my catalog"."weird-table"."""q""";',
  );
  assert.equal(
    buildPreviewSql("sample.tpch.lineitem", 100),
    "SELECT *\nFROM sample.tpch.lineitem\nLIMIT 100;",
  );
  assert.equal(buildDescribeSql("sample.tpch.orders"), "DESCRIBE sample.tpch.orders;");
});

test("parseSummarizeRows maps schema columns and extracts exact row count", () => {
  const schema = [
    { name: "column_name", data_type: "Utf8", nullable: false },
    { name: "column_type", data_type: "Utf8", nullable: false },
    { name: "min", data_type: "Utf8", nullable: true },
    { name: "max", data_type: "Utf8", nullable: true },
    { name: "approx_unique", data_type: "Int64", nullable: false },
    { name: "avg", data_type: "Float64", nullable: true },
    { name: "std", data_type: "Float64", nullable: true },
    { name: "q25", data_type: "Float64", nullable: true },
    { name: "q50", data_type: "Float64", nullable: true },
    { name: "q75", data_type: "Float64", nullable: true },
    { name: "count", data_type: "Int64", nullable: false },
    { name: "null_percentage", data_type: "Float64", nullable: true },
  ];
  const rows = [
    ["o_orderkey", "Int64", "1", "60000", 15000, 30000.5, 17320.1, 15000, 30000, 45000, 15000, 0],
    ["o_comment", "Utf8", "a", "z", 14900, null, null, null, null, null, 15000, 2.5],
  ];
  const parsed = parseSummarizeRows(schema, rows);
  assert.equal(parsed.rowCount, 15000);
  assert.equal(parsed.columns.length, 2);
  assert.equal(parsed.columns[0].columnName, "o_orderkey");
  assert.equal(parsed.columns[0].q50, 30000);
  assert.equal(parsed.columns[1].avg, null);
  assert.equal(parsed.columns[1].nullPercentage, 2.5);

  const geom = computeNumericBoxGeometry(parsed.columns[0]);
  assert.ok(geom);
  assert.equal(Math.round(geom.q50Pct), 50);
  assert.equal(computeNumericBoxGeometry(parsed.columns[1]), null);
});

test("parseDescribeRows handles nullable and partition_key fields", () => {
  const schema = [
    { name: "column_name", data_type: "Utf8", nullable: false },
    { name: "data_type", data_type: "Utf8", nullable: false },
    { name: "nullable", data_type: "Boolean", nullable: false },
    { name: "partition_key", data_type: "Boolean", nullable: false },
  ];
  const parsed = parseDescribeRows(schema, [
    ["id", "INT64", false, false],
    ["dt", "DATE", true, true],
  ]);
  assert.deepEqual(parsed, [
    { name: "id", dataType: "INT64", nullable: false, partitionKey: false },
    { name: "dt", dataType: "DATE", nullable: true, partitionKey: true },
  ]);
});

test("storageSchemeForTarget and buildTableDefinitionSql format metadata cleanly", () => {
  assert.deepEqual(
    storageSchemeForTarget({ kind: "iceberg", location: "s3://warehouse/events", paths: [] }),
    { scheme: "S3", remote: true },
  );
  assert.deepEqual(
    storageSchemeForTarget({ kind: "parquet", location: "/data/events.parquet", paths: [] }),
    { scheme: "Local", remote: false },
  );
  assert.deepEqual(
    storageSchemeForTarget({ kind: "sample", location: null, paths: [] }),
    { scheme: "Sample", remote: false },
  );
  assert.equal(columnTypeGlyph("Decimal(15,2)"), "123");
  assert.equal(columnTypeGlyph("Date32"), "◷");
  assert.equal(columnTypeGlyph("Utf8"), "Aa");

  const ddl = buildTableDefinitionSql(
    {
      fq: "lake.events",
      kind: "iceberg",
      location: "s3://bucket/lake/events",
      partitionBy: ["event_date"],
      formatVersion: 2,
    },
    [
      { name: "id", dataType: "INT64", nullable: false },
      { name: "event_date", dataType: "DATE", nullable: true },
    ],
  );
  assert.ok(ddl.includes("CREATE TABLE lake.events ("));
  assert.ok(ddl.includes("id INT64 NOT NULL"));
  assert.ok(ddl.includes("USING ICEBERG"));
  assert.ok(ddl.includes("PARTITIONED BY (event_date)"));
  assert.ok(ddl.includes("LOCATION 's3://bucket/lake/events';"));
});
