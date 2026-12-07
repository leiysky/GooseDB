import { quoteIdent } from "./format.ts";
import type { FieldDto, JobRecord, TableMaintenanceReport } from "../types.ts";

export interface TableSummaryTarget {
  name: string;
  fq: string;
  namespace: string;
  kind: string;
  recordName?: string;
  rows?: number | null;
  bytes?: number | null;
  location?: string | null;
  paths: string[];
  partitionBy: string[];
  snapshotId?: number | null;
  formatVersion?: number | null;
  fields: FieldDto[];
}

export interface StorageSchemeBadge {
  scheme: string;
  remote: boolean;
}

export interface SummarizeColumnRow {
  columnName: string;
  columnType: string;
  min: string | null;
  max: string | null;
  approxUnique: number | null;
  avg: number | null;
  std: number | null;
  q25: number | null;
  q50: number | null;
  q75: number | null;
  count: number | null;
  nullPercentage: number | null;
}

export interface DescribeColumnRow {
  name: string;
  dataType: string;
  nullable: boolean;
  partitionKey: boolean;
}

export interface TableSummaryCacheEntry {
  key: string;
  summarizeRows?: SummarizeColumnRow[];
  summarizeRowCount?: number | null;
  summarizeWallMs?: number;
  summarizeRanAtMs?: number;
  previewJob?: JobRecord;
  previewRanAtMs?: number;
  describedFields?: DescribeColumnRow[];
  maintenance?: TableMaintenanceReport | null;
  maintenanceUnavailable?: boolean;
}

const MAX_CACHE_ENTRIES = 50;
const summaryCache = new Map<string, TableSummaryCacheEntry>();

function hashString(input: string): string {
  let hash = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0).toString(36);
}

/**
 * Compute a deterministic cache key scoped by table identity, snapshot version,
 * and optional active workspace DSL.
 */
export function tableSummaryCacheKey(
  tableKey: string,
  snapshotId?: number | null,
  workspace?: string,
): string {
  const snap = snapshotId != null ? String(snapshotId) : "latest";
  const ws = workspace?.trim() ?? "";
  return ws ? `${tableKey}::${snap}::ws:${hashString(ws)}` : `${tableKey}::${snap}`;
}

export function getCachedTableSummary(key: string): TableSummaryCacheEntry | undefined {
  const hit = summaryCache.get(key);
  if (!hit) return undefined;
  // Refresh insertion order for LRU eviction.
  summaryCache.delete(key);
  summaryCache.set(key, hit);
  return hit;
}

export function updateCachedTableSummary(
  key: string,
  patch: Partial<Omit<TableSummaryCacheEntry, "key">>,
): TableSummaryCacheEntry {
  const existing = summaryCache.get(key);
  const next: TableSummaryCacheEntry = {
    ...(existing ?? { key }),
    ...patch,
    key,
  };
  summaryCache.delete(key);
  summaryCache.set(key, next);
  while (summaryCache.size > MAX_CACHE_ENTRIES) {
    const oldest = summaryCache.keys().next().value;
    if (oldest === undefined) break;
    summaryCache.delete(oldest);
  }
  return next;
}

export function invalidateTableSummaryCache(key?: string): void {
  if (key === undefined) {
    summaryCache.clear();
  } else {
    summaryCache.delete(key);
  }
}

export function storageSchemeForTarget(target: Pick<TableSummaryTarget, "kind" | "location" | "paths">): StorageSchemeBadge {
  const uri = target.location ?? target.paths[0] ?? "";
  if (uri) {
    const lower = uri.toLowerCase();
    if (lower.startsWith("s3://") || lower.startsWith("s3a://")) return { scheme: "S3", remote: true };
    if (lower.startsWith("gs://") || lower.startsWith("gcs://")) return { scheme: "GCS", remote: true };
    if (lower.startsWith("az://") || lower.startsWith("abfs://") || lower.startsWith("abfss://")) {
      return { scheme: "Azure", remote: true };
    }
    if (lower.startsWith("http:") || lower.startsWith("https:")) return { scheme: "HTTP", remote: true };
    if (lower.startsWith("file://") || uri.startsWith("/") || uri.includes("/")) {
      return { scheme: "Local", remote: false };
    }
  }
  const kind = target.kind.toLowerCase();
  if (kind === "sample") return { scheme: "Sample", remote: false };
  if (kind === "goose") return { scheme: "Local", remote: false };
  return { scheme: target.kind ? target.kind.toUpperCase() : "Catalog", remote: false };
}

export function buildSummarizeSql(fq: string): string {
  return `SUMMARIZE ${quoteIdent(fq)};`;
}

export function buildPreviewSql(fq: string, limit = 100): string {
  return `SELECT *\nFROM ${quoteIdent(fq)}\nLIMIT ${limit};`;
}

export function buildDescribeSql(fq: string): string {
  return `DESCRIBE ${quoteIdent(fq)};`;
}

function asNullableNumber(v: unknown): number | null {
  if (v === null || v === undefined || v === "") return null;
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  const parsed = Number(v);
  return Number.isFinite(parsed) ? parsed : null;
}

function asNullableString(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

/**
 * Parse rows returned by `SUMMARIZE <table>` into typed column profile rows.
 */
export function parseSummarizeRows(
  schema: FieldDto[],
  rows: unknown[][],
): { columns: SummarizeColumnRow[]; rowCount: number | null } {
  const indexByName = new Map<string, number>();
  schema.forEach((f, idx) => indexByName.set(f.name.toLowerCase(), idx));

  const idxOf = (name: string, fallback: number): number => indexByName.get(name) ?? fallback;

  const colNameIdx = idxOf("column_name", 0);
  const colTypeIdx = idxOf("column_type", 1);
  const minIdx = idxOf("min", 2);
  const maxIdx = idxOf("max", 3);
  const uniqueIdx = idxOf("approx_unique", 4);
  const avgIdx = idxOf("avg", 5);
  const stdIdx = idxOf("std", 6);
  const q25Idx = idxOf("q25", 7);
  const q50Idx = idxOf("q50", 8);
  const q75Idx = idxOf("q75", 9);
  const countIdx = idxOf("count", 10);
  const nullPctIdx = idxOf("null_percentage", 11);

  const columns: SummarizeColumnRow[] = [];
  let rowCount: number | null = null;

  for (const row of rows) {
    const columnName = asNullableString(row[colNameIdx]);
    if (columnName === null) continue;
    const count = asNullableNumber(row[countIdx]);
    if (rowCount === null && count !== null) {
      rowCount = count;
    }
    columns.push({
      columnName,
      columnType: asNullableString(row[colTypeIdx]) ?? "UNKNOWN",
      min: asNullableString(row[minIdx]),
      max: asNullableString(row[maxIdx]),
      approxUnique: asNullableNumber(row[uniqueIdx]),
      avg: asNullableNumber(row[avgIdx]),
      std: asNullableNumber(row[stdIdx]),
      q25: asNullableNumber(row[q25Idx]),
      q50: asNullableNumber(row[q50Idx]),
      q75: asNullableNumber(row[q75Idx]),
      count,
      nullPercentage: asNullableNumber(row[nullPctIdx]),
    });
  }

  return { columns, rowCount };
}

/**
 * Parse rows returned by `DESCRIBE <table>` into typed field metadata.
 */
export function parseDescribeRows(schema: FieldDto[], rows: unknown[][]): DescribeColumnRow[] {
  const indexByName = new Map<string, number>();
  schema.forEach((f, idx) => indexByName.set(f.name.toLowerCase(), idx));

  const nameIdx = indexByName.get("column_name") ?? 0;
  const typeIdx = indexByName.get("data_type") ?? 1;
  const nullableIdx = indexByName.get("nullable") ?? 2;
  const partIdx = indexByName.get("partition_key") ?? 3;

  const fields: DescribeColumnRow[] = [];
  for (const row of rows) {
    const name = asNullableString(row[nameIdx]);
    if (!name) continue;
    const rawNullable = row[nullableIdx];
    const nullable =
      typeof rawNullable === "boolean"
        ? rawNullable
        : String(rawNullable ?? "true").toLowerCase() !== "false";
    const rawPart = row[partIdx];
    const partitionKey =
      typeof rawPart === "boolean"
        ? rawPart
        : String(rawPart ?? "false").toLowerCase() === "true";
    fields.push({
      name,
      dataType: asNullableString(row[typeIdx]) ?? "UNKNOWN",
      nullable,
      partitionKey,
    });
  }
  return fields;
}

export interface NumericBoxGeometry {
  min: number;
  max: number;
  q25Pct: number;
  q50Pct: number;
  q75Pct: number;
  avgPct: number | null;
}

/**
 * Compute normalized 0..100 percentages for rendering a numeric quartile box plot
 * from a `SUMMARIZE` row. Returns null for non-numeric or degenerate ranges.
 */
export function computeNumericBoxGeometry(col: SummarizeColumnRow): NumericBoxGeometry | null {
  const min = asNullableNumber(col.min);
  const max = asNullableNumber(col.max);
  if (min === null || max === null || !Number.isFinite(min) || !Number.isFinite(max)) {
    return null;
  }
  if (col.q25 === null && col.q50 === null && col.q75 === null && col.avg === null) {
    return null;
  }
  const span = max - min;
  const clampPct = (val: number | null): number => {
    if (val === null || !Number.isFinite(val)) return 50;
    if (span <= 0) return 50;
    return Math.max(0, Math.min(100, ((val - min) / span) * 100));
  };
  return {
    min,
    max,
    q25Pct: clampPct(col.q25 ?? min),
    q50Pct: clampPct(col.q50 ?? col.avg ?? (min + max) / 2),
    q75Pct: clampPct(col.q75 ?? max),
    avgPct: col.avg !== null ? clampPct(col.avg) : null,
  };
}

export function columnTypeGlyph(rawType: string): string {
  const label = rawType.toLowerCase();
  if (/^(u?int|bigint|smallint|tinyint|hugeint|float|double|real|decimal|numeric)/.test(label)) return "123";
  if (/^(utf8|string|varchar|char|text|largeutf8)/.test(label)) return "Aa";
  if (/^bool/.test(label)) return "T/F";
  if (/^(date|time|timestamp|interval|duration)/.test(label)) return "◷";
  if (/^(struct|list|map|json|array|union|variant)/.test(label)) return "{}";
  return "·";
}

function escapeSqlLiteral(val: string): string {
  return `'${val.replaceAll("'", "''")}'`;
}

/**
 * Build a clean SQL CREATE TABLE / definition representation from live schema & metadata.
 */
export function buildTableDefinitionSql(
  target: Pick<TableSummaryTarget, "fq" | "kind" | "location" | "partitionBy" | "formatVersion">,
  fields: { name: string; dataType: string; nullable?: boolean }[],
): string {
  const quotedName = quoteIdent(target.fq);
  const lines: string[] = [];
  if (fields.length > 0) {
    const colLines = fields.map((f) => {
      const nullSuffix = f.nullable === false ? " NOT NULL" : "";
      return `  ${quoteIdent(f.name)} ${f.dataType}${nullSuffix}`;
    });
    lines.push(`CREATE TABLE ${quotedName} (`);
    lines.push(colLines.join(",\n"));
    lines.push(")");
  } else {
    lines.push(`-- Schema columns not yet materialized for ${quotedName}`);
    lines.push(`DESCRIBE ${quotedName};`);
    return lines.join("\n");
  }

  const kindUpper = target.kind.toUpperCase();
  if (kindUpper && kindUpper !== "SAMPLE" && kindUpper !== "MOUNT") {
    lines.push(`USING ${kindUpper}`);
  }
  if (target.partitionBy.length > 0) {
    lines.push(`PARTITIONED BY (${target.partitionBy.map(quoteIdent).join(", ")})`);
  }
  if (target.location) {
    lines.push(`LOCATION ${escapeSqlLiteral(target.location)}`);
  }
  if (target.formatVersion != null) {
    lines.push(`-- Iceberg format v${target.formatVersion}`);
  }

  const lastIdx = lines.length - 1;
  if (!lines[lastIdx].startsWith("--")) {
    lines[lastIdx] = `${lines[lastIdx]};`;
  } else if (lastIdx > 0) {
    lines[lastIdx - 1] = `${lines[lastIdx - 1]};`;
  }
  return lines.join("\n");
}
