# Queries & Functions

GooseDB supports analytical SQL including CTEs, joins, set operations, window functions, `QUALIFY`, `ASOF JOIN`, `PIVOT`/`UNPIVOT`, `UNNEST`, and `SUMMARIZE`.

## Query Clauses & Analytical Sugar

- **CTEs & sets**: Non-recursive `WITH` CTEs, `UNION`/`INTERSECT`/`EXCEPT [ALL|DISTINCT]`, `VALUES (...)`, `LIMIT n [OFFSET m]` / `LIMIT offset, count`.
- **Wildcards**: `* EXCLUDE col|(c1, c2)`, `* EXCEPT (c1, c2)`, `* REPLACE (expr AS col, ...)` on `*` and `t.*`.
- **`GROUP BY ALL` & `ORDER BY ALL`**: `GROUP BY ALL` groups by non-aggregate/non-window projections; supports `ROLLUP`, `CUBE`, `GROUPING SETS` (up to `4,096`), `GROUPING(c1, ...)` (1–63 args), ordinals, and aliases. `ORDER BY ALL` sorts left-to-right (`NULLS LAST`).
- **Joins**: `NATURAL JOIN`, `USING`, `LATERAL (SELECT ...)` (comma, `CROSS`, `INNER`, `LEFT`), plus `CROSS`, `INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI`.
- **`QUALIFY`**: Filter rows after window evaluation:

```sql
SELECT instrument_id, quote_ts, bid, ask FROM quotes
QUALIFY ROW_NUMBER() OVER (PARTITION BY instrument_id ORDER BY quote_ts DESC) = 1;
```

- **`ASOF JOIN`** (`ASOF [LEFT|INNER] JOIN` / `LEFT ASOF JOIN`): `O(N log N)` streaming join with zero or more equalities and one inequality (`>=`, `>`, `<=`, `<`), via `ON` or `MATCH_CONDITION(...)`:

```sql
SELECT t.instrument_id, t.trade_ts, t.price, q.bid, q.ask
FROM trades t LEFT ASOF JOIN quotes q
  ON t.instrument_id = q.instrument_id AND t.trade_ts >= q.quote_ts;
```

- **`UNNEST`, `PIVOT`/`UNPIVOT`, `SUMMARIZE`, generators**: `SELECT UNNEST(arr)`, `CROSS`/`INNER`/`LEFT [LATERAL] JOIN UNNEST(arr) WITH ORDINALITY` expand `Variant` arrays; standalone or `FROM`-clause `PIVOT`/`UNPIVOT` (`IN (ANY)` caps at `1,024` distinct columns); `SUMMARIZE <table>|<query>` returns `(column_name, column_type, min, max, approx_unique, avg, std, q25, q50, q75, count, null_percentage)`; `range(...)` and `generate_series(...)` accept `Int64` or `DATE`/`TIMESTAMP` with `INTERVAL` steps, and scalar `GENERATE_SERIES(start, stop[, step])` / `RANGE(start, stop[, step])` build integer `Variant` arrays.

## Scalar Functions

- **Temporal (UTC)**: `NOW()`, `CURRENT_TIMESTAMP`, `CURRENT_DATE`, `EXTRACT(field FROM x)` (`YEAR`, `MONTH`, `DAY`, `EPOCH`, `QUARTER`, `WEEK`/`ISOWEEK`, `DOY`, `DOW`, `ISODOW`, `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND`, `MICROSECOND`), `DATE_PART`, `DATE_TRUNC` (ISO Monday), `DATEADD`/`DATE_ADD`, `DATEDIFF`/`DATE_DIFF`, `+/- INTERVAL`, `DATE +/- INT`, `DATE - DATE` (`Int64` days), `STRFTIME`, `STRPTIME`/`TRY_STRPTIME`, `DATE_PARSE` (`%Y`/`%c`/`%i`/`%s`/`%b`/`%M`/`%f`, up to 9 fractional digits), `FROM_UNIXTIME`.
- **String, binary & type helpers**: `UPPER`, `LOWER`, `LENGTH`/`CHAR_LENGTH`, `OCTET_LENGTH`/`STRLEN` (bytes), `HEX`, `UNHEX`, `SUBSTR`/`SUBSTRING`, `TRIM`/`LTRIM`/`RTRIM`, `LPAD`, `RPAD`, `REVERSE`, `REPEAT`, `CONCAT` (skips `NULL`), `||` (propagates `NULL`), `CONCAT_WS`, `REPLACE`, `SPLIT_PART`, `STRING_SPLIT`/`STR_SPLIT`/`STRING_TO_ARRAY`, `STARTS_WITH`, `ENDS_WITH`, `CONTAINS`, `STRPOS`/`INSTR`/`POSITION`, `[NOT] LIKE`/`ILIKE [ESCAPE c]`, `MAP(keys, values)`, and `TYPEOF(expr)`. For `SUBSTR` and `SUBSTRING`, positions count Unicode scalar values. Position 1 is the first character, 0 is immediately before it, and -1 is the last character. The result is clipped to the string.
- **Regex (2 MiB limit; flags `'i'`, `'c'`, plus `'g'` for replace)**: `~`, `~*`, `!~`, `!~*`, `REGEXP_MATCHES`/`REGEXP_LIKE`, `REGEXP_EXTRACT(s, pat[, grp[, flags]])`, `REGEXP_REPLACE`.
- **Math & conditional**: `ABS`, `ROUND(x[, digits])` (half-away-from-zero), `FLOOR`, `CEIL`/`CEILING`, `TRUNC(x)` (toward zero), `SIGN`, `MOD`, `POWER`/`POW`, `SQRT`, `EXP`, `LN`, `LOG10`, `LOG2`, `GREATEST`, `LEAST`, `COALESCE`, `NULLIF`, `IF`, `CASE`.

`LEFT(text, n)` and `RIGHT(text, n)` take up to `n` Unicode scalar values from the named end. A negative count drops that many characters from the opposite end. Zero yields an empty string. A NULL argument yields NULL.

A query can start with `FROM events WHERE ...` to return all columns. Use `SELECT * RENAME (old_name AS new_name)` to rename projected fields or `SELECT * ILIKE 'event_%'` to select fields by name. Define a reusable window with `WINDOW w AS (PARTITION BY region ORDER BY ts)` and reference it with `OVER w`.

Array subscripts start at one. `[10, 20][1]` yields `10`, a zero subscript yields `NULL`, and negative indices count from the end. Slice endpoints are inclusive. JSON operators and JSON paths use zero-based offsets, so `PARSE_JSON('[10,20]') -> 0` selects the first element. `UNNEST(arr) WITH ORDINALITY` emits a one-based position for each element.

`DATE_BIN(INTERVAL '15 minutes', ts)` aligns buckets to the Unix epoch. Supply a third argument to select an origin. `TIME_BUCKET` defaults to Monday, 2000-01-03 for fixed durations and the start of January 2000 for month widths. Temporal arithmetic accepts compound intervals such as `DATE '2024-01-31' + INTERVAL '1 month 2 days'`.

## Aggregate & Window Functions

All aggregates accept `FILTER (WHERE ...)`; standard aggregates accept `DISTINCT`:

| Category | Functions |
| --- | --- |
| **Standard** | `COUNT(*)` / `COUNT(x)`, `SUM(x)` (signed→`Int64`, unsigned→`UInt64`, `Decimal(_, s)`→`Decimal(38, s)`, float→`Float64`), `AVG`, `MIN`, `MAX`, `STDDEV_SAMP` |
| **Value & Boolean** | `ANY_VALUE`, `BOOL_AND`/`EVERY`, `BOOL_OR`, `ARG_MAX`/`MAX_BY`, `ARG_MIN`/`MIN_BY` |
| **Collection** | `STRING_AGG`/`LISTAGG`, `ARRAY_AGG`/`LIST` (`Variant` array) |
| **HyperLogLog** | `APPROX_COUNT_DISTINCT(x[, rse])` / `APPROX_DISTINCT` (`lg_k = 12`; `rse` in `[0.0040625, 0.26]` picks `lg_k` `4..=16`) |
| **Quantiles** | `MEDIAN`, `PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY x)`, `PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY x [ASC\|DESC])`, `QUANTILE_CONT(x, q)` |

`MODE() WITHIN GROUP (ORDER BY x)` returns a most frequent value. Statistical aggregates include `STDDEV_POP`, `STDDEV_SAMP` (`STDDEV`), `VAR_POP`, `VAR_SAMP` (`VARIANCE`), `CORR`, `COVAR_POP` and `COVAR_SAMP`. Pairwise aggregates use rows where both arguments have values.

Window functions: `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` (`FILTER (WHERE ...)`), with `ROWS` (`UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`, `n FOLLOWING`, `UNBOUNDED FOLLOWING`) and `RANGE` (`UNBOUNDED PRECEDING`, `CURRENT ROW`, `UNBOUNDED FOLLOWING`) frames.
