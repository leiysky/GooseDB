# Data Types & Expressions

GooseDB uses a typed columnar system with checked arithmetic, `Decimal128`, `Binary`, UTC temporal types, and binary `Variant`.

## Type Matrix

| Data Type | SQL Names & Aliases | Storage & Semantics |
| --- | --- | --- |
| `Boolean` | `BOOLEAN`, `BOOL` | 1-bit bitmap; casts accept `true`/`t`/`1` and `false`/`f`/`0` |
| `Int8` | `TINYINT`, `INT1` | Signed 8-bit integer |
| `Int16` | `SMALLINT`, `INT2`, `INT16` | Signed 16-bit integer |
| `Int32` | `INT`, `INTEGER`, `INT4`, `INT32` | Signed 32-bit integer |
| `Int64` | `BIGINT`, `INT8`, `INT64` | Signed 64-bit integer |
| `UInt8` | `UTINYINT`, `UINT8`, `TINYINT UNSIGNED` | Unsigned 8-bit integer |
| `UInt16` | `USMALLINT`, `UINT16`, `SMALLINT UNSIGNED`, `INT2 UNSIGNED` | Unsigned 16-bit integer |
| `UInt32` | `UINTEGER`, `UINT32`, `UINT`, `INT UNSIGNED`, `INTEGER UNSIGNED`, `INT4 UNSIGNED` | Unsigned 32-bit integer |
| `UInt64` | `UBIGINT`, `UINT64`, `BIGINT UNSIGNED`, `INT8 UNSIGNED` | Unsigned 64-bit integer |
| `Float32` | `REAL`, `FLOAT4`, `FLOAT32`, `FLOAT(p)` for 1–24 bits | IEEE 754 32-bit float |
| `Float64` | `FLOAT`, `DOUBLE`, `DOUBLE PRECISION`, `FLOAT64`, `FLOAT8`, `FLOAT(p)` for 25–53 bits | IEEE 754 64-bit float |
| `Decimal(p, s)` | `DECIMAL`, `NUMERIC`, `DEC` | 128-bit scaled integer. Precision is required (`1 <= p <= 38`). Scale defaults to zero (`0 <= s <= p`). |
| `Utf8` | `VARCHAR`, `CHAR`, `CHARACTER`, `TEXT`, `STRING` | UTF-8 string (inline `<= 12 B`; `16 MiB` result cap) |
| `Binary` | `BINARY`, `VARBINARY`, `BYTEA`, `BLOB` | Raw bytes; hex literal `X'...'`, displayed as `\x...` |
| `Date32` | `DATE` | Signed 32-bit days since `1970-01-01` (`DATE 'YYYY-MM-DD'`) |
| `TimestampMicros` | `TIMESTAMP`, `TIMESTAMPTZ` | Signed 64-bit UTC microseconds since epoch. Both type names accept an explicit precision of 6. Input accepts up to six fractional digits. An omitted offset means UTC. An explicit offset (`Z`, `±HH`, or `±HH:MM`) is applied on input. Only the resulting UTC instant is stored. |
| `Variant` | `VARIANT`, `JSON`, `JSONB` | Binary semi-structured value with sorted unique object keys |
| `Null` | `NULL` literal | Coerces to any type |

Integers bind as `Int64`, decimals/large ints as `Decimal(p, s)`, scientific notation (`1e5`, `2.5E-3`) as `Float64`, `X'deadbeef'` as `Binary`, `DATE '2026-01-15'` as `Date32`, and `TIMESTAMP '2026-01-15 09:30:00.123456'` as `TimestampMicros`.

The binder reports an unsupported type for `TIME '12:00'`. To give a column named `time` an alias, write `time AS "start"`.

## Type Promotion & Comparisons

For CASE, COALESCE, IN, VALUES, and set operations, see [SQL type rules](type-rules.md). The same document covers integral and fixed-point division.

- **Integer widening**: Same-signedness widens to the larger width; mixed signed/unsigned promotes to the next wider signed type when unsigned `>=` signed, or **`Decimal(20, 0)`** when mixing `UInt64` with signed integers.
- **Floats & `Decimal`**: Mixed floating-point and exact numeric arithmetic with `+ - * /` produces DOUBLE; `Int64`/`UInt64` vs float compares without 53-bit truncation; `Decimal` vs integer compares exact scaled coefficients; `Decimal` `+`, `-`, `*`, `%` use 80-digit intermediates with half-away-from-zero rounding and decimal `/` returns DOUBLE, while `DIV` yields an exact integer quotient truncated toward zero.
- **Grouping/ordering floats**: `-0.0` canonicalizes to `+0.0`, and `NaN` values compare equal and sort after `+Infinity`.

## Checked Overflow, Casts & `TRY(expr)`

- `+`, `-`, `*`, `/`, `%`, unary `-`, `ABS`, and `ROUND` check overflow (SQLSTATE `22003`) and division by zero (`22012`); unary `-` on unsigned types fails at bind time.
- Casting a float or decimal to an integer rounds to the nearest integer, with ties away from zero. The rounded value must fit the target type. Use `TRUNC(x)::BIGINT` to discard the fractional part before casting.
- `CAST`/`::` fails on out-of-range or non-finite casts; `TRY_CAST` / `SAFE_CAST` yields `NULL`.
- `TRY(expr)` converts per-row runtime errors (division by zero, overflow, type mismatch, invalid SQL) to `NULL` while propagating cancellation and memory limits:

```sql
SELECT TRY(100 / d), TRY(CAST(raw AS BIGINT) + 1), TRY_CAST('x' AS INT)
FROM (VALUES (0, '42'), (5, '9223372036854775807')) AS t(d, raw);
```

## Bitwise & Null-Safe Operators

- **Bitwise**: `&`, `|`, `^` / `#` (XOR), `<<`, `>>`, unary `~` require integer types (cast mixed signed + `UInt64`); shifts `< 0` or `>= bit_width` overflow.
- **Null-safe equality**: `a IS DISTINCT FROM b` and `a IS NOT DISTINCT FROM b` return non-null `Boolean` across filters and joins.

## Semi-Structured `Variant`

| Syntax | Result Type | Semantics |
| --- | --- | --- |
| `v -> 'key'` / `v.key` / `v['key']` | `Variant` | Case-sensitive field lookup (cast before numeric math) |
| `v -> 0` / `v -> -1` | `Variant` | Zero-based JSON array index (`-1` selects the last element) |
| `v[1]` / `v[-1]` / `v[1:3]` | `Variant` | One-based SQL index or inclusive slice. Index zero yields SQL NULL. |
| `v ->> 'key'` / `v ->> 0` | `Utf8` | Unquoted strings, text scalars, compact JSON containers, SQL `NULL` for JSON `null` |

- `PARSE_JSON(text)` / `TRY_PARSE_JSON(text)` → `Variant`; `TO_JSON(v)` → `Utf8` (JSON `null` → `'null'`).
- `VARIANT_GET(v, path)` / `VARIANT_GET_STR(v, path)` (`JSON_EXTRACT`, `JSON_EXTRACT_STRING`) accept `$.a.b[0]` / `$['a.b'][-1]`.
- `MAP(keys, values)` builds a `Variant` object from equal-length arrays. Keys must be non-null scalars with unique text representations. For example, `MAP([2], ['b'])` produces `{"2":"b"}`. A SQL NULL array yields SQL NULL, while NULL elements in the values array become JSON null.
- `VARIANT_GET_FIELD(v, key)` / `VARIANT_GET_FIELD_STR(v, key)` lookup exact literal keys.
- `JSON_EXTRACT_SCALAR(v_or_str, '$.path')` returns `Utf8` for scalars only (`NULL` otherwise).
- `VARIANT_TYPEOF(v)` → `"null"`, `"boolean"`, `"integer"`, `"float"`, `"decimal"`, `"date"`, `"timestamp"`, `"varchar"`, `"binary"`, `"array"`, or `"object"`; `ARRAY_LENGTH(v)` → `Int64`; `OBJECT_KEYS(v)` → sorted key array; `IS_NULL_VALUE(v)` → `Boolean` (`TRUE` only for JSON `null`).
