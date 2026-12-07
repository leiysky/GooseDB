# Types, vectors and functions

This page covers how data looks in memory and how functions are typed. Data is columnar: each column of a batch is a vector of one type. Three crates share this work. `goose-ir` defines types and `goose-vector` holds the data. `goose-function` defines the functions over it.

## Data types

GooseDB supports these types:

- Signed integers, `Int8` to `Int64`.
- Unsigned integers, `UInt8` to `UInt64`.
- `Boolean`.
- Floating point, `Float32` and `Float64`.
- `Decimal128`.
- `Date32` and `TimestampMicros`.
- `Utf8` for text and `Binary` for raw bytes.
- `Variant`, a self-describing value for semi-structured data.

Integer arithmetic is checked, so overflow is an error rather than a wrapped value. When `UInt64` is mixed with a signed type, the result is promoted to `Decimal(20, 0)`, which holds every value of both. Integers also have bitwise kernels.

`Binary` is kept apart from `Utf8`. Binary values are written as `X'...'` literals. They have their own functions:

- `OCTET_LENGTH`;
- `HEX` and `UNHEX`.

See also the user-facing [data types](/reference/sql/data-types) and [SQL type rules](/reference/sql/type-rules) pages.

## Vectors and buffers

A vector stores one column of a batch. Its memory is an aligned buffer: `AlignedBuffer<T>` or `AlignedSlab`, both aligned to 64 bytes.

Buffers are reference-counted. When several vectors share one buffer, the memory pool counts it once.

A vector has one of three encodings:

- Flat: one value per row.
- Dictionary: indexes into a list of distinct values.
- Constant: one value for every row.

Kernels are dispatched by type and encoding through `ConcreteType` and `ConcreteVector`. Both are generated with the `macroweave` macros.

## Strings and binary values

Strings and binary values use a 16-byte view (`StringView`, `BinaryView`) with a C-compatible layout. A value of 12 bytes or less is stored inside the view. A longer value is stored as its first bytes (the prefix) plus a handle into an arena that holds the full value.

## Variant

A `Variant` value is encoded in a binary format whose root is found from an 8-byte trailer at the end of the value.

## Selection masks

A selection mask (`SelectivityVector`) marks which rows of a batch are still live after a filter. It is a bitmap, one bit per row. The batch is compacted lazily: filtered-out rows are not removed right away.

## GooseFrame

A GooseFrame is the binary format for a batch outside the engine: in a shuffle message or a spill file. It starts with the magic `GSF1` (version 1) and keeps the 64-byte alignment of the buffers. Because of that, a received or reloaded frame can be used in place, without copying.

## Functions

`goose-function` holds every scalar, aggregate and window function in one registry. Each entry declares its type rules. The binder uses the registry to pick overloads and insert casts; the executor uses the same registry to run the kernels.

The registry also provides range pruning. Given the value range of each input column, it computes a safe bound for an expression. Zone-map pruning uses this bound to skip data that cannot match a filter.

## Code entry points

- `crates/goose-ir/src/types.rs`, `decimal.rs`, `variant/`: types.
- `crates/goose-vector/src/buffer.rs`, `vector/`, `concrete.rs`: vectors.
- `crates/goose-vector/src/bitmap.rs`: selection masks.
- `crates/goose-vector/src/frame.rs`: GooseFrame.
- `crates/goose-function/src/registry.rs`, `check.rs`, `range.rs`: functions.
