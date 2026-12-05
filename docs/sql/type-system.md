# SQL common types

## 3.2 Implicit widening and variadic common types

GooseDB binds a common type for the comparison inputs and result arms of `CASE`, the arguments of `COALESCE`, the operands of an `IN` list, each column of `VALUES`, and each output column of a set operation. Binding uses the original inputs together. Reordering them gives the same result type. An explicitly nested scalar expression contributes its bound result type. A chain of `UNION`, `INTERSECT`, or `EXCEPT` uses the same output types throughout and retains each operator's precedence, parentheses, and `ALL` or `DISTINCT` semantics.

| Input types | Result |
| --- | --- |
| Integers | The smallest integer type whose range includes every input type. A signed integer together with `UInt64` requires `DECIMAL(20,0)`. |
| Integers and decimals, or several decimals | Let `w` be the largest number of integer digits and `s` the largest scale among the original inputs. The result is `DECIMAL(w + s, s)`. Signed and unsigned 32-bit integers need 10 integer digits, `Int64` needs 19, and `UInt64` needs 20. |
| Floating-point types | `Float32` if every typed input is `Float32`, otherwise `Float64` when a `Float64` is present. Mixing a floating-point column with an integer or decimal column requires an explicit cast. |
| Dates and timestamps | UTC microsecond timestamp. GooseDB converts a date to midnight UTC and checks that the result fits the timestamp range. An out-of-range date raises an overflow during execution. |
| Other types | Equal types retain their type. An untyped `NULL` adopts the surrounding type. |

For example, `Int32`, `UInt32`, and `DECIMAL(11,1)` require 10 whole digits and one fractional digit, giving `DECIMAL(11,1)` in every order. Binding just the first two as a separate expression produces `Int64`. That expression, combined with `DECIMAL(11,1)` in an outer expression, requires `DECIMAL(20,1)`.

A literal can adopt a numeric input type when the value fits exactly. A string literal can supply a date or timestamp in a temporal context. A stored string column requires an explicit conversion.

A missing common type raises `T0101`. Decimal precision above 38 raises `T0203` at the input that makes the required width exceed 38. Both errors arise during binding. The date-to-timestamp conversion can fail during execution because `Date32` supports a wider range of days. Optimizer rewrites must preserve that overflow check.
