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

mod adaptive;
mod count_distinct;
mod exec;
mod extended;
mod filtered;
mod fused_decimal;
mod index_budget;
#[cfg(test)]
mod index_budget_bench;
mod moments;
mod numeric;
mod ordered;
mod packed;
mod probe;
pub(crate) mod rollup;
mod runs;
#[cfg(test)]
mod scaling_tests;
mod shared;
mod shifted_sum;
mod slot;
pub(crate) mod spill;
mod table;

use std::sync::Arc;

pub use adaptive::DriverAggState;
pub(crate) use adaptive::run_partition_merge_tasks;
use adaptive::*;
pub use exec::HashAggExec;
pub(crate) use exec::Ingest;
#[cfg(test)]
use exec::compute_local_spill_threshold;
#[cfg(test)]
use exec::est_agg_entry_bytes;
#[cfg(test)]
use exec::should_use_radix_scatter;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
#[cfg(test)]
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
#[cfg(test)]
use goose_vector::StringView;
use goose_vector::Vector;
pub(crate) use numeric::WideDecimal;
pub use slot::AggSlot;
pub use slot::AggSpec;
pub use slot::ColumnarAccs;
pub use slot::DecimalAverage;
pub use slot::HashAggMode;
pub use slot::RollupPruneSpec;
use slot::*;
pub(crate) use table::GenericAggTable;
use table::*;

use crate::expr_eval::eval_expr;
use crate::metrics::OperatorMetrics;

/// Processes a fully merged batch on its partition's finalization thread. Returning
/// a batch retains it in partition order; returning None consumes it completely.
pub(crate) type FinalGroupSink<'a> = &'a (
        dyn Fn(
    goose_vector::RowVector,
) -> exn::Result<Option<goose_vector::RowVector>, crate::ExecError>
            + Sync
    );

/// Decodes a dictionary-encoded group key column (`UInt8`/`UInt16`/`UInt32` codes or NULL
/// constant) back into a `Vector::Dictionary` backed by `labels`.
pub(crate) fn decode_dict_column(
    column: &Vector,
    labels: &Arc<Vector>,
) -> exn::Result<Arc<Vector>, crate::ExecError> {
    if matches!(column, Vector::Constant(c) if c.value.is_null()) {
        return Ok(Arc::new(Vector::new_constant(
            ScalarValue::Null(DataType::Utf8),
            column.len(),
        )));
    }
    let (values, nulls) = widen_dict_indices(column)?;
    Ok(Arc::new(Vector::Dictionary(
        goose_vector::DictionaryVector {
            indices: values,
            values: Arc::clone(labels),
            nulls,
        },
    )))
}

fn widen_dict_indices(
    column: &Vector,
) -> exn::Result<(goose_vector::AlignedBuffer<u32>, Option<Bitmap>), crate::ExecError> {
    match column.to_flat() {
        FlatVector::UInt8 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt16 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt32 { values, nulls } => Ok((values, nulls)),
        _ => Err(exn::Exn::new(crate::ExecError::internal(
            "invalid dictionary group ID type",
        ))),
    }
}
