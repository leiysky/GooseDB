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

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::WorkerStorageProvider;

use crate::sql_fixture::SqlFixture;
pub use crate::test_dir::TestDir;

/// Deterministic SplitMix64 PRNG shared across test generators and benchmark drivers.
pub struct SplitMixRng(u64);

impl SplitMixRng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    pub fn from_raw_seed(seed: u64) -> Self {
        Self(seed)
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[inline]
    pub fn gen_range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + (self.next_u64() % (hi - lo))
    }
}

pub fn i32_col(buf: MutableBuffer<i32>) -> Arc<Vector> {
    Arc::new(Vector::Flat(FlatVector::Int32 {
        values: buf.freeze(),
        nulls: None,
    }))
}

pub fn i64_col(buf: MutableBuffer<i64>) -> Arc<Vector> {
    Arc::new(Vector::Flat(FlatVector::Int64 {
        values: buf.freeze(),
        nulls: None,
    }))
}

pub fn f64_col(buf: MutableBuffer<f64>) -> Arc<Vector> {
    Arc::new(Vector::Flat(FlatVector::Float64 {
        values: buf.freeze(),
        nulls: None,
    }))
}

pub fn date32_col(buf: MutableBuffer<i32>) -> Arc<Vector> {
    Arc::new(Vector::Flat(FlatVector::Date32 {
        values: buf.freeze(),
        nulls: None,
    }))
}

pub fn str_col(builder: StringViewBuilder) -> Arc<Vector> {
    Arc::new(Vector::Flat(builder.finish()))
}

pub fn row_batch(schema: &Schema, cols: &[Vec<ScalarValue>]) -> RowVector {
    assert_eq!(schema.fields.len(), cols.len());
    let vectors = schema
        .fields
        .iter()
        .zip(cols)
        .map(|(f, vals)| Arc::new(Vector::from_scalars(&f.data_type, vals).unwrap()))
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

pub fn concat_batches_to_rows(
    schema: Arc<Schema>,
    batches: &[RowVector],
) -> exn::Result<Vec<Vec<ScalarValue>>, VectorError> {
    let combined = RowVector::concat(schema, batches)?;
    Ok((0..combined.num_rows)
        .map(|r| combined.get_row(r))
        .collect())
}

pub fn format_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    rows.into_iter()
        .map(|r| {
            r.into_iter()
                .map(|sv| match sv {
                    ScalarValue::Float64(f) => format!("{f:.4}"),
                    ScalarValue::Float32(f) => format!("{f:.4}"),
                    other => other.to_string(),
                })
                .collect()
        })
        .collect()
}

pub fn plan_is_ordered(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { .. } | LogicalPlan::TopN { .. } => true,
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::SubqueryAlias { input, .. } => plan_is_ordered(input),
        _ => false,
    }
}

pub fn normalize_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    let mut formatted = format_rows(rows);
    formatted.sort();
    formatted
}

pub fn normalize_for_plan(
    plan: &goose_ir::LogicalPlan,
    rows: Vec<Vec<ScalarValue>>,
) -> Vec<Vec<String>> {
    if plan_is_ordered(plan) {
        format_rows(rows)
    } else {
        normalize_rows(rows)
    }
}

pub fn collect_formatted(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    formatted_rows(ctx, sql).unwrap()
}

fn formatted_rows(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<Vec<Vec<String>>, crate::TestUtilError> {
    let df = ctx
        .fixture_query(sql)
        .map_err(crate::TestUtilError::from_dataframe)?;
    let batches = df.collect().map_err(crate::TestUtilError::from_dataframe)?;
    let rows = concat_batches_to_rows(Arc::new(df.schema()), &batches)
        .map_err(crate::TestUtilError::from_vector)?;
    Ok(normalize_for_plan(df.logical_plan(), rows))
}

/// Compare each execution to the row interpreter on the original logical plan.
pub fn compare_with_oracle(
    reference: &SessionContext,
    contexts: &[&SessionContext],
    sql: &str,
) -> exn::Result<(), crate::TestUtilError> {
    let query = reference
        .fixture_query(sql)
        .map_err(crate::TestUtilError::from_dataframe)?;
    let plan = query.logical_plan();
    let expected = normalize_for_plan(plan, crate::eval_oracle(plan, reference)?);
    for ctx in contexts {
        let actual = formatted_rows(ctx, sql)?;
        if actual != expected {
            exn::bail!(crate::TestUtilError::internal(format!(
                "Oracle mismatch with {:?} and {} drivers for {sql}\nExpected: {expected:?}\nActual: {actual:?}",
                ctx.config().execution_mode,
                ctx.config().num_drivers
            )));
        }
    }
    Ok(())
}

/// An isolated group of workers serving TCP requests on ephemeral ports.
pub struct TestWorkerCluster(Vec<WorkerNode>);

impl TestWorkerCluster {
    pub fn start(count: usize, config: &ExecutionConfig) -> Self {
        Self::spawn(count, |_| {
            WorkerNode::start("127.0.0.1:0", config.clone()).unwrap()
        })
    }

    pub fn with_storage(
        count: usize,
        config: &ExecutionConfig,
        storage: &Arc<dyn WorkerStorageProvider>,
    ) -> Self {
        Self::spawn(count, |_| {
            WorkerNode::start_with_storage("127.0.0.1:0", config.clone(), Arc::clone(storage))
                .unwrap()
        })
    }

    fn spawn(count: usize, start: impl FnMut(usize) -> WorkerNode) -> Self {
        Self((0..count).map(start).collect())
    }

    pub fn addresses(&self) -> Vec<String> {
        self.0.iter().map(WorkerNode::addr).collect()
    }
}
