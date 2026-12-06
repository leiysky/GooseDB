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

//! Bypass grouped hashing only after checking a whole local join result.
use super::*;

/// A grouped build creates an opportunity for singleton groups, never a uniqueness proof.
fn grouped_build_key(plan: &PhysicalPlan) -> Option<(&PhysicalPlan, String)> {
    fn strip(mut p: &PhysicalPlan) -> &PhysicalPlan {
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = p {
            p = input;
        }
        p
    }
    let mut p = strip(plan);
    while let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner | JoinType::Left,
        on,
        ..
    } = p
    {
        if let [(probe, _)] = on.as_slice() {
            if matches!(strip(right), PhysicalPlan::HashAgg { group_exprs, .. } if !group_exprs.is_empty())
            {
                let slot = bare_column_index(probe, &left.schema())?;
                return crate::engine::filter_lineage::origin(left, slot);
            }
        }
        p = strip(left);
    }
    None
}

pub(super) enum Candidate {
    /// A local partial group key survived every join and projection.
    Partial,
    /// Actual key values must be checked before singleton finalization.
    Check {
        key: usize,
        project: Option<ProjectOp>,
    },
}

impl Candidate {
    pub(super) fn new(
        plan: &PhysicalPlan,
        aggregates: &[Expr],
        agg: &HashAggExec,
        schema: &Schema,
        ctx: &ExecutionContext<'_>,
    ) -> Option<Self> {
        // A speculative collect must never deprive a budgeted or partitioned aggregation of memory.
        if ctx.worker_shard.is_some() || ctx.memory_pool.as_ref().is_some_and(|p| p.is_bounded()) {
            return None;
        }
        let groups: Vec<_> = agg
            .group_exprs
            .iter()
            .map(|e| bare_column_index(e, schema))
            .collect::<Option<_>>()?;
        if groups
            .iter()
            .any(|&i| !goose_ir::properties::is_substitutable_eq_type(&schema.field(i).data_type))
        {
            return None;
        }
        let (probe_source, column) = grouped_build_key(plan)?;
        let key = groups.into_iter().find(|&i| {
            matches!(schema.field(i).data_type, DataType::Int32 | DataType::Int64)
                && crate::engine::filter_lineage::origin(plan, i).is_some_and(|(source, name)| {
                    std::ptr::eq(probe_source, source) && name == column
                })
        })?;
        let project = match agg.mode {
            HashAggMode::Final
                if agg.can_finalize_unique_partial(schema)
                    && agg.agg_specs.iter().all(|spec| {
                        goose_ir::properties::is_substitutable_eq_type(&spec.output_type)
                    }) =>
            {
                None
            }
            HashAggMode::Single => {
                let mut exprs = agg.group_exprs.clone();
                for a in aggregates {
                    exprs.push(goose_ir::properties::singleton_aggregate_expr(a, schema)?);
                }
                Some(ProjectOp::new(
                    exprs,
                    agg.output_schema.clone(),
                    OperatorMetrics::new_arc(),
                ))
            }
            _ => return None,
        };
        Some(Self::Check { key, project })
    }

    pub(super) fn proven(
        &self,
        stream: &BatchStream,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<bool, ExecError> {
        let Self::Check { key, .. } = self else {
            return Ok(true);
        };
        if stream.has_disk_segments() {
            return Ok(false);
        }
        let n = stream.num_rows();
        let mut reservation =
            MemoryReservation::new(ctx.memory_pool.clone(), "Singleton group proof");
        reservation.try_grow(n.saturating_mul(size_of::<i64>()))?;
        let mut values = Vec::with_capacity(n);
        let mut nulls = 0usize;
        stream.visit_batches(ctx.memory_pool.as_ref(), |batch| {
            ctx.check_cancelled()?;
            let col = batch.column(*key);
            if batch.selection.is_none() {
                match col.as_ref() {
                    Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend_from_slice(v.as_slice());
                        return Ok(());
                    }
                    Vector::Flat(goose_vector::FlatVector::Int32 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend(v.as_slice().iter().map(|&v| i64::from(v)));
                        return Ok(());
                    }
                    _ => {}
                }
            }
            for row in batch.active_indices() {
                match col.get_scalar(row) {
                    ScalarValue::Int64(v) => values.push(v),
                    ScalarValue::Int32(v) => values.push(i64::from(v)),
                    ScalarValue::Null(_) => nulls += 1,
                    _ => {}
                }
            }
            Ok(())
        })?;
        ctx.check_cancelled()?;
        if nulls > 1 || values.len() + nulls != n {
            return Ok(false);
        }
        let Some(&first) = values.first() else {
            return Ok(true);
        };
        let (min, max) = values
            .iter()
            .fold((first, first), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        let words = min.abs_diff(max) / 64 + 1;
        // Use at most one word per observed key. Sparse key domains fall back
        // to sorting the existing fixed-width array without extra storage.
        if words <= values.len() as u64 {
            let words = words as usize;
            reservation.try_grow(words * size_of::<u64>())?;
            let mut seen = vec![0u64; words];
            for chunk in values.chunks(4096) {
                ctx.check_cancelled()?;
                for &v in chunk {
                    let bit = min.abs_diff(v);
                    let word = &mut seen[(bit / 64) as usize];
                    let mask = 1u64 << (bit % 64);
                    if *word & mask != 0 {
                        return Ok(false);
                    }
                    *word |= mask;
                }
            }
            return Ok(true);
        }
        values.sort_unstable();
        Ok(values.windows(2).all(|pair| pair[0] != pair[1]))
    }

    pub(super) fn into_project(self) -> Option<ProjectOp> {
        match self {
            Self::Check { project, .. } => project,
            Self::Partial => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::Field;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    use super::*;

    #[test]
    fn uniqueness_spans_batches_and_counts_only_selected_rows_and_nulls() {
        let config = crate::ExecutionConfig::default();
        let catalog = std::collections::HashMap::new();
        let ctx = ExecutionContext::local(&config, &catalog);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let batch = |values: &[Option<i64>]| {
            let values = values
                .iter()
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                .collect::<Vec<_>>();
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &values).unwrap(),
                )],
            )
            .unwrap()
        };
        let check = |batches| {
            Candidate::Check {
                key: 0,
                project: None,
            }
            .proven(&BatchStream::from_references(batches), &ctx)
            .unwrap()
        };
        let palette = batch(&[Some(i64::MAX), Some(i64::MIN)]);
        let keys = Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::clone(palette.column(0)),
            indices: goose_vector::AlignedBuffer::from_slice(&[1, u32::MAX, 0]),
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        });
        let live = RowVector::new(schema.clone(), vec![Arc::new(keys)])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, true, false,
            ])));
        assert!(check(vec![live.clone(), batch(&[Some(i64::MAX)])]));
        assert!(!check(vec![live.clone(), batch(&[Some(i64::MIN)])]));
        assert!(!check(vec![live.clone(), batch(&[None])]));
        let metrics = Arc::new(OperatorMetrics::default());
        let child = ExecutionProfileNode {
            kind: Kind::Project,
            rf_meta: Default::default(),
            operator: "Project".into(),
            metrics: metrics.snapshot(),
            children: vec![],
        };
        let agg = HashAggExec::new(
            vec![goose_ir::col("k")],
            &[],
            &schema,
            HashAggMode::Final,
            schema.clone(),
            1,
            metrics,
        )
        .unwrap();
        let source = PipelineSource::replay(
            BatchStream::from_references(vec![live]),
            (*schema).clone(),
            child,
        );
        let step = StreamStep::UniqueGroup {
            agg: Arc::new(agg),
            project: None,
            kind: Kind::HashAgg(AggProfile::Final),
            name: "HashAggExec (unique-passthrough)".into(),
        };
        let result =
            run_decomposed_pipeline(source, vec![step], false, PipelineSinkKind::Collect, &ctx)
                .unwrap();
        let GlobalSinkResult::Batches(out) = result.sink_result else {
            unreachable!()
        };
        assert_eq!(out.num_rows(), 2);
        assert_eq!(
            (
                result.profile.metrics.rows_in,
                result.profile.metrics.rows_out
            ),
            (2, 2)
        );
        assert!(!check(vec![
            batch(&[Some(3), Some(5)]),
            batch(&[Some(4), Some(3)])
        ]));
    }
}
