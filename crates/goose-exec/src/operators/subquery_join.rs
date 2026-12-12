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

//! The final equality of an IN mark is tested inside its correlated domain.
//! An empty domain, a missing member, and a NULL member have distinct results.
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::hash_join::lookup::KeyScratch;
use super::hash_join::lookup::Lookup;
use super::hash_join::lookup::Probe;
use super::hash_join::lookup::equal_value;
use super::hash_join::take_with_null_sentinel;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::pool::MorselThreadPool;

struct ResidualProjection<'a> {
    predicate: &'a Expr,
    schema: Arc<Schema>,
    left_filter_cols: Vec<usize>,
    right_filter_cols: Vec<usize>,
    fallible: bool,
}

impl<'a> ResidualProjection<'a> {
    fn new(predicate: &'a Expr, left: &Schema, right: &Schema) -> exn::Result<Self, ExecError> {
        let combined = left.merge(right);
        let mut keys = HashSet::new();
        predicate.referenced_keys_in(&combined, &mut keys);
        let columns = |schema: &Schema| {
            schema
                .fields
                .iter()
                .enumerate()
                .filter_map(|(index, field)| keys.contains(&field.key()).then_some(index))
                .collect::<Vec<_>>()
        };
        let left_filter_cols = columns(left);
        let right_filter_cols = columns(right);
        let positions = left_filter_cols
            .iter()
            .copied()
            .chain(right_filter_cols.iter().map(|index| left.len() + index))
            .collect::<Vec<_>>();
        let schema = Arc::new(combined.project(&positions).map_err(ExecError::from)?);
        let fallible = !goose_function::expr_is_infallible(predicate, Some(&schema));
        Ok(Self {
            predicate,
            schema,
            left_filter_cols,
            right_filter_cols,
            fallible,
        })
    }
}

struct Membership {
    _null_rows_charge: MemoryReservation,
    index: Lookup,
    null_domains: Option<Lookup>,
    null_rows: Vec<u32>,
}

struct Candidates<'a> {
    left: &'a RowVector,
    right: &'a RowVector,
    residual: Option<&'a ResidualProjection<'a>>,
    chunk_limit: usize,
    rows: Vec<u32>,
    repeated: Vec<u32>,
}

impl Candidates<'_> {
    fn visit_qualifying(
        &mut self,
        domain: &Probe<'_>,
        left_row: usize,
        row_map: Option<&[u32]>,
        mut visit: impl FnMut(u32) -> bool,
    ) -> exn::Result<(), ExecError> {
        let map = |row| row_map.map_or(row, |map| map[row as usize]);
        let Some(projection) = self.residual else {
            domain.visit(left_row, |row| visit(map(row)));
            return Ok(());
        };
        let mut result = Ok(true);
        domain.visit(left_row, |right_row| {
            self.rows.push(map(right_row));
            if self.rows.len() == self.chunk_limit {
                result = self.apply(projection, left_row, &mut visit);
                self.rows.clear();
            }
            matches!(result, Ok(true))
        });
        if result? && !self.rows.is_empty() {
            self.apply(projection, left_row, &mut visit)?;
            self.rows.clear();
        }
        Ok(())
    }

    fn apply(
        &mut self,
        projection: &ResidualProjection<'_>,
        left_row: usize,
        visit: &mut impl FnMut(u32) -> bool,
    ) -> exn::Result<bool, ExecError> {
        self.repeated.resize(self.rows.len(), left_row as u32);
        self.repeated.fill(left_row as u32);
        let columns = projection
            .left_filter_cols
            .iter()
            .map(|&column| Arc::new(self.left.column(column).take(&self.repeated)))
            .chain(
                projection
                    .right_filter_cols
                    .iter()
                    .map(|&column| Arc::new(self.right.column(column).take(&self.rows))),
            )
            .collect();
        let pairs = RowVector::new_with_rows(projection.schema.clone(), columns, self.rows.len())
            .map_err(ExecError::from_vector)?;
        let selected = eval_filter(projection.predicate, &pairs)?;
        Ok(self
            .rows
            .iter()
            .copied()
            .enumerate()
            .filter_map(|(pos, row)| selected.is_selected(pos).then_some(row))
            .all(visit))
    }

    fn any(
        &mut self,
        domain: &Probe<'_>,
        row: usize,
        row_map: Option<&[u32]>,
    ) -> exn::Result<bool, ExecError> {
        if self.residual.is_none() {
            return Ok(domain.contains(row));
        }
        let mut found = false;
        self.visit_qualifying(domain, row, row_map, |_| {
            found = true;
            false
        })?;
        Ok(found)
    }
}

pub(crate) struct SubqueryJoin<'a> {
    right: &'a RowVector,
    kind: JoinType,
    on: &'a [(Expr, Expr)],
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
    build: Vec<FlatVector>,
    domain_len: usize,
    domain: Lookup,
    membership: Option<Membership>,
    residual: Option<ResidualProjection<'a>>,
    _charges: Vec<MemoryReservation>,
}

fn key_slabs(keys: &[FlatVector]) -> SharedSlabs {
    let mut slabs = SharedSlabs::default();
    for key in keys {
        key.visit_allocations(&mut |id, bytes| {
            slabs.insert((id, bytes), bytes);
        });
    }
    slabs
}

pub(crate) fn reserved_lookup(
    keys: Vec<FlatVector>,
    rows: usize,
    drivers: usize,
    memory: Option<Arc<MemoryPool>>,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<(Lookup, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(memory.clone(), "SubqueryJoinLookup");
    let slabs = key_slabs(&keys);
    let key_bytes = slabs.values().sum::<usize>();
    charge.charge_batch(0, slabs, donor)?;
    let index = Lookup::build_reserved(
        keys,
        rows,
        drivers,
        super::hash_join::direct_memory_budget_from_pool(memory.as_ref()),
        &[],
        |total| charge.try_resize(total.saturating_sub(key_bytes)),
    )?;
    charge.try_resize(index.approx_memory_bytes().saturating_sub(key_bytes))?;
    Ok((index, charge))
}

impl<'a> SubqueryJoin<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The join binds the input schemas, keys, predicates and execution resources"
    )]
    pub(crate) fn build(
        left: &Schema,
        right: &'a RowVector,
        kind: JoinType,
        on: &'a [(Expr, Expr)],
        residual: Option<&'a Expr>,
        schema: Arc<Schema>,
        drivers: usize,
        batch_size: usize,
        memory: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Self, ExecError> {
        let pool = MorselThreadPool::global();
        let drivers = drivers.max(1);
        let domain_len = match kind {
            JoinType::LeftMarkIn => on
                .len()
                .checked_sub(1)
                .ok_or_else(|| ExecError::internal("IN mark requires membership keys"))?,
            JoinType::Single | JoinType::LeftMark => on.len(),
            _ => {
                return Err(exn::Exn::new(ExecError::internal(
                    "Expected mark or scalar join",
                )));
            }
        };
        let build = pool
            .map(on.len(), drivers, |i| {
                eval_expr(&on[i].1, right).map(|v| v.to_flat())
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let mut build_keys = MemoryReservation::new(memory.clone(), "SubqueryJoinKeys");
        build_keys.sync_shared_slabs(key_slabs(&build))?;
        let mut charges = vec![build_keys];
        let mut lookup = |keys, rows| {
            let (index, charge) = reserved_lookup(keys, rows, drivers, memory.clone(), None)?;
            charges.push(charge);
            Ok::<_, exn::Exn<ExecError>>(index)
        };
        let domain = lookup(build[..domain_len].to_vec(), right.num_rows)?;
        let residual = residual
            .map(|predicate| ResidualProjection::new(predicate, left, &right.schema))
            .transpose()?;
        // An infallible residual can only affect matching or NULL members. Fallible
        // residuals must also see nonmatching members in the correlated domain.
        let membership = if kind == JoinType::LeftMarkIn
            && residual
                .as_ref()
                .is_none_or(|projection| !projection.fallible)
        {
            let mut null_rows_charge =
                MemoryReservation::new(memory.clone(), "SubqueryJoinNullRows");
            let mut nulls = Vec::new();
            if let Some(valid) = build[domain_len].nulls() {
                let count = right.num_rows - valid.count_ones();
                null_rows_charge.try_grow(count * size_of::<u32>())?;
                nulls.reserve_exact(count);
                nulls.extend(
                    (0..right.num_rows)
                        .filter(|&row| !valid.is_set(row))
                        .map(|row| row as u32),
                );
            }
            let null_domains = if nulls.is_empty() {
                None
            } else {
                Some(lookup(
                    build[..domain_len].iter().map(|v| v.take(&nulls)).collect(),
                    nulls.len(),
                )?)
            };
            Some(Membership {
                index: lookup(build.clone(), right.num_rows)?,
                _null_rows_charge: null_rows_charge,
                null_domains,
                null_rows: nulls,
            })
        } else {
            None
        };

        Ok(Self {
            right,
            kind,
            on,
            schema,
            drivers,
            batch_size,
            build,
            domain_len,
            domain,
            membership,
            residual,
            _charges: charges,
        })
    }

    pub(crate) fn probe(&self, left: &[RowVector]) -> exn::Result<Vec<RowVector>, ExecError> {
        let domain_len = self.domain_len;
        let pool = MorselThreadPool::global();
        let size = self.batch_size.max(1);
        let mut pieces = Vec::new();
        for b in left {
            for offset in (0..b.num_rows).step_by(size) {
                pieces.push(b.slice(offset, size.min(b.num_rows - offset)));
            }
        }
        pool.map(pieces.len(), self.drivers, |i| {
            let batch = pieces[i].compact();
            let n = batch.num_rows;
            let keys = self
                .on
                .iter()
                .map(|(e, _)| eval_expr(e, &batch).map(|v| v.to_flat()))
                .collect::<Result<Vec<_>, _>>()?;
            let (mut d, mut m, mut u) = (
                KeyScratch::default(),
                KeyScratch::default(),
                KeyScratch::default(),
            );
            let domain = self.domain.probe(&keys[..domain_len], n, d.buffers());
            let members = self.membership.as_ref().map(|membership| {
                (
                    membership.index.probe(&keys, n, m.buffers()),
                    membership
                        .null_domains
                        .as_ref()
                        .map(|v| v.probe(&keys[..domain_len], n, u.buffers())),
                    membership.null_rows.as_slice(),
                )
            });
            let mut values = MutableBitmap::with_capacity(n);
            let mut validity = MutableBitmap::with_capacity(n);
            let mut payload = Vec::new();
            let mut candidates = Candidates {
                left: &batch,
                right: self.right,
                residual: self.residual.as_ref(),
                chunk_limit: size,
                rows: Vec::new(),
                repeated: Vec::new(),
            };
            for row in 0..n {
                let (mark, valid) = match self.kind {
                    JoinType::LeftMark => (candidates.any(&domain, row, None)?, true),
                    JoinType::Single => {
                        let mut first = None;
                        let mut duplicate = false;
                        candidates.visit_qualifying(&domain, row, None, |matched| {
                            if first.is_some() {
                                duplicate = true;
                                false
                            } else {
                                first = Some(matched);
                                true
                            }
                        })?;
                        if duplicate {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                        payload.push(first.unwrap_or(u32::MAX));
                        continue;
                    }
                    JoinType::LeftMarkIn => {
                        let probe = &keys[domain_len];
                        if probe.is_null(row) {
                            (false, !candidates.any(&domain, row, None)?)
                        } else if let Some((set, null_domains, null_rows)) = &members {
                            if candidates.any(set, row, None)? {
                                (true, true)
                            } else {
                                let unknown = if let Some(set) = null_domains.as_ref() {
                                    candidates.any(set, row, Some(null_rows))?
                                } else {
                                    false
                                };
                                (false, !unknown)
                            }
                        } else {
                            let member = &self.build[domain_len];
                            let mut unknown = false;
                            let mut matched = false;
                            candidates.visit_qualifying(&domain, row, None, |r| {
                                unknown |= member.is_null(r as usize);
                                matched = equal_value(probe, row, member, r as usize);
                                !matched
                            })?;
                            (matched, matched || !unknown)
                        }
                    }
                    _ => unreachable!(),
                };
                values.push(mark);
                validity.push(valid);
            }
            let column = if self.kind == JoinType::Single {
                let dt = &self
                    .schema
                    .fields
                    .last()
                    .ok_or_else(|| ExecError::internal("Missing subquery output"))?
                    .data_type;
                let column = self
                    .right
                    .columns
                    .first()
                    .ok_or_else(|| ExecError::internal("Missing scalar payload"))?;
                let v = take_with_null_sentinel(column, &payload, dt);
                if *dt == goose_ir::DataType::Null {
                    v
                } else {
                    Vector::Flat(v.to_flat())
                }
            } else {
                let valid = validity.freeze();
                Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    len: n,
                    nulls: (!valid.all_set()).then_some(valid),
                })
            };
            let mut columns = batch.columns;
            columns.push(Arc::new(column));
            RowVector::new_with_rows(self.schema.clone(), columns, n)
                .map_err(ExecError::from_vector)
        })
        .into_iter()
        .collect()
    }
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "Tests exercise all join parameters"
)]
pub(crate) fn execute(
    left: Vec<RowVector>,
    right: &RowVector,
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let Some(first) = left.first() else {
        return Ok(Vec::new());
    };
    SubqueryJoin::build(
        &first.schema,
        right,
        kind,
        on,
        residual,
        schema,
        drivers,
        batch_size,
        None,
    )?
    .probe(&left)
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue::Boolean;
    use goose_ir::ScalarValue::Int64;
    use goose_ir::ScalarValue::Null;
    use goose_ir::ScalarValue::Utf8;
    use goose_ir::col_ref;
    use goose_ir::lit;

    use super::*;

    fn batch(fields: Vec<Field>, columns: Vec<Vec<goose_ir::ScalarValue>>) -> RowVector {
        let schema = Arc::new(Schema::new(fields));
        let columns = schema
            .fields
            .iter()
            .zip(columns)
            .map(|(field, values)| {
                Arc::new(Vector::from_scalars(&field.data_type, &values).unwrap())
            })
            .collect();
        RowVector::new(schema, columns).unwrap()
    }

    fn int_field(name: &str) -> Field {
        Field::new(name, DataType::Int64, true)
    }

    #[test]
    fn correlated_membership_holds_all_indexes_with_deduplicated_key_buffers() {
        let left = Schema::new(vec![int_field("domain"), int_field("needle")]);
        let right = batch(
            vec![int_field("d"), int_field("member")],
            vec![
                (0..256).map(|i| Int64(i % 8)).collect(),
                (0..256)
                    .map(|i| {
                        if i % 3 == 0 {
                            Null(DataType::Int64)
                        } else {
                            Int64(i)
                        }
                    })
                    .collect(),
            ],
        );
        let keys = (0..2)
            .map(|i| (col_ref(&left.fields[i]), col_ref(&right.schema.fields[i])))
            .collect::<Vec<_>>();
        let make_join = |pool: Arc<MemoryPool>| {
            SubqueryJoin::build(
                &left,
                &right,
                JoinType::LeftMarkIn,
                &keys,
                None,
                Arc::new(left.clone()),
                2,
                64,
                Some(pool),
            )
        };
        let pool = MemoryPool::unbounded();
        let join = make_join(pool.clone()).unwrap();
        let held = pool.reserved_bytes();
        let membership = join.membership.as_ref().unwrap();
        assert!(
            held >= membership.index.approx_memory_bytes()
                + membership.null_rows.len() * size_of::<u32>()
        );
        assert!(membership.null_domains.is_some());
        drop(join);
        assert_eq!(pool.reserved_bytes(), 0);
        let limited = MemoryPool::new(held - 1);
        let err = make_join(limited.clone()).err().unwrap();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert!(err.message.contains("SubqueryJoinLookup"));
        assert_eq!(limited.reserved_bytes(), 0);
    }

    #[test]
    fn exists_short_circuits_a_wide_domain_but_in_keeps_fallible_nonmatches() {
        let left = batch(vec![int_field("probe")], vec![vec![Int64(1)]]);
        let count = 4096;
        let right = batch(
            vec![
                int_field("member"),
                int_field("denominator"),
                Field::new("unused", DataType::Utf8, false),
            ],
            vec![
                vec![Int64(2); count],
                std::iter::once(Int64(1))
                    .chain(std::iter::repeat_n(Int64(0), count - 1))
                    .collect(),
                vec![Utf8("wide unused data".repeat(32)); count],
            ],
        );
        let filter = (lit(1_i64) / col_ref(&right.schema.fields[1])).eq(lit(1_i64));
        let projection = ResidualProjection::new(&filter, &left.schema, &right.schema).unwrap();
        assert!(projection.left_filter_cols.is_empty());
        assert_eq!(projection.right_filter_cols, [1]);
        let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
            "mark",
            DataType::Boolean,
            true,
        )])));
        let exists = execute(
            vec![left.clone()],
            &right,
            JoinType::LeftMark,
            &[],
            Some(&filter),
            output.clone(),
            1,
            1,
        )
        .unwrap();
        assert_eq!(exists[0].column(1).get_scalar(0), Boolean(true));
        let failure = execute(
            vec![left.clone()],
            &right,
            JoinType::LeftMarkIn,
            &[(
                col_ref(&left.schema.fields[0]),
                col_ref(&right.schema.fields[0]),
            )],
            Some(&filter),
            output,
            1,
            1,
        )
        .unwrap_err();
        assert_eq!(failure.code, ErrorCode::DivisionByZero);
    }

    #[test]
    fn scalar_reports_a_second_match_across_chunks() {
        let left = batch(vec![int_field("left")], vec![vec![Int64(0)]]);
        let right = batch(vec![int_field("right")], vec![vec![Int64(7), Int64(8)]]);
        let schema = Arc::new(left.schema.merge(&right.schema));
        let result = execute(
            vec![left],
            &right,
            JoinType::Single,
            &[],
            Some(&lit(true)),
            schema,
            1,
            1,
        )
        .unwrap_err();
        assert_eq!(result.code, ErrorCode::InvalidSql);
        assert_eq!(result.message, "Scalar subquery returned more than one row");
    }
}
