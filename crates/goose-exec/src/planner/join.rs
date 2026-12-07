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

//! Join orientation, key coercion and input distribution.

use super::*;

impl PhysicalPlanner<'_> {
    pub(super) fn plan_asof_join(
        &self,
        plan: &LogicalPlan,
        workers: usize,
        sizes: &mut size::PlanSizer,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            match_op,
            schema,
        } = plan
        else {
            unreachable!("plan_asof_join requires AsofJoin");
        };
        let mut probe = self.plan_node(left, workers, sizes)?;
        let build_schema = right.schema_ref();
        let (keys, has_wide_float_key) =
            coerce_join_keys(on, &probe.schema_ref(), &build_schema, None)?;
        let unique_build = || {
            let slots = keys
                .iter()
                .map(|(_, key)| key)
                .chain([right_time])
                .filter_map(|key| goose_ir::properties::direct_slot(key, &build_schema))
                .collect::<Vec<_>>();
            goose_ir::properties::LogicalProperties::derive(right).unique_on(&slots)
        };
        // Ties make the original build order observable. Produce one ordered
        // stream before the exchange, unless the join keys and time rule out ties.
        let mut build = if workers > 1 && !unique_build() {
            PhysicalPlan::OrderedProducer {
                input: Box::new(self.plan_node(right, 1, sizes)?),
            }
        } else {
            self.plan_node(right, workers, sizes)?
        };
        if workers > 1 {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            if r_est.broadcast_bytes <= self.config.broadcast_threshold_bytes
                && (r_est.broadcast_bytes <= self.config.broadcast_threshold_bytes / 8
                    || l_est.est_bytes >= r_est.broadcast_bytes.saturating_mul(2))
            {
                build = Required::partition(Partitioning::Broadcast, workers, false).enforce(build);
            } else if keys.is_empty() || has_wide_float_key {
                probe = Required::partition(Partitioning::Single, workers, false).enforce(probe);
                build = Required::partition(Partitioning::Single, workers, false).enforce(build);
            } else {
                (probe, build) = properties::JoinAlignment::new(
                    &probe,
                    &build,
                    &keys,
                    workers,
                    l_est.est_bytes,
                    r_est.est_bytes,
                )
                .apply(probe, build);
            }
        }
        Ok(PhysicalPlan::AsofJoin {
            left: Box::new(probe),
            right: Box::new(build),
            join_type: *join_type,
            on: keys,
            left_time: left_time.clone(),
            right_time: right_time.clone(),
            match_op: *match_op,
            schema: schema.clone(),
            output_projection: None,
        })
    }

    /// Search for an implementation of a grouped input under this parent's hash
    /// requirement. The normal grouping and a key-compatible grouping produce
    /// identical rows; retaining the latter can remove an entire parent exchange.
    fn plan_join_input(
        &self,
        logical: &LogicalPlan,
        required: &[Expr],
        workers: usize,
        sizes: &mut size::PlanSizer,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        if required.is_empty() {
            return self.plan_node(logical, workers, sizes);
        }
        let mut base = logical;
        while let LogicalPlan::Project { input, .. }
        | LogicalPlan::SubqueryAlias { input, .. }
        | LogicalPlan::Filter { input, .. } = base
        {
            base = input;
        }
        if !matches!(base, LogicalPlan::Aggregate {group_exprs, default_groups, ..}
                if group_exprs.len() > 1 && default_groups.is_empty())
        {
            return self.plan_node(logical, workers, sizes);
        }
        let mut goal = Required::hash_subset(required, workers);
        if let Some(winner) = sizes.search.cached(logical, &goal) {
            return Ok(winner);
        }
        let natural = self.plan_node(logical, workers, sizes)?;
        if !goal.needs_exchange(&natural) || !sizes.search.reserve(&goal) {
            return Ok(natural);
        }
        goal.keys = Delivered::of(&natural, logical, &goal).keys;
        let alternative = self.plan_with_preference(logical, workers, sizes, required)?;
        let bytes = sizes.size(logical).est_bytes;
        let provided =
            goal.satisfied_by(&alternative, &Delivered::of(&alternative, logical, &goal));
        let choice = sizes.choose_cost(
            "grouped join input (additional exchange bytes)",
            &[
                (
                    size::Strategy::NaturalGrouping,
                    Some(size::Cost::exchange(bytes)),
                ),
                (
                    size::Strategy::JoinKeyGrouping,
                    provided.then_some(size::Cost::exchange(0)),
                ),
            ],
        );
        let winner = if choice == Some(size::Strategy::JoinKeyGrouping) {
            alternative
        } else {
            natural
        };
        sizes.search.remember(logical, goal, &winner);
        Ok(winner)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Join fields alongside planner state"
    )]
    pub(super) fn plan_join(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        join_type: JoinType,
        on: &[(Expr, Expr)],
        filter: &Option<Expr>,
        schema: &Schema,
        num_workers: usize,
        sizes: &mut size::PlanSizer,
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let input_keys = distribution_keys(join_type, on);
        let same_key_types = |keys: &[(Expr, Expr)], ls: &Schema, rs: &Schema| {
            keys.iter().all(|(l, r)| {
                l.data_type(ls)
                    .is_ok_and(|t| r.data_type(rs).ok() == Some(t))
            })
        };
        let (left_keys, right_keys): (Vec<_>, Vec<_>) =
            if num_workers > 1 && same_key_types(input_keys, &left.schema(), &right.schema()) {
                input_keys.iter().cloned().unzip()
            } else {
                Default::default()
            };
        let mut p_left = self.plan_join_input(left, &left_keys, num_workers, sizes)?;
        let mut p_right = self.plan_join_input(right, &right_keys, num_workers, sizes)?;
        let l_schema = p_left.schema();
        let r_schema = p_right.schema();
        let extracted = filter.as_ref().and_then(|expr| {
            (!join_type.appends_subquery_value())
                .then(|| extract_null_join_keys(on, expr, &l_schema, &r_schema))
                .flatten()
        });
        let (on, filter, null_equals_null) = match &extracted {
            Some((keys, remaining, flags)) => (keys.as_slice(), remaining, flags.as_slice()),
            None => (on, filter, &[][..]),
        };
        let join_type = if join_type == JoinType::Cross && !null_equals_null.is_empty() {
            JoinType::Inner
        } else {
            join_type
        };
        let (keys, has_int64_float_key) =
            coerce_join_keys(on, &l_schema, &r_schema, Some(join_type))?;
        let on = &keys;

        if num_workers > 1 {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            let lbytes = l_est.est_bytes;
            let rbytes = r_est.est_bytes;
            let exchange_keys = distribution_keys(join_type, on);
            let can_hash = !exchange_keys.is_empty()
                && if join_type == JoinType::LeftMarkIn {
                    same_key_types(exchange_keys, &l_schema, &r_schema)
                } else {
                    !has_int64_float_key
                };
            let alignment = can_hash.then(|| {
                properties::JoinAlignment::new(
                    &p_left,
                    &p_right,
                    exchange_keys,
                    num_workers,
                    lbytes,
                    rbytes,
                )
            });
            let hash_bytes = alignment.as_ref().map(|a| a.shuffle_bytes(lbytes, rbytes));
            let broadcast_cost = |build: u64, probe: u64| {
                goose_ir::stats::broadcast_exchange_cost(
                    build,
                    probe,
                    hash_bytes,
                    self.config.broadcast_threshold_bytes,
                    num_workers,
                )
            };
            let right_cost = (!matches!(join_type, JoinType::Right | JoinType::Full))
                .then(|| broadcast_cost(r_est.broadcast_bytes, lbytes))
                .flatten();
            let left_cost = (!has_int64_float_key
                && matches!(join_type, JoinType::Inner | JoinType::Right))
            .then(|| broadcast_cost(l_est.broadcast_bytes, rbytes))
            .flatten();
            // Only construct the inverted tree if it can beat the known legal alternatives.
            let flipped = left_cost
                .filter(|c| right_cost.is_none_or(|r| *c < r) && hash_bytes.is_none_or(|h| *c <= h))
                .and_then(|_| {
                    flip_join(
                        &p_left,
                        &p_right,
                        join_type,
                        on,
                        null_equals_null,
                        filter,
                        schema,
                        num_workers,
                    )
                });
            let strategy = if join_type == JoinType::LeftMarkIn && !can_hash {
                // Without a hashable correlation key, every probe needs the full domain.
                Some(size::Strategy::BroadcastRight)
            } else {
                sizes.choose_cost(
                    "join distribution (exchange bytes)",
                    &[
                        (
                            size::Strategy::BroadcastRight,
                            right_cost.map(size::Cost::exchange),
                        ),
                        (
                            size::Strategy::BroadcastLeft,
                            flipped.as_ref().and(left_cost).map(size::Cost::exchange),
                        ),
                        (
                            size::Strategy::Repartition,
                            hash_bytes.map(size::Cost::exchange),
                        ),
                    ],
                )
            };
            if let (Some(size::Strategy::BroadcastLeft), Some(flipped)) = (strategy, flipped) {
                return Ok(flipped);
            }
            let can_broadcast = strategy == Some(size::Strategy::BroadcastRight);
            if !can_hash && matches!(join_type, JoinType::Right | JoinType::Full) {
                p_left =
                    Required::partition(Partitioning::Single, num_workers, false).enforce(p_left);
                p_right =
                    Required::partition(Partitioning::Single, num_workers, false).enforce(p_right);
            } else if !can_hash || can_broadcast {
                p_right = Required::partition(Partitioning::Broadcast, num_workers, false)
                    .enforce(p_right);
            } else if let Some(alignment) = alignment {
                (p_left, p_right) = alignment.apply(p_left, p_right);
            }
        } else if !on.is_empty()
            && !has_int64_float_key
            && matches!(join_type, JoinType::Left | JoinType::Inner | JoinType::Full)
        {
            let l_est = sizes.size(left);
            let r_est = sizes.size(right);
            // Compare retained scan payloads after projection and split-local filtering.
            // A material difference also pays for rebuilding the original column order.
            let smaller_scan_build = join_type == JoinType::Inner
                && filter.is_none()
                && on
                    .iter()
                    .all(|(l, r)| matches!((l, r), (Expr::Column { .. }, Expr::Column { .. })))
                && sizes
                    .scan_build_bytes(&p_left, l_est)
                    .zip(sizes.scan_build_bytes(&p_right, r_est))
                    .is_some_and(|(left, right)| left * 2.0 < right);
            let compact_groups =
                join_type == JoinType::Inner && filter.is_none() && filtered_group_keys(left, on);
            if smaller_scan_build || should_flip_local_join(join_type, compact_groups, l_est, r_est)
            {
                if let Some(flipped) = flip_join(
                    &p_left,
                    &p_right,
                    join_type,
                    on,
                    null_equals_null,
                    filter,
                    schema,
                    num_workers,
                ) {
                    return Ok(flipped);
                }
            }
        }

        Ok(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(p_left),
            right: Box::new(p_right),
            join_type,
            on: on.clone(),
            null_equals_null: null_equals_null.to_vec(),
            filter: filter.clone(),
            schema: schema.clone(),
            output_projection: None,
        })
    }
}

type JoinKeyExtraction = (Vec<(Expr, Expr)>, Option<Expr>, Vec<bool>);

fn extract_null_join_keys(
    original: &[(Expr, Expr)],
    filter: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<JoinKeyExtraction> {
    fn column_side(expr: &Expr, schema: &Schema) -> bool {
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some(),
            Expr::Alias { expr, .. } => column_side(expr, schema),
            Expr::Cast { expr, data_type }
                if matches!(
                    (expr.get_type(), data_type),
                    (DataType::Float32, DataType::Float64) | (DataType::Int32, DataType::Int64)
                ) =>
            {
                column_side(expr, schema)
            }
            _ => false,
        }
    }
    let is_oriented = |left: &Expr, right: &Expr| {
        column_side(left, left_schema)
            && !column_side(left, right_schema)
            && column_side(right, right_schema)
            && !column_side(right, left_schema)
    };
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for term in split_conjunction(filter.clone()) {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::IsNotDistinctFrom,
            right,
            ..
        } = &term
        {
            if is_oriented(left, right) {
                keys.push((left.as_ref().clone(), right.as_ref().clone()));
                continue;
            }
            if is_oriented(right, left) {
                keys.push((right.as_ref().clone(), left.as_ref().clone()));
                continue;
            }
        }
        residual.push(term);
    }
    if keys.is_empty() {
        return None;
    }
    let count = original.len() + keys.len();
    let mut flags = vec![false; original.len()];
    flags.resize(count, true);
    Some((
        original.iter().cloned().chain(keys).collect(),
        combine_conjunction(residual),
        flags,
    ))
}

/// The final IN key tests membership. Rows with different values, including NULL,
/// must still meet on the same worker when they belong to the same outer binding.
fn distribution_keys(join_type: JoinType, on: &[(Expr, Expr)]) -> &[(Expr, Expr)] {
    if join_type == JoinType::LeftMarkIn {
        on.split_last().map_or(&[], |(_, domain)| domain)
    } else {
        on
    }
}

fn coerce_join_keys(
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    join_type: Option<JoinType>,
) -> exn::Result<(Vec<(Expr, Expr)>, bool), ExecError> {
    let mut keys = Vec::with_capacity(on.len());
    let mut has_int64_float_key = false;
    for (l, r) in on {
        let a = l.data_type(left_schema).map_err(ExecError::from)?;
        let b = r.data_type(right_schema).map_err(ExecError::from)?;
        if a == b {
            keys.push((l.clone(), r.clone()));
            continue;
        }
        let common = DataType::coerce(&a, &b)
            .ok_or_else(|| ExecError::internal(format!("Incompatible join keys {a} and {b}")))?;
        let wide_integer = |t: &DataType| matches!(t, DataType::Int64 | DataType::UInt64);
        if (wide_integer(&a) && b.is_float()) || (wide_integer(&b) && a.is_float()) {
            // Never cast Int64 to Float64: f64 loses precision for |k| > 2^53.
            has_int64_float_key = true;
            keys.push((l.clone(), r.clone()));
            continue;
        }
        if matches!(common, DataType::Decimal(..)) {
            // Keep each operand's native scale. Align the scalar representation of integers with
            // the normalized decimal keys used by mark and scalar joins.
            let exact = |e: &Expr, t: &DataType| match t {
                DataType::Int32 => goose_ir::cast(e.clone(), DataType::Decimal(10, 0)),
                DataType::Int64 => goose_ir::cast(e.clone(), DataType::Decimal(19, 0)),
                DataType::Null => goose_ir::cast(e.clone(), common.clone()),
                _ => e.clone(),
            };
            keys.push((exact(l, &a), exact(r, &b)));
            continue;
        }
        if !(a.is_integer() && b.is_integer())
            || join_type.is_some_and(JoinType::appends_subquery_value)
        {
            keys.push((
                goose_ir::cast(l.clone(), common.clone()),
                goose_ir::cast(r.clone(), common),
            ));
        } else {
            keys.push((l.clone(), r.clone()));
        }
    }
    Ok((keys, has_int64_float_key))
}

/// A filtered grouping can supply a distinct lookup domain for its peer.
fn filtered_group_keys(input: &LogicalPlan, on: &[(Expr, Expr)]) -> bool {
    let LogicalPlan::Filter { input, .. } = input else {
        return false;
    };
    let LogicalPlan::Aggregate {
        group_exprs,
        schema,
        default_groups,
        ..
    } = input.as_ref()
    else {
        return false;
    };
    !group_exprs.is_empty()
        && default_groups.is_empty()
        && (0..group_exprs.len()).all(|slot| {
            on.iter()
                .any(|(key, _)| goose_ir::properties::direct_slot(key, schema) == Some(slot))
        })
}

fn should_flip_local_join(
    join_type: JoinType,
    compact_groups: bool,
    left: size::PlanSizeEstimate,
    right: size::PlanSizeEstimate,
) -> bool {
    let base_cost = |build: size::PlanSizeEstimate, probe: size::PlanSizeEstimate| -> f64 {
        build.est_bytes as f64 + build.est_rows * 24.0 + probe.est_rows * 16.0
    };
    // Row-count estimates alone can make a wide relation the build side even
    // when retaining the grouped keys and measures costs less.
    let flipped = base_cost(left, right);
    let current = base_cost(right, left);
    if compact_groups {
        return flipped < current;
    }
    if join_type == JoinType::Full {
        // Both sides are already outer-tracked; flip when the left input is
        // materially smaller so the hash table holds the smaller relation.
        return flipped * 1.1 < current;
    }
    // A right outer join tracks matches and scans unmatched build rows.
    join_type == JoinType::Left
        && (flipped + left.est_rows * 8.0 + right.est_rows * 2.0) * 1.35 < current
}

// A flipped join evaluates residuals against probe followed by build. Give colliding
// names distinct internal slots, then restore the caller's exact positional schema.
#[expect(
    clippy::too_many_arguments,
    reason = "Preserves the complete physical join specification during a flip"
)]
fn flip_join(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    kind: JoinType,
    on: &[(Expr, Expr)],
    null_equals_null: &[bool],
    filter: &Option<Expr>,
    schema: &Schema,
    workers: usize,
) -> Option<PhysicalPlan> {
    let ls = left.schema();
    let rs = right.schema();
    let unique = |s: &Schema| {
        s.fields
            .iter()
            .map(|f| &f.name)
            .collect::<HashSet<_>>()
            .len()
            == s.len()
    };
    if !unique(&ls) || !unique(&rs) || schema.len() != ls.len() + rs.len() {
        return None;
    }
    let mut probe_schema = rs.clone();
    let mut taken: HashSet<_> = ls
        .fields
        .iter()
        .chain(&rs.fields)
        .map(|f| f.name.clone())
        .collect();
    for (i, f) in probe_schema.fields.iter_mut().enumerate() {
        if ls.index_of(&f.name).is_some() {
            let mut name = format!("__probe_{i}");
            while !taken.insert(name.clone()) {
                name.push('_')
            }
            f.name = name;
        }
    }
    let probe = if probe_schema == rs {
        right.clone()
    } else {
        PhysicalPlan::Project {
            input: Box::new(right.clone()),
            exprs: rs.fields.iter().map(goose_ir::col_ref).collect(),
            schema: probe_schema.clone(),
        }
    };
    let rename = |e: &Expr, from: &Schema, to: &Schema| {
        goose_ir::transform_expr_up(e.clone(), &mut |node| {
            Ok(match goose_ir::properties::column_slot(&node, from) {
                Some(i) => goose_ir::Transformed::yes(goose_ir::col_ref(to.field(i))),
                None => goose_ir::Transformed::no(node),
            })
        })
        .ok()
        .map(|v| v.data)
    };
    let on = on
        .iter()
        .map(|(l, r)| Some((rename(r, &rs, &probe_schema)?, l.clone())))
        .collect::<Option<Vec<_>>>()?;
    let restored = ls.merge(&probe_schema);
    let residual = match filter {
        Some(f) => Some(rename(f, &ls.merge(&rs), &restored)?),
        None => None,
    };
    let mut join_schema = probe_schema.merge(&ls);
    for (i, f) in join_schema.fields[..rs.len()].iter_mut().enumerate() {
        f.nullable = schema.field(ls.len() + i).nullable;
    }
    for (i, f) in join_schema.fields[rs.len()..].iter_mut().enumerate() {
        f.nullable = schema.field(i).nullable;
    }
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe),
        right: Box::new(
            Required::partition(Partitioning::Broadcast, workers, false)
                .enforce_distribution(left.clone()),
        ),
        join_type: match kind {
            JoinType::Right => JoinType::Left,
            JoinType::Left => JoinType::Right,
            JoinType::Inner => JoinType::Inner,
            JoinType::Full => JoinType::Full,
            _ => return None,
        },
        on,
        null_equals_null: null_equals_null.to_vec(),
        filter: residual,
        schema: join_schema,
        output_projection: None,
    };
    Some(PhysicalPlan::Project {
        input: Box::new(join),
        exprs: restored.fields.iter().map(goose_ir::col_ref).collect(),
        schema: schema.clone(),
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;

    use super::*;

    fn est(rows: f64, bytes: u64) -> size::PlanSizeEstimate {
        size::PlanSizeEstimate {
            est_rows: rows,
            est_bytes: bytes,
            base_rows: rows,
            broadcast_bytes: bytes,
        }
    }

    #[test]
    fn local_full_join_flips_only_when_left_is_materially_smaller() {
        let small = est(100_000.0, 3_200_000);
        let large = est(400_000.0, 12_800_000);
        let near = est(105_000.0, 3_360_000);

        assert!(should_flip_local_join(JoinType::Full, false, small, large));
        assert!(!should_flip_local_join(JoinType::Full, false, large, small));
        assert!(!should_flip_local_join(JoinType::Full, false, small, near));
    }

    #[test]
    fn flip_join_full_preserves_colliding_names_nullability_and_residual() {
        let left_schema = Schema::new(vec![
            Field::new("item_sk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]);
        let right_schema = Schema::new(vec![
            Field::new("item_sk", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]);
        let out_schema = Schema::new(vec![
            Field::new("item_sk", DataType::Int64, true),
            Field::new("val", DataType::Int64, true),
            Field::new("item_sk", DataType::Int64, true),
            Field::new("val", DataType::Int64, true),
        ]);
        let left = PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("web", left_schema.clone()),
        };
        let right = PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("store", right_schema.clone()),
        };
        let on = vec![(
            goose_ir::col_ref(left_schema.field(0)),
            goose_ir::col_ref(right_schema.field(0)),
        )];
        let flipped = flip_join(
            &left,
            &right,
            JoinType::Full,
            &on,
            &[false],
            &None,
            &out_schema,
            1,
        )
        .expect("full join with colliding names should flip");

        let PhysicalPlan::Project { input, schema, .. } = flipped else {
            panic!("expected restoring Project above flipped Full join");
        };
        assert_eq!(schema, out_schema);
        let PhysicalPlan::HashJoin {
            join_type,
            left: probe,
            right: build,
            schema: join_schema,
            ..
        } = *input
        else {
            panic!("expected flipped HashJoin");
        };
        assert_eq!(join_type, JoinType::Full);
        assert!(join_schema.fields.iter().all(|f| f.nullable));
        assert!(matches!(probe.as_ref(), PhysicalPlan::Project { .. }));
        assert!(matches!(
            build.as_ref(),
            PhysicalPlan::Scan { spec } if spec.table_name == "web"
        ));
    }
}
