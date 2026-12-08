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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::transform_plan_up;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use stacksafe::stacksafe;

use crate::OptimizerRule;

/// Pushes pure, infallible single-side expressions from a `Project` directly onto the
/// build side (`right`) of an `Inner` join when computing them before the join strictly
/// narrows the build-side payload width (e.g. collapsing multiple wide `Decimal128`
/// inputs into one derived measure before hash-table materialization).
pub(crate) struct NarrowJoinProject;

/// Returns `true` when `plan` is a plain unfiltered `TableScan` (possibly under
/// a pass-through `SubqueryAlias` or `Project`), meaning the join does not prune
/// probe rows via a pushed scan filter on this side.
#[stacksafe]
fn is_unfiltered_scan(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(spec) => spec.filters.is_empty(),
        LogicalPlan::SubqueryAlias { input, .. } | LogicalPlan::Project { input, .. } => {
            is_unfiltered_scan(input)
        }
        _ => false,
    }
}

#[stacksafe]
fn contains_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join { .. } => true,
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::SubqueryAlias { input, .. } => contains_join(input),
        _ => false,
    }
}

#[stacksafe]
fn narrow_project_node(node: &mut LogicalPlan) -> bool {
    let LogicalPlan::Project { exprs, input, .. } = node else {
        return false;
    };
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        filter,
        schema: join_schema,
    } = input.as_mut()
    else {
        return false;
    };
    let mut did_change = false;
    // 1. Always narrow the build side (`right`) when pure single-side expressions strictly reduce
    //    its carried byte width.
    let left_schema = left.schema();
    let right_schema = right.schema();
    if let Some((new_exprs, new_right_exprs, new_right_schema, new_join_schema)) = try_narrow_side(
        exprs,
        &left_schema,
        &right_schema,
        on,
        filter.as_ref(),
        false,
    ) {
        let orig_right = right.take();
        **right = LogicalPlan::Project {
            exprs: new_right_exprs,
            input: Box::new(orig_right),
            schema: new_right_schema,
        };
        *join_schema = new_join_schema;
        *exprs = new_exprs;
        did_change = true;
    }
    // 2. Also narrow a joined `left` subtree when `right` is an unfiltered scan (non-selective
    //    partner): narrows streaming probe batches and enables physical build-side flipping into a
    //    compact hash table.
    if filter.is_none() && contains_join(left) && is_unfiltered_scan(right) {
        let left_schema = left.schema();
        let right_schema = right.schema();
        if let Some((new_exprs, new_left_exprs, new_left_schema, new_join_schema)) = try_narrow_side(
            exprs,
            &right_schema,
            &left_schema,
            on,
            filter.as_ref(),
            true,
        ) {
            let orig_left = left.take();
            **left = LogicalPlan::Project {
                exprs: new_left_exprs,
                input: Box::new(orig_left),
                schema: new_left_schema,
            };
            *join_schema = new_join_schema;
            *exprs = new_exprs;
            did_change = true;
        }
    }
    did_change
}

impl OptimizerRule for NarrowJoinProject {
    fn name(&self) -> &'static str {
        "NarrowJoinProject"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let res = transform_plan_up(plan, &mut |mut node| {
            let changed = narrow_project_node(&mut node);
            Ok(if changed {
                Transformed::yes(node)
            } else {
                Transformed::no(node)
            })
        })?;
        Ok((res.data, res.transformed))
    }
}

#[stacksafe]
fn collect_right_only_slots(
    expr: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    out: &mut HashSet<usize>,
) -> bool {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            if left_schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .is_some()
            {
                return false;
            }
            let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return false;
            };
            out.insert(slot);
            true
        }
        Expr::OuterColumn { .. }
        | Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. } => false,
        Expr::Literal(_) => true,
        Expr::Alias { expr, .. }
        | Expr::UnaryExpr { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::Cast { expr, .. }
        | Expr::TryCast { expr, .. }
        | Expr::Try(expr) => collect_right_only_slots(expr, left_schema, right_schema, out),
        Expr::BinaryExpr { left, right, .. } => {
            collect_right_only_slots(left, left_schema, right_schema, out)
                && collect_right_only_slots(right, left_schema, right_schema, out)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && collect_right_only_slots(low, left_schema, right_schema, out)
                && collect_right_only_slots(high, left_schema, right_schema, out)
        }
        Expr::InList { expr, list, .. } => {
            collect_right_only_slots(expr, left_schema, right_schema, out)
                && list
                    .iter()
                    .all(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .as_deref()
                .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
                && when_then.iter().all(|(w, t)| {
                    collect_right_only_slots(w, left_schema, right_schema, out)
                        && collect_right_only_slots(t, left_schema, right_schema, out)
                })
                && else_expr
                    .as_deref()
                    .is_none_or(|e| collect_right_only_slots(e, left_schema, right_schema, out))
        }
        Expr::ScalarFunction { args, .. } => args
            .iter()
            .all(|e| collect_right_only_slots(e, left_schema, right_schema, out)),
        _ => false,
    }
}

fn collect_referenced_right_slots(expr: &Expr, right_schema: &Schema, out: &mut HashSet<usize>) {
    let _ = expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            if let Some(slot) = right_schema.resolve_column(*id, qualifier.as_deref(), name) {
                out.insert(slot);
            } else if !id.is_bound() {
                for (slot, field) in right_schema.fields.iter().enumerate() {
                    if field.name == *name {
                        out.insert(slot);
                    }
                }
            }
        }
        false
    });
}

fn unwrap_alias(expr: &Expr) -> (&Expr, Option<&str>) {
    match expr {
        Expr::Alias { expr, name } => (expr.as_ref(), Some(name.as_str())),
        other => (other, None),
    }
}

struct Candidate {
    inner: Expr,
    out_field: Field,
    right_slots: HashSet<usize>,
    proj_indices: Vec<(usize, Option<String>)>,
}

#[stacksafe]
fn try_narrow_side(
    exprs: &[Expr],
    other_schema: &Schema,
    target_schema: &Schema,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
    target_is_left: bool,
) -> Option<(Vec<Expr>, Vec<Expr>, Schema, Schema)> {
    let mut pinned_slots = HashSet::new();
    for (l, r) in on {
        collect_referenced_right_slots(l, target_schema, &mut pinned_slots);
        collect_referenced_right_slots(r, target_schema, &mut pinned_slots);
    }
    if let Some(flt) = filter {
        collect_referenced_right_slots(flt, target_schema, &mut pinned_slots);
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    for (proj_idx, expr) in exprs.iter().enumerate() {
        let (inner, alias_name) = unwrap_alias(expr);
        let is_non_trivial = !matches!(inner, Expr::Column { .. } | Expr::Literal(_));
        let mut right_slots = HashSet::new();
        let target_only = is_non_trivial
            && collect_right_only_slots(inner, other_schema, target_schema, &mut right_slots)
            && !right_slots.is_empty();
        let infallible = target_only
            && inner.is_infallible_with(Some(target_schema), false, &|_| false, Some((true, None)));
        let out_field = if infallible {
            inner
                .to_field(target_schema)
                .ok()
                .filter(|f| f.data_type != DataType::Null)
        } else {
            None
        };
        if let Some(out_field) = out_field {
            if let Some(existing) = candidates.iter_mut().find(|c| c.inner == *inner) {
                existing
                    .proj_indices
                    .push((proj_idx, alias_name.map(str::to_string)));
            } else {
                candidates.push(Candidate {
                    inner: inner.clone(),
                    out_field,
                    right_slots,
                    proj_indices: vec![(proj_idx, alias_name.map(str::to_string))],
                });
            }
        } else {
            collect_referenced_right_slots(expr, target_schema, &mut pinned_slots);
        }
    }

    if candidates.is_empty() {
        return None;
    }

    // Partition candidates into connected components over shared unpinned target slots.
    let mut slot_to_cands: HashMap<usize, Vec<usize>> = HashMap::new();
    for (ci, cand) in candidates.iter().enumerate() {
        for &slot in &cand.right_slots {
            if !pinned_slots.contains(&slot) {
                slot_to_cands.entry(slot).or_default().push(ci);
            }
        }
    }

    let mut visited = vec![false; candidates.len()];
    let mut pushed_cands = Vec::new();
    let mut freed_slots = HashSet::new();
    for start in 0..candidates.len() {
        if visited[start] {
            continue;
        }
        let mut stack = vec![start];
        visited[start] = true;
        let mut comp_cands = Vec::new();
        let mut comp_freed = HashSet::new();
        while let Some(ci) = stack.pop() {
            comp_cands.push(ci);
            for &slot in &candidates[ci].right_slots {
                if !pinned_slots.contains(&slot) && comp_freed.insert(slot) {
                    if let Some(neighbors) = slot_to_cands.get(&slot) {
                        for &ni in neighbors {
                            if !visited[ni] {
                                visited[ni] = true;
                                stack.push(ni);
                            }
                        }
                    }
                }
            }
        }
        if comp_freed.is_empty() {
            continue;
        }
        let saved_bytes: usize = comp_freed
            .iter()
            .map(|&s| target_schema.field(s).data_type.nominal_byte_width())
            .sum();
        let added_bytes: usize = comp_cands
            .iter()
            .map(|&ci| candidates[ci].out_field.data_type.nominal_byte_width())
            .sum();
        if saved_bytes > added_bytes {
            pushed_cands.extend(comp_cands);
            freed_slots.extend(comp_freed);
        }
    }

    if pushed_cands.is_empty() {
        return None;
    }
    pushed_cands.sort_unstable();

    let mut new_target_exprs = Vec::with_capacity(
        target_schema
            .len()
            .saturating_sub(freed_slots.len())
            .saturating_add(pushed_cands.len()),
    );
    let mut new_target_fields = Vec::with_capacity(new_target_exprs.capacity());
    for (slot, field) in target_schema.fields.iter().enumerate() {
        if !freed_slots.contains(&slot) {
            new_target_exprs.push(col_ref(field));
            new_target_fields.push(field.clone());
        }
    }

    let mut new_outer_exprs = exprs.to_vec();
    for ci in pushed_cands {
        let cand = &candidates[ci];
        let id = next_column_id();
        let name = format!("__narrow_{}", id.0);
        let field = Field::new(
            name.clone(),
            cand.out_field.data_type.clone(),
            cand.out_field.nullable,
        )
        .with_id(id);
        new_target_exprs.push(Expr::Alias {
            expr: Box::new(cand.inner.clone()),
            name,
        });
        for &(proj_idx, ref alias_name) in &cand.proj_indices {
            let col = col_ref(&field);
            new_outer_exprs[proj_idx] = match alias_name {
                Some(alias) => Expr::Alias {
                    expr: Box::new(col),
                    name: alias.clone(),
                },
                None => col,
            };
        }
        new_target_fields.push(field);
    }

    let new_target_schema = Schema::new(new_target_fields);
    let mut new_join_fields = Vec::with_capacity(other_schema.len() + new_target_schema.len());
    if target_is_left {
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
        new_join_fields.extend(other_schema.fields.iter().cloned());
    } else {
        new_join_fields.extend(other_schema.fields.iter().cloned());
        new_join_fields.extend(new_target_schema.fields.iter().cloned());
    }
    let new_join_schema = Schema::new(new_join_fields);

    Some((
        new_outer_exprs,
        new_target_exprs,
        new_target_schema,
        new_join_schema,
    ))
}

#[cfg(test)]
mod tests {
    use goose_ir::BinaryOp;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;

    use super::*;

    fn dec_field(name: &str, p: u8, s: i8) -> Field {
        Field::new(name, DataType::Decimal(p, s), false).with_id(next_column_id())
    }

    fn i64_field(name: &str) -> Field {
        Field::new(name, DataType::Int64, false).with_id(next_column_id())
    }

    #[test]
    fn pushes_infallible_narrowing_expr_and_skips_fallible_or_widening() {
        let lk = i64_field("lk");
        let rk = i64_field("rk");
        let a = dec_field("a", 15, 2);
        let b = dec_field("b", 15, 2);
        let c = dec_field("c", 15, 2);
        let d = dec_field("d", 15, 2);

        let left_schema = Schema::new(vec![lk.clone()]);
        let right_schema =
            Schema::new(vec![rk.clone(), a.clone(), b.clone(), c.clone(), d.clone()]);
        let mut join_fields = left_schema.fields.clone();
        join_fields.extend(right_schema.fields.clone());
        let join_schema = Schema::new(join_fields);

        let ab = Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Mul,
            right: Box::new(col_ref(&b)),
            data_type: DataType::Decimal(31, 4),
        };
        let cd = Expr::BinaryExpr {
            left: Box::new(col_ref(&c)),
            op: BinaryOp::Mul,
            right: Box::new(col_ref(&d)),
            data_type: DataType::Decimal(31, 4),
        };
        let amount = Expr::BinaryExpr {
            left: Box::new(ab),
            op: BinaryOp::Sub,
            right: Box::new(cd),
            data_type: DataType::Decimal(32, 4),
        };
        let out_schema = Schema::new(vec![
            lk.clone(),
            Field::new("amount", DataType::Decimal(32, 4), false).with_id(next_column_id()),
        ]);

        // 1. Inner join with 4 Decimal128 cols (64B) collapsed to 1 Decimal128 (16B) on right.
        let plan = LogicalPlan::Project {
            exprs: vec![
                col_ref(&lk),
                Expr::Alias {
                    expr: Box::new(amount.clone()),
                    name: "amount".to_string(),
                },
            ],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        let (opt, changed) = NarrowJoinProject.optimize(plan).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &opt else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join { right, .. } = input.as_ref() else {
            panic!("expected Inner Join");
        };
        // Right side narrowed from 5 cols (rk + a,b,c,d) to 2 cols (rk + __narrow_*).
        assert_eq!(right.schema().len(), 2);

        // 2. Fallible expression (division by column) must NOT be pushed.
        let div = Expr::BinaryExpr {
            left: Box::new(col_ref(&a)),
            op: BinaryOp::Div,
            right: Box::new(col_ref(&b)),
            data_type: DataType::Float64,
        };
        let fallible_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), div],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: Schema::new(vec![
                lk.clone(),
                Field::new("q", DataType::Float64, true).with_id(next_column_id()),
            ]),
        };
        let (_, changed) = NarrowJoinProject.optimize(fallible_plan).unwrap();
        assert!(!changed);

        // 3. Outer join must NOT push.
        let outer_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount.clone()],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "l",
                    left_schema.clone(),
                ))),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "r",
                    right_schema.clone(),
                ))),
                join_type: JoinType::Left,
                on: vec![(col_ref(&lk), col_ref(&rk))],
                filter: None,
                schema: join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        let (_, changed) = NarrowJoinProject.optimize(outer_plan).unwrap();
        assert!(!changed);

        // 4. Joined left subtree narrows against unfiltered right scan, but NOT when right is
        //    filtered.
        let inner_join = LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r1",
                Schema::new(vec![rk.clone(), a.clone(), b.clone()]),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r2",
                Schema::new(vec![c.clone(), d.clone()]),
            ))),
            join_type: JoinType::Inner,
            on: vec![],
            filter: None,
            schema: right_schema.clone(),
        };
        let mut flipped_join_fields = right_schema.fields.clone();
        flipped_join_fields.extend(left_schema.fields.clone());
        let flipped_join_schema = Schema::new(flipped_join_fields);
        let mut filtered_right = TableScanSpec::new("l", left_schema.clone());
        filtered_right.filters.push(Expr::BinaryExpr {
            left: Box::new(col_ref(&lk)),
            op: BinaryOp::Gt,
            right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
            data_type: DataType::Boolean,
        });
        let filtered_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount.clone()],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(inner_join.clone()),
                right: Box::new(LogicalPlan::TableScan(filtered_right)),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&rk), col_ref(&lk))],
                filter: None,
                schema: flipped_join_schema.clone(),
            }),
            schema: out_schema.clone(),
        };
        assert!(!NarrowJoinProject.optimize(filtered_plan).unwrap().1);

        let unfiltered_plan = LogicalPlan::Project {
            exprs: vec![col_ref(&lk), amount],
            input: Box::new(LogicalPlan::Join {
                left: Box::new(inner_join),
                right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("l", left_schema))),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&rk), col_ref(&lk))],
                filter: None,
                schema: flipped_join_schema,
            }),
            schema: out_schema,
        };
        let (opt_left, changed) = NarrowJoinProject.optimize(unfiltered_plan).unwrap();
        assert!(changed);
        let LogicalPlan::Project { input, .. } = &opt_left else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join { left, .. } = input.as_ref() else {
            panic!("expected Inner Join");
        };
        assert_eq!(left.schema().len(), 2);
    }
}
