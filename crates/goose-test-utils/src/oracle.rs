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

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_dataframe::SessionContext;
use goose_function::FuncRegistry;
use goose_ir::AggFunc;
use goose_ir::AsofJoinType;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::UnaryOp;

use crate::TestUtilError;

mod scalar_ref;

thread_local! {
    static ORACLE_CTES: std::cell::RefCell<HashMap<u64, Vec<Vec<ScalarValue>>>> =
        std::cell::RefCell::new(HashMap::new());
}

fn oracle_cte_lookup(id: u64) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    ORACLE_CTES.with(|cell| {
        cell.borrow().get(&id).cloned().ok_or_else(|| {
            exn::Exn::new(TestUtilError::internal(format!(
                "Oracle: missing CTE definition {id}"
            )))
        })
    })
}

/// Simple, obviously-correct row-by-row reference evaluator on raw `LogicalPlan`
/// (bypasses optimizer, physical planner, and vectorized kernels) for differential testing.
#[stacksafe::stacksafe]
pub fn eval_oracle(
    plan: &LogicalPlan,
    ctx: &SessionContext,
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            let ts = ctx.catalog().get(&spec.table_name).ok_or_else(|| {
                TestUtilError::table_not_found(format!(
                    "Oracle: table '{}' not found",
                    spec.table_name
                ))
            })?;
            // The logical scan can address virtual columns beyond the source's visible schema.
            // Keep the scan's column order while leaving predicate evaluation to the oracle.
            let projection = spec
                .projection
                .clone()
                .unwrap_or_else(|| (0..spec.schema.len()).collect());
            let (morsels, _) = ts
                .plan_morsels(Some(&projection), &[], 65_536)
                .map_err(TestUtilError::from_io)?;
            let mut rows = Vec::new();
            for m in &morsels {
                let batches = ts.read_morsel(m, 4096).map_err(TestUtilError::from_io)?;
                for b in batches {
                    let c = b.compact();
                    for r in 0..c.num_rows {
                        rows.push(c.get_row(r));
                    }
                }
            }
            if let Some(lim) = spec.limit {
                rows.truncate(lim);
            }
            Ok(rows)
        }
        LogicalPlan::Values { rows, .. } => Ok(rows.clone()),
        LogicalPlan::EmptyRelation {
            produce_one_row, ..
        } => {
            if *produce_one_row {
                Ok(vec![vec![]])
            } else {
                Ok(vec![])
            }
        }
        LogicalPlan::Unnest {
            outer_on,
            input,
            exprs,
            fields,
        } => {
            use goose_ir::variant::VariantRef;
            let schema = input.schema();
            let mut out = Vec::new();
            let output_schema = plan.schema();
            for row in eval_oracle(input, ctx)? {
                let start = out.len();
                let values = exprs
                    .iter()
                    .map(|expr| eval_expr(Some(ctx), expr, &schema, &row))
                    .collect::<Result<Vec<_>, _>>()?;
                let arrays = values
                    .iter()
                    .map(|value| match value {
                        ScalarValue::Variant(v) => match v.as_ref() {
                            VariantRef::Array(array) => Ok(Some(array)),
                            VariantRef::JsonNull => Ok(None),
                            _ => Err(TestUtilError::type_mismatch("UNNEST expects array values")),
                        },
                        ScalarValue::Null(_) => Ok(None),
                        _ => Err(TestUtilError::type_mismatch("UNNEST expects array values")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let len = arrays.iter().flatten().map(|a| a.len()).max().unwrap_or(0);
                for index in 0..len {
                    let mut expanded = row.clone();
                    expanded.extend(arrays.iter().map(|array| {
                        array
                            .as_ref()
                            .and_then(|a| a.get(index))
                            .map_or(ScalarValue::Null(DataType::Variant), |v| {
                                ScalarValue::Variant(v.to_owned())
                            })
                    }));
                    if fields.len() > arrays.len() {
                        expanded.push(ScalarValue::Int64((index + 1) as i64));
                    }
                    if let Some(on) = outer_on {
                        if eval_expr(Some(ctx), on, &output_schema, &expanded)?
                            != ScalarValue::Boolean(true)
                        {
                            continue;
                        }
                    }
                    out.push(expanded);
                }
                if outer_on.is_some() && out.len() == start {
                    let mut expanded = row;
                    expanded.extend(
                        fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone())),
                    );
                    out.push(expanded);
                }
            }
            Ok(out)
        }
        LogicalPlan::Expand {
            input, projections, ..
        } => {
            let schema = input.schema();
            let mut out = vec![];
            for row in eval_oracle(input, ctx)? {
                for set in projections {
                    out.push(
                        set.iter()
                            .map(|e| eval_expr(Some(ctx), e, &schema, &row))
                            .collect::<Result<Vec<_>, _>>()?,
                    );
                }
            }
            Ok(out)
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            ..
        } => {
            let rows = eval_oracle(input, ctx)?;
            oracle_windows(ctx, rows, &input.schema(), window_exprs, *partition_limit)
        }
        LogicalPlan::WithCtes { ctes, body } => {
            struct Restore(Vec<(u64, Option<Vec<Vec<ScalarValue>>>)>);
            impl Drop for Restore {
                fn drop(&mut self) {
                    ORACLE_CTES.with(|cell| {
                        let mut map = cell.borrow_mut();
                        for (id, prev) in self.0.drain(..).rev() {
                            if let Some(rows) = prev {
                                map.insert(id, rows);
                            } else {
                                map.remove(&id);
                            }
                        }
                    });
                }
            }
            let mut guard = Restore(Vec::with_capacity(ctes.len()));
            for cte in ctes {
                let rows = eval_oracle(&cte.plan, ctx)?;
                let prev = ORACLE_CTES.with(|cell| cell.borrow_mut().insert(cte.id, rows));
                guard.0.push((cte.id, prev));
            }
            eval_oracle(body, ctx)
        }
        LogicalPlan::CteRef { id, .. } => oracle_cte_lookup(*id),
        LogicalPlan::SubqueryAlias { input, .. } => eval_oracle(input, ctx),
        LogicalPlan::Sink { .. } => Err(TestUtilError::invalid_sql(
            "Oracle does not execute side-effecting Sink plans",
        )
        .into()),
        LogicalPlan::Filter { input, predicate } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            let mut out = Vec::new();
            for r in rows {
                if matches!(
                    eval_expr(Some(ctx), predicate, &in_schema, &r)?,
                    ScalarValue::Boolean(true)
                ) {
                    out.push(r);
                }
            }
            Ok(out)
        }
        LogicalPlan::Project { input, exprs, .. } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let mut pr = Vec::with_capacity(exprs.len());
                for e in exprs {
                    pr.push(eval_expr(Some(ctx), e, &in_schema, &r)?);
                }
                out.push(pr);
            }
            Ok(out)
        }
        LogicalPlan::Aggregate {
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => {
            let in_schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            if group_exprs.is_empty() {
                let mut out_row = Vec::with_capacity(aggr_exprs.len());
                for a in aggr_exprs {
                    out_row.push(eval_oracle_agg(ctx, a, &in_schema, &rows)?);
                }
                return Ok(vec![out_row]);
            }
            let mut groups: Vec<(Vec<ScalarValue>, Vec<Vec<ScalarValue>>)> = Vec::new();
            let mut key_to_idx: HashMap<Vec<ScalarValue>, usize> = HashMap::new();
            for r in rows {
                let mut gk = Vec::with_capacity(group_exprs.len());
                for g in group_exprs {
                    gk.push(eval_expr(Some(ctx), g, &in_schema, &r)?);
                }
                if let Some(&idx) = key_to_idx.get(&gk) {
                    groups[idx].1.push(r);
                } else {
                    let idx = groups.len();
                    key_to_idx.insert(gk.clone(), idx);
                    groups.push((gk, vec![r]));
                }
            }
            for key in default_groups {
                if !key_to_idx.contains_key(key) {
                    groups.push((key.clone(), vec![]));
                }
            }
            let mut out = Vec::with_capacity(groups.len());
            for (gk, grp_rows) in groups {
                let mut out_row = gk;
                for a in aggr_exprs {
                    out_row.push(eval_oracle_agg(ctx, a, &in_schema, &grp_rows)?);
                }
                out.push(out_row);
            }
            Ok(out)
        }
        LogicalPlan::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            match_op,
            ..
        } => {
            let ls = left.schema();
            let rs = right.schema();
            let left = eval_oracle(left, ctx)?;
            let right = eval_oracle(right, ctx)?;
            let mut rows = Vec::new();
            for mut l in left {
                let lt = eval_expr(Some(ctx), left_time, &ls, &l)?;
                let mut best: Option<(&Vec<ScalarValue>, ScalarValue)> = None;
                for r in &right {
                    let rt = eval_expr(Some(ctx), right_time, &rs, r)?;
                    if !lt.sql_partial_cmp(&rt).is_some_and(|o| match_op.matches(o)) {
                        continue;
                    }
                    let mut equal = true;
                    for (le, re) in on {
                        let lk = eval_expr(Some(ctx), le, &ls, &l)?;
                        let rk = eval_expr(Some(ctx), re, &rs, r)?;
                        if lk.sql_partial_cmp(&rk) != Some(Ordering::Equal) {
                            equal = false;
                            break;
                        }
                    }
                    let improves = best.as_ref().is_none_or(|(_, bt)| {
                        rt.sql_partial_cmp(bt).is_some_and(|o| {
                            if match_op.is_backward() {
                                o.is_gt()
                            } else {
                                o.is_lt()
                            }
                        })
                    });
                    if equal && improves {
                        best = Some((r, rt));
                    }
                }
                if let Some((matched, _)) = best {
                    l.extend(matched.iter().cloned());
                    rows.push(l);
                } else if *join_type == AsofJoinType::Left {
                    l.extend(
                        rs.fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone())),
                    );
                    rows.push(l);
                }
            }
            Ok(rows)
        }
        LogicalPlan::Join {
            left,
            right,
            join_type,
            on,
            filter,
            ..
        } => {
            let l_schema = left.schema();
            let r_schema = right.schema();
            let combined_schema = l_schema.merge(&r_schema);
            let l_rows = eval_oracle(left, ctx)?;
            let r_rows = eval_oracle(right, ctx)?;
            let mut out = Vec::new();
            let mut r_matched = vec![false; r_rows.len()];

            if join_type.appends_subquery_value() {
                for left in &l_rows {
                    let mut matches = Vec::new();
                    let mut unknown = false;
                    for right in &r_rows {
                        let mut domain = true;
                        let mut membership = Some(true);
                        for (i, (l, r)) in on.iter().enumerate() {
                            let l = eval_expr(Some(ctx), l, &l_schema, left)?;
                            let r = eval_expr(Some(ctx), r, &r_schema, right)?;
                            let eq = l.sql_partial_cmp(&r).map(|o| o.is_eq());
                            if *join_type == JoinType::LeftMarkIn && i + 1 == on.len() {
                                membership = eq;
                            } else {
                                domain &= eq == Some(true);
                            }
                        }
                        let combined = [left.as_slice(), right.as_slice()].concat();
                        if domain
                            && filter
                                .as_ref()
                                .map(|f| eval_expr(Some(ctx), f, &combined_schema, &combined))
                                .transpose()?
                                .is_none_or(|v| v == ScalarValue::Boolean(true))
                        {
                            unknown |= membership.is_none();
                            if membership == Some(true) {
                                matches.push(right);
                            }
                        }
                    }
                    let result = match join_type {
                        JoinType::Single => match matches.as_slice() {
                            [] => ScalarValue::Null(r_schema.field(0).data_type.clone()),
                            [r] => r[0].clone(),
                            _ => {
                                return Err(TestUtilError::invalid_sql(
                                    "Scalar subquery returned more than one row",
                                )
                                .into())
                            }
                        },
                        JoinType::LeftMarkIn if matches.is_empty() && unknown => {
                            ScalarValue::Null(DataType::Boolean)
                        }
                        _ => ScalarValue::Boolean(!matches.is_empty()),
                    };
                    let mut row = left.clone();
                    row.push(result);
                    out.push(row);
                }
                return Ok(out);
            }
            for lr in &l_rows {
                let mut l_any = false;
                for (ri, rr) in r_rows.iter().enumerate() {
                    let mut eq_ok = true;
                    for (le, re) in on {
                        let lv = eval_expr(Some(ctx), le, &l_schema, lr)?;
                        let rv = eval_expr(Some(ctx), re, &r_schema, rr)?;
                        if lv.is_null()
                            || rv.is_null()
                            || !lv.sql_partial_cmp(&rv).is_some_and(|o| o.is_eq())
                        {
                            eq_ok = false;
                            break;
                        }
                    }
                    if !eq_ok {
                        continue;
                    }
                    let mut comb = lr.clone();
                    comb.extend(rr.iter().cloned());
                    let flt_ok = match filter {
                        Some(f) => matches!(
                            eval_expr(Some(ctx), f, &combined_schema, &comb)?,
                            ScalarValue::Boolean(true)
                        ),
                        None => true,
                    };
                    if !flt_ok {
                        continue;
                    }
                    l_any = true;
                    r_matched[ri] = true;
                    match join_type {
                        JoinType::Full
                        | JoinType::Inner
                        | JoinType::Left
                        | JoinType::Right
                        | JoinType::Cross => {
                            out.push(comb);
                        }
                        JoinType::LeftSemi => {
                            out.push(lr.clone());
                            break;
                        }
                        JoinType::LeftAnti => break,
                        JoinType::RightSemi => {}
                        JoinType::Single | JoinType::LeftMarkIn | JoinType::LeftMark => {
                            unreachable!()
                        }
                    }
                }
                if !l_any {
                    match join_type {
                        JoinType::Full | JoinType::Left => {
                            let mut row = lr.clone();
                            for f in &r_schema.fields {
                                row.push(ScalarValue::Null(f.data_type.clone()));
                            }
                            out.push(row);
                        }
                        JoinType::LeftAnti => out.push(lr.clone()),
                        _ => {}
                    }
                }
            }

            if matches!(join_type, JoinType::Right | JoinType::Full) {
                for (ri, rr) in r_rows.iter().enumerate() {
                    if !r_matched[ri] {
                        let mut row: Vec<ScalarValue> = l_schema
                            .fields
                            .iter()
                            .map(|f| ScalarValue::Null(f.data_type.clone()))
                            .collect();
                        row.extend(rr.iter().cloned());
                        out.push(row);
                    }
                }
            }
            if *join_type == JoinType::RightSemi {
                out.extend(
                    r_rows
                        .iter()
                        .zip(&r_matched)
                        .filter(|(_, &matched)| matched)
                        .map(|(rr, _)| rr.clone()),
                );
            }
            Ok(out)
        }
        LogicalPlan::Sort { input, exprs } => {
            let schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            sort_oracle_rows(ctx, rows, &schema, exprs)
        }
        LogicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => {
            let schema = input.schema();
            let rows = eval_oracle(input, ctx)?;
            let mut sorted = sort_oracle_rows(ctx, rows, &schema, exprs)?;
            sorted.truncate(*fetch);
            Ok(sorted)
        }
        LogicalPlan::Limit { input, skip, fetch } => {
            let rows = eval_oracle(input, ctx)?;
            let iter = rows.into_iter().skip(*skip);
            Ok(match fetch {
                Some(f) => iter.take(*f).collect(),
                None => iter.collect(),
            })
        }
        LogicalPlan::Distinct { input } => {
            let rows = eval_oracle(input, ctx)?;
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for r in rows {
                if seen.insert(r.clone()) {
                    out.push(r);
                }
            }
            Ok(out)
        }
        LogicalPlan::SetOperation {
            inputs, op, all, ..
        } => {
            let left = eval_oracle(&inputs[0], ctx)?;
            let mut right = eval_oracle(&inputs[1], ctx)?;
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for row in left {
                if !all && !seen.insert(row.clone()) {
                    continue;
                }
                let hit = right.iter().position(|r| r == &row);
                if let Some(i) = hit {
                    right.swap_remove(i);
                }
                if hit.is_some() == (*op == goose_ir::SetOp::Intersect) {
                    out.push(row);
                }
            }
            Ok(out)
        }
        LogicalPlan::Union { inputs, all, .. } => {
            let mut out = Vec::new();
            for inp in inputs {
                out.extend(eval_oracle(inp, ctx)?);
            }
            if !all {
                let mut seen = HashSet::new();
                out.retain(|r| seen.insert(r.clone()));
            }
            Ok(out)
        }
    }
}

fn sort_oracle_rows(
    ctx: &SessionContext,
    mut rows: Vec<Vec<ScalarValue>>,
    schema: &Schema,
    exprs: &[SortExpr],
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    let mut keyed: Vec<(Vec<ScalarValue>, Vec<ScalarValue>)> = Vec::with_capacity(rows.len());
    for r in rows.drain(..) {
        let mut keys = Vec::with_capacity(exprs.len());
        for s in exprs {
            keys.push(eval_expr(Some(ctx), &s.expr, schema, &r)?);
        }
        keyed.push((keys, r));
    }
    keyed.sort_by(|(ka, _), (kb, _)| compare_order_keys(ka, kb, exprs));
    Ok(keyed.into_iter().map(|(_, r)| r).collect())
}

fn compare_order_keys(ka: &[ScalarValue], kb: &[ScalarValue], exprs: &[SortExpr]) -> Ordering {
    for (i, se) in exprs.iter().enumerate() {
        let ord = match (ka[i].is_null(), kb[i].is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if se.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if se.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let base = ka[i]
                    .sql_partial_cmp(&kb[i])
                    .unwrap_or_else(|| ka[i].cmp(&kb[i]));
                if se.asc {
                    base
                } else {
                    base.reverse()
                }
            }
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

fn oracle_windows(
    ctx: &SessionContext,
    rows: Vec<Vec<ScalarValue>>,
    schema: &Schema,
    windows: &[goose_ir::WindowExpr],
    limit: Option<usize>,
) -> exn::Result<Vec<Vec<ScalarValue>>, TestUtilError> {
    use goose_ir::WindowFrameBound as B;
    use goose_ir::WindowFrameUnits;
    use goose_ir::WindowFunc;
    let mut output = rows.clone();
    let mut keep = vec![true; rows.len()];
    let prefix = goose_ir::WindowExpr::prefix_function(windows);
    for w in windows {
        let mut groups: HashMap<Vec<ScalarValue>, Vec<(Vec<ScalarValue>, usize)>> = HashMap::new();
        for (i, row) in rows.iter().enumerate() {
            let eval = |e: &Expr| eval_expr(Some(ctx), e, schema, row);
            let partition = w
                .partition_by
                .iter()
                .map(eval)
                .collect::<Result<Vec<_>, _>>()?;
            let order = w
                .order_by
                .iter()
                .map(|s| eval(&s.expr))
                .collect::<Result<Vec<_>, _>>()?;
            groups.entry(partition).or_default().push((order, i));
        }
        for sorted in groups.values_mut() {
            sorted.sort_by(|a, b| compare_order_keys(&a.0, &b.0, &w.order_by));
            let mut rank = 1;
            let mut dense = 1;
            for (i, (key, id)) in sorted.iter().enumerate() {
                if i > 0
                    && compare_order_keys(&sorted[i - 1].0, key, &w.order_by) != Ordering::Equal
                {
                    rank = i + 1;
                    dense += 1;
                }
                let value = if w.func.is_offset() {
                    let offset = w
                        .args
                        .get(1)
                        .map(|arg| eval_expr(Some(ctx), arg, schema, &rows[*id]))
                        .transpose()?
                        .unwrap_or(ScalarValue::Int64(1));
                    match offset {
                        ScalarValue::Int64(n) if n >= 0 => {
                            let out = if w.func == WindowFunc::Lag {
                                i.checked_sub(n as usize)
                            } else {
                                i.checked_add(n as usize)
                            };
                            if let Some((_, source)) = out.and_then(|i| sorted.get(i)) {
                                eval_expr(Some(ctx), &w.args[0], schema, &rows[*source])?
                            } else if let Some(default) = w.args.get(2) {
                                eval_expr(Some(ctx), default, schema, &rows[*id])?
                            } else {
                                ScalarValue::Null(w.get_type())
                            }
                        }
                        ScalarValue::Null(_) => ScalarValue::Null(w.get_type()),
                        _ => exn::bail!(TestUtilError::invalid_sql(
                            "Window offset must be non-negative"
                        )),
                    }
                } else if !w.func.is_rank() {
                    let mut frame_rows = Vec::new();
                    // For RANGE, compare each candidate to the current row in sort order.
                    // For ROWS, test signed distances directly, including off-partition bounds.
                    let delta = |b: B| match b {
                        B::CurrentRow => 0,
                        B::Preceding(n) => -i128::from(n),
                        B::Following(n) => i128::from(n),
                        B::UnboundedPreceding => i128::MIN,
                        B::UnboundedFollowing => i128::MAX,
                    };
                    let start = w.frame.map_or(B::UnboundedPreceding, |f| f.start);
                    let end = w.frame.map_or(B::CurrentRow, |f| f.end);
                    for (j, (key_j, id_j)) in sorted.iter().enumerate() {
                        let distance = if w.frame.is_some_and(|f| f.units == WindowFrameUnits::Rows)
                        {
                            j as i128 - i as i128
                        } else {
                            match compare_order_keys(key_j, key, &w.order_by) {
                                Ordering::Less => -1,
                                Ordering::Equal => 0,
                                Ordering::Greater => 1,
                            }
                        };
                        if distance >= delta(start) && distance <= delta(end) {
                            frame_rows.push(rows[*id_j].clone());
                        }
                    }
                    if let Some(func) = w.func.aggregate() {
                        eval_oracle_agg(
                            ctx,
                            &Expr::Aggregate {
                                func,
                                args: w.args.clone(),

                                order_by: Vec::new(),
                                distinct: false,
                                filter: w.filter.clone(),
                                data_type: w.get_type(),
                            },
                            schema,
                            &frame_rows,
                        )?
                    } else {
                        let frame_row = if w.func == WindowFunc::FirstValue {
                            frame_rows.first()
                        } else {
                            frame_rows.last()
                        };
                        if let Some(row) = frame_row {
                            eval_expr(Some(ctx), &w.args[0], schema, row)?
                        } else {
                            ScalarValue::Null(w.get_type())
                        }
                    }
                } else {
                    let number = match w.func {
                        WindowFunc::RowNumber => i + 1,
                        WindowFunc::Rank => rank,
                        WindowFunc::DenseRank => dense,
                        _ => unreachable!(),
                    };
                    let boundary = match prefix {
                        Some(WindowFunc::DenseRank) => dense,
                        Some(WindowFunc::Rank) => rank,
                        _ => i + 1,
                    };
                    if limit.is_some_and(|k| boundary > k) {
                        keep[*id] = false;
                    }
                    ScalarValue::Int64(number as i64)
                };
                output[*id].push(value);
            }
        }
    }
    Ok(output
        .into_iter()
        .zip(keep)
        .filter_map(|(r, keep)| keep.then_some(r))
        .collect())
}

fn eval_oracle_agg(
    ctx: &SessionContext,
    expr: &Expr,
    schema: &Schema,
    rows: &[Vec<ScalarValue>],
) -> exn::Result<ScalarValue, TestUtilError> {
    let Expr::Aggregate {
        func,
        args,
        distinct,
        order_by,
        filter,
        ..
    } = expr
    else {
        return Err(TestUtilError::invalid_sql(format!("Expected aggregate, got {expr}")).into());
    };
    let mut vals = Vec::new();
    let mut extras = Vec::new();
    let mut selected = 0_i64;
    let mut input = Vec::new();
    for r in rows {
        if let Some(predicate) = filter {
            if eval_expr(Some(ctx), predicate, schema, r)? != ScalarValue::Boolean(true) {
                continue;
            }
        }
        let keys = order_by
            .iter()
            .map(|key| eval_expr(Some(ctx), &key.expr, schema, r))
            .collect::<exn::Result<Vec<_>, _>>()?;
        input.push((keys, r));
    }
    if !order_by.is_empty() {
        input.sort_by(|(a, _), (b, _)| {
            for ((a, b), order) in a.iter().zip(b).zip(order_by) {
                let cmp = if a.is_null() || b.is_null() {
                    if order.nulls_first {
                        b.is_null().cmp(&a.is_null())
                    } else {
                        a.is_null().cmp(&b.is_null())
                    }
                } else if order.asc {
                    a.cmp(b)
                } else {
                    b.cmp(a)
                };
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    for (_, r) in input {
        selected += 1;
        if let Some(arg) = args.first() {
            let v = eval_expr(Some(ctx), arg, schema, r)?;
            if let Some(extra) = args.get(1) {
                let value = eval_expr(Some(ctx), extra, schema, r)?;
                if !v.is_null() {
                    extras.push(value);
                }
            }
            if !v.is_null() || *func == AggFunc::ArrayAgg {
                vals.push(v);
            }
        }
    }
    if *func == AggFunc::Count && args.is_empty() {
        return Ok(ScalarValue::Int64(selected));
    }
    if *distinct {
        let mut seen = HashSet::new();
        vals.retain(|v| seen.insert(v.clone()));
    }
    let out_dt = expr.data_type(schema).map_err(TestUtilError::from_ir)?;
    match func {
        AggFunc::AnyValue => Ok(vals.into_iter().next().unwrap_or(ScalarValue::Null(out_dt))),
        AggFunc::BoolAnd | AggFunc::BoolOr if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::BoolAnd => Ok(ScalarValue::Boolean(
            vals.iter().all(|v| *v == ScalarValue::Boolean(true)),
        )),
        AggFunc::BoolOr => Ok(ScalarValue::Boolean(
            vals.contains(&ScalarValue::Boolean(true)),
        )),
        AggFunc::ArgMax | AggFunc::ArgMin => {
            let mut best: Option<(ScalarValue, ScalarValue)> = None;
            for (value, key) in vals.into_iter().zip(extras) {
                if !key.is_null()
                    && best.as_ref().is_none_or(|(_, current)| {
                        if *func == AggFunc::ArgMin {
                            key < *current
                        } else {
                            key > *current
                        }
                    })
                {
                    best = Some((value, key));
                }
            }
            Ok(best.map_or(ScalarValue::Null(out_dt), |(value, _)| value))
        }
        AggFunc::StringAgg if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::StringAgg => {
            let mut output = String::new();
            for (i, value) in vals.into_iter().enumerate() {
                if i > 0 {
                    match extras.get(i) {
                        Some(ScalarValue::Utf8(sep)) => output.push_str(sep),
                        None => output.push(','),
                        _ => {}
                    }
                }
                if let ScalarValue::Utf8(s) = value {
                    output.push_str(&s);
                }
            }
            Ok(ScalarValue::Utf8(output))
        }
        AggFunc::ArrayAgg if vals.is_empty() => Ok(ScalarValue::Null(out_dt)),
        AggFunc::ArrayAgg => {
            let mut result = goose_ir::VariantBuilder::new();
            result.begin_array();
            for val in vals {
                result.add_scalar(&val).unwrap();
            }
            result.end_array().unwrap();
            Ok(ScalarValue::Variant(result.finish().unwrap()))
        }
        AggFunc::ApproxCountDistinct => {
            // Use exact distinct cardinality as the reference for approximate estimates.
            Ok(ScalarValue::Int64(
                vals.into_iter().collect::<HashSet<_>>().len() as i64,
            ))
        }
        AggFunc::PercentileDisc => {
            if vals.is_empty() || extras.first().is_some_and(ScalarValue::is_null) {
                return Ok(ScalarValue::Null(out_dt));
            }
            let Some(ScalarValue::Float64(q)) = extras.first() else {
                exn::bail!(TestUtilError::invalid_sql("Expected a discrete quantile"));
            };
            let index = (1..=vals.len())
                .position(|rank| rank as f64 / vals.len() as f64 >= *q)
                .unwrap_or(vals.len() - 1);
            Ok(vals[index].clone())
        }
        AggFunc::Mode => {
            let mut winner = ScalarValue::Null(out_dt);
            let mut max = 0;
            for group in vals.chunk_by(|a, b| a == b) {
                if group.len() > max {
                    max = group.len();
                    winner = group[0].clone();
                }
            }
            Ok(winner)
        }
        AggFunc::Median | AggFunc::PercentileCont => {
            if extras.first().is_some_and(ScalarValue::is_null) {
                return Ok(ScalarValue::Null(out_dt));
            }
            let mut values = vals
                .iter()
                .filter_map(|v| match v.cast_to(&DataType::Float64).ok()? {
                    ScalarValue::Float64(f) if f.is_finite() => Some(f),
                    _ => None,
                })
                .collect::<Vec<_>>();
            values.sort_unstable_by(f64::total_cmp);
            if values.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let q = match extras.first() {
                Some(ScalarValue::Float64(q)) => *q,
                _ => 0.5,
            };
            let rank = q * (values.len() - 1) as f64;
            let lo = values[rank.floor() as usize];
            let hi = values[rank.ceil() as usize];
            Ok(ScalarValue::Float64(
                lo * (1.0 - rank.fract()) + hi * rank.fract(),
            ))
        }
        AggFunc::Count => Ok(ScalarValue::Int64(vals.len() as i64)),
        AggFunc::Sum => {
            if vals.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            match out_dt {
                DataType::Decimal(p, s) => {
                    let sum = vals.iter().try_fold(0i128, |a, v| {
                        if let ScalarValue::Decimal128(c, ..) = v {
                            a.checked_add(*c)
                                .ok_or_else(|| TestUtilError::overflow("SUM overflow"))
                        } else {
                            Err(TestUtilError::type_mismatch("Expected decimal"))
                        }
                    })?;
                    goose_ir::decimal::checked(sum, p, s).map_err(TestUtilError::from_ir)
                }
                DataType::UInt64 => {
                    let sum = vals.iter().try_fold(0u64, |sum, value| {
                        let next = value
                            .as_integer()
                            .and_then(|n| u64::try_from(n).ok())
                            .ok_or_else(|| {
                                TestUtilError::type_mismatch("Expected unsigned integer")
                            })?;
                        sum.checked_add(next)
                            .ok_or_else(|| TestUtilError::overflow("Unsigned SUM overflow"))
                    })?;
                    Ok(ScalarValue::UInt64(sum))
                }
                DataType::Int64 | DataType::Int32 => {
                    let sum = vals.into_iter().try_fold(0i128, |sum, value| {
                        let add = value.as_integer().ok_or_else(|| {
                            TestUtilError::type_mismatch("Expected signed integer")
                        })?;
                        Ok::<_, TestUtilError>(sum.saturating_add(add))
                    })?;
                    let sum = i64::try_from(sum)
                        .map_err(|_| TestUtilError::overflow("Integer SUM overflow"))?;
                    Ok(ScalarValue::Int64(sum))
                }
                _ => {
                    let s: f64 = vals
                        .into_iter()
                        .map(|v| match v {
                            ScalarValue::Decimal128(x, _, s) => x as f64 / 10f64.powi(s.into()),
                            ScalarValue::Float64(x) => x,
                            ScalarValue::Float32(x) => x as f64,
                            ScalarValue::Int64(x) => x as f64,
                            ScalarValue::Int32(x) => x as f64,
                            _ => v.as_integer().map_or(0.0, |n| n as f64),
                        })
                        .sum();
                    Ok(ScalarValue::Float64(s))
                }
            }
        }
        AggFunc::StddevSampCentered
        | AggFunc::StddevPop
        | AggFunc::VarSamp
        | AggFunc::VarPop
        | AggFunc::Corr
        | AggFunc::CovarPop
        | AggFunc::CovarSamp => {
            let raw: Vec<_> = vals
                .iter()
                .enumerate()
                .filter_map(|(i, x)| {
                    let y = if func.uses_pairs() { extras.get(i)? } else { x };
                    (!y.is_null()).then_some((x, y))
                })
                .collect();
            let Some(&(ox, oy)) = raw.first() else {
                return Ok(ScalarValue::Null(out_dt));
            };
            let relative = |v: &ScalarValue, origin: &ScalarValue| -> Option<f64> {
                let difference = |a: i128, b: i128| {
                    if a >= b {
                        a.abs_diff(b) as f64
                    } else {
                        -(b.abs_diff(a) as f64)
                    }
                };
                match (v, origin) {
                    (ScalarValue::Decimal128(a, _, s), ScalarValue::Decimal128(b, _, t))
                        if s == t =>
                    {
                        Some(difference(*a, *b) / 10_f64.powi(i32::from(*s)))
                    }
                    _ if v.as_integer().is_some() => {
                        Some(difference(v.as_integer()?, origin.as_integer()?))
                    }
                    _ => match v.cast_to(&DataType::Float64).ok()? {
                        ScalarValue::Float64(x) => Some(x),
                        _ => None,
                    },
                }
            };
            let pairs: Vec<_> = raw
                .into_iter()
                .filter_map(|(x, y)| Some((relative(x, ox)?, relative(y, oy)?)))
                .collect();
            let n = pairs.len() as f64;
            if pairs.is_empty() {
                return Ok(ScalarValue::Null(out_dt));
            }
            let x = pairs.iter().map(|p| p.0).sum::<f64>() / n;
            let y = pairs.iter().map(|p| p.1).sum::<f64>() / n;
            let xx = pairs.iter().map(|p| (p.0 - x).powi(2)).sum::<f64>();
            let yy = pairs.iter().map(|p| (p.1 - y).powi(2)).sum::<f64>();
            let xy = pairs.iter().map(|p| (p.0 - x) * (p.1 - y)).sum::<f64>();
            let result = match func {
                AggFunc::StddevSampCentered if n > 1.0 => (xx / (n - 1.0)).sqrt(),
                AggFunc::StddevPop => (xx / n).sqrt(),
                AggFunc::VarPop => xx / n,
                AggFunc::CovarPop => xy / n,
                AggFunc::VarSamp if n > 1.0 => xx / (n - 1.0),
                AggFunc::CovarSamp if n > 1.0 => xy / (n - 1.0),
                AggFunc::Corr if n > 1.0 && xx > 0.0 && yy > 0.0 => xy / xx.sqrt() / yy.sqrt(),
                _ => return Ok(ScalarValue::Null(out_dt)),
            };
            Ok(ScalarValue::Float64(result))
        }
        AggFunc::StddevSamp => {
            if vals.len() < 2 {
                return Ok(ScalarValue::Null(DataType::Float64));
            }
            let xs = vals
                .iter()
                .map(|x| {
                    match x
                        .cast_to(&DataType::Float64)
                        .map_err(TestUtilError::from_ir)?
                    {
                        ScalarValue::Float64(x) => Ok(x),
                        _ => Err(TestUtilError::type_mismatch("Expected number").into()),
                    }
                })
                .collect::<exn::Result<Vec<_>, TestUtilError>>()?;
            let mean = xs.iter().sum::<f64>() / xs.len() as f64;
            Ok(ScalarValue::Float64(
                (xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (xs.len() - 1) as f64).sqrt(),
            ))
        }
        AggFunc::Avg => {
            if vals.is_empty() {
                return Ok(ScalarValue::Null(DataType::Float64));
            }
            if let Some(ScalarValue::Decimal128(_, _, scale)) = vals.first() {
                const BASE: i128 = 100_000_000_000_000_000_000;
                let mut high = 0i128;
                let mut low = 0i128;
                for value in &vals {
                    let ScalarValue::Decimal128(coefficient, _, value_scale) = value else {
                        exn::bail!(TestUtilError::type_mismatch(
                            "Expected all decimals for AVG"
                        ));
                    };
                    if value_scale != scale {
                        exn::bail!(TestUtilError::type_mismatch(
                            "AVG decimal input scales differ"
                        ));
                    }
                    high += *coefficient / BASE;
                    low += *coefficient % BASE;
                    high += low / BASE;
                    low %= BASE;
                }
                if high > 0 && low < 0 {
                    high -= 1;
                    low += BASE;
                } else if high < 0 && low > 0 {
                    high += 1;
                    low -= BASE;
                }
                let sum = high as f64 * BASE as f64 + low as f64;
                return Ok(ScalarValue::Float64(
                    (sum / 10f64.powi(i32::from(*scale))) / vals.len() as f64,
                ));
            }
            let cnt = vals.len() as f64;
            let s: f64 = vals
                .into_iter()
                .map(|v| match v {
                    ScalarValue::Decimal128(x, _, s) => x as f64 / 10f64.powi(s.into()),
                    ScalarValue::Float64(x) => x,
                    ScalarValue::Float32(x) => x as f64,
                    ScalarValue::Int64(x) => x as f64,
                    ScalarValue::Int32(x) => x as f64,
                    _ => v.as_integer().map_or(0.0, |n| n as f64),
                })
                .sum();
            Ok(ScalarValue::Float64(s / cnt))
        }
        AggFunc::Min => Ok(vals
            .into_iter()
            .min_by(|a, b| a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)))
            .unwrap_or(ScalarValue::Null(out_dt))),
        AggFunc::Max => Ok(vals
            .into_iter()
            .max_by(|a, b| a.sql_partial_cmp(b).unwrap_or_else(|| a.cmp(b)))
            .unwrap_or(ScalarValue::Null(out_dt))),
    }
}

fn bind_oracle_outer(
    plan: &LogicalPlan,
    schema: &Schema,
    row: &[ScalarValue],
    depth: usize,
) -> exn::Result<LogicalPlan, TestUtilError> {
    use goose_ir::transform_expr_up;
    use goose_ir::transform_plan_exprs;
    use goose_ir::transform_plan_up;
    use goose_ir::IrError;
    use goose_ir::Transformed;
    Ok(transform_plan_up(plan.clone(), &mut |p| {
        transform_plan_exprs(p, &mut |e| {
            transform_expr_up(e, &mut |mut node| {
                let mut changed = false;
                match &mut node {
                    Expr::OuterColumn {
                        id,
                        qualifier,
                        name,
                        depth: d,
                        ..
                    } if *d == depth => {
                        let idx = schema
                            .resolve_column(*id, qualifier.as_deref(), name)
                            .ok_or_else(|| IrError::ColumnNotFound(name.clone()))?;
                        node = Expr::Literal(row[idx].clone());
                        changed = true;
                    }
                    Expr::ScalarSubquery(p) => {
                        **p = bind_oracle_outer(p, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    Expr::Exists { subquery, .. } | Expr::InSubquery { subquery, .. } => {
                        **subquery = bind_oracle_outer(subquery, schema, row, depth + 1)
                            .map_err(|err| IrError::InvalidPlan(err.message.clone()))?;
                        changed = true;
                    }
                    _ => {}
                }
                Ok(if changed {
                    Transformed::yes(node)
                } else {
                    Transformed::no(node)
                })
            })
        })
    })
    .map_err(TestUtilError::from_ir)?
    .data)
}

pub fn eval_oracle_expr(
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    eval_expr(None, expr, schema, row)
}

fn scalar_boolean(value: &ScalarValue) -> exn::Result<Option<bool>, TestUtilError> {
    match value {
        ScalarValue::Boolean(value) => Ok(Some(*value)),
        ScalarValue::Null(_) => Ok(None),
        _ => exn::bail!(TestUtilError::type_mismatch("Expected Boolean")),
    }
}

fn scalar_unary(op: UnaryOp, value: ScalarValue) -> exn::Result<ScalarValue, TestUtilError> {
    let data_type = value.data_type();
    if value.is_null() {
        return Ok(ScalarValue::Null(if op == UnaryOp::Not {
            DataType::Boolean
        } else {
            data_type
        }));
    }
    match (op, value) {
        (UnaryOp::Not, ScalarValue::Boolean(value)) => Ok(ScalarValue::Boolean(!value)),
        (UnaryOp::Neg, ScalarValue::Float32(value)) => Ok(ScalarValue::Float32(-value)),
        (UnaryOp::Neg, ScalarValue::Float64(value)) => Ok(ScalarValue::Float64(-value)),
        (UnaryOp::Neg, ScalarValue::Decimal128(value, p, s)) => {
            let negated = value
                .checked_neg()
                .ok_or_else(|| TestUtilError::overflow("Decimal negation overflow"))?;
            goose_ir::decimal::checked(negated, p, s).map_err(TestUtilError::from_ir)
        }
        (UnaryOp::Neg, value) if data_type.is_signed_integer() => {
            ScalarValue::from_integer(-value.as_integer().unwrap(), &data_type)
                .map_err(TestUtilError::from_ir)
        }
        (UnaryOp::BitNot, value) if data_type.is_integer() => {
            let bits = data_type.integer_bits().unwrap();
            let value = !value.as_integer().unwrap();
            let value = if data_type.is_unsigned_integer() {
                value & ((1i128 << bits) - 1)
            } else {
                value
            };
            ScalarValue::from_integer(value, &data_type).map_err(TestUtilError::from_ir)
        }
        (_, value) => exn::bail!(TestUtilError::type_mismatch(format!(
            "Unsupported unary operand {value} for {op}"
        ))),
    }
}

fn scalar_integer_binary(
    op: BinaryOp,
    a: i128,
    b: i128,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    let bits = data_type.integer_bits().unwrap();
    let signed = data_type.is_signed_integer();
    let overflow = || TestUtilError::overflow("Integer arithmetic overflow");
    let result = match op {
        Add => a + b,
        Sub => a - b,
        Mul => a.checked_mul(b).ok_or_else(overflow)?,
        IntDiv | Mod => {
            if b == 0 {
                exn::bail!(TestUtilError::division_by_zero(if op == IntDiv {
                    "Division by zero"
                } else {
                    "Modulo by zero"
                }));
            }
            if op == IntDiv && signed && a == -(1i128 << (bits - 1)) && b == -1 {
                exn::bail!(overflow());
            }
            if op == IntDiv {
                a / b
            } else {
                a % b
            }
        }
        BitAnd => a & b,
        BitOr => a | b,
        BitXor => a ^ b,
        ShiftLeft | ShiftRight => {
            let shift = u32::try_from(b)
                .ok()
                .filter(|&n| n < bits)
                .ok_or_else(overflow)?;
            if op == ShiftRight {
                a >> shift
            } else {
                let modulus = 1i128 << bits;
                let shifted = (a << shift) & (modulus - 1);
                if signed && shifted >= modulus / 2 {
                    shifted - modulus
                } else {
                    shifted
                }
            }
        }
        _ => unreachable!("integer arithmetic or bitwise operation"),
    };
    ScalarValue::from_integer(result, data_type).map_err(TestUtilError::from_ir)
}

fn scalar_binary(
    op: BinaryOp,
    left: &ScalarValue,
    right: &ScalarValue,
    data_type: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    use BinaryOp::*;
    if op.is_logical() {
        let lhs = scalar_boolean(left)?;
        let rhs = scalar_boolean(right)?;
        let result = match (op, lhs, rhs) {
            (And, Some(false), _) | (And, _, Some(false)) => Some(false),
            (Or, Some(true), _) | (Or, _, Some(true)) => Some(true),
            (_, Some(a), Some(_)) => Some(a),
            _ => None,
        };
        return Ok(result.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean));
    }
    if op.is_distinct_comparison() {
        let equal = if left.is_null() || right.is_null() {
            left.is_null() && right.is_null()
        } else {
            left.sql_partial_cmp(right)
                .ok_or_else(|| TestUtilError::type_mismatch("Incomparable DISTINCT operands"))?
                .is_eq()
        };
        return Ok(ScalarValue::Boolean(equal == (op == IsNotDistinctFrom)));
    }
    if op.is_comparison() {
        if left.is_null() || right.is_null() {
            return Ok(ScalarValue::Null(DataType::Boolean));
        }
        let Some(ord) = left.sql_partial_cmp(right) else {
            exn::bail!(TestUtilError::type_mismatch(format!(
                "Cannot compare {left} and {right}"
            )));
        };
        return Ok(ScalarValue::Boolean(match op {
            Eq => ord.is_eq(),
            NotEq => ord.is_ne(),
            Lt => ord.is_lt(),
            LtEq => ord.is_le(),
            Gt => ord.is_gt(),
            GtEq => ord.is_ge(),
            _ => unreachable!("comparison operation"),
        }));
    }

    let dt = if *data_type == DataType::Null {
        goose_ir::decimal::arithmetic_type(&left.data_type(), op, &right.data_type())
            .ok_or_else(|| TestUtilError::type_mismatch("Incompatible arithmetic operands"))?
    } else {
        data_type.clone()
    };
    if left.is_null() || right.is_null() {
        return Ok(ScalarValue::Null(dt));
    }
    if op == Div
        && goose_ir::decimal::coefficient(left).is_some()
        && goose_ir::decimal::coefficient(right).is_some_and(|(c, _)| c == 0)
    {
        exn::bail!(TestUtilError::division_by_zero("Division by zero"));
    }
    if let DataType::Decimal(p, s) = dt {
        let coefficient = |value: &ScalarValue| {
            goose_ir::decimal::coefficient(value)
                .ok_or_else(|| TestUtilError::type_mismatch("Expected fixed-point operand"))
        };
        let result =
            goose_ir::decimal::fixed_arithmetic(coefficient(left)?, op, coefficient(right)?, p, s)
                .map_err(TestUtilError::from_ir)?;
        return Ok(ScalarValue::Decimal128(result, p, s));
    }

    let a = left.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    let b = right.cast_to(&dt).map_err(TestUtilError::from_ir)?;
    if dt.is_integer() {
        return scalar_integer_binary(op, a.as_integer().unwrap(), b.as_integer().unwrap(), &dt);
    }
    macro_rules! float_arithmetic {
        ($a:expr, $b:expr) => {
            match op {
                Add => $a + $b,
                Sub => $a - $b,
                Mul => $a * $b,
                Div => $a / $b,
                Mod => $a % $b,
                _ => exn::bail!(TestUtilError::type_mismatch("Expected float arithmetic")),
            }
        };
    }
    match (a, b) {
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
            Ok(ScalarValue::Float32(float_arithmetic!(a, b)))
        }
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
            Ok(ScalarValue::Float64(float_arithmetic!(a, b)))
        }
        _ => exn::bail!(TestUtilError::type_mismatch("Expected numeric operands")),
    }
}

fn scalar_round(
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<ScalarValue, TestUtilError> {
    if values.iter().any(ScalarValue::is_null) {
        return Ok(ScalarValue::Null(target.clone()));
    }
    let digits = match values.get(1) {
        Some(ScalarValue::Int64(value)) => *value,
        None => 0,
        _ => exn::bail!(TestUtilError::type_mismatch("ROUND digits must be BIGINT")),
    };
    let source = &values[0];
    if let Some((value, scale)) = goose_ir::decimal::coefficient(source) {
        let places = i64::from(scale).saturating_sub(digits);
        if places <= 0 {
            return source.cast_to(target).map_err(TestUtilError::from_ir);
        }
        let (rounded, units) = if places > 38 {
            (0, 0)
        } else {
            let step = 10i128.pow(places as u32);
            let q = value / step;
            let increment = (value % step).unsigned_abs() * 2 >= step as u128;
            (q + i128::from(increment) * value.signum(), digits)
        };
        let out_scale = match target {
            DataType::Decimal(_, scale) => *scale,
            _ => 0,
        };
        let coefficient = if rounded == 0 {
            0
        } else if units < 0 {
            let multiplier = 10i128
                .checked_pow((i64::from(out_scale) - units) as u32)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?;
            rounded
                .checked_mul(multiplier)
                .ok_or_else(|| TestUtilError::overflow("ROUND overflow"))?
        } else {
            goose_ir::decimal::rescale(rounded, units as i8, out_scale)
                .map_err(TestUtilError::from_ir)?
        };
        return if let DataType::Decimal(p, s) = target {
            goose_ir::decimal::checked(coefficient, *p, *s).map_err(TestUtilError::from_ir)
        } else {
            ScalarValue::from_integer(coefficient, target).map_err(TestUtilError::from_ir)
        };
    }
    let ScalarValue::Float64(value) = source
        .cast_to(&DataType::Float64)
        .map_err(TestUtilError::from_ir)?
    else {
        unreachable!("numeric ROUND input");
    };
    let magnitude = value.abs();
    // NaN and infinities round to themselves at every precision.
    let result = if digits > 308 || !value.is_finite() {
        magnitude
    } else if digits < -308 {
        0.0
    } else {
        let factor = 10f64.powi(digits.unsigned_abs() as i32);
        let scaled = if digits >= 0 {
            magnitude * factor
        } else {
            magnitude / factor
        };
        if !scaled.is_finite() {
            magnitude
        } else {
            let floor = scaled.floor();
            let half = floor + 0.5;
            let up = if scaled != half {
                scaled > half
            } else if digits >= 0 {
                magnitude.mul_add(factor, -half) >= 0.0
            } else {
                (-half).mul_add(factor, magnitude) >= 0.0
            };
            let rounded = floor + f64::from(u8::from(up));
            if digits >= 0 {
                rounded / factor
            } else {
                rounded * factor
            }
        }
    };
    ScalarValue::Float64(result.copysign(value))
        .cast_to(target)
        .map_err(TestUtilError::from_ir)
}

fn scalar_kernel_function(
    func: ScalarFunc,
    values: &[ScalarValue],
    target: &DataType,
) -> exn::Result<Option<ScalarValue>, TestUtilError> {
    use ScalarFunc::*;
    if func == Round {
        return scalar_round(values, target).map(Some);
    }
    if !matches!(
        func,
        Upper | Lower | Length | OctetLength | StartsWith | EndsWith | Contains
    ) {
        return scalar_ref::reference_scalar(func, values, target);
    }
    if values.iter().any(ScalarValue::is_null) {
        return Ok(Some(ScalarValue::Null(target.clone())));
    }
    let result = match (func, values) {
        (Upper, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_uppercase()),
        (Lower, [ScalarValue::Utf8(value)]) => ScalarValue::Utf8(value.to_lowercase()),
        (Length, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.chars().count() as i32),
        (OctetLength, [ScalarValue::Utf8(value)]) => ScalarValue::Int32(value.len() as i32),
        (Length | OctetLength, [ScalarValue::Binary(value)]) => {
            ScalarValue::Int32(value.len() as i32)
        }
        (StartsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.starts_with(needle))
        }
        (EndsWith, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.ends_with(needle))
        }
        (Contains, [ScalarValue::Utf8(value), ScalarValue::Utf8(needle)]) => {
            ScalarValue::Boolean(value.contains(needle))
        }
        _ => exn::bail!(TestUtilError::type_mismatch(format!(
            "Invalid arguments for {func}"
        ))),
    };
    Ok(Some(result))
}

#[stacksafe::stacksafe]
fn eval_expr(
    ctx: Option<&SessionContext>,
    expr: &Expr,
    schema: &Schema,
    row: &[ScalarValue],
) -> exn::Result<ScalarValue, TestUtilError> {
    match expr {
        Expr::Exists { subquery, negated } => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            Ok(ScalarValue::Boolean(*negated == rows.is_empty()))
        }
        Expr::ScalarSubquery(subquery) => {
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let rows = eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )?;
            match rows.as_slice() {
                [] => Ok(ScalarValue::Null(
                    subquery.schema().field(0).data_type.clone(),
                )),
                [one] => Ok(one[0].clone()),
                _ => Err(
                    TestUtilError::invalid_sql("Scalar subquery returned more than one row").into(),
                ),
            }
        }
        Expr::InSubquery {
            comparison,
            expr,
            subquery,
            negated,
        } => {
            let probe = eval_expr(ctx, expr, schema, row)?;
            let plan = bind_oracle_outer(subquery, schema, row, 1)?;
            let mut unknown = false;
            for item in eval_oracle(
                &plan,
                ctx.ok_or_else(|| {
                    TestUtilError::invalid_sql("Subquery requires an oracle session")
                })?,
            )? {
                let result = scalar_binary(*comparison, &probe, &item[0], &DataType::Boolean)?;
                unknown |= result.is_null();
                if result == ScalarValue::Boolean(true) {
                    return Ok(ScalarValue::Boolean(!negated));
                }
            }
            Ok(if unknown {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(*negated)
            })
        }
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let idx = schema
                .resolve_column(*id, qualifier.as_deref(), name)
                .ok_or_else(|| {
                    TestUtilError::invalid_sql(format!(
                        "Oracle: column '{name}' not found in {schema}"
                    ))
                })?;
            Ok(row[idx].clone())
        }
        Expr::Literal(sv) => Ok(sv.clone()),
        Expr::Alias { expr, .. } => eval_expr(ctx, expr, schema, row),
        // Integer, float-to-integer and text-to-number casts use the reference rules; all other
        // casts use `ScalarValue::cast_to`, which the engine shares.
        Expr::Cast { expr, data_type } => {
            scalar_ref::cast(&eval_expr(ctx, expr, schema, row)?, data_type)
        }
        Expr::TryCast { expr, data_type } => Ok(scalar_ref::cast(
            &eval_expr(ctx, expr, schema, row)?,
            data_type,
        )
        .unwrap_or_else(|_| ScalarValue::Null(data_type.clone()))),
        Expr::Try(inner) => {
            let data_type = inner.data_type(schema).map_err(TestUtilError::from_ir)?;
            match eval_expr(ctx, inner, schema, row) {
                Err(error) if error.code.is_try_recoverable() => Ok(ScalarValue::Null(data_type)),
                result => result,
            }
        }
        Expr::IsNull(e) => Ok(ScalarValue::Boolean(
            eval_expr(ctx, e, schema, row)?.is_null(),
        )),
        Expr::IsNotNull(e) => Ok(ScalarValue::Boolean(
            !eval_expr(ctx, e, schema, row)?.is_null(),
        )),
        Expr::UnaryExpr { op, expr, .. } => scalar_unary(*op, eval_expr(ctx, expr, schema, row)?),
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let lv = eval_expr(ctx, left, schema, row)?;
            let rv = eval_expr(ctx, right, schema, row)?;
            scalar_binary(*op, &lv, &rv, data_type)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let v = eval_expr(ctx, expr, schema, row)?;
            let lo = eval_expr(ctx, low, schema, row)?;
            let hi = eval_expr(ctx, high, schema, row)?;
            let ge = scalar_binary(BinaryOp::GtEq, &v, &lo, &DataType::Boolean)?;
            let le = scalar_binary(BinaryOp::LtEq, &v, &hi, &DataType::Boolean)?;
            let res = scalar_binary(BinaryOp::And, &ge, &le, &DataType::Boolean)?;
            if *negated {
                scalar_unary(UnaryOp::Not, res)
            } else {
                Ok(res)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr(ctx, expr, schema, row)?;
            if v.is_null() {
                return Ok(ScalarValue::Null(DataType::Boolean));
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr(ctx, item, schema, row)?;
                if iv.is_null() {
                    saw_null = true;
                } else if v.sql_partial_cmp(&iv).is_some_and(|o| o.is_eq()) {
                    return Ok(ScalarValue::Boolean(!*negated));
                }
            }
            if saw_null {
                Ok(ScalarValue::Null(DataType::Boolean))
            } else {
                Ok(ScalarValue::Boolean(*negated))
            }
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let op_v = match operand {
                Some(op) => Some(eval_expr(ctx, op, schema, row)?),
                None => None,
            };
            for (w, t) in when_then {
                let wv = eval_expr(ctx, w, schema, row)?;
                let matched = match &op_v {
                    Some(ov) => {
                        !ov.is_null()
                            && !wv.is_null()
                            && ov.sql_partial_cmp(&wv).is_some_and(|o| o.is_eq())
                    }
                    None => matches!(wv, ScalarValue::Boolean(true)),
                };
                if matched {
                    return eval_expr(ctx, t, schema, row);
                }
            }
            match else_expr {
                Some(el) => eval_expr(ctx, el, schema, row),
                None => Ok(ScalarValue::Null(data_type.clone())),
            }
        }
        Expr::ScalarFunction {
            func: ScalarFunc::Coalesce,
            args,
            data_type,
        } => {
            for arg in args {
                let value = eval_expr(ctx, arg, schema, row)?;
                if !value.is_null() {
                    return if *data_type == DataType::Null {
                        Ok(value)
                    } else {
                        value
                            .cast_to(data_type)
                            .map_err(|e| TestUtilError::from(e).into())
                    };
                }
            }
            Ok(ScalarValue::Null(data_type.clone()))
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            let values = args
                .iter()
                .map(|a| eval_expr(ctx, a, schema, row))
                .collect::<exn::Result<Vec<_>, TestUtilError>>()?;
            let dt = if *data_type != DataType::Null {
                data_type.clone()
            } else {
                expr.data_type(schema).map_err(TestUtilError::from_ir)?
            };
            if let Some(result) = scalar_kernel_function(*func, &values, &dt)? {
                return Ok(result);
            }
            // Functions and argument types without a reference share the engine's kernels.
            // The `scalar_ref` tests list which binder-produced inputs still reach this path.
            FuncRegistry::get()
                .eval_scalar_func(*func, &values, &dt)
                .map_err(TestUtilError::from_function)
        }
        other => {
            Err(TestUtilError::invalid_sql(format!("Oracle unsupported expr: {other}")).into())
        }
    }
}
