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

//! Reduce outer joins only when a dominating condition cannot pass a null-extended row.
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;

#[stacksafe::stacksafe]
fn strict(e: &Expr, s: &Schema) -> bool {
    match e {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => s.resolve_column(*id, qualifier.as_deref(), name).is_some(),
        Expr::Cast { expr, .. } | Expr::Alias { expr, .. } | Expr::UnaryExpr { expr, .. } => {
            strict(expr, s)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_arithmetic() || op.is_comparison() => strict(left, s) || strict(right, s),
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let null_when_s_null =
                |e: &Expr| matches!(e, Expr::Literal(v) if v.is_null()) || strict(e, s);
            let refs_s = when_then.iter().any(|(_, t)| strict(t, s))
                || else_expr.as_deref().is_some_and(|e| strict(e, s));
            refs_s
                && when_then.iter().all(|(_, t)| null_when_s_null(t))
                && else_expr.as_deref().is_none_or(null_when_s_null)
        }
        _ => false,
    }
}
#[stacksafe::stacksafe]
fn rejects(e: &Expr, s: &Schema) -> bool {
    match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => rejects(left, s) || rejects(right, s),
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => rejects(left, s) && rejects(right, s),
        Expr::IsNotNull(e) | Expr::Between { expr: e, .. } => strict(e, s),
        Expr::InList {
            expr,
            list,
            negated,
        } if !*negated || !list.is_empty() => strict(expr, s),
        _ => strict(e, s),
    }
}
fn strengthen(p: &mut LogicalPlan, condition: impl Fn(&Schema) -> bool) -> bool {
    let LogicalPlan::Join {
        left,
        right,
        join_type,
        ..
    } = p
    else {
        return false;
    };
    let ls = left.schema();
    let rs = right.schema();
    if ls.fields.iter().any(|f| rs.index_of(&f.name).is_some()) {
        return false;
    }
    let (l, r) = (condition(&ls), condition(&rs));
    let next = match (*join_type, l, r) {
        (JoinType::Left, _, true) | (JoinType::Right, true, _) | (JoinType::Full, true, true) => {
            JoinType::Inner
        }
        (JoinType::Full, true, false) => JoinType::Left,
        (JoinType::Full, false, true) => JoinType::Right,
        _ => return false,
    };
    *join_type = next;
    true
}
pub(super) fn rewrite(mut p: LogicalPlan) -> Transformed<LogicalPlan> {
    if let Some(plan) = inner_below_left(&p) {
        return Transformed::yes(plan);
    }
    let changed = match &mut p {
        LogicalPlan::Filter { input, predicate } => strengthen(input, |s| rejects(predicate, s)),
        LogicalPlan::Join {
            left,
            right,
            on,
            join_type: JoinType::Inner,
            ..
        } => {
            let l = strengthen(left, |s| on.iter().any(|(e, _)| strict(e, s)));
            let r = strengthen(right, |s| on.iter().any(|(_, e)| strict(e, s)));
            l || r
        }
        _ => false,
    };
    Transformed {
        data: p,
        transformed: changed,
    }
}

struct ProjectedLeft<'a> {
    a: &'a LogicalPlan,
    b: &'a LogicalPlan,
    on: &'a [(Expr, Expr)],
    filter: &'a Option<Expr>,
    ab: &'a Schema,
    slot_map: Vec<usize>,
}

/// Unwraps zero or more pure column-subset / column-reorder `Project` nodes
/// sitting above a `JoinType::Left`, returning the underlying `Left` join
/// components together with a map from each output slot of `plan` to its
/// source slot in the `Left` join's output schema.
fn unwrap_projected_left(mut plan: &LogicalPlan) -> Option<ProjectedLeft<'_>> {
    use super::bindings::slot;

    let mut slot_map: Vec<usize> = (0..plan.schema_ref().len()).collect();
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        if exprs.len() != schema.len() {
            return None;
        }
        let in_schema = input.schema_ref();
        let mut step_map = Vec::with_capacity(exprs.len());
        for (expr, field) in exprs.iter().zip(&schema.fields) {
            if !matches!(expr, Expr::Column { .. }) {
                return None;
            }
            let in_slot = slot(expr, &in_schema)?;
            if in_schema.fields[in_slot] != *field {
                return None;
            }
            step_map.push(in_slot);
        }
        slot_map = slot_map.into_iter().map(|i| step_map[i]).collect();
        plan = input;
    }
    let LogicalPlan::Join {
        left: a,
        right: b,
        join_type: JoinType::Left,
        on: outer_on,
        filter: outer_filter,
        schema: ab,
    } = plan
    else {
        return None;
    };
    Some(ProjectedLeft {
        a,
        b,
        on: outer_on,
        filter: outer_filter,
        ab,
        slot_map,
    })
}

// Rebind references to the original slot's exact field name before changing
// either input. This also prevents a qualifier fallback from capturing a new field.
fn inner_below_left(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        on,
        filter,
        schema,
    } = plan
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    push_inner_below_left_side(left, right, true, on, filter, schema)
        .or_else(|| push_inner_below_left_side(right, left, false, on, filter, schema))
}

fn push_inner_below_left_side(
    outer_side: &LogicalPlan,
    c: &LogicalPlan,
    left_is_outer: bool,
    on: &[(Expr, Expr)],
    filter: &Option<Expr>,
    schema: &Schema,
) -> Option<LogicalPlan> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    use super::bindings::total;

    let ProjectedLeft {
        a,
        b,
        on: outer_on,
        filter: outer_filter,
        ab,
        slot_map,
    } = unwrap_projected_left(outer_side)?;
    let proj_schema = outer_side.schema();
    let (sa, sb, sc) = (a.schema(), b.schema(), c.schema());
    let expected_schema = if left_is_outer {
        proj_schema.merge(&sc)
    } else {
        sc.merge(&proj_schema)
    };
    let ac = sa.merge(&sc);
    let b_out = Schema::new(ab.fields[sa.len()..].to_vec());
    let acb = ac.merge(&b_out);
    if expected_schema != *schema
        || ab.len() != sa.len() + sb.len()
        || ab.fields[..sa.len()] != sa.fields
        || ab.fields[sa.len()..]
            .iter()
            .zip(&sb.fields)
            .any(|(out, input)| out.name != input.name || out.data_type != input.data_type)
        || acb
            .fields
            .iter()
            .map(|f| &f.name)
            .collect::<std::collections::HashSet<_>>()
            .len()
            != acb.len()
        || acb
            .fields
            .iter()
            .map(goose_ir::Field::key)
            .collect::<std::collections::HashSet<_>>()
            .len()
            != acb.len()
    {
        return None;
    }

    // Bind an expression evaluated on `proj_schema` strictly into the preserved side `sa`.
    // Any reference to a nullable-side (`sb`) column returns `None`, preventing pushdown.
    let bind_preserved = |e: &Expr| {
        if !total(e, &proj_schema) {
            return None;
        }
        map_columns(e, |v| {
            let p_idx = slot(v, &proj_schema)?;
            let ab_idx = *slot_map.get(p_idx)?;
            if ab_idx >= sa.len() {
                return None;
            }
            Some(goose_ir::col_ref(&sa.fields[ab_idx]))
        })
    };
    let bind_c = |e: &Expr| {
        if !total(e, &sc) {
            return None;
        }
        map_columns(e, |v| {
            let c_idx = slot(v, &sc)?;
            Some(goose_ir::col_ref(&sc.fields[c_idx]))
        })
    };
    let inner_keys = on
        .iter()
        .map(|(l, r)| {
            if left_is_outer {
                Some((bind_preserved(l)?, bind_c(r)?))
            } else {
                Some((bind_preserved(r)?, bind_c(l)?))
            }
        })
        .collect::<Option<Vec<_>>>()?;

    let inner_filter = match filter {
        Some(e) => {
            if !total(e, schema) {
                return None;
            }
            let bound = map_columns(e, |v| {
                let idx = slot(v, schema)?;
                if left_is_outer {
                    if idx < proj_schema.len() {
                        let ab_idx = *slot_map.get(idx)?;
                        if ab_idx >= sa.len() {
                            return None;
                        }
                        Some(goose_ir::col_ref(&sa.fields[ab_idx]))
                    } else {
                        Some(goose_ir::col_ref(&sc.fields[idx - proj_schema.len()]))
                    }
                } else if idx < sc.len() {
                    Some(goose_ir::col_ref(&sc.fields[idx]))
                } else {
                    let ab_idx = *slot_map.get(idx - sc.len())?;
                    if ab_idx >= sa.len() {
                        return None;
                    }
                    Some(goose_ir::col_ref(&sa.fields[ab_idx]))
                }
            })?;
            Some(bound)
        }
        None => None,
    };

    let bind_exact = |e: &Expr, from: &Schema, to: &Schema| {
        if !total(e, from) {
            return None;
        }
        map_columns(e, |v| {
            let field = &from.fields[slot(v, from)?];
            to.index_of(&field.name)?;
            Some(goose_ir::col_ref(field))
        })
    };
    let abb = sa.merge(&sb);
    let left_keys = outer_on
        .iter()
        .map(|(l, r)| Some((bind_exact(l, &sa, &sa)?, bind_exact(r, &sb, &sb)?)))
        .collect::<Option<Vec<_>>>()?;
    let left_filter = match outer_filter {
        Some(e) => Some(bind_exact(e, &abb, &abb)?),
        None => None,
    };
    let inner = LogicalPlan::Join {
        left: Box::new(a.clone()),
        right: Box::new(c.clone()),
        join_type: JoinType::Inner,
        on: inner_keys,
        filter: inner_filter,
        schema: ac,
    };
    let outer = LogicalPlan::Join {
        left: Box::new(inner),
        right: Box::new(b.clone()),
        join_type: JoinType::Left,
        on: left_keys,
        filter: left_filter,
        schema: acb,
    };
    Some(LogicalPlan::Project {
        input: Box::new(outer),
        exprs: schema.fields.iter().map(goose_ir::col_ref).collect(),
        schema: schema.clone(),
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::DataType;
    use goose_ir::Field;

    use super::*;
    #[test]
    fn null_extension_survives_empty_not_in_and_disjunction() {
        let side = Schema::new(vec![Field::new("nullable_side", DataType::Int64, true)]);
        let value = Box::new(col("nullable_side"));
        let membership = |list, negated| Expr::InList {
            expr: value.clone(),
            list,
            negated,
        };
        assert!(!rejects(&membership(vec![], true), &side));
        assert!(rejects(&membership(vec![lit(1i64)], true), &side));
        assert!(!rejects(
            &Expr::BinaryExpr {
                left: Box::new(Expr::IsNotNull(value)),
                op: BinaryOp::Or,
                right: Box::new(Expr::IsNull(Box::new(col("other_side")))),
                data_type: DataType::Boolean,
            },
            &side
        ));
    }

    fn test_scan(name: &str, cols: &[&str]) -> LogicalPlan {
        let fields = cols
            .iter()
            .map(|c| Field::new(*c, DataType::Int64, false))
            .collect();
        LogicalPlan::TableScan(goose_ir::TableScanSpec::new(name, Schema::new(fields)))
    }

    fn test_join(
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        filter: Option<Expr>,
    ) -> LogicalPlan {
        let mut r_schema = right.schema();
        if matches!(join_type, JoinType::Left | JoinType::Full) {
            for f in &mut r_schema.fields {
                f.nullable = true;
            }
        }
        let schema = left.schema().merge(&r_schema);
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type,
            on,
            filter,
            schema,
        }
    }

    #[test]
    fn inner_below_left_pushes_through_project_and_symmetric_side() {
        let a = test_scan("a", &["a_k", "a_d", "a_i"]);
        let b = test_scan("b", &["b_k", "b_v"]);
        let d = test_scan("d", &["d_k"]);
        let item = test_scan("item", &["i_k"]);

        // First push wraps Left in a column-reordering Project.
        let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
        let ab_with_d = test_join(ab, d, JoinType::Inner, vec![(col("a_d"), col("d_k"))], None);
        let first = rewrite(ab_with_d);
        assert!(first.transformed);
        assert!(matches!(first.data, LogicalPlan::Project { .. }));

        // Second inner join (`item`) sits above `Project(Left(Inner(a, d), b))` on the right.
        let with_item_right = test_join(
            first.data.clone(),
            item.clone(),
            JoinType::Inner,
            vec![(col("a_i"), col("i_k"))],
            None,
        );
        let second = rewrite(with_item_right.clone());
        assert!(second.transformed);
        assert_eq!(second.data.schema(), with_item_right.schema());
        let LogicalPlan::Project { input, .. } = &second.data else {
            panic!("expected top Project after pushing item below Left");
        };
        let LogicalPlan::Join {
            join_type: JoinType::Left,
            left,
            ..
        } = input.as_ref()
        else {
            panic!("expected Left join under top Project");
        };
        assert!(
            matches!(left.as_ref(), LogicalPlan::Join { join_type: JoinType::Inner, on, .. } if on == &[(col("a_i"), col("i_k"))]),
            "expected item inner join pushed below Left, got: {left:?}"
        );

        // Symmetric orientation: `Inner(item, Project(Left(Inner(a, d), b)))`.
        let with_item_left = test_join(
            item,
            first.data,
            JoinType::Inner,
            vec![(col("i_k"), col("a_i"))],
            None,
        );
        let sym = rewrite(with_item_left.clone());
        assert!(sym.transformed);
        assert_eq!(sym.data.schema(), with_item_left.schema());
        let LogicalPlan::Project { input, .. } = &sym.data else {
            panic!("expected top Project after symmetric push");
        };
        assert!(matches!(
            input.as_ref(),
            LogicalPlan::Join {
                join_type: JoinType::Left,
                ..
            }
        ));
    }

    #[test]
    fn inner_below_left_rejects_nullable_side_coalesce_and_is_null() {
        let a = test_scan("a", &["a_k", "a_i"]);
        let b = test_scan("b", &["b_k", "b_v"]);
        let d = test_scan("d", &["d_k"]);
        let c = test_scan("c", &["c_k", "c_v"]);

        let ab = test_join(a, b, JoinType::Left, vec![(col("a_k"), col("b_k"))], None);
        let projected_left = rewrite(test_join(
            ab,
            d,
            JoinType::Inner,
            vec![(col("a_k"), col("d_k"))],
            None,
        ))
        .data;
        assert!(matches!(projected_left, LogicalPlan::Project { .. }));

        // 1. Inner ON touches nullable-side column via COALESCE(b_v, 0) = c_v.
        let coalesce_on = test_join(
            projected_left.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(
                Expr::ScalarFunction {
                    func: goose_ir::ScalarFunc::Coalesce,
                    args: vec![col("b_v"), lit(0i64)],
                    data_type: DataType::Int64,
                },
                col("c_v"),
            )],
            None,
        );
        assert!(inner_below_left(&coalesce_on).is_none());

        // 2. Inner ON touches preserved side, but residual filter checks `b_v IS NULL`.
        let is_null_filter = test_join(
            projected_left.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(col("a_i"), col("c_k"))],
            Some(Expr::IsNull(Box::new(col("b_v")))),
        );
        assert!(inner_below_left(&is_null_filter).is_none());

        // 3. Symmetric side with nullable-side key must also be rejected.
        let sym_nullable = test_join(
            c,
            projected_left,
            JoinType::Inner,
            vec![(col("c_v"), col("b_v"))],
            None,
        );
        assert!(inner_below_left(&sym_nullable).is_none());
    }

    #[test]
    fn inner_below_left_handles_nested_left_joins_with_projects() {
        let x = test_scan("x", &["x_k", "x_y", "x_c"]);
        let y = test_scan("y", &["y_k", "y_v"]);
        let b = test_scan("b", &["b_k"]);
        let c = test_scan("c", &["c_k"]);

        // Inner Left wrapped in a subset/reorder Project.
        let xy = test_join(x, y, JoinType::Left, vec![(col("x_y"), col("y_k"))], None);
        let xy_schema = xy.schema();
        let proj_xy = LogicalPlan::Project {
            input: Box::new(xy),
            exprs: vec![
                goose_ir::col_ref(&xy_schema.fields[0]),
                goose_ir::col_ref(&xy_schema.fields[2]),
                goose_ir::col_ref(&xy_schema.fields[4]),
            ],
            schema: Schema::new(vec![
                xy_schema.fields[0].clone(),
                xy_schema.fields[2].clone(),
                xy_schema.fields[4].clone(),
            ]),
        };
        // Outer Left wrapped in a reorder Project.
        let xyb = test_join(
            proj_xy,
            b,
            JoinType::Left,
            vec![(col("x_k"), col("b_k"))],
            None,
        );
        let xyb_schema = xyb.schema();
        let proj_xyb = LogicalPlan::Project {
            input: Box::new(xyb),
            exprs: xyb_schema.fields.iter().map(goose_ir::col_ref).collect(),
            schema: xyb_schema,
        };

        // Case A: `c` references `x_c` (preserved through both Left joins) -> pushes past outer
        // Left, then past inner Left too.
        let plan_x = test_join(
            proj_xyb.clone(),
            c.clone(),
            JoinType::Inner,
            vec![(col("x_c"), col("c_k"))],
            None,
        );
        let step1 = rewrite(plan_x);
        assert!(step1.transformed);
        let LogicalPlan::Project { input: outer_l, .. } = &step1.data else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join {
            join_type: JoinType::Left,
            left: inner_join,
            ..
        } = outer_l.as_ref()
        else {
            panic!("expected outer Left");
        };
        let step2 = rewrite((**inner_join).clone());
        assert!(
            step2.transformed,
            "c referencing x_c should push past the nested inner Left too"
        );

        // Case B: `c` references `y_v` (preserved by outer Left, nullable in inner Left) ->
        // pushes past outer Left, MUST NOT push past inner Left.
        let plan_y = test_join(
            proj_xyb,
            c,
            JoinType::Inner,
            vec![(col("y_v"), col("c_k"))],
            None,
        );
        let step1_y = rewrite(plan_y);
        assert!(step1_y.transformed);
        let LogicalPlan::Project { input: outer_l, .. } = &step1_y.data else {
            panic!("expected outer Project");
        };
        let LogicalPlan::Join {
            join_type: JoinType::Left,
            left: inner_join_y,
            ..
        } = outer_l.as_ref()
        else {
            panic!("expected outer Left");
        };
        assert!(
            inner_below_left(inner_join_y).is_none(),
            "c referencing y_v must not push past the inner Left where y is nullable"
        );
    }

    #[test]
    fn searched_case_rejects_null_extension_only_when_every_arm_is_null_under_side() {
        let right = Schema::new(vec![
            Field::new("r_val", DataType::Float64, true),
            Field::new("r_flag", DataType::Boolean, true),
        ]);
        let null_f64 = Expr::Literal(goose_ir::ScalarValue::Null(DataType::Float64));

        // Correlated scalar-subquery pattern (e.g. TPC-DS Q01/Q06/Q30/Q32/Q81/Q92, TPC-H Q20):
        // l_val > CASE WHEN true THEN CASE WHEN (r_flag IS NULL) THEN NULL ELSE r_val END ELSE NULL
        // END
        let inner_case = Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col("r_flag"))), null_f64.clone())],
            else_expr: Some(Box::new(col("r_val"))),
            data_type: DataType::Float64,
        };
        let outer_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), inner_case)],
            else_expr: Some(Box::new(null_f64.clone())),
            data_type: DataType::Float64,
        };
        let cmp = Expr::BinaryExpr {
            left: Box::new(col("l_val")),
            op: BinaryOp::Gt,
            right: Box::new(outer_case),
            data_type: DataType::Boolean,
        };
        assert!(rejects(&cmp, &right));

        // COUNT(*) decorrelation pattern (THEN 0 ELSE r_val) is NOT null-rejecting.
        let count_case = Expr::Case {
            operand: None,
            when_then: vec![(Expr::IsNull(Box::new(col("r_flag"))), lit(0.0_f64))],
            else_expr: Some(Box::new(col("r_val"))),
            data_type: DataType::Float64,
        };
        let count_cmp = Expr::BinaryExpr {
            left: Box::new(col("l_val")),
            op: BinaryOp::Gt,
            right: Box::new(count_case),
            data_type: DataType::Boolean,
        };
        assert!(!rejects(&count_cmp, &right));

        // CASE with only literal NULL arms (no reference to `right`) is not strict in `right`.
        let const_null_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), null_f64.clone())],
            else_expr: Some(Box::new(null_f64)),
            data_type: DataType::Float64,
        };
        assert!(!strict(&const_null_case, &right));

        // CASE whose ELSE returns a non-strict left column must not reject right null-extension.
        let left_fallback_case = Expr::Case {
            operand: None,
            when_then: vec![(lit(true), col("r_val"))],
            else_expr: Some(Box::new(col("l_fallback"))),
            data_type: DataType::Float64,
        };
        assert!(!strict(&left_fallback_case, &right));
    }
}
