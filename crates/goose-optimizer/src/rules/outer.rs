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

// Rebind references to the original slot's exact field name before changing
// either input. This also prevents a qualifier fallback from capturing a new field.
fn inner_below_left(plan: &LogicalPlan) -> Option<LogicalPlan> {
    use super::bindings::map_columns;
    use super::bindings::slot;
    use super::bindings::total;
    let LogicalPlan::Join {
        left,
        right: c,
        join_type: JoinType::Inner,
        on,
        filter,
        schema,
    } = plan
    else {
        return None;
    };
    let LogicalPlan::Join {
        left: a,
        right: b,
        join_type: JoinType::Left,
        on: outer_on,
        filter: outer_filter,
        schema: ab,
    } = left.as_ref()
    else {
        return None;
    };
    if on.is_empty() {
        return None;
    }
    let (sa, sb, sc) = (a.schema(), b.schema(), c.schema());
    let abc = ab.merge(&sc);
    let ac = sa.merge(&sc);
    if abc != *schema
        || ab.len() != sa.len() + sb.len()
        || ab.fields[..sa.len()] != sa.fields
        || ab.fields[sa.len()..]
            .iter()
            .zip(&sb.fields)
            .any(|(out, input)| out.name != input.name || out.data_type != input.data_type)
        || abc
            .fields
            .iter()
            .map(|f| &f.name)
            .collect::<std::collections::HashSet<_>>()
            .len()
            != abc.len()
    {
        return None;
    }
    let bind = |e: &Expr, from: &Schema, to: &Schema| {
        if !total(e, from) {
            return None;
        }
        map_columns(e, |v| {
            let field = &from.fields[slot(v, from)?];
            to.index_of(&field.name)?;
            Some(goose_ir::col_ref(field))
        })
    };
    let inner_keys = on
        .iter()
        .map(|(l, r)| Some((bind(l, ab, &sa)?, bind(r, &sc, &sc)?)))
        .collect::<Option<Vec<_>>>()?;
    let inner_filter = match filter {
        Some(e) => Some(bind(e, &abc, &ac)?),
        None => None,
    };
    let abb = sa.merge(&sb);
    let left_keys = outer_on
        .iter()
        .map(|(l, r)| Some((bind(l, &sa, &sa)?, bind(r, &sb, &sb)?)))
        .collect::<Option<Vec<_>>>()?;
    let left_filter = match outer_filter {
        Some(e) => Some(bind(e, &abb, &abb)?),
        None => None,
    };
    let acb = ac.merge(&Schema::new(ab.fields[sa.len()..].to_vec()));
    let inner = LogicalPlan::Join {
        left: a.clone(),
        right: c.clone(),
        join_type: JoinType::Inner,
        on: inner_keys,
        filter: inner_filter,
        schema: ac,
    };
    let outer = LogicalPlan::Join {
        left: Box::new(inner),
        right: b.clone(),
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
