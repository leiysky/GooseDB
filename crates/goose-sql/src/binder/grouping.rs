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

use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;

use super::expr::object_name_str;
use super::expr::SelectAliases;
use super::scope::BindScope;
use super::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::GroupByExpr;

type ExpandedGrouping = (LogicalPlan, Vec<Expr>, Vec<Vec<ScalarValue>>);

const MAX_SETS: usize = 4096;
type Sets = Vec<Vec<usize>>;

pub(super) struct Grouping {
    pub exprs: Vec<Expr>,
    // None denotes an ordinary GROUP BY without row expansion.
    pub sets: Option<Sets>,
    pub keys: Vec<Expr>,
    set_id: Option<(ColumnId, String)>,
}

fn checked_count(count: usize) -> exn::Result<(), SqlError> {
    if count > MAX_SETS {
        exn::bail!(SqlError::invalid_sql(format!(
            "GROUP BY exceeds the limit of {MAX_SETS} grouping sets"
        )));
    }
    Ok(())
}
fn product(left: Sets, right: Sets) -> exn::Result<Sets, SqlError> {
    checked_count(left.len().saturating_mul(right.len()))?;
    let mut out = Vec::with_capacity(left.len() * right.len());
    for head in left {
        for tail in &right {
            let mut keys = head.clone();
            for &key in tail {
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
            out.push(keys);
        }
    }
    Ok(out)
}

fn unaliased(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias { expr, .. } => expr,
        _ => expr,
    }
}

struct SetBuilder<'a, 'b> {
    binder: &'a SqlBinder<'b>,
    scope: &'a BindScope,
    projections: &'a [Expr],
    aliases: &'a SelectAliases,
    exprs: Vec<Expr>,
    extended: bool,
}
impl SetBuilder<'_, '_> {
    fn list(&mut self, items: &[SqlExpr]) -> exn::Result<Sets, SqlError> {
        let mut sets = vec![vec![]];
        for e in items {
            sets = product(sets, self.element(e)?)?;
        }
        Ok(sets)
    }
    fn levels(&mut self, items: &[Vec<SqlExpr>], cube: bool) -> exn::Result<Sets, SqlError> {
        self.extended = true;
        if cube && items.len() > MAX_SETS.ilog2() as usize {
            exn::bail!(SqlError::invalid_sql(
                "CUBE exceeds the limit of 4096 grouping sets"
            ));
        }
        checked_count(items.len() + 1)?;
        let mut levels = Vec::new();
        for cols in items {
            let mut choices = self.list(cols)?;
            if choices.len() != 1 {
                exn::bail!(SqlError::invalid_sql(
                    "Nested alternatives inside a ROLLUP or CUBE element are not supported"
                ));
            }
            levels.push(choices.pop().unwrap());
        }
        let mut sets = vec![vec![]];
        for group in levels {
            if cube {
                let mut with = product(sets.clone(), vec![group])?;
                with.extend(sets);
                sets = with;
            } else {
                let prefix = sets.last().unwrap().clone();
                sets.extend(product(vec![prefix], vec![group])?);
            }
        }
        if !cube {
            sets.reverse();
        }
        Ok(sets)
    }
    fn element(&mut self, e: &SqlExpr) -> exn::Result<Sets, SqlError> {
        match &e.kind {
            ExprKind::GroupingSets(alternatives) => {
                self.extended = true;
                let mut out = vec![];
                for alternative in alternatives {
                    let sets = self.list(alternative)?;
                    checked_count(out.len() + sets.len())?;
                    out.extend(sets);
                }
                return Ok(out);
            }
            ExprKind::Rollup(levels) => return self.levels(levels, false),
            ExprKind::Cube(levels) => return self.levels(levels, true),
            ExprKind::Tuple(elements) => {
                if elements.is_empty() {
                    self.extended = true;
                }
                return self.list(elements);
            }
            ExprKind::Nested(inner) => return self.element(inner),
            // The grammar represents nested ROLLUP/CUBE inside GROUPING SETS as function calls.
            ExprKind::Function(f)
                if matches!(f.name.0.as_slice(), [part] if Some(part).is_some_and(|name|
                    name.quote_style.is_none()
                        && (name.value.eq_ignore_ascii_case("ROLLUP")
                            || name.value.eq_ignore_ascii_case("CUBE")))) =>
            {
                if f.over.is_some()
                    || f.filter.is_some()
                    || f.null_treatment.is_some()
                    || !f.within_group.is_empty()
                {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set modifier"));
                }
                let FunctionArguments::List(list) = &f.args else {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set arguments"));
                };
                if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set arguments"));
                }
                let levels = list
                    .args
                    .iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr {
                            kind: ExprKind::Tuple(xs),
                            ..
                        })) => Ok(xs.clone()),
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => Ok(vec![x.clone()]),
                        _ => Err(exn::Exn::new(SqlError::invalid_sql(
                            "Invalid grouping-set argument",
                        ))),
                    })
                    .collect::<exn::Result<Vec<_>, SqlError>>()?;
                return self.levels(
                    &levels,
                    object_name_str(&f.name).eq_ignore_ascii_case("CUBE"),
                );
            }
            _ => {}
        }
        let ordinal = match &e.kind {
            ExprKind::Value(v) => match &v.value {
                crate::syntax::ast::Value::Number(n) if n.bytes().all(|b| b.is_ascii_digit()) => {
                    Some(n)
                }
                _ => None,
            },
            _ => None,
        };
        let expr = if let Some(n) = ordinal {
            let p = n
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| self.projections.get(i))
                .ok_or_else(|| {
                    SqlError::invalid_sql("GROUP BY ordinal is outside the SELECT list")
                })?;
            unaliased(p).clone()
        } else {
            self.binder
                .bind_expr_with_aliases(e, self.scope, self.aliases)?
        };
        if expr.contains_unnest() {
            exn::bail!(SqlError::invalid_sql("UNNEST is not allowed in GROUP BY"));
        }
        if expr.contains_grouping() || expr.contains_aggregate() || expr.contains_window() {
            exn::bail!(SqlError::invalid_sql(
                "GROUP BY cannot contain GROUPING, aggregate or window functions"
            ));
        }
        let index = if let Some(i) = self.exprs.iter().position(|g| g == &expr) {
            i
        } else {
            self.exprs.push(expr);
            self.exprs.len() - 1
        };
        Ok(vec![vec![index]])
    }
}

impl Grouping {
    pub(super) fn bind(
        binder: &mut SqlBinder,
        group_by: &GroupByExpr,
        scope: &BindScope,
        input: &Schema,
        projections: &[Expr],
        aliases: &SelectAliases,
    ) -> exn::Result<Self, SqlError> {
        let GroupByExpr::Expressions(items) = group_by else {
            let mut exprs = Vec::new();
            for expr in projections.iter().map(unaliased) {
                if !expr.contains_aggregate()
                    && !expr.contains_window()
                    && !expr.contains_grouping()
                    && !exprs.contains(expr)
                {
                    exprs.push(expr.clone());
                }
            }
            return Ok(Self {
                keys: exprs.clone(),
                exprs,
                sets: None,
                set_id: None,
            });
        };
        let mut builder = SetBuilder {
            binder,
            scope,
            projections,
            aliases,
            exprs: vec![],
            extended: false,
        };
        let sets = builder.list(items)?;
        let SetBuilder {
            exprs, extended, ..
        } = builder;
        if !extended {
            return Ok(Self {
                keys: exprs.clone(),
                exprs,
                sets: None,
                set_id: None,
            });
        }
        let mut fresh = |base| loop {
            let n = binder.next_unique_col(base);
            if input.index_of(&n).is_none() {
                break n;
            }
        };
        let keys = exprs
            .iter()
            .map(|e| col_with_id(next_column_id(), None, fresh("group_key"), e.get_type()))
            .collect();
        Ok(Self {
            exprs,
            sets: Some(sets),
            keys,
            set_id: Some((next_column_id(), fresh("grouping_set_id"))),
        })
    }

    pub(super) fn expand(
        &self,
        plan: LogicalPlan,
        aggs: &[Expr],
    ) -> exn::Result<ExpandedGrouping, SqlError> {
        let (Some(sets), Some((set_col_id, id))) = (&self.sets, &self.set_id) else {
            return Ok((plan, self.keys.clone(), vec![]));
        };
        let schema = plan.schema();
        let mut raw = HashSet::new();
        for agg in aggs {
            agg.referenced_column_keys(&mut raw);
        }
        let passthrough_fields: Vec<&Field> = schema
            .fields
            .iter()
            .filter(|f| raw.contains(&f.key()))
            .collect();
        let passthrough: Vec<_> = passthrough_fields.iter().map(|f| col_ref(f)).collect();
        let nulls = self
            .exprs
            .iter()
            .map(|e| {
                Ok(ScalarValue::Null(
                    e.data_type(&schema).map_err(SqlError::from)?,
                ))
            })
            .collect::<exn::Result<Vec<_>, SqlError>>()?;
        let mut defaults = Vec::new();
        let mut projections = Vec::new();
        for (index, set) in sets.iter().enumerate() {
            let set_id = ScalarValue::Int64(index as i64);
            let mut projection = self
                .exprs
                .iter()
                .enumerate()
                .map(|(i, e)| {
                    if set.contains(&i) {
                        e.clone()
                    } else {
                        Expr::Literal(nulls[i].clone())
                    }
                })
                .collect::<Vec<_>>();
            projection.push(Expr::Literal(set_id.clone()));
            projection.extend(passthrough.iter().cloned());
            if set.is_empty() {
                let mut key = nulls.clone();
                key.push(set_id);
                defaults.push(key);
            }
            projections.push(projection);
        }
        let set_col_expr = col_with_id(*set_col_id, None, id, DataType::Int64);
        let mut keys = self.keys.clone();
        keys.push(set_col_expr.clone());
        let names = keys
            .iter()
            .chain(&passthrough)
            .map(Expr::output_name)
            .collect::<Vec<_>>();
        let mut expand_schema =
            goose_ir::plan::expand_schema(&schema, &projections, &names).map_err(SqlError::from)?;
        for (idx, field) in expand_schema.fields.iter_mut().enumerate() {
            if let Some(Expr::Column { id: cid, .. }) = keys.get(idx) {
                field.id = Some(*cid);
            } else if let Some(pf) = passthrough_fields.get(idx - keys.len()) {
                field.id = pf.id;
            }
        }
        // Restore the original group names on Aggregate, including names referenced
        // lexically by correlated subqueries above it.
        let mut group_exprs = self
            .keys
            .iter()
            .zip(&self.exprs)
            .map(|(key, expr)| key.clone().alias(expr.output_name()))
            .collect::<Vec<_>>();
        group_exprs.push(set_col_expr);
        Ok((
            LogicalPlan::Expand {
                input: Box::new(plan),
                projections,
                schema: expand_schema,
            },
            group_exprs,
            defaults,
        ))
    }

    fn mask(&self, args: &[Expr], group_ids: &[ColumnId]) -> exn::Result<Expr, SqlError> {
        if self.exprs.is_empty() && self.sets.is_none() {
            exn::bail!(SqlError::invalid_sql("GROUPING requires GROUP BY"));
        }
        let ids = args
            .iter()
            .map(|a| {
                self.exprs.iter().position(|e| e == a).ok_or_else(|| {
                    exn::Exn::new(SqlError::invalid_sql(format!(
                        "GROUPING argument {a} is not a grouping expression"
                    )))
                })
            })
            .collect::<exn::Result<Vec<_>, SqlError>>()?;
        let (Some(sets), Some((set_col_id, id))) = (&self.sets, &self.set_id) else {
            return Ok(lit(0_i64));
        };
        let masks: Vec<_> = sets
            .iter()
            .map(|set| {
                ids.iter()
                    .fold(0_i64, |mask, i| (mask << 1) | i64::from(!set.contains(i)))
            })
            .collect();
        let default = *masks
            .last()
            .ok_or_else(|| SqlError::invalid_sql("No grouping sets"))?;
        let when_then = masks
            .iter()
            .enumerate()
            .filter(|(_, mask)| **mask != default)
            .map(|(i, mask)| (lit(i as i64), lit(*mask)))
            .collect::<Vec<_>>();
        if when_then.is_empty() {
            return Ok(lit(default));
        }
        let agg_set_id = group_ids
            .get(self.exprs.len())
            .copied()
            .unwrap_or(*set_col_id);
        Ok(Expr::Case {
            operand: Some(Box::new(col_with_id(agg_set_id, None, id, DataType::Int64))),
            when_then,
            else_expr: Some(Box::new(lit(default))),
            data_type: DataType::Int64,
        })
    }

    pub(super) fn resolve(
        &self,
        expr: Expr,
        group_ids: &[ColumnId],
    ) -> exn::Result<Expr, SqlError> {
        if let Expr::Grouping(args) = &expr {
            return self.mask(args, group_ids);
        }
        if let Some(i) = self.exprs.iter().position(|g| g == &expr) {
            let gid = group_ids.get(i).copied().unwrap_or(ColumnId::UNBOUND);
            return Ok(col_with_id(
                gid,
                None,
                self.exprs[i].output_name(),
                self.exprs[i].get_type(),
            ));
        }
        Ok(
            goose_ir::try_map_expr_children::<exn::Exn<SqlError>, _>(expr, |child| {
                Ok(Transformed::yes(self.resolve(child, group_ids)?))
            })?
            .data,
        )
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;

    use super::*;
    use crate::binder::test_support::bind;
    use crate::binder::test_support::bind_error;
    use crate::binder::test_support::find_plan;

    /// For each expanded grouping set, which of the first `keys` grouping expressions it keeps.
    /// Also returns the default rows the aggregate emits for empty grouping sets.
    fn grouping_sets(sql: &str, keys: usize) -> (Vec<Vec<bool>>, Vec<Vec<ScalarValue>>) {
        let plan = bind(sql);
        let Some(LogicalPlan::Expand { projections, .. }) =
            find_plan(&plan, &|p| matches!(p, LogicalPlan::Expand { .. }))
        else {
            panic!("{sql}: no Expand in {plan:?}");
        };
        let Some(LogicalPlan::Aggregate { default_groups, .. }) =
            find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
        else {
            panic!("{sql}: no Aggregate");
        };
        let sets = projections
            .iter()
            .enumerate()
            .map(|(index, projection)| {
                // Each projection carries its own set number after the keys.
                assert_eq!(
                    projection[keys],
                    Expr::Literal(ScalarValue::Int64(index as i64)),
                    "{sql}"
                );
                projection[..keys]
                    .iter()
                    .map(|e| !matches!(e, Expr::Literal(ScalarValue::Null(_))))
                    .collect()
            })
            .collect();
        (sets, default_groups.clone())
    }

    #[test]
    fn product_concatenates_sets_without_repeating_keys() {
        assert_eq!(
            product(vec![vec![0], vec![1]], vec![vec![1], vec![2], vec![]]).unwrap(),
            [
                vec![0, 1],
                vec![0, 2],
                vec![0],
                vec![1],
                vec![1, 2],
                vec![1]
            ]
        );
        assert_eq!(
            product(vec![vec![]], vec![]).unwrap(),
            Vec::<Vec<usize>>::new()
        );
        checked_count(MAX_SETS).unwrap();
        let error = checked_count(MAX_SETS + 1).unwrap_err();
        assert_eq!(
            error.message,
            "GROUP BY exceeds the limit of 4096 grouping sets"
        );
        assert!(product(vec![vec![0]; 65], vec![vec![1]; 64]).is_err());
    }

    #[test]
    fn rollup_cube_and_grouping_sets_expand_in_declaration_order() {
        let (t, f) = (true, false);
        for (sql, keys, expected, defaults) in [
            (
                "SELECT a, b, COUNT(*) FROM t GROUP BY ROLLUP(a, b)",
                2,
                vec![vec![t, t], vec![t, f], vec![f, f]],
                1,
            ),
            (
                "SELECT a, b, COUNT(*) FROM t GROUP BY CUBE(a, b)",
                2,
                vec![vec![t, t], vec![f, t], vec![t, f], vec![f, f]],
                1,
            ),
            (
                "SELECT a, b, COUNT(*) FROM t GROUP BY GROUPING SETS ((a, b), (a), ())",
                2,
                vec![vec![t, t], vec![t, f], vec![f, f]],
                1,
            ),
            (
                "SELECT a, b, COUNT(*) FROM t GROUP BY a, ROLLUP(b)",
                2,
                vec![vec![t, t], vec![t, f]],
                0,
            ),
            (
                "SELECT a, b, COUNT(*) FROM t GROUP BY ROLLUP(a), ROLLUP(b)",
                2,
                vec![vec![t, t], vec![t, f], vec![f, t], vec![f, f]],
                1,
            ),
            // Repeated expressions share one key and repeated sets are kept.
            (
                "SELECT a, COUNT(*) FROM t GROUP BY GROUPING SETS ((a), (a, a), (A))",
                1,
                vec![vec![t], vec![t], vec![t]],
                0,
            ),
            // A ROLLUP written inside GROUPING SETS contributes all of its levels.
            (
                "SELECT a, b, c, COUNT(*) FROM t GROUP BY GROUPING SETS (ROLLUP(a, b), (c))",
                3,
                vec![vec![t, t, f], vec![t, f, f], vec![f, f, f], vec![f, f, t]],
                1,
            ),
            ("SELECT COUNT(*) FROM t GROUP BY ()", 0, vec![vec![]], 1),
        ] {
            let (sets, default_groups) = grouping_sets(sql, keys);
            assert_eq!(sets, expected, "{sql}");
            assert_eq!(default_groups.len(), defaults, "{sql}");
            for row in &default_groups {
                // Keys of an empty set are typed NULLs followed by the set number.
                assert_eq!(row.len(), keys + 1, "{sql}");
                assert!(row[..keys].iter().all(ScalarValue::is_null), "{sql}");
            }
        }
        let (_, defaults) = grouping_sets("SELECT a, b FROM t GROUP BY ROLLUP(a, b)", 2);
        assert_eq!(
            defaults,
            [vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Int64(2),
            ]]
        );
    }

    #[test]
    fn plain_group_by_and_ordinals_need_no_expansion() {
        let plan = bind("SELECT b, a + 1 AS n, COUNT(*) FROM t GROUP BY 2, b");
        assert!(find_plan(&plan, &|p| matches!(p, LogicalPlan::Expand { .. })).is_none());
        let Some(LogicalPlan::Aggregate { group_exprs, .. }) =
            find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
        else {
            panic!("{plan:?}");
        };
        assert_eq!(group_exprs.len(), 2);
        assert_eq!(group_exprs[0].get_type(), DataType::Int64);
        assert_eq!(group_exprs[1].get_type(), DataType::Utf8);
        let (sets, _) = grouping_sets("SELECT b, COUNT(*) FROM t GROUP BY ROLLUP(1)", 1);
        assert_eq!(sets, [vec![true], vec![false]]);
    }

    /// Output names of the grouping keys of the query's aggregate.
    fn group_keys(sql: &str) -> Vec<String> {
        let plan = bind(sql);
        let Some(LogicalPlan::Aggregate { group_exprs, .. }) =
            find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
        else {
            panic!("{sql}: no Aggregate in {plan:?}");
        };
        group_exprs.iter().map(Expr::output_name).collect()
    }

    #[test]
    fn group_by_all_groups_by_every_plain_select_expression() {
        for (sql, keys) in [
            // Wildcards expand first; EXCLUDE removes the aggregated column.
            (
                "SELECT * EXCLUDE (c), SUM(c) FROM t GROUP BY ALL",
                vec!["a", "b"],
            ),
            (
                "SELECT * REPLACE (a + 1 AS a), COUNT(*) FROM t GROUP BY all",
                vec!["(a + 1)", "b", "c"],
            ),
            // Repeated expressions share one key, whatever their aliases.
            (
                "SELECT a + 1 AS k, a + 1 AS j, b, COUNT(*) FROM t GROUP BY ALL",
                vec!["(a + 1)", "b"],
            ),
            // Aggregates and window functions are not keys.
            (
                "SELECT a, SUM(c) AS s, ROW_NUMBER() OVER (ORDER BY a) FROM t GROUP BY ALL",
                vec!["a"],
            ),
            // Without a plain expression the query is a global aggregate.
            ("SELECT COUNT(*), SUM(a) FROM t GROUP BY ALL", vec![]),
        ] {
            assert_eq!(group_keys(sql), keys, "{sql}");
        }
        // HAVING, QUALIFY and ORDER BY reach the grouped expressions through their aliases.
        let plan = bind(
            "SELECT a + 1 AS k, COUNT(*) AS n FROM t GROUP BY ALL
             HAVING k > 1 AND n > 0 QUALIFY ROW_NUMBER() OVER (ORDER BY k) = 1 ORDER BY ALL DESC",
        );
        assert_eq!(plan.schema().len(), 2);
        let error = bind_error("SELECT a, COUNT(*) FROM t GROUP BY ALL HAVING c > 0");
        assert_eq!(error.code, ErrorCode::InvalidSql, "{error:?}");
        let error = bind_error("SELECT a + SUM(c) FROM t GROUP BY ALL");
        assert_eq!(error.code, ErrorCode::InvalidSql, "{error:?}");
    }

    #[test]
    fn a_full_twelve_column_cube_is_the_largest_accepted() {
        let cube = |n: usize| {
            (0..n)
                .map(|i| format!("a + {i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let (sets, defaults) = grouping_sets(
            &format!("SELECT COUNT(*) FROM t GROUP BY CUBE({})", cube(12)),
            12,
        );
        assert_eq!((sets.len(), defaults.len()), (4096, 1));
        let error = bind_error(&format!(
            "SELECT COUNT(*) FROM t GROUP BY CUBE({})",
            cube(13)
        ));
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                ErrorCode::InvalidSql,
                "CUBE exceeds the limit of 4096 grouping sets"
            )
        );
    }

    #[test]
    fn grouping_masks_flag_the_keys_each_set_rolls_up() {
        let plan = bind("SELECT a, b, GROUPING(a, b) AS g FROM t GROUP BY ROLLUP(a, b)");
        let mut masks = None;
        plan.any_expr(&mut |e| {
            if let Expr::Case {
                when_then,
                else_expr: Some(default),
                ..
            } = e
            {
                masks = Some((when_then.clone(), (**default).clone()));
                return true;
            }
            false
        });
        let (when_then, default) = masks.expect("GROUPING over ROLLUP maps set numbers to masks");
        // Sets (a, b), (a) and () give masks 0b00, 0b01 and 0b11; the last is the default.
        assert_eq!(
            when_then,
            [(lit(0_i64), lit(0_i64)), (lit(1_i64), lit(1_i64))]
        );
        assert_eq!(default, lit(3_i64));
        // Without grouping sets GROUPING is constant zero.
        let schema = bind("SELECT a, GROUPING(a) AS g FROM t GROUP BY a").schema();
        assert_eq!(schema.field(1).data_type, DataType::Int64);
    }

    #[test]
    fn invalid_group_by_clauses_report_stable_errors() {
        let wide = |n: usize| {
            (0..n)
                .map(|i| format!("a + {i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        for (sql, message) in [
            (
                format!(
                    "SELECT COUNT(*) FROM t GROUP BY CUBE({}), CUBE({})",
                    wide(7),
                    wide(6)
                ),
                "GROUP BY exceeds the limit of 4096 grouping sets",
            ),
            (
                "SELECT a, b FROM t GROUP BY 3".to_owned(),
                "GROUP BY ordinal is outside the SELECT list",
            ),
            (
                "SELECT a FROM t GROUP BY 0".to_owned(),
                "GROUP BY ordinal is outside the SELECT list",
            ),
            (
                "SELECT COUNT(*) FROM t GROUP BY COUNT(*)".to_owned(),
                "GROUP BY cannot contain GROUPING, aggregate or window functions",
            ),
            (
                "SELECT COUNT(*) FROM t GROUP BY ROLLUP(CUBE(a))".to_owned(),
                "Nested alternatives inside a ROLLUP or CUBE element are not supported",
            ),
        ] {
            let error = bind_error(&sql);
            assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error:?}");
            assert_eq!(error.message, message, "{sql}");
        }
        let error = bind_error("SELECT GROUPING(a) FROM t");
        assert_eq!(error.code, ErrorCode::InvalidSql);
        assert!(error.message.contains("GROUPING"), "{error:?}");
        let error = bind_error("SELECT a, GROUPING(c) FROM t GROUP BY ROLLUP(a)");
        assert_eq!(error.code, ErrorCode::InvalidSql);
        assert!(error.message.contains("GROUPING"), "{error:?}");
    }
}
