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

//! Scalar aggregate branches over the same scan each contribute exactly one row.
//! Share the scan while preserving the three-valued selection on each argument.
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up_opt;
use goose_ir::transform_plan_down_infallible;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;

use crate::OptimizerRule;

pub struct MergeSameTableAggregates;
impl OptimizerRule for MergeSameTableAggregates {
    fn name(&self) -> &'static str {
        "MergeSameTableAggregates"
    }
    fn optimize(&self, p: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        let r = transform_plan_down_infallible(p, &mut |p| match fuse(&p) {
            Some(plan) => Transformed::yes(plan),
            None => Transformed::no(p),
        });
        Ok((r.data, r.transformed))
    }
}
struct Branch {
    source: LogicalPlan,
    predicate: Option<Expr>,
    arguments: Vec<(AggFunc, bool, Expr)>,
}
fn plain(e: &Expr, schema: &Schema) -> Option<Expr> {
    transform_expr_up_opt(e.clone(), &mut |e| match e {
        Expr::Column {
            id,
            ref qualifier,
            ref name,
            ..
        } => {
            let i = schema.resolve_column(id, qualifier.as_deref(), name)?;
            Some(Transformed::yes(col_ref(&schema.fields[i])))
        }
        Expr::OuterColumn { .. }
        | Expr::Exists { .. }
        | Expr::ScalarSubquery(_)
        | Expr::InSubquery { .. }
        | Expr::Aggregate { .. }
        | Expr::WindowFunction(_)
        | Expr::Grouping(_) => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|v| v.data)
}
fn branch(mut p: &LogicalPlan) -> Option<Branch> {
    let mut outputs: Vec<usize> = (0..p.schema().len()).collect();
    loop {
        match p {
            LogicalPlan::SubqueryAlias { input, .. } => p = input,
            LogicalPlan::Project { input, exprs, .. } => {
                let schema = input.schema();
                outputs = outputs
                    .iter()
                    .map(|&i| {
                        let e = super::bindings::unalias(exprs.get(i)?);
                        let Expr::Column {
                            id,
                            name,
                            qualifier,
                            ..
                        } = e
                        else {
                            return None;
                        };
                        schema.resolve_column(*id, qualifier.as_deref(), name)
                    })
                    .collect::<Option<_>>()?;
                p = input;
            }
            _ => break,
        }
    }
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        aggr_exprs,
        default_groups,
        ..
    } = p
    else {
        return None;
    };
    if !group_exprs.is_empty() || !default_groups.is_empty() {
        return None;
    }
    let mut source = input.as_ref();
    let mut predicates = Vec::new();
    loop {
        match source {
            LogicalPlan::SubqueryAlias { input, .. } => source = input,
            LogicalPlan::Filter { input, predicate } => {
                predicates.push(plain(predicate, &input.schema())?);
                source = input;
            }
            _ => break,
        }
    }
    let source = match source {
        LogicalPlan::TableScan(scan) if scan.limit.is_none() => {
            for e in &scan.filters {
                predicates.push(plain(e, &scan.schema)?);
            }
            LogicalPlan::TableScan(TableScanSpec::new(&scan.table_name, scan.schema.clone()))
        }
        other => other.clone(),
    };
    let schema = source.schema();
    let mut all = Vec::new();
    for p in predicates.into_iter().rev() {
        if !super::bindings::total(&p, &schema) {
            return None;
        }
        if !all.contains(&p) {
            all.push(p);
        }
    }
    let predicate = combine_conjunction(all);
    let arguments = outputs
        .into_iter()
        .map(|i| {
            let Expr::Aggregate {
                func,
                args,
                distinct,
                filter: None,
                ..
            } = aggr_exprs.get(i)?
            else {
                return None;
            };
            if func.is_extended() {
                return None;
            }
            let value = match args.as_slice() {
                [] if *func == AggFunc::Count && !distinct => lit(1i64),
                [e] => plain(e, &input.schema())?,
                _ => return None,
            };
            Some((*func, *distinct, value))
        })
        .collect::<Option<_>>()?;
    Some(Branch {
        source,
        predicate,
        arguments,
    })
}
fn fuse(plan: &LogicalPlan) -> Option<LogicalPlan> {
    use std::collections::HashMap;
    use std::collections::HashSet;

    use super::bindings::canonical;
    use super::bindings::map_columns;
    use super::bindings::slot;
    fn scalar(p: &LogicalPlan) -> bool {
        match p {
            LogicalPlan::Aggregate {
                group_exprs,
                default_groups,
                ..
            } => group_exprs.is_empty() && default_groups.is_empty(),
            LogicalPlan::Project { input, .. } | LogicalPlan::SubqueryAlias { input, .. } => {
                scalar(input)
            }
            LogicalPlan::Join {
                left,
                right,
                join_type: JoinType::Cross | JoinType::Single | JoinType::Inner,
                on,
                filter: None,
                ..
            } => on.is_empty() && scalar(left) && scalar(right),
            _ => false,
        }
    }
    fn collect<'a>(p: &'a LogicalPlan, leaves: &mut Vec<&'a LogicalPlan>) {
        if let LogicalPlan::Join {
            left,
            right,
            on,
            filter: None,
            join_type,
            ..
        } = p
        {
            if on.is_empty()
                && (matches!(join_type, JoinType::Cross | JoinType::Inner)
                    || (*join_type == JoinType::Single && scalar(right)))
            {
                collect(left, leaves);
                collect(right, leaves);
                return;
            }
        }
        leaves.push(p);
    }
    if !matches!(plan, LogicalPlan::Join { .. }) {
        return None;
    }
    let mut leaves = Vec::new();
    collect(plan, &mut leaves);
    if leaves.len() < 2 {
        return None;
    }
    let mut groups = HashMap::<LogicalPlan, Vec<(usize, Branch)>>::new();
    for (i, leaf) in leaves.iter().enumerate() {
        if let Some(b) = branch(leaf) {
            let Some(key) = canonical(&b.source) else {
                continue;
            };
            groups.entry(key).or_default().push((i, b));
        }
    }
    if !groups.values().any(|v| v.len() > 1) {
        return None;
    }
    let schema = plan.schema();
    let mut used = HashSet::new();
    if schema.fields.iter().any(|f| !used.insert(&f.name)) {
        return None;
    }
    let mut replacements = HashMap::new();
    let mut consumed = HashSet::new();
    // Use the join's bound output labels; SQL may rename colliding leaf names.
    let mut offset = 0;
    let mut labels = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let s = leaf.schema();
        let fields = schema.fields.get(offset..offset + s.len())?;
        if s.fields
            .iter()
            .zip(fields)
            .any(|(a, b)| a.data_type != b.data_type)
        {
            return None;
        }
        offset += s.len();
        labels.push(Schema::new(fields.to_vec()));
    }
    if offset != schema.len() {
        return None;
    }
    for group in groups.into_values().filter(|v| v.len() > 1) {
        let first = group[0].0;
        let source = group[0].1.source.clone();
        let target = source.schema();
        let mut fields = vec![];
        let mut branches = vec![];
        for (i, mut branch) in group {
            let schema = branch.source.schema();
            let translate = |v: &Expr| {
                map_columns(v, |e| {
                    let i = slot(e, &schema)?;
                    let mapped = col_ref(target.fields.get(i)?);
                    (slot(&mapped, &target) == Some(i)).then_some(mapped)
                })
            };
            if let Some(e) = &branch.predicate {
                branch.predicate = Some(translate(e)?);
            }
            for (_, _, e) in &mut branch.arguments {
                *e = translate(e)?;
            }
            branches.push(branch);
            fields.extend(labels[i].fields.iter().cloned());
            consumed.insert(i);
        }
        replacements.insert(first, fused(source, branches, fields)?);
    }
    let mut nodes = Vec::new();
    for (i, p) in leaves.into_iter().enumerate() {
        if let Some(merged) = replacements.remove(&i) {
            nodes.push(merged);
        } else if !consumed.contains(&i) {
            let before = p.schema();
            if before == labels[i] {
                nodes.push(p.clone());
                continue;
            }
            let exprs = before
                .fields
                .iter()
                .zip(&labels[i].fields)
                .enumerate()
                .map(|(i, (src, dst))| {
                    let e = col_ref(src);
                    (slot(&e, &before) == Some(i)).then(|| e.alias(&dst.name))
                })
                .collect::<Option<Vec<_>>>()?;
            nodes.push(LogicalPlan::Project {
                input: Box::new(p.clone()),
                exprs,
                schema: labels[i].clone(),
            });
        }
    }
    let mut nodes = nodes.into_iter();
    let first = nodes.next()?;
    let joined = nodes.fold(first, |left, right| LogicalPlan::Join {
        schema: left.schema().merge(&right.schema()),
        left: Box::new(left),
        right: Box::new(right),
        on: vec![],
        filter: None,
        join_type: JoinType::Cross,
    });
    Some(if joined.schema() == schema {
        joined
    } else {
        let exprs = schema.fields.iter().map(col_ref).collect();
        LogicalPlan::Project {
            input: Box::new(joined),
            exprs,
            schema,
        }
    })
}
fn fused(
    mut scan: LogicalPlan,
    mut leaves: Vec<Branch>,
    fields: Vec<Field>,
) -> Option<LogicalPlan> {
    // Factor conjuncts shared by every branch into the outer Filter so PredicatePushdown
    // can push join keys and shared dimension filters directly instead of burying them in
    // an N-way disjunction. Under SQL 3VL, every row surviving Filter(C AND ...) satisfies
    // C = TRUE, so each branch's CASE WHEN only needs its residual conjuncts D_i.
    let mut common = Vec::new();
    if leaves.iter().all(|b| b.predicate.is_some()) {
        let split: Vec<Vec<Expr>> = leaves
            .iter()
            .map(|b| {
                let mut unique = Vec::new();
                if let Some(p) = &b.predicate {
                    for c in split_conjunction(p.clone()) {
                        if !unique.contains(&c) {
                            unique.push(c);
                        }
                    }
                }
                unique
            })
            .collect();
        for c in &split[0] {
            if split[1..].iter().all(|other| other.contains(c)) {
                common.push(c.clone());
            }
        }
        if !common.is_empty() {
            for (b, cs) in leaves.iter_mut().zip(split) {
                let diff = cs.into_iter().filter(|c| !common.contains(c)).collect();
                b.predicate = combine_conjunction(diff);
            }
        }
    }
    let mut predicates = Vec::new();
    for pred in leaves.iter().filter_map(|b| b.predicate.as_ref()) {
        if !predicates.contains(pred) {
            predicates.push(pred.clone());
        }
    }
    let mut outer_conjuncts = common;
    if leaves.iter().all(|b| b.predicate.is_some()) {
        let disjunction = predicates.iter().cloned().reduce(Expr::or)?;
        outer_conjuncts.push(disjunction);
    }
    if let Some(predicate) = combine_conjunction(outer_conjuncts) {
        scan = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate,
        };
    }
    let mut masks = Vec::new();
    for predicate in &predicates {
        let mut values = std::collections::HashSet::new();
        for branch in leaves
            .iter()
            .filter(|b| b.predicate.as_ref() == Some(predicate))
        {
            values.extend(branch.arguments.iter().map(|(_, _, v)| v));
        }
        if values.len() > 1 {
            masks.push(predicate.clone());
        }
    }
    let scan_schema = scan.schema();
    let mut mask_refs = Vec::new();
    if !masks.is_empty() {
        let mut exprs = scan_schema.fields.iter().map(col_ref).collect::<Vec<_>>();
        let mut fields = scan_schema.fields.clone();
        for (i, pred) in masks.iter().enumerate() {
            let name = format!("__fused_pred_{i}");
            if scan_schema.index_of(&name).is_some() {
                return None;
            }
            let mask_id = next_column_id();
            let mask = Expr::Case {
                operand: None,
                when_then: vec![(pred.clone(), lit(true))],
                else_expr: None,
                data_type: DataType::Boolean,
            }
            .alias(&name);
            let field = mask.to_field(&scan_schema).ok()?.with_id(mask_id);
            mask_refs.push(col_ref(&field));
            fields.push(field);
            exprs.push(mask);
        }
        scan = LogicalPlan::Project {
            input: Box::new(scan),
            exprs,
            schema: Schema::new(fields),
        };
    }
    let mut arguments = Vec::new();
    let mut arg_ids = Vec::new();
    let mut aggs = Vec::new();
    for b in leaves {
        for (func, distinct, value) in b.arguments {
            let e = if let Some(p) = &b.predicate {
                let pred = masks
                    .iter()
                    .position(|m| m == p)
                    .map_or_else(|| p.clone(), |i| mask_refs[i].clone());
                let dt = value.get_type();
                Expr::Case {
                    operand: None,
                    when_then: vec![(pred, value)],
                    else_expr: None,
                    data_type: dt,
                }
            } else {
                value
            };
            let i = arguments.iter().position(|x| x == &e).unwrap_or_else(|| {
                arguments.push(e);
                arg_ids.push(next_column_id());
                arguments.len() - 1
            });
            let arg_dt = arguments[i].get_type();
            let out_dt = fields.get(aggs.len())?.data_type.clone();
            aggs.push(Expr::Aggregate {
                order_by: Vec::new(),
                func,
                args: vec![col_with_id(
                    arg_ids[i],
                    None,
                    format!("__fused_arg_{i}"),
                    arg_dt,
                )],
                distinct,
                filter: None,
                data_type: out_dt,
            });
        }
    }
    if aggs.len() != fields.len() {
        return None;
    }
    let exprs = arguments
        .into_iter()
        .enumerate()
        .map(|(i, e)| e.alias(format!("__fused_arg_{i}")))
        .collect::<Vec<_>>();
    let arg_fields = exprs
        .iter()
        .zip(&arg_ids)
        .map(|(e, &id)| Ok::<_, IrError>(e.to_field(&scan.schema())?.with_id(id)))
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let projection = LogicalPlan::Project {
        input: Box::new(scan),
        exprs,
        schema: Schema::new(arg_fields),
    };
    let aggregate = LogicalPlan::Aggregate {
        input: Box::new(projection),
        default_groups: vec![],
        group_exprs: vec![],
        aggr_exprs: aggs,
        schema: Schema::new(fields),
    };
    Some(aggregate)
}
