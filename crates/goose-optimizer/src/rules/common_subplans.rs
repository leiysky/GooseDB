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

//! Materialize repeated deterministic relational subtrees within one query.
use std::collections::HashMap;

use goose_ir::col_ref;
use goose_ir::map_plan_children;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::stats::cardinality::source_column;
use goose_ir::transform_plan_up;
use goose_ir::CteDef;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;

use super::bindings::canonical;
use super::bindings::slot;
use crate::OptimizerRule;

pub struct CommonSubplans;
pub(crate) struct PreReorderCommonSubplans;

fn shareable(p: &LogicalPlan, allow_reorderable_joins: bool) -> bool {
    if let LogicalPlan::Window { window_exprs, .. } = p {
        return !window_exprs.iter().any(|w| {
            w.func == goose_ir::WindowFunc::RowNumber
                && w.partition_by.is_empty()
                && w.order_by.is_empty()
        });
    }
    match p {
        LogicalPlan::Join {
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => allow_reorderable_joins,
        LogicalPlan::Join { .. }
        | LogicalPlan::AsofJoin { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Expand { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::Union { .. } => true,
        _ => false,
    }
}
/// Reconstruct positional lineage before column pruning for inner equijoin trees.
/// The widened tree is a comparison key only. A consumer always reads the
/// payload of an actual candidate that contains all its projected columns.
fn join_lineage(p: &LogicalPlan) -> Option<(LogicalPlan, Vec<usize>)> {
    use goose_ir::JoinType;
    use goose_ir::Schema;

    use super::bindings::map_columns;
    let rebind = |e: &Expr, src: &Schema, slots: &[usize], dst: &Schema| {
        map_columns(e, |c| {
            let i = slots[slot(c, src)?];
            let col = col_ref(dst.field(i));
            (slot(&col, dst) == Some(i)).then_some(col)
        })
    };
    match p {
        LogicalPlan::TableScan(s) if s.limit.is_none() => {
            let mut s = s.clone();
            let cols = s
                .projection
                .take()
                .unwrap_or_else(|| (0..s.schema.len()).collect());
            Some((LogicalPlan::TableScan(s), cols))
        }
        LogicalPlan::SubqueryAlias { input, .. } => join_lineage(input),
        LogicalPlan::Project { input, exprs, .. } => {
            let (def, cols) = join_lineage(input)?;
            let schema = input.schema();
            let out = exprs
                .iter()
                .map(|e| Some(cols[slot(e, &schema)?]))
                .collect::<Option<_>>()?;
            Some((def, out))
        }
        LogicalPlan::Filter { input, predicate } => {
            let (def, cols) = join_lineage(input)?;
            let predicate = rebind(predicate, &input.schema(), &cols, &def.schema())?;
            Some((
                LogicalPlan::Filter {
                    input: Box::new(def),
                    predicate,
                },
                cols,
            ))
        }
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner,
            on,
            filter: None,
            ..
        } => {
            let (l, mut ls) = join_lineage(left)?;
            let (r, rs) = join_lineage(right)?;
            let (left_input, right_input) = (left.schema(), right.schema());
            let (left_full, right_full) = (l.schema(), r.schema());
            let keys = on
                .iter()
                .map(|(a, b)| {
                    Some((
                        rebind(a, &left_input, &ls, &left_full)?,
                        rebind(b, &right_input, &rs, &right_full)?,
                    ))
                })
                .collect::<Option<_>>()?;
            ls.extend(rs.iter().map(|i| i + left_full.len()));
            Some((
                LogicalPlan::Join {
                    left: Box::new(l),
                    right: Box::new(r),
                    join_type: JoinType::Inner,
                    on: keys,
                    filter: None,
                    schema: left_full.merge(&right_full),
                },
                ls,
            ))
        }
        _ => None,
    }
}
/// A consumer with additional total conjuncts can read the output of another
/// consumer's filtered scan. Match a computed predicate to justify buffering.
fn filtered_scan(p: &LogicalPlan) -> Option<(LogicalPlan, Vec<usize>, Vec<Expr>)> {
    let LogicalPlan::Filter { input, predicate } = p else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        return None;
    };
    if scan.limit.is_some() || !scan.key_sets.is_empty() {
        return None;
    }
    let schema = input.schema();
    let mut terms = goose_ir::split_conjunction(predicate.clone());
    if !terms.iter().all(|e| super::bindings::total(e, &schema))
        || !scan
            .filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
            .all(|e| terms.contains(&e))
    {
        return None;
    }
    let i = terms
        .iter()
        .position(|e| e.any_expr(&mut |n| matches!(n, Expr::ScalarFunction { .. })))?;
    let predicate = terms.remove(i);
    let mut scan = scan.clone();
    scan.filters.clear();
    let (key, cols) = join_lineage(&LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan)),
        predicate,
    })?;
    Some((canonical(&key)?, cols, terms))
}

struct Consumer<'a> {
    id: u64,
    definition: &'a LogicalPlan,
    columns: Vec<usize>,
    residual: Vec<Expr>,
}

/// The join immediately consuming a candidate, through any passthrough projection.
#[derive(Clone, Copy)]
struct Lookup<'a> {
    input: &'a LogicalPlan,
    input_key: &'a Expr,
    distinct: Option<&'a LogicalPlan>,
    dimension: &'a LogicalPlan,
    dimension_key: &'a Expr,
}

fn base_scan(mut plan: &LogicalPlan) -> Option<&TableScanSpec> {
    loop {
        match plan {
            LogicalPlan::TableScan(s) => return Some(s),
            LogicalPlan::Project { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::SubqueryAlias { input, .. } => plan = input,
            _ => return None,
        }
    }
}

#[derive(PartialEq)]
struct LookupKeys<'a> {
    fact: (&'a str, String),
    dimension: (&'a str, String),
}

impl<'a> Lookup<'a> {
    fn cost(self, stats: &dyn StatisticsProvider) -> Option<(LookupKeys<'a>, f64, f64)> {
        let scan = base_scan(self.dimension)?;
        if scan.filters.is_empty() || scan.limit.is_some() {
            return None;
        }
        let rows = stats
            .table_stats(&scan.table_name)?
            .num_rows?
            .costing_value();
        if rows == 0 {
            return None;
        }
        let keys = LookupKeys {
            fact: source_column(self.input, self.input_key)?,
            dimension: source_column(self.dimension, self.dimension_key)?,
        };
        let fraction = estimate_cardinality(self.dimension, Some(stats)).est_rows / rows as f64;
        let joined = estimate_cardinality(self.input, Some(stats)).est_rows * fraction.min(1.0);
        let output = self
            .distinct
            .and_then(|p| distinct_tuple_bound(p, stats))
            .map_or(joined, |n| joined.min(n as f64));
        Some((keys, joined, output))
    }
}

/// Even perfectly overlapping consumer predicates must spool the largest
/// filtered join. Independent consumers can also deduplicate their own
/// projections. Require a twofold reduction in estimated rows to pay for
/// reopening the two simple scan inputs; leave other shared plans alone.
fn prefer_independent<'a>(
    uses: impl Iterator<Item = Option<&'a Lookup<'a>>>,
    stats: &dyn StatisticsProvider,
) -> bool {
    let mut keys = None;
    let mut spool = 0.0_f64;
    let mut independent = 0.0;
    for lookup in uses {
        let Some((other, joined, output)) = lookup.and_then(|u| u.cost(stats)) else {
            return false;
        };
        if keys.as_ref().is_some_and(|k| *k != other) {
            return false;
        }
        keys = Some(other);
        spool = spool.max(joined);
        independent += output;
    }
    spool > 2.0 * independent
}

/// Group by inexpensive tree shape before binding every expression. A shape hash
/// only selects candidates. Structural equality of positional keys decides sharing.
#[derive(Default)]
struct Candidates<'a> {
    buckets: HashMap<u64, Vec<(usize, &'a LogicalPlan)>>,
    ends: Vec<usize>,
    lookups: HashMap<usize, Lookup<'a>>,
    last_id: u64,
}
impl<'a> Candidates<'a> {
    fn visit(
        &mut self,
        p: &'a LogicalPlan,
        inside: bool,
        consumer: Option<Lookup<'a>>,
        distinct: Option<&'a LogicalPlan>,
        allow_inner_joins: bool,
    ) -> u64 {
        use std::hash::Hash;
        use std::hash::Hasher;

        use goose_ir::hash::Xxh3_64;
        let pos = self.ends.len();
        self.ends.push(pos);
        let mut hash = Xxh3_64::new();
        std::mem::discriminant(p).hash(&mut hash);
        let inside = match p {
            LogicalPlan::TableScan(s) => {
                s.table_name.hash(&mut hash);
                inside
            }
            LogicalPlan::CteRef { id, .. } => {
                self.last_id = self.last_id.max(*id);
                id.hash(&mut hash);
                inside
            }
            LogicalPlan::WithCtes { ctes, .. } => {
                for c in ctes {
                    self.last_id = self.last_id.max(c.id);
                }
                // Allow sharing inside the root `WithCtes` (pos == 0), while guarding any
                // nested `WithCtes` boundary.
                inside || pos > 0
            }
            _ => inside,
        };
        if let Some(lookup) = consumer {
            if matches!(p, LogicalPlan::Join { join_type: JoinType::Inner, left, right, filter: None, .. }
                if base_scan(left).is_some() && base_scan(right).is_some())
            {
                self.lookups.insert(pos, lookup);
            }
        }
        let mut child_shape = None;
        for (side, c) in p.children().into_iter().enumerate() {
            let lookup = match p {
                LogicalPlan::Join {
                    left,
                    right,
                    on,
                    join_type: JoinType::Inner,
                    filter: None,
                    ..
                } if on.len() == 1 => {
                    let (l, r) = &on[0];
                    let (input_key, dimension_key, dimension) = if side == 0 {
                        (l, r, right)
                    } else {
                        (r, l, left)
                    };
                    Some(Lookup {
                        input: c,
                        distinct,
                        input_key,
                        dimension,
                        dimension_key,
                    })
                }
                LogicalPlan::Project { .. } | LogicalPlan::SubqueryAlias { .. } => consumer,
                _ => None,
            };
            let distinct = match p {
                LogicalPlan::Distinct { input } => Some(input.as_ref()),
                LogicalPlan::Project { .. } | LogicalPlan::SubqueryAlias { .. } => distinct,
                _ => None,
            };
            let shape = self.visit(c, inside, lookup, distinct, allow_inner_joins);
            shape.hash(&mut hash);
            child_shape = Some(shape);
        }
        self.ends[pos] = self.ends.len();
        let shape = if matches!(
            p,
            LogicalPlan::SubqueryAlias { .. } | LogicalPlan::Project { .. }
        ) {
            child_shape.unwrap()
        } else {
            hash.finish()
        };
        if !inside
            && (shareable(p, allow_inner_joins)
                || matches!(p, LogicalPlan::Filter {input, ..} if matches!(input.as_ref(), LogicalPlan::TableScan(_))))
        {
            self.buckets.entry(shape).or_default().push((pos, p));
        }
        shape
    }
}

fn optimize_common_subplans(
    mut plan: LogicalPlan,
    stats: Option<&dyn StatisticsProvider>,
    allow_inner_joins: bool,
) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
    // Keep `LogicalPlan::Sink` at the root so post-commit catalog registration and distributed
    // sink staging always see `Sink` as the root operator.
    if let LogicalPlan::Sink { input, spec } = &mut plan {
        let (opt_input, changed) =
            optimize_common_subplans(input.take(), stats, allow_inner_joins)?;
        **input = opt_input;
        let _ = spec;
        return Ok((plan, changed));
    }

    fn apply(
        p: LogicalPlan,
        pos: &mut usize,
        ends: &[usize],
        matches: &HashMap<usize, Consumer<'_>>,
        created: &mut Vec<(u64, LogicalPlan)>,
    ) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
        let index = *pos;
        *pos += 1;
        if index > 0 && matches!(p, LogicalPlan::WithCtes { .. }) {
            *pos = ends[index];
            return Ok(Transformed::no(p));
        }
        if let Some(Consumer {
            id,
            definition,
            columns,
            residual,
        }) = matches.get(&index)
        {
            let id = *id;
            let schema = p.schema();
            let source = definition.schema();
            let shared = LogicalPlan::CteRef {
                id,
                schema: source.clone(),
            };
            if !created.iter().any(|(existing, _)| *existing == id) {
                created.push((id, (*definition).clone()));
            }
            let same_fields = columns.iter().copied().eq(0..source.len())
                && source == schema
                && source
                    .fields
                    .iter()
                    .zip(&schema.fields)
                    .all(|(a, b)| a.qualifier == b.qualifier);
            if same_fields {
                *pos = ends[index];
                return Ok(Transformed::yes(super::bindings::wrap_filter(
                    shared,
                    residual.clone(),
                )));
            }
            let exprs = columns
                .iter()
                .zip(&schema.fields)
                .map(|(&i, d)| {
                    let f = source.field(i);
                    let e = col_ref(f);
                    (slot(&e, &source) == Some(i)).then(|| {
                        if e.output_name() == d.name {
                            e
                        } else {
                            e.alias(&d.name)
                        }
                    })
                })
                .collect::<Option<Vec<_>>>();
            if let Some(exprs) = exprs {
                *pos = ends[index];
                return Ok(Transformed::yes(super::bindings::wrap_filter(
                    LogicalPlan::Project {
                        input: Box::new(shared),
                        exprs,
                        schema,
                    },
                    residual.clone(),
                )));
            }
        }
        map_plan_children(p, |child| apply(child, pos, ends, matches, created))
    }
    let mut candidates = Candidates::default();
    candidates.visit(&plan, false, None, None, allow_inner_joins);
    let original_last = candidates.last_id;
    let mut matches = HashMap::new();
    for bucket in candidates.buckets.into_values().filter(|b| b.len() > 1) {
        let mut exact = HashMap::<LogicalPlan, Vec<_>>::new();
        for (pos, p) in bucket {
            let entry = if matches!(p, LogicalPlan::Filter { .. }) {
                filtered_scan(p)
            } else {
                let lineage = matches!(p, LogicalPlan::Join { .. })
                    .then(|| join_lineage(p))
                    .flatten();
                let (key, cols) = match lineage {
                    Some((wide, cols)) => (canonical(&wide), cols),
                    None => (canonical(p), (0..p.schema().len()).collect()),
                };
                key.map(|key| (key, cols, Vec::new()))
            };
            if let Some((key, columns, residual)) = entry {
                exact
                    .entry(key)
                    .or_default()
                    .push((pos, p, columns, residual));
            }
        }
        for group in exact.into_values().filter(|g| g.len() > 1) {
            if stats.is_some_and(|s| {
                prefer_independent(group.iter().map(|(pos, ..)| candidates.lookups.get(pos)), s)
            }) {
                continue;
            }
            let Some((first, definition, payload, _)) = group
                .iter()
                .filter(|(_, _, _, rest)| rest.is_empty())
                .max_by_key(|(_, _, cols, _)| cols.len())
            else {
                continue;
            };
            let Some(id) = original_last
                .checked_add(*first as u64)
                .and_then(|v| v.checked_add(1))
            else {
                continue;
            };
            for (pos, _, needed, residual) in &group {
                if let Some(columns) = needed
                    .iter()
                    .map(|c| payload.iter().position(|field| field == c))
                    .collect::<Option<Vec<_>>>()
                {
                    matches.insert(
                        *pos,
                        Consumer {
                            id,
                            definition,
                            columns,
                            residual: residual.clone(),
                        },
                    );
                }
            }
        }
    }
    if matches.is_empty() {
        return Ok((plan, false));
    }
    let mut created = Vec::new();
    let r = apply(
        plan.clone(),
        &mut 0,
        &candidates.ends,
        &matches,
        &mut created,
    )?;
    fn visible(p: &LogicalPlan, uses: &mut HashMap<u64, usize>) {
        if let LogicalPlan::CteRef { id, .. } = p {
            *uses.entry(*id).or_default() += 1;
            return;
        }
        for child in p.children() {
            visible(child, uses);
        }
    }
    let mut uses = HashMap::new();
    visible(&r.data, &mut uses);
    let mut single_defs: HashMap<u64, LogicalPlan> = HashMap::new();
    let mut multi_defs: Vec<CteDef> = Vec::new();
    for (id, def_plan) in created {
        if id > original_last && uses.get(&id).copied().unwrap_or(0) <= 1 {
            single_defs.insert(id, def_plan);
        } else {
            multi_defs.push(CteDef {
                materialized: false,
                id,
                plan: def_plan,
            });
        }
    }
    let shared = !multi_defs.is_empty();
    if !shared {
        return Ok((plan, false));
    }
    let body = if single_defs.is_empty() {
        r.data
    } else {
        transform_plan_up(r.data, &mut |p| {
            Ok(match p {
                LogicalPlan::CteRef { id, .. } => {
                    if let Some(def) = single_defs.remove(&id) {
                        Transformed::yes(def)
                    } else {
                        Transformed::no(p)
                    }
                }
                _ => Transformed::no(p),
            })
        })?
        .data
    };
    let wrapped = super::cte::wrap_or_merge_ctes(body, multi_defs);
    Ok((wrapped, true))
}

impl OptimizerRule for CommonSubplans {
    fn name(&self) -> &'static str {
        "CommonSubplans"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        optimize_common_subplans(plan, None, true)
    }
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        optimize_common_subplans(plan, stats, true)
    }
}

impl OptimizerRule for PreReorderCommonSubplans {
    fn name(&self) -> &'static str {
        "CommonSubplans"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        optimize_common_subplans(plan, None, false)
    }
    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        optimize_common_subplans(plan, stats, false)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::qualified_col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;

    use super::*;
    #[test]
    fn independently_restrict_repeated_joins_only_when_lookups_are_selective() {
        use goose_ir::col;
        use goose_ir::lit;

        use crate::test_utils::inner_join;
        use crate::test_utils::scan;
        use crate::test_utils::MockStats;

        let stats =
            MockStats::rows([("sales", 100_000), ("items", 100), ("days", 365)]).with_ndvs([
                ("sales", "sku", 100),
                ("items", "id", 100),
                ("days", "month", 12),
                ("days", "year", 4),
            ]);
        let sales_items = inner_join(
            scan("sales", &["sku", "sold"]),
            scan("items", &["id"]),
            vec![(col("sku"), col("id"))],
        );
        let branch = |column, value| {
            let mut days = scan("days", &["date", "month", "year"]);
            let LogicalPlan::TableScan(ref mut spec) = days else {
                unreachable!()
            };
            spec.filters = vec![col(column).eq(lit(value))];
            inner_join(sales_items.clone(), days, vec![(col("sold"), col("date"))])
        };
        let union = |l: LogicalPlan, r| LogicalPlan::Union {
            all: true,
            schema: l.schema(),
            inputs: vec![l, r],
        };
        let output = |input| crate::test_utils::project(input, vec![col("id")]);
        let divergent = union(
            output(branch("month", 1_i64)),
            LogicalPlan::Distinct {
                input: Box::new(output(branch("year", 1999))),
            },
        );
        assert!(CommonSubplans.optimize(divergent.clone()).unwrap().1);
        assert!(
            !CommonSubplans
                .optimize_with_stats(divergent, Some(&stats))
                .unwrap()
                .1
        );
        let similar = union(branch("month", 1), branch("month", 2));
        assert!(
            CommonSubplans
                .optimize_with_stats(similar, Some(&stats))
                .unwrap()
                .1
        );
    }

    #[test]
    fn self_join_qualifiers_cannot_share_the_wrong_side() {
        let scan = |name: &str| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(vec![Field::new("id", DataType::Int64, true)]),
            ))
        };
        let (left, right) = (scan("d1"), scan("d2"));
        let schema = left.schema().merge(&right.schema());
        let p = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(qualified_col("d1", "id"), qualified_col("d2", "id"))],
            filter: None,
            schema,
        };
        assert!(canonical(&p).is_some());
    }
}
