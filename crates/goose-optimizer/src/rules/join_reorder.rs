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

mod equivalent;
mod partitioned;

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::map_plan_children;
use goose_ir::split_conjunction;
use goose_ir::stats::cardinality::estimate_with_evidence;
use goose_ir::stats::cardinality::foreign_key_overlap;
use goose_ir::stats::cardinality::key_domain;
use goose_ir::stats::cardinality::key_range;
use goose_ir::stats::cardinality::price_join_uncertainty;
use goose_ir::stats::cardinality::uncertain_join;
use goose_ir::stats::cardinality::JoinEstimate;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::RowEstimate;
use goose_ir::ColumnKey;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;

use super::bindings::column_key;
use super::bindings::substitute_by_key;
use super::bindings::unalias;
use crate::cardinality::CardinalityEstimate;
use crate::OptimizerRule;

/// Enumerates connected inner-join trees and restores the original output schema.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JoinReorder {
    pub workers: usize,
    pub broadcast_threshold: u64,
}
#[derive(Clone, Copy)]
struct Context<'a> {
    stats: Option<&'a dyn StatisticsProvider>,
    pool: JoinReorder,
    admission: bool,
    trace: Option<&'a std::cell::RefCell<JoinTrace>>,
}

impl JoinReorder {
    pub const LOCAL: Self = Self {
        workers: 1,
        broadcast_threshold: 0,
    };

    /// Optional workers are priced before the execution topology is selected.
    /// Use one connected witness for a base-table join region, without running
    /// subset search or moving a join across a materialized/preserved-side input.
    pub fn admission_shape(
        plan: &LogicalPlan,
        stats: &dyn StatisticsProvider,
    ) -> Option<LogicalPlan> {
        Self::admission_shape_with_trace(plan, stats, None)
    }

    pub fn admission_shape_with_trace(
        plan: &LogicalPlan,
        stats: &dyn StatisticsProvider,
        trace: Option<&std::cell::RefCell<JoinTrace>>,
    ) -> Option<LogicalPlan> {
        let mut root = plan;
        while !matches!(root, LogicalPlan::Join { .. }) {
            let children = root.children();
            let [child] = children.as_slice() else {
                return None;
            };
            root = child;
        }
        if !matches!(
            root,
            LogicalPlan::Join {
                join_type: JoinType::Inner | JoinType::Cross,
                ..
            }
        ) {
            return None;
        }
        let shaped = reorder(
            plan.clone(),
            Context {
                stats: Some(stats),
                pool: Self::LOCAL,
                admission: true,
                trace,
            },
            &HashMap::new(),
            &HashMap::new(),
        )
        .ok()?;
        if !shaped.transformed {
            return None;
        }
        super::projection_pruning::FinalProjectionPruning
            .optimize(shaped.data)
            .ok()
            .map(|(p, _)| p)
    }
}

impl JoinReorder {
    pub(crate) const NAME: &'static str = "JoinReorder";

    pub(crate) fn search(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        trace: Option<&std::cell::RefCell<JoinTrace>>,
    ) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let result = reorder(
            plan,
            Context {
                stats,
                pool: *self,
                admission: false,
                trace,
            },
            &HashMap::new(),
            &HashMap::new(),
        )?;
        Ok((result.data, result.transformed))
    }
}

fn reorder(
    mut plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    let stats = cx.stats;
    match &mut plan {
        LogicalPlan::WithCtes { ctes, body } => {
            let mut changed = false;
            let mut scoped_plans = cte_plans.clone();
            let mut scoped_ests = cte_ests.clone();
            for cte in ctes {
                let r = reorder(cte.plan.take(), cx, &scoped_plans, &scoped_ests)?;
                changed |= r.transformed;
                let est = estimate_with_evidence(&r.data, stats, &scoped_ests, |id| {
                    scoped_plans.get(&id).copied()
                });
                scoped_ests.insert(cte.id, est);
                cte.plan = r.data;
                scoped_plans.insert(cte.id, &cte.plan);
            }
            let result = reorder(body.take(), cx, &scoped_plans, &scoped_ests)?;
            changed |= result.transformed;
            **body = result.data;
            Ok(Transformed {
                data: plan,
                transformed: changed,
            })
        }
        LogicalPlan::Join {
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => reorder_component(plan, cx, cte_plans, cte_ests),
        _ => map_plan_children(plan, |child| reorder(child, cx, cte_plans, cte_ests)),
    }
}

#[derive(Clone)]
struct EquiEdge {
    left_leaf: usize,
    right_leaf: usize,
    left_expr: Expr,
    right_expr: Expr,
}

/// Returns a column remapping if `Project` only renames, reorders, or subsets bare columns from
/// its input schema without computing derived expressions or duplicating keys.
fn trivial_project_map(
    exprs: &[Expr],
    schema: &Schema,
    input_schema: &Schema,
) -> Option<HashMap<ColumnKey, Expr>> {
    if exprs.len() != schema.len() {
        return None;
    }
    let mut map = HashMap::with_capacity(exprs.len());
    for (expr, field) in exprs.iter().zip(&schema.fields) {
        let in_idx = goose_ir::properties::column_slot(unalias(expr), input_schema)?;
        let target = col_ref(input_schema.field(in_idx));
        if map.insert(field.key(), target).is_some() {
            return None;
        }
    }
    Some(map)
}

fn rewrite_with_map(expr: &Expr, remap: &HashMap<ColumnKey, Expr>) -> Expr {
    substitute_by_key(expr.clone(), remap, false)
}

fn collect_inner_component_refs<'a>(
    plan: &'a LogicalPlan,
    leaves: &mut Vec<&'a LogicalPlan>,
    raw_on: &mut Vec<(Expr, Expr)>,
    raw_filters: &mut Vec<Expr>,
) -> Option<HashMap<ColumnKey, Expr>> {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner | JoinType::Cross,
            on,
            filter,
            ..
        } => {
            let mut child = |p: &'a LogicalPlan| {
                collect_inner_component_refs(p, leaves, raw_on, raw_filters).unwrap_or_else(|| {
                    leaves.push(p);
                    HashMap::new()
                })
            };
            let mut remap = child(left);
            let right_map = child(right);
            remap.extend(right_map);
            raw_on.extend(
                on.iter()
                    .map(|(l, r)| (rewrite_with_map(l, &remap), rewrite_with_map(r, &remap))),
            );
            if let Some(f) = filter {
                raw_filters.push(rewrite_with_map(f, &remap));
            }
            Some(remap)
        }
        LogicalPlan::Filter { input, predicate } => {
            let child = collect_inner_component_refs(input, leaves, raw_on, raw_filters)?;
            raw_filters.push(rewrite_with_map(predicate, &child));
            Some(child)
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let mapping = trivial_project_map(exprs, schema, &input.schema_ref())?;
            let child = collect_inner_component_refs(input, leaves, raw_on, raw_filters)?;
            Some(
                mapping
                    .into_iter()
                    .map(|(key, expr)| (key, rewrite_with_map(&expr, &child)))
                    .collect(),
            )
        }
        _ => None,
    }
}

fn is_connected(num_leaves: usize, edges: &[EquiEdge]) -> bool {
    if num_leaves <= 1 {
        return true;
    }
    let mut visited = vec![false; num_leaves];
    let mut stack = vec![0usize];
    visited[0] = true;
    let mut seen = 1usize;
    while let Some(u) = stack.pop() {
        for edge in edges {
            let next = if edge.left_leaf == u {
                Some(edge.right_leaf)
            } else if edge.right_leaf == u {
                Some(edge.left_leaf)
            } else {
                None
            };
            if let Some(v) = next {
                if !visited[v] {
                    visited[v] = true;
                    seen += 1;
                    stack.push(v);
                }
            }
        }
    }
    seen == num_leaves
}

fn single_owner_leaf(expr: &Expr, owners: &HashMap<ColumnKey, usize>) -> Option<usize> {
    if let Some(key) = column_key(expr) {
        return owners.get(&key).copied();
    }
    let mut refs = HashSet::new();
    expr.referenced_column_keys(&mut refs);
    let mut refs = refs.iter();
    let owner = owners.get(refs.next()?)?;
    refs.all(|key| owners.get(key) == Some(owner))
        .then_some(*owner)
}

/// The price used for one enumerated subset, with independently supported row evidence.
#[derive(Debug, Clone)]
pub struct PricedSubset {
    /// Output column names of a single leaf, in projection order.
    pub leaf_columns: Option<Vec<String>>,
    pub component: usize,
    pub mask: usize,
    pub cost_rows: Option<f64>,
    pub point: Option<f64>,
    pub upper: Option<f64>,
    pub source: String,
}

/// Captures one search without inspecting its rendered output.
#[derive(Debug, Clone, Default)]
pub struct JoinTrace {
    pub text: String,
    pub subsets: Vec<PricedSubset>,
    /// Physical scan identities by component and leaf. Aliases are display names only.
    pub(crate) scan_components: Vec<Vec<Option<String>>>,
}

impl JoinTrace {
    pub fn append_to(&self, out: &mut String, operators: &HashMap<String, Option<usize>>) {
        use std::fmt::Write;
        out.push_str(&self.text);
        for (component, leaves) in self.scan_components.iter().enumerate() {
            let mut seen = HashSet::new();
            let repeated: HashSet<_> = leaves
                .iter()
                .flatten()
                .filter(|t| !seen.insert(*t))
                .collect();
            for (leaf, table) in leaves.iter().enumerate() {
                if let Some(Some(id)) = table
                    .as_ref()
                    .filter(|t| !repeated.contains(t))
                    .and_then(|t| operators.get(t))
                {
                    writeln!(
                        out,
                        "executed scan component={component} leaf={leaf} operator=[{id}]"
                    )
                    .unwrap();
                }
            }
        }
    }
}

enum SearchPath {
    Binary,
    Admission,
    Enumerate,
    Greedy,
}

impl SearchPath {
    fn label(&self) -> &'static str {
        match self {
            Self::Binary => "two-table",
            Self::Admission => "admission",
            Self::Enumerate => "dynamic-programming",
            Self::Greedy => "greedy",
        }
    }
}

#[derive(Clone, Copy)]
enum SubsetSource {
    Leaf,
    Uniform,
    UniformDefaultInputs,
    Factors,
    Mixed,
    Disconnected,
    Uncertain,
}

impl SubsetSource {
    fn label(self) -> &'static str {
        match self {
            Self::Leaf => "leaf",
            Self::UniformDefaultInputs => "default:max-base-selectivity-with-default-inputs",
            Self::Uniform => "default:max-base-selectivity",
            Self::Factors => "derived:join-factors",
            Self::Mixed => "mixed:statistics-and-default",
            Self::Uncertain => JoinEstimate::RISK_SOURCE,
            Self::Disconnected => "unreachable:disconnected",
        }
    }
}

fn reorder_component(
    orig_plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    use std::fmt::Write;
    let stats = cx.stats;
    let report = |write: &dyn Fn(&mut String)| {
        if let Some(trace) = cx.trace {
            write(&mut trace.borrow_mut().text);
        }
    };
    let orig_schema = orig_plan.schema();
    let mut leaf_refs = Vec::new();
    let mut raw_on = Vec::new();
    let mut raw_filter_refs = Vec::new();
    let root_remap = collect_inner_component_refs(
        &orig_plan,
        &mut leaf_refs,
        &mut raw_on,
        &mut raw_filter_refs,
    )
    .expect("root is an inner or cross join");
    if cx.admission
        && (!(3..=12).contains(&leaf_refs.len())
            || leaf_refs.iter().any(|p| admission_leaf(p).is_none()))
    {
        report(&|out| out.push_str("join path=abandoned reason=admission constraints\n"));
        return Ok(Transformed::no(orig_plan));
    }
    let (mut edges, allow_equivalents) = {
        // A different split can expose a fallible residual or key to previously
        // unmatched rows. Preserve that evaluation domain.
        if raw_filter_refs.iter().any(|e| !e.is_infallible())
            || raw_on
                .iter()
                .any(|(l, r)| !l.is_infallible() || !r.is_infallible())
        {
            report(&|out| out.push_str("join path=abandoned reason=fallible join expression\n"));
            return map_plan_children(orig_plan, |child| reorder(child, cx, cte_plans, cte_ests));
        }
        // Require pairwise-disjoint leaf ColumnKeys (ColumnIds when bound) so references never
        // collide.
        let mut owners = HashMap::new();
        for (i, leaf) in leaf_refs.iter().enumerate() {
            for field in &leaf.schema_ref().fields {
                if owners.insert(field.key(), i).is_some() {
                    report(&|out| {
                        out.push_str("join path=abandoned reason=ambiguous column ownership\n")
                    });
                    return map_plan_children(orig_plan, |child| {
                        reorder(child, cx, cte_plans, cte_ests)
                    });
                }
            }
        }
        // Map each equijoin pair to its two distinct owner leaves
        let mut edges = Vec::with_capacity(raw_on.len());
        for (l_expr, r_expr) in raw_on {
            let Some(lo) = single_owner_leaf(&l_expr, &owners) else {
                report(&|out| out.push_str("join path=abandoned reason=key ownership\n"));
                return map_plan_children(orig_plan, |child| {
                    reorder(child, cx, cte_plans, cte_ests)
                });
            };
            let Some(ro) = single_owner_leaf(&r_expr, &owners) else {
                report(&|out| out.push_str("join path=abandoned reason=key ownership\n"));
                return map_plan_children(orig_plan, |child| {
                    reorder(child, cx, cte_plans, cte_ests)
                });
            };
            if lo == ro {
                report(&|out| out.push_str("join path=abandoned reason=key ownership\n"));
                return map_plan_children(orig_plan, |child| {
                    reorder(child, cx, cte_plans, cte_ests)
                });
            }
            edges.push(EquiEdge {
                left_leaf: lo,
                right_leaf: ro,
                left_expr: l_expr,
                right_expr: r_expr,
            });
        }
        if edges.is_empty() || !is_connected(leaf_refs.len(), &edges) {
            report(&|out| out.push_str("join path=abandoned reason=disconnected equijoin graph\n"));
            return map_plan_children(orig_plan, |child| reorder(child, cx, cte_plans, cte_ests));
        }
        debug_assert!(raw_filter_refs.iter().all(|f| {
            let mut refs = HashSet::new();
            f.referenced_column_keys(&mut refs);
            refs.iter().all(|key| owners.contains_key(key))
        }));
        (edges, raw_filter_refs.is_empty())
    };
    let mut raw_filters = raw_filter_refs
        .into_iter()
        .flat_map(split_conjunction)
        .collect();
    let leaves = leaf_refs
        .into_iter()
        .map(|leaf| reorder(leaf.clone(), cx, cte_plans, cte_ests).map(|r| r.data))
        .collect::<Result<Vec<_>, _>>()?;
    let sources: Vec<_> = leaves
        .iter()
        .map(|leaf| estimate_with_evidence(leaf, stats, cte_ests, |id| cte_plans.get(&id).copied()))
        .collect();
    let ests: Vec<_> = sources.iter().map(|e| e.cardinality()).collect();
    let path = match leaves.len() {
        2 => SearchPath::Binary,
        _ if cx.admission => SearchPath::Admission,
        3..=12 => SearchPath::Enumerate,
        _ => SearchPath::Greedy,
    };
    if let Some(trace) = cx.trace {
        let mut trace = trace.borrow_mut();
        let component = trace.scan_components.len();
        trace.scan_components.push(
            leaves
                .iter()
                .map(|p| scan_leaf(p).map(|(_, table)| table.to_owned()))
                .collect(),
        );
        writeln!(
            trace.text,
            "join component={component} path={} leaves={}",
            path.label(),
            leaves.len()
        )
        .unwrap();
    }
    report(&|out| {
        for (i, ((leaf, est), evidence)) in leaves.iter().zip(&ests).zip(&sources).enumerate() {
            let table = admission_leaf(leaf).unwrap_or("<subplan>");
            writeln!(
                out,
                "leaf id={i} table={table} base={} rows={} base_evidence={} rows_evidence={}",
                est.base_rows, est.est_rows, evidence.base, evidence.output
            )
            .unwrap();
        }
        for edge in &edges {
            writeln!(
                out,
                "edge left={} right={} keys={}={}",
                edge.left_leaf, edge.right_leaf, edge.left_expr, edge.right_expr
            )
            .unwrap();
        }
    });
    let price_pairs = |edges: &[EquiEdge]| {
        price_join_pairs(
            &leaves,
            &ests,
            &sources,
            edges,
            stats,
            cte_plans,
            cx.trace.is_some(),
        )
    };
    let tree = match path {
        SearchPath::Binary => {
            // The two orientations share the same output distribution. Only
            // materialize its evidence if the caller asks for a trace.
            report(&|out| price_pairs(&edges).write_risks(out, 0));
            let (l, r) = (ests[0], ests[1]);
            // Both orientations produce the same join cardinality. The local cost
            // charges more per build row; network search starts at three leaves.
            let (probe, build) = if l.est_rows < r.est_rows {
                (1, 0)
            } else {
                (0, 1)
            };
            Some(JoinTree::join(JoinTree::Leaf(probe), JoinTree::Leaf(build)))
        }
        SearchPath::Admission => {
            if allow_equivalents {
                equivalent::prepare_bases(&leaves, &mut edges, Some(&ests));
            }
            admission_tree(&leaves, &ests, &edges)
        }
        SearchPath::Enumerate => {
            let alternatives = if allow_equivalents {
                equivalent::bases(&leaves, &mut edges)
            } else {
                Vec::new()
            };
            let mut evidence = cx.trace.map(|_| Vec::new());
            let mut graphs: Vec<_> = std::iter::once(std::mem::take(&mut edges))
                .chain(alternatives)
                .enumerate()
                .map(|(i, basis)| {
                    let pricing = price_pairs(&basis);
                    report(&|out| {
                        pricing.write_risks(out, i);
                        for factor in &pricing.factors {
                            write!(
                                out,
                                "factor basis={i} mask={} multiplier={} model={}",
                                factor.pair, factor.factor, factor.model
                            )
                            .unwrap();
                            for (left, right, a, b) in &factor.inputs {
                                write!(out, " keys={left}={right} ndv_left={a} ndv_right={b}")
                                    .unwrap();
                            }
                            out.push('\n');
                        }
                    });
                    let (neighbors, rows, origin) = price_subsets(
                        &ests,
                        &basis,
                        &pricing,
                        cx.trace.map(|_| sources.as_slice()),
                    );
                    if let Some(evidence) = &mut evidence {
                        evidence.push(origin);
                    }
                    (basis, neighbors, rows)
                })
                .collect();
            // Subsets shared by equivalent bases must carry the same fanout estimate.
            // This also prices the smaller dimension-first join output before its exchange.
            let mut picked = cx
                .trace
                .map(|_| vec![SubsetSource::Disconnected; 1 << leaves.len()]);
            let mut select = |basis: usize, set: usize| {
                if let (Some(chosen), Some(origins)) = (&mut picked, &evidence) {
                    chosen[set] = origins[basis][set];
                }
            };
            let rows = if graphs.len() == 1 {
                if cx.trace.is_some() {
                    for set in 1..graphs[0].2.len() {
                        if equivalent::reachable(set, &graphs[0].1) {
                            select(0, set);
                        }
                    }
                }
                std::mem::take(&mut graphs[0].2)
            } else {
                equivalent::common_rows(&graphs, select)
            };
            if let (Some(trace), Some(picked)) = (cx.trace, picked) {
                let mut trace = trace.borrow_mut();
                let component = trace.scan_components.len() - 1;
                for (mask, (&price, origin)) in rows.iter().zip(picked).enumerate().skip(1) {
                    let (cost_rows, point, upper, source) = if mask.is_power_of_two() {
                        let evidence = sources[mask.trailing_zeros() as usize].output;
                        (
                            Some(price),
                            evidence.point(),
                            evidence.certificate().map(|c| c.0),
                            evidence.to_string(),
                        )
                    } else {
                        let cost = (!matches!(origin, SubsetSource::Disconnected)).then_some(price);
                        let point = cost.filter(|_| !matches!(origin, SubsetSource::Uncertain));
                        (cost, point, None, origin.label().to_owned())
                    };
                    let display = cost_rows.map_or_else(
                        || "n/a".to_owned(),
                        |n| {
                            let rounded = n.round();
                            if !mask.is_power_of_two()
                                && (n - rounded).abs() <= f64::EPSILON * n.abs() * 2.0
                            {
                                rounded.to_string()
                            } else {
                                n.to_string()
                            }
                        },
                    );
                    writeln!(
                        trace.text,
                        "subset mask={mask} rows={display} source={source}"
                    )
                    .unwrap();
                    let leaf_columns = mask.is_power_of_two().then(|| {
                        leaves[mask.trailing_zeros() as usize]
                            .schema()
                            .fields
                            .iter()
                            .map(|field| field.name.clone())
                            .collect()
                    });
                    trace.subsets.push(PricedSubset {
                        leaf_columns,
                        component,
                        mask,
                        cost_rows,
                        point,
                        upper,
                        source,
                    });
                }
            }
            let layouts = (cx.pool.workers > 1 && (3..=7).contains(&leaves.len()))
                .then(|| {
                    graphs
                        .iter()
                        .map(|(basis, _, _)| {
                            partitioned::Layout::new(&leaves, basis, &rows, cx.pool)
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .flatten();
            let mut best = None;
            for (i, (basis, neighbors, _)) in graphs.into_iter().enumerate() {
                // Price every equivalent basis in the same units. An unproved layout
                // falls back to row costs for the entire equivalence class.
                let candidate = match &layouts {
                    Some(layouts) => partitioned::search::<4>(&neighbors, &rows, Some(&layouts[i])),
                    None => partitioned::search::<1>(&neighbors, &rows, None),
                };
                report(&|out| {
                    if let Some((tree, cost)) = &candidate {
                        writeln!(out, "candidate basis={i} tree={tree} cost={cost}").unwrap();
                    }
                });
                if let Some((tree, cost)) =
                    candidate.filter(|(_, cost)| best.as_ref().is_none_or(|(_, old)| cost < old))
                {
                    best = Some((tree, cost));
                    edges = basis;
                }
            }
            best.map(|(tree, _)| tree)
        }
        SearchPath::Greedy => greedy_tree(&ests, &edges, cx.trace),
    };
    let Some(tree) = tree else {
        report(&|out| out.push_str("join path=abandoned reason=no legal tree\n"));
        return map_plan_children(orig_plan, |child| reorder(child, cx, cte_plans, cte_ests));
    };
    let chosen = cx.trace.map(|_| tree.to_string());
    let mut available = leaves.into_iter().map(Some).collect::<Vec<_>>();
    let (plan, _) = tree.build(&mut available, &edges, &mut raw_filters);
    if !raw_filters.is_empty() {
        report(&|out| out.push_str("join path=abandoned reason=unplaced residual\n"));
        return map_plan_children(orig_plan, |child| reorder(child, cx, cte_plans, cte_ests));
    }
    if let Some(chosen) = chosen {
        report(&|out| {
            writeln!(out, "chosen tree={chosen}").unwrap();
        });
    }
    let plan = if root_remap.is_empty() && plan.schema() == orig_schema {
        plan
    } else {
        let exprs = orig_schema
            .fields
            .iter()
            .map(|f| {
                let base = root_remap
                    .get(&f.key())
                    .cloned()
                    .unwrap_or_else(|| col_ref(f));
                if base.output_name() == f.name {
                    base
                } else {
                    base.alias(&f.name)
                }
            })
            .collect();
        LogicalPlan::Project {
            input: Box::new(plan),
            exprs,
            schema: orig_schema,
        }
    };
    Ok(Transformed {
        transformed: plan != orig_plan,
        data: plan,
    })
}

enum JoinTree {
    Leaf(usize),
    Join(Box<Self>, Box<Self>),
}

impl std::fmt::Display for JoinTree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Leaf(n) => write!(f, "{n}"),
            Self::Join(l, r) => write!(f, "({l},{r})"),
        }
    }
}

impl JoinTree {
    fn join(l: Self, r: Self) -> Self {
        Self::Join(Box::new(l), Box::new(r))
    }

    fn build(
        self,
        leaves: &mut [Option<LogicalPlan>],
        edges: &[EquiEdge],
        filters: &mut Vec<Expr>,
    ) -> (LogicalPlan, HashSet<usize>) {
        let (l, r) = match self {
            Self::Leaf(i) => return (leaves[i].take().unwrap(), HashSet::from([i])),
            Self::Join(l, r) => (l, r),
        };
        let (left, mut left_group) = l.build(leaves, edges, filters);
        let (right, right_group) = r.build(leaves, edges, filters);
        let schema = left.schema().merge(&right.schema_ref());
        let mut on = Vec::new();
        for e in edges {
            if left_group.contains(&e.left_leaf) && right_group.contains(&e.right_leaf) {
                on.push((e.left_expr.clone(), e.right_expr.clone()));
            } else if left_group.contains(&e.right_leaf) && right_group.contains(&e.left_leaf) {
                on.push((e.right_expr.clone(), e.left_expr.clone()));
            }
        }
        left_group.extend(right_group);
        let (ready, remaining) = std::mem::take(filters).into_iter().partition(|f: &Expr| {
            let mut refs = HashSet::new();
            f.referenced_column_keys(&mut refs);
            refs.iter().all(|c| schema.index_of_key(c).is_some())
        });
        *filters = remaining;
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on,
            filter: None,
            schema,
        };
        let plan = match combine_conjunction(ready) {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(join),
                predicate,
            },
            None => join,
        };
        (plan, left_group)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FactorModel {
    ForeignKey,
    ManyToMany,
    Composite,
}

impl std::fmt::Display for FactorModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ForeignKey => "fk-overlap",
            Self::ManyToMany => "many-to-many",
            Self::Composite => "composite-domain",
        })
    }
}

#[derive(Default)]
struct PairPricing {
    factors: Vec<PairFactor>,
    risks: Vec<PairRisk>,
}

impl PairPricing {
    fn write_risks(&self, out: &mut String, basis: usize) {
        use std::fmt::Write;
        for risk in &self.risks {
            let (mask, e) = (risk.pair, risk.estimate);
            write!(out, "join estimate basis={basis} mask={mask} assumed_domain={} capped_floor={} floor_source={} risk={} risk_source={}", e.assumed_domain, e.capped_floor.costing_value(), e.capped_floor.source(), e.risk, JoinEstimate::RISK_SOURCE).unwrap();
            if let Some(upper) = e.upper {
                writeln!(
                    out,
                    " upper={} upper_source={}",
                    upper.costing_value(),
                    upper.source()
                )
                .unwrap();
            } else {
                out.push_str(" upper=unknown\n");
            }
        }
    }
}

struct PairFactor {
    model: FactorModel,
    // Retain only inputs to an accepted pricing adjustment when verbose output is requested.
    inputs: Vec<(String, String, Estimate<u64>, Estimate<u64>)>,
    pair: usize,
    factor: f64,
    edge: FanoutEdge,
}

struct PairRisk {
    pair: usize,
    input_base: f64,
    estimate: JoinEstimate,
    // Present only for a single column pair with an independent path in the component.
    cycle_edge: Option<FanoutEdge>,
}

struct FanoutEdge {
    left_leaf: usize,
    right_leaf: usize,
    fanout_key_cols: Option<(ColumnKey, ColumnKey)>,
}

fn bare_column_key(expr: &Expr) -> Option<ColumnKey> {
    column_key(unalias(expr))
}

/// Returns `true` when `set` contains an alternative path between `pf.left_leaf` and
/// `pf.right_leaf` that constrains both endpoints on columns distinct from the single M:N key
/// `(ki, kj)` — i.e., a true multi-key join cycle rather than a redundant equivalence triangle.
fn has_independent_cycle(set: usize, pf: &FanoutEdge, edges: &[EquiEdge]) -> bool {
    let mut visited = 1usize << pf.left_leaf;
    let target = 1usize << pf.right_leaf;
    let mut changed = true;
    while changed {
        changed = false;
        for e in edges {
            if (e.left_leaf == pf.left_leaf && e.right_leaf == pf.right_leaf)
                || (e.left_leaf == pf.right_leaf && e.right_leaf == pf.left_leaf)
            {
                continue;
            }
            if set & (1 << e.left_leaf) == 0 || set & (1 << e.right_leaf) == 0 {
                continue;
            }
            if let Some((ref ki, ref kj)) = pf.fanout_key_cols {
                // Wrapping the fanout key in a predicate or cast still depends
                // on that key. Such an edge cannot establish a second constraint.
                let uses_key = |expr: &Expr, key: &ColumnKey| {
                    expr.any_expr(&mut |node| column_key(node).as_ref() == Some(key))
                };
                let touches_same_left = (e.left_leaf == pf.left_leaf && uses_key(&e.left_expr, ki))
                    || (e.right_leaf == pf.left_leaf && uses_key(&e.right_expr, ki));
                let touches_same_right = (e.left_leaf == pf.right_leaf
                    && uses_key(&e.left_expr, kj))
                    || (e.right_leaf == pf.right_leaf && uses_key(&e.right_expr, kj));
                if touches_same_left || touches_same_right {
                    continue;
                }
            }
            if visited & (1 << e.left_leaf) != 0 && visited & (1 << e.right_leaf) == 0 {
                visited |= 1 << e.right_leaf;
                changed = true;
            } else if visited & (1 << e.right_leaf) != 0 && visited & (1 << e.left_leaf) == 0 {
                visited |= 1 << e.left_leaf;
                changed = true;
            }
        }
        if visited & target != 0 {
            return true;
        }
    }
    false
}

fn uniform_join_estimate(ei: CardinalityEstimate, ej: CardinalityEstimate) -> f64 {
    let uniform_sel = (ei.est_rows / ei.base_rows.max(1.)).clamp(1e-6, 1.)
        * (ej.est_rows / ej.base_rows.max(1.)).clamp(1e-6, 1.);
    (ei.base_rows.max(ej.base_rows) * uniform_sel).max(1.)
}

/// Select a single-key model from the distinct counts reported with its factor.
fn single_key_factor(
    ei: CardinalityEstimate,
    ej: CardinalityEstimate,
    left_ndv: Estimate<u64>,
    right_ndv: Estimate<u64>,
    ranges_overlap: impl FnOnce() -> bool,
) -> Option<(f64, FactorModel)> {
    let (a, b) = (left_ndv.costing_value(), right_ndv.costing_value());
    let uniform = uniform_join_estimate(ei, ej);
    if let Some(fk) = foreign_key_overlap(ei, ej, a, b, uniform)
        .or_else(|| foreign_key_overlap(ej, ei, b, a, uniform))
    {
        let factor = (fk / uniform).clamp(0.05, 20.0);
        return ((factor - 1.).abs() > 1e-3).then_some((factor, FactorModel::ForeignKey));
    }
    let (a, b) = (a as f64, b as f64);
    if a * 2.0 < ei.base_rows && b * 2.0 < ej.base_rows {
        // Without observed key populations and compatible ranges, the uniform
        // frequency model has too little evidence to price extreme fanout.
        const UNVERIFIED_FANOUT_CAP: f64 = 1_000.;
        let fanout = ei.base_rows.min(ej.base_rows) / a.max(b).max(1.);
        let observed = |ndv| {
            matches!(
                ndv,
                Estimate::Exact { value: 1.., .. } | Estimate::Sketch { point: 1.., .. }
            )
        };
        let factor = if fanout > UNVERIFIED_FANOUT_CAP
            && observed(left_ndv)
            && observed(right_ndv)
            && ranges_overlap()
        {
            fanout
        } else {
            fanout.min(UNVERIFIED_FANOUT_CAP)
        };
        return (factor > 1.05).then_some((factor, FactorModel::ManyToMany));
    }
    None
}

/// Price equality keys using measured factors or an explicit model of the unknown domain.
fn price_join_pairs(
    leaves: &[LogicalPlan],
    estimates: &[CardinalityEstimate],
    sources: &[RowEstimate],
    edges: &[EquiEdge],
    stats: Option<&dyn StatisticsProvider>,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    capture: bool,
) -> PairPricing {
    let domain_sizes = equivalent::domain_sizes(leaves, edges, estimates);
    let mut risks = Vec::new();
    let mut pairs = std::collections::BTreeMap::<(usize, usize), Vec<(&Expr, &Expr)>>::new();
    for e in edges {
        let (i, j, l, r) = if e.left_leaf < e.right_leaf {
            (e.left_leaf, e.right_leaf, &e.left_expr, &e.right_expr)
        } else {
            (e.right_leaf, e.left_leaf, &e.right_expr, &e.left_expr)
        };
        pairs.entry((i, j)).or_default().push((l, r));
    }
    let factors = pairs
        .into_iter()
        .filter_map(|((i, j), keys)| {
            let (ei, ej) = (estimates[i], estimates[j]);
            let mut inputs = Vec::new();
            let domains = |l: &Expr, r: &Expr| {
                let lookup = |t: &str, c: &str| stats?.equi_join_distinct_estimate(t, c);
                [
                    key_domain(&leaves[i], l, cte_plans, lookup),
                    key_domain(&leaves[j], r, cte_plans, lookup),
                ]
            };
            let keys: Vec<_> = keys
                .into_iter()
                .map(|(l, r)| (l, r, domains(l, r)))
                .collect();
            let limits = [i, j].map(|leaf| sources[leaf].output.upper_bound());
            let tuple_size = ei.base_rows.min(ej.base_rows);
            let uncertainty = match keys.as_slice() {
                [(l, _, evidence)] => {
                    let size = bare_column_key(l)
                        .and_then(|key| domain_sizes.get(&(i, key)).copied())
                        .unwrap_or(tuple_size);
                    uncertain_join(ei, ej, size, *evidence, limits)
                }
                // Marginal caps do not give a point for the joint tuple. With an
                // incomplete composite key, use the same prior on the tuple domain.
                keys if keys.iter().any(|(_, _, evidence)| {
                    evidence
                        .iter()
                        .any(|n| n.and_then(Estimate::point).is_none())
                }) =>
                {
                    uncertain_join(ei, ej, tuple_size, [None; 2], limits)
                }
                _ => None,
            };
            if let Some(estimate) = uncertainty {
                // A cap below both base cardinalities indicates repeated keys
                // on both sides. Keep ordinary dimension-key uncertainty intact.
                let cycle_edge = match keys.as_slice() {
                    [(l, r, _)] if estimate.capped_floor.source() == Provenance::KeyDomain => {
                        bare_column_key(l)
                            .zip(bare_column_key(r))
                            .map(|columns| FanoutEdge {
                                left_leaf: i,
                                right_leaf: j,
                                fanout_key_cols: Some(columns),
                            })
                    }
                    _ => None,
                };
                risks.push(PairRisk {
                    pair: (1 << i) | (1 << j),
                    input_base: ei.base_rows.max(ej.base_rows).max(1.),
                    estimate,
                    cycle_edge: cycle_edge
                        .filter(|edge| has_independent_cycle(usize::MAX, edge, edges)),
                });
                return None;
            }
            let mut ndvs = |l: &Expr, r: &Expr, values: [Option<Estimate<u64>>; 2]| {
                let [Some(a), Some(b)] = values else {
                    return None;
                };
                if capture {
                    inputs.push((l.to_string(), r.to_string(), a, b));
                }
                Some((a, b))
            };
            let (factor, model, fanout_key_cols) = if let [(l, r, values)] = keys.as_slice() {
                let (a, b) = ndvs(l, r, *values)?;
                let ranges_overlap = || {
                    let Some(stats) = stats else {
                        return false;
                    };
                    let pair = key_range(&leaves[i], l, cte_plans, stats)
                        .zip(key_range(&leaves[j], r, cte_plans, stats));
                    pair.is_some_and(|((a, b), (c, d))| {
                        a.sql_partial_cmp(&d).is_some_and(|o| o.is_le())
                            && c.sql_partial_cmp(&b).is_some_and(|o| o.is_le())
                    })
                };
                let (factor, model) = single_key_factor(ei, ej, a, b, ranges_overlap)?;
                let cols = bare_column_key(l).zip(bare_column_key(r));
                (factor, model, cols)
            } else {
                let mut domain = 1.;
                let mut left_keys = HashSet::new();
                let mut right_keys = HashSet::new();
                for (l, r, values) in keys {
                    if !left_keys.insert(column_key(l)?) || !right_keys.insert(column_key(r)?) {
                        return None;
                    }
                    let (a, b) = ndvs(l, r, values)?;
                    let (a, b) = (a.costing_value(), b.costing_value());
                    // A near-key often has dependent attributes. Avoid multiplying their domains.
                    if a as f64 * 2. >= ei.base_rows || b as f64 * 2. >= ej.base_rows {
                        return None;
                    }
                    domain *= a.max(b).max(1) as f64;
                }
                let ratio = ei.base_rows.min(ej.base_rows) / domain;
                if ratio >= 1. {
                    return None;
                }
                (ratio.max(0.05), FactorModel::Composite, None)
            };
            Some(PairFactor {
                pair: (1 << i) | (1 << j),
                factor,
                model,
                inputs,
                edge: FanoutEdge {
                    left_leaf: i,
                    right_leaf: j,
                    fanout_key_cols: if model == FactorModel::ManyToMany {
                        fanout_key_cols
                    } else {
                        None
                    },
                },
            })
        })
        .collect();
    PairPricing { factors, risks }
}

#[cfg(test)]
fn subset_estimates(ests: &[CardinalityEstimate], edges: &[EquiEdge]) -> (Vec<usize>, Vec<f64>) {
    let (neighbors, rows, _) = price_subsets(ests, edges, &PairPricing::default(), None);
    (neighbors, rows)
}

fn price_subsets(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    pricing: &PairPricing,
    sources: Option<&[RowEstimate]>,
) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
    let size = 1usize << ests.len();
    let mut origins = if sources.is_some() {
        vec![SubsetSource::Leaf; size]
    } else {
        Vec::new()
    };
    let default_inputs =
        sources
            .unwrap_or_default()
            .iter()
            .enumerate()
            .fold(0, |mask, (i, evidence)| {
                if evidence.uses_default() {
                    mask | (1 << i)
                } else {
                    mask
                }
            });
    let mut adjacency = vec![0; ests.len()];
    for edge in edges {
        adjacency[edge.left_leaf] |= 1 << edge.right_leaf;
        adjacency[edge.right_leaf] |= 1 << edge.left_leaf;
    }
    let mut neighbors = vec![0; size];
    let mut rows = vec![0.; size];
    let mut closed_pairs = Vec::new();
    for set in 1..size {
        let leaf = set.trailing_zeros() as usize;
        let rest = set & (set - 1);
        neighbors[set] = neighbors[rest] | adjacency[leaf];
        if rest == 0 {
            rows[set] = ests[leaf].est_rows;
            continue;
        }
        let mut base = 1.0_f64;
        let mut sel = 1.0;
        for (_, est) in ests.iter().enumerate().filter(|(i, _)| set & (1 << i) != 0) {
            base = base.max(est.base_rows);
            sel *= (est.est_rows / est.base_rows.max(1.)).clamp(1e-6, 1.);
        }
        let internal = edges
            .iter()
            .filter(|e| set & (1 << e.left_leaf) != 0 && set & (1 << e.right_leaf) != 0)
            .count();
        let extra = internal.saturating_sub(set.count_ones() as usize - 1);
        let mut priced_keys = 0;
        for pf in &pricing.factors {
            if set & pf.pair == pf.pair {
                if pf.factor > 1.0 && extra > 0 && has_independent_cycle(set, &pf.edge, edges) {
                    continue;
                }
                sel *= pf.factor;
                if sources.is_some() {
                    priced_keys += pf.inputs.len();
                }
            }
        }
        if sources.is_some() {
            origins[set] = if priced_keys > 0
                && (set & default_inputs != 0 || priced_keys < internal || extra > 0)
            {
                SubsetSource::Mixed
            } else if priced_keys > 0 {
                SubsetSource::Factors
            } else if set & default_inputs != 0 {
                SubsetSource::UniformDefaultInputs
            } else {
                SubsetSource::Uniform
            };
        }
        let point = (base * sel * crate::cardinality::extra_key_selectivity(extra)).max(1.);
        // A second path can constrain a much larger input independently of a
        // smaller partner. A risk on the smaller partner's other key then
        // describes that pair's population, not every row of the larger input.
        closed_pairs.clear();
        let mut constrained_inputs = 0;
        if extra > 0 {
            for risk in &pricing.risks {
                if set & risk.pair == risk.pair
                    && risk
                        .cycle_edge
                        .as_ref()
                        .is_some_and(|edge| has_independent_cycle(set, edge, edges))
                {
                    closed_pairs.push(risk.pair);
                    if risk.input_base == base {
                        constrained_inputs |= risk.pair;
                    }
                }
            }
        }
        rows[set] = pricing
            .risks
            .iter()
            .filter(|risk| set & risk.pair == risk.pair && !closed_pairs.contains(&risk.pair))
            .fold(point, |largest, risk| {
                let basis = if risk.pair & constrained_inputs != 0 {
                    point * (risk.input_base / base)
                } else {
                    point
                };
                largest.max(price_join_uncertainty(
                    basis,
                    std::iter::once(risk.estimate),
                ))
            });
        if sources.is_some() && rows[set] > point {
            origins[set] = SubsetSource::Uncertain;
        }
    }
    (neighbors, rows, origins)
}

/// The local cost ignores delivery, so a single winner per subset suffices.
#[cfg(test)]
fn best_connected_tree(neighbors: &[usize], rows: &[f64]) -> Option<JoinTree> {
    partitioned::search::<1>(neighbors, rows, None).map(|(tree, _)| tree)
}

/// Enumerate oriented connected bipartitions in deterministic submask order.
fn connected_splits(set: usize, neighbors: &[usize]) -> impl Iterator<Item = (usize, usize)> + '_ {
    std::iter::successors(Some((set - 1) & set), move |&left| {
        (left != 0).then(|| (left - 1) & set)
    })
    .filter_map(move |left| {
        let right = set ^ left;
        (neighbors[left] & right != 0).then_some((left, right))
    })
}

fn join_work(rows: &[f64], left: usize, right: usize) -> f64 {
    rows[left] + 2.75 * rows[right] + rows[left | right]
}

fn admission_leaf(input: &LogicalPlan) -> Option<&str> {
    scan_leaf(input).map(|(name, _)| name)
}

fn scan_leaf(mut input: &LogicalPlan) -> Option<(&str, &str)> {
    let mut name = None;
    loop {
        match input {
            LogicalPlan::Filter { input: child, .. }
            | LogicalPlan::Project { input: child, .. } => input = child,
            LogicalPlan::SubqueryAlias {
                input: child,
                alias,
                ..
            } => {
                name.get_or_insert(alias.as_str());
                input = child;
            }
            LogicalPlan::TableScan(s) => {
                return Some((name.unwrap_or(&s.table_name), &s.table_name))
            }
            _ => return None,
        }
    }
}

fn admission_tree(
    leaves: &[LogicalPlan],
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
) -> Option<JoinTree> {
    // Visit the smallest connected input pairs first. No subset table or
    // competing execution candidates are constructed during pool admission.
    let mut forest: Vec<_> = (0..ests.len())
        .map(|i| (1usize << i, JoinTree::Leaf(i)))
        .collect();
    let names = leaves
        .iter()
        .map(admission_leaf)
        .collect::<Option<Vec<_>>>()?;
    let pair = |e: &EquiEdge| {
        let (l, r) = (names[e.left_leaf], names[e.right_leaf]);
        (l.min(r), l.max(r))
    };
    let mut order: Vec<_> = edges.iter().collect();
    order.sort_by(|a, b| {
        let volume = |e: &EquiEdge| ests[e.left_leaf].est_rows + ests[e.right_leaf].est_rows;
        volume(a)
            .total_cmp(&volume(b))
            .then_with(|| pair(a).cmp(&pair(b)))
    });
    for edge in order {
        let index = |leaf| {
            forest
                .iter()
                .position(|(mask, _)| mask & (1usize << leaf) != 0)
                .unwrap()
        };
        let (a, b) = (index(edge.left_leaf), index(edge.right_leaf));
        if a != b {
            let (rm, r) = forest.swap_remove(a.max(b));
            let (lm, l) = forest.swap_remove(a.min(b));
            forest.push((lm | rm, JoinTree::join(l, r)));
        }
    }
    forest.pop().map(|(_, tree)| tree)
}

fn greedy_tree(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    trace: Option<&std::cell::RefCell<JoinTrace>>,
) -> Option<JoinTree> {
    let n = ests.len();
    // Seed left-deep chain with largest estimated relation (probe side), breaking ties by base_rows
    let root = (0..n)
        .max_by(|&a, &b| {
            ests[a]
                .est_rows
                .total_cmp(&ests[b].est_rows)
                .then_with(|| ests[a].base_rows.total_cmp(&ests[b].base_rows))
                .then_with(|| b.cmp(&a))
        })
        .unwrap();

    let mut in_tree = vec![false; n];
    in_tree[root] = true;
    let mut order = Vec::with_capacity(n);
    order.push(root);

    for _ in 1..n {
        let mut best: Option<(f64, f64, usize)> = None;
        for cand in 0..n {
            if in_tree[cand] {
                continue;
            }
            let connected = edges.iter().any(|e| {
                (e.left_leaf == cand && in_tree[e.right_leaf])
                    || (e.right_leaf == cand && in_tree[e.left_leaf])
            });
            if !connected {
                continue;
            }
            let sel = (ests[cand].est_rows / ests[cand].base_rows.max(1.0)).clamp(1e-4, 1.0);
            let key = (sel, ests[cand].est_rows, cand);
            let better = match best {
                None => true,
                Some(cur) => {
                    key.0 < cur.0 - 1e-9
                        || ((key.0 - cur.0).abs() <= 1e-9
                            && (key.1 < cur.1 - 1e-6
                                || ((key.1 - cur.1).abs() <= 1e-6 && key.2 < cur.2)))
                }
            };
            if better {
                best = Some(key);
            }
        }
        let (selectivity, rows, next_leaf) = best?;
        if let Some(out) = trace {
            use std::fmt::Write;
            writeln!(
                out.borrow_mut().text,
                "greedy step={} chosen={next_leaf} selectivity={selectivity} rows={rows}",
                order.len()
            )
            .unwrap();
        }
        in_tree[next_leaf] = true;
        order.push(next_leaf);
    }
    order.into_iter().map(JoinTree::Leaf).reduce(JoinTree::join)
}

#[cfg(test)]
mod tests {
    use goose_ir::col;

    use super::*;

    #[test]
    fn extreme_fanout_requires_two_observed_nonempty_domains_and_range_overlap() {
        use goose_ir::stats::Provenance;
        let rel = CardinalityEstimate {
            est_rows: 100_000.,
            base_rows: 100_000.,
        };
        let exact = Estimate::Exact {
            value: 25,
            source: Provenance::NativeCatalog,
        };
        let sketch = Estimate::Sketch {
            point: 25,
            interval: None,
            source: Provenance::IcebergTheta { snapshot: 7 },
        };
        let model = Estimate::Point {
            value: 25,
            source: Provenance::Unspecified,
        };
        let factor = |a, b, overlap| single_key_factor(rel, rel, a, b, || overlap).unwrap().0;
        assert_eq!(factor(exact, sketch, true), 4_000.);
        assert_eq!(factor(exact, sketch, false), 1_000.);
        assert_eq!(factor(model, sketch, true), 1_000.);
        let empty = Estimate::Exact {
            value: 0,
            source: Provenance::NativeCatalog,
        };
        assert_eq!(factor(empty, sketch, true), 1_000.);
    }

    fn chain(count: usize) -> Vec<EquiEdge> {
        (1..count)
            .map(|i| EquiEdge {
                left_leaf: i - 1,
                right_leaf: i,
                left_expr: col(format!("k{}", i - 1)),
                right_expr: col(format!("k{i}")),
            })
            .collect()
    }

    #[test]
    fn uncertain_pair_fanout_needs_a_second_key_at_both_ends_of_a_cycle() {
        let leaf = CardinalityEstimate {
            base_rows: 1000.,
            est_rows: 1000.,
        };
        let domain = Some(Estimate::Upper {
            limit: 10,
            source: Provenance::NativeCatalog,
        });
        let estimate = uncertain_join(leaf, leaf, 10., [domain; 2], [None; 2]).unwrap();
        let pair = EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("sold_item"),
            right_expr: col("stock_item"),
        };
        for (from_sales, from_stock, independent) in [
            (col("sold_day"), col("stock_day"), true),
            (
                Expr::IsNotNull(Box::new(col("sold_day"))),
                col("stock_day"),
                true,
            ),
            (col("sold_item"), col("stock_item"), false),
            (col("sold_item"), col("stock_day"), false),
            (
                Expr::IsNotNull(Box::new(col("sold_item"))),
                col("stock_day"),
                false,
            ),
            (
                col("sold_day"),
                Expr::IsNull(Box::new(col("stock_item"))),
                false,
            ),
        ] {
            let edges = [
                pair.clone(),
                EquiEdge {
                    left_leaf: 0,
                    right_leaf: 2,
                    left_expr: from_sales,
                    right_expr: col("d1"),
                },
                EquiEdge {
                    left_leaf: 2,
                    right_leaf: 1,
                    left_expr: col("d2"),
                    right_expr: from_stock,
                },
            ];
            let pricing = PairPricing {
                factors: vec![],
                risks: vec![PairRisk {
                    pair: 3,
                    input_base: leaf.base_rows,
                    estimate,
                    cycle_edge: Some(FanoutEdge {
                        left_leaf: 0,
                        right_leaf: 1,
                        fanout_key_cols: bare_column_key(&pair.left_expr)
                            .zip(bare_column_key(&pair.right_expr)),
                    }),
                }],
            };
            let (_, rows, _) = price_subsets(&[leaf; 3], &edges, &pricing, None);
            assert_eq!(rows[3], estimate.risk);
            let point = 1000. * crate::cardinality::extra_key_selectivity(1);
            let expected = if independent {
                point
            } else {
                price_join_uncertainty(point, std::iter::once(estimate))
            };
            assert_eq!(rows[7], expected);
        }
    }

    #[test]
    fn an_independent_cycle_anchors_an_adjacent_risk_to_its_own_inputs() {
        let leaf = |rows| CardinalityEstimate {
            base_rows: rows,
            est_rows: rows,
        };
        let estimates = [leaf(1000.), leaf(2000.), leaf(100.)];
        let domain = Some(Estimate::Upper {
            limit: 10,
            source: Provenance::NativeCatalog,
        });
        let stock_sales =
            uncertain_join(estimates[0], estimates[1], 10., [domain; 2], [None; 2]).unwrap();
        let sales_date =
            uncertain_join(estimates[0], estimates[2], 100., [None; 2], [None; 2]).unwrap();
        let edge = |i, j, a, b| EquiEdge {
            left_leaf: i,
            right_leaf: j,
            left_expr: col(a),
            right_expr: col(b),
        };
        let edges = [
            edge(0, 1, "sold_item", "stock_item"),
            edge(0, 2, "sold_day", "date1"),
            edge(1, 2, "stock_day", "date2"),
        ];
        let pricing = PairPricing {
            factors: vec![],
            risks: vec![
                PairRisk {
                    pair: 3,
                    input_base: 2000.,
                    estimate: stock_sales,
                    cycle_edge: Some(FanoutEdge {
                        left_leaf: 0,
                        right_leaf: 1,
                        fanout_key_cols: bare_column_key(&edges[0].left_expr)
                            .zip(bare_column_key(&edges[0].right_expr)),
                    }),
                },
                PairRisk {
                    pair: 5,
                    input_base: 1000.,
                    estimate: sales_date,
                    cycle_edge: None,
                },
            ],
        };
        let (_, closed, _) = price_subsets(&estimates, &edges, &pricing, None);
        let (_, open, _) = price_subsets(&estimates, &edges[..2], &pricing, None);
        assert_eq!(closed[5], sales_date.risk);
        assert_eq!(closed[3], stock_sales.risk);
        let extra = crate::cardinality::extra_key_selectivity(1);
        assert_eq!(
            closed[7],
            (1000. * extra * (sales_date.risk / 1000.)).max(2000. * extra)
        );
        assert_eq!(
            open[7],
            price_join_uncertainty(2000., [stock_sales, sales_date].into_iter())
        );

        // A separate small dimension pair connected to the triangle by one
        // edge retains its usual uncertainty. Neither endpoint is constrained.
        let mut graph = edges.to_vec();
        graph.extend([edge(2, 3, "d3", "k3"), edge(3, 4, "k4", "k5")]);
        let extra_risk = uncertain_join(leaf(100.), leaf(100.), 2., [None; 2], [None; 2]).unwrap();
        let mut pricing = pricing;
        pricing.risks.push(PairRisk {
            pair: 24,
            input_base: 100.,
            estimate: extra_risk,
            cycle_edge: None,
        });
        let (_, rows, _) = price_subsets(
            &[
                estimates[0],
                estimates[1],
                estimates[2],
                leaf(100.),
                leaf(100.),
            ],
            &graph,
            &pricing,
            None,
        );
        assert_eq!(
            rows[31],
            price_join_uncertainty(2000. * extra, std::iter::once(extra_risk))
        );
    }

    #[test]
    fn binary_joins_choose_the_smaller_build_without_join_output_statistics() {
        use goose_ir::stats::TableStatistics;

        use crate::test_utils::inner_join;
        use crate::test_utils::scan;
        use crate::test_utils::MockStats;

        struct InputsOnly(MockStats);
        impl StatisticsProvider for InputsOnly {
            fn table_stats(&self, name: &str) -> Option<TableStatistics> {
                self.0.table_stats(name)
            }
            fn column_distinct_count(&self, _: &str, _: &str) -> Option<u64> {
                panic!("join output size is common to both orientations");
            }
        }
        for (a, b, probe) in [(20, 3, "a"), (3, 20, "b"), (5, 5, "a")] {
            let stats = InputsOnly(MockStats::rows([("a", a), ("b", b)]));
            let plan = inner_join(
                scan("a", &["k1"]),
                scan("b", &["k2"]),
                vec![(goose_ir::col("k1"), goose_ir::col("k2"))],
            );
            let expected = plan.schema();
            let (plan, _) = JoinReorder::LOCAL.search(plan, Some(&stats), None).unwrap();
            assert_eq!(plan.schema(), expected);
            let join = match &plan {
                LogicalPlan::Project { input, .. } => input.as_ref(),
                plan => plan,
            };
            assert!(
                matches!(join, LogicalPlan::Join {left, ..} if matches!(left.as_ref(), LogicalPlan::TableScan(s) if s.table_name == probe))
            );
        }
    }

    #[test]
    fn missing_key_multiplicity_plans() {
        use crate::test_utils::inner_join;
        use crate::test_utils::scan;
        use crate::test_utils::MockStats;
        let rows = [
            ("people", 1500000),
            ("purchases", 15000000),
            ("items", 60000000),
            ("vendors", 100000),
            ("zones", 25),
        ];
        let base = MockStats::rows(rows);
        let measured = MockStats::rows(rows)
            .with_ndvs([("people", "p_zone", 100000), ("vendors", "v_zone", 100000)]);
        for (label, stats, cycle) in [
            ("unknown", &base, true),
            ("measured", &measured, true),
            ("acyclic", &base, false),
        ] {
            let pair = |l, r| (col(l), col(r));
            let people = scan("people", &["person", "p_zone"]);
            let purchases = scan("purchases", &["buyer", "purchase"]);
            let items = scan("items", &["item_order", "item_vendor"]);
            let vendors = scan("vendors", &["vendor", "v_zone"]);
            let zones = scan("zones", &["zone"]);
            let lhs = inner_join(people, purchases, vec![pair("person", "buyer")]);
            let lhs = inner_join(lhs, items, vec![pair("purchase", "item_order")]);
            let mut on = vec![pair("p_zone", "v_zone")];
            if cycle {
                on.push(pair("item_vendor", "vendor"));
            }
            let lhs = inner_join(lhs, vendors, on);
            let plan = inner_join(lhs, zones, vec![pair("v_zone", "zone")]);
            let trace = std::cell::RefCell::new(JoinTrace::default());
            let plan = reorder(
                plan,
                Context {
                    stats: Some(stats),
                    pool: JoinReorder::LOCAL,
                    admission: false,
                    trace: Some(&trace),
                },
                &HashMap::new(),
                &HashMap::new(),
            )
            .unwrap()
            .data;
            // Mask 9 joins the people and vendors leaves on their shared zone.
            let trace = &trace.borrow().text;
            let risk = trace
                .lines()
                .any(|line| line.starts_with("join estimate ") && line.contains(" mask=9 "));
            assert_eq!(risk, label != "measured", "{trace}");
            insta::assert_snapshot!(format!("shared_key_{label}"), plan.display_tree());
        }
    }

    #[test]
    fn binary_unmeasured_join_reports_point_risk_and_an_independent_bound() {
        use crate::test_utils::inner_join;
        use crate::test_utils::scan;
        use crate::test_utils::MockStats;
        let stats = MockStats::rows([("people", 25), ("vendors", 100)]);
        let plan = inner_join(
            scan("people", &["p_zone"]),
            scan("vendors", &["v_zone"]),
            vec![(col("p_zone"), col("v_zone"))],
        );
        let trace = std::cell::RefCell::new(JoinTrace::default());
        let plan = reorder(
            plan,
            Context {
                stats: Some(&stats),
                pool: JoinReorder::LOCAL,
                admission: false,
                trace: Some(&trace),
            },
            &HashMap::new(),
            &HashMap::new(),
        )
        .unwrap()
        .data;
        insta::assert_snapshot!(
            "binary_unmeasured",
            format!("{}\n{}", plan.display_tree(), trace.into_inner().text)
        );
    }

    #[test]
    fn cte_literal_count_and_limit_bound_an_unmeasured_composite_join() {
        use goose_ir::CteDef;
        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;

        use crate::test_utils::inner_join;
        use crate::test_utils::scan;

        let schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]);
        let values = LogicalPlan::Values {
            schema: schema.clone(),
            rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]; 3],
        };
        let right = LogicalPlan::Limit {
            input: Box::new(scan("events", &["a", "b"])),
            skip: 0,
            fetch: Some(7),
        };
        let body = inner_join(
            LogicalPlan::CteRef { id: 1, schema },
            right,
            vec![(col("x"), col("a")), (col("y"), col("b"))],
        );
        let plan = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                materialized: false,
                id: 1,
                plan: values,
            }],
            body: Box::new(body),
        };
        let trace = std::cell::RefCell::new(JoinTrace::default());
        reorder(
            plan,
            Context {
                stats: None,
                pool: JoinReorder::LOCAL,
                admission: false,
                trace: Some(&trace),
            },
            &HashMap::new(),
            &HashMap::new(),
        )
        .unwrap();
        let text = trace.into_inner().text;
        let price = text
            .lines()
            .find(|line| line.starts_with("join estimate "))
            .unwrap();
        assert!(
            price.ends_with("upper=21 upper_source=bound:input-row-product"),
            "{text}"
        );
    }

    #[test]
    fn snowflake_optimizes_both_build_and_probe_subtrees() {
        let fact = CardinalityEstimate {
            base_rows: 1_000_000.,
            est_rows: 1_000_000.,
        };
        let dim = CardinalityEstimate {
            base_rows: 10_000.,
            est_rows: 100.,
        };
        let est = [dim, fact, fact, dim];
        let (n, rows) = subset_estimates(&est, &chain(4));
        let JoinTree::Join(l, r) = best_connected_tree(&n, &rows).unwrap() else {
            panic!()
        };
        assert!(matches!((*l, *r), (JoinTree::Join(..), JoinTree::Join(..))));
        let (n, rows) = subset_estimates(&est, &chain(3));
        assert!(best_connected_tree(&n, &rows).is_none());
    }

    #[test]
    fn connected_greedy_fallback_handles_more_than_one_machine_word() {
        let est = vec![
            CardinalityEstimate {
                base_rows: 10.,
                est_rows: 10.
            };
            70
        ];
        let tree = greedy_tree(&est, &chain(est.len()), None).unwrap();
        fn walk(tree: JoinTree, seen: &mut HashSet<usize>) {
            match tree {
                JoinTree::Leaf(i) => assert!(seen.insert(i)),
                JoinTree::Join(l, r) => {
                    walk(*l, seen);
                    walk(*r, seen);
                }
            }
        }
        let mut seen = HashSet::new();
        walk(tree, &mut seen);
        assert_eq!(seen.len(), est.len());
    }

    #[test]
    fn reorders_three_way_join_through_trivial_using_projects_with_fk_ndv() {
        use goose_ir::col_ref;
        use goose_ir::lit;
        use goose_ir::DataType;

        use crate::test_utils::bound_field;
        use crate::test_utils::bound_scan;
        use crate::test_utils::inner_join;
        use crate::test_utils::MockStats;

        let stats = MockStats::rows([("fact", 1_000_000), ("dim_a", 50_000), ("dim_b", 50_000)])
            .with_ndvs([
                ("fact", "k", 1_000),
                ("dim_a", "k", 50_000),
                ("dim_b", "k", 50_000),
            ]);
        let key = || bound_field("k", DataType::Int64);
        let (fact_key, a_key, b_key, using_key) = (key(), key(), key(), key());
        let value = bound_field("v", DataType::Int64);
        let fact = bound_scan("fact", &[&fact_key], vec![]);
        let dim_a = bound_scan("dim_a", &[&a_key], vec![]);
        let dim_b = bound_scan(
            "dim_b",
            &[&b_key, &value],
            vec![col_ref(&value).eq(lit(42_i64))],
        );

        let j1 = inner_join(fact, dim_a, vec![(col_ref(&fact_key), col_ref(&a_key))]);
        let using_proj = LogicalPlan::Project {
            input: Box::new(j1),
            exprs: vec![col_ref(&fact_key).alias("k")],
            schema: Schema::new(vec![using_key.clone()]),
        };
        let j2 = inner_join(
            using_proj,
            dim_b,
            vec![(col_ref(&using_key), col_ref(&b_key))],
        );
        let (reordered, changed) = JoinReorder::LOCAL.search(j2, Some(&stats), None).unwrap();
        assert!(
            changed,
            "Expected 3-way JOIN through trivial USING Project to reorder"
        );
        // The lower join must consume the selective dimension. With equivalent
        // keys it may first reduce dim_a, before either dimension probes the fact.
        let mut nodes = vec![&reordered];
        let mut lower = None;
        while let Some(node) = nodes.pop() {
            if matches!(node, LogicalPlan::Join { .. }) {
                let tables = node.referenced_tables();
                if tables.len() == 2 {
                    lower = Some(tables);
                }
            }
            nodes.extend(node.children());
        }
        assert!(
            lower.unwrap().iter().any(|name| name == "dim_b"),
            "Expected the selective dimension in the lower join:\n{}",
            reordered.display_tree()
        );
    }

    #[test]
    fn cyclic_mn_join_keeps_cycle_closing_dimension_before_large_fact() {
        use goose_ir::col_ref;
        use goose_ir::lit;
        use goose_ir::DataType;

        use crate::test_utils::bound_field;
        use crate::test_utils::bound_scan;
        use crate::test_utils::inner_join;
        use crate::test_utils::MockStats;

        // Models a cyclic 4-way join:
        //   inv(399M) --(item_sk, M:N)--> sales(144M) --(sold_date_sk)--> d1(filtered 365/73k)
        //      \--(date_sk)---------------- d2(73k) --(week_seq, 7x fanout)--/
        // Distinct-value estimates keep both item and date in the inventory probe.
        let stats = MockStats::rows([
            ("inv", 399_330_000),
            ("sales", 144_000_000),
            ("d1", 73_049),
            ("d2", 73_049),
        ])
        .with_ndvs([
            ("inv", "inv_item_sk", 204_000),
            ("sales", "cs_item_sk", 204_000),
            ("inv", "inv_date_sk", 261),
            ("sales", "cs_sold_date_sk", 1_826),
            ("d1", "d_date_sk", 73_049),
            ("d2", "d_date_sk", 73_049),
            ("d1", "d_week_seq", 10_436),
            ("d2", "d_week_seq", 10_436),
        ]);
        let key = |name| bound_field(name, DataType::Int32);
        let [inv_item, inv_date, cs_item, cs_date] = [
            "inv_item_sk",
            "inv_date_sk",
            "cs_item_sk",
            "cs_sold_date_sk",
        ]
        .map(key);
        let [d1_sk, d1_wk, d1_yr] = ["d_date_sk", "d_week_seq", "d_year"].map(key);
        let [d2_sk, d2_wk] = ["d_date_sk", "d_week_seq"].map(key);

        let inv = bound_scan("inv", &[&inv_item, &inv_date], vec![]);
        let sales = bound_scan(
            "sales",
            &[&cs_item, &cs_date],
            vec![col_ref(&cs_item).gt(lit(0_i32))],
        );
        let d1 = bound_scan(
            "d1",
            &[&d1_sk, &d1_wk, &d1_yr],
            vec![col_ref(&d1_yr).eq(lit(1999_i32))],
        );
        let d2 = bound_scan("d2", &[&d2_sk, &d2_wk], vec![]);
        let j1 = inner_join(sales, d1, vec![(col_ref(&cs_date), col_ref(&d1_sk))]);
        let j2 = inner_join(j1, inv, vec![(col_ref(&cs_item), col_ref(&inv_item))]);
        let j3 = inner_join(
            j2,
            d2,
            vec![
                (col_ref(&d1_wk), col_ref(&d2_wk)),
                (col_ref(&inv_date), col_ref(&d2_sk)),
            ],
        );
        let (reordered, _) = JoinReorder::LOCAL.search(j3, Some(&stats), None).unwrap();
        let tree = reordered.display_tree();
        // Neither fact table may be joined on single-key M:N `inv_item_sk = cs_item_sk` alone:
        // the cycle-closing date dimension (`d2`) must join before `inv` and `sales` meet so the
        // outer join carries BOTH the item key and the date key.
        let root_join_line = tree
            .lines()
            .find(|l| l.trim_start().starts_with("Join (Inner):"))
            .expect("root inner join");
        assert!(
            root_join_line.contains("inv_item_sk") && root_join_line.contains("inv_date_sk"),
            "Expected inv to join with BOTH inv_item_sk and inv_date_sk at the top, got:\n{tree}"
        );
        assert!(
            !tree
                .lines()
                .any(|l| l.contains("on=[inv_item_sk = cs_item_sk]")
                    || l.contains("on=[cs_item_sk = inv_item_sk]")),
            "Must never produce an unconstrained single-key M:N inv_item_sk = cs_item_sk join:\n{tree}"
        );
        insta::assert_snapshot!("cycle_closing_join", tree);
    }

    #[test]
    fn reorders_inner_joins_across_intermediate_residual_filter() {
        use goose_ir::lit;
        use goose_ir::DataType;

        use crate::test_utils::bound_field;
        use crate::test_utils::bound_scan;
        use crate::test_utils::inner_join;
        use crate::test_utils::MockStats;

        let stats = MockStats::rows([
            ("store_sales", 14_400_000),
            ("customer_demographics", 1_920_800),
            ("date_dim", 73_049),
        ])
        .with_ndvs(vec![
            ("store_sales", "ss_sold_date_sk", 1_823),
            ("store_sales", "ss_cdemo_sk", 1_920_800),
            ("customer_demographics", "cd_demo_sk", 1_920_800),
            ("customer_demographics", "cd_marital_status", 5),
            ("date_dim", "d_date_sk", 73_049),
            ("date_dim", "d_year", 200),
        ]);
        let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
            .map(|n| bound_field(n, DataType::Int32));
        let [cd_sk, cd_status] =
            ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
        let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

        let ss = bound_scan(
            "store_sales",
            &[&ss_date, &ss_cdemo, &ss_price],
            vec![col_ref(&ss_price).gt(lit(50_i32))],
        );
        let cd = bound_scan(
            "customer_demographics",
            &[&cd_sk, &cd_status],
            vec![col_ref(&cd_status).eq(lit(1_i32))],
        );
        let dd = bound_scan(
            "date_dim",
            &[&d_sk, &d_year],
            vec![col_ref(&d_year).eq(lit(2001_i32))],
        );

        let residual = col_ref(&cd_status)
            .eq(lit(1_i32))
            .and(col_ref(&ss_price).lt(lit(150_i32)))
            .or(col_ref(&cd_status)
                .eq(lit(2_i32))
                .and(col_ref(&ss_price).gt(lit(100_i32))));
        let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
        let filtered_cd_ss = LogicalPlan::Filter {
            input: Box::new(cd_ss),
            predicate: residual.clone(),
        };
        let root = inner_join(
            dd,
            filtered_cd_ss,
            vec![(col_ref(&d_sk), col_ref(&ss_date))],
        );
        let orig_schema = root.schema();

        let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
        assert!(changed);
        assert_eq!(reordered.schema(), orig_schema);

        // `date_dim` (tiny selective dimension) must move directly onto `store_sales` at the
        // bottom, and the residual filter must sit as a `Filter` node (not `Join.filter`).
        let tree = reordered.display_tree();
        assert!(
            tree.contains("d_date_sk = ss_sold_date_sk")
                || tree.contains("ss_sold_date_sk = d_date_sk"),
            "missing date join:\n{tree}"
        );
        let mut saw_filter_above_join = false;
        let mut saw_join_filter = false;
        let mut inner_date_join_found = false;
        fn walk(
            p: &LogicalPlan,
            saw_filter_above_join: &mut bool,
            saw_join_filter: &mut bool,
            inner_date_join_found: &mut bool,
        ) {
            match p {
                LogicalPlan::Filter { input, .. } => {
                    if matches!(input.as_ref(), LogicalPlan::Join { .. }) {
                        *saw_filter_above_join = true;
                    }
                    walk(
                        input,
                        saw_filter_above_join,
                        saw_join_filter,
                        inner_date_join_found,
                    );
                }
                LogicalPlan::Join {
                    left,
                    right,
                    filter,
                    ..
                } => {
                    if filter.is_some() {
                        *saw_join_filter = true;
                    }
                    let l_tables = left.referenced_tables();
                    let r_tables = right.referenced_tables();
                    let has = |tables: &[String], name: &str| tables.iter().any(|t| t == name);
                    if l_tables.len() == 1
                        && r_tables.len() == 1
                        && ((has(&l_tables, "store_sales") && has(&r_tables, "date_dim"))
                            || (has(&r_tables, "store_sales") && has(&l_tables, "date_dim")))
                    {
                        *inner_date_join_found = true;
                    }
                    walk(
                        left,
                        saw_filter_above_join,
                        saw_join_filter,
                        inner_date_join_found,
                    );
                    walk(
                        right,
                        saw_filter_above_join,
                        saw_join_filter,
                        inner_date_join_found,
                    );
                }
                LogicalPlan::Project { input, .. } => walk(
                    input,
                    saw_filter_above_join,
                    saw_join_filter,
                    inner_date_join_found,
                ),
                _ => {}
            }
        }
        walk(
            &reordered,
            &mut saw_filter_above_join,
            &mut saw_join_filter,
            &mut inner_date_join_found,
        );
        assert!(
            inner_date_join_found,
            "date_dim must join store_sales directly at the bottom:\n{tree}"
        );
        assert!(
            saw_filter_above_join && !saw_join_filter,
            "residual must stay in Filter above Inner Join (Join.filter = None):\n{tree}"
        );
    }

    #[test]
    fn fallible_intermediate_filter_blocks_reordering_across_join() {
        use goose_ir::lit;
        use goose_ir::DataType;

        use crate::test_utils::bound_field;
        use crate::test_utils::bound_scan;
        use crate::test_utils::inner_join;
        use crate::test_utils::MockStats;

        let stats = MockStats::rows([
            ("store_sales", 14_400_000),
            ("customer_demographics", 1_920_800),
            ("date_dim", 73_049),
        ]);
        let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
            .map(|n| bound_field(n, DataType::Int32));
        let [cd_sk, cd_div] = ["cd_demo_sk", "cd_div"].map(|n| bound_field(n, DataType::Int32));
        let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

        let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
        let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_div], vec![]);
        let dd = bound_scan(
            "date_dim",
            &[&d_sk, &d_year],
            vec![col_ref(&d_year).eq(lit(2001_i32))],
        );
        let fallible_pred = Expr::BinaryExpr {
            left: Box::new(col_ref(&ss_price)),
            op: goose_ir::BinaryOp::IntDiv,
            right: Box::new(col_ref(&cd_div)),
            data_type: DataType::Int32,
        }
        .gt(lit(1_i32));
        let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
        let filtered = LogicalPlan::Filter {
            input: Box::new(cd_ss),
            predicate: fallible_pred,
        };
        let root = inner_join(dd, filtered, vec![(col_ref(&d_sk), col_ref(&ss_date))]);

        let (out, _) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
        // The fallible division filter must prevent `date_dim` from moving below `cd_ss`.
        let LogicalPlan::Join { left, right, .. } = &out else {
            panic!("expected top-level join, got:\n{}", out.display_tree());
        };
        let top_tables = (left.referenced_tables(), right.referenced_tables());
        assert!(
            (top_tables.0.len() == 1 && top_tables.0[0] == "date_dim")
                || (top_tables.1.len() == 1 && top_tables.1[0] == "date_dim"),
            "date_dim must remain at the top join when intermediate Filter is fallible:\n{}",
            out.display_tree()
        );
    }

    #[test]
    fn reorders_through_stacked_project_and_filter_preserving_output_schema() {
        use goose_ir::lit;
        use goose_ir::DataType;

        use crate::test_utils::bound_field;
        use crate::test_utils::bound_scan;
        use crate::test_utils::inner_join;
        use crate::test_utils::MockStats;

        let stats = MockStats::rows([
            ("store_sales", 10_000_000),
            ("customer_demographics", 1_000_000),
            ("date_dim", 73_049),
        ])
        .with_ndvs(vec![
            ("store_sales", "ss_sold_date_sk", 1_823),
            ("store_sales", "ss_cdemo_sk", 1_000_000),
            ("customer_demographics", "cd_demo_sk", 1_000_000),
            ("date_dim", "d_date_sk", 73_049),
            ("date_dim", "d_year", 200),
        ]);
        let [ss_date, ss_cdemo, ss_price] = ["ss_sold_date_sk", "ss_cdemo_sk", "ss_sales_price"]
            .map(|n| bound_field(n, DataType::Int32));
        let [cd_sk, cd_status] =
            ["cd_demo_sk", "cd_marital_status"].map(|n| bound_field(n, DataType::Int32));
        let [d_sk, d_year] = ["d_date_sk", "d_year"].map(|n| bound_field(n, DataType::Int32));

        let ss = bound_scan("store_sales", &[&ss_date, &ss_cdemo, &ss_price], vec![]);
        let cd = bound_scan("customer_demographics", &[&cd_sk, &cd_status], vec![]);
        let dd = bound_scan(
            "date_dim",
            &[&d_sk, &d_year],
            vec![col_ref(&d_year).eq(lit(2001_i32))],
        );
        let cd_ss = inner_join(cd, ss, vec![(col_ref(&cd_sk), col_ref(&ss_cdemo))]);
        let filtered = LogicalPlan::Filter {
            input: Box::new(cd_ss),
            predicate: col_ref(&cd_status)
                .eq(lit(1_i32))
                .and(col_ref(&ss_price).lt(lit(150_i32))),
        };
        // Project drops `cd_status` and `ss_price` (both used by the inner Filter) and reorders.
        let projected = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: vec![col_ref(&ss_date)],
            schema: Schema::new(vec![ss_date.clone()]),
        };
        let root = inner_join(dd, projected, vec![(col_ref(&d_sk), col_ref(&ss_date))]);
        let orig_schema = root.schema();

        let (reordered, changed) = JoinReorder::LOCAL.search(root, Some(&stats), None).unwrap();
        assert!(changed);
        assert_eq!(reordered.schema(), orig_schema);
    }
}
