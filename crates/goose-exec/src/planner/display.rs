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

//! Physical EXPLAIN output.

use std::fmt::Write as _;

use goose_ir::display::cte_label;
use goose_ir::display::with_cte_labels;

use super::*;

impl PhysicalPlan {
    pub fn display_tree(&self) -> String {
        with_cte_labels(|| {
            let mut out = String::new();
            self.fmt_node(0, &mut out);
            out
        })
    }

    fn fmt_node(&self, indent: usize, out: &mut String) {
        let pad = "  ".repeat(indent);
        match self {
            PhysicalPlan::Scan { spec } => {
                let proj = match &spec.projection {
                    Some(idxs) => {
                        let names: Vec<&str> = idxs
                            .iter()
                            .filter_map(|&i| spec.schema.fields.get(i).map(|f| f.name.as_str()))
                            .collect();
                        format!("projection=[{}]", names.join(", "))
                    }
                    None => "projection=[*]".to_string(),
                };
                let _ = writeln!(out, "{pad}MorselScanExec: {} {proj}", spec.table_name);
            }
            PhysicalPlan::OrderedProducer { .. } => {
                let _ = writeln!(out, "{pad}OrderedProducerExec");
            }
            PhysicalPlan::Values { rows, .. } => {
                let _ = writeln!(out, "{pad}ValuesExec: {} rows", rows.len());
            }
            PhysicalPlan::EmptyRelation {
                produce_one_row, ..
            } => {
                let _ = writeln!(out, "{pad}EmptyRelationExec: one_row={produce_one_row}");
            }
            PhysicalPlan::Filter { predicate, .. } => {
                let _ = writeln!(out, "{pad}FilterExec: {predicate}");
            }
            PhysicalPlan::Project { exprs, .. } => {
                let _ = writeln!(out, "{pad}ProjectExec: [{}]", join_display(exprs));
            }
            PhysicalPlan::HashAgg {
                group_exprs,
                aggr_exprs,
                mode,
                ..
            } => {
                let label = match mode {
                    HashAggMode::RollupPartial(_) => "RollupPartial",
                    HashAggMode::RollupPrunedPartial(_) => "RollupPrunedPartial",
                    HashAggMode::Rollup => "Rollup",
                    HashAggMode::Partial => "Partial",
                    HashAggMode::Final => "Final",
                    HashAggMode::Single => "Single",
                };
                let _ = writeln!(
                    out,
                    "{pad}HashAggExec ({label}): keys=[{}], aggs=[{}]",
                    join_display(group_exprs),
                    join_display(aggr_exprs)
                );
            }
            PhysicalPlan::HashJoin {
                build_side,
                join_type,
                on,
                null_equals_null,
                output_projection,
                ..
            } => {
                let ons: Vec<_> = on
                    .iter()
                    .enumerate()
                    .map(|(idx, (l, r))| {
                        let op = if null_equals_null.get(idx) == Some(&true) {
                            "IS NOT DISTINCT FROM"
                        } else {
                            "="
                        };
                        format!("{l} {op} {r}")
                    })
                    .collect();
                let proj_note = match output_projection {
                    Some((l_idxs, r_idxs)) => {
                        format!(", pruned_cols=({}+{})", l_idxs.len(), r_idxs.len())
                    }
                    None => String::new(),
                };
                let side = match build_side {
                    BuildSide::Right => "",
                    BuildSide::Left(LeftBuild::Membership { .. })
                        if *join_type == JoinType::Inner =>
                    {
                        ", build=right (filtered by grouped probe)"
                    }
                    BuildSide::Left(LeftBuild::Membership { .. }) => {
                        ", build=left (membership filter)"
                    }
                    BuildSide::Left(LeftBuild::Witness(_)) => ", build=left (witness)",
                };
                let _ = writeln!(
                    out,
                    "{pad}HashJoinExec ({join_type}): on=[{}]{proj_note}{side}",
                    ons.join(", ")
                );
            }
            PhysicalPlan::AsofJoin {
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                ..
            } => {
                let keys = on
                    .iter()
                    .map(|(l, r)| format!("{l} = {r}"))
                    .collect::<Vec<_>>();
                let _ = writeln!(
                    out,
                    "{pad}AsofJoinExec ({join_type:?}): on=[{}], match={left_time} {match_op} {right_time}",
                    keys.join(", ")
                );
            }
            PhysicalPlan::Sort { exprs, .. } => {
                let _ = writeln!(out, "{pad}SortExec: [{}]", join_display(exprs));
            }
            PhysicalPlan::TopN { exprs, fetch, .. } => {
                let _ = writeln!(
                    out,
                    "{pad}TopNExec: fetch={fetch}, [{}]",
                    join_display(exprs)
                );
            }
            PhysicalPlan::Limit { skip, fetch, .. } => {
                let _ = writeln!(out, "{pad}LimitExec: skip={skip}, fetch={fetch:?}");
            }
            PhysicalPlan::Distinct { .. } => {
                let _ = writeln!(out, "{pad}DistinctExec");
            }
            PhysicalPlan::SetOperation { op, all, .. } => {
                let _ = writeln!(out, "{pad}{op:?}Exec (all={all})");
            }
            PhysicalPlan::Union { .. } => {
                let _ = writeln!(out, "{pad}UnionExec");
            }
            PhysicalPlan::Exchange { partitioning, .. } => {
                let _ = writeln!(out, "{pad}ShuffleExchangeExec: {partitioning}");
            }
            PhysicalPlan::Unnest {
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let ord = fields
                    .get(exprs.len())
                    .map(|f| format!(" WITH ORDINALITY AS {}", f.name))
                    .unwrap_or_default();
                let left = outer_on
                    .as_ref()
                    .map(|on| format!(" LEFT ON {on}"))
                    .unwrap_or_default();
                let _ = writeln!(out, "{pad}UnnestExec: {} arrays{ord}{left}", exprs.len());
            }
            PhysicalPlan::Expand { projections, .. } => {
                let _ = writeln!(out, "{pad}ExpandExec: {} grouping sets", projections.len());
            }
            PhysicalPlan::Window {
                window_exprs,
                partition_limit,
                partial,
                ..
            } => {
                let exprs = window_exprs
                    .iter()
                    .map(|w| format!("{w} AS {}", w.output_name))
                    .collect::<Vec<_>>()
                    .join(", ");
                let kind = if *partial {
                    "WindowExec (Partial)"
                } else {
                    "WindowExec"
                };
                let _ = writeln!(
                    out,
                    "{pad}{kind}: [{exprs}], partition_limit={partition_limit:?}"
                );
            }
            PhysicalPlan::WithCtes { ctes, body } => {
                let _ = writeln!(out, "{pad}WithCtesExec");
                let child_pad = "  ".repeat(indent + 1);
                for cte in ctes {
                    let _ = writeln!(out, "{child_pad}SharedCteExec {}:", cte_label(cte.id));
                    cte.plan.fmt_node(indent + 2, out);
                }
                let _ = writeln!(out, "{child_pad}Body:");
                body.fmt_node(indent + 2, out);
                return;
            }
            PhysicalPlan::CteRef { id, .. } => {
                let _ = writeln!(out, "{pad}CteRefExec {}", cte_label(*id));
            }
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                let _ = writeln!(out, "{pad}ExchangeSourceExec: id={exchange_id}");
            }
            PhysicalPlan::Sink { spec, .. } => {
                let mut extras = Vec::new();
                if let Some(ref tbl) = spec.table_name {
                    extras.push(format!("table={tbl}"));
                }
                if spec.format == SinkFormat::Iceberg {
                    extras.push(format!(
                        "format_version=v{}",
                        spec.options.effective_iceberg_format_version()
                    ));
                }
                if !spec.partition_by.is_empty() {
                    extras.push(format!("partition_by=[{}]", spec.partition_by.join(", ")));
                }
                if let Some(ref codec) = spec.options.compression {
                    extras.push(format!("compression={codec}"));
                }
                if !spec.options.format_options.is_empty() {
                    extras.push(format!(
                        "format_options={:?}",
                        spec.options.format_options.keys().collect::<Vec<_>>()
                    ));
                }
                let extra_s = if extras.is_empty() {
                    String::new()
                } else {
                    format!(", {}", extras.join(", "))
                };
                let _ = writeln!(
                    out,
                    "{pad}SinkExec: format={}, mode={}, profile={}, target='{}'{extra_s}",
                    spec.format.as_str(),
                    spec.write_mode.as_str(),
                    spec.options.profile.as_str(),
                    spec.target_path
                );
            }
        }
        self.for_each_child(|child| child.fmt_node(indent + 1, out));
    }
}
