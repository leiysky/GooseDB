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

//! Physical operators and their ordered child traversal.

use super::*;

/// A single physical CTE definition stored once in [`PhysicalPlan::WithCtes`].
#[derive(Debug, Clone)]
pub struct PhysicalCteDef {
    pub id: u64,
    pub plan: PhysicalPlan,
}

#[derive(Debug, Clone)]
pub enum PhysicalPlan {
    Unnest {
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        input: Box<Self>,
        exprs: Vec<Expr>,
        fields: Vec<goose_ir::Field>,
    },
    Expand {
        input: Box<Self>,
        projections: Vec<Vec<Expr>>,
        schema: Schema,
    },
    Window {
        input: Box<Self>,
        window_exprs: Vec<goose_ir::WindowExpr>,
        partition_limit: Option<usize>,
        partial: bool,
        schema: Schema,
    },
    WithCtes {
        ctes: Vec<PhysicalCteDef>,
        body: Box<PhysicalPlan>,
    },
    CteRef {
        id: u64,
        schema: Schema,
        partitioning: Option<Partitioning>,
    },
    Scan {
        spec: TableScanSpec,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
    EmptyRelation {
        produce_one_row: bool,
        schema: Schema,
    },
    Filter {
        input: Box<PhysicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<PhysicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },
    HashAgg {
        default_key_positions: Vec<usize>,
        default_groups: Vec<Vec<ScalarValue>>,
        input: Box<PhysicalPlan>,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<Expr>,
        mode: HashAggMode,
        schema: Schema,
    },
    HashJoin {
        build_side: BuildSide,
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        /// Empty denotes ordinary equality for every key.
        null_equals_null: Vec<bool>,
        filter: Option<Expr>,
        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },
    AsofJoin {
        left: Box<PhysicalPlan>,
        right: Box<PhysicalPlan>,
        join_type: AsofJoinType,
        on: Vec<(Expr, Expr)>,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,
        schema: Schema,
        output_projection: Option<(Vec<usize>, Vec<usize>)>,
    },
    Sort {
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
    },
    TopN {
        input: Box<PhysicalPlan>,
        exprs: Vec<SortExpr>,
        fetch: usize,
    },
    Limit {
        input: Box<PhysicalPlan>,
        skip: usize,
        fetch: Option<usize>,
    },
    Distinct {
        partial: bool,
        input: Box<PhysicalPlan>,
    },
    SetOperation {
        inputs: Vec<PhysicalPlan>,
        op: goose_ir::SetOp,
        all: bool,
        schema: Schema,
    },
    Union {
        inputs: Vec<PhysicalPlan>,
        schema: Schema,
    },
    Exchange {
        input: Box<PhysicalPlan>,
        partitioning: Partitioning,
    },
    /// Complete, locally planned input whose original row order is observable.
    /// Its exchange has one producer and one writer, regardless of the target layout.
    OrderedProducer {
        input: Box<Self>,
    },
    /// Synthetic source representing pre-shuffled batches delivered to a distributed stage.
    ExchangeSource {
        has_filter_or_reduction: bool,
        estimated_base_rows: Option<u64>,
        exchange_id: u64,
        schema: Schema,
    },
    /// Streaming parallel table/file sink operator (Parquet / Hive-partitioned Parquet / Iceberg
    /// v3/v2).
    Sink {
        input: Box<PhysicalPlan>,
        spec: SinkSpec,
    },
}

// Read and write traversal share the exhaustive classification and the same child order.
macro_rules! physical_inputs {
    ($unary:ident, $each:ident $(, $mutable:ident)?) => {
        pub(crate) fn $unary(&$($mutable)? self) -> Option<&$($mutable)? Self> {
            match self {
                Self::Filter { input, .. }
                | Self::Project { input, .. }
                | Self::HashAgg { input, .. }
                | Self::Unnest { input, .. }
                | Self::Expand { input, .. }
                | Self::Window { input, .. }
                | Self::Sort { input, .. }
                | Self::TopN { input, .. }
                | Self::Limit { input, .. }
                | Self::Distinct { input, .. }
                | Self::OrderedProducer { input }
                | Self::Exchange { input, .. }
                | Self::Sink { input, .. } => Some(input),
                Self::WithCtes { .. } | Self::HashJoin { .. } | Self::AsofJoin { .. }
                | Self::SetOperation { .. } | Self::Union { .. } | Self::CteRef { .. }
                | Self::Scan { .. } | Self::ExchangeSource { .. } | Self::Values { .. }
                | Self::EmptyRelation { .. } => None,
            }
        }
        /// Direct inputs in execution order, including CTE definitions before their consumer.
        pub fn $each<'a>(&'a $($mutable)? self, mut visit: impl FnMut(&'a $($mutable)? Self)){
            match self {
                Self::WithCtes{ctes,body}=>{
                    for cte in ctes {visit(&$($mutable)? cte.plan);}
                    visit(body);
                }
                Self::HashJoin{left,right,..} | Self::AsofJoin{left,right,..}=>{visit(left);visit(right);}
                Self::SetOperation{inputs,..} | Self::Union{inputs,..}=>{for p in inputs {visit(p);}}
                p=>{if let Some(c)=p.$unary(){visit(c);}}
            }
        }
    };
}
impl PhysicalPlan {
    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(
            self,
            Self::EmptyRelation {
                schema: Schema::empty(),
                produce_one_row: false,
            },
        )
    }
    physical_inputs!(unary_input, for_each_child);
    physical_inputs!(unary_input_mut, for_each_child_mut, mut);

    /// Preorder traversal used for stable distributed scan IDs and statistics lineage.
    #[stacksafe::stacksafe]
    pub fn visit<'a>(&'a self, visit: &mut impl FnMut(&'a Self)) {
        visit(self);
        self.for_each_child(|child| child.visit(visit));
    }

    pub fn scan_count(&self) -> usize {
        let mut n = 0;
        self.visit(&mut |node| {
            if matches!(node, Self::Scan { .. }) {
                n += 1
            }
        });
        n
    }

    /// Freeze the input size before executing joins that can replay a build or probe.
    /// For a single source the final pruned range inventory is available when it opens.
    pub fn register_scan_progress(
        &self,
        budget: &goose_vector::ScanByteBudget,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        budget.register_scan_inventory(|| {
            let mut scans = Vec::new();
            self.visit(&mut |node| {
                if let Self::Scan { spec } = node {
                    scans.push(spec);
                }
            });
            let bytes = if scans.len() > 1 {
                scans.iter().try_fold(0u64, |sum, spec| {
                    let source = catalog.get(&spec.table_name)?;
                    let mut projection = spec.projection.clone();
                    if let Some(columns) = &mut projection {
                        let mut names = HashSet::new();
                        for predicate in &spec.filters {
                            predicate.referenced_columns(&mut names);
                        }
                        columns.extend(names.iter().filter_map(|name| spec.schema.index_of(name)));
                        columns.sort_unstable();
                        columns.dedup();
                    }
                    sum.checked_add(
                        source.estimated_scan_input_bytes(projection.as_deref(), &spec.filters)?,
                    )
                })
            } else {
                None
            };
            Some((scans.len(), bytes))
        });
    }

    pub fn base_tables(&self) -> Vec<String> {
        let mut names = Vec::new();
        self.visit(&mut |node| {
            if let Self::Scan { spec } = node {
                names.push(spec.table_name.clone());
            }
        });
        names
    }

    /// Order delivered by each executing stream. A sorted stream may expose no
    /// direct keys (e.g. ORDER BY a+b or a projection dropping its sort key).
    #[stacksafe::stacksafe]
    pub(super) fn delivered_ordering(&self) -> Option<Vec<OrderKey>> {
        match self {
            Self::Sort { input, exprs } | Self::TopN { input, exprs, .. } => {
                Some(OrderKey::prefix(exprs, &input.schema()))
            }
            Self::Project {
                input,
                exprs,
                schema,
            } => {
                let ordered = input.delivered_ordering()?;
                Some(OrderKey::remap(
                    &ordered,
                    goose_ir::properties::projected_slots(exprs, &input.schema(), schema),
                ))
            }
            Self::Filter { input, .. } | Self::Limit { input, .. } => input.delivered_ordering(),
            // Receiving an exchange can interleave sorted producers.
            _ => None,
        }
    }

    pub(crate) fn produces_ordered_rows(&self) -> bool {
        self.delivered_ordering().is_some()
    }

    /// True when this node is a bare unpartitioned, unordered `ROW_NUMBER()` window
    /// that can execute as a streaming step without buffering input.
    pub(crate) fn streams_row_numbers(&self) -> bool {
        matches!(
            self,
            Self::Window {
                window_exprs,
                partition_limit: None,
                ..
            } if matches!(
                window_exprs.as_slice(),
                [w] if w.func == goose_ir::WindowFunc::RowNumber
                    && w.partition_by.is_empty()
                    && w.order_by.is_empty()
                    && w.filter.is_none()
            )
        )
    }

    pub(super) fn ordered_on(&self, keys: &[SortExpr]) -> bool {
        self.delivered_ordering()
            .is_some_and(|order| OrderKey::satisfies(&order, keys, &self.schema()))
    }

    pub(super) fn require_order(self, keys: &[SortExpr]) -> Self {
        if self.ordered_on(keys) {
            self
        } else {
            Self::Sort {
                input: Box::new(self),
                exprs: keys.to_vec(),
            }
        }
    }

    pub fn schema_ref(&self) -> std::borrow::Cow<'_, Schema> {
        use std::borrow::Cow;
        match self {
            PhysicalPlan::WithCtes { body, .. } => body.schema_ref(),
            PhysicalPlan::CteRef { schema, .. } => Cow::Borrowed(schema),
            PhysicalPlan::Unnest { input, fields, .. } => {
                let mut schema = input.schema();
                schema.fields.extend(fields.iter().cloned());
                Cow::Owned(schema)
            }
            PhysicalPlan::Scan { spec } => Cow::Owned(spec.projected_schema()),
            PhysicalPlan::Values { schema, .. }
            | PhysicalPlan::EmptyRelation { schema, .. }
            | PhysicalPlan::Project { schema, .. }
            | PhysicalPlan::HashAgg { schema, .. }
            | PhysicalPlan::HashJoin { schema, .. }
            | PhysicalPlan::AsofJoin { schema, .. }
            | PhysicalPlan::Expand { schema, .. }
            | PhysicalPlan::Window { schema, .. }
            | PhysicalPlan::SetOperation { schema, .. }
            | PhysicalPlan::Union { schema, .. }
            | PhysicalPlan::ExchangeSource { schema, .. } => Cow::Borrowed(schema),
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::Distinct { input, .. }
            | PhysicalPlan::OrderedProducer { input }
            | PhysicalPlan::Exchange { input, .. } => input.schema_ref(),
            PhysicalPlan::Sink { .. } => Cow::Owned(SinkSpec::output_schema()),
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }
}
