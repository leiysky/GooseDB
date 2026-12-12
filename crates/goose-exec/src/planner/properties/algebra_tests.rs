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

use proptest::prelude::*;

use super::*;
use crate::testing::layout_gen::Layout;
use crate::testing::layout_gen::arb_case;
use crate::testing::layout_gen::columns;
use crate::testing::layout_gen::config;

#[test]
fn layout_property_moving_per_worker_distinct_rows_can_reintroduce_duplicates() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
    let scan = P::Scan {
        spec: TableScanSpec::new("input", schema.clone()),
    };
    let scatter = Partitioning::RoundRobin(3);
    let mut goal = Required::partition(scatter.clone(), 3, false);
    goal.distinct = true;
    for partial in [false, true] {
        let local = P::Distinct {
            input: Box::new(scan.clone()),
            partial,
        };
        let moved = exchange(local, scatter.clone());
        assert!(!rows_already_distinct(&moved, 3, false));
        let first = goal.enforce(moved);
        assert!(rows_already_distinct(&first, 3, false));
        assert_eq!(
            goal.enforce(first.clone()).display_tree(),
            first.display_tree()
        );
    }
    let global = Required::distinct(&schema, 3).enforce(scan);
    let replicas = exchange(global, Partitioning::Broadcast);
    assert!(!rows_already_distinct(&replicas, 3, false));
    assert!(rows_already_distinct(&replicas, 3, true));
    assert!(!rows_already_distinct(
        &exchange(replicas, scatter),
        3,
        false
    ));
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn layout_property_enforcing_partition_and_order_twice_is_idempotent(
        case in arb_case(), subset in any::<bool>(), order in any::<bool>(), distinct in any::<bool>(), request in 0..4usize
    ) {
        let input = P::Scan { spec: TableScanSpec::new("input", case.schema.clone()) };
        let input = match case.inputs[0].partition(&case.schema,case.workers) {
            Some(part) => exchange(input, part),
            None => input,
        };
        let keys = columns(&case.schema,&case.keys);
        let part = match request {
            0 => Partitioning::Single,
            1 => Partitioning::RoundRobin(case.workers),
            2 => Partitioning::Broadcast,
            _ if keys.is_empty() => Partitioning::Single,
            _ => Partitioning::Hash(keys,case.workers),
        };
        let mut demand = Required::partition(part,case.workers,subset);
        demand.distinct = distinct;
        if order {
            demand.order = vec![SortExpr::new(col(&case.schema.field(0).name), true, false)];
        }
        let once = demand.enforce(input);
        let twice = demand.enforce(once.clone());
        prop_assert_eq!(once.display_tree(),twice.display_tree());
    }

    #[test]
    fn layout_property_hash_subset_is_stronger_for_colocation_only(case in arb_case()) {
        let schema = &case.schema;
        let mut required = case.keys.clone();
        if required.is_empty() { required.push(0); }
        let width = required.len();
        let part = Partitioning::Hash(columns(schema,&required),case.workers);
        for keep in 1..=width {
            let stronger = Distribution::from_partition(
                &Partitioning::Hash(columns(schema,&required[width-keep..]),case.workers),schema);
            prop_assert!(stronger.colocates(schema,&part,true));
            prop_assert_eq!(stronger.satisfies(schema,&part,false),keep==width);
        }
        let unknown = Distribution::Any;
        prop_assert!(!unknown.satisfies(schema,&part,true));
        let single = Distribution::Single;
        prop_assert!(single.colocates(schema,&part,true));
        prop_assert_eq!(single.satisfies(schema,&part,false),case.workers==1);
        prop_assert!(!Distribution::Broadcast.colocates(schema,&part,true));
    }

    #[test]
    fn layout_property_project_alias_and_partial_keep_only_visible_hash_keys(case in arb_case()) {
        let schema = case.schema;
        let keys = if case.keys.is_empty() {vec![0]} else {case.keys};
        let layout = Layout::Hash(keys.clone());
        let part = layout.partition(&schema,case.workers).unwrap();
        let base = exchange(P::Values{schema:schema.clone(),rows:vec![]},part.clone());
        let filtered = P::Filter{input:Box::new(base),predicate:goose_ir::lit(true)};
        prop_assert!(delivered_distribution(&filtered).satisfies(&schema,&part,false));
        let projected_schema = Schema::new(schema.fields.iter().rev().enumerate()
            .map(|(i,f)|Field::new(format!("p{i}"),f.data_type.clone(),f.nullable)).collect());
        let project = P::Project{exprs:schema.fields.iter().rev().enumerate()
            .map(|(i,f)|col(&f.name).alias(format!("p{i}"))).collect(),input:Box::new(filtered),schema:projected_schema.clone()};
        let indices:Vec<_>=keys.iter().map(|k|schema.len()-1-k).collect();
        let exprs = columns(&projected_schema,&indices);
        prop_assert!(delivered_distribution(&project).satisfies(&projected_schema,
            &Partitioning::Hash(exprs.clone(),case.workers),false));
        // A streaming Partial may flush a group more than once, but each group
        // still stays on the same worker if its grouping retains every hash key.
        for count in 0..=exprs.len() {
            let out=Schema::new(indices[..count].iter().map(|&i|projected_schema.field(i).clone()).collect());
            let partial=P::HashAgg{input:Box::new(project.clone()),mode:HashAggMode::Partial,
                default_key_positions:vec![],default_groups:vec![],group_exprs:exprs[..count].to_vec(),
                aggr_exprs:vec![],schema:out.clone()};
            let actual=delivered_distribution(&partial);
            if count==exprs.len() {
                prop_assert!(actual.satisfies(&out,&Partitioning::Hash(exprs.clone(),case.workers),false));
            } else {
                prop_assert_eq!(actual,Distribution::Any);
            }
        }
    }
}
