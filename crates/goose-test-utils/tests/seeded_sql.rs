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

//! Seeded differential and three-valued partition tests for SQL results.
use std::fmt::Debug;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::sql_fixture::SqlFixture;

struct Case {
    seed: u64,
    sql: String,
}

impl Case {
    fn checked<T, E: Debug>(&self, result: Result<T, E>) -> T {
        result.unwrap_or_else(|error| panic!("seed {}: {error:?}\n{}", self.seed, self.sql))
    }

    fn compare(&self, ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
        let query = self.checked(ctx.fixture_query(&self.sql));
        let mut expected = self.checked(eval_oracle(query.logical_plan(), ctx));
        let schema = Arc::new(query.schema());
        let batches = self.checked(query.collect());
        let mut actual = self.checked(concat_batches_to_rows(schema, &batches));
        // Sorting typed rows preserves duplicate counts; generated queries have no ORDER BY.
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected, "seed {}\n{}", self.seed, self.sql);
        actual
    }
}

fn number(rng: &mut SplitMixRng) -> String {
    match rng.gen_range(0, 11) {
        0..=2 => "CAST(NULL AS BIGINT)".into(),
        n => (n as i64 - 6).to_string(),
    }
}

fn relation(rng: &mut SplitMixRng, alias: &str) -> String {
    let size = rng.gen_range(1, 13);
    let mut rows = Vec::new();
    for _ in 0..size {
        let key = number(rng);
        let value = number(rng);
        rows.push(format!("({key},{value})"));
    }
    if rng.gen_range(0, 2) == 0 {
        rows.push(rows[0].clone());
    }
    format!("(VALUES {}) {alias}(k,v)", rows.join(","))
}

fn predicate(rng: &mut SplitMixRng, depth: usize) -> String {
    if depth > 0 {
        match rng.gen_range(0, 5) {
            op @ (0 | 1) => {
                let left = predicate(rng, depth - 1);
                let right = predicate(rng, depth - 1);
                let op = if op == 0 { "AND" } else { "OR" };
                return format!("({left} {op} {right})");
            }
            2 => return format!("NOT ({})", predicate(rng, depth - 1)),
            _ => {}
        }
    }
    let limit = number(rng);
    match rng.gen_range(0, 6) {
        0 => format!("a.k = {limit}"),
        1 => format!("(a.v + a.k) < {limit}"),
        2 => format!("a.k IN (a.v, {limit})"),
        3 => format!("COALESCE(a.v, {limit}) >= a.k"),
        4 => format!("a.v IS DISTINCT FROM {limit}"),
        _ => "a.k IS NULL".into(),
    }
}

fn run_seeds(start: u64, count: u64) {
    let contexts = [1, 4].map(|drivers| {
        SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(3),
        )
    });
    for offset in 0..count {
        let seed = start.wrapping_add(offset);
        let mut rng = SplitMixRng::new(seed);
        let a = relation(&mut rng, "a");
        let b = relation(&mut rng, "b");
        let condition = predicate(&mut rng, 3);
        let join = if rng.gen_range(0, 2) == 0 {
            "LEFT"
        } else {
            "INNER"
        };
        let key = if rng.gen_range(0, 2) == 0 {
            "="
        } else {
            "IS NOT DISTINCT FROM"
        };
        let source = format!("FROM {a} {join} JOIN {b} ON a.k {key} b.k");
        let select = format!("SELECT a.k,a.v,b.v {source}");
        let unfiltered = Case {
            seed,
            sql: select.clone(),
        };
        let partitions = Case { seed, sql: format!(
            "{select} WHERE {condition} UNION ALL {select} WHERE NOT ({condition}) UNION ALL {select} WHERE ({condition}) IS NULL"
        ) };
        let grouped = Case {
            seed,
            sql: format!(
                "SELECT a.k,COUNT(*),COUNT(b.v),SUM(b.v) {source} WHERE {condition} GROUP BY a.k"
            ),
        };
        for ctx in &contexts {
            let baseline = unfiltered.compare(ctx);
            let combined = partitions.compare(ctx);
            assert_eq!(baseline, combined, "seed {seed}\n{}", partitions.sql);
            grouped.compare(ctx);
        }
    }
}

fn setting(key: &str, default: u64) -> u64 {
    GlobalContext::global().env_var(key).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer"))
    })
}

#[test]
fn seeded_sql_correctness() {
    let count = setting("GOOSE_SQL_TEST_CASES", 12);
    assert!(count > 0, "GOOSE_SQL_TEST_CASES must be positive");
    run_seeds(setting("GOOSE_SQL_TEST_SEED", 0), count);
}
