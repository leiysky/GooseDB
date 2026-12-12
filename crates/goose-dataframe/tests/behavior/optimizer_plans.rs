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

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use goose_dataframe::SessionContext;
use goose_dataframe::SqlOutput;

use crate::sql_fixture::SqlFixture;

#[test]
fn sql_optimizer_plans() {
    let ctx = SessionContext::new();
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/optimizer");
    let mut queries = BTreeSet::new();
    let mut snapshots = BTreeSet::new();
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let files = match path.extension().and_then(|s| s.to_str()) {
            Some("sql") => &mut queries,
            Some("snap") => &mut snapshots,
            _ => continue,
        };
        files.insert(path.file_stem().unwrap().to_str().unwrap().to_owned());
    }
    assert!(
        !queries.is_empty(),
        "no optimizer SQL fixtures in {}",
        dir.display()
    );
    assert_eq!(
        queries, snapshots,
        "each optimizer .sql must have one matching .snap"
    );
    for name in queries {
        let sql = fs::read_to_string(dir.join(format!("{name}.sql"))).unwrap();
        let SqlOutput::Explain(tree) = ctx.fixture_output(&format!("EXPLAIN {sql}")).unwrap()
        else {
            panic!("expected a plan for {name}")
        };
        insta::with_settings!({ snapshot_path => "../../../../tests/optimizer", prepend_module_to_snapshot => false, omit_expression => true }, {
            insta::assert_snapshot!(name, tree);
        });
    }
}

#[test]
fn explain_analyze_tree() {
    let sql = include_str!("../../../../tests/optimizer/analyze/values.sql");
    let SqlOutput::Explain(tree) = SessionContext::new().fixture_output(sql).unwrap() else {
        panic!("expected an execution tree")
    };
    let lines = tree
        .lines()
        .map(|line| {
            for label in ["elapsed ", "operator wall "] {
                if let Some((prefix, tail)) = line.split_once(label) {
                    let (time, rest) = tail.split_once(" ms").unwrap();
                    assert!(time.parse::<f64>().unwrap() >= 0.0);
                    return format!("{prefix}{label}<time> ms{rest}");
                }
            }
            line.to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n");
    insta::with_settings!({ snapshot_path => "../../../../tests/optimizer/analyze", prepend_module_to_snapshot => false, omit_expression => true }, {
        insta::assert_snapshot!("values", lines);
    });
}

#[test]
fn explain_reuses_cte_labels_across_definitions_and_references() {
    let ctx = SessionContext::new();
    let sql = "EXPLAIN VERBOSE WITH a(k) AS MATERIALIZED (VALUES (1), (2)),
        b(k) AS MATERIALIZED (SELECT k FROM a WHERE EXISTS (SELECT k FROM a))
        SELECT k FROM a UNION ALL SELECT k FROM b";
    let render = || {
        let SqlOutput::Explain(tree) = ctx.fixture_output(sql).unwrap() else {
            panic!("expected EXPLAIN output");
        };
        tree
    };
    let first = render();
    assert_eq!(first, render());
    for label in [
        "CTE 1:",
        "CTE 2:",
        "CteRef 1",
        "CteRef 2",
        "SharedCteExec 1:",
        "SharedCteExec 2:",
        "CteRefExec 1",
        "CteRefExec 2",
    ] {
        assert!(first.contains(label), "{label} missing from {first}");
    }
}
