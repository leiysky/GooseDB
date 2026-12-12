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

use super::*;

#[test]
fn validator_keeps_multiline_sql_until_all_statements_are_complete() {
    assert!(is_complete("set note = '{'"));
    assert!(!is_complete("mount a directory '.' { note = '}'"));
    assert!(is_complete("mount a directory '.' { note = '}' }"));
    for input in [
        "",
        " \t",
        ".tables;",
        "\\dt;",
        "quit;",
        "EXIT",
        "help;",
        "clear",
        ";",
        "/* comment */ ;",
        "-- comment\n; -- trailing comment",
        "SELECT 1; -- ;",
        "SELECT ';';",
        "SELECT 1; /* ; */",
        "SELECT 1; -- ;\n",
        "SELECT\n1; SELECT\n2;",
    ] {
        assert!(is_complete(input), "{input:?}");
    }
    for input in [
        "SELECT ';'",
        "SELECT 1; /* ;",
        "SELECT 1 -- ;",
        "-- step 1; details",
        "/* step 1; details */",
        "SELECT 1; SELECT 'open;",
        "SELECT -- ;\n1",
        "SELECT 1; SELECT",
        "SELECT 1; /* closed */\nSELECT 2",
        ".tables\nSELECT",
    ] {
        assert!(!is_complete(input), "{input:?}");
    }
}

fn replacements(helper: &GooseReplHelper<'_>, text: &str) -> Vec<String> {
    helper
        .candidates(text)
        .1
        .into_iter()
        .map(|pair| pair.replacement)
        .collect()
}

#[test]
fn completion_uses_context_case_and_the_live_catalog() {
    let has_table = std::cell::Cell::new(false);
    let helper = GooseReplHelper::new(
        || {
            let mut tables = vec![("Cat.MixedTable".to_owned(), vec!["MixedColumn".to_owned()])];
            if has_table.get() {
                tables.push(("recent".to_owned(), vec!["NewColumn".to_owned()]));
            }
            CatalogSnapshot::new(vec!["Cat".to_owned()], tables)
        },
        false,
    );
    assert_eq!(replacements(&helper, "sel"), ["select"]);
    assert_eq!(replacements(&helper, "SELECT COAL"), ["COALESCE"]);
    assert_eq!(replacements(&helper, "CALL DBG"), ["DBGEN"]);
    assert_eq!(replacements(&helper, "CALL LOAD_S"), ["LOAD_SAMPLE"]);
    assert_eq!(
        replacements(&helper, "SELECT * FROM TPCH_Q"),
        ["TPCH_QUERIES"]
    );
    assert_eq!(replacements(&helper, "select coal"), ["coalesce"]);
    assert_eq!(
        replacements(&helper, "SELECT * FROM Cat.M"),
        ["Cat.MixedTable"]
    );
    assert_eq!(
        replacements(&helper, "SELECT Cat.MixedTable.mi"),
        ["Cat.MixedTable.MixedColumn"]
    );
    assert_eq!(
        replacements(&helper, "SELECT mixedtable.mi"),
        ["mixedtable.MixedColumn"]
    );
    assert_eq!(replacements(&helper, "SELECT MixedC"), ["MixedColumn"]);
    assert_eq!(replacements(&helper, "\\d Cat"), ["Cat.MixedTable"]);
    assert_eq!(replacements(&helper, "SELECT * FROM Mix"), ["MixedTable"]);
    assert_eq!(replacements(&helper, ".format ma"), ["markdown"]);
    assert_eq!(replacements(&helper, ".timer o"), ["on", "off"]);
    assert_eq!(replacements(&helper, ".history cl"), ["clear"]);
    assert!(replacements(&helper, "SELECT * FROM rece").is_empty());
    has_table.set(true);
    assert_eq!(replacements(&helper, "SELECT * FROM rece"), ["recent"]);
}

#[test]
fn remote_completion_includes_catalog_only_tables() {
    let view = serde_json::json!({"tables": [], "catalogs": {"sample": ["sample.tpch.lineitem"]}});
    let helper = GooseReplHelper::new(|| CatalogSnapshot::remote(&view), false);
    for prefix in ["SELECT * FROM lin", "SELECT * FROM sample.tpch.lin"] {
        assert_eq!(replacements(&helper, prefix), ["sample.tpch.lineitem"]);
    }
}

#[test]
fn local_completion_supplies_the_catalog_when_matching_a_table_leaf() {
    let db = goose_dataframe::Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    session.apply_workspace_dsl("use sample").unwrap();
    let snapshot = CatalogSnapshot::local(&session);
    let helper = GooseReplHelper::new(|| snapshot.clone(), false);
    assert_eq!(
        replacements(&helper, "select * from nat"),
        ["sample.tpch.nation"]
    );
}

#[test]
fn qualified_completion_preserves_the_short_qualifier_across_catalogs() {
    let helper = GooseReplHelper::new(
        || {
            CatalogSnapshot::new(
                vec!["cat1".into(), "cat2".into()],
                [
                    ("cat1.orders".into(), vec!["id".into(), "price".into()]),
                    ("cat2.orders".into(), vec!["id".into(), "quantity".into()]),
                ],
            )
        },
        false,
    );
    assert_eq!(
        replacements(&helper, "SELECT orders."),
        ["orders.id", "orders.price", "orders.quantity"]
    );
}

#[test]
fn first_sql_word_skips_leading_comments() {
    assert_eq!(
        first_sql_word("  -- migration\n /* outer /* inner */ */ CREATE TABLE t AS SELECT 1"),
        Some("CREATE")
    );
    assert_eq!(first_sql_word("/* incomplete CREATE"), None);
    assert_eq!(first_sql_word("'CREATE'"), None);
}

#[test]
fn completion_expands_home_for_sql_strings_and_meta_paths() {
    let home = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(home.join("folder")).unwrap();
    std::fs::write(home.join("file.sql"), "SELECT 1;").unwrap();
    let global = goose_ir::GlobalContext::isolated()
        .home_dir(home.clone())
        .build();
    let _context = global.enter();
    let helper = GooseReplHelper::new(CatalogSnapshot::default, false);
    let sql = "SELECT * FROM READ_CSV('~/fi";
    let (start, candidates) = helper.candidates(sql);
    assert_eq!(&sql[start..], "~/fi");
    assert_eq!(candidates[0].replacement, "~/file.sql");
    assert_eq!(replacements(&helper, "\\i ~/fol"), ["~/folder/"]);
    std::fs::create_dir(home.join("it's here")).unwrap();
    std::fs::write(home.join("it's here/test.sql"), "SELECT 2;").unwrap();
    assert_eq!(
        replacements(&helper, ".read '~/it''s here/te"),
        ["~/it''s here/test.sql"]
    );
    assert_eq!(replacements(&helper, ".output stdo"), ["stdout"]);
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn highlighting_respects_unicode_identifiers_and_disabled_color() {
    let sql = "SELECT (表达select + 1), '🐕' -- comment";
    let cursor = sql.find('(').unwrap();
    let plain = GooseReplHelper::new(CatalogSnapshot::default, false);
    assert_eq!(plain.highlight(sql, cursor), sql);
    let color = GooseReplHelper::new(CatalogSnapshot::default, true);
    let painted = color.highlight(sql, cursor);
    assert!(painted.contains("\x1b[36mSELECT\x1b[0m"));
    assert!(painted.contains("\x1b[1;34m(\x1b[0m表达select"));
    assert!(painted.contains("\x1b[33m1\x1b[0m"));
    assert!(painted.contains("\x1b[32m'🐕'\x1b[0m"));
    assert!(painted.contains("\x1b[2m-- comment\x1b[0m"));
}
