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

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::next_column_id;

use crate::error::SqlError;
use crate::syntax::ast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IdentRef<'a> {
    pub(super) value: &'a str,
    pub(super) quoted: bool,
}

impl<'a> IdentRef<'a> {
    pub(super) fn matches(self, stored: &str) -> bool {
        if self.quoted {
            self.value == stored
        } else {
            self.value.eq_ignore_ascii_case(stored)
        }
    }
}

impl<'a> From<&'a ast::Ident> for IdentRef<'a> {
    fn from(ident: &'a ast::Ident) -> Self {
        Self {
            value: &ident.value,
            quoted: ident.quote_style.is_some(),
        }
    }
}

pub(super) fn ident_parts(name: &ast::ObjectName) -> Vec<IdentRef<'_>> {
    name.0.iter().map(IdentRef::from).collect()
}

pub(super) fn fold_unquoted_parts(name: &ast::ObjectName) -> String {
    ident_parts(name)
        .into_iter()
        .map(|part| {
            if part.quoted {
                part.value.to_owned()
            } else {
                part.value.to_ascii_lowercase()
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

#[derive(Debug, Clone)]
pub(super) struct ScopeCol {
    pub(super) id: ColumnId,
    pub(super) qualified_only: bool,
    pub(super) hidden: bool,
    pub(super) qualifier_parts: Vec<String>,
    pub(super) qualifier_suffixes: bool,
    pub(super) orig_name: String,
    pub(super) ir_name: String,
    pub(super) data_type: DataType,
    pub(super) nullable: bool,
}

impl ScopeCol {
    pub(super) fn matches_qualifier(&self, qualifier: &[IdentRef<'_>]) -> bool {
        let stored = &self.qualifier_parts;
        qualifier.len() <= stored.len()
            && (qualifier.len() == stored.len() || self.qualifier_suffixes)
            && qualifier
                .iter()
                .rev()
                .zip(stored.iter().rev())
                .all(|(supplied, stored)| supplied.matches(stored))
    }

    pub(super) fn qualifier(&self) -> Option<String> {
        (!self.qualifier_parts.is_empty()).then(|| self.qualifier_parts.join("."))
    }
}

#[derive(Debug)]
pub(super) enum ResolveError {
    NotFound(String),
    Ambiguous(String),
}

impl ResolveError {
    pub(super) fn into_sql_error(self) -> SqlError {
        match self {
            Self::NotFound(m) => SqlError::invalid_sql(m),
            Self::Ambiguous(m) => SqlError::ambiguous_column(m),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct BindScope {
    pub(super) cols: Vec<ScopeCol>,
}

impl BindScope {
    pub(super) fn from_schema(qualifier: Option<String>, schema: &Schema) -> Self {
        Self::from_scan_schema(qualifier, schema, schema.len())
    }

    pub(super) fn from_scan_schema(
        qualifier: Option<String>,
        schema: &Schema,
        visible_len: usize,
    ) -> Self {
        let qualifier_parts: Vec<_> = qualifier.into_iter().collect();
        let cols = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| ScopeCol {
                id: f.column_id(),
                qualified_only: false,
                hidden: i >= visible_len,
                qualifier_parts: qualifier_parts.clone(),
                qualifier_suffixes: false,
                orig_name: f.name.clone(),
                ir_name: f.name.clone(),
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            })
            .collect();
        Self { cols }
    }

    pub(super) fn resolve(
        &self,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
    ) -> Result<ScopeCol, ResolveError> {
        let matches: Vec<&ScopeCol> = self
            .cols
            .iter()
            .filter(|c| {
                let name_ok = name.matches(&c.orig_name);
                match qualifier {
                    Some(q) => name_ok && c.matches_qualifier(q),
                    None => name_ok && !c.qualified_only,
                }
            })
            .collect();

        if matches.is_empty() {
            let full = match qualifier {
                Some(q) => format!(
                    "{}.{}",
                    q.iter()
                        .map(|part| part.value)
                        .collect::<Vec<_>>()
                        .join("."),
                    name.value
                ),
                None => name.value.to_owned(),
            };
            let visible = self.cols.iter().filter(|c| !c.hidden).collect::<Vec<_>>();
            let label = |col: &ScopeCol| match col.qualifier().as_deref() {
                Some(q) if q.contains('/') || q.len() > 48 => {
                    let duplicates = visible
                        .iter()
                        .filter(|c| c.orig_name.eq_ignore_ascii_case(&col.orig_name))
                        .count();
                    if duplicates == 1 {
                        col.orig_name.clone()
                    } else {
                        let clean = q.split(['?', '#']).next().unwrap_or(q);
                        let last = clean.rsplit('/').next().unwrap_or(clean);
                        format!("{last}.{}", col.orig_name)
                    }
                }
                Some(q) => format!("{q}.{}", col.orig_name),
                None => col.orig_name.clone(),
            };
            let avail = visible.iter().map(|c| label(c)).collect::<Vec<_>>();
            let best = visible
                .iter()
                .filter(|c| qualifier.is_none_or(|q| c.matches_qualifier(q)))
                .filter_map(|c| {
                    name_distance(name.value, &c.orig_name).map(|score| (score, label(c)))
                })
                .min();
            let hint =
                best.map_or_else(String::new, |(_, name)| format!(". Did you mean '{name}'?"));
            return Err(ResolveError::NotFound(format!(
                "Column '{full}' not found in scope [{}]{hint}",
                avail.join(", ")
            )));
        }
        if matches.len() > 1 {
            return Err(ResolveError::Ambiguous(format!(
                "Ambiguous column reference '{}'",
                name.value
            )));
        }
        Ok(matches[0].clone())
    }

    pub(super) fn schema(&self) -> Schema {
        Schema::new(
            self.cols
                .iter()
                .map(|c| {
                    Field::new(c.ir_name.clone(), c.data_type.clone(), c.nullable).with_id(c.id)
                })
                .collect(),
        )
    }
}

pub(super) fn suggest_name<'a>(
    target: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    candidates
        .into_iter()
        .filter_map(|candidate| {
            if target == candidate || candidate.contains(['/', '\\', ':']) {
                return None;
            }
            if let Some(score) = name_distance(target, candidate) {
                return Some((false, score, candidate));
            }
            let suffix = if target.contains('.') {
                candidate.split_once('.')?.1
            } else {
                candidate.rsplit_once('.')?.1
            };
            let score = if target.eq_ignore_ascii_case(suffix) {
                0
            } else {
                name_distance(target, suffix)?
            };
            Some((true, score, candidate))
        })
        .min()
        .map(|(_, _, candidate)| candidate)
}

pub(super) fn name_distance(left: &str, right: &str) -> Option<usize> {
    // Column suggestions are an error-path aid. Limit work for unusually long identifiers.
    if left.len() > 128 || right.len() > 128 {
        return None;
    }
    let left = left
        .chars()
        .flat_map(char::to_lowercase)
        .collect::<Vec<_>>();
    let right = right
        .chars()
        .flat_map(char::to_lowercase)
        .collect::<Vec<_>>();
    let limit = if left.len() < 5 { 1 } else { 2 };
    if left.len().abs_diff(right.len()) > limit {
        return None;
    }
    let mut older = vec![0; right.len() + 1];
    let mut prior = (0..=right.len()).collect::<Vec<_>>();
    let mut row = vec![0; right.len() + 1];
    for (i, &a) in left.iter().enumerate() {
        row[0] = i + 1;
        for (j, &b) in right.iter().enumerate() {
            let mut cost = (prior[j] + usize::from(a != b))
                .min(prior[j + 1] + 1)
                .min(row[j] + 1);
            if i > 0 && j > 0 && a == right[j - 1] && left[i - 1] == b {
                cost = cost.min(older[j - 1] + 1);
            }
            row[j + 1] = cost;
        }
        std::mem::swap(&mut older, &mut prior);
        std::mem::swap(&mut prior, &mut row);
    }
    let score = prior[right.len()];
    (score > 0 && score <= limit).then_some(score)
}

/// Stamps unique [`ColumnId`]s onto a projection's output fields, preserving input IDs on
/// non-duplicated bare column pass-throughs so identity projections remain recognizable.
pub(super) fn assign_project_ids(exprs: &[Expr], fields: &mut [Field]) {
    let mut seen = HashSet::new();
    for (expr, field) in exprs.iter().zip(fields.iter_mut()) {
        if let Expr::Column { id, .. } = expr
            && id.is_bound()
            && seen.insert(*id)
        {
            field.id = Some(*id);
            continue;
        }
        let fresh = next_column_id();
        seen.insert(fresh);
        field.id = Some(fresh);
    }
}

pub(super) fn build_output_scope(
    out_schema: &Schema,
    out_exprs: &[Expr],
    from_scope: &BindScope,
) -> BindScope {
    let mut cols = Vec::with_capacity(out_schema.len());
    for (idx, field) in out_schema.fields.iter().enumerate() {
        let mut qualifier_parts = Vec::new();
        let mut qualifier_suffixes = false;
        if let Some(Expr::Column { id, name, .. }) = out_exprs.get(idx) {
            let src = if id.is_bound() {
                from_scope.cols.iter().find(|c| c.id == *id)
            } else {
                from_scope.cols.iter().find(|c| c.ir_name == *name)
            };
            if let Some(src) = src {
                qualifier_parts = src.qualifier_parts.clone();
                qualifier_suffixes = src.qualifier_suffixes;
            }
        }
        cols.push(ScopeCol {
            id: field.column_id(),
            qualified_only: false,
            hidden: false,
            qualifier_parts,
            qualifier_suffixes,
            orig_name: field.name.clone(),
            ir_name: field.name.clone(),
            data_type: field.data_type.clone(),
            nullable: field.nullable,
        });
    }
    BindScope { cols }
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;
    use goose_ir::col_with_id;
    use goose_ir::lit;

    use super::*;

    fn unquoted(value: &str) -> IdentRef<'_> {
        IdentRef {
            value,
            quoted: false,
        }
    }

    fn quoted(value: &str) -> IdentRef<'_> {
        IdentRef {
            value,
            quoted: true,
        }
    }

    fn table_scope(qualifier: &str, fields: &[(&str, DataType)]) -> BindScope {
        let schema = Schema::new(
            fields
                .iter()
                .map(|(name, data_type)| {
                    Field::new(*name, data_type.clone(), true).with_id(next_column_id())
                })
                .collect(),
        );
        BindScope::from_schema(Some(qualifier.to_owned()), &schema)
    }

    /// `t(a, b)` joined with `u(a, c)`.
    fn joined_scope() -> BindScope {
        let mut scope = table_scope("t", &[("a", DataType::Int64), ("b", DataType::Utf8)]);
        let right = table_scope("u", &[("a", DataType::Int32), ("c", DataType::Float64)]);
        scope.cols.extend(right.cols);
        scope
    }

    #[test]
    fn identifiers_fold_case_only_when_unquoted() {
        assert!(unquoted("Total").matches("total"));
        assert!(unquoted("total").matches("TOTAL"));
        assert!(quoted("Total").matches("Total"));
        assert!(!quoted("Total").matches("total"));

        let name = ast::ObjectName(vec![
            ast::Ident::new("Sales"),
            ast::Ident::with_quote('"', "MixedCase"),
            ast::Ident::new("TBL"),
        ]);
        assert_eq!(fold_unquoted_parts(&name), "sales.MixedCase.tbl");
        let parts = ident_parts(&name);
        assert_eq!(
            parts
                .iter()
                .map(|p| (p.value, p.quoted))
                .collect::<Vec<_>>(),
            [("Sales", false), ("MixedCase", true), ("TBL", false)]
        );
    }

    #[test]
    fn resolve_distinguishes_ambiguous_qualified_and_unique_names() {
        let scope = joined_scope();
        let error = scope.resolve(None, unquoted("A")).unwrap_err();
        assert!(matches!(&error, ResolveError::Ambiguous(m) if m.contains("'A'")));
        assert_eq!(error.into_sql_error().code, ErrorCode::AmbiguousColumn);

        let right = scope
            .resolve(Some(&[unquoted("U")]), unquoted("a"))
            .unwrap();
        assert_eq!(right.qualifier().as_deref(), Some("u"));
        assert_eq!(right.data_type, DataType::Int32);
        let unique = scope.resolve(None, unquoted("C")).unwrap();
        assert_eq!(unique.qualifier().as_deref(), Some("u"));
        assert_eq!(unique.orig_name, "c");

        // A quoted qualifier keeps its case.
        let error = scope
            .resolve(Some(&[quoted("U")]), unquoted("a"))
            .unwrap_err();
        assert!(matches!(error, ResolveError::NotFound(_)));
        // A qualified-only column needs its qualifier, so the bare name becomes unique.
        let mut scope = joined_scope();
        scope.cols[0].qualified_only = true;
        assert_eq!(
            scope.resolve(None, unquoted("a")).unwrap().qualifier(),
            Some("u".to_owned())
        );
        assert_eq!(
            scope
                .resolve(Some(&[unquoted("t")]), unquoted("a"))
                .unwrap()
                .data_type,
            DataType::Int64
        );
    }

    #[test]
    fn missing_columns_list_visible_names_and_suggest_close_matches() {
        let scope = joined_scope();
        let error = scope.resolve(None, unquoted("bb")).unwrap_err();
        let ResolveError::NotFound(message) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(
            message,
            "Column 'bb' not found in scope [t.a, t.b, u.a, u.c]. Did you mean 't.b'?"
        );
        assert_eq!(error.into_sql_error().code, ErrorCode::InvalidSql);

        // Suggestions only consider columns under the supplied qualifier.
        let ResolveError::NotFound(message) = scope
            .resolve(Some(&[unquoted("u")]), unquoted("bb"))
            .unwrap_err()
        else {
            panic!("expected a missing column");
        };
        assert!(message.starts_with("Column 'u.bb' not found"), "{message}");
        assert!(!message.contains("Did you mean"), "{message}");

        // Hidden scan columns resolve but are not advertised.
        let schema = Schema::new(vec![
            Field::new("shown", DataType::Int64, false),
            Field::new("secret", DataType::Int64, false),
        ]);
        let scope = BindScope::from_scan_schema(None, &schema, 1);
        assert!(scope.resolve(None, unquoted("secret")).unwrap().hidden);
        let ResolveError::NotFound(message) = scope.resolve(None, unquoted("nope")).unwrap_err()
        else {
            panic!("expected a missing column");
        };
        assert_eq!(message, "Column 'nope' not found in scope [shown]");
    }

    #[test]
    fn qualifier_suffixes_match_trailing_parts_only_when_enabled() {
        let mut scope = table_scope("tbl", &[("x", DataType::Int64)]);
        scope.cols[0].qualifier_parts = vec!["cat".into(), "sch".into(), "tbl".into()];
        let full = [unquoted("cat"), unquoted("sch"), unquoted("tbl")];
        assert!(scope.resolve(Some(&full), unquoted("x")).is_ok());
        assert!(scope.resolve(Some(&full[2..]), unquoted("x")).is_err());

        scope.cols[0].qualifier_suffixes = true;
        assert!(scope.resolve(Some(&full[2..]), unquoted("x")).is_ok());
        assert!(scope.resolve(Some(&full[1..]), unquoted("X")).is_ok());
        assert!(
            scope
                .resolve(Some(&[unquoted("other"), unquoted("tbl")]), unquoted("x"))
                .is_err()
        );
        // A longer qualifier than the stored one never matches.
        let longer = [
            unquoted("db"),
            unquoted("cat"),
            unquoted("sch"),
            unquoted("tbl"),
        ];
        assert!(scope.resolve(Some(&longer), unquoted("x")).is_err());
        assert_eq!(scope.cols[0].qualifier().as_deref(), Some("cat.sch.tbl"));
    }

    #[test]
    fn name_distance_allows_one_edit_for_short_names_and_two_otherwise() {
        assert_eq!(name_distance("abc", "abe"), Some(1));
        assert_eq!(name_distance("abc", "ab"), Some(1));
        // Identical names, ignoring case, are not suggestions.
        assert_eq!(name_distance("Price", "PRICE"), None);
        assert_eq!(name_distance("abc", "axy"), None);
        // An adjacent transposition costs one edit.
        assert_eq!(name_distance("vwxyz", "vwyxz"), Some(1));
        assert_eq!(name_distance("vwxyzab", "vxyzb"), Some(2));
        assert_eq!(name_distance("vwxyzab", "vwab"), None);
        let long = "a".repeat(129);
        assert_eq!(name_distance(&long, &long[1..]), None);
    }

    #[test]
    fn suggest_name_prefers_direct_matches_over_qualified_suffixes() {
        assert_eq!(
            suggest_name("kvstor", ["kvstore", "orders"]),
            Some("kvstore")
        );
        assert_eq!(suggest_name("orders", ["orders"]), None);
        assert_eq!(
            suggest_name("data", ["s3://data", "dat/a", "C:\\data"]),
            None
        );
        assert_eq!(suggest_name("Orders", ["db.orders"]), Some("db.orders"));
        assert_eq!(suggest_name("vwyxz", ["sales.vwxyz"]), Some("sales.vwxyz"));
        assert_eq!(suggest_name("vwyxz", ["sales.vwxyz", "vwxz"]), Some("vwxz"));
        assert_eq!(suggest_name("zzz", ["sales.orders"]), None);
    }

    #[test]
    fn project_ids_reuse_bound_inputs_once_and_stamp_fresh_ids_otherwise() {
        let input = next_column_id();
        let exprs = [
            col_with_id(input, None, "a", DataType::Int64),
            col_with_id(input, None, "a", DataType::Int64),
            lit(1i64),
            goose_ir::col("unbound"),
        ];
        let mut fields: Vec<_> = (0..exprs.len())
            .map(|i| Field::new(format!("f{i}"), DataType::Int64, false))
            .collect();
        assign_project_ids(&exprs, &mut fields);
        let ids: Vec<ColumnId> = fields.iter().map(Field::column_id).collect();
        assert_eq!(ids[0], input);
        assert!(ids.iter().all(|id| id.is_bound()));
        let unique: HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "{ids:?}");
    }

    #[test]
    fn output_scope_keeps_qualifiers_of_passthrough_columns() {
        let from = joined_scope();
        let t_b = &from.cols[1];
        let exprs = vec![
            col_with_id(t_b.id, None, "b", DataType::Utf8),
            goose_ir::col("c"),
            lit(1i64).alias("one"),
        ];
        let out_schema = Schema::new(vec![
            Field::new("b", DataType::Utf8, true).with_id(next_column_id()),
            Field::new("c", DataType::Float64, false).with_id(next_column_id()),
            Field::new("one", DataType::Int64, false).with_id(next_column_id()),
        ]);
        let scope = build_output_scope(&out_schema, &exprs, &from);
        assert_eq!(scope.cols[0].qualifier().as_deref(), Some("t"));
        assert_eq!(scope.cols[1].qualifier().as_deref(), Some("u"));
        assert_eq!(scope.cols[2].qualifier(), None);
        assert!(!scope.cols[1].nullable);
        assert_eq!(scope.cols[0].id, out_schema.field(0).column_id());
        assert_ne!(scope.cols[0].id, t_b.id);
        assert_eq!(scope.schema().field(2).name, "one");
    }
}
