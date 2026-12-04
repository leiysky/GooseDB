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
use crate::syntax::catalog::CatalogCommand;
use crate::syntax::catalog::ContextTarget;
use crate::syntax::catalog::OptimizeKind;

fn catalog_ident(i: Grammar<'_>) -> Parsed<'_, String> {
    production(|p| {
        let name = p.ident()?;
        if name.value.is_empty() {
            return Err(p.error("Session identifiers cannot be empty"));
        }
        Ok(if name.quote_style.is_some() {
            name.value
        } else {
            name.value.to_ascii_lowercase()
        })
    })(i)
}

pub(super) fn command(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let dbs = rule! { "SHOW" ~ ("DATABASES" | "CATALOGS") }.map(|_| CatalogCommand::ShowDatabases);
    let schemas =
        rule! { "SHOW" ~ ("SCHEMAS" | "NAMESPACES") ~ (("FROM" | "IN") ~ ^#catalog_ident)? }.map(
            |(_, _, db)| CatalogCommand::ShowSchemas {
                database: db.map(|(_, name)| name),
            },
        );
    let tables =
        rule! { "SHOW" ~ "TABLES" ~ ("FROM" | "IN") ~ ^#catalog_ident ~ ("." ~ ^#catalog_ident)? }
            .map(|(_, _, _, database, ns)| CatalogCommand::ShowTablesFrom {
                database,
                namespace: ns.map(|(_, n)| n),
            });
    let location = production(Grammar::string_literal).map(|s| ContextTarget::Location(s.value));
    let name = rule! { #catalog_ident ~ ("." ~ ^#catalog_ident)? ~ ("." ~ ^#catalog_ident)? }.map(
        |(a, b, c)| {
            ContextTarget::Name(
                std::iter::once(a)
                    .chain(b.map(|(_, v)| v))
                    .chain(c.map(|(_, v)| v))
                    .collect(),
            )
        },
    );
    let options = |i| {
        rule! { &"(" ~ ^#production(Grammar::option_list) }
            .map(|(_, opts)| opts)
            .parse(i)
    };
    let optimize =
        rule! { "OPTIMIZE" ~ ("TABLE" | "DATABASE")? ~ (#location | #name)? ~ #options? }.map(
            |(_, kind, target, options)| CatalogCommand::Optimize {
                kind: match kind {
                    Some(t) if t.word("TABLE") => OptimizeKind::Table,
                    Some(_) => OptimizeKind::Database,
                    None => OptimizeKind::Auto,
                },
                target,
                options: options.unwrap_or_default(),
            },
        );
    rule! { #restricted | #dbs | #schemas | #tables | #optimize }.parse(i)
}

fn restricted(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let secret =
        rule! { ("CREATE" | "DROP") ~ ("OR" ~ "REPLACE"?)? ~ ("TEMP" | "TEMPORARY")? ~ "SECRET" }
            .map(|_| "Declare secrets in a workspace");
    let inspect = rule! { "SHOW" ~ "SECRETS" }.map(|_| "Inspect redacted secrets in the workspace");
    let settings = rule! { "ATTACH" | "DETACH" | "SET" | "USE" }
        .map(|_| "Configure mounts, settings and the current catalog in a workspace");
    let (_, message) = rule! { #secret | #inspect | #settings }.parse(i)?;
    Err(nom::Err::Failure(i.error(message)))
}
