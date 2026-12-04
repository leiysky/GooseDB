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

const ROW_WRITE: &str = "Row-level DELETE, UPDATE and MERGE are not supported; rewrite partitions or tables with INSERT OVERWRITE or CREATE OR REPLACE TABLE";
const TRANSACTION: &str =
    "Multi-statement transactions are not supported; each statement commits atomically";

pub(super) fn statement(i: Grammar<'_>) -> Parsed<'_, Statement> {
    if i.at("EXPLAIN") {
        return explain(i);
    }
    statement_body(i)
}

fn explain(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (mut rest, _) = rule! { "EXPLAIN" }.parse(i)?;
    let mut options = ExplainOptions::default();
    while rest.at("ANALYZE") || rest.at("VERBOSE") {
        let flag = if rest.at("ANALYZE") {
            &mut options.analyze
        } else {
            &mut options.verbose
        };
        if *flag {
            return Err(nom::Err::Failure(rest.error("Duplicate EXPLAIN option")));
        }
        *flag = true;
        rest.pos += 1;
    }
    if rest.at("EXPLAIN") {
        return Err(nom::Err::Failure(
            rest.error("Nested EXPLAIN is not supported"),
        ));
    }
    let (rest, body) = rule! { ^#statement_body }.parse(rest)?;
    match &body {
        Statement::Sample(call) if call.procedure.writes_tables() => Err(nom::Err::Failure(
            i.error("EXPLAIN cannot be used with sample loads"),
        )),
        Statement::Create(c)
            if matches!(c.source, crate::syntax::ddl::CreateSource::Columns(_)) =>
        {
            Err(nom::Err::Failure(i.error(
                "EXPLAIN is not supported for empty CREATE TABLE statements",
            )))
        }
        _ => Ok((
            rest,
            Statement::Explain {
                options,
                statement: Box::new(body),
            },
        )),
    }
}

fn statement_body(i: Grammar<'_>) -> Parsed<'_, Statement> {
    if i.at("WITH") || exploratory::starts(i) {
        return exploratory::statement(i);
    }
    if i.query_start() || i.at("(") {
        return query.map(|q| Statement::Query(Box::new(q))).parse(i);
    }
    let catalog = catalog::command.map(|cmd| Statement::Catalog(Box::new(cmd)));
    let (create, copy, call) = (storage::create, storage::copy, storage::call);
    rule! { #catalog | #create | #copy | #call | #insert | #drop_table | #describe | #show | #unsupported }.parse(i)
}

fn query(i: Grammar<'_>) -> Parsed<'_, Query> {
    production(Grammar::query)(i)
}
fn expr(i: Grammar<'_>) -> Parsed<'_, Expr> {
    production(Grammar::expr)(i)
}
fn ident(i: Grammar<'_>) -> Parsed<'_, Ident> {
    production(Grammar::ident)(i)
}
fn name(i: Grammar<'_>) -> Parsed<'_, ObjectName> {
    production(Grammar::name).map(Into::into).parse(i)
}
fn names(i: Grammar<'_>) -> Parsed<'_, Vec<ObjectName>> {
    production(|p| p.list(|p| p.name().map(Into::into)))(i)
}

fn insert(i: Grammar<'_>) -> Parsed<'_, Statement> {
    // A parenthesized query starts the source, whereas a name starts the optional column list.
    let query_start = rule! { "WITH" | "SELECT" | "VALUES" | "(" };
    let columns = rule! { "(" ~ !#query_start ~ #names ~ ^")" }.map(|(_, _, names, _)| names);
    let (rest, (_, mode, _, table, columns, source)) = rule! {
        "INSERT" ~ ^("INTO" | "OVERWRITE") ~ "TABLE"? ~ ^#name ~ #columns? ~ ^#query : "INSERT"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Insert {
            table,
            columns: columns.unwrap_or_default(),
            source: Box::new(source),
            overwrite: mode.word("OVERWRITE"),
        },
    ))
}

fn drop_table(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (rest, (_, temporary, _, if_exists, names, purge)) = rule! {
        "DROP" ~ ("TEMP" | "TEMPORARY")? ~ ^"TABLE" ~ ("IF" ~ ^"EXISTS")? ~ ^#names ~ "PURGE"? : "DROP TABLE"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Drop {
            names,
            temporary: temporary.is_some(),
            if_exists: if_exists.is_some(),
            purge: purge.is_some(),
        },
    ))
}

fn describe(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let path = production(|p| {
        let t = p
            .peek()
            .filter(|t| t.kind == Kind::String && t.text.starts_with('\''))
            .ok_or_else(|| p.error("Expected a quoted location"))?;
        let path = crate::syntax::quoted_location(&t.value()).map_err(|e| p.error(&e.message))?;
        p.pos += 1;
        Ok(Statement::DescribeLocation(path))
    });
    let named = name.map(Statement::Describe);
    rule! { ("DESCRIBE" | "DESC") ~ "TABLE"? ~ ^(#path | #named) }
        .map(|(_, _, statement)| statement)
        .parse(i)
}

fn show(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let tables = rule! { "TABLES" }.map(|_| Statement::ShowTables);
    let columns = rule! { ("COLUMNS" | "FIELDS") ~ ^("FROM" | "IN") ~ ^#name }
        .map(|(_, _, n)| Statement::Describe(n));
    fn word(mut i: Grammar<'_>) -> Parsed<'_, ()> {
        if i.peek().is_some_and(|t| t.kind == Kind::Word) {
            i.pos += 1;
            Ok((i, ()))
        } else {
            Err(nom::Err::Error(i.error("Expected word")))
        }
    }
    let other =
        rule! { #name ~ #word* }.map(|_| Statement::Unsupported("Unsupported SQL statement: SHOW"));
    rule! { "SHOW" ~ ^(#tables | #columns | #other) }
        .map(|(_, s)| s)
        .parse(i)
}

fn unsupported(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let alias = production(|p| {
        if p.can_alias() {
            p.ident().map(drop)
        } else {
            Ok(())
        }
    });
    fn assignments(i: Grammar<'_>) -> Parsed<'_, ()> {
        production(|p| {
            p.list(|p| p.accept(rule! { #name ~ ^"=" ~ ^#expr }))
                .map(drop)
        })(i)
    }
    let delete =
        rule! { "DELETE" ~ "FROM"? ~ ^#name ~ #alias ~ ("WHERE" ~ ^#expr)? }.map(|_| ROW_WRITE);
    let update = rule! { "UPDATE" ~ ^#name ~ ^"SET" ~ ^#assignments ~ ("WHERE" ~ ^#expr)? }
        .map(|_| ROW_WRITE);
    let merge = rule! {
        "MERGE" ~ ^"INTO" ~ ^#name ~ ^"USING" ~ ^#name ~ ^"ON" ~ ^#expr
        ~ ^"WHEN" ~ ^"MATCHED" ~ ^"THEN" ~ ^"UPDATE" ~ ^"SET" ~ ^#assignments
    }
    .map(|_| ROW_WRITE);
    let create = rule! { "CREATE" ~ ^"VIEW" ~ ^#name ~ ^"AS" ~ ^#query }
        .map(|_| "Unsupported SQL statement: CREATE");
    let ty = production(Grammar::ty);
    let alter = rule! { "ALTER" ~ ^"TABLE" ~ ^#name ~ ^"ADD" ~ "COLUMN"? ~ ^#ident ~ ^#ty }
        .map(|_| "ALTER DDL is not supported; recreate the table with CREATE OR REPLACE TABLE");
    let truncate = rule! { "TRUNCATE" ~ "TABLE"? ~ ^#name }.map(|_| {
        "TRUNCATE is not supported; replace the table with INSERT OVERWRITE or CREATE OR REPLACE TABLE"
    });
    let simple = rule! { ("BEGIN" | "COMMIT" | "ROLLBACK") ~ "TRANSACTION"? }.map(|_| TRANSACTION);
    let start = rule! { "START" ~ ^"TRANSACTION" }.map(|_| TRANSACTION);
    let savepoint = rule! { "SAVEPOINT" ~ ^#ident }.map(|_| TRANSACTION);
    let release = rule! { "RELEASE" ~ "SAVEPOINT"? ~ ^#ident }.map(|_| TRANSACTION);
    rule! { #delete | #update | #merge | #create | #alter | #truncate | #simple | #start | #savepoint | #release }
        .map(Statement::Unsupported).parse(i)
}
