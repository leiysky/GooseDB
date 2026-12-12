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

//! Decide where to bind an entire statement before resolving any physical table.
use goose_io::workspace::RemoteRoute;
use goose_sql::StatementSource;

use super::*;

/// EXPLAIN PLACEMENT belongs to the client session. It never runs the target SQL.
pub(super) fn explain_target(sql: &str) -> Option<&str> {
    let mut rest = goose_sql::strip_leading_sql_comments(sql);
    for keyword in ["explain", "placement"] {
        let (word, tail) = rest.split_at_checked(keyword.len())?;
        if !word.eq_ignore_ascii_case(keyword)
            || tail.starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return None;
        }
        rest = goose_sql::strip_leading_sql_comments(tail);
    }
    Some(rest)
}

impl Session {
    /// Return the remote compute binding or None for local execution.
    /// The caller owns the HTTP transport and credentials.
    pub fn remote_route(&self, sql: &str) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
        resolve(&self.ctx.lock(), sql)
    }

    pub(super) fn explain_placement(
        &self,
        target: &str,
    ) -> exn::Result<QueryStream, DataFrameError> {
        if target.is_empty() {
            exn::bail!(DataFrameError::invalid_sql(
                "Missing statement after EXPLAIN PLACEMENT"
            ));
        }
        let ctx = self.ctx.lock();
        let route = resolve(&ctx, target)?;
        let json = WorkspaceSpec::placement_json(route.as_ref());
        let (batches, schema) = crate::context::single_utf8_batch("placement", &json)?;
        // Introspection must not interrupt a prior query or replace its progress.
        let state = Arc::new(QueryState::default());
        *state.stream.lock() = Some(RecordBatchStream::collected(
            schema.clone(),
            batches,
            ExecutionProfile::default(),
        ));
        Ok(QueryStream {
            tracks_progress: false,
            tenant: ctx.tenant().clone(),
            pool: ctx.config.memory_limit_bytes.map_or_else(
                goose_exec::MemoryPool::unbounded,
                goose_exec::MemoryPool::new,
            ),
            schema,
            finished: false,
            profile: None,
            explain: None,
            db: self.db.clone(),
            state,
        })
    }
}

pub(super) fn resolve(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
    let spec = ctx.workspace();
    if !spec.mounts.values().any(|m| m.compute().is_some()) || explain_target(sql).is_some() {
        return Ok(None);
    }
    let sources = goose_sql::statement_sources(sql).map_err(DataFrameError::from_sql)?;
    let default = spec.database.as_deref().and_then(|n| n.split('.').next());
    let mut local = false;
    let mut compute = None;
    for source in &sources.sources {
        // Session tables shadow the default catalog. Explicit mount names
        // take precedence over namespaces of the default catalog.
        let catalog = match source {
            StatementSource::Local => None,
            StatementSource::Catalog(name) => name.as_deref().or(default),
            StatementSource::Table(parts) => match parts.as_slice() {
                [name] if ctx.catalog().contains_key(name) || name.contains(['/', '\\', ':']) => {
                    None
                }
                [_] => default,
                [name, _] if name == "information_schema" || name == "sample" => None,
                [name, _] if !spec.mounts.contains_key(name) => default,
                [name, _] | [name, _, _] => Some(name.as_str()),
                _ => None,
            },
        };
        let Some(target) = catalog
            .and_then(|c| spec.mounts.get(c))
            .and_then(WorkspaceMount::compute)
        else {
            local = true;
            continue;
        };
        if !sources.read_only {
            exn::bail!(DataFrameError::invalid_sql(
                "Remote catalog bindings support read-only queries. Use an explicit remote connection for writes"
            ));
        }
        if compute.replace(target).is_some_and(|other| other != target) {
            exn::bail!(DataFrameError::invalid_sql(
                "Query spans multiple compute connections. Run each part separately"
            ));
        }
    }
    if local && compute.is_some() {
        exn::bail!(DataFrameError::invalid_sql(
            "Query mixes local and remote sources. No data was transferred. Run each part separately"
        ));
    }
    Ok(compute.map(|name| spec.remote_route(name)))
}
