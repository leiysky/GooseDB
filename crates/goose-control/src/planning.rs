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
use crate::catalog::CatalogState;

enum PivotDiscovery<'a> {
    Execute,
    Reject,
    Defer(&'a std::cell::Cell<bool>),
}

struct ControlSchemaProvider<'a> {
    session: &'a SessionContext,
    state: &'a CatalogState,
    warehouse_dir: Option<&'a Path>,
    warehouse_location: Option<&'a str>,
    pivot_discovery: PivotDiscovery<'a>,
    query_read: bool,
}

impl SchemaProvider for ControlSchemaProvider<'_> {
    fn candidate_table_names(&self, scope: &[String]) -> Vec<String> {
        if !self.query_read {
            return Vec::new();
        }
        self.session.candidate_table_names(scope)
    }

    fn validate_source_read(&self) -> exn::Result<(), goose_sql::SqlError> {
        if self.query_read {
            Ok(())
        } else {
            Err(goose_sql::SqlError::new(
                ErrorCode::AccessDenied,
                "Reading a source table requires query:read",
            )
            .into())
        }
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        self.session.sample_query(dataset, query_nr)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        self.session.sample_dataset_tables(dataset)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.session.validate_table_write(name, temporary)
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.session.has_custom_format(name)
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.session.table_schema(name)
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        self.session.catalog_table_exists(name)
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.session.table_schema_checked(name)
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.session.table_scan_schema_checked(name)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<goose_ir::ScalarValue>, goose_sql::SqlError> {
        match self.pivot_discovery {
            PivotDiscovery::Execute => return self.session.discover_pivot_values(plan),
            PivotDiscovery::Defer(requested) => requested.set(true),
            PivotDiscovery::Reject => {}
        }
        exn::bail!(goose_sql::SqlError::invalid_sql(
            "The output columns of a dynamic PIVOT require execution",
        ));
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_target_checked(name).ok().flatten()
    }

    fn sink_target_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_sql::SqlError> {
        let rec = self.state.table_record(name);
        if let Some(rec) = rec {
            if rec.kind == TableKind::Temp {
                return self.session.sink_target_checked(name);
            }
            if rec.kind == TableKind::IcebergRest
                || matches!(rec.registration, crate::catalog::Registration::Other)
                || rec.pinned_snapshot_id().is_some()
                || (rec.kind == TableKind::Iceberg
                    && rec.location.trim_end_matches('/').ends_with(".json"))
            {
                return Ok(None);
            }
            let format = match rec.kind {
                TableKind::Parquet => Some(SinkFormat::Parquet),
                TableKind::Goose | TableKind::Iceberg | TableKind::Custom => {
                    return self.session.sink_target_checked(&rec.name)
                }
                TableKind::IcebergRest
                | TableKind::Memory
                | TableKind::Csv
                | TableKind::Tsv
                | TableKind::Jsonl
                | TableKind::Sample
                | TableKind::Temp => None,
            };
            if let Some(fmt) = format {
                let path = if goose_io::is_remote_uri(&rec.location) {
                    rec.location.clone()
                } else {
                    goose_io::local_path_from_location(&rec.location)
                        .map_err(|error| {
                            goose_sql::SqlError::new(error.code, error.message.clone())
                        })?
                        .to_string_lossy()
                        .into_owned()
                };
                return Ok(Some(SinkTableTarget {
                    path,
                    format: fmt,
                    partition_by: rec.partition_by.clone(),
                    options: rec.sink_options,
                }));
            }
        }
        self.session.sink_target_checked(name)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.session.default_table_format().or_else(|| {
            self.warehouse_location
                .filter(|loc| {
                    !goose_io::is_sample_uri(loc) && goose_io::goose_db::is_goose_location(loc)
                })
                .map(|_| SinkFormat::Goose)
        })
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        if self.session.runtime_mount_for_table(name).is_some() {
            return self.session.default_table_format_for(name);
        }
        self.default_table_format()
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        self.session
            .iceberg_catalog_for_create(name, location, format, replace)
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        if self.session.runtime_mount_for_table(name).is_some()
            || self.session.runtime_context().database().is_some()
        {
            return self.session.default_table_location(name);
        }
        if let Some(loc) = self
            .warehouse_location
            .filter(|loc| !goose_io::is_sample_uri(loc))
        {
            if self.default_table_format() == Some(SinkFormat::Goose) {
                return Some(loc.to_owned());
            }
            let trimmed = loc.trim_end_matches('/');
            return Some(format!("{trimmed}/{name}"));
        }
        self.warehouse_dir
            .map(|dir| dir.join(name).to_string_lossy().into_owned())
    }
}

/// Diagnostics requested by the caller that consumes the prepared statement.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PlanCapture {
    None,
    Trees,
    Trace,
}

pub(super) struct PreparedSql {
    pub(super) admission_trace: Option<goose_optimizer::JoinTrace>,
    pub(super) discovery_snapshot: Option<Arc<CatalogState>>,
    pub(super) explain: Option<(bool, bool)>,
    pub(super) logical_tree: Option<String>,
    pub(super) optimized: goose_optimizer::PreRoutingPlan,
    pub(super) bytes: u64,
}
pub(super) enum PreparedStatement {
    Plan(PreparedSql),
    Direct(SqlStatement),
}
impl PreparedStatement {
    pub(super) fn bytes(&self) -> u64 {
        match self {
            Self::Plan(p) => p.bytes,
            Self::Direct(_) => 0,
        }
    }
}
pub(super) struct AdmissionPlan {
    pub(super) prepared: PreparedStatement,
    sources: std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
}
impl AdmissionPlan {
    pub(super) fn valid_for(&self, session: &SessionContext) -> bool {
        let effective = session.effective_catalog();
        self.sources.len() == effective.len()
            && self.sources.iter().all(|(name, source)| {
                effective
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, source))
            })
    }
}

impl ControlPlane {
    pub(super) fn query_source_names(&self, sql: &str) -> Vec<String> {
        let state = self.catalog.read_state();
        if state.registrations.is_empty() || !self.principal.scopes.contains("query:read") {
            return Vec::new();
        }
        match sql_to_plan(sql, &self.schema_provider(&state, PivotDiscovery::Reject)) {
            Ok(SqlStatement::Query(plan)) => plan.referenced_tables(),
            _ => Vec::new(),
        }
    }

    fn schema_provider<'a>(
        &'a self,
        state: &'a CatalogState,
        pivot_discovery: PivotDiscovery<'a>,
    ) -> ControlSchemaProvider<'a> {
        ControlSchemaProvider {
            session: &state.session,
            state,
            warehouse_dir: self.warehouse_dir.as_deref(),
            warehouse_location: self.warehouse_location.as_deref(),
            pivot_discovery,
            query_read: self.principal.scopes.contains("query:read"),
        }
    }

    pub(super) fn prepare_discovered_sql(
        &self,
        sql: &str,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(Arc<CatalogState>, PreparedStatement), ControlError> {
        let snapshot = {
            let _gate = self.catalog_update.read();
            Arc::new(self.snapshot_for_binding(cancel))
        };
        let mut prepared = self.prepare_sql(sql, &snapshot, PlanCapture::Trees)?;
        if let PreparedStatement::Plan(plan) = &mut prepared {
            plan.discovery_snapshot = Some(snapshot.clone());
        }
        Ok((snapshot, prepared))
    }

    pub(super) fn snapshot_for_binding(
        &self,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> CatalogState {
        let state = self.catalog.read_state();
        CatalogState {
            session: state.session.fork_for_discovery(cancel),
            registrations: state.registrations.clone(),
            adhoc_epoch: self
                .adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
        }
    }

    pub(super) fn check_discovery_snapshot(
        &self,
        snapshot: &CatalogState,
        plan: &LogicalPlan,
    ) -> exn::Result<(), ControlError> {
        let state = self.catalog.read_state();
        // A durable publication can replace the files behind an otherwise
        // identical descriptor. Registered memory sources have Arc identity.
        let changed = self
            .adhoc_write_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            != snapshot.adhoc_epoch
            || plan.referenced_tables().iter().any(|name| {
                match (
                    snapshot.session.catalog().get(name),
                    state.session.catalog().get(name),
                ) {
                    (Some(old), Some(current)) => !Arc::ptr_eq(old, current),
                    (None, None) => false,
                    _ => true,
                }
            });
        if changed {
            exn::bail!(ControlError::cas_conflict(
                "Catalog changed during PIVOT discovery"
            ));
        }
        Ok(())
    }

    pub(super) fn inspection_snapshot(&self) -> (Self, CatalogState) {
        let _gate = self.catalog_update.read();
        let control = self.catalog_context();
        let state = control.snapshot_for_binding(None);
        (control, state)
    }

    fn authorize_statement(&self, stmt: &SqlStatement) -> exn::Result<(), ControlError> {
        if !self.principal.scopes.contains("query:read") {
            if let SqlStatement::Query(plan) | SqlStatement::Explain { plan, .. } = stmt {
                if !plan.referenced_tables().is_empty() {
                    return Err(ControlError::access_denied(
                        "Reading a source table requires query:read",
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    /// Bind the whole script against a private catalog before starting its first write.
    /// Empty table descriptors let later statements refer to preceding creates without I/O.
    pub(crate) fn check_job_script(
        &self,
        bound: &goose_sql::BoundSql<'_>,
        statements: &[(usize, &str)],
    ) -> exn::Result<(), ControlError> {
        let state = self.catalog.read_state();
        let mut preview = CatalogState {
            session: state.session.fork(),
            registrations: state.registrations.clone(),
            adhoc_epoch: state.adhoc_epoch,
        };
        drop(state);
        for &(offset, sql) in statements {
            self.validate_stateless_sql(sql)?;
            let provider = self.schema_provider(&preview, PivotDiscovery::Reject);
            let statement =
                preview
                    .session
                    .runtime_statement(sql_to_plan(sql, &provider).map_err(|e| {
                        ControlError::in_script(ControlError::from_statement(e), bound, offset)
                    })?);
            self.authorize_statement(&statement)?;
            self.validate_statement_output(&statement)?;
            preview
                .session
                .validate_statement_location(&statement)
                .map_err(ControlError::from_dataframe)?;
            let created = match statement {
                SqlStatement::CreateTable {
                    name,
                    schema,
                    location,
                    format,
                    options,
                    partition_by,
                    if_not_exists,
                    ..
                } => {
                    if if_not_exists
                        && preview
                            .session
                            .catalog_table_exists(&name)
                            .map_err(ControlError::from_sql)?
                    {
                        continue;
                    }
                    Some((
                        name,
                        schema,
                        SinkTableTarget {
                            path: location,
                            format,
                            options,
                            partition_by,
                        },
                    ))
                }
                SqlStatement::Query(LogicalPlan::Sink {
                    ref spec,
                    ref input,
                }) if spec.write_mode != goose_ir::SinkWriteMode::Append => {
                    spec.table_name.clone().map(|name| {
                        (
                            name,
                            input.schema(),
                            SinkTableTarget {
                                path: spec.target_path.clone(),
                                format: spec.format.clone(),
                                options: spec.options.clone(),
                                partition_by: spec.partition_by.clone(),
                            },
                        )
                    })
                }
                SqlStatement::DropTable { name, .. } => {
                    preview.session.unregister_table(&name);
                    preview.registrations.remove(&name);
                    None
                }
                _ => None,
            };
            if let Some((name, schema, target)) = created {
                let source = Arc::new(goose_io::MemoryTableSource::new(
                    name.clone(),
                    schema,
                    Vec::new(),
                ));
                preview.registrations.remove(&name);
                preview
                    .session
                    .register_table_with_sink_target(name, source, Some(target));
            }
        }
        Ok(())
    }

    pub(crate) fn check_job_statement(
        &self,
        sql: &str,
        read_only: bool,
    ) -> exn::Result<(), ControlError> {
        // Reject access violations and ambiguous serve outputs before allocating a job.
        let scopes = &self.principal.scopes;
        let check_output = self.mode == "serve" && !read_only;
        if !check_output && scopes.contains("query:read") {
            return Ok(());
        }
        let state = self.catalog.read_state();
        let provider = self.schema_provider(&state, PivotDiscovery::Reject);
        match sql_to_plan(sql, &provider) {
            Ok(stmt) => {
                self.authorize_statement(&stmt)?;
                self.validate_statement_output(&stmt)
            }
            Err(err) if err.code == ErrorCode::AccessDenied => Err(ControlError::from_sql(err)),
            _ => Ok(()),
        }
    }

    /// Binds a statement and returns its result schema without executing a data scan.
    pub fn describe_sql_schema(&self, sql: &str) -> exn::Result<Option<Schema>, ControlError> {
        let _tenant = self.enter_tenant();
        let _context = self.global.enter();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot();
        let session = &state.session;
        let provider = control.schema_provider(&state, PivotDiscovery::Reject);
        let statement =
            session.runtime_statement(sql_to_plan(sql, &provider).map_err(ControlError::from_sql)?);
        self.authorize_statement(&statement)?;
        self.validate_statement_output(&statement)?;
        session
            .validate_statement_location(&statement)
            .map_err(ControlError::from_dataframe)?;
        session
            .describe_statement_schema(&statement)
            .map(Some)
            .map_err(ControlError::from_dataframe)
    }

    pub(super) fn prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
    ) -> exn::Result<PreparedStatement, ControlError> {
        self.try_prepare_sql(sql, state, capture, true)?
            .ok_or_else(|| {
                ControlError::internal("PIVOT discovery was unexpectedly deferred").into()
            })
    }

    /// Returns None only when the binder actually needs data to resolve a PIVOT.
    /// Ordinary binding and explicit PIVOT value lists finish in one pass.
    pub(super) fn try_prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
        discover: bool,
    ) -> exn::Result<Option<PreparedStatement>, ControlError> {
        let requested = std::cell::Cell::new(false);
        let session = &state.session;
        let provider = self.schema_provider(
            state,
            if discover {
                PivotDiscovery::Execute
            } else {
                PivotDiscovery::Defer(&requested)
            },
        );
        let statement = sql_to_plan(sql, &provider);
        if requested.get() {
            return Ok(None);
        }
        let bound = session.runtime_statement(statement.map_err(ControlError::from_statement)?);
        if !discover && matches!(bound, SqlStatement::DynamicPivot(_)) {
            return Ok(None);
        }
        self.authorize_statement(&bound)?;
        let bound = session
            .resolve_dynamic_pivot(bound)
            .map_err(ControlError::from_dataframe)?;
        self.validate_statement_output(&bound)?;
        session
            .validate_statement_location(&bound)
            .map_err(ControlError::from_dataframe)?;
        let (logical, explain) = match bound {
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => (plan, None),
            SqlStatement::Explain {
                plan,
                verbose,
                analyze,
            } => (plan, Some((verbose, analyze))),
            direct @ (SqlStatement::Context(_)
            | SqlStatement::LoadSample(_)
            | SqlStatement::ShowTables
            | SqlStatement::DescribeTable { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::NoOp { .. }) => return Ok(Some(PreparedStatement::Direct(direct))),
        };
        self.prepare_logical_plan(logical, explain, capture, session)
            .map(|plan| Some(PreparedStatement::Plan(plan)))
    }

    pub(super) fn prepare_sample_load(
        &self,
        spec: &goose_sql::SampleLoadSpec,
    ) -> exn::Result<Vec<goose_dataframe::SampleLoadTable>, ControlError> {
        let state = self.catalog.read_state();
        let provider = self.schema_provider(&state, PivotDiscovery::Reject);
        state
            .session
            .plan_sample_load(spec, &provider)
            .map_err(ControlError::from_dataframe)
    }

    pub(super) fn prepare_logical_plan(
        &self,
        mut logical: LogicalPlan,
        explain: Option<(bool, bool)>,
        capture: PlanCapture,
        session: &SessionContext,
    ) -> exn::Result<PreparedSql, ControlError> {
        if let LogicalPlan::Sink { spec, .. } = &mut logical {
            if spec.format != goose_ir::SinkFormat::Memory
                && spec.format.custom_driver().is_none()
                && crate::catalog::is_relative_local_sink(&spec.target_path)
            {
                let resolved = goose_io::absolute_local_path(&spec.target_path)
                    .map_err(ControlError::from_io)?;
                spec.target_path = resolved
                    .to_str()
                    .ok_or_else(|| ControlError::invalid_sql("Sink path must be UTF-8"))?
                    .to_owned();
                session
                    .location_policy()
                    .check_write_path(&spec.target_path)
                    .map_err(ControlError::from_io)?;
            }
        }
        // The optimizer takes ownership of the bound plan. Capture its original text
        // only for callers that return it, before the first rewrite.
        let logical_tree = (capture != PlanCapture::None)
            .then(|| goose_io::redact_uri_in_text(&logical.display_tree()));
        let need_rbo_trace = capture == PlanCapture::Trace
            || (capture != PlanCapture::None && explain.is_some_and(|(verbose, _)| verbose));
        session
            .prepare_statistics(&logical)
            .map_err(ControlError::from_dataframe)?;
        let optimized = session
            .optimizer()
            .optimize_pre_routing(logical, Some(session), need_rbo_trace)
            .map_err(ControlError::from)?;
        let effective_cat = session.effective_catalog();
        let bytes = crate::cluster::estimate_logical_scan_bytes_with_stats(
            &optimized.plan,
            &effective_cat,
            Some(session),
        );
        Ok(PreparedSql {
            admission_trace: need_rbo_trace.then(goose_optimizer::JoinTrace::default),
            discovery_snapshot: None,
            explain,
            logical_tree,
            optimized,
            bytes,
        })
    }
    pub(super) fn admission_plan(
        &self,
        sql: &str,
        cfg: &PoolConfig,
        cap: Option<u64>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let live = self.catalog.read_state();
        if let Some(prepared) = self.try_prepare_sql(sql, &live, PlanCapture::Trees, false)? {
            return self.route_admission(&live, prepared, cfg, cap);
        }
        drop(live);
        let (snapshot, prepared) = self.prepare_discovered_sql(sql, cancel)?;
        self.route_admission(&snapshot, prepared, cfg, cap)
    }

    fn route_admission(
        &self,
        state: &CatalogState,
        mut prepared: PreparedStatement,
        cfg: &PoolConfig,
        cap: Option<u64>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let bytes = prepared.bytes();
        if let Some(cap) = cap.filter(|&cap| bytes > cap) {
            exn::bail!(ControlError::invalid_sql(format!(
                "Estimated scan of {bytes} bytes exceeds max_scan_bytes {cap}"
            )));
        }
        let sources = state.session.effective_catalog();
        let need = match &mut prepared {
            PreparedStatement::Plan(p) if !p.explain.is_some_and(|(_, analyze)| !analyze) => {
                let trace = p.admission_trace.take().map(std::cell::RefCell::new);
                let demand = self.worker_demand(
                    &p.optimized.plan,
                    bytes,
                    cfg,
                    state,
                    &state.session,
                    trace.as_ref(),
                );
                p.admission_trace = trace.map(std::cell::RefCell::into_inner);
                demand
            }
            _ => Default::default(),
        };
        Ok((AdmissionPlan { prepared, sources }, need))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimation_skips_plan_text_and_rule_trace() {
        let control = ControlPlane::new(Default::default());
        let state = control.catalog.read_state();
        let sql = "EXPLAIN VERBOSE SELECT 1 + 1";
        let PreparedStatement::Plan(prepared) =
            control.prepare_sql(sql, &state, PlanCapture::None).unwrap()
        else {
            panic!("expected a query plan");
        };
        assert!(prepared.logical_tree.is_none());
        assert!(prepared.optimized.trace.is_none());
    }

    #[test]
    fn binding_defers_only_dynamic_pivot_discovery() {
        let control = ControlPlane::new(Default::default());
        let state = control.catalog.read_state();
        for sql in [
            "WITH pivot_events AS (SELECT 'pivot' AS msg) SELECT msg FROM pivot_events",
            "PIVOT (VALUES ('blue', 1)) t(k,v) ON k IN ('blue') USING SUM(v)",
            "UNPIVOT (VALUES (1,10,20)) t(id,a,b) ON a,b INTO NAME field VALUE metric",
            "EXPLAIN PIVOT (VALUES ('blue', 1)) t(k,v) ON k USING SUM(v)",
        ] {
            assert!(
                control
                    .try_prepare_sql(sql, &state, PlanCapture::Trees, false)
                    .unwrap()
                    .is_some(),
                "{sql}"
            );
        }
        for sql in [
            "PIVOT (VALUES ('blue', 1)) t(k,v) ON k USING SUM(v)",
            "SELECT * FROM (VALUES ('blue', 1)) t(k,v) PIVOT(SUM(v) FOR k IN (ANY))",
        ] {
            assert!(
                control
                    .try_prepare_sql(sql, &state, PlanCapture::Trees, false)
                    .unwrap()
                    .is_none(),
                "{sql}"
            );
        }
    }
}
