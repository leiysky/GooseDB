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

//! Shared preflight and input planning for built-in sample imports.

use goose_io::sample::DEFAULT_SAMPLE_SEED;
use goose_io::sample::SampleDataset;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use goose_sql::SampleLoadSpec;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;

use super::SessionContext;
use super::SqlOutput;
use super::runtime::context_rows;
use super::runtime::safe_child;
use crate::DataFrameError;

pub struct SampleLoadTable {
    pub sink: SinkSpec,
    pub skipped: bool,
    input_uri: String,
}

impl SampleLoadTable {
    pub fn plan(&self, session: &SessionContext) -> exn::Result<LogicalPlan, DataFrameError> {
        let source = session
            .resolve_adhoc_uri_source_checked(&self.input_uri)
            .map_err(DataFrameError::from_io)?
            .ok_or_else(|| DataFrameError::internal("Missing generated sample source"))?;
        let input = LogicalPlan::TableScan(TableScanSpec::new(
            &self.input_uri,
            source.schema().with_global_ids(),
        ));
        Ok(LogicalPlan::Sink {
            input: Box::new(input),
            spec: self.sink.clone(),
        })
    }

    pub fn summary_row(&self, rows: u64, bytes: u64) -> Vec<ScalarValue> {
        vec![
            ScalarValue::Utf8(self.sink.table_name.as_deref().unwrap_or_default().into()),
            ScalarValue::Int64(rows as i64),
            ScalarValue::Utf8(self.sink.format.as_str().into()),
            ScalarValue::Int64(i64::try_from(bytes).unwrap_or(i64::MAX)),
            ScalarValue::Utf8(if self.skipped { "skipped" } else { "loaded" }.into()),
        ]
    }
}

impl SessionContext {
    /// Validates all destination names, conflicts and write locations before writing any table.
    pub fn plan_sample_load(
        &self,
        spec: &SampleLoadSpec,
        provider: &dyn SchemaProvider,
    ) -> exn::Result<Vec<SampleLoadTable>, DataFrameError> {
        let _context = self.enter_context();
        self.ensure_writable()?;
        if spec.overwrite && spec.if_not_exists {
            exn::bail!(DataFrameError::invalid_sql(
                "OVERWRITE and IF_NOT_EXISTS conflict"
            ));
        }
        let dataset = SampleDataset::parse(&spec.dataset).map_err(DataFrameError::from_io)?;
        let sf = spec.scale_factor.unwrap_or_else(|| dataset.default_sf());
        goose_io::sample::validate_scale_factor(sf).map_err(DataFrameError::from_io)?;
        let sf = if sf == 0.0 { 0.0 } else { sf };
        let seed = spec.seed.unwrap_or(DEFAULT_SAMPLE_SEED);
        let selected = selected_tables(dataset, spec.tables.as_deref())?;
        let temporary = spec.temporary || spec.format == Some(SinkFormat::Memory);
        if temporary && spec.location.is_some() {
            exn::bail!(DataFrameError::invalid_sql(
                "TEMP sample load cannot specify a location"
            ));
        }

        if spec.temporary
            && spec
                .format
                .as_ref()
                .is_some_and(|format| *format != SinkFormat::Memory)
        {
            exn::bail!(DataFrameError::invalid_sql(
                "TEMP sample load requires a memory format"
            ));
        }
        if spec
            .location
            .as_deref()
            .is_some_and(|location| location.trim().is_empty())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Sample destination location cannot be empty"
            ));
        }
        if let Some(catalog) = spec.catalog.as_deref()
            && self.runtime.mounts().resolve(catalog).is_none()
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Sample catalog '{catalog}' is not attached"
            )));
        }
        let catalog = spec.catalog.as_deref().or_else(|| {
            spec.schema.as_ref()?;
            self.runtime.database()
        });

        let single = selected.len() == 1;
        let mut tables = Vec::with_capacity(selected.len());
        for table in selected {
            let leaf = format!(
                "{}{table}{}",
                spec.prefix.as_deref().unwrap_or_default(),
                spec.suffix.as_deref().unwrap_or_default(),
            );
            let name = sample_target_name(catalog, spec.schema.as_deref(), &leaf)?;
            if !temporary || catalog.is_some() {
                self.validate_write_mount(Some(&name))?;
            }
            let sink = self.sample_sink(spec, provider, &name, &leaf, single)?;
            self.validate_sink_location(&sink)?;
            let path_exists = if sink.format == SinkFormat::Memory {
                false
            } else {
                self.sample_sink_exists(&sink, &name, &leaf, spec.overwrite)?
            };
            let exists = path_exists
                || provider
                    .catalog_table_exists(&name)
                    .map_err(DataFrameError::from_sql)?;

            if exists {
                if !spec.overwrite && !spec.if_not_exists {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Table '{name}' already exists"
                    )));
                }
                if spec.overwrite
                    && sink.format == SinkFormat::Memory
                    && provider
                        .sink_target_checked(&name)
                        .map_err(DataFrameError::from_sql)?
                        .is_none_or(|target| target.format != SinkFormat::Memory)
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Table '{name}' is not a TEMP table"
                    )));
                }
            }
            tables.push(SampleLoadTable {
                sink,
                skipped: exists && spec.if_not_exists,
                input_uri: format!(
                    "goose_scan://sample?dataset={}&table={table}&sf={sf}&seed={seed}",
                    dataset.as_str()
                ),
            });
        }
        Ok(tables)
    }

    fn sample_sink(
        &self,
        spec: &SampleLoadSpec,
        provider: &dyn SchemaProvider,
        name: &str,
        leaf: &str,
        single: bool,
    ) -> exn::Result<SinkSpec, DataFrameError> {
        let temporary = spec.temporary || spec.format == Some(SinkFormat::Memory);
        let (location, format) = if temporary {
            (format!("memory://{name}"), SinkFormat::Memory)
        } else if let Some(location) = spec.location.as_deref().map(str::trim) {
            if let Some(inferred) = self.sample_file_format(location, spec.format.as_ref()) {
                if inferred != SinkFormat::Goose && !single {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Sample location is a single file but multiple tables were selected"
                    ));
                }
                require_compatible_format(spec.format.as_ref(), &inferred)?;
                (location.to_owned(), inferred)
            } else {
                let format = spec.format.clone().unwrap_or(SinkFormat::Iceberg);
                (sample_child(location, leaf, &format)?, format)
            }
        } else if let Some(location) = provider.default_table_location(name) {
            if let Some(default) = provider.default_table_format_for(name) {
                require_compatible_format(spec.format.as_ref(), &default)?;
                (location, default)
            } else {
                let format = spec.format.clone().unwrap_or(SinkFormat::Iceberg);
                let location = if format == SinkFormat::Goose {
                    format!("{location}.goose")
                } else {
                    location
                };
                (location, format)
            }
        } else {
            if self.runtime_mount_for_table(name).is_some() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Sample destination mount has no writable default location"
                ));
            }
            if spec
                .format
                .as_ref()
                .is_some_and(|format| *format != SinkFormat::Memory)
            {
                exn::bail!(DataFrameError::invalid_sql(
                    "Durable sample format requires a destination location"
                ));
            }
            (format!("memory://{name}"), SinkFormat::Memory)
        };
        let mut sink = SinkSpec::new(
            location,
            format,
            if spec.overwrite {
                SinkWriteMode::Overwrite
            } else {
                SinkWriteMode::ErrorIfExists
            },
        );
        sink.table_name = Some(name.to_owned());
        if sink.format == SinkFormat::Goose {
            sink.options.goose_table = Some(leaf.to_owned());
        }
        Ok(sink)
    }

    fn sample_file_format(&self, path: &str, requested: Option<&SinkFormat>) -> Option<SinkFormat> {
        if path.ends_with('/') {
            return None;
        }
        let basename = path.split(['?', '#']).next()?.rsplit('/').next()?;
        let extension = basename.rsplit_once('.')?.1.to_ascii_lowercase();
        match extension.as_str() {
            "goose" => Some(SinkFormat::Goose),
            "parquet" => Some(SinkFormat::Parquet),
            _ => requested
                .and_then(SinkFormat::custom_driver)
                .and_then(|name| self.format_driver(name))
                .filter(|driver| {
                    driver
                        .extensions()
                        .iter()
                        .any(|ext| ext.eq_ignore_ascii_case(&extension))
                })
                .map(|driver| SinkFormat::Custom(driver.name().into())),
        }
    }

    fn sample_sink_exists(
        &self,
        sink: &SinkSpec,
        name: &str,
        leaf: &str,
        overwrite: bool,
    ) -> exn::Result<bool, DataFrameError> {
        let path = &sink.target_path;
        if !goose_io::is_remote_uri(path) {
            let local =
                goose_io::local_path_from_location(path).map_err(DataFrameError::from_io)?;
            let io_error =
                |error| DataFrameError::from_io(goose_io::local_access_error(&local, error).into());
            let metadata = match local.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(io_error(error)),
            };
            let file_target = sink.format == SinkFormat::Goose
                || sink.is_single_file_target()
                || sink
                    .format
                    .custom_driver()
                    .and_then(|name| self.format_driver(name))
                    .is_some_and(|driver| driver.is_single_file_sink_target(path));
            if file_target && !metadata.is_file() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Sample file target is not a regular file"
                ));
            }
            if !file_target {
                if !metadata.is_dir() {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Sample directory target is not a directory"
                    ));
                }
                if overwrite {
                    return Ok(false);
                }
                let first = local
                    .read_dir()
                    .map_err(io_error)?
                    .next()
                    .transpose()
                    .map_err(io_error)?;
                return Ok(first.is_some() || sink.format.custom_driver().is_some());
            }
            if sink.format != SinkFormat::Goose {
                return Ok(!overwrite);
            }
        }
        if overwrite {
            return Ok(false);
        }
        let credentials = self
            .credentials_for_sink(path, Some(name))
            .map_err(DataFrameError::from_io)?;
        if sink.format == SinkFormat::Iceberg {
            let store = goose_io::OpenDalObjectStore::from_uri(path, credentials)
                .map_err(DataFrameError::from_io)?;
            return goose_io::iceberg::metadata::find_latest_metadata_location_in_store(
                &store, path,
            )
            .map(|metadata| metadata.is_some())
            .map_err(DataFrameError::from_io);
        }
        let result = match sink.format {
            SinkFormat::Goose => goose_io::GooseDb::inspect_location(path, credentials)
                .and_then(|db| db.open_table(name, Some(leaf)))
                .map(|_| ()),
            _ => goose_io::open_with_format(
                name,
                path,
                sink.format.as_str(),
                &Default::default(),
                credentials,
                self.format_registry(),
            )
            .map(|_| ()),
        };
        match result {
            Ok(()) => Ok(true),
            Err(error) if error.code == ErrorCode::TableNotFound => Ok(false),
            Err(error) => Err(DataFrameError::from_io(error)),
        }
    }

    pub(super) fn execute_sample_load(
        &mut self,
        spec: &SampleLoadSpec,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let tables = self.plan_sample_load(spec, self)?;
        let mut rows = Vec::with_capacity(tables.len());
        for table in tables {
            if table.skipped {
                rows.push(table.summary_row(0, 0));
                continue;
            }
            let plan = table.plan(self)?;
            let SqlOutput::Rows { profile, .. } =
                self.execute_bound_etl_statement(SqlStatement::Query(plan))?
            else {
                unreachable!("Sample sinks return rows");
            };
            let summary = profile.sink_summary.ok_or_else(|| {
                DataFrameError::internal("Sample load committed without statistics")
            })?;
            rows.push(table.summary_row(summary.rows_written, summary.bytes_written));
        }
        sample_load_output(rows)
    }
}

/// Returns the import summary using the procedure's result schema.
pub fn sample_load_output(rows: Vec<Vec<ScalarValue>>) -> exn::Result<SqlOutput, DataFrameError> {
    context_rows(goose_sql::load_sample_result_schema(), rows)
}

fn selected_tables(
    dataset: SampleDataset,
    selected: Option<&[String]>,
) -> exn::Result<Vec<&'static str>, DataFrameError> {
    let available = dataset.tables();
    let Some(selected) = selected else {
        return Ok(available.to_vec());
    };
    let mut tables = Vec::with_capacity(selected.len());
    for name in selected {
        let table = available
            .iter()
            .copied()
            .find(|table| table.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                DataFrameError::invalid_sql(format!(
                    "Unknown {} sample table '{name}'",
                    dataset.as_str()
                ))
            })?;
        if tables.contains(&table) {
            exn::bail!(DataFrameError::invalid_sql("Duplicate sample table"));
        }
        tables.push(table);
    }
    if tables.is_empty() {
        exn::bail!(DataFrameError::invalid_sql(
            "Select at least one sample table"
        ));
    }
    Ok(tables)
}

fn sample_target_name(
    catalog: Option<&str>,
    schema: Option<&str>,
    leaf: &str,
) -> exn::Result<String, DataFrameError> {
    let components = catalog.into_iter().chain(schema).chain([leaf]);
    let mut name = String::new();
    for part in components {
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            exn::bail!(DataFrameError::invalid_sql(
                "Invalid sample destination identifier"
            ));
        }
        if !name.is_empty() {
            name.push('.');
        }
        name.push_str(part);
    }
    Ok(name)
}

fn sample_child(
    path: &str,
    leaf: &str,
    format: &SinkFormat,
) -> exn::Result<String, DataFrameError> {
    let child = if *format == SinkFormat::Goose {
        format!("{leaf}.goose")
    } else {
        leaf.to_owned()
    };
    safe_child(path, &child).map_err(DataFrameError::from_io)
}

fn require_compatible_format(
    requested: Option<&SinkFormat>,
    inferred: &SinkFormat,
) -> exn::Result<(), DataFrameError> {
    if requested.is_some_and(|format| format != inferred) {
        exn::bail!(DataFrameError::invalid_sql(
            "Sample format does not match the destination"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows_for(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
        let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
            panic!("{sql} did not return rows");
        };
        batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows).map(|row| {
                    batch
                        .columns
                        .iter()
                        .map(|col| col.get_scalar(row))
                        .collect()
                })
            })
            .collect()
    }

    #[test]
    fn builtin_sample_catalog_lists_names_and_rejects_writes() {
        let mut ctx = SessionContext::new();
        assert!(rows_for(&mut ctx, "SHOW TABLES").is_empty());
        assert_eq!(
            rows_for(&mut ctx, "SHOW DATABASES"),
            vec![vec![
                ScalarValue::Utf8("sample".into()),
                ScalarValue::Utf8("sample".into()),
                ScalarValue::Utf8("sample://*".into()),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false)
            ]]
        );
        let all = rows_for(&mut ctx, "SHOW TABLES FROM sample");
        let mut total = 0;
        for ds in SampleDataset::ALL {
            let ns = ds.as_str();
            let scoped = rows_for(&mut ctx, &format!("SHOW TABLES FROM sample.{ns}"));
            assert_eq!(scoped.len(), ds.tables().len());
            for table in ds.tables() {
                let row = vec![
                    ScalarValue::Utf8((*table).into()),
                    ScalarValue::Utf8(ns.into()),
                ];
                assert!(scoped.contains(&row) && all.contains(&row));
            }
            total += scoped.len();
        }
        assert_eq!(all.len(), total);
        assert!(
            ctx.execute_etl_sql("SHOW TABLES FROM sample.missing")
                .is_err()
        );
        assert_eq!(
            rows_for(&mut ctx, "SELECT COUNT(*) FROM SAMPLE.TPCH.LINEITEM")[0][0],
            ScalarValue::Int64(60_000)
        );
        for sql in [
            "CREATE TABLE sample.tpch.new_table (id INT)",
            "CREATE TEMP TABLE sample.tpch.tmp AS SELECT 1",
            "CREATE TABLE IF NOT EXISTS sample.tpch.orders AS SELECT 1",
            "INSERT INTO sample.tpch.lineitem VALUES (1)",
            "COPY (SELECT 1) TO 'sample.tpch.lineitem'",
            "COPY (SELECT 1) TO 'sample://tpch/lineitem'",
            "DROP TABLE IF EXISTS sample.tpch.missing",
            "OPTIMIZE TABLE sample.tpch.lineitem",
            "CALL load_sample('telemetry', table='users', catalog='sample')",
        ] {
            let error = ctx.execute_etl_sql(sql).unwrap_err();
            assert!(error.message.contains("read-only"), "{sql}: {error}");
        }
        assert!(rows_for(&mut ctx, "SHOW TABLES").is_empty());
    }

    #[test]
    fn sample_queries_use_session_tables_and_explicit_mounts_first() {
        let mut ctx = SessionContext::new();
        let builtin = rows_for(&mut ctx, "CALL tpch(6)");
        assert!(!builtin[0][0].is_null());
        ctx.execute_etl_sql(
            "CREATE TEMP TABLE lineitem AS SELECT * FROM sample.tpch.lineitem WHERE FALSE",
        )
        .unwrap();
        assert!(rows_for(&mut ctx, "CALL tpch(6)")[0][0].is_null());
        ctx.execute_etl_sql("DROP TABLE lineitem").unwrap();
        ctx.edit_workspace(r#"mount tiny sample "sample://tpch?sf=0"; use tiny"#)
            .unwrap();
        assert!(rows_for(&mut ctx, "CALL tpch(6)")[0][0].is_null());
        ctx.edit_workspace(r#"unmount tiny; mount sample sample "sample://market""#)
            .unwrap();
        assert!(
            ctx.execute_etl_sql("SELECT * FROM sample.tpch.lineitem")
                .is_err()
        );
        assert!(ctx.execute_etl_sql("CALL tpch(6)").is_err());
        assert!(!rows_for(&mut ctx, "SELECT * FROM sample.trades LIMIT 1").is_empty());
        ctx.edit_workspace("unmount sample").unwrap();
        assert_eq!(rows_for(&mut ctx, "CALL tpch(6)"), builtin);
    }

    #[test]
    fn workspace_preserves_implicit_sample_and_requires_delegated_credentials() {
        let mut ctx = SessionContext::new();
        ctx.edit_workspace("use sample.tpch").unwrap();
        ctx.edit_workspace("unmount sample").unwrap();
        assert_eq!(ctx.workspace().database.as_deref(), Some("sample.tpch"));
        assert_eq!(
            rows_for(&mut ctx, r#"SELECT COUNT(*) FROM sample."TPCH"."LINEITEM""#)[0][0],
            ScalarValue::Int64(60000)
        );
        for (kind, uri, auth) in [
            ("iceberg_rest", "https://catalog.example", "passthrough"),
            ("goose", "s3://example/db.goose", "oidc_sts"),
        ] {
            ctx.edit_workspace(&format!(
                r#"mount remote {kind} "{uri}" {{ auth = auth.{auth} }}"#
            ))
            .unwrap();
            let read = ctx.inspect_mount_table("remote", None, "events", "remote.events");
            assert_eq!(read.err().unwrap().code, goose_ir::ErrorCode::AuthRequired);
            let drop = ctx.drop_mounted_table("remote.events", true, false);
            assert_eq!(drop.unwrap_err().code, goose_ir::ErrorCode::AuthRequired);
        }
    }

    #[test]
    fn writable_sample_alias_shadows_the_builtin_until_detach() {
        let path = std::env::temp_dir().join(format!("{}.goose", goose_io::new_run_id()));
        let mut ctx = SessionContext::new();
        ctx.edit_workspace(&format!(r#"mount sample goose "{}""#, path.display()))
            .unwrap();
        ctx.execute_etl_sql("CREATE TABLE sample.local_data AS SELECT 17 AS id")
            .unwrap();
        assert_eq!(
            rows_for(&mut ctx, "SELECT id FROM sample.local_data")[0][0],
            ScalarValue::Int64(17)
        );
        ctx.execute_etl_sql("DROP TABLE sample.local_data").unwrap();
        ctx.edit_workspace("unmount sample").unwrap();
        assert_eq!(
            rows_for(&mut ctx, "SELECT COUNT(*) FROM sample.tpch.lineitem")[0][0],
            ScalarValue::Int64(60_000)
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn sample_import_preflights_conflicts_and_respects_target_options() {
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql("CREATE TEMP TABLE a_nation_b AS SELECT 99 AS n")
            .unwrap();
        let load = "CALL dbgen(0.01, tables = ('region', 'nation'), prefix = 'a_', suffix = '_b'";
        let err = ctx.execute_etl_sql(&format!("{load})")).unwrap_err();
        assert!(err.message.contains("a_nation_b"));
        assert!(!ctx.catalog().contains_key("a_region_b"));

        let results = rows_for(&mut ctx, &format!("{load}, if_not_exists = true)"));
        assert_eq!(results[0][1], ScalarValue::Int64(5));
        assert_eq!(results[1][4].to_string(), "skipped");
        assert_eq!(
            rows_for(&mut ctx, "SELECT n FROM a_nation_b"),
            vec![vec![ScalarValue::Int64(99)]]
        );

        let results = rows_for(
            &mut ctx,
            &format!("{load}, overwrite => true, format = 'memory')"),
        );
        assert_eq!(results[1][1], ScalarValue::Int64(25));
        assert_eq!(
            rows_for(&mut ctx, "SELECT count(*) FROM a_nation_b")[0][0],
            ScalarValue::Int64(25)
        );
        ctx.edit_workspace(r#"mount tpch sample "tpch" {sf=0.01 seed=42}; use tpch"#)
            .unwrap();
        let err = ctx
            .execute_etl_sql("CALL dbgen(0.01, prefix = 'missing_')")
            .unwrap_err();
        assert!(err.message.contains("read-only mount"));
        assert!(ctx.table_schema("missing_region").is_none());
        let err = ctx.execute_etl_sql("CALL dbgen(0.01, table = 'region', prefix = 'other_', DATABASE = TPCH, temp = true)").unwrap_err();
        assert!(err.message.contains("read-only mount"));
        let err = ctx
            .execute_etl_sql("CALL load_sample('market', schema = custom, temp = true)")
            .unwrap_err();
        assert!(err.message.contains("read-only mount"));
        let rows = rows_for(&mut ctx, "CALL load_sample('market', temp = true)");
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows_for(&mut ctx, "SELECT count(*) FROM instruments")[0][0],
            ScalarValue::Int64(64)
        );
    }

    #[test]
    fn sample_scan_functions_and_zero_scale_work_under_confined_policy() {
        let mut ctx = SessionContext::new()
            .with_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
        for (sql, expected) in [
            (
                "SELECT count(*) FROM sample('telemetry', 'events', sf => 0)",
                0,
            ),
            (
                "SELECT count(*) FROM tpch('lineitem', scale_factor = 0.01, seed => 42)",
                60_000,
            ),
            ("SELECT count(*) FROM sample_datasets()", 3),
            ("SELECT count(*) FROM tpch_queries()", 22),
            ("SELECT count(*) FROM sample_queries()", 30),
            ("SELECT count(*) FROM sample_queries('market')", 4),
        ] {
            assert_eq!(rows_for(&mut ctx, sql)[0][0], ScalarValue::Int64(expected));
        }
        assert!(
            ctx.execute_etl_sql("SELECT * FROM tpch('region', sf => 1001)")
                .is_err()
        );
        assert!(
            ctx.execute_etl_sql("CALL dbgen(0, location = '/tmp/sample-write-denied')")
                .is_err()
        );
        assert!(ctx.catalog().is_empty());
    }

    #[test]
    fn sample_load_writes_goose_directory_and_single_parquet_targets() {
        let mut ctx = SessionContext::new();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let path = dir.join("dataset.goose");
        let results = rows_for(
            &mut ctx,
            &format!(
                "CALL dbgen(0.01, tables = ('region', 'nation'), location = '{}')",
                path.display()
            ),
        );
        assert_eq!(results[1][2].to_string(), "goose");
        let mut reopened = SessionContext::open_goose(&path).unwrap();
        assert_eq!(
            rows_for(&mut reopened, "SELECT count(*) FROM nation")[0][0],
            ScalarValue::Int64(25)
        );
        let path = dir.join("single.parquet");
        let results = rows_for(
            &mut ctx,
            &format!(
                "CALL dbgen(0.01, table = 'region', prefix = 'pq_', location = '{}')",
                path.display()
            ),
        );
        assert_eq!(results[0][2].to_string(), "parquet");
        assert!(path.is_file());

        let root = dir.join("warehouse");
        let results = rows_for(
            &mut ctx,
            &format!(
                "CALL dbgen(0.01, table = 'region', prefix = 'lake_', location = '{}')",
                root.display()
            ),
        );
        assert_eq!(results[0][2].to_string(), "iceberg");
        assert_eq!(
            rows_for(&mut ctx, "SELECT count(*) FROM lake_region")[0][0],
            ScalarValue::Int64(5)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sample_load_rejects_invalid_destinations_and_qualifies_active_database() {
        let mut ctx = SessionContext::new();
        for sql in [
            "CALL dbgen(0, table = 'region', format = 'parquet')",
            "CALL dbgen(0, table = 'region', database = MISSING)",
        ] {
            assert!(ctx.execute_etl_sql(sql).is_err(), "{sql}");
        }
        assert!(ctx.catalog().is_empty());

        let root = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&root).unwrap();
        let container = root.join("dataset.goose");
        ctx.edit_workspace(&format!(
            r#"mount container goose "{}"; use container"#,
            container.display()
        ))
        .unwrap();
        assert!(
            ctx.execute_etl_sql("CALL dbgen(0, table = 'region', schema = alternate)")
                .unwrap_err()
                .message
                .contains("no writable default location")
        );
        assert!(!container.exists());

        ctx.edit_workspace(&format!(
            r#"mount lake directory "{}"; mount tpch sample "sample://tpch"; use lake"#,
            root.display()
        ))
        .unwrap();
        let rows = rows_for(&mut ctx, "CALL dbgen(0, table = 'region', schema = TPCH)");
        assert_eq!(rows[0][0].to_string(), "lake.tpch.region");
        assert!(root.join("tpch/region/metadata").is_dir());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn sample_import_preflights_all_physical_target_conflicts() {
        let mut ctx = SessionContext::new();
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&root).unwrap();
        let file = root.join("sample.parquet");
        let start = "CALL dbgen(0, tables = ('region', 'nation')";
        let sql = format!("{start}, location = '{}')", file.display());
        assert!(
            ctx.execute_etl_sql(&sql)
                .unwrap_err()
                .message
                .contains("single file")
        );
        assert!(!file.exists());

        let load = format!("{start}, location = '{}'", root.display());
        let nation = root.join("nation");
        std::fs::write(&nation, "existing file").unwrap();
        let err = ctx
            .execute_etl_sql(&format!("{load}, overwrite = true)"))
            .unwrap_err();
        assert!(err.message.contains("not a directory"));
        assert!(!root.join("region").exists());
        assert_eq!(std::fs::read_to_string(&nation).unwrap(), "existing file");

        std::fs::remove_file(&nation).unwrap();
        std::fs::create_dir_all(nation.join("metadata")).unwrap();
        let err = ctx.execute_etl_sql(&format!("{load})")).unwrap_err();
        assert!(err.message.contains("nation") && err.message.contains("already exists"));
        assert!(!root.join("region").exists());
        assert!(ctx.catalog().is_empty());
        let rows = rows_for(&mut ctx, &format!("{load}, if_not_exists = true)"));
        assert_eq!(rows[0][4].to_string(), "loaded");
        assert_eq!(rows[1][4].to_string(), "skipped");
        std::fs::remove_dir_all(root).unwrap();
    }
}
