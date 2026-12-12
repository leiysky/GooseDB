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

use std::sync::Arc;

use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_vector::RowVector;

use super::SessionContext;
use super::SqlOutput;
use super::TableStorageOwnership;
use super::ddl_status_output;
use super::registration::directory_sink_target;
use super::registration::infer_storage_ownership;
use super::rows_output;
use super::runtime::location_within_directory;
use crate::error::DataFrameError;

struct EmptyTableSpec<'a> {
    name: &'a str,
    schema: &'a Schema,
    partition_by: &'a [String],
    location: &'a str,
    options: &'a goose_ir::SinkOptions,
    or_replace: bool,
    if_not_exists: bool,
}

impl SessionContext {
    /// Executes a bound metadata or DDL statement with an optional virtual-table schema lookup.
    pub fn execute_direct_ddl_or_metadata(
        &mut self,
        statement: SqlStatement,
        virtual_table_schema: impl FnOnce(&str) -> Option<Schema>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        self.validate_statement_location(&statement)?;
        if self.read_only
            && matches!(
                &statement,
                SqlStatement::CreateTable { .. } | SqlStatement::DropTable { .. }
            )
        {
            exn::bail!(DataFrameError::access_denied(
                "Mutating SQL is disabled for this session"
            ));
        }
        match statement {
            metadata @ (SqlStatement::ShowTables | SqlStatement::DescribeTable { .. }) => {
                let (batches, schema) = self.metadata_batches(metadata, virtual_table_schema)?;
                Ok(rows_output(batches, schema))
            }
            SqlStatement::CreateTable {
                name,
                temporary,
                schema,
                partition_by,
                location,
                format,
                format_version,
                mut options,
                or_replace,
                if_not_exists,
                ..
            } => {
                let msg = if temporary {
                    let mode = if or_replace {
                        goose_ir::SinkWriteMode::Overwrite
                    } else {
                        goose_ir::SinkWriteMode::ErrorIfExists
                    };
                    let name = self.write_temp_table(&name, schema, Vec::new(), mode)?;
                    format!("Created temporary table '{name}'")
                } else if format == SinkFormat::Goose {
                    let table = self
                        .mounted_goose_table_name(&name, &location)
                        .unwrap_or(&name);
                    let credentials = self
                        .credentials_for_sink(&location, Some(&name))
                        .map_err(DataFrameError::from_io)?;
                    let created = goose_io::GooseDb::create_table_at_with_options(
                        &location,
                        table,
                        &schema,
                        or_replace,
                        credentials.clone(),
                        goose_io::GooseWriteOptions::from_sink_options(&options),
                    );
                    let msg = match created {
                        Ok(()) => format!("Created table '{name}' at {location}"),
                        Err(e) if if_not_exists && e.code == goose_ir::ErrorCode::CasConflict => {
                            let database =
                                goose_io::GooseDb::inspect_location(&location, credentials)
                                    .map_err(DataFrameError::from_io)?;
                            match database.open_table(&name, Some(table)) {
                                Ok(_) => {}
                                Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => {
                                    return Err(DataFrameError::from_io(e));
                                }
                                Err(error) => return Err(DataFrameError::from_io(error)),
                            }
                            format!("Table '{name}' already exists; registered")
                        }
                        Err(e) => return Err(DataFrameError::from_io(e)),
                    };
                    if !self.invalidate_goose_mount(&location) {
                        self.refresh_goose_table(
                            &name,
                            &SinkSpec::new(&location, format, goose_ir::SinkWriteMode::Append),
                        )?;
                    }
                    msg
                } else if matches!(format, SinkFormat::Custom(_)) {
                    let spec = SinkSpec {
                        target_path: location.clone(),
                        table_name: Some(name.clone()),
                        format,
                        write_mode: if or_replace {
                            goose_ir::SinkWriteMode::Overwrite
                        } else {
                            goose_ir::SinkWriteMode::ErrorIfExists
                        },
                        partition_by,
                        options,
                    };
                    self.validate_sink_write(&spec, &schema)?;
                    let credentials = self
                        .credentials_for_sink(&location, Some(&name))
                        .map_err(DataFrameError::from_io)?;
                    let cfg = goose_io::sink::sink_spec_to_config(&spec)
                        .with_credentials(credentials)
                        .with_format_registry(Arc::clone(self.format_registry()));
                    let msg = match goose_io::commit_sink(&cfg, &schema, Vec::new()) {
                        Ok(_) => format!("Created table '{name}' at {location}"),
                        Err(err)
                            if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict =>
                        {
                            format!("Table '{name}' already exists; registered")
                        }
                        Err(err) => return Err(DataFrameError::from_io(err)),
                    };
                    self.clear_adhoc_sources();
                    self.refresh_sink_table(&name, &spec)?;
                    msg
                } else {
                    options.format_version = Some(format_version);
                    self.execute_create_table_ddl(EmptyTableSpec {
                        name: &name,
                        schema: &schema,
                        partition_by: &partition_by,
                        location: &location,
                        options: &options,
                        or_replace,
                        if_not_exists,
                    })?
                };
                ddl_status_output(&msg)
            }
            SqlStatement::DropTable {
                name,
                temporary,
                if_exists,
                purge,
            } => {
                let msg = self.execute_drop_table_ddl(&name, if_exists, purge, temporary)?;
                ddl_status_output(&msg)
            }
            SqlStatement::NoOp { message } => ddl_status_output(&message),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Expected a metadata or DDL statement"
            )),
        }
    }

    pub(crate) fn validate_sink_write(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_sink_location(spec)?;
        let fallback_iceberg_goose = self.is_existing_goose_iceberg_sink(spec, schema)?;
        Self::validate_storage_options(&spec.format, &spec.options, schema, fallback_iceberg_goose)
    }

    fn is_existing_goose_iceberg_sink(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
    ) -> exn::Result<bool, DataFrameError> {
        if spec.format != SinkFormat::Iceberg
            || spec
                .options
                .format_options
                .contains_key("write.format.default")
        {
            return Ok(false);
        }
        let only_goose_valid = !goose_io::is_remote_uri(&spec.target_path)
            || (goose_io::AdaptiveEncoderConfig::from_sink_options(&spec.options)
                .validate_for_schema(schema)
                .is_err()
                && goose_io::GooseWriteOptions::from_sink_options(&spec.options)
                    .validate_for_schema(schema)
                    .is_ok());
        if !only_goose_valid {
            return Ok(false);
        }
        let creds = self
            .credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
            .map_err(DataFrameError::from_io)?;
        Ok(
            goose_io::iceberg::writer::resolve_existing_iceberg_write_format(
                &spec.target_path,
                &creds,
                spec.options.iceberg_catalog.as_ref(),
            )
            .map_err(DataFrameError::from_io)?
                == Some(goose_io::iceberg::metadata::IcebergDataFormat::Goose),
        )
    }

    fn validate_storage_options(
        format: &SinkFormat,
        options: &goose_ir::SinkOptions,
        schema: &Schema,
        fallback_iceberg_goose: bool,
    ) -> exn::Result<(), DataFrameError> {
        match format {
            SinkFormat::Goose => goose_io::GooseWriteOptions::from_sink_options(options)
                .validate_for_schema(schema)
                .map_err(DataFrameError::from_io),
            SinkFormat::Iceberg
                if options
                    .format_options
                    .get("write.format.default")
                    .map_or(fallback_iceberg_goose, |v| v.eq_ignore_ascii_case("goose")) =>
            {
                goose_io::GooseWriteOptions::from_sink_options(options)
                    .validate_for_schema(schema)
                    .map_err(DataFrameError::from_io)
            }
            SinkFormat::Parquet | SinkFormat::Iceberg => {
                goose_io::AdaptiveEncoderConfig::from_sink_options(options)
                    .validate_for_schema(schema)
                    .map_err(DataFrameError::from_io)
            }
            SinkFormat::Csv | SinkFormat::Jsonl | SinkFormat::Memory
                if !options.column_options.is_empty() =>
            {
                Err(DataFrameError::invalid_sql(format!(
                    "{format} does not support column ENCODING/COMPRESSION"
                ))
                .into())
            }
            _ => Ok(()),
        }
    }

    pub(super) fn validate_sink_location(
        &self,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        self.ensure_writable()?;
        spec.options
            .validate_format_options(&spec.format)
            .map_err(DataFrameError::from)?;
        if spec.format == SinkFormat::Memory {
            return Ok(());
        }
        self.validate_write_mount(spec.table_name.as_deref())?;
        self.validate_write_location(&spec.target_path)?;
        if spec
            .format
            .custom_driver()
            .is_some_and(|driver| self.format_driver(driver).is_none())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Custom sink format driver is not registered"
            ));
        }
        Ok(())
    }

    pub(super) fn validate_write_mount(
        &self,
        name: Option<&str>,
    ) -> exn::Result<(), DataFrameError> {
        if let Some((mount, _, _)) = name.and_then(|name| self.runtime_mount_for_table(name)) {
            mount
                .check_caller(self.caller.as_ref())
                .map_err(DataFrameError::from_io)?;
            if !mount.read_only {
                return Ok(());
            }
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to a read-only mount"
            ));
        }
        Ok(())
    }

    pub(crate) fn ensure_writable(&self) -> exn::Result<(), DataFrameError> {
        if self.read_only {
            exn::bail!(DataFrameError::invalid_sql(
                "Read-only SQL session: writes are disabled"
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_write_location(
        &self,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        let catalog_target = location
            .trim()
            .to_ascii_lowercase()
            .strip_prefix("sample.")
            .and_then(|name| name.split_once('.'))
            .is_some_and(|(dataset, table)| {
                goose_io::sample::SampleDataset::ALL
                    .iter()
                    .any(|ds| ds.as_str() == dataset)
                    && !table.is_empty()
                    && table
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            });
        if goose_io::is_sample_uri(location)
            || (catalog_target && self.runtime.mounts().get("sample").is_none())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to the read-only sample catalog"
            ));
        }
        if self
            .runtime
            .mounts()
            .iter()
            .any(|mount| mount.read_only && location_within_directory(&mount.source, location))
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to a read-only mount"
            ));
        }
        self.location_policy()
            .check_write_path(location)
            .map_err(DataFrameError::from_io)
    }

    pub fn validate_statement_location(
        &self,
        statement: &SqlStatement,
    ) -> exn::Result<(), DataFrameError> {
        let table = match statement {
            SqlStatement::CreateTable {
                name,
                temporary: false,
                ..
            } => Some(name.as_str()),
            SqlStatement::Query(LogicalPlan::Sink { spec, .. })
            | SqlStatement::Explain {
                plan: LogicalPlan::Sink { spec, .. },
                ..
            } if spec.format != SinkFormat::Memory => spec.table_name.as_deref(),
            _ => None,
        };
        self.validate_write_mount(table)?;

        match statement {
            SqlStatement::CreateTable {
                format,
                options,
                schema,
                ..
            } => {
                options
                    .validate_format_options(format)
                    .map_err(DataFrameError::from)?;
                Self::validate_storage_options(format, options, schema, false)?;
            }
            SqlStatement::Query(LogicalPlan::Sink { spec, input })
            | SqlStatement::Explain {
                plan: LogicalPlan::Sink { spec, input },
                ..
            } => {
                spec.options
                    .validate_format_options(&spec.format)
                    .map_err(DataFrameError::from)?;
                let schema = input.schema();
                let fallback_iceberg_goose = self.is_existing_goose_iceberg_sink(spec, &schema)?;
                Self::validate_storage_options(
                    &spec.format,
                    &spec.options,
                    &schema,
                    fallback_iceberg_goose,
                )?;
            }
            _ => {}
        }
        let check = |location: &str| self.validate_write_location(location);
        match statement {
            SqlStatement::CreateTable {
                temporary: true, ..
            } => (),
            SqlStatement::Query(LogicalPlan::Sink { spec, .. })
            | SqlStatement::Explain {
                plan: LogicalPlan::Sink { spec, .. },
                ..
            } if spec.format == SinkFormat::Memory => (),
            SqlStatement::CreateTable { location, .. }
            | SqlStatement::Query(LogicalPlan::Sink {
                spec:
                    SinkSpec {
                        target_path: location,
                        ..
                    },
                ..
            })
            | SqlStatement::Explain {
                plan:
                    LogicalPlan::Sink {
                        spec:
                            SinkSpec {
                                target_path: location,
                                ..
                            },
                        ..
                    },
                analyze: true,
                ..
            } => check(location)?,
            _ => {}
        }
        Ok(())
    }

    fn execute_create_table_ddl(
        &mut self,
        spec: EmptyTableSpec<'_>,
    ) -> exn::Result<String, DataFrameError> {
        let EmptyTableSpec {
            name,
            schema,
            partition_by,
            location,
            options,
            or_replace,
            if_not_exists,
        } = spec;
        let creds = self
            .credentials_for_sink(location, Some(name))
            .map_err(DataFrameError::from_io)?;
        match goose_io::IcebergTableWriter::create_empty_table_with_options(
            location,
            schema,
            partition_by,
            options,
            or_replace,
            &creds,
        ) {
            Ok(_) => {}
            Err(err) if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict => {
                if options.iceberg_catalog.is_some() {
                    if self
                        .mounted_table(name)
                        .map_err(DataFrameError::from_io)?
                        .is_some()
                    {
                        return Ok(format!("Table '{name}' already exists; skipped"));
                    }
                    return Err(DataFrameError::from_io(err));
                }
                self.register_iceberg_location(name, location, None, creds)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        }
        if options.iceberg_catalog.is_some() {
            self.clear_adhoc_sources();
        } else {
            self.register_iceberg_location(name, location, None, creds)?;
        }
        Ok(format!("Created table '{name}' at {location}"))
    }

    /// Drops a table belonging to a writable attached database.
    pub fn drop_mounted_table(
        &mut self,
        name: &str,
        if_exists: bool,
        purge: bool,
    ) -> exn::Result<Option<String>, DataFrameError> {
        let _context = self.enter_context();
        let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        mount
            .check_caller(self.caller.as_ref())
            .map_err(DataFrameError::from_io)?;
        if mount.read_only {
            exn::bail!(DataFrameError::access_denied(
                "Cannot modify a read-only mounted table"
            ));
        }
        if mount.kind == goose_io::mounts::MountKind::Directory {
            let resolved = self
                .inspect_mount_table(&mount.alias, namespace, table, name)
                .map_err(DataFrameError::from_io)?;
            let Some(resolved) = resolved else {
                return Ok(None);
            };
            if !purge {
                exn::bail!(DataFrameError::invalid_sql(
                    "Directory-mounted tables mirror storage entries. Use DROP TABLE ... PURGE or unmount the directory in your workspace"
                ));
            }
            if goose_io::same_storage_location(&mount.source, &resolved.location)
                || !location_within_directory(&mount.source, &resolved.location)
            {
                exn::bail!(DataFrameError::invalid_sql(
                    "Refusing to purge storage outside or at the mount root"
                ));
            }
            self.location_policy()
                .check_write_path(&resolved.location)
                .map_err(DataFrameError::from_io)?;
            let target = directory_sink_target(&resolved).map_err(DataFrameError::from_io)?;
            let ownership = infer_storage_ownership(resolved.source.as_ref(), target.as_ref());
            let purged = self.purge_table_storage(name, &ownership, &resolved.credentials);
            self.unregister_sinks_at(|path| {
                goose_io::same_storage_location(path, &resolved.location)
            });
            self.clear_adhoc_sources();
            purged?;
            return Ok(Some(format!("Dropped and purged table '{name}'")));
        }
        if mount.kind != goose_io::mounts::MountKind::Goose {
            return Ok(None);
        }
        if purge {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot purge a table from a database file"
            ));
        }
        self.location_policy()
            .check_write_path(&mount.source)
            .map_err(DataFrameError::from_io)?;
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(DataFrameError::from_io)?;
        match goose_io::GooseDb::drop_table_at(&mount.source, table, credentials) {
            Ok(()) => {}
            Err(err) if if_exists && err.code == goose_ir::ErrorCode::TableNotFound => {
                return Ok(Some(format!("Table '{name}' does not exist; skipped")));
            }
            Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => {
                exn::bail!(DataFrameError::table_not_found(
                    self.missing_table_message(name)
                ));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        }
        let location = mount.source.clone();
        self.invalidate_goose_mount(&location);
        Ok(Some(format!("Dropped table '{name}'")))
    }

    fn execute_drop_table_ddl(
        &mut self,
        name: &str,
        if_exists: bool,
        purge: bool,
        temporary: bool,
    ) -> exn::Result<String, DataFrameError> {
        if !temporary && let Some(message) = self.drop_mounted_table(name, if_exists, purge)? {
            return Ok(message);
        }
        let canonical = self.catalog.get_key_value(name).map(|(key, _)| key.clone());
        let Some(canonical) = canonical else {
            if if_exists {
                return Ok(format!("Table '{name}' does not exist; skipped"));
            }
            let message = if temporary {
                format!("Temporary table '{name}' not found")
            } else {
                self.missing_table_message(name)
            };
            exn::bail!(DataFrameError::table_not_found(message));
        };
        if temporary
            && self
                .sink_targets
                .get(&canonical)
                .is_none_or(|t| t.format != SinkFormat::Memory)
        {
            if if_exists {
                return Ok(format!("Temporary table '{name}' does not exist; skipped"));
            }
            exn::bail!(DataFrameError::table_not_found(format!(
                "Temporary table '{name}' not found"
            )));
        }
        if let Some(target) = self
            .sink_targets
            .get(&canonical)
            .filter(|target| target.format == SinkFormat::Goose)
        {
            if purge {
                exn::bail!(DataFrameError::invalid_sql(
                    "Goose tables share a database file. Use DROP TABLE, then compact the database to reclaim space"
                ));
            }
            let credentials = self
                .credentials_for_sink(&target.path, Some(&canonical))
                .map_err(DataFrameError::from_io)?;
            let table = target.options.goose_table.as_deref().unwrap_or(&canonical);
            goose_io::GooseDb::drop_table_at(&target.path, table, credentials)
                .map_err(DataFrameError::from_io)?;
            self.unregister_table(&canonical);
            self.clear_adhoc_sources();
            return Ok(format!("Dropped table '{canonical}'"));
        }
        let ownership = self.table_storage.get(&canonical).cloned().unwrap_or(
            TableStorageOwnership::PinnedOrExternal {
                reason: "tables without tracked physical storage",
            },
        );
        let credentials = if purge {
            let source = &self.catalog[&canonical];
            let credentials = goose_io::credentials::StorageCredentials::from_wire_entries(
                source.storage_credentials_wire(),
            )
            .map_err(DataFrameError::from_io)?;
            if credentials.is_empty() {
                self.default_credentials()
            } else {
                credentials.with_location_policy(self.location_policy().clone())
            }
        } else {
            Default::default()
        };
        if purge {
            let purged = self.purge_table_storage(&canonical, &ownership, &credentials);
            self.clear_adhoc_sources();
            if let Err(error) = purged {
                if !matches!(
                    error.code,
                    goose_ir::ErrorCode::AccessDenied | goose_ir::ErrorCode::InvalidSql
                ) {
                    self.unregister_table(&canonical);
                }
                return Err(error);
            }
        }
        self.unregister_table(&canonical);
        self.clear_adhoc_sources();
        Ok(if purge {
            format!("Dropped and purged table '{canonical}'")
        } else {
            format!("Dropped table '{canonical}'")
        })
    }

    fn purge_table_storage(
        &self,
        name: &str,
        ownership: &TableStorageOwnership,
        credentials: &goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        match ownership {
            TableStorageOwnership::PinnedOrExternal { reason } => {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "DROP TABLE '{name}' PURGE is not supported for {reason}"
                )));
            }
            TableStorageOwnership::Directory { location } => {
                self.validate_write_location(location)?;
                if self.runtime.mounts().iter().any(|mount| {
                    mount.kind == goose_io::mounts::MountKind::Directory
                        && goose_io::same_storage_location(&mount.source, location)
                }) {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Refusing to PURGE table '{name}' whose location equals a mount root"
                    )));
                }
                goose_io::delete_location_directory(location, credentials)
                    .map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Files { paths } => {
                for path in paths {
                    self.validate_write_location(path)?;
                }
                goose_io::delete_location_files(paths, credentials).map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Memory => Ok(()),
        }
    }

    pub(super) fn sink_names_at(&self, format: SinkFormat, location: &str) -> Vec<String> {
        self.sink_targets
            .iter()
            .filter(|(_, target)| {
                target.format == format && goose_io::same_storage_location(&target.path, location)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(super) fn invalidate_goose_mount(&mut self, location: &str) -> bool {
        let mounted = self.runtime.mounts().iter().any(|mount| {
            mount.kind == goose_io::mounts::MountKind::Goose
                && goose_io::same_storage_location(&mount.source, location)
        });
        if mounted {
            for name in self.sink_names_at(SinkFormat::Goose, location) {
                self.unregister_table(&name);
            }
            self.clear_adhoc_sources();
        }
        mounted
    }

    pub(super) fn refresh_committed_sink(
        &mut self,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        if spec.options.iceberg_catalog.is_some() {
            self.clear_adhoc_sources();
            return Ok(());
        }
        if spec.format == SinkFormat::Goose && self.invalidate_goose_mount(&spec.target_path) {
            return Ok(());
        }
        if let Some(table_name) = &spec.table_name {
            return self.refresh_sink_table(table_name, spec);
        }
        Ok(())
    }

    fn refresh_goose_table(
        &mut self,
        table_name: &str,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        let db = goose_io::GooseDb::inspect_location(
            &spec.target_path,
            self.credentials_for_sink(&spec.target_path, Some(table_name))
                .map_err(DataFrameError::from_io)?,
        )
        .map_err(DataFrameError::from_io)?;
        let source = db
            .open_table(
                table_name,
                Some(spec.options.goose_table.as_deref().unwrap_or(table_name)),
            )
            .map_err(DataFrameError::from_io)?;
        let mut options = source.write_options().to_sink_options();
        options.goose_table.clone_from(&spec.options.goose_table);
        self.register_table_with_sink_target(
            table_name,
            Arc::new(source),
            Some(SinkTableTarget {
                path: spec.target_path.clone(),
                format: spec.format.clone(),
                partition_by: Vec::new(),
                options,
            }),
        );
        Ok(())
    }

    fn refresh_sink_table(
        &mut self,
        table_name: &str,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        let location = &spec.target_path;
        let credentials = self
            .credentials_for_sink(location, Some(table_name))
            .map_err(DataFrameError::from_io)?;
        match &spec.format {
            SinkFormat::Memory => exn::bail!(DataFrameError::invalid_sql(
                "Memory sink requires TEMP execution"
            )),
            SinkFormat::Goose => self.refresh_goose_table(table_name, spec),
            SinkFormat::Parquet => {
                self.register_parquet_locations(table_name, vec![location.clone()], credentials)?;
                if let Some(target) = self.sink_targets.get_mut(table_name) {
                    target.partition_by.clone_from(&spec.partition_by);
                    target.options.clone_from(&spec.options);
                }
                Ok(())
            }
            SinkFormat::Iceberg => {
                self.register_iceberg_location(table_name, location, None, credentials)
            }
            SinkFormat::Jsonl | SinkFormat::Csv => {
                let src = Arc::new(
                    goose_io::TextTableSource::open_locations(
                        table_name,
                        vec![location.clone()],
                        credentials,
                    )
                    .map_err(DataFrameError::from_io)?,
                );
                self.register_table_with_sink_target(
                    table_name,
                    src,
                    Some(SinkTableTarget {
                        path: location.clone(),
                        format: spec.format.clone(),
                        partition_by: spec.partition_by.clone(),
                        options: Default::default(),
                    }),
                );
                Ok(())
            }
            SinkFormat::Custom(driver) => {
                let source = goose_io::open_with_format(
                    table_name,
                    location,
                    driver,
                    &spec.options.format_options,
                    credentials,
                    self.format_registry(),
                )
                .map_err(DataFrameError::from_io)?;
                self.register_table_with_sink_target(
                    table_name,
                    source,
                    Some(SinkTableTarget {
                        path: location.clone(),
                        format: spec.format.clone(),
                        partition_by: spec.partition_by.clone(),
                        options: spec.options.clone(),
                    }),
                );
                Ok(())
            }
        }
    }
}

pub(crate) fn single_utf8_batch(
    col_name: &str,
    value: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    let schema = Schema::new(vec![goose_ir::Field::new(
        col_name,
        goose_ir::DataType::Utf8,
        false,
    )]);
    let batch = super::metadata::row_vector_from_columns(
        &schema,
        &[vec![goose_ir::ScalarValue::Utf8(value.to_string())]],
        1,
    )?;
    Ok((vec![batch], schema))
}

pub(super) fn build_ddl_status_batch(
    msg: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    single_utf8_batch("status", msg)
}

pub(super) fn ddl_status_schema() -> Schema {
    Schema::new(vec![goose_ir::Field::new(
        "status",
        goose_ir::DataType::Utf8,
        false,
    )])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_mount_rejects_named_ddl_and_sink_at_unrelated_locations() {
        let mut session = SessionContext::new();
        session
            .edit_workspace(r#"mount mounted directory "/unused/catalog" {read_only=true}"#)
            .unwrap();
        let location = "/unused/elsewhere";
        let name = "mounted.table".to_owned();
        let ddl = SqlStatement::CreateTable {
            name: name.clone(),
            temporary: false,
            schema: Schema::empty(),
            partition_by: Vec::new(),
            location: location.into(),
            format: SinkFormat::Iceberg,
            format_version: 3,
            options: Default::default(),
            or_replace: false,
            if_not_exists: false,
        };
        let mut spec = SinkSpec::new(
            location,
            SinkFormat::Parquet,
            goose_ir::SinkWriteMode::Overwrite,
        );
        spec.table_name = Some(name);
        let sink = SqlStatement::Query(LogicalPlan::Sink {
            input: Box::new(LogicalPlan::EmptyRelation {
                schema: Schema::empty(),
                produce_one_row: false,
            }),
            spec: spec.clone(),
        });
        for statement in [&ddl, &sink] {
            let error = session.validate_statement_location(statement).unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
            assert!(error.message.contains("read-only mount"));
        }
        assert!(
            session
                .validate_sink_write(&spec, &Schema::empty())
                .unwrap_err()
                .message
                .contains("read-only mount")
        );
        spec.format = SinkFormat::Memory;
        assert!(session.validate_sink_write(&spec, &Schema::empty()).is_ok());
    }

    #[test]
    fn read_only_remote_mount_rejects_every_spelling_of_its_locations() {
        let mut session = SessionContext::new();
        session
            .edit_workspace(r#"mount archive directory "s3://corp/ro" {read_only=true}"#)
            .unwrap();
        for location in [
            "s3://corp/ro",
            "s3://corp/ro/x.parquet",
            "s3a://corp/ro/x.parquet",
            "s3n://corp/ro/x.parquet",
            "S3://corp/ro/x.parquet",
            "s3://corp//ro/x.parquet",
            "s3://corp/r%6F/x.parquet",
        ] {
            let error = session.validate_write_location(location).unwrap_err();
            assert!(
                error.message.contains("read-only mount"),
                "{location}: {}",
                error.message
            );
        }
        for location in ["s3://corp/rw/x.parquet", "s3://corp/ro-sibling/x.parquet"] {
            session.validate_write_location(location).unwrap();
        }
        let error = session
            .execute_etl_sql("COPY (SELECT 1 AS a) TO 's3a://corp/ro/x.parquet'")
            .unwrap_err();
        assert!(
            error.message.contains("read-only mount"),
            "{}",
            error.message
        );
    }

    #[test]
    fn read_only_local_mount_rejects_optimize_by_location() {
        let root = std::env::temp_dir().join(format!("goose-read-only-{}", goose_io::new_run_id()));
        let table = root.join("ref").join("events");
        let mut writer = SessionContext::new();
        writer
            .execute_etl_sql(&format!(
                "CREATE TABLE events(id BIGINT) LOCATION '{}'; INSERT INTO events VALUES (1); INSERT INTO events VALUES (2)",
                table.display()
            ))
            .unwrap();
        let metadata = || {
            let mut names = std::fs::read_dir(table.join("metadata"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>();
            names.sort();
            names
        };
        let before = metadata();
        let optimize = format!("OPTIMIZE TABLE '{}'", table.display());

        let mut reader = SessionContext::new();
        reader
            .edit_workspace(&format!(
                r#"mount reference directory "{}" {{read_only=true}}"#,
                root.join("ref").display()
            ))
            .unwrap();
        let error = reader.execute_etl_sql(&optimize).unwrap_err();
        assert!(
            error.message.contains("read-only mount"),
            "{}",
            error.message
        );
        assert_eq!(metadata(), before);

        // The same statement succeeds without the read-only mount.
        writer.execute_etl_sql(&optimize).unwrap();
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn iceberg_sql_create_insert_ctas_and_optimize_with_goose_data_files() {
        use crate::sql_fixture::SqlFixture;

        let root =
            std::env::temp_dir().join(format!("goose-iceberg-goose-{}", goose_io::new_run_id()));
        let empty_tbl = root.join("events");
        let ctas_tbl = root.join("events_ctas");
        let mut session = SessionContext::new();
        session
            .execute_etl_sql(&format!(
                "CREATE TABLE events(id BIGINT, label VARCHAR) USING ICEBERG LOCATION '{}' OPTIONS (\"write.format.default\" = 'goose', encoding.id = 'for', encoding.label = 'dictionary');
                 INSERT INTO events VALUES (1, 'alpha'), (2, 'beta');
                 INSERT INTO events VALUES (3, 'gamma');",
                empty_tbl.display()
            ))
            .unwrap();

        fn count_data_files(dir: &std::path::Path) -> (usize, usize) {
            let mut goose_cnt = 0usize;
            let mut parquet_cnt = 0usize;
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    let (g, p) = count_data_files(&path);
                    goose_cnt += g;
                    parquet_cnt += p;
                } else {
                    let name = path.file_name().unwrap().to_string_lossy();
                    if name.ends_with(".goose") {
                        goose_cnt += 1;
                    } else if name.ends_with(".parquet") {
                        parquet_cnt += 1;
                    }
                }
            }
            (goose_cnt, parquet_cnt)
        }
        let goose_files = |dir: &std::path::Path| count_data_files(&dir.join("data"));

        let (g0, p0) = goose_files(&empty_tbl);
        assert!(
            g0 >= 2,
            "expected >= 2 .goose files before optimize, got {g0}"
        );
        assert_eq!(p0, 0, "expected 0 .parquet files, got {p0}");

        session
            .execute_etl_sql(&format!("OPTIMIZE TABLE '{}'", empty_tbl.display()))
            .unwrap();

        session
            .execute_etl_sql(&format!(
                "CREATE TABLE events_ctas USING ICEBERG LOCATION '{}' OPTIONS (DATA_FORMAT = 'goose') AS SELECT id, label FROM events WHERE id >= 2",
                ctas_tbl.display()
            ))
            .unwrap();
        let (g1, p1) = goose_files(&ctas_tbl);
        assert_eq!((g1, p1), (1, 0));

        let batches = session
            .fixture_query("SELECT id, label FROM events_ctas ORDER BY id")
            .unwrap()
            .collect()
            .unwrap();
        let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(total_rows, 2);

        std::fs::remove_dir_all(&root).unwrap();
    }
}
