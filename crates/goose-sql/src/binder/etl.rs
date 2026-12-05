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

use goose_ir::cast;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use syntax::CopySource;
use syntax::CreateSource;
use syntax::ParsedCopy;
use syntax::ParsedCopyFrom;
use syntax::ParsedCreate;

use super::declared_name;
use super::etl_options::infer_copy_format_from_target;
use super::etl_options::normalize_partition_cols;
use super::etl_options::validate_goose_sink;
use super::etl_options::EtlOptionBuilder;
use super::expr::alias_if_renamed;
use super::expr::bind_data_type;
use super::scan::custom_scan_uri;
use super::scope::ident_parts;
use super::scope::IdentRef;
use super::SinkTableTarget;
use super::SqlBinder;
use super::SqlStatement;
use crate::error::SqlError;
use crate::syntax::ast::ColumnDef;
use crate::syntax::ast::ObjectName;
use crate::syntax::ddl as syntax;
use crate::syntax::ddl::OptionValue;

fn copy_location((path, span): (String, crate::SourceSpan)) -> exn::Result<String, SqlError> {
    if path.trim().is_empty() {
        exn::bail!(SqlError::invalid_sql("COPY path cannot be empty").with_span(span));
    }
    Ok(path)
}

impl SqlBinder<'_> {
    pub(super) fn bind_drop_table(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        purge: bool,
        temporary: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        if names.len() != 1 {
            exn::bail!(SqlError::invalid_sql(
                "DROP TABLE requires exactly one table name"
            ));
        }
        let name = self.resolve_table_reference(&names[0])?;
        if name.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "DROP TABLE requires a non-empty table name"
            ));
        }
        self.provider.validate_table_write(&name, temporary)?;
        Ok(SqlStatement::DropTable {
            name,
            temporary,
            if_exists,
            purge,
        })
    }

    fn bind_empty_create_table(
        &self,
        name: String,
        schema: Schema,
        if_not_exists: bool,
        already_exists: bool,
        options: EtlOptionBuilder,
    ) -> exn::Result<SqlStatement, SqlError> {
        self.validate_registered_format(&options.format)?;
        if !matches!(
            options.format,
            SinkFormat::Iceberg | SinkFormat::Goose | SinkFormat::Custom(_)
        ) {
            exn::bail!(SqlError::invalid_sql(
                "Empty CREATE TABLE requires Iceberg, Goose, or a custom format"
            ));
        }
        if if_not_exists && already_exists {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{name}' already exists; skipped"),
            });
        }
        let or_replace = options.write_mode == SinkWriteMode::Overwrite;
        if !or_replace && already_exists {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{name}' already exists"
            )));
        }
        let format_version = options.options.format_version.unwrap_or(3);
        let spec = self.resolve_create_table_sink(name.clone(), &schema, or_replace, options)?;
        Ok(SqlStatement::CreateTable {
            name,
            temporary: false,
            schema,
            partition_by: spec.partition_by,
            location: spec.target_path,
            format: spec.format,
            format_version,
            options: spec.options,
            or_replace,
            if_not_exists,
        })
    }

    fn resolve_create_table_sink(
        &self,
        table_name: String,
        schema: &Schema,
        or_replace: bool,
        mut opts: EtlOptionBuilder,
    ) -> exn::Result<SinkSpec, SqlError> {
        opts.resolve_columns(schema)?;
        let target_path = self.resolve_ctas_path(
            &table_name,
            opts.location,
            or_replace || opts.write_mode == SinkWriteMode::Overwrite,
            opts.write_mode,
        )?;
        opts.options.iceberg_catalog = self.provider.iceberg_catalog_for_create(
            &table_name,
            &target_path,
            &opts.format,
            or_replace,
        )?;
        validate_goose_sink(
            &opts.format,
            &target_path,
            &opts.partition_by,
            &opts.options,
        )?;
        let partition_by =
            normalize_partition_cols(opts.partition_by.iter().map(IdentRef::from), schema)?;
        Ok(SinkSpec {
            target_path,
            table_name: Some(table_name),
            format: opts.format,
            write_mode: opts.write_mode,
            partition_by,
            options: opts.options,
        })
    }

    pub(super) fn validate_registered_format(
        &self,
        format: &SinkFormat,
    ) -> exn::Result<(), SqlError> {
        if let Some(driver) = format
            .custom_driver()
            .filter(|driver| !self.provider.has_custom_format(driver))
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unregistered format driver '{driver}'"
            )));
        }
        Ok(())
    }

    fn use_goose_default(&self, name: &str, location: Option<&str>) -> bool {
        match location {
            Some(location) => infer_copy_format_from_target(location) == SinkFormat::Goose,
            None => self.provider.default_table_format_for(name) == Some(SinkFormat::Goose),
        }
    }

    fn schema_for_etl(
        &self,
        name: &str,
        folded: &str,
    ) -> exn::Result<Option<(String, Schema)>, SqlError> {
        lookup_catalog_name(name, folded, |candidate| {
            self.provider.table_schema_checked(candidate)
        })
    }

    fn resolve_ctas_path(
        &self,
        table_name: &str,
        location: Option<String>,
        replace: bool,
        write_mode: SinkWriteMode,
    ) -> exn::Result<String, SqlError> {
        if write_mode == SinkWriteMode::ErrorIfExists
            && self.provider.catalog_table_exists(table_name)?
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{table_name}' already exists"
            )));
        }
        if let Some(path) = location.filter(|path| !path.trim().is_empty()) {
            return Ok(path);
        }
        // A warehouse name supplies one child component. Explicit locations are
        // resolved separately by commands that allow caller-selected destinations.
        if table_name == "." || table_name == ".." || table_name.contains(['/', '\\', ':', '\0']) {
            exn::bail!(SqlError::invalid_sql(
                "Invalid table name for an implicit warehouse path"
            ));
        }
        let prior_target = if replace {
            self.provider
                .sink_target_checked(table_name)?
                .map(|target| target.path)
        } else {
            None
        };
        prior_target
            .or_else(|| self.provider.default_table_location(table_name))
            .ok_or_else(|| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "CREATE TABLE '{table_name}' needs a storage target. Open goose <file.goose>, configure --warehouse <dir>, specify LOCATION '<path>', or use CREATE TEMP TABLE"
                )))
            })
    }

    pub(super) fn bind_insert(
        &mut self,
        name: &ObjectName,
        columns: &[ObjectName],
        source: &crate::syntax::ast::Query,
        overwrite: bool,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let table_name = self.resolve_table_reference(name)?;
        let target = self.resolve_insert_target(&table_name)?;
        let input_plan = self.bind_query(source)?;
        let write_mode = if overwrite {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::Append
        };
        self.plan_insert_into(table_name, target, input_plan, columns, write_mode)
    }

    fn resolve_insert_target(&self, name: &str) -> exn::Result<SinkTableTarget, SqlError> {
        self.provider.validate_table_write(name, false)?;
        if let Some(target) = self.provider.sink_target_checked(name)? {
            self.validate_registered_format(&target.format)?;
            return Ok(target);
        }
        if self.provider.catalog_table_exists(name)? {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{name}' does not have a writable sink target"
            )));
        }
        exn::bail!(SqlError::table_not_found(
            self.provider.missing_table_message(name)
        ));
    }

    fn plan_insert_into(
        &self,
        table_name: String,
        target: SinkTableTarget,
        mut input_plan: LogicalPlan,
        columns: &[ObjectName],
        write_mode: SinkWriteMode,
    ) -> exn::Result<LogicalPlan, SqlError> {
        if let Some(target_schema) = self.provider.table_schema_checked(&table_name)? {
            input_plan = align_insert_source(input_plan, &table_name, columns, &target_schema)?;
        }
        let normalized_parts = normalize_partition_cols(
            target.partition_by.iter().map(|value| IdentRef {
                value,
                quoted: true,
            }),
            &input_plan.schema(),
        )?;

        Ok(LogicalPlan::Sink {
            input: Box::new(input_plan),
            spec: SinkSpec {
                target_path: target.path,
                table_name: Some(table_name),
                format: target.format,
                write_mode,
                partition_by: normalized_parts,
                options: target.options,
            },
        })
    }

    pub(super) fn bind_copy(&mut self, copy: ParsedCopy) -> exn::Result<SqlStatement, SqlError> {
        let ParsedCopy {
            source,
            target_path,
            options: raw_options,
        } = copy;
        let target_path = copy_location(target_path)?;
        let mut options = EtlOptionBuilder::new(
            infer_copy_format_from_target(&target_path),
            false,
            SinkWriteMode::Overwrite,
        );
        options.apply(raw_options, "COPY")?;
        options.finish_format_options("COPY")?;
        if options.format == SinkFormat::Memory {
            exn::bail!(SqlError::invalid_sql(
                "COPY requires a persistent output format. Use CREATE TEMP TABLE AS for memory"
            ));
        }
        if options.options.goose_table.is_some() && options.format != SinkFormat::Goose {
            exn::bail!(SqlError::invalid_sql(
                "COPY TABLE option requires FORMAT GOOSE"
            ));
        }
        validate_goose_sink(
            &options.format,
            &target_path,
            &options.partition_by,
            &options.options,
        )?;
        self.validate_registered_format(&options.format)?;
        let input = match source {
            CopySource::Query(query) => self.bind_query(&query)?,
            CopySource::Table(id) => {
                let name = super::expr::object_name_str(&id);
                let folded = super::scope::fold_unquoted_parts(&id);
                let (table, schema) = self.schema_for_etl(&name, &folded)?.ok_or_else(|| {
                    SqlError::table_not_found(self.provider.missing_table_message(&name))
                })?;
                LogicalPlan::TableScan(TableScanSpec::new(table, schema.with_global_ids()))
            }
        };
        options.resolve_columns(&input.schema())?;
        let partition_by = normalize_partition_cols(
            options.partition_by.iter().map(IdentRef::from),
            &input.schema(),
        )?;

        let plan = LogicalPlan::Sink {
            input: Box::new(input),
            spec: SinkSpec {
                target_path,
                table_name: None,
                format: options.format,
                write_mode: options.write_mode,
                partition_by,
                options: options.options,
            },
        };
        Ok(SqlStatement::Query(plan))
    }

    pub(super) fn bind_copy_from(
        &self,
        copy: ParsedCopyFrom,
    ) -> exn::Result<SqlStatement, SqlError> {
        let mut options = std::collections::BTreeMap::new();
        let location = copy_location(copy.location)?;
        for opt in copy.options {
            let key = opt.key_text().to_ascii_lowercase();
            let OptionValue::Scalar(value) = opt.value else {
                exn::bail!(SqlError::invalid_sql(
                    "COPY FROM options require a name and a scalar value"
                ));
            };
            if options.insert(key.clone(), value.into_text()).is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate COPY FROM option '{}'",
                    key
                )));
            }
        }
        let format = options
            .remove("format")
            .ok_or_else(|| SqlError::invalid_sql("COPY FROM requires an explicit custom FORMAT"))?;
        let format = SinkFormat::from_str_or_custom(&format).map_err(SqlError::from)?;
        if format.custom_driver().is_none() {
            exn::bail!(SqlError::invalid_sql("COPY FROM requires a custom FORMAT"));
        }
        self.validate_registered_format(&format)?;
        let table_name = self.resolve_table_reference(&copy.name)?;
        let target = self.resolve_insert_target(&table_name)?;
        self.provider.validate_source_read()?;
        let source = custom_scan_uri(format.as_str(), &location, &options)?;
        let schema = self
            .provider
            .table_schema_checked(&source)?
            .ok_or_else(|| SqlError::table_not_found("Could not resolve COPY FROM source"))?;
        let input = LogicalPlan::TableScan(TableScanSpec::new(source, schema.with_global_ids()));
        let plan = self.plan_insert_into(table_name, target, input, &[], SinkWriteMode::Append)?;
        Ok(SqlStatement::Query(plan))
    }

    pub(super) fn bind_create_table(
        &mut self,
        create: ParsedCreate,
        explaining: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        let declared = create.declared_schema()?;
        let ParsedCreate {
            temporary,
            table_name,
            source,
            partition_columns: _,
            storage_span,
            options: raw_options,
            iceberg,
            column_overrides,
            or_replace,
            if_not_exists,
        } = create;
        let span = table_name.0.first().and_then(|id| id.span);
        let table_name = super::scope::fold_unquoted_parts(&table_name);
        if table_name.is_empty() {
            exn::bail!(
                SqlError::invalid_sql("CREATE TABLE requires a non-empty table name")
                    .with_span(span)
            );
        }
        let format = if iceberg {
            SinkFormat::Iceberg
        } else {
            SinkFormat::Parquet
        };
        let mode = if or_replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        };
        let mut options = EtlOptionBuilder::new(format, iceberg, mode);
        if temporary {
            if let Some(column) = column_overrides.first() {
                let mut err =
                    SqlError::invalid_sql("TEMP tables do not support ENCODING/COMPRESSION");
                err.span = Some(column.span);
                exn::bail!(err);
            }
            if iceberg || storage_span.is_some() {
                let mut err = SqlError::invalid_sql(
                    "TEMP tables do not support storage or partition options",
                );
                err.span = storage_span;
                exn::bail!(err);
            }
        }
        options.column_overrides = column_overrides;
        options.apply(raw_options, "CREATE TABLE")?;
        if temporary {
            options.format = SinkFormat::Memory;
        } else if matches!(source, CreateSource::Columns(_)) && !options.format_explicit {
            options.format = SinkFormat::Iceberg;
        }
        self.provider.validate_table_write(&table_name, temporary)?;
        if !temporary
            && !options.format_explicit
            && self.use_goose_default(&table_name, options.location.as_deref())
        {
            options.format = SinkFormat::Goose;
        }
        if !temporary
            && !options.format_explicit
            && self.provider.default_table_format_for(&table_name) == Some(SinkFormat::Iceberg)
        {
            options.format = SinkFormat::Iceberg;
        }
        options.finish_format_options("CREATE TABLE")?;
        let already_exists = self.provider.catalog_table_exists(&table_name)?;
        if temporary && if_not_exists && already_exists && !explaining {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{table_name}' already exists; skipped"),
            });
        }
        if temporary && already_exists && !or_replace && !if_not_exists {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{table_name}' already exists"
            )));
        }
        let (query, declared) = match (source, declared) {
            (CreateSource::Columns(_), Some(schema)) if temporary => {
                return Ok(SqlStatement::CreateTable {
                    location: format!("memory://{table_name}"),
                    name: table_name,
                    temporary,
                    schema,
                    partition_by: Vec::new(),
                    format: SinkFormat::Memory,
                    format_version: 0,
                    options: SinkOptions::default(),
                    or_replace,
                    if_not_exists,
                });
            }
            (CreateSource::Columns(_), Some(schema)) => {
                return self.bind_empty_create_table(
                    table_name,
                    schema,
                    if_not_exists,
                    already_exists,
                    options,
                );
            }
            (CreateSource::Query(query, _), declared) => (query, declared),
            (CreateSource::Columns(_), None) => unreachable!("empty CREATE has column definitions"),
        };
        self.validate_registered_format(&options.format)?;
        if if_not_exists && already_exists {
            if explaining {
                exn::bail!(SqlError::invalid_sql(
                    "EXPLAIN on skipped CTAS IF NOT EXISTS is not supported"
                ));
            }
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{table_name}' already exists; skipped"),
            });
        }
        let input = self.bind_query(&query)?;
        let input = if let Some(schema) = declared {
            align_ctas_schema(input, &schema)?
        } else {
            input
        };
        let spec = if temporary {
            let mut spec = SinkSpec::new(
                format!("memory://{table_name}"),
                SinkFormat::Memory,
                options.write_mode,
            );
            spec.table_name = Some(table_name);
            spec
        } else {
            self.resolve_create_table_sink(table_name, &input.schema(), or_replace, options)?
        };
        let plan = LogicalPlan::Sink {
            input: Box::new(input),
            spec,
        };
        Ok(SqlStatement::Query(plan))
    }
}

fn lookup_catalog_name<T>(
    name: &str,
    folded: &str,
    lookup: impl Fn(&str) -> exn::Result<Option<T>, SqlError>,
) -> exn::Result<Option<(String, T)>, SqlError> {
    if let Some(found) = lookup(name)? {
        return Ok(Some((name.to_owned(), found)));
    }
    if folded == name {
        return Ok(None);
    }
    Ok(lookup(folded)?.map(|found| (folded.to_owned(), found)))
}

fn align_ctas_schema(input: LogicalPlan, schema: &Schema) -> exn::Result<LogicalPlan, SqlError> {
    let source = input.schema();
    if source.len() != schema.len() {
        exn::bail!(SqlError::invalid_sql(format!(
            "CTAS declares {} columns but query produces {}",
            schema.len(),
            source.len()
        )));
    }
    let exprs = source
        .fields
        .iter()
        .zip(&schema.fields)
        .map(|(from, to)| align_expr_to_field(goose_ir::col_ref(from), &from.data_type, to))
        .collect();
    Ok(LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: schema.with_global_ids(),
    })
}

fn align_insert_source(
    input_plan: LogicalPlan,
    table_name: &str,
    columns: &[ObjectName],
    target_schema: &Schema,
) -> exn::Result<LogicalPlan, SqlError> {
    let src_schema = input_plan.schema();
    let positions: Vec<usize> = if !columns.is_empty() {
        if columns.len() != src_schema.len() {
            exn::bail!(SqlError::invalid_sql(format!(
                "INSERT column list has {} columns but source query produces {}",
                columns.len(),
                src_schema.len()
            )));
        }
        if columns.len() != target_schema.len() {
            exn::bail!(SqlError::invalid_sql(format!(
                "INSERT into '{table_name}' must supply all {} target columns (got {})",
                target_schema.len(),
                columns.len()
            )));
        }
        let mut positions = vec![usize::MAX; target_schema.len()];
        for (source, name) in columns.iter().enumerate() {
            let parts = ident_parts(name);
            let [name] = parts.as_slice() else {
                exn::bail!(SqlError::invalid_sql(
                    "INSERT requires unqualified column names"
                ));
            };
            let mut matches = target_schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, field)| name.matches(&field.name));
            let Some((target, _)) = matches.next() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Unknown INSERT target column '{}'",
                    name.value
                )));
            };
            if matches.next().is_some() || positions[target] != usize::MAX {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous INSERT target column '{}'",
                    name.value
                )));
            }
            positions[target] = source;
        }
        positions
    } else {
        if src_schema.len() != target_schema.len() {
            exn::bail!(SqlError::invalid_sql(format!(
                "INSERT into '{table_name}' column count mismatch: target has {} columns, source produces {}",
                target_schema.len(),
                src_schema.len()
            )));
        }
        let needs_align = src_schema
            .fields
            .iter()
            .zip(&target_schema.fields)
            .any(|(sf, tf)| {
                sf.name != tf.name || sf.data_type != tf.data_type || sf.nullable != tf.nullable
            });
        if !needs_align {
            return Ok(input_plan);
        }
        (0..target_schema.len()).collect()
    };

    let mut exprs = Vec::with_capacity(target_schema.len());
    let mut fields = Vec::with_capacity(target_schema.len());
    for (pos, tf) in positions.into_iter().zip(&target_schema.fields) {
        let sf = &src_schema.fields[pos];
        exprs.push(align_expr_to_field(
            goose_ir::col_ref(sf),
            &sf.data_type,
            tf,
        ));
        fields.push(tf.clone().with_id(goose_ir::next_column_id()));
    }
    Ok(LogicalPlan::Project {
        input: Box::new(input_plan),
        exprs,
        schema: Schema::new(fields),
    })
}

impl ParsedCreate {
    pub(super) fn declared_schema(&self) -> exn::Result<Option<Schema>, SqlError> {
        let columns = match &self.source {
            CreateSource::Columns(c) => Some(c.as_slice()),
            CreateSource::Query(_, c) => c.as_deref(),
        };
        let mut declared = columns.map(bind_column_defs).transpose()?.map(Schema::new);
        let fields = bind_column_defs(&self.partition_columns)?;
        if let Some(schema) = declared.as_mut() {
            for (column, field) in self.partition_columns.iter().zip(fields) {
                if super::etl_options::resolve_partition_col((&column.name).into(), &schema.fields)?
                    .is_none()
                {
                    schema.fields.push(field);
                }
            }
        }
        Ok(declared)
    }
}

fn bind_column_defs(columns: &[ColumnDef]) -> exn::Result<Vec<Field>, SqlError> {
    let mut fields = Vec::with_capacity(columns.len());
    for col in columns {
        let field =
            bind_single_column_def(col).map_err(|e| SqlError::at_span(e, col.data_type.span))?;
        if fields.iter().any(|other: &Field| other.name == field.name) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate column name '{}' in CREATE TABLE",
                field.name
            )));
        }
        fields.push(field);
    }
    Ok(fields)
}

fn bind_single_column_def(col: &ColumnDef) -> exn::Result<Field, SqlError> {
    let dt = bind_data_type(&col.data_type)?;
    Ok(Field::new(declared_name(&col.name), dt, col.nullable))
}

fn align_expr_to_field(expr: Expr, src_type: &DataType, target: &Field) -> Expr {
    let typed = if *src_type != target.data_type {
        cast(expr, target.data_type.clone())
    } else {
        expr
    };
    alias_if_renamed(typed, &target.name)
}
