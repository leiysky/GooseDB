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

use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SinkFormat;

use super::scope::IdentRef;
pub(super) use crate::syntax::options::infer_copy_format_from_target;
pub(super) use crate::syntax::options::validate_goose_sink;
use crate::syntax::options::ColumnSetting;
pub(super) use crate::syntax::options::EtlOptionBuilder;
use crate::SqlError;

impl EtlOptionBuilder {
    pub(crate) fn resolve_columns(&mut self, schema: &Schema) -> exn::Result<(), SqlError> {
        if !self.column_overrides.is_empty()
            && matches!(
                self.format,
                SinkFormat::Csv | SinkFormat::Jsonl | SinkFormat::Memory
            )
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "{} does not support column ENCODING/COMPRESSION",
                self.format
            )));
        }
        for entry in self.column_overrides.drain(..) {
            let name = IdentRef::from(&entry.column);
            let mut matches = schema
                .fields
                .iter()
                .filter(|field| name.matches(&field.name));
            let field = matches.next().ok_or_else(|| {
                SqlError::invalid_sql(format!("Unknown column '{}' in write options", name.value))
            })?;
            if matches.next().is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous column '{}' in write options",
                    name.value
                )));
            }
            let opts = self
                .options
                .column_options
                .entry(field.name.clone())
                .or_default();
            let slot = match entry.setting {
                ColumnSetting::Encoding => &mut opts.encoding,
                ColumnSetting::Compression => &mut opts.compression,
            };
            if slot.replace(entry.value).is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate column write option for '{}'",
                    field.name
                )));
            }
        }
        Ok(())
    }
}

pub(crate) fn resolve_partition_col<'s>(
    name: IdentRef<'_>,
    fields: &'s [Field],
) -> exn::Result<Option<&'s Field>, SqlError> {
    let mut matches = fields.iter().filter(|field| name.matches(&field.name));
    let matched = matches.next();
    if matches.next().is_some() {
        exn::bail!(SqlError::ambiguous_column(format!(
            "Ambiguous PARTITION_BY column '{}'",
            name.value
        )));
    }
    Ok(matched)
}

pub(crate) fn normalize_partition_cols<'a>(
    raw: impl IntoIterator<Item = IdentRef<'a>>,
    schema: &Schema,
) -> exn::Result<Vec<String>, SqlError> {
    let mut out = Vec::new();
    for name in raw {
        let matched = resolve_partition_col(name, &schema.fields)?.ok_or_else(|| {
            let avail: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
            SqlError::invalid_sql(format!(
                "PARTITION_BY column '{}' not found in query output schema [{}]",
                name.value,
                avail.join(", ")
            ))
        })?;
        if !out.contains(&matched.name) {
            out.push(matched.name.clone());
        }
    }
    Ok(out)
}
