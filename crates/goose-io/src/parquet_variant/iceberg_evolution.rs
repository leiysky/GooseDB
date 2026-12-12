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

//! Resolve Iceberg's selected nested schema against the physical Arrow fields before encoding.
use std::collections::HashMap;

use arrow_schema::DataType;
use arrow_schema::Field;
use goose_ir::VariantValue;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;

use crate::IoError;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::child_mapping_key;

#[derive(Debug)]
pub(super) enum Layout {
    Value,
    Struct(Vec<(String, Child)>),
    Element(Box<Layout>),
}

#[derive(Debug)]
pub(super) enum Child {
    Present(usize, Layout),
    Missing(VariantValue),
}

type Names = HashMap<String, i32>;

fn leaf_count(ty: &DataType) -> usize {
    match ty {
        DataType::Struct(fields) => fields.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => leaf_count(f.data_type()),
        _ => 1,
    }
}

fn physical_id(
    field: &Field,
    parent: i32,
    role: &str,
    names: &Names,
) -> exn::Result<Option<i32>, IoError> {
    if let Some(id) = field.metadata().get(PARQUET_FIELD_ID_META_KEY) {
        return id
            .parse()
            .map(Some)
            .map_err(|_| IoError::data_corruption("Invalid nested Parquet field ID").into());
    }
    Ok(names.get(&child_mapping_key(parent, role)).copied())
}

fn member_id(ty: &Value, key: &str) -> exn::Result<i32, IoError> {
    ty[key]
        .as_i64()
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| IoError::data_corruption(format!("Missing Iceberg {key}")).into())
}

/// Restrict the logical schema before resolving stable field IDs and missing defaults.
pub(super) fn project_struct(ty: &mut Value, paths: &[&[String]]) {
    if paths.iter().any(|path| path.is_empty()) || ty["type"] != "struct" {
        return;
    }
    if let Some(members) = ty["fields"].as_array_mut() {
        members.retain_mut(|child| {
            let selected = paths
                .iter()
                .filter_map(|path| {
                    (child["name"].as_str() == Some(path[0].as_str())).then_some(&path[1..])
                })
                .collect::<Vec<_>>();
            if selected.is_empty() {
                return false;
            }
            project_struct(&mut child["type"], &selected);
            true
        });
    }
}

impl Layout {
    pub(super) fn element(&self) -> Option<&Self> {
        if let Self::Element(layout) = self {
            Some(layout)
        } else {
            None
        }
    }

    pub(super) fn plan(
        root: &Field,
        selected: &IcebergField,
        names: &Names,
    ) -> exn::Result<(Self, Vec<usize>), IoError> {
        let mut leaves = Vec::new();
        let layout = Self::build(
            root,
            selected.id,
            &selected.field_type,
            names,
            0,
            &mut leaves,
        )?;
        Ok((layout, leaves))
    }

    fn build(
        field: &Field,
        id: i32,
        ty: &Value,
        names: &Names,
        start: usize,
        leaves: &mut Vec<usize>,
    ) -> exn::Result<Self, IoError> {
        let physical = field.data_type();
        if ty.is_string() {
            leaves.extend(start..start + leaf_count(physical));
            return Ok(Self::Value);
        }
        match (ty["type"].as_str(), physical) {
            (Some("struct"), DataType::Struct(fields)) => {
                let selected: Vec<IcebergField> = serde_json::from_value(ty["fields"].clone())
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Iceberg struct: {e}"))
                    })?;
                let mut ids = Vec::with_capacity(fields.len());
                let mut offsets = Vec::with_capacity(fields.len());
                let mut offset = start;
                for child in fields {
                    ids.push(physical_id(child, id, child.name(), names)?);
                    offsets.push(offset);
                    offset += leaf_count(child.data_type());
                }
                let by_name = names.is_empty() && ids.iter().all(Option::is_none);
                let mut children = Vec::with_capacity(selected.len());
                let previous = leaves.len();
                let mut retained = vec![false; fields.len()];
                for child in selected {
                    let index = fields.iter().enumerate().position(|(i, f)| {
                        ids[i] == Some(child.id) || (by_name && f.name() == &child.name)
                    });
                    let choice = if let Some(index) = index {
                        retained[index] = true;
                        Child::Present(
                            index,
                            Self::build(
                                &fields[index],
                                child.id,
                                &child.field_type,
                                names,
                                offsets[index],
                                leaves,
                            )?,
                        )
                    } else {
                        if child.required && child.initial_default.is_none() {
                            exn::bail!(IoError::data_corruption(format!(
                                "Missing required Iceberg child {} (field ID {})",
                                child.name, child.id
                            )));
                        }
                        let default = child.initial_default.as_ref().unwrap_or(&Value::Null);
                        let dt = crate::iceberg::metadata::iceberg_type_to_ir(&child.field_type)?;
                        let v =
                            crate::iceberg::metadata::parse_iceberg_default_value(default, &dt)?;
                        let value = match v
                            .cast_to(&goose_ir::DataType::Variant)
                            .map_err(IoError::from)?
                        {
                            goose_ir::ScalarValue::Variant(value) => value,
                            goose_ir::ScalarValue::Null(_) => VariantValue::json_null(),
                            _ => {
                                return Err(
                                    IoError::internal("Unexpected Iceberg default type").into()
                                );
                            }
                        };
                        Child::Missing(value)
                    };
                    children.push((child.name, choice));
                }
                if leaves.len() == previous && offset > start {
                    leaves.push(start);
                }
                // Arrow returns selected siblings in physical order. Translate each
                // Iceberg child to its index in the narrowed StructArray.
                let mut next = 0;
                let positions: Vec<_> = retained
                    .into_iter()
                    .map(|included| {
                        let idx = next;
                        next += usize::from(included);
                        idx
                    })
                    .collect();
                for (_, choice) in &mut children {
                    if let Child::Present(index, _) = choice {
                        *index = positions[*index];
                    }
                }
                Ok(Self::Struct(children))
            }
            (
                Some("list"),
                DataType::List(element)
                | DataType::LargeList(element)
                | DataType::FixedSizeList(element, _),
            ) => {
                let selected = member_id(ty, "element-id")?;
                if physical_id(element, id, "element", names)?.is_some_and(|v| v != selected) {
                    exn::bail!(IoError::data_corruption(
                        "Iceberg list element field ID mismatch"
                    ));
                }
                Ok(Self::Element(Box::new(Self::build(
                    element,
                    selected,
                    &ty["element"],
                    names,
                    start,
                    leaves,
                )?)))
            }
            (Some("map"), DataType::Map(entries, _)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    exn::bail!(IoError::data_corruption("Invalid Iceberg map entries"))
                };
                if fields.len() != 2 {
                    exn::bail!(IoError::data_corruption("Invalid Iceberg map entries"));
                }
                let key_id = member_id(ty, "key-id")?;
                let value_id = member_id(ty, "value-id")?;
                if physical_id(&fields[0], id, "key", names)?.is_some_and(|v| v != key_id)
                    || physical_id(&fields[1], id, "value", names)?.is_some_and(|v| v != value_id)
                {
                    exn::bail!(IoError::data_corruption("Iceberg map field ID mismatch"));
                }
                let value_start = start + leaf_count(fields[0].data_type());
                leaves.extend(start..value_start);
                Ok(Self::Element(Box::new(Self::build(
                    &fields[1],
                    value_id,
                    &ty["value"],
                    names,
                    value_start,
                    leaves,
                )?)))
            }
            _ => Err(IoError::data_corruption(format!(
                "Iceberg nested type does not match Parquet field {}",
                field.name()
            ))
            .into()),
        }
    }
}
