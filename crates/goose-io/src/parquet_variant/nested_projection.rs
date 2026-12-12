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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::arrow::ProjectionMask;
use parquet::basic::ConvertedType;
use parquet::basic::Repetition;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;
use parquet::schema::types::TypePtr;

use crate::error::IoError;
use crate::parquet_decoder::EarlyPredicate;

pub(super) struct StructFilter {
    pub(super) root: usize,
    fields: Vec<String>,
    op: BinaryOp,
    literal: ScalarValue,
}

impl StructFilter {
    pub(super) fn apply(
        &self,
        batch: &RowVector,
        position: usize,
        mut active: SelectivityVector,
    ) -> exn::Result<SelectivityVector, IoError> {
        if active.active_count() == 0 {
            return Ok(active);
        }
        let value = goose_function::variant::eval_variant_field_path(
            &batch.columns[position],
            &self.fields,
            true,
            Some(&active),
        )
        .map_err(|error| {
            let cause = IoError::new(error.code, error.message.clone());
            error.raise(cause)
        })?;
        active = goose_vector::eval_cmp_selection_with_active(
            &value,
            self.op,
            &Vector::new_constant(self.literal.clone(), batch.num_rows),
            Some(&active),
        )
        .map_err(crate::error::from_vector)?;
        Ok(active)
    }
}

#[derive(Default)]
pub(super) struct StructFilters {
    pub(super) pushdown: Vec<StructFilter>,
    opaque_roots: HashSet<usize>,
}

pub(super) fn static_filters(
    meta: &ParquetMetaData,
    schema: &Schema,
    filters: &[Expr],
) -> StructFilters {
    let roots = meta
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let mut result = StructFilters::default();
    let mut referenced = HashSet::new();
    for expr in filters
        .iter()
        .cloned()
        .flat_map(goose_ir::split_conjunction)
    {
        if let Some(filter) = parse_filter(&expr, schema, roots) {
            result.pushdown.push(filter);
        } else {
            expr.referenced_columns(&mut referenced);
            result.opaque_roots.extend(
                referenced
                    .drain()
                    .filter_map(|column| schema.index_of(&column)),
            );
        }
    }
    result
}

fn parse_filter(expr: &Expr, schema: &Schema, roots: &[TypePtr]) -> Option<StructFilter> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    let (path, op, literal) = match (left.as_ref(), right.as_ref()) {
        (left, Expr::Literal(literal @ ScalarValue::Utf8(_))) => (left, *op, literal),
        (Expr::Literal(literal @ ScalarValue::Utf8(_)), right) => {
            (right, op.flip_comparison()?, literal)
        }
        _ => return None,
    };
    if !op.is_comparison() {
        return None;
    }
    let (column, fields, true) = path.exact_variant_path()? else {
        return None;
    };
    let root = goose_ir::properties::direct_slot(column, schema)?;
    if fields.is_empty() || !roots.get(root).is_some_and(|root| root.is_group()) {
        return None;
    }
    Some(StructFilter {
        root,
        fields,
        op,
        literal: literal.clone(),
    })
}

pub(super) fn project_leaves(
    parquet: &SchemaDescriptor,
    rg: &RowGroupMetaData,
    decoded: &[usize],
    projected: &[usize],
    predicates: &[(usize, Vec<EarlyPredicate>)],
    field_filters: &StructFilters,
    struct_leaf_paths: Option<&std::collections::HashMap<usize, Vec<Vec<String>>>>,
) -> ProjectionMask {
    let roots = parquet.root_schema().get_fields();
    let mut leaves = Vec::new();
    for &root in decoded {
        let root_leaves = (0..parquet.num_columns())
            .filter(|&leaf| parquet.get_column_root_idx(leaf) == root)
            .collect::<Vec<_>>();
        let explicit = struct_leaf_paths.and_then(|paths| paths.get(&root));
        let needs_root = (projected.contains(&root) && explicit.is_none())
            || field_filters.opaque_roots.contains(&root)
            || predicates.iter().any(|(col, predicates)| {
                *col == root
                    && predicates
                        .iter()
                        .any(|p| !matches!(p, EarlyPredicate::IsNull | EarlyPredicate::IsNotNull))
            });
        if needs_root || roots.get(root).is_none_or(|root| !is_plain_struct(root)) {
            leaves.extend(root_leaves);
            continue;
        }

        let mut nested_containers = Vec::new();
        collect_nonstruct_paths(&roots[root], &mut Vec::new(), &mut nested_containers);
        let mut keep = HashSet::new();
        let inferred_paths = field_filters
            .pushdown
            .iter()
            .filter(|filter| filter.root == root)
            .map(|filter| &filter.fields);
        for path in explicit.into_iter().flatten().chain(inferred_paths) {
            for &leaf in &root_leaves {
                let column = parquet.column(leaf);
                let parts = column.path().parts();
                let leaf_path = &parts[1..];
                if leaf_path.starts_with(path)
                    || path.starts_with(leaf_path)
                    || nested_containers.iter().any(|container| {
                        path.starts_with(&container[1..]) && parts.starts_with(container)
                    })
                {
                    keep.insert(leaf);
                }
            }
        }
        // A structural null test still needs a level stream if no child is requested.
        if keep.is_empty()
            && let Some(&leaf) = root_leaves
                .iter()
                .min_by_key(|&&leaf| rg.column(leaf).compressed_size())
        {
            keep.insert(leaf);
        }
        leaves.extend(keep);
    }
    ProjectionMask::leaves(parquet, leaves)
}

fn is_plain_struct(field: &Type) -> bool {
    let info = field.get_basic_info();
    field.is_group()
        && info.repetition() != Repetition::REPEATED
        && info.logical_type_ref().is_none()
        && info.converted_type() == ConvertedType::NONE
}

// Collections and logical variants have physical wrapper fields that do not appear
// in SQL paths. Keep the complete subtree once a path enters one.
fn collect_nonstruct_paths(field: &Type, path: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    if !field.is_group() {
        return;
    }
    path.push(field.name().to_owned());
    if is_plain_struct(field) {
        for child in field.get_fields() {
            collect_nonstruct_paths(child, path, out);
        }
    } else {
        out.push(path.clone());
    }
    path.pop();
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::basic::LogicalType;
    use parquet::basic::VariantType;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::metadata::FileMetaData;
    use parquet::schema::parser::parse_message_type;

    use super::*;

    fn metadata(schema: Type) -> ParquetMetaData {
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let columns = schema
            .columns()
            .iter()
            .enumerate()
            .map(|(index, desc)| {
                ColumnChunkMetaData::builder(Arc::clone(desc))
                    .set_total_compressed_size(32 + index as i64)
                    .build()
                    .unwrap()
            })
            .collect();
        let group = RowGroupMetaData::builder(Arc::clone(&schema))
            .set_column_metadata(columns)
            .build()
            .unwrap();
        ParquetMetaData::new(
            FileMetaData::new(2, 0, None, None, schema, None),
            vec![group],
        )
    }

    fn projected_paths(
        metadata: &ParquetMetaData,
        root: usize,
        path: &[&str],
        filters: &StructFilters,
    ) -> Vec<String> {
        let parquet = metadata.file_metadata().schema_descr();
        let paths = [(
            root,
            vec![path.iter().map(|part| (*part).to_owned()).collect()],
        )]
        .into();
        let mask = project_leaves(
            parquet,
            metadata.row_group(0),
            &[root],
            &[root],
            &[],
            filters,
            Some(&paths),
        );
        parquet
            .columns()
            .iter()
            .enumerate()
            .filter(|(leaf, _)| mask.leaf_included(*leaf))
            .map(|(_, column)| column.path().string())
            .collect()
    }

    #[test]
    fn nested_paths_preserve_map_subtrees_and_terminal_json_leaves() {
        let metadata = metadata(
            parse_message_type(
                "message root {
                    REQUIRED GROUP row {
                        REQUIRED INT32 id;
                        OPTIONAL BINARY doc (JSON);
                        OPTIONAL GROUP tags (MAP) {
                            REPEATED GROUP key_value {
                                REQUIRED BINARY key (UTF8);
                                OPTIONAL GROUP value {
                                    REQUIRED INT32 priority;
                                    OPTIONAL BINARY note (UTF8);
                                }
                            }
                        }
                    }
                }",
            )
            .unwrap(),
        );
        let filters = StructFilters::default();
        assert_eq!(
            projected_paths(&metadata, 0, &["doc", "customer"], &filters),
            ["row.doc"]
        );
        assert_eq!(
            projected_paths(&metadata, 0, &["tags", "region", "priority"], &filters),
            [
                "row.tags.key_value.key",
                "row.tags.key_value.value.priority",
                "row.tags.key_value.value.note",
            ]
        );
    }

    #[test]
    fn opaque_struct_filters_keep_all_leaves_of_referenced_root() {
        let metadata = metadata(
            parse_message_type(
                "message root {
                    REQUIRED GROUP row {
                        REQUIRED INT32 id;
                        OPTIONAL BINARY doc (JSON);
                    }
                    REQUIRED GROUP other {
                        REQUIRED INT32 id;
                        OPTIONAL BINARY doc (JSON);
                    }
                }",
            )
            .unwrap(),
        );
        let schema = Schema::new(vec![
            goose_ir::Field::new("row", goose_ir::DataType::Variant, false),
            goose_ir::Field::new("other", goose_ir::DataType::Variant, false),
        ]);
        let opaque = goose_ir::col("row").eq(goose_ir::col("other"));
        let filters = static_filters(&metadata, &schema, &[opaque]);
        assert_eq!(
            projected_paths(&metadata, 0, &["id"], &filters),
            ["row.id", "row.doc"]
        );
        assert_eq!(
            projected_paths(&metadata, 1, &["doc"], &filters),
            ["other.id", "other.doc"]
        );
    }

    #[test]
    fn logical_variant_and_legacy_collection_roots_keep_their_full_layout() {
        let children = parse_message_type(
            "message variant_children {
                REQUIRED BINARY metadata;
                OPTIONAL BINARY value;
                OPTIONAL GROUP typed_value {
                    OPTIONAL INT32 price;
                }
            }",
        )
        .unwrap();
        let variant = Type::group_type_builder("doc")
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(Some(LogicalType::Variant(VariantType {
                specification_version: Some(1),
            })))
            .with_fields(children.get_fields().to_vec())
            .build()
            .unwrap();
        let list = parse_message_type(
            "message root {
                OPTIONAL GROUP items (LIST) {
                    REPEATED GROUP list {
                        OPTIONAL GROUP element {
                            REQUIRED INT32 id;
                            OPTIONAL BINARY label (UTF8);
                        }
                    }
                }
            }",
        )
        .unwrap()
        .get_fields()[0]
            .clone();
        assert_eq!(list.get_basic_info().converted_type(), ConvertedType::LIST);
        let variant = Arc::new(variant);
        let row = Type::group_type_builder("row")
            .with_repetition(Repetition::OPTIONAL)
            .with_fields(vec![Arc::clone(&variant), Arc::clone(&list)])
            .build()
            .unwrap();
        let schema = Type::group_type_builder("root")
            .with_fields(vec![variant, list, Arc::new(row)])
            .build()
            .unwrap();
        let metadata = metadata(schema);
        let filters = StructFilters::default();
        assert_eq!(
            projected_paths(&metadata, 0, &["typed_value", "price"], &filters),
            ["doc.metadata", "doc.value", "doc.typed_value.price"]
        );
        assert_eq!(
            projected_paths(&metadata, 1, &["list", "element", "id"], &filters),
            ["items.list.element.id", "items.list.element.label"]
        );
        assert_eq!(
            projected_paths(&metadata, 2, &["doc", "typed_value", "price"], &filters),
            [
                "row.doc.metadata",
                "row.doc.value",
                "row.doc.typed_value.price"
            ]
        );
        assert_eq!(
            projected_paths(&metadata, 2, &["items", "id"], &filters),
            ["row.items.list.element.id", "row.items.list.element.label"]
        );
    }
}
