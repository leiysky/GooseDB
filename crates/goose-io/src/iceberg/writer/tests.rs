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

use std::collections::HashMap;

use goose_ir::ScalarValue;

use super::compute_partition_summaries;
use super::CommitArtifacts;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;

#[test]
fn commit_artifacts_sync_walks_new_directories_up_to_the_table() {
    let root = std::env::temp_dir().join(crate::new_run_id());
    let table_dir = root.join("table");
    let nested = table_dir.join("data").join("snap-1-c").join("k=1");
    std::fs::create_dir_all(&nested).unwrap();
    let mut artifacts = CommitArtifacts::default();
    for path in [
        nested.join("part-0.parquet"),
        nested.join("part-1.parquet"),
        table_dir
            .join("data")
            .join("snap-1-c")
            .join("part-2.parquet"),
        table_dir.join("metadata-snap.avro"),
    ] {
        std::fs::write(&path, b"x").unwrap();
        artifacts.paths.push(path);
    }
    // An artifact outside the table directory syncs only its own parent.
    let outside = root.join("outside.tmp");
    std::fs::write(&outside, b"y").unwrap();
    artifacts.paths.push(outside);
    artifacts.sync(&table_dir).unwrap();
    // A missing artifact is reported instead of being treated as durable.
    artifacts.paths.push(nested.join("missing.parquet"));
    assert!(artifacts.sync(&table_dir).is_err());
    // Dropping uncommitted artifacts removes them.
    drop(artifacts);
    assert!(!nested.join("part-0.parquet").exists());
    std::fs::remove_dir_all(root).unwrap();
}

fn data_entry(partition: &[(&str, Option<ScalarValue>)]) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(1),
        sequence_number: None,
        file_sequence_number: None,
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path: "file:///table/data/part.parquet".into(),
            file_format: "PARQUET".into(),
            partition: partition
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

#[test]
fn partition_summaries_report_nan_outside_bounds() {
    let spec = PartitionSpec {
        spec_id: 0,
        fields: ["reading", "station"]
            .iter()
            .zip(1..)
            .map(|(name, id)| PartitionField {
                source_id: id,
                field_id: 1000 + id,
                name: (*name).to_owned(),
                transform: "identity".into(),
            })
            .collect(),
    };
    let entries = [
        (Some(ScalarValue::Float64(1.5)), 3),
        (Some(ScalarValue::Float64(f64::NAN)), 7),
        (Some(ScalarValue::Float64(-2.0)), 5),
        (None, 4),
    ]
    .map(|(reading, station)| {
        data_entry(&[
            ("reading", reading),
            ("station", Some(ScalarValue::Int64(station))),
        ])
    });
    let summaries = compute_partition_summaries(Some(&spec), &entries).unwrap();
    let reading = &summaries[0];
    assert!(reading.contains_null);
    assert_eq!(reading.contains_nan, Some(true));
    assert_eq!(reading.lower_bound, Some((-2.0f64).to_le_bytes().to_vec()));
    assert_eq!(reading.upper_bound, Some(1.5f64.to_le_bytes().to_vec()));
    let station = &summaries[1];
    assert!(!station.contains_null);
    assert_eq!(station.contains_nan, Some(false));
    assert_eq!(station.lower_bound, Some(3i64.to_le_bytes().to_vec()));
    assert_eq!(station.upper_bound, Some(7i64.to_le_bytes().to_vec()));

    let only_nan = [data_entry(&[(
        "reading",
        Some(ScalarValue::Float32(f32::NAN)),
    )])];
    let spec = PartitionSpec {
        spec_id: 0,
        fields: spec.fields[..1].to_vec(),
    };
    let summary = &compute_partition_summaries(Some(&spec), &only_nan).unwrap()[0];
    assert_eq!(summary.contains_nan, Some(true));
    assert!(!summary.contains_null);
    assert_eq!(summary.lower_bound, None);
    assert_eq!(summary.upper_bound, None);
}
