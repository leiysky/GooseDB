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

//! Deterministic generated relations and the metadata that describes them.

mod modern;
mod tpch;
mod tpch_queries;

use std::any::Any;
use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::sample_bits;
use goose_vector::CustomMorsel;
use goose_vector::FlatVector;
use goose_vector::IoMorsel;
use goose_vector::MutableBuffer;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::StringViewBuilder;
use goose_vector::TableSource;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::encode_io_stage_scan;

pub const DEFAULT_SAMPLE_SEED: u64 = 0x5450_4348_3230_3236;
pub const MAX_SAMPLE_SCALE_FACTOR: f64 = 1_000.0;
const SAMPLE_URI_SCHEME: &str = "sample://";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SampleDataset {
    Tpch,
    Telemetry,
    Market,
}

impl SampleDataset {
    pub const ALL: [Self; 3] = [Self::Tpch, Self::Telemetry, Self::Market];

    pub fn parse(dataset: &str) -> Result<Self, IoError> {
        Self::ALL
            .into_iter()
            .find(|candidate| dataset.eq_ignore_ascii_case(candidate.as_str()))
            .ok_or_else(|| IoError::invalid_sql("Unknown sample dataset").into())
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tpch => "tpch",
            Self::Telemetry => "telemetry",
            Self::Market => "market",
        }
    }

    pub const fn default_sf(self) -> f64 {
        0.01
    }

    pub const fn tables(self) -> &'static [&'static str] {
        match self {
            Self::Tpch => tpch::TABLES,
            Self::Telemetry => modern::TELEMETRY_TABLES,
            Self::Market => modern::MARKET_TABLES,
        }
    }

    pub fn rows_at_sf1(self) -> u64 {
        self.tables()
            .iter()
            .map(|table| self.rows(table, 1.0))
            .sum()
    }

    pub const fn description(self) -> &'static str {
        match self {
            Self::Tpch => "Orders, customers, and suppliers for decision-support queries",
            Self::Telemetry => "Users, sessions, and events with nested telemetry attributes",
            Self::Market => "Instruments, quotes, and trades for time-series analysis",
        }
    }

    fn queries(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Tpch => tpch_queries::QUERIES,
            Self::Telemetry => modern::TELEMETRY_QUERIES,
            Self::Market => modern::MARKET_QUERIES,
        }
    }

    fn columns(self, table: &str) -> Option<&'static [(&'static str, DataType)]> {
        match self {
            Self::Tpch => tpch::columns(table),
            Self::Telemetry | Self::Market => modern::columns(self, table),
        }
    }

    fn rows(self, table: &str, sf: f64) -> u64 {
        match self {
            Self::Tpch => tpch::row_count(table, sf),
            Self::Telemetry | Self::Market => modern::row_count(self, table, sf),
        }
    }
}

pub fn validate_scale_factor(sf: f64) -> Result<(), IoError> {
    if !(0.0..=MAX_SAMPLE_SCALE_FACTOR).contains(&sf) {
        exn::bail!(IoError::invalid_sql(
            "Sample scale factor must be finite and between 0 and 1000"
        ));
    }
    Ok(())
}

fn normalized_scale_factor(sf: f64) -> Result<f64, IoError> {
    validate_scale_factor(sf)?;
    Ok(if sf == 0.0 { 0.0 } else { sf })
}

pub fn is_sample_uri(location: &str) -> bool {
    sample_uri_path(location.trim()).is_some()
}

fn sample_uri_path(location: &str) -> Option<&str> {
    location
        .get(..SAMPLE_URI_SCHEME.len())
        .filter(|scheme| scheme.eq_ignore_ascii_case(SAMPLE_URI_SCHEME))
        .map(|_| &location[SAMPLE_URI_SCHEME.len()..])
}

pub fn lookup_sample_query(dataset: &str, query_nr: i32) -> Result<&'static str, IoError> {
    let dataset = SampleDataset::parse(dataset)?;
    dataset
        .queries()
        .get((query_nr as usize).wrapping_sub(1))
        .map(|&(_, sql)| sql)
        .ok_or_else(|| {
            IoError::invalid_sql(format!(
                "Unknown {} sample query {query_nr}",
                dataset.as_str()
            ))
            .into()
        })
}

pub fn sample_dataset_tables(dataset: &str) -> Result<&'static [&'static str], IoError> {
    Ok(SampleDataset::parse(dataset)?.tables())
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SampleMountSpec {
    pub dataset: SampleDataset,
    pub scale_factor: f64,
    pub seed: u64,
}

impl SampleMountSpec {
    pub fn for_dataset(dataset: SampleDataset) -> Self {
        Self {
            dataset,
            scale_factor: dataset.default_sf(),
            seed: DEFAULT_SAMPLE_SEED,
        }
    }

    pub fn from_uri(location: &str) -> Result<Self, IoError> {
        if sample_uri_path(location).is_none() {
            exn::bail!(IoError::invalid_sql("Expected a sample URI"));
        }
        Self::from_mount_options(location, [])
    }

    pub(crate) fn from_mount_options<'a>(
        source: &'a str,
        options: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, IoError> {
        if source.contains(char::is_whitespace) {
            exn::bail!(IoError::invalid_sql(
                "Sample mount source cannot contain whitespace"
            ));
        }
        let path = sample_uri_path(source).unwrap_or(source);
        let (name, query) = path
            .split_once('?')
            .filter(|_| sample_uri_path(source).is_some())
            .map_or((path, None), |(name, query)| (name, Some(query)));
        let dataset = SampleDataset::parse(name)?;
        let mut sf = None;
        let mut seed = None;
        let mut apply = |key: &str, value: &str| -> Result<(), IoError> {
            match key {
                "sf" | "scale_factor" if sf.is_none() => {
                    let value = value
                        .parse()
                        .map_err(|_| IoError::invalid_sql("Invalid sample scale factor"))?;
                    sf = Some(normalized_scale_factor(value)?);
                }
                "seed" if seed.is_none() => {
                    seed = Some(
                        value
                            .parse()
                            .map_err(|_| IoError::invalid_sql("Invalid sample seed"))?,
                    );
                }
                "sf" | "scale_factor" | "seed" => {
                    exn::bail!(IoError::invalid_sql("Duplicate sample mount option"));
                }
                _ => exn::bail!(IoError::invalid_sql("Unsupported sample mount option")),
            }
            Ok(())
        };
        if let Some(query) = query {
            for argument in query.split('&') {
                let (key, value) = argument
                    .split_once('=')
                    .ok_or_else(|| IoError::invalid_sql("Invalid sample mount query parameter"))?;
                apply(&key.to_ascii_lowercase(), value)?;
            }
        }
        for (key, value) in options {
            apply(key, value)?;
        }
        Ok(Self {
            dataset,
            scale_factor: sf.unwrap_or_else(|| dataset.default_sf()),
            seed: seed.unwrap_or(DEFAULT_SAMPLE_SEED),
        })
    }

    pub fn open(self, name: &str, table: &str) -> Result<SampleTableSource, IoError> {
        SampleTableSource::new(name, self.dataset, table, self.scale_factor, self.seed)
    }

    pub fn uri(self) -> String {
        format!(
            "{SAMPLE_URI_SCHEME}{}?sf={}&seed={}",
            self.dataset.as_str(),
            self.scale_factor,
            self.seed,
        )
    }
}

fn random(seed: u64, table_tag: u64, row: u64, col_tag: u64) -> u64 {
    let stream = sample_bits(seed ^ (table_tag << 32 | col_tag));
    sample_bits(stream.wrapping_add(row))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SampleStageScan {
    dataset: SampleDataset,
    table: String,
    scale_factor: f64,
    seed: u64,
}

pub struct SampleTableSource {
    rows: SampleRows,
    scan: SampleStageScan,
}

impl SampleTableSource {
    pub fn new(
        name: &str,
        dataset: SampleDataset,
        table: &str,
        scale_factor: f64,
        seed: u64,
    ) -> Result<Self, IoError> {
        let table = dataset
            .tables()
            .iter()
            .find(|candidate| table.eq_ignore_ascii_case(candidate))
            .ok_or_else(|| IoError::table_not_found("Unknown sample table"))?;
        Self::from_stage(
            name,
            SampleStageScan {
                dataset,
                table: (*table).into(),
                scale_factor,
                seed,
            },
        )
    }

    pub(crate) fn from_stage(name: &str, mut scan: SampleStageScan) -> Result<Self, IoError> {
        scan.scale_factor = normalized_scale_factor(scan.scale_factor)?;
        let columns = scan
            .dataset
            .columns(&scan.table)
            .ok_or_else(|| IoError::table_not_found("Unknown sample table"))?;
        let rows = SampleRows::new(
            name,
            format!(
                "{SAMPLE_URI_SCHEME}{}/{}",
                scan.dataset.as_str(),
                scan.table
            ),
            columns,
            scan.dataset.rows(&scan.table, scan.scale_factor),
        );
        Ok(Self { rows, scan })
    }

    fn column(&self, index: usize, start: u64, len: usize) -> Result<Vector, IoError> {
        let SampleStageScan {
            dataset,
            table,
            scale_factor,
            seed,
        } = &self.scan;
        match dataset {
            SampleDataset::Tpch => tpch::column(table, index, *scale_factor, *seed, start, len),
            SampleDataset::Telemetry | SampleDataset::Market => {
                modern::column(*dataset, table, index, *scale_factor, *seed, start, len)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum SampleMetadataStageScan {
    TpchQueries,
    Datasets,
    Queries(Option<SampleDataset>),
}

pub struct SampleMetadataSource {
    rows: SampleRows,
    scan: SampleMetadataStageScan,
}

impl SampleMetadataSource {
    pub fn tpch_queries(name: &str) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::TpchQueries)
    }

    pub fn datasets(name: &str) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::Datasets)
    }

    pub fn queries(name: &str, dataset: Option<SampleDataset>) -> Self {
        Self::from_stage(name, SampleMetadataStageScan::Queries(dataset))
    }

    pub(crate) fn from_stage(name: &str, scan: SampleMetadataStageScan) -> Self {
        use DataType::Float64;
        use DataType::Int32;
        use DataType::Int64;
        use DataType::Utf8;
        use SampleMetadataStageScan::Datasets;
        use SampleMetadataStageScan::Queries;
        use SampleMetadataStageScan::TpchQueries;
        let columns: &[(&str, DataType)] = match scan {
            TpchQueries => &[("query_nr", Int32), ("query", Utf8)],
            Datasets => &[
                ("dataset", Utf8),
                ("tables", Utf8),
                ("default_sf", Float64),
                ("rows_at_sf1", Int64),
                ("description", Utf8),
            ],
            Queries(_) => &[
                ("dataset", Utf8),
                ("query_nr", Int32),
                ("title", Utf8),
                ("query", Utf8),
            ],
        };
        let (key, len) = match scan {
            TpchQueries => ("tpch_queries", SampleDataset::Tpch.queries().len()),
            Datasets => ("sample_datasets", SampleDataset::ALL.len()),
            Queries(Some(dataset)) => ("sample_queries", dataset.queries().len()),
            Queries(None) => (
                "sample_queries",
                SampleDataset::ALL
                    .iter()
                    .map(|dataset| dataset.queries().len())
                    .sum(),
            ),
        };
        let rows = SampleRows::new(name, key.to_owned(), columns, len as u64);
        Self { rows, scan }
    }

    fn column(&self, index: usize, start: u64, len: usize) -> Result<Vector, IoError> {
        use SampleMetadataStageScan::Datasets;
        use SampleMetadataStageScan::Queries;
        use SampleMetadataStageScan::TpchQueries;
        let rows = start as usize..start as usize + len;
        Ok(match (self.scan, index) {
            (Datasets, 0) => metadata_strings(rows, |row, out| {
                out.push_str(SampleDataset::ALL[row].as_str())
            })?,
            (Datasets, 1) => metadata_strings(rows, |row, out| {
                for (i, table) in SampleDataset::ALL[row].tables().iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(table);
                }
            })?,
            (Datasets, 2) => Vector::Flat(FlatVector::Float64 {
                values: metadata_values(rows, |row| SampleDataset::ALL[row].default_sf()).freeze(),
                nulls: None,
            }),
            (Datasets, 3) => Vector::Flat(FlatVector::Int64 {
                values: metadata_values(rows, |row| SampleDataset::ALL[row].rows_at_sf1() as i64)
                    .freeze(),
                nulls: None,
            }),
            (Datasets, 4) => metadata_strings(rows, |row, out| {
                out.push_str(SampleDataset::ALL[row].description())
            })?,
            (TpchQueries, 0) => Vector::Flat(FlatVector::Int32 {
                values: metadata_values(rows, |row| row as i32 + 1).freeze(),
                nulls: None,
            }),
            (TpchQueries, 1) => metadata_strings(rows, |row, out| {
                out.push_str(SampleDataset::Tpch.queries()[row].1)
            })?,
            (Queries(dataset), 0) => metadata_strings(rows, move |row, out| {
                out.push_str(query_row(dataset, row).0.as_str())
            })?,
            (Queries(dataset), 1) => Vector::Flat(FlatVector::Int32 {
                values: metadata_values(rows, |row| query_row(dataset, row).1 as i32 + 1).freeze(),
                nulls: None,
            }),
            (Queries(dataset), 2) => metadata_strings(rows, move |row, out| {
                let (dataset, query) = query_row(dataset, row);
                out.push_str(dataset.queries()[query].0);
            })?,
            (Queries(dataset), 3) => metadata_strings(rows, move |row, out| {
                let (dataset, query) = query_row(dataset, row);
                out.push_str(dataset.queries()[query].1);
            })?,
            _ => exn::bail!(IoError::invalid_sql("Invalid sample metadata projection")),
        })
    }
}

fn metadata_strings(
    rows: std::ops::Range<usize>,
    mut value: impl FnMut(usize, &mut String),
) -> Result<Vector, IoError> {
    let mut builder = StringViewBuilder::with_capacity(rows.len());
    let mut scratch = String::new();
    for row in rows {
        scratch.clear();
        value(row, &mut scratch);
        builder
            .try_append_str(&scratch)
            .map_err(IoError::from_vector)?;
    }
    Ok(Vector::Flat(builder.finish()))
}

fn metadata_values<T: Copy + Default + Send + Sync + 'static>(
    rows: std::ops::Range<usize>,
    value: impl FnMut(usize) -> T,
) -> MutableBuffer<T> {
    let mut values = MutableBuffer::with_capacity(rows.len());
    for value in rows.map(value) {
        values.push(value);
    }
    values
}

fn query_row(dataset: Option<SampleDataset>, mut row: usize) -> (SampleDataset, usize) {
    if let Some(dataset) = dataset {
        return (dataset, row);
    }
    for dataset in SampleDataset::ALL {
        let len = dataset.queries().len();
        if row < len {
            return (dataset, row);
        }
        row -= len;
    }
    unreachable!("sample query row outside its scan");
}

struct SampleRows {
    name: String,
    locality: Arc<str>,
    schema: Schema,
    len: u64,
}

#[derive(Debug)]
struct SampleProjection {
    columns: Vec<usize>,
    schema: Arc<Schema>,
}

#[derive(Debug)]
struct SampleMorsel {
    offset: u64,
    len: usize,
    locality: Arc<str>,
    projection: Arc<SampleProjection>,
}

impl CustomMorsel for SampleMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.len
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.locality)
    }

    fn locality_sub_id(&self) -> u64 {
        self.offset
    }
}

impl SampleRows {
    fn new(name: &str, locality: String, columns: &[(&str, DataType)], len: u64) -> Self {
        Self {
            name: name.to_owned(),
            locality: Arc::from(locality),
            schema: Schema::new(
                columns
                    .iter()
                    .map(|(name, ty)| Field::new(*name, ty.clone(), false))
                    .collect(),
            ),
            len,
        }
    }

    fn plan(
        &self,
        projection: Option<&[usize]>,
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let columns =
            projection.map_or_else(|| (0..self.schema.len()).collect(), <[usize]>::to_vec);
        let schema = self
            .schema
            .project(&columns)
            .map_err(|_| IoError::invalid_sql("Invalid sample projection"))?;
        let projection = Arc::new(SampleProjection {
            columns,
            schema: Arc::new(schema),
        });
        let width = (morsel_size.max(1) as u64).max(self.len.div_ceil(4096));
        let mut offset = 0;
        let mut morsels = Vec::new();
        while offset < self.len {
            let len = width.min(self.len - offset);
            morsels.push(IoMorsel::custom(SampleMorsel {
                offset,
                len: usize::try_from(len)
                    .map_err(|_| IoError::overflow("Sample split exceeds addressable size"))?,
                locality: self.locality.clone(),
                projection: projection.clone(),
            }));
            offset += len;
        }
        Ok((morsels, ScanPlanStats::default()))
    }
}

fn read_sample(
    morsel: &IoMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    mut column: impl FnMut(usize, u64, usize) -> Result<Vector, IoError>,
    on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
) -> Result<(), IoError> {
    let morsel = morsel
        .downcast_custom::<SampleMorsel>()
        .ok_or_else(|| IoError::data_corruption("Expected a sample morsel"))?;
    let SampleProjection { columns, schema } = morsel.projection.as_ref();
    let size = batch_size
        .max(1)
        .min((max_window_bytes / schema.nominal_row_bytes()).max(1));
    let budget = ScanByteBudget::current();
    let deadline = QueryDeadline::current();
    for offset in (0..morsel.len).step_by(size) {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(IoError::new(
                ErrorCode::Cancelled,
                "Sample scan deadline exceeded"
            ));
        }
        let len = size.min(morsel.len - offset);
        let start = morsel.offset + offset as u64;
        let vectors = columns
            .iter()
            .map(|&index| column(index, start, len).map(Arc::new))
            .collect::<Result<_, _>>()?;
        let batch =
            RowVector::new_with_rows(schema.clone(), vectors, len).map_err(IoError::from_vector)?;
        budget.charge(batch.decoded_bytes())?;
        if !on_batch(batch)? {
            break;
        }
    }
    Ok(())
}

macro_rules! sample_source {
    ($source:ty, $wire:ident) => {
        impl TableSource for $source {
            fn as_any(&self) -> &dyn Any {
                self
            }
            fn name(&self) -> &str {
                &self.rows.name
            }
            fn schema(&self) -> &Schema {
                &self.rows.schema
            }

            fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
                let field = self.rows.schema.field_by_name(name)?;
                Some(goose_ir::ColumnStatistics {
                    null_count: (!field.nullable).then_some(0),
                    ..Default::default()
                })
            }

            fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
                let ty = &self.rows.schema.fields.get(index)?.data_type;
                (!ty.is_variable_width())
                    .then(|| self.rows.len.saturating_mul(ty.nominal_byte_width() as u64))
            }

            fn estimated_size_bytes(&self) -> Option<u64> {
                Some(
                    self.rows
                        .len
                        .saturating_mul(self.rows.schema.nominal_row_bytes() as u64),
                )
            }

            fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
                Some(goose_ir::stats::Estimate::Exact {
                    value: self.rows.len,
                    source: goose_ir::stats::Provenance::GeneratedRows,
                })
            }

            fn supports_distributed_scan(&self) -> bool {
                true
            }

            fn encode_stage_source(&self, _filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
                Ok(Some(encode_io_stage_scan(
                    &IoStageScanPayload::$wire(self.scan.to_owned()),
                    &[],
                    HttpUrlPolicy::BlockMetadataAndLinkLocal,
                )?))
            }

            fn plan_morsels(
                &self,
                projection: Option<&[usize]>,
                _filters: &[Expr],
                morsel_size: usize,
            ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
                self.rows.plan(projection, morsel_size)
            }

            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
            ) -> Result<Vec<RowVector>, IoError> {
                let mut batches = Vec::new();
                self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
                    batches.push(batch);
                    Ok(true)
                })?;
                Ok(batches)
            }

            fn read_morsel_streaming(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
                max_window_bytes: usize,
                on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
            ) -> Result<(), IoError> {
                read_sample(
                    morsel,
                    batch_size,
                    max_window_bytes,
                    |index, start, len| self.column(index, start, len),
                    on_batch,
                )
            }
        }
    };
}

sample_source!(SampleTableSource, Sample);
sample_source!(SampleMetadataSource, SampleMetadata);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_virtual_mount_sources_and_scale() {
        assert!(is_sample_uri(" SaMpLe://tpch"));
        let spec = SampleMountSpec::from_uri("SaMpLe://TPCH?scale_factor=0.1&seed=42").unwrap();
        assert_eq!(spec.dataset, SampleDataset::Tpch);
        assert_eq!(spec.scale_factor, 0.1);
        assert_eq!(spec.seed, 42);
        for source in [
            "sample://tpch?",
            "sample://tpch/foo",
            "sample://tpch?sf=NaN",
            "sample://tpch?sf=inf",
            "sample://tpch?sf=-1",
            "sample://tpch?sf=1001",
            "sample://tpch?sf=1&scale_factor=1",
            "sample://tpch?token=123",
            "sample://tpch?sf= 0.1",
            "sample://unknown",
        ] {
            assert!(SampleMountSpec::from_uri(source).is_err(), "{source}");
        }
        for dataset in SampleDataset::ALL {
            for table in dataset.tables() {
                let source = SampleTableSource::new(table, dataset, table, 0.0, 0).unwrap();
                assert_eq!(
                    source
                        .estimated_row_count()
                        .map(goose_ir::stats::Estimate::costing_value),
                    Some(0)
                );
                assert!(source.plan_morsels(None, &[], 1).unwrap().0.is_empty());
            }
        }
    }

    #[test]
    fn zero_scale_serializes_identically_with_either_sign() {
        let positive = SampleMountSpec::from_uri("sample://tpch?sf=0").unwrap();
        let negative = SampleMountSpec::from_uri("sample://tpch?sf=-0").unwrap();
        assert_eq!(negative.scale_factor.to_bits(), 0.0_f64.to_bits());
        assert_eq!(positive.uri(), negative.uri());

        let positive_source = positive.open("orders", "orders").unwrap();
        let negative_source = SampleTableSource::from_stage(
            "orders",
            SampleStageScan {
                dataset: SampleDataset::Tpch,
                table: "orders".into(),
                scale_factor: -0.0,
                seed: DEFAULT_SAMPLE_SEED,
            },
        )
        .unwrap();
        assert_eq!(
            negative_source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            Some(0)
        );
        assert_eq!(
            positive_source.encode_stage_source(&[]).unwrap(),
            negative_source.encode_stage_source(&[]).unwrap()
        );
    }

    #[test]
    fn sample_projection_budgets_and_stage_roundtrip() {
        let source = SampleTableSource::new(
            "orders",
            SampleDataset::Tpch,
            "orders",
            0.01,
            DEFAULT_SAMPLE_SEED,
        )
        .unwrap();
        assert!(source.plan_morsels(Some(&[99]), &[], 64).is_err());
        assert!(source.plan_morsels(None, &[], 1).unwrap().0.len() <= 4096);

        let (morsels, _) = source.plan_morsels(Some(&[]), &[], 64).unwrap();
        let budget = ScanByteBudget::new(Some(0));
        {
            let _guard = budget.enter();
            let rows = source.read_morsel(&morsels[0], 256).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].num_rows, 64);
            assert!(rows[0].columns.is_empty());
        }
        let (morsels, _) = source.plan_morsels(Some(&[0]), &[], 7).unwrap();
        {
            let _guard = budget.enter();
            assert!(source.read_morsel(&morsels[2], 256).is_err());
        }
        {
            let _guard = QueryDeadline::after_ms(Some(0)).enter();
            assert_eq!(
                source.read_morsel(&morsels[2], 256).unwrap_err().code,
                ErrorCode::Cancelled
            );
        }
        let payload = source.encode_stage_source(&[]).unwrap().unwrap();
        assert_eq!(payload[0], 1);
        let worker =
            crate::stage_scan::decode_stage_source("orders", source.schema(), &payload, Vec::new())
                .unwrap();
        let (on_worker, _) = worker.plan_morsels(Some(&[0]), &[], 14).unwrap();
        let expected = source.read_morsel(&morsels[2], 7).unwrap();
        let mut actual = Vec::new();
        worker
            .read_morsel_streaming(&on_worker[1], 256, 8, &mut |batch| {
                assert_eq!(batch.num_rows, 1);
                actual.push(batch.columns[0].get_scalar(0));
                Ok(actual.len() < 7)
            })
            .unwrap();
        assert_eq!(
            actual,
            (0..7)
                .map(|i| expected[0].columns[0].get_scalar(i))
                .collect::<Vec<_>>()
        );
        assert_eq!(crate::source_format_name(worker.as_ref()), "sample");
    }

    fn metadata_rows(source: &SampleMetadataSource) -> Vec<Vec<goose_ir::ScalarValue>> {
        let (morsels, _) = source.plan_morsels(None, &[], 5).unwrap();
        morsels
            .iter()
            .flat_map(|morsel| source.read_morsel(morsel, 3).unwrap())
            .flat_map(|batch| (0..batch.num_rows).map(move |row| batch.get_row(row)))
            .collect()
    }

    #[test]
    fn metadata_constructors_and_lookup_agree() {
        use goose_ir::ScalarValue;

        let datasets = metadata_rows(&SampleMetadataSource::datasets("datasets"));
        let expected = [
            (SampleDataset::Tpch, 8_660_030, 22),
            (SampleDataset::Telemetry, 1_300_000, 4),
            (SampleDataset::Market, 1_250_064, 4),
        ];
        assert_eq!(datasets.len(), expected.len());
        let tpch = metadata_rows(&SampleMetadataSource::tpch_queries("tpch_queries"));
        assert_eq!(tpch.len(), 22);
        for (row, (dataset, rows_at_sf1, query_count)) in datasets.iter().zip(expected) {
            let name = dataset.as_str();
            assert_eq!(
                row,
                &[
                    ScalarValue::Utf8(name.into()),
                    ScalarValue::Utf8(sample_dataset_tables(name).unwrap().join(", ")),
                    ScalarValue::Float64(0.01),
                    ScalarValue::Int64(rows_at_sf1),
                    ScalarValue::Utf8(dataset.description().into()),
                ],
            );
            let queries = metadata_rows(&SampleMetadataSource::queries("queries", Some(dataset)));
            assert_eq!(queries.len(), query_count);
            for (index, row) in queries.iter().enumerate() {
                let number = index as i32 + 1;
                assert_eq!(row[0], ScalarValue::Utf8(name.into()));
                assert_eq!(row[1], ScalarValue::Int32(number));
                assert!(matches!(&row[2], ScalarValue::Utf8(title) if !title.is_empty()));
                let sql = lookup_sample_query(&name.to_ascii_uppercase(), number).unwrap();
                assert_eq!(row[3], ScalarValue::Utf8(sql.into()));
                if dataset == SampleDataset::Tpch {
                    assert_eq!(tpch[index], [row[1].clone(), row[3].clone()]);
                }
            }
            for bad in [i32::MIN, -1, 0, query_count as i32 + 1, i32::MAX] {
                assert!(lookup_sample_query(name, bad).is_err());
            }
        }
        assert!(lookup_sample_query("unknown", 1).is_err());
        assert!(sample_dataset_tables("unknown").is_err());
    }

    #[test]
    fn metadata_preserves_order_and_projection_on_workers() {
        let source = SampleMetadataSource::queries("queries", None);
        let descriptor = source.encode_stage_source(&[]).unwrap().unwrap();
        let worker = crate::stage_scan::decode_stage_source(
            source.name(),
            source.schema(),
            &descriptor,
            Vec::new(),
        )
        .unwrap();
        assert_eq!(
            worker
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            Some(30)
        );
        let (morsels, _) = worker.plan_morsels(Some(&[1, 0]), &[], 100).unwrap();
        let rows = worker.read_morsel(&morsels[0], 100).unwrap();
        assert_eq!(rows[0].schema.field(0).name, "query_nr");
        assert_eq!(rows[0].columns[0].get_scalar(21).to_string(), "22");
        assert_eq!(rows[0].columns[0].get_scalar(22).to_string(), "1");
        assert_eq!(rows[0].columns[1].get_scalar(26).to_string(), "market");

        let (morsels, _) = worker.plan_morsels(Some(&[]), &[], 100).unwrap();
        let budget = ScanByteBudget::new(Some(0));
        let _guard = budget.enter();
        let rows = worker.read_morsel(&morsels[0], 100).unwrap();
        assert_eq!(rows[0].num_rows, 30);
        assert!(rows[0].columns.is_empty());
    }
}
