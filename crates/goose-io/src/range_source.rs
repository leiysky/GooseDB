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

//! Generated integer and timestamp rows with independently addressable split boundaries.

use std::any::Any;
use std::sync::Arc;

use exn::Result;
use goose_function::temporal::MICROS_PER_DAY;
use goose_function::temporal::date_add;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::TemporalUnit;
use goose_vector::CustomMorsel;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::encode_io_stage_scan;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RangeStageScan {
    start: i64,
    stop: i64,
    step: i64,
    unit: Option<String>,
    inclusive: bool,
}

#[derive(Clone, Copy)]
enum Step {
    Fixed(i128),
    Calendar(TemporalUnit, i64),
}

/// A table that creates rows as its local or distributed morsels are consumed.
pub struct RangeTableSource {
    name: String,
    schema: Schema,
    spec: RangeStageScan,
    step: Step,
    total_rows: u64,
}

#[derive(Debug)]
struct RangeMorsel {
    offset: u64,
    len: usize,
    project_value: bool,
}

impl CustomMorsel for RangeMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.len
    }

    fn locality_sub_id(&self) -> u64 {
        self.offset
    }
}

impl RangeTableSource {
    /// Opens a generated table from the typed arguments encoded by the SQL binder.
    pub fn from_scan_query(name: &str, kind: &str, query: &str) -> Result<Self, IoError> {
        let arg = |key| {
            query
                .split('&')
                .filter_map(|x| x.split_once('='))
                .find_map(|(k, v)| (k == key).then_some(v))
        };
        let value = |key| {
            arg(key)
                .and_then(|v| v.parse::<i64>().ok())
                .ok_or_else(|| IoError::invalid_sql(format!("Invalid {kind} {key}")))
        };
        let spec = RangeStageScan {
            start: value("start")?,
            stop: value("stop")?,
            step: value("step")?,
            unit: arg("unit").map(str::to_owned),
            inclusive: kind == "generate_series",
        };
        Self::from_stage(name, spec)
    }

    pub(crate) fn from_stage(name: &str, spec: RangeStageScan) -> Result<Self, IoError> {
        if spec.step == 0 {
            exn::bail!(IoError::invalid_sql("Range step must be nonzero"));
        }
        let step = match spec.unit.as_deref() {
            None => Step::Fixed(i128::from(spec.step)),
            Some(unit) => {
                let unit = TemporalUnit::parse(unit)
                    .ok_or_else(|| IoError::invalid_sql("Invalid range interval unit"))?;
                if matches!(
                    unit,
                    TemporalUnit::Year | TemporalUnit::Quarter | TemporalUnit::Month
                ) {
                    Step::Calendar(unit, spec.step)
                } else {
                    let micros = date_add(unit, spec.step, 0)
                        .map_err(|e| IoError::overflow(e.to_string()))?;
                    Step::Fixed(micros)
                }
            }
        };
        let column = if spec.inclusive {
            "generate_series"
        } else {
            "range"
        };
        let data_type = if spec.unit.is_some() {
            DataType::TimestampMicros
        } else {
            DataType::Int64
        };
        let schema = Schema::new(vec![Field::new(column, data_type, false)]);
        let total_rows = count(&spec, step)?;
        Ok(Self {
            name: name.to_owned(),
            schema,
            spec,
            step,
            total_rows,
        })
    }

    fn value(&self, index: u64) -> Result<ScalarValue, IoError> {
        let raw = match self.step {
            Step::Fixed(width) => i128::from(self.spec.start) + i128::from(index) * width,
            Step::Calendar(unit, width) => calendar_at(self.spec.start, unit, width, index)
                .ok_or_else(|| IoError::overflow("Range timestamp overflow"))?,
        };
        let value = i64::try_from(raw).map_err(|_| IoError::overflow("Range value overflow"))?;
        Ok(if self.spec.unit.is_some() {
            ScalarValue::TimestampMicros(value)
        } else {
            ScalarValue::Int64(value)
        })
    }
}

fn calendar_at(start: i64, unit: TemporalUnit, step: i64, index: u64) -> Option<i128> {
    let span = i64::try_from(i128::from(step) * i128::from(index)).ok()?;
    date_add(unit, span, i128::from(start)).ok()
}

fn count(spec: &RangeStageScan, step: Step) -> Result<u64, IoError> {
    let forward = spec.step > 0;
    let in_range = |value: i128| {
        let order = value.cmp(&i128::from(spec.stop));
        if order.is_eq() {
            spec.inclusive
        } else {
            order.is_lt() == forward
        }
    };
    if !in_range(i128::from(spec.start)) {
        return Ok(0);
    }
    let distance = (i128::from(spec.stop) - i128::from(spec.start)).abs();
    match step {
        Step::Fixed(width) => {
            let width = width.abs();
            let rows = if spec.inclusive {
                distance / width + 1
            } else {
                (distance + width - 1) / width
            };
            u64::try_from(rows).map_err(|_| IoError::overflow("Range row count exceeds u64").into())
        }
        Step::Calendar(unit, width) => {
            // Every calendar step spans at least 28 days. Find the first excluded timestamp.
            let mut lo = 1;
            let mut hi = (distance / (28 * i128::from(MICROS_PER_DAY))) as u64 + 2;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if calendar_at(spec.start, unit, width, mid).is_some_and(in_range) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            Ok(lo)
        }
    }
}

impl TableSource for RangeTableSource {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.total_rows.saturating_mul(8))
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.total_rows,
            source: goose_ir::stats::Provenance::GeneratedRows,
        })
    }
    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn encode_stage_source(&self, _filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
        Ok(Some(encode_io_stage_scan(
            &IoStageScanPayload::Range(self.spec.clone()),
            &[],
            crate::HttpUrlPolicy::BlockMetadataAndLinkLocal,
        )?))
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let project_value = match projection {
            None | Some([0]) => true,
            Some([]) => false,
            _ => exn::bail!(IoError::invalid_sql("Invalid range projection")),
        };
        // Keep plans bounded even when a LIMIT reads a small prefix of a very large range.
        let width = (morsel_size.max(1) as u64).max(self.total_rows.div_ceil(4096));
        let mut offset = 0;
        let mut morsels = Vec::new();
        while offset < self.total_rows {
            let len = width.min(self.total_rows - offset);
            let count = usize::try_from(len)
                .map_err(|_| IoError::overflow("Range split exceeds addressable size"))?;
            morsels.push(IoMorsel::custom(RangeMorsel {
                offset,
                len: count,
                project_value,
            }));
            offset += len;
        }
        Ok((morsels, ScanPlanStats::default()))
    }

    fn read_morsel(&self, morsel: &IoMorsel, batch_size: usize) -> Result<Vec<RowVector>, IoError> {
        let mut batches = Vec::new();
        self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
            batches.push(batch);
            Ok(true)
        })?;
        Ok(batches)
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        let morsel = morsel
            .downcast_custom::<RangeMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a range morsel"))?;
        let size = batch_size
            .max(1)
            .min((max_window_bytes / std::mem::size_of::<ScalarValue>()).max(1));
        let schema = Arc::new(if morsel.project_value {
            self.schema.clone()
        } else {
            Schema::empty()
        });
        Ok(Some(Box::new(RangeMorselCursor {
            spec_start: self.spec.start,
            is_timestamp: self.spec.unit.is_some(),
            step: self.step,
            schema,
            base_offset: morsel.offset,
            total_len: morsel.len,
            project_value: morsel.project_value,
            batch_size: size,
            emitted: 0,
        })))
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let morsel = morsel
            .downcast_custom::<RangeMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a range morsel"))?;
        let size = batch_size
            .max(1)
            .min((max_window_bytes / std::mem::size_of::<ScalarValue>()).max(1));
        let schema = Arc::new(if morsel.project_value {
            self.schema.clone()
        } else {
            Schema::empty()
        });
        for offset in (0..morsel.len).step_by(size) {
            let len = size.min(morsel.len - offset);
            let columns = if morsel.project_value {
                let start = morsel.offset + offset as u64;
                let values = (start..start + len as u64)
                    .map(|row| self.value(row))
                    .collect::<Result<Vec<_>, _>>()?;
                vec![Arc::new(
                    Vector::from_scalars(&schema.field(0).data_type, &values)
                        .map_err(IoError::from_vector)?,
                )]
            } else {
                Vec::new()
            };
            let batch = RowVector::new_with_rows(schema.clone(), columns, len)
                .map_err(IoError::from_vector)?;
            if !on_batch(batch)? {
                break;
            }
        }
        Ok(())
    }
}

struct RangeMorselCursor {
    spec_start: i64,
    is_timestamp: bool,
    step: Step,
    schema: Arc<Schema>,
    base_offset: u64,
    total_len: usize,
    project_value: bool,
    batch_size: usize,
    emitted: usize,
}

impl RangeMorselCursor {
    fn value(&self, index: u64) -> Result<ScalarValue, IoError> {
        let raw = match self.step {
            Step::Fixed(width) => i128::from(self.spec_start) + i128::from(index) * width,
            Step::Calendar(unit, width) => calendar_at(self.spec_start, unit, width, index)
                .ok_or_else(|| IoError::overflow("Range timestamp overflow"))?,
        };
        let value = i64::try_from(raw).map_err(|_| IoError::overflow("Range value overflow"))?;
        Ok(if self.is_timestamp {
            ScalarValue::TimestampMicros(value)
        } else {
            ScalarValue::Int64(value)
        })
    }
}

impl goose_vector::MorselBatchCursor for RangeMorselCursor {
    fn poll_next_batch(&mut self) -> Result<goose_vector::MorselPoll, IoError> {
        if self.emitted >= self.total_len {
            return Ok(goose_vector::MorselPoll::Done);
        }
        let len = self.batch_size.min(self.total_len - self.emitted);
        let columns = if self.project_value {
            let start = self.base_offset + self.emitted as u64;
            let values = (start..start + len as u64)
                .map(|row| self.value(row))
                .collect::<Result<Vec<_>, _>>()?;
            vec![Arc::new(
                Vector::from_scalars(&self.schema.field(0).data_type, &values)
                    .map_err(IoError::from_vector)?,
            )]
        } else {
            Vec::new()
        };
        self.emitted += len;
        let batch = RowVector::new_with_rows(Arc::clone(&self.schema), columns, len)
            .map_err(IoError::from_vector)?;
        Ok(goose_vector::MorselPoll::Batch(batch))
    }
}
