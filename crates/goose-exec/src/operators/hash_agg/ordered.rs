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

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_ir::VariantBuilder;

use super::extended::value_bytes;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;
use crate::distributed::protocol::decode_scalar;
use crate::distributed::protocol::encode_scalar;
use crate::error::ExecError;
use crate::operators::sort::compare_scalars_with_sort;

// Find the first cumulative fraction at least as large as the requested quantile.
// Multiplication followed by ceil can round an exact CDF boundary into the next row.
pub(super) fn discrete_index(count: usize, quantile: f64) -> usize {
    debug_assert!(count > 0 && (0.0..=1.0).contains(&quantile));
    let mut low = 0;
    let mut high = count - 1;
    while low < high {
        let mid = low + (high - low) / 2;
        if ((mid + 1) as f64 / count as f64) < quantile {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

#[derive(Clone, Debug)]
struct Entry {
    keys: Vec<ScalarValue>,
    value: ScalarValue,
    separator: Option<ScalarValue>,
    sequence: u64,
}

#[derive(Clone, Debug)]
pub(super) struct OrderedCollection {
    order: Arc<[SortExpr]>,
    entries: Vec<Entry>,
    heap_bytes: usize,
    quantile: Option<f64>,
}

impl OrderedCollection {
    pub(super) fn new(order: Arc<[SortExpr]>, quantile: Option<f64>) -> Self {
        Self {
            order,
            quantile,
            entries: Vec::new(),
            heap_bytes: 0,
        }
    }

    pub(super) fn allocated(&self) -> usize {
        self.entries
            .capacity()
            .saturating_mul(size_of::<Entry>())
            .saturating_add(self.heap_bytes)
    }

    fn insert(&mut self, entry: Entry) {
        let size = entry
            .keys
            .capacity()
            .saturating_mul(size_of::<ScalarValue>())
            + entry.keys.iter().map(value_bytes).sum::<usize>()
            + value_bytes(&entry.value)
            + entry.separator.as_ref().map_or(0, value_bytes);
        self.heap_bytes = self.heap_bytes.saturating_add(size);
        self.entries.push(entry);
    }

    pub(super) fn push(
        &mut self,
        value: ScalarValue,
        separator: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        self.insert(Entry {
            keys,
            value,
            separator,
            sequence: self.entries.len() as u64,
        });
    }

    pub(super) fn merge(&mut self, other: &Self) {
        for entry in &other.entries {
            self.insert(entry.clone());
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        for e in &self.entries {
            w.u64(e.sequence);
            for k in &e.keys {
                encode_scalar(&mut w, k);
            }
            encode_scalar(&mut w, &e.value);
            w.bool(e.separator.is_some());
            if let Some(s) = &e.separator {
                encode_scalar(&mut w, s);
            }
        }
        w.buf
    }

    pub(super) fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        while r.remaining() != 0 {
            let sequence = r.u64().map_err(ExecError::from_distributed)?;
            let keys = (0..self.order.len())
                .map(|_| decode_scalar(&mut r))
                .collect::<Result<_, _>>()
                .map_err(ExecError::from_distributed)?;
            let value = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            let separator = if r.bool().map_err(ExecError::from_distributed)? {
                Some(decode_scalar(&mut r).map_err(ExecError::from_distributed)?)
            } else {
                None
            };
            self.insert(Entry {
                keys,
                value,
                separator,
                sequence,
            });
        }
        Ok(())
    }

    pub(super) fn finish(
        &self,
        func: AggFunc,
        ty: &DataType,
    ) -> exn::Result<ScalarValue, ExecError> {
        if self.entries.is_empty() || (func == AggFunc::PercentileDisc && self.quantile.is_none()) {
            return Ok(ScalarValue::Null(ty.clone()));
        }
        let mut sorted: Vec<_> = self.entries.iter().collect();
        sorted.sort_unstable_by(|a, b| {
            for ((left, right), sort) in a.keys.iter().zip(&b.keys).zip(self.order.iter()) {
                let cmp = compare_scalars_with_sort(left, right, sort);
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            // Equal SQL keys have unspecified relative order. Canonicalize observable ties
            // before using the local sequence so parallel merge order cannot change a result.
            a.value
                .cmp(&b.value)
                .then_with(|| match (&a.value, &b.value) {
                    (ScalarValue::Variant(a), ScalarValue::Variant(b)) => {
                        a.as_bytes().cmp(b.as_bytes())
                    }
                    (ScalarValue::Decimal128(a, p, s), ScalarValue::Decimal128(b, q, t)) => {
                        (p, s, a).cmp(&(q, t, b))
                    }
                    (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.total_cmp(b),
                    (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.total_cmp(b),
                    _ => std::cmp::Ordering::Equal,
                })
                .then_with(|| a.separator.cmp(&b.separator))
                .then(a.sequence.cmp(&b.sequence))
        });
        if func == AggFunc::PercentileDisc {
            let quantile = self.quantile.expect("non-null discrete quantile");
            return Ok(sorted[discrete_index(sorted.len(), quantile)].value.clone());
        }
        if func == AggFunc::Mode {
            let mut best = sorted[0];
            let mut best_count = 0;
            for group in sorted.chunk_by(|a, b| a.value == b.value) {
                if group.len() > best_count {
                    best = group[0];
                    best_count = group.len();
                }
            }
            return Ok(best.value.clone());
        }
        if func == AggFunc::StringAgg {
            let mut joined = String::new();
            for (i, entry) in sorted.into_iter().enumerate() {
                if i > 0 {
                    match &entry.separator {
                        Some(ScalarValue::Utf8(s)) => joined.push_str(s),
                        None => joined.push(','),
                        _ => {}
                    }
                }
                let ScalarValue::Utf8(s) = &entry.value else {
                    exn::bail!(ExecError::invalid_sql("Expected a string aggregate value"));
                };
                joined.push_str(s);
            }
            Ok(ScalarValue::Utf8(joined))
        } else {
            let mut arr = VariantBuilder::new();
            arr.begin_array();
            for entry in sorted {
                arr.add_scalar(&entry.value).map_err(ExecError::from)?;
            }
            arr.end_array().map_err(ExecError::from)?;
            Ok(ScalarValue::Variant(arr.finish().map_err(ExecError::from)?))
        }
    }
}
