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

//! MIN and MAX over string, binary and variant values.

use goose_ir::ScalarValue;
use goose_vector::FlatVector;

pub(in crate::operators::hash_agg) struct ViewExtrema {
    pub(super) values: Vec<ScalarValue>,
    pub(super) is_min: bool,
}

impl ViewExtrema {
    pub(super) fn update(&mut self, flat: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        macro_rules! update_views {
            ($kind:ident, $get:expr) => {{
                for (group, row) in rows {
                    if flat.is_null(row) {
                        continue;
                    }
                    let value = $get(row);
                    let slot = &mut self.values[group];
                    if let ScalarValue::$kind(prev) = slot {
                        let order = value.cmp(&goose_vector::ConcreteDatum::as_ref(prev));
                        if !(if self.is_min {
                            order.is_lt()
                        } else {
                            order.is_gt()
                        }) {
                            continue;
                        }
                    }
                    *slot = ScalarValue::$kind(value.to_owned());
                }
            }};
        }
        match flat {
            FlatVector::Utf8 { views, buffers, .. } => {
                update_views!(Utf8, |i: usize| views[i].as_str(buffers));
            }
            FlatVector::Binary { views, buffers, .. } => {
                update_views!(Binary, |i: usize| views[i].0.as_bytes(buffers));
            }
            FlatVector::Variant { slices, arena, .. } => {
                update_views!(Variant, |i: usize| slices[i].as_variant(arena.as_slice()));
            }
            _ => unreachable!(),
        }
    }
    pub(super) fn add_scalar(&mut self, group: usize, value: &ScalarValue) {
        let prev = &mut self.values[group];
        if !value.is_null()
            && (prev.is_null()
                || if self.is_min {
                    value < prev
                } else {
                    value > prev
                })
        {
            prev.clone_from(value);
        }
    }
}
