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

use goose_vector::runtime_filter::ExactBitset;

use super::*;

pub(super) fn eval_inset_fast(
    vals: &[ScalarValue],
    vec: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Option<SelectivityVector>, IoError> {
    let len = vec.len();
    if vals.is_empty() {
        return Ok(Some(SelectivityVector::empty(len)));
    }
    let Vector::Flat(flat) = vec else {
        return Ok(None);
    };
    let active_bm = active.and_then(|s| s.as_bitmap());

    match flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let mut targets: Vec<&str> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Utf8(s) => targets.push(s.as_str()),
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let vs = views.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let s = vs[i].as_str(buffers);
                    targets.contains(&s)
                })
            } else {
                let set: TableSet<&str> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    set.contains(vs[i].as_str(buffers))
                })
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            let mut targets: Vec<i32> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => targets.push(*x),
                    ScalarValue::Int64(x) => {
                        if let Ok(x32) = i32::try_from(*x) {
                            targets.push(x32);
                        }
                    }
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let slice = values.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let v = slice[i];
                    targets.contains(&v)
                })
            } else {
                let set: TableSet<i32> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| set.contains(&slice[i]))
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            let mut targets: Vec<i64> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => targets.push(*x),
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => targets.push(*x as i64),
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let slice = values.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let v = slice[i];
                    targets.contains(&v)
                })
            } else {
                let set: TableSet<i64> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| set.contains(&slice[i]))
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        _ => Ok(None),
    }
}

#[inline]
pub(super) fn eval_words_mask(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    mut pred: impl FnMut(usize) -> bool,
) -> Bitmap {
    let nw = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nw);
    let full_chunks = len / 64;
    for w_idx in 0..full_chunks {
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => u64::MAX,
        };
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        let base = w_idx * 64;
        let mut word = 0u64;
        if active_bm.is_none() && nulls_bm.is_none() {
            for bit in 0..64 {
                word |= u64::from(pred(base + bit)) << bit;
            }
        } else {
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
        }
        words.push(word);
    }
    let tail = len % 64;
    if tail != 0 {
        let w_idx = full_chunks;
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => (1u64 << tail) - 1,
        };
        if base_mask == 0 {
            words.push(0);
        } else {
            let base = full_chunks * 64;
            let mut word = 0u64;
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
            words.push(word);
        }
    }
    Bitmap::from_raw_words(words.freeze(), len)
}

#[inline(always)]
pub(super) fn cmp_ord<T: PartialOrd>(v: T, op: BinaryOp, lit: T) -> bool {
    match op {
        BinaryOp::Eq => v == lit,
        BinaryOp::NotEq => v != lit,
        BinaryOp::Lt => v < lit,
        BinaryOp::LtEq => v <= lit,
        BinaryOp::Gt => v > lit,
        BinaryOp::GtEq => v >= lit,
        _ => false,
    }
}

#[inline(always)]
pub(super) fn rf_bitset_i32(v: i32, min: i32, span: u32, bitset: &ExactBitset) -> bool {
    let off = (v as u32).wrapping_sub(min as u32);
    if off > span {
        return false;
    }
    bitset.might_contain_offset(u64::from(off))
}

#[inline(always)]
pub(super) fn rf_bitset_i64(v: i64, min: i64, span: u64, bitset: &ExactBitset) -> bool {
    let off = (v as u64).wrapping_sub(min as u64);
    if off > span {
        return false;
    }
    bitset.might_contain_offset(off)
}

pub(super) enum I32Atom<'a> {
    RfBitset {
        min: i32,
        span: u32,
        bitset: &'a ExactBitset,
    },
    RfBloom {
        min: i32,
        max: i32,
        bloom: &'a BloomFilter,
    },
    RfBitsetI64 {
        min: i64,
        span: u64,
        bitset: &'a ExactBitset,
    },
    RfBloomI64 {
        min: i64,
        max: i64,
        bloom: &'a BloomFilter,
    },
    RfRangeI64 {
        lo: i64,
        hi: i64,
    },
    Cmp {
        op: BinaryOp,
        lit: i32,
    },
    CmpI64 {
        op: BinaryOp,
        lit: i64,
    },
    Between {
        lo: i32,
        hi: i32,
    },
    BetweenI64 {
        lo: i64,
        hi: i64,
    },
    InSet(Vec<i32>),
}

impl<'a> I32Atom<'a> {
    #[inline(always)]
    pub(super) fn matches(&self, v: i32) -> bool {
        match self {
            I32Atom::RfBitset { min, span, bitset } => rf_bitset_i32(v, *min, *span, bitset),
            I32Atom::RfBloom { min, max, bloom } => {
                v >= *min && v <= *max && bloom.might_contain_i64(i64::from(v))
            }
            I32Atom::RfBitsetI64 { min, span, bitset } => {
                rf_bitset_i64(v as i64, *min, *span, bitset)
            }
            I32Atom::RfBloomI64 { min, max, bloom } => {
                let v64 = v as i64;
                v64 >= *min && v64 <= *max && bloom.might_contain_i64(v64)
            }
            I32Atom::RfRangeI64 { lo, hi } => {
                let v64 = v as i64;
                v64 >= *lo && v64 <= *hi
            }
            I32Atom::Cmp { op, lit } => cmp_ord(v, *op, *lit),
            I32Atom::CmpI64 { op, lit } => cmp_ord(v as i64, *op, *lit),
            I32Atom::Between { lo, hi } => v >= *lo && v <= *hi,
            I32Atom::BetweenI64 { lo, hi } => {
                let v64 = v as i64;
                v64 >= *lo && v64 <= *hi
            }
            I32Atom::InSet(vals) => vals.contains(&v),
        }
    }
}

pub(super) enum CompiledI32<'a> {
    AlwaysTrue,
    AlwaysFalse,
    SingleRfBitset {
        min: i32,
        span: u32,
        bitset: &'a ExactBitset,
    },
    SingleRfBloom {
        min: i32,
        max: i32,
        bloom: &'a BloomFilter,
    },
    SingleBetween {
        lo: i32,
        hi: i32,
    },
    SingleCmp {
        op: BinaryOp,
        lit: i32,
    },
    Multi(Vec<I32Atom<'a>>),
}

impl<'a> CompiledI32<'a> {
    pub(super) fn compile(preds: &'a [EarlyPredicate]) -> Option<Self> {
        if let Some((lo, hi)) = integer_bounds(preds, i32::MIN.into(), i32::MAX.into(), |v| match v
        {
            ScalarValue::Int32(n) | ScalarValue::Date32(n) => Some((*n).into()),
            ScalarValue::Int64(n) => Some((*n).into()),
            _ => None,
        }) {
            return Some(if lo > hi {
                Self::AlwaysFalse
            } else {
                Self::SingleBetween {
                    lo: lo as i32,
                    hi: hi as i32,
                }
            });
        }
        let mut atoms = Vec::with_capacity(preds.len());
        for pred in preds {
            match pred {
                EarlyPredicate::Like(_)
                | EarlyPredicate::NotLike(_)
                | EarlyPredicate::IsNull
                | EarlyPredicate::IsNotNull => return None,
                EarlyPredicate::Runtime(rf) => match &rf.kind {
                    RuntimeFilterKind::Empty => return Some(Self::AlwaysFalse),
                    RuntimeFilterKind::Int32 {
                        min,
                        max,
                        exact_bitset,
                        bloom,
                    } => {
                        if *min > *max {
                            return Some(Self::AlwaysFalse);
                        }
                        if let Some(bs) = exact_bitset {
                            let span = (*max as i64 - *min as i64) as u32;
                            atoms.push(I32Atom::RfBitset {
                                min: *min,
                                span,
                                bitset: bs,
                            });
                        } else if let Some(bf) = bloom {
                            atoms.push(I32Atom::RfBloom {
                                min: *min,
                                max: *max,
                                bloom: bf,
                            });
                        } else {
                            atoms.push(I32Atom::Between { lo: *min, hi: *max });
                        }
                    }
                    RuntimeFilterKind::Int64 {
                        min,
                        max,
                        exact_bitset,
                        bloom,
                    } => {
                        if *min > *max || *min > i32::MAX as i64 || *max < i32::MIN as i64 {
                            return Some(Self::AlwaysFalse);
                        }
                        if let Some(bs) = exact_bitset {
                            let span = (*max as i128 - *min as i128) as u64;
                            atoms.push(I32Atom::RfBitsetI64 {
                                min: *min,
                                span,
                                bitset: bs,
                            });
                        } else if let Some(bf) = bloom {
                            atoms.push(I32Atom::RfBloomI64 {
                                min: *min,
                                max: *max,
                                bloom: bf,
                            });
                        } else {
                            atoms.push(I32Atom::RfRangeI64 { lo: *min, hi: *max });
                        }
                    }
                    RuntimeFilterKind::Utf8 { .. } | RuntimeFilterKind::Range { .. } => {
                        return None;
                    }
                },
                EarlyPredicate::Cmp { op, lit } => {
                    if !op.is_comparison() {
                        return None;
                    }
                    if lit.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    match lit {
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => {
                            atoms.push(I32Atom::Cmp { op: *op, lit: *x });
                        }
                        ScalarValue::Int64(x) => {
                            if let Ok(x32) = i32::try_from(*x) {
                                atoms.push(I32Atom::Cmp { op: *op, lit: x32 });
                            } else {
                                atoms.push(I32Atom::CmpI64 { op: *op, lit: *x });
                            }
                        }
                        _ => return None,
                    }
                }
                EarlyPredicate::Between { low, high } => {
                    if low.is_null() || high.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    let lo64 = match low {
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
                        ScalarValue::Int64(x) => *x,
                        _ => return None,
                    };
                    let hi64 = match high {
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
                        ScalarValue::Int64(x) => *x,
                        _ => return None,
                    };
                    if lo64 > hi64 {
                        return Some(Self::AlwaysFalse);
                    }
                    if let (Ok(lo), Ok(hi)) = (i32::try_from(lo64), i32::try_from(hi64)) {
                        atoms.push(I32Atom::Between { lo, hi });
                    } else {
                        atoms.push(I32Atom::BetweenI64 { lo: lo64, hi: hi64 });
                    }
                }
                EarlyPredicate::InSet(vals) => {
                    if vals.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    let mut set = Vec::with_capacity(vals.len());
                    for sv in vals {
                        match sv {
                            ScalarValue::Int32(x) | ScalarValue::Date32(x) => set.push(*x),
                            ScalarValue::Int64(x) => {
                                if let Ok(x32) = i32::try_from(*x) {
                                    set.push(x32);
                                }
                            }
                            ScalarValue::Null(_) => {}
                            _ => return None,
                        }
                    }
                    if set.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    if set.len() == 1 {
                        atoms.push(I32Atom::Cmp {
                            op: BinaryOp::Eq,
                            lit: set[0],
                        });
                    } else {
                        atoms.push(I32Atom::InSet(set));
                    }
                }
            }
        }
        if atoms.is_empty() {
            return Some(Self::AlwaysTrue);
        }
        if atoms.len() == 1 {
            return Some(match atoms.pop().unwrap() {
                I32Atom::RfBitset { min, span, bitset } => {
                    Self::SingleRfBitset { min, span, bitset }
                }
                I32Atom::RfBloom { min, max, bloom } => Self::SingleRfBloom { min, max, bloom },
                I32Atom::Between { lo, hi } => Self::SingleBetween { lo, hi },
                I32Atom::Cmp { op, lit } => Self::SingleCmp { op, lit },
                other => Self::Multi(vec![other]),
            });
        }
        Some(Self::Multi(atoms))
    }
}

pub(super) enum I64Atom<'a> {
    RfBitset {
        min: i64,
        span: u64,
        bitset: &'a ExactBitset,
    },
    RfBloom {
        min: i64,
        max: i64,
        bloom: &'a BloomFilter,
    },
    Cmp {
        op: BinaryOp,
        lit: i64,
    },
    Between {
        lo: i64,
        hi: i64,
    },
    InSet(Vec<i64>),
}

impl<'a> I64Atom<'a> {
    #[inline(always)]
    pub(super) fn matches(&self, v: i64) -> bool {
        match self {
            I64Atom::RfBitset { min, span, bitset } => rf_bitset_i64(v, *min, *span, bitset),
            I64Atom::RfBloom { min, max, bloom } => {
                v >= *min && v <= *max && bloom.might_contain_i64(v)
            }
            I64Atom::Cmp { op, lit } => cmp_ord(v, *op, *lit),
            I64Atom::Between { lo, hi } => v >= *lo && v <= *hi,
            I64Atom::InSet(vals) => vals.contains(&v),
        }
    }
}

pub(super) enum CompiledI64<'a> {
    AlwaysTrue,
    AlwaysFalse,
    SingleRfBitset {
        min: i64,
        span: u64,
        bitset: &'a ExactBitset,
    },
    SingleRfBloom {
        min: i64,
        max: i64,
        bloom: &'a BloomFilter,
    },
    SingleBetween {
        lo: i64,
        hi: i64,
    },
    SingleCmp {
        op: BinaryOp,
        lit: i64,
    },
    Multi(Vec<I64Atom<'a>>),
}

impl<'a> CompiledI64<'a> {
    pub(super) fn compile(preds: &'a [EarlyPredicate]) -> Option<Self> {
        if let Some((lo, hi)) = integer_bounds(preds, i64::MIN.into(), i64::MAX.into(), |v| match v
        {
            ScalarValue::Int32(n) | ScalarValue::Date32(n) => Some((*n).into()),
            ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Some((*n).into()),
            _ => None,
        }) {
            return Some(if lo > hi {
                Self::AlwaysFalse
            } else {
                Self::SingleBetween {
                    lo: lo as i64,
                    hi: hi as i64,
                }
            });
        }
        let mut atoms = Vec::with_capacity(preds.len());
        for pred in preds {
            match pred {
                EarlyPredicate::Like(_)
                | EarlyPredicate::NotLike(_)
                | EarlyPredicate::IsNull
                | EarlyPredicate::IsNotNull => return None,
                EarlyPredicate::Runtime(rf) => match &rf.kind {
                    RuntimeFilterKind::Empty => return Some(Self::AlwaysFalse),
                    RuntimeFilterKind::Int64 {
                        min,
                        max,
                        exact_bitset,
                        bloom,
                    } => {
                        if *min > *max {
                            return Some(Self::AlwaysFalse);
                        }
                        if let Some(bs) = exact_bitset {
                            let span = (*max as i128 - *min as i128) as u64;
                            atoms.push(I64Atom::RfBitset {
                                min: *min,
                                span,
                                bitset: bs,
                            });
                        } else if let Some(bf) = bloom {
                            atoms.push(I64Atom::RfBloom {
                                min: *min,
                                max: *max,
                                bloom: bf,
                            });
                        } else {
                            atoms.push(I64Atom::Between { lo: *min, hi: *max });
                        }
                    }
                    RuntimeFilterKind::Int32 {
                        min,
                        max,
                        exact_bitset,
                        bloom,
                    } => {
                        let min64 = *min as i64;
                        let max64 = *max as i64;
                        if min64 > max64 {
                            return Some(Self::AlwaysFalse);
                        }
                        if let Some(bs) = exact_bitset {
                            let span = (max64 - min64) as u64;
                            atoms.push(I64Atom::RfBitset {
                                min: min64,
                                span,
                                bitset: bs,
                            });
                        } else if let Some(bf) = bloom {
                            atoms.push(I64Atom::RfBloom {
                                min: min64,
                                max: max64,
                                bloom: bf,
                            });
                        } else {
                            atoms.push(I64Atom::Between {
                                lo: min64,
                                hi: max64,
                            });
                        }
                    }
                    RuntimeFilterKind::Utf8 { .. } | RuntimeFilterKind::Range { .. } => {
                        return None;
                    }
                },
                EarlyPredicate::Cmp { op, lit } => {
                    if !op.is_comparison() {
                        return None;
                    }
                    if lit.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    match lit {
                        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => {
                            atoms.push(I64Atom::Cmp { op: *op, lit: *x });
                        }
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => {
                            atoms.push(I64Atom::Cmp {
                                op: *op,
                                lit: *x as i64,
                            });
                        }
                        _ => return None,
                    }
                }
                EarlyPredicate::Between { low, high } => {
                    if low.is_null() || high.is_null() {
                        return Some(Self::AlwaysFalse);
                    }
                    let lo = match low {
                        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
                        _ => return None,
                    };
                    let hi = match high {
                        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
                        ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as i64,
                        _ => return None,
                    };
                    if lo > hi {
                        return Some(Self::AlwaysFalse);
                    }
                    atoms.push(I64Atom::Between { lo, hi });
                }
                EarlyPredicate::InSet(vals) => {
                    if vals.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    let mut set = Vec::with_capacity(vals.len());
                    for sv in vals {
                        match sv {
                            ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => set.push(*x),
                            ScalarValue::Int32(x) | ScalarValue::Date32(x) => set.push(*x as i64),
                            ScalarValue::Null(_) => {}
                            _ => return None,
                        }
                    }
                    if set.is_empty() {
                        return Some(Self::AlwaysFalse);
                    }
                    if set.len() == 1 {
                        atoms.push(I64Atom::Cmp {
                            op: BinaryOp::Eq,
                            lit: set[0],
                        });
                    } else {
                        atoms.push(I64Atom::InSet(set));
                    }
                }
            }
        }
        if atoms.is_empty() {
            return Some(Self::AlwaysTrue);
        }
        if atoms.len() == 1 {
            return Some(match atoms.pop().unwrap() {
                I64Atom::RfBitset { min, span, bitset } => {
                    Self::SingleRfBitset { min, span, bitset }
                }
                I64Atom::RfBloom { min, max, bloom } => Self::SingleRfBloom { min, max, bloom },
                I64Atom::Between { lo, hi } => Self::SingleBetween { lo, hi },
                I64Atom::Cmp { op, lit } => Self::SingleCmp { op, lit },
                other => Self::Multi(vec![other]),
            });
        }
        Some(Self::Multi(atoms))
    }
}

pub(super) enum FloatAtom<T> {
    Cmp { op: BinaryOp, lit: T },
    Between { lo: T, hi: T },
    InSet(Vec<T>),
}

impl<T: Copy + Ord> FloatAtom<T> {
    #[inline(always)]
    pub(super) fn matches(&self, v: T) -> bool {
        match self {
            FloatAtom::Cmp { op, lit } => cmp_ord(v, *op, *lit),
            FloatAtom::Between { lo, hi } => v >= *lo && v <= *hi,
            FloatAtom::InSet(vals) => vals.contains(&v),
        }
    }
}

pub(super) enum CompiledFloat<T> {
    AlwaysTrue,
    AlwaysFalse,
    SingleBetween { lo: T, hi: T },
    SingleCmp { op: BinaryOp, lit: T },
    Multi(Vec<FloatAtom<T>>),
}

fn compile_float<T: Ord>(
    preds: &[EarlyPredicate],
    literal: impl Fn(&ScalarValue) -> Option<T>,
) -> Option<CompiledFloat<T>> {
    let mut atoms = Vec::with_capacity(preds.len());
    for pred in preds {
        match pred {
            EarlyPredicate::Like(_)
            | EarlyPredicate::NotLike(_)
            | EarlyPredicate::IsNull
            | EarlyPredicate::IsNotNull => return None,
            EarlyPredicate::Runtime(rf) => match rf.kind {
                RuntimeFilterKind::Empty => return Some(CompiledFloat::AlwaysFalse),
                _ => return None,
            },
            EarlyPredicate::Cmp { op, lit } => {
                if !op.is_comparison() {
                    return None;
                }
                if lit.is_null() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::Cmp {
                    op: *op,
                    lit: literal(lit)?,
                });
            }
            EarlyPredicate::Between { low, high } => {
                if low.is_null() || high.is_null() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                let (lo, hi) = (literal(low)?, literal(high)?);
                if lo > hi {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::Between { lo, hi });
            }
            EarlyPredicate::InSet(vals) => {
                let set = vals
                    .iter()
                    .filter(|v| !v.is_null())
                    .map(&literal)
                    .collect::<Option<Vec<_>>>()?;
                if set.is_empty() {
                    return Some(CompiledFloat::AlwaysFalse);
                }
                atoms.push(FloatAtom::InSet(set));
            }
        }
    }
    if atoms.is_empty() {
        return Some(CompiledFloat::AlwaysTrue);
    }
    if atoms.len() == 1 {
        return Some(match atoms.pop().unwrap() {
            FloatAtom::Between { lo, hi } => CompiledFloat::SingleBetween { lo, hi },
            FloatAtom::Cmp { op, lit } => CompiledFloat::SingleCmp { op, lit },
            other => CompiledFloat::Multi(vec![other]),
        });
    }
    Some(CompiledFloat::Multi(atoms))
}

pub(super) enum CompiledPreds<'a> {
    I32(CompiledI32<'a>),
    I64(CompiledI64<'a>),
    F32(CompiledFloat<goose_vector::OrderedF32>),
    F64(CompiledFloat<goose_vector::OrderedF64>),
}

/// Intersect SQL bounds once, including open endpoints outside the physical
/// range. Wider arithmetic keeps `< MIN` and `> MAX` empty without overflow.
fn integer_bounds(
    preds: &[EarlyPredicate],
    mut lo: i128,
    mut hi: i128,
    literal: impl Fn(&ScalarValue) -> Option<i128>,
) -> Option<(i128, i128)> {
    if preds.len() < 2 {
        return None;
    }
    for pred in preds {
        match pred {
            EarlyPredicate::Between { low, high } => {
                lo = lo.max(literal(low)?);
                hi = hi.min(literal(high)?);
            }
            EarlyPredicate::Cmp { op, lit } => {
                let v = literal(lit)?;
                match op {
                    BinaryOp::Gt => lo = lo.max(v + 1),
                    BinaryOp::GtEq => lo = lo.max(v),
                    BinaryOp::Lt => hi = hi.min(v - 1),
                    BinaryOp::LtEq => hi = hi.min(v),
                    BinaryOp::Eq => {
                        lo = lo.max(v);
                        hi = hi.min(v);
                    }
                    _ => return None,
                }
            }
            _ => return None,
        }
    }
    Some((lo, hi))
}

impl<'a> CompiledPreds<'a> {
    pub(super) fn compile(dt: &DataType, preds: &'a [EarlyPredicate]) -> Option<Self> {
        match dt {
            DataType::Int32 | DataType::Date32 => CompiledI32::compile(preds).map(Self::I32),
            DataType::Int64 | DataType::TimestampMicros => {
                CompiledI64::compile(preds).map(Self::I64)
            }
            DataType::Float32 => compile_float(preds, |v| match v {
                ScalarValue::Float32(x) => Some(goose_vector::OrderedF32(*x)),
                _ => None,
            })
            .map(Self::F32),
            DataType::Float64 => compile_float(preds, |v| match v {
                ScalarValue::Float64(x) => Some(goose_vector::OrderedF64(*x)),
                ScalarValue::Float32(x) => Some(goose_vector::OrderedF64(f64::from(*x))),
                ScalarValue::Int32(x) => Some(goose_vector::OrderedF64(f64::from(*x))),
                // Wider integer comparisons use the vector kernel's exact mixed-type semantics.
                _ => None,
            })
            .map(Self::F64),
            _ => None,
        }
    }

    pub(super) fn is_always_false(&self) -> bool {
        matches!(
            self,
            Self::I32(CompiledI32::AlwaysFalse)
                | Self::I64(CompiledI64::AlwaysFalse)
                | Self::F32(CompiledFloat::AlwaysFalse)
                | Self::F64(CompiledFloat::AlwaysFalse)
        )
    }
}

/// Evaluates a compiled predicate directly over raw fixed-width little-endian dictionary bytes,
/// populating `words` (`ceil(num_values / 64)` u64 words) and returning the number of matching
/// entries.
pub(super) fn eval_compiled_on_raw_dict(
    compiled: &CompiledPreds<'_>,
    raw_buf: &[u8],
    num_values: usize,
    words: &mut Vec<u64>,
) -> usize {
    fn run_raw<T: FixedLe>(
        raw_buf: &[u8],
        num_values: usize,
        words: &mut Vec<u64>,
        mut pred: impl FnMut(T) -> bool,
    ) -> usize {
        let nw = num_values.div_ceil(64);
        words.clear();
        words.reserve(nw);
        let full_words = num_values / 64;
        let mut count = 0usize;
        let sz = T::SIZE;
        for w_idx in 0..full_words {
            let base = w_idx * 64 * sz;
            let mut w = 0u64;
            for bit in 0..64 {
                let off = base + bit * sz;
                let v = T::from_le_slice(&raw_buf[off..off + sz]);
                w |= u64::from(pred(v)) << bit;
            }
            count += w.count_ones() as usize;
            words.push(w);
        }
        let rem = num_values % 64;
        if rem != 0 {
            let base = full_words * 64 * sz;
            let mut w = 0u64;
            for bit in 0..rem {
                let off = base + bit * sz;
                let v = T::from_le_slice(&raw_buf[off..off + sz]);
                w |= u64::from(pred(v)) << bit;
            }
            count += w.count_ones() as usize;
            words.push(w);
        }
        count
    }

    match compiled {
        CompiledPreds::I32(c) => match c {
            CompiledI32::AlwaysFalse => {
                words.clear();
                words.resize(num_values.div_ceil(64), 0);
                0
            }
            CompiledI32::AlwaysTrue => {
                words.clear();
                words.resize(num_values.div_ceil(64), u64::MAX);
                if let Some(last) = words.last_mut() {
                    let rem = num_values % 64;
                    if rem != 0 {
                        *last = (1u64 << rem) - 1;
                    }
                }
                num_values
            }
            CompiledI32::SingleRfBitset { min, span, bitset } => {
                let (min, span, bitset) = (*min, *span, *bitset);
                run_raw::<i32>(raw_buf, num_values, words, move |v| {
                    rf_bitset_i32(v, min, span, bitset)
                })
            }
            CompiledI32::SingleRfBloom { min, max, bloom } => {
                let (min, max, bloom) = (*min, *max, *bloom);
                let blocks = bloom.blocks_slice();
                if let Some(rb) = bloom.range_block() {
                    run_raw::<i32>(raw_buf, num_values, words, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        let v64 = i64::from(v);
                        rb.block_index(v64).is_some_and(|idx| {
                            let m = goose_vector::runtime_filter::probe_mask_for_hash(hash_u64(
                                v64 as u64,
                            ));
                            (blocks[idx] & m) == m
                        })
                    })
                } else {
                    let mask = blocks.len() - 1;
                    run_raw::<i32>(raw_buf, num_values, words, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        let h = hash_u64(i64::from(v) as u64);
                        let m = goose_vector::runtime_filter::probe_mask_for_hash(h);
                        (blocks[(h as usize) & mask] & m) == m
                    })
                }
            }
            CompiledI32::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                run_raw::<i32>(raw_buf, num_values, words, move |v| v >= lo && v <= hi)
            }
            CompiledI32::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                run_raw::<i32>(raw_buf, num_values, words, move |v| cmp_ord(v, op, lit))
            }
            CompiledI32::Multi(atoms) => run_raw::<i32>(raw_buf, num_values, words, |v| {
                atoms.iter().all(|a| a.matches(v))
            }),
        },
        CompiledPreds::I64(c) => match c {
            CompiledI64::AlwaysFalse => {
                words.clear();
                words.resize(num_values.div_ceil(64), 0);
                0
            }
            CompiledI64::AlwaysTrue => {
                words.clear();
                words.resize(num_values.div_ceil(64), u64::MAX);
                if let Some(last) = words.last_mut() {
                    let rem = num_values % 64;
                    if rem != 0 {
                        *last = (1u64 << rem) - 1;
                    }
                }
                num_values
            }
            CompiledI64::SingleRfBitset { min, span, bitset } => {
                let (min, span, bitset) = (*min, *span, *bitset);
                run_raw::<i64>(raw_buf, num_values, words, move |v| {
                    rf_bitset_i64(v, min, span, bitset)
                })
            }
            CompiledI64::SingleRfBloom { min, max, bloom } => {
                let (min, max, bloom) = (*min, *max, *bloom);
                let blocks = bloom.blocks_slice();
                if let Some(rb) = bloom.range_block() {
                    run_raw::<i64>(raw_buf, num_values, words, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        rb.block_index(v).is_some_and(|idx| {
                            let m = goose_vector::runtime_filter::probe_mask_for_hash(hash_u64(
                                v as u64,
                            ));
                            (blocks[idx] & m) == m
                        })
                    })
                } else {
                    let mask = blocks.len() - 1;
                    run_raw::<i64>(raw_buf, num_values, words, move |v| {
                        if v < min || v > max {
                            return false;
                        }
                        let h = hash_u64(v as u64);
                        let m = goose_vector::runtime_filter::probe_mask_for_hash(h);
                        (blocks[(h as usize) & mask] & m) == m
                    })
                }
            }
            CompiledI64::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                run_raw::<i64>(raw_buf, num_values, words, move |v| v >= lo && v <= hi)
            }
            CompiledI64::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                run_raw::<i64>(raw_buf, num_values, words, move |v| cmp_ord(v, op, lit))
            }
            CompiledI64::Multi(atoms) => run_raw::<i64>(raw_buf, num_values, words, |v| {
                atoms.iter().all(|a| a.matches(v))
            }),
        },
        CompiledPreds::F32(c) => match c {
            CompiledFloat::AlwaysFalse => {
                words.clear();
                words.resize(num_values.div_ceil(64), 0);
                0
            }
            CompiledFloat::AlwaysTrue => {
                words.clear();
                words.resize(num_values.div_ceil(64), u64::MAX);
                if let Some(last) = words.last_mut() {
                    let rem = num_values % 64;
                    if rem != 0 {
                        *last = (1u64 << rem) - 1;
                    }
                }
                num_values
            }
            CompiledFloat::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                run_raw::<f32>(raw_buf, num_values, words, move |v| {
                    (lo..=hi).contains(&goose_vector::OrderedF32(v))
                })
            }
            CompiledFloat::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                run_raw::<f32>(raw_buf, num_values, words, move |v| {
                    cmp_ord(goose_vector::OrderedF32(v), op, lit)
                })
            }
            CompiledFloat::Multi(atoms) => run_raw::<f32>(raw_buf, num_values, words, |v| {
                atoms.iter().all(|a| a.matches(goose_vector::OrderedF32(v)))
            }),
        },
        CompiledPreds::F64(c) => match c {
            CompiledFloat::AlwaysFalse => {
                words.clear();
                words.resize(num_values.div_ceil(64), 0);
                0
            }
            CompiledFloat::AlwaysTrue => {
                words.clear();
                words.resize(num_values.div_ceil(64), u64::MAX);
                if let Some(last) = words.last_mut() {
                    let rem = num_values % 64;
                    if rem != 0 {
                        *last = (1u64 << rem) - 1;
                    }
                }
                num_values
            }
            CompiledFloat::SingleBetween { lo, hi } => {
                let (lo, hi) = (*lo, *hi);
                run_raw::<f64>(raw_buf, num_values, words, move |v| {
                    (lo..=hi).contains(&goose_vector::OrderedF64(v))
                })
            }
            CompiledFloat::SingleCmp { op, lit } => {
                let (op, lit) = (*op, *lit);
                run_raw::<f64>(raw_buf, num_values, words, move |v| {
                    cmp_ord(goose_vector::OrderedF64(v), op, lit)
                })
            }
            CompiledFloat::Multi(atoms) => run_raw::<f64>(raw_buf, num_values, words, |v| {
                atoms.iter().all(|a| a.matches(goose_vector::OrderedF64(v)))
            }),
        },
    }
}

#[inline(always)]
pub(super) fn dict_word_is_set(words: &[u64], dict_len: usize, id: u32) -> bool {
    let idx = id as usize;
    idx < dict_len && ((words[idx >> 6] >> (idx & 63)) & 1) != 0
}

// ============================================================================
// Column capabilities
// ============================================================================

#[inline(always)]
pub(super) fn dict_word_is_set_checked(words: &[u64], id: u32) -> bool {
    let idx = id as usize;
    ((words[idx >> 6] >> (idx & 63)) & 1) != 0
}

#[cfg(test)]
mod range_tests {
    use super::*;
    #[test]
    fn intersect_integer_bounds_before_decoding() {
        let cmp = |op, n| EarlyPredicate::Cmp {
            op,
            lit: ScalarValue::Int64(n),
        };
        let p = [
            cmp(BinaryOp::GtEq, 3),
            cmp(BinaryOp::Lt, 9),
            cmp(BinaryOp::Gt, 4),
        ];
        assert!(matches!(
            CompiledI32::compile(&p),
            Some(CompiledI32::SingleBetween { lo: 5, hi: 8 })
        ));
        assert!(matches!(
            CompiledI64::compile(&p),
            Some(CompiledI64::SingleBetween { lo: 5, hi: 8 })
        ));
        for p in [
            [cmp(BinaryOp::Gt, i64::MAX), cmp(BinaryOp::LtEq, i64::MAX)],
            [cmp(BinaryOp::Lt, i64::MIN), cmp(BinaryOp::GtEq, i64::MIN)],
        ] {
            assert!(matches!(
                CompiledI64::compile(&p),
                Some(CompiledI64::AlwaysFalse)
            ));
        }
        let p = [
            cmp(BinaryOp::Gt, i32::MAX as i64),
            cmp(BinaryOp::LtEq, i64::MAX),
        ];
        assert!(matches!(
            CompiledI32::compile(&p),
            Some(CompiledI32::AlwaysFalse)
        ));
        assert!(matches!(
            CompiledI64::compile(&p),
            Some(CompiledI64::SingleBetween { .. })
        ));
    }
}
