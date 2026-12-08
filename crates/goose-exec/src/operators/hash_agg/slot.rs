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

use goose_ir::hash::TableSet;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use super::count_distinct::DistinctCounts;
use super::extended;
use super::numeric::add_variance;
use super::numeric::merge_variance;
use super::numeric::NumericAcc;
use super::numeric::WideDecimal;
use crate::error::ExecError;
use crate::operators::ordering::sql_cmp_f64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HashAggMode {
    /// Partial-state output still needs the SQL result types to merge widened states.
    RollupPartial(Vec<DataType>),
    Rollup,
    Single,
    Partial,
    Final,
}

#[derive(Debug, Clone)]
pub struct AggSpec {
    pub func: AggFunc,
    pub arg_expr: Option<Expr>,
    pub(crate) extra_arg: Option<Expr>,
    pub(crate) extra_type: DataType,
    pub(crate) filter_expr: Option<Expr>,
    pub(crate) order_by: Arc<[goose_ir::SortExpr]>,
    pub distinct: bool,
    pub(super) wide_decimal_sum: bool,
    pub input_type: DataType,
    pub output_type: DataType,
    pub name: String,
}

/// Derived execution and planning capabilities for an aggregate specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AggCapabilities {
    pub(crate) radix_stage_raw: bool,
    pub(crate) radix_stage_final: bool,
    pub(crate) unique_partial_direct_finalize: bool,
    pub(crate) needs_raw_spill: bool,
    pub(crate) spillable_partial_state: bool,
    pub(crate) streaming_partial_flush: bool,
    pub(crate) partial_accumulates_multiple_values: bool,
    pub(crate) order_insensitive_ordinal: bool,
    pub(crate) config_extra_arg: bool,
}

impl AggSpec {
    pub(crate) fn capabilities(&self) -> AggCapabilities {
        let core = !self.func.is_extended();
        let holistic = self.func.is_holistic();
        let spillable_partial_state =
            !self.distinct && (self.func != AggFunc::StddevSamp || self.input_type.is_numeric());
        AggCapabilities {
            radix_stage_raw: core
                || (self.func == AggFunc::StddevSampCentered
                    && self.input_type.is_integer()
                    && self.extra_arg.is_none()
                    && self.order_by.is_empty()),
            radix_stage_final: core || self.has_int_centered_stddev_state(),
            unique_partial_direct_finalize: !self.distinct && (core || self.func.uses_moments()),
            needs_raw_spill: holistic || self.distinct,
            spillable_partial_state,
            streaming_partial_flush: spillable_partial_state && !holistic,
            partial_accumulates_multiple_values: matches!(
                self.func,
                AggFunc::StringAgg
                    | AggFunc::ArrayAgg
                    | AggFunc::ApproxCountDistinct
                    | AggFunc::Mode
                    | AggFunc::PercentileDisc
            ),
            order_insensitive_ordinal: matches!(
                self.func,
                AggFunc::Count
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::BoolAnd
                    | AggFunc::BoolOr
                    | AggFunc::ApproxCountDistinct
                    | AggFunc::Median
                    | AggFunc::PercentileCont
            ),
            config_extra_arg: holistic || self.func == AggFunc::ApproxCountDistinct,
        }
    }

    pub(super) fn supports_radix_staging(&self, merging_partials: bool) -> bool {
        let caps = self.capabilities();
        if merging_partials {
            caps.radix_stage_final
        } else {
            caps.radix_stage_raw
        }
    }

    fn needs_wide_sum(func: AggFunc, input: &DataType) -> bool {
        func == AggFunc::Sum && matches!(input, DataType::Decimal(p, _) if *p > 18)
    }

    /// Once values have been deduplicated, replay uses ordinary aggregate state.
    pub(super) fn after_dedup(&self) -> Self {
        Self {
            distinct: false,
            wide_decimal_sum: Self::needs_wide_sum(self.func, &self.input_type),
            ..self.clone()
        }
    }

    /// Sort keys that determine this aggregate's result. Other aggregates ignore ORDER BY.
    pub(super) fn ordering(&self) -> &[goose_ir::SortExpr] {
        if self.func.accepts_order_by() {
            &self.order_by
        } else {
            &[]
        }
    }

    fn unwrap_aggregate(expr: &Expr) -> exn::Result<(&Expr, String), ExecError> {
        let (inner, name) = match expr {
            Expr::Alias { expr: inner, name } => (inner.as_ref(), name.clone()),
            other => (other, other.output_name()),
        };
        let Expr::Aggregate {
            func,
            args,
            order_by,
            ..
        } = inner
        else {
            exn::bail!(ExecError::internal(format!(
                "Expected Aggregate expr, got {expr}"
            )));
        };
        if !func.valid_ordered_set(args, order_by) {
            exn::bail!(ExecError::invalid_sql(format!(
                "{func} requires a single WITHIN GROUP order key"
            )));
        }
        Ok((inner, name))
    }

    pub fn from_expr(expr: &Expr, input_schema: &Schema) -> exn::Result<Self, ExecError> {
        let (inner, name) = Self::unwrap_aggregate(expr)?;
        let Expr::Aggregate {
            func,
            args,
            distinct,
            order_by,
            filter,
            ..
        } = inner
        else {
            unreachable!()
        };
        let arg_expr = args.first().cloned();
        let input_type = match &arg_expr {
            Some(a) => a.data_type(input_schema).map_err(ExecError::from)?,
            None => DataType::Int64,
        };
        let extra_arg = args.get(1).cloned();
        if *func == AggFunc::ApproxCountDistinct {
            Self::validate_approx_error(extra_arg.as_ref())?;
        }
        if matches!(func, AggFunc::PercentileCont | AggFunc::PercentileDisc)
            && !matches!(
                &extra_arg,
                Some(Expr::Literal(ScalarValue::Null(DataType::Float64)))
            )
            && !matches!(&extra_arg, Some(Expr::Literal(ScalarValue::Float64(q)))
                if q.is_finite() && (0.0..=1.0).contains(q))
        {
            exn::bail!(ExecError::invalid_sql(
                "PERCENTILE_CONT requires a finite quantile between 0 and 1"
            ));
        }
        let extra_type = extra_arg
            .as_ref()
            .map(|arg| arg.data_type(input_schema))
            .transpose()
            .map_err(ExecError::from)?
            .unwrap_or(DataType::Null);
        let output_type = inner.data_type(input_schema).map_err(ExecError::from)?;
        // Deduplicated argument tuples have one sort position only when every key is an argument.
        if *distinct
            && func.accepts_order_by()
            && order_by.iter().any(|sort| !args.contains(&sort.expr))
        {
            exn::bail!(ExecError::invalid_sql(format!(
                "{func} with DISTINCT requires every ORDER BY expression to be an aggregate argument"
            )));
        }
        Ok(Self {
            func: *func,
            arg_expr,
            extra_arg,
            extra_type,
            filter_expr: filter.as_deref().cloned(),
            order_by: order_by.clone().into(),
            distinct: *distinct,
            wide_decimal_sum: !*distinct && Self::needs_wide_sum(*func, &input_type),
            input_type,
            output_type,
            name,
        })
    }

    pub(super) fn from_final_expr(
        expr: &Expr,
        input_schema: &Schema,
        col: usize,
        output_type: DataType,
    ) -> exn::Result<Self, ExecError> {
        let (inner, name) = Self::unwrap_aggregate(expr)?;
        let Expr::Aggregate {
            func,
            args,
            distinct,
            order_by,
            ..
        } = inner
        else {
            unreachable!()
        };
        let col_dt = |off: usize| input_schema.fields.get(col + off).map(|f| &f.data_type);
        let in_dt = col_dt(0).cloned().unwrap_or_else(|| output_type.clone());
        let wide_decimal_sum = *func == AggFunc::Sum
            && matches!(output_type, DataType::Decimal(..))
            && in_dt == DataType::Int64;
        if wide_decimal_sum
            && (col_dt(1) != Some(&output_type) || col_dt(2) != Some(&DataType::Decimal(38, 0)))
        {
            exn::bail!(ExecError::invalid_sql(
                "Invalid wide decimal SUM partial state"
            ));
        }
        let extra_type = if order_by.is_empty() && func.partial_width() == 2 {
            col_dt(1)
                .cloned()
                .ok_or_else(|| ExecError::invalid_sql("Missing aggregate partial state"))?
        } else {
            DataType::Null
        };
        let extra_arg = match func {
            AggFunc::PercentileDisc => args.get(1).cloned(),
            AggFunc::ApproxCountDistinct => {
                Self::validate_approx_error(args.get(1))?;
                args.get(1).cloned()
            }
            _ => None,
        };
        let spec = Self {
            func: *func,
            arg_expr: args.first().cloned(),
            extra_arg,
            extra_type,
            filter_expr: None,
            order_by: order_by.clone().into(),
            distinct: *distinct,
            wide_decimal_sum,
            input_type: if wide_decimal_sum {
                output_type.clone()
            } else {
                in_dt
            },
            output_type,
            name,
        };
        if spec.has_signed_sum_state()
            && (col_dt(0) != Some(&DataType::Int64) || col_dt(1) != Some(&DataType::Int64))
        {
            exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
        }
        if spec.has_int_avg_state()
            && (col_dt(0) != Some(&DataType::Int64)
                || col_dt(1) != Some(&DataType::Int64)
                || col_dt(2) != Some(&DataType::Int64))
        {
            exn::bail!(ExecError::invalid_sql("Invalid integer AVG partial state"));
        }
        if spec.has_int_centered_stddev_state()
            && (col_dt(0) != Some(&DataType::Int64)
                || col_dt(1) != Some(&DataType::Int64)
                || col_dt(2) != Some(&DataType::Float64)
                || col_dt(3) != Some(&DataType::Float64))
        {
            exn::bail!(ExecError::invalid_sql(
                "Invalid centered integer STDDEV partial state"
            ));
        }
        Ok(spec)
    }

    fn validate_approx_error(error: Option<&Expr>) -> exn::Result<(), ExecError> {
        if error.is_some_and(|expr| {
            !matches!(
                expr,
                Expr::Literal(ScalarValue::Float64(error))
                    if goose_function::aggr::approx_distinct_precision(*error).is_some()
            )
        }) {
            exn::bail!(ExecError::invalid_sql(
                "Approximate distinct error must be a numeric constant between 0.0040625 and 0.26"
            ));
        }
        Ok(())
    }

    pub(super) fn hll_precision(&self) -> u8 {
        match &self.extra_arg {
            Some(Expr::Literal(ScalarValue::Float64(error))) => {
                goose_function::aggr::approx_distinct_precision(*error)
                    .expect("approximate distinct error was validated")
            }
            _ => 12,
        }
    }

    pub(crate) fn quantile(&self) -> Option<f64> {
        match &self.extra_arg {
            Some(Expr::Literal(ScalarValue::Float64(q))) => Some(*q),
            _ if self.func == AggFunc::Median => Some(0.5),
            _ => None,
        }
    }

    pub(super) fn is_int_avg_input(dt: &DataType) -> bool {
        matches!(
            dt,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
        )
    }

    pub(super) fn has_int_avg_state(&self) -> bool {
        self.func == AggFunc::Avg && !self.distinct && Self::is_int_avg_input(&self.input_type)
    }

    pub(super) fn has_int_centered_stddev_state(&self) -> bool {
        self.func == AggFunc::StddevSampCentered
            && !self.distinct
            && self.order_by.is_empty()
            && Self::is_int_avg_input(&self.input_type)
    }

    pub(super) fn has_signed_sum_state(&self) -> bool {
        self.func == AggFunc::Sum
            && !self.distinct
            && matches!(self.output_type, DataType::Int32 | DataType::Int64)
    }

    /// Number of flat state columns produced in `HashAggMode::Partial` for this spec.
    pub(crate) fn partial_col_count(&self) -> usize {
        if !self.order_by.is_empty() {
            return 1;
        }
        match self.func {
            AggFunc::Sum if self.wide_decimal_sum => 3,
            AggFunc::Sum if self.has_signed_sum_state() => 2,
            AggFunc::Avg
                if matches!(self.input_type, DataType::Decimal(..)) || self.has_int_avg_state() =>
            {
                3
            }
            AggFunc::Avg => 2,
            AggFunc::StddevSamp => 3,
            AggFunc::StddevSampCentered if self.has_int_centered_stddev_state() => 4,
            _ => self.func.partial_width(),
        }
    }

    /// Masks each partial-state column of a conditional `SUM` or `COUNT` before `Final` merging.
    pub fn mask_partial_exprs(
        &self,
        pred: &Expr,
        state_fields: &[Field],
        null_else: bool,
        population: Option<&Field>,
    ) -> exn::Result<Vec<Expr>, ExecError> {
        state_fields
            .iter()
            .enumerate()
            .map(|(j, state)| {
                let ty = &state.data_type;
                let alt = match population {
                    Some(pop) => goose_ir::col_ref(pop),
                    None if self.func == AggFunc::Sum && self.wide_decimal_sum => {
                        let n = i64::from(!null_else && j == 0);
                        Expr::Literal(ScalarValue::Int64(n).cast_to(ty).map_err(ExecError::from)?)
                    }
                    None if null_else && self.func != AggFunc::Count => {
                        Expr::Literal(ScalarValue::Null(ty.clone()))
                    }
                    None => {
                        Expr::Literal(ScalarValue::Int64(0).cast_to(ty).map_err(ExecError::from)?)
                    }
                };
                Ok(Expr::Case {
                    operand: None,
                    when_then: vec![(pred.clone(), goose_ir::col_ref(state))],
                    else_expr: Some(Box::new(alt)),
                    data_type: ty.clone(),
                })
            })
            .collect()
    }

    pub fn partial_fields(&self, idx: usize) -> Vec<Field> {
        if !self.order_by.is_empty() {
            return vec![Field::new(
                format!("__ordered_agg_{idx}"),
                DataType::Binary,
                false,
            )];
        }
        match self.func {
            AggFunc::Sum if self.wide_decimal_sum => {
                let DataType::Decimal(_, scale) = self.output_type else {
                    unreachable!()
                };
                // The leading count distinguishes this state from a single nullable decimal SUM.
                vec![
                    Field::new(format!("__sum_count_{idx}"), DataType::Int64, false),
                    Field::new(
                        format!("__sum_low_{idx}"),
                        DataType::Decimal(38, scale),
                        false,
                    ),
                    Field::new(format!("__sum_high_{idx}"), DataType::Decimal(38, 0), false),
                ]
            }
            AggFunc::Sum if self.has_signed_sum_state() => vec![
                Field::new(format!("__sum_lo_{idx}"), DataType::Int64, true),
                Field::new(format!("__sum_hi_{idx}"), DataType::Int64, true),
            ],
            AggFunc::StddevSampCentered if self.has_int_centered_stddev_state() => vec![
                Field::new(format!("__stddev_n_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_org_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_mean_{idx}"), DataType::Float64, false),
                Field::new(format!("__stddev_m2_{idx}"), DataType::Float64, false),
            ],
            f if f.uses_moments() => vec![Field::new(self.name.clone(), DataType::Binary, false)],
            AggFunc::StddevSamp => vec![
                Field::new(format!("__stddev_n_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_mean_{idx}"), DataType::Float64, false),
                Field::new(format!("__stddev_m2_{idx}"), DataType::Float64, false),
            ],
            AggFunc::Avg if matches!(self.input_type, DataType::Decimal(..)) => {
                let DataType::Decimal(_, scale) = self.input_type else {
                    unreachable!()
                };
                vec![
                    Field::new(
                        format!("__avg_low_{idx}"),
                        DataType::Decimal(38, scale),
                        false,
                    ),
                    Field::new(format!("__avg_high_{idx}"), DataType::Decimal(38, 0), false),
                    Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
                ]
            }
            AggFunc::Avg if self.has_int_avg_state() => vec![
                Field::new(format!("__avg_lo_{idx}"), DataType::Int64, false),
                Field::new(format!("__avg_hi_{idx}"), DataType::Int64, false),
                Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
            ],
            AggFunc::Avg => vec![
                Field::new(format!("__avg_sum_{idx}"), DataType::Float64, true),
                Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
            ],
            AggFunc::ArgMax | AggFunc::ArgMin => vec![
                Field::new(self.name.clone(), self.output_type.clone(), true),
                Field::new(format!("__agg_order_{idx}"), self.extra_type.clone(), true),
            ],
            AggFunc::StringAgg => vec![
                Field::new(self.name.clone(), DataType::Utf8, true),
                Field::new(format!("__agg_sep_{idx}"), DataType::Utf8, true),
            ],
            AggFunc::ApproxCountDistinct => {
                vec![Field::new(self.name.clone(), DataType::Variant, true)]
            }
            AggFunc::Count => vec![Field::new(self.name.clone(), DataType::Int64, false)],
            _ => vec![Field::new(
                self.name.clone(),
                self.output_type.clone(),
                true,
            )],
        }
    }

    /// Finalizes one aggregate's partial-state columns 1:1 into its final output column
    /// when each row already represents a unique final group.
    pub(super) fn finalize_partial_column(
        &self,
        states: &[Arc<Vector>],
    ) -> exn::Result<Arc<Vector>, ExecError> {
        if states.len() == 1 && !self.func.uses_moments() && !self.has_signed_sum_state() {
            return Ok(Arc::clone(&states[0]));
        }
        let columns: Vec<_> = states.iter().map(|s| s.to_flat()).collect();
        if self.has_int_centered_stddev_state() {
            let [FlatVector::Int64 {
                values: counts,
                nulls: n_nulls,
            }, FlatVector::Int64 {
                values: origins,
                nulls: o_nulls,
            }, FlatVector::Float64 {
                values: means,
                nulls: m_nulls,
            }, FlatVector::Float64 {
                values: m2s,
                nulls: s_nulls,
            }] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql(
                    "Invalid centered integer STDDEV partial state"
                ));
            };
            let len = counts.len();
            if origins.len() != len
                || means.len() != len
                || m2s.len() != len
                || n_nulls.as_ref().is_some_and(|m| !m.all_set())
                || o_nulls.as_ref().is_some_and(|m| !m.all_set())
                || m_nulls.as_ref().is_some_and(|m| !m.all_set())
                || s_nulls.as_ref().is_some_and(|m| !m.all_set())
            {
                exn::bail!(ExecError::invalid_sql(
                    "Invalid centered integer STDDEV partial state"
                ));
            }
            let mut values = MutableBuffer::with_capacity(len);
            let mut valid = MutableBitmap::with_capacity(len);
            let mut all_valid = true;
            for (&n, &m2) in counts.iter().zip(m2s.iter()) {
                if n < 0 {
                    exn::bail!(ExecError::internal("Negative partial aggregate count"));
                }
                if n < 2 {
                    valid.push(false);
                    values.push(0.0);
                    all_valid = false;
                } else {
                    valid.push(true);
                    values.push((super::numeric::nonnegative_variance(m2) / (n - 1) as f64).sqrt());
                }
            }
            return Ok(Arc::new(Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: (!all_valid).then(|| valid.freeze()),
            })));
        }
        if self.func.uses_moments() {
            let [FlatVector::Binary {
                views,
                buffers,
                nulls,
            }] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
            };
            if nulls.as_ref().is_some_and(|mask| !mask.all_set()) {
                exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
            }
            let mut values = MutableBuffer::with_capacity(views.len());
            let mut valid = MutableBitmap::with_capacity(views.len());
            for view in views.iter() {
                let v =
                    super::moments::Moments::decode(view.0.as_bytes(buffers))?.finish(self.func);
                valid.push(v.is_some());
                values.push(v.unwrap_or_default());
            }
            return Ok(Arc::new(Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: Some(valid.freeze()),
            })));
        }
        if self.has_signed_sum_state() {
            let [FlatVector::Int64 { values: low, nulls }, FlatVector::Int64 {
                values: high,
                nulls: hi_valid,
            }] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
            };
            if low.len() != high.len() {
                exn::bail!(ExecError::invalid_sql(
                    "Unequal signed SUM state column lengths"
                ));
            }
            let mut values = MutableBuffer::with_capacity(low.len());
            for (row, (&l, &h)) in low.as_slice().iter().zip(high.as_slice()).enumerate() {
                let valid = nulls.as_ref().is_none_or(|mask| mask.is_set(row));
                if valid != hi_valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                    exn::bail!(ExecError::invalid_sql(
                        "Inconsistent signed SUM partial validity"
                    ));
                }
                values.push(if valid {
                    finish_signed_sum(signed_sum_from_parts(l, h))?
                } else {
                    0
                });
            }
            return Ok(Arc::new(Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls: nulls.clone(),
            })));
        }
        let validity = |counts: &[i64], threshold: i64| -> Option<Bitmap> {
            counts.iter().any(|&c| c < threshold).then(|| {
                let mut bm = MutableBitmap::with_capacity(counts.len());
                for &c in counts {
                    bm.push(c >= threshold);
                }
                bm.freeze()
            })
        };
        let (values, nulls) = match (self.func, columns.as_slice()) {
            (
                AggFunc::Sum,
                [FlatVector::Int64 { values: count, .. }, FlatVector::Decimal128 { values: low, .. }, FlatVector::Decimal128 { values: high, .. }],
            ) => {
                let DataType::Decimal(precision, scale) = self.output_type else {
                    exn::bail!(ExecError::type_mismatch("Invalid decimal sum type"));
                };
                let mut values = MutableBuffer::with_capacity(count.len());
                for (&l, &h) in low.as_slice().iter().zip(high.as_slice()) {
                    values.push(WideDecimal::from_parts(l, h).sum()?);
                }
                return Ok(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: values.freeze(),
                    precision,
                    scale,
                    nulls: validity(count.as_slice(), 1),
                })));
            }
            (
                AggFunc::Avg,
                [FlatVector::Decimal128 {
                    values: low, scale, ..
                }, FlatVector::Decimal128 { values: high, .. }, FlatVector::Int64 { values: count, .. }],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    DecimalAverage {
                        total: WideDecimal::from_parts(low[i], high[i]),
                        count: count[i] as u64,
                        scale: *scale,
                    }
                    .value()
                    .unwrap_or_default()
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::Avg,
                [FlatVector::Int64 { values: low, .. }, FlatVector::Int64 { values: high, .. }, FlatVector::Int64 { values: count, .. }],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] > 0 {
                        signed_sum_from_parts(low[i], high[i]) as f64 / count[i] as f64
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::Avg,
                [FlatVector::Float64 { values: sum, .. }, FlatVector::Int64 { values: count, .. }],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] > 0 {
                        sum[i] / count[i] as f64
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::StddevSamp,
                [FlatVector::Int64 { values: count, .. }, FlatVector::Float64 { .. }, FlatVector::Float64 { values: m2, .. }],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] >= 2 {
                        super::numeric::nonnegative_variance(m2[i] / (count[i] - 1) as f64).sqrt()
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 2),
            ),
            _ => exn::bail!(ExecError::invalid_sql("Invalid rollup aggregate state")),
        };
        Ok(Arc::new(Vector::Flat(FlatVector::Float64 {
            values,
            nulls,
        })))
    }
}

// ============================================================================
// Scalar AggSlot (used by window frames, ROLLUP empty values, and Fallback)
// ============================================================================

/// Exact coefficient sum and count for a decimal average.
#[derive(Clone, Debug)]
pub struct DecimalAverage {
    pub(super) total: WideDecimal,
    pub(super) count: u64,
    pub(super) scale: i8,
}

impl DecimalAverage {
    fn add(&mut self, coefficient: i128) {
        self.total.add(coefficient);
        self.count += 1;
    }

    fn merge(&mut self, total: WideDecimal, count: u64) {
        self.total.merge(total);
        self.count += count;
    }

    fn finish(&self) -> ScalarValue {
        self.value()
            .map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64)
    }

    pub(super) fn value(&self) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        Some(self.total.coefficient() / (self.count as f64 * 10f64.powi(self.scale.into())))
    }
}

#[inline]
pub(super) fn scalar_as_i64(sv: &ScalarValue) -> Option<i64> {
    match sv {
        ScalarValue::Int64(x) => Some(*x),
        ScalarValue::Int32(x) => Some(*x as i64),
        ScalarValue::Int8(x) => Some(i64::from(*x)),
        ScalarValue::Int16(x) => Some(i64::from(*x)),
        ScalarValue::Float64(x) => Some(*x as i64),
        ScalarValue::Float32(x) => Some(*x as i64),
        _ => None,
    }
}

#[inline]
pub(super) fn scalar_as_f64(sv: &ScalarValue) -> Option<f64> {
    match sv {
        ScalarValue::Decimal128(v, _, scale) => Some(*v as f64 / 10f64.powi((*scale).into())),
        ScalarValue::Float64(x) => Some(*x),
        ScalarValue::Float32(x) => Some(*x as f64),
        ScalarValue::Int64(x) => Some(*x as f64),
        ScalarValue::Int32(x) => Some(*x as f64),
        _ => sv.as_integer().map(|n| n as f64),
    }
}

#[inline]
pub(super) fn f64_lt_sql(a: f64, b: f64) -> bool {
    sql_cmp_f64(a, b).is_lt()
}

#[inline]
pub(super) fn f64_gt_sql(a: f64, b: f64) -> bool {
    sql_cmp_f64(a, b).is_gt()
}

fn replay_distinct_row(inner: &mut AggSlot, row: &[ScalarValue], has_extra: bool) {
    let extra = has_extra.then(|| row.get(1).cloned()).flatten();
    let keys = usize::from(extra.is_some()) + 1;
    inner.add_row(
        row[0].clone(),
        extra,
        row.get(keys..).unwrap_or(&[]).to_vec(),
    );
}

#[derive(Clone, Debug)]
pub enum AggSlot {
    Extended(Box<extended::ExtendedAgg>),
    Count(u64),
    CountDistinct(TableSet<ScalarValue>),
    Distinct {
        seen: TableSet<ScalarValue>,
        inner: Box<AggSlot>,
    },
    /// DISTINCT over the argument tuple `[value, extra?, sort keys...]`. Every sort key
    /// is itself an argument, so the tuple has the same distinct rows as the arguments.
    DistinctRows {
        seen: TableSet<Box<[ScalarValue]>>,
        inner: Box<AggSlot>,
        has_extra: bool,
    },
    DecimalAvg(DecimalAverage),
    DecimalSum {
        sum: WideDecimal,
        seen: bool,
    },
    Stddev {
        n: u64,
        mean: f64,
        m2: f64,
    },
    SumU64 {
        sum: u128,
        has_val: bool,
    },
    SumI64 {
        sum: i128,
        has_val: bool,
    },
    SumF64 {
        sum: f64,
        has_val: bool,
    },
    IntAvg {
        sum: i128,
        count: u64,
    },
    Avg {
        sum: f64,
        count: u64,
    },
    MinMaxScalar {
        val: Option<ScalarValue>,
        is_min: bool,
        dt: DataType,
    },
}

impl AggSlot {
    pub fn new(spec: &AggSpec) -> Self {
        if spec.distinct && spec.func != AggFunc::Count {
            let inner = Box::new(Self::new(&spec.after_dedup()));
            let has_row_extra = spec.extra_arg.is_some() && !spec.capabilities().config_extra_arg;
            if has_row_extra || !spec.ordering().is_empty() {
                return Self::DistinctRows {
                    seen: TableSet::default(),
                    inner,
                    has_extra: has_row_extra,
                };
            }
            return Self::Distinct {
                seen: TableSet::default(),
                inner,
            };
        }
        match spec.func {
            AggFunc::StddevSamp => Self::Stddev {
                n: 0,
                mean: 0.0,
                m2: 0.0,
            },
            AggFunc::Count if spec.distinct => Self::CountDistinct(TableSet::default()),
            AggFunc::Count => Self::Count(0),
            AggFunc::Sum => match spec.output_type {
                DataType::UInt64 => Self::SumU64 {
                    sum: 0,
                    has_val: false,
                },
                DataType::Int32 | DataType::Int64 => Self::SumI64 {
                    sum: 0,
                    has_val: false,
                },
                DataType::Decimal(..) => Self::DecimalSum {
                    sum: WideDecimal::default(),
                    seen: false,
                },
                _ => Self::SumF64 {
                    sum: 0.0,
                    has_val: false,
                },
            },
            AggFunc::Avg => match spec.input_type {
                DataType::Decimal(_, scale) => Self::DecimalAvg(DecimalAverage {
                    total: WideDecimal::default(),
                    count: 0,
                    scale,
                }),
                ref dt if AggSpec::is_int_avg_input(dt) => Self::IntAvg { sum: 0, count: 0 },
                _ => Self::Avg { sum: 0.0, count: 0 },
            },
            AggFunc::Min | AggFunc::Max => Self::MinMaxScalar {
                val: None,
                is_min: spec.func == AggFunc::Min,
                dt: spec.output_type.clone(),
            },
            _ => Self::Extended(Box::new(extended::ExtendedAgg::new(spec))),
        }
    }

    #[inline]
    fn approx_memory_bytes(&self) -> usize {
        fn set_bytes(set: &TableSet<ScalarValue>) -> usize {
            let entry_bytes = std::mem::size_of::<ScalarValue>().saturating_add(1);
            let heap = set
                .iter()
                .fold(0usize, |acc, v| acc.saturating_add(scalar_heap_bytes(v)));
            set.capacity()
                .saturating_mul(entry_bytes)
                .saturating_add(heap)
        }
        match self {
            Self::Extended(state) => state.memory_bytes(),
            Self::CountDistinct(set) => set_bytes(set),
            Self::Distinct { seen, inner } => set_bytes(seen)
                .saturating_add(std::mem::size_of::<AggSlot>())
                .saturating_add(inner.approx_memory_bytes()),
            Self::DistinctRows { seen, inner, .. } => {
                let entry_bytes = std::mem::size_of::<Box<[ScalarValue]>>().saturating_add(1);
                let heap = seen
                    .iter()
                    .flat_map(|row| row.iter())
                    .fold(0usize, |acc, v| {
                        acc.saturating_add(std::mem::size_of::<ScalarValue>())
                            .saturating_add(scalar_heap_bytes(v))
                    });
                seen.capacity()
                    .saturating_mul(entry_bytes)
                    .saturating_add(heap)
                    .saturating_add(std::mem::size_of::<AggSlot>())
                    .saturating_add(inner.approx_memory_bytes())
            }
            Self::MinMaxScalar { val: Some(v), .. } => scalar_heap_bytes(v),
            _ => 0,
        }
    }

    /// Adds one row of an extended aggregate together with its extra argument and the
    /// ORDER BY keys returned by [`AggSpec::ordering`].
    pub(super) fn add_row(
        &mut self,
        value: ScalarValue,
        extra: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        match self {
            Self::Extended(state) if keys.is_empty() => state.add(&value, extra.as_ref()),
            Self::Extended(state) => state.add_ordered(value, extra, keys),
            Self::Distinct { seen, inner } => {
                if seen.insert(value.clone()) {
                    inner.add_row(value, extra, keys);
                }
            }
            Self::DistinctRows {
                seen,
                inner,
                has_extra,
            } => {
                let row: Box<[ScalarValue]> =
                    std::iter::once(value).chain(extra).chain(keys).collect();
                if !seen.contains(&row) {
                    replay_distinct_row(inner, &row, *has_extra);
                    seen.insert(row);
                }
            }
            other => other.add_scalar(&value),
        }
    }

    #[inline]
    pub fn add_scalar(&mut self, sv: &ScalarValue) {
        let keeps_null = match self {
            Self::Extended(_) => true,
            // ARRAY_AGG(DISTINCT x) keeps one NULL like ARRAY_AGG(x) keeps every NULL.
            Self::Distinct { inner, .. } => matches!(**inner, Self::Extended(_)),
            _ => false,
        };
        if sv.is_null() && !keeps_null {
            return;
        }
        match self {
            Self::Extended(state) => state.add(sv, None),
            Self::Distinct { seen, inner } => {
                if seen.insert(sv.clone()) {
                    inner.add_scalar(sv);
                }
            }
            Self::DistinctRows { .. } => self.add_row(sv.clone(), None, Vec::new()),
            Self::DecimalAvg(avg) => {
                if let ScalarValue::Decimal128(v, ..) = sv {
                    avg.add(*v);
                }
            }
            Self::DecimalSum { sum, seen } => {
                if let ScalarValue::Decimal128(v, ..) = sv {
                    sum.add(*v);
                    *seen = true;
                }
            }
            Self::Stddev { n, mean, m2 } => {
                if let Ok(ScalarValue::Float64(x)) = sv.cast_to(&DataType::Float64) {
                    add_variance(n, mean, m2, x);
                }
            }
            Self::Count(c) => *c += 1,
            Self::CountDistinct(set) => {
                set.insert(sv.clone());
            }
            Self::MinMaxScalar { val, is_min, .. } => {
                update_minmax_scalar(val, sv, *is_min);
            }
            Self::SumU64 { sum, has_val } => {
                if let Some(v) = sv.as_integer().and_then(|n| u64::try_from(n).ok()) {
                    *sum = sum.saturating_add(u128::from(v));
                    *has_val = true;
                }
            }
            Self::SumI64 { sum, has_val } => {
                if let Some(v) = scalar_as_i64(sv) {
                    *sum = sum.saturating_add(i128::from(v));
                    *has_val = true;
                }
            }
            Self::SumF64 { sum, has_val } => {
                if let Some(v) = scalar_as_f64(sv) {
                    *sum += v;
                    *has_val = true;
                }
            }
            Self::IntAvg { sum, count } => {
                if let Some(v) = sv.as_integer() {
                    *sum = sum.wrapping_add(v);
                    *count += 1;
                }
            }
            Self::Avg { sum, count } => {
                if let Some(v) = scalar_as_f64(sv) {
                    *sum += v;
                    *count += 1;
                }
            }
        }
    }

    pub fn merge(&mut self, other: &AggSlot) {
        match (self, other) {
            (Self::Extended(left), Self::Extended(right)) => left.merge(right),
            (Self::Distinct { seen, inner }, Self::Distinct { seen: other, .. }) => {
                for v in other {
                    if seen.insert(v.clone()) {
                        inner.add_scalar(v);
                    }
                }
            }
            (
                Self::DistinctRows {
                    seen,
                    inner,
                    has_extra,
                },
                Self::DistinctRows { seen: other, .. },
            ) => {
                for row in other {
                    if seen.insert(row.clone()) {
                        replay_distinct_row(inner, row, *has_extra);
                    }
                }
            }
            (
                Self::SumU64 { sum, has_val },
                Self::SumU64 {
                    sum: other,
                    has_val: present,
                },
            ) => {
                *sum = sum.saturating_add(*other);
                *has_val |= *present;
            }
            (Self::DecimalAvg(a), Self::DecimalAvg(b)) => a.merge(b.total, b.count),
            (Self::DecimalSum { sum, seen }, Self::DecimalSum { sum: b, seen: hb }) => {
                *seen |= hb;
                sum.merge(*b);
            }
            (
                Self::Stddev { n, mean, m2 },
                Self::Stddev {
                    n: b,
                    mean: bm,
                    m2: bs,
                },
            ) => merge_variance(n, mean, m2, *b, *bm, *bs),
            (Self::Count(a), Self::Count(b)) => *a += *b,
            (Self::CountDistinct(a), Self::CountDistinct(b)) => {
                for item in b {
                    a.insert(item.clone());
                }
            }
            (
                Self::SumI64 {
                    sum: a,
                    has_val: ha,
                },
                Self::SumI64 {
                    sum: b,
                    has_val: hb,
                },
            ) if *hb => {
                *a = a.saturating_add(*b);
                *ha = true;
            }
            (
                Self::SumF64 {
                    sum: a,
                    has_val: ha,
                },
                Self::SumF64 {
                    sum: b,
                    has_val: hb,
                },
            ) if *hb => {
                *a += *b;
                *ha = true;
            }
            (Self::IntAvg { sum: sa, count: ca }, Self::IntAvg { sum: sb, count: cb }) => {
                *sa = sa.wrapping_add(*sb);
                *ca += *cb;
            }
            (Self::Avg { sum: sa, count: ca }, Self::Avg { sum: sb, count: cb }) => {
                *sa += *sb;
                *ca += *cb;
            }
            (
                Self::MinMaxScalar { val: a, is_min, .. },
                Self::MinMaxScalar { val: Some(bv), .. },
            ) => update_minmax_scalar(a, bv, *is_min),
            _ => {}
        }
    }

    pub fn finalize(&self, output_type: &DataType) -> exn::Result<ScalarValue, ExecError> {
        Ok(match self {
            Self::Extended(state) => return state.finish(output_type),
            Self::Distinct { inner, .. } | Self::DistinctRows { inner, .. } => {
                return inner.finalize(output_type)
            }
            Self::DecimalAvg(avg) => avg.finish(),
            Self::DecimalSum { sum, seen } => {
                if !seen {
                    ScalarValue::Null(output_type.clone())
                } else {
                    let DataType::Decimal(p, s) = output_type else {
                        return Err(exn::Exn::new(ExecError::type_mismatch(
                            "Decimal SUM type mismatch",
                        )));
                    };
                    return goose_ir::decimal::checked(sum.sum()?, *p, *s)
                        .map_err(|e| exn::Exn::new(ExecError::from(e)));
                }
            }
            Self::Stddev { n, m2, .. } => {
                if *n < 2 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(
                        super::numeric::nonnegative_variance(m2 / ((*n - 1) as f64)).sqrt(),
                    )
                }
            }
            Self::Count(c) => ScalarValue::Int64(*c as i64),
            Self::CountDistinct(s) => ScalarValue::Int64(s.len() as i64),
            Self::SumU64 { sum, has_val } => {
                if *has_val {
                    ScalarValue::UInt64(
                        u64::try_from(*sum)
                            .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?,
                    )
                } else {
                    ScalarValue::Null(DataType::UInt64)
                }
            }
            Self::SumI64 { sum, has_val } => {
                if *has_val {
                    signed_sum_scalar(*sum, output_type)?
                } else {
                    ScalarValue::Null(output_type.clone())
                }
            }
            Self::SumF64 { sum, has_val } => {
                if *has_val {
                    ScalarValue::Float64(*sum)
                } else {
                    ScalarValue::Null(output_type.clone())
                }
            }
            Self::IntAvg { sum, count } => {
                if *count == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(*sum as f64 / (*count as f64))
                }
            }
            Self::Avg { sum, count } => {
                if *count == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(*sum / (*count as f64))
                }
            }
            Self::MinMaxScalar { val, dt, .. } => match val {
                Some(v) => v.clone(),
                None => ScalarValue::Null(dt.clone()),
            },
        })
    }
}

#[inline]
pub(super) fn signed_sum_from_parts(lo: i64, hi: i64) -> i128 {
    (i128::from(hi) << 64) | i128::from(lo as u64)
}

fn finish_signed_sum(sum: i128) -> Result<i64, ExecError> {
    i64::try_from(sum).map_err(|_| ExecError::overflow("Integer SUM overflow"))
}

/// Signed SUM accumulates in `i128` and narrows to the declared result width.
fn signed_sum_scalar(sum: i128, output_type: &DataType) -> Result<ScalarValue, ExecError> {
    Ok(match output_type {
        DataType::Int32 => ScalarValue::Int32(
            i32::try_from(sum).map_err(|_| ExecError::overflow("Integer SUM overflow"))?,
        ),
        _ => ScalarValue::Int64(finish_signed_sum(sum)?),
    })
}

#[inline]
fn update_minmax_scalar(slot: &mut Option<ScalarValue>, sv: &ScalarValue, is_min: bool) {
    if slot
        .as_ref()
        .is_none_or(|prev| if is_min { sv < prev } else { sv > prev })
    {
        *slot = Some(sv.clone());
    }
}

// ============================================================================
// Flat Typed Columnar Accumulators (monomorphized zero-dispatch inner loops)
// ============================================================================

#[inline(always)]
fn for_each_global<S: Copy>(
    slice: &[S],
    nulls: Option<&Bitmap>,
    active_rows: &[usize],
    mut f: impl FnMut(S),
) {
    if active_rows.is_empty() {
        match nulls {
            None => {
                for &v in slice {
                    f(v);
                }
            }
            Some(n) => {
                for (r, &v) in slice.iter().enumerate() {
                    if n.is_set(r) {
                        f(v);
                    }
                }
            }
        }
    } else {
        match nulls {
            None => {
                for &r in active_rows {
                    f(slice[r]);
                }
            }
            Some(n) => {
                for &r in active_rows {
                    if n.is_set(r) {
                        f(slice[r]);
                    }
                }
            }
        }
    }
}

/// At most u32::MAX signed 32-bit values fit in an i64 subtotal. Dense
/// slices can therefore use a vector widening reduction before merging into i128.
fn update_narrow_sum<T: Copy + Into<i32>>(
    sum: &mut i128,
    present: &mut u8,
    values: &[T],
    nulls: Option<&Bitmap>,
    rows: &[usize],
) {
    if rows.is_empty() && nulls.is_none() {
        for chunk in values.chunks(u32::MAX as usize) {
            let subtotal: i64 = chunk.iter().map(|&v| i64::from(v.into())).sum();
            *sum = sum.saturating_add(i128::from(subtotal));
            *present = 1;
        }
    } else {
        for_each_global(values, nulls, rows, |v| {
            *sum = sum.saturating_add(i128::from(v.into()));
            *present = 1;
        });
    }
}

#[inline(always)]
fn for_each_grouped<S: Copy>(
    slice: &[S],
    nulls: Option<&Bitmap>,
    gids: &[u32],
    active_rows: &[usize],
    mut f: impl FnMut(usize, S),
) {
    if active_rows.is_empty() {
        match nulls {
            None => {
                for (r, &g) in gids.iter().enumerate() {
                    f(g as usize, slice[r]);
                }
            }
            Some(n) => {
                for (r, &g) in gids.iter().enumerate() {
                    if n.is_set(r) {
                        f(g as usize, slice[r]);
                    }
                }
            }
        }
    } else {
        match nulls {
            None => {
                for (pos, &g) in gids.iter().enumerate() {
                    f(g as usize, slice[active_rows[pos]]);
                }
            }
            Some(n) => {
                for (pos, &g) in gids.iter().enumerate() {
                    let r = active_rows[pos];
                    if n.is_set(r) {
                        f(g as usize, slice[r]);
                    }
                }
            }
        }
    }
}

#[inline]
pub(super) fn build_validity_from_flags(has_val: &[u8]) -> Option<Bitmap> {
    if has_val.iter().all(|&h| h != 0) {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(has_val.len());
    for &h in has_val {
        bm.push(h != 0);
    }
    Some(bm.freeze())
}

fn map_aligned_buffer<S: Copy, D: Copy + Default + Send + Sync + 'static>(
    src: &[S],
    f: impl Fn(S) -> D,
) -> AlignedBuffer<D> {
    let mut mb = MutableBuffer::<D>::with_capacity(src.len());
    for &v in src {
        mb.push(f(v));
    }
    mb.freeze()
}

fn scalar_heap_bytes(sv: &ScalarValue) -> usize {
    match sv {
        ScalarValue::Utf8(s) => s.capacity(),
        ScalarValue::Binary(b) => b.capacity(),
        ScalarValue::Variant(value) => value.as_bytes().len(),
        _ => 0,
    }
}

pub(super) struct ViewExtrema {
    values: Vec<ScalarValue>,
    is_min: bool,
}

impl ViewExtrema {
    fn update(&mut self, flat: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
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
    fn add_scalar(&mut self, group: usize, value: &ScalarValue) {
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
pub(super) enum TypedAccCol {
    Numeric(NumericAcc),
    ViewExtrema(ViewExtrema),
    Distinct(DistinctCounts),
    Count(Vec<u64>),
    SumI64 {
        sums: Vec<i128>,
        has_val: Vec<u8>,
    },
    SumF64 {
        sums: Vec<f64>,
        has_val: Vec<u8>,
    },
    Avg {
        sums: Vec<f64>,
        counts: Vec<u64>,
    },
    ExtremumI64 {
        vals: Vec<i64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    ExtremumF64 {
        vals: Vec<f64>,
        has_val: Vec<u8>,
        is_min: bool,
    },
    Fallback(Vec<AggSlot>),
}

impl TypedAccCol {
    fn new(spec: &AggSpec) -> Self {
        if spec.distinct {
            return if spec.func == AggFunc::Count {
                Self::Distinct(DistinctCounts::new(&spec.input_type))
            } else {
                Self::Fallback(Vec::new())
            };
        }
        if let Some(col) = NumericAcc::new(spec) {
            return Self::Numeric(col);
        }
        match spec.func {
            AggFunc::Count => Self::Count(Vec::new()),
            AggFunc::Sum => match spec.output_type {
                DataType::Int32 | DataType::Int64 | DataType::UInt64 => Self::SumI64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
                _ => Self::SumF64 {
                    sums: Vec::new(),
                    has_val: Vec::new(),
                },
            },
            AggFunc::Avg => Self::Avg {
                sums: Vec::new(),
                counts: Vec::new(),
            },
            AggFunc::Min | AggFunc::Max => {
                let is_min = spec.func == AggFunc::Min;
                match spec.output_type {
                    ref dt
                        if dt.is_integer()
                            || matches!(dt, DataType::Date32 | DataType::TimestampMicros) =>
                    {
                        Self::ExtremumI64 {
                            vals: Vec::new(),
                            has_val: Vec::new(),
                            is_min,
                        }
                    }
                    DataType::Utf8 | DataType::Binary | DataType::Variant => {
                        Self::ViewExtrema(ViewExtrema {
                            values: Vec::new(),
                            is_min,
                        })
                    }
                    DataType::Float32 | DataType::Float64 => Self::ExtremumF64 {
                        vals: Vec::new(),
                        has_val: Vec::new(),
                        is_min,
                    },
                    _ => Self::Fallback(Vec::new()),
                }
            }
            _ => Self::Fallback(Vec::new()),
        }
    }

    fn approx_memory_bytes(&self, spec: &AggSpec) -> usize {
        match self {
            Self::Numeric(col) => col.approx_memory_bytes(),
            Self::ViewExtrema(col) => col.values.iter().fold(
                col.values
                    .capacity()
                    .saturating_mul(size_of::<ScalarValue>()),
                |sum, v| sum.saturating_add(scalar_heap_bytes(v)),
            ),
            Self::Distinct(col) => col.approx_memory_bytes(),
            Self::Count(v) => v.capacity().saturating_mul(std::mem::size_of::<u64>()),
            Self::SumI64 { sums, has_val } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i128>())
                .saturating_add(has_val.capacity()),
            Self::ExtremumI64 {
                vals: sums,
                has_val,
                ..
            } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<i64>())
                .saturating_add(has_val.capacity()),
            Self::SumF64 { sums, has_val }
            | Self::ExtremumF64 {
                vals: sums,
                has_val,
                ..
            } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<f64>())
                .saturating_add(has_val.capacity()),
            Self::Avg { sums, counts } => sums
                .capacity()
                .saturating_mul(std::mem::size_of::<f64>())
                .saturating_add(counts.capacity().saturating_mul(std::mem::size_of::<u64>())),
            Self::Fallback(slots) => {
                let dynamic = if spec.func.uses_moments() && !spec.distinct {
                    // Each group owns exactly one fixed-size ExtendedAgg with inline moments.
                    slots
                        .len()
                        .saturating_mul(size_of::<extended::ExtendedAgg>())
                } else {
                    slots.iter().fold(0usize, |sum, slot| {
                        sum.saturating_add(slot.approx_memory_bytes())
                    })
                };
                slots
                    .capacity()
                    .saturating_mul(size_of::<AggSlot>())
                    .saturating_add(dynamic)
            }
        }
    }

    #[inline]
    fn push_default(&mut self, spec: &AggSpec) {
        match self {
            Self::Count(v) => v.push(0),
            Self::SumI64 { sums, has_val } => {
                sums.push(0);
                has_val.push(0);
            }
            Self::SumF64 { sums, has_val } => {
                sums.push(0.0);
                has_val.push(0);
            }
            Self::Avg { sums, counts } => {
                sums.push(0.0);
                counts.push(0);
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                vals.push(if *is_min { i64::MAX } else { i64::MIN });
                has_val.push(0);
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                vals.push(if *is_min {
                    f64::INFINITY
                } else {
                    f64::NEG_INFINITY
                });
                has_val.push(0);
            }
            Self::Distinct(col) => col.push(),
            Self::Numeric(col) => col.push(),
            Self::ViewExtrema(col) => col.values.push(ScalarValue::Null(spec.output_type.clone())),
            Self::Fallback(v) => v.push(AggSlot::new(spec)),
        }
    }

    fn reserve(&mut self, extra: usize) {
        match self {
            Self::Count(v) => v.reserve(extra),
            Self::SumI64 { sums, has_val } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::ExtremumI64 {
                vals: sums,
                has_val,
                ..
            } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::SumF64 { sums, has_val }
            | Self::ExtremumF64 {
                vals: sums,
                has_val,
                ..
            } => {
                sums.reserve(extra);
                has_val.reserve(extra);
            }
            Self::Avg { sums, counts } => {
                sums.reserve(extra);
                counts.reserve(extra);
            }
            Self::Distinct(col) => col.reserve(extra),
            Self::Numeric(col) => col.reserve(extra),
            Self::ViewExtrema(col) => col.values.reserve(extra),
            Self::Fallback(v) => v.reserve(extra),
        }
    }

    #[inline]
    fn merge_entry_from(&mut self, dst: usize, src_col: &TypedAccCol, src: usize) {
        match (self, src_col) {
            (Self::Count(a), Self::Count(b)) => a[dst] += b[src],
            (
                Self::SumI64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumI64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] = sa[dst].saturating_add(sb[src]);
                ha[dst] = 1;
            }
            (
                Self::SumF64 {
                    sums: sa,
                    has_val: ha,
                },
                Self::SumF64 {
                    sums: sb,
                    has_val: hb,
                },
            ) if hb[src] != 0 => {
                sa[dst] += sb[src];
                ha[dst] = 1;
            }
            (
                Self::Avg {
                    sums: sa,
                    counts: ca,
                },
                Self::Avg {
                    sums: sb,
                    counts: cb,
                },
            ) => {
                sa[dst] += sb[src];
                ca[dst] += cb[src];
            }
            (
                Self::ExtremumI64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumI64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                let better = if *is_min {
                    vb[src] < va[dst]
                } else {
                    vb[src] > va[dst]
                };
                if ha[dst] == 0 || better {
                    va[dst] = vb[src];
                    ha[dst] = 1;
                }
            }
            (
                Self::ExtremumF64 {
                    vals: va,
                    has_val: ha,
                    is_min,
                },
                Self::ExtremumF64 {
                    vals: vb,
                    has_val: hb,
                    ..
                },
            ) if hb[src] != 0 => {
                let better = if *is_min {
                    f64_lt_sql(vb[src], va[dst])
                } else {
                    f64_gt_sql(vb[src], va[dst])
                };
                if ha[dst] == 0 || better {
                    va[dst] = vb[src];
                    ha[dst] = 1;
                }
            }
            (Self::SumI64 { .. }, Self::SumI64 { .. })
            | (Self::SumF64 { .. }, Self::SumF64 { .. })
            | (Self::ExtremumI64 { .. }, Self::ExtremumI64 { .. })
            | (Self::ExtremumF64 { .. }, Self::ExtremumF64 { .. }) => {}
            (Self::Distinct(a), Self::Distinct(b)) => a.merge(dst, b, src),
            (Self::Numeric(a), Self::Numeric(b)) => a.merge(dst, b, src),
            (Self::ViewExtrema(a), Self::ViewExtrema(b)) => a.add_scalar(dst, &b.values[src]),
            (Self::Fallback(a), Self::Fallback(b)) => a[dst].merge(&b[src]),
            _ => unreachable!(),
        }
    }

    #[inline]
    pub(super) fn add_scalar_at(&mut self, gid: usize, sv: &ScalarValue) {
        if sv.is_null() {
            return;
        }
        match self {
            Self::Count(c) => c[gid] += 1,
            Self::SumI64 { sums, has_val } => {
                if let Some(v) = sv.as_integer() {
                    sums[gid] = sums[gid].saturating_add(v);
                    has_val[gid] = 1;
                }
            }
            Self::SumF64 { sums, has_val } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    has_val[gid] = 1;
                }
            }
            Self::Avg { sums, counts } => {
                if let Some(v) = scalar_as_f64(sv) {
                    sums[gid] += v;
                    counts[gid] += 1;
                }
            }
            Self::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                let v = match sv {
                    ScalarValue::Date32(x) => i64::from(*x),
                    ScalarValue::TimestampMicros(x) => *x,
                    ScalarValue::UInt64(x) => (*x as i64) ^ i64::MIN,
                    _ => match sv.as_integer() {
                        Some(v) => v as i64,
                        None => return,
                    },
                };
                if has_val[gid] == 0
                    || if *is_min {
                        v < vals[gid]
                    } else {
                        v > vals[gid]
                    }
                {
                    vals[gid] = v;
                    has_val[gid] = 1;
                }
            }
            Self::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                if let Some(v) = scalar_as_f64(sv) {
                    if has_val[gid] == 0
                        || if *is_min {
                            f64_lt_sql(v, vals[gid])
                        } else {
                            f64_gt_sql(v, vals[gid])
                        }
                    {
                        vals[gid] = v;
                        has_val[gid] = 1;
                    }
                }
            }
            Self::Distinct(col) => col.add(gid, sv),
            Self::Numeric(col) => col.add_scalar(gid, sv),
            Self::ViewExtrema(col) => col.add_scalar(gid, sv),
            Self::Fallback(slots) => slots[gid].add_scalar(sv),
        }
    }

    pub(super) fn update_global(
        &mut self,
        spec: &AggSpec,
        active_count: usize,
        active_rows: &[usize],
        arg_vec: Option<&Vector>,
    ) {
        if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
            if let Self::Count(c) = self {
                c[0] += active_count as u64;
            }
            return;
        }
        let vec = arg_vec.expect("Non-COUNT(*) aggregate requires argument vector");
        let flat_holder;
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                if !c.value.is_null() {
                    for _ in 0..active_count {
                        self.add_scalar_at(0, &c.value);
                    }
                }
                return;
            }
            Vector::Dictionary(_) => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        };

        if let Self::ViewExtrema(col) = self {
            if active_rows.is_empty() {
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }
        if let Self::Distinct(col) = self {
            if active_rows.is_empty() {
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }
        if let Self::Numeric(col) = self {
            if active_rows.is_empty() {
                if col.update_dense_decimal(flat, active_count) {
                    return;
                }
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }

        macro_rules! global_sum {
            ($sums:expr, $has_val:expr, $values:expr, $nulls:expr, |$acc:ident, $v:ident| $step:expr) => {{
                let mut $acc = $sums[0];
                let mut any = $has_val[0] != 0;
                for_each_global($values.as_slice(), $nulls.as_ref(), active_rows, |$v| {
                    $step;
                    any = true;
                });
                $sums[0] = $acc;
                $has_val[0] = u8::from(any);
            }};
        }

        macro_rules! global_avg {
            ($sums:expr, $counts:expr, $values:expr, $nulls:expr, |$v:ident| $cast:expr) => {{
                let mut acc = $sums[0];
                let mut cnt = $counts[0];
                for_each_global($values.as_slice(), $nulls.as_ref(), active_rows, |$v| {
                    acc += $cast;
                    cnt += 1;
                });
                $sums[0] = acc;
                $counts[0] = cnt;
            }};
        }

        match (self, flat) {
            (Self::Count(c), _) => match flat.nulls() {
                None => c[0] += active_count as u64,
                Some(n) if active_rows.is_empty() => c[0] += n.count_ones() as u64,
                Some(n) => {
                    let mut cnt = 0u64;
                    for &r in active_rows {
                        cnt += u64::from(n.is_set(r));
                    }
                    c[0] += cnt;
                }
            },
            (Self::SumI64 { sums, has_val }, FlatVector::Int64 { values, nulls })
                if active_rows.is_empty() && nulls.is_none() =>
            {
                let s = values.as_slice();
                if !s.is_empty() {
                    sums[0] =
                        sums[0].saturating_add(s.iter().map(|&v| i128::from(v)).sum::<i128>());
                    has_val[0] = 1;
                }
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int64 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc =
                    acc.saturating_add(i128::from(v)));
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int8 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int16 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int32 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls })
                if active_rows.is_empty() && nulls.is_none() =>
            {
                let s = values.as_slice();
                if !s.is_empty() {
                    sums[0] += s.iter().copied().sum::<f64>();
                    has_val[0] = 1;
                }
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc += v);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float32 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc += v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Float64 { values, nulls }) => {
                global_avg!(sums, counts, values, nulls, |v| v);
            }
            (Self::Avg { sums, counts }, FlatVector::Int64 { values, nulls }) => {
                global_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (col, _) => {
                if active_rows.is_empty() {
                    for r in 0..flat.len() {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(0, &sv);
                        }
                    }
                } else {
                    for &r in active_rows {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(0, &sv);
                        }
                    }
                }
            }
        }
    }

    pub(super) fn update_grouped(
        &mut self,
        spec: &AggSpec,
        gids: &[u32],
        active_rows: &[usize],
        arg_vec: Option<&Vector>,
    ) {
        if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
            if let Self::Count(counts) = self {
                for &g in gids {
                    counts[g as usize] += 1;
                }
            }
            return;
        }
        let vec = arg_vec.expect("Non-COUNT(*) aggregate requires argument vector");
        let flat_holder;
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                if !c.value.is_null() {
                    for &g in gids {
                        self.add_scalar_at(g as usize, &c.value);
                    }
                }
                return;
            }
            Vector::Dictionary(_) => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        };

        if let Self::ExtremumI64 {
            vals,
            has_val,
            is_min,
        } = self
        {
            let mut update = |g: usize, v: i64| {
                if has_val[g] == 0 || if *is_min { v < vals[g] } else { v > vals[g] } {
                    vals[g] = v;
                    has_val[g] = 1;
                }
            };
            goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, UInt8, UInt16, UInt32, Date32] {
                match flat {
                    #(FlatVector::Kind { values, nulls } => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, |g, v| update(g, i64::from(v))),)*
                    FlatVector::Int64 {values, nulls} | FlatVector::TimestampMicros {values, nulls} => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, update),
                    FlatVector::UInt64 { values, nulls } => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, |g, v| update(g, (v as i64) ^ i64::MIN)),
                    _ => {}
                }
            });
            return;
        }
        macro_rules! update_pairs {
            ($col:expr) => {{
                if active_rows.is_empty() {
                    $col.update(flat, gids.iter().enumerate().map(|(r, &g)| (g as usize, r)));
                } else {
                    $col.update(
                        flat,
                        gids.iter().zip(active_rows).map(|(&g, &r)| (g as usize, r)),
                    );
                }
                return;
            }};
        }
        match self {
            Self::Distinct(col) => update_pairs!(col),
            Self::Numeric(col) => update_pairs!(col),
            Self::ViewExtrema(col) => update_pairs!(col),
            _ => {}
        }

        macro_rules! grouped_sum {
            ($sums:expr, $has_val:expr, $values:expr, $nulls:expr, |$gi:ident, $v:ident| $step:expr) => {
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |$gi, $v| {
                        $step;
                        $has_val[$gi] = 1;
                    },
                )
            };
        }

        macro_rules! grouped_avg {
            ($sums:expr, $counts:expr, $values:expr, $nulls:expr, |$v:ident| $cast:expr) => {
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |gi, $v| {
                        $sums[gi] += $cast;
                        $counts[gi] += 1;
                    },
                )
            };
        }

        macro_rules! grouped_extremum {
            ($vals:expr, $has_val:expr, $is_min:expr, $values:expr, $nulls:expr, $cast:ty, $lt:expr, $gt:expr) => {{
                let min = *$is_min;
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |gi, raw| {
                        let v = raw as $cast;
                        if $has_val[gi] == 0
                            || if min {
                                $lt(v, $vals[gi])
                            } else {
                                $gt(v, $vals[gi])
                            }
                        {
                            $vals[gi] = v;
                            $has_val[gi] = 1;
                        }
                    },
                );
            }};
        }

        goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {
            match (&mut *self, flat) {
                #((Self::SumI64 { sums, has_val }, FlatVector::Kind { values, nulls }) => {
                    grouped_sum!(sums, has_val, values, nulls, |g, v| sums[g] = sums[g].saturating_add(i128::from(v)));
                    return;
                })*
                _ => {}
            }
        });
        match (self, flat) {
            (Self::Count(counts), _) => match flat.nulls() {
                None => {
                    for &g in gids {
                        counts[g as usize] += 1;
                    }
                }
                Some(n) if active_rows.is_empty() => {
                    for (r, &g) in gids.iter().enumerate() {
                        if n.is_set(r) {
                            counts[g as usize] += 1;
                        }
                    }
                }
                Some(n) => {
                    for (pos, &g) in gids.iter().enumerate() {
                        if n.is_set(active_rows[pos]) {
                            counts[g as usize] += 1;
                        }
                    }
                }
            },
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float32 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Int64 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Int32 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Float64 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v);
            }
            (Self::Avg { sums, counts }, FlatVector::Float32 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Int64 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Int32 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (
                Self::ExtremumF64 {
                    vals,
                    has_val,
                    is_min,
                },
                FlatVector::Float64 { values, nulls },
            ) => {
                grouped_extremum!(vals, has_val, is_min, values, nulls, f64, f64_lt_sql, f64_gt_sql)
            }
            (
                Self::ExtremumF64 {
                    vals,
                    has_val,
                    is_min,
                },
                FlatVector::Float32 { values, nulls },
            ) => {
                grouped_extremum!(vals, has_val, is_min, values, nulls, f64, f64_lt_sql, f64_gt_sql)
            }
            (col, _) => {
                if active_rows.is_empty() {
                    for (r, &g) in gids.iter().enumerate() {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(g as usize, &sv);
                        }
                    }
                } else {
                    for (pos, &g) in gids.iter().enumerate() {
                        let sv = flat.get_scalar(active_rows[pos]);
                        if !sv.is_null() {
                            col.add_scalar_at(g as usize, &sv);
                        }
                    }
                }
            }
        }
    }

    pub(super) fn emit_slice(
        &self,
        start: usize,
        len: usize,
        spec: &AggSpec,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        let end = start + len;
        match self {
            Self::Count(counts) => Ok(vec![Arc::new(Vector::Flat(FlatVector::Int64 {
                values: map_aligned_buffer(&counts[start..end], |c| c as i64),
                nulls: None,
            }))]),
            Self::SumI64 { sums, has_val } => {
                let flags = &has_val[start..end];
                if mode == HashAggMode::Partial && spec.has_signed_sum_state() {
                    let sums = &sums[start..end];
                    let nulls = build_validity_from_flags(flags);
                    return Ok(vec![
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(sums, |sum| sum as i64),
                            nulls: nulls.clone(),
                        })),
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(sums, |sum| (sum >> 64) as i64),
                            nulls,
                        })),
                    ]);
                }
                if spec.output_type == DataType::UInt64 {
                    let mut values = MutableBuffer::with_capacity(len);
                    for &sum in &sums[start..end] {
                        values.push(
                            u64::try_from(sum)
                                .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?,
                        );
                    }
                    return Ok(vec![Arc::new(Vector::Flat(FlatVector::UInt64 {
                        values: values.freeze(),
                        nulls: build_validity_from_flags(flags),
                    }))]);
                }
                if spec.output_type == DataType::Int32 {
                    let mut values = MutableBuffer::with_capacity(len);
                    for (&sum, &flag) in sums[start..end].iter().zip(flags) {
                        values.push(if flag != 0 {
                            i32::try_from(sum)
                                .map_err(|_| ExecError::overflow("Integer SUM overflow"))?
                        } else {
                            0
                        });
                    }
                    return Ok(vec![Arc::new(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls: build_validity_from_flags(flags),
                    }))]);
                }
                let mut values = MutableBuffer::with_capacity(len);
                for (&sum, &flag) in sums[start..end].iter().zip(flags) {
                    values.push(if flag != 0 {
                        finish_signed_sum(sum)?
                    } else {
                        0
                    });
                }
                Ok(vec![Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: values.freeze(),
                    nulls: build_validity_from_flags(flags),
                }))])
            }
            Self::SumF64 { sums, has_val } => {
                Ok(vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                    values: AlignedBuffer::from_slice(&sums[start..end]),
                    nulls: build_validity_from_flags(&has_val[start..end]),
                }))])
            }
            Self::Avg { sums, counts } => {
                if mode == HashAggMode::Partial {
                    Ok(vec![
                        Arc::new(Vector::Flat(FlatVector::Float64 {
                            values: AlignedBuffer::from_slice(&sums[start..end]),
                            nulls: None,
                        })),
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: map_aligned_buffer(&counts[start..end], |c| c as i64),
                            nulls: None,
                        })),
                    ])
                } else {
                    let mut mb = MutableBuffer::<f64>::with_capacity(len);
                    let any_zero = counts[start..end].contains(&0);
                    let nulls = if !any_zero {
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            mb.push(s / (c as f64));
                        }
                        None
                    } else {
                        let mut bm = MutableBitmap::with_capacity(len);
                        for (&s, &c) in sums[start..end].iter().zip(&counts[start..end]) {
                            if c == 0 {
                                mb.push(0.0);
                                bm.push(false);
                            } else {
                                mb.push(s / (c as f64));
                                bm.push(true);
                            }
                        }
                        Some(bm.freeze())
                    };
                    Ok(vec![Arc::new(Vector::Flat(FlatVector::Float64 {
                        values: mb.freeze(),
                        nulls,
                    }))])
                }
            }
            Self::ExtremumI64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let values = &vals[start..end];
                let vec = goose_vector::macroweave::splice!((Kind, T) in [(Int8, i8), (Int16, i16), (Int32, i32), (UInt8, u8), (UInt16, u16), (UInt32, u32), (Date32, i32)] {
                    match spec.output_type {
                        #(DataType::Kind => FlatVector::Kind { values: map_aligned_buffer(values, |v| v as T), nulls },)*
                        DataType::UInt64 => FlatVector::UInt64 { values: map_aligned_buffer(values, |v| (v ^ i64::MIN) as u64), nulls },
                        DataType::Int64 => FlatVector::Int64 {values: AlignedBuffer::from_slice(values), nulls },
                        DataType::TimestampMicros => FlatVector::TimestampMicros {values: AlignedBuffer::from_slice(values), nulls },
                        _ => unreachable!(),
                    }
                });
                Ok(vec![Arc::new(Vector::Flat(vec))])
            }
            Self::ExtremumF64 { vals, has_val, .. } => {
                let nulls = build_validity_from_flags(&has_val[start..end]);
                let vec = if spec.output_type == DataType::Float32 {
                    FlatVector::Float32 {
                        values: map_aligned_buffer(&vals[start..end], |v| v as f32),
                        nulls,
                    }
                } else {
                    FlatVector::Float64 {
                        values: AlignedBuffer::from_slice(&vals[start..end]),
                        nulls,
                    }
                };
                Ok(vec![Arc::new(Vector::Flat(vec))])
            }
            Self::ViewExtrema(col) => Ok(vec![Arc::new(
                Vector::from_scalars(&spec.output_type, &col.values[start..end])
                    .map_err(ExecError::from_vector)?,
            )]),
            Self::Distinct(col) => Ok(vec![col.emit(start, end)]),
            Self::Numeric(col) => col.emit(start..end, spec, mode),
            Self::Fallback(slots) if spec.func.is_extended() && mode == HashAggMode::Partial => {
                let fields = spec.partial_fields(0);
                let mut values = vec![Vec::with_capacity(len); fields.len()];
                for slot in &slots[start..end] {
                    let AggSlot::Extended(state) = slot else {
                        unreachable!()
                    };
                    for (dst, value) in values.iter_mut().zip(state.partial(spec)?) {
                        dst.push(value);
                    }
                }
                fields
                    .iter()
                    .zip(values)
                    .map(|(field, values)| {
                        Vector::from_scalars(&field.data_type, &values)
                            .map(Arc::new)
                            .map_err(ExecError::from_vector)
                    })
                    .collect()
            }
            Self::Fallback(slots) => {
                let mut scalars = Vec::with_capacity(len);
                for slot in &slots[start..end] {
                    scalars.push(slot.finalize(&spec.output_type)?);
                }
                Ok(vec![Arc::new(
                    Vector::from_scalars(&spec.output_type, &scalars)
                        .map_err(ExecError::from_vector)?,
                )])
            }
        }
    }
}

pub struct ColumnarAccs {
    pub(super) cols: Vec<TypedAccCol>,
    pub(super) specs: Arc<Vec<AggSpec>>,
    pub(super) decimal_pairs: Vec<(usize, usize)>,
}

impl ColumnarAccs {
    pub(super) fn new(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, TypedAccCol::new)
    }

    pub(super) fn grouped(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, |spec| {
            if spec.distinct && spec.func == AggFunc::Count {
                TypedAccCol::Distinct(DistinctCounts::grouped(&spec.input_type))
            } else {
                TypedAccCol::new(spec)
            }
        })
    }

    fn with_columns(specs: Arc<Vec<AggSpec>>, init: impl Fn(&AggSpec) -> TypedAccCol) -> Self {
        let cols = specs.iter().map(init).collect();
        let decimal_pairs = super::filtered::decimal_pairs(&specs);
        Self {
            cols,
            specs,
            decimal_pairs,
        }
    }

    #[inline]
    pub(super) fn push_group(&mut self) {
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            col.push_default(spec);
        }
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        for col in &mut self.cols {
            col.reserve(extra);
        }
    }

    #[inline]
    pub(super) fn merge_group_from(&mut self, dst_gid: usize, src: &ColumnarAccs, src_gid: usize) {
        for (dst_col, src_col) in self.cols.iter_mut().zip(src.cols.iter()) {
            dst_col.merge_entry_from(dst_gid, src_col, src_gid);
        }
    }

    /// Partial state columns have already been flattened once for the input batch.
    pub(super) fn merge_partials(
        &mut self,
        gids: &[u32],
        selected: &[usize],
        columns: &[Arc<Vector>],
    ) -> exn::Result<(), ExecError> {
        let mut offset = 0;
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            let states = &columns[offset..];
            let pairs = gids.iter().enumerate().map(|(i, &g)| {
                (
                    g as usize,
                    if selected.is_empty() { i } else { selected[i] },
                )
            });
            let flat = |i: usize| match states.get(i).map(Arc::as_ref) {
                Some(Vector::Flat(f)) => Ok(f),
                _ => Err(ExecError::internal("Missing flat aggregate partial state")),
            };
            offset += match col {
                TypedAccCol::Count(counts) => {
                    let FlatVector::Int64 { values, nulls } = flat(0)? else {
                        return Err(exn::Exn::new(ExecError::invalid_sql(
                            "Invalid partial COUNT",
                        )));
                    };
                    for (g, r) in pairs {
                        if nulls.as_ref().is_none_or(|n| n.is_set(r)) {
                            let partial = u64::try_from(values[r]).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            counts[g] += partial;
                        }
                    }
                    1
                }
                TypedAccCol::SumI64 { sums, has_val } if spec.has_signed_sum_state() => {
                    let (
                        FlatVector::Int64 {
                            values: low,
                            nulls: low_valid,
                        },
                        FlatVector::Int64 {
                            values: high,
                            nulls: high_valid,
                        },
                    ) = (flat(0)?, flat(1)?)
                    else {
                        exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
                    };
                    for (group, row) in pairs {
                        let valid = low_valid.as_ref().is_none_or(|mask| mask.is_set(row));
                        if valid != high_valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                            exn::bail!(ExecError::invalid_sql(
                                "Inconsistent signed SUM partial validity"
                            ));
                        }
                        if valid {
                            sums[group] = sums[group]
                                .checked_add(signed_sum_from_parts(low[row], high[row]))
                                .ok_or_else(|| {
                                    ExecError::overflow("Signed SUM partial state exceeds 128 bits")
                                })?;
                            has_val[group] = 1;
                        }
                    }
                    2
                }
                TypedAccCol::Avg { sums, counts } => {
                    let (
                        FlatVector::Float64 {
                            values: s,
                            nulls: sn,
                        },
                        FlatVector::Int64 {
                            values: c,
                            nulls: cn,
                        },
                    ) = (flat(0)?, flat(1)?)
                    else {
                        return Err(exn::Exn::new(ExecError::invalid_sql("Invalid partial AVG")));
                    };
                    for (g, r) in pairs {
                        if sn.as_ref().is_none_or(|n| n.is_set(r))
                            && cn.as_ref().is_none_or(|n| n.is_set(r))
                        {
                            let partial = u64::try_from(c[r]).map_err(|_| {
                                ExecError::internal("Negative partial aggregate count")
                            })?;
                            sums[g] += s[r];
                            counts[g] += partial;
                        }
                    }
                    2
                }
                TypedAccCol::Fallback(slots) if spec.func.is_extended() => {
                    let width = spec.partial_col_count();
                    let first = flat(0)?;
                    let second = if width == 2 { Some(flat(1)?) } else { None };
                    for (group, row) in pairs {
                        let AggSlot::Extended(state) = &mut slots[group] else {
                            unreachable!()
                        };
                        state.merge_partial(
                            first.get_scalar(row),
                            second.map(|v| v.get_scalar(row)),
                        )?;
                    }
                    width
                }
                TypedAccCol::Numeric(col) => col.merge_partials(states, pairs)?,
                _ if matches!(spec.func, AggFunc::Min | AggFunc::Max | AggFunc::Sum) => {
                    flat(0)?;
                    col.update_grouped(spec, gids, selected, Some(states[0].as_ref()));
                    1
                }
                _ => {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Unsupported partial aggregate state",
                    )));
                }
            };
        }
        Ok(())
    }

    pub(super) fn approx_memory_bytes(&self) -> usize {
        let pair_bytes = self
            .decimal_pairs
            .capacity()
            .saturating_mul(std::mem::size_of::<(usize, usize)>());
        self.cols.iter().zip(self.specs.iter()).fold(
            self.cols
                .capacity()
                .saturating_mul(std::mem::size_of::<TypedAccCol>())
                .saturating_add(pair_bytes),
            |acc, (c, spec)| acc.saturating_add(c.approx_memory_bytes(spec)),
        )
    }

    pub(super) fn emit_columns(
        &self,
        start: usize,
        len: usize,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Arc<Vector>>, ExecError> {
        let mut out = Vec::with_capacity(self.specs.len() * 2);
        for (col, spec) in self.cols.iter().zip(self.specs.iter()) {
            out.extend(col.emit_slice(start, len, spec, mode.clone())?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod partial_merge_tests {
    use super::*;

    #[test]
    fn integer_average_keeps_the_exact_sum_before_division() {
        let mut avg = DecimalAverage {
            total: WideDecimal::default(),
            count: 0,
            scale: 0,
        };
        for _ in 0..20 {
            avg.add(i128::from(i64::MAX));
        }
        assert_eq!(avg.total.sum().unwrap(), 184_467_440_737_095_516_140);
        for _ in 0..20 {
            avg.add(i128::from(i64::MIN));
        }
        assert_eq!(avg.total.sum().unwrap(), -20);
        assert_eq!(avg.value(), Some(-0.5));
    }

    #[test]
    fn centered_moment_reservations_match_owned_slots() {
        // Non-distinct integer centered stddev uses columnar flat arrays (no Box<ExtendedAgg>).
        let int_schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let expr_int = Expr::Aggregate {
            func: AggFunc::StddevSampCentered,
            args: vec![goose_ir::col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Float64,
        };
        let spec_int = AggSpec::from_expr(&expr_int, &int_schema).unwrap();
        let mut col_int = TypedAccCol::new(&spec_int);
        for g in 0..5 {
            col_int.push_default(&spec_int);
            for n in 0..g {
                col_int.add_scalar_at(g, &ScalarValue::Int64(n as i64));
            }
        }
        let TypedAccCol::Numeric(col) = &col_int else {
            unreachable!("integer centered stddev should use columnar NumericAcc")
        };
        assert_eq!(
            col_int.approx_memory_bytes(&spec_int),
            col.approx_memory_bytes()
        );
        assert!(col.approx_memory_bytes() >= 5 * 32);

        // Distinct integer and Decimal centered stddev keep Fallback(AggSlot) accounting.
        for (dt, distinct, is_decimal) in [
            (DataType::Int64, true, false),
            (DataType::Decimal(20, 0), false, true),
        ] {
            let schema = Schema::new(vec![Field::new("v", dt, true)]);
            let expr = Expr::Aggregate {
                func: AggFunc::StddevSampCentered,
                args: vec![goose_ir::col("v")],
                distinct,
                filter: None,
                order_by: vec![],
                data_type: DataType::Float64,
            };
            let spec = AggSpec::from_expr(&expr, &schema).unwrap();
            let mut col = TypedAccCol::new(&spec);
            for g in 0..5 {
                col.push_default(&spec);
                for n in 0..g {
                    let sv = if is_decimal {
                        ScalarValue::Decimal128(n as i128, 20, 0)
                    } else {
                        ScalarValue::Int64(n as i64)
                    };
                    col.add_scalar_at(g, &sv);
                }
            }
            let TypedAccCol::Fallback(slots) = &col else {
                unreachable!()
            };
            let expected = slots.capacity() * size_of::<AggSlot>()
                + slots
                    .iter()
                    .map(AggSlot::approx_memory_bytes)
                    .sum::<usize>();
            assert_eq!(col.approx_memory_bytes(&spec), expected);
        }
    }

    #[test]
    fn narrow_sum_preserves_extreme_values_and_selected_nulls() {
        let values = [i32::MAX, i32::MAX, i32::MIN];
        let mut sum = i128::from(i64::MAX);
        let mut present = 0;
        update_narrow_sum(&mut sum, &mut present, &values, None, &[]);
        assert_eq!(sum, i128::from(i64::MAX) + i128::from(i32::MAX) - 1);
        assert_eq!(present, 1);
        let valid = Bitmap::from_bools(&[true, false, true]);
        let mut selected = 0;
        present = 0;
        update_narrow_sum(&mut selected, &mut present, &values, Some(&valid), &[1]);
        assert_eq!((selected, present), (0, 0));
        update_narrow_sum(&mut selected, &mut present, &values, Some(&valid), &[1, 2]);
        assert_eq!((selected, present), (i128::from(i32::MIN), 1));
    }

    #[test]
    fn decimal_totals_survive_every_merge_order() {
        let ty = DataType::Decimal(38, 0);
        let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
        let max = 10i128.pow(38) - 1;
        for expr in [
            goose_ir::sum(goose_ir::col("v")),
            goose_ir::avg(goose_ir::col("v")),
        ] {
            let mut spec = AggSpec::from_expr(&expr, &schema).unwrap();
            for distinct in [false, true] {
                spec.distinct = distinct;
                for sign in [1, -1] {
                    let values = [sign * max, sign * (max - 1), -sign * max];
                    let parts = values.map(|v| {
                        let mut slot = AggSlot::new(&spec);
                        slot.add_scalar(&ScalarValue::Decimal128(v, 38, 0));
                        slot
                    });
                    for order in [
                        [0, 1, 2],
                        [0, 2, 1],
                        [1, 0, 2],
                        [1, 2, 0],
                        [2, 0, 1],
                        [2, 1, 0],
                    ] {
                        let mut total = AggSlot::new(&spec);
                        for index in order {
                            total.merge(&parts[index]);
                        }
                        let expected = match spec.func {
                            AggFunc::Sum => ScalarValue::Decimal128(values[1], 38, 0),
                            AggFunc::Avg => ScalarValue::Float64(values[1] as f64 / 3.0),
                            _ => unreachable!(),
                        };
                        assert_eq!(total.finalize(&spec.output_type).unwrap(), expected);
                    }
                    if spec.func == AggFunc::Sum {
                        for order in [[0, 1], [1, 0]] {
                            let mut total = AggSlot::new(&spec);
                            for index in order {
                                total.merge(&parts[index]);
                            }
                            assert_eq!(
                                total.finalize(&ty).unwrap_err().code,
                                goose_ir::ErrorCode::Overflow
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn signed_sum_checks_emission_after_combining_wide_accumulators() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int64, true)]);
        let spec = AggSpec::from_expr(&goose_ir::sum(goose_ir::col("v")), &schema).unwrap();
        let max = ScalarValue::Int64(i64::MAX);
        let plus = ScalarValue::Int64(5);
        let minus = ScalarValue::Int64(-5);

        let mut scalar = AggSlot::new(&spec);
        let mut cancelling = AggSlot::new(&spec);
        scalar.add_scalar(&max);
        scalar.add_scalar(&plus);
        assert_eq!(
            scalar.finalize(&DataType::Int64).unwrap_err().code,
            goose_ir::ErrorCode::Overflow
        );
        cancelling.add_scalar(&minus);
        scalar.merge(&cancelling);
        assert_eq!(scalar.finalize(&DataType::Int64).unwrap(), max);

        let specs = Arc::new(vec![spec]);
        let partial = |values: &[ScalarValue], groups: &[u32], count| {
            let mut accs = ColumnarAccs::new(Arc::clone(&specs));
            for _ in 0..count {
                accs.push_group();
            }
            let values = Vector::from_scalars(&DataType::Int64, values).unwrap();
            accs.cols[0].update_grouped(&specs[0], groups, &[], Some(&values));
            accs
        };
        let min = ScalarValue::Int64(i64::MIN);
        let null = ScalarValue::Null(DataType::Int64);
        let states = partial(
            &[
                max.clone(),
                ScalarValue::Int64(5),
                min.clone(),
                ScalarValue::Int64(-5),
            ],
            &[0, 0, 1, 1],
            3,
        );
        let cancel = partial(&[ScalarValue::Int64(-5), ScalarValue::Int64(5)], &[0, 1], 2)
            .emit_columns(0, 2, HashAggMode::Partial)
            .unwrap();
        assert_eq!(
            states
                .emit_columns(0, 3, HashAggMode::Single)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
        let encoded = states.emit_columns(0, 3, HashAggMode::Partial).unwrap();
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0].get_scalar(0), ScalarValue::Int64(i64::MIN + 4));
        assert_eq!(encoded[1].get_scalar(0), ScalarValue::Int64(0));
        assert_eq!(encoded[0].get_scalar(1), ScalarValue::Int64(i64::MAX - 4));
        assert_eq!(encoded[1].get_scalar(1), ScalarValue::Int64(-1));
        assert_eq!(encoded[0].get_scalar(2), null);
        assert_eq!(encoded[1].get_scalar(2), null);

        let mut dst = ColumnarAccs::new(Arc::clone(&specs));
        for _ in 0..3 {
            dst.push_group();
        }
        dst.merge_partials(&[0, 1, 2], &[], &encoded).unwrap();
        for group in 0..2 {
            assert_eq!(
                dst.emit_columns(group, 1, HashAggMode::Final)
                    .unwrap_err()
                    .code,
                goose_ir::ErrorCode::Overflow
            );
        }
        dst.merge_partials(&[0, 1], &[], &cancel).unwrap();
        let output = dst.emit_columns(0, 3, HashAggMode::Final).unwrap();
        assert_eq!(output[0].get_scalar(0), max);
        assert_eq!(output[0].get_scalar(1), min);
        assert_eq!(output[0].get_scalar(2), null);
    }

    #[test]
    fn merge_partials_rejects_negative_count() {
        let specs = Arc::new(vec![AggSpec {
            func: AggFunc::Count,
            arg_expr: None,
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Int64,
            output_type: DataType::Int64,
            wide_decimal_sum: false,
            distinct: false,
            name: "c".into(),
        }]);
        let mut accs = ColumnarAccs::new(specs);
        accs.push_group();
        let bad =
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap());
        let err = accs.merge_partials(&[0], &[], &[bad]).unwrap_err();
        assert!(err.message.contains("Negative partial aggregate count"));
    }

    #[test]
    fn signed_sum_emits_its_declared_width() {
        let spec = AggSpec {
            func: AggFunc::Sum,
            arg_expr: Some(goose_ir::col("v")),
            extra_arg: None,
            extra_type: DataType::Null,
            filter_expr: None,
            order_by: Default::default(),
            input_type: DataType::Int32,
            output_type: DataType::Int32,
            wide_decimal_sum: false,
            distinct: false,
            name: "s".into(),
        };
        let mut slot = AggSlot::new(&spec);
        slot.add_scalar(&ScalarValue::Int32(7));
        slot.add_scalar(&ScalarValue::Int32(-2));
        assert_eq!(
            slot.finalize(&DataType::Int32).unwrap(),
            ScalarValue::Int32(5)
        );
        slot.add_scalar(&ScalarValue::Int32(i32::MAX));
        assert_eq!(
            slot.finalize(&DataType::Int32).unwrap_err().code,
            goose_ir::ErrorCode::Overflow
        );
        let col = TypedAccCol::SumI64 {
            sums: vec![5, 0, i128::from(i32::MAX) + 1],
            has_val: vec![1, 0, 1],
        };
        let out = col.emit_slice(0, 2, &spec, HashAggMode::Single).unwrap();
        assert_eq!(out[0].data_type(), DataType::Int32);
        assert_eq!(out[0].get_scalar(0), ScalarValue::Int32(5));
        assert_eq!(out[0].get_scalar(1), ScalarValue::Null(DataType::Int32));
        assert_eq!(
            col.emit_slice(2, 1, &spec, HashAggMode::Single)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::Overflow
        );
    }
}
