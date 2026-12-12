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

//! A batch-local schedule for repeated, eager integer arithmetic. Lowering keeps
//! the original left-to-right order and never enters a different selection domain.
use std::collections::HashMap;
use std::sync::Arc;

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_vector::RowVector;
use goose_vector::Vector;
use stacksafe::stacksafe;

use super::ExecError;
use super::eval_expr;

#[derive(Hash, PartialEq, Eq)]
enum Key<'a> {
    Column(ColumnId, Option<&'a str>, &'a str, &'a DataType),
    Literal(&'a ScalarValue),
    Binary(BinaryOp, &'a DataType, usize, usize),
}

#[derive(Clone)]
enum Instruction {
    Leaf(Expr),
    Binary(BinaryOp, DataType, usize, usize),
}

#[derive(Clone)]
struct Step {
    instruction: Instruction,
    uses: usize,
    // Temporary fixed-width result plus validity, in bits per row.
    width: usize,
}

#[derive(Default)]
struct Builder<'a> {
    indices: HashMap<Key<'a>, usize>,
    steps: Vec<Step>,
    shared: bool,
}

impl<'a> Builder<'a> {
    #[stacksafe]
    fn intern(&mut self, expr: &'a Expr) -> Option<(usize, usize)> {
        let (key, width, peak) = match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                data_type,
            } if data_type.is_integer() => (
                Key::Column(*id, qualifier.as_deref(), name, data_type),
                0,
                0,
            ),
            Expr::Literal(v) if v.data_type().is_integer() => (Key::Literal(v), 0, 0),
            Expr::BinaryExpr {
                left,
                op,
                right,
                data_type,
            } if op.is_arithmetic() && data_type.is_integer() => {
                let (l, lp) = self.intern(left)?;
                let (r, rp) = self.intern(right)?;
                let width = data_type.nominal_byte_width() * 8 + 1;
                let lw = self.steps[l].width;
                let rw = self.steps[r].width;
                let peak = if l == r && lw != 0 {
                    // The ordinary evaluator already shares identical sibling operands.
                    lp.max(lw + width)
                } else {
                    lp.max(lw + rp).max(lw + rw + width)
                };
                (Key::Binary(*op, data_type, l, r), width, peak)
            }
            _ => return None,
        };
        if let Some(&index) = self.indices.get(&key) {
            return Some((index, peak));
        }
        let index = self.steps.len();
        let instruction = if let Key::Binary(op, dt, l, r) = &key {
            // Equal operands of one binary operation already share a vector.
            // Prepare a schedule only for results needed by different parents.
            self.shared |= [*l, *r]
                .into_iter()
                .any(|i| self.steps[i].uses != 0 && self.steps[i].width != 0);
            self.steps[*l].uses += 1;
            self.steps[*r].uses += 1;
            Instruction::Binary(*op, (*dt).clone(), *l, *r)
        } else {
            Instruction::Leaf(expr.clone())
        };
        self.indices.insert(key, index);
        self.steps.push(Step {
            instruction,
            uses: 0,
            width,
        });
        Some((index, peak))
    }
}

#[derive(Clone)]
pub(crate) struct IntegerProgram(Vec<Step>);

impl IntegerProgram {
    pub(crate) fn compile(expr: &Expr) -> Option<Self> {
        let Expr::BinaryExpr { left, right, .. } = expr else {
            return None;
        };
        if !matches!(**left, Expr::BinaryExpr { .. }) && !matches!(**right, Expr::BinaryExpr { .. })
        {
            return None;
        }
        let mut builder = Builder::default();
        let (_, original_peak) = builder.intern(expr)?;
        if !builder.shared {
            return None;
        }
        // Decline a schedule that would keep more intermediate column data live.
        let mut remaining: Vec<_> = builder.steps.iter().map(|s| s.uses).collect();
        let mut live = 0;
        for step in &builder.steps {
            live += step.width;
            if live > original_peak {
                return None;
            }
            if let Instruction::Binary(_, _, l, r) = step.instruction {
                for i in [l, r] {
                    remaining[i] -= 1;
                    if remaining[i] == 0 {
                        live -= builder.steps[i].width;
                    }
                }
            }
        }
        Some(Self(builder.steps))
    }

    pub(crate) fn evaluate(&self, batch: &RowVector) -> exn::Result<Arc<Vector>, ExecError> {
        let mut slots: Vec<_> = self
            .0
            .iter()
            .map(|s| (s.uses, None::<Arc<Vector>>))
            .collect();
        for (i, step) in self.0.iter().enumerate() {
            let value = match &step.instruction {
                Instruction::Leaf(e) => eval_expr(e, batch)?,
                Instruction::Binary(op, dt, l, r) => {
                    let mut load = |i: usize| {
                        let (uses, value) = &mut slots[i];
                        *uses -= 1;
                        if *uses == 0 {
                            value.take().expect("computed operand")
                        } else {
                            Arc::clone(value.as_ref().expect("computed operand"))
                        }
                    };
                    let left = load(*l);
                    let right = load(*r);
                    Arc::new(
                        FuncRegistry::get()
                            .eval_binary(*op, &left, &right, batch.selection.as_ref(), dt)
                            .map_err(ExecError::from_function)?,
                    )
                }
            };
            slots[i].1 = Some(value);
        }
        Ok(slots.pop().unwrap().1.unwrap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn term(n: i64) -> Expr {
        goose_ir::binary(
            goose_ir::col_typed(None, "v", DataType::Int64),
            BinaryOp::Mul,
            goose_ir::lit(n),
        )
    }

    #[test]
    fn prepares_nonadjacent_reuse_inside_outer_arithmetic_only() {
        let x = term(3);
        let y = term(7);
        let expr = x
            .clone()
            .add(y.clone())
            .sub(x.clone())
            .add(goose_ir::lit(1_i64));
        let program = IntegerProgram::compile(&expr).unwrap();
        let batch = RowVector::new(
            Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
                "v",
                DataType::Int64,
                true,
            )])),
            vec![Arc::new(Vector::new_constant(ScalarValue::Int64(5), 3))],
        )
        .unwrap();
        assert_eq!(
            program.evaluate(&batch).unwrap().get_scalar(2),
            ScalarValue::Int64(36)
        );
        assert!(IntegerProgram::compile(&x.clone().add(y)).is_none());
        assert!(IntegerProgram::compile(&x.clone().add(x)).is_none());
        assert!(IntegerProgram::compile(&Expr::Try(Box::new(expr))).is_none());
    }

    #[test]
    fn declines_many_live_shared_results_in_a_left_deep_expression() {
        let terms: Vec<_> = (1..=12).map(term).collect();
        let expr = terms
            .iter()
            .chain(&terms)
            .cloned()
            .reduce(Expr::add)
            .unwrap();
        assert!(IntegerProgram::compile(&expr).is_none());
    }
}
