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

//! Resolve concrete builtin signatures before inserting casts into the expression.

use goose_ir::DataType;
use goose_ir::TypeDiagnostic;

use crate::FunctionError;

fn widening_steps(source: &DataType, target: &DataType) -> Option<u32> {
    if source == target {
        return Some(0);
    }
    // An untyped NULL fits every concrete parameter at the same cost.
    if source == &DataType::Null {
        return Some(1);
    }
    if !source.widens_to(target) {
        return None;
    }
    match (source.integer_bits(), target.integer_bits()) {
        // Each size class doubles in width. An unsigned input can cross to a
        // signed type at the first strictly wider width.
        (Some(from), Some(to)) => Some(to.ilog2() - from.ilog2()),
        _ => Some(1),
    }
}

pub(super) fn resolve<'a>(
    name: &str,
    args: &[DataType],
    signatures: &'a [&[DataType]],
    null_defaults: &[DataType],
) -> Result<&'a [DataType], FunctionError> {
    if let Some(exact) = signatures.iter().find(|&&params| params == args) {
        return Ok(exact);
    }

    let cost = |params: &[DataType]| {
        (params.len() == args.len()).then_some(())?;
        let steps = args
            .iter()
            .zip(params)
            .map(|(arg, param)| widening_steps(arg, param))
            .sum::<Option<u32>>()?;
        let nonpreferred_nulls = args
            .iter()
            .zip(params)
            .zip(null_defaults)
            .filter(|((arg, param), preferred)| **arg == DataType::Null && param != preferred)
            .count();
        Some((steps, nonpreferred_nulls))
    };
    let best = signatures.iter().filter_map(|params| cost(params)).min();
    let mut candidates = signatures
        .iter()
        .copied()
        .filter(|params| best.is_some() && cost(params) == best);
    let first = candidates.next();
    if let Some(winner) = first
        && candidates.next().is_none()
    {
        return Ok(winner);
    }

    // Build candidate descriptions on the error path only.
    let types = |items: &[DataType]| {
        items
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    };
    let choices = signatures
        .iter()
        .filter(|params| best.is_none() || cost(params) == best)
        .map(|params| format!("{name}({})", types(params)))
        .collect::<Vec<_>>()
        .join(", ");
    let call = format!("{name}({})", types(args));
    let (code, message) = if first.is_some() {
        (
            TypeDiagnostic::AmbiguousSignature,
            format!(
                "Ambiguous function call {call}. Candidates: {choices}. Use an explicit CAST to select a signature."
            ),
        )
    } else {
        (
            TypeDiagnostic::NoMatchingSignature,
            format!("No matching signature for {call}. Candidates: {choices}."),
        )
    };
    let mut error = FunctionError::type_mismatch(message);
    error.diagnostic = Some(code);
    Err(error)
}

#[cfg(test)]
mod tests {
    use DataType::Int8;
    use DataType::Int16;
    use DataType::Int32;
    use DataType::Int64;
    use DataType::UInt64;

    use super::*;

    #[test]
    fn resolution_uses_all_argument_costs_and_is_order_independent() {
        let a = &[Int64, Int16][..];
        let b = &[Int16, Int32][..];
        for candidates in [[a, b], [b, a]] {
            // Both parameters widen on both routes. The second route takes
            // three steps, versus four for the first.
            assert_eq!(resolve("f", &[Int8, Int8], &candidates, a).unwrap(), b);
            assert_eq!(resolve("f", a, &candidates, a).unwrap(), a);
            assert_eq!(
                resolve("f", &[DataType::Null, DataType::Null], &candidates, a).unwrap(),
                a
            );
            let same_cost = [&[Int16, Int32][..], &[Int32, Int16][..]];
            let tied = resolve("f", &[Int8, Int8], &same_cost, same_cost[0]).unwrap_err();
            assert_eq!(tied.diagnostic, Some(TypeDiagnostic::AmbiguousSignature));
            let rejected = resolve("f", &[UInt64, Int8], &candidates, a).unwrap_err();
            assert_eq!(
                rejected.diagnostic,
                Some(TypeDiagnostic::NoMatchingSignature)
            );
        }
    }
}
