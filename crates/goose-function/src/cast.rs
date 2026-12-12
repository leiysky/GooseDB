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

//! Active-lane-aware type casting.

use goose_ir::DataType;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::cast_vector_with_active;

use crate::error::FunctionError;

pub fn eval_cast(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    target: &DataType,
) -> exn::Result<Vector, FunctionError> {
    cast_vector_with_active(
        arg,
        active.and_then(SelectivityVector::bitmap),
        target,
        false,
    )
    .map_err(FunctionError::from_vector)
}

pub fn eval_try_cast(
    arg: &Vector,
    active: Option<&SelectivityVector>,
    target: &DataType,
) -> exn::Result<Vector, FunctionError> {
    cast_vector_with_active(
        arg,
        active.and_then(SelectivityVector::bitmap),
        target,
        true,
    )
    .map_err(FunctionError::from_vector)
}
