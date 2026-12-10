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

use std::fmt;

use goose_ir::ErrorCode;
use goose_ir::ErrorReport;
use goose_ir::IrError;

/// Walk an `exn::Frame` tree deterministically (pre-order DFS) and build a bounded,
/// repo-relative `ErrorReport` for cross-boundary propagation (RPC / HTTP / FFI / CLI).
pub fn report_from_exn_frame(
    code: ErrorCode,
    message: impl Into<String>,
    root: &exn::Frame,
) -> ErrorReport {
    let mut report = ErrorReport::new(code, message);
    collect_exn_frames(root, code, &mut report);
    report.enforce_bounds();
    report
}

fn collect_exn_frames(frame: &exn::Frame, default_code: ErrorCode, report: &mut ErrorReport) {
    let loc = frame.location();
    let location = Some(format!("{}:{}", loc.file(), loc.line()));
    report.push_cause(default_code, frame.error().to_string(), location);
    if report.truncated {
        return;
    }
    for child in frame.children() {
        collect_exn_frames(child, default_code, report);
        if report.truncated {
            break;
        }
    }
}

/// Structured vector/kernel/codec error carrying a typed `ErrorCode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorError {
    pub code: ErrorCode,
    pub message: String,
}

impl VectorError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TypeMismatch, message)
    }

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overflow, message)
    }

    pub fn division_by_zero(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DivisionByZero, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }
}

impl From<IrError> for VectorError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for VectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for VectorError {}
