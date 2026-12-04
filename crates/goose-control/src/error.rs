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

use exn::Exn;
use goose_dataframe::DataFrameError;
use goose_exec::DistributedError;
use goose_exec::ExecError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_ir::IrError;
use goose_sql::SqlError;
use goose_vector::VectorError;

/// Byte ranges in the submitted SQL. Send positions so the terminal can draw
/// its own source excerpt without retaining that excerpt in job history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SqlLocation {
    pub primary: std::ops::Range<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related: Option<std::ops::Range<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub types: Option<[String; 2]>,
}

impl SqlLocation {
    pub fn from_sql(err: &SqlError) -> Option<Self> {
        let range = |s: goose_ir::SourceSpan| s.start..s.end;
        Some(Self {
            primary: range(err.span?),
            related: err.related_span.map(range),
            types: err
                .conflicting_types
                .as_ref()
                .map(|t| [t[0].to_string(), t[1].to_string()]),
        })
    }

    pub(crate) fn remap(
        &mut self,
        mut map: impl FnMut(goose_ir::SourceSpan) -> goose_ir::SourceSpan,
    ) {
        for range in std::iter::once(&mut self.primary).chain(&mut self.related) {
            let span = map(goose_ir::SourceSpan {
                start: range.start,
                end: range.end,
            });
            *range = span.start..span.end;
        }
    }
}

/// Structured control-plane error carrying a typed `ErrorCode` across SQL, catalog,
/// execution, jobs, and HTTP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlError {
    pub(crate) sql_location: Option<Box<SqlLocation>>,
    pub code: ErrorCode,
    pub message: String,
}

impl ControlError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            sql_location: None,
            code,
            message: message.into(),
        }
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn ambiguous_column(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AmbiguousColumn, message)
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

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AccessDenied, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AuthRequired, message)
    }

    pub fn cas_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::CasConflict, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub fn memory_limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MemoryLimitExceeded, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn expired(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Expired, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn from_sql(err: Exn<SqlError>) -> Exn<Self> {
        let code = err.code;
        let message = err.to_string();
        err.raise(Self::new(code, message))
    }

    pub(crate) fn from_statement(err: Exn<SqlError>) -> Exn<Self> {
        let mut error = Self::new(err.code, err.to_string());
        error.sql_location = SqlLocation::from_sql(&err).map(Box::new);
        err.raise(error)
    }

    pub(crate) fn in_script(
        err: Exn<Self>,
        bound: &goose_sql::BoundSql<'_>,
        offset: usize,
    ) -> Exn<Self> {
        if err.sql_location.is_none() {
            return err;
        }
        let mut mapped = (*err).clone();
        if let Some(location) = &mut mapped.sql_location {
            location.remap(|s| bound.original_span(s.offset(offset)));
        }
        err.raise(mapped)
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_exec(err: Exn<ExecError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_distributed(err: Exn<DistributedError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_dataframe(err: Exn<DataFrameError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }
}

impl From<IrError> for ControlError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for ControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ControlError {}
