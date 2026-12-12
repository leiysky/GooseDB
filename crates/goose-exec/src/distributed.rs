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
use goose_ir::ErrorCode;
use goose_ir::ErrorContext;
use goose_ir::ErrorReport;
use goose_ir::IrError;
use goose_vector::IoError;
use goose_vector::VectorError;
use goose_vector::report_from_exn_frame;

use crate::error::ExecError;

pub mod cluster;
#[cfg(test)]
mod fault_matrix;
pub mod protocol;
mod result_stream;
mod retained;
pub(crate) mod slots;
pub use slots::SlotAction;
pub use slots::worker_capacity;
mod stage_sessions;
pub mod transport;

pub use cluster::Coordinator;
pub use cluster::WorkerNode;

mod inbox;
mod packed;
pub(crate) mod shuffle;

/// Typed error for distributed stage execution and wire RPCs, carrying an optional
/// bounded `ErrorReport` so `exn` cause chains and execution origin survive wire/thread boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistributedError {
    pub code: ErrorCode,
    pub message: String,
    pub report: Option<Box<ErrorReport>>,
}

impl DistributedError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            report: None,
        }
    }

    pub fn with_report(mut self, mut report: ErrorReport) -> Self {
        report.enforce_bounds();
        self.report = Some(Box::new(report));
        self
    }

    pub fn with_context(mut self, context: ErrorContext) -> Self {
        let report = self
            .report
            .get_or_insert_with(|| Box::new(ErrorReport::new(self.code, self.message.clone())));
        report.context.merge_missing(&context);
        self
    }

    pub fn error_report(&self) -> ErrorReport {
        self.report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ErrorReport::new(self.code, self.message.clone()))
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn memory_limit(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MemoryLimitExceeded, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn from_exec(err: Exn<ExecError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = err
            .report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| report_from_exn_frame(code, message.clone(), err.frame()));
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_exec_value(err: &ExecError) -> Self {
        let mut out = Self::new(err.code, err.message.clone());
        out.report = err.report.clone();
        out
    }

    pub fn from_exec_exn(err: &Exn<ExecError>) -> Self {
        let report =
            err.report.as_deref().cloned().unwrap_or_else(|| {
                report_from_exn_frame(err.code, err.message.clone(), err.frame())
            });
        Self::new(err.code, err.message.clone()).with_report(report)
    }

    pub fn from_io_value(err: &IoError) -> Self {
        Self::new(err.code, err.message.clone())
    }

    pub fn from_io_exn(err: &Exn<IoError>) -> Self {
        let report = report_from_exn_frame(err.code, err.message.clone(), err.frame());
        Self::new(err.code, err.message.clone()).with_report(report)
    }

    pub fn from_vector_value(err: &VectorError) -> Self {
        Self::new(err.code, err.message.clone())
    }

    pub fn from_vector_exn(err: &Exn<VectorError>) -> Self {
        let report = report_from_exn_frame(err.code, err.message.clone(), err.frame());
        Self::new(err.code, err.message.clone()).with_report(report)
    }
}

impl From<IrError> for DistributedError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for DistributedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DistributedError {}

#[cfg(test)]
mod tests {
    use exn::Exn;
    use goose_vector::IoError;

    use super::protocol::WireMessage;
    use super::*;

    #[test]
    fn corrupt_parquet_eof_is_data_corruption_not_transport() {
        let io_err = Exn::new(IoError::data_corruption(
            "Parquet error: EOF: Unexpected EOF while reading page",
        ));
        let err = DistributedError::from_io(io_err);
        assert_eq!(err.code, ErrorCode::DataCorruption);
        let wire = WireMessage::error(err.code, err.message.clone());
        let decoded = WireMessage::decode(&wire.encode()).unwrap();
        match decoded {
            WireMessage::Error { code, message, .. } => {
                assert_eq!(code, ErrorCode::DataCorruption);
                assert_eq!(message, err.message);
            }
            other => panic!("unexpected decoded message: {other:?}"),
        }
    }

    #[test]
    fn wire_error_preserves_exn_report_and_decodes_legacy_frames() {
        use goose_ir::ErrorContext;

        let root = Exn::new(IoError::data_corruption("truncated parquet page"));
        let wrapped = root.raise(IoError::data_corruption("scan morsel failed"));
        let err = (*DistributedError::from_io(wrapped))
            .clone()
            .with_context(ErrorContext {
                query_id: Some("q-99".into()),
                stage_id: Some(2),
                attempt: Some(1),
                worker_id: Some("10.0.0.9:9001".into()),
                operator: Some("ParquetScan".into()),
            });
        let wire = WireMessage::from_distributed(err);
        let decoded = WireMessage::decode(&wire.encode()).unwrap();
        match decoded {
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                assert_eq!(code, ErrorCode::DataCorruption);
                assert_eq!(message, "scan morsel failed");
                let report = report.expect("structured error report preserved across wire");
                assert_eq!(report.code, ErrorCode::DataCorruption);
                assert_eq!(report.context.query_id.as_deref(), Some("q-99"));
                assert_eq!(report.context.stage_id, Some(2));
                assert_eq!(report.context.attempt, Some(1));
                assert_eq!(report.context.worker_id.as_deref(), Some("10.0.0.9:9001"));
                assert!(
                    report.causes.len() >= 2,
                    "expected exn cause chain frames, got {:?}",
                    report.causes
                );
                assert!(
                    report
                        .causes
                        .iter()
                        .any(|f| f.message.contains("truncated parquet page")),
                    "root cause must survive wire roundtrip: {:?}",
                    report.causes
                );
            }
            other => panic!("unexpected decoded message: {other:?}"),
        }

        // Legacy Error frame (without trailing report block) still decodes cleanly.
        let legacy = WireMessage::error(ErrorCode::Transport, "legacy peer error");
        let legacy_bytes = legacy.encode();
        match WireMessage::decode(&legacy_bytes).unwrap() {
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                assert_eq!(code, ErrorCode::Transport);
                assert_eq!(message, "legacy peer error");
                assert!(report.is_none());
            }
            other => panic!("unexpected decoded legacy message: {other:?}"),
        }
    }
}
