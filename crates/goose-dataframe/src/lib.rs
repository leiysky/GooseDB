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

//! Embedded databases and concurrent SQL sessions with pull-based Arrow results.

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod allocator;
pub mod context;
mod database;
#[doc(hidden)]
mod stream;
#[doc(hidden)]
pub use database::CatalogMetadata;
pub use database::Database;
pub use database::DatabaseOptions;
pub use database::ExecutionProgressSnapshot;
pub use database::QueryStream;
pub use database::Session;
pub use database::SessionOptions;
pub mod error;
pub mod ffi;

pub use context::RuntimeContext;
pub use context::SampleLoadTable;
pub use context::SessionContext;
pub use context::SqlOutput;
pub use context::format_ir_data_type;
pub use error::DataFrameError;
pub use ffi::GooseDatabase;
pub use ffi::GooseDbOptions;
pub use ffi::GooseProgress;
pub use ffi::GooseSession;
pub use ffi::GooseSessionOptions;
pub use ffi::goose_db_close;
pub use ffi::goose_db_open;
pub use ffi::goose_session_apply_workspace;
pub use ffi::goose_session_cancel;
pub use ffi::goose_session_close;
pub use ffi::goose_session_import_arrow_stream;
pub use ffi::goose_session_last_error;
pub use ffi::goose_session_last_error_json;
pub use ffi::goose_session_open;
pub use ffi::goose_session_progress;
pub use ffi::goose_session_query_arrow_stream;
pub use ffi::goose_version;
pub use goose_exec::ExecutionConfig;
pub use goose_io::ArrowArray;
pub use goose_io::ArrowArrayStream;
pub use goose_io::ArrowSchema;
pub use goose_io::HttpUrlPolicy;
pub use goose_io::LocalPathPolicy;
pub use goose_io::LocationPolicy;
pub use goose_io::SinkCommitSummary;
pub use goose_io::credentials::StorageCredentials;
pub use goose_ir::DataType;
pub use goose_ir::Field;
pub use goose_ir::ParquetEncoderProfile;
pub use goose_ir::ScalarValue;
pub use goose_ir::Schema;
pub use goose_ir::SinkFormat;
pub use goose_ir::SinkOptions;
pub use goose_ir::SinkWriteMode;
pub use goose_ir::VariantValue;
pub use goose_vector::RowVector;
pub use goose_vector::Vector;

#[cfg(test)]
extern crate self as goose_dataframe;
#[cfg(test)]
#[path = "../../goose-test-utils/src/sql_fixture.rs"]
pub mod sql_fixture;
#[cfg(test)]
mod tests;
