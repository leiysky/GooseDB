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

//! C11 database and session handles. All exported operations contain Rust unwinds.
//!
//! This module owns the unmangled `goose_*` functions declared in `include/goose.h`.
//! The release check verifies their names and links both library forms to a C11 caller.
use std::cell::RefCell;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::ptr;
use std::sync::Arc;

use goose_io::arrow_ffi::catch_ffi_panic;
use parking_lot::Mutex;

use crate::ArrowArray;
use crate::ArrowArrayStream;
use crate::ArrowSchema;
use crate::DataFrameError;
use crate::Database;
use crate::DatabaseOptions;
use crate::Session;
use crate::SessionOptions;

pub struct GooseDatabase(Arc<Database>);
pub struct GooseSession {
    session: Session,
    error: Mutex<Option<CString>>,
    error_json: Mutex<Option<CString>>,
}

#[repr(C)]
pub struct GooseDbOptions {
    pub struct_size: usize,
    pub memory_limit_bytes: u64,
    pub num_threads: usize,
    pub scratch_dir: *const c_char,
    pub workspace_dsl: *const c_char,
    pub allow_local_paths: c_int,
}
#[repr(C)]
pub struct GooseSessionOptions {
    pub struct_size: usize,
    pub memory_limit_bytes: u64,
    pub num_threads: usize,
    pub read_only: c_int,
    pub tenant_id: *const c_char,
    pub tenant_weight: u32,
}
#[repr(C)]
pub struct GooseProgress {
    pub struct_size: u32,
    pub phase: u32,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    pub bytes_scanned: u64,
    pub spilled_bytes: u64,
    pub remaining_table_bytes: u64,
}

thread_local! {
    static ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
    static ERROR_JSON: RefCell<Option<CString>> = const { RefCell::new(None) };
}
fn diagnostic(s: &str) -> CString {
    CString::new(s.replace('\0', " ")).expect("NUL bytes replaced")
}
fn thread_error(value: Option<CString>) -> *const c_char {
    ERROR
        .try_with(|cell| {
            let mut slot = cell.borrow_mut();
            *slot = value;
            slot.as_ref().map_or(ptr::null(), |v| v.as_ptr())
        })
        .unwrap_or(ptr::null())
}
fn thread_error_json(value: Option<CString>) -> *const c_char {
    ERROR_JSON
        .try_with(|cell| {
            let mut slot = cell.borrow_mut();
            *slot = value;
            slot.as_ref().map_or(ptr::null(), |v| v.as_ptr())
        })
        .unwrap_or(ptr::null())
}
fn memory_limit(value: u64) -> exn::Result<Option<usize>, DataFrameError> {
    if value == 0 {
        return Ok(None);
    }
    Ok(Some(usize::try_from(value).map_err(|_| {
        DataFrameError::invalid_sql("Memory limit exceeds address space")
    })?))
}
/// # Safety
/// A non-null pointer must reference a valid NUL-terminated string for this call.
unsafe fn optional_text(pointer: *const c_char) -> exn::Result<Option<String>, DataFrameError> {
    if pointer.is_null() {
        return Ok(None);
    }
    // SAFETY: Guaranteed by caller for the duration of this conversion.
    let text = unsafe { CStr::from_ptr(pointer) }
        .to_str()
        .map_err(|_| DataFrameError::invalid_sql("Expected a UTF-8 string"))?;
    Ok(Some(text.to_owned()))
}
/// # Safety
/// A non-null options pointer must provide an initialized size_t followed by
/// at least that many initialized bytes of the corresponding C options layout.
unsafe fn options<'a, T>(pointer: *const T) -> exn::Result<Option<&'a T>, DataFrameError> {
    if pointer.is_null() {
        return Ok(None);
    }
    // SAFETY: Both C option layouts begin with an initialized size_t.
    if unsafe { pointer.cast::<usize>().read() } < std::mem::size_of::<T>() {
        exn::bail!(DataFrameError::invalid_sql(
            "Options struct_size is too small"
        ));
    }
    // SAFETY: The validated size covers T, and the caller supplies the matching layout.
    Ok(Some(unsafe { &*pointer }))
}
/// # Safety
/// out_error must be NULL or a writable pointer slot valid throughout the call.
unsafe fn open_handle<T>(
    out_error: *mut *const c_char,
    open: impl FnOnce() -> exn::Result<T, DataFrameError>,
) -> *mut T {
    let result = catch_ffi_panic(
        || open().map_err(|e| diagnostic(&e.to_string())),
        |e| Err(diagnostic(e)),
    );
    let (handle, message) = match result {
        Ok(handle) => (Box::into_raw(Box::new(handle)), None),
        Err(e) => (ptr::null_mut(), Some(e)),
    };
    let text = catch_ffi_panic(
        || thread_error(message),
        |_| c"Error reporting unavailable".as_ptr(),
    );
    if !out_error.is_null() {
        // SAFETY: The caller has supplied a writable output slot.
        unsafe { out_error.write(text) };
    }
    handle
}
fn run(
    handle: Option<&GooseSession>,
    op: impl FnOnce(&Session) -> exn::Result<(), DataFrameError>,
) -> c_int {
    let Some(handle) = handle else {
        return -1;
    };
    let error = catch_ffi_panic(
        || {
            op(&handle.session).err().map(|e| {
                let text = diagnostic(&e.to_string());
                let report = e.error_report();
                let json = diagnostic(&report.to_json_with_redactor(goose_io::redact_uri_in_text));
                (text, json)
            })
        },
        |e| {
            let text = diagnostic(e);
            let report = goose_ir::ErrorReport::new(goose_ir::ErrorCode::Internal, e);
            let json = diagnostic(&report.to_json_with_redactor(goose_io::redact_uri_in_text));
            Some((text, json))
        },
    );
    let status = if error.is_some() { -1 } else { 0 };
    let (text, json) = match error {
        Some((t, j)) => (Some(t), Some(j)),
        None => (None, None),
    };
    *handle.error.lock() = text;
    *handle.error_json.lock() = json;
    status
}

#[unsafe(no_mangle)]
pub extern "C" fn goose_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

/// # Safety
/// Strings, options, and the optional error output must satisfy the layout in goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_db_open(
    uri_or_path: *const c_char,
    opts: *const GooseDbOptions,
    out_error: *mut *const c_char,
) -> *mut GooseDatabase {
    // SAFETY: The caller provides live inputs and a writable optional error slot.
    unsafe {
        open_handle(out_error, || {
            let mut config = DatabaseOptions::default();
            if let Some(opts) = options(opts)? {
                config.memory_limit_bytes = memory_limit(opts.memory_limit_bytes)?;
                config.num_threads = (opts.num_threads != 0).then_some(opts.num_threads);
                config.scratch_dir = optional_text(opts.scratch_dir)?.map(Into::into);
                config.workspace_dsl = optional_text(opts.workspace_dsl)?;
                config.allow_local_paths = opts.allow_local_paths != 0;
            }
            let uri = optional_text(uri_or_path)?.unwrap_or_default();
            Ok(GooseDatabase(Database::open(&uri, config)?))
        })
    }
}

/// # Safety
/// db must be null or an open handle being closed exactly once, outside concurrent calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_db_close(db: *mut GooseDatabase) {
    if !db.is_null() {
        catch_ffi_panic(
            || {
                // SAFETY: The caller transfers this open box back to the library.
                drop(unsafe { Box::from_raw(db) });
            },
            |_| (),
        );
    }
}

/// # Safety
/// db must be null or a live handle. Options and output must satisfy goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_open(
    db: *mut GooseDatabase,
    opts: *const GooseSessionOptions,
    out_error: *mut *const c_char,
) -> *mut GooseSession {
    // SAFETY: The caller provides live inputs and an optional writable error slot.
    unsafe {
        open_handle(out_error, || {
            let db = match db.as_ref() {
                Some(db) => db.0.clone(),
                None => Database::open(":memory:", Default::default())?,
            };
            let mut config = SessionOptions::default();
            if let Some(opts) = options(opts)? {
                config.memory_limit_bytes = memory_limit(opts.memory_limit_bytes)?;
                config.num_threads = (opts.num_threads != 0).then_some(opts.num_threads);
                config.read_only = opts.read_only != 0;
                config.tenant_id = optional_text(opts.tenant_id)?;
                config.tenant_weight = (opts.tenant_weight != 0).then_some(opts.tenant_weight);
            }
            Ok(GooseSession {
                session: db.session(config)?,
                error: Mutex::default(),
                error_json: Mutex::default(),
            })
        })
    }
}

/// # Safety
/// session must be null or an owned handle being closed once, outside concurrent calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_close(session: *mut GooseSession) {
    if !session.is_null() {
        catch_ffi_panic(
            || {
                // SAFETY: The caller transfers ownership of the boxed handle.
                drop(unsafe { Box::from_raw(session) });
            },
            |_| (),
        );
    }
}

/// # Safety
/// session must be null or valid. dsl must be null or a NUL-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_apply_workspace(
    session: *mut GooseSession,
    dsl: *const c_char,
) -> c_int {
    // SAFETY: The caller provides a valid session and a borrowed string or null.
    unsafe {
        run(session.as_ref(), |s| {
            s.apply_workspace_dsl(
                &optional_text(dsl)?
                    .ok_or_else(|| DataFrameError::invalid_sql("Missing workspace DSL"))?,
            )
        })
    }
}

/// # Safety
/// The caller transfers an initialized Arrow C Stream and borrows a valid handle and name.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_import_arrow_stream(
    session: *mut GooseSession,
    table_name: *const c_char,
    stream: *mut ArrowArrayStream,
) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: A non-null stream points to a valid, owned Arrow stream descriptor.
            let input = unsafe { stream.as_mut() }.map(std::mem::take);
            // SAFETY: The name and session are valid for the call; stream ownership was
            // transferred.
            unsafe {
                run(session.as_ref(), |s| {
                    let input =
                        input.ok_or_else(|| DataFrameError::invalid_sql("Missing Arrow stream"))?;
                    let name = optional_text(table_name)?
                        .ok_or_else(|| DataFrameError::invalid_sql("Missing table name"))?;
                    s.import_arrow_stream(&name, input)
                })
            }
        },
        |_| -1,
    )
}

/// # Safety
/// All non-null pointers must conform to goose.h and the Arrow C Data Interface.
/// The caller owns the parameter descriptors. out_stream is a writable output slot.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_query_arrow_stream(
    session: *mut GooseSession,
    sql: *const c_char,
    params_schema: *const ArrowSchema,
    params_row: *const ArrowArray,
    out_stream: *mut ArrowArrayStream,
) -> c_int {
    if !out_stream.is_null() {
        // SAFETY: The output slot may be uninitialized, so write without dropping its contents.
        unsafe { out_stream.write(ArrowArrayStream::empty()) };
    }
    // SAFETY: Optional descriptors are borrowed, with live Arrow buffers for this call only.
    unsafe {
        run(session.as_ref(), |s| {
            if out_stream.is_null() {
                exn::bail!(DataFrameError::invalid_sql("Missing Arrow output slot"));
            }
            let sql =
                optional_text(sql)?.ok_or_else(|| DataFrameError::invalid_sql("Missing SQL"))?;
            let (batch, tables) = match (params_schema.as_ref(), params_row.as_ref()) {
                (None, None) => (None, Vec::new()),
                (Some(schema), Some(row)) if row.length == 1 => {
                    let mut budget = None;
                    let (batch, tables) =
                        goose_io::arrow_ffi::import_query_arguments(schema, row, |batch| {
                            budget.get_or_insert_with(|| s.query_binding_budget())(batch)
                        })
                        .map_err(DataFrameError::from_io)?;
                    (Some(batch), tables)
                }
                _ => exn::bail!(DataFrameError::invalid_sql(
                    "Parameters require a schema and a one-row Arrow struct"
                )),
            };
            let values = batch.as_ref().map(|b| b.get_row(0)).unwrap_or_default();
            let params = batch
                .iter()
                .flat_map(|b| &b.schema.fields)
                .map(|f| f.name.as_str())
                .zip(values)
                .collect::<Vec<_>>();
            let stream = s
                .query_with_tables(&sql, &params, tables)?
                .into_arrow_c_stream()?;
            out_stream.write(stream);
            Ok(())
        })
    }
}

/// # Safety
/// session must be null or a live handle. May run concurrently with query execution.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_cancel(session: *mut GooseSession) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: The caller retains the session during this call.
            let Some(handle) = (unsafe { session.as_ref() }) else {
                return -1;
            };
            handle.session.cancel();
            0
        },
        |_| -1,
    )
}

/// # Safety
/// session must be null or live. out must point to an initialized GooseProgress
/// with struct_size set to sizeof(GooseProgress) or larger.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_progress(
    session: *const GooseSession,
    out: *mut GooseProgress,
) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: Non-null pointers obey the size and lifetime contract above.
            unsafe {
                let Some(s) = session.as_ref() else {
                    return -1;
                };
                if out.is_null()
                    || (out.cast::<u32>().read() as usize) < std::mem::size_of::<GooseProgress>()
                {
                    return -1;
                }
                // Atomic loads only: a statement running on another thread holds the
                // session context and may hold the database catalog.
                let p = s.session.progress_counters();
                out.write(GooseProgress {
                    struct_size: std::mem::size_of::<GooseProgress>() as u32,
                    phase: u32::from(p.phase),
                    current_stage: p.current_stage,
                    total_stages: p.total_stages,
                    splits_done: p.splits_done,
                    splits_total: p.splits_total,
                    rows_scanned: p.rows_scanned,
                    bytes_scanned: p.bytes_scanned,
                    spilled_bytes: p.spilled_bytes,
                    remaining_table_bytes: s
                        .session
                        .remaining_table_bytes()
                        .map_or(u64::MAX, |v| v as u64),
                });
            }
            0
        },
        |_| -1,
    )
}

/// # Safety
/// session must be null or a live handle. The returned text is thread-local.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_last_error(session: *const GooseSession) -> *const c_char {
    catch_ffi_panic(
        || {
            // SAFETY: The caller retains the session while obtaining the error snapshot.
            let Some(s) = (unsafe { session.as_ref() }) else {
                return ptr::null();
            };
            thread_error(s.error.lock().clone())
        },
        |_| ptr::null(),
    )
}

/// # Safety
/// session must be null or a live handle. The returned JSON string is thread-local.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_last_error_json(
    session: *const GooseSession,
) -> *const c_char {
    catch_ffi_panic(
        || {
            // SAFETY: The caller retains the session while obtaining the error snapshot.
            let Some(s) = (unsafe { session.as_ref() }) else {
                return ptr::null();
            };
            thread_error_json(s.error_json.lock().clone())
        },
        |_| ptr::null(),
    )
}

#[cfg(test)]
mod tests;
