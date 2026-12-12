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
mod tests {

    #[test]
    fn arrow_stream_slots_have_defined_ownership_after_validation_errors() {
        let mut input = goose_io::export_arrow_stream(goose_ir::Schema::empty(), vec![]);
        // SAFETY: The stream is valid, and the null handle is handled by the API.
        assert_ne!(
            unsafe {
                goose_session_import_arrow_stream(ptr::null_mut(), c"table".as_ptr(), &mut input)
            },
            0
        );
        assert!(input.is_released());

        let mut output = std::mem::MaybeUninit::uninit();
        // SAFETY: The output points to a writable slot, and the null handle is handled by the API.
        assert_ne!(
            unsafe {
                goose_session_query_arrow_stream(
                    ptr::null_mut(),
                    c"SELECT 1".as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    output.as_mut_ptr(),
                )
            },
            0
        );
        // SAFETY: The API initializes the slot before returning an error.
        assert!(unsafe { output.assume_init() }.is_released());
    }

    use super::*;

    #[test]
    fn c_query_exports_empty_dynamic_pivot() {
        // SAFETY: Null options select the default in-memory session.
        let handle = unsafe { goose_session_open(ptr::null_mut(), ptr::null(), ptr::null_mut()) };
        assert!(!handle.is_null());
        // SAFETY: The sandbox and all streams are live and each query writes into
        // an empty stream slot. Import consumes and releases its stream.
        unsafe {
            let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
                "n",
                goose_ir::DataType::Int64,
                false,
            )]);
            let mut input = goose_io::export_arrow_stream(schema, Vec::new());
            assert_eq!(
                goose_session_import_arrow_stream(handle, c"records".as_ptr(), &mut input),
                0
            );
            for (sql, fields) in [
                (c"PIVOT records ON n USING COUNT(*)", 0),
                (c"SELECT * FROM records PIVOT(COUNT(*) FOR n IN (ANY))", 0),
            ] {
                let mut output = ArrowArrayStream::empty();
                let provided = goose_session_query_arrow_stream(
                    handle,
                    sql.as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    &mut output,
                );
                if provided != 0 {
                    let err = CStr::from_ptr(goose_session_last_error(handle));
                    panic!("{sql:?}: {err:?}");
                }
                let (schema, batches) = goose_io::import_arrow_stream(&mut output).unwrap();
                assert_eq!(schema.len(), fields);
                assert!(batches.iter().all(|batch| batch.num_rows == 0));
            }
            goose_session_close(handle);
        }
    }

    #[test]
    fn c_query_reports_a_panicking_table_source() {
        struct PanickingSource;

        impl goose_io::TableSource for PanickingSource {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                "panicking"
            }
            fn schema(&self) -> &goose_ir::Schema {
                panic!("schema discovery panic")
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                None
            }
            fn plan_morsels(
                &self,
                _: Option<&[usize]>,
                _: &[goose_ir::Expr],
                _: usize,
            ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError>
            {
                unreachable!()
            }
            fn read_morsel(
                &self,
                _: &goose_io::IoMorsel,
                _: usize,
            ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
                unreachable!()
            }
        }

        let mut ctx = crate::SessionContext::new();
        ctx.register_table("panicking", Arc::new(PanickingSource));
        let mut db = GooseDatabase(Database::from_context(ctx));
        let mut output = ArrowArrayStream::empty();
        // SAFETY: The handle is live and output is writable throughout the calls.
        unsafe {
            let handle = goose_session_open(&mut db, ptr::null(), ptr::null_mut());
            assert_eq!(
                goose_session_query_arrow_stream(
                    handle,
                    c"SELECT * FROM panicking".as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    &mut output
                ),
                -1
            );
            assert!(
                CStr::from_ptr(goose_session_last_error(handle))
                    .to_str()
                    .unwrap()
                    .contains("schema discovery panic")
            );
            assert!(output.is_released());
            assert_eq!((*handle).session.progress().phase, "failed");
            assert_eq!(
                goose_session_query_arrow_stream(
                    handle,
                    c"SELECT 1".as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    &mut output
                ),
                0
            );
            drop(output);
            goose_session_close(handle);
        }
    }

    #[test]
    fn progress_never_waits_for_a_statement_that_holds_the_catalog() {
        use std::sync::mpsc;
        use std::time::Duration;

        use goose_io::IoMorsel;
        use goose_io::MemoryTableSource;
        use goose_io::ScanPlanStats;
        use goose_io::TableSource;
        use goose_ir::DataType;
        use goose_ir::Expr;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::Vector;

        /// Parks the first morsel read until the test releases it.
        struct GatedSource {
            inner: MemoryTableSource,
            entered: Mutex<Option<mpsc::Sender<()>>>,
            release: Mutex<mpsc::Receiver<()>>,
        }
        impl TableSource for GatedSource {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            fn name(&self) -> &str {
                self.inner.name()
            }
            fn schema(&self) -> &Schema {
                self.inner.schema()
            }
            fn estimated_size_bytes(&self) -> Option<u64> {
                self.inner.estimated_size_bytes()
            }
            fn plan_morsels(
                &self,
                projection: Option<&[usize]>,
                filters: &[Expr],
                morsel_size: usize,
            ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
                self.inner.plan_morsels(projection, filters, morsel_size)
            }
            fn read_morsel(
                &self,
                morsel: &IoMorsel,
                batch_size: usize,
            ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
                if let Some(entered) = self.entered.lock().take() {
                    entered.send(()).unwrap();
                    self.release
                        .lock()
                        .recv_timeout(Duration::from_secs(60))
                        .unwrap();
                }
                self.inner.read_morsel(morsel, batch_size)
            }
        }

        const PROBES: usize = 2_000;
        let limit: u64 = 64 << 20;
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        let values = (0..128).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let mut ctx = crate::SessionContext::new();
        ctx.register_table(
            "gated",
            Arc::new(GatedSource {
                inner: MemoryTableSource::new("gated", schema, vec![batch]),
                entered: Mutex::new(Some(entered_tx)),
                release: Mutex::new(release_rx),
            }),
        );
        let mut db = GooseDatabase(Database::from_context(ctx));
        let opts = GooseSessionOptions {
            struct_size: std::mem::size_of::<GooseSessionOptions>(),
            memory_limit_bytes: limit,
            num_threads: 1,
            read_only: 0,
            tenant_id: ptr::null(),
            tenant_weight: 0,
        };
        let read = |handle: *const GooseSession| {
            let mut out = GooseProgress {
                struct_size: std::mem::size_of::<GooseProgress>() as u32,
                phase: u32::MAX,
                current_stage: 0,
                total_stages: 0,
                splits_done: 0,
                splits_total: 0,
                rows_scanned: 0,
                bytes_scanned: 0,
                spilled_bytes: 0,
                remaining_table_bytes: 0,
            };
            // SAFETY: The handle is live, and out is an initialized, writable GooseProgress.
            assert_eq!(unsafe { goose_session_progress(handle, &mut out) }, 0);
            out
        };
        // SAFETY: The database and options outlive the call.
        let handle = unsafe { goose_session_open(&mut db, &opts, ptr::null_mut()) };
        assert!(!handle.is_null());
        let before = read(handle);
        assert_eq!((before.phase, before.remaining_table_bytes), (0, limit));

        // Raw handles are not Send; each thread rebuilds the pointer from its address.
        let address = handle as usize;
        let (status, probes) = std::thread::scope(|scope| {
            let statement = scope.spawn(move || {
                let mut output = ArrowArrayStream::empty();
                // SAFETY: The handle stays live until the scope ends, and output is writable.
                let status = unsafe {
                    goose_session_query_arrow_stream(
                        address as *mut GooseSession,
                        c"CREATE TEMP TABLE copied AS SELECT n FROM gated".as_ptr(),
                        ptr::null(),
                        ptr::null(),
                        &mut output,
                    )
                };
                drop(output);
                status
            });
            entered_rx.recv_timeout(Duration::from_secs(60)).unwrap();
            let (probe_tx, probe_rx) = mpsc::channel();
            scope.spawn(move || {
                let handle = address as *const GooseSession;
                // SAFETY: The handle stays live until the scope ends.
                let session = unsafe { &(*handle).session };
                let busy = session.statement_holds_catalog();
                let mut seen = Vec::with_capacity(PROBES);
                for _ in 0..PROBES {
                    let p = read(handle);
                    seen.push((p.phase, p.current_stage, p.remaining_table_bytes));
                    assert_eq!(session.progress().phase, "running");
                }
                let busy = busy && session.statement_holds_catalog();
                probe_tx.send((busy, seen)).unwrap();
            });
            // A reader that waits for the statement cannot finish before the release below.
            let probes = probe_rx.recv_timeout(Duration::from_secs(30));
            release_tx.send(()).unwrap();
            (statement.join().unwrap(), probes)
        });
        let (busy, seen) = probes.expect("progress readers waited for the running statement");
        assert_eq!(status, 0);
        assert!(
            busy,
            "the statement released its locks before the probes ran"
        );
        assert_eq!(seen.len(), PROBES);
        assert!(
            seen.iter()
                .all(|&(phase, stage, remaining)| phase == 2 && stage >= 1 && remaining == limit),
            "{:?}",
            &seen[..4]
        );

        let after = read(handle);
        assert_eq!(after.phase, 3);
        assert!(after.remaining_table_bytes < limit);
        // SAFETY: No other call uses the handle.
        unsafe { goose_session_close(handle) };
    }

    #[test]
    fn imported_stream_stops_at_the_first_over_budget_batch() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use goose_ir::DataType;
        use goose_ir::Field;
        use goose_ir::ScalarValue;
        use goose_ir::Schema;
        use goose_vector::RowVector;
        use goose_vector::Vector;
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        let values = (0..128).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &values).unwrap(),
            )],
        )
        .unwrap();
        let read = Arc::new(AtomicUsize::new(0));
        let counter = read.clone();
        let batches = (0..8).map(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
            Ok(batch.clone())
        });
        let mut stream = goose_io::arrow_ffi::export_arrow_stream_from_iter(schema, batches);
        let opts = GooseDbOptions {
            struct_size: std::mem::size_of::<GooseDbOptions>(),
            memory_limit_bytes: 64,
            num_threads: 1,
            scratch_dir: ptr::null(),
            workspace_dsl: ptr::null(),
            allow_local_paths: 0,
        };
        // SAFETY: All borrowed options and string literals remain live through the calls.
        // The import consumes the exported stream even when it rejects the first batch.
        unsafe {
            let db = goose_db_open(ptr::null(), &opts, ptr::null_mut());
            let session = goose_session_open(db, ptr::null(), ptr::null_mut());
            assert!(!session.is_null());
            assert_eq!(
                goose_session_import_arrow_stream(session, c"data".as_ptr(), &mut stream),
                -1
            );
            assert!(stream.is_released());
            assert_eq!(read.load(Ordering::Relaxed), 1);
            assert!(
                CStr::from_ptr(goose_session_last_error(session))
                    .to_string_lossy()
                    .contains("memory_limit_bytes")
            );
            goose_session_close(session);
            goose_db_close(db);
        }
    }

    #[test]
    fn c_open_diagnostics_and_borrowed_parameter_validation() {
        let mut error = ptr::null();
        let short = std::mem::size_of::<usize>();
        // SAFETY: The short prefix advertises exactly its size. All remaining
        // arguments are either NULL, borrowed exports, or writable stack slots.
        unsafe {
            let invalid = goose_db_open(ptr::null(), (&raw const short).cast(), &mut error);
            assert!(invalid.is_null() && !error.is_null());
            let session = goose_session_open(ptr::null_mut(), ptr::null(), &mut error);
            assert!(!session.is_null() && error.is_null());
            let mut out = ArrowArrayStream::empty();
            let row = ArrowArray::empty();
            let schema = ArrowSchema::empty();
            assert_eq!(
                goose_session_query_arrow_stream(
                    session,
                    c"SELECT $n".as_ptr(),
                    &schema,
                    ptr::null(),
                    &mut out
                ),
                -1
            );
            assert!(out.is_released());
            assert_eq!(
                goose_session_query_arrow_stream(
                    session,
                    c"SELECT $n".as_ptr(),
                    &schema,
                    &row,
                    &mut out
                ),
                -1
            );
            assert!(out.is_released());
            goose_session_close(session);
        }
    }

    #[test]
    fn borrowed_parameters_require_named_scalar_fields_and_a_valid_struct_row() {
        let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            true,
        )]));
        let column = goose_vector::Vector::from_scalars(
            &goose_ir::DataType::Int64,
            &[goose_ir::ScalarValue::Int64(8)],
        )
        .unwrap();
        let batch = goose_vector::RowVector::new(schema, vec![Arc::new(column)]).unwrap();
        let (schema, mut row) = goose_io::arrow_ffi::export_arrow_batch(&batch).unwrap();
        let import = |row: &ArrowArray| {
            // SAFETY: The export owns its buffers for the duration of each borrowed import.
            unsafe { goose_io::arrow_ffi::import_arrow_parameter_row(&schema, row) }
        };
        assert!(import(&row).is_ok());
        row.null_count = -1;
        assert!(import(&row).is_err());
        row.null_count = 0;
        let null_bit = 0u8;
        let bitmap = [(&raw const null_bit).cast::<std::ffi::c_void>()];
        let saved = row.buffers;
        row.buffers = bitmap.as_ptr().cast_mut();
        assert!(import(&row).is_err());
        row.buffers = saved;
        // SAFETY: Both exports have one live child; restore their descriptors before release.
        unsafe {
            let field = *schema.children;
            let column = *row.children;
            let name = (*field).name;
            for empty in [ptr::null(), c"".as_ptr()] {
                (*field).name = empty;
                assert!(import(&row).is_err());
            }
            (*field).name = name;
            (*column).dictionary = column;
            assert!(import(&row).is_err());
            (*column).dictionary = ptr::null_mut();
            for count in [-2, 2] {
                (*column).null_count = count;
                assert!(import(&row).is_err());
            }
            (*column).null_count = 0;
        }
        assert!(import(&row).is_ok());
    }

    /// Runs one statement and returns its status with the thread-local diagnostic.
    ///
    /// # Safety
    /// session must be null or live, and sql must be null or NUL-terminated.
    unsafe fn query(
        session: *mut GooseSession,
        sql: *const c_char,
        out: *mut ArrowArrayStream,
    ) -> (c_int, Option<String>) {
        // SAFETY: Forwarded from the caller; parameters are absent.
        unsafe {
            let status =
                goose_session_query_arrow_stream(session, sql, ptr::null(), ptr::null(), out);
            let error = goose_session_last_error(session);
            let error =
                (!error.is_null()).then(|| CStr::from_ptr(error).to_string_lossy().into_owned());
            (status, error)
        }
    }

    #[test]
    fn every_entrypoint_rejects_hostile_handles_strings_and_sizes() {
        let invalid = c"SELECT \xff\xfe";
        let progress_size = std::mem::size_of::<GooseProgress>() as u32;
        let mut progress = GooseProgress {
            struct_size: progress_size,
            phase: u32::MAX,
            current_stage: 0,
            total_stages: 0,
            splits_done: 0,
            splits_total: 0,
            rows_scanned: 0,
            bytes_scanned: 0,
            spilled_bytes: 0,
            remaining_table_bytes: 0,
        };
        let session_options = |tenant_id: *const c_char, struct_size| GooseSessionOptions {
            struct_size,
            memory_limit_bytes: 0,
            num_threads: 0,
            read_only: 0,
            tenant_id,
            tenant_weight: 0,
        };
        // SAFETY: Every pointer is NULL, a C string literal, or a live local, and each
        // handle is closed exactly once after its last use.
        unsafe {
            assert_eq!(
                goose_session_apply_workspace(ptr::null_mut(), c"use x".as_ptr()),
                -1
            );
            assert_eq!(goose_session_cancel(ptr::null_mut()), -1);
            assert_eq!(goose_session_progress(ptr::null(), &mut progress), -1);
            assert!(goose_session_last_error(ptr::null()).is_null());
            goose_session_close(ptr::null_mut());
            goose_db_close(ptr::null_mut());

            let mut error = ptr::null();
            assert!(goose_db_open(invalid.as_ptr(), ptr::null(), &mut error).is_null());
            assert!(CStr::from_ptr(error).to_str().unwrap().contains("UTF-8"));
            let db_options = GooseDbOptions {
                struct_size: std::mem::size_of::<GooseDbOptions>(),
                memory_limit_bytes: 0,
                num_threads: 0,
                scratch_dir: ptr::null(),
                workspace_dsl: invalid.as_ptr(),
                allow_local_paths: 1,
            };
            assert!(goose_db_open(ptr::null(), &db_options, &mut error).is_null());
            assert!(!error.is_null());
            // A NULL error slot is optional.
            assert!(goose_db_open(ptr::null(), &db_options, ptr::null_mut()).is_null());

            let db = goose_db_open(c":memory:".as_ptr(), ptr::null(), &mut error);
            assert!(!db.is_null() && error.is_null());
            for options in [
                session_options(
                    c"tenant with spaces".as_ptr(),
                    std::mem::size_of::<GooseSessionOptions>(),
                ),
                session_options(invalid.as_ptr(), std::mem::size_of::<GooseSessionOptions>()),
                session_options(ptr::null(), std::mem::size_of::<usize>()),
            ] {
                assert!(goose_session_open(db, &options, &mut error).is_null());
                assert!(!error.is_null());
            }
            let session = goose_session_open(db, ptr::null(), &mut error);
            assert!(!session.is_null() && error.is_null());
            // Sessions retain the database after its handle closes.
            goose_db_close(db);

            for dsl in [
                ptr::null(),
                invalid.as_ptr(),
                c"mount {{{ \"unterminated".as_ptr(),
            ] {
                assert_eq!(goose_session_apply_workspace(session, dsl), -1);
                assert!(!goose_session_last_error(session).is_null());
            }
            assert_eq!(
                goose_session_apply_workspace(session, c"use sample.tpch".as_ptr()),
                0
            );
            assert!(goose_session_last_error(session).is_null());

            let mut out = ArrowArrayStream::empty();
            for sql in [
                ptr::null(),
                invalid.as_ptr(),
                c"SELECT FROM WHERE".as_ptr(),
                c"".as_ptr(),
            ] {
                let (status, error) = query(session, sql, &mut out);
                assert_eq!(status, -1);
                assert!(error.is_some_and(|e| !e.is_empty()));
                assert!(out.is_released());
            }
            let (status, error) = query(session, c"SELECT 1".as_ptr(), ptr::null_mut());
            assert_eq!(status, -1);
            assert!(error.unwrap().contains("output slot"));

            let (status, error) = query(
                session,
                c"SELECT count(*) AS n FROM nation".as_ptr(),
                &mut out,
            );
            assert_eq!((status, error), (0, None));
            let (_, batches) = goose_io::import_arrow_stream(&mut out).unwrap();
            assert_eq!(batches[0].get_row(0), [goose_ir::ScalarValue::Int64(25)]);

            let mut released = ArrowArrayStream::empty();
            for (name, stream) in [
                (c"t".as_ptr(), ptr::null_mut()),
                (c"t".as_ptr(), &raw mut released),
                (invalid.as_ptr(), &raw mut released),
                (ptr::null(), &raw mut released),
            ] {
                assert_eq!(goose_session_import_arrow_stream(session, name, stream), -1);
                assert!(!goose_session_last_error(session).is_null());
            }

            progress.struct_size = progress_size - 1;
            assert_eq!(goose_session_progress(session, &mut progress), -1);
            assert_eq!(goose_session_progress(session, ptr::null_mut()), -1);
            progress.struct_size = progress_size;
            assert_eq!(goose_session_progress(session, &mut progress), 0);
            assert_eq!(progress.phase, 3);
            assert_eq!(goose_session_cancel(session), 0);
            goose_session_close(session);
        }
    }

    #[test]
    fn concurrent_sessions_on_one_database_keep_their_own_tables_and_errors() {
        const SESSIONS: usize = 4;
        const ROUNDS: i64 = 8;
        // SAFETY: NULL options and error slot select the defaults.
        let db = unsafe { goose_db_open(ptr::null(), ptr::null(), ptr::null_mut()) };
        assert!(!db.is_null());
        let sessions = (0..SESSIONS)
            // SAFETY: db is live until the close below.
            .map(|_| unsafe { goose_session_open(db, ptr::null(), ptr::null_mut()) } as usize)
            .collect::<Vec<_>>();
        assert!(sessions.iter().all(|&session| session != 0));
        // SAFETY: Each session retains the database.
        unsafe { goose_db_close(db) };

        std::thread::scope(|scope| {
            for (index, &address) in sessions.iter().enumerate() {
                scope.spawn(move || {
                    // Raw handles are not Send; each thread owns one session for the scope.
                    let session = address as *mut GooseSession;
                    let sql = |text: String| CString::new(text).unwrap();
                    let mut out = ArrowArrayStream::empty();
                    let create = sql(format!(
                        "CREATE TEMP TABLE mine AS SELECT CAST({index} AS BIGINT) AS id"
                    ));
                    // SAFETY: The session is live for the scope and out is writable.
                    unsafe {
                        assert_eq!(query(session, create.as_ptr(), &mut out), (0, None));
                        drop(std::mem::take(&mut out));
                        for round in 0..ROUNDS {
                            let select = sql(format!("SELECT id * 100 + {round} AS v FROM mine"));
                            assert_eq!(query(session, select.as_ptr(), &mut out), (0, None));
                            let (_, batches) = goose_io::import_arrow_stream(&mut out).unwrap();
                            assert_eq!(
                                batches[0].get_row(0),
                                [goose_ir::ScalarValue::Int64(index as i64 * 100 + round)]
                            );
                            let missing = sql(format!("SELECT * FROM missing_{index}_{round}"));
                            let (status, error) = query(session, missing.as_ptr(), &mut out);
                            assert_eq!(status, -1);
                            let error = error.unwrap();
                            assert!(
                                error.contains(&format!("missing_{index}_{round}")),
                                "{error}"
                            );
                        }
                    }
                });
            }
        });
        for session in sessions {
            // SAFETY: All threads have finished with the session.
            unsafe { goose_session_close(session as *mut GooseSession) };
        }
    }

    #[test]
    fn c_header_declares_every_exported_symbol() {
        let ffi_src = include_str!("ffi.rs");
        let header = include_str!("../include/goose.h");

        assert!(header.contains("#ifndef ARROW_C_DATA_INTERFACE"));
        assert!(header.contains("#ifndef ARROW_C_STREAM_INTERFACE"));
        assert!(header.contains("struct ArrowSchema"));
        assert!(header.contains("struct ArrowArray"));
        assert!(header.contains("struct ArrowArrayStream"));

        let mut exported = Vec::new();
        for line in ffi_src.lines() {
            if let Some(rest) = line.split("extern \"C\" fn ").nth(1)
                && let Some(sym) = rest.split('(').next()
            {
                let sym = sym.trim();
                if sym.starts_with("goose_") {
                    exported.push(sym);
                }
            }
        }
        assert_eq!(exported.len(), 12, "{exported:?}");
        for definition in [
            "#define GOOSE_VERSION_MAJOR 0",
            "#define GOOSE_VERSION_MINOR 1",
            "#define GOOSE_VERSION_PATCH 0",
            "#define GOOSE_VERSION_STRING \"0.1.0\"",
        ] {
            assert!(header.contains(definition), "{definition}");
        }
        for sym in exported {
            assert!(
                header.lines().any(|line| line.starts_with("GOOSE_API ") && line.contains(&format!("{sym}("))),
                "crates/goose-dataframe/include/goose.h is missing C declaration for '{sym}'"
            );
        }
    }

    #[test]
    fn ffi_session_last_error_json_preserves_structured_report_and_clears_on_success() {
        unsafe {
            assert!(goose_session_last_error_json(ptr::null()).is_null());
            let mut open_err: *const c_char = ptr::null();
            let session = goose_session_open(ptr::null_mut(), ptr::null(), &mut open_err);
            assert!(!session.is_null());
            assert!(goose_session_last_error_json(session).is_null());

            let mut stream = std::mem::MaybeUninit::<ArrowArrayStream>::uninit();
            let rc = goose_session_query_arrow_stream(
                session,
                c"SELECT 1 / 0".as_ptr(),
                ptr::null(),
                ptr::null(),
                stream.as_mut_ptr(),
            );
            assert_ne!(rc, 0);

            let plain_ptr = goose_session_last_error(session);
            let json_ptr = goose_session_last_error_json(session);
            assert!(!plain_ptr.is_null());
            assert!(!json_ptr.is_null());
            let plain = CStr::from_ptr(plain_ptr).to_str().unwrap();
            let json_text = CStr::from_ptr(json_ptr).to_str().unwrap();
            assert!(plain.contains("Division by zero"), "plain={plain}");
            assert!(
                json_text.contains("\"error_code\":\"division_by_zero\""),
                "json={json_text}"
            );
            assert!(
                json_text.contains("\"category\":\"user\""),
                "json={json_text}"
            );
            assert!(
                json_text.contains("\"retryable\":false"),
                "json={json_text}"
            );
            assert!(json_text.contains("\"causes\":["), "json={json_text}");

            // Next successful query clears both last_error and last_error_json.
            let mut ok_stream = std::mem::MaybeUninit::<ArrowArrayStream>::uninit();
            let ok_rc = goose_session_query_arrow_stream(
                session,
                c"SELECT 1".as_ptr(),
                ptr::null(),
                ptr::null(),
                ok_stream.as_mut_ptr(),
            );
            assert_eq!(ok_rc, 0);
            let ok_stream = ok_stream.assume_init();
            if let Some(release) = ok_stream.release {
                release(&ok_stream as *const ArrowArrayStream as *mut ArrowArrayStream);
            }
            assert!(goose_session_last_error(session).is_null());
            assert!(goose_session_last_error_json(session).is_null());
            goose_session_close(session);
        }
    }
}
