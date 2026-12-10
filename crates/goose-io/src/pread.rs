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

use std::cell::RefCell;
use std::fs::File;
use std::io::BufReader;
use std::io::Cursor;
use std::io::Read;
use std::io::{self};
use std::path::Path;
#[cfg(target_os = "linux")]
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicBool;
#[cfg(target_os = "linux")]
use std::sync::atomic::Ordering;
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::OnceLock;

use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::error::IoError;

const MAX_POOLED_CHUNKS_PER_THREAD: usize = 12;
const MAX_POOLED_CHUNK_BYTES: usize = 16 * 1024 * 1024;

type IdleChunk = (Vec<u8>, goose_vector::RetainedBuffer);

thread_local! {
    static CHUNK_BUF_POOL: RefCell<Vec<IdleChunk>> = const { RefCell::new(Vec::new()) };
}

/// RAII pooled byte buffer owned by `bytes::Bytes` via `Bytes::from_owner`.
/// Keeps the underlying `Vec<u8>` initialized at its high-water mark when returned
/// to the thread-local pool so repeated column-chunk reads avoid zero-fill (`memset`)
/// and large-allocation `mmap`/`madvise` contention across worker threads.
struct PooledChunkBuf {
    buf: Vec<u8>,
    len: usize,
    budget: Option<goose_vector::ContainerMemory>,
}

impl PooledChunkBuf {
    fn acquire(len: usize) -> Self {
        let mut buf = CHUNK_BUF_POOL.with(|pool| {
            let mut p = pool.borrow_mut();
            if let Some((idx, _)) = p
                .iter()
                .enumerate()
                .filter(|(_, (v, _))| v.capacity() >= len)
                .min_by_key(|(_, (v, _))| v.capacity())
            {
                p.swap_remove(idx).0
            } else if let Some((idx, _)) =
                p.iter().enumerate().max_by_key(|(_, (v, _))| v.capacity())
            {
                p.swap_remove(idx).0
            } else {
                Vec::new()
            }
        });
        if buf.len() < len {
            buf.resize(len, 0);
        }
        Self {
            buf,
            len,
            budget: goose_vector::ContainerMemory::current(),
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buf[..self.len]
    }
}

impl AsRef<[u8]> for PooledChunkBuf {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for PooledChunkBuf {
    fn drop(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        if buf.capacity() > 0 && buf.capacity() <= MAX_POOLED_CHUNK_BYTES {
            let _ = CHUNK_BUF_POOL.try_with(|pool| {
                if let Ok(mut p) = pool.try_borrow_mut() {
                    if p.len() < MAX_POOLED_CHUNKS_PER_THREAD {
                        if let Some(charge) = goose_vector::ContainerMemory::try_retain_buffer(
                            self.budget.take(),
                            buf.capacity(),
                        ) {
                            p.push((buf, charge));
                        }
                    }
                }
            });
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct DirectFileState {
    path: PathBuf,
    dev: u64,
    ino: u64,
    file: OnceLock<Option<Arc<File>>>,
    rejected: AtomicBool,
}

#[cfg(target_os = "linux")]
impl DirectFileState {
    fn open_direct(&self) -> Option<Arc<File>> {
        if self.rejected.load(Ordering::Relaxed) {
            return None;
        }
        self.file
            .get_or_init(|| {
                use std::os::unix::fs::MetadataExt;
                use std::os::unix::fs::OpenOptionsExt;

                let file = std::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_DIRECT)
                    .open(&self.path)
                    .ok()?;
                let meta = file.metadata().ok()?;
                if meta.dev() != self.dev || meta.ino() != self.ino {
                    return None;
                }
                Some(Arc::new(file))
            })
            .clone()
    }
}

#[derive(Debug)]
struct PreadFileInner {
    device: crate::local_io::Device,
    file: Arc<File>,
    len: u64,
    #[cfg(target_os = "linux")]
    file_id: (u64, u64),
    #[cfg(target_os = "linux")]
    direct: Option<DirectFileState>,
    #[cfg(not(unix))]
    seek_lock: Arc<parking_lot::Mutex<()>>,
}

/// Thread-safe file reader using pooled positional reads.
/// Multiple worker threads can share an `Arc<SerializedFileReader<PreadFile>>` without
/// calling `dup()`, `File::open()`, or re-parsing Parquet footers per morsel.
#[derive(Clone, Debug)]
pub struct PreadFile {
    inner: Arc<PreadFileInner>,
}

impl PreadFile {
    pub(crate) fn metadata(&self) -> io::Result<std::fs::Metadata> {
        self.inner.file.metadata()
    }

    pub fn open(path: &Path) -> exn::Result<Self, IoError> {
        let file = File::open(path).map_err(|e| {
            crate::execution_log::resource_error("data_file", "open", &e);
            crate::local_access_error(path, e)
        })?;
        let metadata = file
            .metadata()
            .map_err(|e| crate::local_access_error(path, e))?;
        Ok(Self::with_path_and_length(
            Some(path),
            Arc::new(file),
            &metadata,
        ))
    }

    pub fn from_file(file: Arc<File>) -> exn::Result<Self, IoError> {
        let metadata = file
            .metadata()
            .map_err(|e| classify_pread_io_error("Failed to stat parquet file", e))?;
        Ok(Self::with_path_and_length(None, file, &metadata))
    }

    fn with_path_and_length(
        path: Option<&Path>,
        file: Arc<File>,
        metadata: &std::fs::Metadata,
    ) -> Self {
        #[cfg(target_os = "linux")]
        let file_id = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(target_os = "linux")]
        let direct = path.map(|p| DirectFileState {
            path: p.to_path_buf(),
            dev: file_id.0,
            ino: file_id.1,
            file: OnceLock::new(),
            rejected: AtomicBool::new(false),
        });
        #[cfg(not(target_os = "linux"))]
        let _ = path;
        Self {
            inner: Arc::new(PreadFileInner {
                device: crate::local_io::Device::for_file(metadata),
                file,
                len: metadata.len(),
                #[cfg(target_os = "linux")]
                file_id,
                #[cfg(target_os = "linux")]
                direct,
                #[cfg(not(unix))]
                seek_lock: Arc::new(parking_lot::Mutex::new(())),
            }),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn buffered_file(&self) -> &Arc<File> {
        &self.inner.file
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn device(&self) -> &crate::local_io::Device {
        &self.inner.device
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn file_id(&self) -> (u64, u64) {
        self.inner.file_id
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn direct_file(&self) -> Option<Arc<File>> {
        self.inner.direct.as_ref()?.open_direct()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn mark_direct_rejected(&self) {
        if let Some(direct) = &self.inner.direct {
            direct.rejected.store(true, Ordering::Relaxed);
        }
    }

    pub fn read_column_chunk(
        &self,
        start: u64,
        len: usize,
    ) -> exn::Result<ColumnChunkSlice, IoError> {
        self.read_bytes_at(start, len)
            .map(|bytes| ColumnChunkSlice::from_bytes(bytes, start, self.inner.len))
    }

    pub(crate) fn read_bytes_at(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError> {
        self.get_bytes(start, len).map_err(|e| {
            if let ParquetError::External(err) = &e {
                if let Some(io) = err.downcast_ref::<IoError>() { return io.clone(); }
            }
            if matches!(&e, ParquetError::EOF(_)) || matches!(&e, ParquetError::External(inner) if inner.downcast_ref::<io::Error>().is_some_and(|e| e.kind() == io::ErrorKind::UnexpectedEof)) {
                return IoError::data_corruption(format!("Truncated file range at offset {start} (requested {len} bytes): {e}"));
            }
            IoError::transport(format!(
                "Failed to pread file range [{start}..+{}): {e}",
                len
            ))
        }).map_err(Into::into)
    }

    /// Reads exactly `dst.len()` bytes starting at `start` using positional I/O without mutating
    /// any shared file cursor.
    pub fn read_exact_at(&self, start: u64, dst: &mut [u8]) -> exn::Result<(), IoError> {
        let end = start
            .checked_add(dst.len() as u64)
            .ok_or_else(|| IoError::data_corruption("PreadFile read offset overflow"))?;
        if end > self.inner.len {
            exn::bail!(IoError::data_corruption(format!(
                "PreadFile read [{start}..{end}) exceeds file length {}",
                self.inner.len
            )));
        }
        if dst.is_empty() {
            return Ok(());
        }
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self.inner.device.acquire(dst.len())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.inner.file.read_exact_at(dst, start).map_err(|e| {
                exn::Exn::new(classify_pread_io_error(
                    &format!("Failed positional read at [{start}..{end})"),
                    e,
                ))
            })
        }
        #[cfg(not(unix))]
        {
            use std::io::Seek;
            let _g = self.inner.seek_lock.lock();
            let mut f = self.inner.file.as_ref();
            f.seek(io::SeekFrom::Start(start)).map_err(|e| {
                exn::Exn::new(classify_pread_io_error(
                    &format!("Failed seek to {start}"),
                    e,
                ))
            })?;
            f.read_exact(dst).map_err(|e| {
                exn::Exn::new(classify_pread_io_error(
                    &format!("Failed read_exact at [{start}..{end})"),
                    e,
                ))
            })
        }
    }
}

/// Classify OS/media errors (`EIO`, `ESTALE`, `EAGAIN`, etc.) as retryable `Transport`,
/// while preserving `DataCorruption` strictly for truncation (`UnexpectedEof`).
fn classify_pread_io_error(context: &str, err: io::Error) -> IoError {
    if err.kind() == io::ErrorKind::UnexpectedEof {
        IoError::data_corruption(format!("{context}: {err}"))
    } else {
        IoError::transport(format!("{context}: {err}"))
    }
}

#[cfg(unix)]
fn read_at_some(file: &File, offset: u64, dst: &mut [u8]) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    loop {
        match file.read_at(dst, offset) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

pub struct PreadStream {
    device: crate::local_io::Device,
    file: Arc<File>,
    pos: u64,
    end: u64,
    #[cfg(not(unix))]
    seek_lock: Arc<parking_lot::Mutex<()>>,
}

impl Read for PreadStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.end || buf.is_empty() {
            return Ok(0);
        }
        let max_len = (self.end - self.pos).min(buf.len() as u64) as usize;
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self
            .device
            .acquire(max_len)
            .map_err(|e| io::Error::other((*e).clone()))?;
        let slice = &mut buf[..max_len];
        #[cfg(unix)]
        let n = read_at_some(&self.file, self.pos, slice)?;
        #[cfg(not(unix))]
        let n = {
            use std::io::Seek;
            let _g = self.seek_lock.lock();
            let mut f = self.file.as_ref();
            f.seek(io::SeekFrom::Start(self.pos))?;
            f.read(slice)?
        };
        self.pos += n as u64;
        Ok(n)
    }
}

impl Length for PreadFile {
    fn len(&self) -> u64 {
        self.inner.len
    }
}

impl ChunkReader for PreadFile {
    type T = BufReader<PreadStream>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.inner.len {
            return Err(ParquetError::EOF(format!(
                "Read start {start} exceeds file length {}",
                self.inner.len
            )));
        }
        Ok(BufReader::with_capacity(
            512,
            PreadStream {
                device: self.inner.device.clone(),
                file: Arc::clone(&self.inner.file),
                pos: start,
                end: self.inner.len,
                #[cfg(not(unix))]
                seek_lock: Arc::clone(&self.inner.seek_lock),
            },
        ))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::General("Byte range overflow".into()))?;
        if end > self.inner.len {
            return Err(ParquetError::EOF(format!(
                "Requested bytes [{start}..{end}) beyond file length {}",
                self.inner.len
            )));
        }
        if length == 0 {
            return Ok(Bytes::new());
        }
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let _permit = self
            .inner
            .device
            .acquire(length)
            .map_err(|e| ParquetError::External(Box::new((*e).clone())))?;
        let mut pooled = PooledChunkBuf::acquire(length);
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(
            self.inner.file.as_ref(),
            pooled.as_mut_slice(),
            start,
        )?;
        #[cfg(not(unix))]
        {
            use std::io::Seek;
            let _g = self.inner.seek_lock.lock();
            let mut f = self.inner.file.as_ref();
            f.seek(io::SeekFrom::Start(start))?;
            f.read_exact(pooled.as_mut_slice())?;
        }
        Ok(Bytes::from_owner(pooled))
    }
}

/// In-memory view over a single Parquet column chunk.
/// Allows `SerializedPageReader` to parse page headers and read compressed pages with zero I/O
/// syscalls.
#[derive(Clone, Debug)]
pub struct ColumnChunkSlice {
    data: Bytes,
    base_offset: u64,
    file_len: u64,
    indexed_rows: Option<Arc<[std::ops::Range<usize>]>>,
}

impl ColumnChunkSlice {
    #[inline]
    pub fn from_bytes(data: Bytes, base_offset: u64, file_len: u64) -> Self {
        Self {
            data,
            base_offset,
            file_len,
            indexed_rows: None,
        }
    }

    pub(crate) fn with_indexed_rows(mut self, rows: Vec<std::ops::Range<usize>>) -> Self {
        self.indexed_rows = Some(rows.into());
        self
    }

    pub(crate) fn indexed_rows(&self) -> Option<&[std::ops::Range<usize>]> {
        self.indexed_rows.as_deref()
    }

    #[inline]
    pub fn data(&self) -> &Bytes {
        &self.data
    }

    #[inline]
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }
}

impl Length for ColumnChunkSlice {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for ColumnChunkSlice {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        let rel = usize::try_from(start.saturating_sub(self.base_offset))
            .map_err(|_| ParquetError::General("ColumnChunkSlice offset overflow".into()))?;
        if start < self.base_offset || rel > self.data.len() {
            return Err(ParquetError::EOF(format!(
                "ColumnChunkSlice read offset {start} out of range [{}..{})",
                self.base_offset,
                self.base_offset + self.data.len() as u64
            )));
        }
        Ok(Cursor::new(self.data.slice(rel..)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let rel = usize::try_from(start.saturating_sub(self.base_offset))
            .map_err(|_| ParquetError::General("ColumnChunkSlice offset overflow".into()))?;
        let end = rel
            .checked_add(length)
            .ok_or_else(|| ParquetError::General("ColumnChunkSlice length overflow".into()))?;
        if start < self.base_offset || end > self.data.len() {
            return Err(ParquetError::EOF(format!(
                "ColumnChunkSlice bytes [{start}..+{length}) out of range [{}..{})",
                self.base_offset,
                self.base_offset + self.data.len() as u64
            )));
        }
        Ok(self.data.slice(rel..end))
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use goose_ir::ErrorCode;

    use super::classify_pread_io_error;

    #[test]
    fn classify_pread_io_error_separates_truncation_from_os_io() {
        let eof = classify_pread_io_error(
            "read page",
            io::Error::new(io::ErrorKind::UnexpectedEof, "short read"),
        );
        assert_eq!(eof.code, ErrorCode::DataCorruption);

        let eio = classify_pread_io_error("read page", io::Error::from_raw_os_error(5));
        assert_eq!(eio.code, ErrorCode::Transport);

        let interrupted = classify_pread_io_error(
            "read page",
            io::Error::new(io::ErrorKind::TimedOut, "nfs timeout"),
        );
        assert_eq!(interrupted.code, ErrorCode::Transport);
    }
}
