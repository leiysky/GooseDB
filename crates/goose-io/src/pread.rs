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
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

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

#[derive(Debug)]
struct CachedFd {
    file: Arc<File>,
    referenced: AtomicBool,
}

#[derive(Debug)]
struct FdPool {
    entries: Vec<Arc<CachedFd>>,
    clock_hand: usize,
    capacity: usize,
}

impl FdPool {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Vec::new(),
            clock_hand: 0,
            capacity: capacity.max(1),
        }
    }

    fn is_idle(entry: &Arc<CachedFd>) -> bool {
        Arc::strong_count(entry) == 1 && Arc::strong_count(&entry.file) == 1
    }

    fn pop_evict_candidate(&mut self) -> Option<Arc<CachedFd>> {
        let len = self.entries.len();
        if len == 0 {
            return None;
        }
        // Pass 1: Clock sweep preferring idle entries with `referenced == false`.
        for _ in 0..(len * 2) {
            let idx = self.clock_hand % self.entries.len();
            self.clock_hand = (idx + 1) % self.entries.len();
            if Self::is_idle(&self.entries[idx])
                && (Arc::weak_count(&self.entries[idx]) == 0
                    || !self.entries[idx].referenced.swap(false, Ordering::Relaxed))
            {
                let evicted = self.entries.swap_remove(idx);
                if !self.entries.is_empty() {
                    self.clock_hand %= self.entries.len();
                } else {
                    self.clock_hand = 0;
                }
                return Some(evicted);
            }
        }
        // Pass 2: Any idle entry (even if recently referenced).
        for offset in 0..self.entries.len() {
            let idx = (self.clock_hand + offset) % self.entries.len();
            if Self::is_idle(&self.entries[idx]) {
                let evicted = self.entries.swap_remove(idx);
                if !self.entries.is_empty() {
                    self.clock_hand = idx % self.entries.len();
                } else {
                    self.clock_hand = 0;
                }
                return Some(evicted);
            }
        }
        // Pass 3: All cached entries are actively in-flight; evict one from the pool so the pool
        // stays bounded while in-flight readers retain their own `Arc<File>` until completion.
        let idx = self.clock_hand % self.entries.len();
        let evicted = self.entries.swap_remove(idx);
        if !self.entries.is_empty() {
            self.clock_hand = idx % self.entries.len();
        } else {
            self.clock_hand = 0;
        }
        Some(evicted)
    }

    fn make_room_if_full(&mut self) -> Vec<Arc<CachedFd>> {
        let mut evicted = Vec::new();
        while self.entries.len() >= self.capacity {
            let Some(entry) = self.pop_evict_candidate() else {
                break;
            };
            evicted.push(entry);
        }
        evicted
    }

    fn purge_idle(&mut self) -> Vec<Arc<CachedFd>> {
        let mut evicted = Vec::new();
        let mut i = 0;
        while i < self.entries.len() {
            if Self::is_idle(&self.entries[i]) {
                evicted.push(self.entries.swap_remove(i));
            } else {
                i += 1;
            }
        }
        self.clock_hand = 0;
        evicted
    }

    fn insert(&mut self, entry: Arc<CachedFd>) -> Vec<Arc<CachedFd>> {
        let evicted = self.make_room_if_full();
        self.entries.push(entry);
        evicted
    }
}

fn default_fd_pool_capacity() -> usize {
    #[cfg(target_os = "linux")]
    {
        if let Ok(contents) = std::fs::read_to_string("/proc/self/limits") {
            for line in contents.lines() {
                if let Some(rest) = line.strip_prefix("Max open files") {
                    if let Some(soft) = rest.split_whitespace().next() {
                        if soft.eq_ignore_ascii_case("unlimited") {
                            return 512;
                        }
                        if let Ok(limit) = soft.parse::<usize>() {
                            // Reserve at least 3/4 of RLIMIT_NOFILE for io_uring rings, spill
                            // files, shuffle sockets, and stdio.
                            return (limit / 4).clamp(32, 512);
                        }
                    }
                }
            }
        }
        256
    }
    #[cfg(target_os = "macos")]
    {
        // macOS default soft RLIMIT_NOFILE is 256.
        64
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        128
    }
}

fn global_fd_pool() -> &'static Arc<parking_lot::Mutex<FdPool>> {
    static POOL: OnceLock<Arc<parking_lot::Mutex<FdPool>>> = OnceLock::new();
    POOL.get_or_init(|| {
        Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(
            default_fd_pool_capacity(),
        )))
    })
}

fn is_fd_exhausted(err: &io::Error) -> bool {
    #[cfg(unix)]
    {
        matches!(err.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
    }
    #[cfg(not(unix))]
    {
        let _ = err;
        false
    }
}

fn open_with_pool_retry<F>(pool: &parking_lot::Mutex<FdPool>, mut open_fn: F) -> io::Result<File>
where
    F: FnMut() -> io::Result<File>,
{
    let evicted = pool.lock().make_room_if_full();
    drop(evicted);
    match open_fn() {
        Ok(file) => Ok(file),
        Err(err) if is_fd_exhausted(&err) => {
            let evicted = pool.lock().purge_idle();
            drop(evicted);
            open_fn()
        }
        Err(err) => Err(err),
    }
}

#[derive(Debug)]
struct PooledFileSlot {
    path: PathBuf,
    #[cfg(unix)]
    dev_ino: (u64, u64),
    slot: parking_lot::RwLock<Weak<CachedFd>>,
    pool: Arc<parking_lot::Mutex<FdPool>>,
}

impl PooledFileSlot {
    fn new(
        path: PathBuf,
        #[cfg(unix)] dev_ino: (u64, u64),
        initial: File,
        pool: Arc<parking_lot::Mutex<FdPool>>,
    ) -> Self {
        let cached = Arc::new(CachedFd {
            file: Arc::new(initial),
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = pool.lock().insert(cached);
        drop(evicted);
        Self {
            path,
            #[cfg(unix)]
            dev_ino,
            slot: parking_lot::RwLock::new(weak),
            pool,
        }
    }

    fn acquire(&self) -> io::Result<Arc<File>> {
        if let Some(cached) = self.slot.read().upgrade() {
            cached.referenced.store(true, Ordering::Relaxed);
            return Ok(Arc::clone(&cached.file));
        }
        let file = open_with_pool_retry(&self.pool, || File::open(&self.path))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let meta = file.metadata()?;
            if (meta.dev(), meta.ino()) != self.dev_ino {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "File {} changed identity while open (expected {:?}, got {:?})",
                        self.path.display(),
                        self.dev_ino,
                        (meta.dev(), meta.ino())
                    ),
                ));
            }
        }
        let file_arc = Arc::new(file);
        let cached = Arc::new(CachedFd {
            file: Arc::clone(&file_arc),
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = self.pool.lock().insert(cached);
        drop(evicted);
        *self.slot.write() = weak;
        Ok(file_arc)
    }

    fn metadata(&self) -> io::Result<std::fs::Metadata> {
        if let Some(cached) = self.slot.read().upgrade() {
            return cached.file.metadata();
        }
        std::fs::metadata(&self.path)
    }
}

#[derive(Debug)]
enum FdBacking {
    Pinned(Arc<File>),
    Pooled(PooledFileSlot),
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct DirectFileState {
    path: PathBuf,
    dev: u64,
    ino: u64,
    slot: parking_lot::RwLock<Weak<CachedFd>>,
    pool: Arc<parking_lot::Mutex<FdPool>>,
    rejected: AtomicBool,
}

#[cfg(target_os = "linux")]
impl DirectFileState {
    fn open_direct(&self) -> Option<Arc<File>> {
        if self.rejected.load(Ordering::Relaxed) {
            return None;
        }
        if let Some(cached) = self.slot.read().upgrade() {
            cached.referenced.store(true, Ordering::Relaxed);
            return Some(Arc::clone(&cached.file));
        }
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::fs::OpenOptionsExt;

        let file = match open_with_pool_retry(&self.pool, || {
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECT)
                .open(&self.path)
        }) {
            Ok(file) => file,
            Err(err) => {
                if !is_fd_exhausted(&err) {
                    self.rejected.store(true, Ordering::Relaxed);
                }
                return None;
            }
        };
        let Ok(meta) = file.metadata() else {
            self.rejected.store(true, Ordering::Relaxed);
            return None;
        };
        if meta.dev() != self.dev || meta.ino() != self.ino {
            self.rejected.store(true, Ordering::Relaxed);
            return None;
        }
        let file_arc = Arc::new(file);
        let cached = Arc::new(CachedFd {
            file: Arc::clone(&file_arc),
            referenced: AtomicBool::new(true),
        });
        let weak = Arc::downgrade(&cached);
        let evicted = self.pool.lock().insert(cached);
        drop(evicted);
        *self.slot.write() = weak;
        Some(file_arc)
    }
}

#[derive(Debug)]
struct PreadFileInner {
    device: crate::local_io::Device,
    backing: FdBacking,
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
/// calling `dup()`, `File::open()`, or re-parsing Parquet footers per morsel, while keeping
/// total open OS file descriptors bounded across multi-thousand-file tables.
#[derive(Clone, Debug)]
pub struct PreadFile {
    inner: Arc<PreadFileInner>,
}

impl PreadFile {
    pub(crate) fn metadata(&self) -> io::Result<std::fs::Metadata> {
        match &self.inner.backing {
            FdBacking::Pinned(file) => file.metadata(),
            FdBacking::Pooled(slot) => slot.metadata(),
        }
    }

    pub fn open(path: &Path) -> exn::Result<Self, IoError> {
        Self::open_with_pool(path, Arc::clone(global_fd_pool()))
    }

    fn open_with_pool(
        path: &Path,
        pool: Arc<parking_lot::Mutex<FdPool>>,
    ) -> exn::Result<Self, IoError> {
        let file = open_with_pool_retry(&pool, || File::open(path)).map_err(|e| {
            crate::execution_log::resource_error("data_file", "open", &e);
            crate::local_access_error(path, e)
        })?;
        let metadata = file
            .metadata()
            .map_err(|e| crate::local_access_error(path, e))?;
        #[cfg(unix)]
        let dev_ino = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(target_os = "linux")]
        let direct = Some(DirectFileState {
            path: path.to_path_buf(),
            dev: dev_ino.0,
            ino: dev_ino.1,
            slot: parking_lot::RwLock::new(Weak::new()),
            pool: Arc::clone(&pool),
            rejected: AtomicBool::new(false),
        });
        let backing = FdBacking::Pooled(PooledFileSlot::new(
            path.to_path_buf(),
            #[cfg(unix)]
            dev_ino,
            file,
            pool,
        ));
        Ok(Self {
            inner: Arc::new(PreadFileInner {
                device: crate::local_io::Device::for_file(&metadata),
                backing,
                len: metadata.len(),
                #[cfg(target_os = "linux")]
                file_id: dev_ino,
                #[cfg(target_os = "linux")]
                direct,
                #[cfg(not(unix))]
                seek_lock: Arc::new(parking_lot::Mutex::new(())),
            }),
        })
    }

    pub fn from_file(file: Arc<File>) -> exn::Result<Self, IoError> {
        let metadata = file
            .metadata()
            .map_err(|e| classify_pread_io_error("Failed to stat parquet file", e))?;
        #[cfg(target_os = "linux")]
        let file_id = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        Ok(Self {
            inner: Arc::new(PreadFileInner {
                device: crate::local_io::Device::for_file(&metadata),
                backing: FdBacking::Pinned(file),
                len: metadata.len(),
                #[cfg(target_os = "linux")]
                file_id,
                #[cfg(target_os = "linux")]
                direct: None,
                #[cfg(not(unix))]
                seek_lock: Arc::new(parking_lot::Mutex::new(())),
            }),
        })
    }

    fn buffered_handle(&self) -> io::Result<Arc<File>> {
        match &self.inner.backing {
            FdBacking::Pinned(file) => Ok(Arc::clone(file)),
            FdBacking::Pooled(slot) => slot.acquire(),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn buffered_file(&self) -> io::Result<Arc<File>> {
        self.buffered_handle()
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
        let file = self.buffered_handle().map_err(|e| {
            exn::Exn::new(IoError::transport(format!(
                "Failed to acquire file handle for positional read at [{start}..{end}): {e}"
            )))
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            file.read_exact_at(dst, start).map_err(|e| {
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
            let mut f = file.as_ref();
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
        let file = self.buffered_handle()?;
        Ok(BufReader::with_capacity(
            512,
            PreadStream {
                device: self.inner.device.clone(),
                file,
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
        let file = self.buffered_handle()?;
        let mut pooled = PooledChunkBuf::acquire(length);
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(file.as_ref(), pooled.as_mut_slice(), start)?;
        #[cfg(not(unix))]
        {
            use std::io::Seek;
            let _g = self.inner.seek_lock.lock();
            let mut f = file.as_ref();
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
    use std::fs::File;
    use std::io::Write;
    use std::io::{self};
    use std::sync::Arc;

    use goose_ir::ErrorCode;
    use parquet::file::reader::ChunkReader;

    use super::classify_pread_io_error;
    use super::FdPool;
    use super::PreadFile;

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

    #[test]
    fn bounded_fd_pool_caps_open_handles_and_reopens_transparently() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(4)));
        let mut files = Vec::new();
        for i in 0..40u32 {
            let path = dir.path().join(format!("shard_{i:03}.bin"));
            let payload = format!("payload-shard-{i:03}-{}", "x".repeat(64));
            std::fs::write(&path, payload.as_bytes()).unwrap();
            let pf = PreadFile::open_with_pool(&path, Arc::clone(&pool)).unwrap();
            assert!(pool.lock().entries.len() <= 4);
            files.push((pf, payload));
        }
        assert!(pool.lock().entries.len() <= 4);

        let files = Arc::new(files);
        std::thread::scope(|s| {
            for t in 0..4usize {
                let files = Arc::clone(&files);
                let pool = Arc::clone(&pool);
                s.spawn(move || {
                    for round in 0..3 {
                        for idx in 0..files.len() {
                            let i = (idx + t * 7 + round * 11) % files.len();
                            let (pf, expected) = &files[i];
                            let mut buf = vec![0u8; expected.len()];
                            pf.read_exact_at(0, &mut buf).unwrap();
                            assert_eq!(buf.as_slice(), expected.as_bytes());
                            let bytes = pf.get_bytes(0, expected.len()).unwrap();
                            assert_eq!(bytes.as_ref(), expected.as_bytes());
                            assert!(pool.lock().entries.len() <= 4);
                        }
                    }
                });
            }
        });
        assert!(pool.lock().entries.len() <= 4);
    }

    #[cfg(unix)]
    #[test]
    fn bounded_fd_pool_detects_replaced_file_after_eviction() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(2)));
        let target_path = dir.path().join("target.bin");
        std::fs::write(&target_path, b"original-contents").unwrap();
        let target = PreadFile::open_with_pool(&target_path, Arc::clone(&pool)).unwrap();

        // Open enough sibling files to evict `target` from the 2-slot pool.
        let mut siblings = Vec::new();
        for i in 0..6 {
            let p = dir.path().join(format!("other_{i}.bin"));
            std::fs::write(&p, b"other").unwrap();
            siblings.push(PreadFile::open_with_pool(&p, Arc::clone(&pool)).unwrap());
        }
        drop(siblings);

        // Replace `target.bin` with a brand-new inode at the same path.
        let replacement = dir.path().join("replacement.bin");
        std::fs::write(&replacement, b"replaced-contents").unwrap();
        std::fs::rename(&replacement, &target_path).unwrap();

        let mut buf = [0u8; 8];
        let err = target
            .read_exact_at(0, &mut buf)
            .expect_err("reopening a replaced inode must fail");
        assert!(
            err.message.contains("changed identity"),
            "unexpected error: {}",
            err.message
        );
    }

    #[test]
    fn opening_1200_pread_files_stays_within_fd_budget() {
        let dir = tempfile::tempdir().unwrap();
        let mut handles = Vec::with_capacity(1200);
        for i in 0..1200u32 {
            let path = dir.path().join(format!("part_{i:04}.dat"));
            let mut f = File::create(&path).unwrap();
            write!(f, "shard-{i:04}-ok").unwrap();
            drop(f);
            handles.push((PreadFile::open(&path).unwrap(), format!("shard-{i:04}-ok")));
        }
        // Verify we can read back from every single one of the 1200 live handles without EMFILE.
        for (pf, expected) in &handles {
            let mut buf = vec![0u8; expected.len()];
            pf.read_exact_at(0, &mut buf).unwrap();
            assert_eq!(buf.as_slice(), expected.as_bytes());
        }
        #[cfg(target_os = "linux")]
        {
            let open_fds = std::fs::read_dir("/proc/self/fd").unwrap().count();
            assert!(
                open_fds < 800,
                "expected open fd count to remain well below 1024 default limit, got {open_fds}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn direct_and_buffered_handles_share_bounded_fd_pool() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(4)));
        let mut files = Vec::new();
        for i in 0..20u32 {
            let path = dir.path().join(format!("direct_{i:02}.bin"));
            std::fs::write(&path, vec![i as u8; 8192]).unwrap();
            let pf = PreadFile::open_with_pool(&path, Arc::clone(&pool)).unwrap();
            let _ = pf.direct_file();
            assert!(pool.lock().entries.len() <= 4);
            files.push(pf);
        }
        // Re-acquiring both buffered and direct handles across all 20 files keeps pool <= 4.
        for pf in &files {
            let _ = pf.buffered_file().unwrap();
            let _ = pf.direct_file();
            assert!(pool.lock().entries.len() <= 4);
        }
    }

    #[cfg(unix)]
    #[test]
    fn pinned_from_file_survives_unlink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("anon.bin");
        std::fs::write(&path, b"pinned-data").unwrap();
        let file = Arc::new(File::open(&path).unwrap());
        let pread = PreadFile::from_file(file).unwrap();
        std::fs::remove_file(&path).unwrap();
        let mut buf = [0u8; 11];
        pread.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"pinned-data");
    }
}
