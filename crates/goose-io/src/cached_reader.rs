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
use std::future::Future;
use std::io;
use std::io::BufRead;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::ByteRange;
use crate::CacheHint;
use crate::CoalesceOptions;
use crate::IoError;
use crate::LocationPolicy;
use crate::ObjectReadMetadata;
use crate::ObjectStore;
use crate::credentials::StorageCredentials;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::object_store::run_io;
use crate::object_store::scope_io;
use crate::object_store::validate_range_batch;
use crate::object_store::validate_range_len;
use crate::object_store::verify_pinned_ranges;
use crate::secrets::SecretRegistry;

/// Range coalescing, stream refill sizing, and the optional full-object read limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadOptions {
    pub coalesce: CoalesceOptions,
    pub stream_buffer_bytes: usize,
    pub max_read_all_bytes: Option<usize>,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            coalesce: CoalesceOptions::default(),
            stream_buffer_bytes: 64 * 1024,
            max_read_all_bytes: None,
        }
    }
}

/// Selects the query budget charged for logical byte requests.
#[derive(Debug, Clone, Default)]
pub enum ScanBudgetMode {
    #[default]
    Ambient,
    Explicit(ScanByteBudget),
    Disabled,
}

/// A policy-checked, cache-aware reader for one object.
///
/// Clones share the logical byte counter and any explicit scan budget.
#[derive(Clone)]
pub struct CachedObjectReader {
    store: Arc<dyn ObjectStore>,
    location: Arc<str>,
    default_hint: CacheHint,
    read_options: ReadOptions,
    scan_budget: ScanBudgetMode,
    captured_budget: ScanByteBudget,
    pinned: Option<ObjectReadMetadata>,
    bytes_read: Arc<AtomicU64>,
}

impl fmt::Debug for CachedObjectReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedObjectReader")
            .field("location", &crate::redact_uri(&self.location))
            .field("default_hint", &self.default_hint)
            .field("read_options", &self.read_options)
            .field("scan_budget", &self.scan_budget)
            .field("bytes_read", &self.bytes_read())
            .finish_non_exhaustive()
    }
}

impl CachedObjectReader {
    /// Constructs a reader without issuing object requests.
    pub fn new(store: Arc<dyn ObjectStore>, location: impl Into<Arc<str>>) -> Self {
        Self {
            store,
            location: location.into(),
            default_hint: CacheHint::ScanColumn,
            read_options: ReadOptions::default(),
            scan_budget: ScanBudgetMode::Ambient,
            captured_budget: ScanByteBudget::current(),
            pinned: None,
            bytes_read: Arc::default(),
        }
    }

    /// Checks location policy and configures a store without reading object metadata or bytes.
    pub fn open(
        location: impl Into<Arc<str>>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let location = location.into();
        let policy = credentials.location_policy();
        policy.check_read_path(&location)?;
        let store = crate::opendal_store::open_reader_store(&location, credentials)?;
        Ok(Self::new(store, location))
    }

    /// Resolves scoped object credentials while retaining the caller's path and endpoint policies.
    pub fn open_with_secrets(
        location: impl Into<Arc<str>>,
        secrets: &SecretRegistry,
        policy: &LocationPolicy,
        restricted: bool,
    ) -> exn::Result<Self, IoError> {
        let location = location.into();
        let credentials = secrets
            .for_object_location(&location, restricted)
            .map(|secret| secret.storage_credentials(&location))
            .transpose()?
            .unwrap_or_default()
            .with_location_policy(policy.clone());
        Self::open(location, credentials)
    }

    pub fn with_cache_hint(mut self, hint: CacheHint) -> Self {
        self.default_hint = hint;
        self
    }

    pub fn with_scan_byte_budget(mut self, budget: ScanByteBudget) -> Self {
        self.scan_budget = ScanBudgetMode::Explicit(budget);
        self
    }

    #[cfg(test)]
    pub(crate) fn without_scan_byte_budget(mut self) -> Self {
        self.scan_budget = ScanBudgetMode::Disabled;
        self
    }

    /// Pins the reader to the supplied object length and version.
    pub fn with_pinned_metadata(mut self, metadata: ObjectReadMetadata) -> Self {
        self.pinned = Some(metadata);
        self
    }

    /// The metadata that subsequent reads must match, when pinned.
    pub fn pinned_metadata(&self) -> Option<ObjectReadMetadata> {
        self.pinned
    }

    pub fn with_read_options(mut self, options: ReadOptions) -> Self {
        self.read_options = options;
        self
    }

    pub fn with_shared_bytes_read(mut self, bytes_read: Arc<AtomicU64>) -> Self {
        self.bytes_read = bytes_read;
        self
    }

    /// Successful logical bytes returned, including reads satisfied by a cache.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read.load(Ordering::Relaxed)
    }

    pub fn file_len(&self) -> impl Future<Output = exn::Result<u64, IoError>> + Send + '_ {
        let deadline = io_deadline();
        scope_io(
            deadline,
            before_deadline(deadline, async move {
                if let Some(metadata) = self.pinned {
                    self.store.authorize_read(&self.location)?;
                    return Ok(metadata.length);
                }
                self.store.file_len(&self.location).await
            }),
        )
    }

    pub fn file_len_sync(&self) -> exn::Result<u64, IoError> {
        let reader = self.clone();
        run_io(async move { reader.file_len().await })
    }

    /// Returns the object length and stable version together when the store exposes them.
    pub fn version(
        &self,
    ) -> impl Future<Output = exn::Result<Option<(u64, u64)>, IoError>> + Send + '_ {
        let deadline = io_deadline();
        scope_io(
            deadline,
            before_deadline(deadline, async move {
                if let Some(metadata) = self.pinned {
                    self.store.authorize_read(&self.location)?;
                    return Ok(metadata.version.map(|version| (metadata.length, version)));
                }
                self.store.version(&self.location).await
            }),
        )
    }

    pub fn version_sync(&self) -> exn::Result<Option<(u64, u64)>, IoError> {
        let reader = self.clone();
        run_io(async move { reader.version().await })
    }

    pub fn file_metadata(
        &self,
    ) -> impl Future<Output = exn::Result<ObjectReadMetadata, IoError>> + Send + '_ {
        let deadline = io_deadline();
        scope_io(deadline, self.file_metadata_inner(deadline))
    }

    pub fn file_metadata_sync(&self) -> exn::Result<ObjectReadMetadata, IoError> {
        let reader = self.clone();
        run_io(async move { reader.file_metadata().await })
    }

    async fn file_metadata_inner(
        &self,
        deadline: QueryDeadline,
    ) -> exn::Result<ObjectReadMetadata, IoError> {
        before_deadline(deadline, async {
            if let Some(metadata) = self.pinned {
                self.store.authorize_read(&self.location)?;
                return Ok(metadata);
            }
            self.store.file_metadata(&self.location).await
        })
        .await
    }

    pub fn read_range(
        &self,
        start: u64,
        len: usize,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        self.read_range_with_hint(start, len, self.default_hint)
    }

    pub fn read_range_sync(&self, start: u64, len: usize) -> exn::Result<Bytes, IoError> {
        self.read_range_with_hint_sync(start, len, self.default_hint)
    }

    pub fn read_range_with_hint(
        &self,
        start: u64,
        len: usize,
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        let deadline = io_deadline();
        let budget = self.budget();
        scope_io(
            deadline,
            self.read_range_inner(ByteRange::new(start, len), hint, deadline, budget),
        )
    }

    pub fn read_range_with_hint_sync(
        &self,
        start: u64,
        len: usize,
        hint: CacheHint,
    ) -> exn::Result<Bytes, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        run_io(async move {
            reader
                .read_range_inner(ByteRange::new(start, len), hint, deadline, budget)
                .await
        })
    }

    pub fn read_ranges<'a>(
        &'a self,
        ranges: &'a [ByteRange],
    ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
        self.read_ranges_with_hint(ranges, self.default_hint)
    }

    pub fn read_ranges_sync(&self, ranges: &[ByteRange]) -> exn::Result<Vec<Bytes>, IoError> {
        self.read_ranges_with_hint_sync(ranges, self.default_hint)
    }

    pub fn read_ranges_with_hint<'a>(
        &'a self,
        ranges: &'a [ByteRange],
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Vec<Bytes>, IoError>> + Send + 'a {
        let deadline = io_deadline();
        let budget = self.budget();
        scope_io(
            deadline,
            self.read_ranges_inner(ranges, hint, deadline, budget),
        )
    }

    pub fn read_ranges_with_hint_sync(
        &self,
        ranges: &[ByteRange],
        hint: CacheHint,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        let ranges = ranges.to_vec();
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        run_io(async move {
            reader
                .read_ranges_inner(&ranges, hint, deadline, budget)
                .await
        })
    }

    pub fn read_all(&self) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        self.read_all_with_hint(self.default_hint)
    }

    pub fn read_all_sync(&self) -> exn::Result<Bytes, IoError> {
        self.read_all_with_hint_sync(self.default_hint)
    }

    pub fn read_all_with_hint(
        &self,
        hint: CacheHint,
    ) -> impl Future<Output = exn::Result<Bytes, IoError>> + Send + '_ {
        let deadline = io_deadline();
        let budget = self.budget();
        scope_io(deadline, self.read_all_inner(hint, deadline, budget))
    }

    pub fn read_all_with_hint_sync(&self, hint: CacheHint) -> exn::Result<Bytes, IoError> {
        let deadline = io_deadline();
        let budget = self.budget();
        let reader = self.clone();
        run_io(async move { reader.read_all_inner(hint, deadline, budget).await })
    }

    /// Opens a buffered stream at the beginning of the object.
    pub fn stream(&self) -> exn::Result<CachedObjectStream, IoError> {
        let (reader, length) = self.for_stream()?;
        Ok(CachedObjectStream::new(reader, length))
    }

    /// Opens a Parquet chunk reader with the current object length.
    pub fn chunk_reader(&self) -> exn::Result<CachedChunkReader, IoError> {
        let (reader, length) = self.for_stream()?;
        Ok(CachedChunkReader::new(reader, length))
    }

    fn for_stream(&self) -> exn::Result<(Self, u64), IoError> {
        let metadata = self.file_metadata_sync()?;
        let mut reader = self.clone().with_pinned_metadata(metadata);
        if let Some(current) = ScanByteBudget::current_entered() {
            reader.captured_budget = current;
        }
        Ok((reader, metadata.length))
    }

    fn budget(&self) -> ScanByteBudget {
        match &self.scan_budget {
            ScanBudgetMode::Ambient => {
                ScanByteBudget::current_entered().unwrap_or_else(|| self.captured_budget.clone())
            }
            ScanBudgetMode::Explicit(budget) => budget.clone(),
            ScanBudgetMode::Disabled => ScanByteBudget::default(),
        }
    }

    async fn read_range_inner(
        &self,
        range: ByteRange,
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Bytes, IoError> {
        range.checked_end()?;
        before_deadline(deadline, async {
            if range.len == 0 {
                self.store.authorize_read(&self.location)?;
                if let Some(expected) = self.pinned {
                    verify_pinned_ranges(std::slice::from_ref(&range), expected)?;
                }
                return Ok(Bytes::new());
            }
            budget.charge(range.len)?;
            let bytes = if let Some(expected) = self.pinned {
                let ranges = [range];
                let mut buffers = self
                    .store
                    .get_ranges_pinned_with_hint(
                        &self.location,
                        &ranges,
                        self.read_options.coalesce,
                        hint,
                        expected,
                    )
                    .await?;
                validate_range_batch(&ranges, &buffers)?;
                buffers.pop().expect("validated range batch")
            } else {
                self.store
                    .get_with_hint(&self.location, range.start, range.len, hint)
                    .await?
            };
            validate_range_len(range, bytes.len())?;
            self.bytes_read
                .fetch_add(range.len as u64, Ordering::Relaxed);
            Ok(bytes)
        })
        .await
    }

    async fn read_ranges_inner(
        &self,
        ranges: &[ByteRange],
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let mut nonempty = 0;
        let mut total = 0usize;
        for &range in ranges {
            range.checked_end()?;
            nonempty += usize::from(range.len != 0);
            total = total
                .checked_add(range.len)
                .ok_or_else(|| IoError::overflow("Logical range byte count overflow"))?;
        }
        before_deadline(deadline, async {
            if nonempty == 0 || nonempty != ranges.len() {
                self.store.authorize_read(&self.location)?;
                if let Some(expected) = self.pinned {
                    verify_pinned_ranges(ranges, expected)?;
                }
            }
            if nonempty == 0 {
                return Ok(vec![Bytes::new(); ranges.len()]);
            }
            let filtered;
            let requested = if nonempty == ranges.len() {
                ranges
            } else {
                filtered = ranges
                    .iter()
                    .copied()
                    .filter(|range| range.len != 0)
                    .collect::<Vec<_>>();
                &filtered
            };
            budget.charge(total)?;
            let buffers = if let Some(expected) = self.pinned {
                self.store
                    .get_ranges_pinned_with_hint(
                        &self.location,
                        requested,
                        self.read_options.coalesce,
                        hint,
                        expected,
                    )
                    .await?
            } else {
                self.store
                    .get_ranges_coalesced_with_hint(
                        &self.location,
                        requested,
                        self.read_options.coalesce,
                        hint,
                    )
                    .await?
            };
            validate_range_batch(requested, &buffers)?;
            self.bytes_read.fetch_add(total as u64, Ordering::Relaxed);
            if nonempty == ranges.len() {
                return Ok(buffers);
            }
            let mut buffers = buffers.into_iter();
            Ok(ranges
                .iter()
                .map(|range| {
                    if range.len == 0 {
                        Bytes::new()
                    } else {
                        buffers.next().expect("validated range batch")
                    }
                })
                .collect())
        })
        .await
    }

    async fn read_all_inner(
        &self,
        hint: CacheHint,
        deadline: QueryDeadline,
        budget: ScanByteBudget,
    ) -> exn::Result<Bytes, IoError> {
        let metadata = self.file_metadata_inner(deadline).await?;
        let len = usize::try_from(metadata.length)
            .map_err(|_| IoError::overflow("Object length exceeds addressable size"))?;
        if let Some(max) = self
            .read_options
            .max_read_all_bytes
            .filter(|max| len > *max)
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Object length {len} exceeds full-read limit {max}"
            )));
        }
        self.clone()
            .with_pinned_metadata(metadata)
            .read_range_inner(ByteRange::new(0, len), hint, deadline, budget)
            .await
    }
}

/// Buffered, seekable synchronous stream backed by logical range reads.
pub struct CachedObjectStream {
    reader: CachedObjectReader,
    file_len: u64,
    position: u64,
    buffer: Bytes,
}

impl CachedObjectStream {
    pub fn new(reader: CachedObjectReader, file_len: u64) -> Self {
        Self {
            reader,
            file_len,
            position: 0,
            buffer: Bytes::new(),
        }
    }
}

fn stream_error(error: exn::Exn<IoError>) -> io::Error {
    io::Error::other((*error).clone())
}

impl Read for CachedObjectStream {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let buffered = self.fill_buf()?;
        let count = buffered.len().min(out.len());
        out[..count].copy_from_slice(&buffered[..count]);
        self.consume(count);
        Ok(count)
    }
}

impl BufRead for CachedObjectStream {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.buffer.is_empty() && self.position < self.file_len {
            let budget = self.reader.budget();
            // Object length is already known. Refill within the allowance, or request one byte
            // at exhaustion so the budget rejects the refill before issuing a GET.
            let cap = budget.remaining().map_or(u64::MAX, |left| left.max(1));
            let len = (self.file_len - self.position)
                .min(self.reader.read_options.stream_buffer_bytes.max(1) as u64)
                .min(cap) as usize;
            let deadline = io_deadline();
            let reader = self.reader.clone();
            let pos = self.position;
            let hint = self.reader.default_hint;
            self.buffer = run_io(async move {
                reader
                    .read_range_inner(ByteRange::new(pos, len), hint, deadline, budget)
                    .await
            })
            .map_err(stream_error)?;
        }
        Ok(&self.buffer)
    }

    fn consume(&mut self, count: usize) {
        let count = count.min(self.buffer.len());
        self.buffer = self.buffer.slice(count..);
        self.position += count as u64;
    }
}

impl Seek for CachedObjectStream {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let next = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(offset) => self.file_len.checked_add_signed(offset),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Invalid object seek"))?;

        if let Some(offset) = next
            .checked_sub(self.position)
            .filter(|offset| *offset <= self.buffer.len() as u64)
        {
            self.consume(offset as usize);
        } else {
            self.buffer = Bytes::new();
            self.position = next;
        }
        Ok(next)
    }
}

/// Parquet's synchronous chunk interface over a cached object.
#[derive(Clone, Debug)]
pub struct CachedChunkReader {
    reader: CachedObjectReader,
    file_len: u64,
}

impl CachedChunkReader {
    pub fn new(reader: CachedObjectReader, file_len: u64) -> Self {
        Self { reader, file_len }
    }
}

impl Length for CachedChunkReader {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for CachedChunkReader {
    type T = CachedObjectStream;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.file_len {
            return Err(ParquetError::EOF(format!(
                "Chunk start {start} exceeds object length {}",
                self.file_len
            )));
        }
        let mut stream = CachedObjectStream::new(self.reader.clone(), self.file_len);
        stream.position = start;
        Ok(stream)
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let range = ByteRange::new(start, length);
        if range.end().is_none_or(|end| end > self.file_len) {
            return Err(ParquetError::EOF(format!(
                "Chunk range {range:?} exceeds object length {}",
                self.file_len
            )));
        }
        self.reader
            .read_range_sync(start, length)
            .map_err(|error| ParquetError::External(Box::new((*error).clone())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use goose_ir::ErrorCode;
    use goose_ir::GlobalContext;
    use parquet::arrow::ArrowWriter;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    use super::*;
    use crate::BoxFuture;
    use crate::CacheSettings;
    use crate::CachingObjectStore;
    use crate::caching::close_process_cache;
    use crate::caching::install_process_cache;

    struct ProbeStore {
        data: Bytes,
        heads: AtomicUsize,
        gets: AtomicUsize,
        auth_checks: AtomicUsize,
        deny: bool,
        short: bool,
        stall: bool,
        version: AtomicU64,
        change_version_on_get: bool,
        context: Option<Arc<GlobalContext>>,
    }

    impl Default for ProbeStore {
        fn default() -> Self {
            Self {
                data: Bytes::from_static(b"abcdef"),
                heads: 0.into(),
                gets: 0.into(),
                auth_checks: 0.into(),
                deny: false,
                short: false,
                stall: false,
                version: 7.into(),
                change_version_on_get: false,
                context: None,
            }
        }
    }

    impl ObjectStore for ProbeStore {
        fn authorize_read(&self, _: &str) -> exn::Result<(), IoError> {
            self.auth_checks.fetch_add(1, Ordering::Relaxed);
            if self.deny {
                exn::bail!(IoError::access_denied("Read denied by fixture"));
            }
            Ok(())
        }

        fn version_lease_ttl(&self, _: &str) -> Option<Duration> {
            Some(Duration::from_secs(60))
        }

        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
            Box::pin(async move {
                let length = self.file_len(key).await?;
                Ok(Some((length, self.version.load(Ordering::Relaxed))))
            })
        }

        fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            Box::pin(async move {
                self.authorize_read(key)?;
                self.heads.fetch_add(1, Ordering::Relaxed);
                Ok(self.data.len() as u64)
            })
        }

        fn get_range<'a>(
            &'a self,
            key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async move {
                self.authorize_read(key)?;
                self.gets.fetch_add(1, Ordering::Relaxed);
                if self.change_version_on_get {
                    self.version.fetch_add(1, Ordering::Relaxed);
                }
                tokio::task::yield_now().await;
                if let Some(context) = &self.context {
                    assert!(Arc::ptr_eq(context, &GlobalContext::current()));
                }
                if self.stall {
                    std::future::pending::<()>().await;
                }
                let start = start as usize;
                let end = start
                    + if self.short {
                        len.saturating_sub(1)
                    } else {
                        len
                    };
                if end > self.data.len() {
                    exn::bail!(IoError::transport("Fixture cannot satisfy range"));
                }
                Ok(self.data.slice(start..end))
            })
        }
    }

    #[test]
    fn synchronous_metadata_and_reads_share_a_success_counter() {
        let store = Arc::new(ProbeStore::default());
        let counter = Arc::new(AtomicU64::new(5));
        let reader = CachedObjectReader::new(store.clone(), "fixture")
            .with_shared_bytes_read(counter.clone());
        assert_eq!(store.heads.load(Ordering::Relaxed), 0);
        assert_eq!(reader.file_len_sync().unwrap(), 6);
        assert_eq!(reader.version_sync().unwrap(), Some((6, 7)));
        assert_eq!(
            reader.file_metadata_sync().unwrap(),
            ObjectReadMetadata {
                length: 6,
                version: Some(7),
            }
        );
        let ranges = [
            ByteRange::new(3, 2),
            ByteRange::new(u64::MAX, 0),
            ByteRange::new(0, 2),
            ByteRange::new(3, 2),
        ];
        assert_eq!(
            reader.read_ranges_sync(&ranges).unwrap(),
            [b"de".as_slice(), b"", b"ab", b"de"].map(Bytes::from_static)
        );
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
        assert_eq!(reader.clone().read_all_sync().unwrap(), "abcdef");
        assert_eq!(reader.bytes_read(), 17);
        assert_eq!(counter.load(Ordering::Relaxed), 17);
    }

    #[test]
    fn zero_reads_authorize_and_invalid_requests_leave_counters_unchanged() {
        let store = Arc::new(ProbeStore {
            deny: true,
            ..Default::default()
        });
        let reader = CachedObjectReader::new(store.clone(), "fixture");
        for result in [
            reader.read_range_sync(u64::MAX, 0).map(|_| ()),
            reader.read_ranges_sync(&[]).map(|_| ()),
            reader
                .read_ranges_sync(&[ByteRange::new(u64::MAX, 0)])
                .map(|_| ()),
        ] {
            assert_eq!(result.unwrap_err().code, ErrorCode::AccessDenied);
        }
        assert_eq!(store.auth_checks.load(Ordering::Relaxed), 3);
        assert_eq!(
            reader.read_range_sync(u64::MAX, 1).unwrap_err().code,
            ErrorCode::Overflow
        );
        assert_eq!(
            reader
                .read_ranges_sync(&[ByteRange::new(0, usize::MAX), ByteRange::new(0, 1)])
                .unwrap_err()
                .code,
            ErrorCode::Overflow
        );
        assert_eq!(reader.bytes_read(), 0);
        assert_eq!(store.gets.load(Ordering::Relaxed), 0);
        assert_eq!(store.heads.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn zero_byte_object_read_uses_metadata_and_authorization_without_a_get() {
        let store = Arc::new(ProbeStore {
            data: Bytes::new(),
            ..Default::default()
        });
        let reader = CachedObjectReader::new(store.clone(), "empty");
        assert!(reader.read_all_sync().unwrap().is_empty());
        assert_eq!(store.heads.load(Ordering::Relaxed), 1);
        assert_eq!(store.gets.load(Ordering::Relaxed), 0);
        assert_eq!(reader.bytes_read(), 0);
    }

    #[test]
    fn short_reads_and_full_read_caps_do_not_count_successful_bytes() {
        let store = Arc::new(ProbeStore {
            short: true,
            ..Default::default()
        });
        let reader =
            CachedObjectReader::new(store.clone(), "fixture").with_read_options(ReadOptions {
                max_read_all_bytes: Some(5),
                ..Default::default()
            });
        assert_eq!(
            reader.read_all_sync().unwrap_err().code,
            ErrorCode::InvalidSql
        );
        assert_eq!(store.heads.load(Ordering::Relaxed), 1);
        assert_eq!(store.gets.load(Ordering::Relaxed), 0);
        assert_eq!(
            reader.read_range_sync(0, 3).unwrap_err().code,
            ErrorCode::Transport
        );
        assert_eq!(
            reader
                .read_ranges_sync(&[ByteRange::new(0, 2), ByteRange::new(3, 1)])
                .unwrap_err()
                .code,
            ErrorCode::Transport
        );
        assert_eq!(reader.bytes_read(), 0);
    }

    #[tokio::test]
    async fn async_captures_caller_context_and_budget_before_poll() {
        let context = GlobalContext::isolated().build();
        let store = Arc::new(ProbeStore {
            context: Some(context.clone()),
            ..Default::default()
        });
        let reader = CachedObjectReader::new(store.clone(), "fixture");
        let budget = ScanByteBudget::new(Some(2));
        let deferred = {
            let _context = context.enter();
            let _budget = budget.enter();
            reader.read_range(0, 2)
        };
        assert_eq!(deferred.await.unwrap(), "ab");
        assert_eq!(budget.remaining(), Some(0));
        let denied = {
            let _context = context.enter();
            let _budget = budget.enter();
            reader.read_all()
        };
        assert_eq!(denied.await.unwrap_err().code, ErrorCode::InvalidSql);
        assert_eq!(store.heads.load(Ordering::Relaxed), 1);
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn current_thread_sync_bridge_inherits_runtime_context_and_budget() {
        let context = GlobalContext::isolated().build();
        let store = Arc::new(ProbeStore {
            context: Some(context.clone()),
            ..Default::default()
        });
        let reader = CachedObjectReader::new(store.clone(), "fixture");
        let _context = context.enter();
        let ambient = ScanByteBudget::new(Some(1));
        let _budget = ambient.enter();
        assert_eq!(reader.read_range_sync(1, 1).unwrap(), "b");
        assert_eq!(ambient.remaining(), Some(0));
        assert_eq!(
            reader.read_range_sync(0, 1).unwrap_err().code,
            ErrorCode::InvalidSql
        );
        let explicit = ScanByteBudget::new(Some(3));
        let reader = reader.with_scan_byte_budget(explicit.clone());
        assert_eq!(reader.read_range_sync(2, 3).unwrap(), "cde");
        assert_eq!(explicit.remaining(), Some(0));
        let reader = reader.without_scan_byte_budget();
        assert_eq!(reader.read_all_sync().unwrap(), "abcdef");
        assert_eq!(reader.bytes_read(), 10);
        assert_eq!(store.gets.load(Ordering::Relaxed), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_thread_runtime_supports_sync_and_async_variants() {
        let reader = CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture");
        assert_eq!(reader.file_len().await.unwrap(), 6);
        assert_eq!(reader.version().await.unwrap(), Some((6, 7)));
        assert_eq!(reader.file_metadata().await.unwrap().length, 6);
        let pair = [ByteRange::new(2, 2), ByteRange::new(0, 1)];
        assert_eq!(
            reader.read_ranges(&pair).await.unwrap(),
            vec![Bytes::from_static(b"cd"), Bytes::from_static(b"a")]
        );
        assert_eq!(reader.read_range_sync(1, 3).unwrap(), "bcd");
    }

    #[tokio::test]
    async fn expired_and_inflight_deadlines_cancel_reads() {
        let store = Arc::new(ProbeStore {
            stall: true,
            ..Default::default()
        });
        let reader = CachedObjectReader::new(store.clone(), "fixture");
        let budget = ScanByteBudget::new(Some(5));
        let context = GlobalContext::isolated().unix_micros(10).build();
        let deferred = {
            let _context = context.enter();
            let _budget = budget.enter();
            let _deadline = QueryDeadline::after_ms(Some(0)).enter();
            assert_eq!(
                reader.read_range_sync(u64::MAX, 1).unwrap_err().code,
                ErrorCode::Overflow
            );
            assert_eq!(
                reader.read_range_sync(0, 0).unwrap_err().code,
                ErrorCode::Cancelled
            );
            assert_eq!(
                reader.file_len_sync().unwrap_err().code,
                ErrorCode::Cancelled
            );
            let pinned = reader.clone().with_pinned_metadata(ObjectReadMetadata {
                length: 6,
                version: Some(7),
            });
            assert_eq!(
                pinned.file_len_sync().unwrap_err().code,
                ErrorCode::Cancelled
            );
            assert_eq!(
                pinned.version_sync().unwrap_err().code,
                ErrorCode::Cancelled
            );
            assert_eq!(
                pinned.file_metadata_sync().unwrap_err().code,
                ErrorCode::Cancelled
            );
            reader.read_range(0, 1)
        };
        assert_eq!(deferred.await.unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(budget.remaining(), Some(5));
        assert_eq!(store.gets.load(Ordering::Relaxed), 0);
        assert_eq!(store.heads.load(Ordering::Relaxed), 0);
        assert_eq!(store.auth_checks.load(Ordering::Relaxed), 0);
        let stalled = {
            let _context = context.enter();
            let _budget = budget.enter();
            let _deadline = QueryDeadline::after_ms(Some(20)).enter();
            reader.read_range(0, 2)
        };
        assert_eq!(stalled.await.unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(budget.remaining(), Some(3));
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
        assert_eq!(reader.bytes_read(), 0);
    }

    #[test]
    fn stream_seeks_and_preserves_typed_budget_errors() {
        let store = Arc::new(ProbeStore::default());
        let budget = ScanByteBudget::new(Some(4));
        let reader = CachedObjectReader::new(store.clone(), "fixture")
            .with_scan_byte_budget(budget.clone())
            .with_read_options(ReadOptions {
                stream_buffer_bytes: 3,
                ..Default::default()
            });
        let mut stream = reader.stream().unwrap();
        assert_eq!(
            stream.seek(SeekFrom::Current(-1)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(stream.fill_buf().unwrap(), b"abc");
        stream.consume(1);
        assert_eq!(stream.seek(SeekFrom::Current(1)).unwrap(), 2);
        assert_eq!(stream.fill_buf().unwrap(), b"c");
        assert_eq!(stream.stream_position().unwrap(), 2);
        assert_eq!(stream.seek(SeekFrom::End(-2)).unwrap(), 4);
        assert_eq!(stream.fill_buf().unwrap(), b"e");
        let mut byte = [0];
        stream.read_exact(&mut byte).unwrap();
        assert_eq!(byte, *b"e");
        let error = stream.read(&mut byte).unwrap_err();
        assert_eq!(
            error
                .get_ref()
                .unwrap()
                .downcast_ref::<IoError>()
                .unwrap()
                .code,
            ErrorCode::InvalidSql
        );
        assert_eq!(store.gets.load(Ordering::Relaxed), 2);
        assert_eq!(reader.bytes_read(), 4);
        assert_eq!(budget.remaining(), Some(0));
        assert_eq!(stream.seek(SeekFrom::Start(12)).unwrap(), 12);
        assert_eq!(stream.read(&mut byte).unwrap(), 0);
    }

    #[test]
    fn ambient_budget_survives_reader_creation_and_refreshes_for_an_active_query() {
        let captured = ScanByteBudget::new(Some(2));
        let reader = {
            let _budget = captured.enter();
            CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture")
        };
        assert_eq!(reader.read_range_sync(0, 1).unwrap(), "a");
        let active = ScanByteBudget::new(Some(3));
        let (mut stream, chunks) = {
            let _budget = active.enter();
            (reader.stream().unwrap(), reader.chunk_reader().unwrap())
        };
        assert_eq!(chunks.get_bytes(4, 2).unwrap(), "ef");
        assert_eq!(stream.fill_buf().unwrap(), b"a");
        assert_eq!(active.remaining(), Some(0));
        assert_eq!(captured.remaining(), Some(1));
        assert_eq!(reader.read_range_sync(1, 1).unwrap(), "b");
        assert_eq!(captured.remaining(), Some(0));
    }

    #[test]
    fn unlimited_query_overrides_exhausted_captured_budget_and_refreshes_streams() {
        let tight = ScanByteBudget::new(Some(1));
        let reader = {
            let _scope = tight.enter();
            let reader = CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture");
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        assert!(ScanByteBudget::current_entered().is_none());
                        assert_eq!(reader.read_range_sync(0, 1).unwrap(), "a");
                        assert_eq!(
                            reader.read_range_sync(0, 1).unwrap_err().code,
                            ErrorCode::InvalidSql
                        );
                    })
                    .join()
                    .unwrap();
            });
            reader
        };
        assert_eq!(tight.remaining(), Some(0));
        let (mut stream, chunk) = {
            let _scope = ScanByteBudget::new(None).enter();
            assert!(ScanByteBudget::current_entered().is_some());
            assert_eq!(reader.read_all_sync().unwrap(), "abcdef");
            (reader.stream().unwrap(), reader.chunk_reader().unwrap())
        };
        std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    assert_eq!(stream.fill_buf().unwrap(), b"abcdef");
                    assert_eq!(chunk.get_bytes(1, 2).unwrap(), "bc");
                })
                .join()
                .unwrap();
        });
        assert_eq!(
            reader.read_all_sync().unwrap_err().code,
            ErrorCode::InvalidSql
        );
    }

    #[test]
    fn streams_and_chunks_reject_same_length_local_replacements() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("source");
        let replacement = dir.join("new");
        std::fs::write(&file, b"abcdef").unwrap();
        let reader = CachedObjectReader::open(file.to_str().unwrap(), Default::default())
            .unwrap()
            .with_read_options(ReadOptions {
                stream_buffer_bytes: 2,
                ..Default::default()
            });
        let mut stream = reader.stream().unwrap();
        let chunk = reader.chunk_reader().unwrap();
        assert_eq!(stream.fill_buf().unwrap(), b"ab");
        stream.consume(2);
        assert_eq!(chunk.get_bytes(0, 2).unwrap(), "ab");
        std::fs::write(&replacement, b"123456").unwrap();
        std::fs::rename(replacement, &file).unwrap();
        let stream_failure = stream.fill_buf().unwrap_err();
        let ParquetError::External(chunk_failure) = chunk.get_bytes(2, 2).unwrap_err() else {
            panic!("expected a typed chunk error");
        };
        assert_eq!(
            stream_failure
                .get_ref()
                .unwrap()
                .downcast_ref::<IoError>()
                .unwrap()
                .code,
            ErrorCode::CasConflict
        );
        assert_eq!(
            chunk_failure.downcast_ref::<IoError>().unwrap().code,
            ErrorCode::CasConflict
        );
        assert_eq!(reader.read_all_sync().unwrap(), "123456");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn pinned_cache_fill_rejects_version_changes_without_unpinned_fallback() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let store = Arc::new(ProbeStore {
            change_version_on_get: true,
            ..Default::default()
        });
        let cache = Arc::new(
            CachingObjectStore::open(&dir, &cache_settings(), store.clone())
                .await
                .unwrap(),
        );
        let reader = CachedObjectReader::new(cache.clone(), "fixture");
        let metadata = reader.file_metadata().await.unwrap();
        let reader = reader.with_pinned_metadata(metadata);
        assert_eq!(
            reader.read_all().await.unwrap_err().code,
            ErrorCode::CasConflict
        );
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
        assert_eq!(
            reader.read_range(0, 1).await.unwrap_err().code,
            ErrorCode::CasConflict
        );
        assert_eq!(
            reader.read_range(5, 2).await.unwrap_err().code,
            ErrorCode::CasConflict
        );
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
        assert!(reader.read_range(6, 0).await.unwrap().is_empty());
        assert_eq!(
            reader.read_range(7, 0).await.unwrap_err().code,
            ErrorCode::CasConflict
        );
        assert_eq!(
            reader
                .read_ranges(&[ByteRange::new(0, 1), ByteRange::new(7, 0)])
                .await
                .unwrap_err()
                .code,
            ErrorCode::CasConflict
        );
        drop(reader);
        cache.close_warm().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn coalesced_hints_open_separate_cache_tiers_and_full_reads_reuse_the_lease() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let store = Arc::new(ProbeStore::default());
        let cache = Arc::new(
            CachingObjectStore::open(&dir, &cache_settings(), store.clone())
                .await
                .unwrap(),
        );
        let reader = CachedObjectReader::new(cache.clone(), "fixture");
        assert!(reader.read_range(u64::MAX, 0).await.unwrap().is_empty());
        assert_eq!(cache.stats().unwrap().startup_mode, "Unopened");
        assert_eq!(store.heads.load(Ordering::Relaxed), 0);
        let ranges = [ByteRange::new(2, 1), ByteRange::new(0, 2)];
        for _ in 0..2 {
            assert_eq!(
                reader
                    .read_ranges_with_hint(&ranges, CacheHint::HotMetadata)
                    .await
                    .unwrap(),
                vec![Bytes::from_static(b"c"), Bytes::from_static(b"ab")]
            );
        }
        assert!(dir.join("metadata.cache").exists());
        assert!(!dir.join("blocks.cache").exists());
        assert_eq!(store.gets.load(Ordering::Relaxed), 1);
        // The cache verifies the stable version once after each origin fill.
        assert_eq!(store.heads.load(Ordering::Relaxed), 2);
        for _ in 0..2 {
            assert_eq!(reader.read_all().await.unwrap(), "abcdef");
        }
        assert!(dir.join("blocks.cache").exists());
        assert_eq!(store.gets.load(Ordering::Relaxed), 2);
        // Pinned fills check the origin before and after the GET, then lease the metadata.
        assert_eq!(store.heads.load(Ordering::Relaxed), 4);
        assert_eq!(reader.bytes_read(), 18);
        cache.close_warm().await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn local_public_constructor_leaves_process_cache_unopened() {
        let context = GlobalContext::isolated().build();
        let _context = context.enter();
        let dir = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let local = dir.join("fixture");
        std::fs::write(&local, b"local").unwrap();
        let cache_dir = dir.join("cache");
        let cache = Arc::new(
            CachingObjectStore::open(
                &cache_dir,
                &cache_settings(),
                Arc::new(ProbeStore::default()),
            )
            .await
            .unwrap(),
        );
        install_process_cache(cache.clone()).unwrap();
        let reader = CachedObjectReader::open_with_secrets(
            local.to_str().unwrap(),
            &SecretRegistry::default(),
            &LocationPolicy::confined(vec![dir.canonicalize().unwrap()]),
            true,
        )
        .unwrap();
        assert_eq!(reader.read_all().await.unwrap(), "local");
        let (len, version) = reader.version().await.unwrap().unwrap();
        assert_eq!(
            reader.file_metadata().await.unwrap(),
            ObjectReadMetadata {
                length: len,
                version: Some(version)
            }
        );
        assert_eq!(reader.bytes_read(), 5);
        let stats = cache.stats().unwrap();
        assert_eq!(stats.startup_mode, "Unopened");
        assert_eq!(stats.peak_disk_bytes, 0);
        assert!(!cache_dir.exists());
        close_process_cache().await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn cache_settings() -> CacheSettings {
        CacheSettings {
            cache_disk_bytes: 32 << 20,
            cache_l1_bytes: 2 << 20,
            cache_memory_bytes: 96 << 20,
            ..Default::default()
        }
    }

    #[test]
    fn constructor_checks_location_and_debug_redacts() {
        let confined = LocationPolicy::confined(Vec::new());
        for denied in ["http://127.0.0.1/object", "/outside/root"] {
            let credentials = StorageCredentials::default().with_location_policy(confined.clone());
            assert_eq!(
                CachedObjectReader::open(denied, credentials)
                    .unwrap_err()
                    .code,
                ErrorCode::AccessDenied
            );
        }
        let reader = CachedObjectReader::new(
            Arc::new(ProbeStore::default()),
            "https://fixture-user:fixture-password@example.test/path?fixture-query#fixture-fragment",
        );
        let debug = format!("{reader:?}");
        assert!(debug.contains("https://example.test/path"));
        assert!(!debug.contains("fixture-"));
        assert!(
            CachedObjectReader::open(
                "https://example.test/object?signature=fixture",
                StorageCredentials::default()
            )
            .is_ok()
        );
    }

    #[test]
    fn parquet_can_decode_with_the_cached_chunk_reader() {
        let batch = RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
        )])
        .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        let data = Bytes::from(writer.into_inner().unwrap());
        let reader = CachedObjectReader::new(
            Arc::new(ProbeStore {
                data: data.clone(),
                ..Default::default()
            }),
            "fixture",
        );
        let chunks = reader.chunk_reader().unwrap();
        assert_eq!(chunks.len(), data.len() as u64);
        assert_eq!(chunks.get_bytes(0, 4).unwrap(), "PAR1");
        assert!(matches!(
            chunks.get_bytes(chunks.len(), 1),
            Err(ParquetError::EOF(_))
        ));
        let parquet = SerializedFileReader::new(chunks).unwrap();
        assert_eq!(parquet.metadata().file_metadata().num_rows(), 3);
        assert_eq!(parquet.get_row_iter(None).unwrap().count(), 3);
    }
}
