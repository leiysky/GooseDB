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

//! OpenDAL-backed object-store shuffle implementation for NAT/WAN-safe multi-stage shuffles.

use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;
use parking_lot::Mutex;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::opendal_store::OpenDalObjectStore;
use crate::ObjectStore;

/// Immutable attempt segments and their committed index and response.
#[derive(Clone)]
pub struct OpenDalShuffleStore {
    observer: Option<goose_vector::source::ShuffleRequestObserver>,
    root_uri: String,
    store: Arc<OpenDalObjectStore>,
    io: Arc<crate::IoGlobalContext>,
    cancelled: Option<Arc<AtomicBool>>,
    read_latency: Arc<Mutex<[RangeLatency; 2]>>,
    attempts: Arc<Mutex<std::collections::HashMap<u64, Vec<ShuffleSegmentId>>>>,
}

impl OpenDalShuffleStore {
    pub fn open(shuffle_uri: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        crate::storage_provider::ensure_wire_chunk_compression();
        let trimmed = shuffle_uri.trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            exn::bail!(IoError::invalid_sql("Shuffle URI must not be empty"));
        }
        let io = crate::IoGlobalContext::current();
        let store = OpenDalObjectStore::from_uri(&trimmed, credentials)?
            .with_metrics(io.shuffle_metrics.clone());
        Ok(Self {
            root_uri: trimmed,
            store: Arc::new(store),
            observer: None,
            io,
            cancelled: None,
            read_latency: Default::default(),
            attempts: Default::default(),
        })
    }

    pub(crate) fn with_cancellation(mut self, cancelled: Option<Arc<AtomicBool>>) -> Self {
        self.cancelled = cancelled;
        self
    }

    // The worker signals this existing flag from CancelJob while the stage may be
    // blocked on admission or on a backend. Cleanup has its own deadline and scope.
    async fn while_active<T>(
        &self,
        future: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        let run = async {
            let Some(cancelled) = &self.cancelled else {
                return future.await;
            };
            let error = || IoError::new(ErrorCode::Cancelled, "Object shuffle job cancelled");
            if cancelled.load(Ordering::Acquire) {
                exn::bail!(error());
            }
            tokio::select! {
                biased;
                result = future => result,
                () = crate::object_store::wait_for_cancellation(cancelled) => Err(error().into()),
            }
        };
        if let Some(observer) = &self.observer {
            SHUFFLE_OBSERVER.scope(observer.clone(), run).await
        } else {
            run.await
        }
    }

    fn job_prefix(&self, job_id: u64) -> String {
        format!("{}/job_{job_id}", self.root_uri)
    }
}

tokio::task_local! {
    pub(crate) static SHUFFLE_OBSERVER: goose_vector::source::ShuffleRequestObserver;
    pub(crate) static UPLOAD_CANCEL: Arc<AtomicBool>;
    pub(crate) static ABORT_DEADLINE: goose_vector::QueryDeadline;
}

#[derive(Default)]
struct RangeLatency {
    recent: [u32; 32],
    completed: usize,
}
impl RangeLatency {
    fn observe(&mut self, start: fastant::Instant) {
        let i = self.completed % self.recent.len();
        self.recent[i] = u32::try_from(start.elapsed().as_millis()).unwrap_or(u32::MAX);
        self.completed = self.completed.wrapping_add(1);
    }
    fn p95(&self) -> Option<Duration> {
        let n = self.completed.min(self.recent.len());
        if n < 16 {
            return None;
        }
        let mut samples = self.recent;
        let (_, value, _) = samples[..n].select_nth_unstable((n * 95).div_ceil(100) - 1);
        Some(Duration::from_millis(u64::from((*value).max(25))))
    }
}

const PART_BYTES: usize = 5 << 20;

struct SegmentUpload<'a> {
    store: &'a OpenDalShuffleStore,
    data: String,
    writer: Option<opendal::Writer>,
}

impl SegmentUpload<'_> {
    fn write(&mut self, data: Option<Vec<u8>>) -> exn::Result<(), IoError> {
        let writer = self.writer.as_mut().expect("open segment");
        crate::block_on_io(async {
            let _permit = self
                .store
                .while_active(
                    self.store
                        .store
                        .admit_segment_part(&self.data, data.as_ref().map_or(0, Vec::len)),
                )
                .await?;
            // OpenDAL's retry layer takes ownership of its inner writer until
            // this call returns. Cancel its HTTP transfer, preserving the upload for abort.
            match data {
                Some(data) => writer.write(data).await,
                None => writer.close().await.map(|_| ()),
            }
            .map_err(|error| {
                crate::opendal_store::map_opendal_error(error, "write shuffle segment", &self.data)
            })
        })
    }
}

impl ShuffleSegmentWriter for SegmentUpload<'_> {
    fn append(&mut self, data: Vec<u8>) -> exn::Result<(), IoError> {
        self.write(Some(data))
    }
    fn finish(&mut self) -> exn::Result<(), IoError> {
        // A trailing byte also sends exactly one full data part through multipart.
        self.append(vec![0])?;
        self.write(None)?;
        self.writer.take();
        Ok(())
    }
}

impl Drop for SegmentUpload<'_> {
    fn drop(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            if crate::object_store::block_on_cleanup_io(
                ABORT_DEADLINE.scope(goose_vector::QueryDeadline::after_ms(Some(5000)), async {
                    tokio::time::timeout(Duration::from_secs(5), writer.abort()).await
                }),
            )
            .is_ok_and(|r| r.is_ok())
            {
                self.store
                    .io
                    .shuffle_metrics
                    .aborted_uploads
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl OpenDalShuffleStore {
    fn hedge_permit(&self, reads: u64) -> Option<asyncband::semaphore::SemaphorePermit<'_>> {
        let metrics = &self.io.shuffle_metrics;
        let now = crate::credentials::current_epoch_ms().max(0) as u64;
        if self.io.io_semaphore.available_permits() == 0
            || metrics.hedge_cooldown_until_ms.load(Ordering::Relaxed) > now
            || metrics.hedged_reads.load(Ordering::Relaxed) >= reads / 20
        {
            return None;
        }
        let seat = self.io.shuffle_hedge.try_acquire(1)?;
        if metrics.hedged_reads.load(Ordering::Relaxed) >= reads / 20 {
            return None;
        }
        metrics.hedged_reads.fetch_add(1, Ordering::Relaxed);
        Some(seat)
    }

    async fn read_hedged<F, Fut>(
        &self,
        uri: &str,
        len: usize,
        read: F,
    ) -> exn::Result<bytes::Bytes, IoError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = exn::Result<bytes::Bytes, IoError>>,
    {
        if crate::opendal_store::is_local_location(uri) {
            return read().await;
        }
        let group = usize::from(len > 64 << 10);
        let threshold = self.read_latency.lock()[group].p95();
        let started = fastant::Instant::now();
        let metrics = &self.io.shuffle_metrics;
        let reads = metrics
            .range_reads
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        let primary = read();
        tokio::pin!(primary);
        let result = if let Some(after) = threshold {
            tokio::select! {
                biased;
                done = &mut primary => done,
                () = tokio::time::sleep(after) => {
                    if let Some(_seat) = self.hedge_permit(reads) {
                        let backup = read();
                        tokio::pin!(backup);
                        tokio::select! {
                            biased;
                            result = &mut primary => match result {
                                Err(e) if e.code == ErrorCode::Transport => backup.await,
                                other => other,
                            },
                            result = &mut backup => match result {
                                Ok(bytes) => {
                                    metrics.hedge_wins.fetch_add(1, Ordering::Relaxed);
                                    Ok(bytes)
                                }
                                Err(e) if e.code == ErrorCode::Transport => primary.await,
                                other => other,
                            }
                        }
                    } else { primary.await }
                }
            }
        } else {
            primary.await
        };
        if result.is_ok() {
            self.read_latency.lock()[group].observe(started);
        }
        result
    }

    async fn read_segment_range(
        &self,
        uri: &str,
        start: u64,
        len: usize,
    ) -> exn::Result<bytes::Bytes, IoError> {
        self.read_hedged(uri, len, || self.store.get_range(uri, start, len))
            .await
    }

    async fn read_segment_prefix(
        &self,
        uri: &str,
        max_len: usize,
    ) -> exn::Result<bytes::Bytes, IoError> {
        self.read_hedged(uri, max_len, || self.store.get_prefix(uri, max_len))
            .await
    }

    fn segment_uri(&self, id: ShuffleSegmentId, index: bool) -> String {
        let ext = if index { "idx" } else { "seg" };
        if is_s3_express_uri(&self.root_uri) {
            // S3 Express directory buckets discourage hash entropy subdirectories.
            return format!(
                "{}/{:016x}-{:08x}.{ext}",
                self.job_prefix(id.job),
                id.attempt,
                id.fragment
            );
        }
        let hash = goose_ir::hash::hash_u64(id.attempt ^ u64::from(id.fragment));
        format!(
            "{}/{:02x}/{:016x}-{:08x}.{ext}",
            self.job_prefix(id.job),
            hash as u8,
            id.attempt,
            id.fragment
        )
    }
}

fn is_s3_express_uri(uri: &str) -> bool {
    let Some(rest) = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
    else {
        return false;
    };
    let bucket = rest.split('/').next().unwrap_or("");
    bucket.ends_with("--x-s3")
}

fn parse_index_len(header: &[u8]) -> exn::Result<u64, IoError> {
    let bytes = header
        .get(..8)
        .ok_or_else(|| IoError::data_corruption("Truncated shuffle manifest"))?;
    Ok(u64::from_le_bytes(bytes.try_into().expect("8-byte length")))
}

impl ShuffleStore for OpenDalShuffleStore {
    fn with_request_observer(
        &self,
        observer: goose_vector::source::ShuffleRequestObserver,
    ) -> Option<Arc<dyn ShuffleStore>> {
        Some(Arc::new(Self {
            observer: Some(observer),
            ..self.clone()
        }))
    }

    fn segment_block_bytes(&self) -> usize {
        if crate::opendal_store::is_local_location(&self.root_uri) {
            64 << 10
        } else {
            PART_BYTES
        }
    }

    fn segment_upload_concurrency(&self) -> usize {
        if crate::opendal_store::is_local_location(&self.root_uri) {
            1
        } else {
            4
        }
    }

    fn segment_stage_bytes(&self) -> usize {
        if crate::opendal_store::is_local_location(&self.root_uri) {
            0
        } else {
            32 << 20
        }
    }

    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        self.segment_writer_concurrent(id, 1)
    }

    fn segment_writer_concurrent(
        &self,
        id: ShuffleSegmentId,
        concurrency: usize,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        let data = self.segment_uri(id, false);
        let writer = crate::block_on_io(UPLOAD_CANCEL.scope(
            self.cancelled.clone().unwrap_or_default(),
            self.while_active(self.store.segment_writer(
                &data,
                self.segment_block_bytes(),
                concurrency.max(1),
            )),
        ))?;
        Ok(Box::new(SegmentUpload {
            store: self,
            data,
            writer: Some(writer),
        }))
    }

    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), IoError> {
        let len = bytes::Bytes::copy_from_slice(&(index.len() as u64).to_le_bytes());
        let manifest = opendal::Buffer::from(vec![len, index.into(), completion.into()]);
        crate::block_on_io(
            self.while_active(
                self.store
                    .publish_shuffle_manifest(&self.segment_uri(id, true), manifest),
            ),
        )?;
        self.io
            .shuffle_metrics
            .sealed_segments
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn completion(&self, id: ShuffleSegmentId, max_bytes: usize) -> exn::Result<Vec<u8>, IoError> {
        let index_len = self.segment_index_len(id)?;
        let uri = self.segment_uri(id, true);
        crate::block_on_io(self.while_active(async {
            let file_len = self.store.file_len(&uri).await?;
            let start = index_len
                .checked_add(8)
                .ok_or_else(|| IoError::data_corruption("Invalid shuffle completion offset"))?;
            let len = file_len
                .checked_sub(start)
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n > 0 && n <= max_bytes)
                .ok_or_else(|| IoError::data_corruption("Invalid shuffle completion length"))?;
            let bytes = self.read_segment_range(&uri, start, len).await?;
            if bytes.len() != len {
                exn::bail!(IoError::data_corruption("Truncated shuffle completion"));
            }
            Ok(bytes.into())
        }))
    }
    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, IoError> {
        let uri = self.segment_uri(id, true);
        let header = crate::block_on_io(self.while_active(self.read_segment_range(&uri, 0, 8)))?;
        parse_index_len(&header)
    }

    fn segment_index_prefix(
        &self,
        id: ShuffleSegmentId,
        prefix_bytes: usize,
    ) -> exn::Result<(u64, Vec<u8>), IoError> {
        let uri = self.segment_uri(id, true);
        let max_len = 8usize.saturating_add(prefix_bytes);
        let bytes = crate::block_on_io(self.while_active(self.read_segment_prefix(&uri, max_len)))?;
        let index_len = parse_index_len(&bytes)?;
        let available = bytes.len() - 8;
        let expected_prefix = usize::try_from(index_len)
            .unwrap_or(usize::MAX)
            .min(prefix_bytes);
        if available < expected_prefix {
            exn::bail!(IoError::data_corruption("Truncated shuffle manifest"));
        }
        Ok((index_len, bytes[8..8 + expected_prefix].to_vec()))
    }

    fn segment_coalesce_gap_bytes(&self) -> usize {
        if crate::opendal_store::is_local_location(&self.root_uri) {
            64 << 10
        } else {
            512 << 10
        }
    }

    fn segment_coalesce_max_amplification_pct(&self) -> u64 {
        if crate::opendal_store::is_local_location(&self.root_uri) {
            125
        } else {
            150
        }
    }
    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError> {
        let uri = self.segment_uri(id, index);
        let start = start
            .checked_add(if index { 8 } else { 0 })
            .ok_or_else(|| IoError::data_corruption("Invalid shuffle offset"))?;
        let bytes =
            crate::block_on_io(self.while_active(self.read_segment_range(&uri, start, len)))?;
        if bytes.len() != len {
            exn::bail!(IoError::data_corruption("Truncated shuffle segment range"));
        }
        Ok(bytes.into())
    }

    fn record_coalesced_ranges(&self, additional: usize) {
        if additional > 0 {
            self.io
                .shuffle_metrics
                .coalesced_ranges
                .fetch_add(additional as u64, Ordering::Relaxed);
        }
    }

    fn register_attempt(&self, id: ShuffleSegmentId) {
        self.attempts.lock().entry(id.job).or_default().push(id);
    }

    fn cleanup_job(&self, job: u64) -> exn::Result<(), IoError> {
        let prefix = self.job_prefix(job);
        let known = self.attempts.lock().remove(&job).unwrap_or_default();
        crate::object_store::block_on_cleanup_io(async {
            // The complete, private job directory is unlinked in one filesystem traversal.
            if crate::opendal_store::is_local_location(&prefix) {
                return self.store.cleanup_local_shuffle_dir(&prefix).await;
            }
            for batch in known.chunks(128) {
                let keys = batch
                    .iter()
                    .flat_map(|&id| [self.segment_uri(id, false), self.segment_uri(id, true)])
                    .collect::<Vec<_>>();
                self.store.delete_shuffle_objects(&prefix, &keys).await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::GlobalContext;
    use goose_ir::TenantTag;
    use goose_vector::QueryDeadline;
    use goose_vector::SinkRuntime;

    use super::*;

    #[test]
    fn ineligible_read_does_not_hold_the_host_hedge_permit() {
        let host = GlobalContext::builder_from_host().build();
        let io = Arc::new(crate::IoGlobalContext::default().with_io_concurrency(1));
        host.set_extension(io.clone());
        let _host = host.enter();
        let store = OpenDalShuffleStore::open("/tmp/shuffle", Default::default()).unwrap();
        let under_quota = store.hedge_permit(19);
        assert!(under_quota.is_none());
        io.shuffle_metrics
            .hedge_cooldown_until_ms
            .store(u64::MAX, Ordering::Relaxed);
        let cooling = store.hedge_permit(20);
        assert!(cooling.is_none());
        io.shuffle_metrics
            .hedge_cooldown_until_ms
            .store(0, Ordering::Relaxed);
        let occupied = io.io_semaphore.try_acquire(1).unwrap();
        assert!(store.hedge_permit(20).is_none());
        drop(occupied);
        let hedge = store.hedge_permit(20).unwrap();
        assert!(store.hedge_permit(40).is_none());
        drop(hedge);
        assert!(store.hedge_permit(20).is_none());
        assert!(store.hedge_permit(40).is_some());
    }

    #[test]
    fn query_shuffle_shares_host_slots_and_settles_reads_without_a_stat() {
        let host = GlobalContext::builder_from_host().build();
        let io = Arc::new(crate::IoGlobalContext::default().with_io_concurrency(1));
        host.set_extension(io.clone());
        let _host = host.enter();
        let tag = TenantTag::new("shuffle", 100).unwrap();
        let _tenant = tag.enter();
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let flag = Arc::new(AtomicBool::new(false));
        let store = crate::IoStorageProvider::default()
            .open_query_shuffle_store(dir.to_str().unwrap(), vec![], Some(flag.clone()))
            .unwrap()
            .unwrap();
        let payload = vec![21; 12288];
        let id = ShuffleSegmentId {
            job: 1,
            attempt: 2,
            fragment: 4,
        };
        let mut writer = store.segment_writer(id).unwrap();
        {
            let slots = crate::prefetch::global_io_semaphore();
            let _slot = slots.try_acquire(1).unwrap();
            let _deadline = QueryDeadline::after_ms(Some(25)).enter();
            assert_eq!(
                writer.append(payload.clone()).unwrap_err().code,
                ErrorCode::Cancelled
            );
            assert!(io
                .weighted_io
                .snapshot()
                .iter()
                .all(|s| s.active_refs == 0 && s.completed_ops == 0));
        }
        writer.append(payload.clone()).unwrap();
        writer.finish().unwrap();
        flag.store(true, Ordering::Release);
        assert_eq!(
            store.publish(id, vec![19; 24], vec![42]).unwrap_err().code,
            ErrorCode::Cancelled
        );
        flag.store(false, Ordering::Release);
        assert_eq!(
            store.completion(id, 128).unwrap_err().code,
            ErrorCode::TableNotFound
        );
        store.publish(id, vec![19; 24], vec![42]).unwrap();
        assert_eq!(store.completion(id, 128).unwrap(), [42]);
        assert_eq!(
            store.completion(id, 0).unwrap_err().code,
            ErrorCode::DataCorruption
        );
        assert_eq!(store.segment_index_len(id).unwrap(), 24);
        assert_eq!(
            store.segment_range(id, false, 0, payload.len()).unwrap(),
            payload
        );
        let snapshot = io.weighted_io.snapshot();
        let row = snapshot.iter().find(|s| s.tenant_id == "shuffle").unwrap();
        assert_eq!(row.active_refs, 0);
        assert!(row.total_cost >= 2 * 12288);
        assert_eq!(io.io_semaphore.available_permits(), 1);
        flag.store(true, Ordering::Release);
        assert_eq!(
            store.segment_range(id, false, 0, 1).unwrap_err().code,
            ErrorCode::Cancelled
        );
        {
            let _expired = QueryDeadline::after_ms(Some(0)).enter();
            store.cleanup_job(1).unwrap();
        }
        assert!(!dir.join("job_1").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cancel_job_interrupts_an_inflight_object_read_and_releases_its_permit() {
        use std::io::BufRead;
        use std::net::TcpListener;
        let host = GlobalContext::builder_from_host().build();
        let io = Arc::new(crate::IoGlobalContext::default().with_io_concurrency(1));
        host.set_extension(io.clone());
        let _host = host.enter();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let uri = format!("http://{}/shuffle", listener.local_addr().unwrap());
        let cancelled = Arc::new(AtomicBool::new(false));
        let store = crate::IoStorageProvider::default()
            .open_query_shuffle_store(&uri, vec![], Some(cancelled.clone()))
            .unwrap()
            .unwrap();
        let reader = std::thread::spawn(move || {
            let _host = host.enter();
            let _deadline = QueryDeadline::after_ms(Some(3000)).enter();
            store
                .segment_range(
                    ShuffleSegmentId {
                        job: 1,
                        attempt: 2,
                        fragment: 0,
                    },
                    false,
                    0,
                    1,
                )
                .unwrap_err()
                .to_string()
        });
        listener.set_nonblocking(true).unwrap();
        let start = fastant::Instant::now();
        let connection = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        && start.elapsed() < Duration::from_secs(3) =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(e) => panic!("shuffle request did not reach backend: {e}"),
            }
        };
        connection
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(&connection)
            .read_line(&mut line)
            .unwrap();
        assert!(line.starts_with("GET "));
        assert_eq!(io.io_semaphore.available_permits(), 0);
        cancelled.store(true, Ordering::Release);
        // Keep the peer socket open; cancellation must wake a stalled backend call.
        assert!(reader
            .join()
            .unwrap()
            .contains("Object shuffle job cancelled"));
        assert_eq!(io.io_semaphore.available_permits(), 1);
        assert!(io.weighted_io.snapshot().iter().all(|s| s.active_refs == 0));
    }

    #[test]
    fn s3_express_uri_omits_hash_entropy_prefix_and_prefix_read_handles_small_and_large() {
        assert!(is_s3_express_uri(
            "s3://my-bucket--use1-az4--x-s3/shuffle/root"
        ));
        assert!(is_s3_express_uri("s3a://bucket--apne1-az1--x-s3"));
        assert!(!is_s3_express_uri("s3://standard-bucket/shuffle"));
        assert!(!is_s3_express_uri("oss://oss-bucket/shuffle"));

        let dir =
            std::env::temp_dir().join(format!("goose-shuffle-prefix-test-{}", crate::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = OpenDalShuffleStore::open(dir.to_str().unwrap(), Default::default()).unwrap();
        let id_small = ShuffleSegmentId {
            job: 7,
            attempt: 1,
            fragment: 0,
        };
        let small_index = vec![0x42u8; 512];
        store
            .publish(id_small, small_index.clone(), vec![1, 2, 3])
            .unwrap();
        let (len, prefix) = store.segment_index_prefix(id_small, 64 << 10).unwrap();
        assert_eq!(len, 512);
        assert_eq!(prefix, small_index);

        let id_large = ShuffleSegmentId {
            job: 7,
            attempt: 2,
            fragment: 0,
        };
        let large_index: Vec<u8> = (0..(80 << 10)).map(|i| (i % 251) as u8).collect();
        store
            .publish(id_large, large_index.clone(), vec![9, 8, 7])
            .unwrap();
        let (len, prefix) = store.segment_index_prefix(id_large, 64 << 10).unwrap();
        assert_eq!(len as usize, large_index.len());
        assert_eq!(prefix.len(), 64 << 10);
        assert_eq!(prefix, large_index[..64 << 10]);
        let tail = store
            .segment_range(
                id_large,
                true,
                prefix.len() as u64,
                large_index.len() - prefix.len(),
            )
            .unwrap();
        assert_eq!(tail, large_index[64 << 10..]);

        store.cleanup_job(7).unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
