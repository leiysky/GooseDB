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

use std::fs::File;
use std::fs::Metadata;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::io::{self};
use std::sync::Arc;

use goose_ir::TenantTag;

use crate::io_scheduler::WeightedIoLimiter;
use crate::io_scheduler::WeightedIoPermit;
use crate::IoError;
use crate::IoGlobalContext;

#[derive(Clone)]
pub(crate) struct Device(Arc<WeightedIoLimiter>);

impl std::fmt::Debug for Device {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Device").finish_non_exhaustive()
    }
}

impl Device {
    pub(crate) fn for_file(metadata: &Metadata) -> Self {
        #[cfg(unix)]
        let id = std::os::unix::fs::MetadataExt::dev(metadata);
        #[cfg(not(unix))]
        let id = {
            let _ = metadata;
            0
        };
        Self(IoGlobalContext::current().devices.disk(id))
    }

    pub(crate) fn for_parent(path: &std::path::Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        Ok(Self::for_file(&std::fs::metadata(parent)?))
    }
    pub(crate) async fn acquire_async(
        &self,
        bytes: u64,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        crate::object_store::before_deadline(crate::object_store::io_deadline(), async {
            Ok(self.0.acquire(&TenantTag::current(), bytes).await)
        })
        .await
    }
    pub(crate) fn acquire(&self, bytes: usize) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        let deadline = crate::object_store::io_deadline();
        self.0
            .acquire_blocking(&TenantTag::current(), bytes as u64, deadline)
    }
}

/// Release admission before yielding entries so recursive traversal never waits on its parent.
pub(crate) fn read_dir(
    path: impl AsRef<std::path::Path>,
) -> io::Result<impl Iterator<Item = io::Result<std::fs::DirEntry>>> {
    let path = path.as_ref();
    let device = Device::for_file(&std::fs::metadata(path)?);
    let mut iter = {
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        std::fs::read_dir(path)?
    };
    let mut entries = std::collections::VecDeque::new();
    let mut done = false;
    Ok(std::iter::from_fn(move || {
        if let Some(entry) = entries.pop_front() {
            return Some(entry);
        }
        if done {
            return None;
        }
        let _permit = match device.acquire(0) {
            Ok(permit) => permit,
            Err(error) => {
                done = true;
                return Some(Err(io::Error::other((*error).clone())));
            }
        };
        const GROUP: usize = 64;
        entries.extend(iter.by_ref().take(GROUP));
        done = entries.len() < GROUP;
        entries.pop_front()
    }))
}

/// Acquires a device slot for each actual file transfer, including BufWriter flushes.
pub(crate) struct AdmittedFile {
    file: File,
    device: Device,
}

impl AdmittedFile {
    pub(crate) fn create(path: &std::path::Path) -> io::Result<Self> {
        Self::create_with(path, false)
    }
    pub(crate) fn create_with(path: &std::path::Path, exclusive: bool) -> io::Result<Self> {
        let device = Device::for_parent(path)?;
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        Self::new(if exclusive {
            File::create_new(path)?
        } else {
            File::create(path)?
        })
    }
    pub(crate) fn read_file(path: &std::path::Path) -> io::Result<Vec<u8>> {
        let mut file = Self::open(path)?;
        let mut out = Vec::new();
        file.read_to_end(&mut out)?;
        Ok(out)
    }
    pub(crate) fn write_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        Self::create(path)?.write_all(bytes.as_ref())
    }
    pub(crate) fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        Self::new(
            File::open(path)
                .inspect_err(|e| crate::execution_log::resource_error("data_file", "open", e))?,
        )
    }

    pub(crate) fn with_device<T>(
        &mut self,
        bytes: usize,
        operation: impl FnOnce(&mut File) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        let _permit = self.device.acquire(bytes).map_err(|e| (*e).clone())?;
        operation(&mut self.file)
    }
    pub(crate) fn metadata(&self) -> io::Result<Metadata> {
        self.file.metadata()
    }

    pub(crate) fn new(file: File) -> io::Result<Self> {
        let device = Device::for_file(&file.metadata()?);
        Ok(Self { file, device })
    }
}

impl Write for AdmittedFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(bytes.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Read for AdmittedFile {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(dst.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.read(dst)
    }
}

impl Seek for AdmittedFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::ErrorCode;
    use goose_vector::QueryDeadline;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;

    use super::*;

    #[test]
    fn scheduled_file_creation_and_commit_wait_before_mutating_the_destination() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
        host.set_extension(scheduler);
        let _host = host.enter();
        let dir = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let target = dir.join("current");
        let staged = dir.join("staged");
        std::fs::write(&target, b"previous").unwrap();
        std::fs::write(&staged, b"replacement").unwrap();
        let device = Device::for_parent(&target).unwrap();
        {
            let _slot = device.acquire(1).unwrap();
            let _deadline = QueryDeadline::after_ms(Some(50)).enter();
            let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
                "n",
                goose_ir::DataType::Int64,
                false,
            )]);
            let writer =
                crate::AdaptiveParquetWriter::new(&target, &schema, Default::default()).unwrap();
            assert_eq!(writer.finish().err().unwrap().code, ErrorCode::Cancelled);
            let err = AdmittedFile::write_file(&target, b"partial").unwrap_err();
            assert_eq!(
                crate::local_access_error(&target, err).code,
                ErrorCode::Cancelled
            );
            assert_eq!(
                crate::iceberg::writer::move_file(&staged, &target)
                    .unwrap_err()
                    .code,
                ErrorCode::Cancelled
            );
            assert_eq!(std::fs::read(&target).unwrap(), b"previous");
            assert!(staged.exists());
        }
        crate::iceberg::writer::move_file(&staged, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"replacement");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn independent_spill_and_pread_handles_compete_on_the_same_device() {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = Arc::new(IoGlobalContext::default().with_local_io_concurrency(1));
        host.set_extension(io);
        let _host = host.enter();
        let path = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&path).unwrap();
        let source = path.join("input");
        std::fs::write(&source, b"input").unwrap();
        let device = Device::for_file(&std::fs::metadata(&source).unwrap());
        let reader = crate::PreadFile::open(&source).unwrap();
        let runtime = crate::DiskSpillRuntime::new(&path);
        let mut writer = runtime.create_disk_spill_file("quota").unwrap();
        let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            false,
        )]));
        let batch = goose_vector::RowVector::new(
            schema,
            vec![Arc::new(goose_vector::Vector::new_constant(
                goose_ir::ScalarValue::Int64(7),
                3,
            ))],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        let run = writer.finish_disk().unwrap();
        let mut another = runtime.create_disk_spill_file("fails").unwrap();
        another.write_batch(&batch).unwrap();
        let failed_path = another.file_path().to_owned();
        let tag = TenantTag::new("disk", 100).unwrap();
        let _tenant = tag.enter();
        {
            let _occupied = device.acquire(1).unwrap();
            let _deadline = QueryDeadline::after_ms(Some(25)).enter();
            assert_eq!(
                reader.read_exact_at(0, &mut [0; 1]).unwrap_err().code,
                ErrorCode::Cancelled
            );
            assert_eq!(run.read_batch(0).unwrap_err().code, ErrorCode::Cancelled);
            assert_eq!(
                another.finish_disk().err().unwrap().code,
                ErrorCode::Cancelled
            );
        }
        assert!(!failed_path.exists());
        assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
        let mut buf = [0; 5];
        reader.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"input");
        assert!(device.0.snapshot().iter().all(|s| s.active_refs == 0));
        drop(run);
        drop(runtime);
        std::fs::remove_dir_all(path).unwrap();
    }
}
