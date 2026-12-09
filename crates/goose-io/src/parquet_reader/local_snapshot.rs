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

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use goose_ir::TenantTag;

use super::ExpandedFile;
use super::IoError;
use super::ParquetListing;
use super::ParquetTableSource;
use crate::credentials::StorageCredentials;

// GlobalContext owns these open-file snapshots. They contain file metadata and handles,
// never decoded rows. Fresh listings, authorization and format selection precede lookup.
#[derive(Default)]
pub(crate) struct Snapshots(Mutex<SnapshotState>);

#[derive(Default)]
struct SnapshotState {
    epoch: u64,
    entries: VecDeque<Snapshot>,
}

impl Snapshots {
    pub(crate) fn invalidate(&self, path: Option<&std::path::Path>) {
        let canonical = path.and_then(|p| crate::LocalPathPolicy::resolve_path(p).ok());
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.epoch = state.epoch.wrapping_add(1);
        state.entries.retain(|entry| {
            path.is_some_and(|prefix| !entry.source.paths.iter().any(|p| p.starts_with(prefix)))
                && canonical.as_ref().is_none_or(|prefix| {
                    !entry.canonical_paths.iter().any(|p| p.starts_with(prefix))
                })
        });
    }
}

struct Snapshot {
    files: Vec<ExpandedFile>,
    canonical_paths: Vec<std::path::PathBuf>,
    versions: Vec<(u64, u64)>,
    _charge: goose_vector::RetainedBuffer,
    tenant: TenantTag,
    filename: bool,
    source: Arc<ParquetTableSource>,
}

pub(super) const MAX_FILES: usize = 64;
const MAX_ENTRIES: usize = 16;
const MAX_METADATA_BYTES: usize = 8 << 20;

impl ParquetListing {
    fn local_versions(&self) -> Option<Vec<(u64, u64)>> {
        if !cfg!(unix)
            || self.files.len() > MAX_FILES
            || self.files.iter().any(|f| crate::is_remote_uri(&f.uri))
        {
            return None;
        }
        self.files
            .iter()
            .map(|file| {
                let meta =
                    std::fs::metadata(crate::local_path_from_location(&file.uri).ok()?).ok()?;
                meta.is_file()
                    .then(|| crate::caching::metadata_version(&meta).ok())
                    .flatten()
            })
            .collect()
    }

    pub(crate) fn open_shared(
        self,
        name: &str,
        credentials: StorageCredentials,
        filename: bool,
    ) -> exn::Result<Arc<ParquetTableSource>, IoError> {
        let versions = self.local_versions();
        let tenant = TenantTag::current();
        let io = crate::IoGlobalContext::current();
        let epoch = if let Some(versions) = &versions {
            let mut state = io
                .parquet_snapshots
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(index) = state.entries.iter().rposition(|s| {
                s.source.name == name
                    && s.tenant == tenant
                    && s.filename == filename
                    && s.source.storage_credentials == credentials
                    && s.files == self.files
                    && s.versions == *versions
            }) {
                let entry = state.entries.remove(index).expect("matched snapshot");
                let source = entry.source.clone();
                state.entries.push_back(entry);
                return Ok(source);
            }
            state.epoch
        } else {
            0
        };

        let source = ParquetTableSource::open_expanded_locations(
            name,
            &self.files,
            &self.sizes,
            credentials,
            self.has_glob_or_dir,
        )?;
        let source = Arc::new(if filename {
            source.with_filename()
        } else {
            source
        });
        if let Some(versions) = versions {
            // Compare the actual open descriptors with the pre-open stat. A concurrent
            // rename may have replaced and even restored the pathname during parsing.
            let bytes = source.files.iter().fold(0usize, |total, file| {
                // Include the reader's footer copy, derived statistics and schemas, and
                // headroom for the decoded page indexes referenced by the footer.
                let mut size = file.metadata.memory_size().saturating_mul(4);
                for col in file
                    .metadata
                    .row_groups()
                    .iter()
                    .flat_map(|rg| rg.columns())
                {
                    for len in [col.offset_index_length(), col.column_index_length()]
                        .into_iter()
                        .flatten()
                    {
                        size = size.saturating_add((len as usize).saturating_mul(16));
                    }
                }
                total.saturating_add(size)
            });
            if bytes <= MAX_METADATA_BYTES
                && source.files.len() == versions.len()
                && source.files.iter().zip(&versions).all(|(file, v)| {
                    file.pread
                        .as_ref()
                        .and_then(|p| p.metadata().ok())
                        .and_then(|m| crate::caching::metadata_version(&m).ok())
                        == Some(*v)
                })
            {
                let Some(charge) = goose_vector::ContainerMemory::try_retain_buffer(
                    goose_vector::ContainerMemory::current(),
                    bytes,
                ) else {
                    return Ok(source);
                };
                let Some(canonical_paths) =
                    source.paths.iter().map(|p| p.canonicalize().ok()).collect()
                else {
                    return Ok(source);
                };
                let mut state = io
                    .parquet_snapshots
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if state.epoch != epoch {
                    return Ok(source);
                }
                let entries = &mut state.entries;
                entries.retain(|s| {
                    s.source.name != name
                        || s.tenant != tenant
                        || s.files != self.files
                        || s.filename != filename
                        || s.source.storage_credentials != source.storage_credentials
                });
                while entries.len() == MAX_ENTRIES
                    || entries.iter().map(|s| s.files.len()).sum::<usize>() + self.files.len()
                        > MAX_FILES
                {
                    entries.pop_front();
                }
                entries.push_back(Snapshot {
                    files: self.files,
                    canonical_paths,
                    versions,
                    _charge: charge,
                    tenant,
                    filename,
                    source: source.clone(),
                });
            }
        }
        Ok(source)
    }
}
