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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::discover_parquet_files;

use crate::catalog::Registration;
use crate::catalog::TableRecord;
use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;

impl ControlPlane {
    pub(super) fn refresh_query_sources(&self, sql: &str) -> exn::Result<(), ControlError> {
        let names = self.query_source_names(sql);
        if names.is_empty() {
            return Ok(());
        }
        // Stage new readers lock-free so concurrent read-only queries never serialize
        // on an exclusive upgradable lock when no files or snapshots changed.
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let mut changed: Vec<(String, String, crate::catalog::TableRecord)> = Vec::new();
        for n in names {
            let Some(previous) = self.catalog.get_table(&n) else {
                continue;
            };
            let fresh = staged.refresh_source(&previous)?;
            let record = fresh.as_ref().unwrap_or(&previous);
            let credentials = record.storage_credentials();
            if !credentials.is_empty() {
                credentials
                    .lookup_location_now(&record.location)
                    .map_err(ControlError::from_io)?;
            }
            if let Some(r) = fresh {
                changed.push((
                    previous.location.clone(),
                    previous.fingerprint_revision(),
                    r,
                ));
            }
        }
        if !changed.is_empty() {
            let _write = self.catalog_update.write();
            let mut to_import = Vec::new();
            for (expected_loc, expected_rev, r) in changed {
                let Some(current) = self.catalog.get_table(&r.name) else {
                    continue;
                };
                if current.location == expected_loc
                    && current.fingerprint_revision() == expected_rev
                {
                    to_import.push(r);
                }
            }
            if !to_import.is_empty() {
                self.catalog.install_refreshed_sources(&staged, &to_import);
            }
        }
        Ok(())
    }
}

pub(crate) type FileStamp = (String, u64, u64);

fn file_stamp(path: PathBuf) -> exn::Result<(String, u64, u64), ControlError> {
    let (len, version) = goose_io::caching::file_version(&path).map_err(ControlError::from_io)?;
    Ok((path.to_string_lossy().into_owned(), len, version))
}
pub(crate) fn metadata_stamp(location: &Path) -> exn::Result<(String, u64, u64), ControlError> {
    let path = if location.is_dir() {
        goose_io::iceberg::metadata::find_latest_metadata_file_with_version(
            &location.join("metadata"),
        )
        .map_err(ControlError::from_io)?
        .1
    } else {
        location.to_owned()
    };
    file_stamp(path)
}
pub(crate) fn metadata_stamp_location(
    location: &str,
    store: Option<&Arc<dyn goose_io::ObjectStore>>,
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<(String, u64, u64)>, ControlError> {
    if goose_io::is_remote_uri(location) {
        let meta_key = if location.trim_end_matches('/').ends_with(".json") {
            location.to_owned()
        } else {
            let od = goose_io::OpenDalObjectStore::from_uri(location, credentials.clone())
                .map_err(ControlError::from_io)?;
            let Some((_, uri, _)) =
                goose_io::iceberg::metadata::find_latest_metadata_location_in_store(&od, location)
                    .map_err(ControlError::from_io)?
            else {
                return Ok(None);
            };
            uri
        };
        let st = match store {
            Some(s) => Arc::clone(s),
            None => goose_io::open_store_for_location(&meta_key, credentials.clone())
                .map_err(ControlError::from_io)?,
        };
        let ver = {
            let meta_key_ref = meta_key.clone();
            goose_io::run_io(async move { st.version(&meta_key_ref).await })
                .map_err(ControlError::from_io)?
        };
        return Ok(ver.map(|(len, v)| (meta_key, len, v)));
    }
    let path = goose_io::local_path_from_location(location).map_err(ControlError::from_io)?;
    metadata_stamp(&path).map(Some)
}
pub(crate) fn parquet_paths(roots: &[PathBuf]) -> exn::Result<Vec<PathBuf>, ControlError> {
    let mut files = Vec::new();
    for path in roots {
        if path.is_dir() {
            files.extend(discover_parquet_files(path).map_err(ControlError::from_io)?)
        } else {
            files.push(path.clone())
        }
    }
    Ok(files)
}
pub(crate) fn parquet_stamps(
    paths: &[PathBuf],
) -> exn::Result<Vec<(String, u64, u64)>, ControlError> {
    let mut files = paths
        .iter()
        .cloned()
        .map(file_stamp)
        .collect::<Result<Vec<_>, _>>()?;
    files.sort();
    Ok(files)
}
/// Version probes a refresh keeps in flight at once.
const STAMP_PROBE_CONCURRENCY: usize = 64;

type ObjectVersion = exn::Result<Option<(u64, u64)>, goose_io::IoError>;

pub(crate) fn parquet_location_stamps(
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    location_stamps(locations, |first| {
        goose_io::open_store_for_location(first, credentials.clone()).map_err(ControlError::from_io)
    })
}

/// Stamps `locations` in sorted order, or `None` when a remote object has no version. The
/// remote objects are read through one store, opened for the first of them.
fn location_stamps(
    locations: &[String],
    open_store: impl FnOnce(&str) -> exn::Result<Arc<dyn goose_io::ObjectStore>, ControlError>,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    let remote: Vec<String> = locations
        .iter()
        .filter(|loc| goose_io::is_remote_uri(loc))
        .cloned()
        .collect();
    let versions = match remote.first() {
        Some(first) => object_versions(open_store(first)?, remote),
        None => Vec::new(),
    };
    let mut versions = versions.into_iter();
    let mut out = Vec::with_capacity(locations.len());
    for loc in locations {
        if goose_io::is_remote_uri(loc) {
            let version = versions.next().expect("one version per remote location");
            let Some((len, ver)) = version.map_err(ControlError::from_io)? else {
                // Reopen unversioned objects on the next refresh.
                return Ok(None);
            };
            out.push((loc.clone(), len, ver));
        } else {
            let path = goose_io::local_path_from_location(loc).map_err(ControlError::from_io)?;
            out.push(file_stamp(path)?);
        }
    }
    out.sort();
    Ok(Some(out))
}

/// Probes the versions of `locations` in order, `STAMP_PROBE_CONCURRENCY` at a time, in one
/// I/O call. A dataset of many files then waits for a few round trips instead of one per file.
fn object_versions(
    store: Arc<dyn goose_io::ObjectStore>,
    locations: Vec<String>,
) -> Vec<ObjectVersion> {
    goose_io::run_io(async move {
        let mut versions = Vec::with_capacity(locations.len());
        for batch in locations.chunks(STAMP_PROBE_CONCURRENCY) {
            let mut probes: Vec<_> = batch
                .iter()
                .enumerate()
                .map(|(index, loc)| (index, store.version(loc)))
                .collect();
            let mut done: Vec<Option<ObjectVersion>> = (0..batch.len()).map(|_| None).collect();
            std::future::poll_fn(|cx| {
                probes.retain_mut(|(index, probe)| match probe.as_mut().poll(cx) {
                    std::task::Poll::Ready(version) => {
                        done[*index] = Some(version);
                        false
                    }
                    std::task::Poll::Pending => true,
                });
                if probes.is_empty() {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
            versions.extend(
                done.into_iter()
                    .map(|version| version.expect("settled probe")),
            );
        }
        versions
    })
}

impl ControlCatalog {
    // Re-open a registered source when the backing files or catalog pointer move.
    pub(crate) fn refresh_source(
        &self,
        r: &TableRecord,
    ) -> exn::Result<Option<TableRecord>, ControlError> {
        match &r.registration {
            Registration::Other
            | Registration::Goose { .. }
            | Registration::Text { .. }
            | Registration::Custom { .. } => Ok(None),
            Registration::Parquet {
                roots,
                files,
                credentials,
            } => {
                if roots
                    .iter()
                    .any(|loc| goose_io::is_remote_uri(loc) || goose_io::contains_glob(loc))
                {
                    let expanded = goose_io::expand_parquet_locations(roots, credentials)
                        .map_err(ControlError::from_io)?;
                    let current = parquet_location_stamps(&expanded, credentials)?;
                    if current.is_some() && current == *files {
                        return Ok(None);
                    }
                    return self
                        .register_parquet_locations_with_options(
                            r.name.clone(),
                            roots.clone(),
                            credentials.clone(),
                            r.sink_options.clone(),
                        )
                        .map(Some);
                }
                let root_paths: Vec<PathBuf> = roots
                    .iter()
                    .map(|loc| goose_io::local_path_from_location(loc))
                    .collect::<exn::Result<Vec<_>, _>>()
                    .map_err(ControlError::from_io)?;
                let paths = parquet_paths(&root_paths)?;
                let current = Some(parquet_stamps(&paths)?);
                if current == *files {
                    return Ok(None);
                }
                self.open_parquet(
                    r.name.clone(),
                    goose_io::local_path_from_location(&r.location)
                        .map_err(ControlError::from_io)?,
                    paths,
                    r.partition_by.clone(),
                    root_paths,
                    r.sink_options.clone(),
                )
                .map(Some)
            }
            Registration::Iceberg {
                pinned,
                metadata,
                credentials,
            } => {
                let probe_store = if goose_io::is_remote_uri(&r.location) {
                    Some(
                        goose_io::open_store_for_location(&r.location, credentials.clone())
                            .map_err(ControlError::from_io)?,
                    )
                } else {
                    None
                };
                let current_stamp =
                    metadata_stamp_location(&r.location, probe_store.as_ref(), credentials)?;
                if current_stamp.is_some() && current_stamp == *metadata {
                    return Ok(None);
                }
                if goose_io::is_remote_uri(&r.location) {
                    self.register_iceberg_location(
                        &r.name,
                        &r.location,
                        *pinned,
                        credentials.clone(),
                    )
                    .map(Some)
                } else {
                    let path = goose_io::local_path_from_location(&r.location)
                        .map_err(ControlError::from_io)?;
                    self.register_iceberg_with_partitions(
                        &r.name,
                        &path,
                        *pinned,
                        r.partition_by.clone(),
                    )
                    .map(Some)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use bytes::Bytes;
    use goose_io::BoxFuture;
    use goose_io::IoError;
    use goose_io::ObjectStore;

    use super::location_stamps;
    use super::STAMP_PROBE_CONCURRENCY;

    /// Versions `s3://fixture/part-<n>` as length `n` and version `10 * n`, leaving part 13
    /// unversioned. Each probe yields once so concurrent probes overlap.
    #[derive(Default)]
    struct VersionedStore {
        in_flight: AtomicUsize,
        peak: AtomicUsize,
        probes: AtomicUsize,
    }

    impl ObjectStore for VersionedStore {
        fn version<'a>(
            &'a self,
            key: &'a str,
        ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
            Box::pin(async move {
                self.probes.fetch_add(1, Ordering::Relaxed);
                let now = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak.fetch_max(now, Ordering::AcqRel);
                tokio::task::yield_now().await;
                self.in_flight.fetch_sub(1, Ordering::AcqRel);
                let n: u64 = key.rsplit('-').next().unwrap().parse().unwrap();
                Ok((n != 13).then_some((n, 10 * n)))
            })
        }

        fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            Box::pin(async { Ok(0) })
        }

        fn get_range<'a>(
            &'a self,
            _: &'a str,
            _: u64,
            _: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async { Ok(Bytes::new()) })
        }
    }

    #[test]
    fn remote_location_stamps_probe_concurrently_and_stay_sorted() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&dir).unwrap();
        let local = dir.join("local.parquet");
        std::fs::write(&local, b"fixture").unwrap();
        let local = local.to_string_lossy().into_owned();
        let part = |n: u64| format!("s3://fixture/part-{n}");

        let parts = (0..150).rev().filter(|&n| n != 13);
        let mut locations: Vec<String> = parts.clone().map(part).collect();
        locations.insert(40, local.clone());
        let store = Arc::new(VersionedStore::default());
        let opened = Arc::clone(&store);
        let stamps = location_stamps(&locations, |_| Ok(opened as Arc<dyn ObjectStore>))
            .unwrap()
            .unwrap();
        let mut expected: Vec<_> = parts.map(|n| (part(n), n, 10 * n)).collect();
        expected.push(super::file_stamp(local.clone().into()).unwrap());
        expected.sort();
        assert_eq!(stamps, expected);
        assert_eq!(store.peak.load(Ordering::Acquire), STAMP_PROBE_CONCURRENCY);
        assert_eq!(store.in_flight.load(Ordering::Acquire), 0);

        // One unversioned object makes the whole listing unstamped.
        locations.push(part(13));
        let store = Arc::new(VersionedStore::default());
        let opened = Arc::clone(&store);
        assert_eq!(
            location_stamps(&locations, |_| Ok(opened as Arc<dyn ObjectStore>)).unwrap(),
            None
        );
        assert_eq!(store.probes.load(Ordering::Relaxed), 150);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
