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

//! Conditional catalog-object publication on a filesystem or in object storage.

use std::fs::File;
use std::fs::OpenOptions;
use std::fs::{self};
use std::io::ErrorKind;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use crate::IoError;
use crate::LocalPathPolicy;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::run_io;

pub(super) struct CatalogStorage {
    root: String,
    credentials: StorageCredentials,
}

pub(super) struct Object {
    pub bytes: Vec<u8>,
    // Local replacements compare bytes under the object lock. Remote stores
    // compare their own revision token so a stale read cannot publish.
    etag: Option<String>,
}

pub(super) fn canonical(location: &str) -> exn::Result<String, IoError> {
    if crate::is_remote_uri(location) {
        if location.contains(['?', '#'])
            || location.split('/').any(|part| matches!(part, "." | ".."))
        {
            exn::bail!(IoError::invalid_sql(
                "Invalid Iceberg warehouse object path"
            ));
        }
        crate::canonicalize_remote_uri(location)
    } else {
        let path = LocalPathPolicy::resolve_path(&crate::local_path_from_location(location)?)?;
        path.into_os_string()
            .into_string()
            .map_err(|_| IoError::invalid_sql("Iceberg warehouse paths must be UTF-8").into())
    }
}

impl CatalogStorage {
    pub fn open(root: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        credentials.location_policy().check_read_path(root)?;
        Ok(Self {
            root: canonical(root)?,
            credentials,
        })
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn metadata(
        &self,
        key: &str,
    ) -> exn::Result<super::super::metadata::IcebergTableMetadata, IoError> {
        use super::super::metadata::IcebergTableMetadata;
        self.credentials.location_policy().check_read_path(key)?;
        if crate::is_remote_uri(key) {
            let store: std::sync::Arc<dyn crate::ObjectStore> = std::sync::Arc::new(
                OpenDalObjectStore::with_credentials(self.credentials.clone()),
            );
            IcebergTableMetadata::load_from_store(&store, key)
        } else {
            IcebergTableMetadata::load_from_file(Path::new(key))
        }
    }

    pub fn check_empty_table_root(&self, root: &str) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_write_path(root)?;
        let occupied = if crate::is_remote_uri(root) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            let dir_key = format!("{root}/");
            !run_io(async move { store.list_entries(&dir_key, false).await })?.is_empty()
        } else {
            match fs::read_dir(root) {
                Ok(mut entries) => entries.next().transpose().map_err(io_error)?.is_some(),
                Err(error) if error.kind() == ErrorKind::NotFound => false,
                Err(error) => return Err(io_error(error).into()),
            }
        };
        if occupied {
            exn::bail!(IoError::cas_conflict(
                "Table directory already contains files. Use REGISTER TABLE for an existing Iceberg table"
            ));
        }
        Ok(())
    }

    pub fn write_immutable_metadata(&self, key: &str, bytes: Vec<u8>) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_write_path(key)?;
        if crate::is_remote_uri(key) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            let k = key.to_owned();
            return run_io(async move { store.write_if_not_exists(&k, bytes).await });
        }
        let path = Path::new(key);
        let parent = path
            .parent()
            .ok_or_else(|| IoError::invalid_sql("Missing metadata directory"))?;
        fs::create_dir_all(parent).map_err(io_error)?;
        let mut file = File::create_new(path).map_err(io_error)?;
        file.write_all(&bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        #[cfg(unix)]
        File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(io_error)?;
        Ok(())
    }

    pub fn discover_metadata(
        &self,
        root: &str,
    ) -> exn::Result<(String, super::super::metadata::IcebergTableMetadata), IoError> {
        use super::super::metadata::discover_local_metadata_checked;
        use super::super::metadata::find_latest_metadata_location_in_store;
        self.credentials.location_policy().check_read_path(root)?;
        if crate::is_remote_uri(root) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            return find_latest_metadata_location_in_store(&store, root)?
                .map(|(_, path, metadata)| (path, metadata))
                .ok_or_else(|| {
                    IoError::table_not_found("No Iceberg metadata in table directory").into()
                });
        }
        let dir = Path::new(root).join("metadata");
        let policy = LocalPathPolicy::Confined {
            roots: vec![dir.clone()],
        };
        let (_, file) = discover_local_metadata_checked(&dir, &policy)?
            .ok_or_else(|| IoError::table_not_found("No Iceberg metadata in table directory"))?;
        let file = canonical(
            file.to_str()
                .ok_or_else(|| IoError::invalid_sql("Invalid Iceberg metadata path"))?,
        )?;
        let metadata = self.metadata(&file)?;
        Ok((file, metadata))
    }

    fn object(&self, relative: &str) -> exn::Result<String, IoError> {
        // All callers use internal relative keys. Checking the final location
        // also protects local warehouses containing pre-existing symbolic links.
        let key = crate::child_uri(&self.root, &format!("_goose_catalog/{relative}"));
        let resolved = canonical(&key)?;
        if resolved != key {
            exn::bail!(IoError::access_denied(
                "Catalog control files must be inside the warehouse"
            ));
        }
        Ok(resolved)
    }

    pub fn get(&self, relative: &str) -> exn::Result<Option<Object>, IoError> {
        let key = self.object(relative)?;
        self.credentials.location_policy().check_read_path(&key)?;
        if !crate::is_remote_uri(&key) {
            return read_local(&key);
        }
        let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
        match run_io(async move { store.read_all(&key).await }) {
            Ok(bytes) => Ok(Some(Object {
                bytes: bytes.to_vec(),
                etag: None,
            })),
            Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn get_for_update(&self, relative: &str) -> exn::Result<Option<Object>, IoError> {
        let key = self.object(relative)?;
        self.credentials.location_policy().check_read_path(&key)?;
        if crate::is_remote_uri(&key) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            let st_etag = store.clone();
            let k_etag = key.clone();
            let Some(etag) = run_io(async move { st_etag.write_etag(&k_etag).await })? else {
                return Ok(None);
            };
            let etag_c = etag.clone();
            let bytes = run_io(async move { store.read_if_match(&key, &etag_c).await })?;
            return Ok(Some(Object {
                bytes: bytes.to_vec(),
                etag: Some(etag),
            }));
        }
        read_local(&key)
    }

    pub fn replace(
        &self,
        relative: &str,
        expected: Option<&Object>,
        bytes: Vec<u8>,
    ) -> exn::Result<(), IoError> {
        let key = self.object(relative)?;
        self.credentials.location_policy().check_write_path(&key)?;
        if crate::is_remote_uri(&key) {
            let store = OpenDalObjectStore::with_credentials(self.credentials.clone());
            return match expected {
                Some(previous) => {
                    let etag = previous
                        .etag
                        .as_deref()
                        .ok_or_else(|| IoError::internal("Missing catalog object revision"))?
                        .to_owned();
                    run_io(async move { store.write_if_match(&key, &etag, bytes).await })
                }
                None => run_io(async move { store.write_if_not_exists(&key, bytes).await }),
            };
        }
        let path = Path::new(&key);
        let parent = path
            .parent()
            .ok_or_else(|| IoError::invalid_sql("Missing catalog parent directory"))?;
        fs::create_dir_all(parent).map_err(io_error)?;
        let lock_path = PathBuf::from(self.object(&format!("{relative}.lock"))?);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(io_error)?;
        lock.lock().map_err(io_error)?;
        let current = match fs::read(path) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(io_error(e).into()),
        };
        if current.as_deref() != expected.map(|o| o.bytes.as_slice()) {
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog object changed before commit"
            ));
        }
        let temp = parent.join(format!(".pending-{}", crate::new_run_id()));
        let mut file = File::create_new(&temp).map_err(io_error)?;
        let result = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temp, path)?;
            #[cfg(unix)]
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result.map_err(|e| io_error(e).into())
    }
}

fn read_local(key: &str) -> exn::Result<Option<Object>, IoError> {
    match fs::read(key) {
        Ok(bytes) => Ok(Some(Object { bytes, etag: None })),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(e).into()),
    }
}

fn io_error(e: std::io::Error) -> IoError {
    IoError::internal(format!("Iceberg catalog storage operation failed: {e}"))
}
