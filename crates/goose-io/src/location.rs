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

use std::path::PathBuf;

pub fn is_dedicated_dir_location(root: &str, keys: &[String]) -> bool {
    if crate::contains_glob(root) {
        return false;
    }
    if crate::is_remote_uri(root) {
        if crate::is_supported_data_extension(root) || keys.is_empty() {
            return false;
        }
        let trimmed = root.trim_end_matches('/');
        // Require a prefix inside the bucket (not a bare `s3://bucket` root).
        let after_scheme = trimmed
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or(trimmed);
        if !after_scheme.contains('/') {
            return false;
        }
        let prefix = format!("{trimmed}/");
        keys.iter().all(|k| k.starts_with(&prefix))
    } else {
        crate::local_path_from_location(root).is_ok_and(|p| p.is_dir())
    }
}

pub fn same_storage_location(a: &str, b: &str) -> bool {
    let a_rem = crate::is_remote_uri(a);
    let b_rem = crate::is_remote_uri(b);
    if a_rem != b_rem {
        return false;
    }
    if a_rem {
        return a.trim_end_matches('/') == b.trim_end_matches('/');
    }
    let pa = crate::local_path_from_location(a).unwrap_or_else(|_| PathBuf::from(a));
    let pb = crate::local_path_from_location(b).unwrap_or_else(|_| PathBuf::from(b));
    let ca = std::fs::canonicalize(&pa).unwrap_or(pa);
    let cb = std::fs::canonicalize(&pb).unwrap_or(pb);
    ca == cb
}

pub fn delete_location_directory(
    location: &str,
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    if location.is_empty() || location == "memory://" {
        return Ok(());
    }
    if crate::is_remote_uri(location) {
        let store = crate::OpenDalObjectStore::from_uri(location, credentials.clone())?;
        let loc = location.to_owned();
        crate::run_io(async move { store.delete_prefix(&loc).await })?;
        return Ok(());
    }
    let path = crate::local_path_from_location(location)?;
    credentials.location_policy().check_write_path(location)?;
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path)
            .map_err(|error| crate::local_access_error(&path, error))?,
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(crate::local_access_error(&path, error).into()),
    }
    invalidate_local_snapshots(location);
    Ok(())
}

pub fn delete_location_files(
    paths: &[String],
    credentials: &crate::credentials::StorageCredentials,
) -> exn::Result<(), crate::IoError> {
    let mut remote_store: Option<crate::OpenDalObjectStore> = None;
    for loc in paths {
        if loc.is_empty() || loc == "memory://" {
            continue;
        }
        if crate::is_remote_uri(loc) {
            if remote_store.is_none() {
                remote_store = Some(crate::OpenDalObjectStore::from_uri(
                    loc,
                    credentials.clone(),
                )?);
            }
            if let Some(ref st) = remote_store {
                let st = st.clone();
                let loc_owned = loc.clone();
                match crate::run_io(async move { st.delete_object(&loc_owned).await }) {
                    Ok(()) => {}
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => {}
                    Err(e) => return Err(e),
                }
            }
        } else {
            let path = crate::local_path_from_location(loc)?;
            credentials.location_policy().check_write_path(loc)?;
            match path.symlink_metadata() {
                Ok(meta) if meta.is_file() || meta.is_symlink() => std::fs::remove_file(&path)
                    .map_err(|error| crate::local_access_error(&path, error))?,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(crate::local_access_error(&path, error).into()),
            }
            invalidate_local_snapshots(loc);
        }
    }
    Ok(())
}

pub(crate) fn invalidate_local_snapshots(location: &str) {
    if let Ok(path) = crate::absolute_local_path(location) {
        crate::IoGlobalContext::current()
            .parquet_snapshots
            .invalidate(Some(&path));
    }
}
