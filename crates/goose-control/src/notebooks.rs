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

use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::UNIX_EPOCH;

use goose_io::workspace::WorkspaceSpec;
use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use crate::catalog_refresh;
use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;

const MAX_NOTEBOOK_BYTES: usize = 4 * 1024 * 1024;
const NOTEBOOK_SUFFIX: &str = ".goose.sql";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceVersionDto {
    pub table: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceVersionDriftDto {
    pub table: String,
    pub kind: String,
    pub previous_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct NotebookMetaDto {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub updated_at_ms: u64,
    pub size_bytes: u64,
}

#[derive(Deserialize)]
struct PutNotebookBody {
    content: String,
}

#[derive(Deserialize)]
struct CheckVersionsBody {
    #[serde(default)]
    workspace: Option<serde_json::Value>,
    #[serde(default)]
    versions: Vec<SourceVersionDto>,
}

fn local_mtime_ms(path: &Path) -> Option<u64> {
    let meta = std::fs::metadata(path).ok()?;
    let modified = meta.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(dur.as_millis()).ok()
}

fn stamp_locations(
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> (Option<String>, Option<u64>, Option<u64>, String) {
    let mut h = blake3::Hasher::new();
    let mut max_mtime_ms: Option<u64> = None;
    let mut total_size: u64 = 0;
    let mut any_size = false;
    let mut remote_etags: Vec<String> = Vec::new();

    if let Ok(Some(stamps)) = catalog_refresh::parquet_location_stamps(locations, credentials) {
        for (loc, len, ver) in &stamps {
            h.update(loc.as_bytes());
            h.update(&len.to_le_bytes());
            h.update(&ver.to_le_bytes());
            total_size = total_size.saturating_add(*len);
            any_size = true;
            if goose_io::is_remote_uri(loc) {
                remote_etags.push(format!("{ver:016x}"));
            } else if let Ok(path) = goose_io::local_path_from_location(loc) {
                if let Some(ms) = local_mtime_ms(&path) {
                    max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
                }
            }
        }
    } else {
        let mut sorted: Vec<&String> = locations.iter().collect();
        sorted.sort();
        for loc in sorted {
            h.update(loc.as_bytes());
            if !goose_io::is_remote_uri(loc) {
                if let Ok(path) = goose_io::local_path_from_location(loc) {
                    if let Ok(meta) = std::fs::metadata(&path) {
                        total_size = total_size.saturating_add(meta.len());
                        any_size = true;
                        h.update(&meta.len().to_le_bytes());
                    }
                    if let Some(ms) = local_mtime_ms(&path) {
                        max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
                        h.update(&ms.to_le_bytes());
                    }
                }
            }
        }
    }

    let etag = if !remote_etags.is_empty() {
        Some(if remote_etags.len() == 1 {
            remote_etags.remove(0)
        } else {
            let mut eh = blake3::Hasher::new();
            for e in &remote_etags {
                eh.update(e.as_bytes());
            }
            eh.finalize().to_hex()[..16].to_owned()
        })
    } else {
        None
    };

    (
        etag,
        max_mtime_ms,
        any_size.then_some(total_size),
        h.finalize().to_hex()[..24].to_owned(),
    )
}

fn version_for_source(
    table: &str,
    source: &dyn TableSource,
    location: Option<&str>,
    credentials: &goose_io::credentials::StorageCredentials,
) -> SourceVersionDto {
    let any = source.as_any();
    if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
        let snapshot_id = iceberg.current_snapshot_id();
        let loc = location.filter(|l| !l.is_empty()).map(str::to_owned);
        let mut h = blake3::Hasher::new();
        h.update(b"iceberg:");
        if let Some(sid) = snapshot_id {
            h.update(&sid.to_le_bytes());
        }
        let mut mtime_ms = None;
        let mut etag = None;
        let mut size_bytes = source.estimated_size_bytes();
        if let Some(loc_str) = loc.as_deref() {
            h.update(loc_str.as_bytes());
            if let Ok(Some((meta_key, len, ver))) =
                catalog_refresh::metadata_stamp_location(loc_str, None, credentials)
            {
                h.update(meta_key.as_bytes());
                h.update(&len.to_le_bytes());
                h.update(&ver.to_le_bytes());
                if goose_io::is_remote_uri(&meta_key) {
                    etag = Some(format!("{ver:016x}"));
                } else if let Ok(path) = goose_io::local_path_from_location(&meta_key) {
                    mtime_ms = local_mtime_ms(&path);
                }
                if size_bytes.is_none() {
                    size_bytes = Some(len);
                }
            }
        }
        return SourceVersionDto {
            table: table.to_owned(),
            kind: "iceberg".into(),
            location: loc.map(|l| goose_io::redact_uri(&l)),
            snapshot_id,
            etag,
            mtime_ms,
            size_bytes,
            fingerprint: format!("iceberg:{}", &h.finalize().to_hex()[..24]),
        };
    }

    if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
        let keys = pq.keys();
        let locs: Vec<String> = if !keys.is_empty() {
            keys.to_vec()
        } else if let Some(loc) = location.filter(|l| !l.is_empty()) {
            vec![loc.to_owned()]
        } else {
            Vec::new()
        };
        let (etag, mtime_ms, size_bytes, digest) = stamp_locations(&locs, credentials);
        return SourceVersionDto {
            table: table.to_owned(),
            kind: "parquet".into(),
            location: location.filter(|l| !l.is_empty()).map(goose_io::redact_uri),
            snapshot_id: None,
            etag,
            mtime_ms,
            size_bytes: size_bytes.or_else(|| source.estimated_size_bytes()),
            fingerprint: format!("parquet:{digest}"),
        };
    }

    if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
        let kind = match text.format() {
            goose_io::TextFormat::Csv => "csv",
            goose_io::TextFormat::Tsv => "tsv",
            goose_io::TextFormat::Jsonl => "jsonl",
        };
        let keys = text.keys();
        let locs: Vec<String> = if !keys.is_empty() {
            keys.to_vec()
        } else if let Some(loc) = location.filter(|l| !l.is_empty()) {
            vec![loc.to_owned()]
        } else {
            Vec::new()
        };
        let (etag, mtime_ms, size_bytes, digest) = stamp_locations(&locs, credentials);
        return SourceVersionDto {
            table: table.to_owned(),
            kind: kind.into(),
            location: location.filter(|l| !l.is_empty()).map(goose_io::redact_uri),
            snapshot_id: None,
            etag,
            mtime_ms,
            size_bytes: size_bytes.or_else(|| source.estimated_size_bytes()),
            fingerprint: format!("{kind}:{digest}"),
        };
    }

    if any.is::<goose_io::GooseTableSource>() {
        let locs: Vec<String> = location
            .filter(|l| !l.is_empty())
            .map(|l| vec![l.to_owned()])
            .unwrap_or_default();
        let (etag, mtime_ms, size_bytes, digest) = stamp_locations(&locs, credentials);
        return SourceVersionDto {
            table: table.to_owned(),
            kind: "goose".into(),
            location: location.filter(|l| !l.is_empty()).map(goose_io::redact_uri),
            snapshot_id: None,
            etag,
            mtime_ms,
            size_bytes: size_bytes.or_else(|| source.estimated_size_bytes()),
            fingerprint: format!("goose:{digest}"),
        };
    }

    if any.is::<goose_io::SampleTableSource>() || any.is::<goose_io::SampleMetadataSource>() {
        let rows = source
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value);
        return SourceVersionDto {
            table: table.to_owned(),
            kind: "sample".into(),
            location: None,
            snapshot_id: None,
            etag: None,
            mtime_ms: None,
            size_bytes: source.estimated_size_bytes(),
            fingerprint: format!("sample:{table}:{rows:?}"),
        };
    }

    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value);
    let size = source.estimated_size_bytes();
    SourceVersionDto {
        table: table.to_owned(),
        kind: "memory".into(),
        location: location
            .filter(|l| !l.is_empty() && !l.starts_with("memory://"))
            .map(goose_io::redact_uri),
        snapshot_id: None,
        etag: None,
        mtime_ms: None,
        size_bytes: size,
        fingerprint: format!("memory:{table}:{rows:?}:{size:?}"),
    }
}

/// Collects data-source version fingerprints for non-cell-input tables referenced by `sql`.
pub(crate) fn collect_source_versions(
    control: &ControlPlane,
    sql: &str,
    exclude_aliases: &BTreeSet<String>,
) -> Vec<SourceVersionDto> {
    let excluded: BTreeSet<String> = exclude_aliases
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    let mut table_names = BTreeSet::new();
    for statement in goose_sql::split_sql_statements(sql) {
        for name in control.query_source_names(&statement) {
            if !excluded.contains(&name.to_ascii_lowercase()) {
                table_names.insert(name);
            }
        }
    }

    // Also inspect table functions / session-discovered tables if SQL referenced lazy mounts
    // not yet present in `registrations`.
    let state = control.catalog.read_state();
    let effective = state.session.effective_catalog();
    if table_names.is_empty() {
        for name in effective.keys() {
            if excluded.contains(&name.to_ascii_lowercase()) {
                continue;
            }
            if sql_mentions_ident(sql, name) {
                table_names.insert(name.clone());
            }
        }
    }

    let mut out = Vec::new();
    for name in table_names {
        let record = state.table_record(&name);
        let source = effective.get(&name).or_else(|| {
            effective
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(&name))
                .map(|(_, v)| v)
        });
        let Some(src) = source else {
            continue;
        };
        let creds = record
            .as_ref()
            .map(|r| r.storage_credentials())
            .unwrap_or_default();
        let loc = record.as_ref().map(|r| r.location.as_str());
        out.push(version_for_source(&name, src.as_ref(), loc, &creds));
    }
    out
}

fn sql_mentions_ident(sql: &str, name: &str) -> bool {
    let lower_sql = sql.to_ascii_lowercase();
    let leaf = name.rsplit('.').next().unwrap_or(name).to_ascii_lowercase();
    if leaf.is_empty() {
        return false;
    }
    let bytes = lower_sql.as_bytes();
    let needle = leaf.as_bytes();
    let mut start = 0;
    while let Some(pos) = lower_sql[start..].find(&leaf) {
        let abs = start + pos;
        let left_ok =
            abs == 0 || !(bytes[abs - 1].is_ascii_alphanumeric() || bytes[abs - 1] == b'_');
        let end = abs + needle.len();
        let right_ok =
            end >= bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if left_ok && right_ok {
            return true;
        }
        start = abs + 1;
    }
    false
}

/// Checks recorded source versions against live backing files / Iceberg snapshots.
pub(crate) fn check_source_versions(
    control: &ControlPlane,
    workspace: Option<&WorkspaceSpec>,
    previous: &[SourceVersionDto],
) -> exn::Result<Vec<SourceVersionDriftDto>, ControlError> {
    let probe = control.session_overlay();
    if let Some(spec) = workspace {
        probe.apply_workspace(spec, goose_io::workspace::WorkspacePosture::RemoteUntrusted)?;
    }

    let mut drifts = Vec::new();
    for prev in previous {
        let mut current_ver = None;
        if let Some(record) = probe.catalog.get_table(&prev.table) {
            let staged =
                ControlCatalog::from_session(probe.catalog.read_session().registration_context());
            if let Ok(Some(refreshed)) = staged.refresh_source(&record) {
                let staged_state = staged.read_state();
                let eff = staged_state.session.effective_catalog();
                if let Some(src) = eff.get(&refreshed.name) {
                    current_ver = Some(version_for_source(
                        &prev.table,
                        src.as_ref(),
                        Some(&refreshed.location),
                        &refreshed.storage_credentials(),
                    ));
                }
            }
            if current_ver.is_none() {
                let state = probe.catalog.read_state();
                let eff = state.session.effective_catalog();
                if let Some(src) = eff.get(&record.name) {
                    current_ver = Some(version_for_source(
                        &prev.table,
                        src.as_ref(),
                        Some(&record.location),
                        &record.storage_credentials(),
                    ));
                }
            }
        } else {
            // Resolve lazy workspace-mounted table (e.g. `mount raw directory "./data"`) via
            // metadata-only discovery and inspect the discovered CatalogState's effective catalog.
            let quoted = prev
                .table
                .split('.')
                .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(".");
            let probe_sql = format!("SELECT * FROM {quoted} LIMIT 0");
            if let Ok((discovered_state, _)) = probe.prepare_discovered_sql(&probe_sql, None) {
                let eff = discovered_state.session.effective_catalog();
                let found = eff.get(&prev.table).or_else(|| {
                    eff.iter()
                        .find(|(k, _)| {
                            k.eq_ignore_ascii_case(&prev.table)
                                || k.rsplit('.')
                                    .next()
                                    .is_some_and(|leaf| leaf.eq_ignore_ascii_case(&prev.table))
                        })
                        .map(|(_, v)| v)
                });
                if let Some(src) = found {
                    let rec = discovered_state.table_record(&prev.table);
                    let creds = rec
                        .as_ref()
                        .map(|r| r.storage_credentials())
                        .unwrap_or_default();
                    let loc = rec
                        .as_ref()
                        .map(|r| r.location.as_str())
                        .or(prev.location.as_deref());
                    current_ver = Some(version_for_source(&prev.table, src.as_ref(), loc, &creds));
                }
            }
        }

        match current_ver {
            None => {
                drifts.push(SourceVersionDriftDto {
                    table: prev.table.clone(),
                    kind: prev.kind.clone(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: None,
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: None,
                    reason: format!("Table '{}' is no longer present", prev.table),
                });
            }
            Some(cur)
                if cur.fingerprint != prev.fingerprint
                    || cur.snapshot_id != prev.snapshot_id
                    || cur.etag != prev.etag
                    || cur.mtime_ms != prev.mtime_ms
                    || cur.size_bytes != prev.size_bytes =>
            {
                let reason = if prev.snapshot_id != cur.snapshot_id {
                    format!(
                        "Iceberg snapshot changed ({:?} -> {:?})",
                        prev.snapshot_id, cur.snapshot_id
                    )
                } else if prev.etag != cur.etag {
                    "Object ETag/version changed".into()
                } else if prev.mtime_ms != cur.mtime_ms || prev.size_bytes != cur.size_bytes {
                    "Backing file modified".into()
                } else {
                    "Source data version changed".into()
                };
                drifts.push(SourceVersionDriftDto {
                    table: prev.table.clone(),
                    kind: cur.kind,
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: Some(cur.fingerprint),
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: cur.snapshot_id,
                    reason,
                });
            }
            Some(_) => {}
        }
    }

    Ok(drifts)
}

pub(crate) fn validate_notebook_name(name: &str) -> exn::Result<(), ControlError> {
    if name.is_empty()
        || name.len() > 120
        || !name.ends_with(NOTEBOOK_SUFFIX)
        || name == NOTEBOOK_SUFFIX
        || name.starts_with('.')
        || name.contains("..")
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        exn::bail!(ControlError::invalid_sql(
            "Invalid notebook name: must be a flat filename matching [A-Za-z0-9._-]+.goose.sql"
        ));
    }
    Ok(())
}

fn ensure_safe_notebooks_dir(dir: &Path) -> exn::Result<PathBuf, ControlError> {
    if dir.exists() {
        let meta = std::fs::symlink_metadata(dir).map_err(|e| {
            ControlError::internal(format!("Cannot inspect notebooks directory: {e}"))
        })?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            exn::bail!(ControlError::access_denied(
                "Notebooks directory must be a real directory, not a symlink"
            ));
        }
    } else {
        std::fs::create_dir_all(dir).map_err(|e| {
            ControlError::internal(format!("Cannot create notebooks directory: {e}"))
        })?;
    }
    Ok(dir.to_path_buf())
}

fn ensure_target_not_symlink(path: &Path) -> exn::Result<(), ControlError> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() || !meta.is_file() {
            exn::bail!(ControlError::access_denied(
                "Refusing to access symlink or non-regular file in notebooks directory"
            ));
        }
    }
    Ok(())
}

fn extract_notebook_title(content: &str) -> Option<String> {
    for line in content.lines().take(20) {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("-- title:") {
            let title = rest.trim();
            if !title.is_empty() {
                return Some(title.to_owned());
            }
        }
    }
    None
}

fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let dir = ensure_safe_notebooks_dir(dir)?;
    let mut items = Vec::new();
    let entries = std::fs::read_dir(&dir)
        .map_err(|e| ControlError::internal(format!("Cannot read notebooks directory: {e}")))?;
    for entry in entries {
        let entry = entry
            .map_err(|e| ControlError::internal(format!("Cannot read notebook entry: {e}")))?;
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if validate_notebook_name(name).is_err() {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        let updated_at_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| u64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let title = std::fs::read_to_string(&path)
            .ok()
            .and_then(|text| extract_notebook_title(&text));
        items.push(NotebookMetaDto {
            name: name.to_owned(),
            title,
            updated_at_ms,
            size_bytes: meta.len(),
        });
    }
    items.sort_by(|a, b| {
        b.updated_at_ms
            .cmp(&a.updated_at_ms)
            .then_with(|| a.name.cmp(&b.name))
    });
    Ok(items)
}

fn read_notebook(dir: &Path, name: &str) -> exn::Result<(String, u64, u64), ControlError> {
    validate_notebook_name(name)?;
    let dir = ensure_safe_notebooks_dir(dir)?;
    let path = dir.join(name);
    ensure_target_not_symlink(&path)?;
    let meta = std::fs::symlink_metadata(&path)
        .map_err(|_| ControlError::table_not_found(format!("Notebook '{name}' not found")))?;
    if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
        exn::bail!(ControlError::invalid_sql(
            "Notebook file exceeds maximum supported size (4 MiB)"
        ));
    }
    let content = std::fs::read_to_string(&path)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")))?;
    let updated_at_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0);
    Ok((content, updated_at_ms, meta.len()))
}

fn write_notebook_atomic(
    dir: &Path,
    name: &str,
    content: &str,
) -> exn::Result<(u64, u64), ControlError> {
    validate_notebook_name(name)?;
    if content.len() > MAX_NOTEBOOK_BYTES {
        exn::bail!(ControlError::invalid_sql(
            "Notebook content exceeds maximum size (4 MiB)"
        ));
    }
    let dir = ensure_safe_notebooks_dir(dir)?;
    let target = dir.join(name);
    ensure_target_not_symlink(&target)?;

    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{name}.tmp.{}.{seq}", std::process::id());
    let tmp_path = dir.join(tmp_name);

    let write_res = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Failed to write notebook temp file: {err}"
        )));
    }
    if let Err(err) = std::fs::rename(&tmp_path, &target) {
        let _ = std::fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Failed to atomically replace notebook '{name}': {err}"
        )));
    }
    let meta = std::fs::metadata(&target)
        .map_err(|e| ControlError::internal(format!("Failed to stat saved notebook: {e}")))?;
    let updated_at_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0);
    Ok((updated_at_ms, meta.len()))
}

fn delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
    validate_notebook_name(name)?;
    let dir = ensure_safe_notebooks_dir(dir)?;
    let target = dir.join(name);
    ensure_target_not_symlink(&target)?;
    if !target.exists() {
        exn::bail!(ControlError::table_not_found(format!(
            "Notebook '{name}' not found"
        )));
    }
    std::fs::remove_file(&target)
        .map_err(|e| ControlError::internal(format!("Failed to delete notebook '{name}': {e}")))?;
    Ok(())
}

/// Enforces strict same-origin checks on unauthenticated local notebook writes (PUT/DELETE)
/// to block cross-site requests from arbitrary web pages.
pub(crate) fn verify_same_origin_write(req: &ParsedHttpRequest) -> exn::Result<(), ControlError> {
    if let Some(fetch_site) = req.headers.get("sec-fetch-site") {
        let site = fetch_site.trim();
        if !site.eq_ignore_ascii_case("same-origin") {
            exn::bail!(ControlError::access_denied(
                "Cross-site notebook write rejected (Sec-Fetch-Site must be same-origin)"
            ));
        }
    }
    if let Some(origin) = req.headers.get("origin") {
        let origin = origin.trim();
        let Some(host) = req
            .headers
            .get("host")
            .map(|h| h.trim())
            .filter(|h| !h.is_empty())
        else {
            exn::bail!(ControlError::access_denied(
                "Cross-origin notebook write rejected (missing Host header)"
            ));
        };
        let rest = origin
            .strip_prefix("http://")
            .or_else(|| origin.strip_prefix("https://"))
            .ok_or_else(|| {
                ControlError::access_denied("Cross-origin notebook write rejected (invalid Origin)")
            })?;
        if rest.contains('/') || rest.contains('@') || !rest.eq_ignore_ascii_case(host) {
            exn::bail!(ControlError::access_denied(
                "Cross-origin notebook write rejected (Origin does not match Host)"
            ));
        }
    }
    Ok(())
}

pub(crate) async fn route(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let sub = req.path.strip_prefix("/api/v1/notebooks").unwrap_or("");

    if sub == "/check-versions" && req.method == "POST" {
        let body: CheckVersionsBody = match serde_json::from_slice(&req.body) {
            Ok(v) => v,
            Err(e) => {
                return HttpOut::error(&ControlError::invalid_sql(format!(
                    "Invalid check-versions payload: {e}"
                )));
            }
        };
        let spec = match body.workspace {
            Some(val) => match crate::jobs::parse_remote_workspace(val) {
                Ok(s) => Some(s),
                Err(e) => return HttpOut::error(&e),
            },
            None => None,
        };
        let control = control.clone();
        let versions = body.versions;
        return match crate::spawn_blocking(move || {
            check_source_versions(&control, spec.as_ref(), &versions)
        })
        .await
        {
            Ok(Ok(changed)) => HttpOut::json(200, &json!({ "changed": changed })),
            Ok(Err(e)) => HttpOut::error(&e),
            Err(e) => HttpOut::error(&ControlError::internal(e.to_string())),
        };
    }

    let notebooks_dir = control.jobs.options.notebooks_dir.clone();
    if (sub.is_empty() || sub == "/") && req.method == "GET" {
        let Some(dir) = notebooks_dir else {
            return HttpOut::json(200, &json!({ "enabled": false, "notebooks": [] }));
        };
        return match crate::spawn_blocking(move || list_notebooks(&dir)).await {
            Ok(Ok(notebooks)) => {
                HttpOut::json(200, &json!({ "enabled": true, "notebooks": notebooks }))
            }
            Ok(Err(e)) => HttpOut::error(&e),
            Err(e) => HttpOut::error(&ControlError::internal(e.to_string())),
        };
    }

    let Some(raw_name) = sub.strip_prefix('/').filter(|s| !s.is_empty()) else {
        return HttpOut::json(404, &json!({ "error": "Not found" }));
    };
    let name = raw_name.to_owned();

    let Some(dir) = notebooks_dir else {
        return HttpOut::error_with_status(
            404,
            &ControlError::invalid_sql(
                "Workspace notebooks directory is not enabled on this server (start with -w Goosefile or --notebooks-dir)",
            ),
        );
    };

    match req.method.as_str() {
        "GET" => match crate::spawn_blocking(move || read_notebook(&dir, &name)).await {
            Ok(Ok((content, updated_at_ms, size_bytes))) => HttpOut::json(
                200,
                &json!({
                    "name": raw_name,
                    "content": content,
                    "updated_at_ms": updated_at_ms,
                    "size_bytes": size_bytes,
                }),
            ),
            Ok(Err(e)) => HttpOut::error(&e),
            Err(e) => HttpOut::error(&ControlError::internal(e.to_string())),
        },
        "PUT" => {
            if !control.jobs.options.requires_auth() {
                if let Err(e) = verify_same_origin_write(req) {
                    return HttpOut::error(&e);
                }
            }
            if !req.headers.get("content-type").is_some_and(|v| {
                v.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .eq_ignore_ascii_case("application/json")
            }) {
                return HttpOut::error_with_status(
                    415,
                    &ControlError::invalid_sql("Expected Content-Type application/json"),
                );
            }
            let body: PutNotebookBody = match serde_json::from_slice(&req.body) {
                Ok(v) => v,
                Err(e) => {
                    return HttpOut::error(&ControlError::invalid_sql(format!(
                        "Invalid notebook save payload: {e}"
                    )));
                }
            };
            let content = body.content;
            match crate::spawn_blocking(move || write_notebook_atomic(&dir, &name, &content)).await
            {
                Ok(Ok((updated_at_ms, size_bytes))) => HttpOut::json(
                    200,
                    &json!({
                        "name": raw_name,
                        "updated_at_ms": updated_at_ms,
                        "size_bytes": size_bytes,
                    }),
                ),
                Ok(Err(e)) => HttpOut::error(&e),
                Err(e) => HttpOut::error(&ControlError::internal(e.to_string())),
            }
        }
        "DELETE" => {
            if !control.jobs.options.requires_auth() {
                if let Err(e) = verify_same_origin_write(req) {
                    return HttpOut::error(&e);
                }
            }
            match crate::spawn_blocking(move || delete_notebook(&dir, &name)).await {
                Ok(Ok(())) => HttpOut::json(200, &json!({ "deleted": true, "name": raw_name })),
                Ok(Err(e)) => HttpOut::error(&e),
                Err(e) => HttpOut::error(&ControlError::internal(e.to_string())),
            }
        }
        _ => HttpOut::json(405, &json!({ "error": "Method not allowed" })),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    use super::*;
    use crate::http_server::route_request;
    use crate::ControlPlaneConfig;
    use crate::JobOptions;
    use crate::JobRequest;
    use crate::JobState;
    use crate::MemoryJobStore;

    fn make_req(
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
    ) -> ParsedHttpRequest {
        let mut h: HashMap<String, String> = headers
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), (*v).to_owned()))
            .collect();
        h.entry("host".into())
            .or_insert_with(|| "127.0.0.1:8080".into());
        ParsedHttpRequest {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            headers: h,
            body,
            keep_alive: false,
        }
    }

    async fn wait_job(control: &ControlPlane, id: u64) -> crate::JobRecord {
        for _ in 0..100 {
            if let Some(rec) = control.jobs.wait(id, Duration::from_millis(200)).await {
                if rec.state.terminal() {
                    return rec;
                }
            }
        }
        panic!("job {id} did not reach terminal state");
    }

    fn write_parquet_file(path: &Path, ids: &[i64], amounts: &[i64]) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ]));
        let id_vec = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &ids.iter()
                    .map(|&v| ScalarValue::Int64(v))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let amt_vec = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &amounts
                    .iter()
                    .map(|&v| ScalarValue::Int64(v))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        let batch = RowVector::new(schema.clone(), vec![id_vec, amt_vec]).unwrap();
        let mut writer = goose_io::StreamingParquetWriter::new(path, &schema, 65_536).unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap();
    }

    #[tokio::test]
    async fn cell_inputs_reuse_materialized_inline_and_spilled_results_without_reexecuting_source()
    {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("events.parquet");
        write_parquet_file(&pq_path, &[1, 2, 3, 4], &[10, 50, 100, 200]);

        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        })
        .with_job_store(
            Arc::new(MemoryJobStore::new(32)),
            JobOptions {
                scratch_dir: Some(dir.path().join("scratch")),
                ..Default::default()
            },
        )
        .unwrap();

        control
            .catalog
            .register_parquet("events", vec![pq_path.clone()])
            .unwrap();
        // Also register a small dimension table for step-3 join.
        let dim_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]);
        let dim_batch = RowVector::new(
            Arc::new(dim_schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(3), ScalarValue::Int64(4)],
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &[
                            ScalarValue::Utf8("spike".into()),
                            ScalarValue::Utf8("critical".into()),
                        ],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap();
        control.catalog.register_custom_table(
            "dim_labels",
            Arc::new(goose_io::MemoryTableSource::new(
                "dim_labels",
                dim_schema,
                vec![dim_batch],
            )),
        );

        // Step 1: materialize cell_1 from events.parquet
        let j1 = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT id, amount FROM events WHERE amount >= 50 ORDER BY id"),
            )
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        assert_eq!(j1.state, JobState::Succeeded);
        assert_eq!(j1.total_rows, 3);
        assert!(
            j1.source_versions
                .iter()
                .any(|v| v.table == "events" && v.kind == "parquet"),
            "expected parquet source version in {:?}",
            j1.source_versions
        );

        // Delete backing Parquet file to prove downstream cell reuses materialized output
        // and NEVER re-scans or re-executes Cell 1's source!
        std::fs::remove_file(&pq_path).unwrap();

        // Step 2: query materialized cell_1 as `high_events` with spill_parquet mode
        let mut req2 =
            JobRequest::sql("SELECT id, amount FROM high_events WHERE amount >= 100 ORDER BY id");
        req2.inputs.insert("high_events".into(), j1.job_id);
        req2.result_mode = Some("spill_parquet".into());
        let j2 = control.jobs.submit(control.clone(), req2).unwrap();
        let j2 = wait_job(&control, j2.job_id).await;
        assert_eq!(j2.state, JobState::Succeeded);
        assert_eq!(j2.total_rows, 2);
        assert!(j2.result_uri.is_some());

        // Step 3: join spilled Parquet cell result with live catalog dimension table
        let mut req3 = JobRequest::sql(
            "SELECT a.id, a.amount, d.label FROM cell_2 a JOIN dim_labels d ON a.id = d.id ORDER BY a.id",
        );
        req3.inputs.insert("cell_2".into(), j2.job_id);
        let j3 = control.jobs.submit(control.clone(), req3).unwrap();
        let j3 = wait_job(&control, j3.job_id).await;
        assert_eq!(j3.state, JobState::Succeeded);
        let page = control.jobs.page(&j3, 0, 10).unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(page[0][2], json!("spike"));
        assert_eq!(page[1][2], json!("critical"));
    }

    #[tokio::test]
    async fn cell_input_alias_conflicting_with_existing_table_is_rejected() {
        let control = ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
            .unwrap();
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            )],
        )
        .unwrap();
        control.catalog.register_custom_table(
            "orders",
            Arc::new(goose_io::MemoryTableSource::new(
                "orders",
                schema,
                vec![batch],
            )),
        );

        let j1 = control
            .jobs
            .submit(control.clone(), JobRequest::sql("SELECT 42 AS v"))
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        assert_eq!(j1.state, JobState::Succeeded);

        let mut req = JobRequest::sql("SELECT * FROM orders");
        req.inputs.insert("orders".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req)
            .expect_err("alias matching existing table must be rejected");
        assert!(
            err.message
                .contains("conflicts with an existing table or view"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn cell_input_limits_are_enforced_and_configurable_via_goosefile() {
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(16)),
                JobOptions {
                    max_input_rows: 3,
                    max_input_bytes: 1024 * 1024,
                    ..Default::default()
                },
            )
            .unwrap();

        let j1 = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT i FROM range(5) AS t(i)"),
            )
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        assert_eq!(j1.state, JobState::Succeeded);
        assert_eq!(j1.total_rows, 5);

        let mut req = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
        req.inputs.insert("cell_1".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req.clone())
            .expect_err("5 rows must exceed max_input_rows=3");
        assert!(
            err.message.contains("max_cell_input_rows")
                && err.message.contains("--max-cell-input-rows"),
            "error must explain how to adjust limit: {}",
            err.message
        );

        // Raising via Goosefile `set max_cell_input_rows = 10` succeeds.
        req.workspace = Some(
            WorkspaceSpec::parse(
                "set max_cell_input_rows = 10",
                goose_io::workspace::WorkspaceParseMode::File,
                goose_io::workspace::WorkspacePosture::RemoteUntrusted,
            )
            .unwrap(),
        );
        let j2 = control.jobs.submit(control.clone(), req).unwrap();
        let j2 = wait_job(&control, j2.job_id).await;
        assert_eq!(j2.state, JobState::Succeeded);
        let rows = control.jobs.page(&j2, 0, 5).unwrap();
        assert_eq!(rows[0][0], json!(5));
    }

    #[tokio::test]
    async fn source_version_drift_detects_modified_backing_parquet_file() {
        let dir = tempfile::tempdir().unwrap();
        let pq_path = dir.path().join("metrics.parquet");
        write_parquet_file(&pq_path, &[1, 2], &[10, 20]);

        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        })
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();
        control
            .catalog
            .register_parquet("metrics", vec![pq_path.clone()])
            .unwrap();

        let j1 = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT SUM(amount) FROM metrics"),
            )
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        assert_eq!(j1.state, JobState::Succeeded);
        assert!(!j1.source_versions.is_empty());

        // Unchanged file -> no drift.
        let drift_before = check_source_versions(&control, None, &j1.source_versions).unwrap();
        assert!(
            drift_before.is_empty(),
            "expected no drift, got {drift_before:?}"
        );

        // Overwrite Parquet file with an extra row (changes size + mtime + file version).
        std::thread::sleep(Duration::from_millis(20));
        write_parquet_file(&pq_path, &[1, 2, 3], &[10, 20, 99]);

        let drift_after = check_source_versions(&control, None, &j1.source_versions).unwrap();
        assert_eq!(drift_after.len(), 1);
        assert_eq!(drift_after[0].table, "metrics");
        assert!(drift_after[0].reason.contains("modified"));
    }

    #[tokio::test]
    async fn notebooks_api_rejects_cross_origin_and_traversal_and_writes_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let nb_dir = dir.path().join("notebooks");
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(8)),
                JobOptions {
                    notebooks_dir: Some(nb_dir.clone()),
                    ..Default::default()
                },
            )
            .unwrap();

        let body = serde_json::to_vec(&json!({
            "content": "-- goose:notebook v1\n-- title: Test Chain\n\n-- %% cell: step1\nSELECT 1\n"
        }))
        .unwrap();

        // Cross-origin PUT in local no-auth mode MUST be rejected (403) and not touch disk.
        let evil_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "https://evil.example"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        let resp = route_request(evil_put, ([127, 0, 0, 1], 8080).into(), &control).await;
        assert_eq!(resp.status, 403);
        assert!(!nb_dir.join("chain.goose.sql").exists());

        // Cross-site Sec-Fetch-Site MUST be rejected (403).
        let xsite_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("sec-fetch-site", "cross-site"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        let resp = route_request(xsite_put, ([127, 0, 0, 1], 8080).into(), &control).await;
        assert_eq!(resp.status, 403);

        // Path traversal / non-.goose.sql rejected (400).
        for bad in [
            "/api/v1/notebooks/..%2Fescape.goose.sql",
            "/api/v1/notebooks/.hidden.goose.sql",
            "/api/v1/notebooks/plain.sql",
        ] {
            let req = make_req(
                "PUT",
                bad,
                &[
                    ("host", "127.0.0.1:8080"),
                    ("origin", "http://127.0.0.1:8080"),
                    ("content-type", "application/json"),
                ],
                body.clone(),
            );
            let resp = route_request(req, ([127, 0, 0, 1], 8080).into(), &control).await;
            assert_eq!(resp.status, 400, "path {bad} should be rejected");
        }

        // Valid same-origin PUT writes atomically with no leftover temp files.
        let ok_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("sec-fetch-site", "same-origin"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        let resp = route_request(ok_put, ([127, 0, 0, 1], 8080).into(), &control).await;
        assert_eq!(resp.status, 200);
        let entries: Vec<String> = std::fs::read_dir(&nb_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["chain.goose.sql"]);

        // Cross-origin DELETE MUST be rejected (403) and keep file intact.
        let evil_del = make_req(
            "DELETE",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "https://evil.example"),
            ],
            Vec::new(),
        );
        let resp = route_request(evil_del, ([127, 0, 0, 1], 8080).into(), &control).await;
        assert_eq!(resp.status, 403);
        assert!(nb_dir.join("chain.goose.sql").exists());

        // Same-origin DELETE succeeds.
        let ok_del = make_req(
            "DELETE",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("sec-fetch-site", "same-origin"),
            ],
            Vec::new(),
        );
        let resp = route_request(ok_del, ([127, 0, 0, 1], 8080).into(), &control).await;
        assert_eq!(resp.status, 200);
        assert!(!nb_dir.join("chain.goose.sql").exists());
    }

    #[tokio::test]
    async fn notebooks_write_requires_query_write_scope_when_auth_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let nb_dir = dir.path().join("notebooks");
        let mut tokens = goose_io::auth::StaticTokens::default();
        tokens
            .add(
                "reader-tok",
                goose_io::auth::Principal {
                    subject: "reader".into(),
                    tenant: "default".into(),
                    scopes: BTreeSet::from(["query:read".into()]),
                    roles: Vec::new(),
                    quota: Default::default(),
                },
            )
            .unwrap();
        tokens
            .add(
                "writer-tok",
                goose_io::auth::Principal {
                    subject: "writer".into(),
                    tenant: "default".into(),
                    scopes: BTreeSet::from(["query:read".into(), "query:write".into()]),
                    roles: Vec::new(),
                    quota: Default::default(),
                },
            )
            .unwrap();
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(8)),
                JobOptions {
                    authenticator: Some(crate::jobs::Authenticator::Static(tokens)),
                    notebooks_dir: Some(nb_dir.clone()),
                    ..Default::default()
                },
            )
            .unwrap();

        let body = serde_json::to_vec(&json!({ "content": "-- goose:notebook v1\n" })).unwrap();

        // Reader can list notebooks (200), but cannot PUT (403).
        let list_req = make_req(
            "GET",
            "/api/v1/notebooks",
            &[("authorization", "Bearer reader-tok")],
            Vec::new(),
        );
        assert_eq!(
            route_request(list_req, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            200
        );
        let reader_put = make_req(
            "PUT",
            "/api/v1/notebooks/auth.goose.sql",
            &[
                ("authorization", "Bearer reader-tok"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(reader_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );

        // Writer succeeds (200).
        let writer_put = make_req(
            "PUT",
            "/api/v1/notebooks/auth.goose.sql",
            &[
                ("authorization", "Bearer writer-tok"),
                ("content-type", "application/json"),
            ],
            body,
        );
        assert_eq!(
            route_request(writer_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            200
        );
    }

    #[tokio::test]
    async fn cell_input_rejects_cross_owner_job_reference() {
        let control = ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
            .unwrap();

        let mut owner_a = control.clone();
        owner_a.principal = Arc::new(goose_io::auth::Principal {
            subject: "alice".into(),
            tenant: "default".into(),
            scopes: BTreeSet::from(["query:read".into()]),
            roles: Vec::new(),
            quota: Default::default(),
        });
        let j1 = control
            .jobs
            .submit(owner_a, JobRequest::sql("SELECT 7 AS secret_val"))
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        assert_eq!(j1.state, JobState::Succeeded);

        let mut owner_b = control.clone();
        owner_b.principal = Arc::new(goose_io::auth::Principal {
            subject: "bob".into(),
            tenant: "default".into(),
            scopes: BTreeSet::from(["query:read".into()]),
            roles: Vec::new(),
            quota: Default::default(),
        });
        let mut req = JobRequest::sql("SELECT * FROM cell_1");
        req.inputs.insert("cell_1".into(), j1.job_id);
        let err = control
            .jobs
            .submit(owner_b, req)
            .expect_err("cross-owner job input must be rejected");
        assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn notebooks_api_rejects_symlink_targets() {
        let dir = tempfile::tempdir().unwrap();
        let nb_dir = dir.path().join("notebooks");
        std::fs::create_dir_all(&nb_dir).unwrap();
        let outside = dir.path().join("outside.txt");
        std::fs::write(&outside, "secret").unwrap();
        std::os::unix::fs::symlink(&outside, nb_dir.join("link.goose.sql")).unwrap();

        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(8)),
                JobOptions {
                    notebooks_dir: Some(nb_dir),
                    ..Default::default()
                },
            )
            .unwrap();

        let get_req = make_req("GET", "/api/v1/notebooks/link.goose.sql", &[], Vec::new());
        assert_eq!(
            route_request(get_req, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );
        let put_req = make_req(
            "PUT",
            "/api/v1/notebooks/link.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("content-type", "application/json"),
            ],
            serde_json::to_vec(&json!({ "content": "overwritten" })).unwrap(),
        );
        assert_eq!(
            route_request(put_req, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "secret");
    }
}
