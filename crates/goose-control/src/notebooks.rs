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
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_io::workspace::WorkspaceSpec;
use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use crate::catalog_refresh;
use crate::http_protocol::spawn_checked;
use crate::http_protocol::Authority;
use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;

const MAX_NOTEBOOK_BYTES: usize = 4 * 1024 * 1024;
const FULL_HASH_MAX_BYTES: u64 = 16 * 1024 * 1024;
const PARTIAL_HASH_EDGE_BYTES: usize = 64 * 1024;
const NOTEBOOK_SUFFIX: &str = ".goose.sql";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
/// A notebook records one source version per referenced table.
const MAX_CHECK_VERSIONS: usize = 256;
/// Drift checks may stat remote objects and hash local files on the blocking pool, so the
/// server runs only a few at once and refuses the rest.
const MAX_CONCURRENT_VERSION_CHECKS: usize = 4;
static ACTIVE_VERSION_CHECKS: AtomicUsize = AtomicUsize::new(0);

/// One of the `MAX_CONCURRENT_VERSION_CHECKS` slots, held until the blocking check returns.
struct VersionCheckSlot(());

impl VersionCheckSlot {
    fn acquire() -> Option<Self> {
        if ACTIVE_VERSION_CHECKS.fetch_add(1, Ordering::AcqRel) >= MAX_CONCURRENT_VERSION_CHECKS {
            ACTIVE_VERSION_CHECKS.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Self(()))
    }
}

impl Drop for VersionCheckSlot {
    fn drop(&mut self) {
        ACTIVE_VERSION_CHECKS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Cancels the blocking check when its request future is dropped.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Drift checks only read state, so the connection abandons one when its client disconnects.
pub(crate) fn abandons_on_disconnect(req: &ParsedHttpRequest) -> bool {
    req.method == "POST" && req.path == "/api/v1/notebooks/check-versions"
}

fn validate_check_versions(versions: &[SourceVersionDto]) -> exn::Result<(), ControlError> {
    if versions.len() > MAX_CHECK_VERSIONS {
        exn::bail!(ControlError::invalid_sql(format!(
            "Too many source versions ({}); maximum is {MAX_CHECK_VERSIONS}",
            versions.len()
        )));
    }
    let mut tables = std::collections::HashSet::with_capacity(versions.len());
    for version in versions {
        if !tables.insert(version.table.to_ascii_lowercase()) {
            exn::bail!(ControlError::invalid_sql(format!(
                "Duplicate source version for table '{}'",
                goose_io::redact_uri(&version.table)
            )));
        }
    }
    Ok(())
}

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
    /// `"changed"` when backing data changed; `"unknown"` when the source cannot be resolved.
    #[serde(default = "default_changed_status")]
    pub status: String,
    pub previous_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    pub reason: String,
}

fn default_changed_status() -> String {
    "changed".into()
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

fn local_mtime_ms(meta: &std::fs::Metadata) -> Option<u64> {
    let modified = meta.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(dur.as_millis()).ok()
}

/// Mixes local file identity (size, inode, ctime, mtime) and content blake3 digest into `h`
/// so same-size, same-millisecond overwrites never evade drift detection.
fn hash_local_file(path: &Path, h: &mut blake3::Hasher) -> Option<(u64, Option<u64>)> {
    let meta = std::fs::metadata(path).ok()?;
    let len = meta.len();
    let mtime = local_mtime_ms(&meta);
    h.update(&len.to_le_bytes());
    if let Ok(modified) = meta.modified() {
        if let Ok(dur) = modified.duration_since(UNIX_EPOCH) {
            h.update(&dur.as_nanos().to_le_bytes());
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        h.update(&meta.ino().to_le_bytes());
        h.update(&meta.ctime().to_le_bytes());
        h.update(&meta.ctime_nsec().to_le_bytes());
    }
    if let Ok(mut file) = std::fs::File::open(path) {
        if len <= FULL_HASH_MAX_BYTES {
            let mut buf = [0u8; 64 * 1024];
            while let Ok(n) = file.read(&mut buf) {
                if n == 0 {
                    break;
                }
                h.update(&buf[..n]);
            }
        } else {
            let mut buf = vec![0u8; PARTIAL_HASH_EDGE_BYTES];
            if let Ok(n) = file.read(&mut buf) {
                h.update(&buf[..n]);
            }
            if file
                .seek(SeekFrom::End(-(PARTIAL_HASH_EDGE_BYTES as i64)))
                .is_ok()
            {
                if let Ok(n) = file.read(&mut buf) {
                    h.update(&buf[..n]);
                }
            }
        }
    }
    Some((len, mtime))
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
                if let Some((_, Some(ms))) = hash_local_file(&path, &mut h) {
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
                    if let Some((len, mtime)) = hash_local_file(&path, &mut h) {
                        total_size = total_size.saturating_add(len);
                        any_size = true;
                        if let Some(ms) = mtime {
                            max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
                        }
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
    let redacted_table = goose_io::redact_uri(table);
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
                    if let Some((_, ms)) = hash_local_file(&path, &mut h) {
                        mtime_ms = ms;
                    }
                }
                if size_bytes.is_none() {
                    size_bytes = Some(len);
                }
            }
        }
        return SourceVersionDto {
            table: redacted_table,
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
            table: redacted_table,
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
            table: redacted_table,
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
            table: redacted_table,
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
        let fingerprint = format!("sample:{redacted_table}:{rows:?}");
        return SourceVersionDto {
            table: redacted_table,
            kind: "sample".into(),
            location: None,
            snapshot_id: None,
            etag: None,
            mtime_ms: None,
            size_bytes: source.estimated_size_bytes(),
            fingerprint,
        };
    }

    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value);
    let size = source.estimated_size_bytes();
    let fingerprint = format!("memory:{redacted_table}:{rows:?}:{size:?}");
    SourceVersionDto {
        table: redacted_table,
        kind: "memory".into(),
        location: location
            .filter(|l| !l.is_empty() && !l.starts_with("memory://"))
            .map(goose_io::redact_uri),
        snapshot_id: None,
        etag: None,
        mtime_ms: None,
        size_bytes: size,
        fingerprint,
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

    // Snapshot the sources, then stat and hash them without holding the catalog lock.
    let resolved: Vec<_> = {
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
        table_names
            .into_iter()
            .map(|name| {
                let source = effective
                    .get(&name)
                    .or_else(|| {
                        effective
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(&name))
                            .map(|(_, v)| v)
                    })
                    .cloned();
                let record = state.table_record(&name);
                (name, source, record)
            })
            .collect()
    };

    let mut out = Vec::with_capacity(resolved.len());
    for (name, source, record) in resolved {
        let Some(src) = source else {
            out.push(SourceVersionDto {
                table: goose_io::redact_uri(&name),
                kind: "unknown".into(),
                location: None,
                snapshot_id: None,
                etag: None,
                mtime_ms: None,
                size_bytes: None,
                fingerprint: "unknown".into(),
            });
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

/// Checks recorded source versions against live server-known catalog/workspace sources.
/// Never trusts client-supplied `location` paths.
/// Stops between tables once `cancel` is set or the current inspection deadline expires.
pub(crate) fn check_source_versions(
    control: &ControlPlane,
    workspace: Option<&WorkspaceSpec>,
    previous: &[SourceVersionDto],
    cancel: &AtomicBool,
) -> exn::Result<Vec<SourceVersionDriftDto>, ControlError> {
    let probe = control.session_overlay();
    if let Some(spec) = workspace {
        probe.apply_workspace(spec, goose_io::workspace::WorkspacePosture::RemoteUntrusted)?;
    }

    let mut drifts = Vec::new();
    for prev in previous {
        if cancel.load(Ordering::Acquire) {
            exn::bail!(ControlError::cancelled("Source version check abandoned"));
        }
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ControlError::cancelled("Source version check timed out"));
        }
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
            // Resolve lazy workspace-mounted tables using ONLY server/workspace definitions,
            // never trusting client-supplied `prev.location`.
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
                    let loc = rec.as_ref().map(|r| r.location.as_str());
                    current_ver = Some(version_for_source(&prev.table, src.as_ref(), loc, &creds));
                }
            }
        }

        match current_ver {
            None => {
                let safe_table = goose_io::redact_uri(&prev.table);
                drifts.push(SourceVersionDriftDto {
                    table: safe_table.clone(),
                    kind: prev.kind.clone(),
                    status: "unknown".into(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: None,
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: None,
                    reason: format!(
                        "Source version unknown (table '{safe_table}' not found in current catalog/workspace)"
                    ),
                });
            }
            Some(cur) if cur.fingerprint == "unknown" || prev.fingerprint == "unknown" => {
                drifts.push(SourceVersionDriftDto {
                    table: goose_io::redact_uri(&prev.table),
                    kind: cur.kind,
                    status: "unknown".into(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: Some(cur.fingerprint),
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: cur.snapshot_id,
                    reason: "Source version unknown".into(),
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
                } else if prev.mtime_ms != cur.mtime_ms
                    || prev.size_bytes != cur.size_bytes
                    || cur.fingerprint != prev.fingerprint
                {
                    "Backing file modified".into()
                } else {
                    "Source data version changed".into()
                };
                drifts.push(SourceVersionDriftDto {
                    table: goose_io::redact_uri(&prev.table),
                    kind: cur.kind,
                    status: "changed".into(),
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

fn is_windows_reserved_stem(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or("");
    matches!(
        stem.to_ascii_uppercase().as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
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
        || is_windows_reserved_stem(name)
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        exn::bail!(ControlError::invalid_sql(
            "Invalid notebook name: must be a flat non-reserved filename matching [A-Za-z0-9._-]+.goose.sql"
        ));
    }
    Ok(())
}

/// Reads the leading bytes that may hold a notebook title. A multi-byte character cut at the
/// probe boundary is dropped instead of discarding the whole prefix.
fn probe_notebook_title(file: impl Read) -> Option<String> {
    const TITLE_PROBE_BYTES: usize = 2048;
    let mut head = Vec::with_capacity(TITLE_PROBE_BYTES);
    file.take(TITLE_PROBE_BYTES as u64)
        .read_to_end(&mut head)
        .ok()?;
    let text = match std::str::from_utf8(&head) {
        Ok(text) => text,
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&head[..e.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    extract_notebook_title(text)
}

/// Reads a whole notebook, bounded by `MAX_NOTEBOOK_BYTES` even when the file grows after its
/// size was checked.
fn read_notebook_text(file: impl Read, name: &str) -> exn::Result<String, ControlError> {
    let mut bytes = Vec::new();
    file.take(MAX_NOTEBOOK_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")))?;
    if bytes.len() > MAX_NOTEBOOK_BYTES {
        exn::bail!(ControlError::invalid_sql(
            "Notebook file exceeds maximum supported size (4 MiB)"
        ));
    }
    String::from_utf8(bytes)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")).into())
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

#[cfg(unix)]
mod safe_fs {
    use std::ffi::CString;
    use std::fs::File;
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;
    use std::os::fd::OwnedFd;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::time::UNIX_EPOCH;

    use super::probe_notebook_title;
    use super::read_notebook_text;
    use super::validate_notebook_name;
    use super::NotebookMetaDto;
    use super::MAX_NOTEBOOK_BYTES;
    use super::TEMP_SEQ;
    use crate::ControlError;

    fn c_name(s: &str) -> exn::Result<CString, ControlError> {
        CString::new(s).map_err(|_| ControlError::invalid_sql("Invalid notebook filename").into())
    }

    fn open_notebooks_dir_fd(
        dir: &Path,
        create: bool,
    ) -> exn::Result<Option<OwnedFd>, ControlError> {
        if !dir.exists() {
            if !create {
                return Ok(None);
            }
            std::fs::create_dir_all(dir).map_err(|e| {
                ControlError::internal(format!("Cannot create notebooks directory: {e}"))
            })?;
        }
        let c_dir = CString::new(dir.as_os_str().as_bytes())
            .map_err(|_| ControlError::invalid_sql("Invalid notebooks directory path"))?;
        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: `c_dir` is a valid NUL-terminated path and flags require an existing non-symlink
        // directory.
        let fd = unsafe { libc::open(c_dir.as_ptr(), flags) };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ELOOP) || err.raw_os_error() == Some(libc::ENOTDIR)
            {
                exn::bail!(ControlError::access_denied(
                    "Notebooks directory must be a real directory, not a symlink"
                ));
            }
            exn::bail!(ControlError::internal(format!(
                "Cannot open notebooks directory: {err}"
            )));
        }
        // SAFETY: `fd` is a freshly opened, valid file descriptor owned exclusively by us.
        Ok(Some(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn open_file_at(dir_fd: &OwnedFd, name: &str) -> exn::Result<File, ControlError> {
        let cname = c_name(name)?;
        let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: `dir_fd` is a valid open directory fd and `cname` is a valid flat filename.
        let fd = unsafe { libc::openat(dir_fd.as_raw_fd(), cname.as_ptr(), flags) };
        if fd < 0 {
            let err = std::io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENOENT) => Err(ControlError::table_not_found(format!(
                    "Notebook '{name}' not found"
                ))
                .into()),
                Some(libc::ELOOP) => Err(ControlError::access_denied(
                    "Refusing to follow symlink in notebooks directory",
                )
                .into()),
                _ => Err(
                    ControlError::internal(format!("Cannot open notebook '{name}': {err}")).into(),
                ),
            };
        }
        // SAFETY: `fd` is a freshly opened, valid file descriptor owned exclusively by us.
        let file = unsafe { File::from_raw_fd(fd) };
        let meta = file.metadata().map_err(|e| {
            ControlError::internal(format!("Cannot inspect notebook '{name}': {e}"))
        })?;
        if !meta.is_file() {
            exn::bail!(ControlError::access_denied(
                "Refusing to read non-regular file in notebooks directory"
            ));
        }
        Ok(file)
    }

    pub(super) fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
        let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
            return Ok(Vec::new());
        };
        let mut items = Vec::new();
        let entries = std::fs::read_dir(dir)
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
            let Ok(mut file) = open_file_at(&dir_fd, name) else {
                continue;
            };
            let Ok(meta) = file.metadata() else {
                continue;
            };
            if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
                continue;
            }
            let updated_at_ms = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .and_then(|d| u64::try_from(d.as_millis()).ok())
                .unwrap_or(0);
            let title = probe_notebook_title(&mut file);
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

    pub(super) fn read_notebook(
        dir: &Path,
        name: &str,
    ) -> exn::Result<(String, u64, u64), ControlError> {
        validate_notebook_name(name)?;
        let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
            exn::bail!(ControlError::table_not_found(format!(
                "Notebook '{name}' not found"
            )));
        };
        let mut file = open_file_at(&dir_fd, name)?;
        let meta = file.metadata().map_err(|e| {
            ControlError::internal(format!("Cannot inspect notebook '{name}': {e}"))
        })?;
        if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
            exn::bail!(ControlError::invalid_sql(
                "Notebook file exceeds maximum supported size (4 MiB)"
            ));
        }
        let content = read_notebook_text(&mut file, name)?;
        let updated_at_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| u64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let size = content.len() as u64;
        Ok((content, updated_at_ms, size))
    }

    pub(super) fn write_notebook_atomic(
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
        let dir_fd = open_notebooks_dir_fd(dir, true)?.expect("create=true returns Some");
        let c_target = c_name(name)?;

        // Reject replacing a pre-existing symlink target via `fstatat(..., AT_SYMLINK_NOFOLLOW)`.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `dir_fd` is valid and `c_target` is NUL-terminated.
        if unsafe {
            libc::fstatat(
                dir_fd.as_raw_fd(),
                c_target.as_ptr(),
                &mut st,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } == 0
            && (st.st_mode & libc::S_IFMT) != libc::S_IFREG
        {
            exn::bail!(ControlError::access_denied(
                "Refusing to overwrite symlink or non-regular file in notebooks directory"
            ));
        }

        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{name}.tmp.{}.{seq}", std::process::id());
        let c_tmp = c_name(&tmp_name)?;
        let flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: `dir_fd` is valid and `c_tmp` is a unique flat sibling filename.
        let tmp_fd = unsafe { libc::openat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), flags, 0o600) };
        if tmp_fd < 0 {
            let err = std::io::Error::last_os_error();
            exn::bail!(ControlError::internal(format!(
                "Failed to create notebook temp file: {err}"
            )));
        }
        // SAFETY: `tmp_fd` is a freshly created fd owned exclusively by us.
        let mut tmp_file = unsafe { File::from_raw_fd(tmp_fd) };
        let write_res = (|| -> std::io::Result<std::fs::Metadata> {
            tmp_file.write_all(content.as_bytes())?;
            tmp_file.sync_all()?;
            tmp_file.metadata()
        })();
        drop(tmp_file);
        let meta = match write_res {
            Ok(m) => m,
            Err(err) => {
                // SAFETY: `dir_fd` and `c_tmp` are valid.
                unsafe {
                    libc::unlinkat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), 0);
                }
                exn::bail!(ControlError::internal(format!(
                    "Failed to write notebook temp file: {err}"
                )));
            }
        };
        // SAFETY: `dir_fd`, `c_tmp`, and `c_target` are valid; `renameat` atomically replaces
        // the directory entry inside the pinned directory fd without path-traversal TOCTOU.
        if unsafe {
            libc::renameat(
                dir_fd.as_raw_fd(),
                c_tmp.as_ptr(),
                dir_fd.as_raw_fd(),
                c_target.as_ptr(),
            )
        } != 0
        {
            let err = std::io::Error::last_os_error();
            unsafe {
                libc::unlinkat(dir_fd.as_raw_fd(), c_tmp.as_ptr(), 0);
            }
            exn::bail!(ControlError::internal(format!(
                "Failed to atomically replace notebook '{name}': {err}"
            )));
        }
        let updated_at_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| u64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        Ok((updated_at_ms, meta.len()))
    }

    pub(super) fn delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
        validate_notebook_name(name)?;
        let Some(dir_fd) = open_notebooks_dir_fd(dir, false)? else {
            exn::bail!(ControlError::table_not_found(format!(
                "Notebook '{name}' not found"
            )));
        };
        let c_target = c_name(name)?;
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `dir_fd` and `c_target` are valid.
        if unsafe {
            libc::fstatat(
                dir_fd.as_raw_fd(),
                c_target.as_ptr(),
                &mut st,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ENOENT) {
                exn::bail!(ControlError::table_not_found(format!(
                    "Notebook '{name}' not found"
                )));
            }
            exn::bail!(ControlError::internal(format!(
                "Cannot inspect notebook '{name}': {err}"
            )));
        }
        if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
            exn::bail!(ControlError::access_denied(
                "Refusing to delete symlink or non-regular file in notebooks directory"
            ));
        }
        // SAFETY: `dir_fd` and `c_target` are valid; unlink operates on the pinned directory fd.
        if unsafe { libc::unlinkat(dir_fd.as_raw_fd(), c_target.as_ptr(), 0) } != 0 {
            let err = std::io::Error::last_os_error();
            exn::bail!(ControlError::internal(format!(
                "Failed to delete notebook '{name}': {err}"
            )));
        }
        Ok(())
    }
}

#[cfg(not(unix))]
mod safe_fs {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::time::UNIX_EPOCH;

    use super::probe_notebook_title;
    use super::read_notebook_text;
    use super::validate_notebook_name;
    use super::NotebookMetaDto;
    use super::MAX_NOTEBOOK_BYTES;
    use super::TEMP_SEQ;
    use crate::ControlError;

    fn ensure_dir(dir: &Path, create: bool) -> exn::Result<bool, ControlError> {
        if !dir.exists() {
            if !create {
                return Ok(false);
            }
            std::fs::create_dir_all(dir).map_err(|e| {
                ControlError::internal(format!("Cannot create notebooks directory: {e}"))
            })?;
        }
        let meta = std::fs::symlink_metadata(dir).map_err(|e| {
            ControlError::internal(format!("Cannot inspect notebooks directory: {e}"))
        })?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            exn::bail!(ControlError::access_denied(
                "Notebooks directory must be a real directory, not a symlink"
            ));
        }
        Ok(true)
    }

    pub(super) fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
        if !ensure_dir(dir, false)? {
            return Ok(Vec::new());
        }
        let mut items = Vec::new();
        for entry in std::fs::read_dir(dir)
            .map_err(|e| ControlError::internal(format!("Cannot read notebooks directory: {e}")))?
        {
            let entry = entry
                .map_err(|e| ControlError::internal(format!("Cannot read notebook entry: {e}")))?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if validate_notebook_name(&name).is_err() {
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
            let title = std::fs::File::open(&path)
                .ok()
                .and_then(probe_notebook_title);
            items.push(NotebookMetaDto {
                name,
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

    pub(super) fn read_notebook(
        dir: &Path,
        name: &str,
    ) -> exn::Result<(String, u64, u64), ControlError> {
        validate_notebook_name(name)?;
        if !ensure_dir(dir, false)? {
            exn::bail!(ControlError::table_not_found(format!(
                "Notebook '{name}' not found"
            )));
        }
        let path = dir.join(name);
        let meta = std::fs::symlink_metadata(&path)
            .map_err(|_| ControlError::table_not_found(format!("Notebook '{name}' not found")))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            exn::bail!(ControlError::access_denied(
                "Refusing to access symlink or non-regular file in notebooks directory"
            ));
        }
        if meta.len() > MAX_NOTEBOOK_BYTES as u64 {
            exn::bail!(ControlError::invalid_sql(
                "Notebook file exceeds maximum supported size (4 MiB)"
            ));
        }
        let file = std::fs::File::open(&path)
            .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")))?;
        let content = read_notebook_text(file, name)?;
        let updated_at_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| u64::try_from(d.as_millis()).ok())
            .unwrap_or(0);
        let size = content.len() as u64;
        Ok((content, updated_at_ms, size))
    }

    pub(super) fn write_notebook_atomic(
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
        ensure_dir(dir, true)?;
        let target = dir.join(name);
        if let Ok(meta) = std::fs::symlink_metadata(&target) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                exn::bail!(ControlError::access_denied(
                    "Refusing to overwrite symlink or non-regular file in notebooks directory"
                ));
            }
        }
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = dir.join(format!(".{name}.tmp.{}.{seq}", std::process::id()));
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

    pub(super) fn delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
        validate_notebook_name(name)?;
        if !ensure_dir(dir, false)? {
            exn::bail!(ControlError::table_not_found(format!(
                "Notebook '{name}' not found"
            )));
        }
        let target = dir.join(name);
        let meta = std::fs::symlink_metadata(&target)
            .map_err(|_| ControlError::table_not_found(format!("Notebook '{name}' not found")))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            exn::bail!(ControlError::access_denied(
                "Refusing to delete symlink or non-regular file in notebooks directory"
            ));
        }
        std::fs::remove_file(&target)
            .map_err(|e| ControlError::internal(format!("Failed to delete notebook '{name}': {e}")))
    }
}

/// Enforces strict same-origin and Host allowlist checks on unauthenticated local notebook writes
/// (PUT/DELETE) to block both cross-site requests and DNS rebinding attacks.
pub(crate) fn verify_same_origin_write(
    req: &ParsedHttpRequest,
    local: SocketAddr,
) -> exn::Result<(), ControlError> {
    if let Some(fetch_site) = req.headers.get("sec-fetch-site") {
        if !fetch_site.trim().eq_ignore_ascii_case("same-origin") {
            exn::bail!(ControlError::access_denied(
                "Cross-site notebook write rejected (Sec-Fetch-Site must be same-origin)"
            ));
        }
    }
    let Some(host) = req
        .headers
        .get("host")
        .map(|h| h.trim())
        .filter(|h| !h.is_empty())
    else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (missing Host header)"
        ));
    };
    let Some(authority) = Authority::parse(host) else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (invalid Host header)"
        ));
    };
    if !authority.matches_socket(local) {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (Host is not an allowed loopback/bound address)"
        ));
    }
    let Some(origin) = req
        .headers
        .get("origin")
        .map(|o| o.trim())
        .filter(|o| !o.is_empty())
    else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (missing Origin header in local unauthenticated mode)"
        ));
    };
    if origin.eq_ignore_ascii_case("null") || !authority.matches_origin(origin) {
        exn::bail!(ControlError::access_denied(
            "Cross-origin notebook write rejected (Origin does not match Host)"
        ));
    }
    Ok(())
}

pub(crate) async fn route(
    req: &ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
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
        if let Err(e) = validate_check_versions(&body.versions) {
            return HttpOut::error(&e);
        }
        let spec = match body.workspace {
            Some(val) => match crate::jobs::parse_remote_workspace(val) {
                Ok(s) => Some(s),
                Err(e) => return HttpOut::error(&e),
            },
            None => None,
        };
        let Some(slot) = VersionCheckSlot::acquire() else {
            return HttpOut::error(&ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                "Too many concurrent source version checks; retry later",
            ));
        };
        let timeout = req
            .headers
            .get("x-goose-timeout-ms")
            .and_then(|v| v.parse::<u64>().ok());
        let cancel = Arc::new(AtomicBool::new(false));
        let _abandon = CancelOnDrop(cancel.clone());
        let control = control.clone();
        let versions = body.versions;
        return match spawn_checked("Source version check failed", move || {
            let _slot = slot;
            let _context = control.global.enter();
            let _tenant = control.enter_tenant();
            let _limits = control.enter_inspection_limits(timeout);
            check_source_versions(&control, spec.as_ref(), &versions, &cancel)
        })
        .await
        {
            Ok(changed) => HttpOut::json(200, &json!({ "changed": changed })),
            Err(e) => HttpOut::error(&e),
        };
    }

    let notebooks_dir = control.jobs.options.notebooks_dir.clone();
    if (sub.is_empty() || sub == "/") && req.method == "GET" {
        let Some(dir) = notebooks_dir else {
            return HttpOut::json(200, &json!({ "enabled": false, "notebooks": [] }));
        };
        return match crate::spawn_blocking(move || safe_fs::list_notebooks(&dir)).await {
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
        "GET" => match crate::spawn_blocking(move || safe_fs::read_notebook(&dir, &name)).await {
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
                if let Err(e) = verify_same_origin_write(req, local) {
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
            match crate::spawn_blocking(move || {
                safe_fs::write_notebook_atomic(&dir, &name, &content)
            })
            .await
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
                if let Err(e) = verify_same_origin_write(req, local) {
                    return HttpOut::error(&e);
                }
            }
            match crate::spawn_blocking(move || safe_fs::delete_notebook(&dir, &name)).await {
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
    use crate::JobStore;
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
            http_11: true,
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
        assert!(j1
            .source_versions
            .iter()
            .any(|v| v.table == "events" && v.kind == "parquet"));

        // Delete backing Parquet file to prove downstream cell reuses materialized output.
        std::fs::remove_file(&pq_path).unwrap();

        let mut req2 =
            JobRequest::sql("SELECT id, amount FROM high_events WHERE amount >= 100 ORDER BY id");
        req2.inputs.insert("high_events".into(), j1.job_id);
        req2.result_mode = Some("spill_parquet".into());
        let j2 = control.jobs.submit(control.clone(), req2).unwrap();
        let j2 = wait_job(&control, j2.job_id).await;
        assert_eq!(j2.state, JobState::Succeeded);
        assert_eq!(j2.total_rows, 2);
        assert!(j2.result_uri.is_some());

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
    async fn cell_input_alias_rejects_exact_leaf_and_lazy_directory_mount_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        write_parquet_file(&data_dir.join("lazy_events.parquet"), &[1], &[10]);

        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        })
        .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
        .unwrap();

        // Mount lazy directory `raw` containing `lazy_events.parquet` (never queried yet).
        let ws = WorkspaceSpec::parse(
            &format!("mount raw directory \"{}\"", data_dir.display()),
            goose_io::workspace::WorkspaceParseMode::File,
            goose_io::workspace::WorkspacePosture::TrustedHost,
        )
        .unwrap();
        control.reload_workspace(None, Some(&ws)).unwrap();

        // Register a qualified table `sales.orders`.
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            )],
        )
        .unwrap();
        control.catalog.register_custom_table(
            "sales.orders",
            Arc::new(goose_io::MemoryTableSource::new(
                "sales.orders",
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

        // Leaf conflict: `orders` conflicts with `sales.orders`.
        let mut req_leaf = JobRequest::sql("SELECT * FROM orders");
        req_leaf.inputs.insert("orders".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_leaf)
            .expect_err("leaf alias `orders` must conflict with `sales.orders`");
        assert!(err
            .message
            .contains("conflicts with an existing table or view"));

        // Lazy directory mount conflict: `lazy_events` conflicts with undiscovered
        // `raw.lazy_events`.
        let mut req_lazy = JobRequest::sql("SELECT * FROM lazy_events");
        req_lazy.inputs.insert("lazy_events".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_lazy)
            .expect_err("alias `lazy_events` must conflict with lazy mounted `raw.lazy_events`");
        assert!(err
            .message
            .contains("conflicts with an existing table or view"));
    }

    #[tokio::test]
    async fn request_workspace_can_only_tighten_never_raise_server_input_limits() {
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(16)),
                JobOptions {
                    max_input_rows: 5,
                    max_input_bytes: 1024 * 1024,
                    ..Default::default()
                },
            )
            .unwrap();

        let j_big = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT i FROM range(8) AS t(i)"),
            )
            .unwrap();
        let j_big = wait_job(&control, j_big.job_id).await;
        assert_eq!(j_big.total_rows, 8);

        // Untrusted request workspace tries to raise cap to 1000 -> MUST still be rejected at
        // server cap (5)!
        let mut req_raise = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
        req_raise.inputs.insert("cell_1".into(), j_big.job_id);
        req_raise.workspace = Some(
            WorkspaceSpec::parse(
                "set max_cell_input_rows = 1000",
                goose_io::workspace::WorkspaceParseMode::File,
                goose_io::workspace::WorkspacePosture::RemoteUntrusted,
            )
            .unwrap(),
        );
        let err = control
            .jobs
            .submit(control.clone(), req_raise)
            .expect_err("untrusted request must NOT be able to raise server max_input_rows");
        assert!(err
            .message
            .contains("exceeds cell input row limit (5 rows)"));
        assert!(err.message.contains("--max-cell-input-rows"));

        // Tightening below server cap (e.g. 2 rows on a 4-row job) IS enforced.
        let j_small = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT i FROM range(4) AS t(i)"),
            )
            .unwrap();
        let j_small = wait_job(&control, j_small.job_id).await;
        let mut req_tighten = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
        req_tighten.inputs.insert("cell_1".into(), j_small.job_id);
        req_tighten.workspace = Some(
            WorkspaceSpec::parse(
                "set max_cell_input_rows = 2",
                goose_io::workspace::WorkspaceParseMode::File,
                goose_io::workspace::WorkspacePosture::RemoteUntrusted,
            )
            .unwrap(),
        );
        let err = control
            .jobs
            .submit(control.clone(), req_tighten)
            .expect_err("tighter per-request cap (2) must reject 4 rows");
        assert!(err
            .message
            .contains("exceeds cell input row limit (2 rows)"));

        // Duplicate aliases pointing to the SAME job_id count rows/bytes only ONCE!
        let mut req_dedup =
            JobRequest::sql("SELECT COUNT(*) FROM cell_1 JOIN my_rows ON cell_1.i = my_rows.i");
        req_dedup.inputs.insert("cell_1".into(), j_small.job_id);
        req_dedup.inputs.insert("my_rows".into(), j_small.job_id);
        let j_dedup = control.jobs.submit(control.clone(), req_dedup).unwrap();
        let j_dedup = wait_job(&control, j_dedup.job_id).await;
        assert_eq!(j_dedup.state, JobState::Succeeded);
    }

    #[tokio::test]
    async fn byte_limits_unknown_bytes_and_cumulative_multi_input_caps_are_enforced() {
        let store = Arc::new(MemoryJobStore::new(16));
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                store.clone(),
                JobOptions {
                    max_input_rows: 10,
                    max_input_bytes: 64,
                    ..Default::default()
                },
            )
            .unwrap();

        // Produce 2 jobs of 4 rows each (cumulative 8 rows <= 10, but check byte limit & unknown
        // total_bytes).
        let j1 = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT i, 'payload_0123456789' AS txt FROM range(4) AS t(i)"),
            )
            .unwrap();
        let j1 = wait_job(&control, j1.job_id).await;
        let j2 = control
            .jobs
            .submit(
                control.clone(),
                JobRequest::sql("SELECT i, 'payload_0123456789' AS txt FROM range(4) AS t(i)"),
            )
            .unwrap();
        let j2 = wait_job(&control, j2.job_id).await;

        // Clear recorded `result.total_bytes` on j1 to prove unknown total_bytes does NOT bypass
        // byte cap!
        let mut rec1 = store.get(j1.job_id).unwrap();
        rec1.result.total_bytes = None;
        store.update(&rec1).unwrap();

        let mut req_unknown_bytes = JobRequest::sql("SELECT COUNT(*) FROM cell_1");
        req_unknown_bytes.inputs.insert("cell_1".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_unknown_bytes)
            .expect_err("unknown total_bytes must inspect actual bytes and enforce 64-byte limit");
        assert!(err
            .message
            .contains("exceeds cell input byte limit (64 bytes)"));

        // Cumulative row cap across 2 distinct jobs (6 + 6 = 12 > 10).
        let control_rows = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(16)),
                JobOptions {
                    max_input_rows: 10,
                    max_input_bytes: 1024 * 1024,
                    ..Default::default()
                },
            )
            .unwrap();
        let a = wait_job(
            &control_rows,
            control_rows
                .jobs
                .submit(
                    control_rows.clone(),
                    JobRequest::sql("SELECT i FROM range(6) AS t(i)"),
                )
                .unwrap()
                .job_id,
        )
        .await;
        let b = wait_job(
            &control_rows,
            control_rows
                .jobs
                .submit(
                    control_rows.clone(),
                    JobRequest::sql("SELECT i FROM range(6) AS t(i)"),
                )
                .unwrap()
                .job_id,
        )
        .await;
        let mut req_cum = JobRequest::sql("SELECT * FROM c1 UNION ALL SELECT * FROM c2");
        req_cum.inputs.insert("c1".into(), a.job_id);
        req_cum.inputs.insert("c2".into(), b.job_id);
        let err = control_rows
            .jobs
            .submit(control_rows.clone(), req_cum)
            .expect_err("cumulative 12 rows must exceed max_input_rows=10");
        assert!(err.message.contains("cumulative 12 rows"));
        let _ = j2;
    }

    #[tokio::test]
    async fn evicted_non_succeeded_cross_tenant_and_idempotency_inputs_behave_correctly() {
        let store = Arc::new(MemoryJobStore::new(2));
        let control = ControlPlane::new(Default::default())
            .with_job_store(store.clone(), JobOptions::default())
            .unwrap();

        // 1. Evicted upstream job -> HTTP 410 Gone (ErrorCode::Expired).
        let j1 = wait_job(
            &control,
            control
                .jobs
                .submit(control.clone(), JobRequest::sql("SELECT 1 AS a"))
                .unwrap()
                .job_id,
        )
        .await;
        let _j2 = wait_job(
            &control,
            control
                .jobs
                .submit(control.clone(), JobRequest::sql("SELECT 2 AS a"))
                .unwrap()
                .job_id,
        )
        .await;
        let j3 = wait_job(
            &control,
            control
                .jobs
                .submit(control.clone(), JobRequest::sql("SELECT 3 AS a"))
                .unwrap()
                .job_id,
        )
        .await;
        assert!(
            store.get(j1.job_id).is_none(),
            "j1 should be evicted from store(cap=2)"
        );

        let mut req_evicted = JobRequest::sql("SELECT * FROM cell_1");
        req_evicted.inputs.insert("cell_1".into(), j1.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_evicted)
            .expect_err("evicted upstream job must return Expired");
        assert_eq!(err.code, goose_ir::ErrorCode::Expired);
        assert_eq!(err.code.http_status(), 410);

        // 2. Upstream job in FAILED state -> rejected.
        let mut failed_rec = store.get(j3.job_id).unwrap();
        failed_rec.state = JobState::Failed;
        store.update(&failed_rec).unwrap();
        let mut req_failed = JobRequest::sql("SELECT * FROM cell_1");
        req_failed.inputs.insert("cell_1".into(), j3.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_failed)
            .expect_err("FAILED upstream job must be rejected");
        assert!(err.message.contains("expected SUCCEEDED"));

        // 3. Upstream job in RUNNING state -> rejected.
        let mut running_rec = store.get(j3.job_id).unwrap();
        running_rec.state = JobState::Running;
        store.update(&running_rec).unwrap();
        let mut req_running = JobRequest::sql("SELECT * FROM cell_1");
        req_running.inputs.insert("cell_1".into(), j3.job_id);
        let err = control
            .jobs
            .submit(control.clone(), req_running)
            .expect_err("RUNNING upstream job must be rejected");
        assert!(err.message.contains("expected SUCCEEDED"));

        // 4. Cross-tenant isolation & idempotency_key sensitivity to `inputs`.
        let control2 = ControlPlane::new(Default::default())
            .with_job_store(Arc::new(MemoryJobStore::new(16)), JobOptions::default())
            .unwrap();
        let tenant_a = control2
            .clone()
            .with_tenant(crate::parse_tenant(Some("tenant-a"), None).unwrap());
        let ja = wait_job(
            &control2,
            control2
                .jobs
                .submit(tenant_a.clone(), JobRequest::sql("SELECT 10 AS v"))
                .unwrap()
                .job_id,
        )
        .await;
        let jb = wait_job(
            &control2,
            control2
                .jobs
                .submit(tenant_a.clone(), JobRequest::sql("SELECT 20 AS v"))
                .unwrap()
                .job_id,
        )
        .await;

        let tenant_b = control2
            .clone()
            .with_tenant(crate::parse_tenant(Some("tenant-b"), None).unwrap());
        let mut req_xtenant = JobRequest::sql("SELECT * FROM cell_1");
        req_xtenant.inputs.insert("cell_1".into(), ja.job_id);
        let err = control2
            .jobs
            .submit(tenant_b, req_xtenant)
            .expect_err("cross-tenant job input must be rejected");
        assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied);

        // Same idempotency_key with different `inputs` -> CasConflict (409).
        let mut req_idem1 = JobRequest::sql("SELECT * FROM cell_1");
        req_idem1.idempotency_key = Some("nb-idem-1".into());
        req_idem1.inputs.insert("cell_1".into(), ja.job_id);
        let _ = wait_job(
            &control2,
            control2
                .jobs
                .submit(tenant_a.clone(), req_idem1)
                .unwrap()
                .job_id,
        )
        .await;
        let mut req_idem2 = JobRequest::sql("SELECT * FROM cell_1");
        req_idem2.idempotency_key = Some("nb-idem-1".into());
        req_idem2.inputs.insert("cell_1".into(), jb.job_id);
        let err = control2
            .jobs
            .submit(tenant_a, req_idem2)
            .expect_err("changing inputs with same idempotency_key must conflict");
        assert_eq!(err.code, goose_ir::ErrorCode::CasConflict);
    }

    #[tokio::test]
    async fn source_version_drift_detects_same_size_overwrite_and_ignores_client_location() {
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

        let j1 = wait_job(
            &control,
            control
                .jobs
                .submit(
                    control.clone(),
                    JobRequest::sql("SELECT SUM(amount) FROM metrics"),
                )
                .unwrap()
                .job_id,
        )
        .await;
        assert_eq!(j1.state, JobState::Succeeded);
        assert!(!j1.source_versions.is_empty());

        let drift_before =
            check_source_versions(&control, None, &j1.source_versions, &AtomicBool::new(false))
                .unwrap();
        assert!(drift_before.is_empty());

        // Overwrite with DIFFERENT values of the SAME row count (content hash detects even
        // same-size/same-ms).
        write_parquet_file(&pq_path, &[1, 2], &[10, 99]);

        let drift_after =
            check_source_versions(&control, None, &j1.source_versions, &AtomicBool::new(false))
                .unwrap();
        assert_eq!(drift_after.len(), 1);
        assert_eq!(drift_after[0].table, "metrics");
        assert_eq!(drift_after[0].status, "changed");

        // Passing an arbitrary client-supplied `location` for a non-existent table MUST NOT probe
        // the host filesystem; it must simply return `status: "unknown"`.
        let secret_file = dir.path().join("secret.txt");
        std::fs::write(&secret_file, "host-secret").unwrap();
        let probe = vec![SourceVersionDto {
            table: "nonexistent_probe".into(),
            kind: "parquet".into(),
            location: Some(secret_file.to_string_lossy().into_owned()),
            snapshot_id: None,
            etag: None,
            mtime_ms: None,
            size_bytes: None,
            fingerprint: "fake".into(),
        }];
        let resp = check_source_versions(&control, None, &probe, &AtomicBool::new(false)).unwrap();
        assert_eq!(resp.len(), 1);
        assert_eq!(resp[0].status, "unknown");
        assert!(resp[0].current_fingerprint.is_none());
    }

    #[tokio::test]
    async fn notebooks_api_blocks_dns_rebinding_missing_or_null_origin_and_bad_names() {
        let dir = tempfile::tempdir().unwrap();
        let nb_dir = dir.path().join("notebooks");
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(8)),
                JobOptions {
                    notebooks_dir: Some(nb_dir.clone()),
                    // Even with insecure_no_auth=true, notebooks MUST enforce loopback Host +
                    // Origin!
                    insecure_no_auth: true,
                    ..Default::default()
                },
            )
            .unwrap();

        let body = serde_json::to_vec(&json!({
            "content": "-- goose:notebook v1\n-- title: Test Chain\n\n-- %% cell: step1\nSELECT 1\n"
        }))
        .unwrap();

        // 1. DNS rebinding: attacker controls Host & Origin matching each other + Sec-Fetch-Site:
        //    same-origin!
        let rebind_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "evil.rebind.example:8080"),
                ("origin", "http://evil.rebind.example:8080"),
                ("sec-fetch-site", "same-origin"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(rebind_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );
        assert!(!nb_dir.join("chain.goose.sql").exists());

        // 2. Missing Origin in local no-auth mode -> 403.
        let no_origin_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(no_origin_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );

        // 3. Origin: null -> 403.
        let null_origin_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "null"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(null_origin_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );

        // 4. Cross-site Sec-Fetch-Site -> 403.
        let xsite_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("sec-fetch-site", "cross-site"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(xsite_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );

        // 4b. Even when local socket is 0.0.0.0 (wildcard bind), arbitrary external Host is
        // rejected (matches_socket only allows exact IP literal match or loopback aliases).
        let wildcard_rebind = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "attacker.example:8080"),
                ("origin", "http://attacker.example:8080"),
                ("sec-fetch-site", "same-origin"),
                ("content-type", "application/json"),
            ],
            body.clone(),
        );
        assert_eq!(
            route_request(wildcard_rebind, ([0, 0, 0, 0], 8080).into(), &control)
                .await
                .status,
            403
        );

        // 5. Traversal, backslash, absolute path, and Windows reserved names -> 400.
        for bad in [
            "/api/v1/notebooks/..%2Fescape.goose.sql",
            "/api/v1/notebooks/.hidden.goose.sql",
            "/api/v1/notebooks/plain.sql",
            "/api/v1/notebooks/a\\b.goose.sql",
            "/api/v1/notebooks//etc/passwd.goose.sql",
            "/api/v1/notebooks/CON.goose.sql",
            "/api/v1/notebooks/nul.goose.sql",
            "/api/v1/notebooks/COM1.goose.sql",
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
            let status = route_request(req, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status;
            assert_eq!(status, 400, "path {bad} should be rejected with 400");
        }

        // 6. Valid same-origin loopback PUT writes atomically with no leftover temp files.
        let ok_put = make_req(
            "PUT",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("sec-fetch-site", "same-origin"),
                ("content-type", "application/json"),
            ],
            body,
        );
        assert_eq!(
            route_request(ok_put, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            200
        );
        let entries: Vec<String> = std::fs::read_dir(&nb_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["chain.goose.sql"]);

        // 7. Cross-origin DELETE rejected -> file intact; same-origin DELETE succeeds.
        let evil_del = make_req(
            "DELETE",
            "/api/v1/notebooks/chain.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "https://evil.example"),
            ],
            Vec::new(),
        );
        assert_eq!(
            route_request(evil_del, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            403
        );
        assert!(nb_dir.join("chain.goose.sql").exists());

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
        assert_eq!(
            route_request(ok_del, ([127, 0, 0, 1], 8080).into(), &control)
                .await
                .status,
            200
        );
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
                    notebooks_dir: Some(nb_dir),
                    ..Default::default()
                },
            )
            .unwrap();

        let body = serde_json::to_vec(&json!({ "content": "-- goose:notebook v1\n" })).unwrap();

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
        let j1 = wait_job(
            &control,
            control
                .jobs
                .submit(owner_a, JobRequest::sql("SELECT 7 AS secret_val"))
                .unwrap()
                .job_id,
        )
        .await;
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
    async fn notebooks_api_rejects_symlink_targets_and_symlinked_directory() {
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

        // Directory itself is a symlink -> rejected (403) on GET and PUT.
        let real_dir = dir.path().join("real_nb");
        std::fs::create_dir_all(&real_dir).unwrap();
        let sym_dir = dir.path().join("sym_nb");
        std::os::unix::fs::symlink(&real_dir, &sym_dir).unwrap();
        let control_sym = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(MemoryJobStore::new(8)),
                JobOptions {
                    notebooks_dir: Some(sym_dir),
                    ..Default::default()
                },
            )
            .unwrap();
        let list_sym = make_req("GET", "/api/v1/notebooks", &[], Vec::new());
        assert_eq!(
            route_request(list_sym, ([127, 0, 0, 1], 8080).into(), &control_sym)
                .await
                .status,
            403
        );
        let put_sym = make_req(
            "PUT",
            "/api/v1/notebooks/x.goose.sql",
            &[
                ("host", "127.0.0.1:8080"),
                ("origin", "http://127.0.0.1:8080"),
                ("content-type", "application/json"),
            ],
            serde_json::to_vec(&json!({ "content": "-- test\n" })).unwrap(),
        );
        assert_eq!(
            route_request(put_sym, ([127, 0, 0, 1], 8080).into(), &control_sym)
                .await
                .status,
            403
        );
        assert!(!real_dir.join("x.goose.sql").exists());
    }

    async fn post_check_versions(control: &ControlPlane, versions: &[SourceVersionDto]) -> u16 {
        let req = make_req(
            "POST",
            "/api/v1/notebooks/check-versions",
            &[("content-type", "application/json")],
            serde_json::to_vec(&json!({ "versions": versions })).unwrap(),
        );
        assert!(abandons_on_disconnect(&req));
        route_request(req, ([127, 0, 0, 1], 8080).into(), control)
            .await
            .status
    }

    #[tokio::test]
    async fn check_versions_bounds_input_concurrency_and_lifetime() {
        let control = ControlPlane::new(Default::default());
        let version = |table: String| SourceVersionDto {
            table,
            kind: "parquet".into(),
            location: None,
            snapshot_id: None,
            etag: None,
            mtime_ms: None,
            size_bytes: None,
            fingerprint: "fixture".into(),
        };
        let one = vec![version("missing".into())];
        assert_eq!(post_check_versions(&control, &one).await, 200);
        let oversized: Vec<_> = (0..=MAX_CHECK_VERSIONS)
            .map(|i| version(format!("t{i}")))
            .collect();
        assert_eq!(post_check_versions(&control, &oversized).await, 400);
        let duplicate = vec![version("events".into()), version("EVENTS".into())];
        assert_eq!(post_check_versions(&control, &duplicate).await, 400);

        // Every slot is busy: the request is refused instead of queueing on the blocking pool.
        let held: Vec<_> = std::iter::from_fn(VersionCheckSlot::acquire).collect();
        assert_eq!(held.len(), MAX_CONCURRENT_VERSION_CHECKS);
        assert_eq!(post_check_versions(&control, &one).await, 429);
        drop(held);
        assert_eq!(post_check_versions(&control, &one).await, 200);

        // An abandoned request or an expired inspection deadline stops before resolving tables.
        let abandoned = check_source_versions(&control, None, &one, &AtomicBool::new(true));
        assert_eq!(abandoned.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
        let expired = {
            let _limits = control.enter_inspection_limits(Some(0));
            check_source_versions(&control, None, &one, &AtomicBool::new(false))
        };
        assert_eq!(expired.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
    }

    #[test]
    fn notebook_title_survives_a_multibyte_character_at_the_probe_boundary() {
        let title = "雪".repeat(10);
        let mut text = format!("-- goose:notebook v1\n-- title: {title}\n");
        let pad = 2047 - text.len();
        text.push_str("--");
        text.push_str(&"x".repeat(pad - 3));
        text.push('\n');
        text.push_str("雪雪\nSELECT 1\n");
        assert!(!text.is_char_boundary(2048));
        assert_eq!(probe_notebook_title(text.as_bytes()), Some(title.clone()));

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("snow.goose.sql"), &text).unwrap();
        let listed = safe_fs::list_notebooks(dir.path()).unwrap();
        assert_eq!(listed[0].title.as_deref(), Some(title.as_str()));
        let (content, _, size) = safe_fs::read_notebook(dir.path(), "snow.goose.sql").unwrap();
        assert_eq!((content.as_str(), size), (text.as_str(), text.len() as u64));
    }

    #[test]
    fn notebook_reads_stop_at_the_size_limit_even_if_the_file_grows() {
        let limit = vec![b'-'; MAX_NOTEBOOK_BYTES];
        assert_eq!(
            read_notebook_text(limit.as_slice(), "n").unwrap().len(),
            MAX_NOTEBOOK_BYTES
        );
        let grown = vec![b'-'; MAX_NOTEBOOK_BYTES + 1];
        let error = read_notebook_text(grown.as_slice(), "n").unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    }
}
