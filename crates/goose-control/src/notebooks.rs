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
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::UNIX_EPOCH;

use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::workspace::WorkspaceSpec;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::catalog_refresh;
use crate::http_protocol::Authority;
use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::http_protocol::spawn_checked;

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
    if let Ok(modified) = meta.modified()
        && let Ok(dur) = modified.duration_since(UNIX_EPOCH)
    {
        h.update(&dur.as_nanos().to_le_bytes());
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
                && let Ok(n) = file.read(&mut buf)
            {
                h.update(&buf[..n]);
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
            } else if let Ok(path) = goose_io::local_path_from_location(loc)
                && let Some((_, Some(ms))) = hash_local_file(&path, &mut h)
            {
                max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
            }
        }
    } else {
        let mut sorted: Vec<&String> = locations.iter().collect();
        sorted.sort();
        for loc in sorted {
            h.update(loc.as_bytes());
            if !goose_io::is_remote_uri(loc)
                && let Ok(path) = goose_io::local_path_from_location(loc)
                && let Some((len, mtime)) = hash_local_file(&path, &mut h)
            {
                total_size = total_size.saturating_add(len);
                any_size = true;
                if let Some(ms) = mtime {
                    max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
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
                } else if let Ok(path) = goose_io::local_path_from_location(&meta_key)
                    && let Some((_, ms)) = hash_local_file(&path, &mut h)
                {
                    mtime_ms = ms;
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

    use super::MAX_NOTEBOOK_BYTES;
    use super::NotebookMetaDto;
    use super::TEMP_SEQ;
    use super::probe_notebook_title;
    use super::read_notebook_text;
    use super::validate_notebook_name;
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

    use super::MAX_NOTEBOOK_BYTES;
    use super::NotebookMetaDto;
    use super::TEMP_SEQ;
    use super::probe_notebook_title;
    use super::read_notebook_text;
    use super::validate_notebook_name;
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
    if let Some(fetch_site) = req.headers.get("sec-fetch-site")
        && !fetch_site.trim().eq_ignore_ascii_case("same-origin")
    {
        exn::bail!(ControlError::access_denied(
            "Cross-site notebook write rejected (Sec-Fetch-Site must be same-origin)"
        ));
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
            if !control.jobs.options.requires_auth()
                && let Err(e) = verify_same_origin_write(req, local)
            {
                return HttpOut::error(&e);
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
            if !control.jobs.options.requires_auth()
                && let Err(e) = verify_same_origin_write(req, local)
            {
                return HttpOut::error(&e);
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
mod tests;
