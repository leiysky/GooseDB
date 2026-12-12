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

//! Glob expansion (`*`, `?`, `**`) across local filesystem and remote cloud object-storage URIs,
//! plus virtual Hive partition (`key=value`) column synthesis and pre-I/O partition pruning.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::stats::ColumnStats;
use crate::stats::can_prune_with_filters;

const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// One concrete file URI/path produced by glob or directory expansion, paired with the scan root
/// used to extract relative `key=value` Hive partition directory segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedFile {
    pub uri: String,
    pub scan_root: Option<String>,
}

/// Virtual Hive partition columns discovered from `key=value` directory segments.
#[derive(Debug, Clone, Default)]
pub struct HivePartitionSpec {
    pub fields: Vec<Field>,
    /// Per-file typed scalar values aligned with `fields` (`per_file_values[file_idx][col_idx]`).
    pub per_file_values: Vec<Vec<ScalarValue>>,
}

impl HivePartitionSpec {
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub(crate) fn add_filename(&mut self, schema: &mut Schema, keys: &[String]) -> bool {
        if schema
            .fields
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case("filename"))
        {
            return false;
        }
        let field = Field::new("filename", DataType::Utf8, false);
        self.per_file_values.resize_with(keys.len(), Vec::new);
        for (values, key) in self.per_file_values.iter_mut().zip(keys) {
            values.push(ScalarValue::Utf8(redact_uri(key)));
        }
        self.fields.push(field.clone());
        schema.fields.push(field);
        true
    }

    /// Builds a `ColumnStats` slice aligned with `full_schema` (physical columns = `None`,
    /// virtual Hive columns = exact constant `ColumnStats`) and tests whether `filters` prove
    /// zero rows in `file_idx` can match.
    pub fn can_prune_file(
        &self,
        file_idx: usize,
        full_schema: &Schema,
        physical_col_count: usize,
        filters: &[Expr],
    ) -> bool {
        if self.fields.is_empty() || filters.is_empty() {
            return false;
        }
        let Some(vals) = self.per_file_values.get(file_idx) else {
            return false;
        };
        let mut stats: Vec<Option<ColumnStats>> = vec![None; full_schema.len()];
        for (h_idx, sv) in vals.iter().enumerate() {
            let col_idx = physical_col_count + h_idx;
            if col_idx < stats.len() {
                if sv.is_null() {
                    stats[col_idx] = Some(ColumnStats {
                        min: None,
                        max: None,
                        null_count: Some(1),
                    });
                } else {
                    stats[col_idx] = Some(ColumnStats::exact(sv.clone()));
                }
            }
        }
        if can_prune_with_filters(filters, full_schema, &stats) {
            return true;
        }
        // Additional exact check for NULL Hive partitions against non-null comparisons (`col = x`,
        // `col < x`, `col IS NOT NULL`, `col IN (...)`, `col BETWEEN ...`).
        filters.iter().any(|expr| {
            hive_null_partition_prunes_expr(expr, full_schema, physical_col_count, vals)
        })
    }
}

fn hive_null_partition_prunes_expr(
    expr: &Expr,
    full_schema: &Schema,
    physical_col_count: usize,
    hive_vals: &[ScalarValue],
) -> bool {
    let is_null_hive_col = |mut e: &Expr| -> bool {
        while let Expr::Cast { expr, .. } = e {
            e = expr;
        }
        if let Expr::Column { name, .. } = e
            && let Some(idx) = full_schema.index_of(name)
            && idx >= physical_col_count
        {
            return hive_vals
                .get(idx - physical_col_count)
                .is_some_and(ScalarValue::is_null);
        }
        false
    };
    match expr {
        Expr::IsNotNull(inner) => is_null_hive_col(inner),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => is_null_hive_col(left) || is_null_hive_col(right),
        Expr::Between { expr, .. } => is_null_hive_col(expr),
        Expr::InList {
            expr,
            list,
            negated,
        } if !list.is_empty() || !negated => is_null_hive_col(expr),
        _ => false,
    }
}

/// Returns `true` when `location` contains glob wildcards (`*` or `?`), ignoring HTTP(S) query
/// strings on presigned URLs.
pub fn contains_glob(location: &str) -> bool {
    let path_part = if location.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    }) {
        location.split(['?', '#']).next().unwrap_or(location)
    } else {
        location
    };
    path_part.contains('*') || path_part.contains('?')
}

/// Returns `true` when `path` ends with a supported text dataset extension (`.csv`, `.tsv`,
/// `.jsonl`, `.ndjson`).
pub fn is_text_data_extension(path: &str) -> bool {
    crate::text_source::TextFormat::from_location(path).is_some()
}

/// Returns `true` when `path` ends with `.parquet` or a supported text dataset extension.
pub fn is_supported_data_extension(path: &str) -> bool {
    let clean = path.split(['?', '#']).next().unwrap_or(path);
    clean
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("parquet"))
        || is_text_data_extension(clean)
}

/// Splits a glob pattern into `(static_root_prefix, relative_glob_pattern)`.
///
/// Examples:
/// - `s3://bucket/logs/dt=2026-11-*/*.parquet` -> `("s3://bucket/logs", "dt=2026-11-*/*.parquet")`
/// - `/tmp/lake/**/*.jsonl` -> `("/tmp/lake", "**/*.jsonl")`
/// - `raw/*.jsonl` -> `("raw", "*.jsonl")`
/// - `*.csv` -> `(".", "*.csv")`
pub fn split_glob_root(pattern: &str) -> (String, String) {
    if let Some(scheme_end) = pattern.find("://") {
        let after_scheme = &pattern[scheme_end + 3..];
        let is_file = pattern[..scheme_end].eq_ignore_ascii_case("file");
        if is_file {
            let local = local_path_from_location(pattern)
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| after_scheme.to_owned());
            return split_local_glob_root(&local);
        }
        // Cloud URI: authority (bucket/container) must remain in static root.
        let (authority, rest) = match after_scheme.split_once('/') {
            Some((auth, r)) => (auth, r),
            None => (after_scheme, ""),
        };
        let scheme_auth = format!("{}://{authority}", &pattern[..scheme_end]);
        let segs: Vec<&str> = rest.split('/').collect();
        let first_wild = segs
            .iter()
            .position(|s| s.contains('*') || s.contains('?'))
            .unwrap_or(segs.len());
        let static_part = segs[..first_wild].join("/");
        let rel_pat = segs[first_wild..].join("/");
        let root = if static_part.is_empty() {
            scheme_auth
        } else {
            format!("{scheme_auth}/{static_part}")
        };
        return (root, rel_pat);
    }
    split_local_glob_root(pattern)
}

fn split_local_glob_root(pattern: &str) -> (String, String) {
    let leading_slash = pattern.starts_with('/');
    let trimmed = pattern.trim_start_matches('/');
    let segs: Vec<&str> = trimmed.split('/').collect();
    let first_wild = segs
        .iter()
        .position(|s| s.contains('*') || s.contains('?'))
        .unwrap_or(segs.len());
    let static_segs = &segs[..first_wild];
    let rel_pat = segs[first_wild..].join("/");
    let root = if static_segs.is_empty() {
        if leading_slash {
            "/".to_owned()
        } else {
            ".".to_owned()
        }
    } else if leading_slash {
        format!("/{}", static_segs.join("/"))
    } else {
        static_segs.join("/")
    };
    (root, rel_pat)
}

/// Segment-aware glob matcher supporting `*` (single segment wildcard), `?` (single char within
/// segment), and `**` (zero or more directory segments).
pub fn glob_matches(pattern: &str, candidate: &str) -> bool {
    let pat_segs: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let cand_segs: Vec<&str> = candidate.split('/').filter(|s| !s.is_empty()).collect();
    let p_len = pat_segs.len();
    let c_len = cand_segs.len();

    // Bottom-up DP over segments to guarantee O(P * C) worst-case time.
    let mut dp = vec![vec![false; c_len + 1]; p_len + 1];
    dp[p_len][c_len] = true;
    for pi in (0..p_len).rev() {
        if pat_segs[pi] == "**" {
            dp[pi][c_len] = dp[pi + 1][c_len];
        }
        for ci in (0..c_len).rev() {
            if pat_segs[pi] == "**" {
                dp[pi][ci] = dp[pi + 1][ci] || dp[pi][ci + 1];
            } else if segment_matches(pat_segs[pi], cand_segs[ci]) {
                dp[pi][ci] = dp[pi + 1][ci + 1];
            }
        }
    }
    dp[0][0]
}

fn segment_matches(pat: &str, text: &str) -> bool {
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Expands one or more local paths, `file://` URIs, remote URIs, directories, or glob patterns
/// (`*`, `?`, `**`) into concrete [`ExpandedFile`]s in deterministic sorted order.
///
/// If `ext_filter` is `Some(predicate)`, only files matching `predicate` are kept when expanding
/// directories (explicitly named non-glob files are preserved).
pub fn expand_locations_with_roots<F>(
    locations: &[String],
    credentials: &StorageCredentials,
    ext_filter: Option<F>,
) -> exn::Result<Vec<ExpandedFile>, IoError>
where
    F: Fn(&str) -> bool,
{
    expand_with_listed_sizes(locations, credentials, ext_filter, None)
}

pub(crate) fn expand_with_listed_sizes<F>(
    locations: &[String],
    credentials: &StorageCredentials,
    ext_filter: Option<F>,
    mut listed_sizes: Option<&mut std::collections::HashMap<String, u64>>,
) -> exn::Result<Vec<ExpandedFile>, IoError>
where
    F: Fn(&str) -> bool,
{
    let mut out = Vec::new();
    let mut opendal_cache: Option<OpenDalObjectStore> = None;

    for loc in locations {
        let resolved;
        let loc = if !is_remote_uri(loc)
            && !crate::is_stdin_location(loc)
            && Path::new(loc).is_relative()
            && !loc.contains("://")
        {
            resolved = absolute_local_path(loc)?.to_string_lossy().into_owned();
            &resolved
        } else {
            loc
        };
        credentials.location_policy().check_read_path(loc)?;
        if is_remote_uri(loc) {
            if contains_glob(loc) {
                let (root, rel_pat) = split_glob_root(loc);
                let root = crate::canonicalize_remote_uri(&root)?;
                let store = match &opendal_cache {
                    Some(s) => s,
                    None => {
                        opendal_cache =
                            Some(OpenDalObjectStore::from_uri(&root, credentials.clone())?);
                        opendal_cache.as_ref().unwrap()
                    }
                };
                let recursive = rel_pat.contains("**") || rel_pat.contains('/');
                let store_c = store.clone();
                let root_c = root.clone();
                let entries =
                    crate::run_io(async move { store_c.list_entries(&root_c, recursive).await })?;
                let prefix = format!("{}/", root.trim_end_matches('/'));
                let mut matched = Vec::new();
                for entry in entries {
                    if entry.is_dir {
                        continue;
                    }
                    let Some(rel) = entry.uri.strip_prefix(&prefix) else {
                        continue;
                    };
                    if rel.split('/').any(|seg| seg.starts_with('.')) {
                        continue;
                    }
                    if glob_matches(&rel_pat, rel) {
                        if let Some(sizes) = &mut listed_sizes
                            && entry.content_length > 0
                        {
                            sizes.insert(entry.uri.clone(), entry.content_length);
                        }
                        matched.push(ExpandedFile {
                            uri: entry.uri,
                            scan_root: Some(root.clone()),
                        });
                    }
                }
                if matched.is_empty() {
                    return Err(exn::Exn::new(IoError::table_not_found(format!(
                        "No files matched glob pattern '{}'",
                        redact_uri(loc)
                    ))));
                }
                matched.sort_by(|a, b| a.uri.cmp(&b.uri));
                out.extend(matched);
            } else {
                let path_part = loc.split(['?', '#']).next().unwrap_or(loc);
                let is_file_like = loc.contains('?') || is_supported_data_extension(path_part);
                if is_file_like {
                    out.push(ExpandedFile {
                        uri: loc.clone(),
                        scan_root: None,
                    });
                } else {
                    let store = match &opendal_cache {
                        Some(s) => s,
                        None => {
                            opendal_cache =
                                Some(OpenDalObjectStore::from_uri(loc, credentials.clone())?);
                            opendal_cache.as_ref().unwrap()
                        }
                    };
                    let store_c = store.clone();
                    let loc_c = loc.clone();
                    let entries =
                        crate::run_io(async move { store_c.list_entries(&loc_c, true).await })?;
                    let root = crate::canonicalize_remote_uri(loc)?;
                    let prefix = format!("{}/", root.trim_end_matches('/'));
                    let mut listed = Vec::new();
                    for entry in entries {
                        if entry.is_dir {
                            continue;
                        }
                        if let Some(rel) = entry.uri.strip_prefix(&prefix)
                            && rel.split('/').any(|seg| seg.starts_with('.'))
                        {
                            continue;
                        }
                        let keep = match &ext_filter {
                            Some(pred) => pred(&entry.uri),
                            None => is_supported_data_extension(&entry.uri),
                        };
                        if keep {
                            if let Some(sizes) = &mut listed_sizes
                                && entry.content_length > 0
                            {
                                sizes.insert(entry.uri.clone(), entry.content_length);
                            }
                            listed.push(ExpandedFile {
                                uri: entry.uri,
                                scan_root: Some(root.clone()),
                            });
                        }
                    }
                    if listed.is_empty() {
                        out.push(ExpandedFile {
                            uri: loc.clone(),
                            scan_root: None,
                        });
                    } else {
                        listed.sort_by(|a, b| a.uri.cmp(&b.uri));
                        out.extend(listed);
                    }
                }
            }
        } else if contains_glob(loc) {
            let (root_str, rel_pat) = split_glob_root(loc);
            let root_path = absolute_local_path(&root_str)?;
            std::fs::metadata(&root_path)
                .map_err(|error| crate::local_access_error(&root_path, error))?;
            let mut files = Vec::new();
            collect_local_glob_matches(
                &root_path,
                &root_path,
                &rel_pat,
                &credentials.location_policy().local,
                &mut files,
            )?;
            if files.is_empty() {
                return Err(exn::Exn::new(IoError::table_not_found(format!(
                    "No files matched glob pattern '{loc}'"
                ))));
            }
            files.sort();
            let norm_root = root_path.to_string_lossy().into_owned();
            for f in files {
                out.push(ExpandedFile {
                    uri: f.to_string_lossy().into_owned(),
                    scan_root: Some(norm_root.clone()),
                });
            }
        } else {
            let path = absolute_local_path(loc)?;
            if path.is_dir() {
                let mut files = Vec::new();
                collect_local_dir_files(
                    &path,
                    &ext_filter,
                    &credentials.location_policy().local,
                    &mut files,
                )?;
                files.sort();
                let norm_root = path.to_string_lossy().into_owned();
                for f in files {
                    out.push(ExpandedFile {
                        uri: f.to_string_lossy().into_owned(),
                        scan_root: Some(norm_root.clone()),
                    });
                }
            } else {
                out.push(ExpandedFile {
                    uri: path.to_string_lossy().into_owned(),
                    scan_root: None,
                });
            }
        }
    }

    for entry in &out {
        credentials.location_policy().check_read_path(&entry.uri)?;
    }
    Ok(out)
}

/// Resolves a local path against the coordinator context directory for worker handoff.
pub fn absolute_local_path(location: &str) -> exn::Result<PathBuf, IoError> {
    let path = local_path_from_location(location)?;
    Ok(goose_ir::GlobalContext::current()
        .absolute_path(&path)
        .map_err(|e| crate::local_access_error(&path, e))?)
}

fn collect_local_glob_matches(
    root: &Path,
    dir: &Path,
    rel_pat: &str,
    policy: &crate::LocalPathPolicy,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError> {
    let entries = crate::local_io::read_dir(dir).map_err(|e| crate::local_access_error(dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| crate::local_access_error(dir, e))?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
        if ft.is_symlink() {
            policy.check_path(&path)?;
        }
        if ft.is_dir() {
            collect_local_glob_matches(root, &path, rel_pat, policy, out)?;
        } else if ft.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            if glob_matches(rel_pat, &rel_str) {
                out.push(path);
            }
        }
    }
    Ok(())
}

fn collect_local_dir_files<F>(
    dir: &Path,
    ext_filter: &Option<F>,
    policy: &crate::LocalPathPolicy,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError>
where
    F: Fn(&str) -> bool,
{
    let entries = crate::local_io::read_dir(dir).map_err(|e| crate::local_access_error(dir, e))?;
    for entry in entries {
        let entry = entry.map_err(|e| crate::local_access_error(dir, e))?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| crate::local_access_error(&path, e))?;
        if ft.is_symlink() {
            policy.check_path(&path)?;
        }
        if ft.is_dir() {
            collect_local_dir_files(&path, ext_filter, policy, out)?;
        } else if ft.is_file() {
            let s = path.to_string_lossy();
            let keep = match ext_filter {
                Some(pred) => pred(&s),
                None => is_supported_data_extension(&s),
            };
            if keep {
                out.push(path);
            }
        }
    }
    Ok(())
}

/// Discovers virtual Hive partition columns (`key=value` directory segments relative to each
/// file's `scan_root`, or common ancestor directory when multiple files share `key=value` dirs),
/// skipping any key that already exists case-insensitively in `physical_schema`.
pub fn discover_hive_partitions(
    files: &[ExpandedFile],
    physical_schema: &Schema,
) -> HivePartitionSpec {
    if files.is_empty() {
        return HivePartitionSpec::default();
    }

    let physical_names: BTreeSet<String> = physical_schema
        .fields
        .iter()
        .map(|f| f.name.to_ascii_lowercase())
        .collect();

    // Compute fallback common prefix when scan_root is absent across multiple files.
    let fallback_root = if files.len() > 1 && files.iter().all(|f| f.scan_root.is_none()) {
        common_dir_prefix(files)
    } else {
        None
    };

    let mut ordered_keys: Vec<String> = Vec::new();
    let mut key_canon_map: HashMap<String, String> = HashMap::new();
    let mut raw_per_file: Vec<HashMap<String, Option<String>>> = Vec::with_capacity(files.len());

    for file in files {
        let root_opt = file.scan_root.as_deref().or(fallback_root.as_deref());
        let rel_dirs = extract_relative_dir_segments(&file.uri, root_opt);
        let mut map = HashMap::new();
        let remote = is_remote_uri(&file.uri);
        for seg in rel_dirs {
            // A listed object key already contains Hive escapes. Undo the URI
            // encoding on each segment before interpreting the key and value.
            // Keep the original file URI intact for reads and pruning.
            let decoded;
            let seg = if remote && seg.contains('%') {
                decoded = crate::percent::decode_lossy(seg);
                decoded.as_str()
            } else {
                seg
            };
            let Some((raw_k, raw_v)) = seg.split_once('=') else {
                continue;
            };
            let key_decoded = crate::percent::decode_lossy(raw_k);
            if key_decoded.is_empty() || key_decoded.starts_with('.') {
                continue;
            }
            let lower = key_decoded.to_ascii_lowercase();
            if physical_names.contains(&lower) {
                continue;
            }
            let canon_key = key_canon_map
                .entry(lower)
                .or_insert_with(|| {
                    ordered_keys.push(key_decoded.clone());
                    key_decoded
                })
                .clone();

            let val_opt = if raw_v.is_empty() || raw_v == HIVE_DEFAULT_PARTITION {
                None
            } else {
                let decoded = crate::percent::decode_lossy(raw_v);
                if decoded.is_empty() {
                    None
                } else {
                    Some(decoded)
                }
            };
            map.insert(canon_key, val_opt);
        }
        raw_per_file.push(map);
    }

    if ordered_keys.is_empty() {
        return HivePartitionSpec::default();
    }

    // Infer consistent DataType per Hive key: Int64 -> Date32 -> Utf8.
    let mut fields = Vec::with_capacity(ordered_keys.len());
    let mut col_types = Vec::with_capacity(ordered_keys.len());
    for key in &ordered_keys {
        let mut has_null = false;
        let mut non_null_vals: Vec<&str> = Vec::new();
        for file_map in &raw_per_file {
            match file_map.get(key) {
                Some(Some(v)) => non_null_vals.push(v.as_str()),
                _ => has_null = true,
            }
        }
        let dt = infer_hive_column_type(&non_null_vals);
        fields.push(Field::new(key.clone(), dt.clone(), has_null));
        col_types.push(dt);
    }

    let mut per_file_values = Vec::with_capacity(files.len());
    for file_map in &raw_per_file {
        let mut row = Vec::with_capacity(ordered_keys.len());
        for (key, dt) in ordered_keys.iter().zip(col_types.iter()) {
            let sv = match file_map.get(key) {
                Some(Some(raw)) => parse_hive_scalar(raw, dt),
                _ => ScalarValue::Null(dt.clone()),
            };
            row.push(sv);
        }
        per_file_values.push(row);
    }

    HivePartitionSpec {
        fields,
        per_file_values,
    }
}

fn infer_hive_column_type(values: &[&str]) -> DataType {
    if values.is_empty() {
        return DataType::Utf8;
    }
    if values.iter().all(|v| is_clean_i64(v)) {
        return DataType::Int64;
    }
    if values.iter().all(|v| parse_date32(v).is_ok()) {
        return DataType::Date32;
    }
    DataType::Utf8
}

fn is_clean_i64(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let bytes = s.as_bytes();
    let digits = if bytes[0] == b'-' { &bytes[1..] } else { bytes };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }
    // Avoid parsing leading-zero strings like "01" or "007" as integers (e.g. month=01).
    if digits.len() > 1 && digits[0] == b'0' {
        return false;
    }
    s.parse::<i64>().is_ok()
}

fn parse_hive_scalar(raw: &str, dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Int64 => raw
            .parse::<i64>()
            .map(ScalarValue::Int64)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Int64)),
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .unwrap_or_else(|_| ScalarValue::Null(DataType::Date32)),
        _ => ScalarValue::Utf8(raw.to_owned()),
    }
}

fn extract_relative_dir_segments<'a>(uri: &'a str, scan_root: Option<&str>) -> Vec<&'a str> {
    let clean_uri = uri.split(['?', '#']).next().unwrap_or(uri);
    let rel = if let Some(root) = scan_root {
        let clean_root = root.trim_end_matches('/');
        if clean_root == "." {
            clean_uri.trim_start_matches("./")
        } else if let Some(r) = clean_uri.strip_prefix(clean_root) {
            r.trim_start_matches('/')
        } else {
            return Vec::new();
        }
    } else {
        return Vec::new();
    };
    let mut segs: Vec<&str> = rel.split('/').filter(|s| !s.is_empty()).collect();
    // Exclude the filename itself.
    if !segs.is_empty() {
        segs.pop();
    }
    segs
}

fn common_dir_prefix(files: &[ExpandedFile]) -> Option<String> {
    fn split_parent(u: &str) -> Vec<&str> {
        let clean = u.split(['?', '#']).next().unwrap_or(u);
        let mut parts: Vec<&str> = clean.split('/').collect();
        parts.pop();
        parts
    }
    let mut prefix = split_parent(&files[0].uri);
    for f in &files[1..] {
        let cur = split_parent(&f.uri);
        let common_len = prefix
            .iter()
            .zip(cur.iter())
            .take_while(|(a, b)| a == b)
            .count();
        prefix.truncate(common_len);
    }
    // Strip trailing `key=value` segments from the common prefix so even if all files share one
    // partition directory they still expose it when passed as multiple explicit paths.
    while prefix.last().is_some_and(|s| s.contains('=')) {
        prefix.pop();
    }
    if prefix.is_empty() {
        None
    } else {
        Some(prefix.join("/"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_files_and_glob_roots_are_portable() {
        for path in ["Cargo.toml", "src/*.rs", "src"] {
            let files = expand_locations_with_roots(
                &[path.to_owned()],
                &Default::default(),
                Some(|s: &str| s.ends_with(".rs")),
            )
            .unwrap();
            assert!(!files.is_empty());
            assert!(files.iter().all(|f| {
                Path::new(&f.uri).is_absolute()
                    && f.scan_root
                        .as_deref()
                        .is_none_or(|root| Path::new(root).is_absolute())
            }));
        }
    }

    #[test]
    fn relative_globs_follow_the_active_context() {
        let root = std::env::temp_dir().join(crate::new_run_id());
        for name in ["first", "second"] {
            let sub = root.join(name);
            std::fs::create_dir_all(&sub).unwrap();
            let file = sub.join("sample.csv");
            std::fs::write(&file, name).unwrap();
            let context = goose_ir::GlobalContext::isolated().working_dir(sub).build();
            let _scope = context.fork_extensions().enter();
            let found = expand_locations_with_roots(
                &["*.csv".to_owned()],
                &Default::default(),
                None::<fn(&str) -> bool>,
            )
            .unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(Path::new(&found[0].uri), file);
            assert_eq!(std::fs::read_to_string(&found[0].uri).unwrap(), name);
        }
        let _scope = goose_ir::GlobalContext::isolated().build().enter();
        assert!(absolute_local_path("sample.csv").is_err());
        assert_eq!(absolute_local_path(root.to_str().unwrap()).unwrap(), root);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn glob_matches_wildcards_and_doublestar() {
        assert!(glob_matches("*.parquet", "part-0.parquet"));
        assert!(!glob_matches("*.parquet", "a/part-0.parquet"));
        assert!(glob_matches("**/*.parquet", "part-0.parquet"));
        assert!(glob_matches("**/*.parquet", "dt=2026-11-24/part-0.parquet"));
        assert!(glob_matches(
            "dt=2026-11-?/*.parquet",
            "dt=2026-11-5/a.parquet"
        ));
        assert!(!glob_matches(
            "dt=2026-11-?/*.parquet",
            "dt=2026-11-25/a.parquet"
        ));
        assert!(glob_matches("a/**/c/*.jsonl", "a/b1/b2/c/events.jsonl"));
        assert!(glob_matches("a/**/c/*.jsonl", "a/c/events.jsonl"));
    }

    #[test]
    fn split_glob_root_handles_cloud_and_local() {
        assert_eq!(
            split_glob_root("s3://bucket/logs/dt=2026-11-*/*.parquet"),
            ("s3://bucket/logs".into(), "dt=2026-11-*/*.parquet".into())
        );
        assert_eq!(
            split_glob_root("/tmp/lake/**/*.jsonl"),
            ("/tmp/lake".into(), "**/*.jsonl".into())
        );
        assert_eq!(
            split_glob_root("raw/*.jsonl"),
            ("raw".into(), "*.jsonl".into())
        );
    }

    #[test]
    fn discover_hive_partitions_infers_types_decodes_and_skips_collisions() {
        let phys = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
        ]);
        let files = vec![
            ExpandedFile {
                uri: "s3://b/root/dt=2026-11-24/city=San%20Jose/shard=1/region=us/a.parquet".into(),
                scan_root: Some("s3://b/root".into()),
            },
            ExpandedFile {
                uri: "s3://b/root/dt=2026-11-25/city=__HIVE_DEFAULT_PARTITION__/shard=2/region=eu/b.parquet".into(),
                scan_root: Some("s3://b/root".into()),
            },
        ];
        let spec = discover_hive_partitions(&files, &phys);
        assert_eq!(spec.fields.len(), 3); // region skipped (collision with physical schema)
        assert_eq!(spec.fields[0].name, "dt");
        assert_eq!(spec.fields[0].data_type, DataType::Date32);
        assert!(!spec.fields[0].nullable);

        assert_eq!(spec.fields[1].name, "city");
        assert_eq!(spec.fields[1].data_type, DataType::Utf8);
        assert!(spec.fields[1].nullable);
        assert_eq!(
            spec.per_file_values[0][1],
            ScalarValue::Utf8("San Jose".into())
        );
        assert!(spec.per_file_values[1][1].is_null());

        assert_eq!(spec.fields[2].name, "shard");
        assert_eq!(spec.fields[2].data_type, DataType::Int64);
        assert_eq!(spec.per_file_values[0][2], ScalarValue::Int64(1));
        assert_eq!(spec.per_file_values[1][2], ScalarValue::Int64(2));
    }

    #[test]
    fn hive_components_decode_once_after_removing_remote_uri_escapes() {
        for (part, expected) in [
            ("a%2Fb%3Dc+", Some("a/b=c+")),
            ("%2520", Some("%20")),
            ("100%25", Some("100%")),
            ("broken%2", Some("broken%2")),
            ("%5F_HIVE_DEFAULT_PARTITION__", Some(HIVE_DEFAULT_PARTITION)),
            (HIVE_DEFAULT_PARTITION, None),
        ] {
            let local = format!("city%20name={part}/part.parquet");
            let files = [
                ExpandedFile {
                    uri: format!("root/{local}"),
                    scan_root: Some("root".into()),
                },
                ExpandedFile {
                    uri: crate::opendal_store::child_uri("s3://b/root", &local),
                    scan_root: Some("s3://b/root".into()),
                },
            ];
            let spec = discover_hive_partitions(&files, &Schema::new(vec![]));
            assert_eq!(spec.fields.len(), 1);
            assert_eq!(spec.fields[0].name, "city name");
            let value = expected.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                ScalarValue::Utf8(s.into())
            });
            assert_eq!(
                spec.per_file_values,
                vec![vec![value.clone()], vec![value]],
                "{part}"
            );
        }
    }

    #[test]
    fn hive_null_partition_pruning_handles_casts_and_empty_in_lists() {
        use goose_ir::BinaryOp;
        let phys = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let files = vec![
            ExpandedFile {
                uri: "s3://b/root/shard=1/a.parquet".into(),
                scan_root: Some("s3://b/root".into()),
            },
            ExpandedFile {
                uri: "s3://b/root/shard=__HIVE_DEFAULT_PARTITION__/b.parquet".into(),
                scan_root: Some("s3://b/root".into()),
            },
        ];
        let spec = discover_hive_partitions(&files, &phys);
        let mut all_fields = phys.fields.clone();
        all_fields.extend(spec.fields.clone());
        let full_schema = Schema::new(all_fields);
        let shard_col = goose_ir::col("shard");

        // `CAST(shard AS DOUBLE) = 1.5` MUST prune the NULL partition file (file 1).
        let cast_eq = Expr::BinaryExpr {
            left: Box::new(Expr::Cast {
                expr: Box::new(shard_col.clone()),
                data_type: DataType::Float64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Float64(1.5))),
            data_type: DataType::Boolean,
        };
        assert!(spec.can_prune_file(1, &full_schema, 1, &[cast_eq]));

        // `shard NOT IN ()` is TRUE even for NULL -> MUST NOT prune file 1!
        let not_in_empty = Expr::InList {
            expr: Box::new(shard_col.clone()),
            list: vec![],
            negated: true,
        };
        assert!(!spec.can_prune_file(1, &full_schema, 1, &[not_in_empty]));

        // `shard IN ()` is FALSE even for NULL -> prunes file 1.
        let in_empty = Expr::InList {
            expr: Box::new(shard_col.clone()),
            list: vec![],
            negated: false,
        };
        assert!(spec.can_prune_file(1, &full_schema, 1, &[in_empty]));

        // `shard NOT IN (1, 2)` is UNKNOWN for NULL -> prunes file 1.
        let not_in_nonempty = Expr::InList {
            expr: Box::new(shard_col),
            list: vec![
                Expr::Literal(ScalarValue::Int64(1)),
                Expr::Literal(ScalarValue::Int64(2)),
            ],
            negated: true,
        };
        assert!(spec.can_prune_file(1, &full_schema, 1, &[not_in_nonempty]));
    }
}
