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

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use serde::Deserialize;

use crate::aws_credentials::chain::expiry;
use crate::aws_credentials::chain::Resolver;
use crate::error::IoError;

type GrantEntry = (ScopedGrant, Option<i64>);

#[derive(Clone, Default, PartialEq, Eq)]
pub struct StorageCredentials(
    Vec<(ScopedGrant, Option<i64>)>,
    crate::LocationPolicy,
    AmbientCredentials,
    Option<Workload>,
);

#[derive(Clone)]
struct Workload(Arc<Resolver>);
impl PartialEq for Workload {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Workload {}

/// Whether a *local* session may fall back to credentials already present in the
/// environment (`AWS_ACCESS_KEY_ID` and friends, or `AWS_PROFILE`).
///
/// This is deliberately not part of any wire format: [`StorageCredentials::from_wire_entries`]
/// never sets it, so a worker or a remote workspace cannot obtain it from a coordinator, and
/// the only way to turn it on is `StorageCredentials::with_ambient_credentials`, which is
/// crate-private and called only by the local session entry point.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct AmbientCredentials(bool);

impl AmbientCredentials {
    pub(crate) fn enabled() -> Self {
        Self(true)
    }

    pub fn is_enabled(self) -> bool {
        self.0
    }
}

#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct CredentialProperties(HashMap<String, String>);
impl fmt::Debug for CredentialProperties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialProperties([redacted])")
    }
}
impl std::ops::Deref for CredentialProperties {
    type Target = HashMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct ScopedGrant {
    pub prefix: String,
    pub config: CredentialProperties,
}
impl ScopedGrant {
    pub(crate) fn endpoint_policy(&self) -> crate::HttpUrlPolicy {
        if self.config.contains_key("goose.block-loopback") {
            crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
        } else {
            crate::HttpUrlPolicy::default()
        }
    }
}

impl fmt::Debug for ScopedGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScopedGrant([redacted])")
    }
}
impl fmt::Debug for StorageCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageCredentials")
            .field("count", &self.0.len())
            .finish()
    }
}
fn expires(properties: &HashMap<String, String>) -> exn::Result<Option<i64>, IoError> {
    properties
        .get("expiration-time")
        .or_else(|| properties.get("s3.session-token-expires-at-ms"))
        .or_else(|| properties.get("gcs.oauth2.token-expires-at"))
        .map(|s| {
            s.parse::<i64>()
                .ok()
                .or_else(|| {
                    chrono::DateTime::parse_from_rfc3339(s)
                        .ok()
                        .map(|d| d.timestamp_millis())
                })
                .ok_or_else(|| {
                    exn::Exn::new(IoError::auth_required(
                        "Invalid storage credential expiration",
                    ))
                })
        })
        .transpose()
}

fn is_retained_storage_key(key: &str) -> bool {
    matches!(
        key,
        "s3.access-key-id"
            | "s3.secret-access-key"
            | "s3.session-token"
            | "s3.region"
            | "s3.endpoint"
            | "s3.path-style-access"
            | "s3.session-token-expires-at-ms"
            | "client.region"
            | "expiration-time"
            | "goose.block-loopback"
    ) || key.starts_with("gcs.")
        || key.starts_with("adls.")
        || key.starts_with("azure.")
}

fn has_storage_config(config: &HashMap<String, String>) -> bool {
    config.keys().any(|k| {
        matches!(
            k.as_str(),
            "s3.access-key-id"
                | "s3.secret-access-key"
                | "s3.session-token"
                | "s3.endpoint"
                | "s3.region"
                | "s3.path-style-access"
                | "client.region"
        ) || k.starts_with("gcs.")
            || k.starts_with("adls.")
            || k.starts_with("azure.")
    })
}

fn normalize_scheme(location: &str) -> std::borrow::Cow<'_, str> {
    for (scheme, aliases) in [
        ("s3", &["s3://", "s3a://", "s3n://"][..]),
        ("gs", &["gs://", "gcs://"][..]),
        ("az", &["az://", "azblob://", "abfs://", "abfss://"][..]),
    ] {
        if let Some(rest) = aliases
            .iter()
            .find_map(|prefix| strip_prefix_ci(location, prefix))
        {
            return std::borrow::Cow::Owned(format!("{scheme}://{rest}"));
        }
    }
    std::borrow::Cow::Borrowed(location)
}

fn strip_prefix_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    if input
        .get(..prefix.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
    {
        Some(&input[prefix.len()..])
    } else {
        None
    }
}

/// Decodes a single `/`-separated path segment while rejecting percent-encoded path separators
/// (`%2F`, `%5C`), NUL bytes (`%00`), invalid escapes, non-UTF-8 bytes, and traversal segments
/// (`.` / `..`).
pub(crate) fn decode_safe_uri_segment(seg: &str) -> Option<String> {
    let mut out = Vec::with_capacity(seg.len());
    let mut bytes = seg.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let hi = bytes.next().and_then(|c| (c as char).to_digit(16))?;
            let lo = bytes.next().and_then(|c| (c as char).to_digit(16))?;
            let decoded = (hi * 16 + lo) as u8;
            if matches!(decoded, 0 | b'/' | b'\\') {
                return None;
            }
            out.push(decoded);
        } else {
            out.push(b);
        }
    }
    let s = String::from_utf8(out).ok()?;
    if s == "." || s == ".." {
        return None;
    }
    Some(s)
}

pub(crate) fn canonicalize_location_for_prefix(location: &str) -> Option<String> {
    if location.contains(['?', '#', '\\', '\0']) {
        return None;
    }
    let norm = normalize_scheme(location);
    let (scheme_prefix, rest) = match norm.find("://") {
        Some(idx) => (&norm[..idx + 3], &norm[idx + 3..]),
        None => ("", norm.as_ref()),
    };
    let mut out = String::with_capacity(norm.len());
    out.push_str(scheme_prefix);
    let trimmed = rest.trim_end_matches('/');
    for (i, seg) in trimmed.split('/').enumerate() {
        if i > 0 {
            out.push('/');
        }
        let decoded = decode_safe_uri_segment(seg)?;
        out.push_str(&decoded);
    }
    Some(out)
}

pub(crate) fn grant_fingerprint(grant: &ScopedGrant) -> u64 {
    let mut pairs: Vec<(&str, &str)> = grant
        .config
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    pairs.sort_unstable();
    let mut h = blake3::Hasher::new();
    h.update(grant.prefix.as_bytes());
    for (k, v) in pairs {
        h.update(&[0]);
        h.update(k.as_bytes());
        h.update(&[1]);
        h.update(v.as_bytes());
    }
    u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap())
}

pub(crate) fn current_epoch_ms() -> i64 {
    goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Serde-free wire representation of a single scoped grant for coordinator-to-worker RPCs.
pub use goose_vector::WireGrantEntry;

/// Credentials for a session that runs on this machine for this user.
///
/// This is the only door to `StorageCredentials::with_ambient_credentials`: a session that
/// runs locally may fall back to credentials already in the environment, and only when the
/// workspace opts in (`allow_ambient_credentials = true`) or `GOOSE_AMBIENT_CREDENTIALS=1` is
/// set. A remote or otherwise untrusted posture never gets them, whatever the switch says.
///
/// Worker and coordinator paths must keep using `StorageCredentials::default()`: the flag is
/// not part of the wire format, so nothing that arrives from a coordinator can turn it on.
pub fn local_session_credentials(
    posture: crate::workspace::WorkspacePosture,
) -> StorageCredentials {
    local_session_credentials_from(StorageCredentials::default(), posture)
}

/// Re-derives the ambient flag on credentials a session already holds, so the rest
/// of them (location and endpoint policies) survive a workspace change.
pub fn local_session_credentials_from(
    mut credentials: StorageCredentials,
    posture: crate::workspace::WorkspacePosture,
) -> StorageCredentials {
    credentials.2 = AmbientCredentials::default();
    if posture == crate::workspace::WorkspacePosture::RemoteUntrusted {
        credentials.3 = None;
        return credentials;
    }
    if goose_ir::GlobalContext::current()
        .non_empty_env("GOOSE_AMBIENT_CREDENTIALS")
        .is_some_and(|value| matches!(value.trim(), "1" | "true" | "TRUE" | "True"))
    {
        credentials.with_ambient_credentials()
    } else {
        credentials
    }
}

impl StorageCredentials {
    pub(crate) fn aws_workload(&self) -> Option<&Arc<Resolver>> {
        self.3.as_ref().map(|w| &w.0)
    }

    pub(crate) fn with_aws_workload(
        mut self,
        provider: Arc<Resolver>,
    ) -> exn::Result<Self, IoError> {
        self.3 = Some(Workload(provider));
        let entry = self
            .0
            .first()
            .ok_or_else(|| IoError::auth_required("Missing AWS workload scope"))?;
        let snapshot = self.active_entry(entry)?.into_owned();
        self.0 = vec![snapshot];
        Ok(self)
    }

    fn active_entry<'a>(
        &self,
        entry: &'a (ScopedGrant, Option<i64>),
    ) -> exn::Result<Cow<'a, GrantEntry>, IoError> {
        let Some(provider) = &self.3 else {
            return Ok(Cow::Borrowed(entry));
        };
        let lease = crate::object_store::block_on_io(provider.0.get())
            .map_err(|_| IoError::auth_required("AWS workload credentials unavailable"))?;
        let mut grant = entry.0.clone();
        let props = &mut grant.config.0;
        let expires = lease.value.expires_in.map(|_| expiry(&lease.value));
        if let Some(t) = expires {
            props.insert("expiration-time".into(), t.to_string());
        } else {
            props.remove("expiration-time");
        }
        props.insert("s3.access-key-id".into(), lease.value.access_key_id);
        props.insert("s3.secret-access-key".into(), lease.value.secret_access_key);
        if let Some(token) = lease.value.session_token {
            props.insert("s3.session-token".into(), token);
        } else {
            props.remove("s3.session-token");
        }
        Ok(Cow::Owned((grant, expires)))
    }

    pub fn from_catalog(
        mut grants: Vec<ScopedGrant>,
        prefix: String,
        config: CredentialProperties,
    ) -> exn::Result<Self, IoError> {
        if has_storage_config(&config) {
            grants.push(ScopedGrant { prefix, config });
        }
        let mut parsed = Vec::with_capacity(grants.len());
        for mut grant in grants {
            if grant.prefix.is_empty() {
                return Err(exn::Exn::new(IoError::auth_required(
                    "Missing storage credential scope",
                )));
            }
            let exp = expires(&grant.config)?;
            grant.config.0.retain(|k, _| is_retained_storage_key(k));
            parsed.push((grant, exp));
        }
        parsed.sort_by_key(|(g, _)| std::cmp::Reverse(g.prefix.trim_end_matches('/').len()));
        Ok(Self(
            parsed,
            Default::default(),
            AmbientCredentials::default(),
            None,
        ))
    }

    pub fn from_properties(
        prefix: impl Into<String>,
        properties: HashMap<String, String>,
    ) -> exn::Result<Self, IoError> {
        Self::from_catalog(Vec::new(), prefix.into(), CredentialProperties(properties))
    }

    /// Intersects catalog grants with the table root and the verified caller's lifetime.
    pub(crate) fn for_delegated_table(
        mut self,
        root: &str,
        expiry_ms: i64,
    ) -> exn::Result<Self, IoError> {
        self.3 = None;
        let root = canonicalize_location_for_prefix(root)
            .ok_or_else(|| IoError::auth_required("Invalid delegated table location"))?;
        let within = |location: &str, prefix: &str| {
            location == prefix
                || location
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('/'))
        };
        self.0.retain_mut(|(grant, expires)| {
            let Some(prefix) = canonicalize_location_for_prefix(&grant.prefix) else {
                return false;
            };
            if within(&root, &prefix) {
                grant.prefix.clone_from(&root);
            } else if !within(&prefix, &root) {
                return false;
            }
            let end = expires.unwrap_or(expiry_ms).min(expiry_ms);
            *expires = Some(end);
            grant
                .config
                .0
                .insert("expiration-time".into(), end.to_string());
            true
        });
        if self.is_empty() {
            exn::bail!(IoError::auth_required(
                "Catalog did not vend a credential for the requested table"
            ));
        }
        Ok(self)
    }

    /// Exports only the enclosing grant, narrowed to the requested shuffle namespace.
    pub fn wire_entries_for_root(&self, root: &str) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        let Some(entry) = self.lookup_enclosing(root)? else {
            return Ok(Vec::new());
        };
        let (grant, expires) = entry.as_ref();
        let mut pairs: Vec<_> = grant
            .config
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        pairs.sort();
        Ok(vec![(
            root.trim_end_matches('/').to_owned(),
            pairs,
            *expires,
        )])
    }

    /// Exports grants in a deterministic serde-free form for the binary worker protocol.
    pub fn to_wire_entries(&self) -> Vec<WireGrantEntry> {
        self.0
            .iter()
            .map(|entry| {
                // An unavailable source still exports a scoped, expired grant. Workers
                // must fail closed instead of falling back to anonymous access.
                let active = self
                    .active_entry(entry)
                    .unwrap_or_else(|_| Cow::Owned((entry.0.clone(), Some(0))));
                let (grant, exp) = active.as_ref();
                let mut pairs: Vec<(String, String)> = grant
                    .config
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                pairs.sort();
                (grant.prefix.clone(), pairs, *exp)
            })
            .collect()
    }

    /// Reconstructs scoped grants from binary worker wire entries, enforcing all key-retention
    /// and scope validation invariants.
    pub fn from_wire_entries(entries: Vec<WireGrantEntry>) -> exn::Result<Self, IoError> {
        let mut parsed = Vec::with_capacity(entries.len());
        for (prefix, pairs, exp) in entries {
            if prefix.is_empty() {
                return Err(exn::Exn::new(IoError::auth_required(
                    "Missing storage credential scope",
                )));
            }
            let mut config = HashMap::with_capacity(pairs.len());
            for (k, v) in pairs {
                if is_retained_storage_key(&k) {
                    config.insert(k, v);
                }
            }
            let effective_exp = match exp {
                Some(t) => Some(t),
                None => expires(&config)?,
            };
            parsed.push((
                ScopedGrant {
                    prefix,
                    config: CredentialProperties(config),
                },
                effective_exp,
            ));
        }
        parsed.sort_by_key(|(g, _)| std::cmp::Reverse(g.prefix.trim_end_matches('/').len()));
        Ok(Self(
            parsed,
            Default::default(),
            AmbientCredentials::default(),
            None,
        ))
    }

    pub fn with_location_policy(mut self, policy: crate::LocationPolicy) -> Self {
        self.1 = policy;
        self
    }

    /// Lets this session fall back to credentials already in the environment.
    ///
    /// Crate-private on purpose: `local_session_credentials_from` is the only caller outside
    /// tests, and `from_wire_entries` / `from_properties` never set it, so nothing that arrives
    /// over the wire can enable it.
    pub(crate) fn with_ambient_credentials(mut self) -> Self {
        self.2 = AmbientCredentials::enabled();
        self
    }

    /// Whether the session may read credentials from the environment.
    pub fn allows_ambient_credentials(&self) -> bool {
        self.2.is_enabled()
    }

    /// Applies endpoint confinement to these grants, including on workers.
    pub fn with_endpoint_policy(mut self, policy: crate::HttpUrlPolicy) -> Self {
        self.1.http = policy;
        if policy == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
            for (grant, _) in &mut self.0 {
                grant
                    .config
                    .0
                    .insert("goose.block-loopback".into(), "true".into());
            }
        }
        self
    }

    pub fn location_policy(&self) -> &crate::LocationPolicy {
        &self.1
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Resolves the most specific enclosing grant and its deterministic fingerprint in a single
    /// timestamp check (`now_ms`).
    pub fn resolve_location(&self, location: &str, now_ms: i64) -> Option<(&ScopedGrant, u64)> {
        let norm_loc = canonicalize_location_for_prefix(location)?;
        let (grant, exp) = self.0.iter().find(|(g, _)| {
            let Some(prefix) = canonicalize_location_for_prefix(&g.prefix) else {
                return false;
            };
            norm_loc == prefix
                || norm_loc
                    .strip_prefix(&prefix)
                    .is_some_and(|rest| rest.starts_with('/'))
        })?;
        if exp.is_some_and(|t| t <= now_ms) {
            return None;
        }
        Some((grant, grant_fingerprint(grant)))
    }

    /// Resolves the active grant for `location` using a single wall-clock timestamp check.
    ///
    /// - When `self.is_empty()` (no scoped credentials configured), returns `Ok(None)` for
    ///   anonymous access.
    /// - When `!self.is_empty()` (scoped/vended credentials configured), returns
    ///   `Err(IoError::auth_required)` if `location` is outside every grant prefix or if the
    ///   matching grant has expired, preventing confused-deputy fallback to host credentials.
    pub fn lookup_location_now(
        &self,
        location: &str,
    ) -> exn::Result<Option<(Cow<'_, ScopedGrant>, u64)>, IoError> {
        Ok(self.lookup_enclosing(location)?.map(|entry| {
            let fp = grant_fingerprint(&entry.0);
            let grant = match entry {
                Cow::Borrowed((g, _)) => Cow::Borrowed(g),
                Cow::Owned((g, _)) => Cow::Owned(g),
            };
            (grant, fp)
        }))
    }

    pub(crate) fn lookup_enclosing(
        &self,
        location: &str,
    ) -> exn::Result<Option<Cow<'_, GrantEntry>>, IoError> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let now_ms = current_epoch_ms();
        let Some(norm_loc) = canonicalize_location_for_prefix(location) else {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "Invalid or disallowed object location for scoped credentials: '{}'",
                crate::redact_uri(location)
            ))));
        };
        let Some(entry) = self.0.iter().find(|(g, _)| {
            let Some(prefix) = canonicalize_location_for_prefix(&g.prefix) else {
                return false;
            };
            norm_loc == prefix
                || norm_loc
                    .strip_prefix(&prefix)
                    .is_some_and(|rest| rest.starts_with('/'))
        }) else {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "No scoped storage credential grant covers location '{}'",
                crate::redact_uri(location)
            ))));
        };
        let entry = self.active_entry(entry)?;
        if entry.1.is_some_and(|t| t <= now_ms) {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "Scoped storage credential grant for '{}' has expired",
                crate::redact_uri(location)
            ))));
        }
        Ok(Some(entry))
    }

    /// Choose the most specific enclosing grant and check its expiry at use time.
    pub fn for_location(&self, location: &str, now_ms: i64) -> Option<&ScopedGrant> {
        self.resolve_location(location, now_ms).map(|(g, _)| g)
    }

    /// Look up the active grant for `location` using the current wall clock.
    pub fn for_location_now(&self, location: &str) -> Option<&ScopedGrant> {
        self.for_location(location, current_epoch_ms())
    }
}

#[cfg(test)]
mod ambient_tests {
    use super::*;
    use crate::workspace::WorkspacePosture;

    /// Runs the current test in a child process with the switch set, because the
    /// host environment is read through the global context and must not be mutated
    /// in-process. Returns true in the parent once the child has passed.
    fn ran_in_child(test: &str, switch: Option<&str>) -> bool {
        const MARKER: &str = "GOOSE_TEST_AMBIENT_CHILD";
        if goose_ir::GlobalContext::current()
            .env_var_os(MARKER)
            .is_some()
        {
            return false;
        }
        let name = format!("credentials::ambient_tests::{test}");
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args(["--exact", &name]).env(MARKER, "1");
        match switch {
            Some(value) => command.env("GOOSE_AMBIENT_CREDENTIALS", value),
            None => command.env_remove("GOOSE_AMBIENT_CREDENTIALS"),
        };
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "child failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        true
    }

    #[test]
    fn scoped_s3_operator_key_matches_existing_cache_format() {
        let grant: ScopedGrant = serde_json::from_str(
            r#"{"prefix":"s3://fixture/data","config":{"s3.secret-access-key":"fixture-secret","s3.access-key-id":"fixture-id"}}"#,
        )
        .unwrap();
        let encoded = b"s3://fixture/data\0s3.access-key-id\x01fixture-id\0s3.secret-access-key\x01fixture-secret";
        let digest = blake3::hash(encoded);
        assert_eq!(
            grant_fingerprint(&grant),
            u64::from_le_bytes(digest.as_bytes()[..8].try_into().unwrap())
        );
    }

    #[test]
    fn ambient_credentials_are_off_by_default() {
        if ran_in_child("ambient_credentials_are_off_by_default", None) {
            return;
        }
        assert!(!StorageCredentials::default().allows_ambient_credentials());
        assert!(
            !local_session_credentials(WorkspacePosture::TrustedHost).allows_ambient_credentials()
        );
    }

    #[test]
    fn the_environment_switch_enables_them_for_a_trusted_local_session() {
        if ran_in_child(
            "the_environment_switch_enables_them_for_a_trusted_local_session",
            Some("1"),
        ) {
            return;
        }
        assert!(
            local_session_credentials(WorkspacePosture::TrustedHost).allows_ambient_credentials()
        );
    }

    #[test]
    fn an_untrusted_posture_never_enables_them() {
        if ran_in_child("an_untrusted_posture_never_enables_them", Some("1")) {
            return;
        }
        assert!(
            !local_session_credentials(WorkspacePosture::RemoteUntrusted)
                .allows_ambient_credentials()
        );
    }

    #[test]
    fn the_wire_format_cannot_carry_them() {
        if ran_in_child("the_wire_format_cannot_carry_them", Some("1")) {
            return;
        }
        let credentials = local_session_credentials(WorkspacePosture::TrustedHost);
        assert!(credentials.allows_ambient_credentials());
        let restored =
            StorageCredentials::from_wire_entries(credentials.to_wire_entries()).unwrap();
        assert!(
            !restored.allows_ambient_credentials(),
            "a worker built from wire credentials must not read the environment"
        );
    }

    #[test]
    fn re_deriving_the_flag_keeps_the_rest_of_the_credentials() {
        if ran_in_child(
            "re_deriving_the_flag_keeps_the_rest_of_the_credentials",
            None,
        ) {
            return;
        }
        let policy = crate::LocationPolicy::confined(Vec::new());
        let credentials = StorageCredentials::default().with_location_policy(policy.clone());
        let derived = local_session_credentials_from(credentials, WorkspacePosture::TrustedHost);
        assert_eq!(derived.location_policy().http, policy.http);
        assert!(!derived.allows_ambient_credentials());
    }
}
