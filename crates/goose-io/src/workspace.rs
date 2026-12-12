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

//! Declarative workspace state shared by embedded sessions and stateless jobs.

pub mod document;
mod parser;

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::IoError;
use crate::LocationPolicy;
use crate::mounts::MountKind;
use crate::mounts::MountSpec;
use crate::secrets::SecretSpec;
use crate::secrets::SecretType;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceParseMode {
    File,
    Interactive,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WorkspacePosture {
    TrustedHost,
    RemoteUntrusted,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthMode {
    #[serde(rename = "secret")]
    SecretRef {
        name: String,
    },
    Passthrough,
    OidcSts,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "WorkspaceFields")]
pub struct WorkspaceSpec {
    #[serde(rename = "use", default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub settings: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secrets: BTreeMap<String, WorkspaceSecret>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mounts: BTreeMap<String, WorkspaceMount>,
}
// Deserialize the untrusted envelope before resolving any caller-specific capabilities.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct WorkspaceFields {
    #[serde(rename = "use")]
    database: Option<String>,
    settings: BTreeMap<String, Value>,
    secrets: BTreeMap<String, WorkspaceSecret>,
    mounts: BTreeMap<String, WorkspaceMount>,
}

impl WorkspaceFields {
    fn into_spec(self) -> WorkspaceSpec {
        WorkspaceSpec {
            database: self.database,
            settings: self.settings,
            secrets: self.secrets,
            mounts: self.mounts,
        }
    }
}

impl TryFrom<WorkspaceFields> for WorkspaceSpec {
    type Error = IoError;
    fn try_from(fields: WorkspaceFields) -> Result<Self, Self::Error> {
        let spec = fields.into_spec();
        spec.validate(WorkspacePosture::TrustedHost)
            .map_err(|err| IoError::invalid_sql(err.message.clone()))?;
        Ok(spec)
    }
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkspaceSecret {
    pub kind: String,
    #[serde(flatten)]
    pub options: BTreeMap<String, Value>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkspaceMount {
    pub kind: String,
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthMode>,
    #[serde(flatten)]
    pub options: BTreeMap<String, Value>,
}

fn ident(s: &str) -> bool {
    s.as_bytes()
        .first()
        .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}
fn parse_workspace_byte_size(raw: &str) -> Option<u64> {
    let s = raw.trim().replace('_', "");
    if s.is_empty() {
        return None;
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num = s[..split].parse::<u64>().ok()?;
    let unit = s[split..].trim().to_ascii_lowercase();
    let mult: u64 = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024u64 * 1024 * 1024 * 1024,
        _ => return None,
    };
    num.checked_mul(mult)
}

const STAGE_MODE: &str = "stage_execution_mode";
const INFLIGHT_READS: &str = "max_inflight_reads";
const CELL_ROWS: &str = "max_cell_input_rows";
const CELL_BYTES: &str = "max_cell_input_bytes";
const TIMEZONE: &str = "timezone";
const SETTINGS: &[&str] = &[STAGE_MODE, INFLIGHT_READS, CELL_ROWS, CELL_BYTES, TIMEZONE];

fn check_key(key: &str) -> exn::Result<(), IoError> {
    let k = key.to_ascii_lowercase();
    let normalized = k
        .strip_prefix("goose.")
        .or_else(|| k.strip_prefix("goose_"))
        .unwrap_or(&k);
    if matches!(
        normalized,
        "threads"
            | "num_threads"
            | "memory_limit"
            | "memory_limit_bytes"
            | "scratch_dir"
            | "cache_dir"
            | "cache_disk"
            | "cache_memory"
            | "scale_out_threshold"
    ) {
        exn::bail!(IoError::invalid_sql(
            "Startup resource limits must be configured at launch, not via workspace 'set'"
        ));
    }
    if key != k
        || matches!(normalized, "tenant" | "tenant_id" | "tenant_weight")
        || !key.split('.').all(ident)
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid or reserved workspace setting"
        ));
    }
    if SETTINGS.contains(&key) || key.starts_with("custom.") {
        return Ok(());
    }
    let suggestion = SETTINGS
        .iter()
        .filter(|name| name.len().abs_diff(key.len()) <= 2)
        .map(|name| (strsim::levenshtein(key, name), name))
        .filter(|(distance, _)| *distance <= 2)
        .min();
    exn::bail!(IoError::invalid_sql(match suggestion {
        Some((_, name)) => format!("Unknown workspace setting. Did you mean '{name}'?"),
        None => "Unknown workspace setting. Use 'custom.<name>' for application values".into(),
    }))
}
pub fn scalar_text(value: &Value) -> exn::Result<String, IoError> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
        Value::Array(v)
            if v.iter()
                .all(|i| matches!(i, Value::String(_) | Value::Bool(_) | Value::Number(_))) =>
        {
            Ok(value.to_string())
        }
        _ => exn::bail!(IoError::invalid_sql("Expected a workspace scalar")),
    }
}
fn options(values: &BTreeMap<String, Value>) -> exn::Result<BTreeMap<String, String>, IoError> {
    values
        .iter()
        .map(|(k, v)| {
            if v.is_array()
                || !ident(k)
                || k.to_ascii_lowercase() != *k
                || matches!(
                    k.as_str(),
                    "type" | "kind" | "provider" | "profile" | "auth" | "uri"
                )
            {
                exn::bail!(IoError::invalid_sql("Unsupported workspace property"));
            }
            Ok((k.clone(), scalar_text(v)?))
        })
        .collect()
}

impl WorkspaceSecret {
    pub fn compile(
        &self,
        name: &str,
        posture: WorkspacePosture,
    ) -> exn::Result<SecretSpec, IoError> {
        if self.options.contains_key("sources") {
            if posture != WorkspacePosture::TrustedHost
                || self.options.get("auth").and_then(Value::as_str) != Some("aws_chain")
            {
                exn::bail!(IoError::access_denied(
                    "AWS sources require a trusted aws_chain secret"
                ));
            }
            return SecretSpec::aws_workload(name, &self.kind, &self.options);
        }
        let mut props = options(&self.options)?;
        props.insert("type".into(), self.kind.clone());
        let secret = SecretSpec::new(name, props)?;
        if posture == WorkspacePosture::RemoteUntrusted {
            secret.confined()
        } else {
            Ok(secret)
        }
    }
}
impl WorkspaceMount {
    /// Client-side catalog binding. The physical mount lives on the coordinator.
    pub fn compute(&self) -> Option<&str> {
        (self.kind == "remote").then_some(&self.uri)
    }

    pub fn compile(
        &self,
        name: &str,
        posture: WorkspacePosture,
        policy: &LocationPolicy,
    ) -> exn::Result<MountSpec, IoError> {
        let mut props = options(&self.options)?;
        props.remove("max_inflight_reads");
        props.insert("type".into(), self.kind.clone());
        if props.contains_key("secret") {
            exn::bail!(IoError::invalid_sql(
                "Use auth=secret.<name> for mount credentials"
            ));
        }
        if let Some(auth) = &self.auth {
            if matches!(auth,AuthMode::SecretRef{name} if !ident(name)|| *name != name.to_ascii_lowercase())
            {
                exn::bail!(IoError::invalid_sql("Invalid credential reference"));
            }
            if let AuthMode::SecretRef { name } = auth {
                props.insert("secret".into(), name.clone());
            }
        }
        let remote = posture == WorkspacePosture::RemoteUntrusted;
        let confined;
        let policy = if remote {
            confined = LocationPolicy::confined(Vec::new());
            &confined
        } else {
            policy
        };
        let mut delegation = BTreeMap::new();
        let keys: &[&str] = match self.auth {
            Some(AuthMode::Passthrough) => &[
                "token_exchange_uri",
                "oauth2_server_uri",
                "scope",
                "audience",
                "subject_token_type",
                "requested_token_type",
            ],
            Some(AuthMode::OidcSts) => &[
                "role_arn",
                "sts_endpoint",
                "region",
                "role_session_name",
                "session_policy",
            ],
            _ => &[],
        };
        for &key in keys {
            if let Some(value) = props.remove(key) {
                if key.ends_with("_uri") || key == "sts_endpoint" {
                    crate::delegation::secure_url(&value, policy.http)?;
                }
                delegation.insert(key.to_owned(), value);
            }
        }
        let mut mount = MountSpec::new(self.uri.clone(), Some(name.to_owned()), props, policy)?
            .with_restricted(remote);
        if let Some(auth @ (AuthMode::Passthrough | AuthMode::OidcSts)) = &self.auth {
            if mount.kind == MountKind::Sample
                || (matches!(auth, AuthMode::Passthrough) && mount.kind != MountKind::IcebergRest)
            {
                exn::bail!(IoError::invalid_sql(
                    "Incompatible delegated mount authentication"
                ));
            }
            mount.delegation = delegation;
            mount.delegated_auth = Some(auth.clone());
        }
        Ok(mount)
    }
}

#[derive(Clone, Default)]
pub struct SessionSettings {
    pub baseline: BTreeMap<String, Value>,
    pub overrides: std::collections::BTreeSet<String>,
}

/// A client resolves the connection locally and forwards just the projected workspace.
/// Storage mounts and host credentials remain in the original workspace.
#[derive(Debug, Serialize)]
pub struct RemoteRoute {
    pub compute: String,
    pub workspace: WorkspaceSpec,
}

impl WorkspaceSpec {
    pub fn remote_route(&self, compute: &str) -> RemoteRoute {
        let mut workspace = WorkspaceSpec::default();
        if let Some(db) = &self.database
            && self
                .mounts
                .get(db.split('.').next().unwrap_or_default())
                .and_then(WorkspaceMount::compute)
                == Some(compute)
        {
            workspace.database = Some(db.clone());
        }
        for (key, value) in &self.settings {
            if SETTINGS.contains(&key.as_str()) {
                workspace.settings.insert(key.clone(), value.clone());
            }
        }
        RemoteRoute {
            compute: compute.to_owned(),
            workspace,
        }
    }

    /// Machine-readable EXPLAIN PLACEMENT output, also available through Arrow.
    pub fn placement_json(route: Option<&RemoteRoute>) -> String {
        route.map_or_else(
            || r#"{"compute":null}"#.to_owned(),
            |r| serde_json::to_string(r).expect("route fields are JSON values"),
        )
    }

    /// Decode an untrusted envelope directly under remote policy.
    pub fn from_remote_json(value: Value) -> exn::Result<Self, IoError> {
        let fields: WorkspaceFields = serde_json::from_value(value)
            .map_err(|_| IoError::invalid_sql("Invalid workspace object"))?;
        let spec = fields.into_spec();
        spec.validate(WorkspacePosture::RemoteUntrusted)?;
        Ok(spec)
    }

    pub fn parse(
        dsl: &str,
        mode: WorkspaceParseMode,
        posture: WorkspacePosture,
    ) -> exn::Result<Self, IoError> {
        Self::parse_with_base_dir(dsl, mode, posture, None)
    }

    /// Resolve trusted Goosefile paths relative to the directory containing the file.
    pub fn parse_with_base_dir(
        dsl: &str,
        mode: WorkspaceParseMode,
        posture: WorkspacePosture,
        base_dir: Option<&Path>,
    ) -> exn::Result<Self, IoError> {
        parser::parse(Self::default(), dsl, mode, posture, base_dir, None, None)
    }

    pub fn overlay_dsl(
        &self,
        dsl: &str,
        mode: WorkspaceParseMode,
        posture: WorkspacePosture,
    ) -> exn::Result<Self, IoError> {
        parser::parse(self.clone(), dsl, mode, posture, None, None, None)
    }

    /// Embedded callers can pass inline DSL or a Goosefile's text and absolute
    /// parent directory through the same C string. Only the host sets the posture.
    pub fn overlay_embedded(
        &self,
        source: &str,
        mode: WorkspaceParseMode,
        posture: WorkspacePosture,
    ) -> exn::Result<Self, IoError> {
        if !source.trim_start().starts_with('{') {
            return self.overlay_dsl(source, mode, posture);
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Goosefile {
            dsl: String,
            base_dir: String,
        }
        let file: Goosefile = serde_json::from_str(source)
            .map_err(|_| IoError::invalid_sql("Expected Goosefile dsl and base_dir"))?;
        let base_dir = Path::new(&file.base_dir);
        if !base_dir.is_absolute() || file.base_dir.contains('\0') || file.dsl.contains('\0') {
            exn::bail!(IoError::invalid_sql(
                "Goosefile requires an absolute base_dir and NUL-free input"
            ));
        }
        parser::parse(
            self.clone(),
            &file.dsl,
            WorkspaceParseMode::File,
            posture,
            Some(base_dir),
            None,
            None,
        )
    }

    pub fn edit_session(
        &self,
        dsl: &str,
        posture: WorkspacePosture,
        layers: &mut SessionSettings,
    ) -> exn::Result<Self, IoError> {
        parser::parse(
            self.clone(),
            dsl,
            WorkspaceParseMode::Interactive,
            posture,
            None,
            None,
            Some(layers),
        )
    }

    /// Optional per-worker caps for all reads in one query and for individual remote stores.
    pub fn read_limits(&self) -> exn::Result<goose_vector::ReadLimits, IoError> {
        let positive = |value: &Value| -> exn::Result<std::num::NonZeroU32, IoError> {
            scalar_text(value)?.parse().map_err(|_| {
                IoError::invalid_sql("max_inflight_reads requires a positive 32-bit integer").into()
            })
        };
        let mut limits = goose_vector::ReadLimits {
            max_inflight: self
                .settings
                .get(INFLIGHT_READS)
                .map(positive)
                .transpose()?,
            ..Default::default()
        };
        for mount in self.mounts.values() {
            if let Some(value) = mount.options.get(INFLIGHT_READS) {
                let limit = positive(value)?;
                let key = crate::opendal_store::read_limit_scope(&mount.uri)?;
                limits
                    .stores
                    .entry(key)
                    .and_modify(|old| *old = (*old).min(limit))
                    .or_insert(limit);
            }
        }
        Ok(limits)
    }

    /// Optional distributed execution preference declared by this workspace.
    pub fn stage_execution_mode(
        &self,
    ) -> exn::Result<Option<goose_ir::StageExecutionMode>, IoError> {
        self.settings
            .get(STAGE_MODE)
            .map(|value| {
                value
                    .as_str()
                    .unwrap_or_default()
                    .parse()
                    .map_err(|e: goose_ir::IrError| {
                        exn::Exn::new(IoError::invalid_sql(e.to_string()))
                    })
            })
            .transpose()
    }

    /// Optional cell materialized input row cap (`set max_cell_input_rows = 2000000`).
    pub fn max_cell_input_rows(&self) -> exn::Result<Option<usize>, IoError> {
        let Some(value) = self.settings.get(CELL_ROWS) else {
            return Ok(None);
        };
        let n = match value {
            Value::Number(num) => num.as_u64(),
            Value::String(s) => s.trim().replace('_', "").parse::<u64>().ok(),
            _ => None,
        }
        .and_then(|v| usize::try_from(v).ok())
        .filter(|&v| v > 0)
        .ok_or_else(|| {
            IoError::invalid_sql(
                "Setting 'max_cell_input_rows' must be a positive integer (e.g. 1000000)",
            )
        })?;
        Ok(Some(n))
    }

    /// Optional cell materialized input byte cap (`set max_cell_input_bytes = "256MiB"` or integer
    /// bytes).
    pub fn max_cell_input_bytes(&self) -> exn::Result<Option<usize>, IoError> {
        let Some(value) = self.settings.get(CELL_BYTES) else {
            return Ok(None);
        };
        let bytes = match value {
            Value::Number(num) => num.as_u64(),
            Value::String(s) => parse_workspace_byte_size(s),
            _ => None,
        }
        .and_then(|v| usize::try_from(v).ok())
        .filter(|&v| v > 0)
        .ok_or_else(|| {
            IoError::invalid_sql(
                "Setting 'max_cell_input_bytes' must be a positive byte count or size string (e.g. \"128MiB\")",
            )
        })?;
        Ok(Some(bytes))
    }

    pub fn validate(&self, posture: WorkspacePosture) -> exn::Result<(), IoError> {
        self.validate_fields(posture)?;
        self.validate_scopes(|_| false, |name| format!("secret '{name}'"))
    }

    fn validate_scopes(
        &self,
        deferred: impl Fn(&str) -> bool,
        describe: impl Fn(&str) -> String,
    ) -> exn::Result<(), IoError> {
        let mut scopes = BTreeMap::new();
        for (name, secret) in &self.secrets {
            let Some(scope) = secret.options.get("scope").and_then(Value::as_str) else {
                continue;
            };
            if deferred(name) {
                continue;
            }
            let family = match secret.kind.as_str() {
                "s3" | "aws" | "r2" => "s3",
                other => other,
            };
            // Field validation has already checked that every scope is canonicalizable.
            let canonical = crate::credentials::canonicalize_location_for_prefix(scope)
                .ok_or_else(|| IoError::invalid_sql("Invalid secret scope"))?;
            if let Some(previous) = scopes.insert((family, canonical), name.as_str()) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Workspace scope conflict between {} and {}",
                    describe(previous),
                    describe(name),
                )));
            }
        }
        Ok(())
    }

    fn validate_fields(&self, posture: WorkspacePosture) -> exn::Result<(), IoError> {
        if let Some(name) = &self.database
            && (*name != name.to_ascii_lowercase()
                || !name.split('.').all(ident)
                || name.split('.').count() > 2)
        {
            exn::bail!(IoError::invalid_sql(
                "Invalid workspace catalog or namespace"
            ));
        }
        self.stage_execution_mode()?;
        self.max_cell_input_rows()?;
        self.max_cell_input_bytes()?;
        self.read_limits()?;
        for (key, val) in &self.settings {
            check_key(key)
                .map_err(|err| IoError::invalid_sql(format!("Setting '{key}': {}", err.message)))?;
            if key == TIMEZONE && val.as_str().is_none_or(|s| s.trim().is_empty()) {
                exn::bail!(IoError::invalid_sql(
                    "Setting 'timezone' must be a nonempty string"
                ));
            }
            scalar_text(val)?;
        }
        for (name, secret) in &self.secrets {
            if !ident(name)
                || *name != name.to_ascii_lowercase()
                || secret.kind != secret.kind.to_ascii_lowercase()
            {
                exn::bail!(IoError::invalid_sql("Invalid secret identifier"));
            }
            secret.compile(name, posture)?;
        }
        for (name, mount) in &self.mounts {
            if !ident(name)
                || *name != name.to_ascii_lowercase()
                || mount.kind != mount.kind.to_ascii_lowercase()
            {
                exn::bail!(IoError::invalid_sql("Invalid mount identifier"));
            }
            if let Some(compute) = mount.compute() {
                if posture != WorkspacePosture::TrustedHost {
                    exn::bail!(IoError::invalid_sql(
                        "Remote catalog bindings are client-only"
                    ));
                }
                if !ident(compute) || mount.auth.is_some() || !mount.options.is_empty() {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Remote mount '{name}' expects a named connection without credentials or options"
                    )));
                }
                if matches!(name.as_str(), "information_schema" | "sample") {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Reserved remote mount '{name}'"
                    )));
                }
                continue;
            }
            let compiled = mount.compile(name, posture, &LocationPolicy::default())?;
            if let Some(secret_name) = &compiled.secret_name {
                let secret = self.secrets.get(secret_name).ok_or_else(|| {
                    IoError::invalid_sql(format!(
                        "Undefined secret '{secret_name}' for mount '{name}'"
                    ))
                })?;
                let kind = secret.compile(secret_name, posture)?.kind();
                let catalog_secret = matches!(
                    kind,
                    SecretType::Bearer | SecretType::OAuth2 | SecretType::Iceberg
                );
                if (compiled.kind == MountKind::IcebergRest) != catalog_secret {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Incompatible secret for mount '{name}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        *blake3::hash(&serde_json::to_vec(self).expect("workspace fields are JSON values"))
            .as_bytes()
    }

    pub fn to_redacted_dsl(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::new();
        for (name, secret) in &self.secrets {
            writeln!(out, "secret {name} {} {{", secret.kind).unwrap();
            for key in secret.options.keys() {
                writeln!(out, "  {key} = \"[redacted]\"").unwrap();
            }
            out.push_str("}\n");
        }
        for (name, mount) in &self.mounts {
            let uri = Value::String(crate::redact_uri(&mount.uri));
            writeln!(out, "mount {name} {} {uri} {{", mount.kind).unwrap();
            if let Some(auth) = &mount.auth {
                let mode = match auth {
                    AuthMode::SecretRef { name } => format!("secret.{name}"),
                    AuthMode::Passthrough => "auth.passthrough".into(),
                    AuthMode::OidcSts => "auth.oidc_sts".into(),
                };
                writeln!(out, "  auth = {mode}").unwrap();
            }
            for (k, v) in &mount.options {
                let safe = if !v.is_boolean() && !v.is_number() {
                    Value::String("[redacted]".into())
                } else {
                    v.clone()
                };
                writeln!(out, "  {k} = {safe}").unwrap();
            }
            out.push_str("}\n");
        }
        for (k, v) in &self.settings {
            writeln!(out, "set {k} = {v}").unwrap();
        }
        if let Some(name) = &self.database {
            writeln!(out, "use {name}").unwrap();
        }
        out
    }
}

impl fmt::Debug for WorkspaceSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl fmt::Display for WorkspaceSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_redacted_dsl())
    }
}

#[cfg(test)]
mod tests {
    use WorkspaceParseMode::File;
    use WorkspaceParseMode::Interactive;
    use WorkspacePosture::RemoteUntrusted;
    use WorkspacePosture::TrustedHost;

    use super::*;

    #[test]
    fn startup_settings_require_launch_configuration() {
        for key in [
            "threads",
            "num_threads",
            "memory_limit",
            "memory_limit_bytes",
            "scratch_dir",
            "cache_dir",
            "cache_disk",
            "cache_memory",
            "scale_out_threshold",
            "goose.threads",
            "GOOSE_MEMORY_LIMIT",
        ] {
            let error =
                WorkspaceSpec::parse(&format!("set {key} = 1"), File, TrustedHost).unwrap_err();
            assert!(
                error.message.contains("Startup resource limits"),
                "{key}: {error}"
            );
        }
        WorkspaceSpec::parse("set timezone = \"UTC\"", File, TrustedHost).unwrap();
    }

    #[test]
    fn files_reject_duplicate_declarations_but_edits_can_override_them() {
        let base = WorkspaceSpec::parse(
            r#"use sample.tpch; set stage_execution_mode = "batch""#,
            File,
            TrustedHost,
        )
        .unwrap();
        for (first, second) in [
            ("use sample.tpch", "USE sample.market"),
            (
                "set timezone = \"UTC\"",
                "set TIMEZONE = \"Asia/Singapore\"",
            ),
            ("set custom.enabled = true", "set custom.enabled = false"),
        ] {
            let dsl = format!("{first}\n  {second}");
            let err = base.overlay_dsl(&dsl, File, TrustedHost).unwrap_err();
            assert!(err.message.contains("line 2, column 3: Duplicate"), "{err}");
            let edited = base.overlay_dsl(&dsl, Interactive, TrustedHost).unwrap();
            let layered = base.overlay_dsl(second, File, TrustedHost).unwrap();
            assert_eq!(edited, layered);
        }
    }

    #[test]
    fn settings_have_known_names_and_typed_values_in_dsl_and_json() {
        for (key, value) in [
            ("stage_execution_mod", serde_json::json!("batch")),
            ("timezone", serde_json::json!(false)),
            ("enabled", serde_json::json!(true)),
        ] {
            let dsl = format!("use sample.tpch\nset {key} = {value}");
            let error = WorkspaceSpec::parse(&dsl, File, TrustedHost).unwrap_err();
            assert!(error.message.contains("line 2, column 1"), "{error}");
            let json = serde_json::json!({"settings":{(key):value}});
            assert!(WorkspaceSpec::from_remote_json(json).is_err());
        }
        let dsl = "unset stage_execution_mod";
        let error = WorkspaceSpec::parse(dsl, Interactive, TrustedHost).unwrap_err();
        assert!(
            error
                .message
                .contains("Did you mean 'stage_execution_mode'?")
        );
    }

    #[test]
    fn file_backed_secrets_resolve_from_the_trusted_workspace_directory() {
        use crate::iceberg::rest_client::RestCatalogAuth;

        let config = std::env::temp_dir().join(crate::new_run_id());
        std::fs::create_dir(&config).unwrap();
        std::fs::write(config.join("creds.json"), "{}").unwrap();
        let dsl = r#"secret catalog bearer {token_file="token"}
                     secret storage gcs {credential_path="creds.json"}"#;
        let spec =
            WorkspaceSpec::parse_with_base_dir(dsl, File, TrustedHost, Some(&config)).unwrap();
        let auth = spec.secrets["catalog"]
            .compile("catalog", TrustedHost)
            .unwrap()
            .rest_auth("https://catalog.example")
            .unwrap();
        assert!(matches!(auth, RestCatalogAuth::BearerFile(path) if path == config.join("token")));
        let uri = "gs://example/data";
        let credentials = spec.secrets["storage"]
            .compile("storage", TrustedHost)
            .unwrap()
            .storage_credentials(uri)
            .unwrap();
        assert_eq!(
            credentials.for_location_now(uri).unwrap().config["gcs.credential"],
            "e30="
        );
        assert!(
            WorkspaceSpec::parse_with_base_dir(dsl, File, RemoteUntrusted, Some(&config)).is_err()
        );
        let source = serde_json::json!({"base_dir":config,"dsl":dsl}).to_string();
        let base = WorkspaceSpec::default();
        assert_eq!(
            base.overlay_embedded(&source, File, TrustedHost).unwrap(),
            spec
        );
        assert!(
            base.overlay_embedded(&source, Interactive, RemoteUntrusted)
                .is_err()
        );
        std::fs::remove_dir_all(config).unwrap();
    }

    #[test]
    fn trusted_workload_resolves_and_cannot_be_confined() {
        let host = goose_ir::GlobalContext::isolated()
            .env("AWS_ACCESS_KEY_ID", "fixture-id")
            .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
            .build();
        let _guard = host.enter();
        let spec = WorkspaceSpec::parse(
            r#"secret data s3 { auth = aws_chain() sources = ["env"] }"#,
            File,
            TrustedHost,
        )
        .unwrap();
        let secret = spec.secrets["data"].compile("data", TrustedHost).unwrap();
        let uri = "s3://fixture/object";
        let credentials = secret.storage_credentials(uri).unwrap();
        assert_eq!(
            credentials.for_location_now(uri).unwrap().config["s3.access-key-id"],
            "fixture-id"
        );
        assert!(secret.confined().is_err());
        assert!(
            spec.secrets["data"]
                .compile("data", RemoteUntrusted)
                .is_err()
        );
    }

    #[test]
    fn oss_workload_requires_a_trusted_host_and_an_oss_endpoint() {
        let endpoint = "https://s3.oss-cn-hangzhou-internal.aliyuncs.com";
        let dsl = format!(
            r#"secret test s3 {{ sources = ["aliyun_ecs"] auth = aws_chain() endpoint = "{endpoint}" }}"#
        );
        assert!(WorkspaceSpec::parse(&dsl, File, TrustedHost).is_ok());
        assert!(WorkspaceSpec::parse(&dsl, File, RemoteUntrusted).is_err());
        for invalid in [
            "http://s3.oss-cn-hangzhou.aliyuncs.com",
            "https://oss-cn-hangzhou-internal.aliyuncs.com",
            "https://s3.oss-cn-hangzhou.aliyuncs.com.example.org",
        ] {
            assert!(
                WorkspaceSpec::parse(&dsl.replace(endpoint, invalid), File, TrustedHost).is_err()
            );
        }
    }

    #[test]
    fn workload_sources_are_trusted_configuration_only() {
        let dsl =
            r#"secret test s3 { sources = ["imds"] auth = aws_chain() region = "us-east-1" }"#;
        let spec = WorkspaceSpec::parse(dsl, File, TrustedHost).unwrap();
        let json = serde_json::to_value(&spec).unwrap();
        assert_eq!(
            json["secrets"]["test"]["sources"],
            serde_json::json!(["imds"])
        );
        assert!(WorkspaceSpec::parse(dsl, File, RemoteUntrusted).is_err());
        let copy: WorkspaceSpec = serde_json::from_value(json).unwrap();
        assert!(copy.validate(RemoteUntrusted).is_err());
        assert_eq!(copy.fingerprint(), spec.fingerprint());
        for endpoint in [
            "https://example.invalid",
            "http://169.254.169.254",
            "https://sts.eu-west-1.amazonaws.com",
        ] {
            let configured = dsl.replace(" }", &format!(" sts_endpoint = \"{endpoint}\" }}"));
            assert!(WorkspaceSpec::parse(&configured, File, TrustedHost).is_err());
        }
        for sources in ["[]", r#"["url"]"#, r#"["env","env"]"#] {
            assert!(
                WorkspaceSpec::parse(&dsl.replace(r#"["imds"]"#, sources), File, TrustedHost)
                    .is_err()
            );
        }
    }

    #[test]
    fn missing_named_config_is_optional_only_for_legacy_aws_chain() {
        let host = goose_ir::GlobalContext::isolated()
            .env("AWS_PROFILE", "reader")
            .env("AWS_CONFIG_FILE", "/fixture/missing")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/fixture/credentials")
            .host_file(
                "/fixture/credentials",
                "[reader]\naws_access_key_id=fixture-id\naws_secret_access_key=fixture-secret\n",
            )
            .build();
        let _guard = host.enter();
        let dsl = "secret data s3 { auth = aws_chain() }";
        let legacy = WorkspaceSpec::parse(dsl, File, TrustedHost).unwrap();
        assert_eq!(legacy.secrets["data"].options["key_id"], "fixture-id");
        let explicit = WorkspaceSpec::parse(
            r#"secret data s3 { auth = aws_chain() sources = ["profile"] }"#,
            File,
            TrustedHost,
        )
        .unwrap();
        let secret = explicit.secrets["data"]
            .compile("data", TrustedHost)
            .unwrap();
        assert!(secret.storage_credentials("s3://fixture/object").is_err());
    }
    #[test]
    fn existing_aws_chain_fingerprint_matches_static_workspace() {
        let host = goose_ir::GlobalContext::isolated()
            .env("AWS_ACCESS_KEY_ID", "fixture-id")
            .env("AWS_SECRET_ACCESS_KEY", "fixture-secret")
            .env("AWS_CONFIG_FILE", "/fixture/config")
            .env("AWS_SHARED_CREDENTIALS_FILE", "/fixture/credentials")
            .host_file("/fixture/config", "[default]\nregion = eu-west-1\n")
            .host_file("/fixture/credentials", "[default]\nregion = us-west-2\n")
            .build();
        let _guard = host.enter();
        let spec = WorkspaceSpec::parse("secret data s3 { auth = aws_chain() }", File, TrustedHost)
            .unwrap();
        let canonical = br#"{"secrets":{"data":{"kind":"s3","key_id":"fixture-id","region":"eu-west-1","secret":"fixture-secret"}}}"#;
        assert_eq!(serde_json::to_vec(&spec).unwrap(), canonical);
        assert_eq!(spec.fingerprint(), *blake3::hash(canonical).as_bytes());
    }

    #[test]
    fn workspace_refs_order_roundtrip_and_redaction() {
        let host = goose_ir::GlobalContext::isolated()
            .env("CLIENT", "test-client")
            .host_file("/test/credential", "unit-test-secret\r\n")
            .build();
        let _guard = host.enter();
        let dsl = r#"
        # A mount can precede its credential.
        use lake.analytics
        mount lake iceberg_rest "https://catalog.example.com" { auth = secret.cred }
        secret cred oauth2 { client_id = env("CLIENT") client_secret = file("/test/credential") token_url = "https://idp.example.com/token" audience = "catalog" }
        set custom.enabled = [true, 12, "x"] // list
        "#;
        let spec = WorkspaceSpec::parse(dsl, File, TrustedHost).unwrap();
        assert_eq!(
            spec.secrets["cred"].options["client_secret"],
            "unit-test-secret"
        );
        assert!(!format!("{spec:?}").contains("test-client"));
        assert!(!spec.to_string().contains("unit-test-secret"));
        let json = serde_json::to_value(&spec).unwrap();
        assert_eq!(json["mounts"]["lake"]["auth"]["name"], "cred");
        let copy: WorkspaceSpec = serde_json::from_value(json).unwrap();
        assert_eq!(spec.fingerprint(), copy.fingerprint());
        assert_ne!(
            spec.fingerprint(),
            spec.overlay_dsl("unset custom.enabled", Interactive, TrustedHost)
                .unwrap()
                .fingerprint()
        );
        assert!(WorkspaceSpec::parse(dsl, File, RemoteUntrusted).is_err());
        for dsl in [
            "mount x sample \"tpch\"\nmount x sample \"market\"",
            "unset key",
            "unmount x",
            "set Goose.TENANT_weight=3",
            "mount c iceberg_rest \"https://catalog.example.com\" { auth=secret.missing }",
        ] {
            let error = WorkspaceSpec::parse(dsl, File, TrustedHost).unwrap_err();
            assert!(error.message.contains("line") && error.message.contains("column"));
        }
        let spec = WorkspaceSpec::parse(
            "use x.main; mount x sample \"tpch\"; mount x sample \"market\"",
            Interactive,
            RemoteUntrusted,
        )
        .unwrap();
        assert_eq!(spec.mounts["x"].uri, "market");
        let spec = spec
            .overlay_dsl("unmount x", Interactive, RemoteUntrusted)
            .unwrap();
        assert!(spec.mounts.is_empty() && spec.database.is_none());
    }
    #[test]
    fn json_envelopes_validate_before_use() {
        for value in [
            r#"{"use":"a.b.c"}"#,
            r#"{"settings":{"tenant_id":42}}"#,
            r#"{"mounts":{"Mixed":{"kind":"sample","uri":"tpch"}}}"#,
            r#"{"mounts":{"m":{"kind":"sample","uri":"tpch","sf":[1]}}}"#,
            r#"{"secrets":{"s":{"kind":"wrong"}}}"#,
            r#"{"mounts":{"m":{"kind":"iceberg_rest","uri":"https://example.com","auth":{"mode":"secret","name":"unknown"}}}}"#,
        ] {
            assert!(serde_json::from_str::<WorkspaceSpec>(value).is_err());
        }
    }
    #[test]
    fn remote_workspace_confines_host_capabilities_and_preserves_auth_mode() {
        for dsl in [
            "mount work goose \"./test.goose\"",
            "mount dir directory \"/tmp\"",
            "secret k s3 {auth=aws_chain()}",
            "secret k bearer {token_file=\"/token\"}",
            "secret k s3 {credential_path=\"/cred\"}",
            "secret k bearer {token=file(\"/token\")}",
            "mount lake iceberg_rest \"http://127.0.0.1\"",
            "secret s s3 {endpoint=\"http://169.254.169.254\"}",
            "secret s s3 {}; mount lake iceberg_rest \"https://catalog.example.com\" {auth=secret.s}",
        ] {
            assert!(
                WorkspaceSpec::parse(dsl, File, RemoteUntrusted).is_err(),
                "{dsl}"
            );
        }
        for mode in ["passthrough", "oidc_sts"] {
            let spec = WorkspaceSpec::parse(
                &format!(
                    "mount lake iceberg_rest \"https://catalog.example.com\" {{auth=auth.{mode}}}"
                ),
                File,
                RemoteUntrusted,
            )
            .unwrap();
            assert_eq!(
                serde_json::to_value(&spec).unwrap()["mounts"]["lake"]["auth"]["mode"],
                mode
            );
            let mount = spec.mounts["lake"]
                .compile("lake", RemoteUntrusted, &LocationPolicy::default())
                .unwrap();
            assert!(mount.check_auth().is_err());
        }
    }
    #[test]
    fn workspace_limits_share_a_bucket_and_reject_zero() {
        let spec: WorkspaceSpec = serde_json::from_value(serde_json::json!({
            "settings":{"max_inflight_reads":64},
            "mounts":{
                "a":{"kind":"directory","uri":"s3://events/one","max_inflight_reads":24},
                "b":{"kind":"directory","uri":"s3://events/two","max_inflight_reads":12}
            }
        }))
        .unwrap();
        let limits = spec.read_limits().unwrap();
        assert_eq!(limits.max_inflight.unwrap().get(), 64);
        assert_eq!(limits.stores["s3://events"].get(), 12);
        assert!(
            serde_json::from_value::<WorkspaceSpec>(serde_json::json!({
                "settings":{"max_inflight_reads":0}
            }))
            .is_err()
        );
    }
}
