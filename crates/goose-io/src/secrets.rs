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

//! Scoped authentication definitions. Lookup alone never accesses ambient credentials.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use crate::aws_credentials::aws_credentials_from_file;
use crate::aws_credentials::chain::Chain;
use crate::aws_credentials::chain::Contexts;
use crate::aws_credentials::chain::Resolver;
use crate::aws_credentials::chain::Role;
use crate::aws_credentials::chain::Source;
use crate::aws_credentials::resolve_aws_credentials;
use crate::aws_credentials::resolve_aws_environment;
use crate::aws_credentials::AwsCredentials;
use crate::credentials::canonicalize_location_for_prefix;
use crate::credentials::StorageCredentials;
use crate::iceberg::rest_client::OAuthClientCredentials;
use crate::iceberg::rest_client::RestCatalogAuth;
use crate::HttpUrlPolicy;
use crate::IoError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretType {
    S3,
    Aws,
    Gcs,
    Azure,
    R2,
    Bearer,
    OAuth2,
    Iceberg,
}

impl SecretType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Aws => "aws",
            Self::Gcs => "gcs",
            Self::Azure => "azure",
            Self::R2 => "r2",
            Self::Bearer => "bearer",
            Self::OAuth2 => "oauth2",
            Self::Iceberg => "iceberg",
        }
    }

    fn parse(value: &str) -> exn::Result<Self, IoError> {
        Ok(match value.to_ascii_lowercase().as_str() {
            "s3" => Self::S3,
            "aws" => Self::Aws,
            "gcs" => Self::Gcs,
            "azure" => Self::Azure,
            "r2" => Self::R2,
            "bearer" => Self::Bearer,
            "oauth2" => Self::OAuth2,
            "iceberg" => Self::Iceberg,
            _ => exn::bail!(IoError::invalid_sql("Unknown secret TYPE")),
        })
    }

    fn matches_object_uri(self, uri: &str) -> bool {
        let scheme = uri
            .split_once("://")
            .map(|(scheme, _)| scheme.to_ascii_lowercase());
        match self {
            Self::S3 | Self::Aws | Self::R2 => {
                matches!(scheme.as_deref(), Some("s3" | "s3a" | "s3n"))
            }
            Self::Gcs => matches!(scheme.as_deref(), Some("gs" | "gcs")),
            Self::Azure => matches!(scheme.as_deref(), Some("az" | "azblob" | "abfs" | "abfss")),
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretProvider {
    Config,
    Env,
    File,
    CredentialChain,
}

impl SecretProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::Env => "env",
            Self::File => "file",
            Self::CredentialChain => "credential_chain",
        }
    }

    fn parse(value: &str) -> exn::Result<Self, IoError> {
        Ok(match value.to_ascii_lowercase().as_str() {
            "config" => Self::Config,
            "env" => Self::Env,
            "file" => Self::File,
            "credential_chain" => Self::CredentialChain,
            _ => exn::bail!(IoError::invalid_sql("Unknown secret PROVIDER")),
        })
    }
}

/// Secret definitions have no serialization and expose only redacted diagnostics.
#[derive(Clone)]
pub struct SecretSpec {
    name: String,
    kind: SecretType,
    provider: SecretProvider,
    scope: Option<String>,
    options: BTreeMap<String, String>,
    http_policy: HttpUrlPolicy,
    workload: Option<(Chain, Arc<OnceLock<Arc<Resolver>>>)>,
}

impl fmt::Debug for SecretSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretSpec")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("provider", &self.provider)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for SecretSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Fields suitable for listing in a session.
pub struct SecretMetadata<'a> {
    pub name: &'a str,
    pub kind: SecretType,
    pub provider: SecretProvider,
    pub scope: Option<&'a str>,
}

impl SecretSpec {
    pub fn new(
        name: impl Into<String>,
        options: impl IntoIterator<Item = (String, String)>,
    ) -> exn::Result<Self, IoError> {
        let name = name.into();
        if name.is_empty() {
            exn::bail!(IoError::invalid_sql("Secret name cannot be empty"));
        }
        let mut canonical = BTreeMap::new();
        for (key, value) in options {
            let key = match key.to_ascii_lowercase().as_str() {
                "token_url" => "oauth2_server_uri".to_owned(),
                "access_key_id" => "key_id".to_owned(),
                "secret_access_key" => "secret".to_owned(),
                key => key.to_owned(),
            };
            if canonical.insert(key, value).is_some() {
                exn::bail!(IoError::invalid_sql("Duplicate secret option"));
            }
        }
        let mut options = canonical;
        let kind = SecretType::parse(options.remove("type").as_deref().unwrap_or("s3"))?;
        let provider =
            SecretProvider::parse(options.remove("provider").as_deref().unwrap_or("config"))?;
        let scope = options.remove("scope");
        const ALLOWED: &[&str] = &[
            "profile",
            "key_id",
            "secret",
            "session_token",
            "region",
            "endpoint",
            "url_style",
            "token",
            "token_file",
            "client_id",
            "client_secret",
            "oauth2_server_uri",
            "oauth2_scope",
            "audience",
            "credential_path",
            "account_name",
            "sas_token",
        ];
        if let Some(bad) = options.keys().find(|key| !ALLOWED.contains(&key.as_str())) {
            exn::bail!(IoError::invalid_sql(format!(
                "Unsupported secret option '{bad}'"
            )));
        }
        if scope.as_deref().is_some_and(|scope| {
            !crate::is_remote_uri(scope)
                || scope.contains(['?', '#', '@'])
                || canonicalize_location_for_prefix(scope).is_none()
        }) {
            exn::bail!(IoError::invalid_sql("Invalid secret scope"));
        }
        if provider == SecretProvider::CredentialChain
            && !matches!(kind, SecretType::Aws | SecretType::S3 | SecretType::R2)
        {
            exn::bail!(IoError::invalid_sql(
                "Credential chain requires an AWS-compatible secret"
            ));
        }
        if options.get("url_style").is_some_and(|v| {
            !matches!(
                v.to_ascii_lowercase().as_str(),
                "path" | "virtual" | "virtual_hosted"
            )
        }) {
            exn::bail!(IoError::invalid_sql("Unsupported secret URL_STYLE"));
        }
        let spec = Self {
            name,
            kind,
            provider,
            scope,
            options,
            http_policy: HttpUrlPolicy::default(),
            workload: None,
        };
        spec.validate_endpoints()?;
        Ok(spec)
    }

    pub(crate) fn aws_workload(
        name: &str,
        kind: &str,
        values: &BTreeMap<String, serde_json::Value>,
    ) -> exn::Result<Self, IoError> {
        if !matches!(kind, "s3" | "aws") {
            exn::bail!(IoError::invalid_sql(
                "AWS workload sources require an AWS S3 secret"
            ));
        }
        let mut values = values.clone();
        values.remove("auth");
        let raw = values
            .remove("sources")
            .ok_or_else(|| IoError::invalid_sql("Missing AWS sources"))?;
        let mut sources = Vec::new();
        for item in raw
            .as_array()
            .ok_or_else(|| IoError::invalid_sql("AWS sources must be a list"))?
        {
            let source = item
                .as_str()
                .and_then(Source::parse)
                .ok_or_else(|| IoError::invalid_sql("Unknown AWS credential source"))?;
            if sources.contains(&source) {
                exn::bail!(IoError::invalid_sql("Repeated AWS credential source"));
            }
            sources.push(source);
        }
        if sources.is_empty() {
            exn::bail!(IoError::invalid_sql("AWS sources list is empty"));
        }
        let mut opts = BTreeMap::new();
        for (key, value) in values {
            if !matches!(
                key.as_str(),
                "scope"
                    | "region"
                    | "profile"
                    | "url_style"
                    | "role_arn"
                    | "external_id"
                    | "role_session_name"
                    | "sts_endpoint"
                    | "refresh_before"
                    | "duration"
            ) {
                exn::bail!(IoError::invalid_sql(
                    "Unsupported property on an AWS workload secret"
                ));
            }
            opts.insert(
                key,
                value
                    .as_str()
                    .ok_or_else(|| IoError::invalid_sql("AWS property requires a string"))?
                    .to_owned(),
            );
        }
        let seconds = |s: &str| -> exn::Result<u32, IoError> {
            let (n, scale) = if let Some(n) = s.strip_suffix('h') {
                (n, 3600)
            } else if let Some(n) = s.strip_suffix('m') {
                (n, 60)
            } else if let Some(n) = s.strip_suffix('s') {
                (n, 1)
            } else {
                exn::bail!(IoError::invalid_sql("Expected AWS duration in h, m, or s"));
            };
            n.parse::<u32>()
                .ok()
                .and_then(|v| v.checked_mul(scale))
                .filter(|v| *v > 0)
                .ok_or_else(|| IoError::invalid_sql("Invalid AWS duration").into())
        };
        let before = opts
            .remove("refresh_before")
            .map(|s| seconds(&s))
            .transpose()?
            .unwrap_or(300);
        let role = if let Some(arn) = opts.remove("role_arn") {
            Some(Role {
                arn,
                external_id: opts.remove("external_id"),
                session_name: opts.remove("role_session_name"),
                duration: opts.remove("duration").map(|v| seconds(&v)).transpose()?,
            })
        } else {
            None
        };
        let endpoint = opts.remove("sts_endpoint");
        let region = opts
            .get("region")
            .map(String::as_str)
            .unwrap_or("us-east-1");
        if region.is_empty()
            || region.len() > 64
            || !region
                .bytes()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-')
        {
            exn::bail!(IoError::invalid_sql("Invalid AWS workload region"));
        }
        let suffix = if region.starts_with("cn-") {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        let regional_sts = match endpoint
            .as_deref()
            .map(|s| s.strip_suffix('/').unwrap_or(s))
        {
            None => true,
            Some(url) if url == format!("https://sts.{region}.{suffix}") => true,
            Some(url)
                if url == format!("https://sts.{suffix}") && !region.starts_with("us-gov-") =>
            {
                false
            }
            _ => exn::bail!(IoError::invalid_sql(
                "Expected an AWS STS endpoint for the workload region"
            )),
        };
        let chain = Chain {
            regional_sts,
            sources,
            region: region.to_owned(),
            profile: opts.remove("profile"),
            role,
            refresh_before_ms: i64::from(before) * 1000,
        };
        opts.insert("type".into(), kind.into());
        opts.insert("provider".into(), "credential_chain".into());
        let mut spec = Self::new(name, opts)?;
        spec.workload = Some((chain, Arc::new(OnceLock::new())));
        Ok(spec)
    }

    /// Rejects local or ambient authentication when the definition comes from confined SQL.
    pub fn confined(mut self) -> exn::Result<Self, IoError> {
        if self.provider != SecretProvider::Config
            || self.options.contains_key("token_file")
            || self.options.contains_key("credential_path")
        {
            exn::bail!(IoError::access_denied(
                "This session cannot use local or ambient secrets"
            ));
        }
        self.http_policy = HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
        self.validate_endpoints()?;
        Ok(self)
    }

    pub(crate) fn kind(&self) -> SecretType {
        self.kind
    }

    pub fn is_confined(&self) -> bool {
        self.http_policy == HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    }

    fn validate_endpoints(&self) -> exn::Result<(), IoError> {
        for key in ["endpoint", "oauth2_server_uri"] {
            if let Some(value) = self.option(key) {
                let url = self.http_policy.validate_http_url(value).map_err(|err| {
                    let failure = IoError::new(
                        err.code,
                        format!("Invalid secret '{key}' URL: {}", err.message),
                    );
                    err.raise(failure)
                })?;
                if !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                    || url.query().is_some()
                {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Invalid secret '{key}' URL: userinfo, query, and fragment are unsupported"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn metadata(&self) -> SecretMetadata<'_> {
        SecretMetadata {
            name: &self.name,
            kind: self.kind,
            provider: self.provider,
            scope: self.scope.as_deref(),
        }
    }

    fn option(&self, key: &str) -> Option<&str> {
        self.options
            .get(key)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
    }

    fn option_or_env(&self, option: &str, variable: &str) -> Option<String> {
        self.option(option).map(str::to_owned).or_else(|| {
            if !matches!(
                self.provider,
                SecretProvider::Env | SecretProvider::CredentialChain
            ) {
                return None;
            }
            goose_ir::GlobalContext::current()
                .env_var(variable)
                .filter(|s| !s.is_empty())
        })
    }

    fn check_scope(&self, location: &str) -> exn::Result<(), IoError> {
        if self
            .scope
            .as_ref()
            .is_some_and(|scope| scope_match(scope, location).is_none())
        {
            exn::bail!(IoError::auth_required(
                "Location is outside the secret scope"
            ));
        }
        Ok(())
    }

    fn optional_aws_identity(&self) -> exn::Result<Option<AwsCredentials>, IoError> {
        let profile = self.option("profile");
        let credentials = match self.provider {
            SecretProvider::CredentialChain => resolve_aws_credentials(profile)?,
            SecretProvider::Env => resolve_aws_environment()?,
            SecretProvider::File => {
                let path = self.option("credential_path").ok_or_else(|| {
                    IoError::invalid_sql("AWS file secrets require CREDENTIAL_PATH")
                })?;
                aws_credentials_from_file(Path::new(path), profile)?
            }
            SecretProvider::Config => match (self.option("key_id"), self.option("secret")) {
                (Some(id), Some(secret)) => AwsCredentials {
                    access_key_id: id.into(),
                    secret_access_key: secret.into(),
                    session_token: self.option("session_token").map(str::to_owned),
                    region: None,
                },
                (None, None) if self.option("session_token").is_none() => return Ok(None),
                _ => exn::bail!(IoError::auth_required("Incomplete AWS secret")),
            },
        };
        Ok(Some(AwsCredentials {
            region: self
                .option("region")
                .map(str::to_owned)
                .or(credentials.region),
            ..credentials
        }))
    }

    pub fn rest_auth(&self, location: &str) -> exn::Result<RestCatalogAuth, IoError> {
        self.check_scope(location)?;
        if self.kind == SecretType::OAuth2
            || (self.kind == SecretType::Iceberg
                && self
                    .option_or_env("client_id", "GOOSE_OAUTH2_CLIENT_ID")
                    .is_some())
        {
            let id = self
                .option_or_env("client_id", "GOOSE_OAUTH2_CLIENT_ID")
                .ok_or_else(|| IoError::auth_required("Missing catalog OAuth2 client ID"))?;
            let secret = self
                .option_or_env("client_secret", "GOOSE_OAUTH2_CLIENT_SECRET")
                .ok_or_else(|| IoError::auth_required("Missing catalog OAuth2 client secret"))?;
            return Ok(RestCatalogAuth::OAuth2(OAuthClientCredentials {
                client_id: id,
                client_secret: secret,
                audience: self.option("audience").map(str::to_owned),
                scope: self.option("oauth2_scope").map(str::to_owned),
                token_endpoint: self.option("oauth2_server_uri").map(str::to_owned),
            }));
        }
        if matches!(self.kind, SecretType::Bearer | SecretType::Iceberg) {
            if let Some(path) = self
                .option("token_file")
                .or_else(|| self.option("credential_path"))
            {
                return Ok(RestCatalogAuth::BearerFile(path.into()));
            }
            if let Some(token) = self.option_or_env("token", "GOOSE_CATALOG_TOKEN") {
                return Ok(RestCatalogAuth::Bearer(token));
            }
            if self.kind == SecretType::Iceberg && self.provider == SecretProvider::Config {
                return Ok(RestCatalogAuth::None);
            }
        }
        exn::bail!(IoError::auth_required(
            "Secret does not configure catalog authentication"
        ))
    }

    pub fn storage_credentials(&self, location: &str) -> exn::Result<StorageCredentials, IoError> {
        self.check_scope(location)?;
        if !self.kind.matches_object_uri(location) {
            exn::bail!(IoError::auth_required(
                "Secret type does not match object storage"
            ));
        }
        let mut resolver = None;
        let mut props = HashMap::new();
        let mut put = |key: &str, value: Option<String>| {
            if let Some(value) = value {
                props.insert(key.to_owned(), value);
            }
        };
        match self.kind {
            SecretType::S3 | SecretType::Aws | SecretType::R2 => {
                let region = self.option("region").map(str::to_owned);
                if let Some((chain, cell)) = &self.workload {
                    if cell.get().is_none() {
                        let host = goose_ir::GlobalContext::current();
                        let contexts = Contexts::new(&host, &chain.sources).map_err(|_| {
                            IoError::auth_required("Cannot initialize AWS workload")
                        })?;
                        let _ = cell.set(Arc::new(Resolver::new(chain.clone(), contexts, host)));
                    }
                    resolver = cell.get().cloned();
                    put("s3.region", Some(chain.region.clone()));
                } else if let Some(credentials) = self.optional_aws_identity()? {
                    put("s3.access-key-id", Some(credentials.access_key_id));
                    put("s3.secret-access-key", Some(credentials.secret_access_key));
                    put("s3.session-token", credentials.session_token);
                    put("s3.region", credentials.region.or(region));
                } else {
                    put("s3.region", region);
                }
                put(
                    "s3.endpoint",
                    if resolver.is_some() {
                        None
                    } else {
                        self.option_or_env("endpoint", "AWS_ENDPOINT_URL")
                    },
                );
                put(
                    "s3.path-style-access",
                    self.option("url_style")
                        .map(|v| v.eq_ignore_ascii_case("path").to_string()),
                );
            }
            SecretType::Azure => {
                put(
                    "azure.account-name",
                    self.option_or_env("account_name", "AZURE_STORAGE_ACCOUNT_NAME")
                        .or_else(|| self.option("key_id").map(str::to_owned)),
                );
                put(
                    "azure.account-key",
                    self.option_or_env("secret", "AZURE_STORAGE_ACCOUNT_KEY"),
                );
                put(
                    "azure.sas-token",
                    self.option_or_env("sas_token", "AZURE_STORAGE_SAS_TOKEN")
                        .or_else(|| self.option("token").map(str::to_owned)),
                );
                put(
                    "azure.endpoint",
                    self.option_or_env("endpoint", "AZURE_STORAGE_ENDPOINT"),
                );
            }
            SecretType::Gcs => {
                if let Some(token) = self.option_or_env("token", "GOOGLE_OAUTH_ACCESS_TOKEN") {
                    put("gcs.oauth2.token", Some(token));
                } else if let Some(path) =
                    self.option_or_env("credential_path", "GOOGLE_APPLICATION_CREDENTIALS")
                {
                    put(
                        "gcs.credential",
                        Some(base64(&read_credential_file(Path::new(&path))?)),
                    );
                }
                put(
                    "gcs.service.host",
                    self.option("endpoint").map(str::to_owned),
                );
            }
            _ => unreachable!("checked secret storage type"),
        }
        let root;
        let prefix = if let Some(scope) = self.scope.as_deref() {
            scope
        } else {
            root = canonicalize_location_for_prefix(location)
                .ok_or_else(|| IoError::invalid_sql("Invalid object storage location"))?;
            let (_, path) = root
                .split_once("://")
                .ok_or_else(|| IoError::invalid_sql("Invalid object storage location"))?;
            let authority = path
                .split('/')
                .next()
                .filter(|part| !part.is_empty())
                .ok_or_else(|| {
                    IoError::invalid_sql("Missing object storage bucket or container")
                })?;
            &root[..root.len() - path.len() + authority.len()]
        };
        let credentials = StorageCredentials::from_properties(prefix, props)?
            .with_endpoint_policy(self.http_policy);
        match resolver {
            Some(provider) => credentials.with_aws_workload(provider),
            None => Ok(credentials),
        }
    }
}

fn scope_match(scope: &str, location: &str) -> Option<usize> {
    let scope = canonicalize_location_for_prefix(scope)?;
    let location = canonicalize_location_for_prefix(location)?;
    (scope == location
        || location
            .strip_prefix(&scope)
            .is_some_and(|rest| rest.starts_with('/')))
    .then_some(scope.len())
}

/// Session-owned definitions. The registry stores no materialized environment or file values.
#[derive(Clone, Default)]
pub struct SecretRegistry(BTreeMap<String, SecretSpec>);

impl fmt::Debug for SecretRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRegistry")
            .field("count", &self.0.len())
            .finish()
    }
}

impl SecretRegistry {
    pub fn get(&self, name: &str) -> Option<&SecretSpec> {
        self.0.get(name)
    }

    pub fn insert(&mut self, spec: SecretSpec) -> Option<SecretSpec> {
        self.0.insert(spec.name.clone(), spec)
    }

    pub fn remove(&mut self, name: &str) -> Option<SecretSpec> {
        self.0.remove(name)
    }

    pub fn metadata(&self) -> impl Iterator<Item = SecretMetadata<'_>> {
        self.0.values().map(SecretSpec::metadata)
    }

    pub fn scoped(&self, location: &str) -> Option<&SecretSpec> {
        self.for_object_location(location, false)
    }

    pub fn for_object_location(&self, location: &str, restricted: bool) -> Option<&SecretSpec> {
        canonicalize_location_for_prefix(location)?;
        self.matching(location, |secret| {
            secret.kind.matches_object_uri(location)
                && (!restricted || secret.is_confined() || secret.scope.is_some())
        })
    }

    pub(crate) fn matching(
        &self,
        location: &str,
        eligible: impl Fn(&SecretSpec) -> bool,
    ) -> Option<&SecretSpec> {
        self.0
            .values()
            .filter(|secret| eligible(secret))
            .filter_map(|secret| {
                let score = match secret.scope.as_deref() {
                    Some(scope) => scope_match(scope, location)?,
                    None => 0,
                };
                Some((score, secret))
            })
            .max_by_key(|(score, _)| *score)
            .map(|(_, secret)| secret)
    }

    pub fn storage_credentials(&self, location: &str) -> exn::Result<StorageCredentials, IoError> {
        self.scoped(location)
            .map(|secret| secret.storage_credentials(location))
            .transpose()
            .map(Option::unwrap_or_default)
    }
}

fn read_credential_file(path: &Path) -> exn::Result<Vec<u8>, IoError> {
    const LIMIT: usize = 1 << 20;
    let file = std::fs::File::open(path)
        .map_err(|_| IoError::auth_required("Cannot open credential file"))?;
    let mut bytes = Vec::new();
    file.take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| IoError::auth_required("Cannot read credential file"))?;
    if bytes.is_empty() || bytes.len() > LIMIT {
        exn::bail!(IoError::auth_required("Invalid credential file size"));
    }
    Ok(bytes)
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let a = chunk[0];
        let b = chunk.get(1).copied().unwrap_or(0);
        let c = chunk.get(2).copied().unwrap_or(0);
        encoded.push(ALPHABET[(a >> 2) as usize] as char);
        encoded.push(ALPHABET[(((a & 3) << 4) | (b >> 4)) as usize] as char);
        encoded.push(if chunk.len() >= 2 {
            ALPHABET[(((b & 15) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        encoded.push(if chunk.len() == 3 {
            ALPHABET[(c & 63) as usize] as char
        } else {
            '='
        });
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries<const N: usize>(opts: [(&str, &str); N]) -> [(String, String); N] {
        opts.map(|(k, v)| (k.to_owned(), v.to_owned()))
    }

    #[test]
    fn invalid_secret_options_name_the_field_without_echoing_its_value() {
        let failure = SecretSpec::new(
            "fixture",
            entries([
                ("ZZ_UNKNOWN", "sample-value"),
                ("AA_UNKNOWN", "sample-value"),
            ]),
        )
        .unwrap_err();
        assert_eq!(failure.code, goose_ir::ErrorCode::InvalidSql);
        assert_eq!(failure.message, "Unsupported secret option 'aa_unknown'");

        let failure = SecretSpec::new(
            "fixture",
            entries([
                ("TYPE", "oauth2"),
                (
                    "OAUTH2_SERVER_URI",
                    "https://host.example/token?view=sample-value",
                ),
            ]),
        )
        .unwrap_err();
        assert_eq!(failure.code, goose_ir::ErrorCode::InvalidSql);
        assert!(failure
            .message
            .contains("Invalid secret 'oauth2_server_uri' URL"));
        assert!(!failure.message.contains("sample-value"));

        let failure = SecretSpec::new(
            "fixture",
            entries([("KEY_ID", "x"), ("ACCESS_KEY_ID", "y")]),
        )
        .unwrap_err();
        assert_eq!(failure.message, "Duplicate secret option");
    }

    #[test]
    fn scoped_registry_picks_longest_component_prefix_and_redacts_providers() {
        let mut registry = SecretRegistry::default();
        for (name, scope) in [
            ("broad", "s3://archive"),
            ("narrow", "s3a://archive/records"),
        ] {
            registry.insert(
                SecretSpec::new(
                    name,
                    entries([
                        ("SCOPE", scope),
                        ("KEY_ID", "sample-id"),
                        ("SECRET", "sample-value"),
                    ]),
                )
                .unwrap(),
            );
        }
        let selected = registry
            .scoped("s3://archive/records/2026.parquet")
            .unwrap();
        assert_eq!(selected.metadata().name, "narrow");
        assert_eq!(
            registry
                .scoped("s3://archive/recordsother/1")
                .unwrap()
                .metadata()
                .name,
            "broad"
        );
        assert!(registry.scoped("s3://archive/%2e%2e/other").is_none());
        assert!(registry.scoped("s3://archive-other/records/1").is_none());
        assert!(registry
            .storage_credentials("s3://somewhere-else/1")
            .unwrap()
            .is_empty());
        assert!(!format!("{selected:?} {selected} {registry:?}").contains("sample-value"));
    }

    #[test]
    fn unscoped_secret_grants_sibling_data_without_exposing_operator_credentials() {
        let mut registry = SecretRegistry::default();
        for (name, scope) in [("root", None), ("limited", Some("s3://archive/special"))] {
            let mut options =
                entries([("key_id", "sample-id"), ("secret", "sample-value")]).to_vec();
            options.extend(scope.map(|value| ("scope".into(), value.into())));
            registry.insert(SecretSpec::new(name, options).unwrap());
        }
        assert_eq!(
            registry.scoped("s3://archive/special/file").unwrap().name,
            "limited"
        );
        assert_eq!(
            registry
                .for_object_location("s3://archive/special/file", true)
                .unwrap()
                .name,
            "limited"
        );
        let location = "s3://archive/metadata/v1.json";
        assert_eq!(registry.scoped(location).unwrap().name, "root");
        assert!(registry.for_object_location(location, true).is_none());
        let grants = registry.storage_credentials(location).unwrap();
        assert!(grants
            .for_location_now("s3://archive/data/0.parquet")
            .is_some());
        assert!(grants
            .for_location_now("s3://other/data/0.parquet")
            .is_none());
    }

    #[test]
    fn accepts_aws_key_aliases_and_rejects_duplicate_canonical_options() {
        let aliases = SecretSpec::new(
            "aws",
            entries([
                ("ACCESS_KEY_ID", "sample-id"),
                ("secret_access_key", "sample-secret"),
            ]),
        )
        .unwrap();
        let identity = aliases.optional_aws_identity().unwrap().unwrap();
        assert!(
            identity.access_key_id == "sample-id" && identity.secret_access_key == "sample-secret"
        );
        for (canonical, alias) in [("key_id", "access_key_id"), ("secret", "secret_access_key")] {
            let err =
                SecretSpec::new("dup", entries([(canonical, "one"), (alias, "two")])).unwrap_err();
            assert_eq!(err.message, "Duplicate secret option");
        }
    }

    #[test]
    fn restricted_secrets_reject_ambient_and_file_sources_and_block_local_endpoints() {
        for (key, value) in [
            ("provider", "credential_chain"),
            ("provider", "env"),
            ("provider", "file"),
            ("credential_path", "/operator/identity"),
            ("token_file", "/operator/token"),
            ("endpoint", "http://127.0.0.1:9000"),
        ] {
            let error = SecretSpec::new("bad", entries([(key, value)]))
                .unwrap()
                .confined()
                .unwrap_err();
            assert_eq!(error.code, goose_ir::ErrorCode::AccessDenied);
        }
        let secret = SecretSpec::new(
            "scoped",
            entries([
                ("scope", "s3://archive"),
                ("endpoint", "https://objects.invalid"),
                ("key_id", "sample-id"),
                ("secret", "sample-value"),
            ]),
        )
        .unwrap()
        .confined()
        .unwrap();
        let grants = secret.storage_credentials("s3://archive/path").unwrap();
        let grants = StorageCredentials::from_wire_entries(grants.to_wire_entries()).unwrap();
        let grant = grants.for_location_now("s3://archive/object").unwrap();
        assert_eq!(
            grant.endpoint_policy(),
            HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
        );
    }
}
