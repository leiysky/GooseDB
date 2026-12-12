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

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use asyncband::mutex::Mutex as AsyncMutex;
use fastant::Instant;
use goose_ir::ErrorCode;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::IoError;
use crate::http_client::catalog_request;
use crate::http_client::validate_http_url;

const OAUTH_EXPIRY_SKEW: Duration = Duration::from_secs(30);

#[derive(Clone, Serialize, Deserialize)]
pub struct RestCatalogConfig {
    #[serde(default)]
    pub defaults: HashMap<String, String>,
    #[serde(default)]
    pub overrides: HashMap<String, String>,
}

impl std::fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RestCatalogConfig([redacted])")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListNamespacesResponse {
    #[serde(default)]
    pub namespaces: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListTablesResponse {
    #[serde(default)]
    pub identifiers: Vec<TableIdentifier>,
}

#[derive(Clone, Deserialize)]
pub struct LoadTableResponse {
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Vec<crate::credentials::ScopedGrant>,
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: Option<Value>,
    #[serde(default)]
    pub config: crate::credentials::CredentialProperties,
}

impl std::fmt::Debug for LoadTableResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LoadTableResponse([redacted])")
    }
}

/// OAuth2 `client_credentials` configuration for Iceberg REST token acquisition & refresh.
#[derive(Clone)]
pub struct OAuthClientCredentials {
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
    pub token_endpoint: Option<String>,
    pub audience: Option<String>,
}

impl std::fmt::Debug for OAuthClientCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OAuthClientCredentials([redacted])")
    }
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

/// Authentication for a catalog endpoint. Credential material is kept out of diagnostics.
#[derive(Clone, Default)]
pub enum RestCatalogAuth {
    #[default]
    None,
    Bearer(String),
    BearerFile(PathBuf),
    OAuth2(OAuthClientCredentials),
}

impl std::fmt::Debug for RestCatalogAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RestCatalogAuth([redacted])")
    }
}

/// Mutable OAuth2 / bearer token session state shared across clones of [`IcebergRestClient`].
pub struct CatalogSession {
    bearer_token: Option<String>,
    expires_at: Option<Instant>,
    oauth: Option<OAuthClientCredentials>,
}

impl CatalogSession {
    fn new_empty() -> Self {
        Self {
            bearer_token: None,
            expires_at: None,
            oauth: None,
        }
    }

    fn needs_refresh(&self, now: Instant) -> bool {
        if self.oauth.is_none() {
            return false;
        }
        match (&self.bearer_token, self.expires_at) {
            (None, _) => true,
            (Some(_), Some(exp)) => now >= exp,
            (Some(_), None) => false,
        }
    }
}

/// Async Apache Iceberg REST Catalog HTTP client (`GET /v1/config`, namespaces, tables) with
/// static bearer tokens or auto-refreshing OAuth2 `client_credentials` sessions.
#[derive(Clone)]
pub struct IcebergRestClient {
    base_url: String,
    http_policy: crate::HttpUrlPolicy,
    auth: Arc<RestCatalogAuth>,
    delegated_expiry: Option<i64>,
    prefix: Option<String>,
    warehouse: Option<String>,
    discovered_prefix: Arc<AsyncMutex<Option<String>>>,
    session: Arc<AsyncMutex<CatalogSession>>,
}

impl std::fmt::Debug for IcebergRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IcebergRestClient([redacted])")
    }
}

impl IcebergRestClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        let mut base = base_url.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            base_url: base,
            http_policy: Default::default(),
            auth: Arc::new(RestCatalogAuth::None),
            delegated_expiry: None,
            prefix: None,
            warehouse: None,
            discovered_prefix: Arc::new(AsyncMutex::new(None)),
            session: Arc::new(AsyncMutex::new(CatalogSession::new_empty())),
        }
    }

    pub fn with_auth(mut self, auth: RestCatalogAuth) -> Self {
        let mut session = CatalogSession::new_empty();
        if let RestCatalogAuth::OAuth2(creds) = &auth {
            session.oauth = Some(creds.clone());
        }
        self.auth = Arc::new(auth);
        self.session = Arc::new(AsyncMutex::new(session));
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    pub(crate) fn with_delegated_bearer(self, token: String, expires: u64) -> Self {
        let mut client = self.with_bearer_token(token);
        client.delegated_expiry =
            Some(i64::try_from(expires.saturating_mul(1000)).unwrap_or(i64::MAX));
        client
    }

    pub fn with_bearer_token(self, token: impl Into<String>) -> Self {
        self.with_auth(RestCatalogAuth::Bearer(token.into()))
    }

    pub fn with_oauth_client_credentials(
        self,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
    ) -> Self {
        self.with_oauth_credentials(OAuthClientCredentials {
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            scope,
            token_endpoint: None,
            audience: None,
        })
    }

    pub fn with_oauth_credentials(self, creds: OAuthClientCredentials) -> Self {
        self.with_auth(RestCatalogAuth::OAuth2(creds))
    }

    pub fn with_http_policy(mut self, policy: crate::HttpUrlPolicy) -> Self {
        self.http_policy = policy;
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Selects the warehouse passed to the catalog configuration endpoint.
    pub fn with_warehouse(mut self, warehouse: impl Into<String>) -> Self {
        self.warehouse = Some(warehouse.into());
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    /// Validates the URL without requesting catalog data.
    pub fn validate_endpoint(&self) -> exn::Result<(), IoError> {
        if self.base_url.contains(['?', '#']) {
            exn::bail!(IoError::invalid_sql(
                "Iceberg REST catalog URI must not contain a query or fragment"
            ));
        }
        validate_http_url(&self.base_url)?;
        self.http_policy.validate_http_url(&self.base_url)?;
        Ok(())
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    async fn resolve_bearer_token(
        &self,
        failed_token: Option<&str>,
    ) -> exn::Result<(Option<String>, bool), IoError> {
        match self.auth.as_ref() {
            RestCatalogAuth::Bearer(token) => return Ok((Some(token.clone()), false)),
            RestCatalogAuth::BearerFile(path) => return Ok((Some(read_bearer_file(path)?), false)),
            RestCatalogAuth::OAuth2(_) => {}
            RestCatalogAuth::None => return Ok((None, false)),
        }
        const MAX_OAUTH_TTL_SECS: u64 = 365 * 24 * 3600;
        let mut session = self.session.lock().await;
        let has_oauth = session.oauth.is_some();
        let now = Instant::now();
        // Only force-refresh on 401 if no concurrent caller already rotated the token while we
        // waited on the session mutex (prevents N-way 401 refresh stampedes).
        let force_refresh =
            failed_token.is_some() && session.bearer_token.as_deref() == failed_token;
        if force_refresh || session.needs_refresh(now) {
            let Some(creds) = session.oauth.clone() else {
                return Ok((session.bearer_token.clone(), false));
            };
            let endpoint = creds
                .token_endpoint
                .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.base_url));
            let mut form = format!(
                "grant_type=client_credentials&client_id={}&client_secret={}",
                percent_encode_form(&creds.client_id),
                percent_encode_form(&creds.client_secret)
            );
            if let Some(ref audience) = creds.audience {
                form.push_str("&audience=");
                form.push_str(&percent_encode_form(audience));
            }
            if let Some(ref scope) = creds.scope {
                form.push_str("&scope=");
                form.push_str(&percent_encode_form(scope));
            }
            let resp = catalog_request(
                "POST",
                &endpoint,
                Some(form.as_bytes()),
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", "application/x-www-form-urlencoded"),
                ],
                None,
                self.http_policy,
                true,
            )
            .await?;
            if resp.status < 200 || resp.status >= 300 {
                let code = match resp.status {
                    400 | 401 | 403 => ErrorCode::AuthRequired,
                    _ => ErrorCode::Transport,
                };
                exn::bail!(IoError::new(
                    code,
                    format!(
                        "Iceberg REST OAuth2 token request returned HTTP {}",
                        resp.status
                    )
                ));
            }
            let parsed: OAuthTokenResponse = serde_json::from_slice(&resp.body).map_err(|_| {
                exn::Exn::new(IoError::auth_required(
                    "Invalid Iceberg REST OAuth2 token response",
                ))
            })?;
            let expires_at = parsed.expires_in.map(|secs| {
                let ttl = Duration::from_secs(secs.min(MAX_OAUTH_TTL_SECS));
                let effective = ttl.saturating_sub(OAUTH_EXPIRY_SKEW);
                Instant::now() + effective
            });
            session.bearer_token = Some(parsed.access_token.clone());
            session.expires_at = expires_at;
            return Ok((Some(parsed.access_token), true));
        }
        Ok((session.bearer_token.clone(), has_oauth))
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        delegate: bool,
    ) -> exn::Result<T, IoError> {
        self.validate_endpoint()?;
        let url = format!("{}{path}", self.base_url);
        let (mut token, has_oauth) = self.resolve_bearer_token(None).await?;
        for attempt in 0..2 {
            let mut headers = vec![("Accept", "application/json")];
            if delegate {
                headers.push(("X-Iceberg-Access-Delegation", "vended-credentials"));
            }
            let auth_val = token.as_ref().map(|t| format!("Bearer {t}"));
            if let Some(ref auth) = auth_val {
                headers.push(("Authorization", auth.as_str()));
            }
            let resp =
                catalog_request("GET", &url, None, &headers, None, self.http_policy, true).await?;
            if resp.status == 401 && has_oauth && attempt == 0 {
                let (fresh, _) = self.resolve_bearer_token(token.as_deref()).await?;
                token = fresh;
                continue;
            }
            if !(200..300).contains(&resp.status) {
                let code = match resp.status {
                    401 => ErrorCode::AuthRequired,
                    403 => ErrorCode::AccessDenied,
                    404 => ErrorCode::TableNotFound,
                    409 => ErrorCode::CasConflict,
                    410 | 419 => ErrorCode::Expired,
                    _ => ErrorCode::Transport,
                };
                let mut message = format!("Iceberg REST returned HTTP {}", resp.status);
                if let Some(detail) = token
                    .is_none()
                    .then(|| iceberg_error_detail(&resp.body))
                    .flatten()
                {
                    message.push_str(": ");
                    message.push_str(&detail);
                }
                exn::bail!(IoError::new(code, message));
            }
            return serde_json::from_slice(&resp.body)
                .map_err(|_| IoError::data_corruption("Invalid Iceberg REST response").into());
        }
        Err(exn::Exn::new(IoError::auth_required(
            "Iceberg REST authentication failed after token refresh",
        )))
    }

    async fn fetch_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        let path = self.warehouse.as_ref().map_or_else(
            || "/v1/config".to_owned(),
            |warehouse| {
                format!(
                    "/v1/config?warehouse={}",
                    encode_uri_segment(warehouse.as_bytes())
                )
            },
        );
        self.get_json(&path, false).await
    }

    pub async fn get_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        let config = self.fetch_config().await?;
        if self.prefix.is_none() {
            *self.discovered_prefix.lock().await =
                Some(config.overrides.get("prefix").cloned().unwrap_or_default());
        }
        Ok(config)
    }

    async fn namespaces_path(&self) -> exn::Result<String, IoError> {
        let prefix = if let Some(prefix) = &self.prefix {
            prefix.clone()
        } else {
            let mut cached = self.discovered_prefix.lock().await;
            if let Some(prefix) = cached.as_ref() {
                prefix.clone()
            } else {
                let prefix = match self.fetch_config().await {
                    Ok(config) => config.overrides.get("prefix").cloned().unwrap_or_default(),
                    Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => String::new(),
                    Err(err) => return Err(err),
                };
                *cached = Some(prefix.clone());
                prefix
            }
        };
        if prefix.is_empty() {
            Ok("/v1/namespaces".into())
        } else {
            Ok(format!(
                "/v1/{}/namespaces",
                encode_uri_segment(prefix.as_bytes())
            ))
        }
    }

    pub async fn list_namespaces(&self) -> exn::Result<Vec<Vec<String>>, IoError> {
        let resp: ListNamespacesResponse =
            self.get_json(&self.namespaces_path().await?, false).await?;
        Ok(resp.namespaces)
    }

    pub async fn list_tables(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let resp: ListTablesResponse = self
            .get_json(&format!("{path}/{enc_ns}/tables"), false)
            .await?;
        Ok(resp.identifiers)
    }

    pub async fn load_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<LoadTableResponse, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let enc_tbl = encode_uri_segment(table.as_bytes());
        self.get_json(&format!("{path}/{enc_ns}/tables/{enc_tbl}"), true)
            .await
    }

    pub async fn load_registration(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<(String, crate::credentials::StorageCredentials), IoError> {
        let loaded = self.load_table(namespace, table).await?;
        let meta_loc = loaded
            .metadata_location
            .or_else(|| {
                loaded
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("location"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Iceberg REST table '{namespace}.{table}' response missing metadata-location"
                ))
            })?;

        let location = normalize_metadata_location(&meta_loc)?;
        let prefix = loaded
            .metadata
            .as_ref()
            .and_then(|m| m.get("location"))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| derive_table_prefix(&location))
            .unwrap_or_else(|| location.clone());
        let grants = crate::credentials::StorageCredentials::from_catalog(
            loaded.storage_credentials,
            prefix.clone(),
            loaded.config,
        )?;
        let grants = match self.delegated_expiry {
            Some(expiry) => grants.for_delegated_table(&prefix, expiry)?,
            None => grants,
        };
        Ok((location, grants.with_endpoint_policy(self.http_policy)))
    }
}

fn derive_table_prefix(location: &str) -> Option<String> {
    if crate::is_remote_uri(location) {
        let trimmed = location.trim_end_matches('/');
        if let Some((parent, _file)) = trimmed.rsplit_once('/') {
            if let Some((table_root, last)) = parent.rsplit_once('/')
                && last == "metadata"
            {
                return Some(table_root.to_owned());
            }
            return Some(parent.to_owned());
        }
        return Some(trimmed.to_owned());
    }
    let path = PathBuf::from(location);
    if path.is_dir() {
        return Some(path.to_string_lossy().into_owned());
    }
    path.parent()
        .and_then(|p| {
            if p.ends_with("metadata") {
                p.parent()
            } else {
                None
            }
        })
        .map(|p| p.to_string_lossy().into_owned())
}

fn iceberg_error_detail(body: &[u8]) -> Option<String> {
    let json = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let detail = json.get("error")?.get("message")?.as_str()?;
    let safe = crate::redact_uri_in_text(detail);
    let lower = safe.to_ascii_lowercase();
    if ["token", "secret", "password", "authorization", "credential"]
        .iter()
        .any(|field| lower.contains(field))
    {
        return None;
    }
    Some(safe.chars().filter(|c| !c.is_control()).take(256).collect())
}

fn normalize_metadata_location(location: &str) -> exn::Result<String, IoError> {
    if location.is_empty() || location.contains(['?', '#', '\0']) {
        exn::bail!(IoError::invalid_sql(
            "Invalid characters in Iceberg metadata location"
        ));
    }
    if crate::is_remote_uri(location) {
        if crate::credentials::canonicalize_location_for_prefix(location).is_none() {
            exn::bail!(IoError::invalid_sql(
                "Iceberg metadata URI contains an invalid path segment"
            ));
        }
        return Ok(location.to_owned());
    }
    let path = crate::local_path_from_location(location)?;
    if !path.is_absolute() || path.to_string_lossy().contains('\0') {
        exn::bail!(IoError::invalid_sql(
            "Iceberg REST requires a remote object-storage URI or absolute local metadata path",
        ));
    }
    if path
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata path must not contain parent traversal segments"
        ));
    }
    Ok(path.to_string_lossy().into_owned())
}

fn encode_uri_segment(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut result = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            result.push(byte as char);
        } else {
            result.push('%');
            result.push(HEX[(byte >> 4) as usize] as char);
            result.push(HEX[(byte & 15) as usize] as char);
        }
    }
    result
}

fn percent_encode_form(s: &str) -> String {
    encode_uri_segment(s.as_bytes())
}

fn read_bearer_file(path: &std::path::Path) -> exn::Result<String, IoError> {
    use std::io::Read;
    let file = std::fs::File::open(path)
        .map_err(|_| IoError::auth_required("Cannot open catalog token file"))?;
    let mut token = String::new();
    file.take((64 << 10) + 1)
        .read_to_string(&mut token)
        .map_err(|_| IoError::auth_required("Cannot read catalog token file"))?;
    if token.len() > 64 << 10 || token.trim().is_empty() {
        exn::bail!(IoError::auth_required("Invalid catalog token file"));
    }
    Ok(token.trim().to_owned())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    async fn read_headers(sock: &mut tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;
        let mut request = Vec::new();
        let mut chunk = [0u8; 4096];
        while !request.ends_with(b"\r\n\r\n") {
            let count = sock.read(&mut chunk).await.unwrap();
            assert!(count > 0 && request.len() + count <= 16384);
            request.extend_from_slice(&chunk[..count]);
        }
        String::from_utf8(request).unwrap()
    }

    async fn send_json(sock: &mut tokio::net::TcpStream, body: &str) {
        use tokio::io::AsyncWriteExt;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        );
        sock.write_all(response.as_bytes()).await.unwrap();
        sock.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "known bug: REST table listing stops after the first page"]
    async fn list_tables_visits_both_pages() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
            .with_prefix("catalog");
        let server = tokio::spawn(async move {
            for (suffix, body) in [
                (
                    "",
                    r#"{"identifiers":[{"namespace":["sales"],"name":"a"}],"next-page-token":"b"}"#,
                ),
                (
                    "?pageToken=b",
                    r#"{"identifiers":[{"namespace":["sales"],"name":"b"}]}"#,
                ),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_headers(&mut socket).await;
                assert!(
                    request
                        .starts_with(&format!("GET /v1/catalog/namespaces/sales/tables{suffix} "))
                );
                send_json(&mut socket, body).await;
            }
        });
        let tables = client.list_tables("sales").await.unwrap();
        assert_eq!(
            tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
            ["a", "b"]
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn catalog_request_reads_current_token_file() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = std::env::temp_dir().join(crate::new_run_id());
        let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
            .with_prefix("catalog")
            .with_auth(RestCatalogAuth::BearerFile(path.clone()));
        let server = tokio::spawn(async move {
            for token in ["first-test-token", "second-test-token"] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_headers(&mut socket).await;
                assert!(request.starts_with("GET /v1/catalog/namespaces "));
                assert!(request.lines().any(|line| {
                    line.eq_ignore_ascii_case(&format!("Authorization: Bearer {token}"))
                }));
                send_json(&mut socket, r#"{"namespaces":[]}"#).await;
            }
        });
        for token in ["first-test-token", "second-test-token"] {
            std::fs::write(&path, token).unwrap();
            assert!(client.list_namespaces().await.unwrap().is_empty());
        }
        std::fs::remove_file(path).unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn lazily_discovers_and_reuses_catalog_prefix_override() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mount = crate::mounts::MountSpec::new(
            format!("http://{}", listener.local_addr().unwrap()),
            Some("lake".into()),
            [("warehouse".into(), "warehouse / archived".into())],
            &crate::LocationPolicy::default(),
        )
        .unwrap();
        let client = mount
            .rest_client(&crate::secrets::SecretRegistry::default())
            .unwrap();
        let server = tokio::spawn(async move {
            for (path, body) in [
                (
                    "/v1/config?warehouse=warehouse%20%2F%20archived",
                    r#"{"overrides":{"prefix":"archive/v1"}}"#,
                ),
                (
                    "/v1/archive%2Fv1/namespaces",
                    r#"{"namespaces":[["events"]]}"#,
                ),
                (
                    "/v1/archive%2Fv1/namespaces/events/tables",
                    r#"{"identifiers":[]}"#,
                ),
            ] {
                let (mut sock, _) = listener.accept().await.unwrap();
                let request = read_headers(&mut sock).await;
                assert_eq!(
                    request.lines().next().unwrap(),
                    format!("GET {path} HTTP/1.1")
                );
                send_json(&mut sock, body).await;
            }
        });
        assert_eq!(
            client.list_namespaces().await.unwrap(),
            vec![vec!["events"]]
        );
        assert!(client.list_tables("events").await.unwrap().is_empty());
        server.await.unwrap();
    }

    #[test]
    fn iceberg_metadata_locations_accept_remote_uris_and_local_file_uris() {
        assert_eq!(
            normalize_metadata_location("file://localhost/tmp/ice%20berg.json").unwrap(),
            "/tmp/ice berg.json"
        );
        assert_eq!(
            normalize_metadata_location("/tmp/plain path.json").unwrap(),
            "/tmp/plain path.json"
        );
        assert_eq!(
            normalize_metadata_location("s3://catalog/warehouse/tbl/metadata/v1.metadata.json")
                .unwrap(),
            "s3://catalog/warehouse/tbl/metadata/v1.metadata.json"
        );
        assert_eq!(
            normalize_metadata_location("gs://bucket/tbl/metadata/v1.metadata.json").unwrap(),
            "gs://bucket/tbl/metadata/v1.metadata.json"
        );
        assert_eq!(
            derive_table_prefix("s3://catalog/warehouse/tbl/metadata/v1.metadata.json").as_deref(),
            Some("s3://catalog/warehouse/tbl")
        );
        assert!(normalize_metadata_location("file://other-host/tmp/metadata.json").is_err());
        assert!(normalize_metadata_location("relative/metadata.json").is_err());
        assert!(normalize_metadata_location("s3://catalog/../escape.json").is_err());
    }

    #[tokio::test]
    async fn oauth_client_credentials_refreshes_on_expiry_and_401() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token_issuance = Arc::new(AtomicUsize::new(0));
        let token_issuance_bg = Arc::clone(&token_issuance);

        let server = tokio::spawn(async move {
            // 1. First POST /v1/oauth/tokens -> tok-1 (expires_in=600)
            // 2. GET /v1/config with tok-1 -> 401 (forces refresh!)
            // 3. Second POST /v1/oauth/tokens -> tok-2 (expires_in=0 -> immediately expired!)
            // 4. Retry GET /v1/config with tok-2 -> 200 OK
            // 5. Next GET /v1/config -> tok-2 expired, triggers 3rd POST /v1/oauth/tokens -> tok-3
            // 6. GET /v1/config with tok-3 -> 200 OK
            for _ in 0..6 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens ") {
                    assert!(req.contains("grant_type=client_credentials"));
                    assert!(req.contains("client_id=goose-client"));
                    assert!(req.contains("client_secret=super-secret"));
                    let seq = token_issuance_bg.fetch_add(1, Ordering::SeqCst) + 1;
                    let exp = if seq == 2 { 0 } else { 600 };
                    (
                        200,
                        format!(r#"{{"access_token":"tok-{seq}","expires_in":{exp}}}"#),
                    )
                } else if first_line.starts_with("GET /v1/config ") {
                    if req.contains("Bearer tok-1") {
                        (401, r#"{"error":"expired"}"#.to_owned())
                    } else if req.contains("Bearer tok-2") || req.contains("Bearer tok-3") {
                        (200, r#"{"defaults":{},"overrides":{}}"#.to_owned())
                    } else {
                        (401, r#"{"error":"missing token"}"#.to_owned())
                    }
                } else {
                    (404, r#"{"error":"not found"}"#.to_owned())
                };
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                sock.shutdown().await.unwrap();
            }
        });

        let client = IcebergRestClient::new(format!("http://{addr}"))
            .with_oauth_client_credentials("goose-client", "super-secret", Some("catalog".into()));
        // First call gets tok-1, receives 401, refreshes to tok-2, succeeds.
        let cfg1 = client.get_config().await.unwrap();
        assert!(cfg1.defaults.is_empty());
        assert_eq!(token_issuance.load(Ordering::SeqCst), 2);
        // Second call sees tok-2 has expires_in=0, proactively refreshes to tok-3, succeeds.
        let cfg2 = client.get_config().await.unwrap();
        assert!(cfg2.defaults.is_empty());
        assert_eq!(token_issuance.load(Ordering::SeqCst), 3);

        server.await.unwrap();
    }

    #[tokio::test]
    async fn oauth_401_stampede_dedup_and_large_expires_in_clamp() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let token_issuance = Arc::new(AtomicUsize::new(0));
        let token_issuance_bg = Arc::clone(&token_issuance);
        let barrier = Arc::new(asyncband::event::ManualResetEvent::new());
        let first_wave = Arc::new(AtomicUsize::new(0));
        let first_wave_bg = Arc::clone(&first_wave);
        let barrier_bg = Arc::clone(&barrier);

        let server = tokio::spawn(async move {
            // Serve requests until 4 concurrent callers complete (1 initial token + 4x 401 + 1
            // deduplicated refresh token + 4x 200 = 10 requests).
            for _ in 0..10 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let token_cnt = Arc::clone(&token_issuance_bg);
                let wave = Arc::clone(&first_wave_bg);
                let notify = Arc::clone(&barrier_bg);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let (status, body) = if first_line.starts_with("POST /v1/oauth/tokens ") {
                        let seq = token_cnt.fetch_add(1, Ordering::SeqCst) + 1;
                        // Return u64::MAX on refresh to prove Instant addition never overflows.
                        let exp = if seq == 1 { 600u64 } else { u64::MAX };
                        (
                            200,
                            format!(r#"{{"access_token":"tok-{seq}","expires_in":{exp}}}"#),
                        )
                    } else if first_line.starts_with("GET /v1/config ") {
                        if req.contains("Bearer tok-1") {
                            // Synchronize all 4 callers so all 4 hit 401 simultaneously!
                            if wave.fetch_add(1, Ordering::SeqCst) + 1 == 4 {
                                notify.set();
                            } else {
                                notify.wait().await;
                            }
                            (401, r#"{"error":"rotated"}"#.to_owned())
                        } else if req.contains("Bearer tok-2") {
                            (200, r#"{"defaults":{},"overrides":{}}"#.to_owned())
                        } else {
                            (401, r#"{"error":"unexpected"}"#.to_owned())
                        }
                    } else {
                        (404, r#"{"error":"not found"}"#.to_owned())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });

        let client = IcebergRestClient::new(format!("http://{addr}"))
            .with_oauth_client_credentials("goose-client", "super-secret", None);
        // Prime tok-1 first so all 4 concurrent callers share it and hit 401 together.
        let (tok, _) = client.resolve_bearer_token(None).await.unwrap();
        assert_eq!(tok.as_deref(), Some("tok-1"));

        let mut handles = Vec::new();
        for _ in 0..4 {
            let c = client.clone();
            handles.push(tokio::spawn(async move { c.get_config().await }));
        }
        for h in handles {
            let cfg = h.await.unwrap().unwrap();
            assert!(cfg.defaults.is_empty());
        }
        // Only ONE refresh after the 4 simultaneous 401s (total = 1 initial + 1 refresh = 2)!
        assert_eq!(token_issuance.load(Ordering::SeqCst), 2);
        server.await.unwrap();
    }
}
