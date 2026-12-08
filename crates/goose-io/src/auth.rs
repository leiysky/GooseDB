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

//! Authentication against operator-configured credentials and OIDC signing keys.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use asyncband::mutex::Mutex;
use aws_lc_rs::digest;
use aws_lc_rs::hmac;
use aws_lc_rs::signature;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use base64::Engine;
use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use subtle::ConstantTimeEq;

use crate::error::IoError;

#[derive(Default, Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PrincipalQuota {
    pub max_memory_bytes: Option<u64>,
    pub max_timeout_ms: Option<u64>,
    pub max_scan_bytes: Option<u64>,
    pub max_concurrency: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Principal {
    pub subject: String,
    pub tenant: String,
    #[serde(default)]
    pub roles: Vec<String>,
    pub scopes: BTreeSet<String>,
    #[serde(default)]
    pub quota: PrincipalQuota,
}

impl Principal {
    pub fn operator() -> Self {
        Self {
            subject: "operator".into(),
            tenant: TenantTag::default().id().into(),
            roles: Vec::new(),
            scopes: ["query:read", "query:write", "cluster:admin"]
                .map(String::from)
                .into(),
            quota: PrincipalQuota::default(),
        }
    }

    pub fn valid(&self) -> bool {
        !self.subject.trim().is_empty()
            && self.subject.trim() == self.subject
            && self.subject.len() <= 512
            && self
                .roles
                .iter()
                .chain(self.scopes.iter())
                .all(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            && self.quota.max_concurrency != Some(0)
            && !self.subject.chars().any(char::is_control)
            && TenantTag::new(&self.tenant, 1).is_ok()
            && self.quota.max_memory_bytes != Some(0)
            && self.quota.max_timeout_ms != Some(0)
            && self.quota.max_scan_bytes != Some(0)
    }
}

fn denied() -> exn::Exn<IoError> {
    IoError::auth_required("Invalid bearer credential").into()
}

pub fn valid_bearer(secret: &str) -> bool {
    !secret.is_empty() && secret.len() <= 32 * 1024 && secret.bytes().all(|b| b.is_ascii_graphic())
}
pub fn token_digest(secret: &str) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(digest::digest(&digest::SHA256, secret.as_bytes()).as_ref());
    bytes
}
pub fn matches_digest(expected: &[u8; 32], candidate: &str) -> bool {
    bool::from(expected.ct_eq(&token_digest(candidate)))
}

pub fn generate_dev_token() -> exn::Result<String, IoError> {
    let mut bytes = [0; 32];
    loop {
        aws_lc_rs::rand::fill(&mut bytes)
            .map_err(|_| IoError::auth_required("Cannot generate an ephemeral credential"))?;
        // Guarantee an alphanumeric leading character (`URL_SAFE_NO_PAD` uses `-`/`_` for indices
        // 62..63).
        if bytes[0] < 0xf8 {
            return Ok(B64.encode(bytes));
        }
    }
}

#[derive(Default)]
pub struct StaticTokens(Vec<([u8; 32], Principal)>);

impl StaticTokens {
    pub fn add(&mut self, secret: &str, principal: Principal) -> exn::Result<(), IoError> {
        if !valid_bearer(secret) {
            return Err(denied());
        }
        self.add_digest(token_digest(secret), principal)
    }

    pub fn add_digest(&mut self, hash: [u8; 32], principal: Principal) -> exn::Result<(), IoError> {
        if hash == token_digest("")
            || !principal.valid()
            || self
                .0
                .iter()
                .any(|(other, _)| bool::from(other.ct_eq(&hash)))
        {
            return Err(denied());
        }
        self.0.push((hash, principal));
        Ok(())
    }

    pub fn verify(&self, secret: &str) -> Option<Principal> {
        if !valid_bearer(secret) {
            return None;
        }
        let hash = token_digest(secret);
        let mut found = None;
        for (stored, principal) in &self.0 {
            if bool::from(stored.as_slice().ct_eq(hash.as_ref())) {
                found = Some(principal);
            }
        }
        found.cloned()
    }
}

pub struct JwtClaimsPolicy {
    pub issuer: String,
    pub audience: String,
    pub tenant_claim: String,
}

impl JwtClaimsPolicy {
    fn validate(&self) -> exn::Result<(), IoError> {
        if [&self.issuer, &self.audience, &self.tenant_claim]
            .iter()
            .any(|s| s.trim().is_empty() || s.chars().any(char::is_control))
        {
            return Err(IoError::auth_required(
                "JWT issuer, audience and tenant claim must be nonempty",
            )
            .into());
        }
        Ok(())
    }

    fn principal(&self, payload: &str) -> Option<(Principal, u64)> {
        let claims: Value = serde_json::from_slice(&B64.decode(payload).ok()?).ok()?;
        let now = GlobalContext::current()
            .now_system_time()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_secs();
        if self.issuer.is_empty()
            || self.audience.is_empty()
            || claims["iss"].as_str()? != self.issuer
            || now >= claims["exp"].as_u64()?.saturating_add(60)
            || !matches!(claims.get("nbf").map(Value::as_u64), None | Some(Some(_)))
            || claims["nbf"]
                .as_u64()
                .is_some_and(|t| t > now.saturating_add(60))
        {
            return None;
        }
        let audience = &claims["aud"];
        if audience.as_str() != Some(&self.audience)
            && !audience
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v.as_str() == Some(&self.audience)))
        {
            return None;
        }
        let list = |field: &str| -> Option<Vec<String>> {
            match claims.get(field) {
                None => Some(Vec::new()),
                Some(Value::String(s)) => {
                    Some(s.split_ascii_whitespace().map(String::from).collect())
                }
                Some(Value::Array(a)) => a.iter().map(|v| v.as_str().map(String::from)).collect(),
                _ => None,
            }
        };
        let roles = list("roles")?;
        let scopes = list("scope")?
            .into_iter()
            .chain(list("scp")?)
            .chain(roles.iter().cloned())
            .collect();
        let principal = Principal {
            subject: claims["sub"].as_str()?.into(),
            tenant: claims
                .get(&self.tenant_claim)
                .map_or(
                    (self.tenant_claim == "tenant").then_some("default"),
                    Value::as_str,
                )?
                .into(),
            roles,
            scopes,
            quota: match claims.get("quota") {
                Some(q) => serde_json::from_value(q.clone()).ok()?,
                None => PrincipalQuota::default(),
            },
        };
        principal
            .valid()
            .then_some((principal, claims["exp"].as_u64()?))
    }
}

/// A bearer identity constructed only after signature and claims verification.
#[derive(Clone)]
pub struct CallerIdentity {
    pub(crate) jwt: std::sync::Arc<str>,
    pub(crate) subject: String,
    pub(crate) expires: u64,
}

impl std::fmt::Debug for CallerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallerIdentity([redacted])")
    }
}

enum JwtKeys {
    Hmac(Box<hmac::Key>),
    Jwks(Box<Jwks>),
}
pub struct JwtVerifier {
    policy: JwtClaimsPolicy,
    keys: JwtKeys,
}
impl JwtVerifier {
    pub fn hmac(policy: JwtClaimsPolicy, secret: &[u8]) -> exn::Result<Self, IoError> {
        policy.validate()?;
        if secret.len() < 32 {
            return Err(
                IoError::auth_required("HS256 requires at least 32 bytes of key material").into(),
            );
        }
        Ok(Self {
            policy,
            keys: JwtKeys::Hmac(Box::new(hmac::Key::new(hmac::HMAC_SHA256, secret))),
        })
    }

    pub fn oidc(policy: JwtClaimsPolicy, uri: &str) -> exn::Result<Self, IoError> {
        policy.validate()?;
        let url = crate::http_client::validate_http_url(uri).map_err(|_| denied())?;
        let loopback = url
            .host_str()
            .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(
                IoError::auth_required("JWKS requires an HTTPS URL or loopback HTTP").into(),
            );
        }
        let client =
            crate::IoGlobalContext::current().http_client(crate::HttpUrlPolicy::default(), false);
        Ok(Self {
            policy,
            keys: JwtKeys::Jwks(Box::new(Jwks {
                url,
                client,
                cache: Default::default(),
                refresh: Mutex::new(()),
            })),
        })
    }

    pub async fn verify(&self, token: &str) -> Option<Principal> {
        self.verify_caller(token)
            .await
            .map(|(principal, _)| principal)
    }

    pub async fn verify_caller(&self, token: &str) -> Option<(Principal, CallerIdentity)> {
        if token.len() > 32 * 1024 {
            return None;
        }
        let (signed, tag) = token.rsplit_once('.')?;
        let (header, payload) = signed.split_once('.')?;
        if header.is_empty() || payload.is_empty() || tag.is_empty() || payload.contains('.') {
            return None;
        }
        let header: Value = serde_json::from_slice(&B64.decode(header).ok()?).ok()?;
        if header.get("crit").is_some() || header.get("b64").is_some() {
            return None;
        }
        let sig = B64.decode(tag).ok()?;
        match (&self.keys, header["alg"].as_str()?) {
            (JwtKeys::Hmac(key), "HS256") => hmac::verify(key, signed.as_bytes(), &sig).ok()?,
            (JwtKeys::Jwks(jwks), alg @ ("RS256" | "ES256")) => {
                let kid = match header.get("kid") {
                    Some(k) => Some(k.as_str()?),
                    None => None,
                };
                let key = jwks.key(kid, alg).await?;
                key.verify(alg, signed.as_bytes(), &sig)?;
            }
            _ => return None,
        }
        let (principal, expires) = self.policy.principal(payload)?;
        let caller = CallerIdentity {
            jwt: token.into(),
            subject: principal.subject.clone(),
            expires,
        };
        Some((principal, caller))
    }
}

#[derive(Deserialize)]
struct KeySet {
    keys: Vec<Jwk>,
}
#[derive(Deserialize)]
#[serde(transparent)]
struct Jwk(Value);

impl Jwk {
    fn compatible(&self, alg: &str) -> bool {
        let key = &self.0;
        key.get("alg").is_none_or(|a| a == alg)
            && key.get("use").is_none_or(|u| u == "sig")
            && key.get("key_ops").is_none_or(|ops| {
                ops.as_array()
                    .is_some_and(|a| a.iter().any(|op| op == "verify"))
            })
            && ((alg == "RS256" && key["kty"] == "RSA")
                || (alg == "ES256" && key["kty"] == "EC" && key["crv"] == "P-256"))
    }
    fn verify(&self, alg: &str, message: &[u8], sig: &[u8]) -> Option<()> {
        let key = &self.0;
        let decode = |field: &str| B64.decode(key[field].as_str()?).ok();
        match (key["kty"].as_str()?, alg) {
            ("RSA", "RS256") => signature::RsaPublicKeyComponents {
                n: decode("n")?,
                e: decode("e")?,
            }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA256, message, sig)
            .ok(),
            ("EC", "ES256") if key["crv"] == "P-256" => {
                let mut point = [4u8; 65];
                point[1..33].copy_from_slice(&<[u8; 32]>::try_from(decode("x")?).ok()?);
                point[33..].copy_from_slice(&<[u8; 32]>::try_from(decode("y")?).ok()?);
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point)
                    .verify(message, sig)
                    .ok()
            }
            _ => None,
        }
    }
}

#[derive(Default)]
struct KeyCache {
    keys: Vec<Arc<Jwk>>,
    loaded: Option<Instant>,
    attempted: Option<Instant>,
}
impl KeyCache {
    fn fresh(&self) -> bool {
        self.loaded
            .is_some_and(|t| t.elapsed() < Duration::from_secs(300))
    }
    fn lookup(&self, kid: Option<&str>, alg: &str) -> Option<Arc<Jwk>> {
        if !self.fresh() {
            return None;
        }
        let mut matches = self
            .keys
            .iter()
            .filter(|k| kid.is_none_or(|id| k.0["kid"] == id) && k.compatible(alg));
        let key = matches.next()?;
        matches.next().is_none().then(|| Arc::clone(key))
    }
}
struct Jwks {
    url: reqwest::Url,
    client: reqwest::Client,
    cache: parking_lot::RwLock<KeyCache>,
    refresh: Mutex<()>,
}
impl Jwks {
    // Outer None asks for a refresh. A cached miss is a definitive rejection.
    fn cached(&self, kid: Option<&str>, alg: &str) -> Option<Option<Arc<Jwk>>> {
        let cache = self.cache.read();
        if let Some(key) = cache.lookup(kid, alg) {
            return Some(Some(key));
        }
        if cache
            .attempted
            .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
        {
            return Some(None);
        }
        None
    }
    async fn key(&self, kid: Option<&str>, alg: &str) -> Option<Arc<Jwk>> {
        if kid.is_some_and(|s| s.is_empty() || s.len() > 256) {
            return None;
        }
        if let Some(key) = self.cached(kid, alg) {
            return key;
        }
        let _refresh = self.refresh.lock().await;
        if let Some(key) = self.cached(kid, alg) {
            return key;
        }
        let keys = self.fetch().await;
        let mut cache = self.cache.write();
        cache.attempted = Some(Instant::now());
        cache.keys = keys?;
        cache.loaded = cache.attempted;
        cache.lookup(kid, alg)
    }
    async fn fetch(&self) -> Option<Vec<Arc<Jwk>>> {
        let mut response = self
            .client
            .get(self.url.clone())
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        if response.content_length().is_some_and(|n| n > 256 * 1024) {
            return None;
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len() + chunk.len() > 256 * 1024 {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        let keys: KeySet = serde_json::from_slice(&bytes).ok()?;
        if keys.keys.len() > 128 {
            return None;
        }
        Some(keys.keys.into_iter().map(Arc::new).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_static_credentials_and_dev_entropy() {
        let mut tokens = StaticTokens::default();
        let key = generate_dev_token().unwrap();
        assert_eq!(B64.decode(&key).unwrap().len(), 32);
        assert_ne!(generate_dev_token().unwrap(), key);
        for _ in 0..256 {
            let candidate = generate_dev_token().unwrap();
            assert!(
                candidate.as_bytes()[0].is_ascii_alphanumeric(),
                "dev token must not start with punctuation: {candidate}"
            );
            assert_eq!(B64.decode(&candidate).unwrap().len(), 32);
        }
        let principal = Principal::operator();
        tokens.add(&key, principal.clone()).unwrap();
        assert!(tokens.add(&key, principal.clone()).is_err());
        assert_eq!(tokens.verify(&key), Some(principal));
        assert!(tokens.verify("unregistered").is_none());
    }

    #[tokio::test]
    async fn signed_claims_validate_time_audience_issuer_and_scope() {
        let policy = JwtClaimsPolicy {
            issuer: "issuer".into(),
            audience: "goose".into(),
            tenant_claim: "organization".into(),
        };
        let secret = [17; 32];
        let verifier = JwtVerifier::hmac(policy, &secret).unwrap();
        let key = hmac::Key::new(hmac::HMAC_SHA256, &secret);
        let now = 1_700_000_000_u64;
        let clock = GlobalContext::isolated()
            .unix_micros((now * 1_000_000) as i64)
            .build();
        let _clock = clock.enter();
        let claims = serde_json::json!({"iss":"issuer","aud":["goose"],"exp":now+300,"sub":"reader","organization":"alpha","scp":["query:read"],"quota":{"max_scan_bytes":100}});
        let sign = |claims: &Value| {
            let data = format!(
                "{}.{}",
                B64.encode(br#"{"alg":"HS256"}"#),
                B64.encode(claims.to_string())
            );
            format!(
                "{data}.{}",
                B64.encode(hmac::sign(&key, data.as_bytes()).as_ref())
            )
        };
        let p = verifier.verify(&sign(&claims)).await.unwrap();
        assert_eq!((p.subject.as_str(), p.tenant.as_str()), ("reader", "alpha"));
        assert_eq!(p.quota.max_scan_bytes, Some(100));
        assert_eq!(p.scopes, ["query:read".to_string()].into());
        for (field, value) in [
            ("aud", Value::from("other")),
            ("exp", Value::from(now - 61)),
            ("nbf", Value::from(now + 61)),
            ("iss", Value::from("other")),
        ] {
            let mut different = claims.clone();
            different[field] = value;
            assert!(verifier.verify(&sign(&different)).await.is_none());
        }
    }
    #[tokio::test]
    async fn cached_signing_keys_remain_available_during_refresh() {
        let policy = JwtClaimsPolicy {
            issuer: "issuer".into(),
            audience: "goose".into(),
            tenant_claim: "tenant".into(),
        };
        let verifier = JwtVerifier::oidc(policy, "http://127.0.0.1/keys").unwrap();
        let JwtKeys::Jwks(jwks) = verifier.keys else {
            unreachable!()
        };
        let signing = Arc::new(Jwk(serde_json::json!({"kid":"a","kty":"RSA","use":"sig"})));
        let encryption = Arc::new(Jwk(serde_json::json!({"kid":"a","kty":"RSA","use":"enc"})));
        {
            let mut cache = jwks.cache.write();
            cache.keys = vec![signing.clone(), encryption];
            cache.loaded = Some(Instant::now());
        }
        let _refresh = jwks.refresh.lock().await;
        for kid in [Some("a"), None] {
            let key = tokio::time::timeout(Duration::from_millis(100), jwks.key(kid, "RS256"))
                .await
                .unwrap()
                .unwrap();
            assert!(Arc::ptr_eq(&key, &signing));
        }
    }

    #[test]
    fn invalid_static_credentials_and_policy_are_rejected_without_echo() {
        let mut table = StaticTokens::default();
        let p = Principal::operator();
        for s in ["", " ", "test bad", "é"] {
            assert!(table.add(s, p.clone()).is_err());
            assert!(table.verify(s).is_none());
        }
        assert!(table.add_digest(token_digest(""), p).is_err());
        let invalid = JwtClaimsPolicy {
            issuer: "".into(),
            audience: "goose".into(),
            tenant_claim: "tenant".into(),
        };
        assert!(JwtVerifier::hmac(invalid, &[0; 32]).is_err());
    }
}
