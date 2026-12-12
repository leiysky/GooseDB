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

//! Catalog and dataset mounts retain locations until requested by a session.

use std::collections::BTreeMap;
use std::fmt;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::LocationPolicy;
use crate::iceberg::rest_client::IcebergRestClient;
use crate::sample::SampleMountSpec;
use crate::secrets::SecretRegistry;
use crate::secrets::SecretType;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MountKind {
    Goose,
    Directory,
    IcebergDirectory,
    IcebergRest,
    Sample,
}

impl MountKind {
    pub(crate) const EXPECTED: &str =
        "'goose', 'directory', 'iceberg', 'iceberg_rest', or 'sample'";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Goose => "goose",
            Self::Directory => "directory",
            Self::IcebergDirectory => "iceberg",
            Self::IcebergRest => "iceberg_rest",
            Self::Sample => "sample",
        }
    }

    fn read(value: Option<&str>, source: &str) -> exn::Result<Self, IoError> {
        Ok(match value.map(str::to_ascii_lowercase).as_deref() {
            Some("goose") => Self::Goose,
            Some("directory") => Self::Directory,
            Some("iceberg")
                if !(source.starts_with("https://") || source.starts_with("http://")) =>
            {
                Self::IcebergDirectory
            }
            Some("iceberg" | "iceberg_rest" | "rest") => Self::IcebergRest,
            Some("sample") => Self::Sample,
            Some(other) => {
                let kind: String = other
                    .chars()
                    .take(32)
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                let kind = if kind.is_empty() { "invalid" } else { &kind };
                exn::bail!(IoError::invalid_sql(format!(
                    "Unknown mount kind '{kind}'; expected {}",
                    Self::EXPECTED
                )));
            }
            None if crate::is_sample_uri(source) => Self::Sample,
            None if crate::goose_db::is_goose_location(source) => Self::Goose,
            None if source.starts_with("https://") || source.starts_with("http://") => {
                Self::IcebergRest
            }
            None => Self::Directory,
        })
    }
}

#[derive(Clone, PartialEq)]
pub struct MountSpec {
    pub alias: String,
    pub source: String,
    pub kind: MountKind,
    pub read_only: bool,
    pub restricted: bool,
    pub secret_name: Option<String>,
    pub(crate) delegated_auth: Option<crate::workspace::AuthMode>,
    pub(crate) delegation: BTreeMap<String, String>,
    pub endpoint: Option<String>,
    pub prefix: Option<String>,
    warehouse: Option<String>,
    sample: Option<SampleMountSpec>,
    pub(crate) http_policy: HttpUrlPolicy,
}

impl fmt::Debug for MountSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MountSpec")
            .field("alias", &self.alias)
            .field("kind", &self.kind)
            .field("read_only", &self.read_only)
            .finish_non_exhaustive()
    }
}

impl MountSpec {
    pub fn new(
        source: impl Into<String>,
        alias: Option<String>,
        options: impl IntoIterator<Item = (String, String)>,
        policy: &LocationPolicy,
    ) -> exn::Result<Self, IoError> {
        let source = source.into();
        if source.is_empty() {
            exn::bail!(IoError::invalid_sql("Mount source cannot be empty"));
        }
        let mut options: BTreeMap<_, _> = options
            .into_iter()
            .map(|(key, val)| (key.to_ascii_lowercase(), val))
            .collect();
        let kind = MountKind::read(options.remove("type").as_deref(), &source)?;
        let read_only = match options
            .remove("read_only")
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("true" | "1" | "on") => true,
            None | Some("false" | "0" | "off") => false,
            _ => exn::bail!(IoError::invalid_sql("Invalid mount READ_ONLY value")),
        };
        let secret_name = options.remove("secret");
        let endpoint = options.remove("endpoint");
        let prefix = options.remove("prefix");
        let warehouse = options.remove("warehouse");
        let sample = if kind == MountKind::Sample {
            if secret_name.is_some()
                || endpoint.is_some()
                || prefix.is_some()
                || warehouse.is_some()
            {
                exn::bail!(IoError::invalid_sql(
                    "Sample mounts do not accept SECRET, ENDPOINT, PREFIX, or WAREHOUSE"
                ));
            }
            let spec = SampleMountSpec::from_mount_options(
                &source,
                options
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )?;
            Some(spec)
        } else {
            None
        };
        let alias = alias.unwrap_or_else(|| match sample {
            Some(spec) => spec.dataset.as_str().to_owned(),
            None => infer_alias(&source),
        });
        if alias.is_empty() {
            exn::bail!(IoError::invalid_sql("Mount alias cannot be empty"));
        }
        let source = match sample {
            Some(spec) if !crate::is_sample_uri(&source) || !options.is_empty() => spec.uri(),
            _ => source,
        };
        if warehouse.is_some() && kind != MountKind::IcebergRest {
            exn::bail!(IoError::invalid_sql(
                "WAREHOUSE requires an Iceberg REST mount"
            ));
        }
        if sample.is_none() && !options.is_empty() {
            exn::bail!(IoError::invalid_sql("Unsupported mount option"));
        }
        match kind {
            MountKind::Goose | MountKind::Directory | MountKind::IcebergDirectory => {
                if endpoint.is_some() || prefix.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Endpoint and prefix require a catalog mount"
                    ));
                }
                policy.check_read_path(&source)?;
            }
            MountKind::IcebergRest => {
                validate_endpoint(&source, policy.http)?;
                if let Some(endpoint) = endpoint.as_deref() {
                    validate_endpoint(endpoint, policy.http)?;
                }
            }
            MountKind::Sample => {}
        }
        Ok(Self {
            alias,
            source,
            kind,
            read_only: read_only || kind == MountKind::Sample,
            restricted: false,
            secret_name,
            delegated_auth: None,
            delegation: BTreeMap::new(),
            endpoint,
            prefix,
            warehouse,
            sample,
            http_policy: policy.http,
        })
    }

    /// Restricts this mount to session-owned credential definitions.
    pub fn with_restricted(mut self, restricted: bool) -> Self {
        self.restricted = restricted;
        self
    }

    /// Indicates that this mount was created by a restricted SQL session.
    pub fn is_confined(&self) -> bool {
        self.restricted || self.http_policy == HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    }

    pub fn public_source(&self) -> String {
        if self.kind == MountKind::Sample {
            self.source.clone()
        } else {
            crate::redact_uri(&self.source)
        }
    }

    pub fn sample(&self) -> Option<SampleMountSpec> {
        self.sample
    }

    pub fn check_auth(&self) -> exn::Result<(), IoError> {
        self.check_caller(None)
    }

    pub fn is_delegated(&self) -> bool {
        self.delegated_auth.is_some()
    }

    pub fn check_caller(
        &self,
        caller: Option<&crate::auth::CallerIdentity>,
    ) -> exn::Result<(), IoError> {
        if self.is_delegated() && caller.is_none() {
            exn::bail!(IoError::auth_required(
                "Delegated authentication requires a caller identity"
            ));
        }
        Ok(())
    }

    /// Builds the remote resolver on demand. Constructing a client does not access the catalog.
    pub fn rest_client(&self, secrets: &SecretRegistry) -> exn::Result<IcebergRestClient, IoError> {
        self.rest_client_for(secrets, None)
    }

    pub fn rest_client_for(
        &self,
        secrets: &SecretRegistry,
        caller: Option<&crate::auth::CallerIdentity>,
    ) -> exn::Result<IcebergRestClient, IoError> {
        self.check_caller(caller)?;
        if self.kind != MountKind::IcebergRest {
            exn::bail!(IoError::invalid_sql("Mount is not a REST catalog"));
        }
        let endpoint = self.endpoint.as_deref().unwrap_or(&self.source);
        let restricted = self.is_confined();
        let mut client = IcebergRestClient::new(endpoint);
        if self.is_delegated() {
            let identity = caller.ok_or_else(|| {
                IoError::auth_required("Delegated authentication requires a caller identity")
            })?;
            crate::delegation::secure_url(endpoint, self.http_policy)?;
            let mount = self.clone();
            let identity_owned = identity.clone();
            client = client.with_delegated_bearer(
                crate::run_io(async move { mount.delegated_token(&identity_owned).await })?,
                identity.expires,
            );
        } else {
            let secret = match self.secret_name.as_deref() {
                Some(name) => {
                    let secret = secrets
                        .get(name)
                        .ok_or_else(|| IoError::auth_required("Mount secret is not defined"))?;
                    if restricted && !secret.is_confined() {
                        exn::bail!(IoError::access_denied(
                            "Cannot bind an operator secret to a session mount"
                        ));
                    }
                    Some(secret)
                }
                None => secrets.matching(endpoint, |secret| {
                    (!restricted || secret.is_confined())
                        && matches!(
                            secret.kind(),
                            SecretType::Bearer | SecretType::OAuth2 | SecretType::Iceberg
                        )
                }),
            };
            if let Some(secret) = secret {
                client = client.with_auth(secret.rest_auth(endpoint)?);
            }
        }
        if let Some(prefix) = self.prefix.as_ref() {
            client = client.with_prefix(prefix);
        }
        if let Some(warehouse) = self.warehouse.as_ref() {
            client = client.with_warehouse(warehouse);
        }
        Ok(client.with_http_policy(self.http_policy))
    }
}

fn validate_endpoint(url: &str, policy: HttpUrlPolicy) -> exn::Result<(), IoError> {
    IcebergRestClient::new(url)
        .with_http_policy(policy)
        .validate_endpoint()
}

fn infer_alias(source: &str) -> String {
    let name = source
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(source);
    let stem = name
        .rsplit_once('.')
        .filter(|_| crate::goose_db::is_goose_location(name))
        .map_or(name, |(stem, _)| stem);
    let alias: String = stem
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if alias.is_empty() {
        "main".into()
    } else if alias.as_bytes()[0].is_ascii_digit() {
        format!("db_{alias}")
    } else {
        alias
    }
}

/// Mount definitions are copied with the session catalog, with no external lookups.
#[derive(Clone, Default, Debug)]
pub struct MountRegistry(BTreeMap<String, MountSpec>);

static SAMPLE_CATALOG: std::sync::LazyLock<MountSpec> = std::sync::LazyLock::new(|| MountSpec {
    alias: "sample".into(),
    source: "sample://*".into(),
    kind: MountKind::Sample,
    read_only: true,
    restricted: false,
    secret_name: None,
    delegated_auth: None,
    delegation: BTreeMap::new(),
    endpoint: None,
    prefix: None,
    warehouse: None,
    sample: None,
    http_policy: HttpUrlPolicy::default(),
});

impl MountRegistry {
    /// Resolves an explicit mount first, then the built-in read-only sample catalog.
    pub fn resolve(&self, alias: &str) -> Option<&MountSpec> {
        self.get(alias)
            .or_else(|| (alias == "sample").then(|| &*SAMPLE_CATALOG))
    }

    /// Lists catalog descriptors, including the built-in when visible.
    pub fn catalogs(&self) -> impl Iterator<Item = &MountSpec> {
        self.iter()
            .chain(self.get("sample").is_none().then(|| &*SAMPLE_CATALOG))
    }

    pub fn get(&self, alias: &str) -> Option<&MountSpec> {
        self.0.get(alias)
    }

    pub fn insert(&mut self, spec: MountSpec) -> Option<MountSpec> {
        self.0.insert(spec.alias.clone(), spec)
    }

    pub fn remove(&mut self, alias: &str) -> Option<MountSpec> {
        self.0.remove(alias)
    }

    pub fn iter(&self) -> impl Iterator<Item = &MountSpec> {
        self.0.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_mounts_preserve_parameters_and_need_no_path_authority() {
        let confined = LocationPolicy::confined(Vec::new());
        let uri = "sample://tpch?sf=0.1&seed=42";
        let sample = MountSpec::new(uri, None, [], &confined).unwrap();
        assert_eq!(sample.kind, MountKind::Sample);
        assert_eq!(sample.alias, "tpch");
        assert_eq!(sample.public_source(), uri);
        assert!(sample.read_only);
        let typed = MountSpec::new(
            "tpch",
            None,
            [
                ("type".into(), "sample".into()),
                ("scale_factor".into(), "0.1".into()),
                ("seed".into(), "42".into()),
            ],
            &confined,
        )
        .unwrap();
        assert_eq!(typed.sample(), sample.sample());
        assert_eq!(typed.public_source(), uri);
        for option in ["secret", "endpoint", "prefix", "warehouse", "format"] {
            assert!(
                MountSpec::new(uri, None, [(option.into(), "invalid".into())], &confined).is_err()
            );
        }
    }

    #[test]
    fn configures_mounts_without_discovery() {
        let mount = MountSpec::new(
            "https://catalog.invalid/data",
            Some("archive".into()),
            [("read_only".into(), "true".into())],
            &LocationPolicy::default(),
        )
        .unwrap();
        assert!(mount.read_only);
        assert_eq!(mount.kind, MountKind::IcebergRest);
        assert!(mount.rest_client(&SecretRegistry::default()).is_ok());
        let confined = LocationPolicy::confined(Vec::new());
        assert!(MountSpec::new("http://127.0.0.1:9", None, [], &confined).is_err());
    }

    #[test]
    fn warehouse_is_specific_to_iceberg_rest_mounts() {
        for source in ["events.goose", "/some/directory"] {
            let err = MountSpec::new(
                source,
                None,
                [("warehouse".into(), "lake".into())],
                &LocationPolicy::default(),
            )
            .unwrap_err();
            assert_eq!(err.message, "WAREHOUSE requires an Iceberg REST mount");
        }
    }
}
