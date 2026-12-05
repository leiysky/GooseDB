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

//! Explicit AWS environment and shared-file credential resolution.

pub(crate) mod chain;
mod host;
pub(crate) mod transport;

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;

use crate::IoError;

/// AWS signing identity. Material can be forwarded only into a signer or scoped storage grant.
#[derive(Clone, PartialEq, Eq)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub region: Option<String>,
}

impl std::fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AwsCredentials([redacted])")
    }
}

/// Resolves an explicitly requested AWS environment or shared-file profile.
pub fn resolve_aws_credentials(profile: Option<&str>) -> exn::Result<AwsCredentials, IoError> {
    let host = goose_ir::GlobalContext::current();
    resolve_aws_with(
        profile,
        true,
        |key| {
            if key == "HOME" {
                host.home_dir().map(PathBuf::into_os_string)
            } else {
                host.env_var_os(key)
            }
        },
        &read_ini,
    )
}

/// Returns the configured AWS environment region, if present.
pub fn resolve_aws_region() -> Option<String> {
    let host = goose_ir::GlobalContext::current();
    aws_region_with(|key| host.non_empty_env(key))
}

fn aws_region_with(env: impl Fn(&str) -> Option<String>) -> Option<String> {
    env("AWS_REGION").or_else(|| env("AWS_DEFAULT_REGION"))
}

/// Resolves only AWS environment variables.
pub fn resolve_aws_environment() -> exn::Result<AwsCredentials, IoError> {
    let host = goose_ir::GlobalContext::current();
    resolve_aws_with(None, false, |key| host.env_var_os(key), &read_ini)
}

/// Reads only the named profile from an explicitly supplied AWS credentials file.
pub fn aws_credentials_from_file(
    path: &Path,
    profile: Option<&str>,
) -> exn::Result<AwsCredentials, IoError> {
    let text = read_ini(path)?
        .ok_or_else(|| IoError::auth_required("AWS credentials file does not exist"))?;
    credentials_from_section(
        ini_section(&text, profile.unwrap_or("default"), false),
        None,
    )
}

fn read_ini(path: &Path) -> exn::Result<Option<String>, IoError> {
    match goose_ir::GlobalContext::current().read_host_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => exn::bail!(IoError::auth_required("Cannot read the AWS profile file")),
    }
}

fn ini_section(text: &str, profile: &str, config: bool) -> HashMap<String, String> {
    let mut active = false;
    let mut properties = HashMap::new();
    for raw in text.lines() {
        let line = raw.trim();
        if let Some(section) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let section = section.trim();
            active = if config && profile != "default" {
                section
                    .strip_prefix("profile ")
                    .is_some_and(|name| name.trim() == profile)
            } else {
                section == profile
            };
        } else if active && !line.starts_with(['#', ';']) {
            if let Some((key, value)) = line.split_once('=') {
                let value = value.trim();
                if !value.is_empty() {
                    properties.insert(key.trim().to_ascii_lowercase(), value.to_owned());
                }
            }
        }
    }
    properties
}

fn resolve_aws_with(
    profile: Option<&str>,
    allow_files: bool,
    env: impl Fn(&str) -> Option<OsString>,
    read: &impl Fn(&Path) -> exn::Result<Option<String>, IoError>,
) -> exn::Result<AwsCredentials, IoError> {
    let text_env = |key: &str| {
        env(key)
            .and_then(|s| s.into_string().ok())
            .filter(|s| !s.trim().is_empty())
    };
    let env_region = aws_region_with(text_env);
    let env_id = text_env("AWS_ACCESS_KEY_ID");
    let env_secret = text_env("AWS_SECRET_ACCESS_KEY");
    let env_token = text_env("AWS_SESSION_TOKEN");
    if env_id.is_some() != env_secret.is_some() || (env_id.is_none() && env_token.is_some()) {
        exn::bail!(IoError::auth_required(
            "Incomplete AWS environment credentials"
        ));
    }
    if let (Some(id), Some(secret)) = (&env_id, &env_secret) {
        if env_region.is_some() || !allow_files {
            return Ok(AwsCredentials {
                access_key_id: id.clone(),
                secret_access_key: secret.clone(),
                session_token: env_token,
                region: env_region,
            });
        }
    }
    if !allow_files {
        exn::bail!(IoError::auth_required(
            "Missing AWS environment credentials"
        ));
    }

    let profile = profile
        .map(str::to_owned)
        .or_else(|| text_env("AWS_PROFILE"))
        .unwrap_or_else(|| "default".into());
    let read_profile = |var: &str, name: &str, config: bool| {
        let path = env(var)
            .map(PathBuf::from)
            .or_else(|| env("HOME").map(|dir| PathBuf::from(dir).join(".aws").join(name)));
        let section = path
            .as_deref()
            .map(read)
            .transpose()?
            .flatten()
            .map(|contents| ini_section(&contents, &profile, config))
            .unwrap_or_default();
        Ok::<_, exn::Exn<IoError>>(section)
    };
    let mut config = read_profile("AWS_CONFIG_FILE", "config", true)?;
    if let (Some(id), Some(secret)) = (env_id, env_secret) {
        return Ok(AwsCredentials {
            access_key_id: id,
            secret_access_key: secret,
            session_token: env_token,
            region: config.remove("region"),
        });
    }
    config.extend(read_profile(
        "AWS_SHARED_CREDENTIALS_FILE",
        "credentials",
        false,
    )?);
    credentials_from_section(config, env_region)
}

fn credentials_from_section(
    mut config: HashMap<String, String>,
    env_region: Option<String>,
) -> exn::Result<AwsCredentials, IoError> {
    let id = config
        .remove("aws_access_key_id")
        .ok_or_else(|| IoError::auth_required("AWS profile has no access key"))?;
    let secret = config
        .remove("aws_secret_access_key")
        .ok_or_else(|| IoError::auth_required("AWS profile has no secret key"))?;
    Ok(AwsCredentials {
        access_key_id: id,
        secret_access_key: secret,
        session_token: config.remove("aws_session_token"),
        region: env_region.or_else(|| config.remove("region")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_profiles_and_isolates_explicit_environment() {
        let read = |path: &Path| {
            Ok(Some(if path.ends_with("config-test") {
                "[default]\nregion = us-east-2\n[profile archive]\nregion = eu-west-2\n".to_owned()
            } else {
                "[archive]\naws_access_key_id = sample-id\naws_secret_access_key = sample-value\naws_session_token = sample-token\n".to_owned()
            }))
        };
        let env = |key: &str| match key {
            "AWS_PROFILE" => Some("archive".into()),
            "AWS_CONFIG_FILE" => Some("/config-test".into()),
            "AWS_SHARED_CREDENTIALS_FILE" => Some("/credentials-test".into()),
            _ => None,
        };
        let identity = resolve_aws_with(None, true, env, &read).unwrap();
        assert_eq!(identity.region.as_deref(), Some("eu-west-2"));
        assert_eq!(identity.access_key_id, "sample-id");
        assert_eq!(identity.session_token.as_deref(), Some("sample-token"));
        assert!(resolve_aws_with(Some("default"), true, env, &read).is_err());
        let no_file = |_p: &Path| panic!("environment-only lookup used an INI file");
        assert!(resolve_aws_with(None, false, env, &no_file).is_err());
        let env = |key: &str| match key {
            "AWS_ACCESS_KEY_ID" => Some("env-id".into()),
            "AWS_SECRET_ACCESS_KEY" => Some("env-value".into()),
            "AWS_DEFAULT_REGION" => Some("us-west-1".into()),
            _ => env(key),
        };
        let identity = resolve_aws_with(Some("archive"), true, env, &no_file).unwrap();
        assert_eq!(identity.access_key_id, "env-id");
        assert_eq!(identity.region.as_deref(), Some("us-west-1"));
        assert!(!format!("{identity:?}").contains("env-value"));
    }
}
