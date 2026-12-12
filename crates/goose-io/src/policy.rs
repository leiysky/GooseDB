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

//! Read, write, and HTTP connection policy for caller-supplied locations.

use std::net::IpAddr;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use reqwest::Url;
use reqwest::dns::Name;
use reqwest::dns::Resolve;
use reqwest::dns::Resolving;

use crate::IoError;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LocalPathPolicy {
    #[default]
    Unrestricted,
    Confined {
        roots: Vec<PathBuf>,
    },
}

impl LocalPathPolicy {
    pub fn check_path(&self, path: &Path) -> exn::Result<(), IoError> {
        let Self::Confined { roots } = self else {
            return Ok(());
        };
        let denied = || IoError::access_denied("Local path is outside the configured roots");
        if roots.is_empty() {
            exn::bail!(denied());
        }
        let resolved = Self::resolve_path(path)?;
        if roots.iter().any(|root| resolved.starts_with(root)) {
            return Ok(());
        }
        exn::bail!(denied());
    }
    /// Resolves an existing path or a normal new path under its deepest existing ancestor.
    pub fn resolve_path(path: &Path) -> exn::Result<PathBuf, IoError> {
        let denied = || IoError::access_denied("Cannot resolve local path safely");
        let absolute = std::path::absolute(path).map_err(|_| denied())?;
        let mut ancestor = absolute.as_path();
        let mut tail = Vec::new();
        let mut resolved = loop {
            match ancestor.canonicalize() {
                Ok(path) => break path,
                // A dangling link may point outside the roots. Reject it rather than
                // treating its name as a newly creatable entry under the parent.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    match std::fs::symlink_metadata(ancestor) {
                        // A concurrent creator may have published a regular entry
                        // since canonicalize returned NotFound. Resolve it afresh.
                        Ok(meta) if !meta.file_type().is_symlink() => {
                            break ancestor.canonicalize().map_err(|_| denied())?;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        _ => exn::bail!(denied()),
                    }
                    let parent = ancestor.parent().ok_or_else(denied)?;
                    let component = ancestor.components().next_back().ok_or_else(denied)?;
                    if !matches!(component, Component::Normal(_)) {
                        exn::bail!(denied());
                    }
                    tail.push(component.as_os_str());
                    ancestor = parent;
                }
                Err(_) => exn::bail!(denied()),
            }
        };
        resolved.extend(tail.into_iter().rev());
        Ok(resolved)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HttpUrlPolicy {
    #[default]
    BlockMetadataAndLinkLocal,
    BlockMetadataLinkLocalAndLoopback,
}

impl HttpUrlPolicy {
    fn blocks_localhost(self) -> bool {
        self == Self::BlockMetadataLinkLocalAndLoopback
    }

    fn allows_name(self, host: &str) -> bool {
        let name = host.trim_end_matches('.').to_ascii_lowercase();
        !matches!(name.as_str(), "metadata.google.internal" | "metadata.goog")
            && !name.ends_with(".metadata.goog")
            && !name.ends_with(".metadata.google.internal")
            && (!self.blocks_localhost() || (name != "localhost" && !name.ends_with(".localhost")))
    }

    fn allows_ip(self, ip: IpAddr) -> bool {
        match ip.to_canonical() {
            IpAddr::V4(ip) => {
                !ip.is_link_local()
                    && !matches!(ip.octets(), [100, 100, 100, 200] | [192, 0, 0, 192])
                    && (!self.blocks_localhost()
                        || !(ip.is_loopback()
                            || ip.is_unspecified()
                            || ip.is_private()
                            || ip.is_multicast()
                            || ip.is_broadcast()
                            || ip.is_documentation()
                            || matches!(
                                ip.octets(),
                                [100, 64..=127, _, _]
                                    | [192, 0, 0, _]
                                    | [198, 18..=19, _, _]
                                    | [0 | 240..=255, _, _, _]
                            )))
            }
            IpAddr::V6(ip) => {
                // Transition prefixes can route to an IPv4 destination even when the
                // outer address looks public. Apply the IPv4 policy before connecting.
                let segments = ip.segments();
                let embedded = match segments {
                    [0x64, 0xff9b, 0, 0, 0, 0, a, b]
                    | [0, 0, 0, 0, 0, 0, a, b]
                    | [0, 0, 0, 0, 0xffff, 0, a, b]
                    | [0x2002, a, b, ..] => Some((a, b)),
                    _ => None,
                };
                if let Some((a, b)) = embedded {
                    let v4 = std::net::Ipv4Addr::from((u32::from(a) << 16) | u32::from(b));
                    return !self.blocks_localhost() && self.allows_ip(IpAddr::V4(v4));
                }
                !matches!(segments, [0x64, 0xff9b, 1, ..])
                    && !ip.is_unicast_link_local()
                    && ip.segments() != [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x254]
                    && (!self.blocks_localhost()
                        || !(ip.is_loopback()
                            || ip.is_unspecified()
                            || ip.is_unique_local()
                            || ip.is_multicast()
                            || matches!(
                                ip.segments(),
                                [0x2001, 0xdb8, ..]
                                    | [0x3fff, 0..=0x0fff, ..]
                                    | [0xfec0..=0xfeff, ..]
                                    | [0x0100, 0, 0, 0, ..]
                                    | [0x2001, 0..=0x1ff, ..]
                            )))
            }
        }
    }

    pub fn validate_http_url(self, location: &str) -> exn::Result<Url, IoError> {
        let url = Url::parse(location).map_err(|_| IoError::invalid_sql("Invalid HTTP URL"))?;
        if !matches!(url.scheme(), "http" | "https") {
            exn::bail!(IoError::invalid_sql("Expected an HTTP or HTTPS URL"));
        }
        let allowed = url.host_str().is_some_and(|host| {
            let literal = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            literal
                .parse::<IpAddr>()
                .map_or_else(|_| self.allows_name(host), |ip| self.allows_ip(ip))
        });
        if allowed {
            Ok(url)
        } else {
            exn::bail!(IoError::access_denied(
                "HTTP destination is blocked by the location policy"
            ));
        }
    }

    /// Applies the same policy to redirects and the addresses used to connect.
    pub fn configure_client(self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
            .no_proxy()
            .dns_resolver(Arc::new(self))
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if self.validate_http_url(attempt.url().as_str()).is_err() {
                    attempt.error("HTTP redirect destination is blocked by the location policy")
                } else if attempt.previous().len() >= 10 {
                    attempt.error("Too many HTTP redirects")
                } else {
                    attempt.follow()
                }
            }))
    }
}

impl Resolve for HttpUrlPolicy {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = *self;
        Box::pin(async move {
            let denied = || {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "HTTP destination is blocked by the location policy",
                )
            };
            if !policy.allows_name(name.as_str()) {
                return Err(denied().into());
            }
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| policy.allows_ip(addr.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(denied().into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocationPolicy {
    pub local: LocalPathPolicy,
    pub http: HttpUrlPolicy,
}

impl LocationPolicy {
    pub fn confined(roots: Vec<PathBuf>) -> Self {
        Self {
            local: LocalPathPolicy::Confined { roots },
            http: HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback,
        }
    }

    pub fn check_read_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            return Ok(());
        }
        if crate::contains_glob(location) {
            let (root, pattern) = crate::glob_hive::split_glob_root(location);
            if matches!(self.local, LocalPathPolicy::Confined { .. })
                && Path::new(&root)
                    .components()
                    .chain(Path::new(&pattern).components())
                    .any(|part| part == Component::ParentDir)
            {
                exn::bail!(IoError::access_denied("Parent traversal in local glob"));
            }
            return self.local.check_path(Path::new(&root));
        }
        self.local
            .check_path(&crate::local_path_from_location(location)?)
    }

    pub fn check_write_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if !crate::is_remote_uri(location) {
            self.check_local_write_path(
                &crate::local_path_from_location(location)?,
                crate::goose_db::is_goose_location(location),
            )?;
        }
        Ok(())
    }

    pub(crate) fn check_contained_write_path(&self, path: &Path) -> exn::Result<(), IoError> {
        self.check_local_write_path(path, false)
    }

    fn check_local_write_path(
        &self,
        path: &Path,
        allow_goose_root_file: bool,
    ) -> exn::Result<(), IoError> {
        let absolute = absolute_write_path(path)?;
        if absolute
            .symlink_metadata()
            .is_ok_and(|meta| meta.file_type().is_symlink())
        {
            exn::bail!(IoError::access_denied(
                "Local write target cannot be a symlink"
            ));
        }
        let LocalPathPolicy::Confined { roots } = &self.local else {
            return Ok(());
        };
        let resolved = LocalPathPolicy::resolve_path(&absolute)?;
        let contained = |path: &Path| roots.iter().any(|root| path.starts_with(root));
        if allow_goose_root_file && !resolved.is_dir() && roots.contains(&resolved) {
            return Ok(());
        }
        if contained(&resolved) && resolved.parent().is_some_and(contained) {
            let parent = absolute
                .parent()
                .map(LocalPathPolicy::resolve_path)
                .transpose()?;
            if parent.as_deref().is_some_and(contained) {
                return Ok(());
            }
        }
        exn::bail!(IoError::access_denied(
            "Local path or its parent is outside the configured roots"
        ));
    }

    fn check_stdin_and_http(&self, location: &str) -> exn::Result<(), IoError> {
        if crate::is_stdin_location(location) {
            exn::bail!(IoError::invalid_sql(
                "Stdin requires an enabled SQL session"
            ));
        }
        if location.split_once("://").is_some_and(|(scheme, _)| {
            scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
        }) {
            self.http.validate_http_url(location)?;
        }
        Ok(())
    }
}

pub(crate) fn absolute_write_path(path: &Path) -> exn::Result<PathBuf, IoError> {
    // Component iteration removes trailing separators before symlink inspection.
    std::path::absolute(path)
        .map(|absolute| absolute.components().collect())
        .map_err(|_| IoError::access_denied("Cannot resolve local write path safely").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn confined_write_checks_lexical_parent_and_rejects_symlink_targets_with_suffixes() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let allowed = dir.join("allowed");
        let outside = dir.join("outside");
        let target = allowed.join("data");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let outside_link = outside.join("link");
        let inside_link = allowed.join("link");
        for link in [&outside_link, &inside_link] {
            std::os::unix::fs::symlink(&target, link).unwrap();
        }
        let policy = LocationPolicy::confined(vec![allowed.canonicalize().unwrap()]);
        for (path, suffix) in [
            (&allowed, ""),
            (&outside_link, ""),
            (&outside_link, "/"),
            (&inside_link, "/"),
            (&inside_link, "/."),
        ] {
            let location = format!("{}{suffix}", path.display());
            assert_eq!(
                policy.check_write_path(&location).unwrap_err().code,
                goose_ir::ErrorCode::AccessDenied,
                "{location}"
            );
        }
        assert!(policy.check_write_path(target.to_str().unwrap()).is_ok());
        let child_via_allowed_alias = inside_link.join("new.csv");
        assert!(
            policy
                .check_write_path(child_via_allowed_alias.to_str().unwrap())
                .is_ok()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn metadata_destinations_and_loopback_are_blocked_by_policy() {
        let default = HttpUrlPolicy::default();
        let confined = HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
        for url in [
            "http://192.0.0.192",
            "http://[::169.254.169.254]",
            "http://[::ffff:0:169.254.169.254]",
            "http://[2002:a9fe:a9fe::]",
            "http://[64:ff9b::169.254.169.254]",
            "http://169.254.1.2",
            "http://[fe80::1]",
            "http://[fd00:ec2::254]",
            "http://100.100.100.200",
            "http://metadata.google.internal.",
            "http://metadata.goog",
            "http://test.metadata.google.internal.",
            "http://[::ffff:169.254.1.2]",
        ] {
            assert!(default.validate_http_url(url).is_err(), "{url}");
            assert!(confined.validate_http_url(url).is_err(), "{url}");
        }
        for url in [
            "http://10.0.0.1",
            "http://172.16.0.1",
            "http://192.168.1.1",
            "http://100.64.0.1",
            "http://0.1.2.3",
            "http://[::ffff:0.1.2.3]",
            "http://[64:ff9b::10.0.0.1]",
            "http://[fec0::1]",
            "http://198.19.0.1",
            "http://[fc00::1]",
            "http://[fd12::1]",
            "http://[::ffff:10.0.0.1]",
            "http://127.0.0.2",
            "http://[::1]",
            "http://[::ffff:127.0.0.1]",
            "http://localhost.",
            "http://x.localhost",
            "http://0.0.0.0",
            "http://[::]",
        ] {
            assert!(default.validate_http_url(url).is_ok(), "{url}");
            assert!(confined.validate_http_url(url).is_err(), "{url}");
        }
        assert!(confined.validate_http_url("https://example.com").is_ok());
        assert!(
            confined
                .validate_http_url("http://[2001:4860:4860::8888]")
                .is_ok()
        );
    }

    #[cfg(unix)]
    #[test]
    fn confinement_checks_existing_paths_and_creatable_targets() {
        let temp = std::env::temp_dir().join(crate::new_run_id());
        let allowed = temp.join("allowed");
        let other = temp.join("other");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("private.csv"), b"x\n1\n").unwrap();
        std::os::unix::fs::symlink(&other, allowed.join("link")).unwrap();
        let policy = LocationPolicy::confined(vec![allowed.canonicalize().unwrap()]);
        for file in [
            other.join("private.csv"),
            other.join("new.csv"),
            allowed.join("link/private.csv"),
            allowed.join("link/new.csv"),
            allowed.join("missing/../new.csv"),
        ] {
            let location = file.to_str().unwrap();
            assert!(policy.check_read_path(location).is_err(), "{location}");
            assert!(policy.check_write_path(location).is_err(), "{location}");
        }
        assert!(
            policy
                .check_write_path(allowed.join("new.csv").to_str().unwrap())
                .is_ok()
        );
        assert!(
            policy
                .check_read_path(other.join("*.csv").to_str().unwrap())
                .is_err()
        );
        std::fs::remove_dir_all(temp).unwrap();
    }
}
