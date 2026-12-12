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

//! One-token lookahead parser shared by Goosefiles and interactive workspace edits.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use serde_json::Value;

use super::AuthMode;
use super::WorkspaceMount;
use super::WorkspaceParseMode;
use super::WorkspacePosture;
use super::WorkspaceSecret;
use super::WorkspaceSpec;
use super::check_key;
use super::ident;
use crate::IoError;

#[derive(Clone, Copy, PartialEq)]
struct Token<'a> {
    text: &'a str,
    offset: usize,
}

/// Property syntax is parsed before any host expression is resolved.
enum Expression {
    Literal(Value),
    Host {
        op: String,
        argument: Option<String>,
    },
    Auth(AuthMode),
}
struct Property {
    key: String,
    span: std::ops::Range<usize>,
    value: Expression,
}

struct Parser<'a> {
    document: Option<&'a mut super::document::Document>,
    input: &'a str,
    end: usize,
    token: Token<'a>,
    posture: WorkspacePosture,
    base_dir: Option<&'a Path>,
}
impl<'a> Parser<'a> {
    fn error_at(&self, offset: usize, message: &str) -> IoError {
        let (line, col) = super::document::position(self.input, offset);
        IoError::invalid_sql(format!("Workspace line {line}, column {col}: {message}"))
    }
    fn error(&self, message: &str) -> IoError {
        self.error_at(self.token.offset, message)
    }
    fn advance(&mut self) -> exn::Result<Token<'a>, IoError> {
        let prev = self.token;
        if !prev.text.is_empty()
            && let Some(doc) = &mut self.document
        {
            doc.tokens.push(prev.offset..prev.offset + prev.text.len());
        }
        let mut rest = &self.input[self.end..];
        loop {
            rest = rest.trim_start();
            if rest.starts_with('#') || rest.starts_with("//") {
                rest = rest.split_once('\n').map_or("", |(_, tail)| tail);
            } else {
                break;
            }
        }
        let start = self.input.len() - rest.len();
        let mut chars = rest.char_indices();
        let len = match chars.next() {
            None => 0,
            Some((_, '"')) => {
                let mut escaped = false;
                let mut stop = None;
                for (i, c) in chars {
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == '"' {
                        stop = Some(i + 1);
                        break;
                    }
                }
                stop.ok_or_else(|| self.error_at(start, "Unterminated string"))?
            }
            Some((_, c)) if "{}=(),[];".contains(c) => 1,
            Some(_) => rest
                .char_indices()
                .find(|(i, c)| {
                    c.is_whitespace() || "{}=(),[];\"#".contains(*c) || rest[*i..].starts_with("//")
                })
                .map_or(rest.len(), |(i, _)| i),
        };
        self.end = start + len;
        self.token = Token {
            text: &rest[..len],
            offset: start,
        };
        Ok(prev)
    }
    fn eat(&mut self, s: &str) -> exn::Result<bool, IoError> {
        if self.token.text == s {
            self.advance()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    fn expect(&mut self, s: &str) -> exn::Result<(), IoError> {
        if !self.eat(s)? {
            exn::bail!(self.error(&format!("Expected '{s}'")));
        }
        Ok(())
    }
    fn word(&mut self, qualified: bool) -> exn::Result<String, IoError> {
        let raw = self.token.text;
        if !(if qualified {
            raw.split('.').all(ident)
        } else {
            ident(raw)
        }) {
            exn::bail!(self.error("Expected identifier"));
        }
        self.advance()?;
        Ok(raw.to_ascii_lowercase())
    }
    fn string(&mut self) -> exn::Result<String, IoError> {
        let text = serde_json::from_str(self.token.text)
            .map_err(|_| self.error("Expected quoted string"))?;
        self.advance()?;
        Ok(text)
    }
    fn scalar(&mut self, allow_list: bool) -> exn::Result<Value, IoError> {
        if allow_list && self.eat("[")? {
            let mut items = Vec::new();
            while !self.eat("]")? {
                items.push(self.scalar(false)?);
                if !self.eat(",")? {
                    self.expect("]")?;
                    break;
                }
            }
            return Ok(Value::Array(items));
        }
        if self.token.text.starts_with('"') {
            return self.string().map(Value::String);
        }
        let v: Value =
            serde_json::from_str(self.token.text).map_err(|_| self.error("Expected scalar"))?;
        if !matches!(v, Value::Number(_) | Value::Bool(_)) {
            exn::bail!(self.error("Expected number, boolean or string"));
        }
        self.advance()?;
        Ok(v)
    }
    fn host_path(&self, raw: &str) -> PathBuf {
        let path = Path::new(raw);
        let Some(base_dir) = self.base_dir else {
            return path.to_owned();
        };
        if raw.is_empty() || path.is_absolute() {
            return path.to_owned();
        }
        let mut base = base_dir.to_owned();
        let mut relative = path.strip_prefix(".").unwrap_or(path);
        if let Ok(rest) = path.strip_prefix("~")
            && let Some(home) = goose_ir::GlobalContext::current().home_dir()
        {
            base = home;
            relative = rest;
        }
        if !relative.as_os_str().is_empty() {
            base.push(relative);
        }
        base
    }

    fn host_path_string(&self, raw: &str) -> exn::Result<String, IoError> {
        self.host_path(raw)
            .into_os_string()
            .into_string()
            .map_err(|_| self.error("Workspace path must be valid UTF-8").into())
    }

    fn host_call(&mut self) -> exn::Result<(String, Option<String>), IoError> {
        if self.posture == WorkspacePosture::RemoteUntrusted {
            exn::bail!(self.error("Host credential references are forbidden in remote workspaces"));
        }
        let op = self.word(false)?;
        self.expect("(")?;
        let arg = if op == "aws_chain" && self.token.text == ")" {
            None
        } else {
            Some(self.string()?)
        };
        self.expect(")")?;
        Ok((op, arg))
    }
    fn properties(&mut self, mount: bool, kind: &str) -> exn::Result<Vec<Property>, IoError> {
        self.expect("{")?;
        let mut seen = std::collections::BTreeSet::new();
        let mut props = Vec::new();
        while !self.eat("}")? {
            let start = self.token.offset;
            let key = self.word(false)?;
            if !seen.insert(key.clone()) {
                exn::bail!(self.error_at(start, "Duplicate property"));
            }
            self.expect("=")?;
            let value = if mount && key == "auth" {
                let expr = self.word(true)?;
                Expression::Auth(match expr.as_str() {
                    "auth.passthrough" => AuthMode::Passthrough,
                    "auth.oidc_sts" => AuthMode::OidcSts,
                    _ => AuthMode::SecretRef {
                        name: expr
                            .strip_prefix("secret.")
                            .filter(|s| ident(s))
                            .ok_or_else(|| {
                                self.error_at(start, "Expected an authentication reference")
                            })?
                            .into(),
                    },
                })
            } else if matches!(self.token.text, "file" | "env" | "aws_chain") {
                let (op, argument) = self.host_call()?;
                if op == "aws_chain"
                    && (mount || key != "auth" || !matches!(kind, "s3" | "r2" | "aws"))
                {
                    exn::bail!(self.error_at(start, "aws_chain requires secret auth"));
                }
                Expression::Host { op, argument }
            } else {
                Expression::Literal(self.scalar(true)?)
            };
            props.push(Property {
                key,
                span: start..self.token.offset,
                value,
            });
        }
        Ok(props)
    }

    fn host_value(&self, op: &str, arg: &str, site: usize) -> exn::Result<String, IoError> {
        let host = goose_ir::GlobalContext::current();
        if op == "env" {
            return host
                .env_var(arg)
                .ok_or_else(|| self.error_at(site, "Undefined environment variable").into());
        }
        const LIMIT: usize = 1 << 20;
        let path = self.host_path(arg);
        if !host.host_file_is_regular(&path) {
            exn::bail!(self.error_at(site, "Expected a regular host file"));
        }
        let bytes = host
            .read_host_file_limited(&path, LIMIT + 1)
            .map_err(|_| self.error_at(site, "Could not read host file"))?;
        if bytes.len() > LIMIT {
            exn::bail!(self.error_at(site, "Host file exceeds 1 MiB"));
        }
        Ok(std::str::from_utf8(&bytes)
            .map_err(|_| self.error_at(site, "Invalid UTF-8 in host file"))?
            .trim_end_matches(['\r', '\n'])
            .into())
    }

    fn props(
        &mut self,
        mount: bool,
        kind: &str,
        name: &str,
    ) -> exn::Result<(BTreeMap<String, Value>, Option<AuthMode>), IoError> {
        let props = self.properties(mount, kind)?;
        let mut values = BTreeMap::new();
        let mut auth = None;
        let mut aws = None;
        for Property { key, span, value } in props {
            if let Some(doc) = &mut self.document {
                doc.lines.insert(span.start);
            }
            let value = match value {
                Expression::Auth(mode) => {
                    auth = Some(mode);
                    continue;
                }
                Expression::Host { op, argument } => {
                    if let Some(doc) = &mut self.document {
                        doc.sources
                            .entry((mount, name.into()))
                            .or_default()
                            .insert(key.clone(), op.clone());
                    }
                    if op == "aws_chain" {
                        aws = Some(argument);
                        continue;
                    }
                    let v = if self.document.is_some() {
                        super::document::deferred_value(&key).to_owned()
                    } else {
                        self.host_value(&op, argument.as_deref().unwrap_or_default(), span.start)?
                    };
                    Value::String(v)
                }
                Expression::Literal(Value::String(raw))
                    if self.base_dir.is_some()
                        && !mount
                        && matches!(key.as_str(), "token_file" | "credential_path") =>
                {
                    Value::String(self.host_path_string(&raw)?)
                }
                Expression::Literal(value) => value,
            };
            values.insert(key, value);
        }
        // The explicit AWS provider checks STS host and region together. When one
        // side is dynamic, validate the known side without assuming a host value.
        if let Some(fields) = self
            .document
            .as_ref()
            .and_then(|doc| doc.sources.get(&(mount, name.into())))
            && !mount
            && aws.is_some()
            && values.contains_key("sources")
        {
            if fields.contains_key("sts_endpoint") {
                values.remove("sts_endpoint");
            } else if fields.contains_key("region")
                && let Some(endpoint) = values.get("sts_endpoint").and_then(Value::as_str)
            {
                let host = reqwest::Url::parse(endpoint)
                    .ok()
                    .and_then(|url| url.host_str().map(str::to_owned))
                    .unwrap_or_default();
                let region = host
                    .strip_prefix("sts.")
                    .and_then(|s| {
                        s.strip_suffix(".amazonaws.com.cn")
                            .or_else(|| s.strip_suffix(".amazonaws.com"))
                    })
                    .unwrap_or(if host.ends_with(".cn") {
                        "cn-north-1"
                    } else {
                        "us-east-1"
                    });
                values.insert("region".into(), Value::String(region.into()));
            }
        }
        if let Some(profile) = aws {
            if values.contains_key("sources") {
                if values.contains_key("provider") || values.contains_key("profile") {
                    exn::bail!(self.error("Duplicate AWS provider or profile"));
                }
                values.insert("auth".into(), Value::String("aws_chain".into()));
                if let Some(profile) = profile {
                    values.insert("profile".into(), Value::String(profile));
                }
            } else if self.document.is_some() {
                if ["key_id", "secret", "session_token"]
                    .iter()
                    .any(|key| values.contains_key(*key))
                {
                    exn::bail!(self.error("Duplicate credential field"));
                }
            } else {
                let c = crate::aws_credentials::resolve_aws_credentials(profile.as_deref())
                    .map_err(|_| self.error("Could not resolve AWS credentials"))?;
                for (k, v) in [
                    ("key_id", Some(c.access_key_id)),
                    ("secret", Some(c.secret_access_key)),
                    ("session_token", c.session_token),
                    ("region", c.region),
                ] {
                    if let Some(v) = v
                        && values.insert(k.into(), Value::String(v)).is_some()
                    {
                        exn::bail!(self.error("Duplicate credential field"));
                    }
                }
            }
        }
        Ok((values, auth))
    }
}

pub(super) fn parse(
    mut spec: WorkspaceSpec,
    input: &str,
    mode: WorkspaceParseMode,
    posture: WorkspacePosture,
    base_dir: Option<&Path>,
    document: Option<&mut super::document::Document>,
    mut layers: Option<&mut super::SessionSettings>,
) -> exn::Result<WorkspaceSpec, IoError> {
    let mut p = Parser {
        document,
        input,
        end: 0,
        token: Token {
            text: "",
            offset: 0,
        },
        posture,
        base_dir: base_dir.filter(|_| posture == WorkspacePosture::TrustedHost),
    };
    let mut secret_sites = BTreeMap::new();
    let mut mount_sites = BTreeMap::new();
    let mut setting_sites = BTreeMap::new();
    let mut use_site = None;
    p.advance()?;
    while !p.token.text.is_empty() {
        let site = p.token.offset;
        if let Some(doc) = &mut p.document {
            doc.lines.insert(site);
        }
        let keyword = p.word(false)?;
        match keyword.as_str() {
            "use" => {
                if mode == WorkspaceParseMode::File && use_site.is_some() {
                    exn::bail!(p.error_at(site, "Duplicate use"));
                }
                use_site = Some(site);
                spec.database = Some(p.word(true)?);
            }
            "set" => {
                let key = p.word(true)?;
                check_key(&key)
                    .map_err(|e| p.error_at(site, &format!("Setting '{key}': {}", e.message)))?;
                if setting_sites.insert(key.clone(), site).is_some()
                    && mode == WorkspaceParseMode::File
                {
                    exn::bail!(p.error_at(site, &format!("Duplicate set '{key}'")));
                }
                p.expect("=")?;
                if let Some(layers) = layers.as_deref_mut() {
                    layers.overrides.insert(key.clone());
                }
                spec.settings.insert(key, p.scalar(true)?);
            }
            "unset" | "unmount" if mode == WorkspaceParseMode::File => {
                exn::bail!(p.error_at(site, "Overlay removal is only valid interactively"))
            }
            "unset" => {
                let key = p.word(true)?;
                check_key(&key)
                    .map_err(|e| p.error_at(site, &format!("Setting '{key}': {}", e.message)))?;
                spec.settings.remove(&key);
                if let Some(layers) = layers.as_deref_mut() {
                    layers.overrides.remove(&key);
                    if let Some(value) = layers.baseline.get(&key) {
                        spec.settings.insert(key, value.clone());
                    }
                }
            }
            "unmount" => {
                let alias = p.word(false)?;
                if spec.mounts.remove(&alias).is_some()
                    && spec.database.as_deref().and_then(|s| s.split('.').next()) == Some(&alias)
                {
                    spec.database = None;
                }
            }
            "secret" => {
                let name = p.word(false)?;
                let kind = p.word(false)?;
                if mode == WorkspaceParseMode::File && secret_sites.contains_key(&name) {
                    exn::bail!(p.error_at(site, "Duplicate secret"));
                }
                let (options, _) = p.props(false, &kind, &name)?;
                let item = WorkspaceSecret { kind, options };
                item.compile(&name, posture)
                    .map_err(|e| p.error_at(site, &e.message))?;
                secret_sites.insert(name.clone(), site);
                spec.secrets.insert(name, item);
            }
            "mount" => {
                let name = p.word(false)?;
                if !ident(p.token.text) {
                    exn::bail!(p.error(&format!(
                        "Expected mount kind {}",
                        crate::mounts::MountKind::EXPECTED
                    )));
                }
                let kind = p.advance()?.text.to_ascii_lowercase();
                let mut uri = p.string()?;
                if p.base_dir.is_some()
                    && matches!(kind.as_str(), "goose" | "directory" | "iceberg")
                    && !crate::is_remote_uri(&uri)
                    && !crate::is_sample_uri(&uri)
                    && !uri
                        .get(..7)
                        .is_some_and(|s| s.eq_ignore_ascii_case("file://"))
                {
                    uri = p.host_path_string(&uri)?;
                }
                if mode == WorkspaceParseMode::File && mount_sites.contains_key(&name) {
                    exn::bail!(p.error_at(site, "Duplicate mount"));
                }
                let (options, auth) = if p.token.text == "{" {
                    p.props(true, &kind, &name)?
                } else {
                    Default::default()
                };
                mount_sites.insert(name.clone(), site);
                spec.mounts.insert(
                    name,
                    WorkspaceMount {
                        kind,
                        uri,
                        options,
                        auth,
                    },
                );
            }
            _ => exn::bail!(p.error_at(site, "Unknown workspace declaration")),
        }
        p.eat(";")?;
    }
    spec.validate_fields(posture).map_err(|e| {
        let site = setting_sites
            .iter()
            .find_map(|(key, site)| e.message.contains(key).then_some(*site))
            .or_else(|| use_site.filter(|_| e.message == "Invalid workspace catalog or namespace"))
            .or_else(|| {
                mount_sites.iter().find_map(|(name, site)| {
                    e.message.contains(&format!("'{name}'")).then_some(*site)
                })
            })
            .unwrap_or(0);
        p.error_at(site, &e.message)
    })?;
    spec.validate_scopes(
        |name| {
            p.document
                .as_ref()
                .and_then(|doc| doc.sources.get(&(false, name.to_owned())))
                .is_some_and(|fields| fields.contains_key("scope"))
        },
        |name| match secret_sites.get(name) {
            Some(&site) => {
                let (line, column) = super::document::position(input, site);
                format!("secret '{name}' at line {line}, column {column}")
            }
            None => format!("secret '{name}'"),
        },
    )?;
    Ok(spec)
}
