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

use super::check_key;
use super::ident;
use super::AuthMode;
use super::WorkspaceMount;
use super::WorkspaceParseMode;
use super::WorkspacePosture;
use super::WorkspaceSecret;
use super::WorkspaceSpec;
use crate::IoError;

#[derive(Clone, Copy, PartialEq)]
struct Token<'a> {
    text: &'a str,
    offset: usize,
}

struct Parser<'a> {
    input: &'a str,
    end: usize,
    token: Token<'a>,
    posture: WorkspacePosture,
    base_dir: Option<&'a Path>,
}
impl<'a> Parser<'a> {
    fn error_at(&self, offset: usize, message: &str) -> IoError {
        let prefix = &self.input[..offset];
        let line = 1 + prefix.bytes().filter(|b| *b == b'\n').count();
        let col = 1 + prefix.rsplit('\n').next().unwrap_or("").chars().count();
        IoError::invalid_sql(format!("Workspace line {line}, column {col}: {message}"))
    }
    fn error(&self, message: &str) -> IoError {
        self.error_at(self.token.offset, message)
    }
    fn advance(&mut self) -> exn::Result<Token<'a>, IoError> {
        let prev = self.token;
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
        if let Ok(rest) = path.strip_prefix("~") {
            if let Some(home) = goose_ir::GlobalContext::current().home_dir() {
                base = home;
                relative = rest;
            }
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
    fn props(
        &mut self,
        mount: bool,
        kind: &str,
    ) -> exn::Result<(BTreeMap<String, Value>, Option<AuthMode>), IoError> {
        self.expect("{")?;
        let mut values = BTreeMap::new();
        let mut auth = None;
        let mut seen = std::collections::BTreeSet::new();
        let mut aws = None;
        while !self.eat("}")? {
            let key = self.word(false)?;
            if !seen.insert(key.clone()) {
                exn::bail!(self.error("Duplicate property"));
            }
            self.expect("=")?;
            if mount && key == "auth" {
                let expr = self.word(true)?;
                auth = Some(match expr.as_str() {
                    "auth.passthrough" => AuthMode::Passthrough,
                    "auth.oidc_sts" => AuthMode::OidcSts,
                    _ => AuthMode::SecretRef {
                        name: expr
                            .strip_prefix("secret.")
                            .filter(|s| ident(s))
                            .ok_or_else(|| self.error("Expected an authentication reference"))?
                            .to_owned(),
                    },
                });
                continue;
            }
            if matches!(self.token.text, "env" | "file" | "aws_chain") {
                let (op, arg) = self.host_call()?;
                if op == "aws_chain" {
                    if mount || key != "auth" || !matches!(kind, "s3" | "r2" | "aws") {
                        exn::bail!(self.error("aws_chain requires secret auth"));
                    }
                    aws = Some(arg);
                    continue;
                }
                let host = goose_ir::GlobalContext::current();
                let arg = arg.as_deref().unwrap_or_default();
                let v = if op == "env" {
                    host.env_var(arg)
                        .ok_or_else(|| self.error("Undefined environment variable"))?
                } else {
                    const LIMIT: usize = 1 << 20;
                    let path = self.host_path(arg);
                    if !host.host_file_is_regular(&path) {
                        exn::bail!(self.error("Expected a regular host file"));
                    }
                    let bytes = host
                        .read_host_file_limited(&path, LIMIT + 1)
                        .map_err(|_| self.error("Could not read host file"))?;
                    if bytes.len() > LIMIT {
                        exn::bail!(self.error("Host file exceeds 1 MiB"));
                    }
                    std::str::from_utf8(&bytes)
                        .map_err(|_| self.error("Invalid UTF-8 in host file"))?
                        .trim_end_matches(['\r', '\n'])
                        .to_owned()
                };
                if values.insert(key, Value::String(v)).is_some() {
                    exn::bail!(self.error("Duplicate property"));
                }
            } else {
                let value = if self.base_dir.is_some()
                    && !mount
                    && matches!(key.as_str(), "token_file" | "credential_path")
                    && self.token.text.starts_with('"')
                {
                    let raw = self.string()?;
                    Value::String(self.host_path_string(&raw)?)
                } else {
                    self.scalar(true)?
                };
                if values.insert(key, value).is_some() {
                    exn::bail!(self.error("Duplicate property"));
                }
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
            } else {
                let c = crate::aws_credentials::resolve_aws_credentials(profile.as_deref())
                    .map_err(|_| self.error("Could not resolve AWS credentials"))?;
                for (k, v) in [
                    ("key_id", Some(c.access_key_id)),
                    ("secret", Some(c.secret_access_key)),
                    ("session_token", c.session_token),
                    ("region", c.region),
                ] {
                    if let Some(v) = v {
                        if values.insert(k.into(), Value::String(v)).is_some() {
                            exn::bail!(self.error("Duplicate credential field"));
                        }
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
) -> exn::Result<WorkspaceSpec, IoError> {
    let mut p = Parser {
        input,
        end: 0,
        token: Token {
            text: "",
            offset: 0,
        },
        posture,
        base_dir: base_dir.filter(|_| posture == WorkspacePosture::TrustedHost),
    };
    let mut mount_sites = BTreeMap::new();
    p.advance()?;
    while !p.token.text.is_empty() {
        let site = p.token.offset;
        let keyword = p.word(false)?;
        match keyword.as_str() {
            "use" => {
                spec.database = Some(p.word(true)?);
            }
            "set" => {
                let key = p.word(true)?;
                check_key(&key).map_err(|e| p.error_at(site, &e.message))?;
                p.expect("=")?;
                spec.settings.insert(key, p.scalar(true)?);
            }
            "unset" | "unmount" if mode == WorkspaceParseMode::File => {
                exn::bail!(p.error_at(site, "Overlay removal is only valid interactively"))
            }
            "unset" => {
                let key = p.word(true)?;
                check_key(&key).map_err(|e| p.error_at(site, &e.message))?;
                spec.settings.remove(&key);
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
                if mode == WorkspaceParseMode::File && spec.secrets.contains_key(&name) {
                    exn::bail!(p.error_at(site, "Duplicate secret"));
                }
                let (options, _) = p.props(false, &kind)?;
                let item = WorkspaceSecret { kind, options };
                item.compile(&name, posture)
                    .map_err(|e| p.error_at(site, &e.message))?;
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
                if mode == WorkspaceParseMode::File && spec.mounts.contains_key(&name) {
                    exn::bail!(p.error_at(site, "Duplicate mount"));
                }
                let (options, auth) = if p.token.text == "{" {
                    p.props(true, &kind)?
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
    spec.validate(posture).map_err(|e| {
        let site = mount_sites
            .iter()
            .find_map(|(name, site)| e.message.contains(&format!("'{name}'")).then_some(*site))
            .unwrap_or(0);
        p.error_at(site, &e.message)
    })?;
    Ok(spec)
}
