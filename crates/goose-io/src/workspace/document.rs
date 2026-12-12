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

//! Offline inspection of Goosefile source. Token spans refer to the original UTF-8 bytes.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ops::Range;

use serde::Serialize;
use serde_json::Value;

use super::AuthMode;
use super::WorkspaceParseMode;
use super::WorkspacePosture;
use super::WorkspaceSpec;
use super::parser;
use crate::IoError;

#[derive(Default)]
pub struct Document {
    pub(super) tokens: Vec<Range<usize>>,
    pub(super) lines: BTreeSet<usize>,
    pub(super) sources: BTreeMap<(bool, String), BTreeMap<String, String>>,
}

// Witness values exercise property shape and compatibility checks without evaluation.
// The plan reports these expressions as deferred and never exposes the witnesses.
pub(super) fn deferred_value(field: &str) -> &'static str {
    match field {
        "endpoint" => "https://s3.oss-cn-hangzhou.aliyuncs.com",
        "token_url" | "oauth2_server_uri" | "token_exchange_uri" | "sts_endpoint" => {
            "https://example.invalid/"
        }
        "scope" => "s3://deferred/",
        "url_style" => "virtual",
        "refresh_before" | "duration" => "1h",
        "read_only" => "true",
        "max_inflight_reads" | "scale_factor" | "sf" | "seed" => "1",
        _ => "deferred",
    }
}

#[derive(Serialize)]
pub struct Plan {
    pub database: Option<String>,
    pub settings: BTreeMap<String, Value>,
    pub mounts: Vec<PlannedMount>,
    pub secrets: Vec<PlannedSecret>,
}

#[derive(Serialize)]
pub struct PlannedMount {
    pub name: String,
    pub kind: String,
    pub uri: String,
    pub auth: String,
    /// None means the mount must be opened to discover its tables.
    pub tables: Option<Vec<String>>,
    pub deferred_fields: Vec<String>,
}

#[derive(Serialize)]
pub struct PlannedSecret {
    pub name: String,
    pub kind: String,
    pub scope: Option<String>,
    pub sources: Vec<String>,
    pub deferred_fields: Vec<String>,
}

pub struct Inspection {
    pub plan: Plan,
    pub formatted: String,
}

impl Document {
    pub fn inspect(input: &str, posture: WorkspacePosture) -> exn::Result<Inspection, IoError> {
        let mut doc = Self::default();
        let spec = parser::parse(
            WorkspaceSpec::default(),
            input,
            WorkspaceParseMode::File,
            posture,
            None,
            Some(&mut doc),
            None,
        )?;
        let mut secrets = Vec::new();
        let mut registry = crate::secrets::SecretRegistry::default();
        let mut dynamic_scopes = false;
        for (name, secret) in &spec.secrets {
            let expressions = doc.sources.get(&(false, name.clone()));
            let deferred = |key: &str| expressions.is_some_and(|fields| fields.contains_key(key));
            let scope = secret.options.get("scope").and_then(Value::as_str);
            let mut sources: Vec<String> = secret
                .options
                .get("sources")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            if !secret.options.contains_key("sources") {
                if deferred("auth") {
                    sources.push("aws_chain".into());
                }
                for key in secret.options.keys() {
                    let source = match key.as_str() {
                        "token_file" | "credential_path" => "file",
                        "key_id" | "secret" | "session_token" | "token" | "client_id"
                        | "client_secret" | "account_name" | "sas_token" => expressions
                            .and_then(|fields| fields.get(key))
                            .map(String::as_str)
                            .unwrap_or("config"),
                        _ => continue,
                    };
                    if !sources.iter().any(|existing| existing == source) {
                        sources.push(source.into());
                    }
                }
            }
            if sources.is_empty() {
                sources.push("config".into());
            }
            if deferred("scope") {
                dynamic_scopes = true;
            } else {
                registry.insert(secret.compile(name, posture)?);
            }
            secrets.push(PlannedSecret {
                name: name.clone(),
                kind: secret.kind.clone(),
                scope: if deferred("scope") {
                    Some("runtime determined".into())
                } else {
                    scope.map(str::to_owned)
                },
                sources,
                deferred_fields: expressions
                    .into_iter()
                    .flat_map(|m| m.keys().cloned())
                    .collect(),
            });
        }
        let mut mounts = Vec::new();
        for (name, mount) in &spec.mounts {
            if mount.compute().is_some() {
                mounts.push(PlannedMount {
                    name: name.clone(),
                    kind: mount.kind.clone(),
                    uri: mount.uri.clone(),
                    auth: "connection".into(),
                    tables: None,
                    deferred_fields: Vec::new(),
                });
                continue;
            }
            let auth = match &mount.auth {
                Some(AuthMode::SecretRef { name }) => format!("secret.{name}"),
                Some(AuthMode::Passthrough) => "auth.passthrough".into(),
                Some(AuthMode::OidcSts) => "auth.oidc_sts".into(),
                None if dynamic_scopes => "runtime determined".into(),
                None => registry
                    .for_object_location(&mount.uri, posture == WorkspacePosture::RemoteUntrusted)
                    .map_or_else(
                        || "default".into(),
                        |secret| format!("secret.{}", secret.metadata().name),
                    ),
            };
            let compiled = mount.compile(name, posture, &crate::LocationPolicy::default())?;
            mounts.push(PlannedMount {
                name: name.clone(),
                kind: mount.kind.clone(),
                uri: crate::redact_uri(&mount.uri),
                auth,
                tables: compiled
                    .sample()
                    .map(|s| s.dataset.tables().iter().map(|s| s.to_string()).collect()),
                deferred_fields: doc
                    .sources
                    .get(&(true, name.clone()))
                    .into_iter()
                    .flat_map(|m| m.keys().cloned())
                    .collect(),
            });
        }
        Ok(Inspection {
            plan: Plan {
                database: spec.database,
                settings: spec.settings,
                mounts,
                secrets,
            },
            formatted: doc.format(input),
        })
    }

    fn format(&self, input: &str) -> String {
        let mut out = String::new();
        let mut end = 0;
        let mut prev = "";
        let mut indent = 0;
        for span in &self.tokens {
            let token = &input[span.clone()];
            trivia(&input[end..span.start], &mut out, indent);
            if token == "}" {
                indent = 0;
            }
            if (self.lines.contains(&span.start) || token == "}")
                && !out.ends_with('\n')
                && !out.is_empty()
            {
                out.push('\n');
            }
            if out.ends_with('\n') {
                out.push_str(&" ".repeat(indent));
            } else if !out.is_empty()
                && !matches!(token, ")" | "]" | "," | ";" | "(")
                && !matches!(prev, "(" | "[")
            {
                out.push(' ');
            }
            out.push_str(token);
            if token == "{" {
                indent = 2;
            }
            prev = token;
            end = span.end;
        }
        trivia(&input[end..], &mut out, indent);
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out
    }
}

pub(super) fn position(input: &str, byte: usize) -> (usize, usize) {
    let prefix = &input[..byte];
    let line = 1 + prefix.bytes().filter(|b| *b == b'\n').count();
    let column = 1 + prefix.rsplit('\n').next().unwrap_or("").chars().count();
    (line, column)
}

fn trivia(gap: &str, out: &mut String, indent: usize) {
    for (i, line) in gap.split('\n').enumerate() {
        let text = line.trim();
        if text.is_empty() {
            continue;
        }
        if i == 0 && !out.is_empty() && !out.ends_with('\n') {
            out.push(' ');
        } else {
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            out.push_str(&" ".repeat(indent));
        }
        out.push_str(text);
        out.push('\n');
    }
}

#[cfg(test)]
mod tests {
    use super::WorkspacePosture::RemoteUntrusted;
    use super::WorkspacePosture::TrustedHost;
    use super::*;

    #[test]
    fn scope_resolution_uses_components_and_reports_both_conflict_sites() {
        let input = r#"secret wide s3 {scope="s3://logs/d"}
secret narrow aws {scope="s3a://logs/d/v1"}
mount versions directory "s3://logs/d/v1/files"
mount other directory "s3://logs/d/v10""#;
        let plan = Document::inspect(input, TrustedHost).unwrap().plan;
        assert_eq!(plan.mounts[0].auth, "secret.wide");
        assert_eq!(plan.mounts[1].auth, "secret.narrow");
        let err = Document::inspect(
            &input.replace("s3a://logs/d/v1", "s3a://logs/d/"),
            TrustedHost,
        )
        .err()
        .unwrap();
        assert!(
            err.message.contains("line 1") && err.message.contains("line 2"),
            "{}",
            err.message
        );
    }

    #[test]
    fn unscoped_catalog_credentials_remain_addressable_by_name() {
        let dsl = r#"secret a bearer {token="one"}
secret b bearer {token="two"}
mount first iceberg_rest "https://a.example" {auth=secret.a}
mount second iceberg_rest "https://b.example" {auth=secret.b}"#;
        let plan = Document::inspect(dsl, TrustedHost).unwrap().plan;
        assert_eq!(plan.mounts[0].auth, "secret.a");
        assert_eq!(plan.mounts[1].auth, "secret.b");
        let spec = WorkspaceSpec::parse(dsl, WorkspaceParseMode::File, TrustedHost).unwrap();
        WorkspaceSpec::from_remote_json(serde_json::to_value(spec).unwrap()).unwrap();
    }

    #[test]
    fn resolved_scope_conflicts_are_checked_in_files_and_remote_json() {
        let context = goose_ir::GlobalContext::isolated()
            .env("A", "s3://logs/data")
            .env("B", "s3a://logs/data/")
            .build();
        let _guard = context.enter();
        let dsl = "secret a s3 {scope=env(\"A\")}\nsecret b aws {scope=env(\"B\")}";
        Document::inspect(dsl, TrustedHost).unwrap();
        let file = WorkspaceSpec::parse(dsl, WorkspaceParseMode::File, TrustedHost).unwrap_err();
        let json = WorkspaceSpec::from_remote_json(serde_json::json!({"secrets": {
            "a": {"kind": "s3", "scope": "s3://logs/data"},
            "b": {"kind": "aws", "scope": "s3a://logs/data/"}
        }}))
        .unwrap_err();
        for diagnostic in [file, json] {
            assert!(diagnostic.message.contains("scope conflict"));
            assert!(diagnostic.message.contains("secret 'a'"));
            assert!(diagnostic.message.contains("secret 'b'"));
        }
    }

    #[test]
    fn oss_policy_is_applied_offline() {
        let input = r#"secret analytics s3 {auth=aws_chain() sources=["aliyun_ecs"] endpoint="https://s3.oss-cn-hangzhou.aliyuncs.com"}"#;
        let plan = Document::inspect(input, TrustedHost).unwrap().plan;
        assert_eq!(plan.secrets[0].sources, ["aliyun_ecs"]);
        let dynamic = input.replace(
            r#""https://s3.oss-cn-hangzhou.aliyuncs.com""#,
            r#"env("OFFLINE_ENDPOINT")"#,
        );
        let plan = Document::inspect(&dynamic, TrustedHost).unwrap().plan;
        assert_eq!(plan.secrets[0].sources, ["aliyun_ecs"]);
        assert!(
            plan.secrets[0]
                .deferred_fields
                .iter()
                .any(|field| field == "endpoint")
        );
        assert!(
            !serde_json::to_string(&plan)
                .unwrap()
                .contains("OFFLINE_ENDPOINT")
        );
        assert!(Document::inspect(input, RemoteUntrusted).is_err());
        assert!(Document::inspect(&input.replace("s3.oss-", "oss-"), TrustedHost).is_err());
    }

    #[test]
    fn remote_catalog_binding_is_an_offline_client_declaration() {
        let dsl = r#"mount prod remote "sg""#;
        let plan = Document::inspect(dsl, WorkspacePosture::TrustedHost)
            .unwrap()
            .plan;
        assert_eq!(plan.mounts[0].uri, "sg");
        assert_eq!(plan.mounts[0].auth, "connection");
        assert!(Document::inspect(dsl, WorkspacePosture::RemoteUntrusted).is_err());
        for invalid in [
            r#"mount prod remote "https://example.com""#,
            r#"mount prod remote "sg" { token = "credential" }"#,
            r#"mount prod remote "sg" { auth = secret.lake }"#,
            r#"mount sample remote "sg""#,
        ] {
            assert!(
                Document::inspect(invalid, WorkspacePosture::TrustedHost).is_err(),
                "{invalid}"
            );
        }
    }
}
