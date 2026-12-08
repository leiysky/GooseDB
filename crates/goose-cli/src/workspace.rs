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

use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use goose_io::credentials::StorageCredentials;
use goose_io::secrets::SecretRegistry;
use goose_io::workspace::SessionSettings;
use goose_io::workspace::WorkspaceParseMode;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::OpenDalObjectStore;

use crate::error::CliError;

const MAX_SCRIPT_BYTES: usize = 8 << 20;

pub fn init(path: &Path) -> exn::Result<(), CliError> {
    const STARTER: &str = r#"// Goose workspace. Uncomment a mount to make it available to this session.
// A writable, single-file database:
// mount work goose "./app.goose"
// use work

// A read-only directory of data files:
// mount raw directory "./data" { read_only = true }

// Supply Iceberg REST credentials from the host:
// secret catalog oauth2 {
//   token_url = "https://idp.example.com/oauth/token"
//   client_id = env("GOOSE_CATALOG_CLIENT_ID")
//   client_secret = file("/run/secrets/catalog_client_secret")
// }
// mount lake iceberg_rest "https://catalog.example.com" {
//   warehouse = "production"
//   auth = secret.catalog
// }
"#;
    goose_ir::GlobalContext::current()
        .create_host_file(path, STARTER.as_bytes())
        .map_err(|error| {
            CliError::invalid_arg(format!(
                "Cannot create workspace {}: {error}",
                path.display()
            ))
            .into()
        })
}

pub fn location(
    flag: Option<String>,
    configured: Option<String>,
    discover: bool,
) -> Option<String> {
    flag.or_else(|| crate::config::non_empty_env("GOOSE_WORKSPACE"))
        .or(configured)
        .or_else(|| {
            let host = goose_ir::GlobalContext::current();
            if !discover {
                return None;
            }
            [
                Some(PathBuf::from("Goosefile")),
                host.home_dir()
                    .map(|p| p.join(".config/goose/workspace.goose")),
            ]
            .into_iter()
            .flatten()
            .find(|p| host.host_file_is_regular(p))
            .map(|p| p.to_string_lossy().into_owned())
        })
}

pub async fn load(
    location: Option<&str>,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    let Some(location) = location else {
        return Ok(WorkspaceSpec::default());
    };
    if goose_io::is_remote_uri(location) {
        let credentials = remote_script_credentials(location, posture)?;
        let source = read_remote_script(location, credentials)
            .await
            .map_err(CliError::from_io)?;
        WorkspaceSpec::parse(&source, WorkspaceParseMode::File, posture).map_err(CliError::from_io)
    } else {
        let path = goose_io::local_path_from_location(location).map_err(CliError::from_io)?;
        parse_local_file(&path, posture)
    }
}

fn parse_local_file(
    path: &Path,
    posture: WorkspacePosture,
) -> exn::Result<WorkspaceSpec, CliError> {
    let source = read_local_script(path)?;
    if posture == WorkspacePosture::RemoteUntrusted {
        return WorkspaceSpec::parse(&source, WorkspaceParseMode::File, posture)
            .map_err(CliError::from_io);
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // A host context may supply a workspace whose directory only exists virtually.
    let base_dir = parent
        .canonicalize()
        .or_else(|_| std::path::absolute(parent))
        .unwrap_or_else(|_| parent.to_owned());
    WorkspaceSpec::parse_with_base_dir(&source, WorkspaceParseMode::File, posture, Some(&base_dir))
        .map_err(CliError::from_io)
}

pub fn is_declaration(text: &str) -> bool {
    text.lines()
        .map(str::trim_start)
        .find(|line| !line.is_empty() && !line.starts_with('#') && !line.starts_with("//"))
        .and_then(|line| line.split_whitespace().next())
        .is_some_and(|w| {
            ["use", "set", "secret", "mount", "unmount", "unset"]
                .iter()
                .any(|k| w.eq_ignore_ascii_case(k))
        })
}

pub fn edit(
    text: &str,
    current: &WorkspaceSpec,
    baseline: &WorkspaceSpec,
    layers: &mut SessionSettings,
    posture: WorkspacePosture,
    out: &mut dyn Write,
    apply: impl FnOnce(WorkspaceSpec) -> exn::Result<(), CliError>,
) -> exn::Result<bool, CliError> {
    let text = text.trim().trim_end_matches(';').trim_end();
    // Dot commands match without regard to case, as the REPL dispatcher does.
    let command_args = |name: &str| {
        text.get(..name.len())
            .filter(|prefix| prefix.eq_ignore_ascii_case(name))
            .map(|_| &text[name.len()..])
            .filter(|s| s.is_empty() || s.starts_with(char::is_whitespace))
    };
    if let Some(args) = command_args(".settings") {
        let key = args.trim();
        for (k, v) in &current.settings {
            if key.is_empty() || key == k {
                let source = if layers.overrides.contains(k) {
                    "session"
                } else {
                    "Goosefile"
                };
                writeln!(out, "{k} = {v} ({source})").map_err(crate::repl::output_error)?;
            }
        }
        if (key.is_empty() || key == "stage_execution_mode")
            && posture == WorkspacePosture::TrustedHost
        {
            if !current.settings.contains_key("stage_execution_mode") {
                writeln!(out, "stage_execution_mode = auto (engine default)")
                    .map_err(crate::repl::output_error)?;
            }
        } else if !key.is_empty()
            && key != "stage_execution_mode"
            && !current.settings.contains_key(key)
        {
            writeln!(out, "{key} (no workspace value)").map_err(crate::repl::output_error)?;
        }
    } else if is_declaration(text) {
        apply(
            current
                .edit_session(text, posture, layers)
                .map_err(CliError::from_io)?,
        )?;
    } else if let Some(args) = command_args(".workspace") {
        let args = args.trim();
        let (verb, path) = args
            .split_once(char::is_whitespace)
            .map_or((args, ""), |(verb, path)| (verb, path.trim()));
        match (verb.to_ascii_lowercase().as_str(), path) {
            ("" | "show", "") => {
                writeln!(out, "{}", current.to_redacted_dsl()).map_err(crate::repl::output_error)?
            }
            ("init", path) => {
                let path =
                    crate::repl::expand_path(if path.is_empty() { "Goosefile" } else { path });
                init(&path)?;
                writeln!(out, "Created {}", path.display()).map_err(crate::repl::output_error)?;
            }
            ("reset", "") => {
                apply(baseline.clone())?;
                *layers = SessionSettings {
                    baseline: baseline.settings.clone(),
                    ..Default::default()
                };
            }
            ("load", path) if !path.is_empty() => {
                let path = crate::repl::expand_path(path);
                let spec = parse_local_file(&path, posture)?;
                let base = spec.settings.clone();
                apply(spec)?;
                *layers = SessionSettings {
                    baseline: base,
                    ..Default::default()
                };
            }
            _ => exn::bail!(CliError::invalid_arg(
                "Expected .workspace [show|init [path]|load <file>|reset]"
            )),
        }
    } else {
        return Ok(false);
    }
    Ok(true)
}

pub(crate) fn read_local_script(path: &Path) -> exn::Result<String, CliError> {
    let host = goose_ir::GlobalContext::current();
    if goose_io::is_stdin_location(&path.to_string_lossy()) || !host.host_file_is_regular(path) {
        exn::bail!(CliError::invalid_arg(format!(
            "Workspace is not a regular file: {}",
            path.display()
        )));
    }
    let script = host
        .read_host_file_limited(path, MAX_SCRIPT_BYTES + 1)
        .map_err(|error| {
            CliError::invalid_arg(format!("Cannot read workspace {}: {error}", path.display()))
        })?;
    if script.len() > MAX_SCRIPT_BYTES {
        exn::bail!(CliError::invalid_arg(format!(
            "Workspace {} exceeds 8 MiB",
            path.display()
        )));
    }
    String::from_utf8(script).map_err(|error| {
        CliError::invalid_arg(format!("Cannot read workspace {}: {error}", path.display())).into()
    })
}

fn remote_script_credentials(
    location: &str,
    posture: WorkspacePosture,
) -> exn::Result<StorageCredentials, CliError> {
    if posture == WorkspacePosture::RemoteUntrusted {
        return Ok(StorageCredentials::default());
    }
    let Some(path) = crate::config::non_empty_env("GOOSE_WORKSPACE_AUTH_FILE") else {
        return Ok(StorageCredentials::default());
    };
    let spec = parse_local_file(Path::new(&path), posture)?;
    let mut registry = SecretRegistry::default();
    for (name, definition) in &spec.secrets {
        registry.insert(
            definition
                .compile(name, posture)
                .map_err(CliError::from_io)?,
        );
    }
    let secret = registry
        .for_object_location(location, true)
        .ok_or_else(|| {
            CliError::invalid_arg("Workspace authentication file has no matching scoped secret")
        })?;
    secret
        .storage_credentials(location)
        .map_err(CliError::from_io)
}

async fn read_remote_script(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<String, IoError> {
    let store = OpenDalObjectStore::from_uri(location, credentials)?;
    let len = store.file_len(location).await?;
    if len > MAX_SCRIPT_BYTES as u64 {
        exn::bail!(IoError::invalid_sql("Workspace exceeds 8 MiB"));
    }
    if len == 0 {
        return Ok(String::new());
    }
    let bytes = store.get_range(location, 0, len as usize).await?;
    String::from_utf8(bytes.to_vec())
        .map_err(|_| IoError::invalid_sql("Workspace must be valid UTF-8").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dot_commands_match_without_regard_to_case() {
        let posture = WorkspacePosture::TrustedHost;
        let current =
            WorkspaceSpec::parse(r#"set timezone = "UTC""#, WorkspaceParseMode::File, posture)
                .unwrap();
        let baseline = WorkspaceSpec::default();
        let run = |command: &str| {
            let mut layers = SessionSettings::default();
            let mut out = Vec::new();
            let mut applied = false;
            let handled = edit(
                command,
                &current,
                &baseline,
                &mut layers,
                posture,
                &mut out,
                |_| {
                    applied = true;
                    Ok(())
                },
            );
            handled.map(|handled| (handled, String::from_utf8(out).unwrap(), applied))
        };
        for command in [".SETTINGS", ".Settings timezone", ".settings;"] {
            let (handled, out, applied) = run(command).unwrap();
            assert!(handled && !applied, "{command}");
            assert!(out.starts_with("timezone = "), "{command}: {out}");
        }
        for command in [".WORKSPACE", ".Workspace SHOW", ".workspace show;"] {
            let (handled, out, applied) = run(command).unwrap();
            assert!(handled && !applied, "{command}");
            assert!(out.contains("timezone"), "{command}: {out}");
        }
        let (handled, out, applied) = run(".workspace RESET").unwrap();
        assert!(handled && applied && out.is_empty());
        for command in [
            ".workspace load",
            ".workspace reset now",
            ".workspace show all",
        ] {
            let error = run(command).unwrap_err();
            assert!(
                error.message.starts_with("Expected .workspace"),
                "{command}"
            );
        }
        assert!(!run(".settingsx").unwrap().0);
    }

    #[test]
    fn bootstrap_credentials_are_scoped_to_a_trusted_remote_workspace() {
        let host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_WORKSPACE_AUTH_FILE", "/etc/goose/bootstrap.goose")
            .host_file("/etc/goose/bootstrap.goose", r#"secret bootstrap s3 {scope="s3://config/workspaces" key_id="fixture-id" secret="fixture-key"}"#)
            .build();
        let _guard = host.enter();
        let uri = "s3://config/workspaces/production";
        let credentials = remote_script_credentials(uri, WorkspacePosture::TrustedHost).unwrap();
        assert_eq!(
            credentials.for_location_now(uri).unwrap().config["s3.access-key-id"],
            "fixture-id"
        );
        assert!(remote_script_credentials(
            "s3://other/workspaces/file",
            WorkspacePosture::TrustedHost
        )
        .is_err());
        assert!(
            remote_script_credentials(uri, WorkspacePosture::RemoteUntrusted)
                .unwrap()
                .for_location_now(uri)
                .is_none()
        );
    }
}
