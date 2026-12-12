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

use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use clap::Args;
use clap::Subcommand;
use clap::ValueEnum;
use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::document::Document;
use serde_json::json;

#[derive(Debug, Subcommand)]
pub enum Tools {
    /// Validate declarations without opening mounts or resolving credentials
    Check(Inspect),
    /// List declared settings, mounts and credential sources
    Plan(Inspect),
    /// Format the Goosefile on stdout
    Fmt {
        #[arg(default_value = "Goosefile")]
        file: PathBuf,
        /// Exit with status 1 if formatting would change the file
        #[arg(long, conflicts_with = "write")]
        check: bool,
        /// Atomically update the target of the file
        #[arg(long)]
        write: bool,
    },
}
#[derive(Debug, Args)]
pub struct Inspect {
    #[arg(default_value = "Goosefile")]
    file: PathBuf,
    #[arg(long, value_enum, default_value = "trusted")]
    posture: Posture,
    #[arg(long, value_enum, default_value = "text")]
    format: Format,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Posture {
    Trusted,
    Remote,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Format {
    Text,
    Json,
}

fn rewrite(path: &Path, text: &str) -> io::Result<()> {
    let target = std::fs::canonicalize(path)?;
    let mode = std::fs::metadata(&target)?.permissions();
    let mut tmp =
        tempfile::NamedTempFile::new_in(target.parent().ok_or(io::ErrorKind::InvalidInput)?)?;
    tmp.write_all(text.as_bytes())?;
    tmp.as_file().set_permissions(mode)?;
    tmp.persist(target)?;
    Ok(())
}

/// Prints a diagnostic and returns `status`, or 2 when the diagnostic cannot be written.
/// A reader that closes the pipe early still observes the validation status.
fn report(file: &Path, format: Format, message: &str, status: i32) -> i32 {
    let written = match format {
        Format::Text => writeln!(io::stderr().lock(), "{}: {message}", file.display()),
        Format::Json => {
            let site = message
                .strip_prefix("Workspace line ")
                .and_then(|s| s.split_once(": "))
                .and_then(|(prefix, _)| prefix.split_once(", column "))
                .and_then(|(l, c)| Some((l.parse::<usize>().ok()?, c.parse::<usize>().ok()?)));
            writeln!(
                io::stdout().lock(),
                "{}",
                json!({"file":file,"valid":false,"diagnostics":[{"message":message,"line":site.map(|p|p.0),"column":site.map(|p|p.1)}]})
            )
        }
    };
    match written {
        Ok(()) => status,
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => status,
        Err(_) => 2,
    }
}

pub fn run(args: &Tools) -> i32 {
    let (file, posture, format) = match args {
        Tools::Plan(opts) | Tools::Check(opts) => (&opts.file, opts.posture, opts.format),
        Tools::Fmt { file, .. } => (file, Posture::Trusted, Format::Text),
    };
    let posture = match posture {
        Posture::Trusted => WorkspacePosture::TrustedHost,
        Posture::Remote => WorkspacePosture::RemoteUntrusted,
    };
    let input = match crate::workspace::read_local_script(file) {
        Ok(input) => input,
        Err(err) => return report(file, format, &err.message, 2),
    };
    let inspection = match Document::inspect(&input, posture) {
        Ok(doc) => doc,
        Err(e) => return report(file, format, &e.message, 1),
    };
    let output = match args {
        Tools::Fmt { check: true, .. } => return i32::from(input != inspection.formatted),
        Tools::Fmt { write: true, .. } => {
            if input != inspection.formatted
                && let Err(err) = rewrite(file, &inspection.formatted)
            {
                eprintln!("{}: {err}", file.display());
                return 2;
            }
            return 0;
        }
        Tools::Fmt { .. } => inspection.formatted,
        Tools::Check(_) => match format {
            Format::Text => format!("{}: OK\n", file.display()),
            Format::Json => format!("{}\n", json!({"file":file,"valid":true,"diagnostics":[]})),
        },
        Tools::Plan(_) => match format {
            Format::Json => format!("{}\n", json!(inspection.plan)),
            Format::Text => plan_text(&inspection.plan),
        },
    };
    match io::stdout().lock().write_all(output.as_bytes()) {
        Ok(()) => 0,
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => 0,
        Err(e) => {
            eprintln!("{e}");
            2
        }
    }
}

fn plan_text(plan: &goose_io::workspace::document::Plan) -> String {
    use std::fmt::Write as _;
    let mut text = String::new();
    writeln!(
        text,
        "Default database: {}",
        plan.database.as_deref().unwrap_or("(session default)")
    )
    .unwrap();
    for (key, value) in &plan.settings {
        writeln!(text, "set {key} = {value}").unwrap();
    }
    for mount in &plan.mounts {
        writeln!(
            text,
            "mount {}  {}  {}  auth={}",
            mount.name, mount.kind, mount.uri, mount.auth
        )
        .unwrap();
        writeln!(
            text,
            "  tables: {}",
            mount
                .tables
                .as_ref()
                .map_or_else(|| "runtime discovery".into(), |names| names.join(", "))
        )
        .unwrap();
        if !mount.deferred_fields.is_empty() {
            writeln!(
                text,
                "  runtime determined: {}",
                mount.deferred_fields.join(", ")
            )
            .unwrap();
        }
    }
    for secret in &plan.secrets {
        writeln!(
            text,
            "secret {}  {}  scope={}  sources={}",
            secret.name,
            secret.kind,
            secret.scope.as_deref().unwrap_or("(unscoped)"),
            secret.sources.join(" -> ")
        )
        .unwrap();
        if !secret.deferred_fields.is_empty() {
            writeln!(
                text,
                "  runtime determined: {}",
                secret.deferred_fields.join(", ")
            )
            .unwrap();
        }
    }
    text
}
