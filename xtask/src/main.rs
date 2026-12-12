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

mod policy;

use std::env;
use std::process::Command;
use std::process::ExitCode;

fn run(program: &str, args: &[&str]) -> Result<(), String> {
    eprintln!("> {program} {}", args.join(" "));
    let status = Command::new(program)
        .args(args)
        .status()
        .map_err(|e| format!("{program}: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("{program} exited with {status}"))
    }
}

fn lint(fix: bool) -> Result<(), String> {
    let mut clippy = vec!["clippy", "--workspace", "--all-targets", "--all-features"];
    if fix {
        clippy.extend(["--fix", "--allow-dirty", "--allow-staged", "--allow-no-vcs"]);
    }
    clippy.extend(["--", "-D", "warnings"]);
    run("cargo", &clippy)?;
    let mut fmt = vec!["+nightly", "fmt", "--all"];
    if !fix {
        fmt.extend(["--", "--check"]);
    }
    run("cargo", &fmt)?;
    run(
        "taplo",
        if fix {
            &["format"]
        } else {
            &["format", "--check"]
        },
    )?;
    run("typos", &[])?;
    run("hawkeye", &[if fix { "format" } else { "check" }])?;
    run(
        "cargo",
        &[
            "deny",
            "--all-features",
            "check",
            "advisories",
            "licenses",
            "bans",
            "sources",
        ],
    )?;
    policy::check()
}

fn execute() -> Result<(), String> {
    env::set_current_dir(env!("CARGO_WORKSPACE_DIR")).map_err(|e| e.to_string())?;
    let args: Vec<String> = env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["check", rest @ ..] => {
            let mut cmd = vec!["check", "--workspace", "--all-targets"];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["test", rest @ ..] => {
            let mut cmd = vec!["test", "--workspace"];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["lint"] => lint(false),
        ["lint", "--fix"] => lint(true),
        ["policy"] => policy::check(),
        ["tpchgen", rest @ ..] => {
            let mut cmd = vec![
                "run",
                "--release",
                "-p",
                "goose-io",
                "--example",
                "tpchgen",
                "--",
            ];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["bench", rest @ ..] => {
            let mut cmd = vec![
                "run",
                "--release",
                "-p",
                "goose-bench",
                "--bin",
                "goose-bench",
                "--",
            ];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["-h" | "--help"] => {
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

const USAGE: &str = "Usage: cargo x check [args...] | test [args...] | lint [--fix] | policy | bench [args...] | tpchgen [args...]";

fn main() -> ExitCode {
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
