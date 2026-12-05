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

//! Standalone local query capture. Sampling happens outside the SQL process.
mod clocks;
mod counters;
pub(crate) mod export;
mod recorder;
mod samples;
mod scheduler;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;

pub(super) use recorder::finish;
pub(super) use recorder::start;

const CAPTURE_DIR: &str = "GOOSE_PROFILE_CAPTURE_DIR";

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// One SQL statement
    #[arg(required_unless_present = "file", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the query from a file
    #[arg(long, short)]
    file: Option<PathBuf>,
    /// New directory for this capture
    #[arg(long)]
    out: PathBuf,
    /// Also write a static vector image of the query timeline and sampled CPU stacks.
    #[arg(long)]
    svg: bool,
    #[arg(long)]
    workspace: Option<PathBuf>,
    #[arg(long)]
    threads: Option<usize>,
    #[arg(long)]
    memory_limit: Option<String>,
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
}

pub(super) fn capture_path() -> Option<PathBuf> {
    goose_ir::GlobalContext::current()
        .env_var_os(CAPTURE_DIR)
        .map(PathBuf::from)
}

pub(crate) fn run(args: &Args) -> io::Result<()> {
    fs::create_dir(&args.out)?;
    let out = args.out.canonicalize()?;
    let exe = std::env::current_exe()?;
    let mut sql_args: Vec<OsString> = ["sql", "--no-config", "--format", "json", "--profile"]
        .map(Into::into)
        .into();
    match &args.workspace {
        Some(path) => sql_args.extend(["--workspace".into(), path.into()]),
        None => sql_args.push("--no-workspace".into()),
    }
    if let Some(count) = args.threads {
        sql_args.extend(["--threads".into(), count.to_string().into()]);
    }
    if let Some(limit) = &args.memory_limit {
        sql_args.extend(["--memory-limit".into(), limit.into()]);
    }
    if let Some(scratch) = &args.scratch_dir {
        sql_args.extend(["--scratch-dir".into(), scratch.into()]);
    }
    if let Some(file) = &args.file {
        sql_args.extend(["--file".into(), file.as_os_str().to_owned()]);
    } else if let Some(sql) = &args.sql {
        sql_args.extend(["--command".into(), sql.into()]);
    }
    let cpu = out.join("cpu.json");
    let mut cmd;
    if cfg!(target_os = "linux") {
        // A VM may advertise cycles while counting none. cpu-clock samples
        // on-CPU stacks without relying on the virtual PMU.
        cmd = Command::new("perf");
        cmd.args([
            "record",
            "-q",
            "--timestamp-boundary",
            "-k",
            "mono",
            "-F",
            "199",
            "-e",
            "cpu-clock:u",
            "--call-graph",
            "dwarf,8192",
            "-o",
        ])
        .arg(out.join("cpu.data"))
        .arg("--");
    } else if cfg!(target_os = "macos") {
        cmd = Command::new("samply");
        cmd.args([
            "record",
            "--save-only",
            "--unstable-presymbolicate",
            "--rate",
            "199",
            "-o",
        ])
        .arg(&cpu)
        .arg("--");
    } else {
        return Err(io::Error::other("CPU sampling requires Linux or macOS"));
    }
    let status = cmd
        .arg(exe)
        .args(&sql_args)
        .env(CAPTURE_DIR, &out)
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_CONNECTION")
        .env_remove("GOOSE_CONFIG")
        .stdout(Stdio::from(fs::File::create(out.join("result.json"))?))
        .status()?;
    if !status.success() || !out.join("trace.json").is_file() {
        return Err(io::Error::other(format!(
            "query capture did not complete (sampler {status})"
        )));
    }
    if cfg!(target_os = "linux") {
        let status = Command::new("samply")
            .args(["import", "--save-only", "--unstable-presymbolicate", "-o"])
            .arg(&cpu)
            .arg(out.join("cpu.data"))
            .status()?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "converting CPU samples failed ({status})"
            )));
        }
    }
    samples::clip(&out)?;
    export::capture_report(&out, args.svg)?;
    eprintln!("Offline report: {}", out.join("profile.html").display());
    eprintln!(
        "Timeline: {}\nCPU flame graph: samply load {}",
        out.join("trace.json").display(),
        cpu.display()
    );
    Ok(())
}
