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

//! Command line entry points for SQL, coordination, and workers.

mod cli;
mod client;
mod config;
mod diagnostic;
mod error;
mod execution_log;
mod job;
mod output;
mod platform;
mod profile;
mod repl;
mod serve;
mod sql;
mod worker;
mod workspace;
mod workspace_tools;

use std::io::IsTerminal;

use crate::cli::Command;
use crate::cli::ConfigCommand;

#[cfg(unix)]
fn raise_file_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: limit points to writable storage of the required type.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        eprintln!(
            "Warning: cannot read file descriptor limit: {}",
            std::io::Error::last_os_error()
        );
        return;
    }
    let previous = limit.rlim_cur;
    let target = limit.rlim_max;
    #[cfg(target_os = "macos")]
    let target = {
        let mut maximum: libc::c_int = 0;
        let mut size = std::mem::size_of_val(&maximum);
        // SAFETY: the read-only sysctl writes one integer to the supplied buffer.
        let rc = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                (&raw mut maximum).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 || maximum <= 0 {
            eprintln!("Warning: could not read kern.maxfilesperproc; keeping inherited file descriptor limit {previous}");
            return;
        }
        target.min(maximum as libc::rlim_t)
    };
    if previous < target {
        limit.rlim_cur = target;
        // SAFETY: limit contains the existing hard limit and the desired soft limit.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
            eprintln!(
                "Warning: cannot raise file descriptor limit from {previous} to {target}: {}",
                std::io::Error::last_os_error()
            );
            return;
        }
    }
    eprintln!(
        "File descriptor limit: soft={}, hard={} (inherited soft={previous})",
        limit.rlim_cur, limit.rlim_max
    );
}

fn main() {
    let cli = match cli::parse_cli_from(std::env::args_os()) {
        Ok(c) => c,
        Err(e) => e.exit(),
    };

    if matches!(&cli.command, Command::Serve(_) | Command::Worker(_)) {
        execution_log::install();
    } else {
        let _ = logforth::starter_log::stderr().try_apply();
    }

    if let Command::Workspace(args) = &cli.command {
        std::process::exit(workspace_tools::run(args));
    }
    if let Command::Profile(args) = &cli.command {
        if let Err(error) = profile::run(args) {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
        return;
    }
    #[cfg(unix)]
    if matches!(cli.command, Command::Serve(_) | Command::Worker(_)) {
        raise_file_limit();
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to create Tokio runtime");

    let exit_code = rt.block_on(async {
        let res = match cli.command {
            Command::Workspace(_) | Command::Profile(_) => {
                unreachable!("handled before runtime startup")
            }
            Command::Job(args) => job::run(args).await,
            Command::Sql(args) => sql::run(args).await,
            Command::Serve(args) => serve::run(*args).await,
            Command::Worker(args) => worker::run(args).await,
            Command::Config(ConfigCommand::Show(opts)) => config::client::ClientSettings::resolve(
                &opts,
                std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
                true,
            )
            .and_then(|settings| settings.show(std::io::stdout().lock())),
        };
        match res {
            Ok(()) => 0,
            Err(e) if e.is_broken_pipe() => 0,
            Err(e) if e.is_interrupted() => 130,
            Err(e) if e.reported => 1,
            Err(e) => {
                eprintln!("error: {e}");
                1
            }
        }
    });

    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}

#[cfg(test)]
#[path = "main_tests.rs"]
mod tests;
