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
mod output;
mod platform;
mod repl;
mod serve;
mod sql;
mod worker;
mod workspace;

use crate::cli::Command;

fn main() {
    let cli = match cli::parse_cli_from(std::env::args_os()) {
        Ok(c) => c,
        Err(e) => e.exit(),
    };

    let _ = logforth::starter_log::stderr().try_apply();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if matches!(&cli.command, Command::Serve(_)) {
        if let Some(limit) = platform::detect_cgroup_memory_limit_bytes() {
            // Bound allocator fragmentation when several blocking threads run large
            // jobs in succession. Preserve any arena count selected by the operator.
            if limit <= 512 * 1024 * 1024
                && config::non_empty_env("MALLOC_ARENA_MAX").is_none()
                && !config::non_empty_env("GLIBC_TUNABLES").is_some_and(|tunables| {
                    tunables
                        .split(':')
                        .any(|setting| setting.starts_with("glibc.malloc.arena_max="))
                })
            {
                // SAFETY: mallopt accepts two integers. No runtime workers exist yet.
                unsafe { libc::mallopt(libc::M_ARENA_MAX, 2) };
            }
            // Let idle job threads release their allocator caches before trimming.
            builder.thread_keep_alive(std::time::Duration::from_secs(1));
        }
    }
    let rt = builder
        .enable_all()
        .build()
        .expect("Failed to create Tokio runtime");

    let exit_code = rt.block_on(async {
        let res = match cli.command {
            Command::Sql(args) => sql::run(args).await,
            Command::Serve(args) => serve::run(*args).await,
            Command::Worker(args) => worker::run(args).await,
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
