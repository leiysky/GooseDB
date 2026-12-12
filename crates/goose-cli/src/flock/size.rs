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

//! Shared size catalog and capacity checks for CLI and Python Flocks.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::cli::FlockArgs;
use crate::config::ByteSize;
use crate::error::CliError;
use crate::output::stdout_line;

// XS starts at four execution threads. Each step doubles both limits.
const XS_THREADS: usize = 4;
const BYTES_PER_THREAD: usize = 4 << 30;
const LABELS: [&str; 7] = ["XS", "S", "M", "L", "XL", "2XL", "4XL"];

#[derive(Clone, Copy, Debug, Serialize)]
pub(super) struct Size {
    pub(super) cpu: usize,
    pub(super) memory_bytes: usize,
}

fn presets() -> impl Iterator<Item = (&'static str, Size)> {
    LABELS.into_iter().enumerate().map(|(i, label)| {
        let cpu = XS_THREADS << i;
        (
            label,
            Size {
                cpu,
                memory_bytes: cpu * BYTES_PER_THREAD,
            },
        )
    })
}

impl Size {
    fn parse(value: &str) -> exn::Result<Self, CliError> {
        if let Some((_, size)) = presets().find(|(name, _)| name.eq_ignore_ascii_case(value)) {
            return Ok(size);
        }
        if let Some((cpu, memory)) = value.split_once(':')
            && let Ok(cpu) = cpu.parse::<usize>()
            && cpu > 0
        {
            let memory_bytes = memory
                .parse::<ByteSize>()
                .map_err(exn::Exn::new)?
                .as_usize()?;
            if memory_bytes > 0 {
                return Ok(Self { cpu, memory_bytes });
            }
        }
        exn::bail!(CliError::invalid_arg(
            "Expected a Flock size from 'goose config sizes' or CPU:MEMORY such as 2:4GiB"
        ))
    }

    fn max_nodes(self, cores: usize, bytes: Option<usize>) -> usize {
        (cores / self.cpu).min(bytes.map_or(usize::MAX, |n| n / self.memory_bytes))
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct LocalConfig {
    pub(super) size: Size,
    pub(super) max_nodes: usize,
}

impl LocalConfig {
    pub(crate) fn resolve(args: &FlockArgs) -> exn::Result<Option<Self>, CliError> {
        let Some(name) = args.size.as_deref() else {
            return Ok(None);
        };
        let size = Size::parse(name)?;
        let max_nodes = args.max_nodes.map_or(1, |v| v.get());
        let host = goose_ir::GlobalContext::current();
        let capacity = size.max_nodes(host.available_parallelism(), host.memory_capacity_bytes());
        if max_nodes > capacity {
            exn::bail!(CliError::invalid_arg(format!(
                "Requested {max_nodes} × {name} exceeds local capacity ({capacity} nodes of this size). Use 'goose config sizes' or a smaller CPU:MEMORY"
            )));
        }
        Ok(Some(Self { size, max_nodes }))
    }
}

pub(crate) fn show_sizes(json: bool, args: &FlockArgs) -> exn::Result<(), CliError> {
    let host = goose_ir::GlobalContext::current();
    let cores = host.available_parallelism();
    let bytes = host.memory_capacity_bytes();
    let resolved = LocalConfig::resolve(args)?;
    if json {
        let sizes = presets()
            .filter(|(_, s)| s.max_nodes(cores, bytes) > 0)
            .collect::<BTreeMap<_, _>>();
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "sizes": sizes, "resolved": resolved, "cpu": cores, "memory_bytes": bytes
            })
        ));
    }
    if let Some(spec) = resolved {
        return stdout_line(format_args!(
            "{} node(s) max, {} threads and {} bytes per node",
            spec.max_nodes, spec.size.cpu, spec.size.memory_bytes
        ));
    }
    stdout_line(format_args!("SIZE   CPU   MEMORY   MAX LOCAL NODES"))?;
    for (name, size) in presets() {
        stdout_line(format_args!(
            "{name:<4} {:>5} {:>5} GiB   {}",
            size.cpu,
            size.memory_bytes >> 30,
            size.max_nodes(cores, bytes)
        ))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_counts_whole_nodes_and_uses_both_limits() {
        let size = Size::parse("s").unwrap();
        assert_eq!(size.cpu, 8);
        assert_eq!(size.memory_bytes, 32 << 30);
        assert_eq!(size.max_nodes(16, Some(63 << 30)), 1);
        assert_eq!(size.max_nodes(7, Some(64 << 30)), 0);
        assert_eq!(size.max_nodes(16, None), 2);
        assert_eq!(Size::parse("4XL").unwrap().memory_bytes, 1 << 40);
        assert_eq!(Size::parse("2:512MiB").unwrap().memory_bytes, 512 << 20);
        for bad in ["XXL", "0:4GiB", "1:0", "1:", "1:4bags"] {
            assert!(Size::parse(bad).is_err());
        }
    }
}
