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

use std::collections::BTreeMap;
use std::io::Write;
use std::io::{self};

use serde::Deserialize;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct Chart {
    pub(super) title: &'static str,
    pub(super) unit: &'static str,
    pub(super) extent: f64,
    pub(super) lanes: Vec<Lane>,
}

#[derive(Default, Serialize)]
pub(super) struct Lane {
    pub(super) name: String,
    pub(super) bars: Vec<Bar>,
}

#[derive(Default, Serialize)]
pub(super) struct Bar {
    pub(super) start: f64,
    pub(super) width: f64,
    pub(super) label: String,
    pub(super) category: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) details: Option<super::timeline::Details>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) bucket: Option<super::timeline::Bucket>,
}

#[derive(Deserialize)]
pub(super) struct CpuProfile {
    #[serde(default)]
    libs: Vec<Library>,
    threads: Vec<Thread>,
}

#[derive(Deserialize)]
struct Library {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Thread {
    pid: Option<serde_json::Value>,
    samples: Samples,
    stack_table: Stacks,
    frame_table: Frames,
    func_table: Functions,
    #[serde(default)]
    resource_table: Resources,
    string_array: Vec<String>,
}

#[derive(Deserialize)]
struct Samples {
    stack: Vec<Option<usize>>,
    weight: Option<Vec<usize>>,
}
#[derive(Deserialize)]
struct Stacks {
    prefix: Vec<Option<usize>>,
    frame: Vec<usize>,
}
#[derive(Deserialize)]
struct Frames {
    func: Vec<usize>,
}
#[derive(Deserialize)]
struct Functions {
    name: Vec<usize>,
    #[serde(default)]
    resource: Vec<i64>,
}

#[derive(Default, Deserialize)]
struct Resources {
    #[serde(default)]
    lib: Vec<Option<i64>>,
}

#[derive(Default)]
struct Node {
    count: usize,
    children: BTreeMap<String, Node>,
}

pub(super) fn flame(cpu: CpuProfile, pid: u64) -> io::Result<Chart> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid CPU sample stack");
    let mut root = Node::default();
    for thread in cpu.threads {
        if thread
            .pid
            .as_ref()
            .is_some_and(|value| crate::profile::samples::parse_samply_id(value) != Some(pid))
        {
            return Err(io::Error::other("cpu.json belongs to a different process"));
        }
        let function_names = thread
            .func_table
            .name
            .iter()
            .enumerate()
            .map(|(i, name)| {
                let name = thread.string_array.get(*name).ok_or_else(invalid)?;
                let library = thread
                    .func_table
                    .resource
                    .get(i)
                    .and_then(|r| usize::try_from(*r).ok())
                    .and_then(|r| thread.resource_table.lib.get(r).copied().flatten())
                    .and_then(|lib| usize::try_from(lib).ok())
                    .and_then(|lib| cpu.libs.get(lib));
                Ok::<_, io::Error>(match library {
                    Some(lib) => format!("{} · {name}", lib.name),
                    None => name.clone(),
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        if thread
            .samples
            .weight
            .as_ref()
            .is_some_and(|w| w.len() != thread.samples.stack.len())
        {
            return Err(invalid());
        }
        let mut counts = BTreeMap::new();
        for (i, sample) in thread.samples.stack.into_iter().enumerate() {
            if let Some(index) = sample {
                let weight = thread.samples.weight.as_ref().map_or(1, |w| w[i]);
                if weight > 0 {
                    *counts.entry(index).or_insert(0usize) += weight;
                }
            }
        }
        for (leaf, count) in counts {
            let mut names = Vec::new();
            let mut index = leaf;
            loop {
                let frame = *thread.stack_table.frame.get(index).ok_or_else(invalid)?;
                let func = *thread.frame_table.func.get(frame).ok_or_else(invalid)?;
                names.push(function_names.get(func).ok_or_else(invalid)?);
                match *thread.stack_table.prefix.get(index).ok_or_else(invalid)? {
                    None => break,
                    Some(parent) if parent < index => index = parent,
                    _ => return Err(invalid()),
                }
            }
            let mut node = &mut root;
            node.count += count;
            for name in names.into_iter().rev() {
                node = node.children.entry(name.clone()).or_default();
                node.count += count;
            }
        }
    }
    let extent = root.count as f64;
    let mut lanes = Vec::<Lane>::new();
    let mut stack = vec![(&root, 0usize, 0usize)];
    while let Some((parent, depth, mut start)) = stack.pop() {
        if parent.children.is_empty() {
            continue;
        }
        if lanes.len() <= depth {
            lanes.push(Lane {
                name: format!("Frame {}", depth + 1),
                bars: Vec::new(),
            });
        }
        for (name, node) in &parent.children {
            lanes[depth].bars.push(Bar {
                start: start as f64,
                width: node.count as f64,
                label: name.clone(),
                category: "cpu".into(),
                ..Bar::default()
            });
            stack.push((node, depth + 1, start));
            start += node.count;
        }
    }
    for lane in &mut lanes {
        lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
    }
    Ok(Chart {
        title: "Sampled CPU stacks",
        unit: "samples",
        extent,
        lanes,
    })
}

fn xml(text: &str) -> String {
    text.chars()
        .filter(|c| matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}'))
        .collect::<String>()
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub(super) fn write_svg(mut out: impl Write, charts: &[Chart]) -> io::Result<()> {
    let height: usize = charts.iter().map(|chart| 60 + chart.lanes.len() * 22).sum();

    writeln!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" role="img" viewBox="0 0 1200 {height}"><title>GooseDB query profile</title><rect width="100%" height="100%" fill="white"/><g font-family="sans-serif" fill="#18181b">"##
    )?;
    let mut y = 0;
    for chart in charts {
        y += 34;
        writeln!(
            out,
            r#"<text x="10" y="{y}" font-size="19">{} · {:.0} {}</text>"#,
            chart.title, chart.extent, chart.unit
        )?;
        y += 10;
        for lane in &chart.lanes {
            writeln!(
                out,
                r#"<text x="10" y="{}" font-size="12">{}</text>"#,
                y + 15,
                xml(&lane.name)
            )?;
            for bar in &lane.bars {
                let scale = 970.0 / chart.extent.max(1.0);
                let color = match bar.category.as_str() {
                    "compute" => "#247865",
                    "spill" => "#a45220",
                    "cpu" => "#b04d29",
                    "driver" => "#6656a3",
                    _ => "#4788a4",
                };
                writeln!(
                    out,
                    r#"<rect x="{:.3}" y="{y}" width="{:.3}" height="18" fill="{color}"><title>{} · {:.2} {}</title></rect>"#,
                    220.0 + bar.start * scale,
                    bar.width * scale,
                    xml(&bar.label),
                    bar.width,
                    chart.unit
                )?;
                let width = bar.width * scale;
                if width >= 65.0 {
                    let label: String = bar
                        .label
                        .chars()
                        .take(((width - 8.0) / 7.0) as usize)
                        .collect();
                    writeln!(
                        out,
                        r##"<text x="{:.3}" y="{}" font-family="monospace" font-size="10" fill="white" pointer-events="none">{}</text>"##,
                        224.0 + bar.start * scale,
                        y + 13,
                        xml(&label)
                    )?;
                }
            }
            y += 22;
        }
        y += 16;
    }
    writeln!(out, "</g></svg>")?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flame_accepts_linux_samply_exec_generation_pid_and_rejects_mismatched_pid() {
        let make_cpu = |pid_json: &str| -> CpuProfile {
            serde_json::from_str(&format!(
                r#"{{
                    "libs": [],
                    "threads": [{{
                        "pid": {pid_json},
                        "samples": {{ "stack": [0] }},
                        "stackTable": {{ "frame": [0], "prefix": [null] }},
                        "frameTable": {{ "func": [0] }},
                        "funcTable": {{ "name": [0], "resource": [-1] }},
                        "resourceTable": {{ "lib": [] }},
                        "stringArray": ["goose::exec"]
                    }}]
                }}"#
            ))
            .unwrap()
        };

        // Linux `perf record` + `samply import` emits `<pid>.1` after exec().
        let chart = flame(make_cpu(r#""3787571.1""#), 3787571).unwrap();
        assert_eq!(chart.extent, 1.0);
        assert_eq!(chart.lanes.len(), 1);

        // Plain integer and string PIDs still accepted.
        assert_eq!(flame(make_cpu("3787571"), 3787571).unwrap().extent, 1.0);
        assert_eq!(
            flame(make_cpu(r#""3787571""#), 3787571).unwrap().extent,
            1.0
        );

        // Different PID or malformed suffix is rejected.
        assert!(flame(make_cpu(r#""9999999.1""#), 3787571).is_err());
        assert!(flame(make_cpu(r#""3787571.abc""#), 3787571).is_err());
        assert!(flame(make_cpu(r#""3787571.1.2""#), 3787571).is_err());
    }
}
