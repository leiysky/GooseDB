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
use std::path::Path;

use serde::Deserialize;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct Chart {
    title: &'static str,
    unit: &'static str,
    extent: f64,
    lanes: Vec<Lane>,
}

#[derive(Default, Serialize)]
struct Lane {
    name: String,
    bars: Vec<Bar>,
}

#[derive(Serialize)]
struct Bar {
    start: f64,
    width: f64,
    label: String,
    category: String,
}

#[derive(Deserialize)]
pub(super) struct Trace {
    #[serde(rename = "traceEvents")]
    events: Vec<Event>,
    dropped: u64,
}

#[derive(Deserialize)]
struct Event {
    name: String,
    ph: String,
    pid: u64,
    tid: u64,
    cat: Option<String>,
    ts: Option<f64>,
    dur: Option<f64>,
    args: EventArgs,
}

#[derive(Deserialize)]
struct EventArgs {
    name: Option<String>,
    phase: Option<String>,
}

pub(super) fn timeline(trace: Trace) -> (Chart, u64) {
    let mut lanes = BTreeMap::<(u64, u64), Lane>::new();
    let mut extent = 0.0_f64;
    for event in trace.events {
        if event.ph == "M" && event.name == "thread_name" {
            if let Some(name) = event.args.name {
                lanes.entry((event.pid, event.tid)).or_default().name = name;
            }
        } else if let ("X", Some(start), Some(width)) = (event.ph.as_str(), event.ts, event.dur) {
            let lane = lanes.entry((event.pid, event.tid)).or_default();
            let label = match event.args.phase {
                Some(phase) => format!("{} / {phase}", event.name),
                None => event.name,
            };
            extent = extent.max(start + width);
            lane.bars.push(Bar {
                start,
                width,
                label,
                category: event.cat.unwrap_or_default(),
            });
        }
    }
    let lanes = lanes
        .into_iter()
        .filter_map(|((_, tid), mut lane)| {
            lane.name = if lane.name.is_empty() {
                format!("Thread {tid}")
            } else {
                format!("{} ({tid})", lane.name)
            };
            lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
            (!lane.bars.is_empty()).then_some(lane)
        })
        .collect();
    (
        Chart {
            title: "Execution timeline",
            unit: "µs",
            lanes,
            extent,
        },
        trace.dropped,
    )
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

pub(super) fn flame(cpu: CpuProfile) -> io::Result<Chart> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid CPU sample stack");
    let mut root = Node::default();
    for thread in cpu.threads {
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
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub(super) fn write_svg(path: &Path, charts: &[Chart]) -> io::Result<()> {
    let height: usize = charts.iter().map(|chart| 60 + chart.lanes.len() * 22).sum();
    super::write_file(path, |file| {
        let mut out = io::BufWriter::new(file);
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
    })
}
