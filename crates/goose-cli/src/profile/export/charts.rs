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

fn fmt_mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

pub(super) fn write_svg(
    mut out: impl Write,
    charts: &[Chart],
    memory: Option<&super::memory::MemoryReport>,
) -> io::Result<()> {
    let mem_height = memory.map_or(0, |m| {
        if m.samples.is_empty() {
            0
        } else if m.between_samples_warning {
            260
        } else {
            240
        }
    });
    let height: usize = charts
        .iter()
        .map(|chart| 60 + chart.lanes.len() * 22)
        .sum::<usize>()
        + mem_height;

    writeln!(
        out,
        r##"<svg xmlns="http://www.w3.org/2000/svg" role="img" viewBox="0 0 1200 {height}"><title>GooseDB query profile</title><rect width="100%" height="100%" fill="white"/><g font-family="sans-serif" fill="#18181b">"##
    )?;
    let mut y = 0;
    if let Some(mem) = memory.filter(|m| !m.samples.is_empty()) {
        y += 30;
        let peak_label = match (mem.sampled_peak_rss_bytes, mem.vm_hwm_bytes) {
            (Some(s), Some(h)) => format!(
                "Memory timeline · sampled peak RSS {} · VmHWM {} ({} ms interval)",
                fmt_mib(s),
                fmt_mib(h),
                mem.interval_ms
            ),
            (Some(s), None) => format!(
                "Memory timeline · sampled peak RSS {} ({} ms interval)",
                fmt_mib(s),
                mem.interval_ms
            ),
            _ => format!("Memory timeline ({} ms interval)", mem.interval_ms),
        };
        writeln!(
            out,
            r#"<text x="10" y="{y}" font-size="19">{}</text>"#,
            xml(&peak_label)
        )?;
        y += 18;
        if mem.between_samples_warning {
            let warn = format!(
                "Warning: Peak may have occurred between samples (VmHWM {} vs sampled peak RSS {}, +{:.1}%)",
                fmt_mib(mem.vm_hwm_bytes.unwrap_or(0)),
                fmt_mib(mem.sampled_peak_rss_bytes.unwrap_or(0)),
                mem.vm_hwm_gap_pct.unwrap_or(0.0)
            );
            writeln!(
                out,
                r##"<text x="10" y="{y}" font-size="12" fill="#b45309">{}</text>"##,
                xml(&warn)
            )?;
            y += 18;
        }
        let plot_x = 220.0;
        let plot_w = 970.0;
        let plot_y = y as f64;
        let plot_h = 130.0;
        let max_bytes = mem
            .samples
            .iter()
            .flat_map(|s| {
                [
                    s.rss_bytes,
                    s.allocated_bytes,
                    s.active_bytes,
                    s.resident_bytes,
                    s.retained_bytes,
                ]
            })
            .flatten()
            .chain(mem.vm_hwm_bytes)
            .max()
            .unwrap_or(1)
            .max(1) as f64;
        let extent = mem.extent_us.max(1.0);
        writeln!(
            out,
            r##"<rect x="{plot_x:.1}" y="{plot_y:.1}" width="{plot_w:.1}" height="{plot_h:.1}" fill="#fafafa" stroke="#d4d4d8"/>"##
        )?;
        writeln!(
            out,
            r##"<text x="212" y="{:.1}" font-size="11" text-anchor="end" fill="#52525b">{}</text>"##,
            plot_y + 12.0,
            xml(&fmt_mib(max_bytes as u64))
        )?;
        writeln!(
            out,
            r##"<text x="212" y="{:.1}" font-size="11" text-anchor="end" fill="#52525b">0 MiB</text>"##,
            plot_y + plot_h
        )?;
        if let Some(hwm) = mem.vm_hwm_bytes {
            let hy = plot_y + plot_h - (hwm as f64 / max_bytes) * plot_h;
            writeln!(
                out,
                r##"<line x1="{plot_x:.1}" y1="{hy:.2}" x2="{:.1}" y2="{hy:.2}" stroke="#dc2626" stroke-dasharray="4 3" stroke-width="1"/>"##,
                plot_x + plot_w
            )?;
        }
        type MemorySeries = (
            &'static str,
            &'static str,
            fn(&super::memory::MemoryPoint) -> Option<u64>,
        );
        let series: [MemorySeries; 5] = [
            ("OS RSS", "#18181b", |s| s.rss_bytes),
            ("jemalloc resident", "#2563eb", |s| s.resident_bytes),
            ("jemalloc active", "#0d9488", |s| s.active_bytes),
            ("jemalloc allocated", "#16a34a", |s| s.allocated_bytes),
            ("jemalloc retained", "#9333ea", |s| s.retained_bytes),
        ];
        for (idx, (label, color, extract)) in series.iter().enumerate() {
            let mut pts = String::new();
            for s in &mem.samples {
                if let Some(v) = extract(s) {
                    let sx = plot_x + (s.t_us / extent).clamp(0.0, 1.0) * plot_w;
                    let sy = plot_y + plot_h - (v as f64 / max_bytes) * plot_h;
                    if !pts.is_empty() {
                        pts.push(' ');
                    }
                    pts.push_str(&format!("{sx:.1},{sy:.1}"));
                }
            }
            if !pts.is_empty() {
                writeln!(
                    out,
                    r#"<polyline fill="none" stroke="{color}" stroke-width="1.6" points="{pts}"><title>{}</title></polyline>"#,
                    xml(label)
                )?;
                let ly = plot_y + 16.0 + idx as f64 * 16.0;
                writeln!(
                    out,
                    r#"<line x1="12" y1="{:.1}" x2="28" y2="{:.1}" stroke="{color}" stroke-width="2"/><text x="34" y="{:.1}" font-size="11">{}</text>"#,
                    ly - 4.0,
                    ly - 4.0,
                    ly,
                    xml(label)
                )?;
            }
        }
        if let Some(peak) = &mem.peak_rss {
            let px = plot_x + (peak.t_us / extent).clamp(0.0, 1.0) * plot_w;
            writeln!(
                out,
                r##"<line x1="{px:.1}" y1="{plot_y:.1}" x2="{px:.1}" y2="{:.1}" stroke="#dc2626" stroke-dasharray="3 3" stroke-width="1.2"/>"##,
                plot_y + plot_h
            )?;
            let mut summary = format!("Peak RSS at {:.1} ms", peak.t_us / 1000.0);
            if let Some(bd) = &peak.breakdown {
                summary.push_str(&format!(
                    ": allocated {}, slab {}, dirty {}, non-jemalloc RSS {}",
                    fmt_mib(bd.allocated_bytes),
                    fmt_mib(bd.slab_overhead_bytes),
                    fmt_mib(bd.dirty_pages_bytes),
                    fmt_mib(bd.non_jemalloc_rss_bytes),
                ));
            }
            if !peak.active_operators.is_empty() {
                let ops: Vec<String> = peak
                    .active_operators
                    .iter()
                    .take(3)
                    .map(|op| match &op.phase {
                        Some(p) => format!("{} / {} ({}t)", op.operator, p, op.threads),
                        None => format!("{} ({}t)", op.operator, op.threads),
                    })
                    .collect();
                summary.push_str(" · active: ");
                summary.push_str(&ops.join(", "));
            }
            writeln!(
                out,
                r##"<text x="{plot_x:.1}" y="{:.1}" font-size="11" fill="#3f3f46">{}</text>"##,
                plot_y + plot_h + 18.0,
                xml(&summary)
            )?;
        }
        y = (plot_y + plot_h + 36.0) as usize;
    }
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
                    "heap" => "#7c3aed",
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
