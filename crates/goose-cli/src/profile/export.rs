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

mod charts;
mod heap;
mod memory;
mod timeline;

use std::fs::File;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::io::{self};
use std::path::Path;

use charts::Chart;
use goose_control::ProfileNodeDto;
use serde::Deserialize;
use serde::Serialize;

use crate::output::QueryOutput;

const LIMIT: usize = 16 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
struct Group {
    tid: u64,
    operator: String,
    #[serde(default, deserialize_with = "timeline::instance")]
    operator_id: Option<String>,
    pipeline: Option<u64>,
    driver: Option<u64>,
    phase: Option<String>,
    state: String,
    wall_ns: u64,
    thread_cpu_ns: Option<u64>,
    input_rows: Option<u64>,
    output_rows: Option<u64>,
    output_bytes: Option<u64>,
    cpu_ns_per_row: Option<f64>,
}

#[derive(Deserialize, Serialize)]
struct Driver {
    pipeline: u64,
    driver: u64,
    state: String,
    wall_ns: u64,
}

#[derive(Deserialize)]
struct Summary {
    pid: u64,
    query_id: String,
    query_wall_ns: u64,
    dropped_intervals: Option<u64>,
    groups: Vec<Group>,
    #[serde(default)]
    driver_intervals: Vec<Driver>,
}

#[derive(Deserialize)]
struct ResultProfile {
    capture_id: Option<String>,
    profile: Option<ProfileNodeDto>,
}

#[derive(Default, Serialize)]
struct Report {
    query_id: String,
    sql: Option<String>,
    wall_ms: f64,
    profile: Option<ProfileNodeDto>,
    charts: Vec<Chart>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory: Option<memory::MemoryReport>,
    groups: Vec<Group>,
    driver_intervals: Vec<Driver>,
    dropped_intervals: u64,
    window_us: f64,
}

// Strip plan arguments as well as the statement when sharing a report without SQL.
fn prepare_tree(node: &mut ProfileNodeDto, no_sql: bool, local_ids: bool) {
    if no_sql {
        let end = node
            .operator
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(node.operator.len());
        node.operator.truncate(end);
        if node.operator.is_empty() {
            node.operator.push_str("Operator");
        }
    }
    if !local_ids {
        node.local_operator_ids.clear();
    }
    for child in &mut node.children {
        prepare_tree(child, no_sql, local_ids);
    }
}

pub(crate) fn validate_html_path(path: &Path) -> Result<(), &'static str> {
    if path.extension().and_then(|e| e.to_str()) == Some("html") {
        Ok(())
    } else {
        Err("live operator reports require a .html destination")
    }
}

pub(crate) fn operator_report(
    path: &Path,
    result: &QueryOutput,
    sql: &str,
    no_sql: bool,
) -> io::Result<()> {
    let mut profile = result.profile.clone();
    if let Some(root) = &mut profile {
        prepare_tree(root, no_sql, false);
    }
    let report = Report {
        query_id: result.query_id.to_string(),
        wall_ms: result.wall_ms,
        profile,
        sql: (!no_sql).then(|| sql.to_owned()),
        ..Report::default()
    };
    write_report(path, report, false)
}

pub(super) fn from_capture(dir: &Path, path: &Path, no_sql: bool) -> io::Result<()> {
    let svg = match path.extension().and_then(|e| e.to_str()) {
        Some("html") => false,
        Some("svg") => true,
        _ => {
            return Err(io::Error::other(
                "choose a .html report or .svg preview destination",
            ));
        }
    };
    // Local captures can predate the kind field. Keep their validation path intact.
    if !dir.join("trace.json").exists() {
        #[derive(Deserialize)]
        struct Distributed {
            kind: String,
            query_id: String,
            wall_ms: f64,
            operators: Option<ProfileNodeDto>,
            shuffle: Option<goose_control::ShuffleProfileDto>,
        }
        if let Ok(mut remote) = read::<Distributed>(&dir.join("profile.json"))
            && remote.kind == "distributed"
        {
            if svg {
                return Err(io::Error::other("distributed captures support HTML export"));
            }
            if let Some(root) = &mut remote.operators {
                root.shuffle = remote.shuffle;
                prepare_tree(root, no_sql, false);
            }
            return write_report(
                path,
                Report {
                    query_id: remote.query_id,
                    wall_ms: remote.wall_ms,
                    sql: capture_sql(dir, no_sql)?,
                    profile: remote.operators,
                    ..Default::default()
                },
                false,
            );
        }
    }
    let summary: Summary = read(&dir.join("profile.json"))?;
    let trace: timeline::Trace = read(&dir.join("trace.json"))?;
    let dropped_intervals = trace.dropped;
    if summary
        .dropped_intervals
        .is_some_and(|n| n != dropped_intervals)
    {
        return Err(io::Error::other(
            "trace.json and profile.json disagree on dropped intervals",
        ));
    }
    let (timeline, window_us) = trace.chart(
        summary.pid,
        &summary.query_id,
        summary.query_wall_ns as f64 / 1000.0,
    )?;
    let timeline_extent_us = timeline.extent;
    let mut charts = vec![timeline];
    if let Some(cpu) = optional(read(&dir.join("cpu.json")))? {
        charts.push(charts::flame(cpu, summary.pid)?);
    }
    let heap_path = dir.join(crate::profile::memory::HEAP_PEAK_FILENAME);
    if heap_path.is_file() {
        charts.push(heap::flame_from_file(&heap_path)?);
    }
    let memory = if let Some(mem_cap) = optional(read::<crate::profile::memory::MemoryCapture>(
        &dir.join("memory.json"),
    ))? {
        Some(memory::build_report(
            mem_cap,
            summary.pid,
            timeline_extent_us,
            &dir.join("trace.json"),
        )?)
    } else {
        None
    };
    let result: Option<ResultProfile> = optional(read(&dir.join("result.json")))?;
    let mut profile = None;
    if let Some(result) = result {
        if result
            .capture_id
            .as_ref()
            .is_some_and(|id| *id != summary.query_id)
        {
            return Err(io::Error::other(
                "result.json belongs to a different capture",
            ));
        }
        profile = result.profile;
        if let Some(root) = &mut profile {
            prepare_tree(root, no_sql, result.capture_id.is_some());
        }
    }
    let sql = capture_sql(dir, no_sql || svg)?;
    write_report(
        path,
        Report {
            query_id: summary.query_id,
            sql,
            wall_ms: summary.query_wall_ns as f64 / 1e6,
            profile,
            charts,
            memory,
            groups: summary.groups,
            driver_intervals: summary.driver_intervals,
            dropped_intervals,
            window_us,
        },
        svg,
    )
}

fn capture_sql(dir: &Path, omit: bool) -> io::Result<Option<String>> {
    Ok(if omit {
        None
    } else if let Some(file) = optional(File::open(dir.join("query.sql")))? {
        let mut sql = Vec::new();
        file.take(LIMIT as u64 + 1).read_to_end(&mut sql)?;
        if sql.len() > LIMIT {
            return Err(io::Error::other(
                "SQL alone exceeds 16 MiB; export with --no-sql",
            ));
        }
        Some(String::from_utf8(sql).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?)
    } else {
        None
    })
}

fn optional<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<T> {
    let file = File::open(path)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    serde_json::from_reader(BufReader::new(file)).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{}: {e}", path.display()),
        )
    })
}

fn write_report(path: &Path, mut report: Report, svg: bool) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    loop {
        let mut bytes = Limited { data: Vec::new() };
        let result = if svg {
            charts::write_svg(&mut bytes, &report.charts, report.memory.as_ref())
        } else {
            write_html(&mut bytes, &report)
        };
        match result {
            Ok(()) => {
                tmp.write_all(&bytes.data)?;
                if let Some(existing) = optional(std::fs::metadata(path))? {
                    tmp.as_file().set_permissions(existing.permissions())?;
                }
                tmp.as_file().sync_all()?;
                tmp.persist(path)?;
                return Ok(());
            }
            Err(e) if e.kind() == io::ErrorKind::FileTooLarge => {
                if report
                    .charts
                    .first_mut()
                    .is_some_and(|chart| timeline::coarsen(chart, &mut report.window_us))
                {
                    continue;
                }
                return Err(io::Error::other(oversize_message(&report, svg)?));
            }
            Err(e) => return Err(e),
        }
    }
}

// Measure the escaped sections only on the failure path. Counting writes avoids
// allocating another copy of a report that already exceeds the limit.
#[derive(Default)]
struct ByteCount(usize);

impl Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_size(value: &impl Serialize) -> io::Result<usize> {
    let mut count = ByteCount::default();
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut count, ScriptJson,
    ))?;
    Ok(count.0)
}

fn oversize_message(report: &Report, svg: bool) -> io::Result<String> {
    let mut sections = Vec::new();
    if !svg {
        sections.extend([
            ("SQL", json_size(&report.sql)?, "retry with --no-sql"),
            (
                "operator tree",
                json_size(&report.profile)?,
                "export a static .svg preview",
            ),
            (
                "operator groups",
                json_size(&report.groups)?,
                "export a static .svg preview",
            ),
            (
                "driver summaries",
                json_size(&report.driver_intervals)?,
                "export a static .svg preview",
            ),
            (
                "HTML viewer",
                goose_control::http_server::CONSOLE_HTML.len(),
                "export a static .svg preview",
            ),
        ]);
    }
    for chart in &report.charts {
        let size = if svg {
            let mut count = ByteCount::default();
            charts::write_svg(&mut count, std::slice::from_ref(chart), None)?;
            count.0
        } else {
            json_size(chart)?
        };
        let advice = if chart.unit == "samples" {
            "inspect cpu.json with samply load, or export from a capture copy without cpu.json"
        } else if chart.unit == "bytes" {
            "inspect heap-peak.prof with jeprof, or export from a capture copy without heap-peak.prof"
        } else {
            "open trace.json in Perfetto to inspect the timeline"
        };
        sections.push((chart.title, size, advice));
    }
    let (name, bytes, advice) = sections.into_iter().max_by_key(|part| part.1).unwrap_or((
        "SVG viewer",
        0,
        "open trace.json in Perfetto",
    ));
    Ok(format!(
        "report exceeds 16 MiB after timeline compaction. Largest section: {name} ({bytes} bytes). {advice}"
    ))
}

struct Limited {
    data: Vec<u8>,
}
impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > LIMIT - self.data.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.data.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_html(out: &mut impl Write, report: &Report) -> io::Result<()> {
    let (head, body) = goose_control::http_server::CONSOLE_HTML
        .rsplit_once("</head>")
        .ok_or_else(|| io::Error::other("missing Console HTML head"))?;
    write!(
        out,
        "{head}<script id=\"goose-profile\" type=\"application/json\">"
    )?;
    report.serialize(&mut serde_json::Serializer::with_formatter(
        &mut *out, ScriptJson,
    ))?;
    write!(out, "</script></head>{body}")
}

// HTML ends a script element even inside quoted JSON. Escape '<' as part of serialization
// so that the output budget also bounds the encoded payload while it is being written.
struct ScriptJson;
impl serde_json::ser::Formatter for ScriptJson {
    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        for part in fragment.split_inclusive('<') {
            if let Some(text) = part.strip_suffix('<') {
                writer.write_all(text.as_bytes())?;
                writer.write_all(br"\u003c")?;
            } else {
                writer.write_all(part.as_bytes())?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn report_preserves_sample_counts_and_keeps_data_in_the_json_element() {
        let dir = tempfile::tempdir().unwrap();
        let put = |name: &str, data| {
            std::fs::write(dir.path().join(name), serde_json::to_vec(&data).unwrap()).unwrap()
        };
        put(
            "result.json",
            json!({"query_id":42,"wall_ms":1.5,"rows":[["private result row"]],"profile":null}),
        );
        put(
            "trace.json",
            json!({"traceEvents":[
            {"ph":"X","pid":7,"tid":2,"ts":3,"dur":2,"name":"Scan","cat":"compute","args":{}},
            {"ph":"M","pid":7,"tid":2,"name":"thread_name","args":{"name":"worker 2"}}
        ],"dropped":0}),
        );
        put(
            "profile.json",
            json!({"pid":7,"query_id":"7-test","query_wall_ns":1500000,"groups":[
                {"tid":2, "operator":"Scan", "state":"compute", "wall_ns":2000, "cpu_ns_per_row":0.9536887756179641}
            ]}),
        );
        let frame = "leaf</script>&滤波\u{0002}";
        put(
            "cpu.json",
            json!({"libs":[{"name":"engine"}],"threads":[{
                "samples":{"stack":[1,1,0,null],"weight":[2,1,1,4]},
                "stackTable":{"prefix":[null,0],"frame":[0,1]},
                "frameTable":{"func":[0,1]},"funcTable":{"name":[0,1],"resource":[-1,0]},"resourceTable":{"lib":[0]},"stringArray":["main",frame]
            }]}),
        );
        from_capture(dir.path(), &dir.path().join("profile.html"), false).unwrap();
        from_capture(dir.path(), &dir.path().join("profile.svg"), false).unwrap();
        let html = std::fs::read_to_string(dir.path().join("profile.html")).unwrap();
        let charset = b"<meta charset=\"UTF-8\"";
        assert!(
            html.as_bytes()[..1024]
                .windows(charset.len())
                .any(|w| w == charset)
        );
        let (_, content) = html
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        let (data, _) = content.split_once("</script>").unwrap();
        let data: serde_json::Value = serde_json::from_str(data).unwrap();
        assert_eq!(data["charts"][0]["lanes"][0]["name"], "worker 2 (2)");
        assert_eq!(
            data["groups"][0]["cpu_ns_per_row"].as_f64(),
            Some(0.9536887756179641)
        );
        let flame = &data["charts"][1];
        assert_eq!(flame["extent"], 4.0);
        assert_eq!(flame["lanes"][1]["bars"][0]["width"], 3.0);
        assert_eq!(
            flame["lanes"][1]["bars"][0]["label"],
            format!("engine · {frame}")
        );
        assert!(!html.contains("private result row"));
        let svg = std::fs::read_to_string(dir.path().join("profile.svg")).unwrap();
        assert!(svg.contains("leaf&lt;/script&gt;&amp;滤波"));
        assert!(!svg.contains('\u{0002}'));
    }

    #[test]
    fn keeps_old_output_when_exact_summaries_exceed_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("report.html");
        let report = Report {
            sql: Some("x".repeat(LIMIT)),
            ..Report::default()
        };
        std::fs::write(&path, b"previous report").unwrap();
        assert!(
            write_report(&path, report, false)
                .unwrap_err()
                .to_string()
                .contains("--no-sql")
        );
        assert_eq!(std::fs::read(path).unwrap(), b"previous report");
        let cpu = Report {
            charts: vec![Chart {
                title: "Sampled CPU stacks",
                unit: "samples",
                extent: 1.0,
                lanes: vec![charts::Lane {
                    name: "stack".into(),
                    bars: vec![charts::Bar {
                        label: "cpu".repeat(LIMIT / 3),
                        width: 1.0,
                        ..Default::default()
                    }],
                }],
            }],
            ..Default::default()
        };
        for svg in [false, true] {
            let why = oversize_message(&cpu, svg).unwrap();
            assert!(why.contains("Sampled CPU stacks") && why.contains("samply load"));
            assert!(!why.contains("--no-sql"));
        }
        let mut writer = Limited {
            data: vec![0; LIMIT - 1],
        };
        writer.write_all(&[1]).unwrap();
        assert_eq!(
            writer.write_all(&[2]).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
    }

    #[test]
    fn same_named_nodes_keep_distinct_ids_and_legacy_trees_stay_unattributed() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let put = |name: &str, data| {
            std::fs::write(dir.join(name), serde_json::to_vec(&data).unwrap()).unwrap()
        };
        let id = u64::MAX;
        let second = id - 1;
        let metrics = goose_control::MetricsDto::default();
        let node = |id: u64| json!({"operator":"Scan (secret-literal)","metrics":metrics,"local_operator_ids":[id.to_string()],"children":[]});
        let tree = json!({"operator":"Join","metrics":metrics,"children":[node(id),node(second)]});
        let out = dir.join("safe.html");
        std::fs::write(dir.join("query.sql"), "SELECT 'secret-literal'").unwrap();
        put(
            "profile.json",
            json!({"pid":11,"query_id":"11-a","query_wall_ns":10000,"groups":[
                {"tid":1,"operator":"Scan","operator_id":id,"state":"exchange input","wall_ns":2000,"input_rows":0},
                {"tid":2,"operator":"Scan","operator_id":second,"state":"downstream","wall_ns":4000}
            ]}),
        );
        put(
            "trace.json",
            json!({"traceEvents":[{"name":"Scan","ph":"X","cat":"exchange input","pid":11,"tid":1,"ts":0,"dur":2,"args":{"operator_id":id,"input_rows":0}}],"dropped":3}),
        );
        let payload = || {
            let text = std::fs::read_to_string(&out).unwrap();
            let (_, tail) = text
                .split_once("<script id=\"goose-profile\" type=\"application/json\">")
                .unwrap();
            serde_json::from_str::<serde_json::Value>(tail.split_once("</script>").unwrap().0)
                .unwrap()
        };
        put("result.json", json!({"capture_id":"11-a","profile":tree}));
        from_capture(dir, &out, true).unwrap();
        let data = payload();
        assert_eq!(data["charts"].as_array().unwrap().len(), 1);
        assert_eq!(data["dropped_intervals"], 3);
        assert!(!data.to_string().contains("secret-literal"));
        assert_eq!(data["groups"][0]["operator_id"], id.to_string());
        assert_eq!(data["groups"][1]["operator_id"], second.to_string());
        assert_eq!(
            data["profile"]["children"][1]["local_operator_ids"][0],
            second.to_string()
        );
        assert_eq!(data["groups"][0]["input_rows"], 0);
        assert!(data["groups"][1]["input_rows"].is_null());
        assert_eq!(
            data["charts"][0]["lanes"][0]["bars"][0]["details"]["operator_id"],
            id.to_string()
        );
        put("result.json", json!({"profile":tree}));
        from_capture(dir, &out, false).unwrap();
        assert!(
            payload()["profile"]["children"][0]
                .get("local_operator_ids")
                .is_none()
        );
        assert_eq!(payload()["sql"], "SELECT 'secret-literal'");
        put(
            "result.json",
            json!({"capture_id":"11-other","profile":tree}),
        );
        assert!(
            from_capture(dir, &out, false)
                .unwrap_err()
                .to_string()
                .contains("different capture")
        );
        std::fs::remove_file(dir.join("result.json")).unwrap();
        from_capture(dir, &out, true).unwrap();
        assert!(payload()["profile"].is_null());
    }

    #[test]
    fn exports_memory_timeline_with_vm_hwm_warning_to_html_and_svg() {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let put = |name, value| {
            std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap()
        };
        put(
            "profile.json",
            json!({"pid":7,"query_id":"7-mem","query_wall_ns":20_000_000,"groups":[]}),
        );
        put(
            "trace.json",
            json!({"traceEvents":[
                {"ph":"M","name":"process_name","pid":7,"tid":0,"args":{"name":"SQL 7-mem"}},
                {"ph":"X","name":"HashAgg","cat":"compute","pid":7,"tid":1,"ts":5000.0,"dur":10000.0,"args":{"operator_id":5,"phase":"radix_finalize"}}
            ],"dropped":0}),
        );
        let mib = 1024u64 * 1024;
        put(
            "memory.json",
            json!({
                "pid": 7,
                "interval_ms": 15,
                "vm_hwm_bytes": 120 * mib,
                "samples": [
                    {"t_ns": 0, "rss_bytes": 40 * mib, "allocated_bytes": 20 * mib, "active_bytes": 22 * mib, "resident_bytes": 30 * mib, "retained_bytes": 50 * mib},
                    {"t_ns": 10_000_000, "rss_bytes": 100 * mib, "allocated_bytes": 60 * mib, "active_bytes": 65 * mib, "resident_bytes": 80 * mib, "retained_bytes": 110 * mib}
                ]
            }),
        );
        let html_path = dir.join("out.html");
        let svg_path = dir.join("out.svg");
        from_capture(dir, &html_path, true).unwrap();
        from_capture(dir, &svg_path, true).unwrap();

        let html = std::fs::read_to_string(&html_path).unwrap();
        let (_, tail) = html
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        let data: serde_json::Value =
            serde_json::from_str(tail.split_once("</script>").unwrap().0).unwrap();
        assert_eq!(data["memory"]["between_samples_warning"], true);
        assert_eq!(
            data["memory"]["peak_rss"]["breakdown"]["non_jemalloc_rss_bytes"],
            20 * mib
        );
        assert_eq!(
            data["memory"]["peak_rss"]["active_operators"][0]["operator"],
            "HashAgg"
        );

        let svg = std::fs::read_to_string(&svg_path).unwrap();
        assert!(svg.contains("Memory timeline"));
        assert!(svg.contains("Peak may have occurred between samples"));
        assert!(svg.contains("HashAgg / radix_finalize (1t)"));
    }
}
