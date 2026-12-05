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

use std::fs::File;
use std::io::BufReader;
use std::io::Write;
use std::io::{self};
use std::path::Path;

use charts::Chart;
use serde::Deserialize;
use serde::Serialize;

use crate::output::QueryOutput;

/// The SQL result file also contains user rows, which are never included in an export.
#[derive(Serialize)]
struct Report {
    query_id: u64,
    wall_ms: f64,
    profile: Box<serde_json::value::RawValue>,
    charts: Vec<Chart>,
    dropped_intervals: u64,
}

pub(crate) fn operator_report(path: &Path, result: &QueryOutput) -> io::Result<()> {
    let profile = serde_json::value::to_raw_value(&result.profile)?;
    let report = Report {
        query_id: result.query_id,
        wall_ms: result.wall_ms,
        profile,
        charts: Vec::new(),
        dropped_intervals: 0,
    };
    write_html(path, &report)
}

pub(super) fn capture_report(dir: &Path, svg: bool) -> io::Result<()> {
    // Deserialize only the fields used by the report, skipping the result rows.
    #[derive(Deserialize)]
    struct ResultProfile {
        query_id: u64,
        wall_ms: f64,
        profile: Box<serde_json::value::RawValue>,
    }
    let result: ResultProfile = read(&dir.join("result.json"))?;
    let (timeline, dropped_intervals) = charts::timeline(read(&dir.join("trace.json"))?);
    let flame = charts::flame(read(&dir.join("cpu.json"))?)?;
    let report = Report {
        query_id: result.query_id,
        wall_ms: result.wall_ms,
        profile: result.profile,
        charts: vec![timeline, flame],
        dropped_intervals,
    };
    write_html(&dir.join("profile.html"), &report)?;
    if svg {
        charts::write_svg(&dir.join("profile.svg"), &report.charts)?;
    }
    Ok(())
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> io::Result<T> {
    Ok(serde_json::from_reader(BufReader::new(File::open(path)?))?)
}

fn write_html(path: &Path, report: &Report) -> io::Result<()> {
    let html = goose_control::http_server::CONSOLE_HTML;
    let (head, body) = html
        .split_once("<head>")
        .ok_or_else(|| io::Error::other("missing Console HTML head"))?;
    let payload = serde_json::to_string(report)?.replace('<', "\\u003c");
    write_file(path, |file| {
        write!(file, "{head}<head><script id=\"goose-profile\" type=\"application/json\">{payload}</script>{body}")
    })
}

// Preserve the previous successful export if the destination fills up during a later query.
fn write_file(path: &Path, render: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    render(tmp.as_file_mut())?;
    tmp.persist(path)?;
    Ok(())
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
        let frame = "leaf</script>&";
        put(
            "cpu.json",
            json!({"libs":[{"name":"engine"}],"threads":[{
                "samples":{"stack":[1,1,0,null],"weight":[2,1,1,4]},
                "stackTable":{"prefix":[null,0],"frame":[0,1]},
                "frameTable":{"func":[0,1]},"funcTable":{"name":[0,1],"resource":[-1,0]},"resourceTable":{"lib":[0]},"stringArray":["main",frame]
            }]}),
        );
        capture_report(dir.path(), true).unwrap();
        let html = std::fs::read_to_string(dir.path().join("profile.html")).unwrap();
        let (_, content) = html
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        let (data, _) = content.split_once("</script>").unwrap();
        let data: serde_json::Value = serde_json::from_str(data).unwrap();
        assert_eq!(data["charts"][0]["lanes"][0]["name"], "worker 2 (2)");
        let flame = &data["charts"][1];
        assert_eq!(flame["extent"], 4.0);
        assert_eq!(flame["lanes"][1]["bars"][0]["width"], 3.0);
        assert_eq!(
            flame["lanes"][1]["bars"][0]["label"],
            format!("engine · {frame}")
        );
        assert!(!html.contains("private result row"));
        let svg = std::fs::read_to_string(dir.path().join("profile.svg")).unwrap();
        assert!(svg.contains("leaf&lt;/script&gt;&amp;"));
    }
}
