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
use std::fmt;
use std::io;

use serde::de::SeqAccess;
use serde::de::Visitor;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

use super::charts::Bar;
use super::charts::Chart;
use super::charts::Lane;

#[derive(Default, Deserialize, Serialize)]
pub(super) struct Details {
    #[serde(
        default,
        deserialize_with = "instance",
        skip_serializing_if = "Option::is_none"
    )]
    operator_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    morsel: Option<u64>,
    pipeline: Option<u64>,
    driver: Option<u64>,
}

pub(super) fn instance<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<u64>::deserialize(de)?.map(|id| id.to_string()))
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
    #[serde(default)]
    args: Args,
}

#[derive(Default, Deserialize)]
struct Args {
    name: Option<String>,
    phase: Option<String>,
    #[serde(flatten)]
    details: Details,
}

#[derive(Default, Serialize)]
pub(super) struct Bucket {
    count: u64,
    // Sum of exclusive interval durations in microseconds, not the displayed time range.
    states: BTreeMap<String, f64>,
}

impl Bucket {
    fn add(&mut self, bar: &mut Bar) {
        if let Some(previous) = bar.bucket.take() {
            self.count += previous.count;
            for (state, us) in previous.states {
                *self.states.entry(state).or_default() += us;
            }
        } else {
            self.count += 1;
            let state = if bar.category == "driver" {
                &bar.label
            } else {
                &bar.category
            };
            *self.states.entry(state.clone()).or_default() += bar.width;
        }
    }
}

// Intervals belong to the window containing their start; their full duration counts exactly once.
fn compact(lane: &mut Lane, window: f64) {
    lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
    let mut output: Vec<Bar> = Vec::new();
    for mut bar in lane.bars.drain(..) {
        if let Some(last) = output
            .last_mut()
            .filter(|old| (old.start / window).floor() == (bar.start / window).floor())
        {
            let end = (last.start + last.width).max(bar.start + bar.width);
            let mut bucket = last.bucket.take().unwrap_or_else(|| {
                let mut bucket = Bucket::default();
                bucket.add(last);
                bucket
            });
            bucket.add(&mut bar);
            last.width = end - last.start;
            last.label = format!("{} intervals", bucket.count);
            last.category = "grouped".into();
            last.details = None;
            last.bucket = Some(bucket);
        } else {
            output.push(bar);
        }
    }
    lane.bars = output;
}

#[derive(Default)]
struct Tracks {
    lanes: BTreeMap<(u64, u64), Lane>,
    capture: Option<(u64, String)>,
    extent: f64,
    window: f64,
    raw_bytes: usize,
    pending: usize,
}

impl Tracks {
    fn push(&mut self, event: Event, scratch: &mut Vec<u8>) -> io::Result<()> {
        let key = (event.pid, event.tid);
        if event.ph == "M" {
            if let Some(name) = event.args.name {
                if event.name == "thread_name" {
                    self.lanes.entry(key).or_default().name = name;
                } else if let Some(id) = name
                    .strip_prefix("SQL ")
                    .filter(|_| event.name == "process_name")
                {
                    if self
                        .capture
                        .as_ref()
                        .is_some_and(|(pid, old)| *pid != event.pid || old != id)
                    {
                        return Err(io::Error::other(
                            "trace contains conflicting capture identities",
                        ));
                    }
                    self.capture = Some((event.pid, id.into()));
                }
            }
            return Ok(());
        }
        if event.ph != "X" {
            return Ok(());
        }
        let (Some(start), Some(width)) = (event.ts, event.dur) else {
            return Err(io::Error::other("trace interval lacks start or duration"));
        };
        if start < 0.0 || width < 0.0 || !(start + width).is_finite() {
            return Err(io::Error::other("invalid trace interval"));
        }
        self.extent = self.extent.max(start + width);
        let label = match event.args.phase {
            Some(phase) => format!("{} / {phase}", event.name),
            None => event.name,
        };
        let bar = Bar {
            start,
            width,
            label,
            category: event.cat.unwrap_or_default(),
            details: Some(event.args.details),
            bucket: None,
        };
        if self.window == 0.0 {
            scratch.clear();
            serde_json::to_writer(&mut *scratch, &bar)?;
            self.raw_bytes = self.raw_bytes.saturating_add(scratch.len());
        }
        self.lanes.entry(key).or_default().bars.push(bar);
        self.pending += 1;
        if self.window == 0.0 && self.raw_bytes > super::LIMIT {
            self.window = initial_window(self.extent);
        }
        if self.window > 0.0 && self.pending >= 32_768 {
            self.fold();
        }
        Ok(())
    }

    fn fold(&mut self) {
        loop {
            for lane in self.lanes.values_mut() {
                compact(lane, self.window);
            }
            let count: usize = self.lanes.values().map(|lane| lane.bars.len()).sum();
            if count <= 32_768 || self.window > self.extent {
                break;
            }
            self.window *= 2.0;
        }
        self.pending = 0;
    }
}

fn initial_window(extent: f64) -> f64 {
    2_f64
        .powf((extent.max(1.0) / 1024.0).log2().ceil())
        .max(1.0)
}

pub(super) fn coarsen(chart: &mut Chart, window: &mut f64) -> bool {
    if *window > chart.extent {
        return false;
    }
    *window = if *window == 0.0 {
        initial_window(chart.extent)
    } else {
        *window * 2.0
    };
    for lane in &mut chart.lanes {
        compact(lane, *window);
    }
    true
}

#[derive(Deserialize)]
pub(super) struct Trace {
    #[serde(rename = "traceEvents", deserialize_with = "events")]
    tracks: Tracks,
    #[serde(default)]
    pub(super) dropped: u64,
}

impl Trace {
    pub(super) fn chart(mut self, pid: u64, id: &str, wall_us: f64) -> io::Result<(Chart, f64)> {
        if self
            .tracks
            .capture
            .as_ref()
            .is_some_and(|(p, q)| *p != pid || q != id)
            || self
                .tracks
                .lanes
                .keys()
                .any(|(p, _)| *p != pid && *p != (pid ^ (1 << 30)))
        {
            return Err(io::Error::other(
                "trace.json and profile.json identify different captures or processes",
            ));
        }
        if self.tracks.window > 0.0 {
            self.tracks.fold();
        }
        let mut lanes = Vec::new();
        for ((_, tid), mut lane) in self.tracks.lanes {
            if lane.bars.is_empty() {
                continue;
            }
            lane.name = if lane.name.is_empty() {
                format!("Thread {tid}")
            } else {
                format!("{} ({tid})", lane.name)
            };
            lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
            lanes.push(lane);
        }
        Ok((
            Chart {
                title: "Execution timeline",
                unit: "µs",
                extent: self.tracks.extent.max(wall_us),
                lanes,
            },
            self.tracks.window,
        ))
    }
}

fn events<'de, D: Deserializer<'de>>(de: D) -> Result<Tracks, D::Error> {
    struct Events;
    impl<'de> Visitor<'de> for Events {
        type Value = Tracks;
        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            out.write_str("an array of trace events")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Tracks, A::Error> {
            let mut tracks = Tracks::default();
            let mut scratch = Vec::new();
            while let Some(event) = seq.next_element::<Event>()? {
                tracks
                    .push(event, &mut scratch)
                    .map_err(serde::de::Error::custom)?;
            }
            Ok(tracks)
        }
    }
    de.deserialize_seq(Events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merging_windows_twice_retains_exclusive_durations_and_counts() {
        let event = |start, width, state: &str| Bar {
            start,
            width,
            label: "Scan".into(),
            category: state.into(),
            ..Bar::default()
        };
        let source = || Lane {
            name: "thread 1".into(),
            bars: vec![
                event(11., 2., "compute"),
                event(1., 2., "compute"),
                event(5., 1., "exchange input"),
            ],
        };
        let mut direct = source();
        compact(&mut direct, 16.);
        let mut incremental = source();
        compact(&mut incremental, 8.);
        compact(&mut incremental, 16.);
        assert_eq!(
            serde_json::to_vec(&direct).unwrap(),
            serde_json::to_vec(&incremental).unwrap()
        );
        let bar = &direct.bars[0];
        let bucket = bar.bucket.as_ref().unwrap();
        assert_eq!((bar.start, bar.width, bucket.count), (1., 12., 3));
        assert_eq!(bucket.states["compute"], 4.);
        assert_eq!(bucket.states["exchange input"], 1.);
    }
}
