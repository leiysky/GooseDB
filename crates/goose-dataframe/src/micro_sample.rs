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

//! Opt-in sampling of filter selectivity before join ordering.
//!
//! The optimizer asks for a sampled fraction only for predicates that marginal
//! statistics cannot price. This session decides whether to read: sampling is
//! off unless [`MICRO_SAMPLE_ENV`] enables it, small sources are skipped, and
//! by default only sources served from the host page cache are read. Each
//! answer is cached per source and normalized predicate for the session.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Weak;

use goose_exec::planner::filter_sample::FilterSample;
use goose_exec::planner::filter_sample::normalize_sample_filters;
use goose_exec::planner::filter_sample::sample_filter_selectivity;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_vector::TableSource;
use parking_lot::Mutex;

/// Host setting: `1` or `local` samples sources read through the host page
/// cache, `all` also samples object storage. Any other value disables sampling.
pub const MICRO_SAMPLE_ENV: &str = "GOOSE_MICRO_SAMPLE";
/// Below this many rows a misestimate cannot cost more than reading a sample.
const MIN_SOURCE_ROWS: u64 = 100_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SamplePolicy {
    LocalOnly,
    All,
}

impl SamplePolicy {
    fn from_host(global: &GlobalContext) -> Option<Self> {
        match global.env_var(MICRO_SAMPLE_ENV)?.trim() {
            "1" | "local" => Some(Self::LocalOnly),
            "all" => Some(Self::All),
            _ => None,
        }
    }
}

/// One measured predicate, kept for diagnostics.
#[derive(Debug, Clone)]
pub struct MicroSample {
    pub table: String,
    pub predicate: String,
    pub sample: FilterSample,
    pub elapsed_nanos: u64,
}

type SampleKey = (String, String);
type SampleEntry = (Weak<dyn TableSource>, Option<f64>);

#[derive(Default)]
pub(crate) struct MicroSampleCache {
    /// Resolved once from the session's host inputs; `None` disables sampling.
    policy: Option<SamplePolicy>,
    fractions: Mutex<HashMap<SampleKey, SampleEntry>>,
    log: Mutex<Vec<MicroSample>>,
}

impl MicroSampleCache {
    pub(crate) fn for_host(global: &GlobalContext) -> Self {
        Self {
            policy: SamplePolicy::from_host(global),
            ..Self::default()
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.policy.is_some()
    }

    pub(crate) fn selectivity(
        &self,
        global: &GlobalContext,
        table: &str,
        source: &Arc<dyn TableSource>,
        filters: &[Expr],
    ) -> Option<f64> {
        let policy = self.policy?;
        if policy == SamplePolicy::LocalOnly && !source.host_page_cache() {
            return None;
        }
        if source.estimated_row_count()?.costing_value() < MIN_SOURCE_ROWS {
            return None;
        }
        let terms = normalize_sample_filters(filters);
        let predicate = terms
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" AND ");
        // A re-registered table gets a new Arc<dyn TableSource>; checking Weak::ptr_eq
        // prevents stale reuse even if the allocator recycles the old address.
        let weak = Arc::downgrade(source);
        let key = (table.to_owned(), predicate);
        if let Some((cached_source, fraction)) = self.fractions.lock().get(&key)
            && cached_source.strong_count() > 0
            && cached_source.ptr_eq(&weak)
        {
            return *fraction;
        }
        let start = global.now_unix_nanos();
        let sample = sample_filter_selectivity(source.as_ref(), &terms);
        let elapsed_nanos = u64::try_from(global.now_unix_nanos() - start).unwrap_or(0);
        let fraction = sample.as_ref().map(|s| s.fraction);
        if let Some(sample) = sample {
            self.log.lock().push(MicroSample {
                table: key.0.clone(),
                predicate: key.1.clone(),
                sample,
                elapsed_nanos,
            });
        }
        self.fractions.lock().insert(key, (weak, fraction));
        fraction
    }

    pub(crate) fn log(&self) -> Vec<MicroSample> {
        self.log.lock().clone()
    }
}
