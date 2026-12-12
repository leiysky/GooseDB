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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_vector::RowVector;

use crate::metrics::OperatorMetrics;

/// Lock-free global `LIMIT` / `OFFSET` coordinator across parallel driver threads.
pub struct LimitOp {
    pub skip: usize,
    pub fetch: Option<usize>,
    seen: AtomicUsize,
    pub metrics: Arc<OperatorMetrics>,
}

impl LimitOp {
    pub fn new(skip: usize, fetch: Option<usize>, metrics: Arc<OperatorMetrics>) -> Self {
        Self {
            skip,
            fetch,
            seen: AtomicUsize::new(0),
            metrics,
        }
    }

    pub fn is_exhausted(&self) -> bool {
        if let Some(f) = self.fetch {
            self.seen.load(Ordering::Relaxed) >= self.skip.saturating_add(f)
        } else {
            false
        }
    }

    pub fn process(&self, batch: RowVector) -> Option<RowVector> {
        let t0 = Instant::now();
        let compact = batch.compact();
        let n = compact.num_rows;
        self.metrics.add_rows_in(n as u64);
        self.metrics.add_batches_in(1);
        if n == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return None;
        }

        let start_pos = self.seen.fetch_add(n, Ordering::SeqCst);
        let end_pos = start_pos + n;

        let window_start = self.skip;
        let window_end = self
            .fetch
            .map(|f| self.skip.saturating_add(f))
            .unwrap_or(usize::MAX);

        if end_pos <= window_start || start_pos >= window_end {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return None;
        }

        let slice_start = window_start.saturating_sub(start_pos);
        let slice_end = (window_end.min(end_pos)) - start_pos;
        let len = slice_end - slice_start;
        let out = if slice_start == 0 && len == n {
            compact
        } else {
            compact.slice(slice_start, len)
        };

        self.metrics.add_rows_out(out.num_rows as u64);
        self.metrics.add_batches_out(1);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Some(out)
    }
}
