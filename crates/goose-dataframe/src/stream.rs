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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::metrics::CardinalitySummary;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_optimizer::OptimizationResult;
use goose_optimizer::PricedSubset;
use goose_vector::RowVector;
use goose_vector::TableSource;

use crate::DataFrameError;
use crate::SessionContext;

pub(crate) struct PlannedQuery<'a> {
    pub(crate) ctx: &'a SessionContext,
    pub(crate) plan: LogicalPlan,
}

/// Pull-based query result. Dropping the stream cancels any active local producer.
pub(crate) struct RecordBatchStream {
    schema: Schema,
    batches: RecordBatchSource,
}

type SourceCatalog = HashMap<String, Arc<dyn TableSource>>;

enum RecordBatchSource {
    Pull(goose_exec::PhysicalPlanStream),
    Distributed(DistributedPull),
    Collected {
        batches: std::vec::IntoIter<RowVector>,
        profile: Box<ExecutionProfile>,
    },
}

struct DistributedPull {
    batches: Option<mpsc::Receiver<(RowVector, mpsc::Sender<()>)>>,
    producer: Option<JoinHandle<exn::Result<ExecutionProfile, DataFrameError>>>,
    cancelled: Arc<AtomicBool>,
    profile: Option<Box<ExecutionProfile>>,
}

impl Drop for DistributedPull {
    fn drop(&mut self) {
        if let Some(producer) = self.producer.take() {
            self.cancelled.store(true, Ordering::Release);
            self.batches.take();
            let _ = producer.join();
        }
    }
}

impl Iterator for DistributedPull {
    type Item = exn::Result<RowVector, DataFrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Ok((batch, receipt)) = self.batches.as_ref()?.recv() {
            if receipt.send(()).is_ok() {
                return Some(Ok(batch));
            }
        }
        self.batches.take();
        let result = self.producer.take()?.join().unwrap_or_else(|_| {
            Err(DataFrameError::internal("Distributed result producer panicked").into())
        });
        match result {
            Ok(profile) => {
                self.profile = Some(Box::new(profile));
                None
            }
            Err(error) => Some(Err(error)),
        }
    }
}

impl RecordBatchStream {
    pub(crate) fn pull(schema: Schema, stream: goose_exec::PhysicalPlanStream) -> Self {
        Self {
            schema,
            batches: RecordBatchSource::Pull(stream),
        }
    }

    pub(crate) fn distributed(
        schema: Schema,
        cancelled: Arc<AtomicBool>,
        deadline: goose_vector::QueryDeadline,
        run: impl FnOnce(
            goose_exec::engine::RootOutput,
        ) -> exn::Result<ExecutionProfile, DataFrameError>
        + Send
        + 'static,
    ) -> exn::Result<Self, DataFrameError> {
        // Each root producer holds its charged batch until the reader takes it.
        let (sender, batches) = mpsc::channel();
        let flag = cancelled.clone();
        let output = Arc::new(move |batch| {
            let (receipt, acknowledged) = mpsc::channel();
            sender
                .send((batch, receipt))
                .map_err(|_| goose_exec::ExecError::cancelled("Result stream closed"))?;
            loop {
                match acknowledged.recv_timeout(Duration::from_millis(50)) {
                    Ok(()) => return Ok(()),
                    Err(mpsc::RecvTimeoutError::Timeout) if deadline.remaining_ms() == Some(0) => {
                        return Err(
                            goose_exec::ExecError::cancelled("Query deadline expired").into()
                        );
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) if !flag.load(Ordering::Acquire) => {}
                    Err(_) => {
                        return Err(goose_exec::ExecError::cancelled(
                            "Result stream closed or cancelled",
                        )
                        .into());
                    }
                }
            }
        });
        let producer = std::thread::Builder::new()
            .name("goose-distributed-result".into())
            .spawn(move || run(output))
            .map_err(|e| {
                DataFrameError::internal(format!("Could not start distributed result stream: {e}"))
            })?;
        Ok(Self {
            schema,
            batches: RecordBatchSource::Distributed(DistributedPull {
                batches: Some(batches),
                producer: Some(producer),
                cancelled,
                profile: None,
            }),
        })
    }

    pub(crate) fn collected(
        schema: Schema,
        batches: Vec<RowVector>,
        profile: ExecutionProfile,
    ) -> Self {
        Self {
            schema,
            batches: RecordBatchSource::Collected {
                batches: batches.into_iter(),
                profile: Box::new(profile),
            },
        }
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the profile after the result has been consumed to completion.
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        match &self.batches {
            RecordBatchSource::Distributed(stream) => stream.profile.as_deref(),
            RecordBatchSource::Pull(stream) => stream.profile(),
            RecordBatchSource::Collected { batches, profile } if batches.as_slice().is_empty() => {
                Some(profile)
            }
            RecordBatchSource::Collected { .. } => None,
        }
    }
}

impl Iterator for RecordBatchStream {
    type Item = exn::Result<RowVector, DataFrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.batches {
            RecordBatchSource::Distributed(stream) => stream.next(),
            RecordBatchSource::Pull(stream) => stream
                .next()
                .map(|result| result.map_err(DataFrameError::from_exec)),
            RecordBatchSource::Collected { batches, .. } => batches.next().map(Ok),
        }
    }
}

impl SessionContext {
    /// Capture local subset prices and, optionally, measure that same optimized SELECT.
    #[doc(hidden)]
    pub fn assess_join_estimates(
        &self,
        sql: &str,
        analyze: bool,
    ) -> exn::Result<(Vec<PricedSubset>, Option<CardinalitySummary>), DataFrameError> {
        let _context = self.enter_context();
        let plan = self.query_logical_plan(sql)?;
        if matches!(plan, LogicalPlan::Sink { .. }) {
            exn::bail!(DataFrameError::invalid_sql(
                "Join assessment requires a read-only query"
            ));
        }
        let query = PlannedQuery { ctx: self, plan };
        let result = query.optimization_trace()?;
        let summary = if analyze {
            let (physical, catalog) = self.plan_optimized(&result.plan, false)?;
            let estimates = goose_exec::CardinalityProfile::new(&result.plan, self);
            let (_, profile) = self.execute_physical_with_catalog(&physical, catalog)?;
            Some(estimates.summary(&profile))
        } else {
            None
        };
        Ok((result.join_subsets, summary))
    }

    pub(crate) fn plan_optimized(
        &self,
        opt: &LogicalPlan,
        schema_only: bool,
    ) -> exn::Result<(PhysicalPlan, SourceCatalog), DataFrameError> {
        let catalog = self.catalog_for_plan_tables(&opt.referenced_tables(), schema_only)?;
        let physical = PhysicalPlanner::new_with_stats(self.config(), &catalog, Some(self))
            .plan(opt)
            .map_err(DataFrameError::from_exec)?;
        Ok((physical, catalog))
    }
}

impl PlannedQuery<'_> {
    pub(crate) fn schema(&self) -> Schema {
        self.plan.schema()
    }
    pub fn optimization_trace(&self) -> exn::Result<OptimizationResult, DataFrameError> {
        self.ctx.prepare_statistics(&self.plan)?;
        self.ctx
            .optimizer()
            .optimize_with_trace_and_stats(self.plan.clone(), Some(self.ctx))
            .map_err(|e| exn::Exn::new(DataFrameError::from(e)))
    }

    fn explain_physical(&self, opt: &LogicalPlan) -> exn::Result<String, DataFrameError> {
        let catalog = self
            .ctx
            .catalog_for_plan_tables(&opt.referenced_tables(), true)?;
        PhysicalPlanner::new_with_stats(self.ctx.config(), &catalog, Some(self.ctx))
            .explain_for_workers(opt, 1)
            .map_err(DataFrameError::from_exec)
    }

    pub fn explain(&self) -> exn::Result<String, DataFrameError> {
        let opt = self.ctx.optimize_logical(&self.plan)?;
        let phys = self.explain_physical(&opt)?;
        Ok(format!(
            "== Optimized Logical Plan ==\n{}\n== Physical Plan ==\n{}",
            opt.display_tree(),
            phys
        ))
    }

    pub fn explain_verbose(&self) -> exn::Result<String, DataFrameError> {
        let trace = self.optimization_trace()?;
        let phys = self.explain_physical(&trace.plan)?;
        Ok(format!(
            "== Initial Logical Plan ==\n{}\n== RBO Optimization Trace ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ==\n{}",
            self.plan.display_tree(),
            trace.format_trace(),
            trace.plan.display_tree(),
            phys
        ))
    }

    pub fn collect_with_profile(
        self,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.ctx.enter_context();
        let is_sink = if let LogicalPlan::Sink { spec, input } = &self.plan {
            self.ctx.validate_sink_write(spec, &input.schema())?;
            true
        } else {
            false
        };
        let logical = self.ctx.optimize_owned_plan(self.plan)?;
        let (phys, catalog) = self.ctx.plan_optimized(&logical, false)?;
        let res = self.ctx.execute_physical_with_catalog(&phys, catalog)?;
        if is_sink {
            self.ctx.clear_adhoc_sources();
        }
        Ok(res)
    }

    /// Executes the query and pulls output batches from the physical plan.
    pub fn execute_stream(self) -> exn::Result<RecordBatchStream, DataFrameError> {
        let _context = self.ctx.enter_context();
        let opt = self.ctx.optimize_owned_plan(self.plan)?;
        let schema = opt.schema();
        let (physical, catalog) = self.ctx.plan_optimized(&opt, false)?;
        self.ctx.execute_physical_stream(physical, schema, catalog)
    }

    pub(crate) fn explain_analyze_with_trace(
        &self,
        verbose: bool,
    ) -> exn::Result<String, DataFrameError> {
        let _context = self.ctx.enter_context();
        let (logical, trace) = if verbose {
            let mut result = self.optimization_trace()?;
            let search = result.take_join_search();
            (result.plan, search)
        } else {
            (self.ctx.optimize_logical(&self.plan)?, Default::default())
        };
        let (phys, catalog) = self.ctx.plan_optimized(&logical, false)?;
        let estimates = goose_exec::CardinalityProfile::new(&logical, self.ctx);
        let (batches, profile) = self.ctx.execute_physical_with_catalog(&phys, catalog)?;
        if matches!(&self.plan, LogicalPlan::Sink { .. }) {
            self.ctx.clear_adhoc_sources();
        }
        let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
        let mut text = String::new();
        if verbose {
            text = format!("== Physical Plan ==\n{}\n", phys.display_tree());
        }
        text.push_str(
            &estimates
                .format_with_search(&profile, verbose, |out, scans| trace.append_to(out, scans)),
        );
        text.push_str(&format!("Output rows: {total_rows}\n"));
        Ok(text)
    }
}

#[cfg(test)]
mod distributed_pull_tests {
    use super::*;

    #[test]
    fn releases_blocked_root_on_drop_and_preserves_terminal_profile() {
        for consume_all in [false, true] {
            let cancelled = Arc::new(AtomicBool::new(false));
            let schema = Arc::new(Schema::new(Vec::new()));
            let (started, receiving) = mpsc::channel();
            let mut stream = RecordBatchStream::distributed(
                schema.as_ref().clone(),
                cancelled.clone(),
                goose_vector::QueryDeadline::default(),
                move |output| {
                    output(RowVector::empty(schema.clone())).map_err(DataFrameError::from_exec)?;
                    started.send(()).unwrap();
                    output(RowVector::empty(schema)).map_err(DataFrameError::from_exec)?;
                    Ok(ExecutionProfile::default())
                },
            )
            .unwrap();
            assert!(stream.next().unwrap().is_ok());
            receiving.recv_timeout(Duration::from_secs(3)).unwrap();
            assert!(stream.profile().is_none());
            if consume_all {
                assert!(stream.next().unwrap().is_ok());
                assert!(stream.next().is_none());
                assert!(stream.profile().is_some());
            }
            drop(stream);
            assert_eq!(cancelled.load(Ordering::Acquire), !consume_all);
        }
    }
}
