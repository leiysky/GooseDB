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

//! Table scan drivers: claim ready morsels, advance them one batch per cooperative
//! quantum with event-driven I/O wakeups, and feed the pipeline steps and sink.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;

use super::scheduling::run_sink_driver_tasks_quanta;
use super::PipelineSinkKind;
use crate::engine::pipeline::scan_timer::ScanReadTimer;
use crate::engine::steps::pipeline_limit_exhausted;
use crate::engine::steps::DriverSink;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::morsel::MorselDispatcher;
use crate::morsel::ReadyPop;
use crate::operators::hash_join::JoinProbeScratch;
use crate::pool::DriverBlock;
use crate::pool::DriverTicket;

type LookaheadMorsel = (
    IoMorsel,
    Option<MemoryReservation>,
    Option<Box<dyn Any + Send>>,
    Option<MemoryReservation>,
);

struct ActiveMorsel {
    cursor: Box<dyn MorselBatchCursor>,
    charge: MemoryReservation,
    sequence: u64,
    timer: ScanReadTimer,
    planned_bytes: Option<u64>,
    _input_charge: Option<MemoryReservation>,
    _lookahead_charge: Option<MemoryReservation>,
}

struct FallbackMorselCursor {
    source: Arc<dyn TableSource>,
    morsel: IoMorsel,
    batch_size: usize,
    headroom: usize,
    batches: Option<VecDeque<RowVector>>,
}

impl MorselBatchCursor for FallbackMorselCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        if self.batches.is_none() {
            if let Some((signal, observed)) = self.morsel.pending_io_signal() {
                return Ok(MorselPoll::PendingIo { signal, observed });
            }
            let mut queue = VecDeque::new();
            self.source.read_morsel_streaming(
                &self.morsel,
                self.batch_size,
                self.headroom,
                &mut |batch| {
                    queue.push_back(batch);
                    Ok(true)
                },
            )?;
            self.batches = Some(queue);
        }
        Ok(match self.batches.as_mut().unwrap().pop_front() {
            Some(batch) => MorselPoll::Batch(batch),
            None => MorselPoll::Done,
        })
    }
}

struct EagerVecCursor(VecDeque<RowVector>);

impl MorselBatchCursor for EagerVecCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        Ok(match self.0.pop_front() {
            Some(batch) => MorselPoll::Batch(batch),
            None => MorselPoll::Done,
        })
    }
}

enum ClaimedSplit {
    Ready(IoMorsel, Option<MemoryReservation>),
    Blocked(Option<DriverTicket>),
    Empty,
}

enum MorselStep {
    EmittedBatch,
    Blocked(Option<DriverTicket>),
    FinishedMorsel,
    LimitReached,
}

/// An error or unwind may abandon the driver's unclaimed local queue or in-flight lookahead.
struct ScanTailDriver<'a> {
    aborted: &'a std::sync::atomic::AtomicBool,
    finished: bool,
    prefetcher: Option<Box<dyn LocalScanPrefetcher>>,
    lookahead: Option<LookaheadMorsel>,
}

impl Drop for ScanTailDriver<'_> {
    fn drop(&mut self) {
        if let (Some(prefetcher), Some((_, _, Some(handle), _))) =
            (&mut self.prefetcher, self.lookahead.take())
        {
            prefetcher.discard(handle);
        }
        if !self.finished {
            self.aborted
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Table source execution takes decoded schema override, claimer, metrics, steps, and sink specification"
)]
pub(super) fn run_table_source<'a>(
    tbl_src: Arc<dyn TableSource>,
    morsels: ScanMorsels,
    scan_schema_override: Option<Arc<Schema>>,
    scan_pass: Option<goose_vector::ScanPass>,
    source_metrics: &Arc<OperatorMetrics>,
    steps: &[StreamStep],
    ordered: bool,
    has_limit: bool,
    num_drivers: usize,
    sink_kind: &PipelineSinkKind<'a>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let tail_pool = ctx
        .scan_tail_claimer
        .as_ref()
        .and_then(|rt| rt.take_pool(Arc::as_ptr(source_metrics) as usize));
    let budget = &ctx.config.scan_byte_budget;
    let batch_size = ctx.config.batch_size;
    let grain = batch_size.max(1);
    let allow_tail = !ordered && !has_limit && num_drivers > 1;
    let effective_drivers = match &morsels {
        ScanMorsels::Fixed(fixed) => {
            budget.plan_splits(fixed.len());
            if ordered && has_limit {
                1
            } else if tail_pool.is_some() {
                num_drivers.min(fixed.len().saturating_add(2)).max(1)
            } else if allow_tail && fixed.len() < num_drivers {
                fixed
                    .iter()
                    .fold(0usize, |slots, m| {
                        slots.saturating_add((tbl_src.scan_tail_rows(m) / grain).max(1))
                    })
                    .clamp(1, num_drivers)
            } else {
                num_drivers.min(fixed.len()).max(1)
            }
        }
        ScanMorsels::Deferred(_) if ordered => 1,
        ScanMorsels::Deferred(cursor) => num_drivers.min(cursor.estimated_splits()).max(1),
    };
    let target_bytes = ctx.stage_split_policy.as_ref().map_or_else(
        || ctx.config.target_morsel_bytes(),
        |p| p.target_morsel_bytes,
    );
    let max_bytes = ctx.memory_pool.as_ref().map_or(target_bytes, |p| {
        target_bytes.min((p.limit_bytes() / effective_drivers / 4).max(1))
    });
    // Keep room for every concurrent decoder while spillable sinks retain state
    // between callbacks. A full sink can then spill on its next ingestion.
    let scan_slot = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded() && (ctx.spill_runtime.is_some() || sink_kind.can_flush_memory()))
        .map_or(0, |p| {
            max_bytes.min(p.available_bytes() / effective_drivers / 4)
        });
    let mut scan_workspace = MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec");
    scan_workspace.try_resize(scan_slot.saturating_mul(effective_drivers))?;

    let input_slot = if matches!(morsels, ScanMorsels::Deferred(_)) {
        scan_slot / 2
    } else {
        0
    };
    let decoder_slot = scan_slot - input_slot;
    let scan_sequence = std::sync::atomic::AtomicU64::new(0);
    let scan_width = scan_schema_override
        .as_ref()
        .map_or_else(
            || tbl_src.schema().nominal_row_bytes(),
            |s| s.nominal_row_bytes(),
        )
        .max(1);
    // A LIMIT or completed UNION branch may retire every driver while fixed ranges
    // are still unclaimed. Settle those ranges only after the scan succeeds.
    let early_stop_bytes = match &morsels {
        ScanMorsels::Fixed(fixed)
            if tail_pool.is_none()
                && budget.tracks_progress()
                && (has_limit || matches!(sink_kind, PipelineSinkKind::Branch { .. })) =>
        {
            fixed.iter().try_fold(0_u64, |total, split| {
                total.checked_add(split.planned_scan_bytes()?)
            })
        }
        _ => None,
    };
    let retired = std::sync::atomic::AtomicU64::new(0);
    let finish_scan = |sinks| {
        if let Some(total) = early_stop_bytes {
            let done = retired.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(pass) = &scan_pass {
                pass.complete(budget, total.saturating_sub(done));
            }
        }
        sinks
    };

    let open_active_morsel = |morsel: IoMorsel,
                              prepaid: Option<MemoryReservation>,
                              prefetcher: Option<&mut Box<dyn LocalScanPrefetcher>>,
                              mut prefetched: Option<Box<dyn Any + Send>>,
                              input_charge: Option<MemoryReservation>,
                              lookahead_charge: Option<MemoryReservation>|
     -> exn::Result<ActiveMorsel, ExecError> {
        let _scope = ctx.config.query_deadline.enter();
        let _budget = ctx.config.scan_byte_budget.enter();
        ctx.check_cancelled()?;
        let charge = prepaid
            .unwrap_or_else(|| MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec"));
        let sequence = scan_sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _morsel =
            goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel { id: sequence });
        let _scan = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator: "Scan",
            instance: Some(source_metrics.profile_id()),
            rows: 0,
        });
        let _flow_op = crate::flow::enter_op(source_metrics);
        let mut timer = ScanReadTimer::new(sequence);
        let headroom = if decoder_slot > 0 {
            (decoder_slot / 2).max(1)
        } else {
            ctx.memory_pool.as_ref().map_or(max_bytes, |pool| {
                max_bytes.min(
                    (pool.available_bytes() / effective_drivers / 2)
                        .saturating_add(charge.bytes())
                        .max(1),
                )
            })
        };
        let read_rows = batch_size.min((headroom / scan_width).max(1));
        let planned_bytes = morsel.planned_scan_bytes();

        let cursor: Box<dyn MorselBatchCursor> = if let Some(p) = prefetcher {
            match p
                .open_morsel_cursor(
                    tbl_src.as_ref(),
                    &morsel,
                    &mut prefetched,
                    read_rows,
                    headroom,
                )
                .map_err(ExecError::from_io)?
            {
                Some(c) => c,
                None => {
                    let mut queue = VecDeque::new();
                    p.read_morsel_streaming(
                        tbl_src.as_ref(),
                        &morsel,
                        prefetched,
                        read_rows,
                        headroom,
                        &mut |batch| {
                            queue.push_back(batch);
                            Ok(true)
                        },
                    )
                    .map_err(ExecError::from_io)?;
                    Box::new(EagerVecCursor(queue))
                }
            }
        } else {
            match tbl_src
                .open_morsel_cursor(&morsel, read_rows, headroom)
                .map_err(ExecError::from_io)?
            {
                Some(c) => c,
                None => Box::new(FallbackMorselCursor {
                    source: Arc::clone(&tbl_src),
                    morsel,
                    batch_size: read_rows,
                    headroom,
                    batches: None,
                }),
            }
        };

        source_metrics.add_wall_ns(timer.stop());
        Ok(ActiveMorsel {
            cursor,
            charge,
            sequence,
            timer,
            planned_bytes,
            _input_charge: input_charge,
            _lookahead_charge: lookahead_charge,
        })
    };

    let retire_active_morsel = |active: ActiveMorsel| {
        source_metrics.record_scan_timing(&active.timer.timing);
        source_metrics.add_morsels(1);
        if let Some(pass) = &scan_pass {
            if let Some(bytes) = active.planned_bytes {
                if early_stop_bytes.is_some() {
                    retired.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
                }
                pass.complete(budget, bytes);
            }
        }
        budget.finish_split();
    };

    let poll_active_morsel = |slot: &mut Option<ActiveMorsel>,
                              scratches: &mut [JoinProbeScratch],
                              sink: &mut DriverSink|
     -> exn::Result<MorselStep, ExecError> {
        let active = slot.as_mut().expect("active morsel");
        let _scope = ctx.config.query_deadline.enter();
        let _budget = ctx.config.scan_byte_budget.enter();
        ctx.check_cancelled()?;
        let poll = {
            let _morsel = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel {
                id: active.sequence,
            });
            let _scan = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
                operator: "Scan",
                instance: Some(source_metrics.profile_id()),
                rows: 0,
            });
            let _flow_op = crate::flow::enter_op(source_metrics);
            active.timer.start();
            let res = active.cursor.poll_next_batch();
            source_metrics.add_wall_ns(active.timer.stop());
            res.map_err(ExecError::from_io)?
        };

        match poll {
            MorselPoll::PendingIo { signal, observed } => Ok(MorselStep::Blocked(Some(
                DriverTicket::from_io(signal, observed),
            ))),
            MorselPoll::Done => {
                let done = slot.take().expect("active morsel");
                retire_active_morsel(done);
                Ok(MorselStep::FinishedMorsel)
            }
            MorselPoll::Batch(mut batch) => {
                let processed = (|| -> exn::Result<(), ExecError> {
                    ctx.check_cancelled()?;
                    let _morsel =
                        goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Morsel {
                            id: active.sequence,
                        });
                    if let Some(schema) = scan_schema_override
                        .as_ref()
                        .filter(|s| s.len() == batch.columns.len())
                    {
                        batch.schema = Arc::clone(schema);
                    }
                    if pipeline_limit_exhausted(steps) || sink_kind.branch_done() {
                        return Ok(());
                    }
                    let bytes = batch.decoded_bytes();
                    budget.observe_scan(batch.active_rows(), bytes);
                    active
                        .charge
                        .try_resize(bytes.saturating_sub(decoder_slot))?;
                    {
                        let _scan =
                            goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
                                operator: "Scan",
                                instance: Some(source_metrics.profile_id()),
                                rows: 0,
                            });
                        goose_ir::timeline::output(|| (batch.active_rows(), Some(bytes)));
                    }
                    source_metrics.add_output_bytes(bytes as u64);
                    source_metrics.add_rows_out(batch.active_rows() as u64);
                    source_metrics.add_batches_out(1);
                    let flow_bytes = ctx.flow_sampling_active().then_some(bytes as u64);
                    if steps.is_empty() {
                        return crate::engine::steps::feed_sink_with_bytes(
                            sink,
                            batch,
                            flow_bytes,
                            Some(&mut active.charge),
                            ctx,
                        );
                    }
                    crate::engine::steps::apply_steps_and_feed_with_bytes(
                        batch, flow_bytes, steps, scratches, sink, ctx,
                    )?;
                    Ok(())
                })();
                active.charge.shrink(active.charge.bytes());
                processed?;
                if pipeline_limit_exhausted(steps) || sink_kind.branch_done() {
                    let done = slot.take().expect("active morsel");
                    retire_active_morsel(done);
                    return Ok(MorselStep::LimitReached);
                }
                Ok(MorselStep::EmittedBatch)
            }
        }
    };

    let morsels = match morsels {
        ScanMorsels::Fixed(fixed) => fixed,
        ScanMorsels::Deferred(cursor) => {
            return run_sink_driver_tasks_quanta(
                sink_kind,
                effective_drivers,
                steps,
                ctx,
                source_metrics,
                |driver| {
                    (
                        driver,
                        None::<(IoMorsel, MemoryReservation)>,
                        None::<ActiveMorsel>,
                    )
                },
                |state| loop {
                    ctx.check_cancelled()?;
                    let (driver, pending, active) = &mut state.cursor;
                    if active.is_none() {
                        let (morsel, input) = if let Some(saved) = pending.take() {
                            saved
                        } else {
                            let capacity = ctx.memory_pool.as_ref().map_or(usize::MAX, |pool| {
                                (pool.available_bytes() / effective_drivers / 4)
                                    .saturating_add(input_slot)
                                    .max(1)
                            });
                            let _deadline = ctx.config.query_deadline.enter();
                            let _budget = budget.enter();
                            let started = Instant::now();
                            let claim =
                                cursor.next(*driver, capacity, &|| ctx.check_cancelled().is_err());
                            let ns = started.elapsed().as_nanos() as u64;
                            source_metrics.add_wall_ns(ns);
                            source_metrics.record_claim_ns(ns);
                            let Some((morsel, bytes)) = claim.map_err(ExecError::from_io)? else {
                                return Ok(false);
                            };
                            let mut input =
                                MemoryReservation::new(ctx.memory_pool.clone(), "MorselScanExec");
                            input.try_resize(bytes.saturating_sub(input_slot))?;
                            budget.plan_splits(1);
                            (morsel, input)
                        };
                        if let goose_vector::MorselIoState::Pending(sig) = morsel.io_state() {
                            state.blocked = Some(DriverBlock::ScanIo(
                                sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                            ));
                            *pending = Some((morsel, input));
                            return Ok(true);
                        }
                        *active = Some(open_active_morsel(
                            morsel,
                            None,
                            None,
                            None,
                            Some(input),
                            None,
                        )?);
                    }

                    match poll_active_morsel(active, &mut state.scratches, &mut state.sink)? {
                        MorselStep::EmittedBatch => return Ok(true),
                        MorselStep::LimitReached => return Ok(false),
                        MorselStep::Blocked(ticket) => {
                            state.blocked = Some(DriverBlock::ScanIo(ticket));
                            return Ok(true);
                        }
                        MorselStep::FinishedMorsel => continue,
                    }
                },
            );
        }
    };

    if ordered {
        let prefetchers =
            parking_lot::Mutex::new(tbl_src.create_local_prefetchers(effective_drivers));
        let total = morsels.len();
        let mut iter = morsels.into_iter();
        let driver_queues: Vec<parking_lot::Mutex<VecDeque<IoMorsel>>> = (0..effective_drivers)
            .map(|driver| {
                let start = driver * total / effective_drivers;
                let end = (driver + 1) * total / effective_drivers;
                parking_lot::Mutex::new(iter.by_ref().take(end - start).collect())
            })
            .collect();
        // Merge contiguous source ranges by their index, independently of completion order.
        return run_sink_driver_tasks_quanta(
            sink_kind,
            effective_drivers,
            steps,
            ctx,
            source_metrics,
            |driver| {
                (
                    driver,
                    std::mem::take(&mut *driver_queues[driver].lock()),
                    prefetchers.lock().pop(),
                    None::<ActiveMorsel>,
                )
            },
            |state| loop {
                let (driver, queue, prefetcher, active) = &mut state.cursor;
                if active.is_none() {
                    if queue.is_empty() && *driver + 1 == effective_drivers {
                        if let Some(pool) = &tail_pool {
                            let _deadline = ctx.config.query_deadline.enter();
                            let _budget = budget.enter();
                            let claimed = pool.claim_next_batch(2)?;
                            if !claimed.is_empty() {
                                budget.plan_splits(claimed.len());
                                queue.extend(claimed);
                            }
                        }
                    }
                    let Some(front) = queue.front() else {
                        return Ok(false);
                    };
                    ctx.check_cancelled()?;
                    if let goose_vector::MorselIoState::Pending(sig) = front.io_state() {
                        state.blocked = Some(DriverBlock::ScanIo(
                            sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                        ));
                        return Ok(true);
                    }
                    let morsel = queue.pop_front().expect("checked front");
                    *active = Some(open_active_morsel(
                        morsel,
                        None,
                        prefetcher.as_mut(),
                        None,
                        None,
                        None,
                    )?);
                }
                match poll_active_morsel(active, &mut state.scratches, &mut state.sink)? {
                    MorselStep::EmittedBatch => return Ok(true),
                    MorselStep::LimitReached => return Ok(false),
                    MorselStep::Blocked(ticket) => {
                        state.blocked = Some(DriverBlock::ScanIo(ticket));
                        return Ok(true);
                    }
                    MorselStep::FinishedMorsel => continue,
                }
            },
        )
        .map(finish_scan);
    }

    // A driver that has removed a split may still publish its unread suffix.
    // Count through publication so a peer cannot retire in that interval.
    let unclaimed = std::sync::atomic::AtomicUsize::new(morsels.len());
    let aborted = std::sync::atomic::AtomicBool::new(false);
    let allow_lookahead =
        !ordered && !has_limit && !matches!(sink_kind, PipelineSinkKind::Branch { .. });
    let lookahead_tail_cutoff = effective_drivers.saturating_mul(2);
    let fair_rows = morsels
        .iter()
        .map(IoMorsel::estimated_rows)
        .fold(0usize, usize::saturating_add)
        .div_ceil(effective_drivers);
    let dispatcher =
        MorselDispatcher::new(morsels.into_iter().map(|m| (m, None)), effective_drivers);
    // Probe once before spawning drivers so warm/non-Linux/disabled scans never probe per driver
    // and cold scans share one per-scan file-strategy cache across every driver.
    let prefetchers = parking_lot::Mutex::new(tbl_src.create_local_prefetchers(effective_drivers));
    let pop_next_split =
        |worker: &crossbeam_deque::Worker<(IoMorsel, Option<MemoryReservation>)>,
         driver: usize|
         -> exn::Result<ClaimedSplit, ExecError> {
            use std::sync::atomic::Ordering;
            let (mut morsel, mut prepaid) = loop {
                let started = Instant::now();
                let next = dispatcher.pop_ready(worker, driver, |(m, _)| m.io_state());
                source_metrics.record_claim_ns(started.elapsed().as_nanos() as u64);
                match next {
                    ReadyPop::Ready(pair) => break pair,
                    ReadyPop::Blocked(ticket) => return Ok(ClaimedSplit::Blocked(ticket)),
                    ReadyPop::Empty => {
                        let Some(pool) = &tail_pool else {
                            return Ok(ClaimedSplit::Empty);
                        };
                        let _deadline = ctx.config.query_deadline.enter();
                        let _budget = budget.enter();
                        let claimed = pool.claim_next_batch(2)?;
                        if claimed.is_empty() {
                            return Ok(ClaimedSplit::Empty);
                        }
                        unclaimed.fetch_add(claimed.len(), Ordering::Relaxed);
                        budget.plan_splits(claimed.len());
                        for m in claimed {
                            worker.push((m, None));
                        }
                    }
                }
            };
            let split = (|| -> exn::Result<(), ExecError> {
                let _deadline = ctx.config.query_deadline.enter();
                let _budget = budget.enter();
                if !allow_tail {
                    return Ok(());
                }
                loop {
                    let rows = tbl_src.scan_tail_rows(&morsel);
                    if rows / 2 < grain
                        || rows <= fair_rows / 2
                        || (rows <= fair_rows
                            && unclaimed.load(Ordering::Relaxed) >= effective_drivers)
                    {
                        break;
                    }
                    let window = rows.saturating_mul(scan_width);
                    // Split only if a child can use its seekable native decoder.
                    // A tight-memory sequential decoder must retain one owner.
                    if window > max_bytes || (decoder_slot != 0 && window > decoder_slot / 2) {
                        break;
                    }
                    let Some((left, right)) = tbl_src
                        .split_scan_tail(&morsel, grain)
                        .map_err(ExecError::from_io)?
                    else {
                        break;
                    };
                    let right_rows = right.estimated_rows();
                    if right_rows < grain
                        || left.estimated_rows() < grain
                        || left.estimated_rows().checked_add(right_rows) != Some(rows)
                    {
                        return Err(ExecError::internal("Invalid scan tail ranges").into());
                    }
                    let donor = prepaid.get_or_insert_with(|| {
                        MemoryReservation::new(ctx.memory_pool.clone(), "Scan tail")
                    });
                    if donor.bytes() == 0
                        && (ctx
                            .memory_pool
                            .as_ref()
                            .is_some_and(|p| window > p.available_bytes() / 2)
                            || donor.try_resize(window).is_err())
                    {
                        break;
                    }
                    let mut transferred =
                        MemoryReservation::new(ctx.memory_pool.clone(), "Scan tail");
                    transferred.take_charge(donor, right_rows.saturating_mul(scan_width))?;
                    unclaimed.fetch_add(1, Ordering::Relaxed);
                    budget.plan_splits(1);
                    worker.push((right, Some(transferred)));
                    morsel = left;
                }
                Ok(())
            })();
            unclaimed.fetch_sub(1, Ordering::Release);
            split?;
            Ok(ClaimedSplit::Ready(morsel, prepaid))
        };

    run_sink_driver_tasks_quanta(
        sink_kind,
        effective_drivers,
        steps,
        ctx,
        source_metrics,
        |d| {
            (
                dispatcher.take_worker(d),
                d,
                None::<(IoMorsel, Option<MemoryReservation>)>,
                None::<ActiveMorsel>,
                ScanTailDriver {
                    aborted: &aborted,
                    finished: false,
                    prefetcher: prefetchers.lock().pop(),
                    lookahead: None,
                },
            )
        },
        |state| {
            use std::sync::atomic::Ordering;
            loop {
                ctx.check_cancelled()?;
                let (worker, driver, pending, active, guard) = &mut state.cursor;
                if aborted.load(Ordering::Acquire) {
                    return Ok(false);
                }
                if active.is_none() {
                    let (morsel, prepaid, prefetched_handle, lookahead_charge) =
                        if let Some((m, p)) = pending.take() {
                            (m, p, None, None)
                        } else if let Some(saved) = guard.lookahead.take() {
                            saved
                        } else {
                            match pop_next_split(worker, *driver)? {
                                ClaimedSplit::Ready(morsel, prepaid) => {
                                    (morsel, prepaid, None, None)
                                }
                                ClaimedSplit::Blocked(ticket) => {
                                    state.blocked = Some(DriverBlock::ScanIo(ticket));
                                    return Ok(true);
                                }
                                ClaimedSplit::Empty => {
                                    state.blocked = (allow_tail
                                        && unclaimed.load(Ordering::Acquire) != 0)
                                        .then_some(DriverBlock::ScanIo(None));
                                    guard.finished = state.blocked.is_none();
                                    return Ok(state.blocked.is_some());
                                }
                            }
                        };

                    if let goose_vector::MorselIoState::Pending(sig) = morsel.io_state() {
                        if let (Some(p), Some(h)) = (&mut guard.prefetcher, prefetched_handle) {
                            p.discard(h);
                        }
                        state.blocked = Some(DriverBlock::ScanIo(
                            sig.map(|(s, o)| DriverTicket::from_io(s, o)),
                        ));
                        *pending = Some((morsel, prepaid));
                        return Ok(true);
                    }

                    if allow_lookahead
                        && guard.lookahead.is_none()
                        && guard.prefetcher.is_some()
                        && unclaimed.load(Ordering::Relaxed) >= lookahead_tail_cutoff
                    {
                        if let ClaimedSplit::Ready(next_morsel, next_prepaid) =
                            pop_next_split(worker, *driver)?
                        {
                            let prefetch_budget = if decoder_slot > 0 {
                                (decoder_slot / 2).max(1)
                            } else {
                                ctx.memory_pool.as_ref().map_or(max_bytes, |pool| {
                                    max_bytes.min(
                                        (pool.available_bytes() / effective_drivers / 2).max(1),
                                    )
                                })
                            };
                            let reserve_bytes = next_morsel
                                .planned_scan_bytes()
                                .and_then(|b| usize::try_from(b).ok())
                                .unwrap_or(prefetch_budget)
                                .min(prefetch_budget);
                            let mut lookahead_res = MemoryReservation::new(
                                ctx.memory_pool.clone(),
                                "MorselScanExec lookahead",
                            );
                            let (handle, res_opt) = if next_morsel.waiting_for_io()
                                || (reserve_bytes > 0
                                    && lookahead_res.try_resize(reserve_bytes).is_err())
                            {
                                (None, None)
                            } else {
                                let _scope = ctx.config.query_deadline.enter();
                                let _budget = budget.enter();
                                let h = guard
                                    .prefetcher
                                    .as_mut()
                                    .and_then(|p| p.prefetch(&next_morsel, reserve_bytes));
                                let r = h.is_some().then_some(lookahead_res);
                                (h, r)
                            };
                            guard.lookahead = Some((next_morsel, next_prepaid, handle, res_opt));
                        }
                    }

                    *active = Some(open_active_morsel(
                        morsel,
                        prepaid,
                        guard.prefetcher.as_mut(),
                        prefetched_handle,
                        None,
                        lookahead_charge,
                    )?);
                }

                match poll_active_morsel(active, &mut state.scratches, &mut state.sink)? {
                    MorselStep::EmittedBatch => return Ok(true),
                    MorselStep::LimitReached => {
                        guard.finished = true;
                        return Ok(false);
                    }
                    MorselStep::Blocked(ticket) => {
                        state.blocked = Some(DriverBlock::ScanIo(ticket));
                        return Ok(true);
                    }
                    MorselStep::FinishedMorsel => continue,
                }
            }
        },
    )
    .map(finish_scan)
}
