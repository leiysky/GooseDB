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
use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread::JoinHandle;

use goose_ir::ErrorCode;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::Coordinator;
use super::NEXT_DISTRIBUTED_ID;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::start_listener_with_auth;
use crate::distributed::DistributedError;

#[derive(Default)]
struct ShardTailLog {
    current_attempt: u64,
    replay_pos: usize,
    owned: Vec<u32>,
}

struct StageTailLedger {
    total: u32,
    next: u32,
    shards: HashMap<u32, ShardTailLog>,
}

struct ScanLedger {
    budget: goose_vector::ScanByteBudget,
    workers: RwLock<Option<HashSet<String>>>,
    num_workers: u32,
    tails: Mutex<HashMap<(u64, u32), StageTailLedger>>,
}
type CreditJobs = Arc<RwLock<HashMap<u64, Arc<ScanLedger>>>>;

pub(super) struct CreditServer {
    pub(super) endpoint: ScanCreditEndpoint,
    jobs: CreditJobs,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

pub(super) struct CreditJob {
    pub(super) server: Arc<CreditServer>,
    id: u64,
    job: Arc<ScanLedger>,
}

impl CreditJob {
    pub(super) fn open_message(
        job_id: u64,
        job: Option<&CreditJob>,
        addr: &str,
    ) -> Result<WireMessage, DistributedError> {
        let budget = goose_vector::ScanByteBudget::current();
        let read_limits = budget.read_limits().cloned().unwrap_or_default();
        if budget.remaining().is_none() {
            if let Some(job) = job {
                if let Some(workers) = job.job.workers.write().as_mut() {
                    workers.insert(addr.to_owned());
                }
            }
            return Ok(WireMessage::OpenJob {
                profile_shuffle: crate::metrics::shuffle::enabled(),
                job_id,
                scan_credit: None,
                read_limits,
            });
        }
        let job = job.ok_or_else(|| {
            DistributedError::transport(
                "A distributed scan limit requires a reachable coordinator callback",
            )
        })?;
        job.job
            .workers
            .write()
            .as_mut()
            .expect("registered credit job")
            .insert(addr.to_owned());
        Ok(WireMessage::OpenJob {
            profile_shuffle: crate::metrics::shuffle::enabled(),
            job_id,
            scan_credit: Some((addr.into(), job.server.endpoint.clone())),
            read_limits,
        })
    }
}
fn charge(msg: WireMessage, jobs: &CreditJobs) -> WireMessage {
    match msg {
        WireMessage::ChargeScanBytes {
            job_id,
            worker,
            bytes,
        } => {
            let Some(job) = jobs.read().get(&job_id).cloned() else {
                return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
            };
            // Hold the per-job read guard until the debit has settled. Closing a ledger
            // fences both admitted debits and delayed RPCs which already found this job.
            let state = job.workers.read();
            let Some(workers) = state.as_ref() else {
                return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
            };
            if !workers.contains(&worker) {
                return WireMessage::error(ErrorCode::AccessDenied, "Unregistered scan reader");
            }
            match usize::try_from(bytes)
                .map_err(|_| {
                    goose_vector::IoError::overflow("Scan charge exceeds addressable size")
                })
                .and_then(|n| job.budget.charge(n))
            {
                Ok(()) => WireMessage::Ack,
                Err(e) => WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::ClaimScanTail {
            job_id,
            stage_id,
            scan_id,
            attempt,
            shard,
            tail_total,
            max_claim,
            committed_replay,
        } => {
            let Some(job) = jobs.read().get(&job_id).cloned() else {
                return WireMessage::error(ErrorCode::Cancelled, "Scan tail ledger is closed");
            };
            let state = job.workers.read();
            if state.is_none() {
                return WireMessage::error(ErrorCode::Cancelled, "Scan tail ledger is closed");
            }
            if shard >= job.num_workers {
                return WireMessage::error(ErrorCode::AccessDenied, "Invalid scan tail shard");
            }
            if tail_total == 0 {
                return WireMessage::ScanTailClaimed {
                    indices: Vec::new(),
                };
            }
            if tail_total > 1_000_000 {
                return WireMessage::error(
                    ErrorCode::MemoryLimitExceeded,
                    "Scan tail inventory exceeds bound",
                );
            }
            let mut tails = job.tails.lock();
            if tails.len() >= 4096 && !tails.contains_key(&(stage_id, scan_id)) {
                return WireMessage::error(
                    ErrorCode::MemoryLimitExceeded,
                    "Scan tail ledger entry limit exceeded",
                );
            }
            let ledger = tails
                .entry((stage_id, scan_id))
                .or_insert_with(|| StageTailLedger {
                    total: tail_total,
                    next: 0,
                    shards: HashMap::new(),
                });
            if ledger.total != tail_total {
                return WireMessage::error(
                    ErrorCode::Internal,
                    "Mismatched distributed scan tail inventory size",
                );
            }
            if ledger.shards.len() >= 4096 && !ledger.shards.contains_key(&shard) {
                return WireMessage::error(
                    ErrorCode::MemoryLimitExceeded,
                    "Scan tail shard limit exceeded",
                );
            }
            let want = max_claim.clamp(1, 64) as usize;
            let mut next = ledger.next;
            let total = ledger.total;
            let entry = ledger.shards.entry(shard).or_default();
            if attempt < entry.current_attempt {
                return WireMessage::error(ErrorCode::Cancelled, "Stale scan tail attempt");
            }
            if attempt > entry.current_attempt {
                entry.current_attempt = attempt;
                entry.replay_pos = 0;
            }
            let mut out = Vec::with_capacity(want);
            if entry.replay_pos < entry.owned.len() {
                let end = (entry.replay_pos + want).min(entry.owned.len());
                out.extend_from_slice(&entry.owned[entry.replay_pos..end]);
                entry.replay_pos = end;
            }
            if out.len() < want && !committed_replay && next < total {
                let fresh = (want - out.len()).min((total - next) as usize) as u32;
                let start = next;
                next = start + fresh;
                for idx in start..next {
                    entry.owned.push(idx);
                    out.push(idx);
                }
                entry.replay_pos = entry.owned.len();
            }
            ledger.next = next;
            WireMessage::ScanTailClaimed { indices: out }
        }
        _ => WireMessage::error(ErrorCode::Internal, "Expected scan credit request"),
    }
}
fn is_loopback_worker_addr(addr: &str) -> bool {
    addr.starts_with("127.0.0.1:") || addr.starts_with("localhost:") || addr.starts_with("[::1]:")
}

impl Drop for CreditJob {
    fn drop(&mut self) {
        self.server.jobs.write().remove(&self.id);
        self.job.workers.write().take();
    }
}

impl Coordinator {
    fn insert_credit_job(
        &self,
        bind: &str,
        host: &str,
        job_id: u64,
        keys: &[String],
    ) -> exn::Result<CreditJob, DistributedError> {
        let mut servers = self.credit_servers.lock();
        let server = match servers.entry(bind.to_owned()) {
            std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
            std::collections::hash_map::Entry::Vacant(e) => Arc::clone(e.insert(Arc::new(
                CreditServer::start(bind, host, self.auth.lock().clone())?,
            ))),
        };
        let job = Arc::new(ScanLedger {
            budget: goose_vector::ScanByteBudget::current(),
            workers: RwLock::new(Some(keys.iter().cloned().collect())),
            num_workers: u32::try_from(keys.len()).unwrap_or(u32::MAX),
            tails: Mutex::new(HashMap::new()),
        });
        server.jobs.write().insert(job_id, job.clone());
        Ok(CreditJob {
            server,
            id: job_id,
            job,
        })
    }

    /// Whether every candidate can reach a shared coordinator ledger.
    pub fn supports_scan_credit(&self, workers: &[String]) -> bool {
        self.advertise_host.is_some() || workers.iter().all(|addr| is_loopback_worker_addr(addr))
    }

    pub(super) fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<CreditJob>, DistributedError> {
        let needs_advertise = worker_addrs.iter().any(|a| !is_loopback_worker_addr(a));
        let host = if !needs_advertise {
            "127.0.0.1"
        } else {
            let Some(host) = self.advertise_host.as_deref() else {
                return Ok(None);
            };
            host
        };
        let bind = if !needs_advertise {
            "127.0.0.1:0"
        } else if host
            .trim_matches(['[', ']'])
            .parse::<std::net::Ipv6Addr>()
            .is_ok()
        {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        self.insert_credit_job(bind, host, job_id, worker_addrs)
            .map(Some)
    }
}
impl CreditServer {
    fn start(
        bind_addr: &str,
        host: &str,
        auth: Option<crate::distributed::transport::RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            DistributedError::transport(format!(
                "Failed to bind scan credit listener on {bind_addr}: {e}"
            ))
        })?;
        let port = listener
            .local_addr()
            .map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to inspect scan credit listener address: {e}"
                ))
            })?
            .port();
        let endpoint = ScanCreditEndpoint {
            addr: match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
                Ok(ip) => std::net::SocketAddr::new(ip, port).to_string(),
                Err(_) => format!("{host}:{port}"),
            },
            instance: NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed),
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let jobs = CreditJobs::default();
        let registered = Arc::clone(&jobs);
        let respond = move |msg| charge(msg, &registered);
        let handle = start_listener_with_auth(listener, Arc::clone(&shutdown), true, auth, respond)
            .map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to start scan credit listener thread: {e}"
                ))
            })?;
        Ok(Self {
            endpoint,
            jobs,
            shutdown,
            handle: Some(handle),
        })
    }
}

impl Drop for CreditServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closing_job_drains_inflight_charges_before_restoring_checkpoint() {
        let entered = std::sync::Barrier::new(2);
        let resume = std::sync::Barrier::new(2);
        let gates = Arc::new((entered, resume));
        let hook = gates.clone();
        let budget = goose_vector::ScanByteBudget::tracked(Some(12)).with_remote_charge(Some(
            Arc::new(move |_| {
                hook.0.wait();
                hook.1.wait();
                Ok(())
            }),
        ));
        let _scope = budget.enter();
        let checkpoint = budget.checkpoint();
        let coord = Coordinator::default();
        let worker = "127.0.0.1:31";
        let id = super::super::next_distributed_job_id();
        let job = coord
            .register_credit_job(id, &[worker.into()])
            .unwrap()
            .unwrap();
        let server = job.server.clone();
        let msg = || WireMessage::ChargeScanBytes {
            job_id: id,
            worker: worker.into(),
            bytes: 8,
        };
        std::thread::scope(|scope| {
            let debit = scope.spawn(|| charge(msg(), &server.jobs));
            gates.0.wait();
            let close = scope.spawn(move || drop(job));
            while server.jobs.read().contains_key(&id) {
                std::thread::yield_now();
            }
            assert!(!close.is_finished());
            gates.1.wait();
            assert!(matches!(debit.join().unwrap(), WireMessage::Ack));
            close.join().unwrap();
        });
        budget.restore_checkpoint(&checkpoint);
        assert!(matches!(
            charge(msg(), &server.jobs),
            WireMessage::Error {
                code: ErrorCode::Cancelled,
                ..
            }
        ));
        assert_eq!(budget.charged_bytes(), Some(0));
    }

    #[test]
    fn workers_share_budget_until_the_job_is_closed() {
        let budget = goose_vector::ScanByteBudget::new(Some(7));
        let _scope = budget.enter();
        let coord = Coordinator::default();
        let worker = "127.0.0.1:31";
        let other = "127.0.0.1:32";
        let id = super::super::next_distributed_job_id();
        let job = coord
            .register_credit_job(id, &[worker.into(), other.into()])
            .unwrap()
            .unwrap();
        let msg = |source: &str, bytes| WireMessage::ChargeScanBytes {
            job_id: id,
            worker: source.into(),
            bytes,
        };
        let endpoint = job.server.endpoint.clone();
        let direct = |source: &str, bytes| {
            super::super::super::transport::send_scan_charge(&endpoint, &msg(source, bytes))
        };
        assert_eq!(
            direct("unregistered", 1).unwrap_err().code,
            ErrorCode::AccessDenied
        );
        assert!(matches!(direct(worker, 4).unwrap(), WireMessage::Ack));
        assert!(matches!(direct(other, 3).unwrap(), WireMessage::Ack));
        assert!(direct(worker, 1).is_err());
        assert_eq!(budget.remaining(), Some(0));
        drop(job);
        assert_eq!(direct(other, 0).unwrap_err().code, ErrorCode::Cancelled);
    }

    #[test]
    fn scan_tail_ledger_claims_once_and_replays_mid_stage_and_committed_attempts() {
        let coord = Coordinator::default();
        let workers = ["127.0.0.1:31".into(), "127.0.0.1:32".into()];
        let id = super::super::next_distributed_job_id();
        let job = coord.register_credit_job(id, &workers).unwrap().unwrap();
        let endpoint = job.server.endpoint.clone();
        let send_claim = |attempt, shard, max_claim, committed_replay| {
            let msg = WireMessage::ClaimScanTail {
                job_id: id,
                stage_id: 3,
                scan_id: 0,
                attempt,
                shard,
                tail_total: 7,
                max_claim,
                committed_replay,
            };
            super::super::super::transport::send_scan_charge(&endpoint, &msg)
        };
        let claim = |attempt, shard, max_claim, committed_replay| match send_claim(
            attempt,
            shard,
            max_claim,
            committed_replay,
        )
        .unwrap()
        {
            WireMessage::ScanTailClaimed { indices } => indices,
            other => panic!("unexpected response: {other:?}"),
        };

        // Out-of-range shard is rejected.
        assert_eq!(
            send_claim(10, 2, 2, false).unwrap_err().code,
            ErrorCode::AccessDenied
        );

        // Initial stage run: shard 0 claims [0, 1], shard 1 claims [2, 3], shard 0 claims [4, 5].
        assert_eq!(claim(10, 0, 2, false), vec![0, 1]);
        assert_eq!(claim(10, 1, 2, false), vec![2, 3]);
        assert_eq!(claim(10, 0, 2, false), vec![4, 5]);

        // Mid-stage retry of shard 1 on attempt 11: replays [2, 3] first; overlapping stale
        // attempt 10 is fenced with Cancelled without resetting attempt 11's replay cursor!
        assert_eq!(claim(11, 1, 2, false), vec![2, 3]);
        assert_eq!(
            send_claim(10, 1, 2, false).unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert_eq!(claim(11, 1, 2, false), vec![6]);
        assert_eq!(claim(11, 1, 2, false), Vec::<u32>::new());

        // Post-commit fragment replay (`committed_replay = true`) on attempt 12: replays exact
        // frozen sets for each shard without minting new indices.
        assert_eq!(claim(12, 0, 8, true), vec![0, 1, 4, 5]);
        assert_eq!(claim(12, 0, 8, true), Vec::<u32>::new());
        assert_eq!(claim(12, 1, 8, true), vec![2, 3, 6]);
        assert_eq!(claim(12, 1, 8, true), Vec::<u32>::new());

        drop(job);
        let closed = super::super::super::transport::send_scan_charge(
            &endpoint,
            &WireMessage::ClaimScanTail {
                job_id: id,
                stage_id: 3,
                scan_id: 0,
                attempt: 13,
                shard: 0,
                tail_total: 7,
                max_claim: 2,
                committed_replay: false,
            },
        );
        assert_eq!(closed.unwrap_err().code, ErrorCode::Cancelled);
    }
}
