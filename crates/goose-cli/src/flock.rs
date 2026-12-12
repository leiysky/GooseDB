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

//! An invocation-scoped, read-only SQL target.

mod size;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::DesiredPoolState;
use goose_control::HttpControlServer;
use goose_control::WorkerProvisioner;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::auth::generate_dev_token;
use goose_io::workspace::WorkspaceSpec;
use parking_lot::Mutex;

pub(crate) use self::size::LocalConfig;
use self::size::Size;
pub(crate) use self::size::show_sizes;
use crate::config::CoordinatorTarget;
use crate::error::CliError;

// The CLI owns all registrations on its private loopback server. Workers use
// the same RPC path as external nodes and leave when the pool drains them.
struct LocalWorkers {
    control: ControlPlane,
    auth: RpcAuthToken,
    size: Size,
    workers: Mutex<BTreeMap<String, WorkerNode>>,
}

impl LocalWorkers {
    fn apply(&self, desired: &DesiredPoolState) -> exn::Result<(), ControlError> {
        let mut workers = self.workers.lock();
        for id in &desired.drain_worker_ids {
            if workers.get(id).is_some_and(|w| w.active_tasks() == 0) {
                workers.remove(id);
            }
        }
        for (id, worker) in workers.iter() {
            if self
                .control
                .cluster
                .heartbeat(id, worker.active_tasks(), None)
                .is_err()
            {
                self.control.register_worker(
                    id.clone(),
                    worker.addr(),
                    None,
                    worker.cpu_cores(),
                )?;
            }
        }
        while workers.len() < desired.desired_workers {
            let id = format!("local-{}", goose_io::new_run_id());
            let config = ExecutionConfig::default()
                .with_num_drivers(self.size.cpu)
                .with_memory_limit_bytes(Some(self.size.memory_bytes));
            let worker = WorkerNode::start_with_storage_and_token(
                "127.0.0.1:0",
                config,
                goose_io::io_storage_provider_with_spill_dir(None),
                Some(self.auth.clone()),
            )
            .map_err(ControlError::from_distributed)?;
            self.control
                .register_worker(id.clone(), worker.addr(), None, worker.cpu_cores())?;
            workers.insert(id, worker);
        }
        Ok(())
    }
}

struct LocalProvisioner(Arc<LocalWorkers>);

impl WorkerProvisioner for LocalProvisioner {
    fn name(&self) -> &'static str {
        "local"
    }

    fn poll_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(1))
    }

    fn reconcile<'a>(
        &'a self,
        desired: &'a DesiredPoolState,
    ) -> goose_io::BoxFuture<'a, exn::Result<(), ControlError>> {
        let state = self.0.clone();
        let desired = desired.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || state.apply(&desired))
                .await
                .map_err(|err| ControlError::internal(format!("Local worker task failed: {err}")))?
        })
    }
}

pub(crate) async fn run(
    spec: LocalConfig,
    workspace: WorkspaceSpec,
    script: Option<&str>,
    source: &str,
    mode: crate::repl::ReplSettings,
) -> exn::Result<(), CliError> {
    let reader = generate_dev_token().map_err(CliError::from_io)?;
    let secret = generate_dev_token().map_err(CliError::from_io)?;
    let mut tokens = StaticTokens::default();
    tokens
        .add(
            &reader,
            Principal {
                subject: "reader".into(),
                scopes: ["query:read".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .map_err(CliError::from_io)?;
    let scratch = tempfile::tempdir().map_err(CliError::from_output)?;
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: spec.size.cpu,
        memory_limit_bytes: Some(spec.size.memory_bytes),
        spill_dir: Some(scratch.path().join("spill")),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(200)),
        goose_control::JobOptions {
            authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
            cluster_auth: Some(
                goose_control::BearerToken::new(secret.clone()).map_err(CliError::from_control)?,
            ),
            scratch_dir: Some(scratch.path().to_owned()),
            ..Default::default()
        },
    )
    .map_err(CliError::from_control)?;
    crate::serve::reload_workspace_blocking(control.clone(), None, workspace).await?;
    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .map_err(CliError::from_control)?;
    let endpoint = format!("http://{}", server.local_addr());
    control.set_coordinator_http_url(endpoint.clone());
    let workers = LocalWorkers {
        control: control.clone(),
        auth: RpcAuthToken::new(secret),
        size: spec.size,
        workers: Mutex::default(),
    };
    let _pool = control
        .cluster
        .start_pool(
            goose_control::PoolConfig {
                max_workers: spec.max_nodes - 1,
                prewarm_enabled: false,
                ..Default::default()
            },
            endpoint.clone(),
            Box::new(LocalProvisioner(Arc::new(workers))),
        )
        .map_err(CliError::from_control)?;
    let (shutdown, guard) = asyncband::shutdown::new();
    let watch = guard.watch();
    let task = tokio::spawn(server.serve(watch));
    let result = crate::sql::run_remote_sql(
        &CoordinatorTarget {
            endpoint,
            token: Some(reader),
        },
        WorkspaceSpec::default(),
        script,
        source,
        "local Flock".into(),
        mode,
    )
    .await;
    shutdown.request_shutdown();
    task.await
        .map_err(|e| CliError::internal(format!("Local Flock failed: {e}")))?
        .map_err(CliError::from_control)?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_workers_register_at_the_requested_width_and_drain() {
        let secret = generate_dev_token().unwrap();
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(goose_control::MemoryJobStore::new(1)),
                goose_control::JobOptions {
                    cluster_auth: Some(goose_control::BearerToken::new(secret.clone()).unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        let nodes = LocalWorkers {
            control: control.clone(),
            auth: RpcAuthToken::new(secret),
            size: Size {
                cpu: 1,
                memory_bytes: 128 << 20,
            },
            workers: Mutex::default(),
        };
        let mut desired = DesiredPoolState {
            desired_workers: 1,
            min_workers: 0,
            max_workers: 1,
            drain_worker_ids: vec![],
            coordinator_http_url: String::new(),
            shuffle_uri: None,
        };
        nodes.apply(&desired).unwrap();
        nodes.apply(&desired).unwrap();
        let active = control.cluster.healthy_workers();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].cpu_cores, 1);
        let id = active[0].worker_id.clone();
        control.cluster.drain_worker(&id).unwrap();
        desired.desired_workers = 0;
        desired.drain_worker_ids.push(id);
        nodes.apply(&desired).unwrap();
        assert!(nodes.workers.lock().is_empty());
    }
}
