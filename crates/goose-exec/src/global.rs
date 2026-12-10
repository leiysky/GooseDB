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
use std::sync::OnceLock;

use goose_ir::GlobalContext;

use crate::distributed::transport::ConnectionPool;
use crate::pool::MorselThreadPool;

/// Execution services attached to a host context. Registries belong to the context;
/// default worker threads and pooled TCP connections can be shared across contexts.
#[derive(Default)]
pub struct ExecGlobalContext {
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
    rpc_pool: OnceLock<Arc<ConnectionPool>>,
    receive_pool: OnceLock<Arc<crate::MemoryPool>>,
}

impl ExecGlobalContext {
    pub fn current() -> Arc<Self> {
        GlobalContext::current().extension_or_init(|_| Self::default())
    }

    fn process() -> Arc<Self> {
        GlobalContext::global().extension_or_init(|_| Self::default())
    }

    pub fn with_morsel_threads(threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::new(threads))),
            ..Self::default()
        }
    }

    /// Creates an isolated worker-node pool where external caller threads never inline quanta,
    /// so every driver quantum executes strictly on the `threads` pool workers.
    pub fn with_worker_threads(threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::for_worker(threads))),
            ..Self::default()
        }
    }

    /// Uses a separate TCP connection pool for this context.
    pub fn with_isolated_rpc_pool(mut self) -> Self {
        self.rpc_pool = OnceLock::from(Arc::new(ConnectionPool::default()));
        self
    }

    pub(crate) fn morsel_pool(&self) -> Arc<MorselThreadPool> {
        self.morsel_pool
            .get_or_init(|| {
                let process = Self::process();
                if std::ptr::eq(self, process.as_ref()) {
                    Arc::new(MorselThreadPool::new(
                        GlobalContext::global().available_parallelism(),
                    ))
                } else {
                    process.morsel_pool()
                }
            })
            .clone()
    }

    pub(crate) fn receive_pool(&self) -> Arc<crate::MemoryPool> {
        self.receive_pool
            .get_or_init(|| {
                let min_cap = crate::distributed::transport::MAX_FRAME_BYTES;
                let max_cap = min_cap.saturating_mul(4);
                let cap = GlobalContext::current()
                    .memory_capacity_bytes()
                    .map_or(min_cap, |bytes| (bytes / 8).clamp(min_cap, max_cap));
                crate::MemoryPool::new(cap)
            })
            .clone()
    }

    pub(crate) fn rpc_pool(&self) -> Arc<ConnectionPool> {
        self.rpc_pool
            .get_or_init(|| {
                let process = Self::process();
                if std::ptr::eq(self, process.as_ref()) {
                    Arc::new(ConnectionPool::default())
                } else {
                    process.rpc_pool()
                }
            })
            .clone()
    }
}

/// Captures a context before handing a closure to a different host thread.
pub(crate) fn with_current<T>(run: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let context = GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    move || {
        let _context = context.enter();
        let _tenant = tenant.enter();
        run()
    }
}
