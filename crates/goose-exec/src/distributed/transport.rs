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

//! Synchronous framed TCP transport, RPC connection pooling, multiplexed shuffle streams,
//! and worker listener queues for distributed execution.

mod client;
mod framing;
mod listener;
pub(crate) mod mux;
pub(super) mod mux_client;
mod reactor;
#[cfg(test)]
mod tests;

use std::time::Duration;

pub(crate) const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;
const MAX_SPLIT_FRAME_BYTES: usize = 16 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const FRAME_TIMEOUT: Duration = Duration::from_secs(15);
const STAGE_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_QUEUED_CONNECTIONS: usize = 2048;
const MAX_QUEUED_STAGES: usize = 1024;
const INITIAL_FRAME_MAX_WAIT: Duration = Duration::from_secs(5);
const PUSH_SHUFFLE_HEADER_BYTES: usize = 1 + 8 + 8 + 2 + 4;

pub(crate) use client::ConnectionPool;
pub use client::RpcAuthScope;
pub use client::RpcAuthToken;
pub(super) use client::RpcTiming;
pub(super) use client::clear_credit_connections;
pub use client::probe_worker;
pub(crate) use client::push_chunk_blocking;
pub(crate) use client::push_chunk_vectored;
pub(super) use client::read_static_progress;
pub(super) use client::release_attempts;
pub(super) use client::restore_exchange_chunks;
pub(super) use client::send_result_stage;
pub use client::send_rpc;
pub use client::send_rpc_typed;
pub(super) use client::send_rpc_typed_in_pool;
pub(super) use client::send_rpc_typed_timed;
pub(super) use client::send_scan_charge;
pub use client::spawn_rpc;
pub(super) use framing::FrameHeader;
pub(super) use framing::PollHeader;
pub(super) use framing::TimeoutCache;
pub(super) use framing::frame_error;
pub(super) use framing::host_cpus;
pub(super) use framing::pool_sizes;
pub use framing::read_frame;
pub(crate) use framing::read_frame_bounded;
pub(super) use framing::with_scheduled_write;
pub use framing::write_frame;
#[cfg(test)]
pub(crate) use listener::start_listener;
pub(crate) use listener::start_listener_with_auth;
pub(crate) use listener::start_stage_listener;
