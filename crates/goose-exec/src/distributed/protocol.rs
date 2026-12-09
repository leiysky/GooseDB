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

//! Binary wire protocol codecs and RPC message definitions for distributed execution.

mod buf;
mod plan_codec;
#[cfg(test)]
mod tests;
mod wire;

pub use buf::BufReader;
pub use buf::BufWriter;
pub use plan_codec::decode_datatype;
pub use plan_codec::decode_expr;
pub use plan_codec::decode_partitioning;
pub use plan_codec::decode_physical_plan;
pub use plan_codec::decode_profile_node;
pub use plan_codec::decode_scalar;
pub use plan_codec::decode_schema;
pub use plan_codec::decode_sink_spec;
pub use plan_codec::encode_datatype;
pub use plan_codec::encode_expr;
pub use plan_codec::encode_partitioning;
pub use plan_codec::encode_physical_plan;
pub use plan_codec::encode_profile_node;
pub use plan_codec::encode_scalar;
pub use plan_codec::encode_schema;
pub use plan_codec::encode_sink_spec;
pub(crate) use wire::incompatible_version;
pub use wire::BucketStat;
pub use wire::ChunkPayload;
pub use wire::ChunkRun;
pub use wire::EncodedStageScan;
pub use wire::IncomingExchangeSpec;
pub use wire::KeyRange;
pub use wire::ObjectStoreShuffleSpec;
pub use wire::OutgoingExchange;
pub use wire::PeerLinkFeedback;
pub use wire::ScanCreditEndpoint;
pub use wire::ShuffleStreamId;
pub use wire::SkewChunkSlice;
pub use wire::WireMessage;
pub use wire::COMPLETION_BUCKET;
pub use wire::PROTOCOL_VERSION;
