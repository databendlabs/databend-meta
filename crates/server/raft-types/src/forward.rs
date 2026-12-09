// Copyright 2021 Datafuse Labs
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

//! The `Forward` and `KvReadV1` RPCs of `RaftService`, by which a node hands
//! a request to the leader.
//!
//! Each type copies the serde shape of the type of the same name in
//! `databend_meta::message`. The conversions live there, with the in-memory
//! types.

use databend_meta_types::raft_types::NodeId;

use crate::AppliedState;
use crate::Endpoint;
use crate::LogEntry;
use crate::SeqV;

/// A node asks the leader to add it to the cluster.
///
/// The in-memory type's deprecated `grpc_api_addr` is `#[serde(skip)]`, so it
/// has no field here.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JoinRequest {
    pub node_id: NodeId,
    pub endpoint: Endpoint,
    pub grpc_api_advertise_address: Option<String>,

    /// Absent in requests from nodes built before raft TLS.
    #[serde(default)]
    pub raft_tls_advertise_address: Option<String>,

    pub role: Option<String>,
}

/// A node asks the leader to remove it from the cluster.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeaveRequest {
    pub node_id: NodeId,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GetKVReq {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MGetKVReq {
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ListKVReq {
    pub prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ForwardRequestBody {
    Ping,

    Join(JoinRequest),
    Leave(LeaveRequest),

    Write(LogEntry),

    GetKV(GetKVReq),
    MGetKV(MGetKVReq),
    ListKV(ListKVReq),
}

/// A client read that a follower forwards to the leader.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReadRequest {
    GetKV(GetKVReq),
    MGetKV(MGetKVReq),
    ListKV(ListKVReq),
}

/// `RaftRequest.data` of `RaftService.Forward`, with a [`ForwardRequestBody`],
/// and of `RaftService.KvReadV1`, with a [`ReadRequest`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ForwardRequest<B = ForwardRequestBody> {
    /// How many more times the request may be forwarded.
    pub forward_to_leader: u64,

    pub body: B,
}

/// `RaftReply.data` of `RaftService.Forward`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum ForwardResponse {
    Pong,

    Join(()),
    Leave(()),
    AppliedState(AppliedState),

    GetKV(Option<SeqV>),
    MGetKV(Vec<Option<SeqV>>),
    ListKV(Vec<(String, SeqV)>),
}
