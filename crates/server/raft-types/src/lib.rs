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

//! The types meta nodes send each other over `RaftService`, and their
//! conversions to and from the in-memory types of `databend-meta-types`
//! and `databend-meta-base`. The service crate converts its own errors to
//! and from the wire errors defined here.
//!
//! [`protobuf`] holds the raft protobuf messages and `RaftService`, in package
//! `meta`, so the RPC paths stay `/meta.RaftService/*`. Use them through a
//! module alias, such as `rpb::LogEntry`.
//!
//! The rest are the types meta nodes send each other as JSON:
//! the `Forward` request, reply and error, the forwarded `KvReadV1` request,
//! the legacy `AppendEntries` request, and `Commit.sys_data` of
//! `InstallSnapshotV004`.
//!
//! Each type here copies the serde shape of the in-memory type it stands for:
//! field names and order, `#[serde(...)]` attributes and field types. A change
//! to an in-memory type therefore no longer changes what a node of another
//! version receives; only an edit to a type in this crate does.
//!
//! openraft's own request wrappers keep openraft's serde: the legacy
//! `AppendEntries` request is openraft's `AppendEntriesRequest` over
//! [`JsonTypeConfig`], whose log entries hold this crate's [`LogEntry`]. The
//! `Forward` error, [`MetaAPIError`], holds copies of openraft's errors instead,
//! except the `StorageError` of [`Fatal::StorageError`], whose fields openraft
//! keeps private.
//!
//! The types have no name prefix. Use them through a module alias, such as
//! `use databend_meta_raft_types as rft;` and `rft::SysData`.

mod append_entries;
mod applied_state;
mod change;
mod cmd;
mod forward;
mod kv_meta;
pub mod kv_transaction;
mod log_entry;
mod log_id;
mod match_seq;
mod membership;
mod meta_api_error;
mod meta_spec;
mod node;
mod openraft_error;
mod proto_ext;
mod seq_v;
mod sys_data;
pub mod txn_reply;
mod txn_request;
mod upsert_kv;

pub use append_entries::AppendEntriesRequest;
pub use append_entries::JsonTypeConfig;
pub use applied_state::AppliedState;
pub use change::Change;
pub use cmd::Cmd;
pub use forward::ForwardRequest;
pub use forward::ForwardRequestBody;
pub use forward::ForwardResponse;
pub use forward::GetKVReq;
pub use forward::JoinRequest;
pub use forward::LeaveRequest;
pub use forward::ListKVReq;
pub use forward::MGetKVReq;
pub use forward::ReadRequest;
pub use kv_meta::KVMeta;
pub use log_entry::LogEntry;
pub use log_id::CommittedLeaderId;
pub use log_id::LogId;
pub use match_seq::MatchSeq;
pub use membership::EmptyNode;
pub use membership::Membership;
pub use membership::StoredMembership;
pub use meta_api_error::ConnectionError;
pub use meta_api_error::InvalidArgument;
pub use meta_api_error::InvalidReply;
pub use meta_api_error::MetaAPIError;
pub use meta_api_error::MetaDataError;
pub use meta_api_error::MetaDataReadError;
pub use meta_api_error::MetaNetworkError;
pub use meta_spec::Interval;
pub use meta_spec::MetaSpec;
pub use node::Endpoint;
pub use node::Node;
pub use openraft_error::ChangeMembershipError;
pub use openraft_error::ClientWriteError;
pub use openraft_error::EmptyMembership;
pub use openraft_error::Fatal;
pub use openraft_error::ForwardReason;
pub use openraft_error::ForwardToLeader;
pub use openraft_error::InProgress;
pub use openraft_error::LearnerNotFound;
pub use openraft_error::NodeMetadataChanged;
pub use openraft_error::PreconditionFailed;
pub use openraft_error::UncommittedLeaderLog;
pub use openraft_error::UnprovenReadWriteIntersection;
pub use openraft_error::UnsupportedMembershipTransition;
pub use openraft_error::WriteVoterWithoutReceiveLogs;
pub use seq_v::SeqV;
pub use sys_data::SysData;
pub use txn_reply::KvTransactionReply;
pub use txn_reply::TxnReply;
pub use txn_request::BooleanExpression;
pub use txn_request::ConditionalOperation;
pub use txn_request::FetchIncreaseU64;
pub use txn_request::PutSequential;
pub use txn_request::TxnCondition;
pub use txn_request::TxnDeleteByPrefixRequest;
pub use txn_request::TxnDeleteRequest;
pub use txn_request::TxnGetRequest;
pub use txn_request::TxnOp;
pub use txn_request::TxnPutRequest;
pub use txn_request::TxnRequest;
pub use txn_request::txn_condition;
pub use txn_request::txn_op;
pub use upsert_kv::Operation;
pub use upsert_kv::UpsertKV;

fn convert_all<T, U: From<T>>(v: Vec<T>) -> Vec<U> {
    v.into_iter().map(U::from).collect()
}

#[allow(clippy::all)]
pub mod protobuf {
    tonic::include_proto!("meta");
}

#[cfg(test)]
mod conversion_test;
#[cfg(test)]
mod golden_test;
#[cfg(test)]
mod other_versions_test;
