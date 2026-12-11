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

//! The types databend-meta writes to disk, and their conversions to and from
//! the in-memory types of `databend-meta-types`.
//!
//! Each type here copies the serde shape of the in-memory type it stands for:
//! field names and order, `#[serde(...)]` attributes and field types. A change
//! to an in-memory type, or to openraft or state-machine-api, therefore no
//! longer changes what is on disk; only an edit to a type in this crate does.
//!
//! The types have no name prefix. Use them through a module alias, such as
//! `use databend_meta_storage_types as st;` and `st::SysData`.

mod cmd;
mod expire;
mod kv_meta;
pub mod kv_transaction;
mod log_entry;
mod log_id;
mod match_seq;
mod membership;
mod meta_spec;
mod node;
mod seq_v;
mod sys_data;
mod txn_request;
mod upsert_kv;
mod vote;

pub use cmd::Cmd;
pub use expire::ExpireKey;
pub use expire::ExpireValue;
pub use kv_meta::KVMeta;
pub use log_entry::Entry;
pub use log_entry::EntryPayload;
pub use log_entry::LogEntry;
pub use log_id::CommittedLeaderId;
pub use log_id::LogId;
pub use match_seq::MatchSeq;
pub use membership::EmptyNode;
pub use membership::Membership;
pub use membership::StoredMembership;
pub use meta_spec::Interval;
pub use meta_spec::MetaSpec;
pub use node::Endpoint;
pub use node::Node;
pub use seq_v::SeqNum;
pub use seq_v::SeqV;
pub use sys_data::SysData;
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
pub use vote::LeaderId;
pub use vote::Vote;

fn convert_all<T, U: From<T>>(v: Vec<T>) -> Vec<U> {
    v.into_iter().map(U::from).collect()
}

#[cfg(test)]
mod conversion_test;
#[cfg(test)]
mod other_versions_test;
