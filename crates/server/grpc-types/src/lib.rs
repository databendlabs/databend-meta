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

//! The types the server reads and writes as JSON on `MetaService`: the
//! requests of the legacy `KvApi` and of `KvReadV1`, and the `KvApi` reply.
//! Also the conversions between the protobuf messages of `MetaService` and
//! the in-memory types: [`txn_request_from_pb`], [`txn_reply_to_pb`] and
//! [`txn_reply_by_path`] for `MetaService.Transaction`, and
//! [`kv_transaction_from_pb`] and
//! [`kv_transaction_reply_to_pb`] for `MetaService.KvTransaction`.
//!
//! The records convert to and from their in-memory types of
//! `databend-meta-types`. The request enums have no such counterpart: the
//! server matches on them, and the read requests convert to the types of
//! `databend_meta::message`.
//!
//! Each type here copies the serde shape of the type a client sends or reads:
//! field names and order, `#[serde(...)]` attributes and field types. A change
//! to an in-memory type, to a client crate or to map-api therefore no longer
//! changes what the server accepts or replies; only an edit to a type in this
//! crate does.
//!
//! The types have no name prefix. Use them through a module alias, such as
//! `use databend_meta_grpc_types as gt;` and `gt::KvApiRequest`.

mod change;
mod kv_meta;
mod kv_transaction;
mod match_seq;
mod meta_spec;
mod request;
mod seq_v;
mod txn_reply;
mod txn_request;
mod upsert_kv;

pub use change::Change;
pub use kv_meta::KVMeta;
pub use kv_transaction::kv_transaction_from_pb;
pub use match_seq::MatchSeq;
pub use meta_spec::Interval;
pub use meta_spec::MetaSpec;
pub use request::GetKVReq;
pub use request::KvApiRequest;
pub use request::KvReadV1Request;
pub use request::ListKVReq;
pub use request::MGetKVReq;
pub use seq_v::SeqV;
pub use txn_reply::kv_transaction_reply_to_pb;
pub use txn_reply::txn_reply_by_path;
pub use txn_reply::txn_reply_to_pb;
pub use txn_request::txn_request_from_pb;
pub use upsert_kv::Operation;
pub use upsert_kv::UpsertKV;

#[cfg(test)]
mod same_encoding_test;
