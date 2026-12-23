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

//! The reply of `Cmd::KvTransaction`, as `AppliedState::KvTransactionReply`
//! carries it. Each type keeps the serde shape that the protobuf message of
//! the same name had when `databend-meta-proto`'s `build.rs` derived serde
//! for it: fields in declaration order, `bytes` as a sequence. It converts to
//! and from the in-memory `kv_transaction::Reply`.
//!
//! [`SeqV`] and [`KvMeta`] here are the protobuf records, whose fields are in
//! another order than those of [`crate::SeqV`].

use databend_meta_types::kv_transaction;
use databend_meta_types::kv_transaction::op_response;

use crate::convert_all;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KvTransactionReply {
    pub executed_branch: Option<u32>,
    pub responses: Vec<TxnOpResponse>,
}

/// The reply to `Cmd::Transaction` that a leader of a version before
/// 260312.0.0 sends, as `AppliedState::TxnReply`: the serde of the protobuf
/// `TxnReply` of those versions.
///
/// It names the branch that ran by `success` and `execution_path`, as
/// `MetaService.Transaction` returns them, not by index, so it converts to no
/// in-memory reply. This version decodes it and never sends it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnReply {
    pub success: bool,
    pub responses: Vec<TxnOpResponse>,
    pub execution_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnOpResponse {
    pub response: Option<txn_op_response::Response>,
}

pub mod txn_op_response {
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    pub enum Response {
        Get(super::TxnGetResponse),
        Put(super::TxnPutResponse),
        Delete(super::TxnDeleteResponse),
        DeleteByPrefix(super::TxnDeleteByPrefixResponse),
        FetchIncreaseU64(super::FetchIncreaseU64Response),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnGetResponse {
    pub key: String,
    pub value: Option<SeqV>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnPutResponse {
    pub key: String,
    pub prev_value: Option<SeqV>,
    pub current: Option<SeqV>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnDeleteResponse {
    pub key: String,
    pub success: bool,
    pub prev_value: Option<SeqV>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnDeleteByPrefixResponse {
    pub prefix: String,
    pub count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FetchIncreaseU64Response {
    pub key: String,
    pub before_seq: u64,
    pub before: u64,
    pub after_seq: u64,
    pub after: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SeqV {
    pub seq: u64,
    pub data: Vec<u8>,
    pub meta: Option<KvMeta>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KvMeta {
    pub expire_at: Option<u64>,
    pub proposed_at_ms: Option<u64>,

    /// Added after the serde shape above was frozen. Left out while `None`,
    /// so a reply without cascade ids keeps its bytes; a node of an older
    /// version ignores the field, and a reply from one reads as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cascade_id: Option<u64>,

    /// Added with `cascade_id`, in the same way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_cascade_id: Option<u64>,
}

impl From<kv_transaction::Reply> for KvTransactionReply {
    fn from(v: kv_transaction::Reply) -> Self {
        let kv_transaction::Reply {
            executed_branch,
            responses,
        } = v;

        Self {
            executed_branch,
            responses: convert_all(responses),
        }
    }
}

impl From<KvTransactionReply> for kv_transaction::Reply {
    fn from(v: KvTransactionReply) -> Self {
        let KvTransactionReply {
            executed_branch,
            responses,
        } = v;

        Self {
            executed_branch,
            responses: convert_all(responses),
        }
    }
}

impl From<kv_transaction::OpResponse> for TxnOpResponse {
    fn from(v: kv_transaction::OpResponse) -> Self {
        let kv_transaction::OpResponse { response } = v;
        Self {
            response: response.map(Into::into),
        }
    }
}

impl From<TxnOpResponse> for kv_transaction::OpResponse {
    fn from(v: TxnOpResponse) -> Self {
        let TxnOpResponse { response } = v;
        Self {
            response: response.map(Into::into),
        }
    }
}

impl From<op_response::Response> for txn_op_response::Response {
    fn from(v: op_response::Response) -> Self {
        use op_response::Response as R;

        match v {
            R::Get(op_response::Get { key, value }) => Self::Get(TxnGetResponse {
                key,
                value: value.map(Into::into),
            }),
            R::Put(op_response::Put {
                key,
                prev_value,
                current,
            }) => Self::Put(TxnPutResponse {
                key,
                prev_value: prev_value.map(Into::into),
                current: current.map(Into::into),
            }),
            R::Delete(op_response::Delete {
                key,
                success,
                prev_value,
            }) => Self::Delete(TxnDeleteResponse {
                key,
                success,
                prev_value: prev_value.map(Into::into),
            }),
            R::DeleteByPrefix(op_response::DeleteByPrefix { prefix, count }) => {
                Self::DeleteByPrefix(TxnDeleteByPrefixResponse { prefix, count })
            }
            R::FetchIncreaseU64(op_response::FetchIncreaseU64 {
                key,
                before_seq,
                before,
                after_seq,
                after,
            }) => Self::FetchIncreaseU64(FetchIncreaseU64Response {
                key,
                before_seq,
                before,
                after_seq,
                after,
            }),
        }
    }
}

impl From<txn_op_response::Response> for op_response::Response {
    fn from(v: txn_op_response::Response) -> Self {
        use txn_op_response::Response as R;

        match v {
            R::Get(TxnGetResponse { key, value }) => Self::Get(op_response::Get {
                key,
                value: value.map(Into::into),
            }),
            R::Put(TxnPutResponse {
                key,
                prev_value,
                current,
            }) => Self::Put(op_response::Put {
                key,
                prev_value: prev_value.map(Into::into),
                current: current.map(Into::into),
            }),
            R::Delete(TxnDeleteResponse {
                key,
                success,
                prev_value,
            }) => Self::Delete(op_response::Delete {
                key,
                success,
                prev_value: prev_value.map(Into::into),
            }),
            R::DeleteByPrefix(TxnDeleteByPrefixResponse { prefix, count }) => {
                Self::DeleteByPrefix(op_response::DeleteByPrefix { prefix, count })
            }
            R::FetchIncreaseU64(FetchIncreaseU64Response {
                key,
                before_seq,
                before,
                after_seq,
                after,
            }) => Self::FetchIncreaseU64(op_response::FetchIncreaseU64 {
                key,
                before_seq,
                before,
                after_seq,
                after,
            }),
        }
    }
}

impl From<databend_meta_types::SeqV> for SeqV {
    fn from(v: databend_meta_types::SeqV) -> Self {
        let databend_meta_types::SeqV { seq, meta, data } = v;
        Self {
            seq,
            data,
            meta: meta.map(Into::into),
        }
    }
}

impl From<SeqV> for databend_meta_types::SeqV {
    fn from(v: SeqV) -> Self {
        let SeqV { seq, data, meta } = v;
        Self {
            seq,
            meta: meta.map(Into::into),
            data,
        }
    }
}

impl From<databend_meta_types::KVMeta> for KvMeta {
    fn from(v: databend_meta_types::KVMeta) -> Self {
        let databend_meta_types::KVMeta {
            expire_at,
            proposed_at_ms,
            owner_cascade_id,
            cascade_id,
        } = v;
        Self {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        }
    }
}

impl From<KvMeta> for databend_meta_types::KVMeta {
    fn from(v: KvMeta) -> Self {
        let KvMeta {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        } = v;
        Self {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        }
    }
}
