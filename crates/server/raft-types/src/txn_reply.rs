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
//! carries it. Each type copies the serde shape of the protobuf message of
//! the same name, which `prost` generates with the serde derives in
//! `databend-meta-proto`'s `build.rs`: fields in declaration order, `bytes`
//! as a sequence.
//!
//! [`SeqV`] and [`KvMeta`] here are the protobuf records, whose fields are in
//! another order than those of [`crate::SeqV`].

use databend_meta_types::protobuf as pb;

use crate::convert_all;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KvTransactionReply {
    pub executed_branch: Option<u32>,
    pub responses: Vec<TxnOpResponse>,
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
}

impl From<pb::KvTransactionReply> for KvTransactionReply {
    fn from(v: pb::KvTransactionReply) -> Self {
        let pb::KvTransactionReply {
            executed_branch,
            responses,
        } = v;

        Self {
            executed_branch,
            responses: convert_all(responses),
        }
    }
}

impl From<KvTransactionReply> for pb::KvTransactionReply {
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

impl From<pb::TxnOpResponse> for TxnOpResponse {
    fn from(v: pb::TxnOpResponse) -> Self {
        let pb::TxnOpResponse { response } = v;
        Self {
            response: response.map(Into::into),
        }
    }
}

impl From<TxnOpResponse> for pb::TxnOpResponse {
    fn from(v: TxnOpResponse) -> Self {
        let TxnOpResponse { response } = v;
        Self {
            response: response.map(Into::into),
        }
    }
}

impl From<pb::txn_op_response::Response> for txn_op_response::Response {
    fn from(v: pb::txn_op_response::Response) -> Self {
        use pb::txn_op_response::Response as R;

        match v {
            R::Get(r) => Self::Get(r.into()),
            R::Put(r) => Self::Put(r.into()),
            R::Delete(r) => Self::Delete(r.into()),
            R::DeleteByPrefix(r) => Self::DeleteByPrefix(r.into()),
            R::FetchIncreaseU64(r) => Self::FetchIncreaseU64(r.into()),
        }
    }
}

impl From<txn_op_response::Response> for pb::txn_op_response::Response {
    fn from(v: txn_op_response::Response) -> Self {
        use txn_op_response::Response as R;

        match v {
            R::Get(r) => Self::Get(r.into()),
            R::Put(r) => Self::Put(r.into()),
            R::Delete(r) => Self::Delete(r.into()),
            R::DeleteByPrefix(r) => Self::DeleteByPrefix(r.into()),
            R::FetchIncreaseU64(r) => Self::FetchIncreaseU64(r.into()),
        }
    }
}

impl From<pb::TxnGetResponse> for TxnGetResponse {
    fn from(v: pb::TxnGetResponse) -> Self {
        let pb::TxnGetResponse { key, value } = v;
        Self {
            key,
            value: value.map(Into::into),
        }
    }
}

impl From<TxnGetResponse> for pb::TxnGetResponse {
    fn from(v: TxnGetResponse) -> Self {
        let TxnGetResponse { key, value } = v;
        Self {
            key,
            value: value.map(Into::into),
        }
    }
}

impl From<pb::TxnPutResponse> for TxnPutResponse {
    fn from(v: pb::TxnPutResponse) -> Self {
        let pb::TxnPutResponse {
            key,
            prev_value,
            current,
        } = v;

        Self {
            key,
            prev_value: prev_value.map(Into::into),
            current: current.map(Into::into),
        }
    }
}

impl From<TxnPutResponse> for pb::TxnPutResponse {
    fn from(v: TxnPutResponse) -> Self {
        let TxnPutResponse {
            key,
            prev_value,
            current,
        } = v;

        Self {
            key,
            prev_value: prev_value.map(Into::into),
            current: current.map(Into::into),
        }
    }
}

impl From<pb::TxnDeleteResponse> for TxnDeleteResponse {
    fn from(v: pb::TxnDeleteResponse) -> Self {
        let pb::TxnDeleteResponse {
            key,
            success,
            prev_value,
        } = v;

        Self {
            key,
            success,
            prev_value: prev_value.map(Into::into),
        }
    }
}

impl From<TxnDeleteResponse> for pb::TxnDeleteResponse {
    fn from(v: TxnDeleteResponse) -> Self {
        let TxnDeleteResponse {
            key,
            success,
            prev_value,
        } = v;

        Self {
            key,
            success,
            prev_value: prev_value.map(Into::into),
        }
    }
}

impl From<pb::TxnDeleteByPrefixResponse> for TxnDeleteByPrefixResponse {
    fn from(v: pb::TxnDeleteByPrefixResponse) -> Self {
        let pb::TxnDeleteByPrefixResponse { prefix, count } = v;
        Self { prefix, count }
    }
}

impl From<TxnDeleteByPrefixResponse> for pb::TxnDeleteByPrefixResponse {
    fn from(v: TxnDeleteByPrefixResponse) -> Self {
        let TxnDeleteByPrefixResponse { prefix, count } = v;
        Self { prefix, count }
    }
}

impl From<pb::FetchIncreaseU64Response> for FetchIncreaseU64Response {
    fn from(v: pb::FetchIncreaseU64Response) -> Self {
        let pb::FetchIncreaseU64Response {
            key,
            before_seq,
            before,
            after_seq,
            after,
        } = v;

        Self {
            key,
            before_seq,
            before,
            after_seq,
            after,
        }
    }
}

impl From<FetchIncreaseU64Response> for pb::FetchIncreaseU64Response {
    fn from(v: FetchIncreaseU64Response) -> Self {
        let FetchIncreaseU64Response {
            key,
            before_seq,
            before,
            after_seq,
            after,
        } = v;

        Self {
            key,
            before_seq,
            before,
            after_seq,
            after,
        }
    }
}

impl From<pb::SeqV> for SeqV {
    fn from(v: pb::SeqV) -> Self {
        let pb::SeqV { seq, data, meta } = v;
        Self {
            seq,
            data,
            meta: meta.map(Into::into),
        }
    }
}

impl From<SeqV> for pb::SeqV {
    fn from(v: SeqV) -> Self {
        let SeqV { seq, data, meta } = v;
        Self {
            seq,
            data,
            meta: meta.map(Into::into),
        }
    }
}

impl From<pb::KvMeta> for KvMeta {
    fn from(v: pb::KvMeta) -> Self {
        let pb::KvMeta {
            expire_at,
            proposed_at_ms,
        } = v;

        Self {
            expire_at,
            proposed_at_ms,
        }
    }
}

impl From<KvMeta> for pb::KvMeta {
    fn from(v: KvMeta) -> Self {
        let KvMeta {
            expire_at,
            proposed_at_ms,
        } = v;

        Self {
            expire_at,
            proposed_at_ms,
        }
    }
}
