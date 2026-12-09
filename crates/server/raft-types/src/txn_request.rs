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

//! The transaction of `Cmd::Transaction`. Each type copies the serde shape of
//! the protobuf message of the same name, which `prost` generates with the
//! serde derives in `databend-meta-proto`'s `build.rs`: fields in declaration
//! order, enum fields as `i32`, `bytes` as a sequence.

use databend_meta_types::protobuf as pb;

use crate::convert_all;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnRequest {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[serde(default)]
    pub operations: Vec<ConditionalOperation>,
    pub condition: Vec<TxnCondition>,
    pub if_then: Vec<TxnOp>,
    pub else_then: Vec<TxnOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConditionalOperation {
    pub predicate: Option<BooleanExpression>,
    pub operations: Vec<TxnOp>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BooleanExpression {
    /// A `pb::boolean_expression::CombiningOperator`.
    pub operator: i32,
    pub sub_expressions: Vec<BooleanExpression>,
    pub conditions: Vec<TxnCondition>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnCondition {
    pub key: String,
    /// A `pb::txn_condition::ConditionResult`.
    pub expected: i32,
    pub target: Option<txn_condition::Target>,
}

pub mod txn_condition {
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    pub enum Target {
        Value(Vec<u8>),
        Seq(u64),
        KeysWithPrefix(u64),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnOp {
    pub request: Option<txn_op::Request>,
}

pub mod txn_op {
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    pub enum Request {
        Get(super::TxnGetRequest),
        Put(super::TxnPutRequest),
        Delete(super::TxnDeleteRequest),
        DeleteByPrefix(super::TxnDeleteByPrefixRequest),
        FetchIncreaseU64(super::FetchIncreaseU64),
        PutSequential(super::PutSequential),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnGetRequest {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnPutRequest {
    pub key: String,
    pub value: Vec<u8>,
    pub prev_value: bool,
    pub expire_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    pub match_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnDeleteRequest {
    pub key: String,
    pub prev_value: bool,
    pub match_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TxnDeleteByPrefixRequest {
    pub prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FetchIncreaseU64 {
    pub key: String,
    pub match_seq: Option<u64>,
    pub delta: i64,
    pub max_value: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PutSequential {
    pub prefix: String,
    pub sequence_key: String,
    pub value: Vec<u8>,
    pub expires_at_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
}

impl From<pb::TxnRequest> for TxnRequest {
    fn from(v: pb::TxnRequest) -> Self {
        let pb::TxnRequest {
            operations,
            condition,
            if_then,
            else_then,
        } = v;

        Self {
            operations: convert_all(operations),
            condition: convert_all(condition),
            if_then: convert_all(if_then),
            else_then: convert_all(else_then),
        }
    }
}

impl From<TxnRequest> for pb::TxnRequest {
    fn from(v: TxnRequest) -> Self {
        let TxnRequest {
            operations,
            condition,
            if_then,
            else_then,
        } = v;

        Self {
            operations: convert_all(operations),
            condition: convert_all(condition),
            if_then: convert_all(if_then),
            else_then: convert_all(else_then),
        }
    }
}

impl From<pb::ConditionalOperation> for ConditionalOperation {
    fn from(v: pb::ConditionalOperation) -> Self {
        let pb::ConditionalOperation {
            predicate,
            operations,
        } = v;

        Self {
            predicate: predicate.map(Into::into),
            operations: convert_all(operations),
        }
    }
}

impl From<ConditionalOperation> for pb::ConditionalOperation {
    fn from(v: ConditionalOperation) -> Self {
        let ConditionalOperation {
            predicate,
            operations,
        } = v;

        Self {
            predicate: predicate.map(Into::into),
            operations: convert_all(operations),
        }
    }
}

impl From<pb::BooleanExpression> for BooleanExpression {
    fn from(v: pb::BooleanExpression) -> Self {
        let pb::BooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = v;

        Self {
            operator,
            sub_expressions: convert_all(sub_expressions),
            conditions: convert_all(conditions),
        }
    }
}

impl From<BooleanExpression> for pb::BooleanExpression {
    fn from(v: BooleanExpression) -> Self {
        let BooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = v;

        Self {
            operator,
            sub_expressions: convert_all(sub_expressions),
            conditions: convert_all(conditions),
        }
    }
}

impl From<pb::TxnCondition> for TxnCondition {
    fn from(v: pb::TxnCondition) -> Self {
        let pb::TxnCondition {
            key,
            expected,
            target,
        } = v;

        Self {
            key,
            expected,
            target: target.map(Into::into),
        }
    }
}

impl From<TxnCondition> for pb::TxnCondition {
    fn from(v: TxnCondition) -> Self {
        let TxnCondition {
            key,
            expected,
            target,
        } = v;

        Self {
            key,
            expected,
            target: target.map(Into::into),
        }
    }
}

impl From<pb::txn_condition::Target> for txn_condition::Target {
    fn from(v: pb::txn_condition::Target) -> Self {
        use pb::txn_condition::Target as T;

        match v {
            T::Value(value) => Self::Value(value),
            T::Seq(seq) => Self::Seq(seq),
            T::KeysWithPrefix(count) => Self::KeysWithPrefix(count),
        }
    }
}

impl From<txn_condition::Target> for pb::txn_condition::Target {
    fn from(v: txn_condition::Target) -> Self {
        use txn_condition::Target as T;

        match v {
            T::Value(value) => Self::Value(value),
            T::Seq(seq) => Self::Seq(seq),
            T::KeysWithPrefix(count) => Self::KeysWithPrefix(count),
        }
    }
}

impl From<pb::TxnOp> for TxnOp {
    fn from(v: pb::TxnOp) -> Self {
        let pb::TxnOp { request } = v;
        Self {
            request: request.map(Into::into),
        }
    }
}

impl From<TxnOp> for pb::TxnOp {
    fn from(v: TxnOp) -> Self {
        let TxnOp { request } = v;
        Self {
            request: request.map(Into::into),
        }
    }
}

impl From<pb::txn_op::Request> for txn_op::Request {
    fn from(v: pb::txn_op::Request) -> Self {
        use pb::txn_op::Request as R;

        match v {
            R::Get(r) => Self::Get(r.into()),
            R::Put(r) => Self::Put(r.into()),
            R::Delete(r) => Self::Delete(r.into()),
            R::DeleteByPrefix(r) => Self::DeleteByPrefix(r.into()),
            R::FetchIncreaseU64(r) => Self::FetchIncreaseU64(r.into()),
            R::PutSequential(r) => Self::PutSequential(r.into()),
        }
    }
}

impl From<txn_op::Request> for pb::txn_op::Request {
    fn from(v: txn_op::Request) -> Self {
        use txn_op::Request as R;

        match v {
            R::Get(r) => Self::Get(r.into()),
            R::Put(r) => Self::Put(r.into()),
            R::Delete(r) => Self::Delete(r.into()),
            R::DeleteByPrefix(r) => Self::DeleteByPrefix(r.into()),
            R::FetchIncreaseU64(r) => Self::FetchIncreaseU64(r.into()),
            R::PutSequential(r) => Self::PutSequential(r.into()),
        }
    }
}

impl From<pb::TxnGetRequest> for TxnGetRequest {
    fn from(v: pb::TxnGetRequest) -> Self {
        let pb::TxnGetRequest { key } = v;
        Self { key }
    }
}

impl From<TxnGetRequest> for pb::TxnGetRequest {
    fn from(v: TxnGetRequest) -> Self {
        let TxnGetRequest { key } = v;
        Self { key }
    }
}

impl From<pb::TxnPutRequest> for TxnPutRequest {
    fn from(v: pb::TxnPutRequest) -> Self {
        let pb::TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        } = v;

        Self {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }
    }
}

impl From<TxnPutRequest> for pb::TxnPutRequest {
    fn from(v: TxnPutRequest) -> Self {
        let TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        } = v;

        Self {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }
    }
}

impl From<pb::TxnDeleteRequest> for TxnDeleteRequest {
    fn from(v: pb::TxnDeleteRequest) -> Self {
        let pb::TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        } = v;

        Self {
            key,
            prev_value,
            match_seq,
        }
    }
}

impl From<TxnDeleteRequest> for pb::TxnDeleteRequest {
    fn from(v: TxnDeleteRequest) -> Self {
        let TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        } = v;

        Self {
            key,
            prev_value,
            match_seq,
        }
    }
}

impl From<pb::TxnDeleteByPrefixRequest> for TxnDeleteByPrefixRequest {
    fn from(v: pb::TxnDeleteByPrefixRequest) -> Self {
        let pb::TxnDeleteByPrefixRequest { prefix } = v;
        Self { prefix }
    }
}

impl From<TxnDeleteByPrefixRequest> for pb::TxnDeleteByPrefixRequest {
    fn from(v: TxnDeleteByPrefixRequest) -> Self {
        let TxnDeleteByPrefixRequest { prefix } = v;
        Self { prefix }
    }
}

impl From<pb::FetchIncreaseU64> for FetchIncreaseU64 {
    fn from(v: pb::FetchIncreaseU64) -> Self {
        let pb::FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        } = v;

        Self {
            key,
            match_seq,
            delta,
            max_value,
        }
    }
}

impl From<FetchIncreaseU64> for pb::FetchIncreaseU64 {
    fn from(v: FetchIncreaseU64) -> Self {
        let FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        } = v;

        Self {
            key,
            match_seq,
            delta,
            max_value,
        }
    }
}

impl From<pb::PutSequential> for PutSequential {
    fn from(v: pb::PutSequential) -> Self {
        let pb::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        } = v;

        Self {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        }
    }
}

impl From<PutSequential> for pb::PutSequential {
    fn from(v: PutSequential) -> Self {
        let PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        } = v;

        Self {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        }
    }
}
