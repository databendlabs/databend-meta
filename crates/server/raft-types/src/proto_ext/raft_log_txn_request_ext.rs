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

//! Conversions between the transaction types and their raft log forms in the
//! protobuf `LogEntry` of `AppendV002`, such as `RaftLogTxnRequest`.
//!
//! Every conversion destructures its input exhaustively and builds its output
//! with every field, so a field added on either side fails to compile here
//! until someone decides whether the raft log carries it.

use databend_meta_types::txn_request::BooleanExpression;
use databend_meta_types::txn_request::ConditionalOperation;
use databend_meta_types::txn_request::EnableCascade;
use databend_meta_types::txn_request::FetchIncreaseU64;
use databend_meta_types::txn_request::KeyLookup;
use databend_meta_types::txn_request::MetaSpec;
use databend_meta_types::txn_request::PutCascadeKey;
use databend_meta_types::txn_request::PutSequential;
use databend_meta_types::txn_request::TxnCondition;
use databend_meta_types::txn_request::TxnDeleteByPrefixRequest;
use databend_meta_types::txn_request::TxnDeleteRequest;
use databend_meta_types::txn_request::TxnGetRequest;
use databend_meta_types::txn_request::TxnOp;
use databend_meta_types::txn_request::TxnPutRequest;
use databend_meta_types::txn_request::TxnRequest;
use databend_meta_types::txn_request::boolean_expression;
use databend_meta_types::txn_request::txn_condition;
use databend_meta_types::txn_request::txn_op;

use crate::protobuf as pb;
use crate::protobuf::raft_log_boolean_expression;
use crate::protobuf::raft_log_txn_condition;
use crate::protobuf::raft_log_txn_op;

fn convert_all<A, B: From<A>>(v: Vec<A>) -> Vec<B> {
    v.into_iter().map(B::from).collect()
}

impl From<TxnRequest> for pb::RaftLogTxnRequest {
    fn from(x: TxnRequest) -> Self {
        let TxnRequest {
            operations,
            condition,
            if_then,
            else_then,
        } = x;
        pb::RaftLogTxnRequest {
            operations: convert_all(operations),
            condition: convert_all(condition),
            if_then: convert_all(if_then),
            else_then: convert_all(else_then),
        }
    }
}

impl From<pb::RaftLogTxnRequest> for TxnRequest {
    fn from(x: pb::RaftLogTxnRequest) -> Self {
        let pb::RaftLogTxnRequest {
            operations,
            condition,
            if_then,
            else_then,
        } = x;
        TxnRequest {
            operations: convert_all(operations),
            condition: convert_all(condition),
            if_then: convert_all(if_then),
            else_then: convert_all(else_then),
        }
    }
}

impl From<ConditionalOperation> for pb::RaftLogConditionalOperation {
    fn from(x: ConditionalOperation) -> Self {
        let ConditionalOperation {
            predicate,
            operations,
        } = x;
        pb::RaftLogConditionalOperation {
            predicate: predicate.map(pb::RaftLogBooleanExpression::from),
            operations: convert_all(operations),
        }
    }
}

impl From<pb::RaftLogConditionalOperation> for ConditionalOperation {
    fn from(x: pb::RaftLogConditionalOperation) -> Self {
        let pb::RaftLogConditionalOperation {
            predicate,
            operations,
        } = x;
        ConditionalOperation {
            predicate: predicate.map(BooleanExpression::from),
            operations: convert_all(operations),
        }
    }
}

impl From<BooleanExpression> for pb::RaftLogBooleanExpression {
    fn from(x: BooleanExpression) -> Self {
        let BooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = x;
        pb::RaftLogBooleanExpression {
            operator: log_combining_operator(operator),
            sub_expressions: convert_all(sub_expressions),
            conditions: convert_all(conditions),
        }
    }
}

impl From<pb::RaftLogBooleanExpression> for BooleanExpression {
    fn from(x: pb::RaftLogBooleanExpression) -> Self {
        let pb::RaftLogBooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = x;
        BooleanExpression {
            operator: combining_operator(operator),
            sub_expressions: convert_all(sub_expressions),
            conditions: convert_all(conditions),
        }
    }
}

/// Maps a client `CombiningOperator` value to the log one.
///
/// An unknown value is kept as is, the same as decoding the bytes would.
fn log_combining_operator(v: i32) -> i32 {
    use boolean_expression::CombiningOperator as C;
    use raft_log_boolean_expression::CombiningOperator as L;

    match C::try_from(v) {
        Ok(C::And) => L::And as i32,
        Ok(C::Or) => L::Or as i32,
        Err(_) => v,
    }
}

/// Maps a log `CombiningOperator` value to the client one.
///
/// An unknown value is kept as is, the same as decoding the bytes would.
fn combining_operator(v: i32) -> i32 {
    use boolean_expression::CombiningOperator as C;
    use raft_log_boolean_expression::CombiningOperator as L;

    match L::try_from(v) {
        Ok(L::And) => C::And as i32,
        Ok(L::Or) => C::Or as i32,
        Err(_) => v,
    }
}

impl From<TxnCondition> for pb::RaftLogTxnCondition {
    fn from(x: TxnCondition) -> Self {
        let TxnCondition {
            key,
            target,
            expected,
        } = x;
        let target = target.map(|t| match t {
            txn_condition::Target::Value(v) => raft_log_txn_condition::Target::Value(v),
            txn_condition::Target::Seq(s) => raft_log_txn_condition::Target::Seq(s),
            txn_condition::Target::KeysWithPrefix(n) => {
                raft_log_txn_condition::Target::KeysWithPrefix(n)
            }
        });
        pb::RaftLogTxnCondition {
            key,
            target,
            expected: log_condition_result(expected),
        }
    }
}

impl From<pb::RaftLogTxnCondition> for TxnCondition {
    fn from(x: pb::RaftLogTxnCondition) -> Self {
        let pb::RaftLogTxnCondition {
            key,
            target,
            expected,
        } = x;
        let target = target.map(|t| match t {
            raft_log_txn_condition::Target::Value(v) => txn_condition::Target::Value(v),
            raft_log_txn_condition::Target::Seq(s) => txn_condition::Target::Seq(s),
            raft_log_txn_condition::Target::KeysWithPrefix(n) => {
                txn_condition::Target::KeysWithPrefix(n)
            }
        });
        TxnCondition {
            key,
            target,
            expected: condition_result(expected),
        }
    }
}

/// Maps a client `ConditionResult` value to the log one.
///
/// An unknown value is kept as is, the same as decoding the bytes would.
fn log_condition_result(v: i32) -> i32 {
    use raft_log_txn_condition::ConditionResult as L;
    use txn_condition::ConditionResult as C;

    match C::try_from(v) {
        Ok(C::Eq) => L::Eq as i32,
        Ok(C::Gt) => L::Gt as i32,
        Ok(C::Ge) => L::Ge as i32,
        Ok(C::Lt) => L::Lt as i32,
        Ok(C::Le) => L::Le as i32,
        Ok(C::Ne) => L::Ne as i32,
        Err(_) => v,
    }
}

/// Maps a log `ConditionResult` value to the client one.
///
/// An unknown value is kept as is, the same as decoding the bytes would.
fn condition_result(v: i32) -> i32 {
    use raft_log_txn_condition::ConditionResult as L;
    use txn_condition::ConditionResult as C;

    match L::try_from(v) {
        Ok(L::Eq) => C::Eq as i32,
        Ok(L::Gt) => C::Gt as i32,
        Ok(L::Ge) => C::Ge as i32,
        Ok(L::Lt) => C::Lt as i32,
        Ok(L::Le) => C::Le as i32,
        Ok(L::Ne) => C::Ne as i32,
        Err(_) => v,
    }
}

impl From<TxnOp> for pb::RaftLogTxnOp {
    fn from(x: TxnOp) -> Self {
        let TxnOp { request } = x;
        let request = request.map(|r| match r {
            txn_op::Request::Get(r) => raft_log_txn_op::Request::Get(r.into()),
            txn_op::Request::Put(r) => raft_log_txn_op::Request::Put(r.into()),
            txn_op::Request::Delete(r) => raft_log_txn_op::Request::Delete(r.into()),
            txn_op::Request::DeleteByPrefix(r) => {
                raft_log_txn_op::Request::DeleteByPrefix(r.into())
            }
            txn_op::Request::FetchIncreaseU64(r) => {
                raft_log_txn_op::Request::FetchIncreaseU64(r.into())
            }
            txn_op::Request::PutSequential(r) => raft_log_txn_op::Request::PutSequential(r.into()),
            txn_op::Request::PutCascadeKey(r) => raft_log_txn_op::Request::PutCascadeKey(r.into()),
            txn_op::Request::EnableCascade(r) => raft_log_txn_op::Request::EnableCascade(r.into()),
        });
        pb::RaftLogTxnOp { request }
    }
}

impl From<pb::RaftLogTxnOp> for TxnOp {
    fn from(x: pb::RaftLogTxnOp) -> Self {
        let pb::RaftLogTxnOp { request } = x;
        let request = request.map(|r| match r {
            raft_log_txn_op::Request::Get(r) => txn_op::Request::Get(r.into()),
            raft_log_txn_op::Request::Put(r) => txn_op::Request::Put(r.into()),
            raft_log_txn_op::Request::Delete(r) => txn_op::Request::Delete(r.into()),
            raft_log_txn_op::Request::DeleteByPrefix(r) => {
                txn_op::Request::DeleteByPrefix(r.into())
            }
            raft_log_txn_op::Request::FetchIncreaseU64(r) => {
                txn_op::Request::FetchIncreaseU64(r.into())
            }
            raft_log_txn_op::Request::PutSequential(r) => txn_op::Request::PutSequential(r.into()),
            raft_log_txn_op::Request::PutCascadeKey(r) => txn_op::Request::PutCascadeKey(r.into()),
            raft_log_txn_op::Request::EnableCascade(r) => txn_op::Request::EnableCascade(r.into()),
        });
        TxnOp { request }
    }
}

impl From<TxnGetRequest> for pb::RaftLogTxnGetRequest {
    fn from(x: TxnGetRequest) -> Self {
        let TxnGetRequest { key } = x;
        pb::RaftLogTxnGetRequest { key }
    }
}

impl From<pb::RaftLogTxnGetRequest> for TxnGetRequest {
    fn from(x: pb::RaftLogTxnGetRequest) -> Self {
        let pb::RaftLogTxnGetRequest { key } = x;
        TxnGetRequest { key }
    }
}

impl From<TxnPutRequest> for pb::RaftLogTxnPutRequest {
    fn from(x: TxnPutRequest) -> Self {
        let TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        } = x;
        pb::RaftLogTxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }
    }
}

impl From<pb::RaftLogTxnPutRequest> for TxnPutRequest {
    fn from(x: pb::RaftLogTxnPutRequest) -> Self {
        let pb::RaftLogTxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        } = x;
        TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }
    }
}

impl From<TxnDeleteRequest> for pb::RaftLogTxnDeleteRequest {
    fn from(x: TxnDeleteRequest) -> Self {
        let TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        } = x;
        pb::RaftLogTxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        }
    }
}

impl From<pb::RaftLogTxnDeleteRequest> for TxnDeleteRequest {
    fn from(x: pb::RaftLogTxnDeleteRequest) -> Self {
        let pb::RaftLogTxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        } = x;
        TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        }
    }
}

impl From<TxnDeleteByPrefixRequest> for pb::RaftLogTxnDeleteByPrefixRequest {
    fn from(x: TxnDeleteByPrefixRequest) -> Self {
        let TxnDeleteByPrefixRequest { prefix } = x;
        pb::RaftLogTxnDeleteByPrefixRequest { prefix }
    }
}

impl From<pb::RaftLogTxnDeleteByPrefixRequest> for TxnDeleteByPrefixRequest {
    fn from(x: pb::RaftLogTxnDeleteByPrefixRequest) -> Self {
        let pb::RaftLogTxnDeleteByPrefixRequest { prefix } = x;
        TxnDeleteByPrefixRequest { prefix }
    }
}

impl From<FetchIncreaseU64> for pb::RaftLogFetchIncreaseU64 {
    fn from(x: FetchIncreaseU64) -> Self {
        let FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        } = x;
        pb::RaftLogFetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }
    }
}

impl From<pb::RaftLogFetchIncreaseU64> for FetchIncreaseU64 {
    fn from(x: pb::RaftLogFetchIncreaseU64) -> Self {
        let pb::RaftLogFetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        } = x;
        FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }
    }
}

impl From<PutSequential> for pb::RaftLogPutSequential {
    fn from(x: PutSequential) -> Self {
        let PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner,
        } = x;
        pb::RaftLogPutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner: owner.map(Into::into),
        }
    }
}

impl From<pb::RaftLogPutSequential> for PutSequential {
    fn from(x: pb::RaftLogPutSequential) -> Self {
        let pb::RaftLogPutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner,
        } = x;
        PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner: owner.map(Into::into),
        }
    }
}

impl From<KeyLookup> for pb::RaftLogKeyLookup {
    fn from(x: KeyLookup) -> Self {
        let KeyLookup { key, match_seq } = x;
        pb::RaftLogKeyLookup { key, match_seq }
    }
}

impl From<pb::RaftLogKeyLookup> for KeyLookup {
    fn from(x: pb::RaftLogKeyLookup) -> Self {
        let pb::RaftLogKeyLookup { key, match_seq } = x;
        KeyLookup { key, match_seq }
    }
}

impl From<MetaSpec> for pb::RaftLogMetaSpec {
    fn from(x: MetaSpec) -> Self {
        let MetaSpec { expire_at, ttl_ms } = x;
        pb::RaftLogMetaSpec { expire_at, ttl_ms }
    }
}

impl From<pb::RaftLogMetaSpec> for MetaSpec {
    fn from(x: pb::RaftLogMetaSpec) -> Self {
        let pb::RaftLogMetaSpec { expire_at, ttl_ms } = x;
        MetaSpec { expire_at, ttl_ms }
    }
}

impl From<EnableCascade> for pb::RaftLogEnableCascade {
    fn from(x: EnableCascade) -> Self {
        let EnableCascade { owner } = x;
        pb::RaftLogEnableCascade {
            owner: owner.map(Into::into),
        }
    }
}

impl From<pb::RaftLogEnableCascade> for EnableCascade {
    fn from(x: pb::RaftLogEnableCascade) -> Self {
        let pb::RaftLogEnableCascade { owner } = x;
        EnableCascade {
            owner: owner.map(Into::into),
        }
    }
}

impl From<PutCascadeKey> for pb::RaftLogPutCascadeKey {
    fn from(x: PutCascadeKey) -> Self {
        let PutCascadeKey {
            target,
            value,
            meta,
            owner,
        } = x;
        pb::RaftLogPutCascadeKey {
            target: target.map(Into::into),
            value,
            meta: meta.map(Into::into),
            owner: owner.map(Into::into),
        }
    }
}

impl From<pb::RaftLogPutCascadeKey> for PutCascadeKey {
    fn from(x: pb::RaftLogPutCascadeKey) -> Self {
        let pb::RaftLogPutCascadeKey {
            target,
            value,
            meta,
            owner,
        } = x;
        PutCascadeKey {
            target: target.map(Into::into),
            value,
            meta: meta.map(Into::into),
            owner: owner.map(Into::into),
        }
    }
}
