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

//! Conversions between the client transaction messages and their raft log
//! forms in `LogEntry`, such as `TxnRequest` and `RaftLogTxnRequest`.
//!
//! Every conversion destructures its input exhaustively and builds its output
//! with every field, so a field added on either side fails to compile here
//! until someone decides whether the raft log carries it.

use crate::protobuf as pb;
use crate::protobuf::boolean_expression;
use crate::protobuf::raft_log_boolean_expression;
use crate::protobuf::raft_log_txn_condition;
use crate::protobuf::raft_log_txn_op;
use crate::protobuf::txn_condition;
use crate::protobuf::txn_op;

fn convert_all<A, B: From<A>>(v: Vec<A>) -> Vec<B> {
    v.into_iter().map(B::from).collect()
}

// === TxnRequest ↔ RaftLogTxnRequest ===

impl From<pb::TxnRequest> for pb::RaftLogTxnRequest {
    fn from(x: pb::TxnRequest) -> Self {
        let pb::TxnRequest {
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

impl From<pb::RaftLogTxnRequest> for pb::TxnRequest {
    fn from(x: pb::RaftLogTxnRequest) -> Self {
        let pb::RaftLogTxnRequest {
            operations,
            condition,
            if_then,
            else_then,
        } = x;
        pb::TxnRequest {
            operations: convert_all(operations),
            condition: convert_all(condition),
            if_then: convert_all(if_then),
            else_then: convert_all(else_then),
        }
    }
}

// === KvTransactionRequest ↔ RaftLogKvTransactionRequest ===

impl From<pb::KvTransactionRequest> for pb::RaftLogKvTransactionRequest {
    fn from(x: pb::KvTransactionRequest) -> Self {
        let pb::KvTransactionRequest { branches } = x;
        pb::RaftLogKvTransactionRequest {
            branches: convert_all(branches),
        }
    }
}

impl From<pb::RaftLogKvTransactionRequest> for pb::KvTransactionRequest {
    fn from(x: pb::RaftLogKvTransactionRequest) -> Self {
        let pb::RaftLogKvTransactionRequest { branches } = x;
        pb::KvTransactionRequest {
            branches: convert_all(branches),
        }
    }
}

// === ConditionalOperation ↔ RaftLogConditionalOperation ===

impl From<pb::ConditionalOperation> for pb::RaftLogConditionalOperation {
    fn from(x: pb::ConditionalOperation) -> Self {
        let pb::ConditionalOperation {
            predicate,
            operations,
        } = x;
        pb::RaftLogConditionalOperation {
            predicate: predicate.map(pb::RaftLogBooleanExpression::from),
            operations: convert_all(operations),
        }
    }
}

impl From<pb::RaftLogConditionalOperation> for pb::ConditionalOperation {
    fn from(x: pb::RaftLogConditionalOperation) -> Self {
        let pb::RaftLogConditionalOperation {
            predicate,
            operations,
        } = x;
        pb::ConditionalOperation {
            predicate: predicate.map(pb::BooleanExpression::from),
            operations: convert_all(operations),
        }
    }
}

// === BooleanExpression ↔ RaftLogBooleanExpression ===

impl From<pb::BooleanExpression> for pb::RaftLogBooleanExpression {
    fn from(x: pb::BooleanExpression) -> Self {
        let pb::BooleanExpression {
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

impl From<pb::RaftLogBooleanExpression> for pb::BooleanExpression {
    fn from(x: pb::RaftLogBooleanExpression) -> Self {
        let pb::RaftLogBooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = x;
        pb::BooleanExpression {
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

// === TxnCondition ↔ RaftLogTxnCondition ===

impl From<pb::TxnCondition> for pb::RaftLogTxnCondition {
    fn from(x: pb::TxnCondition) -> Self {
        let pb::TxnCondition {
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

impl From<pb::RaftLogTxnCondition> for pb::TxnCondition {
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
        pb::TxnCondition {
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

// === TxnOp ↔ RaftLogTxnOp ===

impl From<pb::TxnOp> for pb::RaftLogTxnOp {
    fn from(x: pb::TxnOp) -> Self {
        let pb::TxnOp { request } = x;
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
        });
        pb::RaftLogTxnOp { request }
    }
}

impl From<pb::RaftLogTxnOp> for pb::TxnOp {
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
        });
        pb::TxnOp { request }
    }
}

// === TxnGetRequest ↔ RaftLogTxnGetRequest ===

impl From<pb::TxnGetRequest> for pb::RaftLogTxnGetRequest {
    fn from(x: pb::TxnGetRequest) -> Self {
        let pb::TxnGetRequest { key } = x;
        pb::RaftLogTxnGetRequest { key }
    }
}

impl From<pb::RaftLogTxnGetRequest> for pb::TxnGetRequest {
    fn from(x: pb::RaftLogTxnGetRequest) -> Self {
        let pb::RaftLogTxnGetRequest { key } = x;
        pb::TxnGetRequest { key }
    }
}

// === TxnPutRequest ↔ RaftLogTxnPutRequest ===

impl From<pb::TxnPutRequest> for pb::RaftLogTxnPutRequest {
    fn from(x: pb::TxnPutRequest) -> Self {
        let pb::TxnPutRequest {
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

impl From<pb::RaftLogTxnPutRequest> for pb::TxnPutRequest {
    fn from(x: pb::RaftLogTxnPutRequest) -> Self {
        let pb::RaftLogTxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        } = x;
        pb::TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }
    }
}

// === TxnDeleteRequest ↔ RaftLogTxnDeleteRequest ===

impl From<pb::TxnDeleteRequest> for pb::RaftLogTxnDeleteRequest {
    fn from(x: pb::TxnDeleteRequest) -> Self {
        let pb::TxnDeleteRequest {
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

impl From<pb::RaftLogTxnDeleteRequest> for pb::TxnDeleteRequest {
    fn from(x: pb::RaftLogTxnDeleteRequest) -> Self {
        let pb::RaftLogTxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        } = x;
        pb::TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        }
    }
}

// === TxnDeleteByPrefixRequest ↔ RaftLogTxnDeleteByPrefixRequest ===

impl From<pb::TxnDeleteByPrefixRequest> for pb::RaftLogTxnDeleteByPrefixRequest {
    fn from(x: pb::TxnDeleteByPrefixRequest) -> Self {
        let pb::TxnDeleteByPrefixRequest { prefix } = x;
        pb::RaftLogTxnDeleteByPrefixRequest { prefix }
    }
}

impl From<pb::RaftLogTxnDeleteByPrefixRequest> for pb::TxnDeleteByPrefixRequest {
    fn from(x: pb::RaftLogTxnDeleteByPrefixRequest) -> Self {
        let pb::RaftLogTxnDeleteByPrefixRequest { prefix } = x;
        pb::TxnDeleteByPrefixRequest { prefix }
    }
}

// === FetchIncreaseU64 ↔ RaftLogFetchIncreaseU64 ===

impl From<pb::FetchIncreaseU64> for pb::RaftLogFetchIncreaseU64 {
    fn from(x: pb::FetchIncreaseU64) -> Self {
        let pb::FetchIncreaseU64 {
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

impl From<pb::RaftLogFetchIncreaseU64> for pb::FetchIncreaseU64 {
    fn from(x: pb::RaftLogFetchIncreaseU64) -> Self {
        let pb::RaftLogFetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        } = x;
        pb::FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }
    }
}

// === PutSequential ↔ RaftLogPutSequential ===

impl From<pb::PutSequential> for pb::RaftLogPutSequential {
    fn from(x: pb::PutSequential) -> Self {
        let pb::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        } = x;
        pb::RaftLogPutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        }
    }
}

impl From<pb::RaftLogPutSequential> for pb::PutSequential {
    fn from(x: pb::RaftLogPutSequential) -> Self {
        let pb::RaftLogPutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        } = x;
        pb::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::protobuf::boolean_expression::CombiningOperator;
    use crate::protobuf::txn_condition::ConditionResult;

    fn s(x: &str) -> String {
        x.to_string()
    }

    fn b(x: &str) -> Vec<u8> {
        x.as_bytes().to_vec()
    }

    fn op(request: txn_op::Request) -> pb::TxnOp {
        pb::TxnOp {
            request: Some(request),
        }
    }

    /// One op of every kind, every optional field set, plus an empty op.
    fn txn_ops() -> Vec<pb::TxnOp> {
        vec![
            op(txn_op::Request::Get(pb::TxnGetRequest { key: s("k1") })),
            op(txn_op::Request::Put(pb::TxnPutRequest {
                key: s("k2"),
                value: b("v2"),
                prev_value: true,
                expire_at: Some(1_723_102_819),
                ttl_ms: Some(1_000),
                match_seq: Some(3),
            })),
            op(txn_op::Request::Delete(pb::TxnDeleteRequest {
                key: s("k3"),
                prev_value: true,
                match_seq: Some(4),
            })),
            op(txn_op::Request::DeleteByPrefix(
                pb::TxnDeleteByPrefixRequest { prefix: s("p/") },
            )),
            op(txn_op::Request::FetchIncreaseU64(pb::FetchIncreaseU64 {
                key: s("c"),
                match_seq: Some(5),
                delta: -2,
                max_value: 10,
            })),
            op(txn_op::Request::PutSequential(pb::PutSequential {
                prefix: s("q/"),
                sequence_key: s("seq"),
                value: b("v"),
                expires_at_ms: Some(2_000_000_000_000),
                ttl_ms: Some(500),
            })),
            pb::TxnOp { request: None },
        ]
    }

    /// One condition per target, a condition without target, and an unknown
    /// `ConditionResult` value.
    fn conditions() -> Vec<pb::TxnCondition> {
        let cond = |key: &str, target, expected| pb::TxnCondition {
            key: s(key),
            target,
            expected,
        };
        vec![
            cond(
                "a",
                Some(txn_condition::Target::Value(b("x"))),
                ConditionResult::Ne as i32,
            ),
            cond(
                "b",
                Some(txn_condition::Target::Seq(7)),
                ConditionResult::Ge as i32,
            ),
            cond(
                "c/",
                Some(txn_condition::Target::KeysWithPrefix(2)),
                ConditionResult::Lt as i32,
            ),
            cond("d", None, ConditionResult::Eq as i32),
            cond("e", Some(txn_condition::Target::Seq(1)), 99),
        ]
    }

    fn branches() -> Vec<pb::ConditionalOperation> {
        let nested = pb::BooleanExpression {
            operator: CombiningOperator::Or as i32,
            sub_expressions: vec![pb::BooleanExpression {
                operator: CombiningOperator::And as i32,
                sub_expressions: vec![],
                conditions: conditions(),
            }],
            conditions: conditions(),
        };
        let unknown_operator = pb::BooleanExpression {
            operator: 7,
            sub_expressions: vec![],
            conditions: vec![],
        };
        vec![
            pb::ConditionalOperation {
                predicate: Some(nested),
                operations: txn_ops(),
            },
            pb::ConditionalOperation {
                predicate: Some(unknown_operator),
                operations: vec![],
            },
            pb::ConditionalOperation {
                predicate: None,
                operations: txn_ops(),
            },
        ]
    }

    /// Nodes of older versions put `TxnRequest` in `LogEntry.transaction`,
    /// so `RaftLogTxnRequest` must encode to the same bytes.
    #[test]
    fn test_txn_request_wire_compatible() {
        let txn = pb::TxnRequest {
            operations: branches(),
            condition: conditions(),
            if_then: txn_ops(),
            else_then: txn_ops(),
        };
        let bytes = txn.encode_to_vec();

        let log = pb::RaftLogTxnRequest::from(txn.clone());
        assert_eq!(log.encode_to_vec(), bytes);
        assert_eq!(
            pb::RaftLogTxnRequest::decode(bytes.as_slice()).unwrap(),
            log
        );
        assert_eq!(pb::TxnRequest::from(log), txn);
    }

    /// Nodes of older versions put `KvTransactionRequest` in
    /// `LogEntry.kv_transaction`, so `RaftLogKvTransactionRequest` must encode to
    /// the same bytes.
    #[test]
    fn test_kv_transaction_request_wire_compatible() {
        let txn = pb::KvTransactionRequest {
            branches: branches(),
        };
        let bytes = txn.encode_to_vec();

        let log = pb::RaftLogKvTransactionRequest::from(txn.clone());
        assert_eq!(log.encode_to_vec(), bytes);
        assert_eq!(
            pb::RaftLogKvTransactionRequest::decode(bytes.as_slice()).unwrap(),
            log
        );
        assert_eq!(pb::KvTransactionRequest::from(log), txn);
    }
}
