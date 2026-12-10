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

//! Conversions between [`Transaction`] and its raft log form in the protobuf
//! `LogEntry` of `AppendV002`, `RaftLogKvTransactionRequest`.
//!
//! Each conversion builds and reads the raft log form as the conversion to
//! and from the client's `KvTransactionRequest` in `convert` does, so the raft
//! log keeps the bytes it had when it went through that message.

use databend_meta_types::kv_transaction::Branch;
use databend_meta_types::kv_transaction::CompareOperator;
use databend_meta_types::kv_transaction::Condition;
use databend_meta_types::kv_transaction::Operand;
use databend_meta_types::kv_transaction::Operation;
use databend_meta_types::kv_transaction::Predicate;
use databend_meta_types::kv_transaction::Transaction;
use databend_meta_types::kv_transaction::operation;
use log::warn;

use crate::protobuf as pb;
use crate::protobuf::raft_log_boolean_expression::CombiningOperator;
use crate::protobuf::raft_log_txn_condition;
use crate::protobuf::raft_log_txn_condition::ConditionResult;
use crate::protobuf::raft_log_txn_op;

impl From<Transaction> for pb::RaftLogKvTransactionRequest {
    fn from(txn: Transaction) -> Self {
        let Transaction { branches } = txn;
        pb::RaftLogKvTransactionRequest {
            branches: branches.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<pb::RaftLogKvTransactionRequest> for Transaction {
    fn from(req: pb::RaftLogKvTransactionRequest) -> Self {
        let pb::RaftLogKvTransactionRequest { branches } = req;
        Transaction {
            branches: branches.into_iter().map(Branch::from).collect(),
        }
    }
}

impl From<Branch> for pb::RaftLogConditionalOperation {
    fn from(b: Branch) -> Self {
        let Branch {
            predicate,
            operations,
        } = b;

        let predicate = if predicate.is_always_true() {
            None
        } else {
            Some(pb::RaftLogBooleanExpression::from(predicate))
        };
        pb::RaftLogConditionalOperation {
            predicate,
            operations: operations.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<pb::RaftLogConditionalOperation> for Branch {
    fn from(co: pb::RaftLogConditionalOperation) -> Self {
        let pb::RaftLogConditionalOperation {
            predicate,
            operations,
        } = co;

        Branch {
            predicate: predicate
                .map(Predicate::from)
                .unwrap_or_else(Predicate::always_true),
            operations: operations.into_iter().map(Operation::from).collect(),
        }
    }
}

impl From<Predicate> for pb::RaftLogBooleanExpression {
    fn from(p: Predicate) -> Self {
        let (operator, children) = match p {
            Predicate::And(children) => (CombiningOperator::And, children),
            Predicate::Or(children) => (CombiningOperator::Or, children),
            Predicate::Leaf(cond) => {
                return pb::RaftLogBooleanExpression {
                    operator: CombiningOperator::And as i32,
                    sub_expressions: vec![],
                    conditions: vec![pb::RaftLogTxnCondition::from(cond)],
                };
            }
        };

        let mut sub_expressions = vec![];
        let mut conditions = vec![];
        for child in children {
            match child {
                Predicate::Leaf(c) => conditions.push(pb::RaftLogTxnCondition::from(c)),
                other => sub_expressions.push(pb::RaftLogBooleanExpression::from(other)),
            }
        }

        pb::RaftLogBooleanExpression {
            operator: operator as i32,
            sub_expressions,
            conditions,
        }
    }
}

impl From<pb::RaftLogBooleanExpression> for Predicate {
    fn from(expr: pb::RaftLogBooleanExpression) -> Self {
        let pb::RaftLogBooleanExpression {
            operator,
            sub_expressions,
            conditions,
        } = expr;

        // An unknown value reads as the default, as the protobuf getter does.
        let op = CombiningOperator::try_from(operator).unwrap_or_default();

        let mut children: Vec<Predicate> =
            sub_expressions.into_iter().map(Predicate::from).collect();
        children.extend(
            conditions
                .into_iter()
                .map(|c| Predicate::Leaf(Condition::from(c))),
        );

        if children.len() == 1 {
            return children.pop().unwrap();
        }

        match op {
            CombiningOperator::And => Predicate::And(children),
            CombiningOperator::Or => Predicate::Or(children),
        }
    }
}

impl From<Condition> for pb::RaftLogTxnCondition {
    fn from(c: Condition) -> Self {
        let Condition { key, target, op } = c;

        let target = match target {
            Operand::Seq(s) => raft_log_txn_condition::Target::Seq(s),
            Operand::Value(v) => raft_log_txn_condition::Target::Value(v),
            Operand::KeysWithPrefix(n) => raft_log_txn_condition::Target::KeysWithPrefix(n),
        };

        let expected = match op {
            CompareOperator::Eq => ConditionResult::Eq,
            CompareOperator::Ne => ConditionResult::Ne,
            CompareOperator::Lt => ConditionResult::Lt,
            CompareOperator::Le => ConditionResult::Le,
            CompareOperator::Gt => ConditionResult::Gt,
            CompareOperator::Ge => ConditionResult::Ge,
        };

        pb::RaftLogTxnCondition {
            key,
            target: Some(target),
            expected: expected as i32,
        }
    }
}

impl From<pb::RaftLogTxnCondition> for Condition {
    fn from(cond: pb::RaftLogTxnCondition) -> Self {
        let pb::RaftLogTxnCondition {
            key,
            target,
            expected,
        } = cond;

        // No target: always-false (seq < 0 is impossible for u64).
        // Matches old evaluator which returned false for missing target.
        let Some(target) = target else {
            return Condition {
                key,
                target: Operand::Seq(0),
                op: CompareOperator::Lt,
            };
        };

        let target = match target {
            raft_log_txn_condition::Target::Seq(s) => Operand::Seq(s),
            raft_log_txn_condition::Target::Value(v) => Operand::Value(v),
            raft_log_txn_condition::Target::KeysWithPrefix(n) => Operand::KeysWithPrefix(n),
        };

        let op = match ConditionResult::try_from(expected) {
            Ok(ConditionResult::Eq) => CompareOperator::Eq,
            Ok(ConditionResult::Gt) => CompareOperator::Gt,
            Ok(ConditionResult::Ge) => CompareOperator::Ge,
            Ok(ConditionResult::Lt) => CompareOperator::Lt,
            Ok(ConditionResult::Le) => CompareOperator::Le,
            Ok(ConditionResult::Ne) => CompareOperator::Ne,
            Err(_) => {
                warn!(
                    "unknown ConditionResult value {}; defaulting to Eq",
                    expected
                );
                CompareOperator::Eq
            }
        };

        Condition { key, target, op }
    }
}

impl From<Operation> for pb::RaftLogTxnOp {
    fn from(op: Operation) -> Self {
        use raft_log_txn_op::Request;

        let request = match op {
            Operation::Get(g) => Request::Get(pb::RaftLogTxnGetRequest { key: g.key }),
            Operation::Put(p) => Request::Put(pb::RaftLogTxnPutRequest {
                key: p.target.key,
                value: p.payload.value,
                prev_value: true,
                expire_at: p.payload.expire_at_ms,
                ttl_ms: p.payload.ttl_ms,
                match_seq: p.target.match_seq,
            }),
            Operation::Delete(d) => Request::Delete(pb::RaftLogTxnDeleteRequest {
                key: d.target.key,
                prev_value: true,
                match_seq: d.target.match_seq,
            }),
            Operation::DeleteByPrefix(d) => {
                Request::DeleteByPrefix(pb::RaftLogTxnDeleteByPrefixRequest { prefix: d.prefix })
            }
            Operation::FetchIncreaseU64(f) => {
                Request::FetchIncreaseU64(pb::RaftLogFetchIncreaseU64 {
                    key: f.target.key,
                    match_seq: f.target.match_seq,
                    delta: f.delta,
                    max_value: f.floor,
                })
            }
            Operation::PutSequential(p) => Request::PutSequential(pb::RaftLogPutSequential {
                prefix: p.prefix,
                sequence_key: p.sequence_key,
                value: p.payload.value,
                expires_at_ms: p.payload.expire_at_ms,
                ttl_ms: p.payload.ttl_ms,
            }),
        };

        pb::RaftLogTxnOp {
            request: Some(request),
        }
    }
}

impl From<pb::RaftLogTxnOp> for Operation {
    fn from(op: pb::RaftLogTxnOp) -> Self {
        use raft_log_txn_op::Request;

        let pb::RaftLogTxnOp { request } = op;

        match request {
            Some(Request::Get(g)) => Operation::get(g.key),
            Some(Request::Put(p)) => Operation::Put(operation::Put {
                target: operation::KeyLookup::new(p.key, p.match_seq),
                payload: operation::Payload::new(p.value, p.expire_at, p.ttl_ms),
            }),
            Some(Request::Delete(d)) => Operation::Delete(operation::Delete {
                target: operation::KeyLookup::new(d.key, d.match_seq),
            }),
            Some(Request::DeleteByPrefix(d)) => Operation::delete_by_prefix(d.prefix),
            Some(Request::FetchIncreaseU64(f)) => {
                Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
                    target: operation::KeyLookup::new(f.key, f.match_seq),
                    delta: f.delta,
                    floor: f.max_value,
                })
            }
            Some(Request::PutSequential(p)) => Operation::PutSequential(operation::PutSequential {
                prefix: p.prefix,
                sequence_key: p.sequence_key,
                payload: operation::Payload::new(p.value, p.expires_at_ms, p.ttl_ms),
            }),

            None => {
                warn!("TxnOp has no request; defaulting to get(\"\")");
                Operation::get("")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_types::protobuf as pb;
    use databend_meta_types::testing::corpus;
    use databend_meta_types::txn_condition;
    use prost::Message;

    use super::*;
    use crate::protobuf as rpb;

    /// Nodes of older versions put `KvTransactionRequest` in
    /// `LogEntry.kv_transaction`, so the raft log form must encode a
    /// transaction to the bytes of the client message.
    ///
    /// Neither form round-trips every transaction: both put the leaf
    /// conditions of a predicate after its sub-expressions, and an empty `Or`
    /// reads back as an empty `And`. So decoding is compared with the client
    /// path, not with the original.
    #[test]
    fn test_raft_log_form_encodes_as_the_client_request() {
        for (name, txn) in corpus::kv_transactions() {
            let client = pb::KvTransactionRequest::from(txn.clone());
            let log = rpb::RaftLogKvTransactionRequest::from(txn);
            assert_eq!(
                log.encode_to_vec(),
                client.encode_to_vec(),
                "{name}: encoding"
            );

            assert_eq!(
                Transaction::from(log),
                Transaction::from(client),
                "{name}: decoding"
            );
        }
    }

    /// Whatever the bytes hold, including values this version does not
    /// know, the raft log form reads them as the client message does.
    #[test]
    fn test_raft_log_form_decodes_as_the_client_request() {
        let unknown = pb::KvTransactionRequest {
            branches: vec![
                pb::ConditionalOperation {
                    predicate: Some(pb::BooleanExpression {
                        operator: 7,
                        sub_expressions: vec![],
                        conditions: vec![
                            pb::TxnCondition {
                                key: "a".to_string(),
                                expected: 99,
                                target: Some(txn_condition::Target::Seq(1)),
                            },
                            pb::TxnCondition {
                                key: "b".to_string(),
                                expected: 0,
                                target: None,
                            },
                        ],
                    }),
                    operations: vec![pb::TxnOp { request: None }],
                },
                pb::ConditionalOperation {
                    predicate: None,
                    operations: vec![],
                },
            ],
        };

        let mut cases: Vec<_> = corpus::kv_transactions()
            .into_iter()
            .map(|(name, txn)| (name, pb::KvTransactionRequest::from(txn)))
            .collect();
        cases.push(("unknown_values".to_string(), unknown));

        for (name, req) in cases {
            let bytes = req.encode_to_vec();

            let want =
                Transaction::from(pb::KvTransactionRequest::decode(bytes.as_slice()).unwrap());
            let log = rpb::RaftLogKvTransactionRequest::decode(bytes.as_slice()).unwrap();
            assert_eq!(Transaction::from(log), want, "{name}");
        }
    }
}
