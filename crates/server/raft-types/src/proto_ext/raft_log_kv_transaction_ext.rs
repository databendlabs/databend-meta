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

        // Each in-memory struct is destructured in full, so a field added to
        // one does not compile until it is sent or knowingly dropped.
        let request = match op {
            Operation::Get(operation::Get { key }) => {
                Request::Get(pb::RaftLogTxnGetRequest { key })
            }
            Operation::Put(operation::Put {
                target: operation::KeyLookup { key, match_seq },
                payload:
                    operation::Payload {
                        value,
                        expire_at_ms,
                        ttl_ms,
                    },
            }) => Request::Put(pb::RaftLogTxnPutRequest {
                key,
                value,
                prev_value: true,
                expire_at: expire_at_ms,
                ttl_ms,
                match_seq,
            }),
            Operation::Delete(operation::Delete {
                target: operation::KeyLookup { key, match_seq },
            }) => Request::Delete(pb::RaftLogTxnDeleteRequest {
                key,
                prev_value: true,
                match_seq,
            }),
            Operation::DeleteByPrefix(operation::DeleteByPrefix { prefix }) => {
                Request::DeleteByPrefix(pb::RaftLogTxnDeleteByPrefixRequest { prefix })
            }
            Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
                target: operation::KeyLookup { key, match_seq },
                delta,
                floor,
            }) => Request::FetchIncreaseU64(pb::RaftLogFetchIncreaseU64 {
                key,
                match_seq,
                delta,
                max_value: floor,
            }),
            Operation::PutSequential(operation::PutSequential {
                prefix,
                sequence_key,
                payload:
                    operation::Payload {
                        value,
                        expire_at_ms,
                        ttl_ms,
                    },
                owner,
            }) => Request::PutSequential(pb::RaftLogPutSequential {
                prefix,
                sequence_key,
                value,
                expires_at_ms: expire_at_ms,
                ttl_ms,
                owner: owner.map(key_lookup_to_raft_log),
            }),
            // `meta` is sent only with an expiration, as a client sends it.
            Operation::PutCascadeKey(operation::PutCascadeKey {
                target,
                owner,
                payload:
                    operation::Payload {
                        value,
                        expire_at_ms,
                        ttl_ms,
                    },
            }) => {
                let meta = if expire_at_ms.is_none() && ttl_ms.is_none() {
                    None
                } else {
                    Some(pb::RaftLogMetaSpec {
                        expire_at: expire_at_ms,
                        ttl_ms,
                    })
                };
                Request::PutCascadeKey(pb::RaftLogPutCascadeKey {
                    target: Some(key_lookup_to_raft_log(target)),
                    value,
                    meta,
                    owner: Some(key_lookup_to_raft_log(owner)),
                })
            }
            Operation::EnableCascade(operation::EnableCascade { owner }) => {
                Request::EnableCascade(pb::RaftLogEnableCascade {
                    owner: Some(key_lookup_to_raft_log(owner)),
                })
            }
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

        // `prev_value` has no in-memory counterpart: the reply always holds
        // the previous value.
        match request {
            Some(Request::Get(pb::RaftLogTxnGetRequest { key })) => {
                Operation::Get(operation::Get { key })
            }
            Some(Request::Put(pb::RaftLogTxnPutRequest {
                key,
                value,
                prev_value: _,
                expire_at,
                ttl_ms,
                match_seq,
            })) => Operation::Put(operation::Put {
                target: operation::KeyLookup { key, match_seq },
                payload: operation::Payload {
                    value,
                    expire_at_ms: expire_at,
                    ttl_ms,
                },
            }),
            Some(Request::Delete(pb::RaftLogTxnDeleteRequest {
                key,
                prev_value: _,
                match_seq,
            })) => Operation::Delete(operation::Delete {
                target: operation::KeyLookup { key, match_seq },
            }),
            Some(Request::DeleteByPrefix(pb::RaftLogTxnDeleteByPrefixRequest { prefix })) => {
                Operation::DeleteByPrefix(operation::DeleteByPrefix { prefix })
            }
            Some(Request::FetchIncreaseU64(pb::RaftLogFetchIncreaseU64 {
                key,
                match_seq,
                delta,
                max_value,
            })) => Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
                target: operation::KeyLookup { key, match_seq },
                delta,
                floor: max_value,
            }),
            Some(Request::PutSequential(pb::RaftLogPutSequential {
                prefix,
                sequence_key,
                value,
                expires_at_ms,
                ttl_ms,
                owner,
            })) => {
                Operation::PutSequential(operation::PutSequential {
                    prefix,
                    sequence_key,
                    payload: operation::Payload {
                        value,
                        expire_at_ms: expires_at_ms,
                        ttl_ms,
                    },
                    // Absent: the generated key is not bound.
                    owner: owner.map(|pb::RaftLogKeyLookup { key, match_seq }| {
                        operation::KeyLookup { key, match_seq }
                    }),
                })
            }
            Some(Request::PutCascadeKey(pb::RaftLogPutCascadeKey {
                target,
                value,
                meta,
                owner,
            })) => {
                let pb::RaftLogMetaSpec { expire_at, ttl_ms } = meta.unwrap_or_default();
                Operation::PutCascadeKey(operation::PutCascadeKey {
                    target: key_lookup_from_raft_log(target),
                    owner: key_lookup_from_raft_log(owner),
                    payload: operation::Payload {
                        value,
                        expire_at_ms: expire_at,
                        ttl_ms,
                    },
                })
            }
            Some(Request::EnableCascade(pb::RaftLogEnableCascade { owner })) => {
                Operation::EnableCascade(operation::EnableCascade {
                    owner: key_lookup_from_raft_log(owner),
                })
            }

            None => {
                warn!("TxnOp has no request; defaulting to get(\"\")");
                Operation::get("")
            }
        }
    }
}

fn key_lookup_to_raft_log(k: operation::KeyLookup) -> pb::RaftLogKeyLookup {
    let operation::KeyLookup { key, match_seq } = k;
    pb::RaftLogKeyLookup { key, match_seq }
}

/// The leader checked the request before proposing it, so a `KeyLookup` is
/// missing only from an entry it did not check: it reads as the empty key,
/// which the applier never writes, as the client message does.
fn key_lookup_from_raft_log(k: Option<pb::RaftLogKeyLookup>) -> operation::KeyLookup {
    let Some(pb::RaftLogKeyLookup { key, match_seq }) = k else {
        warn!("cascade op has no KeyLookup; defaulting to the empty key");
        return operation::KeyLookup::just("");
    };
    operation::KeyLookup { key, match_seq }
}
