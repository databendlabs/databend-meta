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

//! The client's `KvTransactionRequest` of `MetaService.KvTransaction`, as
//! the in-memory `kv_transaction::Transaction` the server proposes, and back.
//!
//! Both sides are foreign to this crate, so the conversions are functions
//! rather than `From`s.

use databend_meta_proto::protobuf as pb;
use databend_meta_proto::protobuf::boolean_expression::CombiningOperator;
use databend_meta_proto::protobuf::txn_condition;
use databend_meta_proto::protobuf::txn_op;
use databend_meta_types::kv_transaction::Branch;
use databend_meta_types::kv_transaction::CompareOperator;
use databend_meta_types::kv_transaction::Condition;
use databend_meta_types::kv_transaction::Operand;
use databend_meta_types::kv_transaction::Operation;
use databend_meta_types::kv_transaction::Predicate;
use databend_meta_types::kv_transaction::Transaction;
use databend_meta_types::kv_transaction::operation;
use databend_meta_types::txn_request::UNKNOWN_OPERATION;
use log::warn;

// === KvTransactionRequest → Transaction ===

/// Convert a client's `KvTransactionRequest` to the transaction the server
/// proposes.
///
/// Returns an error for an operation with no request: a client that knows an
/// operation this version does not sends it in a field this version skips.
pub fn kv_transaction_from_pb(req: pb::KvTransactionRequest) -> Result<Transaction, String> {
    let pb::KvTransactionRequest { branches } = req;

    let branches = branches
        .into_iter()
        .map(branch_from_pb)
        .collect::<Result<_, _>>()?;

    Ok(Transaction { branches })
}

fn branch_from_pb(co: pb::ConditionalOperation) -> Result<Branch, String> {
    let pb::ConditionalOperation {
        predicate,
        operations,
    } = co;

    Ok(Branch {
        predicate: predicate
            .map(predicate_from_pb)
            .unwrap_or_else(Predicate::always_true),
        operations: operations
            .into_iter()
            .map(operation_from_pb)
            .collect::<Result<_, _>>()?,
    })
}

fn predicate_from_pb(expr: pb::BooleanExpression) -> Predicate {
    // The getter reads an unknown value as the default.
    let op = expr.operator();
    let pb::BooleanExpression {
        operator: _,
        sub_expressions,
        conditions,
    } = expr;

    let mut children: Vec<Predicate> = sub_expressions.into_iter().map(predicate_from_pb).collect();
    children.extend(
        conditions
            .into_iter()
            .map(|c| Predicate::Leaf(condition_from_pb(c))),
    );

    if children.len() == 1 {
        return children.pop().unwrap();
    }

    match op {
        CombiningOperator::And => Predicate::And(children),
        CombiningOperator::Or => Predicate::Or(children),
    }
}

fn condition_from_pb(cond: pb::TxnCondition) -> Condition {
    let pb::TxnCondition {
        key,
        expected,
        target,
    } = cond;

    // No target: always-false (seq < 0 is impossible for u64).
    // Matches old evaluator which returned false for missing target.
    let (target, op) = if let Some(t) = target {
        let target = match t {
            txn_condition::Target::Seq(s) => Operand::Seq(s),
            txn_condition::Target::Value(v) => Operand::Value(v),
            txn_condition::Target::KeysWithPrefix(n) => Operand::KeysWithPrefix(n),
        };
        (target, CompareOperator::from_condition_result(expected))
    } else {
        (Operand::Seq(0), CompareOperator::Lt)
    };

    Condition { key, target, op }
}

fn operation_from_pb(op: pb::TxnOp) -> Result<Operation, String> {
    use txn_op::Request;

    let pb::TxnOp { request } = op;

    let Some(request) = request else {
        return Err(UNKNOWN_OPERATION.to_string());
    };

    // `prev_value` has no in-memory counterpart: the reply always holds the
    // previous value.
    let op = match request {
        Request::Get(pb::TxnGetRequest { key }) => Operation::Get(operation::Get { key }),
        Request::Put(pb::TxnPutRequest {
            key,
            value,
            prev_value: _,
            expire_at,
            ttl_ms,
            match_seq,
        }) => Operation::Put(operation::Put {
            target: operation::KeyLookup { key, match_seq },
            payload: operation::Payload {
                value,
                expire_at_ms: expire_at,
                ttl_ms,
            },
        }),
        Request::Delete(pb::TxnDeleteRequest {
            key,
            prev_value: _,
            match_seq,
        }) => Operation::Delete(operation::Delete {
            target: operation::KeyLookup { key, match_seq },
        }),
        Request::DeleteByPrefix(pb::TxnDeleteByPrefixRequest { prefix }) => {
            Operation::DeleteByPrefix(operation::DeleteByPrefix { prefix })
        }
        Request::FetchIncreaseU64(pb::FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }) => Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
            target: operation::KeyLookup { key, match_seq },
            delta,
            floor: max_value,
        }),
        Request::PutSequential(pb::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner,
        }) => Operation::PutSequential(operation::PutSequential {
            prefix,
            sequence_key,
            payload: operation::Payload {
                value,
                expire_at_ms: expires_at_ms,
                ttl_ms,
            },
            // Absent: the generated key is not bound.
            owner: owner
                .map(|pb::KeyLookup { key, match_seq }| operation::KeyLookup::new(key, match_seq)),
        }),
        Request::PutCascadeKey(pb::PutCascadeKey {
            target,
            value,
            meta,
            owner,
        }) => {
            let pb::MetaSpec { expire_at, ttl_ms } = meta.unwrap_or_default();
            Operation::PutCascadeKey(operation::PutCascadeKey {
                target: key_lookup_from_pb(target),
                owner: key_lookup_from_pb(owner),
                payload: operation::Payload {
                    value,
                    expire_at_ms: expire_at,
                    ttl_ms,
                },
            })
        }
        Request::EnableCascade(pb::EnableCascade { owner }) => {
            Operation::EnableCascade(operation::EnableCascade {
                owner: key_lookup_from_pb(owner),
            })
        }
    };

    Ok(op)
}

/// `CheckCascade` rejects a request that lacks a `KeyLookup`, so one that
/// reaches here without it was never validated: it becomes the empty key,
/// which the applier never writes.
fn key_lookup_from_pb(k: Option<pb::KeyLookup>) -> operation::KeyLookup {
    let Some(pb::KeyLookup { key, match_seq }) = k else {
        warn!("cascade op has no KeyLookup; defaulting to the empty key");
        return operation::KeyLookup::just("");
    };
    operation::KeyLookup::new(key, match_seq)
}

/// The other way, `Transaction` to the `KvTransactionRequest` a client sends
/// for it, with which the tests build client requests. The server never
/// sends one.
#[cfg(test)]
mod to_pb {
    use super::*;

    /// Convert a transaction to the `KvTransactionRequest` a client sends for it.
    pub(crate) fn kv_transaction_to_pb(txn: Transaction) -> pb::KvTransactionRequest {
        let Transaction { branches } = txn;

        pb::KvTransactionRequest {
            branches: branches.into_iter().map(branch_to_pb).collect(),
        }
    }

    fn branch_to_pb(b: Branch) -> pb::ConditionalOperation {
        let Branch {
            predicate,
            operations,
        } = b;

        let predicate = if predicate.is_always_true() {
            None
        } else {
            Some(predicate_to_pb(predicate))
        };
        pb::ConditionalOperation {
            predicate,
            operations: operations.into_iter().map(operation_to_pb).collect(),
        }
    }

    fn predicate_to_pb(p: Predicate) -> pb::BooleanExpression {
        match p {
            Predicate::And(children) => {
                let (sub_expressions, conditions) = split_children(children);
                pb::BooleanExpression {
                    operator: CombiningOperator::And as i32,
                    sub_expressions,
                    conditions,
                }
            }
            Predicate::Or(children) => {
                let (sub_expressions, conditions) = split_children(children);
                pb::BooleanExpression {
                    operator: CombiningOperator::Or as i32,
                    sub_expressions,
                    conditions,
                }
            }
            Predicate::Leaf(cond) => pb::BooleanExpression {
                operator: CombiningOperator::And as i32,
                sub_expressions: vec![],
                conditions: vec![condition_to_pb(cond)],
            },
        }
    }

    fn split_children(
        children: Vec<Predicate>,
    ) -> (Vec<pb::BooleanExpression>, Vec<pb::TxnCondition>) {
        let mut sub_expressions = vec![];
        let mut conditions = vec![];
        for child in children {
            match child {
                Predicate::Leaf(c) => conditions.push(condition_to_pb(c)),
                other => sub_expressions.push(predicate_to_pb(other)),
            }
        }
        (sub_expressions, conditions)
    }

    fn condition_to_pb(c: Condition) -> pb::TxnCondition {
        let Condition { key, target, op } = c;

        let target = match target {
            Operand::Seq(s) => txn_condition::Target::Seq(s),
            Operand::Value(v) => txn_condition::Target::Value(v),
            Operand::KeysWithPrefix(n) => txn_condition::Target::KeysWithPrefix(n),
        };
        pb::TxnCondition {
            key,
            target: Some(target),
            expected: op.to_condition_result(),
        }
    }

    pub(crate) fn operation_to_pb(op: Operation) -> pb::TxnOp {
        use txn_op::Request;

        let request = match op {
            Operation::Get(operation::Get { key }) => Request::Get(pb::TxnGetRequest { key }),
            Operation::Put(operation::Put {
                target: operation::KeyLookup { key, match_seq },
                payload:
                    operation::Payload {
                        value,
                        expire_at_ms,
                        ttl_ms,
                    },
            }) => Request::Put(pb::TxnPutRequest {
                key,
                value,
                prev_value: true,
                expire_at: expire_at_ms,
                ttl_ms,
                match_seq,
            }),
            Operation::Delete(operation::Delete {
                target: operation::KeyLookup { key, match_seq },
            }) => Request::Delete(pb::TxnDeleteRequest {
                key,
                prev_value: true,
                match_seq,
            }),
            Operation::DeleteByPrefix(operation::DeleteByPrefix { prefix }) => {
                Request::DeleteByPrefix(pb::TxnDeleteByPrefixRequest { prefix })
            }
            Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
                target: operation::KeyLookup { key, match_seq },
                delta,
                floor,
            }) => Request::FetchIncreaseU64(pb::FetchIncreaseU64 {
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
            }) => Request::PutSequential(pb::PutSequential {
                prefix,
                sequence_key,
                value,
                expires_at_ms: expire_at_ms,
                ttl_ms,
                owner: owner.map(key_lookup_to_pb),
            }),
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
                    Some(pb::MetaSpec {
                        expire_at: expire_at_ms,
                        ttl_ms,
                    })
                };
                Request::PutCascadeKey(pb::PutCascadeKey {
                    target: Some(key_lookup_to_pb(target)),
                    value,
                    meta,
                    owner: Some(key_lookup_to_pb(owner)),
                })
            }
            Operation::EnableCascade(operation::EnableCascade { owner }) => {
                Request::EnableCascade(pb::EnableCascade {
                    owner: Some(key_lookup_to_pb(owner)),
                })
            }
        };
        pb::TxnOp {
            request: Some(request),
        }
    }

    fn key_lookup_to_pb(k: operation::KeyLookup) -> pb::KeyLookup {
        let operation::KeyLookup { key, match_seq } = k;
        pb::KeyLookup { key, match_seq }
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_proto::protobuf::TxnCondition;
    use databend_meta_proto::protobuf::TxnOp;
    use databend_meta_proto::protobuf::txn_condition::ConditionResult;

    use super::*;

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn test_cascade_operation_from_proto() {
        let op = TxnOp::enable_cascade("o").match_seq(Some(3));
        assert_eq!(
            operation_from_pb(op).unwrap(),
            Operation::enable_cascade("o").match_seq(3)
        );

        let op = TxnOp::put_cascade_key("k", b("v"), "o")
            .match_seq(Some(0))
            .match_owner_seq(Some(7))
            .with_expires_at_ms(Some(9_000))
            .with_ttl(Some(std::time::Duration::from_millis(500)));
        let want = Operation::put_cascade_key("k", b("v"), "o")
            .match_seq(0)
            .match_owner_seq(7)
            .expire_at_ms(9_000)
            .ttl_ms(500);
        assert_eq!(operation_from_pb(op).unwrap(), want);

        // A missing `KeyLookup` becomes the empty key, which the applier never writes.
        let op = TxnOp {
            request: Some(txn_op::Request::PutCascadeKey(pb::PutCascadeKey::default())),
        };
        assert_eq!(
            operation_from_pb(op).unwrap(),
            Operation::put_cascade_key("", b(""), "")
        );
    }

    /// An in-memory op survives the `KvTransactionRequest` form.
    #[test]
    fn test_cascade_operation_round_trip() {
        use super::to_pb::operation_to_pb;

        let ops = [
            Operation::enable_cascade("o"),
            Operation::enable_cascade("o").match_seq(3),
            Operation::put_cascade_key("k", b("v"), "o"),
            Operation::put_cascade_key("k", b("v"), "o")
                .match_seq(0)
                .match_owner_seq(7)
                .ttl_ms(500),
        ];
        for op in ops {
            let pb_op = operation_to_pb(op.clone());
            assert_eq!(operation_from_pb(pb_op).unwrap(), op);
        }

        // No expiration: `meta` stays absent.
        let pb_op = operation_to_pb(Operation::put_cascade_key("k", b("v"), "o"));
        assert_eq!(pb_op, TxnOp::put_cascade_key("k", b("v"), "o"));
    }

    #[test]
    fn test_condition_from_proto() {
        assert_eq!(condition_from_pb(TxnCondition::eq_seq("k", 5)), Condition {
            key: "k".into(),
            target: Operand::Seq(5),
            op: CompareOperator::Eq,
        });
        assert_eq!(
            condition_from_pb(pb::TxnCondition {
                key: "k".into(),
                expected: ConditionResult::Gt as i32,
                target: Some(txn_condition::Target::Value(b("v"))),
            }),
            Condition {
                key: "k".into(),
                target: Operand::Value(b("v")),
                op: CompareOperator::Gt,
            }
        );
        assert_eq!(
            condition_from_pb(pb::TxnCondition {
                key: "p/".into(),
                expected: ConditionResult::Ge as i32,
                target: Some(txn_condition::Target::KeysWithPrefix(3)),
            }),
            Condition {
                key: "p/".into(),
                target: Operand::KeysWithPrefix(3),
                op: CompareOperator::Ge,
            }
        );
        // None target → always-false condition (seq < 0 is impossible for u64)
        assert_eq!(
            condition_from_pb(pb::TxnCondition {
                key: "k".into(),
                expected: 0,
                target: None,
            }),
            Condition {
                key: "k".into(),
                target: Operand::Seq(0),
                op: CompareOperator::Lt,
            }
        );
    }

    #[test]
    fn test_operation_from_proto() {
        assert_eq!(operation_from_pb(TxnOp::get("k")), Ok(Operation::get("k")));
        assert_eq!(
            operation_from_pb(TxnOp::put("k", b("v"))),
            Ok(Operation::put("k", b("v")))
        );
        assert_eq!(
            operation_from_pb(TxnOp::delete("k")),
            Ok(Operation::delete("k"))
        );
        assert_eq!(
            operation_from_pb(TxnOp::delete_by_prefix("p/")),
            Ok(Operation::delete_by_prefix("p/"))
        );
        assert_eq!(
            operation_from_pb(pb::TxnOp { request: None }),
            Err(UNKNOWN_OPERATION.to_string())
        );
    }

    #[test]
    fn test_predicate_from_proto() {
        // Single condition unwraps to Leaf
        let expr = pb::BooleanExpression::from_conditions_and([TxnCondition::eq_seq("k", 5)]);
        assert_eq!(predicate_from_pb(expr), Predicate::eq_seq("k", 5));

        // Multiple conditions → And
        let expr = pb::BooleanExpression::from_conditions_and([
            TxnCondition::eq_seq("a", 1),
            TxnCondition::eq_seq("b", 2),
        ]);
        assert_eq!(
            predicate_from_pb(expr),
            Predicate::and([Predicate::eq_seq("a", 1), Predicate::eq_seq("b", 2)]),
        );

        // Or
        let mut expr = pb::BooleanExpression::from_conditions_and([
            TxnCondition::eq_seq("a", 1),
            TxnCondition::eq_seq("b", 2),
        ]);
        expr.operator = CombiningOperator::Or as i32;
        assert_eq!(
            predicate_from_pb(expr),
            Predicate::or([Predicate::eq_seq("a", 1), Predicate::eq_seq("b", 2)]),
        );
    }

    #[test]
    fn test_branch_from_proto() {
        let co = pb::ConditionalOperation {
            predicate: Some(pb::BooleanExpression::from_conditions_and([
                TxnCondition::eq_seq("k", 0),
            ])),
            operations: vec![TxnOp::get("k")],
        };
        let branch = branch_from_pb(co).unwrap();
        assert_eq!(branch.predicate, Predicate::eq_seq("k", 0));
        assert_eq!(branch.operations, vec![Operation::get("k")]);

        // No predicate → always true
        let co = pb::ConditionalOperation {
            predicate: None,
            operations: vec![TxnOp::get("k")],
        };
        assert!(branch_from_pb(co).unwrap().predicate.is_always_true());
    }

    #[test]
    fn test_transaction_from_kv_request() {
        let req = pb::KvTransactionRequest {
            branches: vec![
                pb::ConditionalOperation {
                    predicate: Some(pb::BooleanExpression::from_conditions_and([
                        TxnCondition::eq_seq("k", 0),
                    ])),
                    operations: vec![TxnOp::put("k", b("v"))],
                },
                pb::ConditionalOperation {
                    predicate: None,
                    operations: vec![TxnOp::get("k")],
                },
            ],
        };
        let txn = kv_transaction_from_pb(req).unwrap();
        assert_eq!(txn.branches.len(), 2);
        assert!(!txn.branches[0].predicate.is_always_true());
        assert!(txn.branches[1].predicate.is_always_true());
    }
}

#[cfg(test)]
mod raft_log_tests {
    use databend_meta_raft_types::protobuf as rpb;
    use databend_meta_types::testing::corpus;
    use prost::Message;

    use super::to_pb::kv_transaction_to_pb;
    use super::*;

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
            let client = kv_transaction_to_pb(txn.clone());
            let log = rpb::RaftLogKvTransactionRequest::from(txn);
            assert_eq!(
                log.encode_to_vec(),
                client.encode_to_vec(),
                "{name}: encoding"
            );

            assert_eq!(
                Transaction::from(log),
                kv_transaction_from_pb(client).unwrap(),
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
                    operations: vec![pb::TxnOp::get("k")],
                },
                pb::ConditionalOperation {
                    predicate: None,
                    operations: vec![],
                },
            ],
        };

        let mut cases: Vec<_> = corpus::kv_transactions()
            .into_iter()
            .map(|(name, txn)| (name, kv_transaction_to_pb(txn)))
            .collect();
        cases.push(("unknown_values".to_string(), unknown));

        for (name, req) in cases {
            let bytes = req.encode_to_vec();

            let want =
                kv_transaction_from_pb(pb::KvTransactionRequest::decode(bytes.as_slice()).unwrap())
                    .unwrap();
            let log = rpb::RaftLogKvTransactionRequest::decode(bytes.as_slice()).unwrap();
            assert_eq!(Transaction::from(log), want, "{name}");
        }
    }

    /// The server refuses a client's operation with no request, but the raft
    /// log form still reads one as `get("")`: older nodes put the client's
    /// message in the log as it was, and applied it so.
    #[test]
    fn test_an_operation_with_no_request() {
        let req = pb::KvTransactionRequest {
            branches: vec![pb::ConditionalOperation {
                predicate: None,
                operations: vec![pb::TxnOp { request: None }],
            }],
        };
        let bytes = req.encode_to_vec();

        assert_eq!(
            kv_transaction_from_pb(req),
            Err(UNKNOWN_OPERATION.to_string())
        );

        let log = rpb::RaftLogKvTransactionRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(Transaction::from(log).branches[0].operations, vec![
            Operation::get("")
        ]);
    }
}
