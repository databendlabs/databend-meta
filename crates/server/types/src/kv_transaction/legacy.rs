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

//! The legacy `TxnRequest` of `Cmd::Transaction`, as the [`Transaction`] the
//! state machine executes.
//!
//! Each conversion reads its input as the one from the protobuf form in
//! `convert` does, so a `Cmd::Transaction` applies the same either way.

use log::warn;

use super::Branch;
use super::CompareOperator;
use super::Condition;
use super::Operand;
use super::Operation;
use super::Predicate;
use super::Transaction;
use super::operation;
use crate::txn_request;
use crate::txn_request::boolean_expression::CombiningOperator;
use crate::txn_request::txn_condition;
use crate::txn_request::txn_op;

impl From<&txn_request::TxnRequest> for Transaction {
    fn from(req: &txn_request::TxnRequest) -> Self {
        let mut branches: Vec<Branch> = req.operations.iter().cloned().map(Branch::from).collect();

        // Always add the condition/if_then branch.
        // When both are empty, Predicate::and([]) is vacuously true,
        // preserving the legacy behavior where an empty TxnRequest succeeds.
        branches.push(Branch {
            predicate: Predicate::and(
                req.condition
                    .iter()
                    .cloned()
                    .map(|c| Predicate::Leaf(Condition::from(c))),
            ),
            operations: req.if_then.iter().cloned().map(Operation::from).collect(),
        });

        if !req.else_then.is_empty() {
            branches.push(Branch {
                predicate: Predicate::always_true(),
                operations: req.else_then.iter().cloned().map(Operation::from).collect(),
            });
        }

        Transaction { branches }
    }
}

impl From<txn_request::ConditionalOperation> for Branch {
    fn from(co: txn_request::ConditionalOperation) -> Self {
        Branch {
            predicate: co
                .predicate
                .map(Predicate::from)
                .unwrap_or_else(Predicate::always_true),
            operations: co.operations.into_iter().map(Operation::from).collect(),
        }
    }
}

impl From<txn_request::BooleanExpression> for Predicate {
    fn from(expr: txn_request::BooleanExpression) -> Self {
        // An unknown value reads as the default, as the protobuf getter does.
        let op = CombiningOperator::try_from(expr.operator).unwrap_or_default();
        let mut children: Vec<Predicate> = expr
            .sub_expressions
            .into_iter()
            .map(Predicate::from)
            .collect();
        children.extend(
            expr.conditions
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

impl From<txn_request::TxnCondition> for Condition {
    fn from(cond: txn_request::TxnCondition) -> Self {
        // No target: always-false (seq < 0 is impossible for u64).
        // Matches old evaluator which returned false for missing target.
        let (target, op) = if let Some(t) = cond.target {
            let target = match t {
                txn_condition::Target::Seq(s) => Operand::Seq(s),
                txn_condition::Target::Value(v) => Operand::Value(v),
                txn_condition::Target::KeysWithPrefix(n) => Operand::KeysWithPrefix(n),
            };
            (
                target,
                CompareOperator::from_condition_result(cond.expected),
            )
        } else {
            (Operand::Seq(0), CompareOperator::Lt)
        };

        Condition {
            key: cond.key,
            target,
            op,
        }
    }
}

impl From<txn_request::TxnOp> for Operation {
    fn from(op: txn_request::TxnOp) -> Self {
        match op.request {
            Some(txn_op::Request::Get(g)) => Operation::get(g.key),
            Some(txn_op::Request::Put(p)) => Operation::Put(operation::Put {
                target: operation::KeyLookup::new(p.key, p.match_seq),
                payload: operation::Payload::new(p.value, p.expire_at, p.ttl_ms),
            }),
            Some(txn_op::Request::Delete(d)) => Operation::Delete(operation::Delete {
                target: operation::KeyLookup::new(d.key, d.match_seq),
            }),
            Some(txn_op::Request::DeleteByPrefix(d)) => Operation::delete_by_prefix(d.prefix),
            Some(txn_op::Request::FetchIncreaseU64(f)) => {
                Operation::FetchIncreaseU64(operation::FetchIncreaseU64 {
                    target: operation::KeyLookup::new(f.key, f.match_seq),
                    delta: f.delta,
                    floor: f.max_value,
                })
            }
            Some(txn_op::Request::PutSequential(p)) => {
                Operation::PutSequential(operation::PutSequential {
                    prefix: p.prefix,
                    sequence_key: p.sequence_key,
                    payload: operation::Payload::new(p.value, p.expires_at_ms, p.ttl_ms),
                    owner: p.owner.map(|txn_request::KeyLookup { key, match_seq }| {
                        operation::KeyLookup::new(key, match_seq)
                    }),
                })
            }
            Some(txn_op::Request::PutCascadeKey(p)) => {
                let txn_request::PutCascadeKey {
                    target,
                    value,
                    meta,
                    owner,
                } = p;
                let txn_request::MetaSpec { expire_at, ttl_ms } = meta.unwrap_or_default();
                Operation::PutCascadeKey(operation::PutCascadeKey {
                    target: key_lookup_from_legacy(target),
                    owner: key_lookup_from_legacy(owner),
                    payload: operation::Payload::new(value, expire_at, ttl_ms),
                })
            }
            Some(txn_op::Request::EnableCascade(e)) => {
                let txn_request::EnableCascade { owner } = e;
                Operation::EnableCascade(operation::EnableCascade {
                    owner: key_lookup_from_legacy(owner),
                })
            }

            None => {
                warn!("TxnOp has no request; defaulting to get(\"\")");
                Operation::get("")
            }
        }
    }
}

/// `CheckCascade` refuses a request that lacks a `KeyLookup`, so one that
/// reaches here without it was never checked: it becomes the empty key, which
/// the applier never writes.
fn key_lookup_from_legacy(k: Option<txn_request::KeyLookup>) -> operation::KeyLookup {
    let Some(txn_request::KeyLookup { key, match_seq }) = k else {
        warn!("cascade op has no KeyLookup; defaulting to the empty key");
        return operation::KeyLookup::just("");
    };
    operation::KeyLookup::new(key, match_seq)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::txn_request::BooleanExpression;
    use crate::txn_request::ConditionalOperation;
    use crate::txn_request::TxnCondition;
    use crate::txn_request::TxnOp;
    use crate::txn_request::TxnRequest;
    use crate::txn_request::boolean_expression::CombiningOperator;

    fn b(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn test_transaction_from_legacy_txn_request() {
        // if/else
        let req = TxnRequest {
            else_then: vec![TxnOp::get("k")],
            ..TxnRequest::new(vec![TxnCondition::eq_seq("k", 5)], vec![TxnOp::put(
                "k",
                b("v"),
            )])
        };
        let txn = Transaction::from(&req);
        assert_eq!(txn.branches.len(), 2);
        assert!(!txn.branches[0].predicate.is_always_true());
        assert!(txn.branches[1].predicate.is_always_true());

        // if only (no else)
        let req = TxnRequest::new(vec![TxnCondition::eq_seq("k", 0)], vec![TxnOp::put(
            "k",
            b("v"),
        )]);
        let txn = Transaction::from(&req);
        assert_eq!(txn.branches.len(), 1);
        assert!(!txn.branches[0].predicate.is_always_true());

        // operations[]: 2 branches + 1 from the always-present condition/if_then
        let req = TxnRequest {
            operations: vec![
                ConditionalOperation {
                    predicate: Some(BooleanExpression {
                        operator: CombiningOperator::And as i32,
                        sub_expressions: vec![],
                        conditions: vec![TxnCondition::eq_seq("k", 5)],
                    }),
                    operations: vec![TxnOp::put("k", b("v"))],
                },
                ConditionalOperation {
                    predicate: None,
                    operations: vec![TxnOp::get("k")],
                },
            ],
            ..TxnRequest::default()
        };
        let txn = Transaction::from(&req);
        assert_eq!(txn.branches.len(), 3);
        assert!(!txn.branches[0].predicate.is_always_true());
        assert!(txn.branches[1].predicate.is_always_true());
        assert!(txn.branches[2].predicate.is_always_true());
    }

    #[test]
    fn test_empty_txn_request_has_one_always_true_branch() {
        let txn = Transaction::from(&TxnRequest::default());
        assert_eq!(txn.branches.len(), 1);
        assert!(txn.branches[0].predicate.is_always_true());
        assert!(txn.branches[0].operations.is_empty());
    }
}
