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
use crate::protobuf::boolean_expression::CombiningOperator;
use crate::txn_request;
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
                })
            }

            None => {
                warn!("TxnOp has no request; defaulting to get(\"\")");
                Operation::get("")
            }
        }
    }
}
