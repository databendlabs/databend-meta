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

//! The raft log forms of the transaction messages in `LogEntry`, such as
//! `RaftLogKvTransactionRequest`, read the bytes of the client messages that
//! older nodes put there, such as `KvTransactionRequest`.
//!
//! No conversion between the two lives here: the in-memory types of
//! `databend-meta-types` convert to and from each of them.

#[cfg(test)]
mod tests {
    use databend_meta_proto::protobuf as pb;
    use databend_meta_proto::protobuf::boolean_expression::CombiningOperator;
    use databend_meta_proto::protobuf::txn_condition;
    use databend_meta_proto::protobuf::txn_condition::ConditionResult;
    use databend_meta_proto::protobuf::txn_op;
    use prost::Message;

    use crate::protobuf as rpb;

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

    /// One op of every kind, every optional field set, plus an empty op, and
    /// cascade ops with every message field missing.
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
                owner: Some(pb::KeyLookup::new("o", Some(9))),
            })),
            pb::TxnOp { request: None },
            op(txn_op::Request::PutCascadeKey(pb::PutCascadeKey {
                target: Some(pb::KeyLookup::new("t", Some(0))),
                value: b("tv"),
                meta: Some(pb::MetaSpec {
                    expire_at: Some(1_723_102_819),
                    ttl_ms: Some(2_000),
                }),
                owner: Some(pb::KeyLookup::new("o", Some(9))),
            })),
            op(txn_op::Request::PutCascadeKey(pb::PutCascadeKey::default())),
            op(txn_op::Request::EnableCascade(pb::EnableCascade {
                owner: Some(pb::KeyLookup::new("o", Some(9))),
            })),
            op(txn_op::Request::EnableCascade(pb::EnableCascade::default())),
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
    /// so `RaftLogTxnRequest` must read its bytes and encode them back
    /// unchanged.
    #[test]
    fn test_txn_request_wire_compatible() {
        let txn = pb::TxnRequest {
            operations: branches(),
            condition: conditions(),
            if_then: txn_ops(),
            else_then: txn_ops(),
        };
        let bytes = txn.encode_to_vec();

        let log = rpb::RaftLogTxnRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(log.encode_to_vec(), bytes);
    }

    /// Nodes of older versions put `KvTransactionRequest` in
    /// `LogEntry.kv_transaction`, so `RaftLogKvTransactionRequest` must read
    /// its bytes and encode them back unchanged.
    #[test]
    fn test_kv_transaction_request_wire_compatible() {
        let txn = pb::KvTransactionRequest {
            branches: branches(),
        };
        let bytes = txn.encode_to_vec();

        let log = rpb::RaftLogKvTransactionRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(log.encode_to_vec(), bytes);
    }
}
