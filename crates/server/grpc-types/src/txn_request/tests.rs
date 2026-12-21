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

use databend_meta_proto::protobuf as pb;
use databend_meta_proto::protobuf::boolean_expression::CombiningOperator;
use databend_meta_proto::protobuf::txn_condition;
use databend_meta_proto::protobuf::txn_condition::ConditionResult;
use databend_meta_proto::protobuf::txn_op;
use databend_meta_raft_types::protobuf as rpb;
use databend_meta_types::txn_request as tr;
use prost::Message;

use super::txn_request_from_pb;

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
            owner: Some(pb::KeyLookup::new("o", Some(9))),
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

/// A nested predicate, a predicate with an unknown operator, and none.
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
        conditions: conditions(),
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

fn txn_requests() -> Vec<pb::TxnRequest> {
    vec![
        pb::TxnRequest::default(),
        pb::TxnRequest {
            operations: vec![],
            condition: conditions(),
            if_then: txn_ops(),
            else_then: txn_ops(),
        },
        pb::TxnRequest {
            operations: branches(),
            condition: conditions(),
            if_then: txn_ops(),
            else_then: txn_ops(),
        },
    ]
}

/// Nodes of older versions put the protobuf `TxnRequest` in
/// `LogEntry.transaction`, so the raft log form of a converted request must
/// encode to the same bytes, and decode back to it.
#[test]
fn test_raft_log_form_encodes_as_the_client_request() {
    for txn in txn_requests() {
        let rust = txn_request_from_pb(txn.clone());

        let log = rpb::RaftLogTxnRequest::from(rust.clone());
        assert_eq!(log.encode_to_vec(), txn.encode_to_vec(), "{txn}");

        assert_eq!(tr::TxnRequest::from(log), rust);
    }
}

#[test]
fn test_display_as_the_client_request() {
    for txn in txn_requests() {
        let rust = txn_request_from_pb(txn.clone());
        assert_eq!(rust.to_string(), txn.to_string());
    }
}

/// The in-memory `TxnRequest` reads its enum fields as copies of the
/// protobuf enums; each copy must keep every value and the text it prints.
#[test]
fn test_enum_copies_keep_the_protobuf_values() {
    use tr::boolean_expression::CombiningOperator as TrOp;
    use tr::txn_condition::ConditionResult as TrCr;

    for v in -1..=3 {
        let want = CombiningOperator::try_from(v).ok().map(|x| x as i32);
        assert_eq!(TrOp::try_from(v).ok().map(|x| x as i32), want, "{v}");
    }
    assert_eq!(TrOp::default() as i32, CombiningOperator::default() as i32);

    for v in -1..=7 {
        let want = ConditionResult::try_from(v).ok();
        let got = TrCr::try_from(v).ok();
        assert_eq!(got.map(|x| x as i32), want.map(|x| x as i32), "{v}");
        assert_eq!(
            got.map(|x| x.to_string()),
            want.map(|x| x.to_string()),
            "{v}"
        );
    }
    assert_eq!(TrCr::default() as i32, ConditionResult::default() as i32);
}
