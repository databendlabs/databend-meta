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
use databend_meta_proto::protobuf::TxnCondition;
use databend_meta_proto::protobuf::TxnOp;
use databend_meta_proto::protobuf::TxnRequest;
use databend_meta_types::kv_transaction;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::corpus::TIME_MS;

use super::kv_transaction_reply_to_pb;
use super::txn_reply_to_pb;

fn s(x: &str) -> String {
    x.to_string()
}

fn b(x: &str) -> Vec<u8> {
    x.as_bytes().to_vec()
}

fn corpus_named<T>(cases: impl IntoIterator<Item = (&'static str, T)>) -> Cases<T> {
    cases.into_iter().map(|(n, v)| (s(n), v)).collect()
}

fn pb_seq_v(seq: u64, data: &str, with_meta: bool) -> pb::SeqV {
    pb::SeqV {
        seq,
        data: b(data),
        meta: with_meta.then_some(pb::KvMeta {
            expire_at: Some(TIME_MS + 10_000),
            proposed_at_ms: Some(TIME_MS),
            cascade_id: None,
            owner_cascade_id: None,
        }),
    }
}

/// The protobuf form of each case of `corpus::kv_transaction_replies()`, by
/// the same name.
fn pb_kv_transaction_replies() -> Cases<pb::KvTransactionReply> {
    use pb::txn_op_response::Response;

    let response = |r| pb::TxnOpResponse { response: Some(r) };

    corpus_named([
        ("no_branch", pb::KvTransactionReply {
            executed_branch: None,
            responses: vec![],
        }),
        ("executed", pb::KvTransactionReply {
            executed_branch: Some(1),
            responses: vec![
                response(Response::Get(pb::TxnGetResponse {
                    key: s("k1"),
                    value: Some(pb_seq_v(1, "v1", true)),
                })),
                response(Response::Get(pb::TxnGetResponse {
                    key: s("k0"),
                    value: None,
                })),
                response(Response::Put(pb::TxnPutResponse {
                    key: s("k2"),
                    prev_value: Some(pb_seq_v(2, "a", false)),
                    current: Some(pb_seq_v(3, "b", true)),
                })),
                response(Response::Delete(pb::TxnDeleteResponse {
                    key: s("k3"),
                    success: true,
                    prev_value: Some(pb_seq_v(4, "", false)),
                })),
                response(Response::DeleteByPrefix(pb::TxnDeleteByPrefixResponse {
                    prefix: s("p/"),
                    count: 2,
                })),
                response(Response::FetchIncreaseU64(pb::FetchIncreaseU64Response {
                    key: s("k5"),
                    before_seq: 5,
                    before: 7,
                    after_seq: 6,
                    after: 10,
                })),
                pb::TxnOpResponse { response: None },
            ],
        }),
        ("cascade_ids", pb::KvTransactionReply {
            executed_branch: Some(0),
            responses: vec![response(Response::Put(pb::TxnPutResponse {
                key: s("t"),
                prev_value: Some(pb_cascade_seq_v(2, Some(9), None)),
                current: Some(pb_cascade_seq_v(3, Some(9), Some(8))),
            }))],
        }),
    ])
}

fn pb_cascade_seq_v(seq: u64, cascade_id: Option<u64>, owner_cascade_id: Option<u64>) -> pb::SeqV {
    pb::SeqV {
        seq,
        data: b("v"),
        meta: Some(pb::KvMeta {
            expire_at: Some(TIME_MS + 10_000),
            proposed_at_ms: Some(TIME_MS),
            cascade_id,
            owner_cascade_id,
        }),
    }
}

fn reply(executed_branch: Option<u32>) -> kv_transaction::Reply {
    kv_transaction::Reply {
        executed_branch,
        responses: vec![],
    }
}

/// Every field of every response reaches the protobuf reply, and the reply
/// prints as the protobuf one does.
#[test]
fn test_kv_transaction_reply_to_pb() {
    let replies = corpus::kv_transaction_replies();
    let want = pb_kv_transaction_replies();
    assert_eq!(replies.len(), want.len());

    for ((name, reply), (want_name, want)) in replies.into_iter().zip(want) {
        assert_eq!(name, want_name);

        let display = reply.to_string();
        let got = kv_transaction_reply_to_pb(reply);
        assert_eq!(got, want, "{name}");
        assert_eq!(display, want.to_string(), "{name}: display");
    }
}

#[test]
fn test_txn_reply_to_pb_keeps_the_responses() {
    let req = TxnRequest::default();

    for (name, reply) in corpus::kv_transaction_replies() {
        let want = kv_transaction_reply_to_pb(reply.clone()).responses;
        let got = txn_reply_to_pb(reply, req.operations.len());
        assert_eq!(got.responses, want, "{name}");
    }
}

#[test]
fn test_txn_reply_to_pb_condition_branches() {
    let req = TxnRequest::new(vec![TxnCondition::eq_seq("k", 0)], vec![TxnOp::put(
        "k",
        b("v"),
    )])
    .with_else(vec![TxnOp::get("k")]);

    // If branch
    let r = txn_reply_to_pb(reply(Some(0)), req.operations.len());
    assert!(r.success);
    assert_eq!(r.execution_path, "then");

    // Else branch
    let r = txn_reply_to_pb(reply(Some(1)), req.operations.len());
    assert!(!r.success);
    assert_eq!(r.execution_path, "else");

    // No match — falls through to "else" for backward compat
    let r = txn_reply_to_pb(reply(None), req.operations.len());
    assert!(!r.success);
    assert_eq!(r.execution_path, "else");

    // Operation branch
    let req = TxnRequest::default()
        .push_branch(
            Some(pb::BooleanExpression::from_conditions_and([
                TxnCondition::eq_seq("k", 5),
            ])),
            [TxnOp::put("k", b("v"))],
        )
        .push_branch(None, [TxnOp::get("k")]);
    let r = txn_reply_to_pb(reply(Some(0)), req.operations.len());
    assert!(r.success);
    assert_eq!(r.execution_path, "operation:0");
}

#[test]
fn test_txn_reply_to_pb_empty_request_succeeds() {
    let req = TxnRequest::default();

    // An empty TxnRequest runs one always-true branch (see `legacy`), so
    // the reply has executed_branch=0, mapping to "then" → success=true
    let r = txn_reply_to_pb(reply(Some(0)), req.operations.len());
    assert!(r.success);
    assert_eq!(r.execution_path, "then");
}

#[test]
fn test_txn_reply_to_pb_mixed_operations_and_condition() {
    // operations[0] + condition/if_then + else_then
    let mut req = TxnRequest::default().push_branch(
        Some(pb::BooleanExpression::from_conditions_and([
            TxnCondition::eq_seq("k", 99),
        ])),
        [TxnOp::get("k")],
    );
    req.condition = vec![TxnCondition::eq_seq("k", 0)];
    req.if_then = vec![TxnOp::put("k", b("v"))];
    req.else_then = vec![TxnOp::get("k")];

    // Operation 0 matched
    let r = txn_reply_to_pb(reply(Some(0)), req.operations.len());
    assert!(r.success);
    assert_eq!(r.execution_path, "operation:0");

    // "then" branch (index 1 = n_operations(1))
    let r = txn_reply_to_pb(reply(Some(1)), req.operations.len());
    assert!(r.success);
    assert_eq!(r.execution_path, "then");

    // "else" branch (index 2 = n_operations(1) + has_if(1))
    let r = txn_reply_to_pb(reply(Some(2)), req.operations.len());
    assert!(!r.success);
    assert_eq!(r.execution_path, "else");
}
