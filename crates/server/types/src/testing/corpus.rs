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

//! Values that cover every variant and field of the types the server encodes.
//!
//! Golden tests in this crate and in the crates that encode these types
//! share them, so every format freezes the same values. Builders write
//! structs out in full, and the `covers_every_*` functions match every enum,
//! so a new field or variant does not compile until a case covers it.

use std::collections::BTreeSet;
use std::time::Duration;

use anyerror::AnyError;
use state_machine_api::KVMeta;

use crate::AppliedState;
use crate::Change;
use crate::Cmd;
use crate::ConnectionError;
use crate::Endpoint;
use crate::InvalidArgument;
use crate::InvalidReply;
use crate::LogEntry;
use crate::MatchSeq;
use crate::MetaAPIError;
use crate::MetaDataError;
use crate::MetaDataReadError;
use crate::MetaNetworkError;
use crate::MetaSpec;
use crate::Node;
use crate::Operation;
use crate::SeqV;
use crate::UpsertKV;
use crate::kv_transaction;
use crate::kv_transaction::CompareOperator;
use crate::kv_transaction::Operand;
use crate::kv_transaction::Predicate;
use crate::kv_transaction::operation;
use crate::raft_types::ChangeMembershipError;
use crate::raft_types::ClientWriteError;
use crate::raft_types::CommittedLeaderId;
use crate::raft_types::Entry;
use crate::raft_types::EntryPayload;
use crate::raft_types::Fatal;
use crate::raft_types::ForwardToLeader;
use crate::raft_types::LogId;
use crate::raft_types::Membership;
use crate::raft_types::StorageError;
use crate::raft_types::StoredMembership;
use crate::raft_types::Vote;
use crate::raft_types::new_log_id;
use crate::sys_data::SysData;
use crate::time::Interval;
use crate::txn_request as tr;

/// The proposal time that every timestamped case uses, in milliseconds.
pub const TIME_MS: u64 = 1_723_102_800_000;

/// A set of named cases, the input of [`super::golden::check`].
pub type Cases<T> = Vec<(String, T)>;

fn s(x: &str) -> String {
    x.to_string()
}

fn b(x: &str) -> Vec<u8> {
    x.as_bytes().to_vec()
}

fn named<T>(cases: impl IntoIterator<Item = (&'static str, T)>) -> Cases<T> {
    cases.into_iter().map(|(n, v)| (s(n), v)).collect()
}

/// Prefix the case names of `cases` with `prefix/`, and map their values.
fn nested<T, U>(prefix: &str, cases: Cases<T>, f: impl Fn(T) -> U) -> Cases<U> {
    let cases = cases.into_iter();
    cases
        .map(|(n, v)| (format!("{prefix}/{n}"), f(v)))
        .collect()
}

pub fn log_ids() -> Cases<LogId> {
    named([
        ("zero", new_log_id(0, 0, 0)),
        ("non_zero", new_log_id(3, 2, 7)),
    ])
}

pub fn votes() -> Cases<Vote> {
    named([
        ("uncommitted", Vote::new(3, 2)),
        ("committed", Vote::new_committed(3, 2)),
    ])
}

pub fn nodes() -> Cases<Node> {
    named([
        ("minimal", Node {
            name: s("n1"),
            endpoint: Endpoint::new("127.0.0.1", 28103),
            grpc_api_addr: None,
            grpc_api_advertise_address: None,
            raft_tls_advertise_address: None,
        }),
        ("full", Node {
            name: s("n2"),
            endpoint: Endpoint::new("10.0.0.2", 28104),
            grpc_api_addr: None,
            grpc_api_advertise_address: Some(s("10.0.0.2:9191")),
            raft_tls_advertise_address: Some(s("tls.example.com:29004")),
        }),
    ])
}

/// The case of [`nodes`] named `name`.
pub fn node(name: &str) -> Node {
    let found = nodes().into_iter().find(|(n, _)| n == name);
    found.map(|(_, node)| node).unwrap()
}

pub fn memberships() -> Cases<Membership> {
    named([
        (
            "uniform",
            Membership::new_with_defaults(vec![BTreeSet::from([1, 2, 3])], []),
        ),
        (
            "joint_with_learner",
            Membership::new_with_defaults(
                vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([3, 4, 5])],
                [6],
            ),
        ),
    ])
}

fn meta(expire_at: Option<u64>, proposed_at_ms: Option<u64>) -> KVMeta {
    KVMeta {
        expire_at,
        proposed_at_ms,
        owner_cascade_id: None,
        cascade_id: None,
    }
}

/// `None` is a record without metadata.
pub fn kv_metas() -> Cases<Option<KVMeta>> {
    named([
        ("none", None),
        ("empty", Some(meta(None, None))),
        ("expire_at_sec", Some(meta(Some(1_723_102_900), None))),
        ("proposed_at_ms", Some(meta(None, Some(TIME_MS)))),
        ("both", Some(meta(Some(TIME_MS + 10_000), Some(TIME_MS)))),
        (
            "cascade_ids",
            Some(KVMeta {
                cascade_id: Some(9),
                owner_cascade_id: Some(8),
                ..meta(Some(TIME_MS + 10_000), Some(TIME_MS))
            }),
        ),
    ])
}

pub fn seq_vs() -> Cases<SeqV> {
    named([
        ("no_meta", SeqV::new(5, b("v"))),
        ("empty_data", SeqV::new(6, vec![])),
        (
            "with_meta",
            SeqV::new_with_meta(7, Some(meta(Some(TIME_MS + 10_000), Some(TIME_MS))), b("v")),
        ),
    ])
}

pub fn changes() -> Cases<Change<Vec<u8>>> {
    named([
        ("added", Change {
            ident: None,
            prev: None,
            result: Some(SeqV::new_with_meta(
                7,
                Some(meta(None, Some(TIME_MS))),
                b("v"),
            )),
        }),
        ("updated_with_id", Change {
            ident: Some(9),
            prev: Some(SeqV::new(5, b("a"))),
            result: Some(SeqV::new(6, b("b"))),
        }),
        ("absent", Change {
            ident: None,
            prev: None,
            result: None,
        }),
    ])
}

pub fn sys_data() -> Cases<SysData> {
    let mut full = SysData::default();
    *full.last_applied_mut() = Some(new_log_id(3, 2, 7));
    let membership = memberships().pop().unwrap().1;
    *full.last_membership_mut() = StoredMembership::new(Some(new_log_id(3, 2, 5)), membership);
    full.nodes_mut().insert(1, node("full"));
    full.nodes_mut().insert(2, node("minimal"));
    full.update_seq(42);
    full.incr_data_seq();
    full.key_counts_mut().insert(s("__fd_a"), 3);
    full.features_mut().insert(s("f1"));

    named([("empty", SysData::default()), ("full", full)])
}

/// `Operation::AsIs` is deprecated, but old log entries still carry it.
#[allow(deprecated)]
pub fn upsert_kvs() -> Cases<UpsertKV> {
    let upsert = |seq, value, value_meta| UpsertKV {
        key: s("k"),
        seq,
        value,
        value_meta,
    };

    named([
        (
            "insert",
            upsert(MatchSeq::Exact(0), Operation::Update(b("v")), None),
        ),
        (
            "update_any",
            upsert(MatchSeq::Any, Operation::Update(b("v")), None),
        ),
        (
            "update_ge_expire",
            upsert(
                MatchSeq::GE(1),
                Operation::Update(b("v")),
                Some(MetaSpec::new_expire(1_723_102_900)),
            ),
        ),
        (
            "update_exact_ttl_empty_value",
            upsert(
                MatchSeq::Exact(5),
                Operation::Update(vec![]),
                Some(MetaSpec::new_ttl(Duration::from_millis(10_000))),
            ),
        ),
        (
            "update_expire_and_ttl",
            upsert(
                MatchSeq::Any,
                Operation::Update(b("v")),
                Some(MetaSpec::new(
                    Some(TIME_MS + 1),
                    Some(Interval::from_millis(500)),
                )),
            ),
        ),
        ("delete", upsert(MatchSeq::GE(0), Operation::Delete, None)),
        (
            "as_is",
            upsert(
                MatchSeq::GE(0),
                Operation::AsIs,
                Some(MetaSpec::new_ttl(Duration::from_secs(5))),
            ),
        ),
    ])
}

fn txn_op(request: tr::txn_op::Request) -> tr::TxnOp {
    tr::TxnOp {
        request: Some(request),
    }
}

/// One `TxnOp` per request type, with every optional field set.
fn txn_ops_full() -> Vec<tr::TxnOp> {
    use tr::txn_op::Request;

    vec![
        txn_op(Request::Get(tr::TxnGetRequest { key: s("k1") })),
        txn_op(Request::Put(tr::TxnPutRequest {
            key: s("k2"),
            value: b("v2"),
            prev_value: true,
            expire_at: Some(TIME_MS + 10_000),
            ttl_ms: Some(500),
            match_seq: Some(3),
        })),
        txn_op(Request::Delete(tr::TxnDeleteRequest {
            key: s("k3"),
            prev_value: true,
            match_seq: Some(4),
        })),
        txn_op(Request::DeleteByPrefix(tr::TxnDeleteByPrefixRequest {
            prefix: s("p/"),
        })),
        txn_op(Request::FetchIncreaseU64(tr::FetchIncreaseU64 {
            key: s("k5"),
            match_seq: Some(5),
            delta: -3,
            max_value: 10,
        })),
        txn_op(Request::PutSequential(tr::PutSequential {
            prefix: s("q/"),
            sequence_key: s("q_seq"),
            value: b("v6"),
            expires_at_ms: Some(TIME_MS + 20_000),
            ttl_ms: Some(600),
            owner: None,
        })),
    ]
}

/// One `TxnOp` per request type with every optional field unset, and one without a request.
fn txn_ops_minimal() -> Vec<tr::TxnOp> {
    use tr::txn_op::Request;

    vec![
        txn_op(Request::Get(tr::TxnGetRequest { key: s("") })),
        txn_op(Request::Put(tr::TxnPutRequest {
            key: s("k2"),
            value: vec![],
            prev_value: false,
            expire_at: None,
            ttl_ms: None,
            match_seq: None,
        })),
        txn_op(Request::Delete(tr::TxnDeleteRequest {
            key: s("k3"),
            prev_value: false,
            match_seq: None,
        })),
        txn_op(Request::DeleteByPrefix(tr::TxnDeleteByPrefixRequest {
            prefix: s(""),
        })),
        txn_op(Request::FetchIncreaseU64(tr::FetchIncreaseU64 {
            key: s("k5"),
            match_seq: None,
            delta: 0,
            max_value: 0,
        })),
        txn_op(Request::PutSequential(tr::PutSequential {
            prefix: s("q/"),
            sequence_key: s("q_seq"),
            value: vec![],
            expires_at_ms: None,
            ttl_ms: None,
            owner: None,
        })),
        tr::TxnOp { request: None },
    ]
}

fn txn_condition(
    key: &str,
    expected: tr::txn_condition::ConditionResult,
    target: Option<tr::txn_condition::Target>,
) -> tr::TxnCondition {
    tr::TxnCondition {
        key: s(key),
        target,
        expected: expected as i32,
    }
}

/// Every target, every expected result, and a condition without a target.
fn txn_conditions() -> Vec<tr::TxnCondition> {
    use tr::txn_condition::ConditionResult as R;
    use tr::txn_condition::Target as T;

    vec![
        txn_condition("c1", R::Eq, Some(T::Value(b("v")))),
        txn_condition("c2", R::Gt, Some(T::Seq(1))),
        txn_condition("c3", R::Ge, Some(T::KeysWithPrefix(2))),
        txn_condition("c4", R::Lt, Some(T::Seq(3))),
        txn_condition("c5", R::Le, Some(T::Value(vec![]))),
        txn_condition("c6", R::Ne, Some(T::Seq(0))),
        txn_condition("c7", R::Eq, None),
    ]
}

pub fn txn_requests() -> Cases<tr::TxnRequest> {
    use tr::boolean_expression::CombiningOperator;

    let predicate = tr::BooleanExpression {
        operator: CombiningOperator::Or as i32,
        sub_expressions: vec![tr::BooleanExpression {
            operator: CombiningOperator::And as i32,
            sub_expressions: vec![],
            conditions: txn_conditions(),
        }],
        conditions: vec![txn_conditions()[1].clone()],
    };

    named([
        ("empty", tr::TxnRequest {
            operations: vec![],
            condition: vec![],
            if_then: vec![],
            else_then: vec![],
        }),
        ("condition_and_branches", tr::TxnRequest {
            operations: vec![],
            condition: txn_conditions(),
            if_then: txn_ops_full(),
            else_then: txn_ops_minimal(),
        }),
        ("operations", tr::TxnRequest {
            operations: vec![
                tr::ConditionalOperation {
                    predicate: Some(predicate),
                    operations: txn_ops_full(),
                },
                tr::ConditionalOperation {
                    predicate: None,
                    operations: txn_ops_minimal(),
                },
            ],
            condition: vec![],
            if_then: vec![],
            else_then: vec![],
        }),
        ("cascade", tr::TxnRequest {
            operations: vec![],
            condition: vec![],
            if_then: txn_ops_cascade(),
            else_then: vec![],
        }),
        ("cascade_owner", tr::TxnRequest {
            operations: vec![],
            condition: vec![],
            if_then: txn_ops_cascade_owner(),
            else_then: vec![],
        }),
    ])
}

fn key_lookup_tr(key: &str, match_seq: Option<u64>) -> Option<tr::KeyLookup> {
    Some(tr::KeyLookup {
        key: s(key),
        match_seq,
    })
}

/// The cascade ops, with every optional field set, with none set, and with
/// every `KeyLookup` missing, as a request the server refuses would carry.
fn txn_ops_cascade() -> Vec<tr::TxnOp> {
    use tr::txn_op::Request;

    vec![
        txn_op(Request::EnableCascade(tr::EnableCascade {
            owner: key_lookup_tr("o", Some(9)),
        })),
        txn_op(Request::EnableCascade(tr::EnableCascade {
            owner: key_lookup_tr("o", None),
        })),
        txn_op(Request::EnableCascade(tr::EnableCascade { owner: None })),
        txn_op(Request::PutCascadeKey(tr::PutCascadeKey {
            target: key_lookup_tr("t", Some(0)),
            value: b("tv"),
            meta: Some(tr::MetaSpec {
                expire_at: Some(TIME_MS + 30_000),
                ttl_ms: Some(700),
            }),
            owner: key_lookup_tr("o", Some(9)),
        })),
        txn_op(Request::PutCascadeKey(tr::PutCascadeKey {
            target: key_lookup_tr("t", None),
            value: vec![],
            meta: None,
            owner: key_lookup_tr("o", None),
        })),
        txn_op(Request::PutCascadeKey(tr::PutCascadeKey {
            target: None,
            value: vec![],
            meta: Some(tr::MetaSpec::default()),
            owner: None,
        })),
    ]
}

/// `PutSequential` with an owner, with and without its `match_seq`.
fn txn_ops_cascade_owner() -> Vec<tr::TxnOp> {
    use tr::txn_op::Request;

    let put_sequential = |owner| {
        txn_op(Request::PutSequential(tr::PutSequential {
            prefix: s("q/"),
            sequence_key: s("q_seq"),
            value: b("v7"),
            expires_at_ms: Some(TIME_MS + 40_000),
            ttl_ms: Some(800),
            owner,
        }))
    };
    vec![
        put_sequential(key_lookup_tr("o", Some(9))),
        put_sequential(key_lookup_tr("o", None)),
    ]
}

fn key_lookup(key: &str, match_seq: Option<u64>) -> operation::KeyLookup {
    operation::KeyLookup {
        key: s(key),
        match_seq,
    }
}

fn payload(value: &str, expire_at_ms: Option<u64>, ttl_ms: Option<u64>) -> operation::Payload {
    operation::Payload {
        value: b(value),
        expire_at_ms,
        ttl_ms,
    }
}

/// One operation per type; `full` sets every optional field, otherwise none is set.
fn kv_operations(full: bool) -> Vec<kv_transaction::Operation> {
    use kv_transaction::Operation as Op;

    let seq = |n: u64| full.then_some(n);
    let at = |ms: u64| full.then_some(TIME_MS + ms);

    vec![
        Op::Get(operation::Get { key: s("k1") }),
        Op::Put(operation::Put {
            target: key_lookup("k2", seq(3)),
            payload: payload("v2", at(10_000), seq(500)),
        }),
        Op::Delete(operation::Delete {
            target: key_lookup("k3", seq(4)),
        }),
        Op::DeleteByPrefix(operation::DeleteByPrefix { prefix: s("p/") }),
        Op::FetchIncreaseU64(operation::FetchIncreaseU64 {
            target: key_lookup("k5", seq(5)),
            delta: if full { -3 } else { 0 },
            floor: if full { 10 } else { 0 },
        }),
        Op::PutSequential(operation::PutSequential {
            prefix: s("q/"),
            sequence_key: s("q_seq"),
            payload: payload(if full { "v6" } else { "" }, at(20_000), seq(600)),
            owner: None,
        }),
    ]
}

fn leaf(key: &str, op: CompareOperator, target: Operand) -> Predicate {
    Predicate::Leaf(kv_transaction::Condition {
        key: s(key),
        target,
        op,
    })
}

pub fn kv_transactions() -> Cases<kv_transaction::Transaction> {
    use CompareOperator as C;

    let predicate = Predicate::And(vec![
        leaf("c1", C::Eq, Operand::Seq(1)),
        leaf("c2", C::Ne, Operand::Value(b("v"))),
        leaf("c3", C::Lt, Operand::KeysWithPrefix(2)),
        Predicate::Or(vec![
            leaf("c4", C::Le, Operand::Seq(0)),
            leaf("c5", C::Gt, Operand::Value(vec![])),
            leaf("c6", C::Ge, Operand::KeysWithPrefix(0)),
        ]),
    ]);

    let branch = |predicate, operations| kv_transaction::Branch {
        predicate,
        operations,
    };

    named([
        ("empty", kv_transaction::Transaction { branches: vec![] }),
        ("branches", kv_transaction::Transaction {
            branches: vec![
                branch(predicate, kv_operations(true)),
                branch(Predicate::Or(vec![]), kv_operations(false)),
                branch(Predicate::And(vec![]), vec![]),
            ],
        }),
        ("cascade", kv_transaction::Transaction {
            branches: vec![branch(Predicate::And(vec![]), kv_operations_cascade())],
        }),
        ("cascade_owner", kv_transaction::Transaction {
            branches: vec![branch(
                Predicate::And(vec![]),
                kv_operations_cascade_owner(),
            )],
        }),
    ])
}

/// The cascade ops, with every optional field set and with none set.
fn kv_operations_cascade() -> Vec<kv_transaction::Operation> {
    use kv_transaction::Operation as Op;

    vec![
        Op::EnableCascade(operation::EnableCascade {
            owner: key_lookup("o", Some(9)),
        }),
        Op::EnableCascade(operation::EnableCascade {
            owner: key_lookup("o", None),
        }),
        Op::PutCascadeKey(operation::PutCascadeKey {
            target: key_lookup("t", Some(0)),
            owner: key_lookup("o", Some(9)),
            payload: payload("tv", Some(TIME_MS + 30_000), Some(700)),
        }),
        Op::PutCascadeKey(operation::PutCascadeKey {
            target: key_lookup("t", None),
            owner: key_lookup("o", None),
            payload: payload("", None, None),
        }),
    ]
}

/// `PutSequential` with an owner, with and without its `match_seq`.
fn kv_operations_cascade_owner() -> Vec<kv_transaction::Operation> {
    use kv_transaction::Operation as Op;

    let put_sequential = |owner| {
        Op::PutSequential(operation::PutSequential {
            prefix: s("q/"),
            sequence_key: s("q_seq"),
            payload: payload("v7", Some(TIME_MS + 40_000), Some(800)),
            owner: Some(owner),
        })
    };
    vec![
        put_sequential(key_lookup("o", Some(9))),
        put_sequential(key_lookup("o", None)),
    ]
}

fn seq_v(seq: u64, data: &str, with_meta: bool) -> SeqV {
    let m = with_meta.then(|| meta(Some(TIME_MS + 10_000), Some(TIME_MS)));
    SeqV::new_with_meta(seq, m, b(data))
}

pub fn kv_transaction_replies() -> Cases<kv_transaction::Reply> {
    use kv_transaction::OpResponse;
    use kv_transaction::op_response as r;

    named([
        ("no_branch", kv_transaction::Reply {
            executed_branch: None,
            responses: vec![],
        }),
        ("executed", kv_transaction::Reply {
            executed_branch: Some(1),
            responses: vec![
                OpResponse::new(r::Get {
                    key: s("k1"),
                    value: Some(seq_v(1, "v1", true)),
                }),
                OpResponse::new(r::Get {
                    key: s("k0"),
                    value: None,
                }),
                OpResponse::new(r::Put {
                    key: s("k2"),
                    prev_value: Some(seq_v(2, "a", false)),
                    current: Some(seq_v(3, "b", true)),
                }),
                OpResponse::new(r::Delete {
                    key: s("k3"),
                    success: true,
                    prev_value: Some(seq_v(4, "", false)),
                }),
                OpResponse::new(r::DeleteByPrefix {
                    prefix: s("p/"),
                    count: 2,
                }),
                OpResponse::new(r::FetchIncreaseU64 {
                    key: s("k5"),
                    before_seq: 5,
                    before: 7,
                    after_seq: 6,
                    after: 10,
                }),
                OpResponse { response: None },
            ],
        }),
        ("cascade_ids", kv_transaction::Reply {
            executed_branch: Some(0),
            responses: vec![OpResponse::new(r::Put {
                key: s("t"),
                prev_value: Some(cascade_seq_v(2, Some(9), None)),
                current: Some(cascade_seq_v(3, Some(9), Some(8))),
            })],
        }),
    ])
}

/// A record that owns cascade `cascade_id` and is bound to `owner_cascade_id`.
fn cascade_seq_v(seq: u64, cascade_id: Option<u64>, owner_cascade_id: Option<u64>) -> SeqV {
    let m = KVMeta {
        cascade_id,
        owner_cascade_id,
        ..meta(Some(TIME_MS + 10_000), Some(TIME_MS))
    };
    SeqV::new_with_meta(seq, Some(m), b("v"))
}

pub fn applied_states() -> Cases<AppliedState> {
    let mut cases = named([
        ("node/added", AppliedState::Node {
            prev: None,
            result: Some(node("full")),
        }),
        ("node/replaced", AppliedState::Node {
            prev: Some(node("minimal")),
            result: Some(node("full")),
        }),
    ]);
    cases.extend(nested("kv", changes(), AppliedState::KV));
    cases.extend(nested(
        "kv_transaction_reply",
        kv_transaction_replies(),
        AppliedState::KvTransactionReply,
    ));
    cases.push((s("none"), AppliedState::None));
    cases
}

pub fn log_entries() -> Cases<LogEntry> {
    let at = |cmd| LogEntry {
        time_ms: Some(TIME_MS),
        cmd,
    };

    let mut cases = named([
        (
            "add_node/overriding",
            at(Cmd::AddNode {
                node_id: 1,
                node: node("full"),
                overriding: true,
            }),
        ),
        (
            "add_node/not_overriding",
            at(Cmd::AddNode {
                node_id: 2,
                node: node("minimal"),
                overriding: false,
            }),
        ),
        ("remove_node", at(Cmd::RemoveNode { node_id: 3 })),
        (
            "set_feature/enable",
            at(Cmd::SetFeature {
                feature: s("f1"),
                enable: true,
            }),
        ),
        (
            "set_feature/disable",
            at(Cmd::SetFeature {
                feature: s("f1"),
                enable: false,
            }),
        ),
        ("no_time_ms", LogEntry {
            time_ms: None,
            cmd: Cmd::RemoveNode { node_id: 4 },
        }),
    ]);

    cases.extend(nested("upsert_kv", upsert_kvs(), |u| at(Cmd::UpsertKV(u))));
    cases.extend(nested("transaction", txn_requests(), |t| {
        at(Cmd::Transaction(t))
    }));
    cases.extend(nested("kv_transaction", kv_transactions(), |t| {
        at(Cmd::KvTransaction(t))
    }));
    cases
}

/// Raft log entries of every payload type; `Normal` covers [`log_entries`].
pub fn entries() -> Cases<Entry> {
    let entry = |index, payload| Entry {
        log_id: new_log_id(1, 2, index),
        payload,
    };

    let mut cases = named([("blank", entry(1, EntryPayload::Blank))]);
    cases.extend(nested("membership", memberships(), |m| {
        entry(2, EntryPayload::Membership(m))
    }));
    cases.extend(nested("normal", log_entries(), |e| {
        entry(3, EntryPayload::Normal(e))
    }));
    cases
}

/// The errors a leader returns for a forwarded request: every variant of
/// [`MetaAPIError`], [`MetaDataError`] and [`MetaNetworkError`], and of the
/// openraft errors they carry.
pub fn meta_api_errors() -> Cases<MetaAPIError> {
    use openraft::error as oe;

    // A source that is an `AnyError` keeps `typ` empty, so no case depends on
    // the compiler's spelling of a type name.
    let source = || AnyError::error("source");
    let leader = ForwardToLeader::new(1, openraft::EmptyNode {});
    let learner = oe::LearnerNotFound { node_id: 5 };
    let signature = openraft::storage::SnapshotSignature {
        last_log_id: Some(new_log_id(1, 2, 3)),
        last_membership_log_id: Some(Box::new(new_log_id(1, 2, 1))),
    };

    let mut data_errors = vec![
        ("write", MetaDataError::WriteError(Fatal::Stopped)),
        (
            "write_request",
            MetaDataError::WriteRequestError(ClientWriteError::ForwardToLeader(leader.clone())),
        ),
        (
            "change_membership",
            MetaDataError::ChangeMembershipError(ChangeMembershipError::LearnerNotFound(learner)),
        ),
        (
            "read",
            MetaDataError::ReadError(MetaDataReadError::new("read kv", "not found", &source())),
        ),
    ];

    let storage_errors = [
        ("logs", StorageError::write_logs(source())),
        ("apply", StorageError::apply(new_log_id(1, 2, 3), source())),
        (
            "snapshot",
            StorageError::read_snapshot(Some(signature), source()),
        ),
    ];
    for (n, e) in storage_errors {
        data_errors.push((n, MetaDataError::WriteError(Fatal::StorageError(e))));
    }

    let precondition_failures = [
        oe::PreconditionFailed::CommittedLeaderIdMismatch {
            expected: CommittedLeaderId {
                term: 2,
                node_id: 1,
            },
            actual: Some(CommittedLeaderId {
                term: 3,
                node_id: 1,
            }),
        },
        oe::PreconditionFailed::LastLogIdMismatch {
            expected: Some(new_log_id(1, 2, 3)),
            actual: None,
        },
        oe::PreconditionFailed::LastMembershipLogIdMismatch {
            expected: None,
            actual: Some(new_log_id(1, 2, 4)),
        },
    ];
    let mut write_requests = vec![
        (
            "log_entry_discarded",
            ClientWriteError::LogEntryDiscarded(leader.clone()),
        ),
        (
            "change_membership",
            ClientWriteError::ChangeMembershipError(ChangeMembershipError::EmptyMembership(
                oe::EmptyMembership {},
            )),
        ),
    ];
    let names = [
        "precondition_failed/committed_leader_id",
        "precondition_failed/last_log_id",
        "precondition_failed/last_membership_log_id",
    ];
    for (n, e) in names.into_iter().zip(precondition_failures) {
        write_requests.push((n, ClientWriteError::PreconditionFailed(e)));
    }

    let membership_errors = [
        (
            "in_progress",
            ChangeMembershipError::InProgress(oe::InProgress {
                committed: Some(new_log_id(1, 2, 3)),
                membership_log_id: Some(new_log_id(1, 2, 4)),
            }),
        ),
        (
            "empty_membership",
            ChangeMembershipError::EmptyMembership(oe::EmptyMembership {}),
        ),
        (
            "unsupported_membership_transition",
            ChangeMembershipError::UnsupportedMembershipTransition(
                oe::UnsupportedMembershipTransition {
                    previous: s("{1}"),
                    proposed: s("{2}"),
                },
            ),
        ),
        (
            "uncommitted_leader_log",
            ChangeMembershipError::UncommittedLeaderLog(oe::UncommittedLeaderLog {
                committed: Some(new_log_id(1, 2, 3)),
                leader_log_id: new_log_id(2, 2, 5),
            }),
        ),
        (
            "node_metadata_changed",
            ChangeMembershipError::NodeMetadataChanged(oe::NodeMetadataChanged { node_id: 3 }),
        ),
        (
            "unproven_read_write_intersection",
            ChangeMembershipError::UnprovenReadWriteIntersection(
                oe::UnprovenReadWriteIntersection {
                    membership: s("{1,2}"),
                },
            ),
        ),
        (
            "write_voter_without_receive_logs",
            ChangeMembershipError::WriteVoterWithoutReceiveLogs(oe::WriteVoterWithoutReceiveLogs {
                node_id: 4,
            }),
        ),
        ("user_defined", ChangeMembershipError::UserDefined(source())),
    ];

    let network_errors = [
        (
            "connection",
            ConnectionError::new(source(), "connect").into(),
        ),
        (
            "get_node_addr",
            MetaNetworkError::GetNodeAddrError(s("no addr")),
        ),
        ("dns_parse", MetaNetworkError::DnsParseError(s("bad dns"))),
        ("tls_config", MetaNetworkError::TLSConfigError(source())),
        (
            "bad_address_format",
            MetaNetworkError::BadAddressFormat(source()),
        ),
        (
            "invalid_argument",
            InvalidArgument::new(source(), "arg").into(),
        ),
        (
            "invalid_reply",
            InvalidReply::new("reply", &source()).into(),
        ),
    ];

    let reasons = [
        ("leadership_transfer", ForwardToLeader {
            leader_id: Some(2),
            leader_node: Some(openraft::EmptyNode {}),
            reason: oe::ForwardReason::LeadershipTransfer,
        }),
        ("lease_expired", ForwardToLeader {
            leader_id: None,
            leader_node: None,
            reason: oe::ForwardReason::LeaseExpired,
        }),
    ];

    let mut cases = vec![
        (
            s("forward_to_leader/known"),
            MetaAPIError::ForwardToLeader(leader),
        ),
        (
            s("forward_to_leader/unknown"),
            MetaAPIError::ForwardToLeader(ForwardToLeader::empty()),
        ),
    ];
    for (n, e) in reasons {
        cases.push((
            format!("forward_to_leader/{n}"),
            MetaAPIError::ForwardToLeader(e),
        ));
    }
    cases.extend([
        (s("can_not_forward"), MetaAPIError::CanNotForward(source())),
        (
            s("remote_error"),
            MetaAPIError::RemoteError(MetaDataError::WriteError(Fatal::Panicked)),
        ),
    ]);
    for (n, e) in data_errors {
        let name = match &e {
            MetaDataError::WriteError(Fatal::StorageError(_)) => {
                format!("data_error/write/storage/{n}")
            }
            _ => format!("data_error/{n}"),
        };
        cases.push((name, MetaAPIError::DataError(e)));
    }
    for (n, e) in write_requests {
        let e = MetaDataError::WriteRequestError(e);
        cases.push((
            format!("data_error/write_request/{n}"),
            MetaAPIError::DataError(e),
        ));
    }
    for (n, e) in membership_errors {
        let e = MetaDataError::ChangeMembershipError(e);
        cases.push((
            format!("data_error/change_membership/{n}"),
            MetaAPIError::DataError(e),
        ));
    }
    for (n, e) in network_errors {
        cases.push((format!("network_error/{n}"), MetaAPIError::NetworkError(e)));
    }
    cases
}

/// Does nothing at run time, like [`covers_every_variant`], for the variants
/// that [`meta_api_errors`] covers.
#[allow(dead_code)]
fn covers_every_error_variant(api: &MetaAPIError, data: &MetaDataError, net: &MetaNetworkError) {
    use openraft::error as oe;

    match api {
        MetaAPIError::ForwardToLeader(f) => match f.reason {
            oe::ForwardReason::NotLeader
            | oe::ForwardReason::LeadershipTransfer
            | oe::ForwardReason::LeaseExpired => {}
        },
        MetaAPIError::CanNotForward(_)
        | MetaAPIError::NetworkError(_)
        | MetaAPIError::DataError(_)
        | MetaAPIError::RemoteError(_) => {}
    }
    match data {
        MetaDataError::WriteError(e) => match e {
            Fatal::StorageError(_) | Fatal::Panicked | Fatal::Stopped => {}
        },
        MetaDataError::WriteRequestError(e) => match e {
            ClientWriteError::ForwardToLeader(_)
            | ClientWriteError::LogEntryDiscarded(_)
            | ClientWriteError::ChangeMembershipError(_) => {}
            ClientWriteError::PreconditionFailed(p) => match p {
                oe::PreconditionFailed::CommittedLeaderIdMismatch { .. }
                | oe::PreconditionFailed::LastLogIdMismatch { .. }
                | oe::PreconditionFailed::LastMembershipLogIdMismatch { .. } => {}
            },
        },
        MetaDataError::ChangeMembershipError(e) => match e {
            ChangeMembershipError::InProgress(_)
            | ChangeMembershipError::EmptyMembership(_)
            | ChangeMembershipError::LearnerNotFound(_)
            | ChangeMembershipError::UnsupportedMembershipTransition(_)
            | ChangeMembershipError::UncommittedLeaderLog(_)
            | ChangeMembershipError::NodeMetadataChanged(_)
            | ChangeMembershipError::UnprovenReadWriteIntersection(_)
            | ChangeMembershipError::WriteVoterWithoutReceiveLogs(_)
            | ChangeMembershipError::UserDefined(_) => {}
        },
        MetaDataError::ReadError(_) => {}
    }
    match net {
        MetaNetworkError::ConnectionError(_)
        | MetaNetworkError::GetNodeAddrError(_)
        | MetaNetworkError::DnsParseError(_)
        | MetaNetworkError::TLSConfigError(_)
        | MetaNetworkError::BadAddressFormat(_)
        | MetaNetworkError::InvalidArgument(_)
        | MetaNetworkError::InvalidReply(_) => {}
    }
}

/// Does nothing at run time. It stops compiling when one of these enums gains
/// a variant, so that the new variant gets a case in this module first.
#[allow(dead_code)]
#[allow(deprecated)]
fn covers_every_variant(cmd: &Cmd, payload: &EntryPayload, upsert: &UpsertKV) {
    match cmd {
        Cmd::AddNode { .. }
        | Cmd::RemoveNode { .. }
        | Cmd::SetFeature { .. }
        | Cmd::UpsertKV(_)
        | Cmd::Transaction(_)
        | Cmd::KvTransaction(_) => {}
    }
    match payload {
        EntryPayload::Blank | EntryPayload::Normal(_) | EntryPayload::Membership(_) => {}
    }
    match upsert.value {
        Operation::Update(_) | Operation::Delete | Operation::AsIs => {}
    }
    match upsert.seq {
        MatchSeq::Any | MatchSeq::Exact(_) | MatchSeq::GE(_) => {}
    }
}

#[allow(dead_code)]
fn covers_every_txn_variant(
    op: &tr::txn_op::Request,
    target: &tr::txn_condition::Target,
    expected: tr::txn_condition::ConditionResult,
    operator: tr::boolean_expression::CombiningOperator,
    response: &kv_transaction::op_response::Response,
) {
    use kv_transaction::op_response::Response;
    use tr::txn_op::Request;

    match op {
        Request::Get(_)
        | Request::Put(_)
        | Request::Delete(_)
        | Request::DeleteByPrefix(_)
        | Request::FetchIncreaseU64(_)
        | Request::PutSequential(_)
        | Request::PutCascadeKey(_)
        | Request::EnableCascade(_) => {}
    }
    match target {
        tr::txn_condition::Target::Value(_)
        | tr::txn_condition::Target::Seq(_)
        | tr::txn_condition::Target::KeysWithPrefix(_) => {}
    }
    use tr::txn_condition::ConditionResult as R;
    match expected {
        R::Eq | R::Gt | R::Ge | R::Lt | R::Le | R::Ne => {}
    }
    use tr::boolean_expression::CombiningOperator as O;
    match operator {
        O::And | O::Or => {}
    }
    match response {
        Response::Get(_)
        | Response::Put(_)
        | Response::Delete(_)
        | Response::DeleteByPrefix(_)
        | Response::FetchIncreaseU64(_) => {}
    }
}

#[allow(dead_code)]
fn covers_every_kv_transaction_variant(
    op: &kv_transaction::Operation,
    predicate: &Predicate,
    operand: &Operand,
    compare: CompareOperator,
    applied: &AppliedState,
) {
    use kv_transaction::Operation as Op;

    match op {
        Op::Get(_)
        | Op::Put(_)
        | Op::Delete(_)
        | Op::DeleteByPrefix(_)
        | Op::FetchIncreaseU64(_)
        | Op::PutSequential(_)
        | Op::PutCascadeKey(_)
        | Op::EnableCascade(_) => {}
    }
    match predicate {
        Predicate::And(_) | Predicate::Or(_) | Predicate::Leaf(_) => {}
    }
    match operand {
        Operand::Seq(_) | Operand::Value(_) | Operand::KeysWithPrefix(_) => {}
    }
    use CompareOperator as C;
    match compare {
        C::Eq | C::Ne | C::Lt | C::Le | C::Gt | C::Ge => {}
    }
    match applied {
        AppliedState::Node { .. }
        | AppliedState::KV(_)
        | AppliedState::KvTransactionReply(_)
        | AppliedState::None => {}
    }
}
