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

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use databend_meta_types::AppliedState;
use databend_meta_types::Cmd;
use databend_meta_types::CmdContext;
use databend_meta_types::LogEntry;
use databend_meta_types::MatchSeq;
use databend_meta_types::MetaSpec;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::With;
use databend_meta_types::cascade;
use databend_meta_types::kv_transaction;
use databend_meta_types::kv_transaction::CompareOperator;
use databend_meta_types::kv_transaction::Operation;
use databend_meta_types::kv_transaction::Predicate;
use databend_meta_types::kv_transaction::op_response;
use databend_meta_types::kv_transaction::operation;
use databend_meta_types::node::Node;
use databend_meta_types::normalize_meta::NormalizeMeta;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::Membership;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::sys_data::SysData;
use futures::TryStreamExt;
use maplit::btreeset;
use state_machine_api::KVMeta;
use state_machine_api::StateMachineApi;

use super::Applier;
use crate::state_machine::StateMachine;
use crate::state_machine_api_ext::CascadeOverride;
use crate::state_machine_api_ext::StateMachineApiExt;

type Entry = databend_meta_types::raft_types::Entry;

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn s(x: &str) -> String {
    x.to_string()
}

/// Helper: create a normal entry with a command and log time.
fn normal_entry(index: u64, time_ms: u64, cmd: Cmd) -> Entry {
    Entry {
        log_id: new_log_id(1, 0, index),
        payload: EntryPayload::Normal(LogEntry::new_with_time(cmd, Some(time_ms))),
    }
}

/// Helper: create a normal entry with no time.
fn normal_entry_no_time(index: u64, cmd: Cmd) -> Entry {
    Entry {
        log_id: new_log_id(1, 0, index),
        payload: EntryPayload::Normal(LogEntry::new(cmd)),
    }
}

// === apply(): entry types ===

#[tokio::test]
async fn test_apply_blank_entry() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let entry = Entry {
        log_id: new_log_id(1, 0, 1),
        payload: EntryPayload::Blank,
    };

    let result = a.apply(&entry).await?;
    assert!(matches!(result, AppliedState::None));

    // last_applied should be updated
    let last = a.sm.with_sys_data(|s| *s.last_applied());
    assert_eq!(last, Some(new_log_id(1, 0, 1)));
    assert_eq!(*sm.sys_data().last_applied(), None);

    a.commit().await?;
    assert_eq!(*sm.sys_data().last_applied(), Some(new_log_id(1, 0, 1)));
    Ok(())
}

#[tokio::test]
async fn test_apply_membership_entry() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let mem = Membership::new_with_defaults(vec![btreeset![1, 2, 3]], []);
    let entry = Entry {
        log_id: new_log_id(1, 0, 2),
        payload: EntryPayload::Membership(mem.clone()),
    };

    let result = a.apply(&entry).await?;
    assert!(matches!(result, AppliedState::None));

    // last_membership should be updated
    let stored_mem =
        a.sm.with_sys_data(|s| s.last_membership_ref().membership().clone());
    assert_eq!(stored_mem, mem);
    assert_ne!(sm.sys_data().last_membership_ref().membership(), &mem);

    a.commit().await?;
    assert_eq!(sm.sys_data().last_membership_ref().membership(), &mem);
    Ok(())
}

#[tokio::test]
async fn test_apply_normal_upsert_kv() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let entry = normal_entry(1, 1000, Cmd::UpsertKV(UpsertKV::update("k1", b"v1")));
    let result = a.apply(&entry).await?;

    // Should return a KV change
    match result {
        AppliedState::KV(change) => {
            assert!(change.prev.is_none());
            let res = change.result.unwrap().without_proposed_at();
            assert_eq!(res, SeqV::new(1, b("v1")));
        }
        other => panic!("expected KV, got {:?}", other),
    }

    let entry = normal_entry(2, 1100, Cmd::UpsertKV(UpsertKV::update("k1", b"v2")));
    let AppliedState::KV(change) = a.apply(&entry).await? else {
        panic!("expected a KV update");
    };
    assert_eq!(
        change.prev.unwrap().without_proposed_at(),
        SeqV::new(1, b("v1"))
    );
    assert_eq!(
        change.result.unwrap().without_proposed_at(),
        SeqV::new(2, b("v2"))
    );
    // Count only the read done by this entry, not the preceding entry or the write.
    let timing = without_millis(&a.cmd_ctx.io_timing().to_string());
    assert_eq!(
        timing,
        "expire_scan(expired_keys:_ms), upsert_read(count=1:_ms)"
    );

    a.commit().await?;
    Ok(())
}

// === apply_cmd: AddNode ===

#[tokio::test]
async fn test_apply_add_node_new() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let node = Node::default();
    let result = a
        .apply_cmd(&Cmd::AddNode {
            node_id: 1,
            node: node.clone(),
            overriding: false,
        })
        .await?;

    match result {
        AppliedState::Node { prev, result } => {
            assert!(prev.is_none());
            assert_eq!(result, Some(node));
        }
        other => panic!("expected Node, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_apply_add_node_no_override_existing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let node1 = Node::default();
    a.apply_cmd(&Cmd::AddNode {
        node_id: 1,
        node: node1.clone(),
        overriding: false,
    })
    .await?;

    let node2 = Node {
        grpc_api_advertise_address: Some("new_addr".to_string()),
        ..Default::default()
    };

    let result = a
        .apply_cmd(&Cmd::AddNode {
            node_id: 1,
            node: node2,
            overriding: false,
        })
        .await?;

    // Not overriding: prev and result should be the same (original node)
    match result {
        AppliedState::Node { prev, result } => {
            assert_eq!(prev, Some(node1.clone()));
            assert_eq!(result, Some(node1));
        }
        other => panic!("expected Node, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_apply_add_node_override_existing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let node1 = Node::default();
    a.apply_cmd(&Cmd::AddNode {
        node_id: 1,
        node: node1.clone(),
        overriding: false,
    })
    .await?;

    let node2 = Node {
        grpc_api_advertise_address: Some("new_addr".to_string()),
        ..Default::default()
    };

    let result = a
        .apply_cmd(&Cmd::AddNode {
            node_id: 1,
            node: node2.clone(),
            overriding: true,
        })
        .await?;

    match result {
        AppliedState::Node { prev, result } => {
            assert_eq!(prev, Some(node1));
            assert_eq!(result, Some(node2));
        }
        other => panic!("expected Node, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

// === apply_cmd: RemoveNode ===

#[tokio::test]
async fn test_apply_remove_node_existing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let node = Node::default();
    a.apply_cmd(&Cmd::AddNode {
        node_id: 1,
        node: node.clone(),
        overriding: false,
    })
    .await?;

    let result = a.apply_cmd(&Cmd::RemoveNode { node_id: 1 }).await?;

    match result {
        AppliedState::Node { prev, result } => {
            assert_eq!(prev, Some(node));
            assert!(result.is_none());
        }
        other => panic!("expected Node, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_apply_remove_node_nonexistent() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let result = a.apply_cmd(&Cmd::RemoveNode { node_id: 99 }).await?;

    match result {
        AppliedState::Node { prev, result } => {
            assert!(prev.is_none());
            assert!(result.is_none());
        }
        other => panic!("expected Node, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

// === apply_cmd: SetFeature ===

#[tokio::test]
async fn test_apply_set_feature_enable_disable() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let result = a
        .apply_cmd(&Cmd::SetFeature {
            feature: "test_feat".to_string(),
            enable: true,
        })
        .await?;
    assert!(matches!(result, AppliedState::None));

    let enabled = a.sm.with_sys_data(|s| s.feature_enabled("test_feat"));
    assert!(enabled);

    // Disable it
    a.apply_cmd(&Cmd::SetFeature {
        feature: "test_feat".to_string(),
        enable: false,
    })
    .await?;

    let enabled = a.sm.with_sys_data(|s| s.feature_enabled("test_feat"));
    assert!(!enabled);

    a.commit().await?;
    Ok(())
}

// === apply_cmd: UpsertKV ===

#[tokio::test]
async fn test_apply_upsert_kv_insert_and_update() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // Insert
    let r = a
        .apply_cmd(&Cmd::UpsertKV(UpsertKV::update("k1", b"v1")))
        .await?;
    match r {
        AppliedState::KV(c) => {
            assert!(c.prev.is_none());
            assert_eq!(
                c.result.unwrap().without_proposed_at(),
                SeqV::new(1, b("v1"))
            );
        }
        other => panic!("expected KV, got {:?}", other),
    }

    // Update
    let r = a
        .apply_cmd(&Cmd::UpsertKV(UpsertKV::update("k1", b"v2")))
        .await?;
    match r {
        AppliedState::KV(c) => {
            assert_eq!(c.prev.unwrap().without_proposed_at(), SeqV::new(1, b("v1")));
            assert_eq!(
                c.result.unwrap().without_proposed_at(),
                SeqV::new(2, b("v2"))
            );
        }
        other => panic!("expected KV, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_apply_upsert_kv_delete() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.apply_cmd(&Cmd::UpsertKV(UpsertKV::update("k1", b"v1")))
        .await?;

    let r = a.apply_cmd(&Cmd::UpsertKV(UpsertKV::delete("k1"))).await?;
    match r {
        AppliedState::KV(c) => {
            assert!(c.prev.is_some());
            assert!(c.result.is_none());
        }
        other => panic!("expected KV, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

// === apply_kv_transaction: branch selection ===

#[tokio::test]
async fn test_kv_txn_unconditional_branch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::put("k1", b("v1"))])],
    };

    let r = a.apply_kv_transaction(&txn).await?;
    match r {
        AppliedState::KvTransactionReply(reply) => {
            assert_eq!(reply.executed_branch, Some(0));
            assert_eq!(reply.responses.len(), 1);
        }
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }

    // Commit before verifying via sm
    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("v1")));

    Ok(())
}

#[tokio::test]
async fn test_kv_txn_first_match_wins() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // k1 does not exist → seq==0
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_seq("k1", 0)])
                .then([Operation::put("k1", b("first"))]),
            kv_transaction::Branch::else_().then([Operation::put("k1", b("second"))]),
        ],
    };

    let r = a.apply_kv_transaction(&txn).await?;
    match r {
        AppliedState::KvTransactionReply(reply) => {
            assert_eq!(reply.executed_branch, Some(0));
        }
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("first")));

    Ok(())
}

#[tokio::test]
async fn test_kv_txn_fallthrough_to_second_branch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // k1 does not exist → seq==0, not 5
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_seq("k1", 5)])
                .then([Operation::put("k1", b("wrong"))]),
            kv_transaction::Branch::else_().then([Operation::put("k1", b("right"))]),
        ],
    };

    let r = a.apply_kv_transaction(&txn).await?;
    match r {
        AppliedState::KvTransactionReply(reply) => {
            assert_eq!(reply.executed_branch, Some(1));
        }
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("right")));

    Ok(())
}

#[tokio::test]
async fn test_kv_txn_no_branch_matches() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_seq("k1", 99)])
                .then([Operation::put("k1", b("nope"))]),
        ],
    };

    let r = a.apply_kv_transaction(&txn).await?;
    match r {
        AppliedState::KvTransactionReply(reply) => {
            assert_eq!(reply.executed_branch, None);
            assert!(reply.responses.is_empty());
        }
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }

    a.commit().await?;
    Ok(())
}

// === eval_predicate ===

#[tokio::test]
async fn test_eval_predicate_and_short_circuit() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // k1 does not exist → seq==0
    // And(eq_seq("k1",0), eq_seq("k1",99)) → true AND false → false
    let pred = Predicate::and([Predicate::eq_seq("k1", 0), Predicate::eq_seq("k1", 99)]);
    assert!(!a.eval_predicate(&pred).await?);

    // And(eq_seq("k1",0)) → true
    let pred = Predicate::and([Predicate::eq_seq("k1", 0)]);
    assert!(a.eval_predicate(&pred).await?);

    // Empty And → true (vacuous truth)
    assert!(a.eval_predicate(&Predicate::And(vec![])).await?);

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_eval_predicate_or_short_circuit() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // Or(eq_seq("k1",99), eq_seq("k1",0)) → false OR true → true
    let pred = Predicate::or([Predicate::eq_seq("k1", 99), Predicate::eq_seq("k1", 0)]);
    assert!(a.eval_predicate(&pred).await?);

    // Or(eq_seq("k1",99), eq_seq("k1",88)) → false OR false → false
    let pred = Predicate::or([Predicate::eq_seq("k1", 99), Predicate::eq_seq("k1", 88)]);
    assert!(!a.eval_predicate(&pred).await?);

    // Empty Or → true
    assert!(a.eval_predicate(&Predicate::Or(vec![])).await?);

    a.commit().await?;
    Ok(())
}

// === eval_condition: Seq, Value, KeysWithPrefix ===

#[tokio::test]
async fn test_eval_condition_seq() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // k1 doesn't exist → seq==0
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_seq("k1", 0)])
                .then([Operation::put("k1", b("v1"))]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    // Now k1 has seq==1, test gt_seq
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::gt_seq("k1", 0)])
                .then([Operation::get("k1")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_eval_condition_value() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"hello")).await?;

    // Value match
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_value("k1", b("hello"))])
                .then([Operation::get("k1")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    // Value mismatch
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_value("k1", b("wrong"))])
                .then([Operation::get("k1")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), None);

    // Value comparison on non-existent key → false
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::eq_value("missing", b("any"))])
                .then([Operation::get("missing")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), None);

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_eval_condition_keys_with_prefix() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("pfx/a", b"1")).await?;
    a.upsert_kv(&UpsertKV::update("pfx/b", b"2")).await?;

    // count == 2
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::keys_with_prefix(
                "pfx/",
                CompareOperator::Eq,
                2,
            )])
            .then([Operation::get("pfx/a")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    // count >= 3 → false (only 2)
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::keys_with_prefix(
                "pfx/",
                CompareOperator::Ge,
                3,
            )])
            .then([Operation::get("pfx/a")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), None);

    a.commit().await?;
    Ok(())
}

/// `KeysWithPrefix(u64::MAX)` compares the key count with `u64::MAX`.
///
/// The condition reads at most `against_n + 1` keys. Computing that limit
/// for `u64::MAX` overflows, and a build with overflow checks, such as a test
/// build, panics.
#[tokio::test]
async fn test_eval_condition_keys_with_prefix_u64_max() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("pfx/a", b"1")).await?;

    // count 1 < u64::MAX
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::keys_with_prefix(
                "pfx/",
                CompareOperator::Lt,
                u64::MAX,
            )])
            .then([Operation::get("pfx/a")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    // count 1 == u64::MAX → false
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::keys_with_prefix(
                "pfx/",
                CompareOperator::Eq,
                u64::MAX,
            )])
            .then([Operation::get("pfx/a")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), None);

    a.commit().await?;
    Ok(())
}

// === execute_op: Get ===

#[tokio::test]
async fn test_execute_get_existing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"val")).await?;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::get("k1")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let get_resp = reply.responses[0].try_as_get().unwrap();
    assert_eq!(get_resp.key, "k1");
    assert!(get_resp.value.is_some());

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_execute_get_missing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::get("missing")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let get_resp = reply.responses[0].try_as_get().unwrap();
    assert_eq!(get_resp.key, "missing");
    assert!(get_resp.value.is_none());

    a.commit().await?;
    Ok(())
}

// === execute_op: Put ===

#[tokio::test]
async fn test_execute_put() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::put("k1", b("v1"))])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let put_resp = reply.responses[0].try_as_put().unwrap();
    assert_eq!(put_resp.key, "k1");
    assert!(put_resp.prev_value.is_none());
    assert!(put_resp.current.is_some());

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("v1")));

    Ok(())
}

#[tokio::test]
async fn test_execute_put_with_match_seq_mismatch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"old")).await?;

    // match_seq=99, but actual seq is 1 → no update
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::put("k1", b("new")).match_seq(99)]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let put_resp = reply.responses[0].try_as_put().unwrap();
    assert_eq!(
        put_resp.prev_value, put_resp.current,
        "unchanged on mismatch"
    );

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("old")));

    Ok(())
}

#[tokio::test]
async fn test_execute_put_with_match_seq_match() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"old")).await?;

    // match_seq=1, actual seq is 1 → update
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::put("k1", b("new")).match_seq(1)]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let put_resp = reply.responses[0].try_as_put().unwrap();
    assert_ne!(put_resp.prev_value, put_resp.current, "value was updated");

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(2, b("new")));

    Ok(())
}

// === execute_op: Delete ===

#[tokio::test]
async fn test_execute_delete_existing() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"val")).await?;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete("k1")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let del_resp = reply.responses[0].try_as_delete().unwrap();
    assert!(del_resp.success);
    assert!(del_resp.prev_value.is_some());

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert!(val.is_none());

    Ok(())
}

#[tokio::test]
async fn test_execute_delete_nonexistent() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete("missing")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let del_resp = reply.responses[0].try_as_delete().unwrap();
    assert!(!del_resp.success);
    assert!(del_resp.prev_value.is_none());

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_execute_delete_with_match_seq_mismatch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"val")).await?;

    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::delete("k1").match_seq(99)]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let del_resp = reply.responses[0].try_as_delete().unwrap();
    assert!(!del_resp.success, "delete should fail on seq mismatch");

    a.commit().await?;

    // Key still exists
    let val = sm.get_maybe_expired_kv("k1").await?;
    assert!(val.is_some());

    Ok(())
}

// === execute_op: DeleteByPrefix ===

#[tokio::test]
async fn test_execute_delete_by_prefix() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("pfx/a", b"1")).await?;
    a.upsert_kv(&UpsertKV::update("pfx/b", b"2")).await?;
    a.upsert_kv(&UpsertKV::update("other", b"3")).await?;

    a.cmd_ctx = CmdContext::from_millis(0);
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete_by_prefix("pfx/")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let dbp_resp = reply.responses[0].try_as_delete_by_prefix().unwrap();
    assert_eq!(dbp_resp.prefix, "pfx/");
    assert_eq!(dbp_resp.count, 2);
    let timing = without_millis(&a.cmd_ctx.io_timing().to_string());
    assert_eq!(timing, "list(pfx/*:_ms), upsert_read(count=2:_ms)");

    a.commit().await?;

    assert!(sm.get_maybe_expired_kv("pfx/a").await?.is_none());
    assert!(sm.get_maybe_expired_kv("pfx/b").await?.is_none());
    assert!(sm.get_maybe_expired_kv("other").await?.is_some());

    Ok(())
}

#[tokio::test]
async fn test_execute_delete_by_prefix_one_event_per_key() -> anyhow::Result<()> {
    let sm = StateMachine::default();

    let mut a = sm.new_applier().await;
    let put_a = Cmd::UpsertKV(UpsertKV::update("pfx/a", b"1"));
    a.apply(&normal_entry(1, 1_000, put_a)).await?;
    let put_b = Cmd::UpsertKV(UpsertKV::update("pfx/b", b"2"));
    a.apply(&normal_entry(2, 1_000, put_b)).await?;
    a.commit().await?;

    let seen = Arc::new(Mutex::new(Vec::new()));
    sm.set_on_change_applied(Box::new({
        let seen = seen.clone();
        move |change| seen.lock().unwrap().push(change)
    }));

    let delete_by_prefix = Operation::delete_by_prefix("pfx/");
    let branch = kv_transaction::Branch::else_().then([delete_by_prefix]);
    let txn = kv_transaction::Transaction {
        branches: vec![branch],
    };
    let delete_cmd = Cmd::KvTransaction(txn);

    let mut a = sm.new_applier().await;
    a.apply(&normal_entry(3, 2_000, delete_cmd)).await?;
    a.commit().await?;

    let meta = Some(KVMeta::new(None, Some(1_000)));
    let deleted_a = SeqV::new_with_meta(1, meta.clone(), b("1"));
    let deleted_b = SeqV::new_with_meta(2, meta, b("2"));
    let want = vec![
        ("pfx/a".to_string(), Some(deleted_a), None),
        ("pfx/b".to_string(), Some(deleted_b), None),
    ];
    let got = seen.lock().unwrap().clone();
    assert_eq!(got, want);

    Ok(())
}

/// A prefix that ends with U+D7FF, the last char before the UTF-16 surrogate
/// gap, matches only the keys that start with it.
///
/// The keys that start with `"a\u{D7FF}"` sort below `"a\u{E000}"`. A scan
/// from `"a\u{D7FF}"` without that right bound also sees `"a\u{E000}keep"`
/// and `"b_keep"`: `KeysWithPrefix` counts them, and `DeleteByPrefix` deletes
/// them.
#[tokio::test]
async fn test_prefix_surrogate_boundary_isolation() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("a\u{D7FF}hit", b"1")).await?;
    a.upsert_kv(&UpsertKV::update("a\u{E000}keep", b"2"))
        .await?;
    a.upsert_kv(&UpsertKV::update("b_keep", b"3")).await?;

    // KeysWithPrefix sees only the key that has the prefix.
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::if_all([Predicate::keys_with_prefix(
                "a\u{D7FF}",
                CompareOperator::Eq,
                1,
            )])
            .then([Operation::get("a\u{D7FF}hit")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    assert_eq!(extract_branch(&r), Some(0));

    // DeleteByPrefix deletes only the key that has the prefix.
    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::delete_by_prefix("a\u{D7FF}")]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let dbp_resp = extract_reply(&r).responses[0]
        .try_as_delete_by_prefix()
        .unwrap();
    assert_eq!(dbp_resp.count, 1);

    a.commit().await?;

    assert!(sm.get_maybe_expired_kv("a\u{D7FF}hit").await?.is_none());
    assert!(sm.get_maybe_expired_kv("a\u{E000}keep").await?.is_some());
    assert!(sm.get_maybe_expired_kv("b_keep").await?.is_some());

    Ok(())
}

// === execute_op: FetchIncreaseU64 ===

#[tokio::test]
async fn test_execute_fetch_increase_u64_new_key() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    use databend_meta_types::kv_transaction::operation;

    let op = operation::FetchIncreaseU64 {
        target: operation::KeyLookup::just("counter"),
        delta: 5,
        floor: 0,
    };
    let resp = a.execute_fetch_increase_u64(&op).await?;

    assert_eq!(resp.key, "counter");
    assert_eq!(resp.before_seq, 0);
    assert_eq!(resp.before, 0);
    assert_eq!(resp.after_seq, 1);
    assert_eq!(resp.after, 5);

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_execute_fetch_increase_u64_with_floor() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    use databend_meta_types::kv_transaction::operation;

    // First, set counter to 3
    let value = serde_json::to_vec(&3u64).unwrap();
    a.upsert_kv(&UpsertKV::update("counter", &value)).await?;

    // floor=10, delta=2 → max(3, 10) + 2 = 12
    let op = operation::FetchIncreaseU64 {
        target: operation::KeyLookup::just("counter"),
        delta: 2,
        floor: 10,
    };
    let resp = a.execute_fetch_increase_u64(&op).await?;

    assert_eq!(resp.after_seq, 2);
    assert_eq!(resp.after, 12);

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_execute_fetch_increase_u64_match_seq_mismatch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    use databend_meta_types::kv_transaction::operation;

    let value = serde_json::to_vec(&10u64).unwrap();
    a.upsert_kv(&UpsertKV::update("counter", &value)).await?;

    // match_seq=99, actual is 1 → unchanged
    let op = operation::FetchIncreaseU64 {
        target: operation::KeyLookup::new("counter", Some(99)),
        delta: 5,
        floor: 0,
    };
    let resp = a.execute_fetch_increase_u64(&op).await?;

    // before == after (unchanged)
    assert_eq!(resp.before_seq, resp.after_seq);
    assert_eq!(resp.before, resp.after);

    a.commit().await?;
    Ok(())
}

// === execute_op: PutSequential ===

#[tokio::test]
async fn test_execute_put_sequential() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let txn = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::put_sequential(
                "log/",
                "log/__seq__",
                b("entry1"),
            )]),
        ],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    let put_resp = reply.responses[0].try_as_put().unwrap();
    // Key should be prefix + formatted sequence number
    assert!(
        put_resp.key.starts_with("log/"),
        "key={} should start with log/",
        put_resp.key
    );
    assert!(put_resp.current.is_some());

    // Second sequential put should get a different key
    let txn2 = kv_transaction::Transaction {
        branches: vec![
            kv_transaction::Branch::else_().then([Operation::put_sequential(
                "log/",
                "log/__seq__",
                b("entry2"),
            )]),
        ],
    };
    let r2 = a.apply_kv_transaction(&txn2).await?;
    let reply2 = extract_reply(&r2);
    let put_resp2 = reply2.responses[0].try_as_put().unwrap();

    assert_ne!(put_resp.key, put_resp2.key, "sequential keys should differ");

    a.commit().await?;
    Ok(())
}

// === Multiple operations in one branch ===

#[tokio::test]
async fn test_multiple_ops_in_branch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("k1", b"old")).await?;

    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([
            Operation::get("k1"),
            Operation::put("k1", b("new")),
            Operation::get("k1"),
        ])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);

    assert_eq!(reply.responses.len(), 3);

    // First get: old value
    let get1 = reply.responses[0].try_as_get().unwrap();
    assert_eq!(
        get1.value.as_ref().unwrap().data,
        b("old"),
        "first get sees old"
    );

    // Third get: new value (after put)
    let get2 = reply.responses[2].try_as_get().unwrap();
    assert_eq!(
        get2.value.as_ref().unwrap().data,
        b("new"),
        "second get sees new"
    );

    a.commit().await?;
    Ok(())
}

// === push_change ===

#[tokio::test]
async fn test_push_change_ignores_no_change() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let sv = Some(SeqV::new(1, b("v")));
    a.push_change("k1", sv.clone(), sv.clone());

    // changes should be empty since prev == result
    assert!(a.changes.is_empty());

    a.push_change("k1", None, sv);
    assert_eq!(a.changes.len(), 1);

    a.commit().await?;
    Ok(())
}

#[tokio::test]
async fn test_change_notification_waits_for_commit() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let seen = Arc::new(Mutex::new(Vec::new()));
    sm.set_on_change_applied(Box::new({
        let seen = seen.clone();
        move |change| seen.lock().unwrap().push(change)
    }));

    let mut a = sm.new_applier().await;
    a.apply(&normal_entry(
        1,
        1_000,
        Cmd::UpsertKV(UpsertKV::update("k", b"v")),
    ))
    .await?;

    assert!(seen.lock().unwrap().is_empty());

    a.commit().await?;

    assert_eq!(*seen.lock().unwrap(), vec![(
        "k".to_string(),
        None,
        Some(SeqV::new_with_meta(
            1,
            Some(KVMeta::new(None, Some(1_000))),
            b("v"),
        ))
    )]);
    Ok(())
}

// === get_log_time ===

#[tokio::test]
async fn test_get_log_time_normal_with_time() -> anyhow::Result<()> {
    let entry = normal_entry(1, 12345, Cmd::UpsertKV(UpsertKV::update("k", b"v")));

    use super::Applier;
    type A = Applier<crate::applier::applier_data::ApplierData>;
    let t = A::get_log_time(&entry);
    assert_eq!(t, 12345);
    Ok(())
}

#[tokio::test]
async fn test_get_log_time_normal_without_time() -> anyhow::Result<()> {
    let entry = normal_entry_no_time(1, Cmd::UpsertKV(UpsertKV::update("k", b"v")));

    use super::Applier;
    type A = Applier<crate::applier::applier_data::ApplierData>;
    let t = A::get_log_time(&entry);
    assert_eq!(t, 0, "missing time_ms should return 0");
    Ok(())
}

#[tokio::test]
async fn test_get_log_time_blank() -> anyhow::Result<()> {
    let entry = Entry {
        log_id: new_log_id(1, 0, 1),
        payload: EntryPayload::Blank,
    };

    use super::Applier;
    type A = Applier<crate::applier::applier_data::ApplierData>;
    let t = A::get_log_time(&entry);
    assert_eq!(t, 0, "blank entry should return 0");
    Ok(())
}

#[tokio::test]
async fn test_get_log_time_membership() -> anyhow::Result<()> {
    let entry = Entry {
        log_id: new_log_id(1, 0, 1),
        payload: EntryPayload::Membership(Membership::new_with_defaults(vec![btreeset![1]], [])),
    };

    use super::Applier;
    type A = Applier<crate::applier::applier_data::ApplierData>;
    let t = A::get_log_time(&entry);
    assert_eq!(t, 0, "membership entry should return 0");
    Ok(())
}

// === eval_compare ===

#[tokio::test]
async fn test_eval_compare_all_ops() -> anyhow::Result<()> {
    use super::Applier;
    type A = Applier<crate::applier::applier_data::ApplierData>;

    assert!(A::eval_compare(5u64, CompareOperator::Eq, 5u64));
    assert!(!A::eval_compare(5u64, CompareOperator::Eq, 6u64));

    assert!(A::eval_compare(5u64, CompareOperator::Ne, 6u64));
    assert!(!A::eval_compare(5u64, CompareOperator::Ne, 5u64));

    assert!(A::eval_compare(3u64, CompareOperator::Lt, 5u64));
    assert!(!A::eval_compare(5u64, CompareOperator::Lt, 5u64));

    assert!(A::eval_compare(5u64, CompareOperator::Le, 5u64));
    assert!(!A::eval_compare(6u64, CompareOperator::Le, 5u64));

    assert!(A::eval_compare(6u64, CompareOperator::Gt, 5u64));
    assert!(!A::eval_compare(5u64, CompareOperator::Gt, 5u64));

    assert!(A::eval_compare(5u64, CompareOperator::Ge, 5u64));
    assert!(!A::eval_compare(4u64, CompareOperator::Ge, 5u64));

    Ok(())
}

// === Cmd::Transaction (legacy) routes through apply_kv_transaction ===

#[tokio::test]
async fn test_apply_cmd_legacy_transaction() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    use databend_meta_types::txn_request::TxnCondition;
    use databend_meta_types::txn_request::TxnOp;
    use databend_meta_types::txn_request::TxnRequest;

    let txn = TxnRequest::new(vec![TxnCondition::eq_seq("k1", 0)], vec![TxnOp::put(
        "k1",
        b("v1"),
    )]);

    let r = a.apply_cmd(&Cmd::Transaction(txn)).await?;
    match r {
        AppliedState::KvTransactionReply(reply) => {
            assert_eq!(reply.executed_branch, Some(0));
        }
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }

    a.commit().await?;

    let val = sm.get_maybe_expired_kv("k1").await?;
    assert_eq!(val.unwrap().without_proposed_at(), SeqV::new(1, b("v1")));

    Ok(())
}

// === upsert_kv(): cascade fields ===

/// Every ordinary write keeps both cascade fields of the record it replaces.
#[tokio::test]
async fn test_cascade_write_keeps_fields() -> anyhow::Result<()> {
    let now_ms = 1_723_102_819_000;
    let ttl = Duration::from_secs(10);

    let cascade = CascadeOverride {
        cascade_id: Some(812),
        owner_cascade_id: Some(900),
    };
    let meta = KVMeta {
        expire_at: None,
        proposed_at_ms: Some(now_ms),
        cascade_id: Some(812),
        owner_cascade_id: Some(900),
    };
    let meta_with_ttl = KVMeta {
        expire_at: Some(now_ms + 10_000),
        ..meta.clone()
    };

    let txn = |op: Operation| {
        let branch = kv_transaction::Branch::else_().then([op]);
        Cmd::KvTransaction(kv_transaction::Transaction {
            branches: vec![branch],
        })
    };

    // A TTL renewal, as `ClientSessionMgr::upsert_client_session_id()` in Databend does.
    let renew = UpsertKV::update("k", b"8").with_ttl(ttl);

    #[allow(deprecated)]
    let as_is = databend_meta_types::Operation::AsIs;
    let ttl_spec = MetaSpec::new_ttl(ttl);
    let update_meta = UpsertKV::new("k", MatchSeq::GE(0), as_is, Some(ttl_spec));

    // The first write of `k` binds it to owner 900, so it also writes the
    // link of `k`, which takes seq 2.
    let cases = [
        (
            "upsert with ttl",
            Cmd::UpsertKV(renew),
            SeqV::new_with_meta(3, Some(meta_with_ttl.clone()), b("8")),
        ),
        (
            "put",
            txn(Operation::put("k", b("8"))),
            SeqV::new_with_meta(3, Some(meta.clone()), b("8")),
        ),
        (
            "fetch_increase_u64",
            txn(Operation::fetch_increase_u64("k", 1)),
            SeqV::new_with_meta(3, Some(meta.clone()), b("8")),
        ),
        (
            "put_sequential counter",
            txn(Operation::put_sequential("log/", "k", b("v"))),
            SeqV::new_with_meta(3, Some(meta), b("8")),
        ),
        (
            "metadata only",
            Cmd::UpsertKV(update_meta),
            SeqV::new_with_meta(3, Some(meta_with_ttl), b("7")),
        ),
    ];

    for (name, cmd, want) in cases {
        let sm = StateMachine::default();
        let mut a = sm.new_applier().await;
        a.cmd_ctx = CmdContext::from_millis(now_ms);

        a.upsert_kv_with_cascade(&UpsertKV::update("k", b"7"), cascade)
            .await?;
        a.apply_cmd(&cmd).await?;
        a.commit().await?;

        let got = sm.get_maybe_expired_kv("k").await?;
        assert_eq!(got, Some(want), "{name}");
    }

    Ok(())
}

/// A field that `CascadeOverride` sets replaces the stored one, and the other field is kept.
#[tokio::test]
async fn test_cascade_override_one_field() -> anyhow::Result<()> {
    let now_ms = 1_723_102_819_000;
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(now_ms);

    let both = CascadeOverride {
        cascade_id: Some(812),
        owner_cascade_id: Some(900),
    };
    a.upsert_kv_with_cascade(&UpsertKV::update("k", b"v"), both)
        .await?;

    let owner = CascadeOverride {
        owner_cascade_id: Some(901),
        ..Default::default()
    };
    let (_prev, got) = a
        .upsert_kv_with_cascade(&UpsertKV::update("k", b"v"), owner)
        .await?;
    let meta = KVMeta {
        expire_at: None,
        proposed_at_ms: Some(now_ms),
        cascade_id: Some(812),
        owner_cascade_id: Some(901),
    };
    // Seq 2 is the link of `k` under owner 900, written by the first write.
    let want = SeqV::new_with_meta(3, Some(meta), b("v"));
    assert_eq!(got, Some(want));

    let id = CascadeOverride {
        cascade_id: Some(813),
        ..Default::default()
    };
    let (_prev, got) = a
        .upsert_kv_with_cascade(&UpsertKV::update("k", b"v"), id)
        .await?;
    let meta = KVMeta {
        expire_at: None,
        proposed_at_ms: Some(now_ms),
        cascade_id: Some(813),
        owner_cascade_id: Some(901),
    };
    // Rebinding to owner 901 wrote the new link at seq 4; deleting the old
    // link takes no seq.
    let want = SeqV::new_with_meta(5, Some(meta), b("v"));
    assert_eq!(got, Some(want));

    a.commit().await?;
    Ok(())
}

// === EnableCascade and PutCascadeKey ===

const NOW_MS: u64 = 1_723_102_800_000;

/// Runs `ops` as one branch and returns their responses.
async fn run_ops<SM>(
    a: &mut Applier<SM>,
    ops: impl IntoIterator<Item = Operation>,
) -> anyhow::Result<Vec<op_response::Put>>
where
    SM: StateMachineApi<SysData> + 'static,
{
    let branch = kv_transaction::Branch::else_().then(ops);
    let txn = kv_transaction::Transaction {
        branches: vec![branch],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);
    let responses = reply.responses.iter();
    let responses = responses.map(|r| r.try_as_put().unwrap().clone());
    Ok(responses.collect())
}

fn cascade_meta(cascade_id: Option<u64>, owner_cascade_id: Option<u64>) -> KVMeta {
    KVMeta {
        expire_at: None,
        proposed_at_ms: Some(NOW_MS),
        cascade_id,
        owner_cascade_id,
    }
}

fn seq_v(seq: u64, meta: KVMeta, data: &str) -> Option<SeqV> {
    Some(SeqV::new_with_meta(seq, Some(meta), b(data)))
}

/// The owner keeps its value and expiration, and its new seq is its cascade id.
#[tokio::test]
async fn test_cascade_enable_cascade_assigns_new_seq() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let expire_at = NOW_MS + 100_000;
    let owner = UpsertKV::update("o", b"ov").with(MetaSpec::new_expire(expire_at));
    a.upsert_kv(&owner).await?;

    let resp = run_ops(&mut a, [Operation::enable_cascade("o")]).await?;

    let prev_meta = KVMeta {
        expire_at: Some(expire_at),
        ..cascade_meta(None, None)
    };
    let meta = KVMeta {
        cascade_id: Some(2),
        ..prev_meta.clone()
    };
    assert_eq!(resp, vec![op_response::Put {
        key: s("o"),
        prev_value: seq_v(1, prev_meta, "ov"),
        current: seq_v(2, meta.clone(), "ov"),
    }]);

    a.commit().await?;

    let got = sm.get_maybe_expired_kv("o").await?;
    assert_eq!(got, Some(SeqV::new_with_meta(2, Some(meta), b("ov"))));

    Ok(())
}

/// `EnableCascade` writes nothing when the owner is absent, does not match
/// `match_seq`, or already owns a cascade.
#[tokio::test]
async fn test_cascade_enable_cascade_no_write() -> anyhow::Result<()> {
    let cases = [
        ("absent", "x", None),
        ("match_seq mismatch", "o", Some(1)),
        ("already enabled", "o", None),
    ];

    for (name, key, match_seq) in cases {
        let sm = StateMachine::default();
        let mut a = sm.new_applier().await;
        a.cmd_ctx = CmdContext::from_millis(NOW_MS);

        a.upsert_kv(&UpsertKV::update("o", b"ov")).await?;
        run_ops(&mut a, [Operation::enable_cascade("o")]).await?;

        a.changes.clear();
        let seq_before = a.sm.with_sys_data(|s| s.curr_seq());

        let mut op = Operation::enable_cascade(key);
        if let Some(seq) = match_seq {
            op = op.match_seq(seq);
        }
        let resp = run_ops(&mut a, [op]).await?;

        assert_eq!(resp[0].prev_value, resp[0].current, "{name}");
        assert!(a.changes.is_empty(), "{name}");
        assert_eq!(a.sm.with_sys_data(|s| s.curr_seq()), seq_before, "{name}");

        a.commit().await?;
        let got = sm.get_maybe_expired_kv("o").await?;
        let want = SeqV::new_with_meta(2, Some(cascade_meta(Some(2), None)), b("ov"));
        assert_eq!(got, Some(want), "{name}");
    }

    Ok(())
}

/// `PutCascadeKey` writes the target and its link, and leaves the owner as it is.
#[tokio::test]
async fn test_cascade_put_cascade_key_binds_target() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    a.upsert_kv(&UpsertKV::update("o", b"ov")).await?;
    run_ops(&mut a, [Operation::enable_cascade("o")]).await?;

    let resp = run_ops(&mut a, [Operation::put_cascade_key("a/b", b("tv"), "o")]).await?;

    let target_meta = cascade_meta(None, Some(2));
    assert_eq!(resp, vec![op_response::Put {
        key: s("a/b"),
        prev_value: None,
        current: seq_v(3, target_meta.clone(), "tv"),
    }]);

    a.commit().await?;

    let owner = sm.get_maybe_expired_kv("o").await?;
    let owner_meta = cascade_meta(Some(2), None);
    assert_eq!(
        owner,
        Some(SeqV::new_with_meta(2, Some(owner_meta), b("ov")))
    );

    let target = sm.get_maybe_expired_kv("a/b").await?;
    assert_eq!(
        target,
        Some(SeqV::new_with_meta(3, Some(target_meta), b("tv")))
    );

    let link = sm.get_maybe_expired_kv("__fd_cascade/2/a/b").await?;
    let link_meta = cascade_meta(None, None);
    assert_eq!(link, Some(SeqV::new_with_meta(4, Some(link_meta), b(""))));

    Ok(())
}

/// Binding never changes the owner's seq, so one `owner.match_seq` holds for
/// every bind in a transaction.
#[tokio::test]
async fn test_cascade_put_cascade_key_same_owner_seq_twice() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    a.upsert_kv(&UpsertKV::update("o", b"ov")).await?;
    run_ops(&mut a, [Operation::enable_cascade("o")]).await?;

    let ops = [
        Operation::put_cascade_key("t1", b("v1"), "o").match_owner_seq(2),
        Operation::put_cascade_key("t2", b("v2"), "o").match_owner_seq(2),
    ];
    let resp = run_ops(&mut a, ops).await?;
    a.commit().await?;

    for (r, key) in resp.iter().zip(["t1", "t2"]) {
        let current = r.current.as_ref().unwrap();
        assert_eq!(
            current.meta.as_ref().unwrap().owner_cascade_id,
            Some(2),
            "{key}"
        );

        let link = sm.get_maybe_expired_kv(&cascade::link_key(2, key)).await?;
        assert!(link.is_some(), "{key}");
    }

    Ok(())
}

/// A client creates an owner and binds a key to it in one branch.
#[tokio::test]
async fn test_cascade_create_owner_and_bind_in_one_branch() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let ops = [
        Operation::put("o", b("ov")),
        Operation::enable_cascade("o"),
        Operation::put_cascade_key("t", b("tv"), "o"),
    ];
    run_ops(&mut a, ops).await?;
    a.commit().await?;

    let owner = sm.get_maybe_expired_kv("o").await?;
    let owner_meta = cascade_meta(Some(2), None);
    assert_eq!(
        owner,
        Some(SeqV::new_with_meta(2, Some(owner_meta), b("ov")))
    );

    let target = sm.get_maybe_expired_kv("t").await?;
    let target_meta = cascade_meta(None, Some(2));
    assert_eq!(
        target,
        Some(SeqV::new_with_meta(3, Some(target_meta), b("tv")))
    );

    let link = sm.get_maybe_expired_kv("__fd_cascade/2/t").await?;
    assert!(link.is_some());

    Ok(())
}

/// Binding a key to another owner moves its link.
#[tokio::test]
async fn test_cascade_rebind_moves_link() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let ops = [
        Operation::put("o1", b("v")),
        Operation::enable_cascade("o1"),
        Operation::put("o2", b("v")),
        Operation::enable_cascade("o2"),
        Operation::put_cascade_key("t", b("v1"), "o1"),
    ];
    run_ops(&mut a, ops).await?;
    run_ops(&mut a, [Operation::put_cascade_key("t", b("v2"), "o2")]).await?;
    a.commit().await?;

    let target = sm.get_maybe_expired_kv("t").await?.unwrap();
    assert_eq!(target.meta.unwrap().owner_cascade_id, Some(4));

    let old_link = sm.get_maybe_expired_kv("__fd_cascade/2/t").await?;
    assert_eq!(old_link, None);
    let new_link = sm.get_maybe_expired_kv("__fd_cascade/4/t").await?;
    assert!(new_link.is_some());

    Ok(())
}

/// `PutCascadeKey` writes nothing when the owner is absent or owns no
/// cascade, a seq does not match, or the keys are invalid.
#[tokio::test]
async fn test_cascade_put_cascade_key_no_write() -> anyhow::Result<()> {
    let put = |key: &str, owner: &str| Operation::put_cascade_key(key, b("tv"), owner);

    let cases = [
        ("owner absent", put("t", "x")),
        ("owner owns no cascade", put("t", "plain")),
        ("target match_seq mismatch", put("t", "o").match_seq(5)),
        ("owner match_seq mismatch", put("t", "o").match_owner_seq(1)),
        ("empty target key", put("", "o")),
        ("empty owner key", put("t", "")),
        ("target is owner", put("o", "o")),
    ];

    for (name, op) in cases {
        let sm = StateMachine::default();
        let mut a = sm.new_applier().await;
        a.cmd_ctx = CmdContext::from_millis(NOW_MS);

        a.upsert_kv(&UpsertKV::update("o", b"ov")).await?;
        a.upsert_kv(&UpsertKV::update("plain", b"pv")).await?;
        run_ops(&mut a, [Operation::enable_cascade("o")]).await?;

        a.changes.clear();
        let seq_before = a.sm.with_sys_data(|s| s.curr_seq());

        let resp = run_ops(&mut a, [op]).await?;

        assert_eq!(resp[0].prev_value, resp[0].current, "{name}");
        assert!(a.changes.is_empty(), "{name}");
        assert_eq!(a.sm.with_sys_data(|s| s.curr_seq()), seq_before, "{name}");
    }

    Ok(())
}

/// A plain write keeps the binding and its link; deleting the target removes
/// the link.
#[tokio::test]
async fn test_cascade_target_delete_removes_link() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let ops = [
        Operation::put("o", b("ov")),
        Operation::enable_cascade("o"),
        Operation::put_cascade_key("t", b("tv"), "o"),
    ];
    run_ops(&mut a, ops).await?;

    run_ops(&mut a, [Operation::put("t", b("tv2"))]).await?;
    let target = a.sm.get_maybe_expired_kv("t").await?.unwrap();
    assert_eq!(target.meta.unwrap().owner_cascade_id, Some(2));
    let link = a.sm.get_maybe_expired_kv("__fd_cascade/2/t").await?;
    assert!(link.is_some());

    let delete = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete("t")])],
    };
    a.apply_kv_transaction(&delete).await?;
    a.commit().await?;

    assert_eq!(sm.get_maybe_expired_kv("t").await?, None);
    assert_eq!(sm.get_maybe_expired_kv("__fd_cascade/2/t").await?, None);

    Ok(())
}

/// The expiration cleanup that removes a bound target removes its link too.
#[tokio::test]
async fn test_cascade_target_expire_removes_link() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let bind = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([
            Operation::put("o", b("ov")),
            Operation::enable_cascade("o"),
            Operation::put_cascade_key("t", b("tv"), "o").ttl_ms(1_000),
        ])],
    };
    a.apply(&normal_entry(1, NOW_MS, Cmd::KvTransaction(bind)))
        .await?;
    let link = a.sm.get_maybe_expired_kv("__fd_cascade/2/t").await?;
    assert!(link.is_some());

    let later = Cmd::UpsertKV(UpsertKV::update("other", b"v"));
    a.apply(&normal_entry(2, NOW_MS + 2_000, later)).await?;
    a.commit().await?;

    assert_eq!(sm.get_maybe_expired_kv("t").await?, None);
    assert_eq!(sm.get_maybe_expired_kv("__fd_cascade/2/t").await?, None);
    assert!(sm.get_maybe_expired_kv("o").await?.is_some());

    Ok(())
}

// === Cleanup of an ended cascade ===

/// Runs `ops` as one branch, whatever their responses.
async fn apply_ops<SM>(
    a: &mut Applier<SM>,
    ops: impl IntoIterator<Item = Operation>,
) -> anyhow::Result<()>
where
    SM: StateMachineApi<SysData> + 'static,
{
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then(ops)],
    };
    a.apply_kv_transaction(&txn).await?;
    Ok(())
}

/// Writes `owner`, enables its cascade and binds `targets` to it.
fn bind_ops(owner: &str, targets: &[&str]) -> Vec<Operation> {
    let mut ops = vec![
        Operation::put(owner, b("ov")),
        Operation::enable_cascade(owner),
    ];
    for t in targets {
        ops.push(Operation::put_cascade_key(*t, b("tv"), owner));
    }
    ops
}

/// The cascade id that `key` owns.
async fn owned_id<SM>(a: &Applier<SM>, key: &str) -> anyhow::Result<u64>
where SM: StateMachineApi<SysData> + 'static {
    let seq_v = a.sm.get_maybe_expired_kv(key).await?.unwrap();
    Ok(seq_v.meta.unwrap().cascade_id.unwrap())
}

/// All keys in the state machine, links included.
async fn all_keys<SM>(a: &Applier<SM>) -> anyhow::Result<Vec<String>>
where SM: StateMachineApi<SysData> + 'static {
    let strm = a.sm.list_kv("").await?;
    let items: Vec<(String, SeqV)> = strm.try_collect().await?;
    Ok(items.into_iter().map(|(k, _)| k).collect())
}

/// Deleting the owner deletes its targets and their links, and emits one
/// change for each.
#[tokio::test]
async fn test_cascade_owner_delete_removes_targets() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let mut ops = bind_ops("o", &["t1", "a/t2"]);
    ops.push(Operation::put("x", b("xv")));
    apply_ops(&mut a, ops).await?;
    let id = owned_id(&a, "o").await?;

    a.changes.clear();
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete("o")])],
    };
    a.apply_kv_transaction(&txn).await?;

    let deleted: Vec<String> = a
        .changes
        .iter()
        .map(|(k, prev, result)| {
            assert!(prev.is_some() && result.is_none(), "{k}");
            k.clone()
        })
        .collect();
    assert_eq!(deleted, vec![
        s("o"),
        s("a/t2"),
        cascade::link_key(id, "a/t2"),
        s("t1"),
        cascade::link_key(id, "t1"),
    ]);

    assert_eq!(all_keys(&a).await?, vec![s("x")]);
    a.commit().await?;
    assert_eq!(sm.get_maybe_expired_kv("t1").await?, None);

    Ok(())
}

/// Measures cleanup of a committed cascade, with and without a stale link
/// to a rebound target. One log entry must remove the owner and every old
/// link, without changing any committed record until the apply commits.
#[tokio::test]
#[ignore = "timed scale test; run explicitly"]
async fn test_cascade_scale() -> anyhow::Result<()> {
    for count in [0, 1, 100, 10_000] {
        let keys: Vec<_> = (0..count).map(|i| format!("target/{i:05}")).collect();
        let targets: Vec<_> = keys.iter().map(String::as_str).collect();
        run_cascade_scale_case(&targets, None).await?;
        if let Some(&target) = targets.last() {
            run_cascade_scale_case(&targets, Some(target)).await?;
        }
    }
    Ok(())
}

async fn run_cascade_scale_case(targets: &[&str], rebound: Option<&str>) -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    let mut ops = bind_ops("owner", targets);
    if let Some(target) = rebound {
        ops.extend(bind_ops("keeper", &[]));
        ops.push(Operation::put_cascade_key(target, b("rebound"), "keeper"));
    }
    let setup = normal_entry(
        1,
        NOW_MS,
        Cmd::KvTransaction(kv_transaction::Transaction {
            branches: vec![kv_transaction::Branch::else_().then(ops)],
        }),
    );
    a.apply(&setup).await?;

    let ended_id = owned_id(&a, "owner").await?;
    let mut surviving_keys = Vec::new();
    if let Some(target) = rebound {
        let keeper_id = owned_id(&a, "keeper").await?;
        let target_record = a.sm.get_maybe_expired_kv(target).await?.unwrap();
        assert_eq!(
            target_record.meta.unwrap().owner_cascade_id,
            Some(keeper_id)
        );

        // Rebinding normally moves the link. Restore the old one so the
        // timed cleanup must read the target and skip deleting it.
        let stale = cascade::link_key(ended_id, target);
        a.upsert_kv(&UpsertKV::update(&stale, b"")).await?;
        surviving_keys.extend([cascade::link_key(keeper_id, target), s("keeper"), s(target)]);
    }
    a.commit().await?;

    let before: Vec<_> = sm.list_kv("", None).await?.try_collect().await?;
    let prefix = cascade::cascade_prefix(ended_id);
    assert_eq!(
        before
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .count(),
        targets.len()
    );
    let survivors: Vec<_> = before
        .iter()
        .filter(|(key, _)| surviving_keys.contains(key))
        .cloned()
        .collect();
    assert_eq!(survivors.len(), surviving_keys.len());

    let delete = normal_entry(2, NOW_MS, Cmd::UpsertKV(UpsertKV::delete("owner")));
    let mut a = sm.new_applier().await;
    let start = Instant::now();
    a.apply(&delete).await?;
    let apply_time = start.elapsed();

    assert_eq!(*sm.sys_data().last_applied(), Some(setup.log_id));
    let uncommitted: Vec<_> = sm.list_kv("", None).await?.try_collect().await?;
    assert_eq!(uncommitted, before);

    let start = Instant::now();
    a.commit().await?;
    let commit_time = start.elapsed();

    assert_eq!(*sm.sys_data().last_applied(), Some(delete.log_id));
    let after: Vec<_> = sm.list_kv("", None).await?.try_collect().await?;
    assert_eq!(
        after,
        survivors,
        "{} targets, rebound={rebound:?}",
        targets.len()
    );
    println!(
        "targets={} rebound={} apply_us={} commit_us={}",
        targets.len(),
        rebound.is_some(),
        apply_time.as_micros(),
        commit_time.as_micros()
    );
    Ok(())
}

/// `DeleteByPrefix` ends the cascade of a key under its prefix. Its count
/// covers the keys under the prefix when it starts, including a target that
/// the cascade deletes first, and no target outside the prefix.
#[tokio::test]
async fn test_cascade_owner_delete_by_prefix() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    apply_ops(&mut a, bind_ops("p/o", &["q/t1", "p/t2"])).await?;
    apply_ops(&mut a, [Operation::put("p/x", b("xv"))]).await?;

    a.changes.clear();
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([Operation::delete_by_prefix("p/")])],
    };
    let r = a.apply_kv_transaction(&txn).await?;
    let reply = extract_reply(&r);
    let resp = reply.responses[0].try_as_delete_by_prefix().unwrap();
    assert_eq!(resp.count, 3);

    let p_t2_changes = a.changes.iter().filter(|(k, _, _)| k == "p/t2").count();
    assert_eq!(p_t2_changes, 1);

    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    Ok(())
}

/// The expiration cleanup that removes the owner ends its cascade, at the
/// first log applied after the expiry. It deletes every target with its
/// link: a target the client named, one that `PutSequential` generated, one
/// that expires later, and the target of a target that owns a cascade too.
/// A target that expires in the same cleanup, before or after the owner, is
/// deleted once. Each deleted key emits one change; a key bound to another
/// owner and the counter of `PutSequential` stay.
#[tokio::test]
async fn test_cascade_owner_expire_removes_targets() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    let bind = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then([
            Operation::put("o", b("ov")).ttl_ms(1_000),
            Operation::enable_cascade("o"),
            Operation::put_cascade_key("t1", b("tv"), "o"),
            Operation::put_cascade_key("a/t2", b("tv"), "o").ttl_ms(60_000),
            Operation::put_cascade_key("t3", b("tv"), "o").ttl_ms(500),
            Operation::put_cascade_key("t4", b("tv"), "o").ttl_ms(1_500),
            Operation::put_sequential("q/", "q_seq", b("g")).with_owner("o"),
            Operation::enable_cascade("t1"),
            Operation::put_cascade_key("t5", b("tv"), "t1"),
            Operation::put("p", b("pv")),
            Operation::enable_cascade("p"),
            Operation::put_cascade_key("u", b("uv"), "p"),
        ])],
    };
    a.apply(&normal_entry(1, NOW_MS, Cmd::KvTransaction(bind)))
        .await?;
    let id = owned_id(&a, "o").await?;
    let t1_id = owned_id(&a, "t1").await?;
    let p_id = owned_id(&a, "p").await?;

    let mut want = vec![s("o"), s("t5"), cascade::link_key(t1_id, "t5")];
    for t in [s("t1"), s("a/t2"), s("t3"), s("t4"), q_key(0)] {
        want.push(cascade::link_key(id, &t));
        want.push(t);
    }
    want.sort();
    for key in &want {
        assert!(a.sm.get_maybe_expired_kv(key).await?.is_some(), "{key}");
    }
    a.commit().await?;

    let seen = Arc::new(Mutex::new(Vec::new()));
    sm.set_on_change_applied(Box::new({
        let seen = seen.clone();
        move |change| seen.lock().unwrap().push(change)
    }));

    let mut a = sm.new_applier().await;
    let later = Cmd::UpsertKV(UpsertKV::update("other", b"v"));
    a.apply(&normal_entry(2, NOW_MS + 2_000, later)).await?;

    assert_eq!(all_keys(&a).await?, vec![
        cascade::link_key(p_id, "u"),
        s("other"),
        s("p"),
        s("q_seq"),
        s("u"),
    ]);
    a.commit().await?;

    let seen = seen.lock().unwrap().clone();
    let mut deleted: Vec<String> = seen
        .iter()
        .filter(|(_k, _prev, result)| result.is_none())
        .map(|(k, prev, _result)| {
            assert!(prev.is_some(), "{k}");
            k.clone()
        })
        .collect();
    deleted.sort();
    assert_eq!(deleted, want);
    // The only other change is the write of `other`.
    assert_eq!(seen.len(), want.len() + 1);

    Ok(())
}

/// Ending a cascade summarizes its target and upsert reads, so the apply log
/// line does not grow with the number of targets.
#[tokio::test]
async fn test_cascade_cleanup_summarizes_reads() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let targets: Vec<String> = (0..1_000).map(|i| format!("t{i:04}")).collect();
    let targets: Vec<&str> = targets.iter().map(String::as_str).collect();
    apply_ops(&mut a, bind_ops("o", &targets)).await?;
    let id = owned_id(&a, "o").await?;

    a.cmd_ctx = CmdContext::from_millis(NOW_MS);
    apply_ops(&mut a, [Operation::delete("o")]).await?;
    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    let timing = without_millis(&a.cmd_ctx.io_timing().to_string());
    assert_eq!(
        timing,
        format!(
            "list(__fd_cascade/{id}/*:_ms), get(1000 targets of cascade {id}:_ms), \
             upsert_read(count=2001:_ms)"
        )
    );

    Ok(())
}

/// `timing` with every `:<n>ms` replaced by `:_ms`.
fn without_millis(timing: &str) -> String {
    let mut out = String::new();
    let mut rest = timing;
    while let Some(i) = rest.find(':') {
        out.push_str(&rest[..=i]);
        rest = &rest[i + 1..];
        let digits = rest.chars().take_while(char::is_ascii_digit).count();
        if digits > 0 && rest[digits..].starts_with("ms") {
            out.push('_');
            rest = &rest[digits..];
        }
    }
    out.push_str(rest);
    out
}

/// Writing the owner with an expiration in the past deletes it, and ends its
/// cascade.
#[tokio::test]
async fn test_cascade_owner_write_expired_removes_targets() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    apply_ops(&mut a, bind_ops("o", &["t"])).await?;

    let expired = UpsertKV::update("o", b"ov2").with(MetaSpec::new_expire(NOW_MS - 1_000));
    let (_prev, result) = a.upsert_kv(&expired).await?;
    assert_eq!(result, None);

    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    Ok(())
}

/// An owner rewritten with a new value and expiration keeps its cascade, and
/// deleting it later still cleans up.
#[tokio::test]
async fn test_cascade_owner_renewed_then_deleted() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    apply_ops(&mut a, bind_ops("o", &["t"])).await?;
    let id = owned_id(&a, "o").await?;

    let renew = Operation::put("o", b("ov2")).ttl_ms(100_000);
    apply_ops(&mut a, [renew]).await?;
    assert_eq!(owned_id(&a, "o").await?, id);
    assert_eq!(all_keys(&a).await?.len(), 3);

    apply_ops(&mut a, [Operation::delete("o")]).await?;
    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    Ok(())
}

/// A target rebound to another owner is not deleted by its old owner, even
/// through a stale link; the stale link and an invalid one are deleted.
#[tokio::test]
async fn test_cascade_rebound_target_kept() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let mut ops = bind_ops("o1", &["t"]);
    ops.extend(bind_ops("o2", &[]));
    ops.push(Operation::put_cascade_key("t", b("tv2"), "o2"));
    apply_ops(&mut a, ops).await?;
    let id1 = owned_id(&a, "o1").await?;
    let id2 = owned_id(&a, "o2").await?;

    // Only a write that skips `CheckCascade` stores these.
    let stale = cascade::link_key(id1, "t");
    let invalid = format!("__fd_cascade/{id1}/");
    a.upsert_kv(&UpsertKV::update(&stale, b"")).await?;
    a.upsert_kv(&UpsertKV::update(&invalid, b"")).await?;

    apply_ops(&mut a, [Operation::delete("o1")]).await?;

    assert_eq!(all_keys(&a).await?, vec![
        cascade::link_key(id2, "t"),
        s("o2"),
        s("t"),
    ]);
    let t = a.sm.get_maybe_expired_kv("t").await?.unwrap();
    assert_eq!(t.data, b("tv2"));

    Ok(())
}

/// A deleted target that owns a cascade ends it too; a cycle of cascades ends.
#[tokio::test]
async fn test_cascade_chain_and_cycle() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    // Chain: o -> t1 -> t2.
    let mut ops = bind_ops("o", &["t1"]);
    ops.push(Operation::enable_cascade("t1"));
    ops.push(Operation::put_cascade_key("t2", b("tv"), "t1"));
    apply_ops(&mut a, ops).await?;
    assert_eq!(all_keys(&a).await?.len(), 5);

    apply_ops(&mut a, [Operation::delete("o")]).await?;
    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    // Cycle: c1 -> c2 -> c1.
    let mut ops = bind_ops("c1", &["c2"]);
    ops.push(Operation::enable_cascade("c2"));
    ops.push(Operation::put_cascade_key("c1", b("cv"), "c2"));
    apply_ops(&mut a, ops).await?;
    let c1 = a.sm.get_maybe_expired_kv("c1").await?.unwrap();
    let c1_meta = c1.meta.unwrap();
    assert!(c1_meta.cascade_id.is_some());
    assert_eq!(c1_meta.owner_cascade_id, Some(owned_id(&a, "c2").await?));

    apply_ops(&mut a, [Operation::delete("c1")]).await?;
    assert_eq!(all_keys(&a).await?, Vec::<String>::new());

    Ok(())
}

// === PutSequential with an owner ===

/// The key that the `n`-th `PutSequential` under `q/` generates.
fn q_key(n: u64) -> String {
    format!("q/{}", operation::PutSequential::format_seq_number(n))
}

/// The generated key is bound to the owner, with its link, and the owner is
/// unchanged.
#[tokio::test]
async fn test_cascade_put_sequential_binds_generated_key() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    apply_ops(&mut a, bind_ops("o", &[])).await?;
    let owner_before = a.sm.get_maybe_expired_kv("o").await?;
    let id = owned_id(&a, "o").await?;

    let op = Operation::put_sequential("q/", "q_seq", b("v"))
        .with_owner("o")
        .match_owner_seq(id);
    let resp = run_ops(&mut a, [op]).await?;

    let meta = cascade_meta(None, Some(id));
    assert_eq!(resp, vec![op_response::Put {
        key: q_key(0),
        prev_value: None,
        current: seq_v(4, meta.clone(), "v"),
    }]);

    assert_eq!(a.sm.get_maybe_expired_kv("o").await?, owner_before);
    let link_key = cascade::link_key(id, &q_key(0));
    let link = a.sm.get_maybe_expired_kv(&link_key).await?;
    assert_eq!(link, seq_v(5, cascade_meta(None, None), ""));

    apply_ops(&mut a, [Operation::delete("o")]).await?;
    assert_eq!(all_keys(&a).await?, vec![s("q_seq")]);

    Ok(())
}

/// A missing owner, an owner without a cascade id, a seq mismatch or an
/// empty owner key writes nothing, and the counter stays.
#[tokio::test]
async fn test_cascade_put_sequential_owner_no_write() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let mut ops = bind_ops("o", &[]);
    ops.push(Operation::put("plain", b("pv")));
    ops.push(Operation::put_sequential("q/", "q_seq", b("v")));
    apply_ops(&mut a, ops).await?;
    let id = owned_id(&a, "o").await?;
    let before = all_keys(&a).await?;
    let counter = a.sm.get_maybe_expired_kv("q_seq").await?;

    let put = |owner: &str| Operation::put_sequential("q/", "q_seq", b("v")).with_owner(owner);
    let cases = [
        ("missing owner", put("absent")),
        ("no cascade id", put("plain")),
        ("seq mismatch", put("o").match_owner_seq(id + 1)),
        ("empty owner key", put("")),
    ];
    for (name, op) in cases {
        a.changes.clear();
        let resp = run_ops(&mut a, [op]).await?;
        assert_eq!(
            resp,
            vec![op_response::Put {
                key: s(""),
                prev_value: None,
                current: None,
            }],
            "{name}"
        );
        assert!(a.changes.is_empty(), "{name}");
        assert_eq!(all_keys(&a).await?, before, "{name}");
        assert_eq!(a.sm.get_maybe_expired_kv("q_seq").await?, counter, "{name}");
    }

    Ok(())
}

/// The owner can be the counter itself: its seq is checked before the
/// counter increases, and the counter keeps its cascade id.
#[tokio::test]
async fn test_cascade_put_sequential_owner_is_sequence_key() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(NOW_MS);

    let ops = [
        Operation::put_sequential("q/", "q_seq", b("v0")),
        Operation::enable_cascade("q_seq"),
    ];
    apply_ops(&mut a, ops).await?;
    let id = owned_id(&a, "q_seq").await?;
    let counter_seq = a.sm.get_maybe_expired_kv("q_seq").await?.unwrap().seq;

    let op = Operation::put_sequential("q/", "q_seq", b("v1"))
        .with_owner("q_seq")
        .match_owner_seq(counter_seq);
    let resp = run_ops(&mut a, [op]).await?;
    assert_eq!(resp[0].key, q_key(1));
    let current = resp[0].current.as_ref().unwrap();
    assert_eq!(current.meta.as_ref().unwrap().owner_cascade_id, Some(id));

    let counter = a.sm.get_maybe_expired_kv("q_seq").await?.unwrap();
    assert_eq!(counter.data, b("2"));
    assert_eq!(counter.meta.unwrap().cascade_id, Some(id));

    // The counter's seq moved, so the old seq no longer matches.
    let op = Operation::put_sequential("q/", "q_seq", b("v2"))
        .with_owner("q_seq")
        .match_owner_seq(counter_seq);
    let resp = run_ops(&mut a, [op]).await?;
    assert_eq!(resp[0].key, "");
    let counter_after = a.sm.get_maybe_expired_kv("q_seq").await?.unwrap();
    assert_eq!(counter_after.data, b("2"));

    Ok(())
}

// === Helper functions ===

fn extract_branch(r: &AppliedState) -> Option<u32> {
    match r {
        AppliedState::KvTransactionReply(reply) => reply.executed_branch,
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }
}

fn extract_reply(r: &AppliedState) -> &kv_transaction::Reply {
    match r {
        AppliedState::KvTransactionReply(reply) => reply,
        other => panic!("expected KvTransactionReply, got {:?}", other),
    }
}

mod proptests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::Mutex;

    use databend_meta_types::Cmd;
    use databend_meta_types::MetaSpec;
    use databend_meta_types::SeqV;
    use databend_meta_types::UpsertKV;
    use databend_meta_types::With;
    use databend_meta_types::kv_transaction;
    use databend_meta_types::kv_transaction::CompareOperator;
    use futures_util::TryStreamExt;
    use map_api::mvcc::ViewRange;
    use proptest::prelude::*;
    use state_machine_api::ExpireKey;
    use state_machine_api::UserKey;

    use super::extract_branch;
    use super::extract_reply;
    use super::normal_entry;
    use crate::state_machine::StateMachine;

    #[derive(Debug, Clone)]
    enum Step {
        Put {
            key: String,
            val: Vec<u8>,
            ttl_ms: Option<u64>,
        },
        Delete {
            key: String,
        },
        DeleteByPrefix {
            prefix: String,
        },
        FetchInc {
            key: String,
            delta: i64,
            floor: u64,
        },
        AdvanceTime {
            dt_ms: u64,
        },
    }

    fn key_strategy() -> impl Strategy<Value = String> {
        prop_oneof![
            Just("a/1".to_string()),
            Just("a/2".to_string()),
            Just("a\u{D7FF}x".to_string()),
            Just("a\u{E000}x".to_string()),
            Just("b/1".to_string()),
            Just("cnt".to_string()),
        ]
    }

    fn prefix_strategy() -> impl Strategy<Value = String> {
        prop_oneof![
            Just("a/".to_string()),
            Just("a\u{D7FF}".to_string()),
            Just("b/".to_string()),
            Just("missing/".to_string()),
        ]
    }

    fn step_strategy() -> impl Strategy<Value = Step> {
        prop_oneof![
            (
                key_strategy(),
                prop::collection::vec(any::<u8>(), 0..8),
                prop::option::of(0u64..5000)
            )
                .prop_map(|(key, val, ttl_ms)| Step::Put { key, val, ttl_ms }),
            key_strategy().prop_map(|key| Step::Delete { key }),
            prefix_strategy().prop_map(|prefix| Step::DeleteByPrefix { prefix }),
            (Just("cnt".to_string()), -100i64..=100, prop_oneof![
                Just(0u64),
                Just(50u64),
                Just(u64::MAX - 5)
            ])
                .prop_map(|(key, delta, floor)| Step::FetchInc { key, delta, floor }),
            (0u64..4000).prop_map(|dt_ms| Step::AdvanceTime { dt_ms }),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        /// Apply random KV commands, with TTL expiry, and check the state machine against a
        /// model after each entry:
        /// - the live keys, their values and their expire times match the model;
        /// - the expire index holds exactly one entry per live key that expires;
        /// - the entry emits one change per key that it removes as expired, and one per key
        ///   that its command changes;
        /// - `DeleteByPrefix` deletes, and reports, only the keys with the prefix;
        /// - `KeysWithPrefix` of `"a\u{D7FF}"`, which ends with the char below the UTF-16
        ///   surrogates, counts exactly the keys with that prefix;
        /// - `FetchIncreaseU64` applies the floor before the delta, and saturates at
        ///   `u64::MAX`.
        #[test]
        fn prop_applier_kv_expire_prefix_invariants(steps in prop::collection::vec(step_strategy(), 1..20)) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let res: Result<(), TestCaseError> = rt.block_on(async {
                let sm = StateMachine::default();
                let changes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
                {
                    let changes = changes.clone();
                    sm.set_on_change_applied(Box::new(move |(k, _prev, _res)| {
                        changes.lock().unwrap().push(k);
                    }));
                }

                // Reference model: key -> (value, expire_at_ms_opt)
                let mut model: BTreeMap<String, (Vec<u8>, Option<u64>)> = BTreeMap::new();
                let mut now_ms: u64 = 1_700_000_000_000;
                let mut log_idx: u64 = 1;

                for step in steps {
                    if let Step::AdvanceTime { dt_ms } = step {
                        now_ms = now_ms.saturating_add(dt_ms);
                        continue;
                    }

                    // Before it applies an entry at `now_ms`, the applier removes every key that
                    // expired before `now_ms`, each with one change.
                    let mut want_changes: Vec<String> = model
                        .iter()
                        .filter(|(_, (_, exp))| exp.is_some_and(|e| e < now_ms))
                        .map(|(k, _)| k.clone())
                        .collect();
                    model.retain(|_, (_, exp)| exp.is_none_or(|e| e >= now_ms));

                    changes.lock().unwrap().clear();

                    let cmd = match &step {
                        Step::Put { key, val, ttl_ms } => {
                            let mut u = UpsertKV::update(key, val);
                            if let Some(ttl) = ttl_ms {
                                u = u.with(MetaSpec::new_ttl(std::time::Duration::from_millis(*ttl)));
                            }
                            Cmd::UpsertKV(u)
                        }
                        Step::Delete { key } => Cmd::UpsertKV(UpsertKV::delete(key)),
                        Step::DeleteByPrefix { prefix } => {
                            Cmd::KvTransaction(kv_transaction::Transaction {
                                branches: vec![kv_transaction::Branch {
                                    predicate: kv_transaction::Predicate::always_true(),
                                    operations: vec![kv_transaction::Operation::delete_by_prefix(prefix)],
                                }],
                            })
                        }
                        Step::FetchInc { key, delta, floor } => {
                            Cmd::KvTransaction(kv_transaction::Transaction {
                                branches: vec![kv_transaction::Branch {
                                    predicate: kv_transaction::Predicate::always_true(),
                                    operations: vec![kv_transaction::Operation::FetchIncreaseU64(
                                        kv_transaction::operation::FetchIncreaseU64 {
                                            target: kv_transaction::operation::KeyLookup::just(key),
                                            delta: *delta,
                                            floor: *floor,
                                        },
                                    )],
                                }],
                            })
                        }
                        Step::AdvanceTime { .. } => unreachable!(),
                    };

                    let mut a = sm.new_applier().await;
                    let applied = a.apply(&normal_entry(log_idx, now_ms, cmd)).await.unwrap();
                    a.commit().await.unwrap();
                    log_idx += 1;

                    match step {
                        Step::Put { key, val, ttl_ms } => {
                            let exp = ttl_ms.map(|t| now_ms.saturating_add(t));
                            model.insert(key.clone(), (val, exp));
                            want_changes.push(key);
                        }
                        Step::Delete { key } => {
                            if model.remove(&key).is_some() {
                                want_changes.push(key);
                            }
                        }
                        Step::DeleteByPrefix { prefix } => {
                            let to_del: Vec<String> = model
                                .keys()
                                .filter(|k| k.starts_with(&prefix))
                                .cloned()
                                .collect();
                            for k in &to_del {
                                model.remove(k);
                            }
                            let deleted = extract_reply(&applied).responses[0]
                                .try_as_delete_by_prefix()
                                .unwrap();
                            prop_assert_eq!(deleted.count as usize, to_del.len());
                            want_changes.extend(to_del);
                        }
                        Step::FetchInc { key, delta, floor } => {
                            let before: u64 = model
                                .get(&key)
                                .and_then(|(v, _)| serde_json::from_slice::<u64>(v).ok())
                                .unwrap_or(0);
                            let after = before.max(floor).saturating_add_signed(delta);
                            model.insert(key.clone(), (serde_json::to_vec(&after).unwrap(), None));
                            want_changes.push(key);
                        }
                        Step::AdvanceTime { .. } => unreachable!(),
                    }

                    let mut got_changes = changes.lock().unwrap().clone();
                    got_changes.sort();
                    want_changes.sort();
                    prop_assert_eq!(got_changes, want_changes);

                    // Verify live user_map matches model exactly.
                    let rv = sm.to_read_view();
                    let live_user: BTreeMap<String, (Vec<u8>, Option<u64>)> = rv
                        .range(UserKey::new("")..)
                        .await
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                        .into_iter()
                        .filter_map(|(k, smv)| {
                            let sv: Option<SeqV> = smv.into();
                            sv.map(|v| {
                                let exp = v.meta.as_ref().and_then(|m| m.get_expire_at_ms());
                                (k.key, (v.data, exp))
                            })
                        })
                        .collect();
                    prop_assert_eq!(&live_user, &model);

                    // Verify expire_map has exact 1-to-1 correspondence with expiring live keys.
                    let live_exp: Vec<(ExpireKey, String)> = rv
                        .range(..)
                        .await
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                        .into_iter()
                        .filter_map(|(ek, smv)| smv.into_data().map(|k| (ek, k)))
                        .collect();
                    let expected_exp_count = model.values().filter(|(_, e)| e.is_some()).count();
                    prop_assert_eq!(live_exp.len(), expected_exp_count);
                    for (ek, k) in &live_exp {
                        let (_, exp) = model.get(k).expect("expire index key must exist in user_map");
                        prop_assert_eq!(*exp, Some(ek.time_ms));
                    }

                    // Verify that KeysWithPrefix counts the keys under the prefix exactly.
                    let mut a = sm.new_applier().await;
                    let check = kv_transaction::Transaction {
                        branches: vec![kv_transaction::Branch {
                            predicate: kv_transaction::Predicate::leaf(
                                "a\u{D7FF}",
                                CompareOperator::Eq,
                                kv_transaction::Operand::KeysWithPrefix(
                                    model.keys().filter(|k| k.starts_with("a\u{D7FF}")).count() as u64,
                                ),
                            ),
                            operations: vec![],
                        }],
                    };
                    let r = a.apply_kv_transaction(&check).await.unwrap();
                    prop_assert_eq!(extract_branch(&r), Some(0));
                }
                Ok(())
            });
            res?;
        }
    }
}
