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

//! Cascades across snapshots, log replay, the expire index and watch events.

use std::io;
use std::sync::Arc;
use std::sync::Mutex;

use databend_meta_leveled_store::db_builder::DBBuilder;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::UpsertKV;
use databend_meta_types::cascade;
use databend_meta_types::kv_transaction;
use databend_meta_types::kv_transaction::Operation;
use databend_meta_types::raft_types::Entry;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::new_log_id;
use futures_util::TryStreamExt;
use map_api::mvcc::ViewRange;
use pretty_assertions::assert_eq;
use seq_marked::SeqMarked;
use state_machine_api::ExpireKey;
use state_machine_api::MetaValue;
use state_machine_api::UserKey;

use crate::applier::applier_data::Change;
use crate::state_machine::StateMachine;

const T: u64 = 1_723_102_800_000;

/// One log entry at `T + time_ms` that runs `ops` as one branch.
fn txn_entry(index: u64, time_ms: u64, ops: impl IntoIterator<Item = Operation>) -> Entry {
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then(ops)],
    };
    entry(index, time_ms, Cmd::KvTransaction(txn))
}

fn entry(index: u64, time_ms: u64, cmd: Cmd) -> Entry {
    Entry {
        log_id: new_log_id(1, 0, index),
        payload: EntryPayload::Normal(LogEntry::new_with_time(cmd, Some(T + time_ms))),
    }
}

/// Owners with expiring targets, a generated key, a deleted owner and an
/// expired owner, so that every kind of link write and cleanup happens.
fn logs() -> Vec<Entry> {
    vec![
        txn_entry(1, 0, [
            Operation::put("o", b("ov")).ttl_ms(10_000),
            Operation::enable_cascade("o"),
            Operation::put_cascade_key("t1", b("v1"), "o").ttl_ms(30_000),
            Operation::put_cascade_key("t2", b("v2"), "o"),
        ]),
        txn_entry(2, 1_000, [
            Operation::put("o2", b("ov2")),
            Operation::enable_cascade("o2"),
            Operation::put_sequential("q/", "q_seq", b("g")).with_owner("o2"),
            Operation::put_cascade_key("t3", b("v3"), "o2").ttl_ms(5_000),
        ]),
        txn_entry(3, 2_000, [Operation::put_cascade_key("t2", b("v2b"), "o2")]),
        entry(4, 3_000, Cmd::UpsertKV(UpsertKV::update("x", b"xv"))),
        txn_entry(5, 4_000, [Operation::delete("o2")]),
        // `o` expired at 10_000: this log cleans it and `t1`.
        entry(6, 20_000, Cmd::UpsertKV(UpsertKV::update("y", b"yv"))),
        txn_entry(7, 21_000, [
            Operation::enable_cascade("x"),
            Operation::put_cascade_key("t4", b("v4"), "x").ttl_ms(1_000),
        ]),
        // `t4` expired at 22_000.
        entry(8, 40_000, Cmd::UpsertKV(UpsertKV::update("z", b"zv"))),
    ]
}

async fn apply(sm: &StateMachine, entries: &[Entry]) -> anyhow::Result<()> {
    let mut a = sm.new_applier().await;
    for e in entries {
        a.apply(e).await?;
    }
    a.commit().await?;
    Ok(())
}

/// A state machine that installed a snapshot of the state after `entries`.
async fn restored(entries: &[Entry]) -> anyhow::Result<(StateMachine, tempfile::TempDir)> {
    let src = StateMachine::default();
    apply(&src, entries).await?;

    let temp_dir = tempfile::tempdir()?;
    let db = DBBuilder::new(
        temp_dir.path().to_str().unwrap(),
        "temp-db",
        rotbl::v001::Config::default(),
    )?
    .build_from_leveled_map(&mut src.into_leveled_map(), |_sys_data| {
        "1-0-1-1.snap".to_string()
    })
    .await?;

    let sm = StateMachine::default().install_snapshot(db);
    Ok((sm, temp_dir))
}

/// The live records, the live expire-index entries and the last seq: what a
/// snapshot keeps. Tombstones are dropped, since a snapshot drops them.
#[derive(Debug, PartialEq)]
struct Dump {
    kvs: Vec<(UserKey, SeqMarked<MetaValue>)>,
    expire: Vec<(ExpireKey, SeqMarked<String>)>,
    curr_seq: u64,
}

async fn dump(sm: &StateMachine) -> anyhow::Result<Dump> {
    let view = sm.to_read_view();

    let kvs: Vec<(UserKey, SeqMarked<MetaValue>)> = view
        .range(UserKey::default()..)
        .await?
        .try_collect()
        .await?;
    let kvs = kvs.into_iter().filter(|(_, v)| v.is_normal()).collect();

    let expire: Vec<(ExpireKey, SeqMarked<String>)> = view.range(..).await?.try_collect().await?;
    let expire = expire.into_iter().filter(|(_, v)| v.is_normal()).collect();

    let curr_seq = sm.sys_data().curr_seq();
    Ok(Dump {
        kvs,
        expire,
        curr_seq,
    })
}

fn keys(d: &Dump) -> Vec<String> {
    d.kvs.iter().map(|(k, _)| k.as_str().to_string()).collect()
}

/// Replaying the logs from a snapshot taken after any of them yields the
/// same records, metadata, links, expire index and seq as replaying all of
/// them from the start.
#[tokio::test]
async fn test_cascade_replay_from_snapshot_equals_from_start() -> anyhow::Result<()> {
    let logs = logs();

    let full = StateMachine::default();
    apply(&full, &logs).await?;
    let want = dump(&full).await?;

    // Every cascade ended, and every deleted key left the expire index.
    assert_eq!(keys(&want), vec![s("q_seq"), s("x"), s("y"), s("z")]);
    assert_eq!(want.expire, vec![]);

    for split in 0..=logs.len() {
        let (sm, _dir) = restored(&logs[..split]).await?;
        apply(&sm, &logs[split..]).await?;
        let got = dump(&sm).await?;
        assert_eq!(got, want, "snapshot after {split} logs");
    }

    Ok(())
}

/// A restored state machine keeps both ids of every record and the global
/// seq, so an id assigned after the restore never repeats an old one.
#[tokio::test]
async fn test_cascade_snapshot_keeps_ids() -> anyhow::Result<()> {
    let logs = logs();
    let before = &logs[..3];

    let src = StateMachine::default();
    apply(&src, before).await?;
    let want = dump(&src).await?;

    let (sm, _dir) = restored(before).await?;
    assert_eq!(dump(&sm).await?, want);

    let t2 = sm.get_maybe_expired_kv("t2").await?.unwrap();
    let o2_id = owned_id(&sm, "o2").await?;
    assert_eq!(t2.meta.unwrap().owner_cascade_id, Some(o2_id));

    let old_ids = [owned_id(&sm, "o").await?, o2_id];
    apply(&sm, &[txn_entry(4, 3_000, [
        Operation::put("n", b("nv")),
        Operation::enable_cascade("n"),
    ])])
    .await?;
    let new_id = owned_id(&sm, "n").await?;
    assert!(
        old_ids.iter().all(|old| new_id > *old),
        "{new_id} {old_ids:?}"
    );
    assert!(new_id > want.curr_seq);

    Ok(())
}

async fn owned_id(sm: &StateMachine, key: &str) -> anyhow::Result<u64> {
    let seq_v = sm.get_maybe_expired_kv(key).await?.unwrap();
    Ok(seq_v.meta.unwrap().cascade_id.unwrap())
}

/// `EnableCascade` rewrites the owner with a new seq, and its expire-index
/// entry moves to that seq. A target that its cascade deletes before it
/// expires leaves the expire index, so its expiry finds nothing to clean.
#[tokio::test]
async fn test_cascade_expire_index() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let changes = watch(&sm);

    apply(&sm, &[txn_entry(1, 0, [
        Operation::put("o", b("ov")).ttl_ms(10_000),
        Operation::enable_cascade("o"),
        Operation::put_cascade_key("t", b("tv"), "o").ttl_ms(5_000),
    ])])
    .await?;
    assert_eq!(dump(&sm).await?.expire, vec![
        (
            ExpireKey::new(T + 5_000, 3),
            SeqMarked::new_normal(3, s("t"))
        ),
        (
            ExpireKey::new(T + 10_000, 2),
            SeqMarked::new_normal(2, s("o"))
        ),
    ]);

    apply(&sm, &[txn_entry(2, 1_000, [Operation::delete("o")])]).await?;
    assert_eq!(dump(&sm).await?.expire, vec![]);

    changes.lock().unwrap().clear();
    apply(&sm, &[entry(
        3,
        20_000,
        Cmd::UpsertKV(UpsertKV::update("x", b"xv")),
    )])
    .await?;
    assert_eq!(event_keys(&changes), vec![s("x")]);

    Ok(())
}

/// Watch events follow the writes of each op, in order, and are published
/// only after the commit. `EnableCascade` updates the owner;
/// `PutCascadeKey` does not touch it; a failing op and a failed apply
/// publish nothing.
#[tokio::test]
async fn test_cascade_watch_events() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let changes = watch(&sm);

    apply(&sm, &[txn_entry(1, 0, [
        Operation::put("o", b("ov")),
        Operation::enable_cascade("o"),
    ])])
    .await?;
    let got = changes.lock().unwrap().clone();
    let ids: Vec<_> = got
        .iter()
        .map(|(k, prev, result)| {
            let id = |v: &Option<databend_meta_types::SeqV>| {
                v.as_ref().and_then(|v| v.meta.as_ref()?.cascade_id)
            };
            (k.clone(), prev.as_ref().map(|v| v.seq), id(result))
        })
        .collect();
    assert_eq!(ids, vec![(s("o"), None, None), (s("o"), Some(1), Some(2))]);

    changes.lock().unwrap().clear();
    apply(&sm, &[txn_entry(2, 0, [Operation::put_cascade_key(
        "t",
        b("tv"),
        "o",
    )
    .match_owner_seq(2)])])
    .await?;
    assert_eq!(event_keys(&changes), vec![
        s("t"),
        cascade::link_key(2, "t")
    ]);

    changes.lock().unwrap().clear();
    apply(&sm, &[txn_entry(3, 0, [
        Operation::put_cascade_key("t2", b("tv"), "o").match_owner_seq(1),
        Operation::enable_cascade("absent"),
        Operation::put_sequential("q/", "q_seq", b("g")).with_owner("absent"),
    ])])
    .await?;
    assert_eq!(event_keys(&changes), Vec::<String>::new());

    // The second entry fails to arrive: the first is not committed and
    // publishes nothing.
    let entries = futures::stream::iter([
        Ok((txn_entry(4, 0, [Operation::delete("o")]), None)),
        Err(io::Error::other("injected")),
    ]);
    let res = sm.apply_entries(entries).await;
    assert!(res.is_err());
    assert_eq!(event_keys(&changes), Vec::<String>::new());
    assert!(sm.get_maybe_expired_kv("t").await?.is_some());

    Ok(())
}

/// Collects the change events that `sm` publishes.
fn watch(sm: &StateMachine) -> Arc<Mutex<Vec<Change>>> {
    let changes = Arc::new(Mutex::new(Vec::new()));
    sm.set_on_change_applied(Box::new({
        let changes = changes.clone();
        move |change| changes.lock().unwrap().push(change)
    }));
    changes
}

fn event_keys(changes: &Mutex<Vec<Change>>) -> Vec<String> {
    let changes = changes.lock().unwrap();
    changes.iter().map(|(k, _, _)| k.clone()).collect()
}

fn b(x: &str) -> Vec<u8> {
    x.as_bytes().to_vec()
}

fn s(x: &str) -> String {
    x.to_string()
}
