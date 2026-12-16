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

use std::time::Duration;

use databend_meta_leveled_store::db_builder::DBBuilder;
use databend_meta_leveled_store::leveled_map::LeveledMap;
use databend_meta_types::Cmd;
use databend_meta_types::CmdContext;
use databend_meta_types::LogEntry;
use databend_meta_types::MatchSeq;
use databend_meta_types::Operation;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::normalize_meta::NormalizeMeta;
use databend_meta_types::raft_types::Entry;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::new_log_id;
use futures_util::TryStreamExt;
use map_api::mvcc::ViewRange;
use pretty_assertions::assert_eq;
use seq_marked::SeqMarked;
use seq_marked::SeqValue;
use state_machine_api::ExpireKey;
use state_machine_api::StateMachineApi;

use crate::state_machine::StateMachine;
use crate::state_machine_api_ext::StateMachineApiExt;

#[tokio::test]
async fn test_one_level_upsert_get_range() -> anyhow::Result<()> {
    let sm = StateMachine::default();

    let mut a = sm.new_applier().await;
    let (prev, result) = a.upsert_kv(&UpsertKV::update("a", b"a0")).await?;
    assert_eq!(prev, None);
    assert_eq!(result.without_proposed_at(), Some(SeqV::new(1, b("a0"))));
    a.commit().await?;

    let got = sm.get_maybe_expired_kv(&s("a")).await?;
    assert_eq!(got.without_proposed_at(), Some(SeqV::new(1, b("a0"))));

    let mut a = sm.new_applier().await;
    let (prev, result) = a.upsert_kv(&UpsertKV::update("b", b"b0")).await?;
    assert_eq!(prev, None);
    assert_eq!(result.without_proposed_at(), Some(SeqV::new(2, b("b0"))));
    a.commit().await?;

    let got = sm.get_maybe_expired_kv(&s("b")).await?;
    assert_eq!(got.without_proposed_at(), Some(SeqV::new(2, b("b0"))));

    let mut a = sm.new_applier().await;
    let (prev, result) = a.upsert_kv(&UpsertKV::update("a", b"a00")).await?;
    assert_eq!(prev.without_proposed_at(), Some(SeqV::new(1, b("a0"))));
    assert_eq!(result.without_proposed_at(), Some(SeqV::new(3, b("a00"))));
    a.commit().await?;

    let got = sm.get_maybe_expired_kv(&s("a")).await?;
    assert_eq!(got.without_proposed_at(), Some(SeqV::new(3, b("a00"))));

    // get_kv_ref()

    let got = sm
        .get_maybe_expired_kv(&s("a"))
        .await?
        .without_proposed_at();
    assert_eq!(got.seq(), 3);
    assert_eq!(got.meta(), None);
    assert_eq!(got.value(), Some(&b("a00")));

    let got = sm.get_maybe_expired_kv(&s("x")).await?;
    assert_eq!(got.seq(), 0);
    assert_eq!(got.meta(), None);
    assert_eq!(got.value(), None);

    let strm = sm.list_kv("", None).await?;
    let got = strm.try_collect::<Vec<_>>().await?.without_proposed_at();
    assert_eq!(got, vec![
        (s("a"), SeqV::new(3, b("a00"))),
        (s("b"), SeqV::new(2, b("b0")))
    ]);
    Ok(())
}

#[tokio::test]
async fn test_two_level_upsert_get_range() -> anyhow::Result<()> {
    // |   a/b(D) c d
    // | a a/b    c

    let mut sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    // internal_seq = 0
    a.upsert_kv(&UpsertKV::update("a", b"a0")).await?;
    a.upsert_kv(&UpsertKV::update("a/b", b"b0")).await?;
    a.upsert_kv(&UpsertKV::update("c", b"c0")).await?;
    a.commit().await?;

    sm.map_mut().freeze_writable_without_permit();
    let mut a = sm.new_applier().await;

    // internal_seq = 3
    a.upsert_kv(&UpsertKV::delete("a/b")).await?;
    a.upsert_kv(&UpsertKV::update("c", b"c1")).await?;
    a.upsert_kv(&UpsertKV::update("d", b"d1")).await?;
    a.commit().await?;

    // get_kv_ref()

    let got = sm.get_maybe_expired_kv(&s("a")).await?;
    assert_eq!((got.seq(), got.value()), (1u64, Some(&b("a0"))));

    let got = sm.get_maybe_expired_kv(&s("b")).await?;
    assert_eq!((got.seq(), got.value()), (0, None));

    let got = sm.get_maybe_expired_kv(&s("c")).await?;
    assert_eq!((got.seq(), got.value()), (4, Some(&b("c1"))));

    let got = sm.get_maybe_expired_kv(&s("d")).await?;
    assert_eq!((got.seq(), got.value()), (5, Some(&b("d1"))));

    // get_kv()

    assert_eq!(
        sm.get_maybe_expired_kv(&s("a"))
            .await?
            .without_proposed_at(),
        Some(SeqV::new(1, b("a0")))
    );
    assert_eq!(sm.get_maybe_expired_kv(&s("b")).await?, None);
    assert_eq!(
        sm.get_maybe_expired_kv(&s("c"))
            .await?
            .without_proposed_at(),
        Some(SeqV::new(4, b("c1")))
    );
    assert_eq!(
        sm.get_maybe_expired_kv(&s("d"))
            .await?
            .without_proposed_at(),
        Some(SeqV::new(5, b("d1")))
    );

    // prefix_list_kv()

    let strm = sm.list_kv("", None).await?;
    let got = strm.try_collect::<Vec<_>>().await?.without_proposed_at();
    assert_eq!(got, vec![
        (s("a"), SeqV::new(1, b("a0"))),
        (s("c"), SeqV::new(4, b("c1"))),
        (s("d"), SeqV::new(5, b("d1"))),
    ]);

    let strm = sm.list_kv("a", None).await?;
    let got = strm.try_collect::<Vec<_>>().await?.without_proposed_at();
    assert_eq!(got, vec![(s("a"), SeqV::new(1, b("a0"))),]);
    Ok(())
}

/// A delete of a key that is already deleted writes no tombstone.
///
/// `put(k)` gets seq 1, and `delete(k)` writes `tombstone(1)`. After a freeze, a delete of `k`
/// with `MatchSeq::Any` matches the seq 0 that the tombstone reports. Before map-api 0.5.2 it
/// wrote `tombstone(1)` again, into the writable level, so two levels held the same entry.
#[tokio::test]
async fn test_delete_deleted_key_writes_no_tombstone() -> anyhow::Result<()> {
    let sm = StateMachine::default();
    let lm = sm.leveled_map().clone();

    let mut a = sm.new_applier().await;
    a.upsert_kv(&UpsertKV::update("k", b"v")).await?;
    a.upsert_kv(&UpsertKV::delete("k")).await?;
    a.commit().await?;

    lm.freeze_writable_without_permit();

    let mut a = sm.new_applier().await;
    let delete_any = UpsertKV::new("k", MatchSeq::Any, Operation::Delete, None);
    let (prev, result) = a.upsert_kv(&delete_any).await?;
    a.commit().await?;

    assert_eq!((prev, result), (None, None));
    assert_eq!(
        lm.writable_stat().to_string(),
        "[writable](user=0, expire=0)",
        "the delete writes nothing into the writable level"
    );

    Ok(())
}

#[tokio::test]
async fn test_list_kv_with_limit() -> anyhow::Result<()> {
    let sm = StateMachine::default();

    // Insert 5 keys
    let mut a = sm.new_applier().await;
    a.upsert_kv(&UpsertKV::update("key/a", b"a")).await?;
    a.upsert_kv(&UpsertKV::update("key/b", b"b")).await?;
    a.upsert_kv(&UpsertKV::update("key/c", b"c")).await?;
    a.upsert_kv(&UpsertKV::update("key/d", b"d")).await?;
    a.upsert_kv(&UpsertKV::update("key/e", b"e")).await?;
    a.commit().await?;

    // List all with no limit
    let strm = sm.list_kv("key/", None).await?;
    let got = strm.map_ok(|(key, _)| key).try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec!["key/a", "key/b", "key/c", "key/d", "key/e"]);

    // List with limit 3
    let strm = sm.list_kv("key/", Some(3)).await?;
    let got = strm.map_ok(|(key, _)| key).try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec!["key/a", "key/b", "key/c"]);

    // List with limit 0
    let strm = sm.list_kv("key/", Some(0)).await?;
    let got = strm.map_ok(|(key, _)| key).try_collect::<Vec<_>>().await?;
    assert_eq!(got, Vec::<String>::new());

    // List with limit larger than result set
    let strm = sm.list_kv("key/", Some(100)).await?;
    let got = strm.map_ok(|(key, _)| key).try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec!["key/a", "key/b", "key/c", "key/d", "key/e"]);

    Ok(())
}

/// The subscript is internal_seq:
///
///    | kv             | expire
///    | ---            | ---
/// l1 | a₄       c₃    |               10,1₄ -> ø    15,4₄ -> a  20,3₃ -> c
/// ------------------------------------------------------------
/// l0 | a₁  b₂         |  5,2₂ -> b    10,1₁ -> a
async fn build_sm_with_expire() -> anyhow::Result<StateMachine> {
    let mut sm = StateMachine::default();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("a", b"a0").with_expire_sec(10))
        .await?;
    a.upsert_kv(&UpsertKV::update("b", b"b0").with_expire_sec(5))
        .await?;

    a.commit().await?;

    sm.map_mut().freeze_writable_without_permit();
    let mut a = sm.new_applier().await;

    a.upsert_kv(&UpsertKV::update("c", b"c0").with_expire_sec(20))
        .await?;
    a.upsert_kv(&UpsertKV::update("a", b"a1").with_expire_sec(15))
        .await?;

    a.commit().await?;

    // let x: Vec<(&ExpireKey, &Marked<String>)> =
    //     sm.top.range::<ExpireKey, _>(..).collect::<Vec<_>>();
    // dbg!(x);

    Ok(sm)
}

#[tokio::test]
async fn test_internal_expire_index() -> anyhow::Result<()> {
    let sm = build_sm_with_expire().await?;

    // Check internal expire index
    let strm = sm.to_read_view().range(..).await?;
    let got = strm.try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec![
        (ExpireKey::new(5_000, 2), SeqMarked::new_normal(2, s("b"))),
        (ExpireKey::new(10_000, 1), SeqMarked::new_tombstone(4)),
        (ExpireKey::new(15_000, 4), SeqMarked::new_normal(4, s("a"))),
        (ExpireKey::new(20_000, 3), SeqMarked::new_normal(3, s("c"))),
    ]);

    Ok(())
}

#[tokio::test]
async fn test_list_expire_index() -> anyhow::Result<()> {
    let sm = build_sm_with_expire().await?;

    let applier = sm.new_applier().await;

    let curr_time_ms = 5000;
    let strm = applier.sm.list_expire_index(curr_time_ms).await?;
    let got = strm.try_collect::<Vec<_>>().await?;
    assert!(got.is_empty());

    let curr_time_ms = 5001;
    let strm = applier.sm.list_expire_index(curr_time_ms).await?;
    let got = strm.try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec![(ExpireKey::new(5000, 2), s("b")),]);

    let curr_time_ms = 20_001;
    let strm = applier.sm.list_expire_index(curr_time_ms).await?;
    let got = strm.try_collect::<Vec<_>>().await?;
    assert_eq!(got, vec![
        (ExpireKey::new(5000, 2), s("b")),
        (ExpireKey::new(15000, 4), s("a")),
        (ExpireKey::new(20000, 3), s("c")),
    ]);

    let curr_time_ms = 20_001;
    let got = applier
        .sm
        .list_expire_index(curr_time_ms)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(got, vec![
        (ExpireKey::new(5000, 2), s("b")),
        (ExpireKey::new(15000, 4), s("a")),
        (ExpireKey::new(20000, 3), s("c")),
    ]);
    Ok(())
}

#[tokio::test]
async fn test_cleanup_timestamp_is_published_on_commit() -> anyhow::Result<()> {
    let sm = StateMachine::default();

    {
        let mut applier = sm.new_applier().await;
        applier
            .sm
            .set_cleanup_start_timestamp(Duration::from_millis(10));
        assert_eq!(
            applier.sm.cleanup_start_timestamp(),
            Duration::from_millis(10)
        );
    }

    {
        let applier = sm.new_applier().await;
        assert_eq!(applier.sm.cleanup_start_timestamp(), Duration::ZERO);
    }

    let mut applier = sm.new_applier().await;
    applier
        .sm
        .set_cleanup_start_timestamp(Duration::from_millis(10));
    applier.commit().await?;

    let applier = sm.new_applier().await;
    assert_eq!(
        applier.sm.cleanup_start_timestamp(),
        Duration::from_millis(10)
    );
    Ok(())
}

#[tokio::test]
async fn test_inserting_expired_becomes_deleting() -> anyhow::Result<()> {
    let sm = build_sm_with_expire().await?;

    let mut a = sm.new_applier().await;
    a.cmd_ctx = CmdContext::from_millis(15_000);

    // Inserting an expired entry will delete it.
    a.upsert_kv(&UpsertKV::update("a", b"a1").with_expire_sec(10))
        .await?;

    a.commit().await?;

    assert_eq!(
        sm.get_maybe_expired_kv(&s("a")).await?,
        None,
        "a is expired"
    );

    let a = sm.new_applier().await;

    // List until 20_000 ms
    let got =
        a.sm.list_expire_index(20_000)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    assert_eq!(got, vec![(ExpireKey::new(5_000, 2), s("b")),]);

    let got =
        a.sm.list_expire_index(20_001)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    assert_eq!(got, vec![
        //
        (ExpireKey::new(5_000, 2), s("b")),
        (ExpireKey::new(20_000, 3), s("c")),
    ]);

    // Check expire store
    let got = sm
        .to_read_view()
        .range(..)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(got, vec![
        //
        (ExpireKey::new(5_000, 2), SeqMarked::new_normal(2, s("b"))),
        (ExpireKey::new(10_000, 1), SeqMarked::new_tombstone(4)),
        (ExpireKey::new(15_000, 4), SeqMarked::new_tombstone(5),),
        (ExpireKey::new(20_000, 3), SeqMarked::new_normal(3, s("c"))),
    ]);

    Ok(())
}

/// A snapshot-installed state machine shares the writer and compaction
/// semaphores with its predecessor: a permit acquired from the old instance
/// keeps excluding writers and compactors on the new one.
///
/// Snapshot installation relies on this: it holds the writer permit of the
/// pre-install instance across the swap, which must gate writers of the
/// post-install instance as well.
#[tokio::test]
async fn test_install_snapshot_shares_semaphores() -> anyhow::Result<()> {
    let sm = StateMachine::default();

    let temp_dir = tempfile::tempdir()?;
    let db_builder = DBBuilder::new(
        temp_dir.path().to_str().unwrap(),
        "temp-db",
        rotbl::v001::Config::default(),
    )?;
    let db = db_builder
        .build_from_leveled_map(&mut LeveledMap::default(), |_sys_data| {
            "1-1-1-1.snap".to_string()
        })
        .await?;

    let sm2 = sm.install_snapshot(db);

    // Writer semaphore is shared.
    {
        let permit = sm.acquire_writer_permit().await;

        let blocked =
            tokio::time::timeout(Duration::from_millis(100), sm2.acquire_writer_permit()).await;
        assert!(
            blocked.is_err(),
            "writer permit of the old instance must block the new instance"
        );

        drop(permit);
        let _permit2 = sm2.acquire_writer_permit().await;
    }

    // Compaction semaphore is shared.
    {
        let compactor = sm.acquire_compactor("old").await;

        let blocked =
            tokio::time::timeout(Duration::from_millis(100), sm2.acquire_compactor("new")).await;
        assert!(
            blocked.is_err(),
            "compaction permit of the old instance must block the new instance"
        );

        drop(compactor);
        let _compactor2 = sm2.acquire_compactor("new").await;
    }

    Ok(())
}

/// A snapshot-installed state machine cleans expired keys from time zero, as
/// one opened from the snapshot does, not from the cleanup cursor of its
/// predecessor.
///
/// The predecessor's cursor is the time of the last log it applied. When the
/// snapshot ends with an earlier log time, such as after the leader moved to a
/// node with a slower clock, the next log must still clean every key of the
/// snapshot that expires before the time of that log. See
/// `StateMachine::install_snapshot()` for how keeping the cursor makes the
/// nodes diverge.
#[tokio::test]
async fn test_install_snapshot_resets_cleanup_start_time() -> anyhow::Result<()> {
    // The predecessor applied a log at 5_000 ms, so its cursor is 5_000 ms.
    let sm = StateMachine::default();
    apply_upsert(&sm, 1, 5_000, UpsertKV::update("old", b"v")).await?;

    // The snapshot holds `k_exp`, written at 1_000 ms and expiring at 3_000 ms.
    let src = StateMachine::default();
    let upsert = UpsertKV::update("k_exp", b"v").with_expire_sec(3);
    apply_upsert(&src, 2, 1_000, upsert).await?;

    let temp_dir = tempfile::tempdir()?;
    let db = DBBuilder::new(
        temp_dir.path().to_str().unwrap(),
        "temp-db",
        rotbl::v001::Config::default(),
    )?
    .build_from_leveled_map(&mut src.into_leveled_map(), |_sys_data| {
        "1-0-2-1.snap".to_string()
    })
    .await?;

    let sm = sm.install_snapshot(db);
    assert!(sm.get_maybe_expired_kv("k_exp").await?.is_some());

    // The next log, at 6_000 ms, cleans the key that expired at 3_000 ms. With the
    // predecessor's cursor, it would scan only `[5_000, 6_000)` and miss the key.
    apply_upsert(&sm, 3, 6_000, UpsertKV::update("new", b"v")).await?;
    assert_eq!(sm.get_maybe_expired_kv("k_exp").await?, None);

    Ok(())
}

/// Apply a log entry that upserts a key at `time_ms`.
async fn apply_upsert(
    sm: &StateMachine,
    index: u64,
    time_ms: u64,
    upsert: UpsertKV,
) -> anyhow::Result<()> {
    let entry = Entry {
        log_id: new_log_id(1, 0, index),
        payload: EntryPayload::Normal(LogEntry::new_with_time(
            Cmd::UpsertKV(upsert),
            Some(time_ms),
        )),
    };

    let mut applier = sm.new_applier().await;
    applier.apply(&entry).await?;
    applier.commit().await?;
    Ok(())
}

fn s(x: impl ToString) -> String {
    x.to_string()
}

fn b(x: impl ToString) -> Vec<u8> {
    x.to_string().as_bytes().to_vec()
}
