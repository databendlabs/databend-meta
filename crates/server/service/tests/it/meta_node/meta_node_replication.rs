// Copyright 2022 Datafuse Labs.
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

#![allow(clippy::let_and_return)]

use std::fs;
use std::io::Read;

use databend_meta::grpc_helper::GrpcHelper;
use databend_meta::meta_service::MetaNode;
use databend_meta_raft_types as rft;
use databend_meta_raft_types::protobuf as rpb;
use databend_meta_raft_types::protobuf::SnapshotChunkRequestV003;
use databend_meta_raft_types::protobuf::raft_service_client::RaftServiceClient;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_snapshot_store::MetaSnapshotId;
use databend_meta_snapshot_store::SnapshotStore;
use databend_meta_types::Cmd;
use databend_meta_types::KVMeta;
use databend_meta_types::LogEntry;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::cascade;
use databend_meta_types::kv_transaction;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::AppendEntriesResponse;
use databend_meta_types::raft_types::SnapshotMeta;
use databend_meta_types::raft_types::SnapshotResponse;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::raft_types::TypeConfig;
use databend_meta_types::raft_types::Vote;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::sys_data::SysData;
use databend_meta_types::txn_request::TxnOp;
use databend_meta_types::txn_request::TxnRequest;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use itertools::Itertools;
use log::info;
use maplit::btreeset;
use openraft::LogIdOptionExt;
use openraft::ServerState;
use openraft::testing::log_id;
use test_harness::test;
use tonic::transport::Channel;

use crate::testing::meta_service_test_harness;
use crate::tests::meta_node::start_meta_node_cluster;
use crate::tests::meta_node::start_meta_node_non_voter;
use crate::tests::meta_node::timeout;
use crate::tests::service::MetaSrvTestContext;

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_meta_node_snapshot_replication() -> anyhow::Result<()> {
    // - Bring up a cluster of 3.
    // - Write just enough logs to trigger a snapshot.
    // - Add a non-voter, test the snapshot is sync-ed
    // - Write logs to trigger another snapshot.
    // - Add

    // Create a snapshot every 10 logs
    let snap_logs = 10;

    let mut tc = MetaSrvTestContext::<TokioRuntime>::new(0);
    tc.config.raft_config.snapshot_logs_since_last = snap_logs;
    tc.config.raft_config.install_snapshot_timeout = 10_1000; // milli seconds. In a CI multi-threads test delays async task badly.
    tc.config.raft_config.max_applied_log_to_keep = 0;

    let mn = MetaNode::<TokioRuntime>::boot(&tc.config).await?;

    tc.assert_raft_server_connection().await?;

    mn.raft
        .wait(timeout())
        .state(ServerState::Leader, "leader started")
        .await?;

    mn.raft
        .wait(timeout())
        .current_leader(0, "node-0 has leader")
        .await?;

    // initial membership, leader blank log, add node.
    let mut log_index = 3;

    mn.raft
        .wait(timeout())
        .applied_index(Some(log_index), "leader init logs")
        .await?;

    let n_req = 12;

    for i in 0..n_req {
        let key = format!("test_meta_node_snapshot_replication-key-{}", i);
        mn.write(LogEntry::new(Cmd::UpsertKV(UpsertKV::update(&key, b"v"))))
            .await?;
    }
    log_index += n_req;

    info!("--- check the log is locally applied");

    mn.raft
        .wait(timeout())
        .applied_index(Some(log_index), "applied on leader")
        .await?;

    info!("--- check the snapshot is created");

    mn.raft
        .wait(timeout())
        .metrics(
            |x| {
                x.snapshot.map(|x| x.leader_id.term) == Some(1)
                    && x.snapshot.next_index() >= snap_logs
            },
            "snapshot is created by leader",
        )
        .await?;

    info!("--- start a non_voter to receive snapshot replication");

    let (_, tc1) = start_meta_node_non_voter(mn.clone(), 1).await?;
    // add node, change membership
    log_index += 2;

    let mn1 = tc1.meta_node();

    mn1.raft
        .wait(timeout())
        .applied_index(Some(log_index), "non-voter replicated all logs")
        .await?;

    mn1.raft
        .wait(timeout())
        .metrics(
            |x| {
                x.snapshot.map(|x| x.leader_id.term) == Some(1)
                    && x.snapshot.next_index() >= snap_logs
            },
            "snapshot is received by non-voter",
        )
        .await?;

    for i in 0..n_req {
        let key = format!("test_meta_node_snapshot_replication-key-{}", i);
        let sm = mn1.raft_store.get_state_machine();
        let got = sm.get_maybe_expired_kv(&key).await?;
        match got {
            None => {
                panic!("expect get some value for {}", key)
            }
            Some(SeqV { ref data, .. }) => {
                assert_eq!(data, b"v");
            }
        }
    }

    info!("--- the non-voter keeps the snapshot id the leader built");
    {
        // Openraft 0.10 no longer carries the id in SnapshotMeta.
        let leader_db = mn.raft_store.get_state_machine().leveled_map().persisted();
        let non_voter_db = mn1.raft_store.get_state_machine().leveled_map().persisted();
        let leader_id = leader_db.unwrap().snapshot_id;
        assert!(!leader_id.is_empty());
        assert_eq!(non_voter_db.unwrap().snapshot_id, leader_id);
    }

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_install_snapshot_v003() -> anyhow::Result<()> {
    // Transmit snapshot in one-piece in a stream via API install_snapshot_v003.

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);

    let mut client0 = tc0.raft_client().await?;

    // The index sits far above anything the concurrent write loop below can
    // reach while the snapshot streams. This node is the only voter, so it
    // commits every entry it appends; a snapshot whose index fell inside that
    // committed range would contradict it and could not be installed.
    let last_log_id = log_id::<TypeConfig>(10, 2, 1_000_000);

    let snapshot_id = MetaSnapshotId::new(Some(last_log_id), 1);

    let snapshot_meta = SnapshotMeta {
        last_log_id: Some(last_log_id),
        last_membership: StoredMembership::default(),
    };

    // build a temp snapshot data
    let ss_store: SnapshotStore<TokioRuntime> = SnapshotStore::new(tc0.config.raft_config.clone());
    let writer = ss_store.new_writer()?;

    let snapshot_data = {
        // build an empty snapshot
        let strm = futures::stream::iter([]);
        let mut sys_data = SysData::default();
        *sys_data.last_applied_mut() = Some(last_log_id);
        let db = writer
            .write_kv_stream(strm, snapshot_id.clone(), sys_data)
            .await?;

        // read the snapshot data
        let mut f = fs::File::open(db.path())?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        buf
    };

    let mut strm_data = snapshot_data
        .into_iter()
        .chunks(32)
        .into_iter()
        .map(|chunk| SnapshotChunkRequestV003::new_chunk(chunk.collect::<Vec<_>>()))
        .collect::<Vec<_>>();

    strm_data.push(SnapshotChunkRequestV003::new_end_chunk(
        Vote::new_committed(10, 2),
        snapshot_meta,
        snapshot_id.to_string(),
    ));

    // Client writes concurrent to the snapshot RPC: installation must
    // serialize with them, and the snapshot supersedes them all because its
    // log id carries a greater term.
    //
    // The test ends the loop through `stop_writes` once the snapshot is
    // installed. A failing write ends it too, but only as a backstop: whether
    // the node rejects a write after accepting the term-10 vote is not what
    // this test pins down.
    let (stop_writes, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    let write_task = {
        let mn = tc0.meta_node();
        tokio::spawn(async move {
            for i in 0.. {
                if stop_rx.try_recv().is_ok() {
                    break;
                }

                let key = format!("during-install-{}", i);
                let res = mn
                    .write(LogEntry::new(Cmd::UpsertKV(UpsertKV::update(&key, b"v"))))
                    .await;

                if res.is_err() {
                    break;
                }
            }
        })
    };

    // Complete transmit

    let resp = client0
        .install_snapshot_v003(stream::iter(strm_data))
        .await?;
    let reply = resp.into_inner();

    let vote = reply.to_vote()?;
    let resp = SnapshotResponse { vote };

    assert_eq!(resp.vote, Vote::new_committed(10, 2));

    let meta_node = tc0.meta_node.as_ref().unwrap();
    meta_node
        .raft
        .wait(timeout())
        .snapshot(last_log_id, "snapshot is installed")
        .await?;

    // A closed receiver means the loop already ended on a failing write.
    let _ = stop_writes.send(());
    write_task.await?;

    // The installed snapshot replaced the state machine wholesale.
    {
        let sm = meta_node.raft_store.get_state_machine();

        assert_eq!(Some(last_log_id), *sm.sys_data().last_applied_ref());
        let db = sm.leveled_map().persisted().unwrap();
        assert_eq!(db.snapshot_id, snapshot_id.to_string());
        assert!(std::path::Path::new(&db.path()).is_file());

        let got = sm.get_maybe_expired_kv("during-install-0").await?;
        assert_eq!(
            None, got,
            "concurrent writes are superseded by the snapshot"
        );
    }

    // Incomplete

    let strm_data = [
        //
        SnapshotChunkRequestV003::new_chunk("\n".as_bytes().to_vec()),
    ];

    let err = client0
        .install_snapshot_v003(stream::iter(strm_data))
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_install_snapshot_v004() -> anyhow::Result<()> {
    // Transmit snapshot in one-piece in a stream via API install_snapshot_v004.

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);

    let mut client0 = tc0.raft_client().await?;

    let last_log_id = log_id::<TypeConfig>(10, 2, 4);

    let snapshot_id = MetaSnapshotId::new(Some(last_log_id), 1);

    // build a temp snapshot data
    let ss_store: SnapshotStore<TokioRuntime> = SnapshotStore::new(tc0.config.raft_config.clone());
    let writer = ss_store.new_writer()?;

    let db = {
        let strm = futures::stream::iter([]);
        let mut sys_data = SysData::default();
        *sys_data.last_applied_mut() = Some(last_log_id);
        writer
            .write_kv_stream(strm, snapshot_id.clone(), sys_data)
            .await?
    };

    let mut sys_data = db.sys_data().clone();
    // The stream contains an entry with SeqV.seq=1, so curr_seq must be >= 1
    // to satisfy the invariant that all DB entries have internal_seq <= curr_seq.
    sys_data.update_seq(1);
    let sys_data_str = serde_json::to_string(&rft::SysData::from(sys_data))?;

    let strm_data = vec![
        //
        rpb::InstallEntryV004 {
            version: 1,
            key_values: vec![
                //
                rpb::RaftSnapshotKv::new(
                    "kv--/a".to_string(),
                    Some(SeqV::new(1, b"foo".to_vec()).into()),
                ),
            ],
            commit: None,
        },
        rpb::InstallEntryV004 {
            version: 1,
            key_values: vec![],
            commit: Some(rpb::Commit {
                snapshot_id: snapshot_id.to_string(),
                sys_data: sys_data_str,
                vote: Some(rpb::Vote::from(Vote::new_committed(10, 2))),
            }),
        },
    ];

    // Complete transmit

    let resp = client0
        .install_snapshot_v004(stream::iter(strm_data))
        .await?;
    let reply = resp.into_inner();

    let vote = reply.to_vote()?;

    assert_eq!(vote, Vote::new_committed(10, 2));

    let meta_node = tc0.meta_node.as_ref().unwrap();
    meta_node
        .raft
        .wait(timeout())
        .snapshot(last_log_id, "snapshot is installed")
        .await?;

    let sm = meta_node.raft_store.get_state_machine();
    let got = sm.get_maybe_expired_kv("a").await?;
    assert_eq!(got, Some(SeqV::new(1, b"foo".to_vec())));
    let db = sm.leveled_map().persisted().unwrap();
    assert_eq!(db.snapshot_id, snapshot_id.to_string());

    // Incomplete

    let strm_data = [
        //
        rpb::InstallEntryV004 {
            version: 1,
            key_values: vec![
                //
                rpb::RaftSnapshotKv::new(
                    "kv--/a".to_string(),
                    Some(SeqV::new(1, b"foo".to_vec()).into()),
                ),
            ],
            commit: None,
        },
    ];

    let err = client0
        .install_snapshot_v004(stream::iter(strm_data))
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    Ok(())
}

/// A node that installs a V004 snapshot keeps `cascade_id` and
/// `owner_cascade_id` of every entry.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_install_snapshot_v004_keeps_cascade_ids() -> anyhow::Result<()> {
    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);

    let mut client0 = tc0.raft_client().await?;

    let last_log_id = log_id::<TypeConfig>(10, 2, 4);
    let snapshot_id = MetaSnapshotId::new(Some(last_log_id), 1);

    let ss_store: SnapshotStore<TokioRuntime> = SnapshotStore::new(tc0.config.raft_config.clone());
    let writer = ss_store.new_writer()?;
    let db = {
        let mut sys_data = SysData::default();
        *sys_data.last_applied_mut() = Some(last_log_id);
        writer
            .write_kv_stream(futures::stream::iter([]), snapshot_id.clone(), sys_data)
            .await?
    };

    let mut sys_data = db.sys_data().clone();
    // The entries below have seq up to 4, and no entry may have a seq above `curr_seq`.
    sys_data.update_seq(4);

    let owner = SeqV::new(3, b"owner".to_vec()).with_meta(Some(KVMeta {
        cascade_id: Some(3),
        ..Default::default()
    }));
    let target = SeqV::new(4, b"target".to_vec()).with_meta(Some(KVMeta {
        owner_cascade_id: Some(3),
        ..Default::default()
    }));

    let strm_data = vec![
        rpb::InstallEntryV004 {
            version: 1,
            key_values: vec![
                rpb::RaftSnapshotKv::new("kv--/owner".to_string(), Some(owner.clone().into())),
                rpb::RaftSnapshotKv::new("kv--/target".to_string(), Some(target.clone().into())),
            ],
            commit: None,
        },
        rpb::InstallEntryV004 {
            version: 1,
            key_values: vec![],
            commit: Some(rpb::Commit {
                snapshot_id: snapshot_id.to_string(),
                sys_data: serde_json::to_string(&rft::SysData::from(sys_data))?,
                vote: Some(rpb::Vote::from(Vote::new_committed(10, 2))),
            }),
        },
    ];

    client0
        .install_snapshot_v004(stream::iter(strm_data))
        .await?;

    let meta_node = tc0.meta_node.as_ref().unwrap();
    meta_node
        .raft
        .wait(timeout())
        .snapshot(last_log_id, "snapshot is installed")
        .await?;

    let sm = meta_node.raft_store.get_state_machine();
    assert_eq!(sm.get_maybe_expired_kv("owner").await?, Some(owner));
    assert_eq!(sm.get_maybe_expired_kv("target").await?, Some(target));

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_append_v002() -> anyhow::Result<()> {
    // Test the AppendV002 bidirectional streaming gRPC endpoint.
    //
    // Start a single-node leader (node 0, term 1, committed vote) with 3
    // initial log entries. To test `stream_append` we must act as a leader
    // sending to a follower: use a higher vote (term=2) to make the node
    // step down, then it processes appends as a follower.
    //
    // Test cases:
    // 1. Heartbeat (no entries) — expect success with last_log_id = prev_log_id
    // 2. Append with entries  — expect success with last_log_id = last appended
    // 3. Stale vote request   — expect rejected_by with the node's current vote
    // 4. Missing prev_log_id   — expect conflict_log_id with a conflict hint

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);
    let mut client0 = tc0.raft_client().await?;

    // Use a higher vote from a different node to make the leader step down.
    // node_id=1 ensures node 0 recognizes it's following another leader.
    let higher_vote = rpb::Vote {
        term: 2,
        node_id: 1,
        committed: true,
    };

    // After startup, the leader has log entries at indexes 1..=3 (term=1, node=0).
    let prev_log_id_3 = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 3,
    };

    info!("--- heartbeat: no entries, should succeed");
    {
        let heartbeat = rpb::AppendRequest {
            vote: Some(higher_vote),
            prev_log_id: Some(prev_log_id_3),
            entries: vec![],
            leader_commit: Some(prev_log_id_3),
        };

        let resp = client0.append_v002(stream::iter(vec![heartbeat])).await?;
        let mut output = resp.into_inner();

        let first = output.next().await;
        assert!(
            first.is_some(),
            "should receive at least one response for heartbeat"
        );
        let first = first.unwrap()?;

        // Heartbeat success: returns the matching prev_log_id as last_log_id
        assert_eq!(first, rpb::AppendResponse {
            rejected_by: None,
            conflict_log_id: None,
            last_log_id: Some(prev_log_id_3),
            conflict_hint: None,
        });

        // Stream should end after processing the single request
        let next = output.next().await;
        assert!(next.is_none(), "stream should end after single request");
    }

    info!("--- append with entries: should succeed and return last_log_id");
    {
        // Build a log entry at index 4 with a SetFeature command
        let entry = rpb::LogEntry {
            log_id: Some(rpb::LogId {
                term: 2,
                node_id: 1,
                index: 4,
            }),
            proposed_at_ms: None,
            cmd: Some(rpb::log_entry::Cmd::SetFeature(rpb::CmdSetFeature {
                feature: "test-feature".to_string(),
                enable: true,
            })),
        };

        let append_req = rpb::AppendRequest {
            vote: Some(higher_vote),
            prev_log_id: Some(prev_log_id_3),
            entries: vec![entry],
            leader_commit: Some(prev_log_id_3),
        };

        let resp = client0.append_v002(stream::iter(vec![append_req])).await?;
        let mut output = resp.into_inner();

        let first = output.next().await.unwrap()?;

        // Success with entries: last_log_id points to the last appended entry
        assert_eq!(first, rpb::AppendResponse {
            rejected_by: None,
            conflict_log_id: None,
            last_log_id: Some(rpb::LogId {
                term: 2,
                node_id: 1,
                index: 4,
            }),
            conflict_hint: None,
        });
    }

    info!("--- stale vote: should be rejected with higher vote");
    {
        let stale_vote = rpb::Vote {
            term: 1,
            node_id: 0,
            committed: false,
        };

        let stale_req = rpb::AppendRequest {
            vote: Some(stale_vote),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };

        let resp = client0.append_v002(stream::iter(vec![stale_req])).await?;
        let mut output = resp.into_inner();

        let first = output.next().await.unwrap()?;

        // Rejected: the node's current vote (term=2) is returned
        assert_eq!(first, rpb::AppendResponse {
            rejected_by: Some(higher_vote),
            conflict_log_id: None,
            last_log_id: None,
            conflict_hint: None,
        });
    }

    info!("--- missing prev_log_id: should conflict and carry the follower's log hint");
    {
        let missing = rpb::LogId {
            term: 2,
            node_id: 1,
            index: 10,
        };
        let conflict_req = rpb::AppendRequest {
            vote: Some(higher_vote),
            prev_log_id: Some(missing),
            entries: vec![],
            leader_commit: Some(prev_log_id_3),
        };

        let resp = client0
            .append_v002(stream::iter(vec![conflict_req]))
            .await?;
        let mut output = resp.into_inner();

        let first = output.next().await.unwrap()?;

        // The hint is the committed log id, then the tail appended above.
        assert_eq!(first, rpb::AppendResponse {
            rejected_by: None,
            conflict_log_id: Some(missing),
            last_log_id: None,
            conflict_hint: Some(rpb::ConflictHint {
                log_ids: vec![prev_log_id_3, rpb::LogId {
                    term: 2,
                    node_id: 1,
                    index: 4,
                }],
            }),
        });
    }

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_append_v002_multi_item_stream() -> anyhow::Result<()> {
    // Test AppendV002 with a single stream containing multiple requests,
    // each carrying multiple log entries. Verifies that:
    // - All requests in one stream produce corresponding responses
    // - Each response's `last_log_id` reflects the last entry of that batch
    // - `prev_log_id` chaining across requests works correctly

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);
    let mut client0 = tc0.raft_client().await?;

    let vote = rpb::Vote {
        term: 2,
        node_id: 1,
        committed: true,
    };

    let make_log_id = |index: u64| rpb::LogId {
        term: 2,
        node_id: 1,
        index,
    };

    let make_entry = |index: u64, key: &str| rpb::LogEntry {
        log_id: Some(make_log_id(index)),
        proposed_at_ms: None,
        cmd: Some(rpb::log_entry::Cmd::SetFeature(rpb::CmdSetFeature {
            feature: key.to_string(),
            enable: true,
        })),
    };

    // After startup: log indexes 1..=3 (term=1, node=0)
    let prev_3 = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 3,
    };

    // Request 1: prev=3, entries at 4,5
    let req1 = rpb::AppendRequest {
        vote: Some(vote),
        prev_log_id: Some(prev_3),
        entries: vec![make_entry(4, "feat-a"), make_entry(5, "feat-b")],
        leader_commit: Some(prev_3),
    };

    // Request 2: prev=5, entries at 6,7,8
    let req2 = rpb::AppendRequest {
        vote: Some(vote),
        prev_log_id: Some(make_log_id(5)),
        entries: vec![
            make_entry(6, "feat-c"),
            make_entry(7, "feat-d"),
            make_entry(8, "feat-e"),
        ],
        leader_commit: Some(make_log_id(5)),
    };

    let resp = client0.append_v002(stream::iter(vec![req1, req2])).await?;
    let results: Vec<rpb::AppendResponse> = resp.into_inner().try_collect().await?;

    assert_eq!(results, vec![
        rpb::AppendResponse {
            rejected_by: None,
            conflict_log_id: None,
            last_log_id: Some(make_log_id(5)),
            conflict_hint: None,
        },
        rpb::AppendResponse {
            rejected_by: None,
            conflict_log_id: None,
            last_log_id: Some(make_log_id(8)),
            conflict_hint: None,
        },
    ]);

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_append_v002_upsert_kv() -> anyhow::Result<()> {
    // End-to-end check that AppendV002 round-trips `Cmd::UpsertKV` all the way
    // through the follower's state-machine apply path. The never-shipped
    // `AppendV001` silently dropped this oneof tag at the proto layer; the new
    // endpoint exists precisely to make the trip safe.
    //
    // Setup:
    // - Bootstrap a 2-node cluster: voter node 0 (leader) + learner node 1.
    // - Stop the leader so it stops replicating; the learner now receives logs
    //   only via our hand-crafted AppendRequest below.
    // - Send an AppendRequest carrying one `Cmd::UpsertKV` entry directly to
    //   the learner's gRPC endpoint, with `leader_commit` advanced to the new
    //   entry's LogId so the learner commits-and-applies it on the spot.
    // - Read the learner's state machine and verify the upserted key/value.
    //
    // Using a learner (not a voter) for node 1 sidesteps election timing: a
    // learner cannot start an election when the leader disappears, so the
    // node's vote stays at the bootstrap value and our AppendRequest's vote
    // matches without bumping the term.

    let (log_index, tcs) = start_meta_node_cluster(btreeset![0], btreeset![1]).await?;
    assert_eq!(log_index, 5, "init=3 + add-node-1=2");

    let leader = tcs[0].meta_node();
    leader.stop().await?;

    let follower = tcs[1].meta_node();
    let mut client = tcs[1].raft_client().await?;

    // Bootstrap leaves the cluster's last log id at (term=1, node=0, index=5).
    // We extend the log with one new entry at index 6 written under the same
    // vote, and commit through that index so the learner applies it.
    let leader_vote = rpb::Vote {
        term: 1,
        node_id: 0,
        committed: true,
    };
    let prev_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 5,
    };
    let new_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 6,
    };

    let key = "v002-upsert-apply";
    let value = b"applied-value".to_vec();

    let entry = rpb::LogEntry {
        log_id: Some(new_log_id),
        proposed_at_ms: None,
        cmd: Some(rpb::log_entry::Cmd::UpsertKv(rpb::CmdUpsertKv {
            key: key.to_string(),
            seq: Some(rpb::MatchSeq { ge: true, value: 0 }),
            value: Some(value.clone()),
            expire_at: None,
            ttl_ms: None,
        })),
    };

    let append_req = rpb::AppendRequest {
        vote: Some(leader_vote),
        prev_log_id: Some(prev_log_id),
        entries: vec![entry],
        leader_commit: Some(new_log_id),
    };

    let resp = client.append_v002(stream::iter(vec![append_req])).await?;
    let first = resp.into_inner().next().await.unwrap()?;
    assert_eq!(first, rpb::AppendResponse {
        rejected_by: None,
        conflict_log_id: None,
        last_log_id: Some(new_log_id),
        conflict_hint: None,
    });

    // The AppendV002 response only confirms the entry was stored; apply happens
    // asynchronously. Wait for the learner's state machine to catch up.
    follower
        .raft
        .wait(timeout())
        .applied_index(Some(6), "learner applied UpsertKV via append_v002")
        .await?;

    let sm = follower.raft_store.get_state_machine();
    let got = sm.get_maybe_expired_kv(key).await?;
    let seq_v = got.unwrap_or_else(|| panic!("expected key {} after apply", key));
    assert_eq!(seq_v.data, value);

    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_append_v002_transaction() -> anyhow::Result<()> {
    // End-to-end check that AppendV002 round-trips `Cmd::Transaction` (the
    // legacy `TxnRequest` variant) through the follower's apply path. Like
    // `UpsertKV`, this oneof tag was silently dropped by the never-shipped
    // `AppendV001`.
    //
    // Setup mirrors `test_raft_service_append_v002_upsert_kv`: bootstrap a
    // voter+learner cluster, stop the leader, then drive the learner's apply
    // path directly via AppendV002.

    let (log_index, tcs) = start_meta_node_cluster(btreeset![0], btreeset![1]).await?;
    assert_eq!(log_index, 5, "init=3 + add-node-1=2");

    let leader = tcs[0].meta_node();
    leader.stop().await?;

    let follower = tcs[1].meta_node();
    let mut client = tcs[1].raft_client().await?;

    let leader_vote = rpb::Vote {
        term: 1,
        node_id: 0,
        committed: true,
    };
    let prev_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 5,
    };
    let new_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 6,
    };

    let key = "v002-txn-apply";
    let value = b"txn-applied-value".to_vec();

    // Empty conditions => trivially-true branch => `if_then` runs.
    let txn = TxnRequest::new(vec![], vec![TxnOp::put(key, value.clone())]);

    let entry = rpb::LogEntry {
        log_id: Some(new_log_id),
        proposed_at_ms: None,
        cmd: Some(rpb::log_entry::Cmd::Transaction(txn.into())),
    };

    let append_req = rpb::AppendRequest {
        vote: Some(leader_vote),
        prev_log_id: Some(prev_log_id),
        entries: vec![entry],
        leader_commit: Some(new_log_id),
    };

    let resp = client.append_v002(stream::iter(vec![append_req])).await?;
    let first = resp.into_inner().next().await.unwrap()?;
    assert_eq!(first, rpb::AppendResponse {
        rejected_by: None,
        conflict_log_id: None,
        last_log_id: Some(new_log_id),
        conflict_hint: None,
    });

    follower
        .raft
        .wait(timeout())
        .applied_index(Some(6), "learner applied Transaction via append_v002")
        .await?;

    let sm = follower.raft_store.get_state_machine();
    let got = sm.get_maybe_expired_kv(key).await?;
    let seq_v = got.unwrap_or_else(|| panic!("expected key {} after apply", key));
    assert_eq!(seq_v.data, value);

    Ok(())
}

/// A follower that receives `EnableCascade` and `PutCascadeKey` through
/// `AppendV002`, in the raft-log form of `KvTransactionRequest`, applies both.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_append_v002_kv_transaction() -> anyhow::Result<()> {
    // Setup mirrors `test_raft_service_append_v002_transaction`.
    let (log_index, tcs) = start_meta_node_cluster(btreeset![0], btreeset![1]).await?;
    assert_eq!(log_index, 5, "init=3 + add-node-1=2");

    let leader = tcs[0].meta_node();
    leader.stop().await?;

    let follower = tcs[1].meta_node();
    let mut client = tcs[1].raft_client().await?;

    let prev_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 5,
    };
    let new_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 6,
    };

    let ops = [
        kv_transaction::Operation::put("owner", b"ov".to_vec()),
        kv_transaction::Operation::enable_cascade("owner"),
        kv_transaction::Operation::put_cascade_key("a/b", b"tv".to_vec(), "owner"),
    ];
    let txn = kv_transaction::Transaction {
        branches: vec![kv_transaction::Branch::else_().then(ops)],
    };

    let entry = rpb::LogEntry {
        log_id: Some(new_log_id),
        proposed_at_ms: None,
        cmd: Some(rpb::log_entry::Cmd::KvTransaction(txn.into())),
    };

    let append_req = rpb::AppendRequest {
        vote: Some(rpb::Vote {
            term: 1,
            node_id: 0,
            committed: true,
        }),
        prev_log_id: Some(prev_log_id),
        entries: vec![entry],
        leader_commit: Some(new_log_id),
    };
    append_v002_ok(&mut client, append_req).await?;

    follower
        .raft
        .wait(timeout())
        .applied_index(Some(6), "learner applied the cascade ops via append_v002")
        .await?;

    let sm = follower.raft_store.get_state_machine();

    let owner = sm.get_maybe_expired_kv("owner").await?.unwrap();
    let owner_id = owner.seq;
    assert_eq!(owner.meta.unwrap().cascade_id, Some(owner_id));

    let target = sm.get_maybe_expired_kv("a/b").await?.unwrap();
    assert_eq!(target.data, b"tv".to_vec());
    assert_eq!(target.meta.unwrap().owner_cascade_id, Some(owner_id));

    let link = sm
        .get_maybe_expired_kv(&cascade::link_key(owner_id, "a/b"))
        .await?;
    assert_eq!(link.map(|l| l.data), Some(vec![]));

    Ok(())
}

/// Send one AppendV002 request and expect it to be accepted.
async fn append_v002_ok(
    client: &mut RaftServiceClient<Channel>,
    req: rpb::AppendRequest,
) -> anyhow::Result<()> {
    let resp = client.append_v002(stream::iter(vec![req])).await?;
    let first = resp.into_inner().next().await.unwrap()?;
    assert!(
        first.rejected_by.is_none() && first.conflict_log_id.is_none(),
        "{:?}",
        first
    );
    Ok(())
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_vote_v001_leadership_transfer() -> anyhow::Result<()> {
    // While the leader lease holds, a voter rejects an ordinary candidate but
    // grants one whose request names that leader in `leadership_transfer_from`.
    // This checks that VoteV001 delivers the field to openraft.

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);
    let mut client0 = tc0.raft_client().await?;

    // A heartbeat from node-1 at term 2 makes node-0 follow it and starts the
    // lease; node-0 holds logs up to index 3.
    let leader_vote = rpb::Vote {
        term: 2,
        node_id: 1,
        committed: true,
    };
    let last_log_id = rpb::LogId {
        term: 1,
        node_id: 0,
        index: 3,
    };
    let heartbeat = rpb::AppendRequest {
        vote: Some(leader_vote),
        prev_log_id: Some(last_log_id),
        entries: vec![],
        leader_commit: Some(last_log_id),
    };

    let candidate_vote = rpb::Vote {
        term: 3,
        node_id: 2,
        committed: false,
    };
    let vote_request = |leadership_transfer_from| rpb::VoteRequest {
        vote: Some(candidate_vote),
        last_log_id: Some(last_log_id),
        leadership_transfer_from,
    };

    info!("--- an ordinary candidate is rejected while the lease holds");
    {
        append_v002_ok(&mut client0, heartbeat.clone()).await?;
        let resp = client0.vote_v001(vote_request(None)).await?.into_inner();
        assert!(!resp.vote_granted);
        assert_eq!(resp.vote, Some(leader_vote));
    }

    info!("--- a candidate authorized by the leader is granted within the lease");
    {
        append_v002_ok(&mut client0, heartbeat).await?;
        let resp = client0
            .vote_v001(vote_request(Some(leader_vote)))
            .await?
            .into_inner();
        assert!(resp.vote_granted);
        assert_eq!(resp.vote, Some(candidate_vote));
    }

    Ok(())
}

/// Send a unary AppendEntries request and decode the reply.
async fn append_entries_unary(
    client: &mut RaftServiceClient<Channel>,
    req: AppendEntriesRequest,
) -> anyhow::Result<AppendEntriesResponse> {
    let reply = client
        .append_entries(GrpcHelper::encode_raft_request(&req)?)
        .await?;
    let resp = GrpcHelper::parse_raft_reply::<_, openraft::error::Infallible>(reply)??;
    Ok(resp)
}

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_raft_service_append_entries_unary() -> anyhow::Result<()> {
    // Peers without AppendV002 use the unary RPC. Openraft 0.10 returns an
    // AppendResult, which the service still encodes as AppendEntriesResponse.

    let (_nlog, mut tcs) = start_meta_node_cluster(btreeset![0], btreeset![]).await?;
    let tc0 = tcs.remove(0);
    let mut client0 = tc0.raft_client().await?;

    // node-1 at term 2 acts as leader; node-0 holds logs up to index 3.
    let leader_vote = Vote::new_committed(2, 1);
    let last_log_id = new_log_id(1, 0, 3);

    info!("--- heartbeat: success");
    {
        let req = AppendEntriesRequest {
            vote: leader_vote,
            prev_log_id: Some(last_log_id),
            entries: vec![],
            leader_commit: Some(last_log_id),
        };
        let resp = append_entries_unary(&mut client0, req).await?;
        assert_eq!(resp, AppendEntriesResponse::Success);
    }

    info!("--- missing prev_log_id: conflict");
    {
        let req = AppendEntriesRequest {
            vote: leader_vote,
            prev_log_id: Some(new_log_id(2, 1, 10)),
            entries: vec![],
            leader_commit: Some(last_log_id),
        };
        let resp = append_entries_unary(&mut client0, req).await?;
        assert_eq!(resp, AppendEntriesResponse::Conflict);
    }

    info!("--- stale vote: rejected with the higher vote");
    {
        let req = AppendEntriesRequest {
            vote: Vote::new(1, 0),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let resp = append_entries_unary(&mut client0, req).await?;
        assert_eq!(resp, AppendEntriesResponse::HigherVote(leader_vote));
    }

    Ok(())
}
