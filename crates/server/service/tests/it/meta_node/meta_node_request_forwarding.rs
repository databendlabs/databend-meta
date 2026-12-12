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

use std::sync::Arc;
use std::time::Duration;

use databend_meta::meta_service::MetaNode;
use databend_meta::meta_service::meta_leader::MetaLeader;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::UpsertKV;
use databend_meta_types::raft_types::ClientWriteError;
use databend_meta_types::raft_types::ForwardToLeader;
use maplit::btreeset;
use openraft::async_runtime::WatchReceiver;
use openraft::error::RaftError;
use test_harness::test;

use crate::testing::meta_service_test_harness;
use crate::tests::meta_node::start_meta_node_cluster;
use crate::tests::service::MetaSrvTestContext;

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_meta_node_forward_to_leader() -> anyhow::Result<()> {
    // - Start a leader, 2 followers and a non-voter;
    // - Write to the raft node on the leader, expect Ok.
    // - Write to the raft node on the non-leader, expect ForwardToLeader error.

    let (mut _nlog, tcs) = start_meta_node_cluster(btreeset![0, 1, 2], btreeset![3]).await?;
    let all = test_context_nodes(&tcs);

    let leader_id = all[0]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .unwrap();

    // test writing to leader and non-leader
    let key = "t-non-leader-write";
    for id in [0u64, 1, 2, 3] {
        let mn = &all[id as usize];
        let maybe_leader = MetaLeader::new(mn);
        let rst = maybe_leader
            .write(LogEntry::new(Cmd::UpsertKV(UpsertKV::update(
                key,
                key.as_bytes(),
            ))))
            .await;

        if id == leader_id {
            assert!(rst.is_ok());
        } else {
            assert!(rst.is_err());
            let e = rst.unwrap_err();
            match e {
                RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
                    leader_id: forward_leader_id,
                    ..
                })) => {
                    assert_eq!(Some(leader_id), forward_leader_id);
                }
                _ => {
                    panic!("expect MetaRaftError::ForwardToLeader")
                }
            }
        }
    }

    Ok(())
}

/// `get_leader()` returns `None` at its 2 s deadline when no leader appears,
/// even if the raft metrics of the node never change.
///
/// This node is not initialized: it knows no leader, and nothing contacts it,
/// so its metrics stay the same. A `get_leader()` that checks the deadline
/// only after a metrics change never returns here.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_meta_node_get_leader_times_out_when_metrics_do_not_change() -> anyhow::Result<()> {
    let mut tc = MetaSrvTestContext::<TokioRuntime>::new(0);
    let mn = MetaNode::<TokioRuntime>::open(&tc.config.raft_config).await?;
    tc.meta_node = Some(mn.clone());

    let res = tokio::time::timeout(Duration::from_secs(10), mn.get_leader()).await;
    let leader = res.expect("get_leader() returns by its 2 s deadline")?;

    assert_eq!(None, leader);

    Ok(())
}

fn test_context_nodes(
    tcs: &[MetaSrvTestContext<TokioRuntime>],
) -> Vec<Arc<MetaNode<TokioRuntime>>> {
    tcs.iter().map(|tc| tc.meta_node()).collect::<Vec<_>>()
}
