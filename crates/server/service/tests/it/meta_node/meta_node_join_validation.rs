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

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use databend_meta::message::ForwardRequest;
use databend_meta::message::ForwardRequestBody;
use databend_meta::message::JoinRequest;
use databend_meta::message::LeaveRequest;
use databend_meta::meta_service::MetaNode;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_types::Cmd;
use databend_meta_types::Endpoint;
use databend_meta_types::LogEntry;
use databend_meta_types::UpsertKV;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::NodeId;
use maplit::btreeset;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver;
use test_harness::test;
use tokio::net::TcpListener;
use tokio::time::sleep;

use crate::testing::meta_service_test_harness;
use crate::tests::meta_node::timeout;
use crate::tests::service::MetaSrvTestContext;

async fn boot_single_leader(
    tc: &mut MetaSrvTestContext<TokioRuntime>,
) -> anyhow::Result<Arc<MetaNode<TokioRuntime>>> {
    let mn = MetaNode::<TokioRuntime>::boot(&tc.config).await?;
    tc.meta_node = Some(mn.clone());

    mn.raft
        .wait(timeout())
        .state(ServerState::Leader, "leader started")
        .await?;

    Ok(mn)
}

async fn assert_cluster_writable(
    leader: &Arc<MetaNode<TokioRuntime>>,
    key: &str,
) -> anyhow::Result<()> {
    tokio::time::timeout(
        Duration::from_secs(5),
        leader.write(LogEntry::new(Cmd::UpsertKV(UpsertKV::update(
            key,
            key.as_bytes(),
        )))),
    )
    .await??;
    Ok(())
}

fn voters_of(mn: &MetaNode<TokioRuntime>) -> BTreeSet<NodeId> {
    mn.raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect()
}

fn member_ids_of(mn: &MetaNode<TokioRuntime>) -> BTreeSet<NodeId> {
    mn.raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .collect()
}

fn forward_join(join_req: JoinRequest) -> ForwardRequest<ForwardRequestBody> {
    ForwardRequest {
        forward_to_leader: 0,
        body: ForwardRequestBody::Join(join_req),
    }
}

/// Adding an unreachable voter to a 1-node cluster must fail before touching Raft state,
/// leaving quorum intact so writes, valid joins, and leaves continue working.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_unreachable_voter_without_breaking_quorum() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;

    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    // Pick a free port with nothing listening on it.
    let dead_port = {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        listener.local_addr()?.port()
    };
    let bad_node = Node::new(1, Endpoint::new("127.0.0.1", dead_port));

    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, bad_node)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );

    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0});
    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before,
        "unreachable join must not append any Raft log entries"
    );
    assert!(leader.get_node(&1).await.is_none());

    // Cluster remains healthy and writable.
    assert_cluster_writable(&leader, "after-unreachable-join").await?;

    // A valid node with the same id can now join and leave cleanly.
    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1.clone());

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node1 =
        Node::new(1, addr1).with_grpc_advertise_address(tc1.config.grpc.advertise_address());

    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1)))
        .await?;

    leader
        .raft
        .wait(timeout())
        .voter_ids(btreeset! {0, 1}, "valid node-1 joined")
        .await?;
    assert_cluster_writable(&leader, "after-valid-join").await?;

    leader
        .handle_forwardable_request(ForwardRequest {
            forward_to_leader: 0,
            body: ForwardRequestBody::Leave(LeaveRequest { node_id: 1 }),
        })
        .await?;

    leader
        .raft
        .wait(timeout())
        .voter_ids(btreeset! {0}, "node-1 left")
        .await?;
    assert!(leader.get_node(&1).await.is_none());

    Ok(())
}

/// Promoting an existing learner to voter must refuse while the learner is offline
/// (keeping the learner intact and quorum safe) and succeed once the learner is back online.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_refuses_offline_learner_promotion_and_promotes_when_online() -> anyhow::Result<()>
{
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    tc0.config.raft_config.heartbeat_interval = 200;
    let leader = boot_single_leader(&mut tc0).await?;

    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node1 =
        Node::new(1, addr1).with_grpc_advertise_address(tc1.config.grpc.advertise_address());

    // 1. Add node 1 as a live learner.
    leader
        .handle_forwardable_request(forward_join(
            JoinRequest::new(1, node1.clone()).with_role_learner(),
        ))
        .await?;
    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0, 1});

    // 2. Stop learner 1 so it becomes unreachable.
    mn1.stop().await?;
    drop(mn1);
    sleep(Duration::from_millis(500)).await;

    // 3. Attempting to promote the offline learner must fail without breaking quorum
    //    and without dropping the pre-existing learner record.
    let err = leader
        .handle_forwardable_request(forward_join(
            JoinRequest::new(1, node1.clone()).with_role_voter(),
        ))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );
    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0, 1});
    assert_cluster_writable(&leader, "while-learner-offline").await?;

    // 4. Bring learner 1 back online and promote it to voter.
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1.clone());

    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1).with_role_voter()))
        .await?;

    leader
        .raft
        .wait(timeout())
        .voter_ids(btreeset! {0, 1}, "learner 1 promoted to voter")
        .await?;
    mn1.raft
        .wait(timeout())
        .voter_ids(btreeset! {0, 1}, "node 1 sees itself as voter")
        .await?;
    assert_cluster_writable(&leader, "after-learner-promoted").await?;

    Ok(())
}

/// Joining a new node whose endpoint collides with an existing cluster member (directly or
/// through a hostname alias such as localhost vs 127.0.0.1) must be rejected before writing
/// to Raft so one physical server cannot hold two votes.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_duplicate_endpoint_and_alias() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;

    let leader_ep = tc0
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    // Exact duplicate of node 0's advertised endpoint.
    let dup_exact = Node::new(1, leader_ep.clone());
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, dup_exact)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("duplicate-endpoint"),
        "unexpected error: {}",
        err
    );

    // Loopback alias resolving to the same IP and port as node 0.
    let alias_host = if leader_ep.addr() == "127.0.0.1" {
        "localhost"
    } else {
        "127.0.0.1"
    };
    let dup_alias = Node::new(2, Endpoint::new(alias_host, leader_ep.port()));
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(2, dup_alias)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("duplicate-endpoint"),
        "unexpected error: {}",
        err
    );

    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0});
    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before
    );
    assert_cluster_writable(&leader, "after-duplicate-endpoint").await?;

    Ok(())
}

/// Invalid roles, malformed endpoints, and existing member IDs with a mismatched address
/// are rejected without mutating cluster state.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_invalid_requests_and_conflicting_existing_id() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;

    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1);

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node1 = Node::new(1, addr1.clone())
        .with_grpc_advertise_address(tc1.config.grpc.advertise_address());

    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1.clone())))
        .await?;
    leader
        .raft
        .wait(timeout())
        .voter_ids(btreeset! {0, 1}, "node-1 joined")
        .await?;

    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    // Invalid role.
    let mut bad_role = JoinRequest::new(2, Node::new(2, Endpoint::new("127.0.0.1", 28999)));
    bad_role.role = Some("observer".to_string());
    let err = leader
        .handle_forwardable_request(forward_join(bad_role))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("invalid-role"),
        "unexpected error: {}",
        err
    );

    // Invalid endpoint (port 0).
    let bad_ep = JoinRequest::new(2, Node::new(2, Endpoint::new("127.0.0.1", 0)));
    let err = leader
        .handle_forwardable_request(forward_join(bad_ep))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("invalid-endpoint"),
        "unexpected error: {}",
        err
    );

    // Existing member ID with a conflicting Raft endpoint.
    let wrong_addr_for_1 = Node::new(1, Endpoint::new("127.0.0.1", addr1.port() + 1));
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, wrong_addr_for_1)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("node-address-mismatch"),
        "unexpected error: {}",
        err
    );

    // Existing member ID with matching address stays idempotent.
    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1)))
        .await?;

    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before
    );
    assert_eq!(voters_of(&leader), btreeset! {0, 1});

    Ok(())
}

/// Overlapping join requests for the same previously absent node ID with different endpoints
/// must serialize and revalidate so the loser cannot overwrite the winner's admitted record.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_concurrent_conflicting_joins_same_id_do_not_overwrite_admitted_node()
-> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;

    let mut tc1_a = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1_a = MetaNode::<TokioRuntime>::open(&tc1_a.config.raft_config).await?;
    tc1_a.meta_node = Some(mn1_a);
    let addr_a = tc1_a
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node_a =
        Node::new(1, addr_a).with_grpc_advertise_address(tc1_a.config.grpc.advertise_address());

    let mut tc1_b = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1_b = MetaNode::<TokioRuntime>::open(&tc1_b.config.raft_config).await?;
    tc1_b.meta_node = Some(mn1_b);
    let addr_b = tc1_b
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node_b =
        Node::new(1, addr_b).with_grpc_advertise_address(tc1_b.config.grpc.advertise_address());

    let (res_a, res_b) = tokio::join!(
        leader.handle_forwardable_request(forward_join(JoinRequest::new(1, node_a.clone()))),
        leader.handle_forwardable_request(forward_join(JoinRequest::new(1, node_b.clone()))),
    );

    let winner = match (res_a, res_b) {
        (Ok(_), Err(err)) => {
            assert!(
                err.to_string().contains("node-address-mismatch"),
                "unexpected loser error: {}",
                err
            );
            node_a
        }
        (Err(err), Ok(_)) => {
            assert!(
                err.to_string().contains("node-address-mismatch"),
                "unexpected loser error: {}",
                err
            );
            node_b
        }
        (a, b) => panic!("expected exactly one winner and one conflict, got a={a:?}, b={b:?}"),
    };

    assert_eq!(leader.get_node(&1).await, Some(winner));
    assert_eq!(voters_of(&leader), btreeset! {0, 1});
    assert_cluster_writable(&leader, "after-concurrent-join-race").await?;

    Ok(())
}
