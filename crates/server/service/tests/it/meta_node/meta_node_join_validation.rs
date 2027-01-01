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
use std::time::Instant;

use databend_meta::message::ForwardRequest;
use databend_meta::message::ForwardRequestBody;
use databend_meta::message::JoinRequest;
use databend_meta::message::LeaveRequest;
use databend_meta::meta_service::MetaNode;
use databend_meta::meta_service::RaftServiceImpl;
use databend_meta_raft_config::Secret;
use databend_meta_raft_types::protobuf as rpb;
use databend_meta_raft_types::protobuf::InstallEntryV004;
use databend_meta_raft_types::protobuf::InstallSnapshotResponseV004;
use databend_meta_raft_types::protobuf::RaftJsonReply;
use databend_meta_raft_types::protobuf::RaftJsonRequest;
use databend_meta_raft_types::protobuf::RaftStreamItem;
use databend_meta_raft_types::protobuf::SnapshotChunkRequestV003;
use databend_meta_raft_types::protobuf::SnapshotResponseV003;
use databend_meta_raft_types::protobuf::raft_service_server::RaftService;
use databend_meta_raft_types::protobuf::raft_service_server::RaftServiceServer;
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
use tokio::sync::oneshot;
use tokio::time::sleep;

use crate::testing::meta_service_test_harness;
use crate::tests::meta_node::timeout;
use crate::tests::service::MetaSrvTestContext;
use crate::tests::start_metasrv_with_context;
use crate::tests::tls_constants::TEST_CA_CERT;
use crate::tests::tls_constants::TEST_SERVER_CERT;
use crate::tests::tls_constants::TEST_SERVER_KEY;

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

/// Peers that reject the leader's Raft shared secret or expose a non-Raft service on the
/// advertised endpoint must fail the authenticated `RaftService` probe before mutating Raft.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_unauthenticated_and_non_raft_endpoints() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    tc0.config.raft_config.raft_secret = Some(Secret::new("leader-secret"));
    tc0.config.raft_config.raft_accepted_secrets = vec![Secret::new("leader-secret")];
    tc0.config.raft_config.raft_secret_strict = Some(false);
    start_metasrv_with_context(&mut tc0).await?;

    let leader = tc0
        .grpc_srv
        .as_ref()
        .unwrap()
        .get_meta_handle()
        .get_meta_node()
        .await?;
    leader
        .raft
        .wait(timeout())
        .state(ServerState::Leader, "leader started")
        .await?;
    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    // 1. Strict peer that refuses the leader's secret.
    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    tc1.config.raft_config.raft_secret = Some(Secret::new("different-secret"));
    tc1.config.raft_config.raft_accepted_secrets = vec![Secret::new("different-secret")];
    tc1.config.raft_config.raft_secret_strict = Some(true);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1);

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, Node::new(1, addr1))))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );
    assert!(leader.get_node(&1).await.is_none());

    // 2. Live gRPC port that serves client `MetaService`, not `RaftService`.
    let non_raft_ep = Endpoint::parse(&tc0.config.grpc.api_address().unwrap())?;
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(2, Node::new(2, non_raft_ep))))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );
    assert!(leader.get_node(&2).await.is_none());

    // 3. Stub `RaftService` endpoint returning an OK reply with empty/malformed `data`.
    let mut tc3 = MetaSrvTestContext::<TokioRuntime>::new(3);
    tc3.config.raft_config.raft_secret = Some(Secret::new("leader-secret"));
    tc3.config.raft_config.raft_accepted_secrets = vec![Secret::new("leader-secret")];
    let mn3 = MetaNode::<TokioRuntime>::open(&tc3.config.raft_config).await?;
    tc3.meta_node = Some(mn3.clone());

    let stub_listener = TcpListener::bind("127.0.0.1:0").await?;
    let stub_ep = Endpoint::new("127.0.0.1", stub_listener.local_addr()?.port());
    let (stub_stop_tx, stub_stop_rx) = oneshot::channel::<()>();
    let stub_incoming = tokio_stream::wrappers::TcpListenerStream::new(stub_listener);
    let stub_svc = RaftServiceServer::new(PreChangeRaftService {
        inner: RaftServiceImpl::create(mn3.clone()),
        malformed_probe_reply: true,
    });
    let stub_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(stub_svc)
            .serve_with_incoming_shutdown(stub_incoming, async {
                let _ = stub_stop_rx.await;
            })
            .await;
    });

    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(3, Node::new(3, stub_ep))))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable")
            && err.to_string().contains("invalid raft Vote probe reply"),
        "unexpected error: {}",
        err
    );
    assert!(leader.get_node(&3).await.is_none());

    mn3.stop().await?;
    let _ = stub_stop_tx.send(());
    let _ = stub_task.await;

    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0});
    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before
    );
    assert_cluster_writable(&leader, "after-auth-and-service-rejections").await?;

    Ok(())
}

/// TLS certificate/domain verification failures and stalled TLS handshakes must be rejected
/// within a bounded timeout before any Raft state changes.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_tls_mismatch_and_stalled_handshake() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    tc0.config.raft_config.raft_tls_client_root_ca_cert = Some(TEST_CA_CERT.to_string());
    tc0.config.raft_config.raft_tls_client_domain_name =
        Some("a-name-the-certificate-does-not-carry".to_string());
    let leader = boot_single_leader(&mut tc0).await?;

    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    // 1. Peer serving a valid TLS cert for TEST_CN_NAME fails leader's domain check.
    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    tc1.config.raft_config.raft_tls_server_cert = Some(TEST_SERVER_CERT.to_string());
    tc1.config.raft_config.raft_tls_server_key = Some(TEST_SERVER_KEY.to_string());
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1);

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let tls_addr1 = tc1.config.raft_config.raft_tls_advertise_host_string();
    let node1 = Node::new(1, addr1).with_raft_tls_advertise_address(tls_addr1);

    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );
    assert!(leader.get_node(&1).await.is_none());

    // 2. Listener that accepts TCP connections and stalls without completing the TLS handshake.
    let stalled_listener = TcpListener::bind("127.0.0.1:0").await?;
    let stalled_port = stalled_listener.local_addr()?.port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let accept_handle = tokio::spawn(async move {
        let mut held_sockets = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                res = stalled_listener.accept() => {
                    if let Ok((sock, _)) = res {
                        held_sockets.push(sock);
                    } else {
                        break;
                    }
                }
            }
        }
    });

    let stalled_ep = Endpoint::new("127.0.0.1", stalled_port);
    let stalled_node =
        Node::new(2, stalled_ep.clone()).with_raft_tls_advertise_address(Some(stalled_ep));

    let started = Instant::now();
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(2, stalled_node)))
        .await
        .unwrap_err();
    let elapsed = started.elapsed();

    let _ = stop_tx.send(());
    let _ = accept_handle.await;

    assert!(
        err.to_string().contains("peer-connect-timeout"),
        "unexpected error: {}",
        err
    );
    assert!(
        elapsed < Duration::from_secs(8),
        "stalled TLS probe took too long: {:?}",
        elapsed
    );
    assert!(leader.get_node(&2).await.is_none());
    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0});
    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before
    );
    assert_cluster_writable(&leader, "after-tls-rejections").await?;

    Ok(())
}

/// A peer whose gRPC Raft listener is still open after its `RaftCore` has stopped must fail
/// `probe_peer()` (and direct local `Ping`) so it cannot be admitted or promoted.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_rejects_peer_with_stopped_raft_core_and_live_listener() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;
    let log_before = leader.raft.metrics().borrow_watched().last_log_index;

    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1.clone());

    // Shut down RaftCore directly without stopping `mn1`'s gRPC listeners.
    mn1.raft.shutdown().await?;

    // Local Ping on the still-open Raft listener must also fail once RaftCore has stopped.
    assert!(tc1.assert_raft_server_connection().await.is_err());

    let addr1 = tc1
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let err = leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, Node::new(1, addr1))))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("peer-unreachable"),
        "unexpected error: {}",
        err
    );

    assert!(leader.get_node(&1).await.is_none());
    assert_eq!(voters_of(&leader), btreeset! {0});
    assert_eq!(member_ids_of(&leader), btreeset! {0});
    assert_eq!(
        leader.raft.metrics().borrow_watched().last_log_index,
        log_before
    );
    assert_cluster_writable(&leader, "after-stopped-raft-core-rejection").await?;

    Ok(())
}

/// Simulates a pre-change `RaftService` peer whose `forward(Ping)` routes through
/// `handle_forwardable_request` (blocking ~6s on leader discovery before joining) while
/// serving `vote`, `append_entries`, and replication RPCs normally (unless
/// `malformed_probe_reply` is enabled to simulate a misconfigured stub returning empty `data`).
struct PreChangeRaftService {
    inner: RaftServiceImpl<TokioRuntime>,
    malformed_probe_reply: bool,
}

#[tonic::async_trait]
impl RaftService for PreChangeRaftService {
    async fn forward(
        &self,
        request: tonic::Request<RaftJsonRequest>,
    ) -> Result<tonic::Response<RaftJsonReply>, tonic::Status> {
        let forward_req = ForwardRequest::<ForwardRequestBody>::try_from(request.into_inner())?;
        let (_ep, resp) = self
            .inner
            .meta_node
            .handle_forwardable_request(forward_req)
            .await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        Ok(tonic::Response::new(RaftJsonReply::from(resp)))
    }

    type KvReadV1Stream = tonic::codegen::BoxStream<RaftStreamItem>;

    async fn kv_read_v1(
        &self,
        request: tonic::Request<RaftJsonRequest>,
    ) -> Result<tonic::Response<Self::KvReadV1Stream>, tonic::Status> {
        self.inner.kv_read_v1(request).await
    }

    async fn append_entries(
        &self,
        request: tonic::Request<RaftJsonRequest>,
    ) -> Result<tonic::Response<RaftJsonReply>, tonic::Status> {
        if self.malformed_probe_reply {
            return Ok(tonic::Response::new(RaftJsonReply {
                data: String::new(),
                error: String::new(),
            }));
        }
        self.inner.append_entries(request).await
    }

    async fn install_snapshot_v003(
        &self,
        request: tonic::Request<tonic::Streaming<SnapshotChunkRequestV003>>,
    ) -> Result<tonic::Response<SnapshotResponseV003>, tonic::Status> {
        self.inner.install_snapshot_v003(request).await
    }

    async fn install_snapshot_v004(
        &self,
        request: tonic::Request<tonic::Streaming<InstallEntryV004>>,
    ) -> Result<tonic::Response<InstallSnapshotResponseV004>, tonic::Status> {
        self.inner.install_snapshot_v004(request).await
    }

    async fn vote(
        &self,
        request: tonic::Request<RaftJsonRequest>,
    ) -> Result<tonic::Response<RaftJsonReply>, tonic::Status> {
        if self.malformed_probe_reply {
            return Ok(tonic::Response::new(RaftJsonReply {
                data: String::new(),
                error: String::new(),
            }));
        }
        self.inner.vote(request).await
    }

    async fn vote_v001(
        &self,
        request: tonic::Request<rpb::VoteRequest>,
    ) -> Result<tonic::Response<rpb::VoteResponse>, tonic::Status> {
        self.inner.vote_v001(request).await
    }

    type AppendV002Stream = tonic::codegen::BoxStream<rpb::AppendResponse>;

    async fn append_v002(
        &self,
        request: tonic::Request<tonic::Streaming<rpb::AppendRequest>>,
    ) -> Result<tonic::Response<Self::AppendV002Stream>, tonic::Status> {
        self.inner.append_v002(request).await
    }

    async fn transfer_leader(
        &self,
        request: tonic::Request<rpb::TransferLeaderRequest>,
    ) -> Result<tonic::Response<rpb::RaftEmpty>, tonic::Status> {
        self.inner.transfer_leader(request).await
    }

    async fn transfer_leader_v001(
        &self,
        request: tonic::Request<rpb::TransferLeaderRequest>,
    ) -> Result<tonic::Response<rpb::TransferLeaderResponse>, tonic::Status> {
        self.inner.transfer_leader_v001(request).await
    }
}

/// Joining a healthy pre-change peer whose unjoined `forward(Ping)` stalls in ~6s leader
/// discovery must succeed cleanly via the backward-compatible `AppendEntries` probe.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_admits_pre_change_peer_whose_ping_waits_for_leader() -> anyhow::Result<()> {
    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let leader = boot_single_leader(&mut tc0).await?;

    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let mn1 = MetaNode::<TokioRuntime>::open(&tc1.config.raft_config).await?;
    tc1.meta_node = Some(mn1.clone());

    let legacy_listener = TcpListener::bind("127.0.0.1:0").await?;
    let legacy_addr = legacy_listener.local_addr()?;
    let legacy_ep = Endpoint::new("127.0.0.1", legacy_addr.port());
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    let incoming = tokio_stream::wrappers::TcpListenerStream::new(legacy_listener);
    let svc = RaftServiceServer::new(PreChangeRaftService {
        inner: RaftServiceImpl::create(mn1.clone()),
        malformed_probe_reply: false,
    });
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stop_rx.await;
            })
            .await;
    });

    let started = Instant::now();
    let node1 =
        Node::new(1, legacy_ep).with_grpc_advertise_address(tc1.config.grpc.advertise_address());
    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(1, node1.clone())))
        .await?;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "join against pre-change peer took {:?} (expected < 3s)",
        elapsed
    );

    assert_eq!(leader.get_node(&1).await, Some(node1));
    assert_eq!(voters_of(&leader), btreeset! {0, 1});
    mn1.raft
        .wait(timeout())
        .current_leader(0, "pre-change node-1 replicated from leader")
        .await?;
    assert_cluster_writable(&leader, "after-pre-change-peer-join").await?;

    // Stop both nodes first so the leader's active `append_v002` replication stream
    // closes cleanly before awaiting graceful shutdown of the mock Raft server.
    leader.stop().await?;
    mn1.stop().await?;
    let _ = stop_tx.send(());
    let _ = server_task.await;
    Ok(())
}

/// Regression test: a nonzero leader admitting pristine node `0` (whose initial uncommitted
/// vote is `Vote::new(0, 0)`) must probe liveness cleanly without triggering OpenRaft's
/// `following_handler` committed-vote assertion.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_join_nonzero_leader_admits_pristine_node_zero() -> anyhow::Result<()> {
    let mut tc1 = MetaSrvTestContext::<TokioRuntime>::new(1);
    let leader = boot_single_leader(&mut tc1).await?;

    let mut tc0 = MetaSrvTestContext::<TokioRuntime>::new(0);
    let mn0 = MetaNode::<TokioRuntime>::open(&tc0.config.raft_config).await?;
    tc0.meta_node = Some(mn0.clone());

    let addr0 = tc0
        .config
        .raft_config
        .raft_api_addr::<TokioRuntime>()
        .await?;
    let node0 =
        Node::new(0, addr0).with_grpc_advertise_address(tc0.config.grpc.advertise_address());

    leader
        .handle_forwardable_request(forward_join(JoinRequest::new(0, node0.clone())))
        .await?;

    assert_eq!(leader.get_node(&0).await, Some(node0));
    assert_eq!(voters_of(&leader), btreeset! {0, 1});
    mn0.raft
        .wait(timeout())
        .current_leader(1, "pristine node-0 replicated from leader-1")
        .await?;
    assert_cluster_writable(&leader, "after-nonzero-leader-admits-node-0").await?;

    Ok(())
}
