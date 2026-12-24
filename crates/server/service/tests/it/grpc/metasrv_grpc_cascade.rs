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

//! Cascade operations through the gRPC API of a three-node cluster: the
//! `cascade_key` switch, and binding, rebinding, renewing, deleting and
//! expiring owners on a real server.

use std::sync::Arc;
use std::time::Duration;

use databend_meta::meta_node::meta_node::MetaNode;
use databend_meta_client::ClientHandle;
use databend_meta_client::types::MetaClientError;
use databend_meta_client::types::MetaError;
use databend_meta_kvapi::KvApiExt;
use databend_meta_proto::protobuf as pb;
use databend_meta_raft_config::StateMachineFeature;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::cascade;
use log::info;
use openraft::async_runtime::WatchReceiver as _;
use test_harness::test;
use tokio::time::sleep;
use tonic::Code;

use crate::testing::meta_service_test_harness;
use crate::tests::service::MetaSrvTestContext;
use crate::tests::service::make_grpc_client;
use crate::tests::service::start_metasrv_cluster;
use crate::tests::start_metasrv_with_context;

type Ctx = MetaSrvTestContext<TokioRuntime>;

/// With `cascade_key` off, both transaction RPCs refuse each cascade
/// operation with `FailedPrecondition`, on the leader and, for `Transaction`,
/// on a follower before it forwards the request. An invalid cascade operation
/// is `InvalidArgument` either way. No refused request enters the log.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_refused_while_disabled() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    let leader = meta_node(&tcs[0]).await;

    let leader_client_handle = handle(&tcs[0])?;
    let mut leader_client = leader_client_handle.make_established_client().await?;
    leader_client
        .transaction(pb::TxnRequest::new(vec![], vec![pb::TxnOp::put(
            "o",
            b("ov"),
        )]))
        .await?;
    let last_log = last_log_index(&leader);

    let cascade_ops = [
        pb::TxnOp::enable_cascade("o"),
        pb::TxnOp::put_cascade_key("t", b("tv"), "o"),
        pb::TxnOp::put_sequential("q/", "q_seq", b("g")).with_owner("o"),
    ];

    for tc in &tcs[..2] {
        let id = tc.config.raft_config.id;
        let c_handle = handle(tc)?;
        let mut c = c_handle.make_established_client().await?;

        for op in &cascade_ops {
            info!("--- Transaction with {op} to node {id}");
            let txn = pb::TxnRequest::new(vec![], vec![pb::TxnOp::put("x", b("xv")), op.clone()]);
            let status = c.transaction(txn).await.unwrap_err();
            assert_eq!(status.code(), Code::FailedPrecondition, "{id}: {status}");
            assert!(status.message().contains("cascade_key"), "{status}");
        }

        let invalid = pb::TxnOp::enable_cascade("__fd_cascade/1/o");
        let status = c.transaction(txn_of([invalid])).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{id}: {status}");
    }

    for op in &cascade_ops {
        info!("--- KvTransaction with {op} to the leader");
        let status = leader_client.kv_transaction(kv_txn_of([op.clone()])).await;
        let status = status.unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    }
    let invalid = pb::TxnOp::put_cascade_key("t", b("tv"), "");
    let status = leader_client.kv_transaction(kv_txn_of([invalid])).await;
    assert_eq!(status.unwrap_err().code(), Code::InvalidArgument);

    info!("--- through ClientHandle, a refusal is MetaClientError::FailedPrecondition");
    let refused = |e: &MetaError| match e {
        MetaError::ClientError(MetaClientError::FailedPrecondition(f)) => {
            f.message().contains("cascade_key")
        }
        _ => false,
    };
    let txn = txn_of([pb::TxnOp::enable_cascade("o")]);
    let err = leader_client_handle.transaction(txn).await.unwrap_err();
    assert!(refused(&err), "{err}");
    let kv_txn = kv_txn_of([pb::TxnOp::enable_cascade("o")]);
    let err = leader_client_handle
        .transaction_v2(kv_txn)
        .await
        .unwrap_err();
    assert!(refused(&err), "{err}");

    assert_eq!(last_log_index(&leader), last_log);
    for key in ["x", "t", "q_seq"] {
        assert_eq!(sm_get(&tcs[0], key).await?, None, "{key}");
    }

    Ok(())
}

/// With `cascade_key` on, both RPCs bind, rebind and generate bound keys; an
/// upsert that renews the owner keeps its cascade; deleting the owner deletes
/// what is still bound to it. Every node holds the same records, and so does
/// every node after the cluster restarts.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_on_a_cluster() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    enable_cascade_key(&tcs).await?;

    // Send through a follower, which forwards `Transaction` to the leader.
    let follower_client_handle = handle(&tcs[1])?;
    let mut follower_client = follower_client_handle.make_established_client().await?;
    let leader_client_handle = handle(&tcs[0])?;
    let mut leader_client = leader_client_handle.make_established_client().await?;

    info!("--- create two owners and bind through both RPCs");
    let follower_reply = follower_client
        .transaction(txn_of([
            pb::TxnOp::put("o", b("ov")),
            pb::TxnOp::enable_cascade("o"),
            pb::TxnOp::put("o2", b("ov2")),
            pb::TxnOp::enable_cascade("o2"),
            pb::TxnOp::put_cascade_key("t1", b("v1"), "o"),
        ]))
        .await?
        .into_inner();
    let reply = leader_client
        .kv_transaction(kv_txn_of([
            pb::TxnOp::put_cascade_key("t2", b("v2"), "o"),
            pb::TxnOp::put_sequential("q/", "q_seq", b("g")).with_owner("o"),
        ]))
        .await?
        .into_inner();
    let id = owned_id(&tcs[0], "o").await?;
    let id2 = owned_id(&tcs[0], "o2").await?;
    let Some(pb::txn_op_response::Response::Put(put)) = &reply.responses[1].response else {
        panic!("expected a put response: {reply:?}");
    };
    let generated = put.key.clone();
    assert!(generated.starts_with("q/"), "{generated}");
    assert_eq!(owner_of(&tcs[0], &generated).await?, Some(id));

    info!("--- replies that return through the follower carry both ids");
    let put_ids = |i: usize| ids_of(put_current(&follower_reply.responses[i]));
    assert_eq!(put_ids(1), (Some(id), None), "EnableCascade(o)");
    assert_eq!(put_ids(3), (Some(id2), None), "EnableCascade(o2)");
    assert_eq!(put_ids(4), (None, Some(id)), "PutCascadeKey(t1)");

    let get_reply = follower_client
        .transaction(txn_of([pb::TxnOp::get("o"), pb::TxnOp::get("t1")]))
        .await?
        .into_inner();
    let get_ids = |i: usize| ids_of(get_value(&get_reply.responses[i]));
    assert_eq!(get_ids(0), (Some(id), None), "Get(o)");
    assert_eq!(get_ids(1), (None, Some(id)), "Get(t1)");

    info!("--- rebind t2 to o2");
    follower_client
        .transaction(txn_of([pb::TxnOp::put_cascade_key("t2", b("v2b"), "o2")]))
        .await?;
    assert_eq!(owner_of(&tcs[0], "t2").await?, Some(id2));

    info!("--- renew the owner with an upsert that has no cascade fields");
    let kv_client = handle(&tcs[1])?;
    kv_client
        .upsert_kv(UpsertKV::update("o", b"ov-renewed"))
        .await?;
    assert_eq!(owned_id(&tcs[0], "o").await?, id);
    assert_eq!(owner_of(&tcs[0], "t1").await?, Some(id));

    let all_keys = [
        s("o"),
        s("o2"),
        s("t1"),
        s("t2"),
        generated.clone(),
        cascade::link_key(id, "t1"),
        cascade::link_key(id, &generated),
        cascade::link_key(id2, "t2"),
    ];
    assert_nodes_agree(&tcs, &all_keys).await?;

    info!("--- restart the cluster");
    let tcs = restart(tcs).await?;
    assert_nodes_agree(&tcs, &all_keys).await?;
    let sys_data = tcs[0].grpc_srv.as_ref().unwrap().get_meta_handle();
    let sys_data = sys_data.handle_get_sys_data().await?;
    assert!(sys_data.feature_enabled(&StateMachineFeature::CascadeKey.to_string()));

    info!("--- delete the owner after the restart");
    let c_handle = handle(&tcs[1])?;
    let mut c = c_handle.make_established_client().await?;
    c.transaction(txn_of([pb::TxnOp::delete("o")])).await?;
    for key in [
        s("o"),
        s("t1"),
        generated.clone(),
        cascade::link_key(id, "t1"),
    ] {
        assert_eq!(sm_get(&tcs[0], &key).await?, None, "{key}");
    }
    assert_eq!(owner_of(&tcs[0], "t2").await?, Some(id2));
    assert_nodes_agree(&tcs, &all_keys).await?;

    Ok(())
}

/// An owner that expires takes all its targets with it on every node, at the
/// first log applied after its expiry: the targets the client named, the key
/// that `PutSequential` generated, and the target of a target that owns a
/// cascade too, each with its link. The counter of `PutSequential` stays.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_owner_ttl() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    enable_cascade_key(&tcs).await?;

    let c_handle = handle(&tcs[0])?;
    let mut c = c_handle.make_established_client().await?;
    let ttl = Some(Duration::from_secs(2));
    let reply = c
        .transaction(txn_of([
            pb::TxnOp::put_with_ttl("e", b("ev"), ttl),
            pb::TxnOp::enable_cascade("e"),
            pb::TxnOp::put_cascade_key("et", b("tv"), "e"),
            pb::TxnOp::put_cascade_key("a/et2", b("tv"), "e"),
            pb::TxnOp::put_sequential("q/", "q_seq", b("g")).with_owner("e"),
            pb::TxnOp::enable_cascade("et"),
            pb::TxnOp::put_cascade_key("et3", b("tv"), "et"),
        ]))
        .await?
        .into_inner();
    let Some(pb::txn_op_response::Response::Put(put)) = &reply.responses[4].response else {
        panic!("expected a put response: {reply:?}");
    };
    let generated = put.key.clone();
    assert!(generated.starts_with("q/"), "{generated}");

    let id = owned_id(&tcs[0], "e").await?;
    let et_id = owned_id(&tcs[0], "et").await?;
    assert_eq!(owner_of(&tcs[0], "et3").await?, Some(et_id));

    let mut gone = vec![s("e"), s("et3"), cascade::link_key(et_id, "et3")];
    for t in [s("et"), s("a/et2"), generated] {
        assert_eq!(owner_of(&tcs[0], &t).await?, Some(id), "{t}");
        gone.push(cascade::link_key(id, &t));
        gone.push(t);
    }

    sleep(Duration::from_secs(3)).await;

    info!("--- with no later write, the expired owner reads as absent");
    let kv_client = handle(&tcs[0])?;
    assert_eq!(kv_client.get_kv("e").await?, None);

    info!("--- the next log cleans the owner and every key bound to it");
    kv_client.upsert_kv(UpsertKV::update("other", b"v")).await?;
    let kept = [s("q_seq"), s("other")];
    let keys: Vec<String> = gone.iter().chain(&kept).cloned().collect();
    assert_nodes_agree(&tcs, &keys).await?;
    for key in &gone {
        assert_eq!(sm_get(&tcs[0], key).await?, None, "{key}");
    }
    for key in &kept {
        assert!(sm_get(&tcs[0], key).await?.is_some(), "{key}");
    }

    Ok(())
}

/// A key that a version before cascades let a client write under
/// `__fd_cascade/` makes enabling `cascade_key` fail, so cleanup never takes
/// it for a link. The switch stays off.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_enable_refused_with_keys_under_prefix() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    let leader = meta_node(&tcs[0]).await;

    // Written to the log directly, as an older version accepted it from a
    // client; this version refuses it over gRPC.
    let stale = UpsertKV::update("__fd_cascade/7/legacy", b"user data");
    leader.write(LogEntry::new(Cmd::UpsertKV(stale))).await?;

    let err = leader
        .set_feature(StateMachineFeature::CascadeKey, true)
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("__fd_cascade/7/legacy"), "{msg}");

    let handle = tcs[0].grpc_srv.as_ref().unwrap().get_meta_handle();
    let sys_data = handle.handle_get_sys_data().await?;
    assert!(!sys_data.feature_enabled(&StateMachineFeature::CascadeKey.to_string()));
    assert!(sm_get(&tcs[0], "__fd_cascade/7/legacy").await?.is_some());

    Ok(())
}

/// Once the switch was on, every key under `__fd_cascade/` is a link, so
/// `cascade_key` can be enabled again while cascades exist: while it is on,
/// and after it was turned off. A link whose target expired, but which no
/// log has cleaned up yet, passes too.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_cascade_enable_again_with_links() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    enable_cascade_key(&tcs).await?;
    let leader = meta_node(&tcs[0]).await;

    let c_handle = handle(&tcs[0])?;
    let mut c = c_handle.make_established_client().await?;
    let ttl = Some(Duration::from_secs(1));
    c.transaction(txn_of([
        pb::TxnOp::put("o", b("ov")),
        pb::TxnOp::enable_cascade("o"),
        pb::TxnOp::put_cascade_key("t", b("tv"), "o"),
        pb::TxnOp::put_cascade_key("te", b("tv"), "o").with_ttl(ttl),
    ]))
    .await?;
    let id = owned_id(&tcs[0], "o").await?;

    info!("--- enable while the switch is on");
    leader
        .set_feature(StateMachineFeature::CascadeKey, true)
        .await?;

    info!("--- turn the switch off, then let `te` expire with no log after it");
    leader
        .set_feature(StateMachineFeature::CascadeKey, false)
        .await?;
    sleep(Duration::from_secs(2)).await;
    assert!(
        sm_get(&tcs[0], &cascade::link_key(id, "te"))
            .await?
            .is_some()
    );

    info!("--- enable again: cascade operations work");
    enable_cascade_key(&tcs).await?;
    c.transaction(txn_of([pb::TxnOp::put_cascade_key("t2", b("tv"), "o")]))
        .await?;
    assert_eq!(owner_of(&tcs[0], "t2").await?, Some(id));

    Ok(())
}

/// Checks that all nodes hold the same record for each key, once every node
/// applied what the leader applied.
async fn assert_nodes_agree(tcs: &[Ctx], keys: &[String]) -> anyhow::Result<()> {
    wait_for_leader_applied(tcs).await?;

    for key in keys {
        let want = sm_get(&tcs[0], key).await?;
        for tc in &tcs[1..] {
            let got = sm_get(tc, key).await?;
            assert_eq!(got, want, "node {}: {key}", tc.config.raft_config.id);
        }
    }
    Ok(())
}

/// Waits until every node applied the last log the leader's state machine
/// applied.
///
/// The index comes from the state machine, not from the `last_applied`
/// metric: the state machine commits and replies before raft publishes the
/// metric, so the metric can be one log behind a write just acknowledged.
async fn wait_for_leader_applied(tcs: &[Ctx]) -> anyhow::Result<()> {
    let sm = meta_node(&tcs[0]).await.raft_store.get_state_machine();
    let last = sm.sys_data().last_applied_ref().map(|l| l.index);

    for tc in tcs {
        let mn = meta_node(tc).await;
        mn.raft
            .wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(last, "applied the leader's last log")
            .await?;
    }
    Ok(())
}

/// Turns `cascade_key` on through the leader and waits until every node
/// applied it: a node reads the switch from its own state machine, so a
/// follower that has not applied it yet still refuses cascade operations.
async fn enable_cascade_key(tcs: &[Ctx]) -> anyhow::Result<()> {
    let leader = meta_node(&tcs[0]).await;
    leader
        .set_feature(StateMachineFeature::CascadeKey, true)
        .await?;
    wait_for_leader_applied(tcs).await
}

async fn restart(tcs: Vec<Ctx>) -> anyhow::Result<Vec<Ctx>> {
    let mut stopped = vec![];
    for mut tc in tcs {
        let mut srv = tc.grpc_srv.take().unwrap();
        srv.do_stop(None).await;
        stopped.push(tc);
    }
    sleep(Duration::from_secs(1)).await;

    let mut tcs = vec![];
    for mut tc in stopped {
        start_metasrv_with_context::<TokioRuntime>(&mut tc).await?;
        tcs.push(tc);
    }
    for tc in &tcs {
        let handle = tc.grpc_srv.as_ref().unwrap().get_meta_handle();
        handle
            .handle_raft_metrics_wait(Some(Duration::from_secs(30)))
            .await?
            .metrics(|m| m.current_leader.is_some(), "a leader is observed")
            .await?;
    }
    Ok(tcs)
}

async fn meta_node(tc: &Ctx) -> Arc<MetaNode<TokioRuntime>> {
    let handle = tc.grpc_srv.as_ref().unwrap().get_meta_handle();
    handle.get_meta_node().await.unwrap()
}

fn handle(tc: &Ctx) -> anyhow::Result<Arc<ClientHandle<TokioRuntime>>> {
    Ok(make_grpc_client::<TokioRuntime>(vec![api_addr(tc)])?)
}

fn api_addr(tc: &Ctx) -> String {
    tc.config.grpc.api_address().unwrap()
}

fn last_log_index(mn: &MetaNode<TokioRuntime>) -> Option<u64> {
    mn.raft.metrics().borrow_watched().last_log_index
}

async fn sm_get(tc: &Ctx, key: &str) -> anyhow::Result<Option<SeqV>> {
    let sm = meta_node(tc).await.raft_store.get_state_machine();
    Ok(sm.get_maybe_expired_kv(key).await?)
}

async fn owned_id(tc: &Ctx, key: &str) -> anyhow::Result<u64> {
    let seq_v = sm_get(tc, key).await?.unwrap();
    Ok(seq_v.meta.unwrap().cascade_id.unwrap())
}

async fn owner_of(tc: &Ctx, key: &str) -> anyhow::Result<Option<u64>> {
    let seq_v = sm_get(tc, key).await?;
    Ok(seq_v.and_then(|v| v.meta?.owner_cascade_id))
}

/// The `current` record of a put response.
fn put_current(r: &pb::TxnOpResponse) -> Option<&pb::SeqV> {
    match &r.response {
        Some(pb::txn_op_response::Response::Put(p)) => p.current.as_ref(),
        other => panic!("expected a put response: {other:?}"),
    }
}

/// The record of a get response.
fn get_value(r: &pb::TxnOpResponse) -> Option<&pb::SeqV> {
    match &r.response {
        Some(pb::txn_op_response::Response::Get(g)) => g.value.as_ref(),
        other => panic!("expected a get response: {other:?}"),
    }
}

/// `(cascade_id, owner_cascade_id)` in the `KvMeta` of a reply's record.
fn ids_of(seq_v: Option<&pb::SeqV>) -> (Option<u64>, Option<u64>) {
    let meta = seq_v.and_then(|v| v.meta.as_ref());
    let meta = meta.expect("the record has a KvMeta");
    (meta.cascade_id, meta.owner_cascade_id)
}

fn txn_of(ops: impl IntoIterator<Item = pb::TxnOp>) -> pb::TxnRequest {
    pb::TxnRequest::new(vec![], ops.into_iter().collect())
}

fn kv_txn_of(ops: impl IntoIterator<Item = pb::TxnOp>) -> pb::KvTransactionRequest {
    pb::KvTransactionRequest {
        branches: vec![pb::ConditionalOperation::new(
            None,
            ops.into_iter().collect::<Vec<_>>(),
        )],
    }
}

fn b(x: &str) -> Vec<u8> {
    x.as_bytes().to_vec()
}

fn s(x: &str) -> String {
    x.to_string()
}
