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

//! The server refuses an upsert with the deprecated `Operation::AsIs`.
//!
//! `AppendV002` has no encoding for `AsIs`: a leader that proposed one panics
//! each time it encodes the entry for a follower, and commits no write after
//! it. No client this version accepts sends it: clients stopped at 1.2.663.

use std::time::Duration;

use databend_meta::errors::MetaAPIError;
use databend_meta::errors::MetaNetworkError;
use databend_meta::message::ForwardRequest;
use databend_meta::message::ForwardRequestBody;
use databend_meta::message::ForwardResponse;
use databend_meta::protobuf::RaftRequest;
use databend_meta::raft_client::connect_raft_service;
use databend_meta::raft_transport::RaftPeerTarget;
use databend_meta_grpc_types::KvApiRequest;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::MatchSeq;
use databend_meta_types::MetaSpec;
use databend_meta_types::Operation;
use databend_meta_types::UpsertKV;
use log::info;
use openraft::async_runtime::WatchReceiver;
use test_harness::test;
use tonic::Code;

use crate::testing::meta_service_test_harness;
use crate::tests::meta_node::timeout;
use crate::tests::service::make_grpc_client;
use crate::tests::service::start_metasrv_cluster;

#[allow(deprecated)]
fn as_is(key: &str) -> UpsertKV {
    UpsertKV {
        key: key.to_string(),
        seq: MatchSeq::GE(0),
        value: Operation::AsIs,
        value_meta: Some(MetaSpec::new_ttl(Duration::from_secs(60))),
    }
}

/// `KvApi` refuses `AsIs` on the leader, and on a follower, which would
/// forward it. A follower of an older version forwards it as a
/// `RaftService.Forward` write, which the leader refuses too. The cluster
/// keeps its leader and replicates the next write.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_as_is_is_refused() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    let addrs: Vec<String> = tcs
        .iter()
        .map(|tc| tc.config.grpc.api_address().unwrap())
        .collect();

    let nodes = {
        let mut nodes = vec![];
        for tc in &tcs {
            nodes.push(tc.grpc_srv.as_ref().unwrap().get_meta_node().await);
        }
        nodes
    };
    let leader = nodes[0].clone();
    let term = leader.raft.metrics().borrow_watched().current_term;

    for addr in &addrs[..2] {
        info!("--- KvApi upsert AsIs to {addr}");

        let client = make_grpc_client::<TokioRuntime>(vec![addr.clone()])?;
        let mut established = client.make_established_client().await?;

        // The request of the clients before 1.2.823, which sent upserts
        // through `KvApi`.
        let data = serde_json::to_string(&KvApiRequest::UpsertKV(as_is("k").into()))?;
        let status = established.kv_api(RaftRequest { data }).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{addr}: {status}");
    }

    info!("--- Forward a write of AsIs to the leader");
    {
        let raft_addr = tcs[0]
            .config
            .raft_config
            .raft_api_addr::<TokioRuntime>()
            .await?;
        let target = RaftPeerTarget::plaintext(raft_addr);
        let mut raft_client = connect_raft_service(&target, &tcs[0].config.raft_config).await?;

        let entry = LogEntry::new(Cmd::UpsertKV(as_is("k")));
        let req = ForwardRequest::new(1, ForwardRequestBody::Write(entry));
        // A leader that proposed the entry would never answer: it can commit
        // no write after it.
        let reply = tokio::time::timeout(Duration::from_secs(10), raft_client.forward(req))
            .await
            .map_err(|_| anyhow::anyhow!("the leader proposed AsIs and did not answer"))??
            .into_inner();

        let err = ForwardResponse::from_raft_reply(reply).unwrap_err();
        assert!(
            matches!(
                err,
                MetaAPIError::NetworkError(MetaNetworkError::InvalidArgument(_))
            ),
            "{err:?}"
        );
    }

    info!("--- the next write reaches every node, under the same leader");

    // Propose on the leader directly, for the index of the entry: the metrics
    // a node reports can lag the write it has just applied.
    let entry = LogEntry::new(Cmd::UpsertKV(UpsertKV::update("k2", b"v")));
    let written = tokio::time::timeout(Duration::from_secs(10), leader.raft.client_write(entry))
        .await
        .map_err(|_| anyhow::anyhow!("the leader committed no write after AsIs"))??;

    for node in &nodes {
        node.raft
            .wait(timeout())
            .applied_index_at_least(Some(written.log_id.index), "every node applies the write")
            .await?;
    }

    let metrics = leader.raft.metrics().borrow_watched().clone();
    assert_eq!(metrics.current_term, term, "no election");
    assert_eq!(metrics.current_leader, Some(0));

    Ok(())
}
