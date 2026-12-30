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

//! The server refuses a transaction with an operation it does not know.
//!
//! A client that knows an operation this version does not sends it in a
//! protobuf field this version skips, so the server reads a `TxnOp` with no
//! request. It used to run `get("")` in its place, and report success for an
//! operation that did not run.

use std::time::Duration;

use databend_meta::errors::MetaAPIError;
use databend_meta::errors::MetaNetworkError;
use databend_meta::message::ForwardRequest;
use databend_meta::message::ForwardRequestBody;
use databend_meta::message::ForwardResponse;
use databend_meta::raft_client::connect_raft_service;
use databend_meta::raft_transport::RaftPeerTarget;
use databend_meta_kvapi::KvApiExt;
use databend_meta_proto::protobuf as pb;
use databend_meta_runtime_api::TokioRuntime;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::txn_request as tr;
use log::info;
use test_harness::test;
use tonic::Code;

use crate::testing::meta_service_test_harness;
use crate::tests::service::make_grpc_client;
use crate::tests::service::start_metasrv_cluster;

/// An operation this version does not know, as this version reads it.
fn unknown_op() -> pb::TxnOp {
    pb::TxnOp { request: None }
}

/// `Transaction` and `KvTransaction` refuse the operation on the leader, and
/// on a follower before it forwards the request. The `put` beside it does not
/// run. A follower of an older version forwards the legacy transaction as a
/// `RaftService.Forward` write, which the leader refuses too.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_unknown_txn_operation_is_refused() -> anyhow::Result<()> {
    let tcs = start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;
    let addrs: Vec<String> = tcs
        .iter()
        .map(|tc| tc.config.grpc.api_address().unwrap())
        .collect();

    for addr in &addrs[..2] {
        let client = make_grpc_client::<TokioRuntime>(vec![addr.clone()])?;
        let mut established = client.make_established_client().await?;

        info!("--- Transaction with an unknown operation to {addr}");
        let txn = pb::TxnRequest::new(vec![], vec![
            pb::TxnOp::put("legacy", b"v".to_vec()),
            unknown_op(),
        ]);
        let status = established.transaction(txn).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{addr}: {status}");

        info!("--- KvTransaction with an unknown operation to {addr}");
        let txn = pb::KvTransactionRequest {
            branches: vec![pb::ConditionalOperation::new(None, vec![
                pb::TxnOp::put("kv", b"v".to_vec()),
                unknown_op(),
            ])],
        };
        let status = established.kv_transaction(txn).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{addr}: {status}");
    }

    info!("--- Forward a legacy transaction with an unknown operation to the leader");
    {
        let raft_addr = tcs[0]
            .config
            .raft_config
            .raft_api_addr::<TokioRuntime>()
            .await?;
        let target = RaftPeerTarget::plaintext(raft_addr);
        let mut raft_client = connect_raft_service(&target, &tcs[0].config.raft_config).await?;

        let txn = tr::TxnRequest::new(vec![], vec![
            tr::TxnOp::put("forwarded", b"v".to_vec()),
            tr::TxnOp { request: None },
        ]);
        let entry = LogEntry::new(Cmd::Transaction(txn));
        let req = ForwardRequest::new(1, ForwardRequestBody::Write(entry));
        let reply = tokio::time::timeout(Duration::from_secs(10), raft_client.forward(req))
            .await
            .map_err(|_| anyhow::anyhow!("the leader did not answer"))??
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

    info!("--- no put ran");
    let client = make_grpc_client::<TokioRuntime>(addrs.clone())?;
    for key in ["legacy", "kv", "forwarded"] {
        assert_eq!(client.get_kv(key).await?, None, "{key}");
    }

    Ok(())
}
