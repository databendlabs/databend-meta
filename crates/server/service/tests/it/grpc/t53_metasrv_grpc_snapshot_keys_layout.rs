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

use databend_meta_client::types::UpsertKV;
use databend_meta_kvapi::KvApiExt;
use databend_meta_proto::protobuf as pb;
use databend_meta_proto::protobuf::meta_service_client::MetaServiceClient;
use databend_meta_runtime_api::TokioRuntime;
use log::info;
use pretty_assertions::assert_eq;
use test_harness::test;
use tokio::time::sleep;
use tokio_stream::StreamExt;
use tonic::Code;

use crate::testing::meta_service_test_harness;
use crate::tests::service::grpc_client;

#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_snapshot_keys_layout() -> anyhow::Result<()> {
    let (tc, _addr) = crate::tests::start_metasrv::<TokioRuntime>().await?;

    // Small delay to let service fully initialize
    sleep(Duration::from_millis(500)).await;

    let client = grpc_client(&tc).await?;

    info!("--- Setup hierarchical test data");
    let test_keys = [
        "databases/1/tables/users/columns/id",
        "databases/1/tables/users/columns/name",
        "databases/1/tables/users/columns/email",
        "databases/1/tables/orders/columns/id",
        "databases/1/tables/orders/columns/user_id",
        "databases/2/tables/products/columns/id",
        "databases/2/tables/products/columns/name",
        "system/config/max_connections",
        "system/stats/query_count",
    ];

    for key in test_keys {
        client.upsert_kv(UpsertKV::update(key, &b(key))).await?;
    }

    let meta_handle = tc
        .grpc_srv
        .as_ref()
        .map(|grpc_server| grpc_server.get_meta_handle())
        .unwrap();

    meta_handle.handle_trigger_snapshot().await??;

    // Wait for snapshot to be ready
    sleep(Duration::from_secs(2)).await;

    let mut grpc_client = client.make_established_client().await?;

    // Test 1: No depth limit - should return all hierarchical levels
    info!("--- Test no depth limit");
    {
        let response = grpc_client
            .snapshot_keys_layout(tonic::Request::new(pb::KeysLayoutRequest { depth: None }))
            .await?;

        let mut stream = response.into_inner();
        let mut results = vec![];
        while let Some(keys_count) = stream.next().await {
            results.push(keys_count?.to_string());
        }

        // Should include all levels with their counts (ordered by algorithm output)
        let want = [
            "databases/1/tables/orders/columns 2",
            "databases/1/tables/orders 2",
            "databases/1/tables/users/columns 3",
            "databases/1/tables/users 3",
            "databases/1/tables 5",
            "databases/1 5",
            "databases/2/tables/products/columns 2",
            "databases/2/tables/products 2",
            "databases/2/tables 2",
            "databases/2 2",
            "databases 7",
            "system/config 1",
            "system/stats 1",
            "system 2",
            " 9",
        ];

        assert_eq!(results, want);
    }

    // Test 2: Depth limit = 1 - should only return top-level prefixes
    info!("--- Test depth limit = 1");
    {
        let response = grpc_client
            .snapshot_keys_layout(tonic::Request::new(pb::KeysLayoutRequest {
                depth: Some(1),
            }))
            .await?;

        let mut stream = response.into_inner();
        let mut results = vec![];
        while let Some(keys_count) = stream.next().await {
            results.push(keys_count?.to_string());
        }

        let want = ["databases 7", "system 2", " 9"];

        assert_eq!(results, want);
    }

    // Test 3: Depth limit = 2 - should only return top-level prefixes
    info!("--- Test depth limit = 2");
    {
        let response = grpc_client
            .snapshot_keys_layout(tonic::Request::new(pb::KeysLayoutRequest {
                depth: Some(2),
            }))
            .await?;

        let mut stream = response.into_inner();
        let mut results = vec![];
        while let Some(keys_count) = stream.next().await {
            results.push(keys_count?.to_string());
        }

        let want = [
            "databases/1 5",
            "databases/2 2",
            "databases 7",
            "system/config 1",
            "system/stats 1",
            "system 2",
            " 9",
        ];

        assert_eq!(results, want);
    }

    Ok(())
}

/// The key layout is reconnaissance rather than data: it hands out the shape
/// of the keyspace -- which prefixes exist and how many keys sit under each --
/// which is what a caller reads before deciding what is worth taking.
///
/// The client is the generated stub rather than `MetaGrpcClient`, since that
/// one handshakes before every call and could not express this request.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_snapshot_keys_layout_refuses_a_client_that_did_not_handshake() -> anyhow::Result<()> {
    let (_tc, addr) = crate::tests::start_metasrv::<TokioRuntime>().await?;

    let mut client = MetaServiceClient::connect(format!("http://{}", addr)).await?;

    let status = client
        .snapshot_keys_layout(pb::KeysLayoutRequest { depth: None })
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Unauthenticated);
    // The message names the missing token, which is what tells this refusal
    // apart from one the handshake version gate would produce.
    assert_eq!(status.message(), "Error auth-token-bin is empty");

    Ok(())
}

fn b(s: impl ToString) -> Vec<u8> {
    s.to_string().into_bytes()
}
