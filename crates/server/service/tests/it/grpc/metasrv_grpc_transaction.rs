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

//! Test special cases of grpc API: transaction().

use std::collections::BTreeSet;

use databend_meta_proto::protobuf::BooleanExpression;
use databend_meta_proto::protobuf::TxnCondition;
use databend_meta_proto::protobuf::TxnOp;
use databend_meta_proto::protobuf::TxnRequest;
use databend_meta_runtime_api::TokioRuntime;
use pretty_assertions::assert_eq;
use test_harness::test;

use crate::testing::meta_service_test_harness;
use crate::tests::service::grpc_client;
use crate::tests::service::make_grpc_client;

/// When invoke transaction() on a follower, the leader endpoint is responded in the response header.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_transaction_follower_responds_leader_endpoint() -> anyhow::Result<()> {
    let tcs = crate::tests::start_metasrv_cluster::<TokioRuntime>(&[0, 1, 2]).await?;

    let addresses = tcs
        .iter()
        .map(|tc| tc.config.grpc.api_address().unwrap())
        .collect::<BTreeSet<_>>();

    let addresses = addresses.into_iter().collect::<Vec<_>>();

    let leader_address = tcs[0].config.grpc.api_address().unwrap();

    let a0 = || addresses[0].clone();
    let a1 = || addresses[1].clone();
    let a2 = || addresses[2].clone();

    let client = make_grpc_client::<TokioRuntime>(vec![a1(), a2(), a0()])?;
    {
        let eclient = client.make_established_client().await?;
        assert_eq!(a0(), eclient.target_endpoint(),);

        // Start using a1(), a follower, for next RPC
        eclient.endpoints().lock().choose_next();
    }

    // Make client again, connect to a1.
    {
        let eclient = client.make_established_client().await?;
        assert_eq!(a1(), eclient.target_endpoint(),);
    }

    let _res = client.request(TxnRequest::new(vec![], vec![])).await?;

    // Current leader endpoint updated, will connect to a0.
    {
        let eclient = client.make_established_client().await?;
        assert_eq!(leader_address, eclient.target_endpoint(),);
    }

    Ok(())
}

/// `execution_path` names the branch that ran, counting the request's
/// `operations` before `condition`/`if_then` and `else_then`.
#[test(harness = meta_service_test_harness::<TokioRuntime, _, _>)]
#[fastrace::trace]
async fn test_transaction_execution_path() -> anyhow::Result<()> {
    let (tc, _addr) = crate::tests::start_metasrv::<TokioRuntime>().await?;
    let client = grpc_client(&tc).await?;

    let never = || BooleanExpression::from_conditions_and([TxnCondition::eq_seq("k", 5)]);

    let operation = TxnRequest::default().push_branch(None, [TxnOp::get("k")]);

    let mut then = TxnRequest::default().push_branch(Some(never()), [TxnOp::get("k")]);
    then.condition = vec![TxnCondition::eq_seq("k", 0)];
    then.if_then = vec![TxnOp::get("k")];

    let mut otherwise = then.clone();
    otherwise.condition = vec![TxnCondition::eq_seq("k", 7)];
    otherwise.else_then = vec![TxnOp::get("k")];

    for (req, want_success, want_path) in [
        (operation, true, "operation:0"),
        (then, true, "then"),
        (otherwise, false, "else"),
    ] {
        let reply = client.request(req).await?;
        assert_eq!(
            (reply.success, reply.execution_path.as_str()),
            (want_success, want_path)
        );
    }

    Ok(())
}
