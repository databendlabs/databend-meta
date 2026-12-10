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

//! Forward request to another node

use databend_meta_proto::protobuf::StreamItem;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_types::MetaNetworkError;
use databend_meta_types::raft_types::NodeId;
use futures::TryStreamExt;
use log::debug;
use tonic::codegen::BoxStream;

use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::ReadRequest;
use crate::meta_node::meta_node::MetaRaft;
use crate::meta_service::MetaNode;
use crate::meta_service::forward_rpc_error::ForwardRPCError;
use crate::raft_client::SecretRaftServiceClient;
use crate::raft_client::connect_raft_service;
use crate::raft_transport::RaftPeerTarget;
use crate::request_handling::Forwarder;
use crate::store::RaftStore;

/// Handle a request locally if it is leader. Otherwise, forward it to the leader.
pub struct MetaForwarder<'a, SP: SpawnApi> {
    sto: &'a RaftStore<SP>,
    #[allow(dead_code)]
    raft: &'a MetaRaft<SP>,
}

impl<'a, SP: SpawnApi> MetaForwarder<'a, SP> {
    pub fn new(meta_node: &'a MetaNode<SP>) -> Self {
        Self {
            sto: &meta_node.raft_store,
            raft: &meta_node.raft,
        }
    }

    async fn new_raft_client(
        &self,
        target: &NodeId,
    ) -> Result<(RaftPeerTarget, SecretRaftServiceClient), MetaNetworkError> {
        debug!("new RaftServiceClient to: {}", target);

        let node = self.sto.get_node(target).await.ok_or_else(|| {
            MetaNetworkError::GetNodeAddrError(format!(
                "Node {} not found in state machine",
                target
            ))
        })?;

        let peer = RaftPeerTarget::of_node(&node, &self.sto.config).await?;

        let client = connect_raft_service(&peer, &self.sto.config).await?;

        let max_msg_size = self.sto.config.raft_grpc_max_message_size();
        let client = client
            .max_decoding_message_size(max_msg_size)
            .max_encoding_message_size(max_msg_size);

        Ok((peer, client))
    }
}

#[async_trait::async_trait]
impl<SP: SpawnApi> Forwarder<ForwardRequestBody> for MetaForwarder<'_, SP> {
    #[fastrace::trace]
    async fn forward(
        &self,
        target: NodeId,
        req: ForwardRequest<ForwardRequestBody>,
    ) -> Result<ForwardResponse, ForwardRPCError> {
        debug!("forward ForwardRequest to: {} {:?}", target, req);

        let (peer, mut client) = self.new_raft_client(&target).await?;

        let resp = client.forward(req).await.map_err(|e| {
            MetaNetworkError::from(e).add_context(format!("target: {}, endpoint: {}", target, peer))
        })?;
        let raft_mes = resp.into_inner();

        let res = ForwardResponse::from_raft_reply(raft_mes);
        let resp = res?;

        Ok(resp)
    }
}

#[async_trait::async_trait]
impl<SP: SpawnApi> Forwarder<ReadRequest> for MetaForwarder<'_, SP> {
    #[fastrace::trace]
    async fn forward(
        &self,
        target: NodeId,
        req: ForwardRequest<ReadRequest>,
    ) -> Result<BoxStream<StreamItem>, ForwardRPCError> {
        debug!("forward ReadRequest to: {} {:?}", target, req);

        let (peer, mut client) = self.new_raft_client(&target).await?;

        let strm = client.kv_read_v1(req).await.map_err(|e| {
            MetaNetworkError::from(e).add_context(format!("target: {}, endpoint: {}", target, peer))
        })?;

        // The leader sends `RaftStreamItem`; the client of `MetaService`
        // receives `StreamItem`, with the same encoding.
        let strm = strm
            .into_inner()
            .map_ok(|item| StreamItem::from(item.into_option_pair()));
        Ok(Box::pin(strm))
    }
}
