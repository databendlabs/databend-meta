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

use std::fmt;

use databend_meta_types::SeqV;
use databend_meta_types::raft_types::NodeId;
use tonic::codegen::BoxStream;

use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::ReadRequest;
use crate::meta_service::forward_rpc_error::ForwardRPCError;
use crate::meta_service::meta_operation_error::MetaOperationError;

/// Binds a request that a node handles or forwards to the type of its reply.
pub trait RequestFor: fmt::Debug {
    type Reply;
}

/// A handler that handles meta node request locally.
///
/// Returns the reply on success, or a `MetaOperationError` on failure.
/// Callers can use the `Peel` trait to separate
/// `ForwardToLeader` from `MetaDataError`.
#[async_trait::async_trait]
pub trait Handler<Req: RequestFor> {
    async fn handle(&self, req: ForwardRequest<Req>) -> Result<Req::Reply, MetaOperationError>;
}

/// A handler that forward meta node request locally
#[async_trait::async_trait]
pub trait Forwarder<Req: RequestFor> {
    async fn forward(
        &self,
        target: NodeId,
        req: ForwardRequest<Req>,
    ) -> Result<Req::Reply, ForwardRPCError>;
}

impl RequestFor for ForwardRequestBody {
    type Reply = ForwardResponse;
}

/// A record that a read streams back: a key, and its value if it has one.
///
/// `MetaService` sends it as a `StreamItem`, and `RaftService` as a
/// `RaftStreamItem`, each converting it itself.
pub type ReadItem = (String, Option<SeqV>);

impl RequestFor for ReadRequest {
    type Reply = BoxStream<ReadItem>;
}
