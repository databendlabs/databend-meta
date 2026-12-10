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

//! Helper functions for handling grpc.

use std::error::Error;
use std::str::FromStr;

use databend_meta_raft_types::protobuf as rpb;
use databend_meta_types::Endpoint;
use databend_meta_types::protobuf::RaftRequest;
use databend_meta_types::raft_types::RaftError;
use log::error;
use tonic::metadata::MetadataValue;

const HEADER_LEADER: &str = "x-databend-meta-leader-grpc-endpoint";
// const HEADER_LEADER_BIN: &str = "x-databend-meta-leader-grpc-endpoint-bin";

pub struct GrpcHelper;

impl GrpcHelper {
    /// Add leader endpoint to the reply to inform the client to contact the leader directly.
    pub fn add_response_meta_leader<T>(
        reply: &mut tonic::Response<T>,
        endpoint: Option<&Endpoint>,
    ) {
        Self::insert_endpoint_to_metadata(reply.metadata_mut(), endpoint, "building a response");
    }

    /// Create a Status error with leader endpoint in metadata.
    /// Similar to `add_response_meta_leader` but for error Status.
    pub fn status_forward_to_leader(endpoint: Option<&Endpoint>) -> tonic::Status {
        let ctx = "building a status for leader redirection";

        if endpoint.is_none() {
            log::warn!(
                "no leader endpoint available for client redirection; when:({})",
                ctx
            );
        }

        let mut status = tonic::Status::unavailable("not leader");
        Self::insert_endpoint_to_metadata(
            status.metadata_mut(),
            endpoint,
            "building a status for leader redirection",
        );
        status
    }

    /// Insert leader endpoint into metadata for client redirection.
    fn insert_endpoint_to_metadata(
        metadata: &mut tonic::metadata::MetadataMap,
        endpoint: Option<&Endpoint>,
        ctx: &str,
    ) {
        let Some(endpoint) = endpoint else {
            return;
        };

        match MetadataValue::from_str(&endpoint.to_string()) {
            Ok(v) => {
                metadata.insert(HEADER_LEADER, v);
            }
            Err(err) => {
                error!(
                    "fail to insert leader endpoint({:?}) to metadata: {}; when:({})",
                    endpoint, err, ctx
                );
            }
        }
    }

    /// Parse leader endpoint from metadata map.
    pub fn parse_leader_from_metadata(metadata: &tonic::metadata::MetadataMap) -> Option<Endpoint> {
        let meta_leader = metadata.get(HEADER_LEADER)?;

        let s = match meta_leader.to_str() {
            Ok(x) => x,
            Err(err) => {
                error!(
                    "invalid leader endpoint in metadata({:?}), error: {}",
                    meta_leader, err
                );
                return None;
            }
        };

        match Endpoint::parse(s) {
            Ok(endpoint) => Some(endpoint),
            Err(e) => {
                error!("invalid leader endpoint: {}, error: {}", s, e);
                None
            }
        }
    }

    /// Encode a request of a `RaftService` RPC that carries JSON.
    pub fn encode_raft_request<T>(v: &T) -> Result<rpb::RaftJsonRequest, serde_json::Error>
    where T: serde::Serialize + 'static {
        rpb::RaftJsonRequest::new(v)
    }

    /// Decode the reply of a `RaftService` RPC that carries JSON.
    pub fn parse_raft_reply<T, E>(
        reply: tonic::Response<rpb::RaftJsonReply>,
    ) -> Result<Result<T, RaftError<E>>, serde_json::Error>
    where
        T: serde::de::DeserializeOwned,
        E: serde::de::DeserializeOwned,
    {
        reply.into_inner().parse()
    }

    /// Decode the JSON of a `MetaService` request.
    pub fn parse_req<T>(request: tonic::Request<RaftRequest>) -> Result<T, tonic::Status>
    where T: serde::de::DeserializeOwned {
        let raft_req = request.into_inner();
        Self::parse(&raft_req.data)
    }

    /// Create an Ok response of a `RaftService` RPC that carries JSON.
    pub fn ok_response<D>(d: &D) -> Result<tonic::Response<rpb::RaftJsonReply>, tonic::Status>
    where D: serde::Serialize + 'static {
        Ok(tonic::Response::new(rpb::RaftJsonReply::new(d)))
    }

    /// Parse string and decode it into required type.
    pub fn parse<T>(s: &str) -> Result<T, tonic::Status>
    where T: serde::de::DeserializeOwned {
        let req: T = serde_json::from_str(s).map_err(Self::invalid_arg)?;
        Ok(req)
    }

    /// Create a tonic::Status with invalid argument error.
    pub fn invalid_arg(e: impl ToString) -> tonic::Status {
        tonic::Status::invalid_argument(e.to_string())
    }

    /// Create a tonic::Status with internal error.
    pub fn internal_err(e: impl Error) -> tonic::Status {
        tonic::Status::internal(e.to_string())
    }
}
