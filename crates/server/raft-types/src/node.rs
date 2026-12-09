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

/// The address of a node's raft service.
///
/// Copies the serde shape of `databend_meta_base::Endpoint`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Endpoint {
    pub addr: String,
    pub port: u16,
}

/// A meta node, as raft messages between meta nodes carry it.
///
/// Copies the serde shape of `databend_meta_base::Node`. That type's
/// `grpc_api_addr` is `#[serde(skip)]`, so it has no field here, and a node
/// read back has it `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Node {
    pub name: String,

    pub endpoint: Endpoint,

    pub grpc_api_advertise_address: Option<String>,

    /// Absent in messages from nodes built before raft TLS, and skipped while
    /// `None`, so a node without TLS keeps its old encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_tls_advertise_address: Option<String>,
}

impl From<databend_meta_types::Endpoint> for Endpoint {
    fn from(v: databend_meta_types::Endpoint) -> Self {
        Self {
            addr: v.addr().to_string(),
            port: v.port(),
        }
    }
}

impl From<Endpoint> for databend_meta_types::Endpoint {
    fn from(v: Endpoint) -> Self {
        let Endpoint { addr, port } = v;
        Self::new(addr, port)
    }
}

impl From<databend_meta_types::Node> for Node {
    fn from(v: databend_meta_types::Node) -> Self {
        let databend_meta_types::Node {
            name,
            endpoint,
            grpc_api_addr: _,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
        } = v;

        Self {
            name,
            endpoint: endpoint.into(),
            grpc_api_advertise_address,
            raft_tls_advertise_address,
        }
    }
}

impl From<Node> for databend_meta_types::Node {
    fn from(v: Node) -> Self {
        let Node {
            name,
            endpoint,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
        } = v;

        Self {
            name,
            endpoint: endpoint.into(),
            grpc_api_addr: None,
            grpc_api_advertise_address,
            raft_tls_advertise_address,
        }
    }
}
