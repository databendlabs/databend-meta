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

use anyerror::AnyError;
use serde::Deserialize;
use serde::Serialize;

use crate::Endpoint;

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct Node {
    /// Node name for display.
    pub name: String,

    /// Raft service endpoint to connect to.
    pub endpoint: Endpoint,

    /// For backward compatibility, it can not be removed.
    /// 2023-02-09
    //#[deprecated(note = "it is listening addr, not advertise addr")]
    #[serde(skip)]
    pub grpc_api_addr: Option<String>,

    /// The address `ip:port` for a meta-client to connect to.
    pub grpc_api_advertise_address: Option<String>,

    /// The address `ip:port` where this node's raft TLS listener answers.
    ///
    /// A node publishes this itself instead of peers deriving it, so a peer
    /// learns it from the membership it already replicates. `None` means this
    /// node serves raft in plaintext only, and is what makes a peer dial
    /// `endpoint` rather than TLS.
    ///
    /// It is a whole address rather than a port beside `endpoint` so that a
    /// node can advertise TLS on an interface or a name it does not serve
    /// plaintext on, and so that its certificate can be issued for that name
    /// rather than for whatever `endpoint` happens to hold.
    ///
    /// Only set while the TLS listener is actually running: a published
    /// address that nothing answers on reads to peers as a node that is down.
    ///
    /// `serde(default)` is what keeps state machines, snapshots and exports
    /// written before this field readable, since none of them carry the key.
    /// Skipping the key when it is `None` is the other half of that: a cluster
    /// that never turns TLS on keeps writing byte-identical records, so its
    /// snapshots and exports stay readable by the release it upgraded from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raft_tls_advertise_address: Option<String>,
}

impl Node {
    pub fn new(name: impl ToString, endpoint: Endpoint) -> Self {
        Self {
            name: name.to_string(),
            endpoint,
            ..Default::default()
        }
    }

    pub fn with_grpc_advertise_address(mut self, g: Option<impl ToString>) -> Self {
        self.grpc_api_advertise_address = g.map(|x| x.to_string());
        self
    }

    pub fn with_raft_tls_advertise_address(mut self, addr: Option<impl ToString>) -> Self {
        self.raft_tls_advertise_address = addr.map(|x| x.to_string());
        self
    }

    /// Parse and validate [`Self::raft_tls_advertise_address`], when present.
    pub fn raft_tls_endpoint(&self) -> Result<Option<Endpoint>, AnyError> {
        let Some(tls_addr) = &self.raft_tls_advertise_address else {
            return Ok(None);
        };

        let ep = Endpoint::parse(tls_addr).map_err(|e| {
            AnyError::error(format!(
                "invalid raft TLS advertise address {:?}: {}",
                tls_addr, e
            ))
        })?;
        ep.validate().map_err(|e| {
            AnyError::error(format!(
                "invalid raft TLS advertise address {:?}: {}",
                tls_addr, e
            ))
        })?;

        Ok(Some(ep))
    }

    /// Validate and return every Raft endpoint advertised by this node
    /// (plaintext [`Self::endpoint`] and optional [`Self::raft_tls_advertise_address`]).
    pub fn validate_raft_endpoints(&self) -> Result<Vec<Endpoint>, AnyError> {
        self.endpoint.validate().map_err(|e| {
            AnyError::error(format!("invalid raft endpoint {:?}: {}", self.endpoint, e))
        })?;

        let mut endpoints = vec![self.endpoint.clone()];
        if let Some(tls_ep) = self.raft_tls_endpoint()? {
            endpoints.push(tls_ep);
        }
        Ok(endpoints)
    }

    /// Return the Raft endpoints advertised by this node, skipping an invalid
    /// TLS advertise address rather than failing.
    pub fn raft_endpoints(&self) -> Vec<Endpoint> {
        let mut endpoints = vec![self.endpoint.clone()];
        if let Ok(Some(tls_ep)) = self.raft_tls_endpoint() {
            endpoints.push(tls_ep);
        }
        endpoints
    }

    /// Return `true` when both nodes advertise the same plaintext and TLS Raft
    /// endpoints (comparing ASCII host names case-insensitively).
    pub fn same_raft_endpoints(&self, other: &Self) -> bool {
        if !self.endpoint.eq_ignore_ascii_case(&other.endpoint) {
            return false;
        }

        match (
            &self.raft_tls_advertise_address,
            &other.raft_tls_advertise_address,
        ) {
            (None, None) => true,
            (Some(ta), Some(tb)) => match (Endpoint::parse(ta), Endpoint::parse(tb)) {
                (Ok(ea), Ok(eb)) => ea.eq_ignore_ascii_case(&eb),
                _ => ta == tb,
            },
            _ => false,
        }
    }
}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let grpc_addr_display = if let Some(grpc_addr) = &self.grpc_api_advertise_address {
            grpc_addr.to_string()
        } else {
            "".to_string()
        };
        let tls_addr_display = if let Some(tls_addr) = &self.raft_tls_advertise_address {
            tls_addr.to_string()
        } else {
            "".to_string()
        };
        write!(
            f,
            "id={} raft={} grpc={} raft_tls={}",
            self.name, self.endpoint, grpc_addr_display, tls_addr_display
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The published address is what a peer dials, so it has to survive a
    /// write and read back unchanged, including the absent case.
    ///
    /// The written JSON is pinned too, because the admin API returns nodes in
    /// it. A node without a TLS listener writes no such key. Snapshots,
    /// exports and the WAL store a node as `databend-meta-storage-types`'s
    /// `Node`, whose tests cover the records of other versions.
    #[test]
    fn test_json_round_trip() -> anyhow::Result<()> {
        let cases = [
            (
                None,
                r#"{"name":"1","endpoint":{"addr":"localhost","port":28103},"grpc_api_advertise_address":"0.0.0.0:9191"}"#,
            ),
            (
                Some("tls.example.com:29004"),
                r#"{"name":"1","endpoint":{"addr":"localhost","port":28103},"grpc_api_advertise_address":"0.0.0.0:9191","raft_tls_advertise_address":"tls.example.com:29004"}"#,
            ),
        ];

        for (tls_addr, want_json) in cases {
            let node = Node::new("1", Endpoint::new("localhost", 28103))
                .with_grpc_advertise_address(Some("0.0.0.0:9191"))
                .with_raft_tls_advertise_address(tls_addr);

            let json = serde_json::to_string(&node)?;
            assert_eq!(json, want_json, "tls_addr: {:?}", tls_addr);

            let back: Node = serde_json::from_str(&json)?;
            assert_eq!(node, back, "tls_addr: {:?}", tls_addr);
        }

        Ok(())
    }

    #[test]
    fn test_display() {
        let node = Node::new("1", Endpoint::new("localhost", 28103))
            .with_grpc_advertise_address(Some("0.0.0.0:9191"));

        assert_eq!(
            node.to_string(),
            "id=1 raft=localhost:28103 grpc=0.0.0.0:9191 raft_tls="
        );

        let with_tls = node.with_raft_tls_advertise_address(Some("tls.example.com:29004"));

        assert_eq!(
            with_tls.to_string(),
            "id=1 raft=localhost:28103 grpc=0.0.0.0:9191 raft_tls=tls.example.com:29004"
        );
    }

    #[test]
    fn test_raft_endpoints_and_validation() {
        let plain = Node::new("1", Endpoint::new("127.0.0.1", 28004));
        assert_eq!(plain.raft_tls_endpoint().unwrap(), None);
        assert_eq!(plain.validate_raft_endpoints().unwrap(), vec![
            Endpoint::new("127.0.0.1", 28004)
        ]);
        assert_eq!(plain.raft_endpoints(), vec![Endpoint::new(
            "127.0.0.1",
            28004
        )]);

        let with_tls = plain
            .clone()
            .with_raft_tls_advertise_address(Some("tls.example.com:29004"));
        assert_eq!(
            with_tls.raft_tls_endpoint().unwrap(),
            Some(Endpoint::new("tls.example.com", 29004))
        );
        assert_eq!(with_tls.validate_raft_endpoints().unwrap(), vec![
            Endpoint::new("127.0.0.1", 28004),
            Endpoint::new("tls.example.com", 29004),
        ]);
        assert_eq!(with_tls.raft_endpoints(), vec![
            Endpoint::new("127.0.0.1", 28004),
            Endpoint::new("tls.example.com", 29004),
        ]);

        assert!(
            Node::new("1", Endpoint::new("", 28004))
                .validate_raft_endpoints()
                .is_err()
        );
        assert!(
            Node::new("1", Endpoint::new("127.0.0.1", 0))
                .validate_raft_endpoints()
                .is_err()
        );

        let bad_tls = plain
            .clone()
            .with_raft_tls_advertise_address(Some("not-an-endpoint"));
        assert!(bad_tls.validate_raft_endpoints().is_err());
        assert_eq!(bad_tls.raft_endpoints(), vec![Endpoint::new(
            "127.0.0.1",
            28004
        )]);

        let zero_tls_port = plain.with_raft_tls_advertise_address(Some("127.0.0.1:0"));
        assert!(zero_tls_port.validate_raft_endpoints().is_err());
    }

    #[test]
    fn test_same_raft_endpoints() {
        let a = Node::new("1", Endpoint::new("meta.local", 28004))
            .with_grpc_advertise_address(Some("127.0.0.1:9191"))
            .with_raft_tls_advertise_address(Some("tls.local:29004"));
        let b = Node::new("other-name", Endpoint::new("META.LOCAL", 28004))
            .with_grpc_advertise_address(Some("127.0.0.1:9999"))
            .with_raft_tls_advertise_address(Some("TLS.LOCAL:29004"));
        assert!(a.same_raft_endpoints(&b));

        let no_tls = Node::new("1", Endpoint::new("meta.local", 28004));
        assert!(!a.same_raft_endpoints(&no_tls));

        let diff_port = Node::new("1", Endpoint::new("meta.local", 28005))
            .with_raft_tls_advertise_address(Some("tls.local:29004"));
        assert!(!a.same_raft_endpoints(&diff_port));
    }
}
