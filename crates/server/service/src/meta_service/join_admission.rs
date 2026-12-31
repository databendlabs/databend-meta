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

//! Join validation, peer probing, and learner-first admission helpers for [`MetaLeader`].
//!
//! Adding an unreachable or misconfigured node directly as a voter can break quorum
//! immediately (OpenRaft activates appended membership before commit) and leave the
//! cluster unable to commit subsequent writes or remove the broken node. To prevent
//! this, [`MetaLeader::join`] validates the request and checks peer reachability
//! before any Raft write, admits new nodes as learners first (which cannot affect
//! voter quorum), verifies live Raft heartbeat responses from the learner, and only
//! then promotes voters.

use std::net::IpAddr;
use std::time::Duration;

use anyerror::AnyError;
use databend_meta_base::Endpoint;
use databend_meta_raft_config::config::RaftConfig;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::ForwardToLeader;
use databend_meta_types::raft_types::Membership;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::raft_types::TypeConfig;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver;
use openraft::type_config::alias::InstantOf;

use crate::errors::MetaDataReadError;
use crate::message::JoinRequest;
use crate::meta_node::meta_node::MetaRaft;
use crate::meta_service::meta_operation_error::MetaOperationError;
use crate::raft_transport::RaftPeerTarget;
use crate::store::RaftStore;

/// Bounded connect timeout for pre-flight transport verification.
///
/// Kept well below the 10s forwarded `Join` RPC timeout in `MetaNode::join_via`
/// so a dead or firewalled peer fails fast with an actionable error instead of
/// hitting a generic RPC timeout.
pub(crate) const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Validated role for a `JoinRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinRole {
    Voter,
    Learner,
}

impl JoinRole {
    pub(crate) fn parse(role: &str) -> Result<Self, MetaOperationError> {
        match role {
            "voter" => Ok(Self::Voter),
            "learner" => Ok(Self::Learner),
            other => Err(join_rejected(
                format!(
                    "invalid join role {:?}: expected \"voter\" or \"learner\"",
                    other
                ),
                "invalid-role",
            )),
        }
    }
}

/// Planned membership transition after validating a `JoinRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinPlan {
    /// Node is already in membership with matching Raft addresses and at least the requested role.
    AlreadySatisfied,
    /// Node is already a learner with matching Raft addresses and should be promoted to voter.
    PromoteExistingLearner,
    /// Node is not yet in membership and should be admitted as a learner first.
    AdmitNew { promote_to_voter: bool },
}

pub(crate) fn join_rejected(msg: impl Into<String>, code: &'static str) -> MetaOperationError {
    MetaDataReadError::new("join", msg.into(), &AnyError::error(code)).into()
}

/// How long to wait for a newly admitted or promoted learner to acknowledge a Raft heartbeat.
pub(crate) fn learner_heartbeat_timeout(config: &RaftConfig) -> Duration {
    Duration::from_millis(config.heartbeat_interval.saturating_mul(3))
        .clamp(Duration::from_secs(2), Duration::from_secs(5))
}

/// Validate a `JoinRequest`'s Raft endpoints and return all Raft addresses it advertises.
pub(crate) fn validate_node_endpoints(node: &Node) -> Result<Vec<Endpoint>, MetaOperationError> {
    if node.endpoint.addr().trim().is_empty() || node.endpoint.port() == 0 {
        return Err(join_rejected(
            format!("invalid raft endpoint {:?}", node.endpoint),
            "invalid-endpoint",
        ));
    }

    let mut endpoints = vec![node.endpoint.clone()];

    if let Some(tls_addr) = &node.raft_tls_advertise_address {
        let tls_ep = Endpoint::parse(tls_addr).map_err(|e| {
            join_rejected(
                format!("invalid raft TLS advertise address {:?}: {}", tls_addr, e),
                "invalid-tls-endpoint",
            )
        })?;
        if tls_ep.addr().trim().is_empty() || tls_ep.port() == 0 {
            return Err(join_rejected(
                format!("invalid raft TLS advertise address {:?}", tls_addr),
                "invalid-tls-endpoint",
            ));
        }
        endpoints.push(tls_ep);
    }

    Ok(endpoints)
}

pub(crate) fn same_raft_addresses(a: &Node, b: &Node) -> bool {
    if !endpoints_equal_raw(&a.endpoint, &b.endpoint) {
        return false;
    }
    match (&a.raft_tls_advertise_address, &b.raft_tls_advertise_address) {
        (None, None) => true,
        (Some(ta), Some(tb)) => match (Endpoint::parse(ta), Endpoint::parse(tb)) {
            (Ok(ea), Ok(eb)) => endpoints_equal_raw(&ea, &eb),
            _ => ta == tb,
        },
        _ => false,
    }
}

fn endpoints_equal_raw(a: &Endpoint, b: &Endpoint) -> bool {
    a.port() == b.port() && a.addr().eq_ignore_ascii_case(b.addr())
}

fn member_raft_endpoints(node: &Node) -> Vec<Endpoint> {
    let mut eps = vec![node.endpoint.clone()];
    if let Some(tls_addr) = &node.raft_tls_advertise_address {
        if let Ok(tls_ep) = Endpoint::parse(tls_addr) {
            eps.push(tls_ep);
        }
    }
    eps
}

fn leader_configured_endpoints(config: &RaftConfig) -> Vec<Endpoint> {
    let mut eps = Vec::new();
    let add_if_concrete = |out: &mut Vec<Endpoint>, host: &str, port: u16| {
        let host = host.trim();
        if host.is_empty() || port == 0 {
            return;
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            if ip.is_unspecified() {
                return;
            }
        }
        out.push(Endpoint::new(host, port));
    };

    add_if_concrete(&mut eps, &config.raft_listen_host, config.raft_api_port);
    add_if_concrete(&mut eps, &config.raft_advertise_host, config.raft_api_port);
    if let Some(tls_port) = config.raft_tls_port {
        add_if_concrete(&mut eps, &config.raft_listen_host, tls_port);
        add_if_concrete(&mut eps, &config.raft_advertise_host, tls_port);
    }
    eps
}

/// Validate `req` against current effective membership and node records, returning
/// the admission plan without mutating Raft state.
pub(crate) async fn validate_and_plan_join<SP: SpawnApi>(
    sto: &RaftStore<SP>,
    membership: &Membership,
    req: &JoinRequest,
) -> Result<JoinPlan, MetaOperationError> {
    let role = JoinRole::parse(&req.role())?;
    let node_id = req.node_id;
    let node = req.node();
    let cand_endpoints = validate_node_endpoints(&node)?;

    // Check existing membership first.
    if membership.get_node(&node_id).is_some() {
        if let Some(existing) = sto.get_node(&node_id).await {
            if !same_raft_addresses(&existing, &node) {
                return Err(join_rejected(
                    format!(
                        "node {} is already in cluster with address {} (tls={:?}), cannot join with {} (tls={:?})",
                        node_id,
                        existing.endpoint,
                        existing.raft_tls_advertise_address,
                        node.endpoint,
                        node.raft_tls_advertise_address
                    ),
                    "node-address-mismatch",
                ));
            }
        }

        let is_voter = membership.voter_ids().any(|id| id == node_id);
        if is_voter || role == JoinRole::Learner {
            return Ok(JoinPlan::AlreadySatisfied);
        }

        return Ok(JoinPlan::PromoteExistingLearner);
    }

    // Resolve joining node endpoints up front; unresolvable hosts fail before touching Raft.
    let mut resolved_cand: Vec<(Endpoint, Vec<IpAddr>)> = Vec::with_capacity(cand_endpoints.len());
    for ep in cand_endpoints {
        let ips = SP::resolve(ep.addr()).await.map_err(|e| {
            join_rejected(
                format!(
                    "failed to resolve join endpoint {} for node {}: {}",
                    ep, node_id, e
                ),
                "unresolvable-endpoint",
            )
        })?;
        resolved_cand.push((ep, ips));
    }

    // Collect Raft endpoints of all other active members (plus leader's own configured endpoints).
    let mut existing_endpoints: Vec<(NodeId, Endpoint)> = Vec::new();
    for (other_id, _) in membership.nodes() {
        if *other_id == node_id {
            continue;
        }
        if let Some(other_node) = sto.get_node(other_id).await {
            for ep in member_raft_endpoints(&other_node) {
                existing_endpoints.push((*other_id, ep));
            }
        }
    }
    if sto.id != node_id {
        for ep in leader_configured_endpoints(&sto.config) {
            existing_endpoints.push((sto.id, ep));
        }
    }

    for (cand_ep, cand_ips) in &resolved_cand {
        for (other_id, other_ep) in &existing_endpoints {
            if endpoints_equal_raw(cand_ep, other_ep) {
                return Err(join_rejected(
                    format!(
                        "node {} raft endpoint {} conflicts with existing member {} ({})",
                        node_id, cand_ep, other_id, other_ep
                    ),
                    "duplicate-endpoint",
                ));
            }

            if cand_ep.port() == other_ep.port() {
                if let Ok(other_ips) = SP::resolve(other_ep.addr()).await {
                    if cand_ips.iter().any(|ip| other_ips.contains(ip)) {
                        return Err(join_rejected(
                            format!(
                                "node {} raft endpoint {} resolves to the same address as existing member {} ({})",
                                node_id, cand_ep, other_id, other_ep
                            ),
                            "duplicate-endpoint",
                        ));
                    }
                }
            }
        }
    }

    Ok(JoinPlan::AdmitNew {
        promote_to_voter: role == JoinRole::Voter,
    })
}

/// Verify the leader can open a Raft transport connection (plaintext or TLS) to `node`.
pub(crate) async fn probe_peer_connect(
    node_id: NodeId,
    node: &Node,
    config: &RaftConfig,
    timeout: Duration,
) -> Result<(), MetaOperationError> {
    let target = RaftPeerTarget::of_node(node, config).await.map_err(|e| {
        join_rejected(
            format!("invalid raft transport target for node {}: {}", node_id, e),
            "invalid-peer-target",
        )
    })?;

    match tokio::time::timeout(timeout, target.connect()).await {
        Ok(Ok(_channel)) => Ok(()),
        Ok(Err(e)) => Err(join_rejected(
            format!(
                "cannot connect to joining node {} at {}: {}",
                node_id, target, e
            ),
            "peer-unreachable",
        )),
        Err(_) => Err(join_rejected(
            format!(
                "timed out after {:?} connecting to joining node {} at {}",
                timeout, node_id, target
            ),
            "peer-connect-timeout",
        )),
    }
}

/// Wait until OpenRaft records an acknowledged Raft heartbeat/append response from `node_id`
/// newer than `before_hb`.
pub(crate) async fn wait_for_learner_heartbeat<SP: SpawnApi>(
    raft: &MetaRaft<SP>,
    node_id: NodeId,
    before_hb: Option<InstantOf<TypeConfig>>,
    timeout: Duration,
) -> Result<(), MetaOperationError> {
    let mut metrics_rx = raft.metrics();
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        {
            let m = metrics_rx.borrow_watched();

            if m.state != ServerState::Leader {
                return Err(ForwardToLeader {
                    leader_id: m.current_leader,
                    ..ForwardToLeader::empty()
                }
                .into());
            }

            if m.membership_config
                .membership()
                .get_node(&node_id)
                .is_none()
            {
                return Err(join_rejected(
                    format!(
                        "node {} was removed from membership while waiting for Raft heartbeat",
                        node_id
                    ),
                    "learner-removed",
                ));
            }

            let acked = m
                .heartbeat
                .as_ref()
                .and_then(|hb| hb.get(&node_id))
                .and_then(|ts| ts.as_ref())
                .is_some_and(|ts| before_hb.is_none_or(|prev| **ts > prev));

            if acked {
                return Ok(());
            }
        }

        match tokio::time::timeout_at(deadline, metrics_rx.changed()).await {
            Ok(Ok(())) => continue,
            Ok(Err(_)) => {
                return Err(join_rejected(
                    format!(
                        "raft metrics channel closed while waiting for node {} heartbeat",
                        node_id
                    ),
                    "metrics-closed",
                ));
            }
            Err(_) => {
                return Err(join_rejected(
                    format!(
                        "joining node {} did not acknowledge a Raft heartbeat within {:?}",
                        node_id, timeout
                    ),
                    "learner-unreachable",
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_join_role_parse() {
        assert_eq!(JoinRole::parse("voter").unwrap(), JoinRole::Voter);
        assert_eq!(JoinRole::parse("learner").unwrap(), JoinRole::Learner);
        let err = JoinRole::parse("observer").unwrap_err();
        assert!(err.to_string().contains("invalid-role"), "{}", err);
    }

    #[test]
    fn test_validate_node_endpoints() {
        let ok = Node::new("1", Endpoint::new("127.0.0.1", 28004));
        assert_eq!(validate_node_endpoints(&ok).unwrap(), vec![Endpoint::new(
            "127.0.0.1",
            28004
        )]);

        let with_tls = ok
            .clone()
            .with_raft_tls_advertise_address(Some("127.0.0.1:29004"));
        assert_eq!(validate_node_endpoints(&with_tls).unwrap(), vec![
            Endpoint::new("127.0.0.1", 28004),
            Endpoint::new("127.0.0.1", 29004),
        ]);

        let empty_host = Node::new("1", Endpoint::new("", 28004));
        assert!(validate_node_endpoints(&empty_host).is_err());

        let zero_port = Node::new("1", Endpoint::new("127.0.0.1", 0));
        assert!(validate_node_endpoints(&zero_port).is_err());

        let bad_tls = ok.with_raft_tls_advertise_address(Some("not-an-endpoint"));
        assert!(validate_node_endpoints(&bad_tls).is_err());
    }

    #[test]
    fn test_learner_heartbeat_timeout_bounds() {
        let mut cfg = RaftConfig {
            heartbeat_interval: 100,
            ..Default::default()
        };
        assert_eq!(learner_heartbeat_timeout(&cfg), Duration::from_secs(2));

        cfg.heartbeat_interval = 1000;
        assert_eq!(learner_heartbeat_timeout(&cfg), Duration::from_secs(3));

        cfg.heartbeat_interval = 5000;
        assert_eq!(learner_heartbeat_timeout(&cfg), Duration::from_secs(5));
    }

    #[test]
    fn test_leader_configured_endpoints_skips_unspecified() {
        let cfg = RaftConfig {
            raft_listen_host: "0.0.0.0".to_string(),
            raft_advertise_host: "10.0.0.1".to_string(),
            raft_api_port: 28004,
            raft_tls_port: Some(29004),
            ..Default::default()
        };

        let eps = leader_configured_endpoints(&cfg);
        assert_eq!(eps, vec![
            Endpoint::new("10.0.0.1", 28004),
            Endpoint::new("10.0.0.1", 29004),
        ]);
    }
}
