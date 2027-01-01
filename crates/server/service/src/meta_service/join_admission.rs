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

//! Pre-flight join request validation, planning, and peer reachability methods
//! on [`MetaLeader`].
//!
//! Because `databend-meta` stores node endpoints outside OpenRaft's `EmptyNode`
//! membership payload (in `sys_data.nodes`), [`MetaLeader::join`] validates the
//! requested role and addresses, rejects duplicate endpoints and conflicting
//! existing member IDs, and probes transport reachability before writing any
//! Raft log entry.

use std::io;
use std::net::IpAddr;
use std::time::Duration;

use anyerror::AnyError;
use databend_meta_base::Endpoint;
use databend_meta_raft_types as rft;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::Membership;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::raft_types::Vote;
use databend_meta_types::raft_types::new_log_id;
use openraft::async_runtime::WatchReceiver;

use crate::errors::MetaDataReadError;
use crate::grpc_helper::GrpcHelper;
use crate::message::JoinRequest;
use crate::message::JoinRole;
use crate::meta_service::meta_leader::MetaLeader;
use crate::meta_service::meta_operation_error::MetaOperationError;
use crate::raft_client::connect_raft_service;
use crate::raft_transport::RaftPeerTarget;

/// Bounded timeout for pre-flight Raft transport and `RaftService` probe verification.
///
/// Kept well below the 10s forwarded `Join` RPC timeout in `MetaNode::join_via`
/// so a dead, firewalled, or stalled peer fails fast with an actionable error
/// instead of hitting a generic RPC timeout.
pub(super) const PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Planned membership transition after validating a [`JoinRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JoinPlan {
    /// Node is already in membership with matching Raft addresses and at least the requested role.
    AlreadySatisfied,
    /// Node is already a learner with matching Raft addresses and should be promoted to voter.
    PromoteExistingLearner,
    /// Node is not yet in membership and should be added with `role`.
    AdmitNew { role: JoinRole },
}

/// An [`Endpoint`] paired with the IP addresses its host resolved to.
struct ResolvedEndpoint {
    endpoint: Endpoint,
    ips: Vec<IpAddr>,
}

impl ResolvedEndpoint {
    async fn resolve<SP: SpawnApi>(endpoint: Endpoint) -> io::Result<Self> {
        let ips = SP::resolve(endpoint.addr()).await?;
        Ok(Self { endpoint, ips })
    }

    async fn conflicts_with<SP: SpawnApi>(&self, other: &Endpoint) -> io::Result<bool> {
        if self.endpoint.eq_ignore_ascii_case(other) {
            return Ok(true);
        }
        if self.endpoint.port() != other.port() {
            return Ok(false);
        }

        let other_ips = SP::resolve(other.addr()).await?;
        Ok(self.ips.iter().any(|ip| other_ips.contains(ip)))
    }
}

fn join_rejected(msg: impl Into<String>, code: &'static str) -> MetaOperationError {
    MetaDataReadError::new("join", msg.into(), &AnyError::error(code)).into()
}

impl<SP: SpawnApi> MetaLeader<'_, SP> {
    /// Validate `req` against current effective membership and stored node records,
    /// returning the [`JoinPlan`] without mutating Raft state.
    pub(super) async fn plan_join(
        &self,
        req: &JoinRequest,
    ) -> Result<JoinPlan, MetaOperationError> {
        let role = req
            .join_role()
            .map_err(|e| join_rejected(e.to_string(), "invalid-role"))?;
        let node_id = req.node_id;
        let node = req.node();
        let cand_endpoints = node
            .validate_raft_endpoints()
            .map_err(|e| join_rejected(e.to_string(), "invalid-endpoint"))?;

        let membership = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .clone();

        if membership.get_node(&node_id).is_some() {
            return self
                .plan_existing_member_join(&membership, node_id, &node, role)
                .await;
        }

        let resolved_cand = Self::resolve_join_endpoints(node_id, cand_endpoints).await?;
        let existing_endpoints = self.existing_member_endpoints(&membership, node_id).await;

        for cand in &resolved_cand {
            for (other_id, other_ep) in &existing_endpoints {
                let conflicts = cand.conflicts_with::<SP>(other_ep).await.map_err(|e| {
                    join_rejected(
                        format!(
                            "failed to resolve existing member {} endpoint {} while checking conflicts for node {}: {}",
                            other_id, other_ep, node_id, e
                        ),
                        "unresolvable-existing-endpoint",
                    )
                })?;
                if conflicts {
                    return Err(join_rejected(
                        format!(
                            "node {} raft endpoint {} conflicts with existing member {} ({})",
                            node_id, cand.endpoint, other_id, other_ep
                        ),
                        "duplicate-endpoint",
                    ));
                }
            }
        }

        Ok(JoinPlan::AdmitNew { role })
    }

    async fn plan_existing_member_join(
        &self,
        membership: &Membership,
        node_id: NodeId,
        node: &Node,
        role: JoinRole,
    ) -> Result<JoinPlan, MetaOperationError> {
        if let Some(existing) = self.sto.get_node(&node_id).await {
            if !existing.same_raft_endpoints(node) {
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

        Ok(JoinPlan::PromoteExistingLearner)
    }

    async fn resolve_join_endpoints(
        node_id: NodeId,
        endpoints: Vec<Endpoint>,
    ) -> Result<Vec<ResolvedEndpoint>, MetaOperationError> {
        let mut resolved = Vec::with_capacity(endpoints.len());
        for ep in endpoints {
            let item = ResolvedEndpoint::resolve::<SP>(ep.clone())
                .await
                .map_err(|e| {
                    join_rejected(
                        format!(
                            "failed to resolve join endpoint {} for node {}: {}",
                            ep, node_id, e
                        ),
                        "unresolvable-endpoint",
                    )
                })?;
            resolved.push(item);
        }
        Ok(resolved)
    }

    async fn existing_member_endpoints(
        &self,
        membership: &Membership,
        excluding_node_id: NodeId,
    ) -> Vec<(NodeId, Endpoint)> {
        let mut endpoints: Vec<(NodeId, Endpoint)> = Vec::new();
        let mut push_unique = |owner_id: NodeId, ep: Endpoint| {
            let already_listed = endpoints
                .iter()
                .any(|(id, existing)| *id == owner_id && existing.eq_ignore_ascii_case(&ep));
            if !already_listed {
                endpoints.push((owner_id, ep));
            }
        };

        for (other_id, _) in membership.nodes() {
            if *other_id == excluding_node_id {
                continue;
            }
            if let Some(other_node) = self.sto.get_node(other_id).await {
                for ep in other_node.raft_endpoints() {
                    push_unique(*other_id, ep);
                }
            }
        }

        if self.sto.id != excluding_node_id {
            for ep in self.sto.config.configured_raft_endpoints() {
                push_unique(self.sto.id, ep);
            }
        }

        endpoints
    }

    /// Verify this leader can open a Raft transport connection (plaintext or TLS) to `node`
    /// and complete an authenticated, non-mutating `RaftService::append_entries` probe
    /// processed by `node`'s live `RaftCore`.
    ///
    /// Sending `Vote::new(0, 0)` (the minimum uncommitted vote) with a sentinel
    /// `prev_log_id` at `u64::MAX` is backward-compatible across all released versions
    /// without invoking leader discovery: any initialized peer rejects `Vote::new(0, 0)`
    /// immediately with `HigherVote`, and a pristine unjoined peer rejects the sentinel
    /// `prev_log_id` immediately with `Conflict`, mutating neither vote, lease, nor log
    /// while still failing if TLS, `RaftSecretChecker`, `RaftService`, or `RaftCore` fails.
    pub(super) async fn probe_peer(
        &self,
        node_id: NodeId,
        node: &Node,
        timeout: Duration,
    ) -> Result<(), MetaOperationError> {
        let target = RaftPeerTarget::of_node(node, &self.sto.config)
            .await
            .map_err(|e| {
                join_rejected(
                    format!("invalid raft transport target for node {}: {}", node_id, e),
                    "invalid-peer-target",
                )
            })?;

        let wire_probe = rft::AppendEntriesRequest::from(AppendEntriesRequest {
            vote: Vote::new(0, 0),
            prev_log_id: Some(new_log_id(0, 0, u64::MAX)),
            entries: Vec::new(),
            leader_commit: None,
        });
        let raft_req = GrpcHelper::encode_raft_request(&wire_probe).map_err(|e| {
            join_rejected(
                format!("failed to encode raft probe for node {}: {}", node_id, e),
                "invalid-peer-target",
            )
        })?;

        let probe = async {
            let mut client = connect_raft_service(&target, &self.sto.config)
                .await
                .map_err(|e| e.to_string())?;
            let reply = client
                .append_entries(raft_req)
                .await
                .map_err(|status| format!("raft AppendEntries probe failed: {}", status))?
                .into_inner();
            if !reply.error.is_empty() {
                return Err(format!(
                    "raft AppendEntries probe returned error: {}",
                    reply.error
                ));
            }
            Ok(())
        };

        match tokio::time::timeout(timeout, probe).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(join_rejected(
                format!(
                    "cannot reach RaftService on joining node {} at {}: {}",
                    node_id, target, e
                ),
                "peer-unreachable",
            )),
            Err(_) => Err(join_rejected(
                format!(
                    "timed out after {:?} probing joining node {} at {}",
                    timeout, node_id, target
                ),
                "peer-connect-timeout",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_runtime_api::TokioRuntime;

    use super::*;

    #[tokio::test]
    async fn test_resolved_endpoint_conflicts_with() -> anyhow::Result<()> {
        let cand =
            ResolvedEndpoint::resolve::<TokioRuntime>(Endpoint::new("127.0.0.1", 28004)).await?;

        assert!(
            cand.conflicts_with::<TokioRuntime>(&Endpoint::new("127.0.0.1", 28004))
                .await?
        );
        assert!(
            cand.conflicts_with::<TokioRuntime>(&Endpoint::new("localhost", 28004))
                .await?
        );
        assert!(
            !cand
                .conflicts_with::<TokioRuntime>(&Endpoint::new("127.0.0.1", 28005))
                .await?
        );
        assert!(
            !cand
                .conflicts_with::<TokioRuntime>(&Endpoint::new("127.0.0.2", 28004))
                .await?
        );
        assert!(
            !cand
                .conflicts_with::<TokioRuntime>(&Endpoint::new("bad\0host", 28005))
                .await?
        );
        assert!(
            cand.conflicts_with::<TokioRuntime>(&Endpoint::new("bad\0host", 28004))
                .await
                .is_err()
        );

        Ok(())
    }
}
