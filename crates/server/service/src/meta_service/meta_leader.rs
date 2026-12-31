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

use std::io;
use std::time::Duration;
use std::time::SystemTime;

use anyerror::AnyError;
use databend_base::counter::Counter;
use databend_meta_proto::protobuf::KvGetManyRequest;
use databend_meta_proto::protobuf::StreamItem;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_types::AppliedState;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::raft_types::ClientWriteError;
use databend_meta_types::raft_types::MembershipNode;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::raft_types::RaftError;
use futures::Stream;
use futures::StreamExt;
use futures::TryStreamExt;
use log::debug;
use log::info;
use log::warn;
use maplit::btreemap;
use maplit::btreeset;
use openraft::ChangeMembers;
use openraft::async_runtime::WatchReceiver;
use tonic::Status;
use tonic::codegen::BoxStream;

use crate::errors::MetaDataReadError;
use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::JoinRequest;
use crate::message::LeaveRequest;
use crate::message::ReadRequest;
use crate::meta_node::meta_node::MetaRaft;
use crate::meta_service::MetaNode;
use crate::meta_service::join_admission::JoinPlan;
use crate::meta_service::join_admission::PEER_CONNECT_TIMEOUT;
use crate::meta_service::join_admission::learner_heartbeat_timeout;
use crate::meta_service::join_admission::probe_peer_connect;
use crate::meta_service::join_admission::validate_and_plan_join;
use crate::meta_service::join_admission::wait_for_learner_heartbeat;
use crate::meta_service::meta_operation_error::MetaOperationError;
use crate::metrics::ProposalPending;
use crate::metrics::server_metrics;
use crate::request_handling::Handler;
use crate::request_handling::ReadItem;
use crate::store::RaftStore;

/// The container of APIs of the leader in a meta service cluster.
///
/// A leader does not imply it is actually the leader granted by the cluster.
/// It just means it believes it is the leader and have not yet perceived there is other newer leader.
pub struct MetaLeader<'a, SP: SpawnApi> {
    sto: &'a RaftStore<SP>,
    raft: &'a MetaRaft<SP>,
}

#[async_trait::async_trait]
impl<SP: SpawnApi> Handler<ForwardRequestBody> for MetaLeader<'_, SP> {
    #[fastrace::trace]
    async fn handle(
        &self,
        req: ForwardRequest<ForwardRequestBody>,
    ) -> Result<ForwardResponse, MetaOperationError> {
        let id = self.sto.id;
        debug!("id={} handle(ForwardRequestBody): {:?}", id, req);

        match req.body {
            ForwardRequestBody::Ping => Ok(ForwardResponse::Pong),

            ForwardRequestBody::Join(join_req) => {
                self.join(join_req).await?;
                Ok(ForwardResponse::Join(()))
            }
            ForwardRequestBody::Leave(leave_req) => {
                self.leave(leave_req).await?;
                Ok(ForwardResponse::Leave(()))
            }
            ForwardRequestBody::Write(entry) => {
                let res = self.write(entry.clone()).await?;
                Ok(ForwardResponse::AppliedState(res))
            }

            ForwardRequestBody::GetKV(req) => {
                let sm = self.sto.get_state_machine();
                let v = sm.get_kv(&req.key).await.map_err(|e| {
                    MetaOperationError::from(MetaDataReadError::new("get_kv", &req.key, &e))
                })?;
                Ok(ForwardResponse::GetKV(v))
            }
            ForwardRequestBody::MGetKV(req) => {
                let sm = self.sto.get_state_machine();
                let v = sm.mget_kv(&req.keys).await.map_err(|e| {
                    MetaOperationError::from(MetaDataReadError::new("mget_kv", "", &e))
                })?;
                Ok(ForwardResponse::MGetKV(v))
            }
            ForwardRequestBody::ListKV(req) => {
                let sm = self.sto.get_state_machine();
                let read_err = |e: io::Error| {
                    MetaOperationError::from(MetaDataReadError::new(
                        "list_kv_collect",
                        &req.prefix,
                        &e,
                    ))
                };
                let strm = sm.list_kv(&req.prefix, None).await.map_err(read_err)?;
                let v = strm.try_collect().await.map_err(read_err)?;
                Ok(ForwardResponse::ListKV(v))
            }
        }
    }
}

#[async_trait::async_trait]
impl<SP: SpawnApi> Handler<ReadRequest> for MetaLeader<'_, SP> {
    #[fastrace::trace]
    async fn handle(
        &self,
        req: ForwardRequest<ReadRequest>,
    ) -> Result<BoxStream<ReadItem>, MetaOperationError> {
        let id = self.sto.id;
        debug!("id={} handle(ReadRequest): {:?}", id, req);

        let sm = self.sto.get_state_machine();

        match req.body {
            ReadRequest::GetKV(req) => {
                let v = sm.get_kv(&req.key).await.map_err(|e| {
                    MetaOperationError::from(MetaDataReadError::new("get_kv", &req.key, &e))
                })?;

                let item = (req.key.clone(), v);
                Ok(futures::stream::iter([Ok(item)]).boxed())
            }

            ReadRequest::MGetKV(req) => {
                let keys = futures::stream::iter(req.keys).map(Ok).boxed();
                let strm = sm.get_many_kv(keys);

                Ok(strm.map_err(|e| Status::internal(e.to_string())).boxed())
            }

            ReadRequest::ListKV(req) => {
                let strm = sm.list_kv(&req.prefix, None).await.map_err(|e| {
                    MetaOperationError::from(MetaDataReadError::new("list_kv", &req.prefix, &e))
                })?;

                Ok(strm
                    .map_ok(|(key, value)| (key, Some(value)))
                    .map_err(|e| Status::internal(e.to_string()))
                    .boxed())
            }
        }
    }
}

impl<'a, SP: SpawnApi> MetaLeader<'a, SP> {
    pub fn new(meta_node: &'a MetaNode<SP>) -> MetaLeader<'a, SP> {
        MetaLeader {
            sto: &meta_node.raft_store,
            raft: &meta_node.raft,
        }
    }

    /// Join a new node to the cluster.
    ///
    /// Validates the request and checks peer connectivity before modifying Raft state,
    /// then admits new nodes as learners first (which cannot disrupt voter quorum),
    /// waits for a live Raft heartbeat acknowledgement, and promotes to voter only
    /// once the peer responds. If a newly added learner never acknowledges a heartbeat,
    /// it is rolled back cleanly.
    ///
    /// If the node is already in cluster membership with matching Raft addresses and at
    /// least the requested role, it returns Ok.
    #[fastrace::trace]
    pub async fn join(&self, req: JoinRequest) -> Result<(), MetaOperationError> {
        let node_id = req.node_id;
        let node = req.node();
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = metrics.membership_config.membership();

        let plan = validate_and_plan_join(self.sto, membership, &req).await?;
        if plan == JoinPlan::AlreadySatisfied {
            return Ok(());
        }

        probe_peer_connect(node_id, &node, &self.sto.config, PEER_CONNECT_TIMEOUT).await?;

        let probe_timeout = learner_heartbeat_timeout(&self.sto.config);
        let before_hb = self
            .raft
            .metrics()
            .borrow_watched()
            .heartbeat
            .as_ref()
            .and_then(|hb| hb.get(&node_id))
            .and_then(|ts| ts.as_ref())
            .map(|ts| **ts);

        match plan {
            JoinPlan::AlreadySatisfied => Ok(()),
            JoinPlan::PromoteExistingLearner => {
                let _ = self.raft.trigger().reset_backoff([node_id]).await;
                let _ = self.raft.trigger().heartbeat().await;
                wait_for_learner_heartbeat(self.raft, node_id, before_hb, probe_timeout).await?;

                self.raft
                    .change_membership(ChangeMembers::AddVoterIds(btreeset! {node_id}), false)
                    .await?;
                Ok(())
            }
            JoinPlan::AdmitNew { promote_to_voter } => {
                // Node is verified not to be in membership; overriding replaces any stale
                // orphaned node record left behind by an earlier failed join or removal.
                let ent = LogEntry::new(Cmd::AddNode {
                    node_id,
                    node,
                    overriding: true,
                });
                self.write(ent).await?;

                let add_learner_res = self
                    .raft
                    .change_membership(
                        ChangeMembers::AddNodes(btreemap! {node_id => MembershipNode {}}),
                        false,
                    )
                    .await;
                if let Err(err) = add_learner_res {
                    if !matches!(
                        err,
                        RaftError::APIError(ClientWriteError::ForwardToLeader(_))
                    ) {
                        self.remove_node_record_best_effort(node_id).await;
                    }
                    return Err(err.into());
                }

                if let Err(err) =
                    wait_for_learner_heartbeat(self.raft, node_id, before_hb, probe_timeout).await
                {
                    if !matches!(err, MetaOperationError::ForwardToLeader(_)) {
                        self.rollback_learner(node_id).await;
                    }
                    return Err(err);
                }

                if promote_to_voter {
                    self.raft
                        .change_membership(ChangeMembers::AddVoterIds(btreeset! {node_id}), false)
                        .await?;
                }

                Ok(())
            }
        }
    }

    async fn rollback_learner(&self, node_id: NodeId) {
        warn!(
            "rolling back unreachable learner {} after failed join verification",
            node_id
        );

        if let Err(e) = self
            .raft
            .change_membership(ChangeMembers::RemoveNodes(btreeset! {node_id}), false)
            .await
        {
            warn!(
                "failed to remove unreachable learner {} from membership: {}",
                node_id, e
            );
            return;
        }

        self.remove_node_record_best_effort(node_id).await;
    }

    async fn remove_node_record_best_effort(&self, node_id: NodeId) {
        if let Err(e) = self.write(LogEntry::new(Cmd::RemoveNode { node_id })).await {
            warn!(
                "failed to remove node record for rolled-back node {}: {}",
                node_id, e
            );
        }
    }

    /// A node leave the cluster.
    ///
    /// - Remove the node from membership.
    /// - Stop replication.
    /// - Remove the node from cluster.
    ///
    /// If the node is not in cluster membership, it still returns Ok.
    #[fastrace::trace]
    pub async fn leave(&self, req: LeaveRequest) -> Result<(), MetaOperationError> {
        let node_id = req.node_id;

        if node_id == self.sto.id {
            return Err(MetaDataReadError::new(
                "leave",
                format!("can not leave id={} via itself", node_id),
                &AnyError::error("leave-via-self"),
            )
            .into());
        }

        let membership = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .clone();

        if let Err(e) = self.can_leave(node_id, &membership) {
            info!("no need to leave: {}", e);
            return Ok(());
        }

        // 1. Remove it from membership if present.
        if membership.voter_ids().any(|id| id == node_id) {
            self.raft
                .change_membership(ChangeMembers::RemoveVoters(btreeset! {node_id}), false)
                .await?;
        } else if membership.get_node(&node_id).is_some() {
            self.raft
                .change_membership(ChangeMembers::RemoveNodes(btreeset! {node_id}), false)
                .await?;
        }

        // 2. Remove node info if present.
        if self.sto.get_node(&node_id).await.is_some() {
            let ent = LogEntry::new(Cmd::RemoveNode { node_id });
            self.write(ent).await?;
        }

        Ok(())
    }

    /// Write a log through local raft node and return the states before and after applying the log.
    ///
    /// If the raft node is not a leader, it returns MetaRaftError::ForwardToLeader.
    #[fastrace::trace]
    pub async fn write(
        &self,
        mut entry: LogEntry,
    ) -> Result<AppliedState, RaftError<ClientWriteError>> {
        // Add consistent clock time to log entry.
        entry.time_ms = Some(since_epoch().as_millis() as u64);

        // report metrics
        let _guard = ProposalPending::guard();

        info!("write LogEntry: {}", entry);
        let write_res = self.raft.client_write(entry).await;

        match write_res {
            Ok(resp) => {
                info!(
                    "raft.client_write res ok: log_id: {}, data: {}, membership: {:?}",
                    resp.log_id, resp.data, resp.membership
                );
                Ok(resp.data)
            }
            Err(raft_err) => {
                server_metrics::incr_proposals_failed();
                info!("raft.client_write res err: {:?}", raft_err);
                Err(raft_err)
            }
        }
    }

    /// Check if a node is allowed to leave the cluster.
    ///
    /// A cluster must have at least one node in it.
    fn can_leave(
        &self,
        id: NodeId,
        membership: &databend_meta_types::raft_types::Membership,
    ) -> Result<(), String> {
        info!("check can_leave: id: {}, membership: {:?}", id, membership);

        let last_config = membership.get_joint_config().last().unwrap();

        if last_config.contains(&id) && last_config.len() == 1 {
            return Err(format!("can not remove the last node: {:?}", last_config));
        }

        Ok(())
    }

    /// List key-value pairs by prefix.
    ///
    /// Returns a stream of `StreamItem` wrapped in tonic's `BoxStream`,
    /// which has item type `Result<StreamItem, Status>`.
    pub async fn kv_list(
        &self,
        prefix: &str,
        limit: Option<u64>,
    ) -> Result<BoxStream<StreamItem>, io::Error> {
        let strm = self.sto.get_state_machine().list_kv(prefix, limit).await?;
        let strm = strm
            .map_ok(StreamItem::from)
            .map_err(|e| Status::internal(e.to_string()));
        Ok(strm.boxed())
    }

    /// Get multiple key-value pairs by streaming keys.
    ///
    /// Processes keys lazily as they arrive, delegating to `StateMachine::get_many_kv`.
    /// Errors from the input stream are propagated to the output stream.
    /// Returns a `BoxStream<StreamItem>` (tonic's BoxStream yields `Result<StreamItem, Status>`).
    pub async fn kv_get_many(
        &self,
        input: impl Stream<Item = Result<KvGetManyRequest, Status>> + Send + 'static,
    ) -> Result<BoxStream<StreamItem>, io::Error> {
        // Convert input stream: extract keys and map Status errors to io::Error
        let keys = input.map(|res| {
            res.map(|r| r.key)
                .map_err(|e| io::Error::other(e.to_string()))
        });

        // The state machine passes on an error of the input stream
        let strm = self.sto.get_state_machine().get_many_kv(keys.boxed());

        // Convert io::Error to Status for the output stream
        let strm = strm
            .map_ok(StreamItem::from)
            .map_err(|e| Status::internal(e.to_string()));
        Ok(Box::pin(strm))
    }
}

fn since_epoch() -> Duration {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
}
