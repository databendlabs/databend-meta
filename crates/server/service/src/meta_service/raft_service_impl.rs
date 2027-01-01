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

//! Meta service impl a grpc server that serves both raft protocol: append_entries, vote and install_snapshot.
//! It also serves RPC for user-data access.

use std::io;
use std::sync::Arc;

use databend_base::counter::Counter;
use databend_meta_leveled_store::persisted_codec::PersistedCodec;
use databend_meta_raft_config::data_version::DATA_VERSION;
use databend_meta_raft_config::snapshot_config::SnapshotConfig;
use databend_meta_raft_types as rft;
use databend_meta_raft_types::protobuf as rpb;
use databend_meta_raft_types::protobuf::InstallEntryV004;
use databend_meta_raft_types::protobuf::InstallSnapshotResponseV004;
use databend_meta_raft_types::protobuf::RaftJsonReply;
use databend_meta_raft_types::protobuf::RaftJsonRequest;
use databend_meta_raft_types::protobuf::RaftStreamItem;
use databend_meta_raft_types::protobuf::SnapshotChunkRequestV003;
use databend_meta_raft_types::protobuf::SnapshotResponseV003;
use databend_meta_raft_types::protobuf::raft_service_server::RaftService;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_snapshot_db::DB;
use databend_meta_snapshot_db::Snapshot;
use databend_meta_snapshot_store::MetaSnapshotId;
use databend_meta_snapshot_store::SnapshotWriter;
use databend_meta_snapshot_store::open_snapshot::OpenSnapshot;
use databend_meta_snapshot_store::received::Received;
use databend_meta_snapshot_store::write_entry::WriteEntry;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::SnapshotMeta;
use databend_meta_types::raft_types::TransferLeaderRequest;
use databend_meta_types::raft_types::TransferLeaderResponse;
use databend_meta_types::raft_types::VoteRequest;
use databend_meta_types::sys_data::SysData;
use fastrace::func_name;
use fastrace::func_path;
use futures::StreamExt;
use futures::TryStreamExt;
use log::error;
use log::info;
use log::warn;
use openraft::MessageSummary;
use raft_metrics::network::incr_snapshot_recvfrom_result;
use seq_marked::SeqMarked;
use state_machine_api::MetaValue;
use state_machine_api::SeqV;
use tonic::Request;
use tonic::Response;
use tonic::Status;
use tonic::Streaming;
use tonic::codegen::BoxStream;

use crate::errors::MetaAPIError;
use crate::errors::MetaNetworkError;
use crate::grpc_helper::GrpcHelper;
use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::ReadRequest;
use crate::message::forward_error_reply;
use crate::message::refuse_forwarded_write;
use crate::meta_service::MetaNode;
use crate::metrics::raft_metrics;

pub struct RaftServiceImpl<SP: SpawnApi> {
    pub meta_node: Arc<MetaNode<SP>>,
}

impl<SP: SpawnApi> RaftServiceImpl<SP> {
    pub fn create(meta_node: Arc<MetaNode<SP>>) -> Self {
        Self { meta_node }
    }

    fn incr_meta_metrics_recv_bytes_from_peer(&self, request: &Request<RaftJsonRequest>) {
        if let Some(addr) = request.remote_addr() {
            let message: &RaftJsonRequest = request.get_ref();
            let bytes = message.data.len() as u64;
            raft_metrics::network::incr_recvfrom_bytes(addr.to_string(), bytes);
        }
    }

    async fn do_install_snapshot_v003(
        &self,
        request: Request<Streaming<SnapshotChunkRequestV003>>,
    ) -> Result<Response<SnapshotResponseV003>, Status> {
        let addr = remote_addr(&request);

        let received = self.receive_binary_snapshot(request).await?;

        let Received {
            vote: req_vote,
            snapshot_meta,
            snapshot_id,
            storage_path,
            temp_rel_path,
            ..
        } = received;

        let raft_config = &self.meta_node.raft_store.config;

        let db = DB::open_snapshot(
            &storage_path,
            &temp_rel_path,
            snapshot_id,
            raft_config.to_rotbl_config(),
        )
        .map_err(|e| {
            Status::internal(format!(
                "Fail to open snapshot: {:?}, snapshot_meta:{:?} path: {}/{}",
                e, &snapshot_meta, storage_path, temp_rel_path
            ))
        })?;

        let snapshot = Snapshot {
            meta: snapshot_meta,
            snapshot: db,
        };

        let res = self
            .meta_node
            .raft
            .install_full_snapshot(req_vote, snapshot)
            .await
            .map_err(GrpcHelper::internal_err);

        incr_snapshot_recvfrom_result(addr.clone(), res.is_ok());

        let resp = res?;

        let resp = SnapshotResponseV003::new_with_vote(resp.vote);
        Ok(Response::new(resp))
    }

    /// Install snapshot using V004 streaming protocol.
    /// Receives KV entries and builds snapshot incrementally using SnapshotWriter.
    /// More memory efficient than V003 as it processes data as it arrives.
    async fn do_install_snapshot_v004(
        &self,
        request: Request<Streaming<InstallEntryV004>>,
    ) -> Result<Response<InstallSnapshotResponseV004>, Status> {
        let addr = remote_addr(&request);

        let _guard = snapshot_recv_inflight(&addr).counted_guard();

        let mut strm = request.into_inner();

        // Create snapshot config and SnapshotWriter
        let snapshot_config = SnapshotConfig::new(
            DATA_VERSION,
            self.meta_node.raft_store.config.as_ref().clone(),
        );
        let writer = SnapshotWriter::<SP>::new(&snapshot_config)
            .map_err(|e| Status::internal(format!("Failed to create SnapshotWriter: {}", e)))?;

        let (write_tx, jh) = writer.spawn_writer_thread("install_snapshot_v004");

        let mut commit = None;

        while let Some(entry) = strm
            .try_next()
            .await
            .map_err(|e| Status::internal(format!("Failed to receive snapshot entry: {:?}", e)))?
        {
            for kv in entry.key_values {
                if let Some(pb_seq_v) = kv.value {
                    let seq_v = SeqV::from(pb_seq_v);
                    let seq_marked_mv = SeqMarked::<MetaValue>::from(seq_v);
                    let seq_marked = seq_marked_mv
                        .encode_to()
                        .map_err(|e| Status::internal(format!("Failed to convert SeqV: {}", e)))?;

                    let data_entry = WriteEntry::Data((kv.key, seq_marked));

                    write_tx
                        .send(data_entry)
                        .await
                        .map_err(|_| Status::internal("Failed to send KV data to writer thread"))?;
                }
            }

            if let Some(c) = entry.commit {
                commit = Some(c);
                break;
            }
        }

        let Some(commit) = commit else {
            return Err(Status::invalid_argument(
                "No commit received from snapshot stream",
            ));
        };

        let pb_vote = commit.vote.ok_or_else(|| {
            Status::invalid_argument("None vote received from commit in snapshot stream")
        })?;

        let req_vote = pb_vote.into();

        let sys_data: rft::SysData = serde_json::from_str(&commit.sys_data)
            .map_err(|e| Status::invalid_argument(format!("Invalid sys_data JSON: {}", e)))?;
        let sys_data = SysData::from(sys_data);

        let snapshot_id: MetaSnapshotId = commit
            .snapshot_id
            .parse()
            .map_err(|e| Status::invalid_argument(format!("Invalid snapshot_id: {}", e)))?;

        let finish_entry = WriteEntry::Finish((snapshot_id.clone(), sys_data.clone()));
        write_tx
            .send(finish_entry)
            .await
            .map_err(|_| Status::internal("Failed to send finish signal to writer thread"))?;

        let db = jh
            .await
            .map_err(|e| Status::internal(format!("Writer thread panicked: {:?}", e)))?
            .map_err(|e| Status::internal(format!("Writer failed: {}", e)))?;

        // Create the snapshot with proper metadata from sys_data
        let snapshot_meta = SnapshotMeta {
            last_log_id: *sys_data.last_applied_ref(),
            last_membership: sys_data.last_membership_ref().clone(),
        };

        let snapshot = Snapshot {
            meta: snapshot_meta,
            snapshot: db,
        };

        let res = self
            .meta_node
            .raft
            .install_full_snapshot(req_vote, snapshot)
            .await
            .map_err(|e| Status::internal(format!("Failed to install snapshot: {}", e)));

        incr_snapshot_recvfrom_result(addr.clone(), res.is_ok());

        let snapshot_response = res?;

        info!("V004 snapshot installation completed successfully");

        // Use the response vote from raft instead of the request vote
        let resp = InstallSnapshotResponseV004 {
            vote: Some(rpb::Vote::from(snapshot_response.vote)),
        };
        Ok(Response::new(resp))
    }

    /// Receive a single file snapshot in binary chunks.
    ///
    /// Returns the (snapshot-format, request-vote, snapshot-meta, file-temp-path).
    async fn receive_binary_snapshot(
        &self,
        request: Request<Streaming<SnapshotChunkRequestV003>>,
    ) -> Result<Received, Status> {
        let addr = remote_addr(&request);

        let _guard = snapshot_recv_inflight(&addr).counted_guard();

        let ss_store = self.meta_node.raft_store.state_machine().snapshot_store();

        let mut receiver = ss_store.new_receiver(&addr).map_err(io_err_to_status)?;
        receiver.set_on_recv_callback(new_incr_recvfrom_bytes(addr.clone()));

        let (tx, join_handle) = receiver.spawn_receiving_thread("receive_binary_snapshot");

        let mut strm = request.into_inner();

        #[allow(unused_must_use)]
        SP::spawn(
            async move {
                while let Some(chunk) = strm.try_next().await.inspect_err(|e| {
                    error!("fail to receive binary snapshot chunk: {:?}", e);
                })? {
                    let res = tx.send(chunk).await;
                    if res.is_err() {
                        info!("fail to send snapshot chunk to receiver thread; Stop receiving");
                        break;
                    }
                }
                Ok::<(), Status>(())
            },
            Some("receive_binary_snapshot".into()),
        );

        let received = join_handle
            .await
            // join error
            .map_err(|_e| {
                warn!("receiver thread quit");
                Status::aborted("snapshot receiver thread is closed without finishing")
            })?
            // io error
            .map_err(io_err_to_status)?
            // unfinished error
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        Ok(received)
    }

    async fn handle_transfer_leader_request(
        &self,
        request: Request<rpb::TransferLeaderRequest>,
        rpc_name: &str,
    ) -> Result<TransferLeaderResponse, Status> {
        let remote_addr = remote_addr(&request);
        let req = request.into_inner();
        let req: TransferLeaderRequest = req.try_into()?;
        let req_str = req.to_string();

        info!("RaftServiceImpl::{rpc_name}: from:{remote_addr} start: {req_str}");

        let resp = self
            .meta_node
            .raft
            .handle_transfer_leader(req)
            .await
            .map_err(GrpcHelper::internal_err)?;

        info!("RaftServiceImpl::{rpc_name}: from:{remote_addr} done: {req_str}");

        Ok(resp)
    }
}

#[async_trait::async_trait]
impl<SP: SpawnApi> RaftService for RaftServiceImpl<SP> {
    async fn forward(
        &self,
        request: Request<RaftJsonRequest>,
    ) -> Result<Response<RaftJsonReply>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let forward_req = ForwardRequest::<ForwardRequestBody>::try_from(request.into_inner())?;

            if forward_req.forward_to_leader == 0
                && matches!(forward_req.body, ForwardRequestBody::Ping)
            {
                self.meta_node
                    .raft
                    .with_raft_state(|_| ())
                    .await
                    .map_err(GrpcHelper::internal_err)?;
                return Ok(Response::new(RaftJsonReply::from(ForwardResponse::Pong)));
            }

            // A node of an older version may forward a write this version
            // refuses to propose.
            if let ForwardRequestBody::Write(entry) = &forward_req.body {
                if let Err(e) = refuse_forwarded_write(entry) {
                    let api_err = MetaAPIError::from(MetaNetworkError::from(e));
                    return Ok(Response::new(forward_error_reply(api_err)));
                }
            }

            let res = self
                .meta_node
                .handle_forwardable_request(forward_req)
                .await
                .map(|(_ep, resp)| resp);

            let reply = match res {
                Ok(resp) => RaftJsonReply::from(resp),
                Err(e) => forward_error_reply(e.into()),
            };

            Ok(Response::new(reply))
        })
        .await
    }

    type KvReadV1Stream = BoxStream<RaftStreamItem>;

    async fn kv_read_v1(
        &self,
        request: Request<RaftJsonRequest>,
    ) -> Result<Response<Self::KvReadV1Stream>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let forward_req = ForwardRequest::<ReadRequest>::try_from(request.into_inner())?;

            let (endpoint, strm) = self
                .meta_node
                .handle_forwardable_request(forward_req)
                .await
                .map_err(GrpcHelper::internal_err)?;

            let strm = strm.map_ok(RaftStreamItem::from);

            let mut resp = Response::new(strm.boxed() as Self::KvReadV1Stream);
            GrpcHelper::add_response_meta_leader(&mut resp, endpoint.as_ref());

            Ok(resp)
        })
        .await
    }

    async fn append_entries(
        &self,
        request: Request<RaftJsonRequest>,
    ) -> Result<Response<RaftJsonReply>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let remote_addr = remote_addr(&request);
            self.incr_meta_metrics_recv_bytes_from_peer(&request);

            let ae_req: rft::AppendEntriesRequest = GrpcHelper::parse(&request.into_inner().data)?;
            let ae_req = AppendEntriesRequest::from(ae_req);
            let req_summary = ae_req.summary();
            let raft = &self.meta_node.raft;

            info!(
                "RaftServiceImpl::append_entries: from:{remote_addr} {}",
                req_summary
            );

            let resp = raft
                .append_entries(ae_req)
                .await
                .map_err(GrpcHelper::internal_err)?;

            info!(
                "RaftServiceImpl::append_entries: from:{remote_addr} done: {}",
                req_summary
            );

            // Keep the existing unary wire response; AppendResult itself is not a wire type.
            let response = databend_meta_types::raft_types::AppendEntriesResponse::from(resp);
            GrpcHelper::ok_response(&response)
        })
        .await
    }

    async fn install_snapshot_v003(
        &self,
        request: Request<Streaming<SnapshotChunkRequestV003>>,
    ) -> Result<Response<SnapshotResponseV003>, Status> {
        SP::trace_request(func_path!(), request, |request| {
            self.do_install_snapshot_v003(request)
        })
        .await
    }

    async fn install_snapshot_v004(
        &self,
        request: Request<Streaming<InstallEntryV004>>,
    ) -> Result<Response<InstallSnapshotResponseV004>, Status> {
        SP::trace_request(func_path!(), request, |request| {
            self.do_install_snapshot_v004(request)
        })
        .await
    }

    async fn vote(
        &self,
        request: Request<RaftJsonRequest>,
    ) -> Result<Response<RaftJsonReply>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let remote_addr = remote_addr(&request);
            self.incr_meta_metrics_recv_bytes_from_peer(&request);

            let v_req: VoteRequest = GrpcHelper::parse(&request.into_inner().data)?;

            let v_req_summary = v_req.summary();

            info!(
                "RaftServiceImpl::vote: from:{remote_addr} start: {}",
                v_req_summary
            );

            let raft = &self.meta_node.raft;

            let resp = raft.vote(v_req).await.map_err(GrpcHelper::internal_err)?;

            info!(
                "RaftServiceImpl::vote: from:{remote_addr} done: {}",
                v_req_summary
            );

            GrpcHelper::ok_response(&resp)
        })
        .await
    }

    async fn vote_v001(
        &self,
        request: Request<rpb::VoteRequest>,
    ) -> Result<Response<rpb::VoteResponse>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let remote_addr = remote_addr(&request);
            let v_req_pb = request.into_inner();

            let v_req: VoteRequest = v_req_pb.into();

            let v_req_summary = v_req.summary();

            info!(
                "RaftServiceImpl::vote_v001: from:{remote_addr} start: {}",
                v_req_summary
            );

            let raft = &self.meta_node.raft;

            let resp = raft.vote(v_req).await.map_err(GrpcHelper::internal_err)?;

            info!(
                "RaftServiceImpl::vote_v001: from:{remote_addr} done: {}",
                v_req_summary
            );

            let resp_pb = rpb::VoteResponse::from(resp);
            Ok(Response::new(resp_pb))
        })
        .await
    }

    type AppendV002Stream = BoxStream<rpb::AppendResponse>;

    async fn append_v002(
        &self,
        request: Request<Streaming<rpb::AppendRequest>>,
    ) -> Result<Response<Self::AppendV002Stream>, Status> {
        let remote_addr = remote_addr(&request);
        info!("RaftServiceImpl::append_v002: from:{remote_addr}");

        let input = request.into_inner();

        // Convert pb stream → native AppendEntriesRequest stream.
        // On receive or conversion error, log and terminate the input stream.
        let addr = remote_addr.clone();
        let mut running_rx = self.meta_node.running_rx.clone();
        let input_stream = input
            .map(move |r| match r {
                Ok(pb_req) => pb_req
                    .try_into_raft()
                    .map_err(|e| Status::invalid_argument(e.to_string())),
                Err(e) => Err(e),
            })
            .take_while(move |r| {
                if let Err(e) = r {
                    warn!("append_v002: from:{} input error: {}", addr, e);
                }
                futures::future::ready(r.is_ok())
            })
            .map(|r| r.unwrap());

        let input_stream = input_stream.take_until(async move {
            let _ = running_rx.changed().await;
            info!(
                "append_v002: from:{} shutting down input stream",
                remote_addr
            );
        });

        let raft = &self.meta_node.raft;
        let output = raft.stream_append(input_stream);

        let output_stream = output.map(|result| match result {
            Ok(append_result) => Ok(rpb::AppendResponse::from_append_result(append_result)),
            Err(fatal) => Err(Status::internal(fatal.to_string())),
        });

        Ok(Response::new(Box::pin(output_stream)))
    }

    async fn transfer_leader(
        &self,
        request: Request<rpb::TransferLeaderRequest>,
    ) -> Result<Response<rpb::RaftEmpty>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let _ = self
                .handle_transfer_leader_request(request, func_name!())
                .await?;

            Ok(Response::new(rpb::RaftEmpty {}))
        })
        .await
    }

    async fn transfer_leader_v001(
        &self,
        request: Request<rpb::TransferLeaderRequest>,
    ) -> Result<Response<rpb::TransferLeaderResponse>, Status> {
        SP::trace_request(func_path!(), request, |request| async {
            let resp = self
                .handle_transfer_leader_request(request, func_name!())
                .await?;

            Ok(Response::new(rpb::TransferLeaderResponse::from(resp)))
        })
        .await
    }
}

/// Get remote address from tonic request.
fn remote_addr<T>(request: &Request<T>) -> String {
    request
        .remote_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|| "unknown address".to_string())
}

/// Create a function that increases metric value of inflight snapshot receiving.
fn snapshot_recv_inflight(addr: impl ToString) -> impl FnMut(i64) {
    move |i: i64| raft_metrics::network::incr_snapshot_recvfrom_inflight(addr.to_string(), i)
}

/// Create a function that increases metric value of bytes received from a peer.
fn new_incr_recvfrom_bytes(addr: impl ToString) -> impl Fn(u64) + Send {
    let addr = addr.to_string();
    move |size: u64| raft_metrics::network::incr_recvfrom_bytes(addr.clone(), size)
}

fn io_err_to_status(e: io::Error) -> Status {
    match e.kind() {
        io::ErrorKind::InvalidInput => Status::invalid_argument(e.to_string()),
        _ => Status::internal(e.to_string()),
    }
}
