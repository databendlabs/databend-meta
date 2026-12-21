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

use std::any::Any;
use std::future;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use databend_base::futures::ElapsedFutureExt;
use databend_meta_grpc_types as gt;
use databend_meta_kvapi::UpsertKVReply;
use databend_meta_proto::protobuf as pb;
use databend_meta_proto::protobuf::KeysCount;
use databend_meta_proto::protobuf::KeysLayoutRequest;
use databend_meta_proto::protobuf::KvGetManyRequest;
use databend_meta_proto::protobuf::MemberListRequest;
use databend_meta_proto::protobuf::StreamItem;
use databend_meta_proto::protobuf::TxnReply;
use databend_meta_proto::protobuf::TxnRequest;
use databend_meta_proto::protobuf::WatchRequest;
use databend_meta_proto::protobuf::WatchResponse;
use databend_meta_runtime_api::SpawnApi;
use databend_meta_store_compat::db_exporter::DBExporter;
use databend_meta_types::AppliedState;
use databend_meta_types::CheckCascade;
use databend_meta_types::Cmd;
use databend_meta_types::Endpoint;
use databend_meta_types::InvalidReply;
use databend_meta_types::LogEntry;
use databend_meta_types::Node;
use databend_meta_types::UpsertKV;
use databend_meta_types::kv_transaction;
use databend_meta_types::raft_types::Fatal;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::raft_types::RaftMetrics;
use databend_meta_types::raft_types::Wait;
use databend_meta_types::raft_types::WatchReceiver;
use databend_meta_types::sys_data::SysData;
use databend_meta_types::txn_request::UNKNOWN_OPERATION;
use display_more::DisplayOptionExt;
use futures::Stream;
use futures::stream::BoxStream;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tonic::Status;

use crate::analysis::count_prefix::count_prefix;
use crate::analysis::request_histogram;
use crate::grpc_helper::GrpcHelper;
use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::LegacyTxnReply;
use crate::message::ReadRequest;
use crate::meta_node::errors::MetaNodeStopped;
use crate::meta_node::meta_node_status::MetaNodeStatus;
use crate::meta_node::request_handler_error::ForwardRequestError;
use crate::meta_service::MetaNode;
use crate::request_handling::ReadItem;

pub type BoxFuture<T = ()> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;
pub type MetaFnOnce<Arg, Ret> = Box<dyn FnOnce(Arg) -> BoxFuture<Ret> + Send + 'static>;

/// A handle to talk to MetaNode in another runtime.
#[derive(Clone)]
pub struct MetaHandle<SP: SpawnApi> {
    pub id: NodeId,
    tx: mpsc::Sender<MetaFnOnce<Arc<MetaNode<SP>>, ()>>,
    /// The runtime containing the meta node worker.
    ///
    /// When all handles are dropped, the runtime will be dropped.
    /// Stored as `dyn Any` since we only need to keep it alive, not call methods.
    _rt: Arc<dyn Any + Send + Sync>,
}

impl<SP: SpawnApi> MetaHandle<SP> {
    pub fn new<RT: Send + Sync + 'static>(
        id: NodeId,
        tx: mpsc::Sender<MetaFnOnce<Arc<MetaNode<SP>>, ()>>,
        rt: Arc<RT>,
    ) -> Self {
        MetaHandle { id, tx, _rt: rt }
    }

    /// Run a function in meta-node
    pub async fn request<T>(
        &self,
        f: impl FnOnce(Arc<MetaNode<SP>>) -> BoxFuture<T> + Send + 'static,
    ) -> Result<T, MetaNodeStopped>
    where
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();

        let box_fn = Box::new(move |meta_node: Arc<MetaNode<SP>>| {
            let fu = async move {
                let res = f(meta_node).await;
                tx.send(res).ok();
            };
            let fu: Pin<Box<dyn Future<Output = ()> + Send + 'static>> = Box::pin(fu);
            fu
        });

        self.tx
            .send(box_fn)
            .await
            .map_err(|_e| MetaNodeStopped::new().with_context("sending request"))?;

        let got = rx
            .await
            .map_err(|_| MetaNodeStopped::new().with_context("receiving response"))?;

        Ok(got)
    }

    pub async fn get_id(&self) -> Result<NodeId, MetaNodeStopped> {
        self.request(|meta_node| Box::pin(future::ready(meta_node.raft_store.id)))
            .await
    }

    pub async fn get_meta_node(&self) -> Result<Arc<MetaNode<SP>>, MetaNodeStopped> {
        self.request(|meta_node| Box::pin(future::ready(meta_node.clone())))
            .await
    }

    pub async fn handle_upsert_kv(
        &self,
        upsert: UpsertKV,
    ) -> Result<Result<UpsertKVReply, ForwardRequestError>, MetaNodeStopped> {
        let histogram_label = request_histogram::label_for_upsert(&upsert);
        let log_info = format!("UpsertKV: {:?}", upsert);
        self.request(move |meta_node| {
            let fu = async move {
                let ent = LogEntry::new(Cmd::UpsertKV(upsert));
                let rst = meta_node.write(ent).await?;
                match rst {
                    AppliedState::KV(x) => Ok(x),
                    _ => unreachable!("expect AppliedState::KV"),
                }
            }
            .log_elapsed_info(log_info)
            .inspect_elapsed(move |_output, total, _busy| {
                request_histogram::record(&histogram_label, total);
            });

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_kv_read_v1(
        &self,
        req: ReadRequest,
    ) -> Result<
        Result<
            (
                Option<Endpoint>,
                BoxStream<'static, Result<ReadItem, Status>>,
            ),
            Status,
        >,
        MetaNodeStopped,
    > {
        self.request(move |meta_node| {
            let req = ForwardRequest::new(1, req);
            let histogram_label = request_histogram::label_for_read(&req.body);

            let fu = async move {
                meta_node
                    .handle_forwardable_request::<ReadRequest>(req.clone())
                    .log_elapsed_info(format!("ReadRequest: {:?}", req))
                    .inspect_elapsed(|_output, total, _busy| {
                        request_histogram::record(&histogram_label, total);
                    })
                    .await
                    .map_err(GrpcHelper::internal_err)
            };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_kv_list(
        &self,
        prefix: String,
        limit: Option<u64>,
    ) -> Result<BoxStream<'static, Result<StreamItem, Status>>, Status> {
        let histogram_label = "kv_list";

        let res = self
            .request(move |meta_node| {
                let fu = async move {
                    meta_node
                        .handle_kv_list(prefix.clone(), limit)
                        .log_elapsed_info(format!(
                            "KvList: prefix={}, limit={}",
                            prefix,
                            limit.display()
                        ))
                        .inspect_elapsed(|_output, total, _busy| {
                            request_histogram::record(histogram_label, total);
                        })
                        .await
                };
                Box::pin(fu)
            })
            .await;

        match res {
            Ok(inner) => inner,
            Err(stopped) => Err(Status::unavailable(stopped.to_string())),
        }
    }

    pub async fn handle_kv_get_many(
        &self,
        input: impl Stream<Item = Result<KvGetManyRequest, Status>> + Send + 'static,
    ) -> Result<BoxStream<'static, Result<StreamItem, Status>>, Status> {
        let histogram_label = "kv_get_many";

        let res = self
            .request(move |meta_node| {
                let fu = async move {
                    meta_node
                        .handle_kv_get_many(input)
                        .log_elapsed_info("KvGetMany")
                        .inspect_elapsed(|_output, total, _busy| {
                            request_histogram::record(histogram_label, total);
                        })
                        .await
                };
                Box::pin(fu)
            })
            .await;

        match res {
            Ok(inner) => inner,
            Err(stopped) => Err(Status::unavailable(stopped.to_string())),
        }
    }

    pub async fn handle_transaction(
        &self,
        txn: TxnRequest,
    ) -> Result<Result<(Option<Endpoint>, TxnReply), Status>, MetaNodeStopped> {
        let histogram_label = request_histogram::label_for_txn(&txn);
        let txn_desc = format!("TxnRequest: {:?}", txn);
        let n_operations = txn.operations.len();

        let txn = gt::txn_request_from_pb(txn);
        if txn.has_unknown_operation() {
            return Ok(Err(Status::invalid_argument(UNKNOWN_OPERATION)));
        }
        if let Err(e) = txn.check_cascade() {
            return Ok(Err(GrpcHelper::invalid_arg(e)));
        }
        let has_cascade = txn.has_cascade_operation();

        self.request(move |meta_node| {
            let ent = LogEntry::new(Cmd::Transaction(txn));
            let forward_req = ForwardRequest::new(1, ForwardRequestBody::Write(ent));

            let fu = async move {
                if has_cascade {
                    meta_node.refuse_cascade_if_disabled()?;
                }

                let (ep, forward_resp) = meta_node
                    .handle_forwardable_request(forward_req)
                    .log_elapsed_info(txn_desc)
                    .inspect_elapsed(|_output, total, _busy| {
                        request_histogram::record(&histogram_label, total);
                    })
                    .await
                    .map_err(ForwardRequestError::into_status)?;

                // A leader of a version before 260312.0.0 has already named the
                // branch that ran.
                if let ForwardResponse::LegacyTxnReply(reply) = forward_resp {
                    let LegacyTxnReply {
                        success,
                        responses,
                        execution_path,
                    } = reply;
                    let txn_reply = gt::txn_reply_by_path(success, execution_path, responses);
                    return Ok((ep, txn_reply));
                }

                let applied_state: AppliedState = forward_resp.try_into().map_err(|e| {
                    GrpcHelper::internal_err(InvalidReply::new("expect AppliedState", &e))
                })?;

                let kv_reply: kv_transaction::Reply = applied_state.try_into().map_err(|e| {
                    GrpcHelper::internal_err(InvalidReply::new("expect KvTransactionReply", &e))
                })?;
                let txn_reply: TxnReply = gt::txn_reply_to_pb(kv_reply, n_operations);

                Ok((ep, txn_reply))
            };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_kv_transaction(
        &self,
        txn: pb::KvTransactionRequest,
    ) -> Result<pb::KvTransactionReply, Status> {
        let histogram_label = "KvTransactionRequest";
        let log_msg = format!("KvTransactionRequest: {:?}", txn);
        let kv_txn: kv_transaction::Transaction =
            gt::kv_transaction_from_pb(txn).map_err(Status::invalid_argument)?;
        kv_txn.check_cascade().map_err(GrpcHelper::invalid_arg)?;

        let res = self
            .request(move |meta_node| {
                let fu = async move {
                    meta_node
                        .handle_kv_transaction(kv_txn)
                        .log_elapsed_info(log_msg)
                        .inspect_elapsed(|_output, total, _busy| {
                            request_histogram::record(histogram_label, total);
                        })
                        .await
                };
                Box::pin(fu)
            })
            .await;

        match res {
            Ok(inner) => inner.map(gt::kv_transaction_reply_to_pb),
            Err(stopped) => Err(Status::unavailable(stopped.to_string())),
        }
    }

    pub async fn handle_export(
        &self,
    ) -> Result<BoxStream<'static, Result<String, io::Error>>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft_store.clone().export() };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_snapshot_keys_layout(
        &self,
        layout_request: KeysLayoutRequest,
    ) -> Result<Result<BoxStream<'static, Result<KeysCount, io::Error>>, io::Error>, MetaNodeStopped>
    {
        self.request(move |meta_node| {
            let fu = async move {
                let db = meta_node.raft_store.get_state_machine().get_snapshot();

                if let Some(db) = db {
                    let db_exporter = DBExporter::new(&db);
                    let keys_stream = db_exporter.export_user_keys().await?;

                    // Convert the keys stream to hierarchical layout with counts
                    let layout_stream = count_prefix(keys_stream, layout_request);

                    Ok(layout_stream)
                } else {
                    let strm = futures::stream::iter([]);
                    let strm: Pin<Box<dyn Stream<Item = _> + Send + 'static>> = Box::pin(strm);
                    Ok(strm)
                }
            };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_watch(
        &self,
        watch: WatchRequest,
    ) -> Result<Result<BoxStream<'static, Result<WatchResponse, Status>>, Status>, MetaNodeStopped>
    {
        self.request(move |meta_node| {
            let fu = async move { meta_node.handle_watch(watch).await };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_member_list(
        &self,
        _request: MemberListRequest,
    ) -> Result<Vec<String>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move {
                //
                meta_node.get_grpc_advertise_addrs().await
            };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_get_sys_data(&self) -> Result<SysData, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft_store.get_state_machine().sys_data() };
            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_get_node(&self, node_id: NodeId) -> Result<Option<Node>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.get_node(&node_id).await };
            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_get_nodes(&self) -> Result<Vec<Node>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.get_nodes().await };
            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_get_status(
        &self,
        binary_version: &str,
    ) -> Result<MetaNodeStatus, MetaNodeStopped> {
        let version = binary_version.to_string();
        self.request(move |meta_node| {
            let fu = async move { meta_node.get_status(&version).await };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_raft_metrics(&self) -> Result<WatchReceiver<RaftMetrics>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft.metrics() };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_get_leader(&self) -> Result<Option<NodeId>, MetaNodeStopped> {
        let res = self
            .request(move |meta_node| {
                let fu = async move {
                    // If no metrics channel is closed, it means MetaNode is stopped.
                    meta_node
                        .get_leader()
                        .await
                        .map_err(|_| MetaNodeStopped::new().with_context("get_leader"))
                };

                Box::pin(fu)
            })
            .await?;
        res
    }

    pub async fn handle_raft_metrics_wait(
        &self,
        timeout: Option<Duration>,
    ) -> Result<Wait, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft.wait(timeout) };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_trigger_snapshot(&self) -> Result<Result<(), Fatal>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft.trigger().snapshot().await };

            Box::pin(fu)
        })
        .await
    }

    pub async fn handle_trigger_transfer_leader(
        &self,
        to: NodeId,
    ) -> Result<Result<(), Fatal>, MetaNodeStopped> {
        self.request(move |meta_node| {
            let fu = async move { meta_node.raft.trigger().transfer_leader(to).await };

            Box::pin(fu)
        })
        .await
    }
}
