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

//! Golden tests for the JSON payloads this crate sends and reads: `Forward`,
//! the legacy `AppendEntries` request and `Commit.sys_data` between meta
//! nodes, and the legacy `KvApi` and `KvReadV1` RPCs from clients. See
//! `databend_meta_types::testing::golden`.
//!
//! The payloads between meta nodes are encoded and decoded the way the node
//! does it, through `databend-meta-raft-types`.
//!
//! The protobuf schema of `MetaService` is pinned too, field by field, since
//! no golden file pins the bytes of its messages.
//!
//! So is the JSON of the node list and of `MetaNodeStatus`, which Databend's
//! admin HTTP API (`databend-meta-admin`) returns as they serialize. They are
//! the serde of the in-memory `Node` and of openraft's `LogId`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyerror::AnyError;
use databend_meta_client::MetaGrpcReadReq;
use databend_meta_client::MetaGrpcReq;
use databend_meta_grpc_types as gt;
use databend_meta_kvapi::UpsertKVReply;
use databend_meta_proto::protobuf::FILE_DESCRIPTOR_SET;
use databend_meta_proto::protobuf::RaftReply;
use databend_meta_proto::protobuf::RaftRequest;
use databend_meta_proto::testing::schema_lines;
use databend_meta_raft_config::data_version::DataVersion;
use databend_meta_raft_types as rft;
use databend_meta_raft_types::protobuf::RaftJsonReply;
use databend_meta_raft_types::protobuf::RaftJsonRequest;
use databend_meta_types::ConnectionError;
use databend_meta_types::InvalidArgument;
use databend_meta_types::InvalidReply;
use databend_meta_types::MetaAPIError;
use databend_meta_types::MetaDataError;
use databend_meta_types::MetaDataReadError;
use databend_meta_types::MetaNetworkError;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::ChangeMembershipError;
use databend_meta_types::raft_types::ClientWriteError;
use databend_meta_types::raft_types::Fatal;
use databend_meta_types::raft_types::ForwardToLeader;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::sys_data::SysData;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::corpus::node;
use databend_meta_types::testing::golden;
use tonic::IntoRequest;

use crate::api::grpc::grpc_service::kv_api_reply;
use crate::api::grpc::grpc_service::parse_kv_api_request;
use crate::grpc_helper::GrpcHelper;
use crate::message::ForwardRequest;
use crate::message::ForwardRequestBody;
use crate::message::ForwardResponse;
use crate::message::GetKVReq;
use crate::message::JoinRequest;
use crate::message::LeaveRequest;
use crate::message::LegacyTxnReply;
use crate::message::ListKVReq;
use crate::message::MGetKVReq;
use crate::message::ReadRequest;
use crate::meta_node::meta_node_status::MetaNodeStatus;
use crate::meta_node::meta_node_status::RaftLogStatus;
use crate::util::reply_to_api_result;

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    dir.join("testdata/golden").join(name)
}

fn s(x: &str) -> String {
    x.to_string()
}

fn err(e: impl ToString) -> String {
    e.to_string()
}

/// The client's read requests, as the client sends them to `KvReadV1`.
fn read_requests() -> Cases<MetaGrpcReadReq> {
    use databend_meta_client::GetKVReq;
    use databend_meta_client::ListKVReq;
    use databend_meta_client::MGetKVReq;

    vec![
        (
            s("get_kv"),
            MetaGrpcReadReq::GetKV(GetKVReq { key: s("k") }),
        ),
        (
            s("mget_kv"),
            MetaGrpcReadReq::MGetKV(MGetKVReq::new(["k1", "k2"])),
        ),
        (s("list_kv"), MetaGrpcReadReq::ListKV(ListKVReq::new("p/"))),
    ]
}

fn forward<T>(body: T) -> ForwardRequest<T> {
    ForwardRequest::new(1, body)
}

/// A follower forwards a request to the leader as `RaftJsonRequest.data`.
#[test]
fn test_golden_forward_request() {
    let mut cases: Cases<ForwardRequest<ForwardRequestBody>> = vec![
        (s("ping"), forward(ForwardRequestBody::Ping)),
        (
            s("join/voter"),
            forward(ForwardRequestBody::Join(
                JoinRequest::new(1, node("full")).with_role_voter(),
            )),
        ),
        (
            s("join/no_role"),
            forward(ForwardRequestBody::Join(JoinRequest::new(
                2,
                node("minimal"),
            ))),
        ),
        (
            s("leave"),
            forward(ForwardRequestBody::Leave(LeaveRequest { node_id: 3 })),
        ),
        (
            s("get_kv"),
            forward(ForwardRequestBody::GetKV(GetKVReq::new("k"))),
        ),
        (
            s("mget_kv"),
            forward(ForwardRequestBody::MGetKV(MGetKVReq::new(["k1", "k2"]))),
        ),
        (
            s("list_kv"),
            forward(ForwardRequestBody::ListKV(ListKVReq::new("p/"))),
        ),
    ];
    for (n, e) in corpus::log_entries() {
        cases.push((format!("write/{n}"), forward(ForwardRequestBody::Write(e))));
    }

    golden::check(
        path("raft_forward_request.txt"),
        &cases,
        |r| {
            let req: tonic::Request<RaftJsonRequest> = r.clone().into_request();
            req.into_inner().data
        },
        |s| {
            let req = RaftJsonRequest {
                data: s.to_string(),
            };
            ForwardRequest::<ForwardRequestBody>::try_from(req).map_err(err)
        },
    );
}

/// `RaftService.KvReadV1`, by which a follower forwards a client read.
#[test]
fn test_golden_forward_read_request() {
    let cases: Cases<ForwardRequest<ReadRequest>> = vec![
        (s("get_kv"), forward(ReadRequest::GetKV(GetKVReq::new("k")))),
        (
            s("mget_kv"),
            forward(ReadRequest::MGetKV(MGetKVReq::new(["k1", "k2"]))),
        ),
        (
            s("list_kv"),
            forward(ReadRequest::ListKV(ListKVReq::new("p/"))),
        ),
    ];

    golden::check(
        path("raft_forward_read_request.txt"),
        &cases,
        |r| {
            let req: tonic::Request<RaftJsonRequest> = r.clone().into_request();
            req.into_inner().data
        },
        |s| {
            let req = RaftJsonRequest {
                data: s.to_string(),
            };
            ForwardRequest::<ReadRequest>::try_from(req).map_err(err)
        },
    );
}

/// The leader's `Forward` reply as `RaftJsonReply.data`, read by `reply_to_api_result()`.
#[test]
fn test_golden_forward_response() {
    let seq_v = corpus::seq_vs().pop().unwrap().1;

    let mut cases: Cases<ForwardResponse> = vec![
        (s("pong"), ForwardResponse::Pong),
        (s("join"), ForwardResponse::Join(())),
        (s("leave"), ForwardResponse::Leave(())),
        (s("get_kv/none"), ForwardResponse::GetKV(None)),
        (
            s("get_kv/some"),
            ForwardResponse::GetKV(Some(seq_v.clone())),
        ),
        (
            s("mget_kv"),
            ForwardResponse::MGetKV(vec![None, Some(seq_v.clone())]),
        ),
        (s("list_kv"), ForwardResponse::ListKV(vec![(s("k"), seq_v)])),
    ];
    for (n, a) in corpus::applied_states() {
        cases.push((
            format!("applied_state/{n}"),
            ForwardResponse::AppliedState(a),
        ));
    }

    golden::check(
        path("raft_forward_response.txt"),
        &cases,
        |r| RaftJsonReply::from(r.clone()).data,
        |s| {
            let reply = RaftJsonReply {
                data: s.to_string(),
                error: String::new(),
            };
            ForwardResponse::from_raft_reply(reply).map_err(err)
        },
    );
}

/// The reply that a leader of a version before 260312.0.0 sends to a forwarded
/// `Cmd::Transaction`, as `AppliedState::TxnReply`: the serde of its protobuf
/// `TxnReply`. This version decodes it and never sends it, so the file pins
/// the shape this version reads.
#[test]
fn test_golden_forward_response_legacy_txn_reply() {
    // Every response type, under each path a leader names; and a branch that
    // ran no operation.
    let responses = corpus::kv_transaction_replies()
        .into_iter()
        .map(|(_, r)| r.responses)
        .max_by_key(|r| r.len())
        .unwrap();
    let legacy = |success: bool, execution_path: &str, responses: &Vec<_>| {
        ForwardResponse::LegacyTxnReply(LegacyTxnReply {
            success,
            responses: responses.clone(),
            execution_path: s(execution_path),
        })
    };

    let cases: Cases<ForwardResponse> = vec![
        (s("operation"), legacy(true, "operation:0", &responses)),
        (s("then"), legacy(true, "then", &responses)),
        (s("else"), legacy(false, "else", &responses)),
        (s("else/no_response"), legacy(false, "else", &vec![])),
    ];

    golden::check(
        path("raft_forward_response_legacy_txn_reply.txt"),
        &cases,
        |r| RaftJsonReply::from(r.clone()).data,
        |s| {
            let reply = RaftJsonReply {
                data: s.to_string(),
                error: String::new(),
            };
            ForwardResponse::from_raft_reply(reply).map_err(err)
        },
    );
}

fn meta_api_errors() -> Cases<MetaAPIError> {
    // A source that is an `AnyError` keeps `typ` empty, so no case depends on
    // the compiler's spelling of a type name.
    let source = || AnyError::error("source");
    let leader = ForwardToLeader::new(1, openraft::EmptyNode {});
    let learner = openraft::error::LearnerNotFound { node_id: 5 };

    let data_errors = [
        ("write", MetaDataError::WriteError(Fatal::Stopped)),
        (
            "write_request",
            MetaDataError::WriteRequestError(ClientWriteError::ForwardToLeader(leader.clone())),
        ),
        (
            "change_membership",
            MetaDataError::ChangeMembershipError(ChangeMembershipError::LearnerNotFound(learner)),
        ),
        (
            "read",
            MetaDataError::ReadError(MetaDataReadError::new("read kv", "not found", &source())),
        ),
    ];
    let network_errors = [
        (
            "connection",
            ConnectionError::new(source(), "connect").into(),
        ),
        (
            "get_node_addr",
            MetaNetworkError::GetNodeAddrError(s("no addr")),
        ),
        ("dns_parse", MetaNetworkError::DnsParseError(s("bad dns"))),
        ("tls_config", MetaNetworkError::TLSConfigError(source())),
        (
            "bad_address_format",
            MetaNetworkError::BadAddressFormat(source()),
        ),
        (
            "invalid_argument",
            InvalidArgument::new(source(), "arg").into(),
        ),
        (
            "invalid_reply",
            InvalidReply::new("reply", &source()).into(),
        ),
    ];

    let mut cases = vec![
        (
            s("forward_to_leader/known"),
            MetaAPIError::ForwardToLeader(leader),
        ),
        (
            s("forward_to_leader/unknown"),
            MetaAPIError::ForwardToLeader(ForwardToLeader::empty()),
        ),
        (s("can_not_forward"), MetaAPIError::CanNotForward(source())),
        (
            s("remote_error"),
            MetaAPIError::RemoteError(MetaDataError::WriteError(Fatal::Panicked)),
        ),
    ];
    for (n, e) in data_errors {
        cases.push((format!("data_error/{n}"), MetaAPIError::DataError(e)));
    }
    for (n, e) in network_errors {
        cases.push((format!("network_error/{n}"), MetaAPIError::NetworkError(e)));
    }
    cases
}

/// The leader's `Forward` error as `RaftJsonReply.error`.
#[test]
fn test_golden_forward_error() {
    golden::check(
        path("raft_forward_error.txt"),
        &meta_api_errors(),
        |e| RaftJsonReply::err(e).error,
        |s| {
            let reply = RaftJsonReply {
                data: String::new(),
                error: s.to_string(),
            };
            match ForwardResponse::from_raft_reply(reply) {
                Ok(r) => Err(format!("expected an error, got: {r:?}")),
                Err(e) => Ok(e),
            }
        },
    );
}

/// `Commit.sys_data` of `InstallSnapshotV004`: written by
/// `send_snapshot_in_stream_v004()`, read by `do_install_snapshot_v004()`.
#[test]
fn test_golden_install_snapshot_v004_commit_sys_data() {
    golden::check(
        path("raft_install_snapshot_v004_commit_sys_data.txt"),
        &corpus::sys_data(),
        |d| serde_json::to_string(&rft::SysData::from(d.clone())).unwrap(),
        |s| {
            let d = serde_json::from_str::<rft::SysData>(s).map_err(err)?;
            Ok(SysData::from(d))
        },
    );
}

/// The legacy `AppendEntries` request: `RaftJsonRequest.data` holds its JSON.
#[test]
fn test_golden_legacy_append_entries_request() {
    let vote = corpus::votes().pop().unwrap().1;

    let mut cases: Cases<AppendEntriesRequest> = vec![(s("heartbeat"), AppendEntriesRequest {
        vote,
        prev_log_id: None,
        entries: vec![],
        leader_commit: None,
    })];
    for (name, entry) in corpus::entries() {
        cases.push((format!("entry/{name}"), AppendEntriesRequest {
            vote,
            prev_log_id: Some(new_log_id(1, 2, 0)),
            entries: vec![entry],
            leader_commit: Some(new_log_id(1, 2, 0)),
        }));
    }

    golden::check(
        path("raft_legacy_append_entries_request.txt"),
        &cases,
        |r| {
            let r = rft::AppendEntriesRequest::from(r.clone());
            GrpcHelper::encode_raft_request(&r).unwrap().data
        },
        |s| {
            let r = GrpcHelper::parse::<rft::AppendEntriesRequest>(s).map_err(err)?;
            Ok(AppendEntriesRequest::from(r))
        },
    );
}

/// The legacy `KvApi` request: `RaftRequest.data` of a client's upsert,
/// encoded by the client and decoded by the server.
#[test]
fn test_golden_kv_api_request() {
    let cases: Cases<MetaGrpcReq> = corpus::upsert_kvs()
        .into_iter()
        .map(|(n, u)| (format!("upsert_kv/{n}"), MetaGrpcReq::UpsertKV(u)))
        .collect();

    golden::check(
        path("grpc_kv_api_request.txt"),
        &cases,
        |r| r.to_raft_request().unwrap().data,
        |s| {
            let req = RaftRequest {
                data: s.to_string(),
            };
            let gt::KvApiRequest::UpsertKV(upsert) = parse_kv_api_request(req).map_err(err)?;
            Ok(MetaGrpcReq::UpsertKV(upsert.into()))
        },
    );
}

/// The legacy `KvApi` reply: `RaftReply.data` of an upsert, encoded by the
/// server and decoded by the client.
#[test]
fn test_golden_kv_api_reply() {
    golden::check(
        path("grpc_kv_api_reply.txt"),
        &corpus::changes(),
        |r: &UpsertKVReply| kv_api_reply(r.clone()).data,
        |s| {
            let reply = RaftReply {
                data: s.to_string(),
                error: String::new(),
            };
            reply_to_api_result::<UpsertKVReply>(&reply.data, &reply.error).map_err(err)
        },
    );
}

/// The `KvReadV1` request, as `RaftRequest.data`: encoded by the client and
/// decoded by the server.
#[test]
fn test_golden_kv_read_v1_request() {
    use databend_meta_client::GetKVReq;
    use databend_meta_client::ListKVReq;
    use databend_meta_client::MGetKVReq;

    golden::check(
        path("grpc_kv_read_v1_request.txt"),
        &read_requests(),
        |r| r.to_raft_request().unwrap().data,
        |s| {
            let req = tonic::Request::new(RaftRequest {
                data: s.to_string(),
            });
            let req = GrpcHelper::parse_req::<gt::KvReadV1Request>(req).map_err(err)?;
            let req = match ReadRequest::from(req) {
                ReadRequest::GetKV(r) => MetaGrpcReadReq::GetKV(GetKVReq { key: r.key }),
                ReadRequest::MGetKV(r) => MetaGrpcReadReq::MGetKV(MGetKVReq { keys: r.keys }),
                ReadRequest::ListKV(r) => MetaGrpcReadReq::ListKV(ListKVReq { prefix: r.prefix }),
            };
            Ok(req)
        },
    );
}

/// Every field, enum value and RPC of the protobuf schema of `MetaService`.
#[test]
fn test_golden_grpc_schema() {
    let lines = schema_lines(FILE_DESCRIPTOR_SET);

    golden::check(path("grpc_schema.txt"), &lines, String::clone, |s| {
        Ok(s.to_string())
    });
}

/// The admin API's node list, `MetaHandle::handle_get_nodes()`: one line per
/// node of the JSON array.
#[test]
fn test_golden_admin_node() {
    golden::check(
        path("admin_node.txt"),
        &corpus::nodes(),
        |n| serde_json::to_string(n).unwrap(),
        |s| serde_json::from_str::<Node>(s).map_err(err),
    );
}

/// The admin API's status, `MetaHandle::handle_get_status()`.
///
/// `MetaNodeStatus` has no `Deserialize`, so the file pins the encoding only.
#[test]
fn test_golden_admin_meta_node_status() {
    let raft_log = RaftLogStatus {
        cache_items: 10,
        cache_used_size: 2048,
        wal_total_size: 8192,
        wal_open_chunk_size: 4096,
        wal_offset: 8192,
        wal_closed_chunk_count: 1,
        wal_closed_chunk_total_size: 4096,
        wal_closed_chunk_sizes: BTreeMap::from([(s("00000000000000000001"), 4096)]),
    };

    let leader = MetaNodeStatus {
        id: 1,
        binary_version: s("v261129.0.0"),
        data_version: DataVersion::V004,
        endpoint: Some(s("127.0.0.1:28103")),
        raft_log: raft_log.clone(),
        snapshot_key_count: 100,
        snapshot_key_space_stat: BTreeMap::from([(s("exp-"), 3), (s("kv--"), 97)]),
        state: s("Leader"),
        is_leader: true,
        current_term: 5,
        last_log_index: 30,
        last_applied: new_log_id(5, 1, 30),
        snapshot_last_log_id: Some(new_log_id(4, 1, 20)),
        purged: Some(new_log_id(3, 1, 10)),
        leader: Some(corpus::node("full")),
        replication: Some(BTreeMap::from([(1, Some(new_log_id(5, 1, 30))), (2, None)])),
        voters: vec![corpus::node("full"), corpus::node("minimal")],
        non_voters: vec![corpus::node("minimal")],
        last_seq: 97,
    };

    let fresh_follower = MetaNodeStatus {
        id: 2,
        binary_version: s("v261129.0.0"),
        data_version: DataVersion::V004,
        endpoint: None,
        raft_log,
        snapshot_key_count: 0,
        snapshot_key_space_stat: BTreeMap::new(),
        state: s("Follower"),
        is_leader: false,
        current_term: 0,
        last_log_index: 0,
        last_applied: new_log_id(0, 0, 0),
        snapshot_last_log_id: None,
        purged: None,
        leader: None,
        replication: None,
        voters: vec![],
        non_voters: vec![],
        last_seq: 0,
    };

    let cases = [("leader", leader), ("fresh_follower", fresh_follower)]
        .map(|(name, status)| (s(name), serde_json::to_string(&status).unwrap()));

    golden::check(
        path("admin_meta_node_status.txt"),
        &cases,
        String::clone,
        |s| Ok(s.to_string()),
    );
}
