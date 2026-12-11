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

//! Golden tests for the raft protobuf encodings: `AppendV002` and
//! `InstallSnapshotV004`, and the JSON in the `RaftJsonRequest` and
//! `RaftJsonReply` of the legacy `AppendEntries` reply and `Vote` RPC. See
//! `databend_meta_types::testing::golden`.
//!
//! `databend-meta` tests the legacy `AppendEntries` request, with the other
//! JSON of `Forward`, since it builds them from the raft JSON types.
//!
//! The schema of every raft protobuf message and of `RaftService` is pinned
//! too, field by field, which also covers the messages that no golden file
//! of bytes encodes.

use std::path::PathBuf;

use databend_meta_proto::testing::schema_lines;
use databend_meta_types::Cmd;
use databend_meta_types::LogEntry;
use databend_meta_types::Operation;
use databend_meta_types::SeqV;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::AppendEntriesResponse;
use databend_meta_types::raft_types::Entry;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::Fatal;
use databend_meta_types::raft_types::RaftError;
use databend_meta_types::raft_types::VoteRequest;
use databend_meta_types::raft_types::VoteResponse;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::golden;
use databend_meta_types::testing::golden::from_hex;
use databend_meta_types::testing::golden::to_hex;
use openraft::error::Infallible;
use prost::Message;

use crate::protobuf as pb;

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

/// `AppendV002` has no encoding for the deprecated `Operation::AsIs`, which
/// the corpus keeps because the WAL and the JSON formats still carry it.
#[allow(deprecated)]
fn sendable_by_append_v002(entry: &Entry) -> bool {
    let EntryPayload::Normal(LogEntry {
        cmd: Cmd::UpsertKV(upsert),
        ..
    }) = &entry.payload
    else {
        return true;
    };
    !matches!(upsert.value, Operation::AsIs)
}

/// `AppendV002` sends each log entry as a `pb::LogEntry`.
#[test]
fn test_golden_append_v002_log_entry() {
    let cases: Cases<_> = corpus::entries()
        .into_iter()
        .filter(|(_, e)| sendable_by_append_v002(e))
        .collect();

    golden::check(
        path("raft_append_v002_log_entry.txt"),
        &cases,
        |e| to_hex(&pb::LogEntry::from_raft(e.clone()).encode_to_vec()),
        |s| {
            let bytes = from_hex(s)?;
            let pb_entry = pb::LogEntry::decode(bytes.as_slice()).map_err(err)?;
            pb_entry.try_into_raft()
        },
    );
}

/// The `AppendRequest` around the entries; `raft_append_v002_log_entry.txt`
/// covers the entries themselves.
#[test]
fn test_golden_append_v002_request() {
    let vote = corpus::votes().pop().unwrap().1;
    let entries = corpus::entries().into_iter().take(2).map(|(_, e)| e);

    let cases = vec![
        (s("heartbeat"), AppendEntriesRequest {
            vote,
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        }),
        (s("two_entries"), AppendEntriesRequest {
            vote,
            prev_log_id: Some(new_log_id(1, 2, 0)),
            entries: entries.collect(),
            leader_commit: Some(new_log_id(1, 2, 1)),
        }),
    ];

    golden::check(
        path("raft_append_v002_request.txt"),
        &cases,
        |r| to_hex(&pb::AppendRequest::from_raft(r.clone()).encode_to_vec()),
        |s| {
            let bytes = from_hex(s)?;
            let req = pb::AppendRequest::decode(bytes.as_slice()).map_err(err)?;
            req.try_into_raft()
        },
    );
}

/// `InstallSnapshotV004` sends each record as a `pb::RaftSnapshotKv`.
#[test]
fn test_golden_install_snapshot_v004_kv() {
    let cases: Cases<pb::RaftSnapshotKv> = corpus::seq_vs()
        .into_iter()
        .map(|(n, v)| {
            let kv = pb::RaftSnapshotKv::new(format!("k/{n}"), Some(v.into()));
            (n, kv)
        })
        .collect();

    golden::check(
        path("raft_install_snapshot_v004_kv.txt"),
        &cases,
        |kv| to_hex(&kv.encode_to_vec()),
        |s| {
            let bytes = from_hex(s)?;
            let kv = pb::RaftSnapshotKv::decode(bytes.as_slice()).map_err(err)?;
            // The receiver reads the value as a `SeqV`; check that form too.
            let seq_v = kv.value.map(SeqV::from);
            Ok(pb::RaftSnapshotKv::new(kv.key, seq_v.map(Into::into)))
        },
    );
}

/// `RaftJsonReply.data` as the legacy RPC handlers write it.
fn reply_data<T: serde::Serialize + 'static>(v: &T) -> String {
    pb::RaftJsonReply::new(v).data
}

/// Parse `RaftJsonReply.data` as the raft network does.
fn parse_reply_data<T: serde::de::DeserializeOwned>(data: &str) -> Result<T, String> {
    let reply = pb::RaftJsonReply {
        data: data.to_string(),
        error: String::new(),
    };
    let res = reply.parse::<T, RaftError<Infallible>>();
    res.map_err(err)?.map_err(err)
}

#[test]
fn test_golden_legacy_append_entries_response() {
    let log_id = new_log_id(1, 2, 3);
    let vote = corpus::votes().pop().unwrap().1;

    let cases = vec![
        (s("success"), AppendEntriesResponse::Success),
        (
            s("partial_success/none"),
            AppendEntriesResponse::PartialSuccess(None),
        ),
        (
            s("partial_success/some"),
            AppendEntriesResponse::PartialSuccess(Some(log_id)),
        ),
        (s("conflict"), AppendEntriesResponse::Conflict),
        (s("higher_vote"), AppendEntriesResponse::HigherVote(vote)),
    ];

    golden::check(
        path("raft_legacy_append_entries_response.txt"),
        &cases,
        reply_data,
        parse_reply_data::<AppendEntriesResponse>,
    );
}

#[test]
fn test_golden_legacy_vote() {
    let log_id = new_log_id(1, 2, 3);
    let [(_, vote), (_, committed)] = <[_; 2]>::try_from(corpus::votes()).unwrap();

    let requests = vec![
        (s("first"), VoteRequest {
            vote,
            last_log_id: None,
            leadership_transfer_from: None,
        }),
        (s("transfer"), VoteRequest {
            vote,
            last_log_id: Some(log_id),
            leadership_transfer_from: Some(committed),
        }),
    ];

    golden::check(
        path("raft_legacy_vote_request.txt"),
        &requests,
        |r| pb::RaftJsonRequest::new(r).unwrap().data,
        |s| serde_json::from_str::<VoteRequest>(s).map_err(err),
    );

    let responses = vec![
        (s("granted"), VoteResponse {
            vote: committed,
            vote_granted: true,
            last_log_id: Some(log_id),
        }),
        (s("rejected"), VoteResponse {
            vote,
            vote_granted: false,
            last_log_id: None,
        }),
    ];

    golden::check(
        path("raft_legacy_vote_response.txt"),
        &responses,
        reply_data,
        parse_reply_data::<VoteResponse>,
    );
}

/// The `RaftJsonReply.error` that the raft network decodes from older peers.
#[test]
fn test_golden_legacy_raft_error() {
    let cases: Cases<RaftError> = vec![
        (s("fatal/stopped"), RaftError::Fatal(Fatal::Stopped)),
        (s("fatal/panicked"), RaftError::Fatal(Fatal::Panicked)),
    ];

    golden::check(
        path("raft_legacy_raft_error.txt"),
        &cases,
        |e| pb::RaftJsonReply::err(e).error,
        |s| {
            let reply = pb::RaftJsonReply {
                data: String::new(),
                error: s.to_string(),
            };
            let res = reply.parse::<(), RaftError<Infallible>>();
            match res.map_err(err)? {
                Ok(()) => Err(s.to_string()),
                Err(e) => Ok(e),
            }
        },
    );
}

/// Every field, enum value and RPC of the raft protobuf schema.
#[test]
fn test_golden_raft_schema() {
    let lines = schema_lines(tonic::include_file_descriptor_set!("raft_descriptor"));

    golden::check(path("raft_schema.txt"), &lines, String::clone, |s| {
        Ok(s.to_string())
    });
}
