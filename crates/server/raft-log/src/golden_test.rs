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

//! Golden tests for the records this crate writes to the raft-log WAL:
//! log payloads, log ids and votes through [`Cw`], and [`LogStoreMeta`].
//! See `databend_meta_types::testing::golden`.

use std::path::PathBuf;

use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::golden;
use databend_meta_types::testing::golden::from_hex;
use databend_meta_types::testing::golden::to_hex;
use raft_log::codeq::Decode;
use raft_log::codeq::Encode;

use crate::codec_wrapper::Cw;
use crate::log_store_meta::LogStoreMeta;

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    dir.join("testdata/golden").join(name)
}

fn encode(v: &impl Encode) -> String {
    let mut buf = Vec::new();
    v.encode(&mut buf).unwrap();
    to_hex(&buf)
}

fn decode<T: Decode>(s: &str) -> Result<T, String> {
    let bytes = from_hex(s)?;
    T::decode(bytes.as_slice()).map_err(|e| e.to_string())
}

fn wrap<T>(cases: Cases<T>) -> Cases<Cw<T>> {
    cases.into_iter().map(|(n, v)| (n, Cw(v))).collect()
}

/// `RaftLogTypes::LogPayload`: the payload of every raft log entry.
#[test]
fn test_golden_wal_entry_payload() {
    let payloads: Cases<EntryPayload> = corpus::entries()
        .into_iter()
        .map(|(n, e)| (n, e.payload))
        .collect();

    golden::check(
        path("wal_entry_payload.txt"),
        &wrap(payloads),
        encode,
        decode,
    );
}

/// `RaftLogTypes::LogId`, and the committed and purged log ids.
#[test]
fn test_golden_wal_log_id() {
    golden::check(
        path("wal_log_id.txt"),
        &wrap(corpus::log_ids()),
        encode,
        decode,
    );
}

/// `RaftLogTypes::Vote`.
#[test]
fn test_golden_wal_vote() {
    golden::check(path("wal_vote.txt"), &wrap(corpus::votes()), encode, decode);
}

/// `RaftLogTypes::UserData`.
#[test]
fn test_golden_wal_log_store_meta() {
    let cases = vec![
        ("no_node_id".to_string(), LogStoreMeta { node_id: None }),
        ("node_id".to_string(), LogStoreMeta { node_id: Some(3) }),
    ];

    golden::check(path("wal_log_store_meta.txt"), &cases, encode, decode);
}
