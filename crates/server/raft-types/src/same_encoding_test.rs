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

//! Each raft JSON type encodes every corpus value as the in-memory type does,
//! and decodes that encoding back to the same in-memory value.
//!
//! The golden tests of the crate that sends these types pin the bytes; this
//! test pins the copies to the types they copy, so a field that a copy misses
//! fails here, next to the copy.
//!
//! The reply of a transaction is no copy: its in-memory `SeqV` orders the
//! fields differently from the raft JSON one. It is only checked to convert
//! to raft JSON and back without loss.

use std::fmt::Debug;

use databend_meta_types::AppliedState;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate as rft;

/// Check every case of `cases` against raft JSON type `R`.
fn check<T, R>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + Serialize + From<R>,
    R: Serialize + DeserializeOwned + From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        let want = serde_json::to_string(&v).unwrap();

        let got = serde_json::to_string(&R::from(v.clone())).unwrap();
        assert_eq!(want, got, "{what}/{name}: json encoding");

        let decoded = T::from(serde_json::from_str::<R>(&want).unwrap());
        assert_eq!(v, decoded, "{what}/{name}: json decoding");
    }
}

/// Check that every case of `cases` converts to raft JSON type `R`, and back
/// to the same value.
fn check_round_trip<T, R>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + From<R>,
    R: Serialize + DeserializeOwned + From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        let json = serde_json::to_string(&R::from(v.clone())).unwrap();
        let decoded = T::from(serde_json::from_str::<R>(&json).unwrap());
        assert_eq!(v, decoded, "{what}/{name}: json round trip");
    }
}

#[test]
fn test_same_encoding_as_the_in_memory_types() {
    check::<_, rft::KVMeta>(
        "kv_meta",
        corpus::kv_metas()
            .into_iter()
            .filter_map(|(n, m)| Some((n, m?)))
            .collect(),
    );
    check::<_, rft::LogId>("log_id", corpus::log_ids());
    check::<_, rft::Node>("node", corpus::nodes());
    check::<_, rft::Membership>("membership", corpus::memberships());

    let stored: Cases<StoredMembership> = corpus::sys_data()
        .into_iter()
        .map(|(n, d)| (n, d.last_membership.clone()))
        .collect();
    check::<_, rft::StoredMembership>("stored_membership", stored);

    check::<_, rft::SysData>("sys_data", corpus::sys_data());
    check::<_, rft::SeqV>("seq_v", corpus::seq_vs());
    check::<_, rft::Change>("change", corpus::changes());

    check::<_, rft::UpsertKV>("upsert_kv", corpus::upsert_kvs());
    check::<_, rft::TxnRequest>("txn_request", corpus::txn_requests());
    check::<_, rft::kv_transaction::Transaction>("kv_transaction", corpus::kv_transactions());
    check::<_, rft::LogEntry>("log_entry", corpus::log_entries());

    check_round_trip::<_, rft::KvTransactionReply>(
        "kv_transaction_reply",
        corpus::kv_transaction_replies(),
    );

    let (replies, others): (Cases<AppliedState>, Cases<AppliedState>) = corpus::applied_states()
        .into_iter()
        .partition(|(_, a)| matches!(a, AppliedState::KvTransactionReply(_)));
    check::<_, rft::AppliedState>("applied_state", others);
    check_round_trip::<_, rft::AppliedState>("applied_state", replies);
}

/// openraft's `AppendEntriesRequest` has no `PartialEq`, so `check()` does
/// not apply: a decoded request is compared by its encoding.
#[test]
fn test_append_entries_request_same_encoding() {
    let vote = corpus::votes().pop().unwrap().1;

    let mut cases = vec![("heartbeat".to_string(), AppendEntriesRequest {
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

    for (name, req) in cases {
        let want = serde_json::to_string(&req).unwrap();

        let got = serde_json::to_string(&rft::AppendEntriesRequest::from(req)).unwrap();
        assert_eq!(want, got, "append_entries/{name}: json encoding");

        let decoded = serde_json::from_str::<rft::AppendEntriesRequest>(&want).unwrap();
        let decoded = AppendEntriesRequest::from(decoded);
        let got = serde_json::to_string(&decoded).unwrap();
        assert_eq!(want, got, "append_entries/{name}: json decoding");
    }
}
