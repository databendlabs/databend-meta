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

//! Each raft JSON type converts every corpus value of the in-memory type it
//! stands for, and back, without loss.
//!
//! The golden tests of the crates that send these types pin the bytes, and
//! `other_versions_test` the records of other versions. This test compares no
//! encoding with that of the in-memory type, whose serde no longer decides
//! what a node sends: a change to it must not fail here.

use std::fmt::Debug;

use databend_meta_types::AppliedState;
use databend_meta_types::raft_types::AppendEntriesRequest;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;

use crate as rft;

/// Convert every case of `cases` to raft JSON type `R` and back.
fn check<T, R>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + From<R>,
    R: From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        assert_eq!(T::from(R::from(v.clone())), v, "{what}/{name}");
    }
}

#[test]
fn test_converts_without_loss() {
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

    check::<_, rft::KvTransactionReply>("kv_transaction_reply", corpus::kv_transaction_replies());
    check::<_, rft::MetaAPIError>("meta_api_error", corpus::meta_api_errors());

    for (name, v) in corpus::applied_states() {
        let got = AppliedState::try_from(rft::AppliedState::from(v.clone()));
        assert_eq!(got, Ok(v), "applied_state/{name}");
    }
}

/// openraft's `AppendEntriesRequest` has no `PartialEq`, so `check()` does
/// not apply: a request is compared by its `Debug` text.
#[test]
fn test_append_entries_request_converts_without_loss() {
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
        let want = format!("{req:?}");
        let back = AppendEntriesRequest::from(rft::AppendEntriesRequest::from(req));
        assert_eq!(format!("{back:?}"), want, "append_entries/{name}");
    }
}
