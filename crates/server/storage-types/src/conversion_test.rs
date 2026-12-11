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

//! Each storage type converts every corpus value of the in-memory type it
//! stands for, and back, without loss.
//!
//! The golden tests of the crates that write these types pin the bytes, and
//! `other_versions_test` the records of other versions. This test compares no
//! encoding with that of the in-memory type, whose serde no longer decides
//! what is on disk: a change to it must not fail here.

use std::fmt::Debug;

use databend_meta_types::SeqNum;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use state_machine_api::ExpireKey;
use state_machine_api::ExpireValue;

use crate as st;

/// Convert every case of `cases` to storage type `S` and back.
fn check<T, S>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + From<S>,
    S: From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        assert_eq!(T::from(S::from(v.clone())), v, "{what}/{name}");
    }
}

#[test]
fn test_converts_without_loss() {
    check::<_, st::KVMeta>(
        "kv_meta",
        corpus::kv_metas()
            .into_iter()
            .filter_map(|(n, m)| Some((n, m?)))
            .collect(),
    );
    check::<_, st::LogId>("log_id", corpus::log_ids());
    check::<_, st::Node>("node", corpus::nodes());
    check::<_, st::Membership>("membership", corpus::memberships());

    let stored: Cases<StoredMembership> = corpus::sys_data()
        .into_iter()
        .map(|(n, d)| (n, d.last_membership.clone()))
        .collect();
    check::<_, st::StoredMembership>("stored_membership", stored);

    check::<_, st::SysData>("sys_data", corpus::sys_data());

    check::<_, st::Vote>("vote", corpus::votes());

    let payloads: Cases<EntryPayload> = corpus::entries()
        .into_iter()
        .map(|(n, e)| (n, e.payload))
        .collect();
    check::<_, st::EntryPayload>("entry_payload", payloads);

    check::<_, st::Entry>("entry", corpus::entries());
    check::<_, st::SeqV>("seq_v", corpus::seq_vs());

    check::<_, st::ExpireKey>("expire_key", vec![
        ("zero".to_string(), ExpireKey::new(0, 0)),
        ("non_zero".to_string(), ExpireKey::new(1_723_102_900_000, 2)),
    ]);
    // A 0 seq stands for the missing seq of a value an old version wrote.
    check::<_, st::ExpireValue>("expire_value", vec![
        ("zero_seq".to_string(), ExpireValue::new("k", 0)),
        ("seq".to_string(), ExpireValue::new("k", 2)),
    ]);
}

/// `SeqNum` has no `PartialEq`, so `check()` does not apply.
#[test]
fn test_seq_num_converts_without_loss() {
    for n in [0, 9, u64::MAX] {
        assert_eq!(SeqNum::from(st::SeqNum::from(SeqNum(n))).0, n);
    }
}
