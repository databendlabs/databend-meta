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

//! Each storage type encodes every corpus value as the in-memory type does,
//! and decodes that encoding back to the same in-memory value, in JSON and in
//! the named MessagePack of WAL records. MessagePack also tells a byte string
//! from a sequence of integers, which JSON does not.
//!
//! The golden tests of the crates that write these types pin the bytes; this
//! test pins the copies to the types they copy, so a field that a copy misses
//! fails here, next to the copy.

use std::fmt::Debug;

use databend_meta_types::SeqNum;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use serde::Serialize;
use serde::de::DeserializeOwned;
use state_machine_api::ExpireKey;
use state_machine_api::ExpireValue;

use crate as st;

/// Check every case of `cases` against storage type `S`.
fn check<T, S>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + Serialize + From<S>,
    S: Serialize + DeserializeOwned + From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        let want = serde_json::to_string(&v).unwrap();

        let got = serde_json::to_string(&S::from(v.clone())).unwrap();
        assert_eq!(want, got, "{what}/{name}: json encoding");

        let decoded = T::from(serde_json::from_str::<S>(&want).unwrap());
        assert_eq!(v, decoded, "{what}/{name}: json decoding");

        let want = rmp_serde::to_vec_named(&v).unwrap();

        let got = rmp_serde::to_vec_named(&S::from(v.clone())).unwrap();
        assert_eq!(want, got, "{what}/{name}: msgpack encoding");

        let decoded = T::from(rmp_serde::from_slice::<S>(&want).unwrap());
        assert_eq!(v, decoded, "{what}/{name}: msgpack decoding");
    }
}

#[test]
fn test_same_encoding_as_the_in_memory_types() {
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
    // A 0 seq is skipped when encoding, as old versions wrote no seq.
    check::<_, st::ExpireValue>("expire_value", vec![
        ("zero_seq".to_string(), ExpireValue::new("k", 0)),
        ("seq".to_string(), ExpireValue::new("k", 2)),
    ]);
}

/// `SeqNum` has no `PartialEq`, so `check()` does not apply.
#[test]
fn test_seq_num_same_encoding() {
    for n in [0, 9, u64::MAX] {
        let want = serde_json::to_string(&SeqNum(n)).unwrap();
        assert_eq!(want, serde_json::to_string(&st::SeqNum(n)).unwrap());
        assert_eq!(serde_json::from_str::<st::SeqNum>(&want).unwrap().0, n);

        let want = rmp_serde::to_vec_named(&SeqNum(n)).unwrap();
        assert_eq!(want, rmp_serde::to_vec_named(&st::SeqNum(n)).unwrap());
        assert_eq!(rmp_serde::from_slice::<st::SeqNum>(&want).unwrap().0, n);
    }
}
