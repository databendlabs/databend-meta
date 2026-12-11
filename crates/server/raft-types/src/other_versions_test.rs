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

//! The raft JSON types read the records that nodes of other versions send.
//!
//! The records are those of `databend_meta_types::testing::other_versions`:
//! `Forward` carries log entries, nodes and records with their `KVMeta`, and
//! `Commit.sys_data` carries the `SysData`.

use std::fmt::Debug;

use databend_meta_types::testing::other_versions;
use databend_meta_types::testing::other_versions::Records;
use serde::de::DeserializeOwned;

use crate as rft;

/// Decode each record as raft JSON type `R` and check that it holds the value
/// the record names.
fn check<T, R>(what: &str, records: Records<T>)
where
    T: Debug + PartialEq + From<R>,
    R: DeserializeOwned,
{
    assert!(!records.is_empty(), "{what}: no records");

    for (name, json, want) in records {
        let got: R = serde_json::from_str(json).unwrap_or_else(|e| panic!("{what}/{name}: {e}"));
        assert_eq!(T::from(got), want, "{what}/{name}");
    }
}

#[test]
fn test_read_records_of_other_versions() {
    check::<_, rft::SysData>("sys_data", other_versions::sys_data());
    check::<_, rft::Node>("node", other_versions::nodes());
    check::<_, rft::LogEntry>("log_entry", other_versions::log_entries());
    check::<_, rft::Cmd>("cmd", other_versions::cmds());
    check::<_, rft::KVMeta>("kv_meta", other_versions::kv_metas());
}
