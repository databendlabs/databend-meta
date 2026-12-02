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

//! Golden tests for what a rotbl snapshot stores: the value of every record,
//! and the `SysData` in the rotbl `user_data`.
//! See `databend_meta_types::testing::golden`.

use std::path::PathBuf;

use databend_meta_types::sys_data::SysData;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::golden;
use databend_meta_types::testing::golden::from_hex;
use databend_meta_types::testing::golden::to_hex;
use state_machine_api::MetaValue;

use crate::persisted_codec::PersistedCodec;

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    dir.join("testdata/golden").join(name)
}

/// The value of a `kv--/` record. An `exp-/` record stores the key it
/// expires the same way, as a value without metadata.
#[test]
fn test_golden_snapshot_meta_value() {
    let mut cases: Cases<MetaValue> = corpus::kv_metas()
        .into_iter()
        .map(|(n, meta)| (n, (meta, b"v".to_vec())))
        .collect();
    cases.push(("empty_value".to_string(), (None, vec![])));

    golden::check(
        path("snapshot_meta_value.txt"),
        &cases,
        |v| to_hex(&v.clone().encode_to().unwrap()),
        |s| MetaValue::decode_from(from_hex(s)?).map_err(|e| e.to_string()),
    );
}

/// The rotbl `user_data`: `DBBuilder::commit()` in leveled-store writes it,
/// and `DB::new()` reads it.
#[test]
fn test_golden_snapshot_sys_data() {
    golden::check(
        path("snapshot_sys_data.txt"),
        &corpus::sys_data(),
        |d| serde_json::to_string(d).unwrap(),
        |s| serde_json::from_str::<SysData>(s).map_err(|e| e.to_string()),
    );
}
