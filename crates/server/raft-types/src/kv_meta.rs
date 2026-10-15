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

/// The metadata of a record, as a `Forward` reply and an applied state carry it.
///
/// Copies the serde shape of state-machine-api's `KVMeta`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KVMeta {
    /// Expiration time since the Unix epoch, in seconds if at most
    /// `100_000_000_000`, otherwise in milliseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expire_at: Option<u64>,

    /// When the leader proposed the raft log entry that wrote the record, in
    /// milliseconds since the Unix epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_at_ms: Option<u64>,

    /// Set on an owner by `EnableCascade`: the id of the cascade it owns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cascade_id: Option<u64>,

    /// Set on a key bound by `PutCascadeKey`: the `cascade_id` of its owner.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_cascade_id: Option<u64>,
}

impl From<databend_meta_types::KVMeta> for KVMeta {
    fn from(v: databend_meta_types::KVMeta) -> Self {
        let databend_meta_types::KVMeta {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        } = v;

        Self {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        }
    }
}

impl From<KVMeta> for databend_meta_types::KVMeta {
    fn from(v: KVMeta) -> Self {
        let KVMeta {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        } = v;

        Self {
            expire_at,
            proposed_at_ms,
            cascade_id,
            owner_cascade_id,
        }
    }
}
