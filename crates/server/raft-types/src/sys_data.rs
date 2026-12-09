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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use databend_meta_types::raft_types::NodeId;

use crate::LogId;
use crate::Node;
use crate::StoredMembership;

/// The system data of a state machine, as `Commit.sys_data` of
/// `InstallSnapshotV004` carries it.
///
/// Copies the serde shape of `databend_meta_types::sys_data::SysData`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SysData {
    pub last_applied: Option<LogId>,

    pub last_membership: StoredMembership,

    pub nodes: BTreeMap<NodeId, Node>,

    pub sequence: u64,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_seq: Option<u64>,

    /// Absent in messages from nodes built before key counting.
    #[serde(default)]
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub key_counts: BTreeMap<String, u64>,

    /// Absent in messages from nodes built before state machine features.
    #[serde(default)]
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub sm_features: BTreeSet<String>,
}

impl From<databend_meta_types::sys_data::SysData> for SysData {
    fn from(v: databend_meta_types::sys_data::SysData) -> Self {
        let databend_meta_types::sys_data::SysData {
            last_applied,
            last_membership,
            nodes,
            sequence,
            data_seq,
            key_counts,
            sm_features,
        } = v;

        Self {
            last_applied: last_applied.map(Into::into),
            last_membership: last_membership.into(),
            nodes: nodes.into_iter().map(|(id, n)| (id, n.into())).collect(),
            sequence,
            data_seq,
            key_counts,
            sm_features,
        }
    }
}

impl From<SysData> for databend_meta_types::sys_data::SysData {
    fn from(v: SysData) -> Self {
        let SysData {
            last_applied,
            last_membership,
            nodes,
            sequence,
            data_seq,
            key_counts,
            sm_features,
        } = v;

        Self {
            last_applied: last_applied.map(Into::into),
            last_membership: last_membership.into(),
            nodes: nodes.into_iter().map(|(id, n)| (id, n.into())).collect(),
            sequence,
            data_seq,
            key_counts,
            sm_features,
        }
    }
}
