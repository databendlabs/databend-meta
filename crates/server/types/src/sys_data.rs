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

use log::debug;

use crate::node::Node;
use crate::raft_types::LogId;
use crate::raft_types::NodeId;
use crate::raft_types::StoredMembership;

/// Snapshot System data(non-user data).
///
/// System data is **NOT** leveled. At each level, there is a complete copy of the system data.
///
/// The fields are public so that the storage and raft layers can convert it
/// field by field; code that works with it in memory uses the methods.
///
/// It has no serde. A snapshot stores the copy in `databend-meta-storage-types`,
/// and the raft protocol sends the one in `databend-meta-raft-types`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SysData {
    /// The last applied log id.
    pub last_applied: Option<LogId>,

    /// The last applied membership log.
    pub last_membership: StoredMembership,

    /// All the nodes in this cluster, including the voters and learners.
    pub nodes: BTreeMap<NodeId, Node>,

    /// The sequence number for every [`SeqV`](crate::SeqV) value that is stored in this state machine.
    ///
    /// A seq is globally unique and monotonically increasing.
    pub sequence: u64,

    /// The seq number for each new data level created.
    pub data_seq: Option<u64>,

    /// The number of keys in each sub key space.
    pub key_counts: BTreeMap<String, u64>,

    /// State machine features enabled in the cluster.
    ///
    /// Features must be consistently enabled across all cluster nodes to maintain
    /// state consistency. These are controlled via raft log entries and affect
    /// subsequent log processing.
    pub sm_features: BTreeSet<String>,
}

impl SysData {
    pub fn curr_seq(&self) -> u64 {
        self.sequence
    }

    pub fn update_seq(&mut self, seq: u64) {
        self.sequence = seq;
    }

    /// Increase the sequence number by 1 and return the updated value
    pub fn next_seq(&mut self) -> u64 {
        self.sequence += 1;
        debug!("next_seq: {}", self.sequence);
        // dbg!("next_seq", self.sequence);

        self.sequence
    }

    pub fn incr_data_seq(&mut self) -> u64 {
        let v = self.data_seq.unwrap_or(0);

        self.data_seq = Some(v + 1);
        debug!("incr_data_seq: {:?}", self.data_seq);
        self.data_seq.unwrap()
    }

    pub fn last_applied(&self) -> &Option<LogId> {
        &self.last_applied
    }

    pub fn last_applied_mut(&mut self) -> &mut Option<LogId> {
        &mut self.last_applied
    }

    pub fn last_membership_mut(&mut self) -> &mut StoredMembership {
        &mut self.last_membership
    }

    pub fn nodes(&self) -> &BTreeMap<NodeId, Node> {
        &self.nodes
    }

    pub fn nodes_mut(&mut self) -> &mut BTreeMap<NodeId, Node> {
        &mut self.nodes
    }

    pub fn key_counts(&self) -> &BTreeMap<String, u64> {
        &self.key_counts
    }

    pub fn key_counts_mut(&mut self) -> &mut BTreeMap<String, u64> {
        &mut self.key_counts
    }

    pub fn feature_enabled(&self, feature: &str) -> bool {
        self.sm_features.contains(feature)
    }

    pub fn features(&self) -> &BTreeSet<String> {
        &self.sm_features
    }

    pub fn features_mut(&mut self) -> &mut BTreeSet<String> {
        &mut self.sm_features
    }

    pub fn last_applied_ref(&self) -> &Option<LogId> {
        &self.last_applied
    }

    pub fn last_membership_ref(&self) -> &StoredMembership {
        &self.last_membership
    }

    pub fn nodes_ref(&self) -> &BTreeMap<NodeId, Node> {
        &self.nodes
    }
}
