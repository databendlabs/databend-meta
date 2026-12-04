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

use databend_meta_types::raft_types;

/// The leader that proposed a log entry.
///
/// Copies the serde shape of openraft's `leader_id_adv::LeaderId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CommittedLeaderId {
    pub term: u64,
    pub node_id: u64,
}

/// The id of a raft log entry.
///
/// Copies the serde shape of openraft's `LogId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogId {
    pub leader_id: CommittedLeaderId,
    pub index: u64,
}

impl From<raft_types::CommittedLeaderId> for CommittedLeaderId {
    fn from(v: raft_types::CommittedLeaderId) -> Self {
        let raft_types::CommittedLeaderId { term, node_id } = v;
        Self { term, node_id }
    }
}

impl From<CommittedLeaderId> for raft_types::CommittedLeaderId {
    fn from(v: CommittedLeaderId) -> Self {
        let CommittedLeaderId { term, node_id } = v;
        Self { term, node_id }
    }
}

impl From<raft_types::LogId> for LogId {
    fn from(v: raft_types::LogId) -> Self {
        let raft_types::LogId { leader_id, index } = v;
        Self {
            leader_id: leader_id.into(),
            index,
        }
    }
}

impl From<LogId> for raft_types::LogId {
    fn from(v: LogId) -> Self {
        let LogId { leader_id, index } = v;
        Self {
            leader_id: leader_id.into(),
            index,
        }
    }
}
