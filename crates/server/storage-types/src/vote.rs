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

/// The leader a vote is for. Copies the serde shape of openraft's
/// `leader_id_adv::LeaderId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeaderId {
    pub term: u64,
    pub node_id: u64,
}

/// The vote a node saved. Copies the serde shape of openraft's `Vote`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Vote {
    pub leader_id: LeaderId,

    /// Whether a quorum granted the vote.
    pub committed: bool,
}

impl From<raft_types::LeaderId> for LeaderId {
    fn from(v: raft_types::LeaderId) -> Self {
        let raft_types::LeaderId { term, node_id } = v;
        Self { term, node_id }
    }
}

impl From<LeaderId> for raft_types::LeaderId {
    fn from(v: LeaderId) -> Self {
        let LeaderId { term, node_id } = v;
        Self { term, node_id }
    }
}

impl From<raft_types::Vote> for Vote {
    fn from(v: raft_types::Vote) -> Self {
        let raft_types::Vote {
            leader_id,
            committed,
        } = v;

        Self {
            leader_id: leader_id.into(),
            committed,
        }
    }
}

impl From<Vote> for raft_types::Vote {
    fn from(v: Vote) -> Self {
        let Vote {
            leader_id,
            committed,
        } = v;

        Self {
            leader_id: leader_id.into(),
            committed,
        }
    }
}
