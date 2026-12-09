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

use databend_meta_types::raft_types;
use databend_meta_types::raft_types::NodeId;

use crate::LogId;

/// The node info a membership holds for each member: nothing.
///
/// Copies the serde shape of openraft's `EmptyNode`, which encodes as `{}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EmptyNode {}

/// The voter sets and the members of a cluster.
///
/// Copies the serde shape of openraft's `Membership`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Membership {
    /// One voter set, or several during a joint change.
    pub configs: Vec<BTreeSet<NodeId>>,

    /// Every member, voters and learners.
    pub nodes: BTreeMap<NodeId, EmptyNode>,
}

/// A membership and the id of the log entry that holds it.
///
/// Copies the serde shape of openraft's `StoredMembership`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredMembership {
    pub log_id: Option<LogId>,
    pub membership: Membership,
}

impl From<raft_types::Membership> for Membership {
    fn from(v: raft_types::Membership) -> Self {
        Self {
            configs: v.get_joint_config().clone(),
            nodes: v.nodes().map(|(id, _)| (*id, EmptyNode {})).collect(),
        }
    }
}

/// openraft's public constructors either reject a voter that is not in
/// `nodes` or add it with a default node; serde decodes either as is. A
/// member carries no data, so `new_with_defaults()` builds what serde would,
/// except that it also adds such a voter, which openraft never writes.
impl From<Membership> for raft_types::Membership {
    fn from(v: Membership) -> Self {
        let Membership { configs, nodes } = v;
        Self::new_with_defaults(configs, nodes.into_keys())
    }
}

impl From<raft_types::StoredMembership> for StoredMembership {
    fn from(v: raft_types::StoredMembership) -> Self {
        Self {
            log_id: v.log_id().map(LogId::from),
            membership: v.membership().clone().into(),
        }
    }
}

impl From<StoredMembership> for raft_types::StoredMembership {
    fn from(v: StoredMembership) -> Self {
        let StoredMembership { log_id, membership } = v;
        Self::new(log_id.map(Into::into), membership.into())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use databend_meta_types::raft_types;

    use super::*;

    /// A voter without a node gains one, so the result is a membership
    /// openraft accepts. openraft never writes such a membership.
    #[test]
    fn test_voter_without_node_gains_one() {
        let stored = Membership {
            configs: vec![BTreeSet::from([1, 2])],
            nodes: BTreeMap::from([(1, EmptyNode {}), (3, EmptyNode {})]),
        };

        let m = raft_types::Membership::from(stored);

        let ids: Vec<_> = m.nodes().map(|(id, _)| *id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        assert_eq!(m.get_joint_config(), &vec![BTreeSet::from([1, 2])]);
    }
}
