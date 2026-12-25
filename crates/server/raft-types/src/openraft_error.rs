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

//! The openraft errors that the `Forward` error carries.
//!
//! The `StorageError` of `Fatal::StorageError` stays openraft's: openraft keeps
//! its fields private, so no copy can read them.

use anyerror::AnyError;
use databend_meta_types::raft_types;
use databend_meta_types::raft_types::NodeId;
use openraft::error as oe;

use crate::CommittedLeaderId;
use crate::EmptyNode;
use crate::LogId;

/// Copies the serde shape of openraft's `ForwardToLeader`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ForwardToLeader {
    pub leader_id: Option<NodeId>,
    pub leader_node: Option<EmptyNode>,

    /// Absent in the errors of nodes built with openraft before 0.10.0.
    #[serde(default)]
    pub reason: ForwardReason,
}

/// Copies the serde shape of openraft's `ForwardReason`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ForwardReason {
    #[default]
    NotLeader,
    LeadershipTransfer,
    LeaseExpired,
}

/// Copies the serde shape of openraft's `Fatal`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Fatal {
    StorageError(raft_types::StorageError),
    Panicked,
    Stopped,
}

/// Copies the serde shape of openraft's `ClientWriteError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ClientWriteError {
    ForwardToLeader(ForwardToLeader),
    LogEntryDiscarded(ForwardToLeader),
    ChangeMembershipError(ChangeMembershipError),
    PreconditionFailed(PreconditionFailed),
}

/// Copies the serde shape of openraft's `PreconditionFailed`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PreconditionFailed {
    CommittedLeaderIdMismatch {
        expected: CommittedLeaderId,
        actual: Option<CommittedLeaderId>,
    },
    LastLogIdMismatch {
        expected: Option<LogId>,
        actual: Option<LogId>,
    },
    LastMembershipLogIdMismatch {
        expected: Option<LogId>,
        actual: Option<LogId>,
    },
}

/// Copies the serde shape of openraft's `ChangeMembershipError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ChangeMembershipError {
    InProgress(InProgress),
    EmptyMembership(EmptyMembership),
    LearnerNotFound(LearnerNotFound),
    UnsupportedMembershipTransition(UnsupportedMembershipTransition),
    UncommittedLeaderLog(UncommittedLeaderLog),
    NodeMetadataChanged(NodeMetadataChanged),
    UnprovenReadWriteIntersection(UnprovenReadWriteIntersection),
    WriteVoterWithoutReceiveLogs(WriteVoterWithoutReceiveLogs),
    UserDefined(AnyError),
}

/// Copies the serde shape of openraft's `InProgress`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InProgress {
    pub committed: Option<LogId>,
    pub membership_log_id: Option<LogId>,
}

/// Copies the serde shape of openraft's `EmptyMembership`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EmptyMembership {}

/// Copies the serde shape of openraft's `LearnerNotFound`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LearnerNotFound {
    pub node_id: NodeId,
}

/// Copies the serde shape of openraft's `UnsupportedMembershipTransition`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UnsupportedMembershipTransition {
    pub previous: String,
    pub proposed: String,
}

/// Copies the serde shape of openraft's `UncommittedLeaderLog`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UncommittedLeaderLog {
    pub committed: Option<LogId>,
    pub leader_log_id: LogId,
}

/// Copies the serde shape of openraft's `NodeMetadataChanged`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct NodeMetadataChanged {
    pub node_id: NodeId,
}

/// Copies the serde shape of openraft's `UnprovenReadWriteIntersection`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UnprovenReadWriteIntersection {
    pub membership: String,
}

/// Copies the serde shape of openraft's `WriteVoterWithoutReceiveLogs`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WriteVoterWithoutReceiveLogs {
    pub node_id: NodeId,
}

impl From<raft_types::ForwardToLeader> for ForwardToLeader {
    fn from(v: raft_types::ForwardToLeader) -> Self {
        let raft_types::ForwardToLeader {
            leader_id,
            leader_node,
            reason,
        } = v;

        Self {
            leader_id,
            leader_node: leader_node.map(|openraft::EmptyNode {}| EmptyNode {}),
            reason: reason.into(),
        }
    }
}

impl From<ForwardToLeader> for raft_types::ForwardToLeader {
    fn from(v: ForwardToLeader) -> Self {
        let ForwardToLeader {
            leader_id,
            leader_node,
            reason,
        } = v;

        Self {
            leader_id,
            leader_node: leader_node.map(|EmptyNode {}| openraft::EmptyNode {}),
            reason: reason.into(),
        }
    }
}

impl From<oe::ForwardReason> for ForwardReason {
    fn from(v: oe::ForwardReason) -> Self {
        match v {
            oe::ForwardReason::NotLeader => Self::NotLeader,
            oe::ForwardReason::LeadershipTransfer => Self::LeadershipTransfer,
            oe::ForwardReason::LeaseExpired => Self::LeaseExpired,
        }
    }
}

impl From<ForwardReason> for oe::ForwardReason {
    fn from(v: ForwardReason) -> Self {
        match v {
            ForwardReason::NotLeader => Self::NotLeader,
            ForwardReason::LeadershipTransfer => Self::LeadershipTransfer,
            ForwardReason::LeaseExpired => Self::LeaseExpired,
        }
    }
}

impl From<raft_types::Fatal> for Fatal {
    fn from(v: raft_types::Fatal) -> Self {
        match v {
            raft_types::Fatal::StorageError(e) => Self::StorageError(e),
            raft_types::Fatal::Panicked => Self::Panicked,
            raft_types::Fatal::Stopped => Self::Stopped,
        }
    }
}

impl From<Fatal> for raft_types::Fatal {
    fn from(v: Fatal) -> Self {
        match v {
            Fatal::StorageError(e) => Self::StorageError(e),
            Fatal::Panicked => Self::Panicked,
            Fatal::Stopped => Self::Stopped,
        }
    }
}

impl From<raft_types::ClientWriteError> for ClientWriteError {
    fn from(v: raft_types::ClientWriteError) -> Self {
        use raft_types::ClientWriteError as E;

        match v {
            E::ForwardToLeader(e) => Self::ForwardToLeader(e.into()),
            E::LogEntryDiscarded(e) => Self::LogEntryDiscarded(e.into()),
            E::ChangeMembershipError(e) => Self::ChangeMembershipError(e.into()),
            E::PreconditionFailed(e) => Self::PreconditionFailed(e.into()),
        }
    }
}

impl From<ClientWriteError> for raft_types::ClientWriteError {
    fn from(v: ClientWriteError) -> Self {
        match v {
            ClientWriteError::ForwardToLeader(e) => Self::ForwardToLeader(e.into()),
            ClientWriteError::LogEntryDiscarded(e) => Self::LogEntryDiscarded(e.into()),
            ClientWriteError::ChangeMembershipError(e) => Self::ChangeMembershipError(e.into()),
            ClientWriteError::PreconditionFailed(e) => Self::PreconditionFailed(e.into()),
        }
    }
}

impl From<oe::PreconditionFailed<raft_types::TypeConfig>> for PreconditionFailed {
    fn from(v: oe::PreconditionFailed<raft_types::TypeConfig>) -> Self {
        use oe::PreconditionFailed as P;

        match v {
            P::CommittedLeaderIdMismatch { expected, actual } => Self::CommittedLeaderIdMismatch {
                expected: expected.into(),
                actual: actual.map(Into::into),
            },
            P::LastLogIdMismatch { expected, actual } => Self::LastLogIdMismatch {
                expected: expected.map(Into::into),
                actual: actual.map(Into::into),
            },
            P::LastMembershipLogIdMismatch { expected, actual } => {
                Self::LastMembershipLogIdMismatch {
                    expected: expected.map(Into::into),
                    actual: actual.map(Into::into),
                }
            }
        }
    }
}

impl From<PreconditionFailed> for oe::PreconditionFailed<raft_types::TypeConfig> {
    fn from(v: PreconditionFailed) -> Self {
        match v {
            PreconditionFailed::CommittedLeaderIdMismatch { expected, actual } => {
                Self::CommittedLeaderIdMismatch {
                    expected: expected.into(),
                    actual: actual.map(Into::into),
                }
            }
            PreconditionFailed::LastLogIdMismatch { expected, actual } => Self::LastLogIdMismatch {
                expected: expected.map(Into::into),
                actual: actual.map(Into::into),
            },
            PreconditionFailed::LastMembershipLogIdMismatch { expected, actual } => {
                Self::LastMembershipLogIdMismatch {
                    expected: expected.map(Into::into),
                    actual: actual.map(Into::into),
                }
            }
        }
    }
}

impl From<raft_types::ChangeMembershipError> for ChangeMembershipError {
    fn from(v: raft_types::ChangeMembershipError) -> Self {
        use raft_types::ChangeMembershipError as E;

        match v {
            E::InProgress(oe::InProgress {
                committed,
                membership_log_id,
            }) => Self::InProgress(InProgress {
                committed: committed.map(Into::into),
                membership_log_id: membership_log_id.map(Into::into),
            }),
            E::EmptyMembership(oe::EmptyMembership {}) => Self::EmptyMembership(EmptyMembership {}),
            E::LearnerNotFound(oe::LearnerNotFound { node_id }) => {
                Self::LearnerNotFound(LearnerNotFound { node_id })
            }
            E::UnsupportedMembershipTransition(oe::UnsupportedMembershipTransition {
                previous,
                proposed,
            }) => Self::UnsupportedMembershipTransition(UnsupportedMembershipTransition {
                previous,
                proposed,
            }),
            E::UncommittedLeaderLog(oe::UncommittedLeaderLog {
                committed,
                leader_log_id,
            }) => Self::UncommittedLeaderLog(UncommittedLeaderLog {
                committed: committed.map(Into::into),
                leader_log_id: leader_log_id.into(),
            }),
            E::NodeMetadataChanged(oe::NodeMetadataChanged { node_id }) => {
                Self::NodeMetadataChanged(NodeMetadataChanged { node_id })
            }
            E::UnprovenReadWriteIntersection(oe::UnprovenReadWriteIntersection { membership }) => {
                Self::UnprovenReadWriteIntersection(UnprovenReadWriteIntersection { membership })
            }
            E::WriteVoterWithoutReceiveLogs(oe::WriteVoterWithoutReceiveLogs { node_id }) => {
                Self::WriteVoterWithoutReceiveLogs(WriteVoterWithoutReceiveLogs { node_id })
            }
            E::UserDefined(e) => Self::UserDefined(e),
        }
    }
}

impl From<ChangeMembershipError> for raft_types::ChangeMembershipError {
    fn from(v: ChangeMembershipError) -> Self {
        use ChangeMembershipError as E;

        match v {
            E::InProgress(InProgress {
                committed,
                membership_log_id,
            }) => Self::InProgress(oe::InProgress {
                committed: committed.map(Into::into),
                membership_log_id: membership_log_id.map(Into::into),
            }),
            E::EmptyMembership(EmptyMembership {}) => Self::EmptyMembership(oe::EmptyMembership {}),
            E::LearnerNotFound(LearnerNotFound { node_id }) => {
                Self::LearnerNotFound(oe::LearnerNotFound { node_id })
            }
            E::UnsupportedMembershipTransition(UnsupportedMembershipTransition {
                previous,
                proposed,
            }) => Self::UnsupportedMembershipTransition(oe::UnsupportedMembershipTransition {
                previous,
                proposed,
            }),
            E::UncommittedLeaderLog(UncommittedLeaderLog {
                committed,
                leader_log_id,
            }) => Self::UncommittedLeaderLog(oe::UncommittedLeaderLog {
                committed: committed.map(Into::into),
                leader_log_id: leader_log_id.into(),
            }),
            E::NodeMetadataChanged(NodeMetadataChanged { node_id }) => {
                Self::NodeMetadataChanged(oe::NodeMetadataChanged { node_id })
            }
            E::UnprovenReadWriteIntersection(UnprovenReadWriteIntersection { membership }) => {
                Self::UnprovenReadWriteIntersection(oe::UnprovenReadWriteIntersection {
                    membership,
                })
            }
            E::WriteVoterWithoutReceiveLogs(WriteVoterWithoutReceiveLogs { node_id }) => {
                Self::WriteVoterWithoutReceiveLogs(oe::WriteVoterWithoutReceiveLogs { node_id })
            }
            E::UserDefined(e) => Self::UserDefined(e),
        }
    }
}
