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

use std::fmt::Display;
use std::io;

use anyerror::AnyError;

use super::InvalidReply;
use super::MetaNetworkError;
use crate::types::raft_types::ChangeMembershipError;
use crate::types::raft_types::ClientWriteError;
use crate::types::raft_types::Fatal;
use crate::types::raft_types::ForwardToLeader;

/// A client-side representation of errors from handling a meta request.
///
/// This also wraps invalid replies in `MetaError::APIError`.
#[derive(thiserror::Error, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum MetaAPIError {
    /// If a request can only be dealt with by a leader, it informs the caller to forward the request to a leader.
    #[error(transparent)]
    ForwardToLeader(#[from] ForwardToLeader),

    #[error("can not forward any more: {0}")]
    CanNotForward(AnyError),

    /// Network error when sending a request to the leader.
    #[error(transparent)]
    NetworkError(#[from] MetaNetworkError),

    /// Error occurs on local peer.
    #[error(transparent)]
    DataError(#[from] MetaDataError),

    /// Error occurs on remote peer.
    ///
    /// A server side API does not emit such an error.
    /// This is used for client-side to build a remote-error when receiving server errors
    #[error(transparent)]
    RemoteError(MetaDataError),
}

impl MetaAPIError {
    pub fn is_retryable(&self) -> bool {
        match self {
            MetaAPIError::CanNotForward(_) => {
                // Leader is not ready, wait a while and retry
                true
            }
            // A forwarded join surfaces as DataError; classify both arms alike.
            MetaAPIError::RemoteError(data_err) | MetaAPIError::DataError(data_err) => {
                match data_err {
                    MetaDataError::ChangeMembershipError(cm_err) => match cm_err {
                        ChangeMembershipError::InProgress(_)
                        | ChangeMembershipError::UncommittedLeaderLog(_) => {
                            // Wait for an ongoing change or the new leader's first commit.
                            true
                        }
                        ChangeMembershipError::EmptyMembership(_)
                        | ChangeMembershipError::LearnerNotFound(_)
                        | ChangeMembershipError::UnsupportedMembershipTransition(_)
                        | ChangeMembershipError::NodeMetadataChanged(_)
                        | ChangeMembershipError::UnprovenReadWriteIntersection(_)
                        | ChangeMembershipError::WriteVoterWithoutReceiveLogs(_)
                        | ChangeMembershipError::UserDefined(_) => false,
                    },
                    MetaDataError::WriteError(_) | MetaDataError::WriteRequestError(_) => false,
                    MetaDataError::ReadError(_) => false,
                }
            }
            MetaAPIError::ForwardToLeader(_) => {
                // Leader is changing, wait a while and retry
                true
            }
            MetaAPIError::NetworkError(_) => {
                // Network is always unstable, retry.
                true
            }
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            MetaAPIError::ForwardToLeader(_) => "ForwardToLeader",
            MetaAPIError::CanNotForward(_) => "CanNotForward",
            MetaAPIError::NetworkError(_) => "NetworkError",
            MetaAPIError::DataError(_) => "DataError",
            MetaAPIError::RemoteError(_) => "RemoteError",
        }
    }
}

/// Errors raised when read or write meta data locally.
#[derive(thiserror::Error, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum MetaDataError {
    /// Error occurred when writing a raft log.
    #[error(transparent)]
    WriteError(#[from] Fatal),

    /// A rejected or discarded proposal; commit status may be unknown. Do not replay.
    #[error(transparent)]
    WriteRequestError(ClientWriteError),

    /// Error occurred when change raft membership.
    #[error(transparent)]
    ChangeMembershipError(#[from] ChangeMembershipError),

    /// Error occurred when reading.
    #[error(transparent)]
    ReadError(#[from] MetaDataReadError),
}

/// Error occurred when a meta-node reads data.
#[derive(thiserror::Error, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq)]
#[error("fail to {action}: {msg}, source: {source}")]
pub struct MetaDataReadError {
    action: String,
    msg: String,
    #[source]
    source: AnyError,
}

impl MetaDataReadError {
    pub fn new(
        action: impl Display,
        msg: impl Display,
        source: &(impl std::error::Error + 'static),
    ) -> Self {
        Self {
            action: action.to_string(),
            msg: msg.to_string(),
            source: AnyError::new(source),
        }
    }
}

impl From<InvalidReply> for MetaAPIError {
    fn from(e: InvalidReply) -> Self {
        let net_err = MetaNetworkError::from(e);
        Self::NetworkError(net_err)
    }
}

impl From<MetaAPIError> for io::Error {
    fn from(e: MetaAPIError) -> Self {
        match e {
            MetaAPIError::NetworkError(net_err) => net_err.into(),
            MetaAPIError::DataError(e) => io::Error::other(e.to_string()),
            MetaAPIError::RemoteError(e) => io::Error::other(e.to_string()),
            MetaAPIError::ForwardToLeader(e) => {
                io::Error::new(io::ErrorKind::Interrupted, e.to_string())
            }
            MetaAPIError::CanNotForward(e) => {
                io::Error::new(io::ErrorKind::Interrupted, e.to_string())
            }
        }
    }
}
