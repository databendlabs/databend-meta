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

use std::io;

use tonic::Code;
use tonic::Status;

use crate::ConnectionError;
use crate::InvalidReply;
use crate::MetaHandshakeError;
use crate::MetaNetworkError;

/// Error raised by meta service client.
#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum MetaClientError {
    #[error(transparent)]
    NetworkError(#[from] MetaNetworkError),

    #[error(transparent)]
    HandshakeError(#[from] MetaHandshakeError),

    #[error(transparent)]
    FailedPrecondition(#[from] FailedPrecondition),
}

/// A request refused because the system is not in the state it needs: gRPC
/// `FailedPrecondition`, from the server or from the client itself.
///
/// For example a cascade operation while the server's `cascade_key` switch is
/// off, or sent to a server that does not provide it. Retrying does not help
/// until that state changes.
#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
#[error("FailedPrecondition: {message}")]
pub struct FailedPrecondition {
    message: String,
}

impl FailedPrecondition {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// Why the request was refused.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl MetaClientError {
    pub fn name(&self) -> &'static str {
        match self {
            MetaClientError::NetworkError(err) => err.name(),
            MetaClientError::HandshakeError(_) => "MetaHandshakeError",
            MetaClientError::FailedPrecondition(_) => "FailedPrecondition",
        }
    }
}

impl From<Status> for MetaClientError {
    fn from(status: Status) -> Self {
        if status.code() == Code::FailedPrecondition {
            return Self::FailedPrecondition(FailedPrecondition::new(status.message()));
        }
        Self::NetworkError(status.into())
    }
}

impl From<ConnectionError> for MetaClientError {
    fn from(e: ConnectionError) -> Self {
        Self::NetworkError(e.into())
    }
}

impl From<MetaClientError> for io::Error {
    fn from(e: MetaClientError) -> Self {
        match e {
            MetaClientError::NetworkError(e) => e.into(),
            MetaClientError::HandshakeError(e) => {
                io::Error::new(io::ErrorKind::NotConnected, e.to_string())
            }
            MetaClientError::FailedPrecondition(e) => io::Error::other(e.to_string()),
        }
    }
}

impl From<InvalidReply> for MetaClientError {
    fn from(e: InvalidReply) -> Self {
        Self::NetworkError(e.into())
    }
}
