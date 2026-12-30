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

use anyerror::AnyError;
use thiserror::Error;

use super::InvalidArgument;
use super::InvalidReply;
use super::MetaAPIError;
use super::MetaClientError;
use super::MetaHandshakeError;
use super::MetaNetworkError;
use crate::kvapi::IncompleteStream;

/// Top-level error returned by the meta client and its `KVApi` implementation.
#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum MetaError {
    /// Errors occurred when accessing remote meta store service.
    #[error(transparent)]
    NetworkError(#[from] MetaNetworkError),

    #[error("StorageError: {0}")]
    StorageError(AnyError),

    #[error(transparent)]
    ClientError(#[from] MetaClientError),

    #[error(transparent)]
    APIError(#[from] MetaAPIError),
}

impl MetaError {
    pub fn name(&self) -> &'static str {
        match self {
            MetaError::NetworkError(err) => err.name(),
            MetaError::StorageError(_) => "StorageError",
            MetaError::ClientError(err) => err.name(),
            MetaError::APIError(err) => err.name(),
        }
    }
}

impl From<io::Error> for MetaError {
    fn from(e: io::Error) -> Self {
        MetaError::StorageError(AnyError::new(&e))
    }
}

impl From<tonic::Status> for MetaError {
    fn from(status: tonic::Status) -> Self {
        let net_err = MetaNetworkError::from(status);
        MetaError::NetworkError(net_err)
    }
}

impl From<InvalidArgument> for MetaError {
    fn from(e: InvalidArgument) -> Self {
        let net_err = MetaNetworkError::from(e);
        Self::NetworkError(net_err)
    }
}
impl From<InvalidReply> for MetaError {
    fn from(e: InvalidReply) -> Self {
        let api_err = MetaAPIError::from(e);
        Self::APIError(api_err)
    }
}

impl From<IncompleteStream> for MetaError {
    fn from(e: IncompleteStream) -> Self {
        let net_err = MetaNetworkError::from(e);
        let client_err = MetaClientError::from(net_err);
        Self::ClientError(client_err)
    }
}

impl From<MetaHandshakeError> for MetaError {
    fn from(e: MetaHandshakeError) -> Self {
        let client_err = MetaClientError::from(e);
        Self::ClientError(client_err)
    }
}

impl From<MetaError> for io::Error {
    fn from(e: MetaError) -> Self {
        match e {
            MetaError::NetworkError(net_err) => net_err.into(),
            MetaError::StorageError(e) => io::Error::other(e.to_string()),
            MetaError::ClientError(e) => e.into(),
            MetaError::APIError(e) => e.into(),
        }
    }
}
