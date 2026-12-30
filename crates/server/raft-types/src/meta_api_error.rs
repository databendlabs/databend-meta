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

//! The error of the leader's reply to `RaftService.Forward`, which
//! `RaftJsonReply.error` carries.
//!
//! The openraft errors in it are copies too, in `openraft_error`, except the
//! `StorageError` of `Fatal::StorageError`.

use anyerror::AnyError;
use databend_meta_base as base;

use crate::ChangeMembershipError;
use crate::ClientWriteError;
use crate::Fatal;
use crate::ForwardToLeader;

/// The error a leader returns for a forwarded request.
///
/// This is the wire counterpart of `databend_meta::errors::MetaAPIError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MetaAPIError {
    ForwardToLeader(ForwardToLeader),
    CanNotForward(AnyError),
    NetworkError(MetaNetworkError),
    DataError(MetaDataError),
    RemoteError(MetaDataError),
}

/// The wire counterpart of `databend_meta::errors::MetaDataError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MetaDataError {
    WriteError(Fatal),
    WriteRequestError(ClientWriteError),
    ChangeMembershipError(ChangeMembershipError),
    ReadError(MetaDataReadError),
}

/// The wire counterpart of `databend_meta::errors::MetaDataReadError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MetaDataReadError {
    pub action: String,
    pub msg: String,
    pub source: AnyError,
}

/// The wire counterpart of [`base::MetaNetworkError`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MetaNetworkError {
    ConnectionError(ConnectionError),
    GetNodeAddrError(String),
    DnsParseError(String),
    TLSConfigError(AnyError),
    BadAddressFormat(AnyError),
    InvalidArgument(InvalidArgument),
    InvalidReply(InvalidReply),
}

/// The wire counterpart of [`base::ConnectionError`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConnectionError {
    pub msg: String,
    pub source: AnyError,
}

/// The wire counterpart of [`base::InvalidArgument`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InvalidArgument {
    pub msg: String,
    pub source: AnyError,
}

/// The wire counterpart of [`base::InvalidReply`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InvalidReply {
    pub msg: String,
    pub source: AnyError,
}

impl From<base::MetaNetworkError> for MetaNetworkError {
    fn from(v: base::MetaNetworkError) -> Self {
        use base::MetaNetworkError as E;

        match v {
            E::ConnectionError(e) => Self::ConnectionError(e.into()),
            E::GetNodeAddrError(e) => Self::GetNodeAddrError(e),
            E::DnsParseError(e) => Self::DnsParseError(e),
            E::TLSConfigError(e) => Self::TLSConfigError(e),
            E::BadAddressFormat(e) => Self::BadAddressFormat(e),
            E::InvalidArgument(e) => Self::InvalidArgument(e.into()),
            E::InvalidReply(e) => Self::InvalidReply(e.into()),
        }
    }
}

impl From<MetaNetworkError> for base::MetaNetworkError {
    fn from(v: MetaNetworkError) -> Self {
        match v {
            MetaNetworkError::ConnectionError(e) => Self::ConnectionError(e.into()),
            MetaNetworkError::GetNodeAddrError(e) => Self::GetNodeAddrError(e),
            MetaNetworkError::DnsParseError(e) => Self::DnsParseError(e),
            MetaNetworkError::TLSConfigError(e) => Self::TLSConfigError(e),
            MetaNetworkError::BadAddressFormat(e) => Self::BadAddressFormat(e),
            MetaNetworkError::InvalidArgument(e) => Self::InvalidArgument(e.into()),
            MetaNetworkError::InvalidReply(e) => Self::InvalidReply(e.into()),
        }
    }
}

impl From<base::ConnectionError> for ConnectionError {
    fn from(v: base::ConnectionError) -> Self {
        let base::ConnectionError { msg, source } = v;
        Self { msg, source }
    }
}

impl From<ConnectionError> for base::ConnectionError {
    fn from(v: ConnectionError) -> Self {
        let ConnectionError { msg, source } = v;
        Self { msg, source }
    }
}

impl From<base::InvalidArgument> for InvalidArgument {
    fn from(v: base::InvalidArgument) -> Self {
        let base::InvalidArgument { msg, source } = v;
        Self { msg, source }
    }
}

impl From<InvalidArgument> for base::InvalidArgument {
    fn from(v: InvalidArgument) -> Self {
        let InvalidArgument { msg, source } = v;
        Self { msg, source }
    }
}

impl From<base::InvalidReply> for InvalidReply {
    fn from(v: base::InvalidReply) -> Self {
        let base::InvalidReply { msg, source } = v;
        Self { msg, source }
    }
}

impl From<InvalidReply> for base::InvalidReply {
    fn from(v: InvalidReply) -> Self {
        let InvalidReply { msg, source } = v;
        Self { msg, source }
    }
}
