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
//! The openraft errors in it, `ForwardToLeader`, `Fatal`, `ClientWriteError`
//! and `ChangeMembershipError`, keep openraft's serde, as openraft's own types
//! do in the legacy `AppendEntries` request.

use anyerror::AnyError;
use databend_meta_types::raft_types::ChangeMembershipError;
use databend_meta_types::raft_types::ClientWriteError;
use databend_meta_types::raft_types::Fatal;
use databend_meta_types::raft_types::ForwardToLeader;

/// The error a leader returns for a forwarded request.
///
/// Copies the serde shape of `databend_meta_types::MetaAPIError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MetaAPIError {
    ForwardToLeader(ForwardToLeader),
    CanNotForward(AnyError),
    NetworkError(MetaNetworkError),
    DataError(MetaDataError),
    RemoteError(MetaDataError),
}

/// Copies the serde shape of `databend_meta_types::MetaDataError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MetaDataError {
    WriteError(Fatal),
    WriteRequestError(ClientWriteError),
    ChangeMembershipError(ChangeMembershipError),
    ReadError(MetaDataReadError),
}

/// Copies the serde shape of `databend_meta_types::MetaDataReadError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MetaDataReadError {
    pub action: String,
    pub msg: String,
    pub source: AnyError,
}

/// Copies the serde shape of `databend_meta_types::MetaNetworkError`.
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

/// Copies the serde shape of `databend_meta_types::ConnectionError`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConnectionError {
    pub msg: String,
    pub source: AnyError,
}

/// Copies the serde shape of `databend_meta_types::InvalidArgument`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InvalidArgument {
    pub msg: String,
    pub source: AnyError,
}

/// Copies the serde shape of `databend_meta_types::InvalidReply`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InvalidReply {
    pub msg: String,
    pub source: AnyError,
}

impl From<databend_meta_types::MetaAPIError> for MetaAPIError {
    fn from(v: databend_meta_types::MetaAPIError) -> Self {
        use databend_meta_types::MetaAPIError as E;

        match v {
            E::ForwardToLeader(e) => Self::ForwardToLeader(e),
            E::CanNotForward(e) => Self::CanNotForward(e),
            E::NetworkError(e) => Self::NetworkError(e.into()),
            E::DataError(e) => Self::DataError(e.into()),
            E::RemoteError(e) => Self::RemoteError(e.into()),
        }
    }
}

impl From<MetaAPIError> for databend_meta_types::MetaAPIError {
    fn from(v: MetaAPIError) -> Self {
        match v {
            MetaAPIError::ForwardToLeader(e) => Self::ForwardToLeader(e),
            MetaAPIError::CanNotForward(e) => Self::CanNotForward(e),
            MetaAPIError::NetworkError(e) => Self::NetworkError(e.into()),
            MetaAPIError::DataError(e) => Self::DataError(e.into()),
            MetaAPIError::RemoteError(e) => Self::RemoteError(e.into()),
        }
    }
}

impl From<databend_meta_types::MetaDataError> for MetaDataError {
    fn from(v: databend_meta_types::MetaDataError) -> Self {
        use databend_meta_types::MetaDataError as E;

        match v {
            E::WriteError(e) => Self::WriteError(e),
            E::WriteRequestError(e) => Self::WriteRequestError(e),
            E::ChangeMembershipError(e) => Self::ChangeMembershipError(e),
            E::ReadError(e) => Self::ReadError(e.into()),
        }
    }
}

impl From<MetaDataError> for databend_meta_types::MetaDataError {
    fn from(v: MetaDataError) -> Self {
        match v {
            MetaDataError::WriteError(e) => Self::WriteError(e),
            MetaDataError::WriteRequestError(e) => Self::WriteRequestError(e),
            MetaDataError::ChangeMembershipError(e) => Self::ChangeMembershipError(e),
            MetaDataError::ReadError(e) => Self::ReadError(e.into()),
        }
    }
}

impl From<databend_meta_types::MetaDataReadError> for MetaDataReadError {
    fn from(v: databend_meta_types::MetaDataReadError) -> Self {
        let databend_meta_types::MetaDataReadError {
            action,
            msg,
            source,
        } = v;

        Self {
            action,
            msg,
            source,
        }
    }
}

impl From<MetaDataReadError> for databend_meta_types::MetaDataReadError {
    fn from(v: MetaDataReadError) -> Self {
        let MetaDataReadError {
            action,
            msg,
            source,
        } = v;

        Self {
            action,
            msg,
            source,
        }
    }
}

impl From<databend_meta_types::MetaNetworkError> for MetaNetworkError {
    fn from(v: databend_meta_types::MetaNetworkError) -> Self {
        use databend_meta_types::MetaNetworkError as E;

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

impl From<MetaNetworkError> for databend_meta_types::MetaNetworkError {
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

impl From<databend_meta_types::ConnectionError> for ConnectionError {
    fn from(v: databend_meta_types::ConnectionError) -> Self {
        let databend_meta_types::ConnectionError { msg, source } = v;
        Self { msg, source }
    }
}

impl From<ConnectionError> for databend_meta_types::ConnectionError {
    fn from(v: ConnectionError) -> Self {
        let ConnectionError { msg, source } = v;
        Self { msg, source }
    }
}

impl From<databend_meta_types::InvalidArgument> for InvalidArgument {
    fn from(v: databend_meta_types::InvalidArgument) -> Self {
        let databend_meta_types::InvalidArgument { msg, source } = v;
        Self { msg, source }
    }
}

impl From<InvalidArgument> for databend_meta_types::InvalidArgument {
    fn from(v: InvalidArgument) -> Self {
        let InvalidArgument { msg, source } = v;
        Self { msg, source }
    }
}

impl From<databend_meta_types::InvalidReply> for InvalidReply {
    fn from(v: databend_meta_types::InvalidReply) -> Self {
        let databend_meta_types::InvalidReply { msg, source } = v;
        Self { msg, source }
    }
}

impl From<InvalidReply> for databend_meta_types::InvalidReply {
    fn from(v: InvalidReply) -> Self {
        let InvalidReply { msg, source } = v;
        Self { msg, source }
    }
}
