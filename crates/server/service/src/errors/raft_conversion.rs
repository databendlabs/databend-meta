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

use databend_meta_raft_types as rft;

use super::MetaAPIError;
use super::MetaDataError;
use super::MetaDataReadError;

impl From<MetaAPIError> for rft::MetaAPIError {
    fn from(v: MetaAPIError) -> Self {
        match v {
            MetaAPIError::ForwardToLeader(e) => Self::ForwardToLeader(e.into()),
            MetaAPIError::CanNotForward(e) => Self::CanNotForward(e),
            MetaAPIError::NetworkError(e) => Self::NetworkError(e.into()),
            MetaAPIError::DataError(e) => Self::DataError(e.into()),
            MetaAPIError::RemoteError(e) => Self::RemoteError(e.into()),
        }
    }
}

impl From<rft::MetaAPIError> for MetaAPIError {
    fn from(v: rft::MetaAPIError) -> Self {
        use rft::MetaAPIError as E;

        match v {
            E::ForwardToLeader(e) => Self::ForwardToLeader(e.into()),
            E::CanNotForward(e) => Self::CanNotForward(e),
            E::NetworkError(e) => Self::NetworkError(e.into()),
            E::DataError(e) => Self::DataError(e.into()),
            E::RemoteError(e) => Self::RemoteError(e.into()),
        }
    }
}

impl From<MetaDataError> for rft::MetaDataError {
    fn from(v: MetaDataError) -> Self {
        match v {
            MetaDataError::WriteError(e) => Self::WriteError(e.into()),
            MetaDataError::WriteRequestError(e) => Self::WriteRequestError(e.into()),
            MetaDataError::ChangeMembershipError(e) => Self::ChangeMembershipError(e.into()),
            MetaDataError::ReadError(e) => Self::ReadError(e.into()),
        }
    }
}

impl From<rft::MetaDataError> for MetaDataError {
    fn from(v: rft::MetaDataError) -> Self {
        use rft::MetaDataError as E;

        match v {
            E::WriteError(e) => Self::WriteError(e.into()),
            E::WriteRequestError(e) => Self::WriteRequestError(e.into()),
            E::ChangeMembershipError(e) => Self::ChangeMembershipError(e.into()),
            E::ReadError(e) => Self::ReadError(e.into()),
        }
    }
}

impl From<MetaDataReadError> for rft::MetaDataReadError {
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

impl From<rft::MetaDataReadError> for MetaDataReadError {
    fn from(v: rft::MetaDataReadError) -> Self {
        let rft::MetaDataReadError {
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

#[cfg(test)]
mod tests {
    use databend_meta_raft_types as rft;

    use crate::errors::MetaAPIError;
    use crate::errors::corpus::meta_api_errors;

    #[test]
    fn test_forward_error_converts_without_loss() {
        let cases = meta_api_errors();
        assert!(!cases.is_empty());
        for (name, error) in cases {
            let wire = rft::MetaAPIError::from(error.clone());
            assert_eq!(MetaAPIError::from(wire), error, "{name}");
        }
    }
}
