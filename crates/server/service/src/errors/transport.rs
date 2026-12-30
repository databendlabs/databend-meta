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

use anyerror::AnyError;
use databend_meta_runtime_api::ChannelError;
use tonic::Code;
use tonic::Status;

use super::ConnectionError;
use super::InvalidArgument;
use super::MetaNetworkError;

pub(crate) fn status_to_network_err(status: Status) -> MetaNetworkError {
    match status.code() {
        Code::InvalidArgument => InvalidArgument::new(status, "").into(),
        _ => ConnectionError::new(status, "").into(),
    }
}

pub(crate) fn channel_error_to_network_err(e: ChannelError) -> MetaNetworkError {
    match e {
        ChannelError::InvalidUri { ref uri, .. } => {
            MetaNetworkError::BadAddressFormat(AnyError::new(&e).add_context(|| uri.clone()))
        }
        ChannelError::TlsConfig { ref action, .. } => {
            MetaNetworkError::TLSConfigError(AnyError::new(&e).add_context(|| action.clone()))
        }
        ChannelError::CannotConnect { ref uri, .. } => {
            MetaNetworkError::ConnectionError(ConnectionError::new(AnyError::new(&e), uri.clone()))
        }
    }
}

#[cfg(test)]
mod tests {
    use tonic::Status;

    use super::MetaNetworkError;
    use super::status_to_network_err;

    #[test]
    fn test_status_to_network_err() {
        let invalid = status_to_network_err(Status::invalid_argument("bad arg"));
        assert!(matches!(invalid, MetaNetworkError::InvalidArgument(_)));
        assert!(invalid.to_string().contains("bad arg"));

        let unavailable = status_to_network_err(Status::unavailable("server down"));
        assert!(matches!(unavailable, MetaNetworkError::ConnectionError(_)));
        assert!(unavailable.to_string().contains("server down"));
    }
}
