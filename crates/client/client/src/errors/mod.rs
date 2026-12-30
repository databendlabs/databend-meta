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

//! Errors returned by the meta client.

mod creation_error;
mod meta_api_errors;
mod meta_client_errors;
mod meta_errors;
mod meta_handshake_errors;
mod meta_network_errors;

pub use creation_error::CreationError;
pub use meta_api_errors::MetaAPIError;
pub use meta_api_errors::MetaDataError;
pub use meta_api_errors::MetaDataReadError;
pub use meta_client_errors::FailedPrecondition;
pub use meta_client_errors::MetaClientError;
pub use meta_errors::MetaError;
pub use meta_handshake_errors::MetaHandshakeError;
pub use meta_network_errors::ConnectionError;
pub use meta_network_errors::InvalidArgument;
pub use meta_network_errors::MetaNetworkError;
pub use meta_network_errors::MetaNetworkResult;

pub use crate::types::InvalidReply;
