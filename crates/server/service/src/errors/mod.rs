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

//! In-memory errors returned by the meta server. Raft peers exchange the
//! separate wire representation in `databend-meta-raft-types`.

mod meta_api_errors;
mod raft_conversion;
mod transport;

#[cfg(test)]
pub(crate) mod corpus;

pub use databend_meta_base::ConnectionError;
pub use databend_meta_base::InvalidArgument;
pub use databend_meta_base::InvalidReply;
pub use databend_meta_base::MetaNetworkError;
pub use meta_api_errors::MetaAPIError;
pub use meta_api_errors::MetaDataError;
pub use meta_api_errors::MetaDataReadError;
pub(crate) use transport::channel_error_to_network_err;
pub(crate) use transport::status_to_network_err;
