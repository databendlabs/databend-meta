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

#![feature(try_blocks)]
#![feature(coroutines)]
#![allow(
    clippy::collapsible_if,
    clippy::let_and_return,
    clippy::manual_is_multiple_of,
    clippy::redundant_closure,
    clippy::unnecessary_unwrap,
    clippy::uninlined_format_args,
    clippy::useless_vec
)]

// Re-exported for downstream crates, which reach the store through `databend_meta::`.
// `raft_log` is not available as an alias: it names the external WAL crate.
pub extern crate databend_meta_grpc_types as grpc_types;
pub extern crate databend_meta_leveled_store as leveled_store;
pub extern crate databend_meta_metrics as metrics;
pub extern crate databend_meta_raft_config as raft_config;
pub extern crate databend_meta_raft_log as log_store;
pub extern crate databend_meta_runtime_api as runtime_api;
pub extern crate databend_meta_sled_store as sled_store;
pub extern crate databend_meta_snapshot_db as snapshot_db;
pub extern crate databend_meta_snapshot_store as snapshot_store;
pub extern crate databend_meta_state_machine as state_machine;
pub extern crate databend_meta_storage_types as storage_types;
pub extern crate databend_meta_store_compat as store_compat;
pub extern crate databend_meta_types as types;
pub extern crate databend_meta_version as version;
pub extern crate openraft;

/// The protobuf messages of `MetaService`.
pub use databend_meta_proto::protobuf;
/// A redacted configuration value, including the password in the Meta RPC client config.
pub use raft_config::Secret;

pub mod admin_auth;
pub(crate) mod analysis;
pub mod api;
pub mod configs;
pub(crate) mod credential;
pub mod errors;
pub mod grpc_helper;
pub mod message;
pub mod meta_node;
pub mod meta_service;
pub(crate) mod network;
pub mod raft_client;
pub mod raft_secret;
pub mod raft_transport;
pub mod raft_version;
pub(crate) mod report_limiter;
pub(crate) mod request_handling;
pub mod store;

pub mod util;

#[cfg(test)]
mod golden_test;
