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

//! The types databend-meta writes to disk, and their conversions to and from
//! the in-memory types of `databend-meta-types`.
//!
//! Each type here copies the serde shape of the in-memory type it stands for:
//! field names and order, `#[serde(...)]` attributes and field types. A change
//! to an in-memory type, or to openraft or state-machine-api, therefore no
//! longer changes what is on disk; only an edit to a type in this crate does.
//!
//! The types have no name prefix. Use them through a module alias, such as
//! `use databend_meta_storage_types as st;` and `st::SysData`.

mod kv_meta;
mod log_id;
mod membership;
mod node;
mod sys_data;

pub use kv_meta::KVMeta;
pub use log_id::CommittedLeaderId;
pub use log_id::LogId;
pub use membership::EmptyNode;
pub use membership::Membership;
pub use membership::StoredMembership;
pub use node::Endpoint;
pub use node::Node;
pub use sys_data::SysData;

#[cfg(test)]
mod same_encoding_test;
