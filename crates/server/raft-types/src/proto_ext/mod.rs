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

//! Extensions of the raft protobuf types: conversions to and from the
//! in-memory types of `databend-meta-types`, and helpers.

mod log_entry_ext;
mod log_id_ext;
mod membership_ext;
mod node_ext;
mod raft_json_ext;
mod raft_log_kv_transaction_ext;
mod raft_log_txn_ext;
mod raft_log_txn_request_ext;
mod raft_snapshot_kv_ext;
mod raft_stream_item_ext;
mod snapshot_chunk_request_ext;
mod snapshot_v004_ext;
mod transfer_leader_request_ext;
mod vote_ext;
mod vote_request_ext;
mod vote_response_ext;
