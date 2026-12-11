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

use std::fmt;

use databend_meta_base::Node;
use databend_meta_base::UpsertKV;
use serde::Deserialize;
use serde::Serialize;

use crate::kv_transaction;
use crate::raft_types::NodeId;
use crate::txn_request::TxnRequest;

mod cmd_context;
mod io_timing;

pub use cmd_context::CmdContext;
pub use io_timing::IoTimer;
pub use io_timing::IoTiming;

/// A Cmd describes what a user want to do to raft state machine
/// and is the essential part of a raft log.
///
/// `Serialize` and `Deserialize` exist for openraft's bound on
/// [`LogEntry`](crate::LogEntry); no format uses them.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub enum Cmd {
    /// Add node if absent
    AddNode {
        node_id: NodeId,
        node: Node,
        /// Whether to override existing record.
        overriding: bool,
    },

    /// Remove node
    RemoveNode { node_id: NodeId },

    /// Toggle a state machine feature.
    ///
    /// A feature that is implemented by meta-service must be enabled consistently across all nodes.
    /// e.g, every node enable it or every node disable it.Cause the future affect the behavior of the state machine, if one server enables a feature and another no doesn't, it will result in inconsistent state across the cluster.
    SetFeature { feature: String, enable: bool },

    /// Update or insert a general purpose kv store
    UpsertKV(UpsertKV),

    /// Update one or more kv with a transaction.
    Transaction(TxnRequest),

    /// Update one or more kv with a transaction (new API with Rust-native storage types).
    KvTransaction(kv_transaction::Transaction),
}

impl fmt::Display for Cmd {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Cmd::AddNode {
                node_id,
                node,
                overriding,
            } => {
                if *overriding {
                    write!(f, "add_node(override):{}={}", node_id, node)
                } else {
                    write!(f, "add_node(no-override):{}={}", node_id, node)
                }
            }
            Cmd::RemoveNode { node_id } => {
                write!(f, "remove_node:{}", node_id)
            }
            Cmd::SetFeature { feature, enable } => {
                write!(f, "set_feature:{} to {}", feature, enable)
            }
            Cmd::UpsertKV(upsert_kv) => {
                write!(f, "upsert_kv:{}", upsert_kv)
            }
            Cmd::Transaction(txn) => {
                write!(f, "txn:{}", txn)
            }
            Cmd::KvTransaction(txn) => {
                write!(f, "kv_transaction:{}", txn)
            }
        }
    }
}
