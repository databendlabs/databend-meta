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

use databend_meta_types::raft_types::NodeId;

use crate::Node;
use crate::TxnRequest;
use crate::UpsertKV;
use crate::kv_transaction;

/// The command of a raft log entry. Copies the serde shape of
/// `databend_meta_types::Cmd`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Cmd {
    AddNode {
        node_id: NodeId,
        node: Node,
        /// Absent in entries written before it existed.
        #[serde(default)]
        overriding: bool,
    },

    RemoveNode {
        node_id: NodeId,
    },

    SetFeature {
        feature: String,
        enable: bool,
    },

    UpsertKV(UpsertKV),

    Transaction(TxnRequest),

    KvTransaction(kv_transaction::Transaction),
}

impl From<databend_meta_types::Cmd> for Cmd {
    fn from(v: databend_meta_types::Cmd) -> Self {
        use databend_meta_types::Cmd as C;

        match v {
            C::AddNode {
                node_id,
                node,
                overriding,
            } => Self::AddNode {
                node_id,
                node: node.into(),
                overriding,
            },
            C::RemoveNode { node_id } => Self::RemoveNode { node_id },
            C::SetFeature { feature, enable } => Self::SetFeature { feature, enable },
            C::UpsertKV(upsert) => Self::UpsertKV(upsert.into()),
            C::Transaction(txn) => Self::Transaction(txn.into()),
            C::KvTransaction(txn) => Self::KvTransaction(txn.into()),
        }
    }
}

impl From<Cmd> for databend_meta_types::Cmd {
    fn from(v: Cmd) -> Self {
        match v {
            Cmd::AddNode {
                node_id,
                node,
                overriding,
            } => Self::AddNode {
                node_id,
                node: node.into(),
                overriding,
            },
            Cmd::RemoveNode { node_id } => Self::RemoveNode { node_id },
            Cmd::SetFeature { feature, enable } => Self::SetFeature { feature, enable },
            Cmd::UpsertKV(upsert) => Self::UpsertKV(upsert.into()),
            Cmd::Transaction(txn) => Self::Transaction(txn.into()),
            Cmd::KvTransaction(txn) => Self::KvTransaction(txn.into()),
        }
    }
}
