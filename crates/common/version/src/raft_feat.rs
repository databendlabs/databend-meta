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

use crate::feature_span::FeatureSet;

/// A named capability in the raft inter-node protocol.
///
/// Each variant represents a feature whose lifetime is tracked in [`crate::RaftSpec`]
/// for version compatibility calculation between raft peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RaftFeature {
    /// Legacy binary-encoded append entries RPC.
    AppendEntries,

    /// Legacy binary-encoded vote RPC.
    Vote,

    /// Typed protobuf vote RPC.
    VoteV001,

    /// Typed streaming append RPC with `LogEntry` entries.
    ///
    /// Carries the full `Cmd` schema (including the legacy `UpsertKV` and
    /// `Transaction` variants) from the start. Replaces the never-shipped
    /// `AppendV001`, which exposed a streaming endpoint without the legacy
    /// variants and could not be safely used by any client (older servers
    /// silently dropped unknown oneof tags rather than rejecting them).
    AppendV002,

    /// `LogEntry.transaction` and `LogEntry.kv_transaction` in `AppendV002`
    /// hold raft-only `RaftLogTxnRequest` and `RaftLogKvTransactionRequest`, instead
    /// of the client-facing `TxnRequest` and `KvTransactionRequest`.
    ///
    /// The encoding is the same, so peers without this feature interoperate.
    /// It separates the replicated transaction types from the client API, so
    /// that a change to the client transaction messages changes nothing a
    /// leader replicates until the raft log types take it on.
    LogTxn,

    /// `RaftLogTxnOp` carries `PutCascadeKey` and `EnableCascade`.
    ///
    /// A peer without this feature drops either op while decoding an
    /// `AppendV002` entry, so every node must have it before any log entry
    /// holds them, which the service allows only after `cascade_key` is
    /// enabled.
    LogTxnCascade,

    /// Binary chunk snapshot transfer.
    SnapshotV003,

    /// KV entry streaming snapshot transfer.
    SnapshotV004,

    /// `InstallEntryV004.key_values` holds raft-only `RaftSnapshotKV` entries,
    /// instead of the client-facing `StreamItem`.
    ///
    /// The encoding is the same as `StreamItem`, so peers without this feature
    /// interoperate. It separates the snapshot KV types from the client API, so
    /// that a field later added to `RaftSnapshotKVMeta` is a raft protocol change of
    /// its own, and a field added to the client `KVMeta` changes no snapshot.
    SnapshotKv,

    /// `RaftSnapshotKVMeta` carries `cascade_id` and `owner_cascade_id`.
    ///
    /// A peer without this feature drops both fields while installing a
    /// snapshot, so every node must have it before any record sets them,
    /// which the state machine allows only after `cascade_key` is enabled.
    SnapshotKvCascade,

    /// Leadership transfer RPC.
    TransferLeader,

    /// Leadership transfer RPC that returns non-fatal rejection details.
    TransferLeaderV001,
}

impl RaftFeature {
    /// Returns all feature variants.
    pub const fn all() -> &'static [RaftFeature] {
        &[
            RaftFeature::AppendEntries,
            RaftFeature::Vote,
            RaftFeature::VoteV001,
            RaftFeature::AppendV002,
            RaftFeature::LogTxn,
            RaftFeature::LogTxnCascade,
            RaftFeature::SnapshotV003,
            RaftFeature::SnapshotV004,
            RaftFeature::SnapshotKv,
            RaftFeature::SnapshotKvCascade,
            RaftFeature::TransferLeader,
            RaftFeature::TransferLeaderV001,
        ]
    }

    /// Returns the string identifier for this feature.
    pub const fn as_str(&self) -> &'static str {
        match self {
            RaftFeature::AppendEntries => "raft/append_entries",
            RaftFeature::Vote => "raft/vote",
            RaftFeature::VoteV001 => "raft/vote_v001",
            RaftFeature::AppendV002 => "raft/append_v002",
            RaftFeature::LogTxn => "raft/append_v002/log_txn",
            RaftFeature::LogTxnCascade => "raft/append_v002/log_txn/cascade",
            RaftFeature::SnapshotV003 => "raft/snapshot_v003",
            RaftFeature::SnapshotV004 => "raft/snapshot_v004",
            RaftFeature::SnapshotKv => "raft/snapshot_v004/snapshot_kv",
            RaftFeature::SnapshotKvCascade => "raft/snapshot_v004/cascade",
            RaftFeature::TransferLeader => "raft/transfer_leader",
            RaftFeature::TransferLeaderV001 => "raft/transfer_leader_v001",
        }
    }
}

impl FeatureSet for RaftFeature {
    fn all() -> &'static [Self] {
        RaftFeature::all()
    }
}

impl fmt::Display for RaftFeature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
