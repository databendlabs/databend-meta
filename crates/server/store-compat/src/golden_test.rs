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

//! Golden tests for the export lines that `RaftStore::export()` writes and
//! metactl imports, and for the legacy sled layout.
//! See `databend_meta_types::testing::golden`.

use std::collections::BTreeSet;
use std::path::PathBuf;

use databend_meta_raft_config::data_version::DataVersion;
use databend_meta_raft_config::header::Header;
use databend_meta_storage_types as st;
use databend_meta_types::raft_types::new_log_id;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use databend_meta_types::testing::golden;
use databend_meta_types::testing::golden::from_hex;
use databend_meta_types::testing::golden::to_hex;
use state_machine_api::ExpireKey;
use state_machine_api::ExpireValue;

use crate::ondisk::TREE_HEADER;
use crate::sled_compat::LogMetaKey;
use crate::sled_compat::LogMetaValue;
use crate::sled_compat::RaftStateKey;
use crate::sled_compat::RaftStateValue;
use crate::sled_compat::StateMachineMetaKey;
use crate::sled_compat::StateMachineMetaValue;
use crate::sled_compat::key_spaces::RaftStoreEntry;
use crate::sled_compat::key_spaces::SMEntry;

/// The tree name of the raft log lines in an export.
const TREE_RAFT_LOG: &str = "raft_log";

/// The tree name of the state machine lines in an export.
const TREE_SM: &str = "state_machine/0";

fn path(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    dir.join("testdata/golden").join(name)
}

fn s(x: &str) -> String {
    x.to_string()
}

fn headers() -> Cases<Header> {
    vec![
        (s("v004"), Header {
            version: DataVersion::V004,
            upgrading: None,
            cleaning: false,
        }),
        (s("upgrading"), Header {
            version: DataVersion::V003,
            upgrading: Some(DataVersion::V004),
            cleaning: true,
        }),
    ]
}

/// Entries of the key spaces that a state machine export and the sled layout share.
fn sm_entries() -> Cases<SMEntry> {
    let log_id = new_log_id(3, 2, 7);
    let membership = corpus::sys_data()
        .pop()
        .unwrap()
        .1
        .last_membership_ref()
        .clone();

    let mut cases = vec![];
    for (n, h) in headers() {
        cases.push((format!("data_header/{n}"), SMEntry::DataHeader {
            key: s("header"),
            value: crate::sled_compat::SledHeader(h),
        }));
    }
    for (n, node) in corpus::nodes() {
        cases.push((format!("nodes/{n}"), SMEntry::Nodes {
            key: 1,
            value: node.into(),
        }));
    }
    cases.extend([
        (s("sm_meta/last_applied"), SMEntry::StateMachineMeta {
            key: StateMachineMetaKey::LastApplied,
            value: StateMachineMetaValue::LogId(log_id.into()),
        }),
        (s("sm_meta/initialized"), SMEntry::StateMachineMeta {
            key: StateMachineMetaKey::Initialized,
            value: StateMachineMetaValue::Bool(true),
        }),
        (s("sm_meta/last_membership"), SMEntry::StateMachineMeta {
            key: StateMachineMetaKey::LastMembership,
            value: StateMachineMetaValue::Membership(membership.into()),
        }),
        (s("sm_meta/features"), SMEntry::StateMachineMeta {
            key: StateMachineMetaKey::Features,
            value: StateMachineMetaValue::Features(BTreeSet::from([
                s("dummy"),
                s("dummy_feature2"),
            ])),
        }),
        (s("expire"), SMEntry::Expire {
            key: ExpireKey::new(1_723_102_900_000, 2).into(),
            value: ExpireValue::new("k", 2).into(),
        }),
        (s("sequences"), SMEntry::Sequences {
            key: s("generic-kv"),
            value: st::SeqNum(9),
        }),
    ]);
    for (n, seq_v) in corpus::seq_vs() {
        cases.push((format!("generic_kv/{n}"), SMEntry::GenericKV {
            key: s("k"),
            value: seq_v.into(),
        }));
    }
    cases
}

fn to_raft_store_entry(e: SMEntry) -> RaftStoreEntry {
    match e {
        SMEntry::DataHeader { key, value } => RaftStoreEntry::DataHeader { key, value },
        SMEntry::Nodes { key, value } => RaftStoreEntry::Nodes { key, value },
        SMEntry::StateMachineMeta { key, value } => RaftStoreEntry::StateMachineMeta { key, value },
        SMEntry::Expire { key, value } => RaftStoreEntry::Expire { key, value },
        SMEntry::GenericKV { key, value } => RaftStoreEntry::GenericKV { key, value },
        SMEntry::Sequences { key, value } => RaftStoreEntry::Sequences { key, value },
    }
}

/// Entries of the V003 key spaces that only the raft log used.
fn v003_log_entries() -> Cases<RaftStoreEntry> {
    let log_id = new_log_id(3, 2, 7);

    let mut cases = vec![];
    for (n, entry) in corpus::entries().into_iter().take(2) {
        cases.push((format!("logs/{n}"), RaftStoreEntry::Logs {
            key: entry.log_id.index,
            value: entry.into(),
        }));
    }
    for (n, vote) in corpus::votes() {
        cases.push((
            format!("raft_state/hard_state/{n}"),
            RaftStoreEntry::RaftStateKV {
                key: RaftStateKey::HardState,
                value: RaftStateValue::HardState(vote.into()),
            },
        ));
    }
    cases.extend([
        (s("raft_state/id"), RaftStoreEntry::RaftStateKV {
            key: RaftStateKey::Id,
            value: RaftStateValue::NodeId(3),
        }),
        (
            s("raft_state/state_machine_id"),
            RaftStoreEntry::RaftStateKV {
                key: RaftStateKey::StateMachineId,
                value: RaftStateValue::StateMachineId((1, 2)),
            },
        ),
        (
            s("raft_state/committed/some"),
            RaftStoreEntry::RaftStateKV {
                key: RaftStateKey::Committed,
                value: RaftStateValue::Committed(Some(log_id.into())),
            },
        ),
        (
            s("raft_state/committed/none"),
            RaftStoreEntry::RaftStateKV {
                key: RaftStateKey::Committed,
                value: RaftStateValue::Committed(None),
            },
        ),
        (s("log_meta/last_purged"), RaftStoreEntry::LogMeta {
            key: LogMetaKey::LastPurged,
            value: LogMetaValue::LogId(log_id.into()),
        }),
    ]);
    cases
}

/// Entries of the V004 raft log, as `RaftStore::export()` writes them.
fn v004_log_entries() -> Cases<RaftStoreEntry> {
    let log_id = new_log_id(3, 2, 7);

    let mut cases: Cases<RaftStoreEntry> = vec![
        (s("node_id/some"), RaftStoreEntry::NodeId(Some(3))),
        (s("node_id/none"), RaftStoreEntry::NodeId(None)),
        (s("vote/none"), RaftStoreEntry::Vote(None)),
        (
            s("committed/some"),
            RaftStoreEntry::Committed(Some(log_id.into())),
        ),
        (s("committed/none"), RaftStoreEntry::Committed(None)),
        (
            s("purged/some"),
            RaftStoreEntry::Purged(Some(log_id.into())),
        ),
        (s("purged/none"), RaftStoreEntry::Purged(None)),
    ];
    for (n, vote) in corpus::votes() {
        cases.push((format!("vote/{n}"), RaftStoreEntry::Vote(Some(vote.into()))));
    }
    for (n, entry) in corpus::entries() {
        cases.push((
            format!("log_entry/{n}"),
            RaftStoreEntry::LogEntry(entry.into()),
        ));
    }
    cases
}

/// Every `RaftStoreEntry` variant, with the tree name its export line carries.
fn export_lines() -> Cases<(String, RaftStoreEntry)> {
    let mut cases = vec![];
    for (n, e) in sm_entries() {
        let tree = match e {
            SMEntry::DataHeader { .. } => TREE_HEADER,
            _ => TREE_SM,
        };
        cases.push((n, (s(tree), to_raft_store_entry(e))));
    }
    for (n, e) in v003_log_entries().into_iter().chain(v004_log_entries()) {
        cases.push((n, (s(TREE_RAFT_LOG), e)));
    }
    cases
}

/// metactl reads every export line as `(String, RaftStoreEntry)`.
#[test]
fn test_golden_export_raft_store_entry() {
    golden::check(
        path("export_raft_store_entry.txt"),
        &export_lines(),
        |line| serde_json::to_string(line).unwrap(),
        |s| serde_json::from_str::<(String, RaftStoreEntry)>(s).map_err(|e| e.to_string()),
    );
}

/// `RaftStore::export()` writes the state machine as `(String, SMEntry)` lines.
#[test]
fn test_golden_export_sm_entry() {
    let cases: Cases<(String, SMEntry)> = sm_entries()
        .into_iter()
        .map(|(n, e)| (n, (s(TREE_SM), e)))
        .collect();

    golden::check(
        path("export_sm_entry.txt"),
        &cases,
        |line| serde_json::to_string(line).unwrap(),
        |s| {
            // The importer reads the same line as a `RaftStoreEntry`.
            serde_json::from_str::<(String, RaftStoreEntry)>(s).map_err(|e| e.to_string())?;
            serde_json::from_str::<(String, SMEntry)>(s).map_err(|e| e.to_string())
        },
    );
}

/// The key and value bytes of a V003 sled record, which an upgrade still reads.
#[test]
fn test_golden_sled_raft_store_entry() {
    let cases: Cases<RaftStoreEntry> = sm_entries()
        .into_iter()
        .map(|(n, e)| (n, to_raft_store_entry(e)))
        .chain(v003_log_entries())
        .collect();

    golden::check(
        path("sled_raft_store_entry.txt"),
        &cases,
        |e| {
            let (k, v) = RaftStoreEntry::serialize(e).unwrap();
            format!("{} {}", to_hex(&k), to_hex(&v))
        },
        |s| {
            let (k, v) = s.split_once(' ').ok_or_else(|| s.to_string())?;
            let res = RaftStoreEntry::deserialize(&from_hex(k)?, &from_hex(v)?);
            res.map_err(|e| e.to_string())
        },
    );
}
