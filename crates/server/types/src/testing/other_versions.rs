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

//! JSON records that other versions wrote, with the value this version must
//! read from each.
//!
//! The golden files hold only what this version writes. These records hold
//! the shapes it no longer writes: one without a field added later, or with a
//! field it dropped or does not know yet. The crates that decode a format
//! check each record against their own types, so a copy that becomes stricter
//! than the shapes it must read fails there.
//!
//! Never change a record: each is the text of the version it names.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use state_machine_api::KVMeta;

use crate::Cmd;
use crate::Endpoint;
use crate::LogEntry;
use crate::MatchSeq;
use crate::MetaSpec;
use crate::Node;
use crate::Operation;
use crate::UpsertKV;
use crate::raft_types::Membership;
use crate::raft_types::StoredMembership;
use crate::raft_types::new_log_id;
use crate::sys_data::SysData;

/// Named records, each the JSON text another version wrote and the value it
/// holds.
pub type Records<T> = Vec<(String, &'static str, T)>;

fn named<T>(records: impl IntoIterator<Item = (&'static str, &'static str, T)>) -> Records<T> {
    records
        .into_iter()
        .map(|(name, json, value)| (name.to_string(), json, value))
        .collect()
}

/// The `SysData` that each record holds, built up as the versions added
/// fields.
fn sys_data_value(
    key_counts: &[(&str, u64)],
    sm_features: &[&str],
    data_seq: Option<u64>,
) -> SysData {
    SysData {
        last_applied: Some(new_log_id(4, 5, 6)),
        last_membership: StoredMembership::new(
            Some(new_log_id(1, 2, 3)),
            Membership::new(vec![BTreeSet::from([7, 8])], BTreeSet::from([7u64, 8, 9])).unwrap(),
        ),
        nodes: BTreeMap::from([(2, Node::new("node2", Endpoint::new("127.0.0.1", 16)))]),
        sequence: 5,
        data_seq,
        key_counts: key_counts
            .iter()
            .map(|(k, n)| (k.to_string(), *n))
            .collect(),
        sm_features: sm_features.iter().map(|f| f.to_string()).collect(),
    }
}

/// `SysData`, as rotbl `user_data`, the export header and `Commit.sys_data`
/// hold it.
pub fn sys_data() -> Records<SysData> {
    named([
        (
            "2025_06_16",
            r#"{
              "last_applied": { "leader_id": { "term": 4, "node_id": 5 }, "index": 6 },
              "last_membership": {
                "log_id": { "leader_id": { "term": 1, "node_id": 2 }, "index": 3 },
                "membership": { "configs": [ [ 7, 8 ] ], "nodes": { "7": {}, "8": {}, "9": {} } }
              },
              "nodes": {
                "2": {
                  "name": "node2",
                  "endpoint": { "addr": "127.0.0.1", "port": 16 },
                  "grpc_api_advertise_address": null
                }
              },
              "sequence": 5
            }"#,
            sys_data_value(&[], &[], None),
        ),
        (
            "2025_06_17_key_counts",
            r#"{
              "last_applied": { "leader_id": { "term": 4, "node_id": 5 }, "index": 6 },
              "last_membership": {
                "log_id": { "leader_id": { "term": 1, "node_id": 2 }, "index": 3 },
                "membership": { "configs": [ [ 7, 8 ] ], "nodes": { "7": {}, "8": {}, "9": {} } }
              },
              "nodes": {
                "2": {
                  "name": "node2",
                  "endpoint": { "addr": "127.0.0.1", "port": 16 },
                  "grpc_api_advertise_address": null
                }
              },
              "sequence": 5,
              "key_counts": { "bar": 6, "foo": 5 }
            }"#,
            sys_data_value(&[("bar", 6), ("foo", 5)], &[], None),
        ),
        (
            "2025_06_23_sm_features",
            r#"{
              "last_applied": { "leader_id": { "term": 4, "node_id": 5 }, "index": 6 },
              "last_membership": {
                "log_id": { "leader_id": { "term": 1, "node_id": 2 }, "index": 3 },
                "membership": { "configs": [ [ 7, 8 ] ], "nodes": { "7": {}, "8": {}, "9": {} } }
              },
              "nodes": {
                "2": {
                  "name": "node2",
                  "endpoint": { "addr": "127.0.0.1", "port": 16 },
                  "grpc_api_advertise_address": null
                }
              },
              "sequence": 5,
              "key_counts": { "bar": 6, "foo": 5 },
              "sm_features": [ "f1", "f2" ]
            }"#,
            sys_data_value(&[("bar", 6), ("foo", 5)], &["f1", "f2"], None),
        ),
        (
            "2025_08_31_data_seq",
            r#"{
              "last_applied": { "leader_id": { "term": 4, "node_id": 5 }, "index": 6 },
              "last_membership": {
                "log_id": { "leader_id": { "term": 1, "node_id": 2 }, "index": 3 },
                "membership": { "configs": [ [ 7, 8 ] ], "nodes": { "7": {}, "8": {}, "9": {} } }
              },
              "nodes": {
                "2": {
                  "name": "node2",
                  "endpoint": { "addr": "127.0.0.1", "port": 16 },
                  "grpc_api_advertise_address": null
                }
              },
              "sequence": 5,
              "data_seq": 10,
              "key_counts": { "bar": 6, "foo": 5 },
              "sm_features": [ "f1", "f2" ]
            }"#,
            sys_data_value(&[("bar", 6), ("foo", 5)], &["f1", "f2"], Some(10)),
        ),
    ])
}

/// `Node`, as `SysData`, `Cmd::AddNode`, the sled layout and the `Forward`
/// replies hold it.
pub fn nodes() -> Records<Node> {
    named([
        (
            "before_tls_address",
            r#"{"name":"1","endpoint":{"addr":"localhost","port":28103},"grpc_api_advertise_address":"0.0.0.0:9191"}"#,
            Node::new("1", Endpoint::new("localhost", 28103))
                .with_grpc_advertise_address(Some("0.0.0.0:9191")),
        ),
        (
            "with_grpc_api_addr",
            r#"{"name":"a","endpoint":{"addr":"b","port":3},"grpc_api_addr":"grpc_addr","grpc_api_advertise_address":"grpc_advertise"}"#,
            Node::new("a", Endpoint::new("b", 3))
                .with_grpc_advertise_address(Some("grpc_advertise")),
        ),
        (
            "with_a_later_key",
            r#"{"name":"1","endpoint":{"addr":"localhost","port":28103},"grpc_api_advertise_address":null,"raft_tls_advertise_address":"tls.example.com:29004","some_later_field":7}"#,
            Node::new("1", Endpoint::new("localhost", 28103))
                .with_raft_tls_advertise_address(Some("tls.example.com:29004")),
        ),
    ])
}

/// `LogEntry`, as the WAL, the export lines and `Forward` hold it.
pub fn log_entries() -> Records<LogEntry> {
    named([(
        "with_txid_before_2025_07_19",
        r#"{"txid":null,"time_ms":1667290824603,"cmd":{"UpsertKV":{"key":"__fd_clusters","seq":{"Exact":0},"value":{"Update":[123]},"value_meta":{"expire_at":1667290884}}}}"#,
        LogEntry {
            time_ms: Some(1_667_290_824_603),
            cmd: Cmd::UpsertKV(UpsertKV {
                key: "__fd_clusters".to_string(),
                seq: MatchSeq::Exact(0),
                value: Operation::Update(vec![123]),
                value_meta: Some(MetaSpec::new_expire(1_667_290_884)),
            }),
        },
    )])
}

/// `Cmd`, as a `LogEntry` holds it.
pub fn cmds() -> Records<Cmd> {
    named([(
        "add_node_without_overriding",
        r#"{"AddNode":{"node_id":1,"node":{"name":"n1","endpoint":{"addr":"e1","port":12},"grpc_api_advertise_address":null}}}"#,
        Cmd::AddNode {
            node_id: 1,
            node: Node::new("n1", Endpoint::new("e1", 12)),
            overriding: false,
        },
    )])
}

/// `KVMeta`, as the snapshot values, the export lines and `Forward` replies
/// hold it.
pub fn kv_metas() -> Records<KVMeta> {
    let meta = |expire_at, proposed_at_ms| KVMeta {
        expire_at,
        proposed_at_ms,
        owner_cascade_id: None,
        cascade_id: None,
    };

    named([
        (
            "expire_at_only",
            r#"{"expire_at":1723102819}"#,
            meta(Some(1_723_102_819), None),
        ),
        (
            "expire_at_and_proposed_at_ms",
            r#"{"expire_at":1723102819,"proposed_at_ms":1723102800000}"#,
            meta(Some(1_723_102_819), Some(1_723_102_800_000)),
        ),
        (
            "with_ttl",
            r#"{"expire_at":1723102819,"ttl":{"millis":100}}"#,
            meta(Some(1_723_102_819), None),
        ),
        ("empty", r#"{}"#, meta(None, None)),
    ])
}
