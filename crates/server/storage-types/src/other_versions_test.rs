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

//! The storage types read the records that other versions wrote.
//!
//! The records are those of `databend_meta_types::testing::other_versions`.
//! Each is checked as JSON, the form of snapshots, export lines and the sled
//! layout. A record the WAL also holds is checked as named MessagePack too,
//! re-encoded from the same JSON.

use std::fmt::Debug;

use databend_meta_types::testing::other_versions;
use databend_meta_types::testing::other_versions::Records;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate as st;

/// Decode each record as storage type `S` and check that it holds the value
/// the record names. With `in_wal`, also decode it as named MessagePack.
fn check<T, S>(what: &str, records: Records<T>, in_wal: bool)
where
    T: Debug + PartialEq + From<S>,
    S: DeserializeOwned,
{
    assert!(!records.is_empty(), "{what}: no records");

    for (name, json, want) in records {
        let stored: S =
            serde_json::from_str(json).unwrap_or_else(|e| panic!("{what}/{name}: json: {e}"));
        assert_eq!(T::from(stored), want, "{what}/{name}: json");

        if in_wal {
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            let msgpack = rmp_serde::to_vec_named(&value).unwrap();
            let stored: S = rmp_serde::from_slice(&msgpack)
                .unwrap_or_else(|e| panic!("{what}/{name}: msgpack: {e}"));
            assert_eq!(T::from(stored), want, "{what}/{name}: msgpack");
        }
    }
}

#[test]
fn test_read_records_of_other_versions() {
    check::<_, st::SysData>("sys_data", other_versions::sys_data(), false);
    check::<_, st::Node>("node", other_versions::nodes(), true);
    check::<_, st::LogEntry>("log_entry", other_versions::log_entries(), true);
    check::<_, st::Cmd>("cmd", other_versions::cmds(), true);
    check::<_, st::KVMeta>("kv_meta", other_versions::kv_metas(), false);
}

/// `st::Node` as the version before `raft_tls_advertise_address` wrote it.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
struct NodeBeforeTls {
    name: String,
    endpoint: st::Endpoint,
    grpc_api_advertise_address: Option<String>,
}

/// A WAL record survives the boundary of a new field both ways, because
/// `write_named` writes a map keyed by field name: a decoder skips a key it
/// does not know, and `serde(default)` supplies a key that is absent. A
/// positional encoding would break both ways.
#[test]
fn test_node_messagepack_across_the_tls_address() {
    let old = NodeBeforeTls {
        name: "1".to_string(),
        endpoint: st::Endpoint {
            addr: "localhost".to_string(),
            port: 28103,
        },
        grpc_api_advertise_address: Some("0.0.0.0:9191".to_string()),
    };
    let old_bytes = rmp_serde::to_vec_named(&old).unwrap();

    // A WAL record of the earlier version, read by this one.
    let node: st::Node = rmp_serde::from_slice(&old_bytes).unwrap();
    assert_eq!(node, st::Node {
        name: old.name.clone(),
        endpoint: old.endpoint.clone(),
        grpc_api_advertise_address: old.grpc_api_advertise_address.clone(),
        raft_tls_advertise_address: None,
    });

    // A node without TLS writes the bytes the earlier version wrote.
    assert_eq!(rmp_serde::to_vec_named(&node).unwrap(), old_bytes);

    // A node with TLS writes one key more, which the earlier version skips.
    let with_tls = st::Node {
        raft_tls_advertise_address: Some("tls.example.com:29004".to_string()),
        ..node
    };
    let tls_bytes = rmp_serde::to_vec_named(&with_tls).unwrap();
    let back: NodeBeforeTls = rmp_serde::from_slice(&tls_bytes).unwrap();
    assert_eq!(back, old);
}
