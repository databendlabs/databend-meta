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

//! Each gRPC JSON type encodes every corpus value as the type it copies does,
//! and decodes that encoding back to the same value.
//!
//! The golden tests of `databend-meta` pin the bytes; this test pins the
//! copies to the types they copy, so a field that a copy misses fails here,
//! next to the copy.

use std::fmt::Debug;

use databend_meta_client::MetaGrpcReadReq;
use databend_meta_client::MetaGrpcReq;
use databend_meta_types::testing::corpus;
use databend_meta_types::testing::corpus::Cases;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate as gt;

/// Check every case of `cases` against gRPC JSON type `G`.
fn check<T, G>(what: &str, cases: Cases<T>)
where
    T: Clone + Debug + PartialEq + Serialize + From<G>,
    G: Serialize + DeserializeOwned + From<T>,
{
    assert!(!cases.is_empty(), "{what}: no cases");

    for (name, v) in cases {
        let want = serde_json::to_string(&v).unwrap();

        let got = serde_json::to_string(&G::from(v.clone())).unwrap();
        assert_eq!(want, got, "{what}/{name}: json encoding");

        let decoded = T::from(serde_json::from_str::<G>(&want).unwrap());
        assert_eq!(v, decoded, "{what}/{name}: json decoding");
    }
}

#[test]
fn test_same_encoding_as_the_in_memory_types() {
    check::<_, gt::KVMeta>(
        "kv_meta",
        corpus::kv_metas()
            .into_iter()
            .filter_map(|(n, m)| Some((n, m?)))
            .collect(),
    );
    check::<_, gt::SeqV>("seq_v", corpus::seq_vs());
    check::<_, gt::Change>("change", corpus::changes());
    check::<_, gt::UpsertKV>("upsert_kv", corpus::upsert_kvs());
}

/// The client's request enums are not the in-memory types of the server, so
/// `check()` does not apply: a request is built both ways from the same
/// payload, and decoded back to it.
#[test]
fn test_requests_same_encoding_as_the_client() {
    for (name, upsert) in corpus::upsert_kvs() {
        let want = serde_json::to_string(&MetaGrpcReq::UpsertKV(upsert.clone())).unwrap();

        let got = gt::KvApiRequest::UpsertKV(upsert.clone().into());
        assert_eq!(
            want,
            serde_json::to_string(&got).unwrap(),
            "kv_api/{name}: json encoding"
        );

        let gt::KvApiRequest::UpsertKV(decoded) = serde_json::from_str(&want).unwrap();
        assert_eq!(
            upsert,
            databend_meta_types::UpsertKV::from(decoded),
            "kv_api/{name}: json decoding"
        );
    }

    let reads = [
        (
            MetaGrpcReadReq::GetKV(databend_meta_client::GetKVReq { key: "k".into() }),
            gt::KvReadV1Request::GetKV(gt::GetKVReq { key: "k".into() }),
        ),
        (
            MetaGrpcReadReq::MGetKV(databend_meta_client::MGetKVReq::new(["k1", "k2"])),
            gt::KvReadV1Request::MGetKV(gt::MGetKVReq {
                keys: vec!["k1".into(), "k2".into()],
            }),
        ),
        (
            MetaGrpcReadReq::ListKV(databend_meta_client::ListKVReq::new("p/")),
            gt::KvReadV1Request::ListKV(gt::ListKVReq {
                prefix: "p/".into(),
            }),
        ),
    ];
    for (client, server) in reads {
        let want = serde_json::to_string(&client).unwrap();
        assert_eq!(want, serde_json::to_string(&server).unwrap());

        let decoded: gt::KvReadV1Request = serde_json::from_str(&want).unwrap();
        assert_eq!(server, decoded);
    }
}
