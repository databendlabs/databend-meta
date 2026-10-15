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

//! Conversions between the snapshot KV protobuf types of `InstallSnapshotV004`
//! and the native [`SeqV`].

use databend_meta_types::KVMeta;
use databend_meta_types::SeqV;

use crate::protobuf as pb;

impl pb::RaftSnapshotKv {
    pub fn new(key: String, value: Option<pb::RaftSnapshotSeqV>) -> Self {
        pb::RaftSnapshotKv { key, value }
    }
}

impl From<KVMeta> for pb::RaftSnapshotKvMeta {
    fn from(m: KVMeta) -> Self {
        // `RaftSnapshotKvMeta` has no field for the cascade ids yet.
        let KVMeta {
            expire_at,
            proposed_at_ms,
            cascade_id: _,
            owner_cascade_id: _,
        } = m;

        Self {
            expire_at,
            proposed_at_ms,
        }
    }
}

impl From<pb::RaftSnapshotKvMeta> for KVMeta {
    fn from(m: pb::RaftSnapshotKvMeta) -> Self {
        let pb::RaftSnapshotKvMeta {
            expire_at,
            proposed_at_ms,
        } = m;

        Self {
            expire_at,
            proposed_at_ms,
            cascade_id: None,
            owner_cascade_id: None,
        }
    }
}

impl From<SeqV> for pb::RaftSnapshotSeqV {
    fn from(sv: SeqV) -> Self {
        let SeqV { seq, meta, data } = sv;

        Self {
            seq,
            data,
            meta: meta.map(pb::RaftSnapshotKvMeta::from),
        }
    }
}

impl From<pb::RaftSnapshotSeqV> for SeqV {
    fn from(sv: pb::RaftSnapshotSeqV) -> Self {
        let pb::RaftSnapshotSeqV { seq, data, meta } = sv;

        Self {
            seq,
            meta: meta.map(KVMeta::from),
            data,
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_proto::protobuf::StreamItem;
    use prost::Message;

    use super::*;

    fn seq_v() -> SeqV {
        SeqV::new(5, b"foo".to_vec()).with_meta(Some(KVMeta::new(
            Some(1_723_102_819_000),
            Some(1_723_102_800_000),
        )))
    }

    #[test]
    fn test_seq_v_round_trip() {
        let pb_seq_v = pb::RaftSnapshotSeqV::from(seq_v());
        assert_eq!(SeqV::from(pb_seq_v), seq_v());

        let no_meta = SeqV::new(3, b"bar".to_vec());
        let pb_seq_v = pb::RaftSnapshotSeqV::from(no_meta.clone());
        assert_eq!(pb_seq_v.meta, None);
        assert_eq!(SeqV::from(pb_seq_v), no_meta);
    }

    /// Nodes of older versions send and receive `StreamItem` in `InstallEntryV004`,
    /// so `RaftSnapshotKv` must encode to the same bytes.
    #[test]
    fn test_wire_compatible_with_stream_item() {
        let cases = [
            (s("a"), Some(seq_v())),
            (s("b"), Some(SeqV::new(3, b"bar".to_vec()))),
            (s("c"), None),
        ];

        for (key, value) in cases {
            let item = StreamItem::from((key.clone(), value.clone()));
            let snapshot_kv = pb::RaftSnapshotKv::new(key, value.map(pb::RaftSnapshotSeqV::from));

            let item_bytes = item.encode_to_vec();
            assert_eq!(snapshot_kv.encode_to_vec(), item_bytes);
            assert_eq!(
                pb::RaftSnapshotKv::decode(item_bytes.as_slice()).unwrap(),
                snapshot_kv
            );
            assert_eq!(
                StreamItem::decode(snapshot_kv.encode_to_vec().as_slice()).unwrap(),
                item
            );
        }
    }

    fn s(x: &str) -> String {
        x.to_string()
    }
}
