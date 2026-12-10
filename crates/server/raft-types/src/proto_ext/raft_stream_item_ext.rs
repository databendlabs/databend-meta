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

//! Conversions between `RaftStreamItem`, the item that the leader streams
//! back for `RaftService.KvReadV1`, and the in-memory record.

use databend_meta_types::SeqV;

use crate::protobuf as pb;

impl From<(String, Option<SeqV>)> for pb::RaftStreamItem {
    fn from((key, value): (String, Option<SeqV>)) -> Self {
        pb::RaftStreamItem {
            key,
            value: value.map(pb::RaftSnapshotSeqV::from),
        }
    }
}

impl pb::RaftStreamItem {
    pub fn into_option_pair(self) -> (String, Option<SeqV>) {
        let pb::RaftStreamItem { key, value } = self;
        (key, value.map(SeqV::from))
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_proto::protobuf::StreamItem;
    use databend_meta_types::KVMeta;
    use prost::Message;

    use super::*;

    /// Older versions send `StreamItem`, so a `RaftStreamItem` must encode
    /// to its bytes.
    #[test]
    fn test_encodes_as_stream_item() {
        let meta = KVMeta::new(Some(1_723_102_900), Some(1_723_102_800_000));
        let values = [
            None,
            Some(SeqV::new(5, b"v".to_vec())),
            Some(SeqV::new(6, vec![])),
            Some(SeqV::new_with_meta(7, Some(meta), b"v".to_vec())),
        ];

        for value in values {
            let item = ("k".to_string(), value);

            let got = pb::RaftStreamItem::from(item.clone());
            let want = StreamItem::from(item.clone());
            assert_eq!(got.encode_to_vec(), want.encode_to_vec(), "{item:?}");

            assert_eq!(got.into_option_pair(), item);
        }
    }
}
