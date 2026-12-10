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

//! JSON in the `RaftService` messages that carry it: the `data` of a
//! `RaftJsonRequest`, and the `data` or `error` of a `RaftJsonReply`.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::protobuf as pb;

impl pb::RaftJsonRequest {
    /// A request that carries the JSON of `v`.
    pub fn new<T: Serialize>(v: &T) -> Result<Self, serde_json::Error> {
        let data = serde_json::to_string(v)?;
        Ok(pb::RaftJsonRequest { data })
    }

    /// Decode the JSON that the request carries.
    pub fn parse<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.data)
    }
}

impl pb::RaftJsonReply {
    /// A reply that carries the JSON of `data`.
    pub fn new<T: Serialize>(data: &T) -> Self {
        let data = serde_json::to_string(data).expect("fail to serialize");
        pb::RaftJsonReply {
            data,
            error: Default::default(),
        }
    }

    /// A reply that carries the JSON of error `e`.
    pub fn err<E: Serialize>(e: &E) -> Self {
        let error = serde_json::to_string(e).expect("fail to serialize");
        pb::RaftJsonReply {
            data: Default::default(),
            error,
        }
    }

    /// Decode the reply: the error if `error` is not empty, the data
    /// otherwise.
    pub fn parse<T, E>(&self) -> Result<Result<T, E>, serde_json::Error>
    where
        T: DeserializeOwned,
        E: DeserializeOwned,
    {
        if !self.error.is_empty() {
            let e: E = serde_json::from_str(&self.error)?;
            Ok(Err(e))
        } else {
            let d: T = serde_json::from_str(&self.data)?;
            Ok(Ok(d))
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_proto::protobuf::Empty;
    use databend_meta_proto::protobuf::RaftReply;
    use databend_meta_proto::protobuf::RaftRequest;
    use prost::Message;

    use super::*;

    /// Older versions send `Empty`, `RaftRequest` and `RaftReply`, so the raft
    /// copies must encode to their bytes.
    #[test]
    fn test_encodes_as_the_shared_messages() {
        assert_eq!(pb::RaftEmpty {}.encode_to_vec(), Empty {}.encode_to_vec());

        let data = r#"{"k":1}"#.to_string();
        assert_eq!(
            pb::RaftJsonRequest { data: data.clone() }.encode_to_vec(),
            RaftRequest { data: data.clone() }.encode_to_vec()
        );

        for (data, error) in [(data, String::new()), (String::new(), r#""e""#.to_string())] {
            let got = pb::RaftJsonReply {
                data: data.clone(),
                error: error.clone(),
            };
            let want = RaftReply { data, error };
            assert_eq!(got.encode_to_vec(), want.encode_to_vec());
        }
    }

    #[test]
    fn test_request_round_trip() {
        let req = pb::RaftJsonRequest::new(&("k", 3)).unwrap();
        assert_eq!(req.data, r#"["k",3]"#);
        assert_eq!(req.parse::<(String, u64)>().unwrap(), ("k".to_string(), 3));
    }

    #[test]
    fn test_reply_round_trip() {
        let reply = pb::RaftJsonReply::new(&5u64);
        assert_eq!(reply.data, "5");
        assert_eq!(reply.error, "");
        assert_eq!(reply.parse::<u64, String>().unwrap(), Ok(5));

        let reply = pb::RaftJsonReply::err(&"failed");
        assert_eq!(reply.data, "");
        assert_eq!(reply.error, r#""failed""#);
        assert_eq!(
            reply.parse::<u64, String>().unwrap(),
            Err("failed".to_string())
        );
    }
}
