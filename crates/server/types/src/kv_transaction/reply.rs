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

//! The reply of applying a [`Transaction`](super::Transaction).
//!
//! The types mirror the protobuf `KvTransactionReply` field by field, with
//! the in-memory `SeqV` in place of `pb::SeqV`, so they convert without loss
//! to it and to the raft JSON reply of `Forward`.

use std::fmt;

use display_more::DisplayOptionExt;
use display_more::DisplaySliceExt;
use serde::Deserialize;
use serde::Serialize;

use super::op_response;

/// Which branch of a transaction ran, and the response of each of its
/// operations.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    /// The index of the branch that ran, or `None` if no predicate matched.
    pub executed_branch: Option<u32>,
    /// One response for each operation of the branch that ran.
    pub responses: Vec<OpResponse>,
}

/// The response of one operation.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct OpResponse {
    /// The applier always sets it. A reply decoded from a peer, as the
    /// leader's `Forward` reply, keeps a missing one as `None`.
    pub response: Option<op_response::Response>,
}

impl OpResponse {
    pub fn new(r: impl Into<op_response::Response>) -> Self {
        OpResponse {
            response: Some(r.into()),
        }
    }

    pub fn try_as_get(&self) -> Option<&op_response::Get> {
        match &self.response {
            Some(op_response::Response::Get(r)) => Some(r),
            _ => None,
        }
    }

    pub fn try_as_put(&self) -> Option<&op_response::Put> {
        match &self.response {
            Some(op_response::Response::Put(r)) => Some(r),
            _ => None,
        }
    }

    pub fn try_as_delete(&self) -> Option<&op_response::Delete> {
        match &self.response {
            Some(op_response::Response::Delete(r)) => Some(r),
            _ => None,
        }
    }

    pub fn try_as_delete_by_prefix(&self) -> Option<&op_response::DeleteByPrefix> {
        match &self.response {
            Some(op_response::Response::DeleteByPrefix(r)) => Some(r),
            _ => None,
        }
    }

    pub fn try_as_fetch_increase_u64(&self) -> Option<&op_response::FetchIncreaseU64> {
        match &self.response {
            Some(op_response::Response::FetchIncreaseU64(r)) => Some(r),
            _ => None,
        }
    }
}

// The texts are those of the protobuf replies, so the logs read the same.

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "KvTransactionReply(branch={}, {})",
            self.executed_branch.display(),
            self.responses.display_n(32)
        )
    }
}

impl fmt::Display for OpResponse {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TxnOpResponse: {}", self.response.display())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SeqV;

    #[test]
    fn test_try_as() {
        let get = OpResponse::new(op_response::Get {
            key: "k".to_string(),
            value: None,
        });
        assert_eq!(get.try_as_get().map(|r| r.key.as_str()), Some("k"));
        assert!(get.try_as_put().is_none());

        let put = OpResponse::new(op_response::Put {
            key: "k".to_string(),
            prev_value: None,
            current: Some(SeqV::new(1, b"v".to_vec())),
        });
        assert!(put.try_as_put().is_some());
        assert!(put.try_as_delete().is_none());

        let none = OpResponse { response: None };
        assert!(none.try_as_get().is_none());
        assert!(none.try_as_fetch_increase_u64().is_none());
    }

    #[test]
    fn test_display() {
        let reply = Reply {
            executed_branch: None,
            responses: vec![],
        };
        assert_eq!(reply.to_string(), "KvTransactionReply(branch=None, [])");

        let reply = Reply {
            executed_branch: Some(1),
            responses: vec![
                OpResponse::new(op_response::Get {
                    key: "k1".to_string(),
                    value: Some(SeqV::new(3, b"v".to_vec())),
                }),
                OpResponse::new(op_response::Put {
                    key: "k2".to_string(),
                    prev_value: None,
                    current: Some(SeqV::new(4, b"v".to_vec())),
                }),
                OpResponse { response: None },
            ],
        };
        assert_eq!(
            reply.to_string(),
            "KvTransactionReply(branch=1, [\
             TxnOpResponse: Get: Get-resp: key=k1, prev_seq=Some(3),\
             TxnOpResponse: Put: Put-resp: key=k2, prev_seq=None, current_seq=4,\
             TxnOpResponse: None])"
        );
    }
}
