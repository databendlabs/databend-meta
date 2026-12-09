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

//! The response of each kind of [`Operation`](super::Operation), as the
//! applier builds it.

use std::fmt;

use display_more::DisplayOptionExt;
use serde::Deserialize;
use serde::Serialize;

use crate::SeqV;

/// The response of one operation, by its kind.
///
/// `PutSequential` replies with a [`Put`], for the key it created.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, derive_more::From)]
pub enum Response {
    Get(Get),
    Put(Put),
    Delete(Delete),
    DeleteByPrefix(DeleteByPrefix),
    FetchIncreaseU64(FetchIncreaseU64),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Get {
    pub key: String,
    pub value: Option<SeqV>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Put {
    pub key: String,
    pub prev_value: Option<SeqV>,
    pub current: Option<SeqV>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Delete {
    pub key: String,
    /// Whether the key existed and is deleted.
    pub success: bool,
    pub prev_value: Option<SeqV>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct DeleteByPrefix {
    pub prefix: String,
    /// The number of keys deleted.
    pub count: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct FetchIncreaseU64 {
    pub key: String,
    pub before_seq: u64,
    pub before: u64,
    pub after_seq: u64,
    pub after: u64,
}

impl FetchIncreaseU64 {
    pub fn new(key: impl ToString, before: SeqV<u64>, after: SeqV<u64>) -> Self {
        Self {
            key: key.to_string(),
            before_seq: before.seq,
            before: before.data,
            after_seq: after.seq,
            after: after.data,
        }
    }

    /// The response when the key does not match: the value stays `before`.
    pub fn new_unchanged(key: impl ToString, before: SeqV<u64>) -> Self {
        Self {
            key: key.to_string(),
            before_seq: before.seq,
            before: before.data,
            after_seq: before.seq,
            after: before.data,
        }
    }

    pub fn delta(&self) -> u64 {
        self.after.saturating_sub(self.before)
    }
}

// The texts are those of the protobuf responses, so the logs read the same.

impl fmt::Display for Response {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Get(r) => write!(f, "Get: {}", r),
            Self::Put(r) => write!(f, "Put: {}", r),
            Self::Delete(r) => write!(f, "Delete: {}", r),
            Self::DeleteByPrefix(r) => write!(f, "DeleteByPrefix: {}", r),
            Self::FetchIncreaseU64(r) => write!(f, "FetchIncreaseU64: {}", r),
        }
    }
}

impl fmt::Display for Get {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "Get-resp: key={}, prev_seq={:?}",
            self.key,
            self.value.as_ref().map(|x| x.seq)
        )
    }
}

impl fmt::Display for Put {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "Put-resp: key={}, prev_seq={}, current_seq={}",
            self.key,
            self.prev_value.as_ref().map(|x| x.seq).display(),
            self.current.as_ref().map(|x| x.seq).display()
        )
    }
}

impl fmt::Display for Delete {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "Delete-resp: success: {}, key={}, prev_seq={:?}",
            self.success,
            self.key,
            self.prev_value.as_ref().map(|x| x.seq)
        )
    }
}

impl fmt::Display for DeleteByPrefix {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TxnDeleteByPrefixResponse prefix={},count={}",
            self.prefix, self.count
        )
    }
}

impl fmt::Display for FetchIncreaseU64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "FetchIncreaseU64Response{{ key={} before=(seq={} {}), after=(seq={} {}), delta={} }}",
            self.key,
            self.before_seq,
            self.before,
            self.after_seq,
            self.after,
            self.delta()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fetch_increase_u64() {
        let r = FetchIncreaseU64::new("k1", SeqV::new(1, 3), SeqV::new(2, 4));
        assert_eq!(r, FetchIncreaseU64 {
            key: "k1".to_string(),
            before_seq: 1,
            before: 3,
            after_seq: 2,
            after: 4,
        });
        assert_eq!(r.delta(), 1);
        assert_eq!(
            r.to_string(),
            "FetchIncreaseU64Response{ key=k1 before=(seq=1 3), after=(seq=2 4), delta=1 }"
        );

        let r = FetchIncreaseU64::new_unchanged("k1", SeqV::new(1, 3));
        assert_eq!(r, FetchIncreaseU64 {
            key: "k1".to_string(),
            before_seq: 1,
            before: 3,
            after_seq: 1,
            after: 3,
        });
        assert_eq!(r.delta(), 0);
    }

    #[test]
    fn test_display() {
        let r = Response::from(Delete {
            key: "k".to_string(),
            success: true,
            prev_value: None,
        });
        assert_eq!(
            r.to_string(),
            "Delete: Delete-resp: success: true, key=k, prev_seq=None"
        );

        let r = Response::from(DeleteByPrefix {
            prefix: "pfx/".to_string(),
            count: 3,
        });
        assert_eq!(
            r.to_string(),
            "DeleteByPrefix: TxnDeleteByPrefixResponse prefix=pfx/,count=3"
        );
    }
}
