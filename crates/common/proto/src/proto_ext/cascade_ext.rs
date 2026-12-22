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

//! Constructors and `Display` of the cascade messages: `KeyLookup`,
//! `MetaSpec`, `EnableCascade` and `PutCascadeKey`.

use std::fmt;
use std::time::Duration;

use databend_meta_base::flexible_timestamp::flexible_timestamp_to_duration;
use display_more::DisplayOptionExt;
use display_more::DisplayUnixTimeStampExt;

use crate::protobuf as pb;

impl pb::KeyLookup {
    pub fn new(key: impl ToString, match_seq: Option<u64>) -> Self {
        Self {
            key: key.to_string(),
            match_seq,
        }
    }

    /// A key without a seq check.
    pub fn just(key: impl ToString) -> Self {
        Self::new(key, None)
    }
}

impl pb::EnableCascade {
    pub fn new(owner_key: impl ToString) -> Self {
        Self {
            owner: Some(pb::KeyLookup::just(owner_key)),
        }
    }
}

impl pb::PutCascadeKey {
    /// Put `key` without expiration and bind it to `owner_key`, without seq checks.
    pub fn new(key: impl ToString, value: Vec<u8>, owner_key: impl ToString) -> Self {
        Self {
            target: Some(pb::KeyLookup::just(key)),
            value,
            meta: None,
            owner: Some(pb::KeyLookup::just(owner_key)),
        }
    }
}

impl fmt::Display for pb::KeyLookup {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.key)?;
        if let Some(match_seq) = self.match_seq {
            write!(f, "(match_seq={})", match_seq)?;
        }
        Ok(())
    }
}

impl fmt::Display for pb::MetaSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut sep = "";
        if let Some(expire_at) = self.expire_at {
            let expire_at = flexible_timestamp_to_duration(expire_at);
            write!(f, "expire_at={}", expire_at.display_unix_timestamp_short())?;
            sep = " ";
        }
        if let Some(ttl_ms) = self.ttl_ms {
            write!(f, "{sep}ttl={:?}", Duration::from_millis(ttl_ms))?;
        }
        Ok(())
    }
}

impl fmt::Display for pb::EnableCascade {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EnableCascade key={}", self.owner.display())
    }
}

impl fmt::Display for pb::PutCascadeKey {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PutCascadeKey key={} owner={}",
            self.target.display(),
            self.owner.display()
        )?;
        if let Some(meta) = &self.meta {
            write!(f, " {}", meta)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cascade_new() {
        assert_eq!(pb::EnableCascade::new("o"), pb::EnableCascade {
            owner: Some(pb::KeyLookup {
                key: "o".to_string(),
                match_seq: None,
            }),
        });

        assert_eq!(
            pb::PutCascadeKey::new("k", b"v".to_vec(), "o"),
            pb::PutCascadeKey {
                target: Some(pb::KeyLookup::just("k")),
                value: b"v".to_vec(),
                meta: None,
                owner: Some(pb::KeyLookup::just("o")),
            }
        );
    }

    #[test]
    fn test_cascade_display() {
        let enable = pb::EnableCascade::new("o");
        assert_eq!(enable.to_string(), "EnableCascade key=o");

        let enable = pb::EnableCascade {
            owner: Some(pb::KeyLookup::new("o", Some(3))),
        };
        assert_eq!(enable.to_string(), "EnableCascade key=o(match_seq=3)");

        let enable = pb::EnableCascade { owner: None };
        assert_eq!(enable.to_string(), "EnableCascade key=None");

        let put = pb::PutCascadeKey::new("k", b"v".to_vec(), "o");
        assert_eq!(put.to_string(), "PutCascadeKey key=k owner=o");

        let put = pb::PutCascadeKey {
            target: Some(pb::KeyLookup::new("k", Some(0))),
            meta: Some(pb::MetaSpec {
                expire_at: Some(1_723_102_819_000),
                ttl_ms: Some(500),
            }),
            owner: Some(pb::KeyLookup::new("o", Some(7))),
            ..pb::PutCascadeKey::default()
        };
        assert_eq!(
            put.to_string(),
            "PutCascadeKey key=k(match_seq=0) owner=o(match_seq=7) expire_at=2024-08-08T07:40:19.000 ttl=500ms"
        );
    }
}
