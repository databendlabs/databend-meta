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

/// A time interval. Copies the serde shape of `databend_meta_types::Interval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Interval {
    pub millis: u64,
}

/// The expiration an upsert sets. Copies the serde shape of
/// `databend_meta_types::MetaSpec`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MetaSpec {
    /// Expiration time since the Unix epoch, in seconds if at most
    /// `100_000_000_000`, otherwise in milliseconds.
    pub expire_at: Option<u64>,

    /// Time to live from when the raft log entry is applied. Skipped while
    /// `None`, so requests without it keep the encoding from before it existed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl: Option<Interval>,
}

impl From<databend_meta_types::Interval> for Interval {
    fn from(v: databend_meta_types::Interval) -> Self {
        Self { millis: v.millis() }
    }
}

impl From<Interval> for databend_meta_types::Interval {
    fn from(v: Interval) -> Self {
        let Interval { millis } = v;
        Self::from_millis(millis)
    }
}

impl From<databend_meta_types::MetaSpec> for MetaSpec {
    fn from(v: databend_meta_types::MetaSpec) -> Self {
        Self {
            expire_at: v.expire_at(),
            ttl: v.ttl().map(Interval::from),
        }
    }
}

impl From<MetaSpec> for databend_meta_types::MetaSpec {
    fn from(v: MetaSpec) -> Self {
        let MetaSpec { expire_at, ttl } = v;
        Self::new(expire_at, ttl.map(Into::into))
    }
}
