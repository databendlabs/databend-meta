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

/// The seq an upsert requires of the current record. Copies the serde shape of
/// map-api's `MatchSeq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MatchSeq {
    Any,
    Exact(u64),
    GE(u64),
}

impl From<databend_meta_types::MatchSeq> for MatchSeq {
    fn from(v: databend_meta_types::MatchSeq) -> Self {
        use databend_meta_types::MatchSeq as M;

        match v {
            M::Any => Self::Any,
            M::Exact(seq) => Self::Exact(seq),
            M::GE(seq) => Self::GE(seq),
        }
    }
}

impl From<MatchSeq> for databend_meta_types::MatchSeq {
    fn from(v: MatchSeq) -> Self {
        match v {
            MatchSeq::Any => Self::Any,
            MatchSeq::Exact(seq) => Self::Exact(seq),
            MatchSeq::GE(seq) => Self::GE(seq),
        }
    }
}
