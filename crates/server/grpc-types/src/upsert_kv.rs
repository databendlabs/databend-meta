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

use crate::MatchSeq;
use crate::MetaSpec;

/// What an upsert does to the value. Copies the serde shape of
/// `databend_meta_types::Operation<Vec<u8>>`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Operation {
    Update(Vec<u8>),
    Delete,
    /// Deprecated in memory, but older clients may still send it.
    AsIs,
}

/// A write of one key. Copies the serde shape of
/// `databend_meta_types::UpsertKV`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UpsertKV {
    pub key: String,
    pub seq: MatchSeq,
    pub value: Operation,
    pub value_meta: Option<MetaSpec>,
}

impl From<databend_meta_types::Operation<Vec<u8>>> for Operation {
    #[allow(deprecated)]
    fn from(v: databend_meta_types::Operation<Vec<u8>>) -> Self {
        use databend_meta_types::Operation as O;

        match v {
            O::Update(value) => Self::Update(value),
            O::Delete => Self::Delete,
            O::AsIs => Self::AsIs,
        }
    }
}

impl From<Operation> for databend_meta_types::Operation<Vec<u8>> {
    #[allow(deprecated)]
    fn from(v: Operation) -> Self {
        match v {
            Operation::Update(value) => Self::Update(value),
            Operation::Delete => Self::Delete,
            Operation::AsIs => Self::AsIs,
        }
    }
}

impl From<databend_meta_types::UpsertKV> for UpsertKV {
    fn from(v: databend_meta_types::UpsertKV) -> Self {
        let databend_meta_types::UpsertKV {
            key,
            seq,
            value,
            value_meta,
        } = v;

        Self {
            key,
            seq: seq.into(),
            value: value.into(),
            value_meta: value_meta.map(Into::into),
        }
    }
}

impl From<UpsertKV> for databend_meta_types::UpsertKV {
    fn from(v: UpsertKV) -> Self {
        let UpsertKV {
            key,
            seq,
            value,
            value_meta,
        } = v;

        Self {
            key,
            seq: seq.into(),
            value: value.into(),
            value_meta: value_meta.map(Into::into),
        }
    }
}
