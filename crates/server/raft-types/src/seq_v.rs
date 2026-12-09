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

use crate::KVMeta;

/// A record with its seq, as a `Forward` reply and an applied state carry it.
/// Copies the serde shape of `databend_meta_types::SeqV`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SeqV {
    pub seq: u64,
    pub meta: Option<KVMeta>,
    pub data: Vec<u8>,
}

impl From<databend_meta_types::SeqV> for SeqV {
    fn from(v: databend_meta_types::SeqV) -> Self {
        let databend_meta_types::SeqV { seq, meta, data } = v;
        Self {
            seq,
            meta: meta.map(Into::into),
            data,
        }
    }
}

impl From<SeqV> for databend_meta_types::SeqV {
    fn from(v: SeqV) -> Self {
        let SeqV { seq, meta, data } = v;
        Self {
            seq,
            meta: meta.map(Into::into),
            data,
        }
    }
}
