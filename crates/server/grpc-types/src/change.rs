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

use crate::SeqV;

/// The record of one key before and after an upsert: the `KvApi` reply.
///
/// Copies the serde shape of `databend_meta_types::Change<Vec<u8>>`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Change {
    pub ident: Option<u64>,
    pub prev: Option<SeqV>,
    pub result: Option<SeqV>,
}

impl From<databend_meta_types::Change<Vec<u8>>> for Change {
    fn from(v: databend_meta_types::Change<Vec<u8>>) -> Self {
        let databend_meta_types::Change {
            ident,
            prev,
            result,
        } = v;

        Self {
            ident,
            prev: prev.map(Into::into),
            result: result.map(Into::into),
        }
    }
}

impl From<Change> for databend_meta_types::Change<Vec<u8>> {
    fn from(v: Change) -> Self {
        let Change {
            ident,
            prev,
            result,
        } = v;

        Self {
            ident,
            prev: prev.map(Into::into),
            result: result.map(Into::into),
        }
    }
}
