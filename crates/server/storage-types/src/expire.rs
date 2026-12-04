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

use std::fmt;

/// The key of an expire-index entry. Copies the serde shape of
/// state-machine-api's `ExpireKey`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExpireKey {
    /// When the record expires, in milliseconds since the Unix epoch.
    pub time_ms: u64,

    /// The seq of the record when it was written.
    pub seq: u64,
}

/// The value of an expire-index entry. Copies the serde shape of
/// state-machine-api's `ExpireValue`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExpireValue {
    /// Skipped while 0, and 0 when absent, as old versions wrote it.
    #[serde(skip_serializing_if = "is_zero")]
    #[serde(default)]
    pub seq: u64,

    /// The key of the record.
    pub key: String,
}

/// Shows `<time_ms>=<seq>`, the sled key space names a key with it.
impl fmt::Display for ExpireKey {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}={}", self.time_ms, self.seq)
    }
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

impl From<state_machine_api::ExpireKey> for ExpireKey {
    fn from(v: state_machine_api::ExpireKey) -> Self {
        let state_machine_api::ExpireKey { time_ms, seq } = v;
        Self { time_ms, seq }
    }
}

impl From<ExpireKey> for state_machine_api::ExpireKey {
    fn from(v: ExpireKey) -> Self {
        let ExpireKey { time_ms, seq } = v;
        Self { time_ms, seq }
    }
}

impl From<state_machine_api::ExpireValue> for ExpireValue {
    fn from(v: state_machine_api::ExpireValue) -> Self {
        let state_machine_api::ExpireValue { seq, key } = v;
        Self { seq, key }
    }
}

impl From<ExpireValue> for state_machine_api::ExpireValue {
    fn from(v: ExpireValue) -> Self {
        let ExpireValue { seq, key } = v;
        Self { seq, key }
    }
}
