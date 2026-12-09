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

use crate::Cmd;

/// The application data of a raft log entry, as `Forward` and the legacy
/// `AppendEntries` carry it. Copies the serde shape of
/// `databend_meta_types::LogEntry`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogEntry {
    /// When the leader proposed the entry, in milliseconds since the Unix
    /// epoch. Skipped while `None`, as older nodes sent entries without it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_ms: Option<u64>,

    pub cmd: Cmd,
}

/// openraft requires the application data of [`crate::JsonTypeConfig`] to
/// implement `Display`.
impl fmt::Display for LogEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl From<databend_meta_types::LogEntry> for LogEntry {
    fn from(v: databend_meta_types::LogEntry) -> Self {
        let databend_meta_types::LogEntry { time_ms, cmd } = v;
        Self {
            time_ms,
            cmd: cmd.into(),
        }
    }
}

impl From<LogEntry> for databend_meta_types::LogEntry {
    fn from(v: LogEntry) -> Self {
        let LogEntry { time_ms, cmd } = v;
        Self {
            time_ms,
            cmd: cmd.into(),
        }
    }
}
