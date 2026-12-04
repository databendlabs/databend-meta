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

use databend_meta_types::raft_types;

use crate::Cmd;
use crate::LogId;
use crate::Membership;

/// The application data of a raft log entry. Copies the serde shape of
/// `databend_meta_types::LogEntry`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogEntry {
    /// When the leader proposed the entry, in milliseconds since the Unix
    /// epoch. Skipped while `None`, as entries without it were written.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_ms: Option<u64>,

    pub cmd: Cmd,
}

/// The payload of a raft log entry, as a WAL record stores it. Copies the
/// serde shape of openraft's `EntryPayload`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EntryPayload {
    Blank,
    Normal(LogEntry),
    Membership(Membership),
}

/// A raft log entry, as export lines and the sled layout store it. Copies the
/// serde shape of openraft's `Entry`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Entry {
    pub log_id: LogId,
    pub payload: EntryPayload,
}

impl From<raft_types::Entry> for Entry {
    fn from(v: raft_types::Entry) -> Self {
        let raft_types::Entry { log_id, payload } = v;
        Self {
            log_id: log_id.into(),
            payload: payload.into(),
        }
    }
}

impl From<Entry> for raft_types::Entry {
    fn from(v: Entry) -> Self {
        let Entry { log_id, payload } = v;
        Self {
            log_id: log_id.into(),
            payload: payload.into(),
        }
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

impl From<raft_types::EntryPayload> for EntryPayload {
    fn from(v: raft_types::EntryPayload) -> Self {
        use raft_types::EntryPayload as P;

        match v {
            P::Blank => Self::Blank,
            P::Normal(entry) => Self::Normal(entry.into()),
            P::Membership(membership) => Self::Membership(membership.into()),
        }
    }
}

impl From<EntryPayload> for raft_types::EntryPayload {
    fn from(v: EntryPayload) -> Self {
        match v {
            EntryPayload::Blank => Self::Blank,
            EntryPayload::Normal(entry) => Self::Normal(entry.into()),
            EntryPayload::Membership(membership) => Self::Membership(membership.into()),
        }
    }
}
