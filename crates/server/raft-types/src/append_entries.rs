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

//! The legacy `AppendEntries` request: openraft's `AppendEntriesRequest` as
//! JSON, over a type config whose log entries hold [`LogEntry`].

use databend_meta_types::raft_types;
use databend_meta_types::raft_types::CommittedLeaderId;
use databend_meta_types::raft_types::LeaderId;
use databend_meta_types::raft_types::Membership;
use databend_meta_types::raft_types::MembershipNode;
use databend_meta_types::raft_types::NodeId;
use databend_meta_types::raft_types::Term;
use openraft::RaftTypeConfig;
use openraft::TokioRuntime;
use openraft::impls::OneshotResponder;

use crate::LogEntry;

/// `raft_types::TypeConfig` with [`LogEntry`] as the application data.
///
/// Only the types that the legacy `AppendEntries` request encodes matter: the
/// vote, the log ids and the entries. openraft keeps the serde of each.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd)]
pub struct JsonTypeConfig {}

impl RaftTypeConfig for JsonTypeConfig {
    type D = LogEntry;
    type R = ();
    type NodeId = NodeId;
    type Node = MembershipNode;
    type Term = Term;
    type LeaderId = LeaderId;
    type Vote = openraft::Vote<LeaderId>;
    type Membership = Membership;
    type MembershipEdit = openraft::ChangeMembers<NodeId, MembershipNode>;
    type Payload = EntryPayload;
    type Entry = Entry;
    type AsyncRuntime = TokioRuntime;
    type Responder<T>
        = OneshotResponder<Self, T>
    where T: openraft::OptionalSend + 'static;
    type Batch<T>
        = openraft::impls::InlineBatch<T>
    where T: openraft::OptionalSend + 'static;
    type ErrorSource = anyerror::AnyError;
}

type EntryPayload = openraft::EntryPayload<LogEntry, Membership>;
type Entry = openraft::Entry<CommittedLeaderId, EntryPayload>;

/// `RaftRequest.data` of the legacy `RaftService.AppendEntries`.
///
/// A newtype, so serde renders it as the bare openraft request.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct AppendEntriesRequest(pub openraft::raft::AppendEntriesRequest<JsonTypeConfig>);

impl From<raft_types::AppendEntriesRequest> for AppendEntriesRequest {
    fn from(v: raft_types::AppendEntriesRequest) -> Self {
        let raft_types::AppendEntriesRequest {
            vote,
            prev_log_id,
            entries,
            leader_commit,
        } = v;

        Self(openraft::raft::AppendEntriesRequest {
            vote,
            prev_log_id,
            entries: entries.into_iter().map(entry_from).collect(),
            leader_commit,
        })
    }
}

impl From<AppendEntriesRequest> for raft_types::AppendEntriesRequest {
    fn from(v: AppendEntriesRequest) -> Self {
        let openraft::raft::AppendEntriesRequest {
            vote,
            prev_log_id,
            entries,
            leader_commit,
        } = v.0;

        Self {
            vote,
            prev_log_id,
            entries: entries.into_iter().map(entry_into).collect(),
            leader_commit,
        }
    }
}

fn entry_from(v: raft_types::Entry) -> Entry {
    use raft_types::EntryPayload as P;

    let raft_types::Entry { log_id, payload } = v;
    let payload = match payload {
        P::Blank => EntryPayload::Blank,
        P::Normal(entry) => EntryPayload::Normal(entry.into()),
        P::Membership(membership) => EntryPayload::Membership(membership),
    };
    Entry { log_id, payload }
}

fn entry_into(v: Entry) -> raft_types::Entry {
    use raft_types::EntryPayload as P;

    let Entry { log_id, payload } = v;
    let payload = match payload {
        EntryPayload::Blank => P::Blank,
        EntryPayload::Normal(entry) => P::Normal(entry.into()),
        EntryPayload::Membership(membership) => P::Membership(membership),
    };
    raft_types::Entry { log_id, payload }
}
