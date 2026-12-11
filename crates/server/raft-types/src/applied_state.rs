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

use crate::Change;
use crate::KvTransactionReply;
use crate::Node;
use crate::TxnReply;

/// The result of applying a raft log entry, as the leader's `Forward` reply
/// carries it. Copies the serde shape of `databend_meta_types::AppliedState`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AppliedState {
    Node {
        prev: Option<Node>,
        result: Option<Node>,
    },

    KV(Change),

    KvTransactionReply(KvTransactionReply),

    /// The reply to `Cmd::Transaction` from a leader of a version before
    /// 260312.0.0. This version decodes it and never sends it.
    TxnReply(TxnReply),

    None,
}

impl From<databend_meta_types::AppliedState> for AppliedState {
    fn from(v: databend_meta_types::AppliedState) -> Self {
        use databend_meta_types::AppliedState as A;

        match v {
            A::Node { prev, result } => Self::Node {
                prev: prev.map(Into::into),
                result: result.map(Into::into),
            },
            A::KV(change) => Self::KV(change.into()),
            A::KvTransactionReply(reply) => Self::KvTransactionReply(reply.into()),
            A::None => Self::None,
        }
    }
}

/// The in-memory state, or the error that holds an [`AppliedState::TxnReply`],
/// which has no in-memory form: the reply it converts to depends on the request
/// it answers.
impl TryFrom<AppliedState> for databend_meta_types::AppliedState {
    type Error = TxnReply;

    fn try_from(v: AppliedState) -> Result<Self, TxnReply> {
        let state = match v {
            AppliedState::Node { prev, result } => Self::Node {
                prev: prev.map(Into::into),
                result: result.map(Into::into),
            },
            AppliedState::KV(change) => Self::KV(change.into()),
            AppliedState::KvTransactionReply(reply) => Self::KvTransactionReply(reply.into()),
            AppliedState::TxnReply(reply) => return Err(reply),
            AppliedState::None => Self::None,
        };
        Ok(state)
    }
}
