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

//! The in-memory `kv_transaction::Reply` as the protobuf replies of
//! `MetaService.KvTransaction` and `MetaService.Transaction`.
//!
//! Both sides are foreign to this crate, so the conversions are functions
//! rather than `From`s.

use databend_meta_proto::protobuf as pb;
use databend_meta_types::kv_transaction;
use databend_meta_types::kv_transaction::op_response;

/// Convert a reply to the one `MetaService.KvTransaction` returns.
pub fn kv_transaction_reply_to_pb(v: kv_transaction::Reply) -> pb::KvTransactionReply {
    let kv_transaction::Reply {
        executed_branch,
        responses,
    } = v;

    pb::KvTransactionReply {
        executed_branch,
        responses: responses.into_iter().map(op_response_to_pb).collect(),
    }
}

/// Convert the reply to a `TxnRequest`, proposed as the branches that
/// `kv_transaction::Transaction::from(TxnRequest)` builds, to the one
/// `MetaService.Transaction` returns. `n_operations` is the length of the
/// request's `operations`, written `n` below.
///
/// The branches of the request are:
/// - branches\[0..n\] from `operations[]`
/// - branches\[n\] from `condition/if_then` (always present)
/// - branches\[n + 1\] from `else_then` (if present)
///
/// `success` and `execution_path` tell which branch ran:
/// - operations\[i\] → `success=true`, `execution_path="operation:i"`
/// - if_then → `success=true`, `execution_path="then"`
/// - else_then → `success=false`, `execution_path="else"`
/// - no match → `success=false`, `execution_path="else"`
pub fn txn_reply_to_pb(v: kv_transaction::Reply, n_operations: usize) -> pb::TxnReply {
    let (success, execution_path) = match v.executed_branch {
        None => {
            // No branch matched. This happens when the condition
            // predicate evaluates to false and there is no else_then
            // fallback. Map to "else" for backward compatibility.
            (false, "else".to_string())
        }
        Some(i) => {
            let i = i as usize;
            if i < n_operations {
                (true, format!("operation:{}", i))
            } else if i == n_operations {
                (true, "then".to_string())
            } else {
                (false, "else".to_string())
            }
        }
    };

    txn_reply_by_path(success, execution_path, v.responses)
}

/// The `MetaService.Transaction` reply whose branch is already named by
/// `success` and `execution_path`, as in the reply of a leader of a version
/// before 260312.0.0 to a forwarded transaction.
pub fn txn_reply_by_path(
    success: bool,
    execution_path: String,
    responses: Vec<kv_transaction::OpResponse>,
) -> pb::TxnReply {
    pb::TxnReply {
        success,
        responses: responses.into_iter().map(op_response_to_pb).collect(),
        execution_path,
    }
}

fn op_response_to_pb(v: kv_transaction::OpResponse) -> pb::TxnOpResponse {
    let kv_transaction::OpResponse { response } = v;
    pb::TxnOpResponse {
        response: response.map(response_to_pb),
    }
}

fn response_to_pb(v: op_response::Response) -> pb::txn_op_response::Response {
    use op_response::Response as R;
    use pb::txn_op_response::Response as P;

    match v {
        R::Get(op_response::Get { key, value }) => P::Get(pb::TxnGetResponse {
            key,
            value: value.map(pb::SeqV::from),
        }),
        R::Put(op_response::Put {
            key,
            prev_value,
            current,
        }) => P::Put(pb::TxnPutResponse {
            key,
            prev_value: prev_value.map(pb::SeqV::from),
            current: current.map(pb::SeqV::from),
        }),
        R::Delete(op_response::Delete {
            key,
            success,
            prev_value,
        }) => P::Delete(pb::TxnDeleteResponse {
            key,
            success,
            prev_value: prev_value.map(pb::SeqV::from),
        }),
        R::DeleteByPrefix(op_response::DeleteByPrefix { prefix, count }) => {
            P::DeleteByPrefix(pb::TxnDeleteByPrefixResponse { prefix, count })
        }
        R::FetchIncreaseU64(op_response::FetchIncreaseU64 {
            key,
            before_seq,
            before,
            after_seq,
            after,
        }) => P::FetchIncreaseU64(pb::FetchIncreaseU64Response {
            key,
            before_seq,
            before,
            after_seq,
            after,
        }),
    }
}

#[cfg(test)]
mod tests;
