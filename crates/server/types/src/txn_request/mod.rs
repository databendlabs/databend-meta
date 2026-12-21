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

//! The legacy transaction of `Cmd::Transaction`, as the server holds it in
//! memory.
//!
//! The types mirror the protobuf `TxnRequest` family field by field: a client
//! sends one as `MetaService.Transaction`, and older nodes still propose
//! `Cmd::Transaction`. Enum fields stay `i32`, read as the enums they name,
//! [`boolean_expression::CombiningOperator`] and
//! [`txn_condition::ConditionResult`], so that a value a client sends is kept
//! as is, even one this version does not know. The enums copy the values of
//! the protobuf ones.
//!
//! No format encodes these types through serde: the WAL, `Forward`, export
//! lines and `AppendV002` each go through their own copies. Their serde
//! derives exist because `LogEntry` must implement serde.

mod display;

use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use txn_condition::ConditionResult;

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnRequest {
    /// Branches evaluated in order, before `condition`; the first whose
    /// predicate holds runs.
    pub operations: Vec<ConditionalOperation>,

    /// Conditions that must all hold for `if_then` to run.
    pub condition: Vec<TxnCondition>,

    pub if_then: Vec<TxnOp>,

    /// Runs when no branch runs and `condition` does not hold.
    pub else_then: Vec<TxnOp>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct ConditionalOperation {
    /// `None` always holds.
    pub predicate: Option<BooleanExpression>,
    pub operations: Vec<TxnOp>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct BooleanExpression {
    /// A [`boolean_expression::CombiningOperator`].
    pub operator: i32,
    pub sub_expressions: Vec<BooleanExpression>,
    pub conditions: Vec<TxnCondition>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnCondition {
    pub key: String,
    /// A [`txn_condition::ConditionResult`].
    pub expected: i32,
    pub target: Option<txn_condition::Target>,
}

pub mod boolean_expression {
    /// How a `BooleanExpression` combines its sub-expressions and conditions.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
    #[repr(i32)]
    pub enum CombiningOperator {
        #[default]
        And = 0,
        Or = 1,
    }

    impl TryFrom<i32> for CombiningOperator {
        /// The value, which names no operator.
        type Error = i32;

        fn try_from(v: i32) -> Result<Self, Self::Error> {
            match v {
                0 => Ok(Self::And),
                1 => Ok(Self::Or),
                _ => Err(v),
            }
        }
    }
}

pub mod txn_condition {
    use serde::Deserialize;
    use serde::Serialize;

    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
    pub enum Target {
        Value(Vec<u8>),
        Seq(u64),
        KeysWithPrefix(u64),
    }

    /// How a `TxnCondition` compares the key's attribute with its target.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
    #[repr(i32)]
    pub enum ConditionResult {
        #[default]
        Eq = 0,
        Gt = 1,
        Ge = 2,
        Lt = 3,
        Le = 4,
        Ne = 5,
    }

    impl TryFrom<i32> for ConditionResult {
        /// The value, which names no comparison.
        type Error = i32;

        fn try_from(v: i32) -> Result<Self, Self::Error> {
            match v {
                0 => Ok(Self::Eq),
                1 => Ok(Self::Gt),
                2 => Ok(Self::Ge),
                3 => Ok(Self::Lt),
                4 => Ok(Self::Le),
                5 => Ok(Self::Ne),
                _ => Err(v),
            }
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnOp {
    /// `None` reads key `""`, as the protobuf form does. The server refuses a
    /// new request that holds one, see [`TxnRequest::has_unknown_operation`];
    /// an entry already in the raft log still applies this way.
    pub request: Option<txn_op::Request>,
}

pub mod txn_op {
    use serde::Deserialize;
    use serde::Serialize;

    #[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
    pub enum Request {
        Get(super::TxnGetRequest),
        Put(super::TxnPutRequest),
        Delete(super::TxnDeleteRequest),
        DeleteByPrefix(super::TxnDeleteByPrefixRequest),
        FetchIncreaseU64(super::FetchIncreaseU64),
        PutSequential(super::PutSequential),
        PutCascadeKey(super::PutCascadeKey),
        EnableCascade(super::EnableCascade),
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnGetRequest {
    pub key: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnPutRequest {
    pub key: String,
    pub value: Vec<u8>,
    pub prev_value: bool,
    /// Absolute expiration, in seconds or milliseconds since the Unix epoch.
    pub expire_at: Option<u64>,
    pub ttl_ms: Option<u64>,
    pub match_seq: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnDeleteRequest {
    pub key: String,
    pub prev_value: bool,
    pub match_seq: Option<u64>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct TxnDeleteByPrefixRequest {
    pub prefix: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct FetchIncreaseU64 {
    pub key: String,
    pub match_seq: Option<u64>,
    pub delta: i64,
    pub max_value: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct PutSequential {
    pub prefix: String,
    pub sequence_key: String,
    pub value: Vec<u8>,
    pub expires_at_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
    /// The owner to bind the generated key to; see
    /// `kv_transaction::operation::PutSequential::owner`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<KeyLookup>,
}

/// A key, optionally pinned to one version.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct KeyLookup {
    pub key: String,
    /// `None`: no seq check. `Some(0)`: the key must not exist. `Some(n)`: its
    /// current seq must be `n`.
    pub match_seq: Option<u64>,
}

/// The expiration of a record to write, as in [`TxnPutRequest`].
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct MetaSpec {
    pub expire_at: Option<u64>,
    pub ttl_ms: Option<u64>,
}

/// Assign a cascade id to an existing key; see
/// [`kv_transaction::operation::EnableCascade`](crate::kv_transaction::operation::EnableCascade).
///
/// `owner` is `None` only in a request the server refuses.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct EnableCascade {
    pub owner: Option<KeyLookup>,
}

/// Write `target` and bind it to `owner`; see
/// [`kv_transaction::operation::PutCascadeKey`](crate::kv_transaction::operation::PutCascadeKey).
///
/// `target` and `owner` are `None` only in a request the server refuses. A
/// `None` `meta` means no expiration.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, deepsize::DeepSizeOf)]
pub struct PutCascadeKey {
    pub target: Option<KeyLookup>,
    pub value: Vec<u8>,
    pub meta: Option<MetaSpec>,
    pub owner: Option<KeyLookup>,
}

/// The error for an operation with no request, see
/// [`TxnRequest::has_unknown_operation`].
pub const UNKNOWN_OPERATION: &str =
    "TxnOp has no request: the operation is not known to this server";

impl TxnRequest {
    /// A transaction that runs `ops` if all of `conditions` hold.
    pub fn new(conditions: Vec<TxnCondition>, ops: Vec<TxnOp>) -> Self {
        Self {
            operations: vec![],
            condition: conditions,
            if_then: ops,
            else_then: vec![],
        }
    }

    /// Whether an operation of any branch has no request.
    ///
    /// A client that knows an operation this version does not sends it in a
    /// field this version skips, which leaves the operation without one. The
    /// server refuses such a request, rather than run `get("")` in its place.
    pub fn has_unknown_operation(&self) -> bool {
        let branches = self.operations.iter().map(|b| &b.operations);
        let mut ops = branches.chain([&self.if_then, &self.else_then]).flatten();
        ops.any(|op| op.request.is_none())
    }

    /// Whether an operation of any branch is a cascade operation; see
    /// [`TxnOp::is_cascade()`].
    pub fn has_cascade_operation(&self) -> bool {
        let branches = self.operations.iter().map(|b| &b.operations);
        let mut ops = branches.chain([&self.if_then, &self.else_then]).flatten();
        ops.any(TxnOp::is_cascade)
    }
}

impl TxnCondition {
    /// The record of `key` has seq `seq`.
    pub fn eq_seq(key: impl ToString, seq: u64) -> Self {
        Self {
            key: key.to_string(),
            expected: ConditionResult::Eq as i32,
            target: Some(txn_condition::Target::Seq(seq)),
        }
    }

    /// The record of `key` has value `value`.
    pub fn eq_value(key: impl ToString, value: Vec<u8>) -> Self {
        Self {
            key: key.to_string(),
            expected: ConditionResult::Eq as i32,
            target: Some(txn_condition::Target::Value(value)),
        }
    }
}

impl TxnOp {
    /// Whether this operation binds keys to a cascade: `EnableCascade`,
    /// `PutCascadeKey`, or `PutSequential` with an owner.
    pub fn is_cascade(&self) -> bool {
        use txn_op::Request;

        match &self.request {
            Some(Request::EnableCascade(_)) | Some(Request::PutCascadeKey(_)) => true,
            Some(Request::PutSequential(p)) => p.owner.is_some(),
            Some(Request::Get(_))
            | Some(Request::Put(_))
            | Some(Request::Delete(_))
            | Some(Request::DeleteByPrefix(_))
            | Some(Request::FetchIncreaseU64(_))
            | None => false,
        }
    }
    /// Put a record.
    pub fn put(key: impl ToString, value: Vec<u8>) -> Self {
        Self::put_with_ttl(key, value, None)
    }

    /// Put a record that expires `ttl` after the raft log entry is applied.
    pub fn put_with_ttl(key: impl ToString, value: Vec<u8>, ttl: Option<Duration>) -> Self {
        Self {
            request: Some(txn_op::Request::Put(TxnPutRequest {
                key: key.to_string(),
                value,
                prev_value: true,
                expire_at: None,
                ttl_ms: ttl.map(|d| d.as_millis() as u64),
                match_seq: None,
            })),
        }
    }

    /// Set the absolute expiration of a `Put` or `PutSequential`, in
    /// milliseconds since the Unix epoch. Other operations are unchanged.
    pub fn with_expires_at_ms(mut self, expires_at_ms: Option<u64>) -> Self {
        match &mut self.request {
            Some(txn_op::Request::Put(p)) => p.expire_at = expires_at_ms,
            Some(txn_op::Request::PutSequential(p)) => p.expires_at_ms = expires_at_ms,
            _ => {}
        }
        self
    }

    /// Get a record.
    pub fn get(key: impl ToString) -> Self {
        Self {
            request: Some(txn_op::Request::Get(TxnGetRequest {
                key: key.to_string(),
            })),
        }
    }

    /// Delete a record.
    pub fn delete(key: impl ToString) -> Self {
        Self {
            request: Some(txn_op::Request::Delete(TxnDeleteRequest {
                key: key.to_string(),
                prev_value: true,
                match_seq: None,
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_has_unknown_operation() {
        let unknown = || TxnOp { request: None };
        let known = || TxnOp::put("k", b"v".to_vec());

        assert!(!TxnRequest::default().has_unknown_operation());
        assert!(!TxnRequest::new(vec![], vec![known()]).has_unknown_operation());

        let in_if_then = TxnRequest::new(vec![], vec![known(), unknown()]);
        assert!(in_if_then.has_unknown_operation());

        let in_else_then = TxnRequest {
            else_then: vec![unknown()],
            ..TxnRequest::default()
        };
        assert!(in_else_then.has_unknown_operation());

        let in_a_branch = TxnRequest {
            operations: vec![ConditionalOperation {
                predicate: None,
                operations: vec![known(), unknown()],
            }],
            ..TxnRequest::default()
        };
        assert!(in_a_branch.has_unknown_operation());
    }
}
