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

//! The protobuf `TxnRequest` of `MetaService.Transaction`, as the in-memory
//! `TxnRequest` that `Cmd::Transaction` holds.
//!
//! Both sides are foreign to this crate, so the conversion is a function
//! rather than a `From`. It cannot fail: the in-memory types mirror the
//! protobuf ones field by field, and keep an enum value as the `i32` the
//! client sent.

use databend_meta_proto::protobuf as pb;
use databend_meta_types::txn_request as tr;

/// Convert a client's `TxnRequest` to the one the server proposes.
pub fn txn_request_from_pb(v: pb::TxnRequest) -> tr::TxnRequest {
    let pb::TxnRequest {
        operations,
        condition,
        if_then,
        else_then,
    } = v;

    tr::TxnRequest {
        operations: operations.into_iter().map(conditional_operation).collect(),
        condition: condition.into_iter().map(txn_condition).collect(),
        if_then: if_then.into_iter().map(txn_op).collect(),
        else_then: else_then.into_iter().map(txn_op).collect(),
    }
}

fn conditional_operation(v: pb::ConditionalOperation) -> tr::ConditionalOperation {
    let pb::ConditionalOperation {
        predicate,
        operations,
    } = v;

    tr::ConditionalOperation {
        predicate: predicate.map(boolean_expression),
        operations: operations.into_iter().map(txn_op).collect(),
    }
}

fn boolean_expression(v: pb::BooleanExpression) -> tr::BooleanExpression {
    let pb::BooleanExpression {
        operator,
        sub_expressions,
        conditions,
    } = v;

    tr::BooleanExpression {
        operator,
        sub_expressions: sub_expressions
            .into_iter()
            .map(boolean_expression)
            .collect(),
        conditions: conditions.into_iter().map(txn_condition).collect(),
    }
}

fn txn_condition(v: pb::TxnCondition) -> tr::TxnCondition {
    use pb::txn_condition::Target as P;
    use tr::txn_condition::Target as T;

    let pb::TxnCondition {
        key,
        expected,
        target,
    } = v;

    tr::TxnCondition {
        key,
        expected,
        target: target.map(|t| match t {
            P::Value(v) => T::Value(v),
            P::Seq(s) => T::Seq(s),
            P::KeysWithPrefix(n) => T::KeysWithPrefix(n),
        }),
    }
}

fn txn_op(v: pb::TxnOp) -> tr::TxnOp {
    use pb::txn_op::Request as P;
    use tr::txn_op::Request as T;

    let pb::TxnOp { request } = v;

    let request = request.map(|r| match r {
        P::Get(pb::TxnGetRequest { key }) => T::Get(tr::TxnGetRequest { key }),
        P::Put(pb::TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }) => T::Put(tr::TxnPutRequest {
            key,
            value,
            prev_value,
            expire_at,
            ttl_ms,
            match_seq,
        }),
        P::Delete(pb::TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        }) => T::Delete(tr::TxnDeleteRequest {
            key,
            prev_value,
            match_seq,
        }),
        P::DeleteByPrefix(pb::TxnDeleteByPrefixRequest { prefix }) => {
            T::DeleteByPrefix(tr::TxnDeleteByPrefixRequest { prefix })
        }
        P::FetchIncreaseU64(pb::FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }) => T::FetchIncreaseU64(tr::FetchIncreaseU64 {
            key,
            match_seq,
            delta,
            max_value,
        }),
        P::PutSequential(pb::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner,
        }) => T::PutSequential(tr::PutSequential {
            prefix,
            sequence_key,
            value,
            expires_at_ms,
            ttl_ms,
            owner: owner.map(key_lookup),
        }),
        P::PutCascadeKey(pb::PutCascadeKey {
            target,
            value,
            meta,
            owner,
        }) => T::PutCascadeKey(tr::PutCascadeKey {
            target: target.map(key_lookup),
            value,
            meta: meta.map(|pb::MetaSpec { expire_at, ttl_ms }| tr::MetaSpec { expire_at, ttl_ms }),
            owner: owner.map(key_lookup),
        }),
        P::EnableCascade(pb::EnableCascade { owner }) => T::EnableCascade(tr::EnableCascade {
            owner: owner.map(key_lookup),
        }),
    });

    tr::TxnOp { request }
}

fn key_lookup(v: pb::KeyLookup) -> tr::KeyLookup {
    let pb::KeyLookup { key, match_seq } = v;
    tr::KeyLookup { key, match_seq }
}

#[cfg(test)]
mod tests;
