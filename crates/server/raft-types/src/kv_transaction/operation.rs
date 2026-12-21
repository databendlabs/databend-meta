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

//! The operations of a `kv_transaction::Operation`. Each type copies the serde
//! shape of the type of the same name in `databend_meta_types::kv_transaction::operation`.

use databend_meta_types::kv_transaction::operation as op;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Payload {
    pub value: Vec<u8>,
    pub expire_at_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeyLookup {
    pub key: String,
    pub match_seq: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Get {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Put {
    pub target: KeyLookup,
    pub payload: Payload,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Delete {
    pub target: KeyLookup,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeleteByPrefix {
    pub prefix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FetchIncreaseU64 {
    pub target: KeyLookup,
    pub delta: i64,
    pub floor: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PutSequential {
    pub prefix: String,
    pub sequence_key: String,
    pub payload: Payload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<KeyLookup>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EnableCascade {
    pub owner: KeyLookup,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PutCascadeKey {
    pub target: KeyLookup,
    pub owner: KeyLookup,
    pub payload: Payload,
}

impl From<op::Payload> for Payload {
    fn from(v: op::Payload) -> Self {
        let op::Payload {
            value,
            expire_at_ms,
            ttl_ms,
        } = v;

        Self {
            value,
            expire_at_ms,
            ttl_ms,
        }
    }
}

impl From<Payload> for op::Payload {
    fn from(v: Payload) -> Self {
        let Payload {
            value,
            expire_at_ms,
            ttl_ms,
        } = v;

        Self {
            value,
            expire_at_ms,
            ttl_ms,
        }
    }
}

impl From<op::KeyLookup> for KeyLookup {
    fn from(v: op::KeyLookup) -> Self {
        let op::KeyLookup { key, match_seq } = v;
        Self { key, match_seq }
    }
}

impl From<KeyLookup> for op::KeyLookup {
    fn from(v: KeyLookup) -> Self {
        let KeyLookup { key, match_seq } = v;
        Self { key, match_seq }
    }
}

impl From<op::Get> for Get {
    fn from(v: op::Get) -> Self {
        let op::Get { key } = v;
        Self { key }
    }
}

impl From<Get> for op::Get {
    fn from(v: Get) -> Self {
        let Get { key } = v;
        Self { key }
    }
}

impl From<op::Put> for Put {
    fn from(v: op::Put) -> Self {
        let op::Put { target, payload } = v;
        Self {
            target: target.into(),
            payload: payload.into(),
        }
    }
}

impl From<Put> for op::Put {
    fn from(v: Put) -> Self {
        let Put { target, payload } = v;
        Self {
            target: target.into(),
            payload: payload.into(),
        }
    }
}

impl From<op::Delete> for Delete {
    fn from(v: op::Delete) -> Self {
        let op::Delete { target } = v;
        Self {
            target: target.into(),
        }
    }
}

impl From<Delete> for op::Delete {
    fn from(v: Delete) -> Self {
        let Delete { target } = v;
        Self {
            target: target.into(),
        }
    }
}

impl From<op::DeleteByPrefix> for DeleteByPrefix {
    fn from(v: op::DeleteByPrefix) -> Self {
        let op::DeleteByPrefix { prefix } = v;
        Self { prefix }
    }
}

impl From<DeleteByPrefix> for op::DeleteByPrefix {
    fn from(v: DeleteByPrefix) -> Self {
        let DeleteByPrefix { prefix } = v;
        Self { prefix }
    }
}

impl From<op::FetchIncreaseU64> for FetchIncreaseU64 {
    fn from(v: op::FetchIncreaseU64) -> Self {
        let op::FetchIncreaseU64 {
            target,
            delta,
            floor,
        } = v;

        Self {
            target: target.into(),
            delta,
            floor,
        }
    }
}

impl From<FetchIncreaseU64> for op::FetchIncreaseU64 {
    fn from(v: FetchIncreaseU64) -> Self {
        let FetchIncreaseU64 {
            target,
            delta,
            floor,
        } = v;

        Self {
            target: target.into(),
            delta,
            floor,
        }
    }
}

impl From<op::PutSequential> for PutSequential {
    fn from(v: op::PutSequential) -> Self {
        let op::PutSequential {
            prefix,
            sequence_key,
            payload,
            owner,
        } = v;

        Self {
            prefix,
            sequence_key,
            payload: payload.into(),
            owner: owner.map(Into::into),
        }
    }
}

impl From<PutSequential> for op::PutSequential {
    fn from(v: PutSequential) -> Self {
        let PutSequential {
            prefix,
            sequence_key,
            payload,
            owner,
        } = v;

        Self {
            prefix,
            sequence_key,
            payload: payload.into(),
            owner: owner.map(Into::into),
        }
    }
}

impl From<op::EnableCascade> for EnableCascade {
    fn from(v: op::EnableCascade) -> Self {
        let op::EnableCascade { owner } = v;
        Self {
            owner: owner.into(),
        }
    }
}

impl From<EnableCascade> for op::EnableCascade {
    fn from(v: EnableCascade) -> Self {
        let EnableCascade { owner } = v;
        Self {
            owner: owner.into(),
        }
    }
}

impl From<op::PutCascadeKey> for PutCascadeKey {
    fn from(v: op::PutCascadeKey) -> Self {
        let op::PutCascadeKey {
            target,
            owner,
            payload,
        } = v;

        Self {
            target: target.into(),
            owner: owner.into(),
            payload: payload.into(),
        }
    }
}

impl From<PutCascadeKey> for op::PutCascadeKey {
    fn from(v: PutCascadeKey) -> Self {
        let PutCascadeKey {
            target,
            owner,
            payload,
        } = v;

        Self {
            target: target.into(),
            owner: owner.into(),
            payload: payload.into(),
        }
    }
}
