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

//! The transaction of `Cmd::KvTransaction`. Each type copies the serde shape
//! of the type of the same name in `databend_meta_types::kv_transaction`.

pub mod operation;

use databend_meta_types::kv_transaction as kt;

use crate::convert_all;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Transaction {
    pub branches: Vec<Branch>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Branch {
    pub predicate: Predicate,
    pub operations: Vec<Operation>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Predicate {
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Leaf(Condition),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Condition {
    pub key: String,
    pub target: Operand,
    pub op: CompareOperator,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Operand {
    Seq(u64),
    Value(Vec<u8>),
    KeysWithPrefix(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CompareOperator {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Operation {
    Get(operation::Get),
    Put(operation::Put),
    Delete(operation::Delete),
    DeleteByPrefix(operation::DeleteByPrefix),
    FetchIncreaseU64(operation::FetchIncreaseU64),
    PutSequential(operation::PutSequential),
    PutCascadeKey(operation::PutCascadeKey),
    EnableCascade(operation::EnableCascade),
}

impl From<kt::Transaction> for Transaction {
    fn from(v: kt::Transaction) -> Self {
        let kt::Transaction { branches } = v;
        Self {
            branches: convert_all(branches),
        }
    }
}

impl From<Transaction> for kt::Transaction {
    fn from(v: Transaction) -> Self {
        let Transaction { branches } = v;
        Self {
            branches: convert_all(branches),
        }
    }
}

impl From<kt::Branch> for Branch {
    fn from(v: kt::Branch) -> Self {
        let kt::Branch {
            predicate,
            operations,
        } = v;

        Self {
            predicate: predicate.into(),
            operations: convert_all(operations),
        }
    }
}

impl From<Branch> for kt::Branch {
    fn from(v: Branch) -> Self {
        let Branch {
            predicate,
            operations,
        } = v;

        Self {
            predicate: predicate.into(),
            operations: convert_all(operations),
        }
    }
}

impl From<kt::Predicate> for Predicate {
    fn from(v: kt::Predicate) -> Self {
        match v {
            kt::Predicate::And(ps) => Self::And(convert_all(ps)),
            kt::Predicate::Or(ps) => Self::Or(convert_all(ps)),
            kt::Predicate::Leaf(c) => Self::Leaf(c.into()),
        }
    }
}

impl From<Predicate> for kt::Predicate {
    fn from(v: Predicate) -> Self {
        match v {
            Predicate::And(ps) => Self::And(convert_all(ps)),
            Predicate::Or(ps) => Self::Or(convert_all(ps)),
            Predicate::Leaf(c) => Self::Leaf(c.into()),
        }
    }
}

impl From<kt::Condition> for Condition {
    fn from(v: kt::Condition) -> Self {
        let kt::Condition { key, target, op } = v;
        Self {
            key,
            target: target.into(),
            op: op.into(),
        }
    }
}

impl From<Condition> for kt::Condition {
    fn from(v: Condition) -> Self {
        let Condition { key, target, op } = v;
        Self {
            key,
            target: target.into(),
            op: op.into(),
        }
    }
}

impl From<kt::Operand> for Operand {
    fn from(v: kt::Operand) -> Self {
        match v {
            kt::Operand::Seq(seq) => Self::Seq(seq),
            kt::Operand::Value(value) => Self::Value(value),
            kt::Operand::KeysWithPrefix(count) => Self::KeysWithPrefix(count),
        }
    }
}

impl From<Operand> for kt::Operand {
    fn from(v: Operand) -> Self {
        match v {
            Operand::Seq(seq) => Self::Seq(seq),
            Operand::Value(value) => Self::Value(value),
            Operand::KeysWithPrefix(count) => Self::KeysWithPrefix(count),
        }
    }
}

impl From<kt::CompareOperator> for CompareOperator {
    fn from(v: kt::CompareOperator) -> Self {
        use kt::CompareOperator as C;

        match v {
            C::Eq => Self::Eq,
            C::Ne => Self::Ne,
            C::Lt => Self::Lt,
            C::Le => Self::Le,
            C::Gt => Self::Gt,
            C::Ge => Self::Ge,
        }
    }
}

impl From<CompareOperator> for kt::CompareOperator {
    fn from(v: CompareOperator) -> Self {
        use CompareOperator as C;

        match v {
            C::Eq => Self::Eq,
            C::Ne => Self::Ne,
            C::Lt => Self::Lt,
            C::Le => Self::Le,
            C::Gt => Self::Gt,
            C::Ge => Self::Ge,
        }
    }
}

impl From<kt::Operation> for Operation {
    fn from(v: kt::Operation) -> Self {
        use kt::Operation as O;

        match v {
            O::Get(o) => Self::Get(o.into()),
            O::Put(o) => Self::Put(o.into()),
            O::Delete(o) => Self::Delete(o.into()),
            O::DeleteByPrefix(o) => Self::DeleteByPrefix(o.into()),
            O::FetchIncreaseU64(o) => Self::FetchIncreaseU64(o.into()),
            O::PutSequential(o) => Self::PutSequential(o.into()),
            O::PutCascadeKey(o) => Self::PutCascadeKey(o.into()),
            O::EnableCascade(o) => Self::EnableCascade(o.into()),
        }
    }
}

impl From<Operation> for kt::Operation {
    fn from(v: Operation) -> Self {
        use Operation as O;

        match v {
            O::Get(o) => Self::Get(o.into()),
            O::Put(o) => Self::Put(o.into()),
            O::Delete(o) => Self::Delete(o.into()),
            O::DeleteByPrefix(o) => Self::DeleteByPrefix(o.into()),
            O::FetchIncreaseU64(o) => Self::FetchIncreaseU64(o.into()),
            O::PutSequential(o) => Self::PutSequential(o.into()),
            O::PutCascadeKey(o) => Self::PutCascadeKey(o.into()),
            O::EnableCascade(o) => Self::EnableCascade(o.into()),
        }
    }
}
