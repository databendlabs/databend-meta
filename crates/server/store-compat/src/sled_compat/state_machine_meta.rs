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

use std::collections::BTreeSet;
use std::fmt;
use std::io;

use databend_meta_sled_store::IVec;
use databend_meta_sled_store::SledBytesError;
use databend_meta_sled_store::SledOrderedSerde;
use databend_meta_sled_store::SledSerde;
use databend_meta_storage_types as st;
use databend_meta_types::anyerror::AnyError;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateMachineMetaKey {
    /// The last applied log id in the state machine.
    LastApplied,

    /// Whether the state machine is initialized.
    ///
    /// No longer used since `DataVersion::V0002`
    Initialized,

    /// The last membership config
    LastMembership,

    /// The state machine features enabled in the cluster.
    ///
    /// An export holds it only while a feature is enabled, so an export
    /// without one keeps the lines that an importer before this key reads.
    Features,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, derive_more::TryInto)]
pub enum StateMachineMetaValue {
    LogId(st::LogId),
    Bool(bool),
    Membership(st::StoredMembership),
    Features(BTreeSet<String>),
}

/// The error for a `StateMachineMeta` record whose value is not the type its
/// key names, such as a `LastApplied` that holds a `Bool`.
pub(crate) fn invalid_meta_value(key: &StateMachineMetaKey, e: impl fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("StateMachineMeta {key:?}: {e}"),
    )
}

impl SledOrderedSerde for StateMachineMetaKey {
    fn ser(&self) -> Result<IVec, SledBytesError> {
        let i = match self {
            StateMachineMetaKey::LastApplied => 1,
            StateMachineMetaKey::Initialized => 2,
            StateMachineMetaKey::LastMembership => 3,
            StateMachineMetaKey::Features => 4,
        };

        Ok(IVec::from(&[i]))
    }

    fn de<V: AsRef<[u8]>>(v: V) -> Result<Self, SledBytesError>
    where Self: Sized {
        match v.as_ref().first() {
            Some(1) => Ok(StateMachineMetaKey::LastApplied),
            Some(2) => Ok(StateMachineMetaKey::Initialized),
            Some(3) => Ok(StateMachineMetaKey::LastMembership),
            Some(4) => Ok(StateMachineMetaKey::Features),
            _ => Err(SledBytesError::new(&AnyError::error("invalid key IVec"))),
        }
    }
}

impl SledSerde for StateMachineMetaValue {
    fn de<T: AsRef<[u8]>>(v: T) -> Result<Self, SledBytesError>
    where Self: Sized {
        let s: StateMachineMetaValue = serde_json::from_slice(v.as_ref())?;
        Ok(s)
    }
}
