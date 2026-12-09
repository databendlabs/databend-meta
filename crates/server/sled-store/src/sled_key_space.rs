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

//! sled_key_space defines several key-value types to be used in sled::Tree, as an raft storage impl.

use crate::SledBytesError;
use crate::SledOrderedSerde;
use crate::SledSerde;

/// Defines a key space in sled::Tree that has its own key value type.
/// And a prefix that is used to distinguish keys from different spaces in a SledTree.
pub trait SledKeySpace {
    /// Prefix is a unique u8 that is prepended before the serialized key, to identify a namespace in sled::Tree.
    const PREFIX: u8;

    /// The for human name of this key-value type.
    const NAME: &'static str;

    /// Type for key.
    type K: SledOrderedSerde;

    /// Type for value.
    type V: SledSerde;

    fn serialize_key(k: &Self::K) -> Result<sled::IVec, SledBytesError> {
        let b = <Self::K as SledOrderedSerde>::ser(k)?;
        let x = b.as_ref();

        let mut buf = Vec::with_capacity(1 + x.len());
        buf.push(Self::PREFIX);
        buf.extend_from_slice(x);

        Ok(buf.into())
    }

    fn serialize_value(v: &Self::V) -> Result<sled::IVec, SledBytesError> {
        v.ser()
    }

    fn deserialize_value<T: AsRef<[u8]>>(iv: T) -> Result<Self::V, SledBytesError> {
        Self::V::de(iv)
    }
}
