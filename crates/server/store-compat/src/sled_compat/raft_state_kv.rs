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

use databend_meta_sled_store::IVec;
use databend_meta_sled_store::SledBytesError;
use databend_meta_sled_store::SledOrderedSerde;
use databend_meta_sled_store::SledSerde;
use databend_meta_storage_types as st;
use databend_meta_types::anyerror::AnyError;
use databend_meta_types::raft_types::NodeId;
use serde::Deserialize;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftStateKey {
    /// The node id.
    Id,

    /// Hard state of the raft log, including `current_term` and `voted_for`.
    HardState,

    // TODO: remove this field. It is not used any more. It is kept only for compatibility.
    /// The id of the only active state machine.
    /// When installing a state machine snapshot:
    /// 1. A temp state machine is written into a new sled::Tree.
    /// 2. Update this field to point to the new state machine.
    /// 3. Cleanup old state machine.
    StateMachineId,

    /// The last committed log id
    Committed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftStateValue {
    NodeId(NodeId),

    HardState(st::Vote),

    /// active state machine, previous state machine
    StateMachineId((u64, u64)),

    Committed(Option<st::LogId>),
}

impl SledOrderedSerde for RaftStateKey {
    fn ser(&self) -> Result<IVec, SledBytesError> {
        let i = match self {
            RaftStateKey::Id => 1,
            RaftStateKey::HardState => 2,
            RaftStateKey::StateMachineId => 3,
            RaftStateKey::Committed => 4,
        };

        Ok(IVec::from(&[i]))
    }

    fn de<V: AsRef<[u8]>>(v: V) -> Result<Self, SledBytesError>
    where Self: Sized {
        match v.as_ref().first() {
            Some(1) => Ok(RaftStateKey::Id),
            Some(2) => Ok(RaftStateKey::HardState),
            Some(3) => Ok(RaftStateKey::StateMachineId),
            Some(4) => Ok(RaftStateKey::Committed),
            _ => Err(SledBytesError::new(&AnyError::error("invalid key IVec"))),
        }
    }
}

impl SledSerde for RaftStateValue {
    fn de<T: AsRef<[u8]>>(v: T) -> Result<Self, SledBytesError>
    where Self: Sized {
        let s = serde_json::from_slice(v.as_ref())?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use databend_meta_types::raft_types;
    use databend_meta_types::raft_types::new_log_id;
    use pretty_assertions::assert_eq;

    use super::*;

    const ALL_KEYS: [RaftStateKey; 4] = [
        RaftStateKey::Id,
        RaftStateKey::HardState,
        RaftStateKey::StateMachineId,
        RaftStateKey::Committed,
    ];

    fn log_id() -> st::LogId {
        new_log_id(1, 2, 3).into()
    }

    fn vote() -> st::Vote {
        raft_types::Vote::new(3, 1).into()
    }

    #[test]
    fn test_key_round_trip_and_ordering() -> Result<(), SledBytesError> {
        let encoded = ALL_KEYS
            .iter()
            .map(|k| Ok(k.ser()?.to_vec()))
            .collect::<Result<Vec<_>, SledBytesError>>()?;
        assert_eq!(encoded, vec![vec![1], vec![2], vec![3], vec![4]]);

        for key in ALL_KEYS {
            assert_eq!(RaftStateKey::de(key.ser()?)?, key);
        }

        Ok(())
    }

    #[test]
    fn test_key_de_rejects_an_unknown_discriminant() {
        let err = RaftStateKey::de([5]).unwrap_err();
        assert_eq!(err.to_string(), "SledBytesError: invalid key IVec");
    }

    #[test]
    fn test_key_de_rejects_an_empty_key() {
        let err = RaftStateKey::de([]).unwrap_err();
        assert_eq!(err.to_string(), "SledBytesError: invalid key IVec");
    }

    #[test]
    fn test_value_round_trip() -> Result<(), SledBytesError> {
        let values = [
            RaftStateValue::NodeId(7),
            RaftStateValue::HardState(vote()),
            RaftStateValue::StateMachineId((1, 2)),
            RaftStateValue::Committed(Some(log_id())),
        ];

        for value in values {
            let got = RaftStateValue::de(value.ser()?)?;
            assert_eq!(format!("{:?}", got), format!("{:?}", value));
        }

        Ok(())
    }

    #[test]
    fn test_value_de_rejects_malformed_json() {
        assert!(RaftStateValue::de(b"not-json").is_err());
    }
}
