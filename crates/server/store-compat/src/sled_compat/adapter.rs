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
use std::io;
use std::sync::Arc;
use std::sync::Mutex;

use databend_meta_leveled_store::rotbl_codec::RotblCodec;
use databend_meta_storage_types as st;
use databend_meta_types::SeqV;
use databend_meta_types::sys_data::SysData;
use rotbl::v001::SeqMarked;
use state_machine_api::ExpireKey;
use state_machine_api::ExpireValue;
use state_machine_api::UserKey;

use crate::sled_compat::StateMachineMetaKey;
use crate::sled_compat::key_spaces::SMEntry;
use crate::sled_compat::state_machine_meta::invalid_meta_value;

/// Convert V002 snapshot lines in json of [`SMEntry`]
/// to V004 rotbl key-value pairs. `(String, SeqMarked)`,
/// or update SysData in place.
///
/// It holds a lock of SysData because this converter may be run concurrently in multiple threads.
pub struct SMEntryV002ToV004 {
    pub sys_data: Arc<Mutex<SysData>>,
}

impl SMEntryV002ToV004 {
    pub fn convert_line(&mut self, s: &str) -> Result<Option<(String, SeqMarked)>, io::Error> {
        let ent: SMEntry =
            serde_json::from_str(s).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let kv = self.sm_entry_to_rotbl_kv(ent)?;
        Ok(kv)
    }

    pub fn sm_entry_to_rotbl_kv(
        &mut self,
        ent: SMEntry,
    ) -> Result<Option<(String, SeqMarked)>, io::Error> {
        match ent {
            SMEntry::DataHeader { .. } => {
                // Snapshot V004 in rotbl format does not store data header
            }
            SMEntry::Nodes { key, value } => {
                let mut s = self.sys_data.lock().unwrap();
                s.nodes_mut().insert(key, value.into());
            }
            SMEntry::StateMachineMeta { key, value } => {
                let mut s = self.sys_data.lock().unwrap();
                match key {
                    StateMachineMetaKey::LastApplied => {
                        let last_applied: st::LogId = value.try_into().map_err(|e| {
                            invalid_meta_value(&StateMachineMetaKey::LastApplied, e)
                        })?;
                        *s.last_applied_mut() = Some(last_applied.into());
                    }
                    StateMachineMetaKey::Initialized => {
                        // Obsolete
                    }
                    StateMachineMetaKey::LastMembership => {
                        let last_membership: st::StoredMembership =
                            value.try_into().map_err(|e| {
                                invalid_meta_value(&StateMachineMetaKey::LastMembership, e)
                            })?;
                        *s.last_membership_mut() = last_membership.into();
                    }
                    StateMachineMetaKey::Features => {
                        let features: BTreeSet<String> = value
                            .try_into()
                            .map_err(|e| invalid_meta_value(&StateMachineMetaKey::Features, e))?;
                        *s.features_mut() = features;
                    }
                }
            }
            SMEntry::Expire { key, value } => {
                let key = ExpireKey::from(key);
                let mut value = ExpireValue::from(value);
                // Old version ExpireValue has seq to be 0. replace it with 1.
                // `1` is a valid seq. `0` is used by tombstone.
                // 2023-06-06: by drdr.xp@gmail.com
                if value.seq == 0 {
                    value.seq = 1;
                }

                let marked = SeqMarked::from(value);
                let (k, v) = RotblCodec::encode_key_seq_marked(&key, marked)?;
                return Ok(Some((k, v)));
            }
            SMEntry::GenericKV { key, value } => {
                let marked = SeqMarked::from(SeqV::from(value));
                let (k, v) =
                    RotblCodec::encode_key_seq_marked(UserKey::from_string_ref(&key), marked)?;
                return Ok(Some((k, v)));
            }
            SMEntry::Sequences { key: _, value } => {
                let mut s = self.sys_data.lock().unwrap();
                let st::SeqNum(seq) = value;
                s.update_seq(seq);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn converter() -> SMEntryV002ToV004 {
        SMEntryV002ToV004 {
            sys_data: Arc::new(Mutex::new(SysData::default())),
        }
    }

    /// A V002 line whose `StateMachineMeta` value is not the type its key names
    /// is reported as invalid data rather than panic.
    #[test]
    fn test_convert_line_rejects_a_meta_value_of_another_type() {
        for line in [
            r#"{"StateMachineMeta":{"key":"LastApplied","value":{"Bool":true}}}"#,
            r#"{"StateMachineMeta":{"key":"LastMembership","value":{"Bool":true}}}"#,
            r#"{"StateMachineMeta":{"key":"Features","value":{"Bool":true}}}"#,
        ] {
            let err = converter().convert_line(line).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{line}");
        }
    }
}
