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

//! Encode the [`SysData`] that a snapshot stores as its rotbl `user_data`.
//!
//! `DBBuilder::commit()` in leveled-store writes it, and [`DB::new()`] reads
//! it. It is the JSON of the storage type `st::SysData`.
//!
//! [`DB::new()`]: crate::DB::new

use std::io;

use databend_meta_storage_types as st;
use databend_meta_types::sys_data::SysData;

use crate::persisted_codec::PersistedCodec;

impl PersistedCodec<String> for SysData {
    fn encode_to(self) -> Result<String, io::Error> {
        let stored = st::SysData::from(self);

        serde_json::to_string(&stored).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fail to encode SysData to json: {}", e),
            )
        })
    }

    fn decode_from(data: String) -> Result<Self, io::Error> {
        let stored: st::SysData = serde_json::from_str(&data).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fail to decode SysData from rotbl user_data: {}", e),
            )
        })?;

        Ok(stored.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_invalid_data() {
        let err = SysData::decode_from("{".to_string()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            err.to_string(),
            "fail to decode SysData from rotbl user_data: EOF while parsing an object at line 1 column 1"
        );
    }
}
