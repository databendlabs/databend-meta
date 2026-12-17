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

//! Implement the conversion between `rotbl::SeqMarked` and `Marked` that is used by this crate.
//!
//! `UserKey`
//! `SeqV <-> SeqMarked<(Option<KVMeta>, bytes)> <-> SeqMarked`
//!
//! The metadata is stored as the JSON of the storage type `st::KVMeta`.
//!
//! `ExpireKey`
//! `ExpireValue <-> SeqMarked<String> <-> SeqMarked`

use std::io;

use databend_meta_storage_types as st;
use state_machine_api::MetaValue;

use crate::persisted_codec::PersistedCodec;

impl PersistedCodec<Vec<u8>> for MetaValue {
    fn encode_to(self) -> Result<Vec<u8>, io::Error> {
        let (meta, value) = self;

        let meta: Option<st::KVMeta> = meta.map(Into::into);

        let kv_meta_str = serde_json::to_string(&meta).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fail to encode KVMeta to json: {}", e),
            )
        })?;

        // version, meta in json string, value
        let packed = (1u8, kv_meta_str, value);

        let d = bincode::encode_to_vec(packed, bincode_config()).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fail to encode rotbl value: {}", e),
            )
        })?;

        Ok(d)
    }

    fn decode_from(mut data: Vec<u8>) -> Result<Self, io::Error> {
        // version, meta, value. The meta and the value are borrowed from `data` instead of
        // being copied into a new `String` and a new `Vec<u8>`.
        let ((ver, meta_str, value), size): ((u8, &str, &[u8]), usize) =
            bincode::borrow_decode_from_slice(&data, bincode_config()).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("fail to decode rotbl value: {}", e),
                )
            })?;

        if ver != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported rotbl value version: {}", ver),
            ));
        }

        if size != data.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "remaining bytes in rotbl value: has read: {}, total: {}",
                    size,
                    data.len()
                ),
            ));
        }

        let kv_meta: Option<st::KVMeta> = serde_json::from_str(meta_str).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fail to decode KVMeta from rotbl value: {}", e),
            )
        })?;

        // The value is the last field, and decoding read all of `data`, so the value is the
        // tail of `data`: in `\x01\x04null\x05hello`, it is `hello`, the last 5 bytes. Move it
        // to the front and truncate, so the buffer of `data` becomes the value's, and decoding
        // allocates no buffer for it. `data.drain(..value_start)` does the same, but a scan of
        // the snapshot DB with it was 8% slower in release mode.
        let value_len = value.len();
        let value_start = data.len() - value_len;
        data.copy_within(value_start.., 0);
        data.truncate(value_len);

        Ok((kv_meta.map(Into::into), data))
    }
}

fn bincode_config() -> impl bincode::config::Config {
    bincode::config::standard()
        .with_big_endian()
        .with_variable_int_encoding()
}

#[cfg(test)]
mod tests {
    use state_machine_api::KVMeta;

    use super::*;
    use crate::persisted_codec::PersistedCodec;

    #[test]
    fn test_meta_value_try_from_bytes() -> io::Result<()> {
        t_try_from((None, b("hello")), b("\x01\x04null\x05hello"));

        t_try_from(
            (Some(KVMeta::new_expires_at(20)), b("hello")),
            b("\x01\x10{\"expire_at\":20}\x05hello"),
        );

        Ok(())
    }

    fn t_try_from(marked: MetaValue, seq_marked: Vec<u8>) {
        let got: Vec<u8> = marked.clone().encode_to().unwrap();
        assert_eq!(seq_marked, got);

        let got = MetaValue::decode_from(got).unwrap();
        assert_eq!(marked, got);
    }

    /// The decoded value is returned in the buffer of the input, which decoding does not
    /// copy.
    #[test]
    fn test_decode_returns_the_value_in_the_input_buffer() -> io::Result<()> {
        let encoded = (Some(KVMeta::new_expires_at(20)), b("hello")).encode_to()?;
        let buf = encoded.as_ptr();

        let (meta, value) = MetaValue::decode_from(encoded)?;

        assert_eq!(meta, Some(KVMeta::new_expires_at(20)));
        assert_eq!(value, b("hello"));
        assert_eq!(value.as_ptr(), buf, "the value keeps the input buffer");
        Ok(())
    }

    #[test]
    fn test_invalid_data() {
        t_invalid(
            b("\x00\x10{\"expire_at\":20}\x05hello"),
            "unsupported rotbl value version: 0",
        );

        t_invalid(
            b("\x01\x10{\"expire_at\":2x}\x05hello"),
            "fail to decode KVMeta from rotbl value: expected `,` or `}` at line 1 column 15",
        );

        t_invalid(
            b("\x01\x10{\"expire_at\":20}\x05h"),
            "fail to decode rotbl value: UnexpectedEnd { additional: 4 }",
        );

        t_invalid(
            b("\x01\x10{\"expire_at\":20}\x05hello-"),
            "remaining bytes in rotbl value: has read: 24, total: 25",
        );
    }

    fn t_invalid(data: Vec<u8>, want_err: impl ToString) {
        let res = MetaValue::decode_from(data);
        let err = res.unwrap_err();
        assert_eq!(want_err.to_string(), err.to_string());
    }

    fn b(v: impl ToString) -> Vec<u8> {
        v.to_string().into_bytes()
    }

    mod proptests {
        use proptest::prelude::*;
        use state_machine_api::ExpireKey;
        use state_machine_api::KVMeta;
        use state_machine_api::UserKey;

        use super::*;
        use crate::rotbl_codec::RotblCodec;

        fn kv_meta_strategy() -> impl Strategy<Value = Option<KVMeta>> {
            prop::option::of(
                (
                    prop::option::of(prop_oneof![
                        Just(0u64),
                        Just(100_000_000_000u64),
                        Just(100_000_000_001u64),
                        Just(u64::MAX),
                        any::<u64>(),
                    ]),
                    prop::option::of(any::<u64>()),
                )
                    .prop_map(|(exp, prop_at)| KVMeta::new(exp, prop_at)),
            )
        }

        fn value_bytes_strategy() -> impl Strategy<Value = Vec<u8>> {
            prop_oneof![
                // Lengths on both sides of bincode's varint thresholds: at 251 the length
                // prefix grows from 1 byte to 3, and at 65536 from 3 bytes to 5.
                Just(Vec::new()),
                prop::collection::vec(any::<u8>(), 1..32),
                prop::collection::vec(any::<u8>(), 249..=253),
                (65_534usize..=65_537, any::<u8>()).prop_map(|(len, b)| vec![b; len]),
            ]
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// The MetaValue codec must round trip, and write the persisted format byte for
            /// byte: bincode of `(1u8, KVMeta as JSON, value)`. A rewrite of the codec must keep
            /// both.
            #[test]
            fn prop_meta_value_wire_equiv_and_roundtrip(
                meta in kv_meta_strategy(),
                value in value_bytes_strategy(),
            ) {
                let encoded = (meta.clone(), value.clone()).encode_to().unwrap();

                // Reference encoding via serde_json + bincode.
                let st_meta: Option<st::KVMeta> = meta.clone().map(Into::into);
                let json = serde_json::to_string(&st_meta).unwrap();
                let reference = bincode::encode_to_vec((1u8, json, value.clone()), bincode_config()).unwrap();

                prop_assert_eq!(&encoded, &reference);

                let decoded = MetaValue::decode_from(encoded).unwrap();
                prop_assert_eq!(decoded, (meta, value));
            }

            /// ExpireKey codec must roundtrip and preserve strict lexicographic ordering.
            #[test]
            fn prop_expire_key_roundtrip_and_order(
                t1 in any::<u64>(),
                s1 in any::<u64>(),
                t2 in any::<u64>(),
                s2 in any::<u64>(),
            ) {
                let k1 = ExpireKey::new(t1, s1);
                let k2 = ExpireKey::new(t2, s2);
                let e1 = RotblCodec::encode_key(&k1).unwrap();
                let e2 = RotblCodec::encode_key(&k2).unwrap();

                prop_assert_eq!(RotblCodec::decode_key::<ExpireKey>(&e1).unwrap(), k1);
                prop_assert_eq!(RotblCodec::decode_key::<ExpireKey>(&e2).unwrap(), k2);
                prop_assert_eq!(k1.cmp(&k2), e1.cmp(&e2));
            }

            /// UserKey codec must roundtrip, preserve order, and sort strictly after ExpireKey.
            #[test]
            fn prop_user_key_roundtrip_order_and_namespace(
                a in ".*",
                b in ".*",
                t in any::<u64>(),
                seq in any::<u64>(),
            ) {
                let u1 = UserKey::new(a);
                let u2 = UserKey::new(b);
                let e1 = RotblCodec::encode_key(&u1).unwrap();
                let e2 = RotblCodec::encode_key(&u2).unwrap();
                let exp = RotblCodec::encode_key(&ExpireKey::new(t, seq)).unwrap();

                prop_assert_eq!(&RotblCodec::decode_key::<UserKey>(&e1).unwrap(), &u1);
                prop_assert_eq!(u1.cmp(&u2), e1.cmp(&e2));
                prop_assert!(exp < e1, "exp- namespace must always precede kv-- namespace");
            }
        }
    }
}
