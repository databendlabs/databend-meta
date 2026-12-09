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

//! The read API of the state machine. It returns the in-memory `SeqV`, and
//! the gRPC services build their messages from it.
//!
//! Every read skips tombstones, and records that have expired by the local
//! clock.

use std::future;
use std::io;
use std::sync::Arc;

use databend_meta_leveled_store::util::add_cooperative_yielding;
use databend_meta_types::SeqV;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use map_api::mvcc::ViewRange;
use seq_marked::SeqValue;
use state_machine_api::UserKey;

use crate::state_machine::StateMachine;
use crate::utils::prefix_right_bound;
use crate::utils::seq_marked_to_seqv;
use crate::utils::since_epoch_millis;

/// A stream of read results that ends at its first error.
pub type ReadStream<T> = BoxStream<'static, Result<T, io::Error>>;

impl StateMachine {
    /// Get the value of `key`.
    pub async fn get_kv(&self, key: &str) -> Result<Option<SeqV>, io::Error> {
        let local_now_ms = since_epoch_millis();
        let got = self.to_read_view().get(UserKey::new(key)).await?;
        Ok(non_expired(got.into(), local_now_ms))
    }

    /// Get the value of each of `keys`, in their order.
    pub async fn mget_kv(&self, keys: &[String]) -> Result<Vec<Option<SeqV>>, io::Error> {
        let keys = futures_util::stream::iter(keys.to_vec()).map(Ok).boxed();
        self.get_many_kv(keys)
            .map_ok(|(_key, value)| value)
            .try_collect()
            .await
    }

    /// Get the value of each key that `keys` yields, in their order, with the
    /// key.
    ///
    /// The keys are read from one view of the state machine. An error that
    /// `keys` yields is passed on, and ends the stream.
    pub fn get_many_kv(&self, keys: ReadStream<String>) -> ReadStream<(String, Option<SeqV>)> {
        let local_now_ms = since_epoch_millis();
        let read_view = Arc::new(self.to_read_view());

        fail_fast(keys)
            .and_then(move |key| {
                let read_view = read_view.clone();
                async move {
                    let got = read_view.get(UserKey::new(key.clone())).await?;
                    Ok((key, non_expired(got.into(), local_now_ms)))
                }
            })
            .boxed()
    }

    /// List the records whose keys start with `prefix`, in key order, at most
    /// `limit` of them.
    pub async fn list_kv(
        &self,
        prefix: &str,
        limit: Option<u64>,
    ) -> Result<ReadStream<(String, SeqV)>, io::Error> {
        let local_now_ms = since_epoch_millis();

        // get an unchanging readonly view
        let read_view = self.data().to_read_view();

        let p = prefix.to_string();

        let strm = if let Some(right) = prefix_right_bound(&p) {
            read_view
                .range(UserKey::new(&p)..UserKey::new(right))
                .await?
        } else {
            read_view.range(UserKey::new(&p)..).await?
        };

        let strm = add_cooperative_yielding(strm, format!("StateMachine::list_kv: {prefix}"))
            // Skip tombstone
            .try_filter_map(|(k, marked)| future::ready(Ok(seq_marked_to_seqv(k, marked))))
            // Skip expired
            .try_filter(move |(_k, v)| future::ready(!v.is_expired(local_now_ms)));

        let strm = match limit {
            Some(n) => strm.take(n as usize).boxed(),
            None => strm.boxed(),
        };
        Ok(strm)
    }
}

fn non_expired<V>(seq_value: Option<SeqV<V>>, now_ms: u64) -> Option<SeqV<V>> {
    if seq_value.is_expired(now_ms) {
        None
    } else {
        seq_value
    }
}

/// Yield the items of `strm` up to and including its first error.
fn fail_fast<T>(strm: ReadStream<T>) -> impl futures_util::Stream<Item = Result<T, io::Error>> {
    strm.scan(false, |stop, item| {
        future::ready(if *stop {
            None
        } else {
            *stop = item.is_err();
            Some(item)
        })
    })
}

#[cfg(test)]
mod tests {
    use databend_meta_types::KVMeta;
    use databend_meta_types::SeqV;
    use databend_meta_types::UpsertKV;
    use databend_meta_types::normalize_meta::NormalizeMeta;

    use super::*;

    #[tokio::test]
    async fn test_get_many_kv_preserves_input_order_and_missing_values() -> anyhow::Result<()> {
        let sm = StateMachine::default();
        let mut applier = sm.new_applier().await;
        applier
            .upsert_kv(&UpsertKV::update("first", b"one"))
            .await?;
        applier
            .upsert_kv(&UpsertKV::update("second", b"two"))
            .await?;
        applier.commit().await?;

        let keys = futures_util::stream::iter(vec![
            Ok("second".to_string()),
            Ok("missing".to_string()),
            Ok("first".to_string()),
        ])
        .boxed();
        let got = sm
            .get_many_kv(keys)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .map(|(key, value)| (key, value.without_proposed_at()))
            .collect::<Vec<_>>();

        assert_eq!(got, vec![
            ("second".to_string(), Some(SeqV::new(2, b"two".to_vec()))),
            ("missing".to_string(), None),
            ("first".to_string(), Some(SeqV::new(1, b"one".to_vec()))),
        ]);
        Ok(())
    }

    #[tokio::test]
    async fn test_get_kv_and_mget_kv() -> anyhow::Result<()> {
        let sm = StateMachine::default();
        let mut applier = sm.new_applier().await;
        applier.upsert_kv(&UpsertKV::update("a", b"one")).await?;
        applier.upsert_kv(&UpsertKV::update("b", b"two")).await?;
        applier.commit().await?;

        assert_eq!(
            sm.get_kv("a").await?.without_proposed_at(),
            Some(SeqV::new(1, b"one".to_vec()))
        );
        assert_eq!(sm.get_kv("missing").await?, None);

        let keys = ["b", "missing", "a"].map(String::from);
        assert_eq!(sm.mget_kv(&keys).await?.without_proposed_at(), vec![
            Some(SeqV::new(2, b"two".to_vec())),
            None,
            Some(SeqV::new(1, b"one".to_vec())),
        ]);
        assert_eq!(sm.mget_kv(&[]).await?, vec![]);
        Ok(())
    }

    #[tokio::test]
    async fn test_get_many_kv_forwards_input_errors() -> anyhow::Result<()> {
        let sm = StateMachine::default();
        let keys =
            futures_util::stream::iter(vec![Err(std::io::Error::other("input failure"))]).boxed();
        let error = sm
            .get_many_kv(keys)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        assert_eq!(error.to_string(), "input failure");
        Ok(())
    }

    #[test]
    fn test_non_expired_filters_only_expired_values() {
        let expired = SeqV::new_with_meta(1, Some(KVMeta::new_expires_at(1)), b"expired".to_vec());
        let live = SeqV::new_with_meta(2, Some(KVMeta::new_expires_at(3)), b"live".to_vec());

        assert_eq!(non_expired(Some(expired), 2_000), None);
        assert_eq!(non_expired(Some(live.clone()), 2_000), Some(live));
        assert_eq!(non_expired::<Vec<u8>>(None, 2_000), None);
    }
}
