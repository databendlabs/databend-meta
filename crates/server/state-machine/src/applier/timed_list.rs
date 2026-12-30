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

use std::future::Future;
use std::io;
use std::time::Duration;

use databend_meta_types::CmdContext;
use databend_meta_types::SeqV;
use futures_util::TryStreamExt;
use map_api::IOResultStream;
use tokio::time::Instant;

type Kv = (String, SeqV);

/// Records one timing for opening a prefix list and awaiting its items. Time
/// between reads (for example, deleting the keys just read) is not included.
pub(super) struct TimedList {
    stream: IOResultStream<Kv>,
    cmd_ctx: CmdContext,
    details: String,
    elapsed: Duration,
}

impl TimedList {
    pub(super) async fn open(
        cmd_ctx: &CmdContext,
        prefix: &str,
        open: impl Future<Output = io::Result<IOResultStream<Kv>>>,
    ) -> io::Result<Self> {
        let start = Instant::now();
        let stream = open.await;
        let elapsed = start.elapsed();
        let details = format!("{prefix}*");

        match stream {
            Ok(stream) => Ok(Self {
                stream,
                cmd_ctx: cmd_ctx.clone(),
                details,
                elapsed,
            }),
            Err(err) => {
                cmd_ctx.record_io("list", details, elapsed);
                Err(err)
            }
        }
    }

    pub(super) async fn try_next(&mut self) -> io::Result<Option<Kv>> {
        let start = Instant::now();
        let result = self.stream.try_next().await;
        self.elapsed += start.elapsed();
        result
    }
}

impl Drop for TimedList {
    fn drop(&mut self) {
        let details = std::mem::take(&mut self.details);
        self.cmd_ctx.record_io("list", details, self.elapsed);
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use futures_util::stream;
    use tokio::time::advance;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_list_times_open_and_consumed_reads() -> io::Result<()> {
        let cmd_ctx = CmdContext::from_millis(0);
        let open = async {
            advance(Duration::from_millis(5)).await;
            let stream = stream::iter(["a", "b", "c"])
                .then(|key| async move {
                    advance(Duration::from_millis(10)).await;
                    Ok((key.to_string(), SeqV::new(1, vec![])))
                })
                .boxed();
            Ok(stream)
        };

        let mut list = TimedList::open(&cmd_ctx, "prefix/", open).await?;
        assert_eq!(list.try_next().await?.unwrap().0, "a");
        advance(Duration::from_secs(1)).await;
        assert_eq!(list.try_next().await?.unwrap().0, "b");
        // A prefix predicate may stop before consuming the whole list.
        drop(list);

        assert_eq!(cmd_ctx.io_total_duration(), Duration::from_millis(25));
        assert_eq!(cmd_ctx.io_timing().to_string(), "list(prefix/*:25ms)");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_list_times_a_failed_read() -> io::Result<()> {
        let cmd_ctx = CmdContext::from_millis(0);
        let stream = stream::once(async {
            advance(Duration::from_millis(20)).await;
            Err(io::Error::other("read failed"))
        })
        .boxed();

        let mut list = TimedList::open(&cmd_ctx, "prefix/", async { Ok(stream) }).await?;
        assert_eq!(
            list.try_next().await.unwrap_err().to_string(),
            "read failed"
        );
        drop(list);

        assert_eq!(cmd_ctx.io_timing().to_string(), "list(prefix/*:20ms)");
        Ok(())
    }
}
