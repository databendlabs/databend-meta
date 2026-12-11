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

use std::fmt;
use std::fmt::Formatter;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use databend_meta_leveled_store::leveled_map::CompactorPermit;
use databend_meta_leveled_store::leveled_map::LeveledMap;
use databend_meta_leveled_store::leveled_map::WriterPermit;
use databend_meta_leveled_store::leveled_map::compactor::Compactor;
use databend_meta_leveled_store::mvcc::read_view::StateMachineReadView;
use databend_meta_snapshot_db::DB;
use databend_meta_types::raft_types::EntryResponder;
use databend_meta_types::sys_data::SysData;
use futures::Stream;
use futures::StreamExt;
use state_machine_api::SeqV;
use state_machine_api::UserKey;

use crate::applier::Applier;
use crate::applier::applier_data::ApplierData;
use crate::applier::applier_data::OnChange;
use crate::kv_api::StateMachineKVApi;

/// Called when a snapshot replaced the state machine, see
/// [`RaftStateMachineStore::do_install_snapshot`](crate::RaftStateMachineStore::do_install_snapshot).
pub type OnSnapshotInstalled = Box<dyn Fn() + Send + Sync>;

pub struct StateMachine {
    leveled_map: LeveledMap,

    /// The cleanup cursor: since when to clean expired keys.
    ///
    /// The leader writes its clock time into each normal log entry as `time_ms` when it
    /// appends the entry, and every node applies the entry with this time. Nothing forces
    /// `time_ms` to increase along the log. Before applying an entry with a `time_ms`,
    /// `Applier::clean_expired_kvs()` deletes the keys whose `expire_at` is in
    /// `[cursor, time_ms)`, then sets the cursor to `time_ms`, even when that moves it
    /// backward.
    ///
    /// Applying an entry reads keys without checking `expire_at`: transaction conditions,
    /// `MatchSeq`, `KeysWithPrefix`, `FetchIncreaseU64` and `DeleteByPrefix`. So before each
    /// entry, every node must have deleted the same expired keys.
    ///
    /// The cursor is kept in memory: it is in neither the log nor a snapshot, and it is zero
    /// when the process starts. See `install_snapshot()` for why installing a snapshot
    /// resets it to zero.
    cleanup_start_time: Arc<Mutex<Duration>>,

    /// Callback when a change is applied to state machine
    pub(crate) on_change_applied: Arc<Mutex<Arc<Option<OnChange>>>>,

    /// Callback when a snapshot replaced the state machine, shared with the replacement.
    pub(crate) on_snapshot_installed: Arc<Mutex<Arc<Option<OnSnapshotInstalled>>>>,
}

impl Default for StateMachine {
    fn default() -> Self {
        Self {
            leveled_map: Default::default(),
            cleanup_start_time: Arc::new(Mutex::new(Duration::ZERO)),
            on_change_applied: Arc::new(Mutex::new(Arc::new(None))),
            on_snapshot_installed: Arc::new(Mutex::new(Arc::new(None))),
        }
    }
}

impl fmt::Debug for StateMachine {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateMachine")
            .field("levels", &self.leveled_map)
            .field(
                "on_change_applied",
                &self
                    .get_on_change_applied()
                    .as_ref()
                    .as_ref()
                    .map(|_x| "is_set"),
            )
            .finish()
    }
}

impl StateMachine {
    /// Return a mutable reference to the map that stores app data.
    pub(crate) fn map_mut(&mut self) -> &mut LeveledMap {
        &mut self.leveled_map
    }

    pub fn to_read_view(&self) -> StateMachineReadView {
        self.leveled_map.to_read_view()
    }

    pub fn kv_api(&self) -> StateMachineKVApi<'_> {
        StateMachineKVApi { sm: self }
    }

    /// Install and replace state machine with the content of a snapshot.
    ///
    /// The new state machine starts the cleanup cursor from zero, as a state machine opened
    /// from the snapshot at startup does, instead of keeping the cursor of `self`.
    ///
    /// The cursor of `self` is the last `time_ms` that `self` applied. Suppose the new state
    /// machine kept it, and the last `time_ms` in the snapshot is smaller. The first entry after
    /// the snapshot, at `time_ms`, would scan `[cursor, time_ms)` and miss the keys of the
    /// snapshot whose `expire_at` is in `[last time_ms in the snapshot, min(cursor, time_ms))`.
    /// The other nodes delete these keys and this node would keep them, so a later entry that
    /// reads one of them would be applied differently on this node. A key that expires earlier
    /// is not in the snapshot. A key that expires later is deleted at the same entry as on the
    /// other nodes, because every node scans up to the `time_ms` of the first entry, then sets
    /// its cursor to it.
    ///
    /// Keeping the cursor goes wrong only when all of these happen:
    ///
    /// - This node fell behind while its process kept running. A restart resets the cursor.
    /// - `time_ms` decreased between the last entry this node applied and the last entry of
    ///   the snapshot: the leader's clock was set back, or leadership moved to a node whose
    ///   clock is behind, by more than the real time between those two entries.
    /// - Meanwhile, the leader built a snapshot and purged the entries this node needs, so it
    ///   sends this node the snapshot instead.
    /// - A key of the snapshot expires inside the range above, and a later entry reads it.
    ///
    /// For example, with `time_ms` in seconds: n2 applies entry 1 at 60, written while the
    /// clock of the leader n0 ran 60 s fast, then stops receiving entries while its process
    /// keeps running. n0's clock is set back by 60 s, and n0 appends:
    ///
    /// - Entry 2 at 17: if `seq(x) == 0`, put `x` with a TTL of 3 s, so `x` expires at 20.
    /// - Entry 3 at 19.9: put `y`. n0 builds a snapshot up to entry 3, which holds `x`, and
    ///   purges entries 1 to 3.
    /// - Entry 4 at 21: put `y`. Before it, n0 scans `[19.9, 21)` and deletes `x`.
    /// - Entry 5 at 22: if `seq(x) == 0`, put `x`. n0 puts `x`.
    ///
    /// n2 then installs the snapshot. If it kept its cursor of 60, it would scan `[60, 21)`,
    /// which is empty, before entry 4, and `[21, 22)`, which misses `x`, before entry 5. `x`
    /// would still be on n2, so `seq(x)` is not 0 there: n2 would skip the put of entry 5, and
    /// every later write would get a seq one lower on n2 than on n0. From zero, n2 scans
    /// `[0, 21)` before entry 4 and deletes `x`, as n0 does.
    pub fn install_snapshot(&self, db: DB) -> StateMachine {
        let sys_data = db.sys_data().clone();

        let new_sm = StateMachine {
            leveled_map: self.leveled_map.install_persisted(db),
            // From zero, not from the cursor of `self`: see the doc of this method.
            cleanup_start_time: Arc::new(Mutex::new(Duration::ZERO)),
            on_change_applied: self.on_change_applied.clone(),
            on_snapshot_installed: self.on_snapshot_installed.clone(),
        };

        new_sm.leveled_map.with_sys_data(|s| *s = sys_data);

        new_sm
    }

    pub fn get_snapshot(&self) -> Option<DB> {
        self.leveled_map.persisted()
    }

    pub fn data(&self) -> &LeveledMap {
        &self.leveled_map
    }

    pub async fn get_maybe_expired_kv(&self, key: &str) -> Result<Option<SeqV>, io::Error> {
        let view = self.data().to_read_view();
        let got = view.get(UserKey::new(key.to_string())).await?;
        let seqv = Into::<Option<SeqV>>::into(got);
        Ok(seqv)
    }

    pub(crate) async fn new_applier(&self) -> Applier<ApplierData> {
        let permit = self.acquire_writer_permit().await;

        let view = self.leveled_map.to_view();
        let applier_data = ApplierData {
            _permit: Mutex::new(permit),
            view,
            cleanup_start_time: Mutex::new(*self.cleanup_start_time.lock().unwrap()),
            cleanup_start_time_target: self.cleanup_start_time.clone(),
            on_change_applied: self.get_on_change_applied(),
            pending_changes: Mutex::new(Vec::new()),
        };

        Applier::new(applier_data)
    }

    pub fn get_on_change_applied(&self) -> Arc<Option<OnChange>> {
        self.on_change_applied.lock().unwrap().clone()
    }

    /// Acquire exclusive writer permit for state machine operations.
    ///
    /// See [`LeveledMap::acquire_writer_permit`].
    pub async fn acquire_writer_permit(&self) -> WriterPermit {
        self.leveled_map.acquire_writer_permit().await
    }

    pub(crate) async fn acquire_compaction_and_writer(
        &self,
        name: impl ToString,
    ) -> (CompactorPermit, WriterPermit) {
        self.leveled_map.acquire_compaction_and_writer(name).await
    }

    /// Apply entries from the stream to the state machine.
    ///
    /// Responses are only sent AFTER commit succeeds to ensure consistency.
    /// If we sent responses before commit, clients would consider their operations complete
    /// and might immediately read the state machine, but the data wouldn't be persisted yet.
    /// This could lead to clients observing stale or missing data.
    pub async fn apply_entries<S>(&self, mut entries: S) -> Result<(), io::Error>
    where S: Stream<Item = Result<EntryResponder, io::Error>> + Unpin {
        let mut applier = self.new_applier().await;
        let mut pending_responses = Vec::new();

        while let Some(result) = entries.next().await {
            let (entry, responder) = result?;
            let applied = applier.apply(&entry).await?;
            if let Some(responder) = responder {
                pending_responses.push((responder, applied));
            }
        }

        applier.commit().await?;

        for (responder, applied) in pending_responses {
            responder.send(applied);
        }

        Ok(())
    }

    pub fn sys_data(&self) -> SysData {
        self.leveled_map.with_sys_data(|x| x.clone())
    }

    pub fn into_leveled_map(self) -> LeveledMap {
        self.leveled_map
    }

    pub fn leveled_map(&self) -> &LeveledMap {
        &self.leveled_map
    }

    pub fn levels_mut(&mut self) -> &mut LeveledMap {
        self.map_mut()
    }

    pub fn set_on_change_applied(&self, on_change_applied: OnChange) {
        let mut g = self.on_change_applied.lock().unwrap();
        *g = Arc::new(Some(on_change_applied));
    }

    pub fn get_on_snapshot_installed(&self) -> Arc<Option<OnSnapshotInstalled>> {
        self.on_snapshot_installed.lock().unwrap().clone()
    }

    pub fn set_on_snapshot_installed(&self, on_snapshot_installed: OnSnapshotInstalled) {
        let mut g = self.on_snapshot_installed.lock().unwrap();
        *g = Arc::new(Some(on_snapshot_installed));
    }

    /// Get a singleton `Compactor` instance specific to `self`.
    pub async fn acquire_compactor(&self, name: impl ToString) -> Compactor {
        self.leveled_map.acquire_compactor(name).await
    }

    /// Acquire permits in canonical order, freeze the writable level, and
    /// return a compactor that retains the compaction permit.
    pub async fn freeze_writable_for_compaction(&self, name: impl ToString) -> Compactor {
        self.leveled_map.freeze_writable_for_compaction(name).await
    }
}
