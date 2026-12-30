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

//! Raft log entry application to state machine.
//!
//! Applies committed raft log entries to the state machine including membership changes,
//! KV operations, transactions, and TTL cleanup.

use std::collections::BTreeSet;
use std::io;
use std::time::Duration;
use std::time::Instant;

use databend_meta_types::AppliedState;
use databend_meta_types::Change;
use databend_meta_types::Cmd;
use databend_meta_types::CmdContext;
use databend_meta_types::MatchSeq;
use databend_meta_types::MetaSpec;
use databend_meta_types::SeqV;
use databend_meta_types::UpsertKV;
use databend_meta_types::With;
use databend_meta_types::cascade;
use databend_meta_types::kv_transaction;
use databend_meta_types::kv_transaction::OpResponse;
use databend_meta_types::kv_transaction::op_response;
use databend_meta_types::kv_transaction::operation;
use databend_meta_types::node::Node;
use databend_meta_types::raft_types::Entry;
use databend_meta_types::raft_types::EntryPayload;
use databend_meta_types::raft_types::StoredMembership;
use databend_meta_types::sys_data::SysData;
use display_more::DisplayUnixTimeStampExt;
use fastrace::func_name;
use futures::stream::TryStreamExt;
use futures_util::future::BoxFuture;
use log::debug;
use log::error;
use log::info;
use log::warn;
use seq_marked::SeqValue;
use state_machine_api::StateMachineApi;

use crate::applier::timed_list::TimedList;
use crate::state_machine_api_ext::CascadeOverride;
use crate::state_machine_api_ext::StateMachineApiExt;

pub(crate) mod applier_data;
mod timed_list;

#[cfg(test)]
mod applier_test;

/// Threshold in milliseconds for logging slow log entry application
const SLOW_LOG_ENTRY_THRESHOLD_MS: u128 = 100;

/// A helper that applies raft log `Entry` to the state machine.
pub struct Applier<SM>
where SM: StateMachineApi<SysData> + 'static
{
    pub(crate) sm: SM,

    /// The context of the current applying log.
    pub(crate) cmd_ctx: CmdContext,

    /// The changes have been made by the applying one log entry
    /// `(key, prev, result)`.
    changes: Vec<(String, Option<SeqV>, Option<SeqV>)>,
}

impl<SM> Applier<SM>
where SM: StateMachineApi<SysData> + 'static
{
    pub fn new(sm: SM) -> Self {
        Self {
            sm,
            cmd_ctx: CmdContext::from_millis(0),
            changes: Vec::new(),
        }
    }

    pub async fn commit(self) -> Result<(), io::Error> {
        self.sm.commit().await
    }

    /// Apply a log entry to state machine.
    ///
    /// And publish kv change events to subscriber.
    #[fastrace::trace]
    pub async fn apply(&mut self, entry: &Entry) -> Result<AppliedState, io::Error> {
        let log_id = &entry.log_id;
        let log_time_ms = Self::get_log_time(entry);

        debug!(
            "apply: entry: {}, log_time_ms: {}",
            entry,
            Duration::from_millis(log_time_ms).display_unix_timestamp_short()
        );

        self.cmd_ctx = CmdContext::from_millis_and_log_id(log_time_ms, *log_id);

        self.clean_expired_kvs(log_time_ms).await?;

        self.sm.with_sys_data(move |sys_data| {
            *sys_data.last_applied_mut() = Some(*log_id);
        });

        let applied_state = match &entry.payload {
            EntryPayload::Blank => {
                info!("apply: blank: {}", log_id);

                AppliedState::None
            }
            EntryPayload::Normal(data) => {
                info!("apply: normal: {} {}", log_id, data);

                self.apply_cmd(&data.cmd).await?
            }
            EntryPayload::Membership(mem) => {
                info!("apply: membership: {} {:?}", log_id, mem);

                let membership = StoredMembership::new(Some(*log_id), mem.clone());

                self.sm.with_sys_data(move |sys_data| {
                    *sys_data.last_membership_mut() = membership;
                });

                AppliedState::None
            }
        };

        // Queue change events for publication after commit.
        for event in self.changes.drain(..) {
            info!("queue state-machine change: {:?}", event);
            self.sm.on_change_applied(event);
        }

        // Log I/O timing information
        let io_time_ms = self.cmd_ctx.io_total_duration().as_millis();
        let io_timing = self.cmd_ctx.io_timing();
        let log_time = Duration::from_millis(log_time_ms);

        if io_time_ms > SLOW_LOG_ENTRY_THRESHOLD_MS {
            warn!(
                "Slow log entry applied: {}, time: {}, io: {}ms, ops: {}, entry: {}",
                log_id,
                log_time.display_unix_timestamp_short(),
                io_time_ms,
                io_timing,
                entry
            );
        } else {
            info!(
                "Log entry applied: {}, time: {}, io: {}ms, ops: {}, entry: {}",
                log_id,
                log_time.display_unix_timestamp_short(),
                io_time_ms,
                io_timing,
                entry
            );
        }

        Ok(applied_state)
    }

    /// Apply a `Cmd` to state machine.
    ///
    /// Already applied log should be filtered out before passing into this function.
    /// This is the only entry to modify state machine.
    /// The `cmd` is always committed by raft before applying.
    #[fastrace::trace]
    pub async fn apply_cmd(&mut self, cmd: &Cmd) -> Result<AppliedState, io::Error> {
        debug!("apply_cmd: {}", cmd);

        let res = match cmd {
            Cmd::AddNode {
                node_id,
                node,
                overriding,
            } => {
                info!(
                    "applying AddNode: {}={:?}, overriding: {}, sys_data: {:?}",
                    node_id,
                    node,
                    overriding,
                    self.sm.with_sys_data(|s| s.clone())
                );

                let res = self.apply_add_node(node_id, node, *overriding);

                info!(
                    "applied AddNode: {}={:?}, sys_data: {:?}",
                    node_id,
                    node,
                    self.sm.with_sys_data(|s| s.clone())
                );
                res
            }

            Cmd::RemoveNode { node_id } => self.apply_remove_node(node_id),

            Cmd::SetFeature { feature, enable } => self.apply_set_feature(feature, *enable),

            Cmd::UpsertKV(upsert_kv) => self.apply_upsert_kv(upsert_kv).await?,

            Cmd::Transaction(txn) => {
                let kv_transaction: kv_transaction::Transaction = txn.into();
                self.apply_kv_transaction(&kv_transaction).await?
            }

            Cmd::KvTransaction(txn) => self.apply_kv_transaction(txn).await?,
        };

        debug!("apply_result: cmd: {}; res: {}", cmd, res);

        Ok(res)
    }

    /// Insert a node only when it does not exist or `overriding` is true.
    #[fastrace::trace]
    fn apply_add_node(&mut self, node_id: &u64, node: &Node, overriding: bool) -> AppliedState {
        let prev = self
            .sm
            .with_sys_data(|sys_data| sys_data.nodes_mut().get(node_id).cloned());

        if prev.is_none() || overriding {
            self.sm
                .with_sys_data(|sys_data| sys_data.nodes_mut().insert(*node_id, node.clone()));

            if prev.is_none() {
                info!("applied AddNode(non-overriding): {}={:?}", node_id, node);
            } else {
                info!("applied AddNode(overriding): {}={:?}", node_id, node);
            }

            (prev, Some(node.clone())).into()
        } else {
            (prev.clone(), prev).into()
        }
    }

    #[fastrace::trace]
    fn apply_remove_node(&mut self, node_id: &u64) -> AppliedState {
        let prev = self
            .sm
            .with_sys_data(|sys_data| sys_data.nodes_mut().remove(node_id));

        info!("applied RemoveNode: {}={:?}", node_id, prev);

        (prev, None).into()
    }

    /// Execute an upsert-kv operation.
    ///
    /// KV has two indexes:
    /// - The primary index: `key -> (seq, meta(expire_time), value)`,
    /// - and a secondary expiration index: `(expire_time, seq) -> key`.
    ///
    /// Thus upsert a kv entry is done in two steps:
    /// update the primary index and optionally update the secondary index.
    #[fastrace::trace]
    async fn apply_upsert_kv(&mut self, upsert_kv: &UpsertKV) -> Result<AppliedState, io::Error> {
        debug!("apply_update_kv_cmd {}: {}", self.cmd_ctx, upsert_kv);

        let (prev, result) = self.upsert_kv(upsert_kv).await?;

        let st = Change::new(prev, result).into();
        Ok(st)
    }

    /// Toggle a state machine functional feature.
    #[fastrace::trace]
    fn apply_set_feature(&mut self, feature: &str, enable: bool) -> AppliedState {
        let prev = self.sm.with_sys_data(|sys_data| {
            let prev = sys_data.feature_enabled(feature);

            if enable {
                sys_data.features_mut().insert(feature.to_string());
            } else {
                sys_data.features_mut().remove(feature);
            }

            prev
        });

        info!(
            "apply_set_feature done: {} from {} to {}",
            feature, prev, enable
        );

        AppliedState::None
    }

    /// Update or insert a kv entry.
    ///
    /// If the input entry has expired, it performs a delete operation.
    /// The new record keeps the cascade fields of the record it replaces.
    pub(crate) async fn upsert_kv(
        &mut self,
        upsert_kv: &UpsertKV,
    ) -> Result<(Option<SeqV>, Option<SeqV>), io::Error> {
        let cascade = CascadeOverride::default();
        self.upsert_kv_with_cascade(upsert_kv, cascade).await
    }

    /// Like [`Self::upsert_kv()`], but stores the cascade fields that `cascade` sets.
    ///
    /// When the write changes the key's `owner_cascade_id`, it also moves the
    /// key's link: it deletes the link under the old id and writes one under the
    /// new id. Binding, rebinding, deleting and expiring a bound key all go
    /// through here.
    ///
    /// When the write removes a record that owns a cascade, it ends the
    /// cascade: see [`Self::clean_cascades()`].
    #[fastrace::trace]
    pub(crate) async fn upsert_kv_with_cascade(
        &mut self,
        upsert_kv: &UpsertKV,
        cascade: CascadeOverride,
    ) -> Result<(Option<SeqV>, Option<SeqV>), io::Error> {
        let (prev, result) = self.upsert_kv_record(upsert_kv, cascade).await?;

        let prev_owner = owner_cascade_id(&prev);
        let owner = owner_cascade_id(&result);

        if prev_owner != owner {
            if let Some(id) = prev_owner {
                let link = UpsertKV::delete(cascade::link_key(id, &upsert_kv.key));
                self.upsert_kv_record(&link, CascadeOverride::default())
                    .await?;
            }
            if let Some(id) = owner {
                let link = UpsertKV::update(cascade::link_key(id, &upsert_kv.key), b"");
                self.upsert_kv_record(&link, CascadeOverride::default())
                    .await?;
            }
        }

        if result.is_none() {
            if let Some(id) = cascade_id(&prev) {
                self.clean_cascades(id).await?;
            }
        }

        Ok((prev, result))
    }

    /// Ends the cascade `ended`: processes every link under its prefix with
    /// [`Self::clean_link()`].
    ///
    /// A deleted target that owns a cascade ends that cascade too. Each id is
    /// cleaned once, so chains and cycles of cascades end.
    async fn clean_cascades(&mut self, ended: u64) -> Result<(), io::Error> {
        let mut to_clean = vec![ended];
        let mut cleaned = BTreeSet::new();

        while let Some(id) = to_clean.pop() {
            let first_seen = cleaned.insert(id);
            if !first_seen {
                continue;
            }

            let prefix = cascade::cascade_prefix(id);
            let mut strm = self.list_kv_with_timing(&prefix).await?;
            let mut link_count = 0;
            let mut reads = TargetReads::default();
            while let Some((link_key, _link)) = strm.try_next().await? {
                let ended_by_target = self.clean_link(id, &link_key, &mut reads).await?;
                to_clean.extend(ended_by_target);
                link_count += 1;
            }
            drop(strm);

            if reads.count > 0 {
                let details = format!("{} targets of cascade {id}", reads.count);
                self.cmd_ctx.record_io("get", details, reads.time);
            }
            info!("cleaned cascade {id}: {link_count} links");
        }

        Ok(())
    }

    /// Deletes the target of a link of cascade `id` if the target is
    /// still bound to it, then deletes the link.
    ///
    /// A target bound to another cascade, or absent, is kept with a warning.
    /// Returns the cascade that the deleted target owns, if any. The read of
    /// the target is added to `reads`, not recorded on its own.
    async fn clean_link(
        &mut self,
        id: u64,
        link_key: &str,
        reads: &mut TargetReads,
    ) -> Result<Option<u64>, io::Error> {
        let mut ended = None;

        if let Some((_id, target_key)) = cascade::parse_link_key(link_key) {
            let start = Instant::now();
            let target = self.sm.get_maybe_expired_kv(target_key).await?;
            reads.count += 1;
            reads.time += start.elapsed();
            let target_owner = owner_cascade_id(&target);

            if target_owner == Some(id) {
                let delete = UpsertKV::delete(target_key);
                let (prev, _result) = self
                    .upsert_kv_record(&delete, CascadeOverride::default())
                    .await?;
                ended = cascade_id(&prev);
            } else {
                warn!("cascade {id} keeps target {target_key}: it is bound to {target_owner:?}");
            }
        } else {
            warn!("cascade {id} deletes invalid link key {link_key}");
        }

        let link = UpsertKV::delete(link_key);
        self.upsert_kv_record(&link, CascadeOverride::default())
            .await?;

        Ok(ended)
    }

    /// Writes one record and its expiration index, without touching links.
    async fn upsert_kv_record(
        &mut self,
        upsert_kv: &UpsertKV,
        cascade: CascadeOverride,
    ) -> Result<(Option<SeqV>, Option<SeqV>), io::Error> {
        debug!("upsert_kv {}: {}", self.cmd_ctx, upsert_kv);

        let (prev, result) = self
            .sm
            .upsert_kv_primary_index(upsert_kv, cascade, &self.cmd_ctx)
            .await?;

        self.sm
            .update_expire_index(&upsert_kv.key, &prev, &result)
            .await?;

        let prev = Into::<Option<SeqV>>::into(prev);
        let result = Into::<Option<SeqV>>::into(result);

        debug!(
            "applied UpsertKV {}: {}; prev: {:?}; result: {:?}",
            self.cmd_ctx, upsert_kv, prev, result
        );

        self.push_change(&upsert_kv.key, prev.clone(), result.clone());

        Ok((prev, result))
    }

    #[fastrace::trace]
    pub(crate) async fn apply_kv_transaction(
        &mut self,
        txn: &kv_transaction::Transaction,
    ) -> Result<AppliedState, io::Error> {
        debug!("apply_kv_transaction {}: {}", self.cmd_ctx, txn);

        for (i, branch) in txn.branches.iter().enumerate() {
            let matched = self.eval_predicate(&branch.predicate).await?;

            if matched {
                let mut responses = Vec::with_capacity(branch.operations.len());
                for op in &branch.operations {
                    let r = self.execute_op(op).await?;
                    responses.push(r);
                }

                return Ok(AppliedState::KvTransactionReply(kv_transaction::Reply {
                    executed_branch: Some(i as u32),
                    responses,
                }));
            }
        }

        Ok(AppliedState::KvTransactionReply(kv_transaction::Reply {
            executed_branch: None,
            responses: vec![],
        }))
    }

    fn eval_predicate<'x>(
        &'x mut self,
        pred: &'x kv_transaction::Predicate,
    ) -> BoxFuture<'x, Result<bool, io::Error>> {
        let fu = async move {
            match pred {
                kv_transaction::Predicate::And(children) => {
                    for child in children {
                        if !self.eval_predicate(child).await? {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
                kv_transaction::Predicate::Or(children) => {
                    for child in children {
                        if self.eval_predicate(child).await? {
                            return Ok(true);
                        }
                    }
                    // Empty OR returns true (vacuous truth); non-empty OR with no match is false.
                    Ok(children.is_empty())
                }
                kv_transaction::Predicate::Leaf(cond) => self.eval_condition(cond).await,
            }
        };

        Box::pin(fu)
    }

    #[fastrace::trace]
    async fn eval_condition(&self, cond: &kv_transaction::Condition) -> Result<bool, io::Error> {
        debug!("eval_condition: key={} cmp={:?}", cond.key, cond.op);

        let seqv = self.get_maybe_expired_kv_with_timing(&cond.key).await?;

        debug!(
            "eval_condition: key={} seq={} value={:?}",
            cond.key,
            seqv.seq(),
            seqv.value()
        );

        let positive = match &cond.target {
            kv_transaction::Operand::Seq(against_seq) => {
                Self::eval_compare(seqv.seq(), cond.op, *against_seq)
            }
            kv_transaction::Operand::Value(against_value) => {
                if let Some(stored) = seqv.value() {
                    Self::eval_compare(stored, cond.op, against_value)
                } else {
                    false
                }
            }
            kv_transaction::Operand::KeysWithPrefix(against_n) => {
                let against_n = *against_n;
                let mut strm = self.list_kv_with_timing(&cond.key).await?;
                // Stop counting once the count exceeds `against_n`: by then the comparison with
                // `against_n` is decided for every operator. The loop needs no item limit such
                // as `against_n + 1`, which overflows for `u64::MAX`, so that a build with
                // overflow checks panics, and may not fit the `usize` that `take()` takes on a
                // 32-bit target. For example, with 3 keys under the prefix, `Lt(u64::MAX)` reads
                // all 3 keys and holds, while `Eq(1)` stops after the second key and fails.
                let mut count: u64 = 0;
                while count <= against_n {
                    if strm.try_next().await?.is_none() {
                        break;
                    }
                    count += 1;
                }
                Self::eval_compare(count, cond.op, against_n)
            }
        };
        Ok(positive)
    }

    fn eval_compare<T>(left: T, op: kv_transaction::CompareOperator, right: T) -> bool
    where T: PartialOrd + PartialEq {
        match op {
            kv_transaction::CompareOperator::Eq => left == right,
            kv_transaction::CompareOperator::Ne => left != right,
            kv_transaction::CompareOperator::Lt => left < right,
            kv_transaction::CompareOperator::Le => left <= right,
            kv_transaction::CompareOperator::Gt => left > right,
            kv_transaction::CompareOperator::Ge => left >= right,
        }
    }

    #[fastrace::trace]
    async fn execute_op(
        &mut self,
        op: &kv_transaction::Operation,
    ) -> Result<OpResponse, io::Error> {
        debug!("{}: op={:?}", func_name!(), op);

        let resp = match op {
            kv_transaction::Operation::Get(op) => OpResponse::new(self.execute_get(op).await?),
            kv_transaction::Operation::Put(op) => OpResponse::new(self.execute_put(op).await?),
            kv_transaction::Operation::Delete(op) => {
                OpResponse::new(self.execute_delete(op).await?)
            }
            kv_transaction::Operation::DeleteByPrefix(op) => {
                OpResponse::new(self.execute_delete_by_prefix(op).await?)
            }
            kv_transaction::Operation::FetchIncreaseU64(op) => {
                OpResponse::new(self.execute_fetch_increase_u64(op).await?)
            }
            kv_transaction::Operation::PutSequential(op) => {
                OpResponse::new(self.execute_put_sequential(op).await?)
            }
            kv_transaction::Operation::PutCascadeKey(op) => {
                OpResponse::new(self.execute_put_cascade_key(op).await?)
            }
            kv_transaction::Operation::EnableCascade(op) => {
                OpResponse::new(self.execute_enable_cascade(op).await?)
            }
        };

        Ok(resp)
    }

    async fn execute_get(&self, op: &operation::Get) -> Result<op_response::Get, io::Error> {
        let sv = self.get_maybe_expired_kv_with_timing(&op.key).await?;

        Ok(op_response::Get {
            key: op.key.clone(),
            value: sv,
        })
    }

    async fn execute_put(&mut self, op: &operation::Put) -> Result<op_response::Put, io::Error> {
        let mut upsert =
            UpsertKV::update(op.key(), &op.payload.value).with(op.payload.to_meta_spec());

        if let Some(seq) = op.match_seq() {
            upsert = upsert.with(MatchSeq::Exact(seq));
        }

        let (prev, result) = self.upsert_kv(&upsert).await?;

        Ok(op_response::Put {
            key: op.key().to_string(),
            prev_value: prev,
            current: result,
        })
    }

    async fn execute_delete(
        &mut self,
        op: &operation::Delete,
    ) -> Result<op_response::Delete, io::Error> {
        let upsert = UpsertKV::delete(op.key());

        let upsert = if let Some(seq) = op.match_seq() {
            upsert.with(MatchSeq::Exact(seq))
        } else {
            upsert
        };

        let (prev, result) = self.upsert_kv(&upsert).await?;
        let is_deleted = prev.is_some() && result.is_none();

        Ok(op_response::Delete {
            key: op.key().to_string(),
            success: is_deleted,
            prev_value: prev,
        })
    }

    async fn execute_delete_by_prefix(
        &mut self,
        op: &operation::DeleteByPrefix,
    ) -> Result<op_response::DeleteByPrefix, io::Error> {
        let mut strm = self.list_kv_with_timing(&op.prefix).await?;

        let mut count = 0;
        while let Some((key, _seq_v)) = strm.try_next().await? {
            self.upsert_kv(&UpsertKV::delete(&key)).await?;
            count += 1;
        }

        Ok(op_response::DeleteByPrefix {
            prefix: op.prefix.clone(),
            count,
        })
    }

    async fn execute_fetch_increase_u64(
        &mut self,
        op: &operation::FetchIncreaseU64,
    ) -> Result<op_response::FetchIncreaseU64, io::Error> {
        let before_seqv = self.get_maybe_expired_kv_with_timing(op.key()).await?;

        let before_seq = before_seqv.seq();

        let before = if let Some(seqv) = &before_seqv {
            let bytes = &seqv.data;
            let u64_res: Result<u64, _> = serde_json::from_slice(bytes.as_slice());
            match u64_res {
                Ok(v) => v,
                Err(e) => {
                    warn!(
                        "fetch_increase_u64: failed to deserialize u64 value: {:?}, error: {}",
                        bytes, e
                    );
                    0
                }
            }
        } else {
            0
        };

        if let Some(match_seq) = op.match_seq() {
            if match_seq != before_seq {
                let response = op_response::FetchIncreaseU64::new_unchanged(
                    op.key(),
                    SeqV::new(before_seq, before),
                );
                return Ok(response);
            }
        }

        // First take max, then add delta
        let after = std::cmp::max(before, op.floor).saturating_add_signed(op.delta);

        let (_prev, result) = {
            let after_value = serde_json::to_vec(&after).expect("serialize u64 to json");
            let upsert = UpsertKV::update(op.key(), &after_value);
            self.upsert_kv(&upsert).await?
        };

        let response = op_response::FetchIncreaseU64::new(
            op.key(),
            SeqV::new(before_seq, before),
            SeqV::new(result.seq(), after),
        );

        Ok(response)
    }

    async fn execute_put_sequential(
        &mut self,
        op: &operation::PutSequential,
    ) -> Result<op_response::Put, io::Error> {
        // Step 0. Check the owner before the counter changes.

        let owner_id = match &op.owner {
            None => None,
            Some(owner) => {
                let Some(id) = self.owner_cascade_id_to_bind(owner).await? else {
                    return Ok(op_response::Put {
                        key: String::new(),
                        prev_value: None,
                        current: None,
                    });
                };
                Some(id)
            }
        };

        // Step 1. Get next sequence number

        let fetch_op = operation::FetchIncreaseU64 {
            target: operation::KeyLookup::just(&op.sequence_key),
            delta: 1,
            floor: 0,
        };

        let fetch_response = self.execute_fetch_increase_u64(&fetch_op).await?;
        let next_seq = fetch_response.before;

        let key = op.build_key(next_seq);

        // Step 2. Insert the key

        let upsert = UpsertKV::update(&key, &op.payload.value).with(op.payload.to_meta_spec());

        let (prev, result) = match owner_id {
            None => self.upsert_kv(&upsert).await?,
            Some(owner_id) => {
                let owner_key = op.owner.as_ref().map(|o| o.key.as_str());
                if owner_key == Some(key.as_str()) {
                    // Only a reset counter can generate a key that exists.
                    warn!("{}: generated key is its owner: {}", func_name!(), key);
                    let prev = self.get_maybe_expired_kv_with_timing(&key).await?;
                    return Ok(put_response_unchanged(&key, prev));
                }
                let cascade = CascadeOverride {
                    cascade_id: None,
                    owner_cascade_id: Some(owner_id),
                };
                self.upsert_kv_with_cascade(&upsert, cascade).await?
            }
        };

        Ok(op_response::Put {
            key,
            prev_value: prev,
            current: result,
        })
    }

    /// Returns the cascade id of `owner` if a key can be bound to it: the owner
    /// exists, its key is not empty, its seq matches, and it holds a `cascade_id`.
    ///
    /// `PutCascadeKey` and `PutSequential` with an owner bind through it.
    async fn owner_cascade_id_to_bind(
        &self,
        owner: &operation::KeyLookup,
    ) -> Result<Option<u64>, io::Error> {
        if owner.key.is_empty() {
            warn!("{}: empty owner key", func_name!());
            return Ok(None);
        }

        let owner_seq_v = self.get_maybe_expired_kv_with_timing(&owner.key).await?;
        let Some(seq_v) = &owner_seq_v else {
            return Ok(None);
        };
        if owner.match_seq.is_some_and(|s| s != seq_v.seq) {
            return Ok(None);
        }
        Ok(cascade_id(&owner_seq_v))
    }

    /// Assign a cascade id to an existing owner key; see [`operation::EnableCascade`].
    ///
    /// The owner is rewritten with its value and expiration unchanged, and the
    /// new id is the seq this rewrite takes. An owner that already has an id
    /// keeps it: a new id would leave the keys bound to the old one unowned.
    async fn execute_enable_cascade(
        &mut self,
        op: &operation::EnableCascade,
    ) -> Result<op_response::Put, io::Error> {
        let key = op.key();
        let prev = self.get_maybe_expired_kv_with_timing(key).await?;

        if key.is_empty() {
            warn!("{}: owner key is empty: {}", func_name!(), op);
            return Ok(put_response_unchanged(key, prev));
        }

        let Some(owner) = &prev else {
            return Ok(put_response_unchanged(key, prev));
        };
        if op.owner.match_seq.is_some_and(|s| s != owner.seq) {
            return Ok(put_response_unchanged(key, prev));
        }
        if cascade_id(&prev).is_some() {
            return Ok(put_response_unchanged(key, prev));
        }

        // Writing the owner takes the next seq, which no other write can take
        // first: an apply holds the state machine exclusively.
        let curr_seq = self.sm.with_sys_data(|s| s.curr_seq());
        let new_cascade_id = curr_seq.checked_add(1).ok_or_else(|| {
            let msg = format!("seq overflow when enabling cascade on key: {key}");
            io::Error::new(io::ErrorKind::InvalidData, msg)
        })?;

        let expire_at = owner.meta.as_ref().and_then(|m| m.expire_at);
        let upsert = UpsertKV::update(key, &owner.data)
            .with(MatchSeq::Exact(owner.seq))
            .with(MetaSpec::new(expire_at, None));
        let cascade = CascadeOverride {
            cascade_id: Some(new_cascade_id),
            owner_cascade_id: None,
        };

        let (prev, result) = self.upsert_kv_with_cascade(&upsert, cascade).await?;

        if result.seq() != new_cascade_id {
            let msg = format!(
                "EnableCascade on key {key}: cascade_id {new_cascade_id} != new seq {}",
                result.seq()
            );
            return Err(io::Error::new(io::ErrorKind::InvalidData, msg));
        }

        Ok(op_response::Put {
            key: key.to_string(),
            prev_value: prev,
            current: result,
        })
    }

    /// Write a target key bound to an owner; see [`operation::PutCascadeKey`].
    ///
    /// The owner is only read, so binding keys never changes its seq.
    async fn execute_put_cascade_key(
        &mut self,
        op: &operation::PutCascadeKey,
    ) -> Result<op_response::Put, io::Error> {
        let key = op.key();
        let prev = self.get_maybe_expired_kv_with_timing(key).await?;

        let owner_key = &op.owner.key;
        if key.is_empty() || owner_key.is_empty() || key == owner_key {
            warn!("{}: invalid target or owner: {}", func_name!(), op);
            return Ok(put_response_unchanged(key, prev));
        }

        if op.target.match_seq.is_some_and(|s| s != prev.seq()) {
            return Ok(put_response_unchanged(key, prev));
        }

        let Some(owner_id) = self.owner_cascade_id_to_bind(&op.owner).await? else {
            return Ok(put_response_unchanged(key, prev));
        };

        let upsert = UpsertKV::update(key, &op.payload.value).with(op.payload.to_meta_spec());
        let cascade = CascadeOverride {
            cascade_id: None,
            owner_cascade_id: Some(owner_id),
        };

        let (prev, result) = self.upsert_kv_with_cascade(&upsert, cascade).await?;

        Ok(op_response::Put {
            key: key.to_string(),
            prev_value: prev,
            current: result,
        })
    }

    /// Before applying, list expired keys to clean.
    ///
    /// All expired keys will be removed before applying a log.
    /// This is different from the sled based implementation.
    #[fastrace::trace]
    pub(crate) async fn clean_expired_kvs(&mut self, log_time_ms: u64) -> Result<(), io::Error> {
        if log_time_ms == 0 {
            return Ok(());
        }

        debug!(
            "to clean expired kvs, log_time_ts: {}",
            Duration::from_millis(log_time_ms).display_unix_timestamp_short()
        );

        let to_clean = {
            let _timer = self.cmd_ctx.start_io_timer("expire_scan", "expired_keys");
            let mut to_clean = vec![];
            let strm = self.sm.list_expire_index(log_time_ms).await?;

            // Save the log time for next cleaning.
            // Avoid listing tombstone records.
            self.sm
                .set_cleanup_start_timestamp(Duration::from_millis(log_time_ms));

            {
                let mut strm = std::pin::pin!(strm);
                while let Some((expire_key, key)) = strm.try_next().await? {
                    if !expire_key.is_expired(log_time_ms) {
                        break;
                    }

                    to_clean.push((expire_key, key));
                }
            }

            to_clean
        };

        for (expire_key, key) in to_clean {
            let upsert = UpsertKV::delete(key);
            self.upsert_kv(&upsert).await?;
            info!("clean expired: {} {expire_key}", upsert.key);
        }

        Ok(())
    }

    /// Push a **change** that is applied to `key`.
    ///
    /// It does nothing if `prev == result`
    pub fn push_change(&mut self, key: impl ToString, prev: Option<SeqV>, result: Option<SeqV>) {
        if prev == result {
            return;
        }

        self.changes.push((key.to_string(), prev, result))
    }

    /// Get KV with I/O timing tracking.
    ///
    /// Does not check expiration - may return expired entries.
    async fn get_maybe_expired_kv_with_timing(&self, key: &str) -> Result<Option<SeqV>, io::Error> {
        let _timer = self.cmd_ctx.start_io_timer("get", key);
        self.sm.get_maybe_expired_kv(key).await
    }

    /// List KV, recording the time to open the list and read its items.
    async fn list_kv_with_timing(&self, prefix: &str) -> io::Result<TimedList> {
        TimedList::open(&self.cmd_ctx, prefix, self.sm.list_kv(prefix)).await
    }

    /// Retrieve the proposing time from a raft-log.
    ///
    /// Only `Normal` log has a time embedded.
    #[fastrace::trace]
    fn get_log_time(entry: &Entry) -> u64 {
        match &entry.payload {
            EntryPayload::Normal(data) => match data.time_ms {
                None => {
                    error!(
                        "log has no time: {}, treat every entry with non-none `expire` as timed out",
                        entry
                    );
                    0
                }
                Some(ms) => {
                    debug!(
                        "apply: raft-log time: {}",
                        Duration::from_millis(ms).display_unix_timestamp_short()
                    );
                    ms
                }
            },
            _ => 0,
        }
    }
}

/// The response of a cascade op that writes nothing: `current` is `prev`.
fn put_response_unchanged(key: &str, prev: Option<SeqV>) -> op_response::Put {
    op_response::Put {
        key: key.to_string(),
        prev_value: prev.clone(),
        current: prev,
    }
}

/// The cascade id that the record owns, if any.
/// The target reads of one ended cascade, recorded as one I/O entry: an entry
/// per target would make the log line of the apply list every target.
#[derive(Default)]
struct TargetReads {
    count: u64,
    time: Duration,
}

fn cascade_id(seq_v: &Option<SeqV>) -> Option<u64> {
    seq_v.as_ref()?.meta.as_ref()?.cascade_id()
}

/// The cascade id of the owner that the record is bound to, if any.
fn owner_cascade_id(seq_v: &Option<SeqV>) -> Option<u64> {
    seq_v.as_ref()?.meta.as_ref()?.owner_cascade_id()
}
