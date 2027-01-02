use std::{collections::BTreeSet, path::PathBuf, sync::Mutex};

use async_trait::async_trait;
use entorhinal_core::{
    computer_replacement::KeptRejoinPlan,
    hub_join::{JoinPlan, PendingJoin},
    hub_store::HubEpochSource,
};
use serde_json::json;

use super::*;
use crate::{
    fleet_record::SealedBody,
    hub_join::{self, timing::Steps, JoinKeys, Sealed, Target},
};

struct PreviewVault {
    keys: Arc<dyn JoinKeys>,
    fleet: String,
    /// The selected fleet's epochs the vault held at its last key-status
    /// check. Replay opens only these, so a record sealed with any other
    /// epoch waits as `join_keys_pending` until the keys are fetched and this
    /// set refreshed.
    held: Mutex<BTreeSet<u64>>,
}

impl PreviewVault {
    fn hold(&self, held: &[u64]) {
        *self.held.lock().unwrap() = held.iter().copied().collect();
    }
}

#[async_trait]
impl EpochVault for PreviewVault {
    async fn seal(&self, _aad: &[u8], _plaintext: &[u8]) -> Result<SealedBody, HandlerError> {
        Err(HandlerError::new(
            "hub_not_ready",
            "a join preview cannot seal records",
        ))
    }

    async fn open(&self, aad: &[u8], body: &SealedBody) -> Result<Vec<u8>, HandlerError> {
        let held = self.held.lock().unwrap().contains(&body.epoch());
        if !held {
            return Err(hub_join::keys_pending());
        }
        self.keys
            .open(&self.fleet, body.epoch(), Sealed { aad, body })
            .await
            .map_err(hub_join::scoped_refusal)
    }
}

pub(crate) struct Scratch(PathBuf);

impl Scratch {
    pub(crate) fn open(store: &RegistryStore) -> Result<(Self, RegistryStore), HandlerError> {
        let name = format!("hub-join-{}", hub_write::new_op_id()?);
        let dir = store.store_folder().join(&name);
        std::fs::create_dir(&dir)
            .map_err(|error| HandlerError::new("storage_error", error.to_string()))?;
        let scratch = Self(dir);
        let copy = store.open_hub_join_preview(&scratch.0.join("store.db"))?;
        Ok((scratch, copy))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        remove_scratch(&self.0);
    }
}

/// Delete a scratch folder, logging a failure instead of hiding it. On
/// Windows the delete fails while any handle to the copied store is open, so
/// callers drop every store clone before the `Scratch` that owns the folder.
fn remove_scratch(dir: &std::path::Path) {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => tracing::warn!(
            target: "identity_log",
            path = %dir.display(),
            %error,
            "could not delete a hub join scratch copy of the store"
        ),
    }
}

/// Delete `hub-join-*` scratch folders a stopped process left in the store
/// folder. Each is a full copy of the store, roots and approvals included.
pub(crate) fn remove_leftover_scratch(folder: &std::path::Path) {
    let entries = match std::fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(target: "identity_log", path = %folder.display(), %error, "could not list the store folder for hub join scratch copies");
            return;
        }
    };
    for entry in entries.flatten() {
        let leftover = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("hub-join-"))
            && entry.file_type().is_ok_and(|kind| kind.is_dir());
        if leftover {
            remove_scratch(&entry.path());
        }
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    /// Replay the current hub stream (`1..=head`) into a disposable scratch copy
    /// before clearing local state for a kept-computer rejoin. Returns the
    /// verified `last_applied_position` only when the snapshot, every trailing
    /// entry, optional fleet-origin check, and full journal `verify()` succeed.
    pub(crate) async fn verify_kept_rejoin_preview(
        &self,
        plan: &KeptRejoinPlan,
        deadline: Instant,
    ) -> Result<i64, HandlerError> {
        let (scratch, copy) = self
            .sql
            .copy(deadline, "kept_rejoin_preview_open", Scratch::open)
            .await?;
        let scratch_slot = Arc::new(Mutex::new(Some(copy.clone())));
        let sql = self.sql.for_scratch(&scratch_slot);
        let verified = async {
            let isolated = Arc::new(
                IdentityLog::new(
                    sql.clone(),
                    Arc::default(),
                    Arc::default(),
                    Arc::default(),
                    self.box_id.clone(),
                    0,
                    Link {
                        transport: self.link.transport.clone(),
                        trust: self.link.trust.clone(),
                        signer: self.link.signer.clone(),
                        peers: self.link.peers.clone(),
                        vault: self.link.vault.clone(),
                    },
                )
                .with_permission_recovery(self.permission_recovery.clone()),
            );
            let head = isolated.log_head(deadline).await?;
            if head == 0 {
                return Err(crate::hub_switch::waiting());
            }
            if !Box::pin(crate::hub_switch::snapshot::transfer(
                &isolated, None, deadline,
            ))
            .await?
            {
                return Err(crate::hub_switch::waiting());
            }
            if plan.same_key {
                if let Some(expected) = plan.expected_first_entry_id.as_deref() {
                    let preview_first = sql
                        .run(deadline, "kept_rejoin_preview_first_entry", |store| {
                            Ok(store.first_hub_log_entry_id()?)
                        })
                        .await?;
                    if preview_first.as_deref() != Some(expected) {
                        return Err(HandlerError::new(
                            "hub_migration_mismatch",
                            "hub identity log does not match this computer's previous fleet",
                        ));
                    }
                }
            }
            let (base, applied) = sql
                .run(deadline, "kept_rejoin_preview_cursor", |store| {
                    Ok((
                        store
                            .hub_log_base()?
                            .ok_or_else(crate::hub_switch::waiting)?,
                        store.identity_log_status()?.last_applied_position,
                    ))
                })
                .await?;
            let mut tail = Tail {
                permission_recovery: isolated.permission_recovery.clone(),
                link: isolated.link.clone(),
                sql: sql.clone(),
                health: isolated.health.clone(),
                commits: isolated.commits.clone(),
                base,
                applied,
                snapshot: Snapshot::default(),
                membership: isolated.membership.clone(),
                writer: isolated.writer.clone(),
                connected_head: Some(head),
                observed_head: Some(head),
                compared_hub: None,
                epoch: None,
                highest_epoch: None,
                linked: Arc::default(),
            };
            tail.backfill().await?;
            for sequence in tail.sequence() + 1..=head {
                let bytes = tail
                    .link
                    .transport
                    .log_entry(sequence, deadline)
                    .await?
                    .ok_or_else(crate::hub_switch::waiting)?;
                Box::pin(tail.apply(LogDelivery { sequence, bytes })).await?;
            }
            let (verify, final_position) = sql
                .run(deadline, "kept_rejoin_preview_verify", |store| {
                    let verify = store.verify()?;
                    let applied = store.identity_log_status()?.last_applied_position;
                    Ok((verify, applied))
                })
                .await?;
            if !verify.ok {
                return Err(HandlerError::new(
                    "hub_migration_mismatch",
                    "hub rejoin preview failed registry verification",
                ));
            }
            Ok(final_position)
        }
        .await;
        // Close every handle to the scratch store before removing its folder.
        drop(copy);
        scratch_slot.lock().unwrap().take();
        drop(scratch);
        verified
    }

    pub(crate) async fn continue_join(
        &self,
        runtime: &crate::hub_switch::Runtime,
        pending: PendingJoin,
        deadline: Instant,
        timings: &mut Steps,
    ) -> Result<Value, HandlerError> {
        let movement = &runtime.health.hub.movement;
        let _join = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| hub_join::unavailable())?;
        let sql = &runtime.sql;
        let Some(saved) = sql
            .run(deadline, "pending_hub_join", |s| {
                if s.hub_leave_reserved()? || s.hub_own_start_held()? {
                    return Err(crate::hub_leave::held());
                }
                Ok(s.pending_hub_join()?)
            })
            .await?
        else {
            return sql
                .run(deadline, "hub_join_result", |s| {
                    Ok(s.hub_join_result()?
                        .ok_or_else(hub_join::changed)?
                        .id_changes)
                })
                .await;
        };
        if saved.hub_id != pending.hub_id
            || saved.fleet_id != pending.fleet_id
            || saved.join_id != pending.join_id
        {
            return Err(hub_join::changed());
        }
        self.log_head(deadline).await?;
        let connection = movement.connection();
        let hub = match connection.hub {
            Some(hub) if hub.id == saved.hub_id => hub,
            // The operator pointed the bus at another hub. Waiting cannot
            // change that, so the background resume stops until they switch
            // back, apply again, or cancel a join still at checkpoint 0.
            Some(_) if !connection.moving => return Err(hub_join::hub_replaced()),
            _ => return Err(hub_join::unavailable()),
        };
        let first = self
            .link
            .transport
            .log_entry(1, deadline)
            .await?
            .ok_or_else(hub_join::unavailable)?;
        if install_hub::fleet_id(&first).as_deref() != Some(saved.fleet_id.as_str()) {
            return Err(hub_join::changed());
        }
        let keys = movement.join_keys.get();
        let plan: JoinPlan = serde_json::from_value(saved.plan).map_err(crate::invalid_params)?;
        let digest = plan.report["report_digest"]
            .as_str()
            .ok_or_else(hub_join::changed)?;
        let mut step = saved.step;
        movement.join_applying.store(true, Ordering::Release);
        movement.join_fetch.lock().await.stop().await;
        runtime.stop_for_join().await;
        let target = Target {
            hub,
            fleet: saved.fleet_id.clone(),
            old_fleet: saved.old_fleet_id.clone(),
        };
        if step == 0 {
            // A Fonso may have been archived on this computer while the
            // confirmed join waited here. Nothing has changed yet, so refuse
            // before touching the vault or the registry.
            let own_box = self.box_id.to_string();
            sql.run(deadline, "hub_join_archived_agents", move |s| {
                Ok(s.capture_hub_join(true)?
                    .require_no_locally_archived_agents(&own_box)?)
            })
            .await?;
            // After a restart nothing in this process has named the vault's
            // current fleet; the saved plan knows it, so adoption can name it
            // if the vault answers `fleet_unnamed`.
            keys.remember_current(&saved.old_fleet_id);
            Steps::measure(
                &mut timings.keys,
                Box::pin(self.ensure_join_keys(&target, deadline)),
            )
            .await?;
            Steps::measure(&mut timings.adoption, keys.adopt(&saved.fleet_id))
                .await
                .map_err(hub_join::scoped_refusal)?;
            advance(sql, deadline, &mut step).await?;
        }
        if step == 1 {
            let health = runtime.health.clone();
            sql.apply(deadline, "reset_for_hub_join", move |s| {
                s.reset_for_hub_join(1, 2)?;
                health.catalog.refresh_default_install_failures(s);
                Ok(())
            })
            .await?;
            step = 2;
        }
        if step == 2 {
            movement.set_join_target(Some(target.clone()))?;
            Steps::measure(
                &mut timings.replay,
                Box::pin(self.replay_join(sql.clone(), &target, deadline, false)),
            )
            .await
            .map_err(hub_join::log_cache::report_error)?;
            let health = runtime.health.clone();
            sql.run(deadline, "refresh default install failures", move |store| {
                health.catalog.refresh_default_install_failures(store);
                Ok(())
            })
            .await?;
            advance(sql, deadline, &mut step).await?;
        }
        let base = sql
            .run(deadline, "hub_join_base", |s| {
                s.hub_log_base()?.ok_or_else(hub_join::unavailable)
            })
            .await?;
        runtime.health.hub.finish_move(saved.hub_id.clone());
        movement.set_join_target(None)?;
        let log = Arc::new(
            IdentityLog::new(
                runtime.sql.clone(),
                runtime.health.clone(),
                runtime.writer.clone(),
                runtime.commits.clone(),
                self.box_id.clone(),
                base,
                Link {
                    transport: self.link.transport.clone(),
                    trust: self.link.trust.clone(),
                    signer: self.link.signer.clone(),
                    vault: self.link.vault.clone(),
                    peers: self.link.peers.clone(),
                },
            )
            .with_permission_recovery(runtime.permission_recovery.clone()),
        );
        Steps::measure(&mut timings.first_tail, async {
            let tail = log.start_installed_tail(deadline).await?;
            *runtime.tail.lock().unwrap() = Some(tail);
            *runtime.shared.lock().unwrap() = Some(log.clone());
            log.wait_join_barrier(deadline).await
        })
        .await?;
        Steps::measure(&mut timings.own_entries, async {
            for (index, original) in plan.writes.iter().enumerate() {
                let index = index as i64 + 3;
                if step != index {
                    continue;
                }
                log.require_join_hub(&saved.hub_id)?;
                Box::pin(log.append_join_record(original.clone(), digest, index, deadline)).await?;
                advance(sql, deadline, &mut step).await?;
            }
            Ok::<_, HandlerError>(())
        })
        .await?;
        let roots_step = plan.writes.len() as i64 + 3;
        if step == roots_step {
            let now = (runtime.clock)();
            let plan: JoinPlan =
                serde_json::from_value(json!(plan)).map_err(crate::invalid_params)?;
            sql.apply(deadline, "apply_hub_join_roots", move |s| {
                Ok(s.apply_hub_join_roots(&plan, now, roots_step, roots_step + 1)?)
            })
            .await?;
            step += 1;
        }
        Steps::measure(&mut timings.residence, async {
            for (index, agent) in plan.claims.iter().enumerate() {
                if step != roots_step + index as i64 + 1 {
                    continue;
                }
                log.require_join_hub(&saved.hub_id)?;
                Box::pin(log.claim_joined(&plan, agent, digest, deadline)).await?;
                advance(sql, deadline, &mut step).await?;
            }
            Ok::<_, HandlerError>(())
        })
        .await?;
        if step == roots_step + plan.claims.len() as i64 + 1 {
            JoinKeys::drop(keys.as_ref(), &saved.old_fleet_id)
                .await
                .map_err(hub_join::scoped_refusal)?;
            advance(sql, deadline, &mut step).await?;
        }
        // A record renamed during apply is saved in the pending plan, so the
        // result is read from there rather than from the plan loaded above.
        let latest = sql
            .run(deadline, "pending_hub_join", |s| Ok(s.pending_hub_join()?))
            .await?
            .ok_or_else(hub_join::changed)?;
        let latest: JoinPlan =
            serde_json::from_value(latest.plan).map_err(crate::invalid_params)?;
        let changes = json!(latest.id_changes);
        let returned = changes.clone();
        let mut report = latest.report;
        report["state"] = "done".into();
        let now = (runtime.clock)();
        sql.apply(deadline, "finish_hub_join", move |s| {
            Ok(s.finish_hub_join(step, &report, &changes, now)?)
        })
        .await?;
        movement.join_applying.store(false, Ordering::Release);
        movement.join_changes.fetch_add(1, Ordering::Release);
        runtime.commits.notify_waiters();
        Ok(returned)
    }

    fn require_join_hub(&self, hub: &str) -> Result<(), HandlerError> {
        let state = self.health.hub.movement.connection();
        if state.moving || state.hub.as_ref().map(|h| h.id.as_str()) != Some(hub) {
            return Err(hub_join::unavailable());
        }
        Ok(())
    }

    /// Make sure the vault holds the selected fleet's keys through the epoch
    /// that fleet has committed now, not only through the one it had at
    /// review. The key fetch runs again for the saved target: it reads the
    /// verified epoch register and asks a fleet member for any missing keys.
    /// Apply runs this before adoption, and again whenever the replay after
    /// adoption meets a record sealed with an epoch the vault lacks. Without
    /// this, a key change in the selected fleet after the review would leave
    /// the replay waiting for a key after the old registry was already reset.
    /// After adoption the selected fleet is the vault's current fleet, and the
    /// same import adds the key to it.
    async fn ensure_join_keys(
        &self,
        target: &Target,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let movement = &self.health.hub.movement;
        // After a restart the target is known only from the saved plan.
        let mut fetch = timeout_at(deadline, movement.join_fetch.lock())
            .await
            .map_err(|_| hub_join::unavailable())?;
        movement.set_join_target(Some(target.clone()))?;
        // Start a new fetch so that no readiness from before a key change is
        // reused.
        fetch.stop().await;
        let result = async {
            loop {
                let status = fetch
                    .start(
                        target,
                        self.membership.own_box(),
                        &self.health,
                        &self.sql,
                        &self.link,
                    )
                    .await;
                match status {
                    Err(error) if error.code == "join_keys_pending" => {}
                    other => return other,
                }
                if timeout_at(
                    deadline,
                    tokio::time::sleep(std::time::Duration::from_millis(100)),
                )
                .await
                .is_err()
                {
                    return Err(hub_join::keys_pending());
                }
            }
        }
        .await;
        fetch.stop().await;
        result
    }

    async fn wait_join_barrier(&self, deadline: Instant) -> Result<(), HandlerError> {
        loop {
            let mut commits = std::pin::pin!(self.commits.notified());
            commits.as_mut().enable();
            if self.membership_ready() {
                return Ok(());
            }
            if matches!(self.health.log_state.load(Ordering::Acquire), 4..=6) {
                return Err(HandlerError::new(
                    "identity_log_stalled",
                    "hub identity-log tail has stopped",
                ));
            }
            timeout_at(deadline, commits)
                .await
                .map_err(|_| hub_join::unavailable())?;
        }
    }

    /// Publish one saved join record. Before each new attempt the record is
    /// prepared against this store, which has applied the fleet's log through
    /// `expected`: a name taken since the review is renamed and saved in the
    /// plan, and a record any member would refuse stops the join instead of
    /// stopping every member's log reader. An attempt that already exists is
    /// left to its saved write, so a retry after the record landed settles to
    /// that record rather than publishing a second one with new claim numbers.
    async fn append_join_record(
        &self,
        saved: Value,
        digest: &str,
        index: i64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let expected = self.log_head(deadline).await?;
        wait_for_applied(self, expected, deadline).await?;
        let episode = self.writer_episode(deadline).await?;
        let key = format!("hub.join:{digest}:write:{index}");
        let author = self.box_id.to_string();
        let body = {
            let (key, author) = (key.clone(), author.clone());
            self.sql
                .run(deadline, "prepare_hub_join_record", move |store| {
                    if store.hub_attempt(&key)?.is_some() {
                        return Ok(saved);
                    }
                    Ok(store.prepare_hub_join_record(index, &author, &saved)?)
                })
                .await?
        };
        let landed = self
            .append(
                PlannedAppend {
                    request_key: &key,
                    params_digest: digest,
                    expected,
                    writer_ep: episode,
                    body,
                },
                move |store, body| {
                    Ok(Replanned::Body(
                        store.prepare_hub_join_record(index, &author, body)?,
                    ))
                },
                deadline,
            )
            .await?;
        wait_for_applied(
            self,
            landed.position.ok_or_else(hub_join::unavailable)?,
            deadline,
        )
        .await
    }

    /// Claim residence in the selected fleet for an agent this computer holds.
    /// A new agent has no record there yet. An agent returning to a fleet it
    /// was carried out of has one: the claim then follows that record's
    /// revision with the next generation, taking it over from this computer's
    /// own earlier episode or from a computer that is no longer a member. An
    /// archive record is never followed: claiming over it would make the
    /// archive unrestorable, so the join stops until the agent is restored.
    async fn claim_joined(
        &self,
        plan: &JoinPlan,
        agent: &str,
        digest: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let head = self.log_head(deadline).await?;
        wait_for_applied(self, head, deadline).await?;
        let writer = self.box_id.to_string();
        let writer_ep = self.writer_episode(deadline).await?;
        let request_key = format!("hub.join:{digest}:claim:{agent}");
        let key = format!("residence.{agent}");
        let attempted = {
            let request_key = request_key.clone();
            self.sql
                .run(deadline, "hub_attempt", move |store| {
                    Ok(store.hub_attempt(&request_key)?.is_some())
                })
                .await?
        };
        // An existing attempt settles with its saved write, so its step is
        // not rebuilt from the current record.
        let (expected, generation, forced) = match self.kv_fence_entry(&key, deadline).await? {
            _ if attempted => (0, 1, false),
            None => (0, 1, false),
            Some(entry) => {
                let held = || {
                    HandlerError::new(
                        "join_agent_held_in_fleet",
                        format!("Fonso {agent} already lives on one of the computers you want to sync with."),
                    )
                };
                let bytes = entry.value.ok_or_else(held)?;
                let prior = self
                    .verify_kv(
                        &key,
                        &bytes,
                        crate::hub_membership::Sight::FirstOrAfterGap,
                        deadline,
                    )
                    .await?
                    .body;
                let episode = prior["holder_ep"].as_u64().unwrap_or_default();
                let generation = prior["gen"]
                    .as_i64()
                    .and_then(|gen| gen.checked_add(1))
                    .ok_or_else(|| HandlerError::new("record_invalid", "residence generation"))?;
                match prior["holder"].as_str() {
                    Some(holder) if holder == writer && episode == writer_ep => return Ok(()),
                    Some(holder) => {
                        let applied = self.applied_sequence(deadline).await?;
                        if holder != writer
                            && self.current_member_episode(holder, applied) == Some(episode)
                        {
                            return Err(held());
                        }
                        // The holder's episode is closed: a forced take is
                        // the record members accept over it.
                        (entry.revision, generation, true)
                    }
                    None if prior["holder"]["kind"] == "archive" => {
                        return Err(plan.archived_in_fleet(&[agent.to_owned()]).into());
                    }
                    None => {
                        return Err(HandlerError::new(
                            "record_invalid",
                            "invalid residence holder",
                        ));
                    }
                }
            }
        };
        self.write_residence(&hub_write::Request { request_key: &request_key, params_digest: digest, writer: &writer, writer_ep }, &Step {
            name: "join_claim".into(), key, expected,
            payload: Payload::Record { kind: "residence".into(), snapshot_id: None,
                body: json!({"v":1,"holder":writer,"holder_ep":writer_ep,"gen":generation,"writer":writer,"forced":forced}),
            },
        }, None, None, deadline).await?;
        Ok(())
    }

    pub(super) async fn review_join(
        &self,
        target: &Target,
        now: i64,
        deadline: Instant,
    ) -> Result<JoinPlan, HandlerError> {
        timeout_at(deadline, self.health.hub.movement.join_fetch.lock())
            .await
            .map_err(|_| hub_join::unavailable())?
            .start(
                target,
                self.membership.own_box(),
                &self.health,
                &self.sql,
                &self.link,
            )
            .await?;
        let (scratch, store, own, name) = self
            .sql
            .copy(deadline, "hub_join_preview", |store| {
                store.require_hub_join_settled()?;
                let own = store.capture_hub_join(true)?;
                let name = store.node_self()?.display_name;
                let (scratch, copy) = Scratch::open(store)?;
                Ok((scratch, copy, own, name))
            })
            .await?;
        let box_id = self.box_id.to_string();
        let scratch_slot = Arc::new(Mutex::new(Some(store.clone())));
        let sql = self.sql.for_scratch(&scratch_slot);
        let reviewed = async move {
            let preview = Box::pin(self.replay_join(sql, target, deadline, true)).await?;
            let fleet = store.capture_hub_join(false)?;
            // Close this handle now; the slot keeps the copy open for the
            // residence check below.
            drop(store);
            let plan = JoinPlan::build(
                &target.hub.id,
                own,
                fleet,
                &box_id,
                name.as_deref().unwrap_or(&box_id),
                now,
            )?;
            Box::pin(preview.require_claims_not_archived(target, &plan, deadline)).await?;
            Box::pin(preview.require_join_shared_ops(target, &plan, deadline)).await?;
            Ok(plan)
        }
        .await;
        // Close every handle to the copy before its folder is deleted.
        scratch_slot.lock().unwrap().take();
        drop(scratch);
        reviewed
    }

    /// Refuse a reviewed plan that would claim an agent the selected fleet
    /// holds in an archive. Called on the log that replayed the selected fleet
    /// for the review: only that log knows the fleet's members and can open its
    /// records, because this computer's own log still follows the old fleet.
    /// Reads through `seed_session` pinned to `target.hub` rather than
    /// `Transport::kv_fence_entry`, because `Hub::kv_fence_entry` enforces
    /// `require_bucket()` and refuses while `join_target` is set.
    async fn require_claims_not_archived(
        &self,
        target: &Target,
        plan: &JoinPlan,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        if plan.claims.is_empty() {
            return Ok(());
        }
        let session = self
            .link
            .transport
            .seed_session(deadline)
            .await?
            .ok_or_else(hub_join::unavailable)?;
        if session.hub.as_ref() != Some(&target.hub) {
            return Err(hub_join::changed());
        }
        let mut archived = Vec::new();
        for agent in &plan.claims {
            let key = format!("residence.{agent}");
            let Some(bytes) = session
                .kv_fence_entry(&key, deadline)
                .await?
                .and_then(|entry| entry.value)
            else {
                continue;
            };
            let prior = self
                .verify_kv(
                    &key,
                    &bytes,
                    crate::hub_membership::Sight::FirstOrAfterGap,
                    deadline,
                )
                .await?
                .body;
            if prior["holder"]["kind"] == "archive" {
                archived.push(agent.clone());
            }
        }
        if archived.is_empty() {
            Ok(())
        } else {
            Err(plan.archived_in_fleet(&archived).into())
        }
    }

    /// Refuse a reviewed plan during preview (before adopting keys or wiping
    /// the local store) if any carried write requires a shared operation that a
    /// joined member of the selected fleet does not advertise.
    async fn require_join_shared_ops(
        &self,
        target: &Target,
        plan: &JoinPlan,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let mut required = Vec::new();
        for record in &plan.writes {
            for op in Self::required_shared_ops_for_body(record)? {
                if !required.contains(&op) {
                    required.push(op);
                }
            }
        }
        if required.is_empty() {
            return Ok(());
        }
        let session = self
            .link
            .transport
            .seed_session(deadline)
            .await?
            .ok_or_else(hub_join::unavailable)?;
        if session.hub.as_ref() != Some(&target.hub) {
            return Err(hub_join::changed());
        }
        let applied = self.applied_sequence(deadline).await?;
        for op in required {
            let session = &session;
            self.require_members_shared_op_with(
                op,
                applied,
                true,
                |key| async move { session.kv_fence_entry(&key, deadline).await },
                deadline,
            )
            .await?;
        }
        Ok(())
    }

    /// Replay the selected fleet's log into `sql`. Returns the caught-up log
    /// that did it, which a review uses to read that fleet's KV records.
    async fn replay_join(
        &self,
        sql: HubSql,
        target: &Target,
        deadline: Instant,
        review: bool,
    ) -> Result<IdentityLog<T, U>, HandlerError> {
        let (hub, fleet) = (target.hub.id.as_str(), target.fleet.as_str());
        let cache = self.health.hub.movement.join_log(target);
        let transport = self
            .link
            .transport
            .for_join(target, &cache, deadline)
            .await?;
        let head = transport.log_head(deadline).await?;
        let first = transport
            .log_entry(1, deadline)
            .await?
            .ok_or_else(hub_join::unavailable)?;
        if install_hub::fleet_id(&first).as_deref() != Some(fleet) {
            return Err(hub_join::changed());
        }
        let keys = self.health.hub.movement.join_keys.get();
        if review {
            keys.request(fleet, 1)
                .await
                .map_err(hub_join::scoped_refusal)?;
        }
        let mut held = keys.status(fleet).await.map_err(hub_join::scoped_refusal)?;
        let vault = Arc::new(PreviewVault {
            keys: keys.clone(),
            fleet: fleet.into(),
            held: Mutex::new(held.iter().copied().collect()),
        });
        let isolated = Arc::new(
            IdentityLog::new(
                sql.clone(),
                Arc::default(),
                Arc::default(),
                Arc::default(),
                self.box_id.clone(),
                0,
                Link {
                    transport,
                    trust: self.link.trust.clone(),
                    signer: self.link.signer.clone(),
                    peers: self.link.peers.clone(),
                    vault: vault.clone(),
                },
            )
            .with_permission_recovery(self.permission_recovery.clone()),
        );
        isolated.membership.discover(head, deadline).await?;
        if review
            && isolated
                .membership
                .removed_at(isolated.membership.own_box(), head)
                .is_some()
        {
            return Err(hub_join::removed());
        }
        let mut tail = isolated
            .prepare_preview_tail(hub, head, &first, deadline)
            .await?;
        for sequence in tail.sequence() + 1..=head {
            let bytes = tail
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(hub_join::unavailable)?;
            let mut fetched = false;
            loop {
                let delivery = LogDelivery {
                    sequence,
                    bytes: bytes.clone(),
                };
                match Box::pin(tail.apply(delivery)).await {
                    // The selected fleet may commit a new key after adoption,
                    // while this replay runs. Fetch it through the verified
                    // key fetch, then apply the same entry again: a record
                    // that cannot be opened has changed nothing yet. A
                    // review only reads, so it waits for the background
                    // fetch instead.
                    Err(error) if !review && !fetched && error.code == "join_keys_pending" => {
                        fetched = true;
                        Box::pin(self.ensure_join_keys(target, deadline)).await?;
                        held = keys.status(fleet).await.map_err(hub_join::scoped_refusal)?;
                        vault.hold(&held);
                    }
                    result => {
                        result?;
                        break;
                    }
                }
            }
        }
        if tail.sequence() != head {
            return Err(hub_join::unavailable());
        }
        // This log has applied everything through `head`, so its membership can
        // judge records. Whether this computer may write yet does not matter
        // here: the log's health is its own and its vault cannot seal.
        tail.set_barrier(true);
        if !review {
            // The reset erased the old fleet's key provenance. Record what the
            // adopted fleet's vault scope holds before the new tail can write.
            let fleet = fleet.to_owned();
            sql.run(deadline, "record_adopted_hub_epochs", move |store| {
                Ok(store.record_hub_held_epochs(HubEpochSource::Join(&fleet), &held)?)
            })
            .await?;
        }
        let hub = hub.to_owned();
        sql.run(deadline, "finish_hub_join_replay", move |store| {
            Ok(store.finish_hub_join_replay(&hub)?)
        })
        .await?;
        Ok(IdentityLog {
            permission_recovery: isolated.permission_recovery.clone(),
            link: isolated.link.clone(),
            sql,
            health: isolated.health.clone(),
            writer: isolated.writer.clone(),
            commits: isolated.commits.clone(),
            box_id: isolated.box_id.clone(),
            base: tail.base,
            membership: isolated.membership.clone(),
            epoch: isolated.epoch.clone(),
            linked: Arc::default(),
        })
    }

    pub(super) async fn prepare_preview_tail(
        self: &Arc<Self>,
        hub: &str,
        head: u64,
        first: &[u8],
        deadline: Instant,
    ) -> Result<Tail<T, U>, HandlerError> {
        let sql = &self.sql;
        if sql
            .run(deadline, "hub_join_base", |store| Ok(store.hub_log_base()?))
            .await?
            .is_none()
        {
            let bootstrap = UnverifiedRecord::parse(LOG_KEY, first)?.header().kind == SNAPSHOT;
            let framed = if bootstrap {
                let (_, _, plaintext) = self.open_bootstrap_part(1, deadline).await?;
                serde_json::from_slice::<Value>(&plaintext)
                    .map_err(crate::invalid_params)?
                    .get("engram_through")
                    .is_some()
            } else {
                false
            };
            if framed {
                if !Box::pin(crate::hub_switch::snapshot::transfer_join(self, deadline)).await? {
                    return Err(hub_join::unavailable());
                }
            } else {
                let hub = hub.to_owned();
                sql.run(deadline, "initialize_hub_join_replay", move |store| {
                    Ok(store.initialize_hub_join_replay(&hub)?)
                })
                .await?;
            }
        }
        let (base, applied) = sql
            .run(deadline, "hub_join_cursor", |store| {
                Ok((
                    store.hub_log_base()?.ok_or_else(hub_join::unavailable)?,
                    store.identity_log_status()?.last_applied_position,
                ))
            })
            .await?;
        let mut tail = Tail {
            permission_recovery: self.permission_recovery.clone(),
            link: self.link.clone(),
            sql: sql.clone(),
            health: self.health.clone(),
            commits: self.commits.clone(),
            base,
            applied,
            snapshot: Snapshot::default(),
            membership: self.membership.clone(),
            writer: self.writer.clone(),
            connected_head: Some(head),
            observed_head: Some(head),
            compared_hub: None,
            epoch: None,
            highest_epoch: None,
            linked: Arc::default(),
        };
        // Snapshot installation records the cursor before backfilling the log bytes.
        tail.backfill().await?;
        Ok(tail)
    }
}

async fn advance(sql: &HubSql, deadline: Instant, step: &mut i64) -> Result<(), HandlerError> {
    let from = *step;
    sql.apply(deadline, "advance_hub_join", move |s| {
        Ok(s.advance_hub_join(from, from + 1)?)
    })
    .await?;
    *step += 1;
    Ok(())
}

#[cfg(test)]
mod scratch_tests {
    #[test]
    fn startup_removes_only_hub_join_scratch_folders() {
        let root = std::env::temp_dir().join(format!(
            "hub-join-scratch-sweep-{}-{}",
            std::process::id(),
            crate::hub_write::new_op_id().unwrap()
        ));
        let leftover = root.join("hub-join-0123");
        std::fs::create_dir_all(&leftover).unwrap();
        std::fs::write(leftover.join("store.db"), b"copy").unwrap();
        let unrelated = root.join("engram");
        std::fs::create_dir_all(&unrelated).unwrap();
        // A plain file with the prefix is not a scratch folder.
        std::fs::write(root.join("hub-join-notes"), b"keep").unwrap();

        super::remove_leftover_scratch(&root);

        assert!(!leftover.exists());
        assert!(unrelated.exists());
        assert!(root.join("hub-join-notes").exists());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
