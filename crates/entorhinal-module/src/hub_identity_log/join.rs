use std::{collections::BTreeSet, path::PathBuf, sync::Mutex};

use async_trait::async_trait;
use entorhinal_core::{
    hub_join::{JoinPlan, PendingJoin},
    hub_store::HubEpochSource,
};
use serde_json::json;

use super::*;
use crate::{
    fleet_record::SealedBody,
    hub_join::{self, JoinKeys, Sealed, Target},
};

struct PreviewVault {
    keys: Arc<dyn JoinKeys>,
    fleet: String,
    held: BTreeSet<u64>,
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
        if !self.held.contains(&body.epoch()) {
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
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(crate) async fn continue_join(
        &self,
        runtime: &crate::hub_switch::Runtime,
        pending: PendingJoin,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let movement = &runtime.health.hub.movement;
        let _join = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| hub_join::unavailable())?;
        let sql = &runtime.sql;
        let Some(saved) = sql
            .run(deadline, "pending_hub_join", |s| Ok(s.pending_hub_join()?))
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
        if saved.hub_id != pending.hub_id || saved.fleet_id != pending.fleet_id {
            return Err(hub_join::changed());
        }
        self.log_head(deadline).await?;
        if movement.connection().hub.as_ref().map(|h| h.id.as_str()) != Some(saved.hub_id.as_str())
        {
            return Err(hub_join::unavailable());
        }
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
        if step == 0 {
            keys.adopt(&saved.fleet_id)
                .await
                .map_err(hub_join::scoped_refusal)?;
            advance(sql, deadline, &mut step).await?;
        }
        if step == 1 {
            sql.apply(deadline, "reset_for_hub_join", |s| {
                Ok(s.reset_for_hub_join(1, 2)?)
            })
            .await?;
            step = 2;
        }
        if step == 2 {
            Box::pin(self.replay_join(
                sql.clone(),
                &saved.hub_id,
                &saved.fleet_id,
                deadline,
                false,
            ))
            .await?;
            advance(sql, deadline, &mut step).await?;
        }
        let base = sql
            .run(deadline, "hub_join_base", |s| {
                s.hub_log_base()?.ok_or_else(hub_join::unavailable)
            })
            .await?;
        runtime.health.hub.finish_move(saved.hub_id.clone());
        movement.set_join_target(None);
        let log = Arc::new(IdentityLog::new(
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
        ));
        let tail = log.start_installed_tail(deadline).await?;
        *runtime.tail.lock().unwrap() = Some(tail);
        *runtime.shared.lock().unwrap() = Some(log.clone());
        log.wait_join_barrier(deadline).await?;
        for (index, original) in plan.writes.iter().enumerate() {
            let index = index as i64 + 3;
            if step != index {
                continue;
            }
            log.require_join_hub(&saved.hub_id)?;
            Box::pin(log.append_join_record(original.clone(), digest, index, deadline)).await?;
            advance(sql, deadline, &mut step).await?;
        }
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
        for (index, agent) in plan.claims.iter().enumerate() {
            if step != roots_step + index as i64 + 1 {
                continue;
            }
            log.require_join_hub(&saved.hub_id)?;
            Box::pin(log.claim_joined(agent, digest, deadline)).await?;
            advance(sql, deadline, &mut step).await?;
        }
        if step == roots_step + plan.claims.len() as i64 + 1 {
            JoinKeys::drop(keys.as_ref(), &saved.old_fleet_id)
                .await
                .map_err(hub_join::scoped_refusal)?;
            advance(sql, deadline, &mut step).await?;
        }
        let changes = json!(plan.id_changes);
        let returned = changes.clone();
        let mut report = plan.report;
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
        let body = self
            .sql
            .run(deadline, "number_hub_join_claims", move |store| {
                Ok(store.number_hub_join_claims(&saved)?)
            })
            .await?;
        let key = format!("hub.join:{digest}:write:{index}");
        let landed = self
            .append(
                PlannedAppend {
                    request_key: &key,
                    params_digest: digest,
                    expected,
                    writer_ep: episode,
                    body,
                },
                |store, body| Ok(Replanned::Body(store.number_hub_join_claims(body)?)),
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

    async fn claim_joined(
        &self,
        agent: &str,
        digest: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let head = self.log_head(deadline).await?;
        wait_for_applied(self, head, deadline).await?;
        let writer = self.box_id.to_string();
        let writer_ep = self.writer_episode(deadline).await?;
        let request_key = format!("hub.join:{digest}:claim:{agent}");
        self.write_residence(&hub_write::Request { request_key: &request_key, params_digest: digest, writer: &writer, writer_ep }, &Step {
            name: "join_claim".into(), key: format!("residence.{agent}"), expected: 0,
            payload: Payload::Record { kind: "residence".into(), snapshot_id: None,
                body: json!({"v":1,"holder":writer,"holder_ep":writer_ep,"gen":1,"writer":writer,"forced":false}),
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
        let (_scratch, store, own, name) = self
            .sql
            .run(deadline, "hub_join_preview", |store| {
                store.require_hub_join_settled()?;
                let own = store.capture_hub_join(true)?;
                let name = store.node_self()?.display_name;
                let (scratch, copy) = Scratch::open(store)?;
                Ok((scratch, copy, own, name))
            })
            .await?;
        let box_id = self.box_id.to_string();
        let scratch_slot = Arc::new(Mutex::new(Some(store.clone())));
        let sql = HubSql::new(&scratch_slot, Arc::default());
        self.replay_join(sql, &target.hub.id, &target.fleet, deadline, true)
            .await?;
        let fleet = store.capture_hub_join(false)?;
        Ok(JoinPlan::build(
            &target.hub.id,
            own,
            fleet,
            &box_id,
            name.as_deref().unwrap_or(&box_id),
            now,
        )?)
    }

    async fn replay_join(
        &self,
        sql: HubSql,
        hub: &str,
        fleet: &str,
        deadline: Instant,
        review: bool,
    ) -> Result<i64, HandlerError> {
        let head = self.log_head(deadline).await?;
        let first = self
            .link
            .transport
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
        let held = keys.status(fleet).await.map_err(hub_join::scoped_refusal)?;
        let isolated = Arc::new(IdentityLog::new(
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
                vault: Arc::new(PreviewVault {
                    keys,
                    fleet: fleet.into(),
                    held: held.iter().copied().collect(),
                }),
            },
        ));
        isolated.membership.discover(head, deadline).await?;
        if review
            && isolated
                .membership
                .removed_at(isolated.membership.own_box(), head)
                .is_some()
        {
            return Err(hub_join::removed());
        }
        if sql
            .run(deadline, "hub_join_base", |store| Ok(store.hub_log_base()?))
            .await?
            .is_none()
        {
            let bootstrap = UnverifiedRecord::parse(LOG_KEY, &first)?.header().kind == SNAPSHOT;
            let framed = if bootstrap {
                let (_, _, plaintext) = isolated.open_bootstrap_part(1, deadline).await?;
                serde_json::from_slice::<Value>(&plaintext)
                    .map_err(crate::invalid_params)?
                    .get("engram_through")
                    .is_some()
            } else {
                false
            };
            if framed {
                if !Box::pin(crate::hub_switch::snapshot::transfer_join(
                    &isolated, deadline,
                ))
                .await?
                {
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
            epoch: None,
            highest_epoch: None,
        };
        // Snapshot installation records the cursor before its wire-byte backfill.
        tail.backfill().await?;
        for sequence in tail.sequence() + 1..=head {
            let bytes = tail
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(hub_join::unavailable)?;
            Box::pin(tail.apply(LogDelivery { sequence, bytes })).await?;
        }
        if tail.sequence() != head {
            return Err(hub_join::unavailable());
        }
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
        Ok(base)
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
