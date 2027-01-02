use entorhinal_core::hub_move::HubSeedValue;

use super::*;
use crate::hub_move::HubRef;

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    pub(super) async fn install_new_hub(
        &mut self,
        old: String,
        hub: HubRef,
        allow_join: bool,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        let session = self
            .link
            .transport
            .seed_session(deadline)
            .await?
            .ok_or_else(slot_changed)?;
        self.require_install_target(&hub)?;
        if self.sequence() != 0 {
            if let Some(landed) = session.seed_log_entry(1, deadline).await? {
                let local = self.seed_bytes(1, deadline).await?;
                if landed != local {
                    return Err(self
                        .landed_difference(1, &local, &landed, &hub, allow_join)
                        .await?);
                }
            }
        }
        let needs_epoch = self.epoch.is_some();
        let values = self
            .sql
            .run(deadline, "hub_seed_values", move |store| {
                if store.hub_own_start_held()? {
                    return Err(crate::hub_move::moving());
                }
                if !store.hub_log_wire_complete()? {
                    return Err(backfill_incomplete());
                }
                let values = store.hub_seed_values()?;
                if needs_epoch && !values.iter().any(|value| value.key == "epoch") {
                    return Err(backfill_incomplete());
                }
                Ok(values)
            })
            .await?;
        self.require_install_target(&hub)?;

        let mut compare_existing = false;
        for sequence in 1..=self.sequence() {
            let deadline = Instant::now() + READ_BUDGET;
            let bytes = self.seed_bytes(sequence, deadline).await?;
            let record =
                UnverifiedRecord::parse(LOG_KEY, &bytes).map_err(|_| position_conflict())?;
            let record_id = &record.header().entry_id;
            self.require_install_target(&hub)?;
            if compare_existing {
                if let Some(landed) = session.seed_log_entry(sequence, deadline).await? {
                    if landed != bytes {
                        return Err(self
                            .landed_difference(sequence, &bytes, &landed, &hub, allow_join)
                            .await?);
                    }
                    continue;
                }
                compare_existing = false;
            }
            match session
                .seed_append(bytes.clone(), sequence - 1, record_id, deadline)
                .await
            {
                Ok(written) if written == sequence => (),
                Ok(_) => return Err(position_conflict()),
                Err(error)
                    if matches!(error.code.as_str(), "head_moved" | "hub_write_unsettled") =>
                {
                    compare_existing = true;
                    match session
                        .seed_log_entry(sequence, Instant::now() + READ_BUDGET)
                        .await?
                    {
                        Some(landed) if landed == bytes => (),
                        Some(landed) => {
                            return Err(self
                                .landed_difference(sequence, &bytes, &landed, &hub, allow_join)
                                .await?);
                        }
                        None if error.code == "hub_write_unsettled" => return Err(error),
                        None => return Err(position_conflict()),
                    }
                }
                Err(error) => return Err(error),
            }
        }

        let deadline = Instant::now() + READ_BUDGET;
        let head = session.log_head(deadline).await?;
        self.membership.discover(head, deadline).await?;
        for value in values {
            self.reseed_value(&session, &hub, value, head, Instant::now() + READ_BUDGET)
                .await?;
        }

        // After the KV pass, read the landed prefix in order from sequence 1.
        // The existing durable tail resumes at the applied cursor once the
        // prefix has been verified; any extra entries apply normally.
        let mut floor = None;
        for sequence in 1..=self.sequence() {
            let deadline = Instant::now() + READ_BUDGET;
            let bytes = self.seed_bytes(sequence, deadline).await?;
            if session.seed_log_entry(sequence, deadline).await?.as_deref() != Some(&bytes) {
                return Err(position_conflict_at(sequence));
            }
            floor = UnverifiedRecord::parse(LOG_KEY, &bytes)?.epoch().or(floor);
        }
        let deadline = Instant::now() + READ_BUDGET;
        let head = session.log_head(deadline).await?;
        self.membership.discover(head, deadline).await?;
        // Wait for any old watch transaction before clearing the revision
        // baseline. Residence can consult the epoch reader, so lock it first.
        let _residence = timeout_at(deadline, self.health.hub.movement.residence_apply.lock())
            .await
            .map_err(|_| slot_changed())?;
        let _epoch = match &self.epoch {
            Some(epoch) => Some(
                epoch
                    .pause_reads_for_install(deadline)
                    .await
                    .map_err(|_| slot_changed())?,
            ),
            None => None,
        };
        self.require_install_target(&hub)?;
        let id = hub.id.clone();
        if !self
            .sql
            .run(deadline, "install_hub_id", move |store| {
                Ok(store.install_hub_id(&old, &id)?)
            })
            .await?
        {
            return Err(slot_changed());
        }
        self.highest_epoch = floor;
        self.connected_head = Some(head);
        self.health.hub.finish_move(hub.id);
        self.commits.notify_waiters();
        Ok(())
    }

    async fn landed_difference(
        &self,
        sequence: u64,
        local: &[u8],
        landed: &[u8],
        hub: &HubRef,
        allow_join: bool,
    ) -> Result<HandlerError, HandlerError> {
        self.require_install_target(hub)?;
        if !allow_join {
            // Undo checks the hub again if it finds an unexpected entry.
            // Do not ask the operator to join another fleet before that check.
            return Ok(crate::hub_restore::changed());
        }
        if sequence == 1 {
            let old_fleet = fleet_id(local).ok_or_else(position_conflict)?;
            if let Some(fleet) = fleet_id(landed).filter(|fleet| *fleet != old_fleet) {
                let target = crate::hub_join::Target {
                    hub: hub.clone(),
                    fleet,
                    old_fleet,
                };
                let mut fetch = self.health.hub.movement.join_fetch.lock().await;
                self.require_install_target(hub)?;
                if self
                    .sql
                    .run(
                        Instant::now() + READ_BUDGET,
                        "hub_leave_reserved",
                        |store| Ok(store.hub_leave_reserved()?),
                    )
                    .await?
                {
                    return Ok(HandlerError::new(
                        "join_pending",
                        "waiting for the reserved return to the original hub",
                    ));
                }
                let changed = self.set_join_target(Some(target.clone()))?;
                let hub = target.hub.id.clone();
                let observation = self
                    .sql
                    .run(
                        Instant::now() + READ_BUDGET,
                        "observe_hub_join_for_move",
                        move |store| Ok(store.observe_hub_join_for_move(&hub)?),
                    )
                    .await;
                if changed {
                    let _ = fetch
                        .start(
                            &target,
                            self.membership.own_box(),
                            &self.health,
                            &self.sql,
                            &self.link,
                        )
                        .await;
                }
                observation?;
                return Ok(HandlerError::new("join_pending", "joining another hub"));
            }
        }
        Ok(position_conflict_at(sequence))
    }

    pub(super) async fn seed_bytes(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let position = registry_position(self.base, sequence)?;
        self.sql
            .run(deadline, "hub_log_wire", move |store| {
                store
                    .hub_log_wire(position)?
                    .ok_or_else(backfill_incomplete)
            })
            .await
    }

    fn require_install_target(&self, hub: &HubRef) -> Result<(), HandlerError> {
        let observed = self.health.hub.movement.connection();
        if observed.hub.as_ref() == Some(hub) && !observed.moving {
            Ok(())
        } else {
            Err(slot_changed())
        }
    }

    async fn reseed_value(
        &self,
        session: &Session,
        hub: &HubRef,
        value: HubSeedValue,
        head: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let key = &value.key;
        if let Some(cut) = key.strip_prefix("move.") {
            tracing::warn!(
                cut,
                "open move found during hub install; not carrying the move record"
            );
            return Ok(());
        }
        let id = UnverifiedRecord::parse(key, &value.bytes)?
            .header()
            .entry_id
            .clone();
        loop {
            self.require_install_target(hub)?;
            let entry = session.kv_fence_entry(key, deadline).await?;
            if let Some(landed) = entry.as_ref().and_then(|entry| entry.value.as_ref()) {
                if landed == &value.bytes {
                    return Ok(());
                }
                let parsed = UnverifiedRecord::parse(key, landed)?;
                let (record, _) = self
                    .membership
                    .verify_kv(parsed, head, Sight::FirstOrAfterGap, deadline)
                    .await?;
                let plain = timeout_at(deadline, record.open(self.link.vault.as_ref()))
                    .await
                    .map_err(|_| {
                        HandlerError::new("hub_unavailable", "opening seeded KV record timed out")
                    })??;
                let body: Value = serde_json::from_slice(&plain).map_err(|_| {
                    HandlerError::new("record_invalid", "invalid seeded KV record body")
                })?;
                crate::hub_membership::validate_kv_body(&record, &body)?;
                if let Some(role) = key.strip_prefix("roleprefer.") {
                    let landed: crate::role_leases::Preference =
                        serde_json::from_value(body).map_err(crate::invalid_params)?;
                    if landed.v != 1
                        || !crate::hub_membership::box_id(&landed.box_id)
                        || landed.writer != record.header().writer
                    {
                        return Err(HandlerError::new(
                            "record_invalid",
                            "invalid landed role preference",
                        ));
                    }
                    if value.body["box"].as_str() != Some(landed.box_id.as_str())
                        && self
                            .health
                            .hub
                            .movement
                            .first_preference_warning(&hub.id, role)
                    {
                        tracing::warn!(role, local = %value.body["box"], landed = %landed.box_id, "keeping the first role preference on the new hub");
                    }
                    return Ok(());
                }
                if !should_replace(key, &value.body, &body)? {
                    return Ok(());
                }
            }
            self.require_install_target(hub)?;
            let expected = entry.as_ref().map_or(0, |entry| entry.revision);
            match session
                .update(key, value.bytes.clone(), expected, &id, deadline)
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if error.code == "revision_moved" => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

pub(crate) fn fleet_id(bytes: &[u8]) -> Option<String> {
    Some(
        UnverifiedRecord::parse(LOG_KEY, bytes)
            .ok()?
            .header()
            .entry_id
            .clone(),
    )
}

fn should_replace(key: &str, local: &Value, landed: &Value) -> Result<bool, HandlerError> {
    if key == "epoch" {
        Ok(crate::hub_epoch::committed_seed_epoch(local)?
            > crate::hub_epoch::committed_seed_epoch(landed)?)
    } else {
        let local_gen = generation(local, "gen")?;
        let landed_gen = generation(landed, "gen")?;
        if local_gen == landed_gen && local["holder"] != landed["holder"] {
            return Err(HandlerError::new(
                "hub_invariant_breach",
                format!("equal generations name different holders for {key}"),
            ));
        }
        Ok(local_gen > landed_gen)
    }
}

fn generation(record: &Value, field: &str) -> Result<u64, HandlerError> {
    record[field]
        .as_u64()
        .ok_or_else(|| HandlerError::new("record_invalid", "missing signed ordering field"))
}

fn slot_changed() -> HandlerError {
    HandlerError::new("hub_unavailable", "configured hub changed during install")
}

fn backfill_incomplete() -> HandlerError {
    HandlerError::new(
        "backfill_incomplete",
        "the applied hub log or committed epoch is not yet retained",
    )
}
