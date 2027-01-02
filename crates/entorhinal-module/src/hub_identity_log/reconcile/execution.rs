use std::collections::BTreeMap;

use entorhinal_core::hub_reconcile::PendingReconcile;

use super::*;

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(crate) async fn continue_reconcile(
        &self,
        mut pending: PendingReconcile,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let expected = pending.clone();
        let incident = self
            .sql
            .run(deadline, "check_reconcile_checkpoint", move |store| {
                store.verify_reconcile_backup(&expected)?;
                if store.pending_hub_reconcile()?.as_ref() != Some(&expected) {
                    return Err(stale());
                }
                let incident = store.hub_reconcile_incident()?.ok_or_else(stale)?;
                if incident.identity.incident_id != expected.incident_id
                    || incident.identity.hub_id != expected.hub_id
                    || incident.identity.fleet_id != expected.fleet_id
                    || !incident.hold_acknowledged
                    || !incident.start_acknowledged
                {
                    return Err(stale());
                }
                Ok(incident)
            })
            .await?;
        let recovery_id = incident.recovery_id.ok_or_else(stale)?;
        let health: Arc<HealthGauges> = Arc::default();
        // This computer's advertisement on the hub can be missing or come from
        // an older version until the repaired list is followed again. What it
        // replays it also understands.
        health
            .hub
            .movement
            .join_applying
            .store(true, Ordering::Release);
        let transport = self
            .link
            .transport
            .for_reconcile(&pending.hub_id, health.clone());
        let sql = &self.sql;
        let head = transport.log_head(deadline).await?;
        if self.membership.own_box() != incident.identity.origin || head < pending.target_hub_head {
            return Err(stale());
        }
        let target_head = pending.target_hub_head;
        let mut bytes = Vec::new();
        for sequence in 1..=target_head {
            bytes.push(RetainedEntry {
                bytes: transport
                    .log_entry(sequence, deadline)
                    .await?
                    .ok_or_else(stale)?,
                signer: None,
                body: None,
            });
        }
        let first = &bytes.first().ok_or_else(stale)?.bytes;
        if install_hub::fleet_id(first).as_deref() != Some(&pending.fleet_id) {
            return Err(stale());
        }
        let prefix = usize::try_from(pending.common_prefix).map_err(|_| stale())?;
        if prefix > bytes.len()
            || bytes
                .last()
                .map(|entry| entorhinal_catalog::sha256_hex(&entry.bytes))
                .as_ref()
                != Some(&pending.target_tip_sha256)
            || pending.plan["prefix_sha256"] != branch_sha256(&bytes[..prefix])
            || pending.plan["hub_branch_sha256"] != branch_sha256(&bytes[prefix..])
        {
            return Err(stale());
        }
        if pending.step <= 1 {
            let vault = Arc::new(ReadOnlyVault(self.link.vault.clone()));
            let historical = Arc::new(
                IdentityLog::new(
                    sql.clone(),
                    health.clone(),
                    Arc::default(),
                    Arc::default(),
                    self.box_id.clone(),
                    0,
                    Link {
                        transport: transport.clone(),
                        trust: self.link.trust.clone(),
                        signer: self.link.signer.clone(),
                        peers: self.link.peers.clone(),
                        vault,
                    },
                )
                .with_permission_recovery(self.permission_recovery.clone()),
            );
            historical.membership.discover(head, deadline).await?;
            let mut tail = historical
                .prepare_preview_tail(&pending.hub_id, head, first, deadline)
                .await?;
            let through = tail.sequence();
            let retained = sql
                .run(deadline, "reconcile_applied_prefix", |store| {
                    Ok(store.reconcile_retained_entries()?)
                })
                .await?;
            if retained.len() as u64 != through
                || through > head
                || (pending.step == 0 && through > target_head)
            {
                return Err(stale());
            }
            for (index, entry) in retained.iter().enumerate() {
                let same = if let Some(target) = bytes.get(index) {
                    target.bytes == entry.bytes
                } else {
                    transport
                        .log_entry(index as u64 + 1, deadline)
                        .await?
                        .as_ref()
                        == Some(&entry.bytes)
                };
                if !same {
                    return Err(stale());
                }
                tail.highest_epoch = UnverifiedRecord::parse(LOG_KEY, &entry.bytes)?
                    .epoch()
                    .or(tail.highest_epoch);
            }
            if pending.step == 0 {
                for (index, entry) in bytes.into_iter().enumerate().skip(through as usize) {
                    Box::pin(tail.apply(LogDelivery {
                        sequence: index as u64 + 1,
                        bytes: entry.bytes,
                    }))
                    .await?;
                }
                if tail.sequence() != target_head {
                    return Err(stale());
                }
                let id = pending.incident_id.clone();
                sql.apply(deadline, "verify_replayed_reconcile_branch", move |store| {
                    if !store.verify()?.ok || !store.hub_log_wire_complete()? {
                        return Err(mismatch());
                    }
                    Ok(store.advance_hub_reconcile(&id, 0, 1)?)
                })
                .await?;
                pending.step = 1;
            }
            let mut writer = IdentityLog::new(
                sql.clone(),
                health,
                Arc::default(),
                tail.commits.clone(),
                self.box_id.clone(),
                tail.base,
                Link {
                    transport: transport.clone(),
                    trust: self.link.trust.clone(),
                    signer: self.link.signer.clone(),
                    peers: self.link.peers.clone(),
                    vault: self.link.vault.clone(),
                },
            )
            .with_permission_recovery(self.permission_recovery.clone());
            writer.membership = tail.membership.clone();
            // The epoch reader and the writer must judge the same membership proof.
            if writer.epoch.is_some() {
                writer.epoch = Some(Arc::new(EpochReader::new(
                    writer.link.transport.clone(),
                    writer.membership.clone(),
                    sql.clone(),
                    writer.link.vault.clone(),
                    incident.identity.origin.clone(),
                    tail.base,
                    writer.health.clone(),
                )));
            }
            tail.epoch = writer.epoch.clone();
            tail.set_barrier(true);
            Box::pin(writer.replay_own_entries(&mut tail, &mut pending, deadline)).await?;
            let id = pending.incident_id.clone();
            let plan = pending.plan.clone();
            sql.apply(deadline, "restore_reconcile_roots", move |store| {
                Ok(store.finish_reconcile_roots(&id, &plan, crate::unix_millis())?)
            })
            .await?;
            pending = sql
                .run(deadline, "read_finished_reconcile", |store| {
                    store.pending_hub_reconcile()?.ok_or_else(stale)
                })
                .await?;
        }
        if pending.step != 2 {
            return Err(stale());
        }
        let tip = transport
            .log_entry(target_head, deadline)
            .await?
            .ok_or_else(stale)?;
        if entorhinal_catalog::sha256_hex(&tip) != pending.target_tip_sha256 {
            return Err(stale());
        }
        let id = pending.incident_id.clone();
        sql.apply(deadline, "finish_hub_reconcile", move |store| {
            Ok(store.clear_incident_if_started(&id)?)
        })
        .await?;
        Ok(json!({
            "incident_id":pending.incident_id, "recovery_id":recovery_id,
            "backup_path":pending.backup_path, "target_hub_head":target_head,
            "applied_entries":pending.plan["outcomes"], "restored_roots":pending.plan["restored_roots"],
        }))
    }

    async fn replay_own_entries(
        &self,
        tail: &mut Tail<T, U>,
        pending: &mut PendingReconcile,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let entries =
            serde_json::from_value::<Vec<(String, Value)>>(pending.plan["entries"].clone())
                .map_err(crate::invalid_params)?;
        let machine = pending.plan["machine_name"]
            .as_str()
            .ok_or_else(stale)?
            .to_owned();
        for (entry_id, body) in entries {
            if pending.plan["outcomes"].get(&entry_id).is_some() {
                continue;
            }
            tail.catch_up_reconcile(deadline).await?;
            let key = format!("hub.reconcile:{}:{entry_id}", pending.incident_id);
            let publish = self.replay_own_entry(
                tail.sequence(),
                &key,
                &pending.report_digest,
                &machine,
                body,
                deadline,
            );
            tokio::pin!(publish);
            // A rebase waits for the reader, but once a delivery starts we
            // must keep its cursor in sync with the SQL result before returning.
            let result = loop {
                tokio::select! {
                    result = &mut publish => break result?,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => (),
                }
                tail.catch_up_reconcile(deadline).await?;
            };
            tail.catch_up_reconcile(deadline).await?;
            pending.plan["outcomes"][&entry_id] = result;
            let id = pending.incident_id.clone();
            let plan = pending.plan.clone();
            self.sql
                .apply(deadline, "record_reconcile_entry_outcome", move |store| {
                    Ok(store.update_reconcile_plan(&id, &plan)?)
                })
                .await?;
        }
        Ok(())
    }

    async fn replay_own_entry(
        &self,
        expected: u64,
        key: &str,
        digest: &str,
        machine: &str,
        original: Value,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        let author = self.box_id.to_string();
        let names = fonso_names(&original);
        let body = {
            let (key, author, machine) = (key.to_owned(), author.clone(), machine.to_owned());
            self.sql
                .run(deadline, "preview_reconcile_entry", move |store| {
                    if store.hub_attempt(&key)?.is_some() {
                        return Ok(original);
                    }
                    Ok(store.prepare_hub_reconcile_record(&author, &machine, &original)?)
                })
                .await
        };
        let body = match body {
            Err(error) if skipped(&error) => return Ok(skip_reply(error)),
            result => result?,
        };
        let writer_ep = self.writer_episode(deadline).await?;
        let machine = machine.to_owned();
        let landed = self
            .append(
                PlannedAppend {
                    request_key: key,
                    params_digest: digest,
                    expected,
                    writer_ep,
                    body,
                },
                move |store, body| match store
                    .prepare_hub_reconcile_record(&author, &machine, body)
                    .map_err(HandlerError::from)
                {
                    Ok(body) => Ok(Replanned::Body(body)),
                    Err(error) if skipped(&error) => Ok(Replanned::Refused(error)),
                    Err(error) => Err(error),
                },
                deadline,
            )
            .await;
        let landed = match landed {
            Err(error) if skipped(&error) => return Ok(skip_reply(error)),
            result => result?,
        };
        let sequence = landed.position.ok_or_else(stale)?;
        let mut outcome = json!({"outcome":"applied","position":sequence,"entry_id":landed.op_id});
        if !names.is_empty() {
            let bytes = self
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(stale)?;
            let (_, entry) = self
                .membership
                .verify_log(
                    UnverifiedRecord::parse(LOG_KEY, &bytes)?,
                    sequence,
                    deadline,
                )
                .await?;
            if entry.header().entry_id != landed.op_id {
                return Err(stale());
            }
            let body: Value = serde_json::from_slice(&entry.open(self.link.vault.as_ref()).await?)
                .map_err(crate::invalid_params)?;
            let renames: Vec<_> = fonso_names(&body)
                .into_iter()
                .filter_map(|(id, name)| {
                    names
                        .get(&id)
                        .filter(|old| **old != name)
                        .map(|before| json!({"agent_id":id,"from":before,"to":name}))
                })
                .collect();
            if let [rename] = renames.as_slice() {
                outcome["renamed_to"] = rename["to"].clone();
            }
            if !renames.is_empty() {
                outcome["renamed_fonsos"] = json!(renames);
            }
        }
        Ok(outcome)
    }
}

fn fonso_names(body: &Value) -> BTreeMap<String, String> {
    body["agents"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(body))
        .iter()
        .filter_map(|agent| {
            Some((
                agent["agent_id"].as_str()?.to_owned(),
                agent.pointer("/row/name")?.as_str()?.to_owned(),
            ))
        })
        .collect()
}

fn skipped(error: &HandlerError) -> bool {
    matches!(
        error.code.as_str(),
        "join_record_refused" | "agent_name_taken" | "agent_name_in_use" | "head_moved"
    )
}

fn skip_reply(error: HandlerError) -> Value {
    json!({"outcome":"skipped","code":error.code,"message":error.message})
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    async fn catch_up_reconcile(&mut self, deadline: Instant) -> Result<(), HandlerError> {
        let head = self.link.transport.log_head(deadline).await?;
        if head < self.sequence() {
            return Err(stale());
        }
        self.verify_applied_tip(deadline).await?;
        if head != self.sequence() {
            self.membership.discover(head, deadline).await?;
            for sequence in self.sequence() + 1..=head {
                let bytes = self
                    .link
                    .transport
                    .log_entry(sequence, deadline)
                    .await?
                    .ok_or_else(stale)?;
                Box::pin(self.apply(LogDelivery { sequence, bytes })).await?;
            }
        }
        if self.sequence() != head {
            return Err(stale());
        }
        Ok(())
    }
}
