use std::{collections::BTreeSet, sync::Mutex};

use async_trait::async_trait;
use entorhinal_core::hub_reconcile::{self, Cause, IncidentIdentity, LocalHistory, RetainedEntry};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::*;

pub(super) struct ComparedHub {
    pub hub_id: String,
    pub installed: entorhinal_core::hub_reconcile::InstalledLog,
}

mod describe;
mod execution;
pub(crate) mod follow;
#[cfg(test)]
mod tests;

pub(crate) struct Review {
    pub(crate) report: Value,
    pub(crate) surviving_fonsos: Vec<String>,
    pub(crate) local_session_agents: Vec<String>,
    pub(crate) entries: Vec<(String, Value)>,
    pub(crate) machine_name: String,
    pub(crate) surviving_episodes: std::collections::BTreeMap<String, u64>,
}

pub(super) fn require_no_incident(
    health: &HealthGauges,
    store: &RegistryStore,
) -> Result<(), HandlerError> {
    if let Some(incident) = store.hub_reconcile_incident()? {
        crate::hub_move::restore_reconcile_fence(health, store.installed_hub_id()?, &incident);
        return Err(HandlerError::new(
            incident.cause.as_str(),
            "This computer and your main computer are out of sync. Sync this computer again first.",
        ));
    }
    Ok(())
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    pub(super) async fn wait_for_fence_resolution(&mut self) -> bool {
        let movement = &self.health.hub.movement;
        while self.sql.available() {
            let changed = movement.changed().notified();
            let committed = self.commits.notified();
            tokio::pin!(changed, committed);
            changed.as_mut().enable();
            committed.as_mut().enable();
            let deadline = Instant::now() + READ_BUDGET;
            if let Ok(_writer) = timeout_at(deadline, self.writer.lock()).await {
                match follow::follow_fence(
                    &self.link.transport,
                    &self.health,
                    &self.sql,
                    self.permission_recovery.as_ref(),
                    deadline,
                )
                .await
                {
                    Ok(follow::FenceState::Ended) => {
                        self.snapshot = Snapshot::default();
                        return true;
                    }
                    Ok(follow::FenceState::Applying) => return false,
                    Ok(follow::FenceState::Open) => (),
                    Err(error) => tracing::debug!(
                        code = error.code,
                        "could not recheck the split-history fence"
                    ),
                }
            }
            tokio::select! {
                _ = changed => {},
                _ = committed => {},
                _ = tokio::time::sleep(Duration::from_secs(5)) => {},
            }
        }
        false
    }

    pub(super) async fn persist_reconcile_fence(&self, code: &str, head: Option<u64>) -> bool {
        let cause = match code {
            "hub_log_position_conflict" | "hub_invariant_breach" => Cause::ListsParted,
            "hub_log_gap" => Cause::HubLogGap,
            _ => return false,
        };
        let Some(compared) = &self.compared_hub else {
            return false;
        };
        let expected = compared.installed.clone();
        let Some(fleet_id) = expected.fleet_id.clone() else {
            return false;
        };
        let hub_id = compared.hub_id.clone();
        let deadline = Instant::now() + READ_BUDGET;
        let origin = self.membership.own_box().to_owned();
        match self
            .sql
            .run(deadline, "persist_reconcile_fence", move |store| {
                let identity = IncidentIdentity {
                    incident_id: entorhinal_core::hub_leave::new_id()?,
                    fleet_id,
                    hub_id,
                    origin,
                };
                let incident = store.record_hub_reconcile_incident(
                    &expected,
                    &identity,
                    cause,
                    crate::unix_millis(),
                    head,
                )?;
                Ok((store.installed_hub_id()?, incident))
            })
            .await
        {
            Ok((installed, Some(incident))) => {
                crate::hub_move::restore_reconcile_fence(&self.health, installed, &incident);
                self.sql.recovery_pending().notify_one();
                if let Err(error) = crate::hub_reconcile::handoff_hold(
                    &self.sql,
                    self.permission_recovery.as_ref(),
                    &self.health.hub.movement,
                    &incident,
                )
                .await
                {
                    tracing::debug!(
                        code = error.code,
                        "split-history permission hold remains unacknowledged"
                    );
                }
                true
            }
            Ok((_, None)) => false,
            Err(error) => {
                tracing::error!(target: "identity_log", code = error.code, cause = error.message, "could not persist the split-history fence");
                false
            }
        }
    }
}

/// A read-only vault view. Ordinary tail readers may import keys as part of
/// opening a snapshot; a preview can only use keys that the vault already holds.
struct ReadOnlyVault(Arc<dyn EpochVault>);

#[async_trait]
impl EpochVault for ReadOnlyVault {
    async fn seal(
        &self,
        _: &[u8],
        _: &[u8],
    ) -> Result<crate::fleet_record::SealedBody, HandlerError> {
        Err(HandlerError::new(
            "hub_not_ready",
            "A split-history report cannot seal records",
        ))
    }

    async fn open(
        &self,
        aad: &[u8],
        body: &crate::fleet_record::SealedBody,
    ) -> Result<Vec<u8>, HandlerError> {
        self.0
            .open(aad, body)
            .await
            .map_err(|error| match error.code.as_str() {
                "epoch_key_unavailable" => crate::hub_join::keys_pending(),
                _ => error,
            })
    }
}

fn mismatch() -> HandlerError {
    HandlerError::new(
        "hub_migration_mismatch",
        "Your main computer isn't the one this computer was in sync with.",
    )
}

fn stale() -> HandlerError {
    HandlerError::new(
        "reconcile_report_stale",
        "Something changed since this review. Look at it again.",
    )
}

fn incomplete() -> HandlerError {
    HandlerError::new(
        "hub_log_history_incomplete",
        "This computer doesn't have everything that your computers synced.",
    )
}

/// Some kinds of entries, such as `folder_presence.set`, are journaled without
/// the key that signed them. The writer's applied keys are still on record, and
/// the signature itself proves which of them it was.
fn verify_applied(
    entry: UnverifiedRecord,
    signer: Option<&str>,
    anchors: &[entorhinal_core::hub_store::HubAnchor],
) -> Result<VerifiedRecord, HandlerError> {
    if let Some(signer) = signer {
        return entry.verify(signer);
    }
    let header = entry.header();
    let key = anchors
        .iter()
        .filter(|anchor| anchor.box_id == header.writer && anchor.episode == header.writer_ep)
        .map(|anchor| entorhinal_catalog::hex(&anchor.public_key))
        .find(|key| entry.signed_by(key))
        .ok_or_else(incomplete)?;
    entry.verify(&key)
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(super) async fn review_reconcile(&self, deadline: Instant) -> Result<Review, HandlerError> {
        timeout_at(deadline, self.review_reconcile_inner(deadline))
            .await
            .map_err(|_| {
                HandlerError::new(
                    "hub_unavailable",
                    "Comparing this computer with your main computer took too long. Try again.",
                )
            })?
    }

    /// A change that other computers in the group can't read yet would stop the
    /// join halfway, after this computer's registry was reset. Find it before.
    async fn too_old_for(
        &self,
        replay: &[(String, Value)],
        head: u64,
        deadline: Instant,
    ) -> Result<Option<Value>, HandlerError> {
        let mut ops = BTreeSet::new();
        for (_, body) in replay {
            ops.extend(Self::required_shared_ops_for_body(body)?);
        }
        let mut computers = BTreeSet::new();
        for op in ops {
            match self
                .require_members_shared_op(op, head, true, deadline)
                .await
            {
                Ok(()) => (),
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "peer_build_too_old" | "fleet_not_ready" | "too_old"
                    ) =>
                {
                    let detail = error.detail.unwrap_or_default();
                    if let Some(names) = detail["computers"].as_array() {
                        computers.extend(names.iter().filter_map(Value::as_str).map(str::to_owned));
                    } else if let Some(id) = detail["computer_id"].as_str() {
                        let name = self
                            .sql
                            .run(deadline, "reconcile_old_computer_name", {
                                let id = id.to_owned();
                                move |store| Ok(store.reconcile_member_names()?.remove(&id))
                            })
                            .await?;
                        computers.insert(name.unwrap_or_else(|| id.to_owned()));
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok((!computers.is_empty()).then(|| {
            let names: Vec<_> = computers.iter().map(String::as_str).collect();
            json!({"kind":"computers_too_old","computers":names,
                "message":format!("Update CortexKit first on: {}. Then try again.", names.join(", "))})
        }))
    }

    async fn review_reconcile_inner(&self, deadline: Instant) -> Result<Review, HandlerError> {
        let (scratch, copy, local) = self
            .sql
            .copy(deadline, "reconcile_preview_open", |store| {
                let local = store
                    .reconcile_local_history()?
                    .ok_or_else(crate::hub_reconcile::not_needed)?;
                let (scratch, copy) = Scratch::open(store)?;
                Ok((scratch, copy, local))
            })
            .await?;
        let slot = Arc::new(Mutex::new(Some(copy)));
        let reviewed = self
            .replay_for_reconcile(self.sql.for_scratch(&slot), local, deadline)
            .await;
        slot.lock().unwrap().take();
        drop(scratch);
        reviewed
    }

    async fn replay_for_reconcile(
        &self,
        sql: HubSql,
        local: LocalHistory,
        deadline: Instant,
    ) -> Result<Review, HandlerError> {
        let id = &local.incident.identity;
        let connection = self.health.hub.movement.connection();
        if connection.moving
            || connection.hub.as_ref().map(|hub| hub.id.as_str()) != Some(&id.hub_id)
            || self.membership.own_box() != id.origin
        {
            return Err(mismatch());
        }
        let head = self.log_head(deadline).await?;
        let first = self
            .link
            .transport
            .log_entry(1, deadline)
            .await?
            .ok_or_else(mismatch)?;
        if head == 0
            || local.entries.first().map(|entry| &entry.bytes) != Some(&first)
            || install_hub::fleet_id(&first).as_deref() != Some(&id.fleet_id)
        {
            return Err(mismatch());
        }
        let vault = Arc::new(ReadOnlyVault(self.link.vault.clone()));
        let health: Arc<HealthGauges> = Arc::default();
        let transport = self
            .link
            .transport
            .for_reconcile(&id.hub_id, health.clone());
        let isolated = Arc::new(
            IdentityLog::new(
                sql.clone(),
                health,
                Arc::default(),
                Arc::default(),
                self.box_id.clone(),
                0,
                Link {
                    transport: transport.clone(),
                    trust: self.link.trust.clone(),
                    signer: self.link.signer.clone(),
                    peers: self.link.peers.clone(),
                    vault: vault.clone(),
                },
            )
            .with_permission_recovery(self.permission_recovery.clone()),
        );
        isolated.membership.discover(head, deadline).await?;
        let mut tail = isolated
            .prepare_preview_tail(&id.hub_id, head, &first, deadline)
            .await?;
        for sequence in tail.sequence() + 1..=head {
            let bytes = self
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(stale)?;
            Box::pin(tail.apply(LogDelivery { sequence, bytes })).await?;
        }
        let session_agents = local.session_agents.clone();
        let (target, names, anchors, surviving_fonsos, target_names) = sql
            .run(deadline, "reconcile_preview_verify", move |store| {
                if !store.verify()?.ok || !store.hub_log_wire_complete()? {
                    return Err(mismatch());
                }
                Ok((
                    store.reconcile_retained_entries()?,
                    store.reconcile_name_claims()?,
                    store.hub_anchors()?,
                    store.reconcile_surviving_fonsos(&session_agents)?,
                    store.reconcile_member_names()?,
                ))
            })
            .await?;
        if tail.sequence() != head
            || target.len() as u64 != head
            || target.first().map(|e| &e.bytes) != Some(&first)
        {
            return Err(stale());
        }
        tail.set_barrier(true);
        let move_reader = IdentityLog {
            permission_recovery: isolated.permission_recovery.clone(),
            link: isolated.link.clone(),
            sql: sql.clone(),
            health: isolated.health.clone(),
            writer: isolated.writer.clone(),
            commits: isolated.commits.clone(),
            box_id: isolated.box_id.clone(),
            base: tail.base,
            membership: isolated.membership.clone(),
            epoch: None,
            linked: Arc::default(),
        };
        let mut open_moves = move_reader.live_open_moves(deadline).await?;
        open_moves.sort_unstable();
        open_moves.dedup();
        let members = isolated
            .membership
            .shared_op_members(head)
            .ok_or_else(mismatch)?;
        let epoch = EpochReader::new(
            transport,
            isolated.membership.clone(),
            sql,
            vault.clone(),
            id.origin.clone(),
            tail.base,
            isolated.health.clone(),
        )
        .join_committed_epoch(head, deadline)
        .await?;
        if self.epoch.is_some() && epoch.is_none() {
            return Err(crate::hub_join::keys_pending());
        }

        // A replaced hub can have the same head and a repeated tip. Check that
        // every byte that the scratch replay verified is still on the selected hub.
        for (i, entry) in target.iter().enumerate() {
            if self
                .link
                .transport
                .log_entry(i as u64 + 1, deadline)
                .await?
                .as_deref()
                != Some(&entry.bytes)
            {
                return Err(stale());
            }
        }
        if self.log_head(deadline).await? != head
            || self.health.hub.movement.connection() != connection
        {
            return Err(stale());
        }
        let prefix = common_prefix(&local.entries, &target);
        if prefix == local.entries.len() && !local.incident.hold_acknowledged {
            return Err(crate::hub_reconcile::not_needed());
        }
        let hub_branch: BTreeSet<_> = target[prefix..]
            .iter()
            .map(|entry| entry.bytes.as_slice())
            .collect();
        let local_names = describe::combined_names(&target_names, &local.member_names);
        let hub_names = describe::combined_names(&local.member_names, &target_names);
        let machine_name = local_names.get(&id.origin).unwrap_or(&id.origin).clone();
        let (mut local_state, hub_added) = describe::hub_added(&target, prefix, &hub_names)?;
        let mut classified = Classified {
            hub_added,
            ..Default::default()
        };
        for (i, entry) in local.entries[prefix..].iter().enumerate() {
            let parsed = UnverifiedRecord::parse(LOG_KEY, &entry.bytes)?;
            let verified = verify_applied(parsed, entry.signer.as_deref(), &local.anchors)?;
            let body: Value = serde_json::from_slice(&verified.open(vault.as_ref()).await?)
                .map_err(crate::invalid_params)?;
            let header = verified.header();
            let mut description =
                local_state.observe(&header.kind, &header.writer, &body, &local_names);
            description["writer_name"] = json!(local_names.get(&header.writer));
            let already_landed = hub_branch.contains(entry.bytes.as_slice());
            let removal_reopened = header.kind == "member.removed"
                && body["box_id"].as_str().is_some_and(|removed| {
                    isolated.membership.open_episode(removed, head).is_some()
                });
            classified.push(
                &local,
                &names,
                &machine_name,
                LostEntry {
                    position: (prefix + i + 1) as u64,
                    header,
                    body,
                    already_landed,
                    removal_reopened,
                    description,
                },
            )?;
        }
        let (local_active, _) =
            crate::hub_membership::reconcile_members(&local.entries, &local.anchors)?;
        let (target_active, target_removed) =
            crate::hub_membership::reconcile_members(&target, &anchors)?;
        let surviving_episodes = target_active
            .iter()
            .filter_map(|id| {
                isolated
                    .membership
                    .open_episode(id, head)
                    .map(|ep| (id.clone(), ep))
            })
            .collect();
        classified.set_witnesses(local_active, target_active, &target_removed, &id.origin);
        if !open_moves.is_empty()
            || local.pending["agent_move"]
                .as_array()
                .is_some_and(|moves| !moves.is_empty())
        {
            classified
                .blockers
                .push(json!({"kind":"open_moves_or_archives","hub_cut_ids":open_moves}));
        }
        classified.blockers.extend(
            isolated
                .too_old_for(&classified.replay, head, deadline)
                .await?,
        );
        let entries = std::mem::take(&mut classified.replay);
        let local_session_agents = local.session_agents.clone();
        Ok(Review {
            report: report(local, &target, prefix, members, epoch, classified),
            surviving_fonsos,
            local_session_agents,
            entries,
            machine_name,
            surviving_episodes,
        })
    }
}

fn witnesses(
    local: BTreeSet<String>,
    mut target: BTreeSet<String>,
    removed: &BTreeSet<String>,
) -> Vec<String> {
    target.extend(local);
    target
        .into_iter()
        .filter(|id| !removed.contains(id))
        .collect()
}

fn common_prefix(local: &[RetainedEntry], target: &[RetainedEntry]) -> usize {
    local
        .iter()
        .zip(target)
        .take_while(|(l, h)| l.bytes == h.bytes)
        .count()
}

fn branch_sha256(entries: &[RetainedEntry]) -> String {
    let mut sha = Sha256::new();
    for entry in entries {
        sha.update(&entry.bytes);
    }
    format!("{:x}", sha.finalize())
}

fn report(
    local: LocalHistory,
    target: &[RetainedEntry],
    prefix: usize,
    mut members: Vec<(String, u64)>,
    epoch: Option<u64>,
    classified: Classified,
) -> Value {
    members.sort_unstable();
    members.dedup();
    let id = &local.incident.identity;
    let mut result = json!({
        "incident_id": id.incident_id, "fleet_id": id.fleet_id, "hub_id": id.hub_id, "origin": id.origin,
        "cause": local.incident.cause, "common_prefix": prefix, "local_applied": local.entries.len(),
        "hub_head": target.len(), "prefix_sha256": branch_sha256(&target[..prefix]),
        "local_branch_sha256": branch_sha256(&local.entries[prefix..]),
        "hub_branch_sha256": branch_sha256(&target[prefix..]),
        "target_tip_sha256": target.last().map(|entry| entorhinal_catalog::sha256_hex(&entry.bytes)),
        "target_membership": members, "committed_epoch": epoch, "witnesses": classified.witnesses,
        "blockers": classified.blockers, "items": classified.items,
        "automatic": classified.automatic, "hub_added": classified.hub_added,
        "permission_witnesses_note": "Computers that are offline may still hold permission changes from the lost history. Those changes cannot be checked until the computers reconnect.",
    });
    let mut bound = result.clone();
    bound["pending_writes"] = local.pending;
    result["report_digest"] = hub_reconcile::report_digest(&bound).into();
    result
}

#[derive(Default)]
struct Classified {
    blockers: Vec<Value>,
    items: Vec<Value>,
    /// Rows that settle themselves. They stay apart from `items`, because a
    /// reader stops the join at a row there that offers nothing to choose.
    automatic: Vec<Value>,
    witnesses: Vec<String>,
    replay: Vec<(String, Value)>,
    hub_added: Value,
}

struct LostEntry<'a> {
    position: u64,
    header: &'a crate::fleet_record::Header,
    body: Value,
    already_landed: bool,
    removal_reopened: bool,
    description: Value,
}

impl Classified {
    fn set_witnesses(
        &mut self,
        local: BTreeSet<String>,
        target: BTreeSet<String>,
        removed: &BTreeSet<String>,
        origin: &str,
    ) {
        self.witnesses = witnesses(local, target, removed);
        if removed.contains(origin) {
            self.blockers
                .push(json!({"kind":"origin_removed_on_surviving_branch","origin":origin}));
        } else if self.witnesses.iter().all(|id| id != origin) {
            self.blockers
                .push(json!({"kind":"origin_not_in_witnesses","origin":origin}));
        }
    }

    fn push(
        &mut self,
        local: &LocalHistory,
        names: &[Value],
        machine_name: &str,
        lost: LostEntry<'_>,
    ) -> Result<(), HandlerError> {
        let LostEntry {
            position,
            header,
            body,
            already_landed,
            removal_reopened,
            description,
        } = lost;
        let kind = header.kind.as_str();
        let own = header.writer == local.incident.identity.origin;
        let mut item = json!({"entry_id":header.entry_id,"position":position,"writer":header.writer,"op":kind});
        if already_landed {
            item["category"] = json!("already_present");
            item["default_action"] = json!("leave_untouched");
        } else if entorhinal_core::hub_store::MEMBERSHIP_OPS.contains(&kind) {
            if kind == "member.removed" {
                let removed = body["box_id"].as_str().ok_or_else(mismatch)?;
                item["removed_box_id"] = json!(removed);
                if removal_reopened {
                    item["kind"] = json!("member_removed_reopened");
                    item["action"] = json!("remove_again_now");
                    self.blockers.push(item);
                    return Ok(());
                }
                item["category"] = json!("member_not_open");
                item["default_action"] = json!("leave_untouched");
            } else {
                item["kind"] = json!("membership_conflict");
                self.blockers.push(item);
                return Ok(());
            }
        } else if matches!(
            kind,
            "member.set_name"
                | "member.set_box"
                | "member_box"
                | "folder_presence"
                | entorhinal_core::folder_presence::OP
        ) {
            item["category"] = json!("self_attested_republish");
            // Every computer publishes its folders by itself once it follows
            // the list again, and only when the other computers can read them.
            let publishes_itself = kind == entorhinal_core::folder_presence::OP;
            item["default_action"] = json!(if own && !publishes_itself {
                "republish"
            } else {
                "republish_by_writer"
            });
        } else if !own && authority(kind, &body) {
            item["kind"] = json!("authority_conflict");
            self.blockers.push(item);
            return Ok(());
        } else if bookkeeping(kind) {
            item["category"] = json!(if own {
                "own_change"
            } else {
                "other_computer_change"
            });
            item["default_action"] = json!(if own { "carry" } else { "drop" });
        } else if own && destructive(kind, &body) {
            item["category"] = json!("own_destructive");
            item["default_action"] = json!("require_choice");
            item["choices"] = json!(["apply_again", "leave_untouched"]);
        } else if own {
            item["category"] = json!("own_change");
            item["default_action"] = json!("carry");
            item["choices"] = json!(["carry", "drop"]);
            preview_fonso(local, names, machine_name, &body, &mut item)?;
        } else {
            item["category"] = json!("other_computer_change");
            item["default_action"] = json!("drop");
            item["local_effects"] = local_effects(local, &body);
        }
        if own
            && (matches!(
                item["category"].as_str(),
                Some("own_change" | "own_destructive")
            ) || item["default_action"] == "republish")
        {
            self.replay.push((header.entry_id.clone(), body));
        }
        for field in ["subject", "action", "writer_name"] {
            item[field] = description[field].clone();
        }
        let rows = if bookkeeping(kind)
            || matches!(
                item["category"].as_str(),
                Some("already_present" | "member_not_open" | "self_attested_republish")
            ) {
            &mut self.automatic
        } else {
            &mut self.items
        };
        rows.push(item);
        Ok(())
    }
}

/// Notes that CortexKit keeps for itself. Nobody made them on purpose, so they
/// go along without a question.
fn bookkeeping(kind: &str) -> bool {
    matches!(
        kind,
        entorhinal_core::catalog_use::ENTRY_OP
            | entorhinal_core::catalog_auto_updates::AUDIT_OP
            | entorhinal_core::catalog_auto_updates::TRIED_OP
    )
}

fn destructive(kind: &str, body: &Value) -> bool {
    matches!(
        kind,
        "agent.dispose" | "agent.merge" | "project.remove" | "workspace.remove" | "catalog.remove"
    ) || ["project", "workspace"].iter().any(|table| {
        body["tables"][table]["delete"]
            .as_array()
            .is_some_and(|rows| !rows.is_empty())
    }) || embedded_ops(body).any(|op| matches!(op, "agent.dispose" | "agent.merge"))
}

fn authority(kind: &str, body: &Value) -> bool {
    fn authority_op(op: &str) -> bool {
        op.starts_with("member.")
            || op.starts_with("permission.")
            || op.starts_with("role.")
            || op == entorhinal_core::agent::SET_SUPERVISOR_OP
    }
    authority_op(kind) || embedded_ops(body).any(authority_op)
}

fn embedded_ops(body: &Value) -> impl Iterator<Item = &str> {
    body["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|agent| agent["op"].as_str())
}

fn preview_fonso(
    local: &LocalHistory,
    names: &[Value],
    machine_name: &str,
    body: &Value,
    item: &mut Value,
) -> Result<(), HandlerError> {
    let candidates = if let Some(agents) = body["agents"].as_array() {
        agents.as_slice()
    } else {
        std::slice::from_ref(body)
    };
    let mut fonsos = Vec::new();
    for agent in candidates {
        let Some(id) = agent["agent_id"].as_str() else {
            continue;
        };
        let mut preview = json!({"agent_id": id, "name": agent["row"]["name"]});
        if !local.session_agents.iter().any(|agent| agent == id) {
            preview["no_local_sessions"] = json!(true);
        }
        if let Some(claim) = agent["claims"]
            .get(0)
            .filter(|claim| agent["op"] == "agent.create" && claim["released_at_ms"].is_null())
        {
            let taken = |name: &str| {
                names.iter().any(|row| {
                    row["agent_id"] != id
                        && row["namespace_kind"] == claim["namespace_kind"]
                        && row["namespace_key"] == claim["namespace_key"]
                        && row["name_normalization_version"] == claim["name_normalization_version"]
                        && row["normalized_name"] == name
                })
            };
            if claim["normalized_name"].as_str().is_some_and(taken) {
                let name = agent["row"]["name"].as_str().ok_or_else(mismatch)?;
                preview["renamed_to"] =
                    json!(RegistryStore::reconcile_rename(name, machine_name, taken)?);
            }
        }
        fonsos.push(preview);
    }
    if let [one] = fonsos.as_slice() {
        for field in ["renamed_to", "no_local_sessions"] {
            if let Some(value) = one.get(field) {
                item[field] = value.clone();
            }
        }
    }
    if !fonsos.is_empty() {
        item["fonsos"] = json!(fonsos);
    }
    Ok(())
}

fn local_effects(local: &LocalHistory, body: &Value) -> Value {
    let mut projects = BTreeSet::new();
    let mut workspaces = BTreeSet::new();
    for table in body["tables"]
        .as_object()
        .into_iter()
        .flat_map(|tables| tables.values())
    {
        for row in ["upsert", "delete"]
            .iter()
            .flat_map(|change| table[change].as_array().into_iter().flatten())
        {
            projects.extend(row["project_id"].as_str());
            workspaces.extend(row["workspace_id"].as_str());
        }
    }
    projects.extend(body["project_id"].as_str());
    workspaces.extend(body["workspace_id"].as_str());
    let roots = local.roots.iter().filter(|row| {
        row["project_id"]
            .as_str()
            .is_some_and(|id| projects.contains(id))
    });
    let workspace_roots = local.workspace_roots.iter().filter(|row| {
        row["workspace_id"]
            .as_str()
            .is_some_and(|id| workspaces.contains(id))
    });
    json!({
        "files_untouched": true,
        "message": "Folders and files on this computer stay untouched. Local bindings and approvals shown below detach if their project or workspace no longer survives.",
        "project_ids": projects,
        "workspace_ids": workspaces,
        "local_root_bindings": roots.collect::<Vec<_>>(),
        "local_workspace_roots": workspace_roots.collect::<Vec<_>>(),
    })
}
