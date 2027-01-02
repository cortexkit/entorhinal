//! Move coordination on the same watched, authenticated KV as residence.

use super::*;
use crate::hub_moves::{
    self as moves, Move, Node, NodeHold, NodeHoldEntry, Participant, SeenMove, State,
};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Position {
    Source,
    Receiver,
    Returned,
    Forced,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Transfer {
    expected: u64,
    body: Record,
}

pub(crate) enum RestoreTransfer {
    Landed(u64),
    Replan(Value),
}

enum ExpiredWrite {
    Landed(u64),
    Predecessor,
}

fn location_moved(current: &Record) -> HandlerError {
    let mut error = HandlerError::new("location_moved", "the Fonso's residence changed");
    error.detail = Some(json!({"holder":current.holder.computer()}));
    error
}

impl Residence {
    pub(crate) fn move_box(&self) -> &str {
        &self.box_id
    }

    pub(crate) async fn move_member(&self, box_id: &str) -> Result<Option<u64>, HandlerError> {
        if !self.ready() {
            return Err(self.not_ready());
        }
        Ok(self
            .backend
            .current_member(box_id, self.backend.applied(Instant::now() + BUDGET).await?))
    }

    async fn move_cached(&self, key: &str) -> Result<Option<HubKvCached>, HandlerError> {
        if !self.ready() {
            return Err(self.not_ready());
        }
        let row = self.sql.cached(key, Instant::now() + BUDGET).await?;
        let watched = self.watched.read().unwrap();
        if !watched.initial || watched.held.contains(key) {
            return Err(self.not_ready());
        }
        match &row {
            Some(row) => {
                if row.integrity_failed {
                    return Err(bad_record("fleet KV key has an integrity mark"));
                }
                if watched.revisions.get(key) != Some(&row.revision) {
                    return Err(self.not_ready());
                }
            }
            // A KV delivery can commit its row and record its revision after our
            // SQLite read returned None; report hub_not_ready rather than absence.
            None if watched.revisions.contains_key(key) => return Err(self.not_ready()),
            None => {}
        }
        Ok(row)
    }

    pub(crate) async fn watched_move(&self, cut: &str) -> Result<Option<SeenMove>, HandlerError> {
        let key = moves::move_key(cut);
        self.move_cached(&key)
            .await?
            .map(|row| {
                let body = row.body.ok_or_else(moves::conflict)?;
                let record =
                    UnverifiedRecord::parse(&key, row.value.as_deref().unwrap_or_default())?;
                Ok(SeenMove {
                    body: serde_json::from_value(body).map_err(crate::invalid_params)?,
                    revision: row.revision,
                    writer: record.header().writer.clone(),
                    writer_ep: record.header().writer_ep,
                })
            })
            .transpose()
    }

    pub(crate) async fn watched_moves(&self) -> Vec<SeenMove> {
        let cuts: Vec<_> = self
            .watched
            .read()
            .unwrap()
            .revisions
            .keys()
            .filter_map(|key| key.strip_prefix("move.").map(str::to_owned))
            .collect();
        let mut seen = Vec::new();
        for cut in cuts {
            if let Ok(Some(entry)) = self.watched_move(&cut).await {
                seen.push(entry);
            }
        }
        seen
    }

    pub(crate) async fn watched_node(&self, box_id: &str) -> Result<Option<Node>, HandlerError> {
        self.watched_node_body(box_id)
            .await?
            .map(serde_json::from_value)
            .transpose()
            .map_err(crate::invalid_params)
    }

    pub(crate) async fn watched_own_node(&self) -> Result<Option<Node>, HandlerError> {
        self.watched_node(&self.box_id).await
    }

    /// Whether every current fleet member's node record lists `op` in its
    /// `shared_ops`. A member whose record is absent, stale or from an
    /// earlier membership episode counts as not listing it.
    pub(crate) async fn fleet_advertises(&self, op: &str) -> Result<bool, HandlerError> {
        if !self.ready() {
            return Err(self.not_ready());
        }
        let applied = self.backend.applied(Instant::now() + BUDGET).await?;
        let Some(members) = self.backend.current_members(applied) else {
            return Ok(false);
        };
        for (box_id, _) in members {
            if !self
                .watched_node(&box_id)
                .await?
                .is_some_and(|node| node.advertises(op))
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) async fn watched_node_readiness(
        &self,
        box_id: &str,
    ) -> Result<Option<(Node, Option<crate::move_readiness::InstallReadiness>)>, HandlerError> {
        let Some(body) = self.watched_node_body(box_id).await? else {
            return Ok(None);
        };
        let node = Node::deserialize(&body).map_err(crate::invalid_params)?;
        let readiness = crate::move_readiness::InstallReadiness::from_node(&node, &body);
        Ok(Some((node, readiness)))
    }

    async fn watched_node_body(&self, box_id: &str) -> Result<Option<Value>, HandlerError> {
        let key = moves::node_key(box_id);
        let Some(row) = self.move_cached(&key).await? else {
            return Ok(None);
        };
        let Some(body) = row.body else {
            return Ok(None);
        };
        let writer = UnverifiedRecord::parse(&key, row.value.as_deref().unwrap_or_default())?;
        if self.move_member(box_id).await? != Some(writer.header().writer_ep) {
            return Ok(None);
        }
        Ok(Some(body))
    }

    pub(super) async fn judge_move_signal(
        &self,
        key: &str,
        bytes: &[u8],
        old: Option<&HubKvCached>,
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        check_kv_size(key, bytes.len())?;
        let accepted = self.backend.verify(key, bytes, deadline).await?;
        let header = accepted.record.header();
        if let Some(cut) = key.strip_prefix("move.") {
            // A deleted cut id cannot be reused, even with a different plan.
            if old.is_some_and(|row| row.body.is_none() && row.accepted_revision.is_some()) {
                return Err(moves::conflict());
            }
            let body: Move =
                serde_json::from_value(accepted.body.clone()).map_err(crate::invalid_params)?;
            let previous = old
                .and_then(|row| row.body.clone())
                .map(serde_json::from_value)
                .transpose()
                .map_err(crate::invalid_params)?;
            let source_can_abort = if body.state == State::Aborted && header.writer == body.source {
                let residence = key_for_move(&body);
                let has_transfer = |r: &Value| {
                    r["gen"].as_i64() == body.gen_n.checked_add(1)
                        && r["cut_id"].as_str() == Some(body.cut_id.as_str())
                };
                let watched_transfer = self
                    .sql
                    .cached(&residence, deadline)
                    .await?
                    .and_then(|row| row.body)
                    .is_some_and(|r| has_transfer(&r));
                if watched_transfer {
                    false
                } else if let Some(bytes) = self
                    .backend
                    .kv_fence_entry(&residence, deadline)
                    .await?
                    .and_then(|row| row.value)
                {
                    // A watch can skip the handing revision and lag behind the residence write.
                    !has_transfer(
                        &self
                            .backend
                            .verify(&residence, &bytes, deadline)
                            .await?
                            .body,
                    )
                } else {
                    true
                }
            } else {
                false
            };
            body.judge(cut, &header.writer, previous.as_ref(), source_can_abort)?;
        } else if let Some(box_id) = key.strip_prefix("node.") {
            let body: Node =
                serde_json::from_value(accepted.body.clone()).map_err(crate::invalid_params)?;
            if header.writer != box_id || !body.valid_advertisement(box_id) {
                return Err(bad_record("invalid participant advertisement"));
            }
        } else if let Some(box_id) = key.strip_prefix("nodehold.") {
            let body = NodeHold::deserialize(&accepted.body).map_err(crate::invalid_params)?;
            if header.writer != box_id || !body.valid_for(box_id) {
                return Err(bad_record("invalid receiver holds"));
            }
        }
        Ok(accepted)
    }

    pub(crate) async fn move_origin(&self, agent: &str) -> Result<(i64, String), HandlerError> {
        let Some((record, _)) = self.move_residence(agent).await? else {
            return Err(HandlerError::new(
                "not_holder",
                "claim the Fonso before moving it",
            ));
        };
        if record.holder.archive_id().is_some() {
            return Err(HandlerError::new("not_holder", "the Fonso is archived"));
        }
        if record.holder.computer() != Some(self.box_id.as_str())
            || self.move_member(&self.box_id).await? != Some(record.holder_ep)
        {
            return Err(HandlerError::new(
                "not_holder",
                "residence is held elsewhere",
            ));
        }
        Ok((record.gen, self.box_id.clone()))
    }

    async fn move_residence(&self, agent: &str) -> Result<Option<(Record, u64)>, HandlerError> {
        let Some(row) = self.move_cached(&key(agent)).await? else {
            return Ok(None);
        };
        let body = row.body.ok_or_else(moves::conflict)?;
        Ok(Some((
            serde_json::from_value(body).map_err(crate::invalid_params)?,
            row.revision,
        )))
    }

    pub(crate) async fn move_position(&self, body: &Move) -> Result<Position, HandlerError> {
        let (r, _) = self
            .move_residence(&body.agent_id)
            .await?
            .ok_or_else(moves::conflict)?;
        position(body, &r)
    }

    pub(crate) async fn move_receiver_holds(&self, body: &Move) -> Result<bool, HandlerError> {
        let (r, _) = self
            .move_residence(&body.agent_id)
            .await?
            .ok_or_else(moves::conflict)?;
        Ok(self.box_id == body.receiver
            && position(body, &r)? == Position::Receiver
            && self.move_member(&body.receiver).await? == Some(r.holder_ep))
    }

    // The move and residence records can arrive in either order. A current
    // hub read distinguishes a lagging watch from records that disagree.
    pub(crate) async fn move_live_position(&self, body: &Move) -> Result<Position, HandlerError> {
        let (r, _) = self
            .move_live_residence(&body.agent_id, Instant::now() + BUDGET)
            .await?;
        position(body, &r)
    }

    async fn move_live_residence(
        &self,
        agent: &str,
        deadline: Instant,
    ) -> Result<(Record, u64), HandlerError> {
        let key = key(agent);
        let entry = self
            .backend
            .kv_fence_entry(&key, deadline)
            .await?
            .ok_or_else(moves::conflict)?;
        let bytes = entry.value.ok_or_else(moves::conflict)?;
        let r = self.backend.verify(&key, &bytes, deadline).await?;
        Ok((
            serde_json::from_value(r.body).map_err(crate::invalid_params)?,
            entry.revision,
        ))
    }

    pub(crate) async fn move_record_gone(
        &self,
        cut: &str,
        agent: &str,
    ) -> Result<bool, HandlerError> {
        let incarnation = {
            let watched = self.watched.read().unwrap();
            if !self.ready_with(&watched) {
                return Ok(false);
            }
            watched.incarnation
        };
        let deadline = Instant::now() + BUDGET;
        // A replay can skip the terminal Put and refuse its tombstone if the
        // cache still has a nonterminal move. Use the leader for both facts
        // rather than treating a missing or refused watch entry as proof.
        if self
            .backend
            .kv_fence_entry(&moves::move_key(cut), deadline)
            .await?
            .is_some_and(|entry| entry.value.is_some())
        {
            return Ok(false);
        }
        let (residence, revision) = self.move_live_residence(agent, deadline).await?;
        // The watch checks the residence transition as well as the signature.
        // Require it to have admitted the same revision the leader returned.
        let residence_key = key(agent);
        let watched = self.watched.read().unwrap();
        Ok(watched.incarnation == incarnation
            && self.ready_with(&watched)
            && !watched.held.contains(&residence_key)
            && watched.revisions.get(&residence_key) == Some(&revision)
            && residence.holder.computer() != Some(self.box_id.as_str()))
    }

    pub(crate) async fn plan_transfer(
        &self,
        body: &Move,
        return_to_episode: Option<u64>,
        target_name: Option<&str>,
    ) -> Result<Transfer, HandlerError> {
        let (previous, expected) = self
            .move_residence(&body.agent_id)
            .await?
            .ok_or_else(moves::conflict)?;
        let (sender, target, current) = if return_to_episode.is_some() {
            (&body.receiver, &body.source, Position::Receiver)
        } else {
            (&body.source, &body.receiver, Position::Source)
        };
        if sender != &self.box_id
            || previous.holder.computer() != Some(self.box_id.as_str())
            || self.move_member(sender).await? != Some(previous.holder_ep)
            || position(body, &previous)? != current
        {
            return Err(moves::conflict());
        }
        let target_episode = match return_to_episode {
            Some(episode) => episode,
            None => self.move_member(target).await?.ok_or_else(|| {
                crate::move_admission::part_unavailable_on_target(
                    crate::MODULE_ID,
                    "Fonsos and Projects",
                    target_name.unwrap_or("the target computer"),
                )
            })?,
        };
        let mut next = Record::new(
            target,
            target_episode,
            previous.gen.checked_add(1).ok_or_else(moves::conflict)?,
            false,
        );
        next.writer.clone_from(sender);
        if return_to_episode.is_none() {
            next.cut_id = Some(body.cut_id.clone());
        }
        Ok(Transfer {
            expected,
            body: next,
        })
    }

    pub(crate) async fn transfer_move(
        &self,
        body: &Move,
        intent: &Transfer,
        returning: bool,
    ) -> Result<(), HandlerError> {
        let name = if returning {
            "move.return"
        } else {
            "move.transfer"
        };
        self.write_move_step(
            &body.cut_id,
            intent
                .body
                .clone()
                .step(name, key_for_move(body), intent.expected),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn plan_archive(
        &self,
        agent: &str,
        generation: i64,
        cut: &str,
        archive_id: &str,
    ) -> Result<(u64, u64, Value), HandlerError> {
        let (previous, expected) = self
            .move_residence(agent)
            .await?
            .ok_or_else(|| self.not_ready())?;
        if previous.gen < generation {
            return Err(self.not_ready());
        }
        if previous.gen != generation
            || previous.holder.computer() != Some(self.box_id.as_str())
            || self.move_member(&self.box_id).await? != Some(previous.holder_ep)
        {
            return Err(location_moved(&previous));
        }
        let next = generation
            .checked_add(1)
            .ok_or_else(|| bad_record("residence generation exhausted"))?;
        let mut body = Record::new(&self.box_id, 0, next, false);
        body.holder = Holder::Tagged(TaggedHolder::Archive {
            archive_id: archive_id.into(),
        });
        body.cut_id = Some(cut.into());
        if !body.valid_archive() || archive_id != cut {
            return Err(bad_record("invalid archive residence body"));
        }
        Ok((expected, previous.holder_ep, json!(body)))
    }

    pub(crate) async fn transfer_archive(
        &self,
        agent: &str,
        cut: &str,
        expected: u64,
        writer_ep: u64,
        body: &Value,
    ) -> Result<u64, HandlerError> {
        let intent = Record::deserialize(body).map_err(crate::invalid_params)?;
        if !intent.valid_archive()
            || intent.writer != self.box_id
            || intent.cut_id.as_deref() != Some(cut)
            || intent.holder.archive_id() != Some(cut)
        {
            return Err(bad_record("invalid archive swap intent"));
        }
        if self.backend.writer_episode(Instant::now() + BUDGET).await? != writer_ep {
            return match self.settle_expired_write(agent, expected, writer_ep, &intent, |previous| {
                previous.holder.computer() == Some(self.box_id.as_str())
                    && previous.holder_ep == writer_ep
            }).await? {
                ExpiredWrite::Landed(revision) => Ok(revision),
                ExpiredWrite::Predecessor => Err(HandlerError::new(
                    "membership_changed",
                    "the archive was not installed and the current episode does not hold the predecessor",
                )),
            };
        }
        let result = self
            .write_step(
                cut,
                intent
                    .clone()
                    .step("archive.transfer", key(agent), expected),
                Some(writer_ep),
            )
            .await;
        let Err(error) = &result else { return result };
        let Some((current, revision)) = self.move_residence(agent).await? else {
            return result;
        };
        if revision > expected && current.gen == intent.gen {
            // A different accepted body at the same next generation proves
            // the compare-and-swap lost. A later generation alone does not:
            // our archive could already have been restored.
            return if json!(current) == *body {
                Ok(revision)
            } else {
                Err(location_moved(&current))
            };
        }
        if error.code == "hub_write_superseded" && revision > expected {
            return Err(location_moved(&current));
        }
        result
    }

    pub(crate) fn restore_writer(
        &self,
        store: &RegistryStore,
        agent: &str,
        generation: i64,
        archive_id: &str,
    ) -> Result<String, HandlerError> {
        let cached = store
            .hub_kv_cached(&key(agent))?
            .ok_or_else(|| self.not_ready())?;
        if cached.integrity_failed || !self.fresh(agent, Some(cached.revision)) {
            return Err(self.not_ready());
        }
        let record: Record = serde_json::from_value(cached.body.ok_or_else(|| self.not_ready())?)
            .map_err(crate::invalid_params)?;
        if record.gen != generation
            || record.holder.archive_id() != Some(archive_id)
            || record.cut_id.as_deref() != Some(archive_id)
        {
            return Err(self.not_ready());
        }
        Ok(record.writer)
    }

    pub(crate) async fn plan_restore(
        &self,
        agent: &str,
        generation: i64,
        cut: &str,
        archive_id: &str,
    ) -> Result<(u64, Value), HandlerError> {
        let (previous, expected) = self
            .move_residence(agent)
            .await?
            .ok_or_else(|| self.not_ready())?;
        if previous.gen < generation {
            return Err(self.not_ready());
        }
        if previous.gen != generation
            || previous.holder.archive_id() != Some(archive_id)
            || previous.cut_id.as_deref() != Some(archive_id)
        {
            return Err(location_moved(&previous));
        }
        let episode = self
            .move_member(&self.box_id)
            .await?
            .ok_or_else(|| self.not_ready())?;
        let next = generation
            .checked_add(1)
            .ok_or_else(|| bad_record("residence generation exhausted"))?;
        let mut body = Record::new(&self.box_id, episode, next, false);
        body.cut_id = Some(cut.into());
        Ok((expected, json!(body)))
    }

    pub(crate) async fn transfer_restore(
        &self,
        agent: &str,
        cut: &str,
        expected: u64,
        body: &Value,
        archive: &str,
    ) -> Result<RestoreTransfer, HandlerError> {
        let intent = Record::deserialize(body).map_err(crate::invalid_params)?;
        if intent.holder.computer() != Some(self.box_id.as_str())
            || intent.writer != self.box_id
            || intent.cut_id.as_deref() != Some(cut)
            || intent.forced
            || intent.seeded == Some(true)
        {
            return Err(bad_record("invalid restore claim intent"));
        }
        let writer_ep = self.backend.writer_episode(Instant::now() + BUDGET).await?;
        if writer_ep != intent.holder_ep {
            return match self
                .settle_expired_write(agent, expected, intent.holder_ep, &intent, |previous| {
                    previous.holder.archive_id() == Some(archive)
                        && previous.cut_id.as_deref() == Some(archive)
                })
                .await?
            {
                ExpiredWrite::Landed(revision) => Ok(RestoreTransfer::Landed(revision)),
                ExpiredWrite::Predecessor => {
                    let mut replacement = intent;
                    replacement.holder_ep = writer_ep;
                    Ok(RestoreTransfer::Replan(json!(replacement)))
                }
            };
        }
        let result = self
            .write_step(
                cut,
                intent.clone().step("archive.restore", key(agent), expected),
                Some(writer_ep),
            )
            .await;
        let Err(error) = &result else {
            return result.map(RestoreTransfer::Landed);
        };
        let Some((current, revision)) = self.move_residence(agent).await? else {
            return result.map(RestoreTransfer::Landed);
        };
        if revision > expected && current.gen == intent.gen {
            return if json!(current) == *body {
                Ok(RestoreTransfer::Landed(revision))
            } else {
                Err(location_moved(&current))
            };
        }
        // A later generation does not prove that our claim lost unless the
        // write operation confirms that it did not land.
        if error.code == "hub_write_superseded" && revision > expected {
            return Err(location_moved(&current));
        }
        result.map(RestoreTransfer::Landed)
    }

    async fn settle_expired_write(
        &self,
        agent: &str,
        expected: u64,
        episode: u64,
        intent: &Record,
        is_predecessor: impl FnOnce(&Record) -> bool,
    ) -> Result<ExpiredWrite, HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let key = key(agent);
        let entry = self
            .backend
            .kv_fence_entry(&key, deadline)
            .await?
            .ok_or_else(|| self.not_ready())?;
        let bytes = entry.value.ok_or_else(|| self.not_ready())?;
        check_kv_size(&key, bytes.len())?;
        let accepted = self.backend.verify(&key, &bytes, deadline).await?;
        let record: Record =
            serde_json::from_value(accepted.body).map_err(crate::invalid_params)?;
        let header = accepted.record.header();
        if header.kind != "residence" || header.writer != record.writer {
            return Err(self.not_ready());
        }
        if entry.revision == expected
            && record.gen.checked_add(1) == Some(intent.gen)
            && is_predecessor(&record)
        {
            return Ok(ExpiredWrite::Predecessor);
        }
        if entry.revision > expected
            && header.writer_ep == episode
            && json!(record) == json!(intent)
        {
            return Ok(ExpiredWrite::Landed(entry.revision));
        }
        // The last value cannot prove what happened if the predecessor is gone
        // and the saved intent is not there either.
        Err(self.not_ready())
    }

    pub(crate) async fn write_move(
        &self,
        body: &Move,
        old: Option<&SeenMove>,
    ) -> Result<u64, HandlerError> {
        body.check_send(old.map(|old| old.body.state), self.box_id == body.source)?;
        if self.box_id != body.source && self.box_id != body.receiver {
            return Err(moves::conflict());
        }
        if let Some(old) = old {
            old.body.pin(body)?;
        }
        self.write_move_step(
            &body.cut_id,
            Step {
                name: format!("move.{}", body.state.name()),
                key: moves::move_key(&body.cut_id),
                expected: old.map_or(0, |old| old.revision),
                payload: Payload::Record {
                    kind: "move".into(),
                    body: json!(body),
                    snapshot_id: None,
                },
            },
        )
        .await
    }

    async fn write_move_step(&self, id: &str, step: Step) -> Result<u64, HandlerError> {
        self.write_step(id, step, None).await
    }

    async fn write_step(
        &self,
        id: &str,
        step: Step,
        writer_ep: Option<u64>,
    ) -> Result<u64, HandlerError> {
        let body = match &step.payload {
            Payload::Record { body, .. } => body.clone(),
            Payload::Delete => Value::Null,
        };
        let digest = hub_write::params_digest(&step.name, &json!([step.key, step.expected, body]))?;
        let writer_ep = match writer_ep {
            Some(episode) => episode,
            None => self.backend.writer_episode(Instant::now() + BUDGET).await?,
        };
        let request_key = if step.name == "archive.restore" {
            // After this computer rejoins, a restore plans its claim again
            // against the same predecessor revision. The writer episode in the
            // key keeps the hub writer from replaying the attempt saved under
            // the closed membership episode.
            format!("{}:{id}:{}:{writer_ep}", step.name, step.expected)
        } else {
            format!("{}:{id}:{}", step.name, step.expected)
        };
        let request = hub_write::Request {
            request_key: &request_key,
            params_digest: &digest,
            writer: &self.box_id,
            writer_ep,
        };
        let result = self
            .backend
            .write(&request, &step, None, None, Instant::now() + BUDGET)
            .await?;
        // A settled delete may have no useful new position.
        Ok(result.position.unwrap_or_default())
    }

    pub(crate) async fn publish_node_holds(
        &self,
        holds: BTreeMap<String, NodeHoldEntry>,
        now_ms: i64,
    ) -> Result<(), HandlerError> {
        let key = moves::node_hold_key(&self.box_id);
        let previous = self.move_cached(&key).await?;
        let prior = previous
            .as_ref()
            .and_then(|row| row.body.as_ref())
            .map(NodeHold::deserialize)
            .transpose()
            .map_err(crate::invalid_params)?;
        if prior.as_ref().map_or(holds.is_empty(), |prior| {
            prior.holds.len() == holds.len()
                && holds.iter().all(|(cut, entry)| {
                    prior.holds.get(cut).is_some_and(|last| {
                        entry.same_hold(last)
                            && last.fresh(now_ms)
                            && now_ms.saturating_sub(last.updated_at) < moves::NODE_HOLD_REFRESH_MS
                    })
                })
        }) {
            return Ok(());
        }
        let body = NodeHold {
            v: 1,
            box_id: self.box_id.clone(),
            holds,
        };
        if !body.valid_for(&self.box_id) {
            return Err(bad_record("invalid receiver holds"));
        }

        // Reuse an attempt for the same facts during one refresh window. A
        // changed map or a later window can replace it at the same predecessor
        // without retrying an obsolete hold or indefinitely reusing its timestamp.
        let facts: BTreeMap<_, _> = body
            .holds
            .iter()
            .map(|(cut, entry)| (cut, (&entry.op, &entry.code, &entry.message)))
            .collect();
        let name = "nodehold.publish";
        let digest = hub_write::params_digest(name, &json!(facts))?;
        let expected = previous.map_or(0, |row| row.revision);
        let deadline = Instant::now() + BUDGET;
        let episode = self.backend.writer_episode(deadline).await?;
        let hub = self.health.hub.movement.installed_id().unwrap_or_default();
        let window = now_ms / moves::NODE_HOLD_REFRESH_MS;
        let request_key = format!("{name}:{hub}:{key}:{episode}:{expected}:{window}:{digest}");
        let request = hub_write::Request {
            request_key: &request_key,
            params_digest: &digest,
            writer: &self.box_id,
            writer_ep: episode,
        };
        // Older readers ignore unknown Puts but reject unknown Deletes. Clearing
        // the last hold always puts an empty map, even during a rolling upgrade.
        let step = Step {
            name: name.into(),
            key,
            expected,
            payload: Payload::Record {
                kind: "nodehold".into(),
                body: json!(body),
                snapshot_id: None,
            },
        };
        self.backend
            .write(&request, &step, None, None, deadline)
            .await?;
        Ok(())
    }

    pub(crate) async fn advertise_node(
        &self,
        participants: Vec<Participant>,
        engram_hub_cuts: bool,
    ) -> Result<(), HandlerError> {
        let mut shared_ops: Vec<String> = vec![
            entorhinal_core::agent::SET_SUPERVISOR_OP.into(),
            entorhinal_core::agent::HEAD_HANDOVER_OP.into(),
            entorhinal_core::catalog_auto_updates::AUDIT_OP.into(),
            entorhinal_core::catalog_auto_updates::TRIED_OP.into(),
            entorhinal_core::catalog_auto_updates::SET_OP.into(),
            entorhinal_core::catalog_install_target::CUTOVER.into(),
            entorhinal_core::catalog_install_target::CONNECT_REF_OP.into(),
            entorhinal_core::catalog_default_install::SHARED_OP.into(),
            entorhinal_core::catalog_pin_source::SHARED_OP.into(),
            entorhinal_core::catalog_install_target::INSTALL_SET.into(),
            entorhinal_core::catalog_install_target::SET_OP.into(),
            entorhinal_core::folder_presence::OP.into(),
            entorhinal_core::hub_store::MEMBER_VOUCH.into(),
            entorhinal_core::mail_assignments::SHARED_OP.into(),
            entorhinal_core::mail_assignments::END_ALL_OP.into(),
            entorhinal_core::project_removal_receipt::SHARED_OP.into(),
            entorhinal_core::PROJECT_ROOTLESS_OP.into(),
            entorhinal_core::UNPLACE_PROJECT_OP.into(),
            crate::hub_moves::MOVE_WAITING_OP.into(),
        ];
        // Readers require the list sorted.
        shared_ops.sort();
        let shared_ops = Some(shared_ops);
        let candidate = json!(Node {
            v: 1,
            box_id: self.box_id.clone(),
            participants,
            engram_hub_cuts,
            shared_ops,
            install_pin_digest: None,
            install_incarnation_digest: None,
            install_trust_waiting: None,
            written_at: (self.clock)()
        });
        self.publish_node(candidate, false).await
    }

    pub(crate) async fn refresh_node_readiness(&self) -> Result<(), HandlerError> {
        // Discovery can be down while the install set changes. Keep the last
        // verified declarations in that case, but never invent a first one.
        let Some(mut candidate) = self.watched_node_body(&self.box_id).await? else {
            return Ok(());
        };
        candidate["written_at"] = json!((self.clock)());
        self.publish_node(candidate, true).await
    }

    async fn publish_node(
        &self,
        mut candidate: Value,
        keep_declarations: bool,
    ) -> Result<(), HandlerError> {
        let key = moves::node_key(&self.box_id);
        let deadline = Instant::now() + BUDGET;
        let readiness = self
            .sql
            .run(
                deadline,
                "read install readiness",
                crate::move_readiness::InstallReadiness::read,
            )
            .await?;
        let overflow =
            readiness.write_to_node(&key, &self.box_id, &mut candidate, keep_declarations)?;
        {
            let mut last = self.node_overflow.lock().unwrap();
            if *last != overflow {
                if let Some(reduced) = &overflow {
                    tracing::warn!(
                        reason = "sealed_size_limit",
                        full_bytes = reduced.full_bytes,
                        published_bytes = reduced.published_bytes,
                        limit_bytes = crate::hub_transport::kv_value_limit(&key),
                        participants_dropped = reduced.participants_dropped,
                        waiting_total = reduced.waiting_total,
                        waiting_published = reduced.waiting_published,
                        readiness_reduced = reduced.readiness_reduced,
                        "node advertisement exceeds size limit; reducing data before publishing"
                    );
                }
                *last = overflow;
            }
        }
        let previous = self.move_cached(&key).await?;
        if let Some(mut advertised) = self.watched_node_body(&self.box_id).await? {
            advertised["written_at"] = candidate["written_at"].clone();
            if advertised == candidate {
                return Ok(());
            }
        }
        let expected = previous.as_ref().map_or(0, |row| row.revision);
        // Revisions can repeat on a new hub. Keep attempts scoped to their hub.
        let attempt_id = self.health.hub.movement.installed_id().map_or_else(
            || self.box_id.clone(),
            |hub| format!("{hub}:{}", self.box_id),
        );
        let request_key = format!("node.advertise:{attempt_id}:{expected}");
        if let Some(attempt) = self.sql.attempt(&request_key, deadline).await? {
            let saved = self
                .backend
                .verify(&key, &attempt.write.value, deadline)
                .await?;
            let mut retry = candidate.clone();
            retry["written_at"] = saved.body["written_at"].clone();
            if saved.writer_current && saved.body == retry {
                // Retry the same facts with the original timestamp and digest.
                candidate = retry;
            } else {
                // The old send may still land. Only one write can replace
                // the same predecessor revision at the broker.
                let discarded = self
                    .sql
                    .run(
                        deadline,
                        "discard obsolete node advertisement",
                        move |store| Ok(store.discard_node_advertisement_attempt(&attempt)?),
                    )
                    .await?;
                if !discarded {
                    return Err(HandlerError::new(
                        "hub_not_ready",
                        "node advertisement attempt changed while refreshing",
                    ));
                }
            }
        }
        self.write_move_step(
            &attempt_id,
            Step {
                name: "node.advertise".into(),
                key,
                expected,
                payload: Payload::Record {
                    kind: "node".into(),
                    body: candidate,
                    snapshot_id: None,
                },
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn reap_move(
        &self,
        seen: &SeenMove,
        source_done: bool,
        now_ms: i64,
    ) -> Result<(), HandlerError> {
        if !seen.body.state.terminal() {
            return Ok(());
        }
        let key = moves::move_key(&seen.body.cut_id);
        let Some(created) = self.watched.read().unwrap().move_times.get(&key).copied() else {
            return Ok(());
        };
        let age = now_ms.saturating_sub(created);
        if age < moves::WEEK
            && !(source_done && seen.body.source == self.box_id && age >= moves::HOUR)
        {
            return Ok(());
        }
        self.write_move_step(
            &seen.body.cut_id,
            Step {
                name: "move.delete".into(),
                key,
                expected: seen.revision,
                payload: Payload::Delete,
            },
        )
        .await?;
        Ok(())
    }
}

fn key_for_move(body: &Move) -> String {
    key(&body.agent_id)
}

fn position(body: &Move, r: &Record) -> Result<Position, HandlerError> {
    let holder = r.holder.computer().ok_or_else(moves::conflict)?;
    if r.gen == body.gen_n && holder == body.source {
        Ok(Position::Source)
    } else if r.gen == body.gen_n + 1
        && holder == body.receiver
        && r.cut_id.as_deref() == Some(&body.cut_id)
        && !r.forced
        && r.writer == body.source
    {
        Ok(Position::Receiver)
    } else if r.gen == body.gen_n + 2
        && holder == body.source
        && r.cut_id.is_none()
        && !r.forced
        && r.writer == body.receiver
    {
        Ok(Position::Returned)
    } else if r.gen == body.gen_n + 1 && r.forced {
        Ok(Position::Forced)
    } else {
        Err(moves::conflict())
    }
}
