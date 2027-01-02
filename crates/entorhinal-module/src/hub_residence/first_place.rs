use std::collections::BTreeMap;

use super::*;

pub(super) const REPAIR_FIRST_PLACE: &str = "residence.repair_first_place";

impl Residence {
    fn recovery_fenced(&self, store: &RegistryStore) -> Result<bool, HandlerError> {
        if self.health.fence.is_active() || store.fence().is_some() {
            return Ok(true);
        }
        let now = self.health.hub.movement.clock_ms(store, (self.clock)())?;
        Ok(store.hub_move_held(now)? || store.pending_hub_join()?.is_some())
    }

    pub(super) async fn recover_first_places(self: &Arc<Self>) -> Result<bool, HandlerError> {
        // A missing local claim is not evidence of absence until the watch
        // has replayed the bucket and the identity log knows our membership.
        if !self.ready() || self.health.fence.is_active() {
            return Ok(false);
        }
        let deadline = Instant::now() + BUDGET;
        let episode = self.backend.writer_episode(deadline).await?;
        if episode == 0 {
            return Ok(false);
        }
        let applied = self.backend.applied(deadline).await?;
        if self.backend.current_member(&self.box_id, applied) != Some(episode) {
            return Ok(false);
        }
        let residence = self.clone();
        let Some((candidates, attempts)) = self
            .sql
            .run(deadline, "first_residence_claims", move |store| {
                if residence.recovery_fenced(store)? {
                    return Ok(None);
                }
                let open_moves: HashSet<_> = store
                    .list_open_agent_moves()?
                    .into_iter()
                    .map(|row| row.agent_id)
                    .collect();
                // Ordinary creation can still finish while its episode is
                // open. Don't compete with it for a first claim.
                let candidates: BTreeSet<_> = store
                    .hub_live_creates_in_earlier_episodes(&residence.box_id, episode)?
                    .into_iter()
                    .filter(|(id, creator_ep)| {
                        !open_moves.contains(id)
                            && residence.backend.episode_closed(
                                &residence.box_id,
                                *creator_ep,
                                applied,
                            )
                    })
                    .map(|(id, _)| id)
                    .collect();
                Ok(Some((
                    candidates,
                    store.open_hub_attempts(REPAIR_FIRST_PLACE)?,
                )))
            })
            .await?
        else {
            return Ok(false);
        };

        let mut unfinished = false;
        let mut open_repairs = BTreeMap::new();
        for attempt in attempts {
            if let Some(id) = attempt.write.key.strip_prefix("residence.").filter(|id| {
                candidates.contains(*id) && attempt.write.request_key == repair_key(id, episode)
            }) {
                open_repairs.insert(id.to_owned(), attempt);
            } else {
                // Ineligibility must not leave a pending repair blocking joins
                // indefinitely, and retrying an old episode can't be authorized.
                let error = HandlerError::new(
                    "residence_create_episode_closed",
                    "the first residence repair is no longer eligible",
                );
                unfinished |=
                    !hub_write::refuse_attempt(&self.sql, &attempt, error, Instant::now() + BUDGET)
                        .await?;
            }
        }

        for agent in candidates {
            let deadline = Instant::now() + BUDGET;
            let slot = key(&agent);
            let request_key = repair_key(&agent, episode);
            // A revision already observed by the watch is enough to rule out
            // repair. Otherwise ask the leader, which also sees unaccepted
            // records and delete markers.
            let watched = self.watched.read().unwrap().revisions.get(&slot).copied();
            let revision = match watched {
                Some(revision) => Some(revision),
                None => self
                    .backend
                    .kv_fence_entry(&slot, deadline)
                    .await?
                    .map(|entry| entry.revision),
            };
            if let Some(revision) = revision {
                tracing::debug!(target: "hub_residence", agent_id = agent, revision, "first residence repair skipped an existing revision");
                if let Some(attempt) = open_repairs.remove(&agent) {
                    // Settle without handing the writer a chance to resend a
                    // claim. Its outcome is immaterial once the key exists.
                    let error =
                        HandlerError::new("revision_moved", "a residence revision already exists");
                    unfinished |=
                        !hub_write::refuse_attempt(&self.sql, &attempt, error, deadline).await?;
                }
                continue;
            }
            let residence = self.clone();
            let id = agent.clone();
            let can_write = self
                .sql
                .run(deadline, "first_residence_unfenced", move |store| {
                    Ok(!residence.recovery_fenced(store)?
                        && store
                            .agent_row(&id)?
                            .is_some_and(|row| row.gone().is_none())
                        && !store
                            .list_open_agent_moves()?
                            .iter()
                            .any(|row| row.agent_id == id))
                })
                .await?;
            if !can_write || !self.ready() || self.health.fence.is_active() {
                continue;
            }
            let digest = hub_write::params_digest(
                REPAIR_FIRST_PLACE,
                &json!({"agent_id":agent,"episode":episode}),
            )?;
            let (expected, record) = Record::forced_first(&self.box_id, episode);
            match self
                .backend
                .write(
                    &hub_write::Request {
                        request_key: &request_key,
                        params_digest: &digest,
                        writer: &self.box_id,
                        writer_ep: episode,
                    },
                    &record.step(REPAIR_FIRST_PLACE, slot, expected),
                    None,
                    None,
                    deadline,
                )
                .await
            {
                Ok(landed) => {
                    tracing::info!(target: "hub_residence", agent_id = agent, episode, revision = landed.position, "recorded the first residence for a Fonso made in a closed episode")
                }
                Err(error) if error.code == "store_unavailable" => return Err(error),
                Err(error) if reclaim_revision_moved(&error, expected) => {
                    tracing::debug!(target: "hub_residence", agent_id = agent, code = error.code, "a residence revision already exists")
                }
                Err(error) => {
                    tracing::debug!(target: "hub_residence", agent_id = agent, code = error.code, "first residence repair has not settled yet");
                    unfinished = true;
                }
            }
        }
        Ok(unfinished)
    }
}

fn repair_key(agent: &str, episode: u64) -> String {
    format!("auto_first_place:{agent}:{episode}")
}
