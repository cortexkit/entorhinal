//! Receiver-side decisions for a move coordinated by the fleet KV.

use super::*;
use crate::door_client::{DoorError, TakeoverState};

/// Per Backup and Restore (`SESSION_WRITER_CONTRACT.md`, "Cut job outcomes"),
/// only these three `cut.takeover` failure codes are retryable; every other
/// code, including unknown ones, is final.
const RETRYABLE_TAKEOVER_FAILURES: &[&str] =
    &["hub_unavailable", "receiver_disk_full", "unavailable"];

fn retryable_takeover_code(code: &str) -> bool {
    RETRYABLE_TAKEOVER_FAILURES.contains(&code)
}
/// The longest wait between checks of a cut that engram is still taking over.
/// Nothing wakes the move when the takeover finishes.
pub(super) const TAKEOVER_POLL: Duration = Duration::from_secs(5);

fn conflict() -> Failure {
    let mut failure = Failure::hold("move_state_conflict", json!({"op":"hub.move"}));
    failure.violation = true;
    failure
}

fn cut_hold(op: &str, error: &DoorError) -> Failure {
    let mut failure = Failure::hold(error.code(), json!({"op":op,"code":error.code()}));
    if let DoorError::Refused {
        message, detail, ..
    } = error
    {
        failure.refusal = Some(Box::new(PeerRefusal {
            message: message.clone(),
            detail: detail.clone(),
            op: None,
        }));
    }
    failure
}

fn cut_failure(op: &str, error: DoorError, claimed: bool) -> Failure {
    let mut failure = cut_hold(op, &error);
    if !error.retryable() {
        failure.action = Some(DriverAction::TerminalForStep);
        if !claimed {
            failure.reason = Some(match &error {
                DoorError::Refused { code, detail, .. }
                    if op == "cut.takeover" && code == "key_unavailable" =>
                {
                    failure.detail["detail"] = json!(detail);
                    failure.detail = wire::bounded_detail(&failure.detail);
                    MoveReason::from(code.clone())
                }
                _ => MoveReason::DoorRefused,
            });
        }
    }
    failure
}

impl Receiver {
    // None means the leader proved the record gone and pre-claim cleanup is safe.
    pub(super) async fn read_hub_move(
        &self,
        checkpoint: &SeenMove,
        row: &AgentMove,
    ) -> Result<Option<(Arc<Residence>, SeenMove)>, Failure> {
        let hub = self
            .worker
            .hub()
            .ok_or_else(|| Failure::hold("hub_not_ready", json!({"op":"hub.move"})))?;
        let failure = match hub.watched_move(&self.cut).await {
            Ok(Some(seen)) => {
                checkpoint.body.pin(&seen.body).map_err(|_| conflict())?;
                return Ok(Some((hub, seen)));
            }
            Ok(None) => conflict(),
            Err(error) => error.into(),
        };
        if matches!(row.step, Step::PickedUp | Step::Imported | Step::Staged)
            && hub
                .move_record_gone(&self.cut, &row.agent_id)
                .await
                .unwrap_or(false)
        {
            return Ok(None);
        }
        Err(failure)
    }

    async fn fetch_cut(
        &self,
        row: &mut AgentMove,
        progress: &mut Progress,
        published: &SeenMove,
    ) -> Result<bool, Failure> {
        if progress.hub_items.is_some() {
            return Ok(true);
        }
        let cut = DoorCut {
            cut_id: self.cut.clone(),
        };
        let previous = if progress.takeover_sent {
            match self.worker.door.status_hub(&cut).await {
                Ok(status) => status.takeover,
                Err(DoorError::Refused { code, .. }) if code == "not_found" => None,
                Err(error) => return Err(cut_failure("cut.status", error, false)),
            }
        } else {
            None
        };
        let takeover = match previous {
            Some(status) if status.state != TakeoverState::NotStarted => status,
            _ => {
                progress.takeover_sent = true;
                self.save(row, progress).await?;
                if row.abort_requested.is_some() {
                    return Ok(false);
                }
                self.worker
                    .door
                    .takeover_hub(&self.cut, &published.writer, &published.body.cut)
                    .await
                    .map_err(|error| {
                        if matches!(&error, DoorError::Refused { code, .. } if retryable_takeover_code(code))
                        {
                            progress.takeover_sent = false;
                            cut_hold("cut.takeover", &error)
                        } else {
                            cut_failure("cut.takeover", error, false)
                        }
                    })?
            }
        };
        match takeover.state {
            TakeoverState::Taken => {
                let read = self
                    .worker
                    .door
                    .read(&cut)
                    .await
                    .map_err(|error| cut_failure("cut.read", error, false))?;
                if read.author != published.writer {
                    return Err(Failure::abort(
                        MoveReason::CutAuthorMismatch,
                        json!({"op":"cut.read"}),
                    ));
                }
                progress.hub_items = Some(read.items);
                self.save(row, progress).await?;
                Ok(true)
            }
            TakeoverState::Failed => {
                let code = takeover.code.unwrap_or_else(|| "failed".into());
                let mut failure = Failure::hold(
                    &code,
                    wire::bounded_detail(
                        &json!({"op":"cut.takeover","code":code,"detail":takeover.detail}),
                    ),
                );
                if retryable_takeover_code(&code) {
                    progress.takeover_sent = false;
                } else {
                    failure.reason = Some(MoveReason::from(code));
                }
                failure.refusal = Some(Box::new(PeerRefusal {
                    message: None,
                    detail: None,
                    op: None,
                }));
                Err(failure)
            }
            _ => Ok(false),
        }
    }

    pub(super) async fn abort_hub_cut(&self) -> Result<(), Failure> {
        let cut = DoorCut {
            cut_id: self.cut.clone(),
        };
        self.worker
            .door
            .abort(&cut)
            .await
            .map(|_| ())
            .map_err(|error| {
                // The move is already aborting. A failed cleanup call must not
                // replace the abort reason with a second abort request.
                let mut failure = cut_hold("cut.abort", &error);
                match failure.code.as_str() {
                    "cut_accepted" => failure.action = Some(DriverAction::TerminalForStep),
                    "caller_forbidden" | "invalid_request" => failure.violation = true,
                    _ => {}
                }
                failure
            })
    }

    pub(super) async fn advance_hub(
        &mut self,
        hub: &Residence,
        seen: &SeenMove,
        published: &SeenMove,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<Duration, Failure> {
        // Any outcome but another unfinished takeover starts the count over.
        let takeover_polls = std::mem::take(&mut self.takeover_polls);
        let state = seen.body.state;
        if !matches!(state, HubState::Published | HubState::Aborted)
            && progress.optional_skips(plan) != seen.body.skipped
        {
            return Err(conflict());
        }
        if row.step == Step::Activated {
            // This computer already wrote `Activated`, but its own watch can
            // still show the record that write replaced.
            if matches!(state, HubState::Handing | HubState::Handed) {
                return Ok(POLL);
            }
            if !matches!(state, HubState::Activated | HubState::Released) {
                return Err(conflict());
            }
            Self::step(row, progress, Step::Done);
            self.save(row, progress).await?;
            return Ok(Duration::ZERO);
        }
        let source_current = hub.move_member(&seen.body.source).await? == Some(published.writer_ep);
        let removed_early =
            !source_current && matches!(state, HubState::Published | HubState::Staged);
        let position = hub.move_position(&seen.body).await;
        let abort_without_residence =
            matches!(state, HubState::Published | HubState::Staged) && removed_early;
        let position = if abort_without_residence || state == HubState::Aborted {
            None
        } else {
            match position {
                Ok(position) => Some(position),
                Err(error) if error.code == "move_state_conflict" => {
                    hub.move_live_position(&seen.body).await.map_err(|e| {
                        if e.code == "move_state_conflict" {
                            conflict()
                        } else {
                            e.into()
                        }
                    })?;
                    return Ok(POLL);
                }
                Err(error) => return Err(error.into()),
            }
        };
        // A pending operator abort wins before we enter Activating. Once a
        // decision is checkpointed, neither a restart nor a stale watch can reverse it.
        if progress.hub_decision.is_none()
            && (row.abort_requested.is_some()
                || removed_early
                || state == HubState::Aborted
                || (state == HubState::Handed && position == Some(MovePosition::Returned))
                || (state == HubState::Handing
                    && !source_current
                    && position == Some(MovePosition::Forced)))
        {
            progress.hub_decision = Some(Decision::Abort);
            if row.abort_requested.is_none() {
                let reason = if state == HubState::Aborted {
                    seen.body.reason.clone().unwrap_or(MoveReason::Operator)
                } else if removed_early || position == Some(MovePosition::Forced) {
                    MoveReason::ClaimMoved
                } else {
                    MoveReason::Operator
                };
                row.abort_requested = Some(json!({"reason":reason,"detail":seen.body.detail}));
            }
            self.save(row, progress).await?;
        }
        if progress.hub_decision == Some(Decision::Abort) {
            let abort = AbortContext {
                position,
                source_current,
                source_episode: published.writer_ep,
            };
            return self.abort_hub(hub, seen, row, plan, progress, abort).await;
        }
        match (row.step, state) {
            (Step::PickedUp, HubState::Published) => {
                if position != Some(MovePosition::Source) {
                    return Err(conflict());
                }
                let fetched = self.fetch_cut(row, progress, published).await?;
                if row.abort_requested.is_some() {
                    return Ok(POLL);
                }
                if !fetched {
                    self.takeover_polls = takeover_polls.saturating_add(1);
                    return Ok(backoff(self.takeover_polls).min(TAKEOVER_POLL));
                }
            }
            (
                Step::Imported,
                HubState::Published | HubState::Staged | HubState::Handing | HubState::Handed,
            ) => {
                if matches!(state, HubState::Published | HubState::Staged)
                    && position != Some(MovePosition::Source)
                {
                    // The residence watch can run ahead of the move watch. After a
                    // restart between writing `Staged` and saving that step, the
                    // move watch can even still show `Published`.
                    if position == Some(MovePosition::Receiver) {
                        return Ok(POLL);
                    }
                    return Err(conflict());
                }
            }
            // `Published` here is the record this computer replaced when it wrote
            // `Staged`: its own watch has not caught up. The source may already
            // have acted on `Staged` and handed over the residence.
            (Step::Staged, HubState::Published | HubState::Staged) => {
                if !matches!(
                    position,
                    Some(MovePosition::Source | MovePosition::Receiver)
                ) {
                    return Err(conflict());
                }
                return Ok(POLL);
            }
            (
                Step::Staged | Step::Claimed | Step::Activating,
                HubState::Handing | HubState::Handed | HubState::Activated | HubState::Released,
            ) => {
                if position != Some(MovePosition::Receiver)
                    || !hub.move_receiver_holds(&seen.body).await?
                {
                    if position == Some(MovePosition::Source)
                        && (state == HubState::Handing
                            || hub.move_live_position(&seen.body).await? == MovePosition::Receiver)
                    {
                        return Ok(POLL);
                    }
                    return Err(conflict());
                }
                if matches!(state, HubState::Activated | HubState::Released)
                    && row.step != Step::Activating
                {
                    return Err(conflict());
                }
                if row.step == Step::Staged {
                    Self::step(row, progress, Step::Claimed);
                    self.save(row, progress).await?;
                    return Ok(Duration::ZERO);
                }
                if row.step == Step::Claimed {
                    self.local_writers(plan, progress).await?;
                    progress.hub_decision = Some(Decision::Activate);
                    Self::step(row, progress, Step::Activating);
                    self.save(row, progress).await?;
                    if row.step != Step::Activating {
                        return Ok(Duration::ZERO);
                    }
                }
                if progress.hub_decision != Some(Decision::Activate) {
                    return Err(conflict());
                }
                if progress.hub_accepted.is_none() {
                    let reply = self
                        .worker
                        .door
                        .accept(&DoorCut {
                            cut_id: self.cut.clone(),
                        })
                        .await
                        .map_err(|error| cut_failure("cut.accept", error, true))?;
                    progress.hub_accepted = Some(reply.lifted);
                    self.save(row, progress).await?;
                }
            }
            _ => return Err(conflict()),
        }
        self.advance(
            row,
            plan,
            progress,
            seen.body.participant_plan(),
            (hub, seen),
        )
        .await?;
        Ok(Duration::ZERO)
    }

    async fn abort_hub(
        &mut self,
        hub: &Residence,
        seen: &SeenMove,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
        abort: AbortContext,
    ) -> Result<Duration, Failure> {
        let AbortContext {
            position,
            source_current,
            source_episode,
        } = abort;
        match seen.body.state {
            HubState::Aborted => {
                match hub.move_live_position(&seen.body).await {
                    Ok(MovePosition::Receiver) => return Err(conflict()),
                    Err(error) if error.code != "move_state_conflict" || source_current => {
                        return Err(error.into())
                    }
                    _ => {}
                };
                self.cleanup(row, plan, progress, None).await?;
                return Ok(Duration::ZERO);
            }
            HubState::Published | HubState::Staged => {
                if source_current {
                    match position {
                        Some(MovePosition::Source) => {}
                        // The source handed over before this computer's move watch
                        // showed it. Wait for `Handed`, then return the residence.
                        Some(MovePosition::Receiver) => return Ok(POLL),
                        _ => return Err(conflict()),
                    }
                }
            }
            HubState::Handing => match position {
                Some(MovePosition::Source | MovePosition::Receiver) => return Ok(POLL),
                Some(MovePosition::Forced) if !source_current => {}
                _ => return Err(conflict()),
            },
            HubState::Handed => {
                match position {
                    Some(MovePosition::Source)
                        if matches!(
                            hub.move_live_position(&seen.body).await?,
                            MovePosition::Receiver | MovePosition::Returned
                        ) =>
                    {
                        return Ok(POLL)
                    }
                    Some(MovePosition::Receiver) => {
                        if progress.hub_return.is_none() {
                            progress.hub_return = Some(
                                hub.plan_transfer(&seen.body, Some(source_episode), None)
                                    .await?,
                            );
                            self.save(row, progress).await?;
                        }
                    }
                    Some(MovePosition::Returned) => {}
                    _ => return Err(conflict()),
                }
                if let Some(intent) = &progress.hub_return {
                    hub.transfer_move(&seen.body, intent, true).await?;
                }
            }
            _ => return Err(conflict()),
        }
        // Write the abort revision before undoing staged data so an in-flight
        // write to handing loses. If it won first, wait for the return of residence.
        let mut body = seen.body.clone();
        body.state = HubState::Aborted;
        if let Some(request) = &row.abort_requested {
            body.reason = request["reason"]
                .as_str()
                .map(|reason| MoveReason::from(reason.to_owned()));
            body.detail = request
                .get("detail")
                .filter(|detail| !detail.is_null())
                .map(wire::bounded_detail);
        }
        match hub.write_move(&body, Some(seen)).await {
            Ok(_) => {}
            Err(error) if error.code == "hub_write_superseded" => {}
            Err(error) => return Err(error.into()),
        }
        Ok(POLL)
    }
}

struct AbortContext {
    position: Option<MovePosition>,
    source_current: bool,
    source_episode: u64,
}

#[cfg(test)]
mod tests {
    use super::retryable_takeover_code;

    #[test]
    fn retryable_takeover_code_matches_engram_cut_job_outcomes() {
        for retryable in ["hub_unavailable", "receiver_disk_full", "unavailable"] {
            assert!(
                retryable_takeover_code(retryable),
                "{retryable} must retry cut.takeover"
            );
        }
        for final_code in [
            "cut_history_lost",
            "cut_history_untrusted",
            "key_unavailable",
            "not_granted",
            "failed",
            "unknown_future_code",
        ] {
            assert!(
                !retryable_takeover_code(final_code),
                "{final_code} must be final on cut.takeover"
            );
        }
    }
}
