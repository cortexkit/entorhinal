//! A restore uses the receiver's participant steps without a hub move record.

use super::{Progress as ReceiverProgress, *};
use crate::{
    door_client::{ArchiveTicket, DoorError, ReleaseOutcome, TakeoverArchive, TakeoverState},
    hub_moves::MOVE_WAITING_OP,
    move_admission::waiting_unsupported,
    session_move::restore_plan::{read_restore_plan, RestorePlan, UNREADABLE},
};

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Progress {
    #[serde(default)]
    takeover_acknowledged: bool,
    #[serde(default)]
    importing: bool,
    #[serde(default)]
    missing: Vec<Missing>,
    failed_step: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Missing {
    module: String,
    optional: bool,
    reason: MissingReason,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum MissingReason {
    Absent,
    FormatUnreadable,
}

pub(super) fn source_cut(row: &AgentMove) -> Result<&str, Failure> {
    row.plan["source_cut_id"]
        .as_str()
        .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))
}

fn step_name(row: &AgentMove, progress: &ReceiverProgress) -> &'static str {
    match row.step {
        Step::PickedUp if !row.plan["participants"].is_array() => "taking_over",
        Step::PickedUp if progress.restore.as_ref().is_some_and(|p| p.importing) => "importing",
        Step::PickedUp => "checking",
        Step::Imported | Step::Staged => "claiming",
        Step::Claimed | Step::Activating => "activating",
        Step::Activated => "releasing",
        _ => "taking_over",
    }
}

fn restore_failure(error: HandlerError) -> Failure {
    Failure::hold(&error.code, error.detail.unwrap_or(Value::Null))
}

fn door_failure(op: &'static str, error: DoorError) -> Failure {
    let mut failure = Failure::hold(error.code(), Value::Null);
    if error.retryable() || error.code() == "cut_not_ready" {
        failure.action = Some(DriverAction::RetryWithinStep);
    }
    if let DoorError::Refused {
        detail, message, ..
    } = error
    {
        failure.detail = detail.clone().unwrap_or(Value::Null);
        failure.refusal = Some(Box::new(PeerRefusal {
            message,
            detail,
            op: Some(op),
        }));
    }
    failure
}

fn retryable(failure: &Failure) -> bool {
    if failure.waits_for_cut() {
        return true;
    }
    if !failure.violation
        && matches!(
            failure.action,
            Some(DriverAction::Retry | DriverAction::RetryWithinStep | DriverAction::RetryLater)
        )
    {
        return true;
    }
    failure.refusal.is_none()
        && (matches!(
            failure.code.as_str(),
            "unavailable"
                | "storage_error"
                | "storage_unavailable"
                | "store_unavailable"
                | "hub_not_ready"
                | "hub_unavailable"
                | "hub_sql_timeout"
        ) || (failure.code == "agent_busy"
            && failure.detail["reason_code"] == "liveness_unknown"
            && failure.detail.get("module_id").is_none()))
}

fn terminal_error(failure: Failure) -> (String, Value) {
    if failure.detail["op"]
        .as_str()
        .is_some_and(|op| op.starts_with("agent_data."))
        && failure.detail.get("code").is_some()
    {
        return (failure.code, failure.detail["detail"].clone());
    }
    if failure.code == "abort" {
        let code = failure.detail["code"]
            .as_str()
            .map(str::to_owned)
            .or_else(|| failure.reason.map(String::from))
            .unwrap_or_else(|| "invalid_state".into());
        return (code, failure.detail);
    }
    (failure.code, failure.detail)
}

fn restore_plan(row: &AgentMove) -> Result<MoveRecord, Failure> {
    Ok(MoveRecord {
        v: 1,
        cut_id: row.cut_id.clone(),
        agent_id: row.agent_id.clone(),
        from: row.peer.clone(),
        to: row.plan["to"]
            .as_str()
            .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?
            .into(),
        state: State::Published,
        claim_version: row
            .claim_version
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?,
        participants: serde_json::from_value(row.plan["participants"].clone())
            .map_err(|_| Failure::hold("plan_malformed", Value::Null))?,
        pin_digest: row.plan["pin_digest"].as_str().map(str::to_owned),
        skipped: Vec::new(),
        waiting: Vec::new(),
        reason: None,
        detail: None,
    })
}

fn freeze_plan(row: &mut AgentMove, plan: RestorePlan) -> Result<(), Failure> {
    let mut formats = BTreeMap::new();
    let mut participants = BTreeMap::new();
    for participant in plan.participants {
        if let Some(writes) = participant.formats {
            formats.insert(participant.module.clone(), writes);
        }
        let refs: Vec<_> = participant
            .refs
            .into_iter()
            .map(|r| wire::MoveRef {
                ref_kind: r.ref_kind,
                reference: r.reference,
            })
            .collect();
        let valid_refs = Refs::new(
            refs.iter()
                .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
                .collect(),
        )
        .is_ok();
        let module_id = participant.module;
        let p = wire::MoveParticipant {
            module_id: module_id.clone(),
            refs,
            external: Vec::new(),
            optional: participant.optional,
            carried: participant.carried,
        };
        if !valid_refs || participants.insert(module_id, p).is_some() {
            return Err(Failure::hold(UNREADABLE, json!({"reason":"invalid"})));
        }
    }
    row.plan["participants"] = json!(participants.into_values().collect::<Vec<_>>());
    row.plan["formats"] = json!(formats);
    if let Some(pin_digest) = plan.pin_digest {
        row.plan["pin_digest"] = json!(pin_digest);
    }
    Ok(())
}

impl Receiver {
    pub(super) async fn tick_restore(
        &mut self,
        mut row: AgentMove,
    ) -> Result<Option<Duration>, HandlerError> {
        let mut progress: ReceiverProgress = row
            .plan
            .get("_receiver")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| HandlerError::new("plan_malformed", error.to_string()))?
            .unwrap_or_default();
        progress.restore.get_or_insert_with(Progress::default);
        self.skip_hub_wait(&mut row, &mut progress)
            .await
            .map_err(|e| HandlerError::new(&e.code, e.detail.to_string()))?;
        let aborting = row.before_boundary() && row.abort_requested.is_some();
        let now = (self.worker.clock)();
        if (!aborting || progress.retry_is_cleanup) && now < progress.retry_at_ms {
            return Ok(Some(
                Duration::from_millis((progress.retry_at_ms - now) as u64).min(POLL),
            ));
        }
        let step = step_name(&row, &progress);
        let result = if aborting {
            self.cleanup_restore(&mut row, &mut progress, step)
                .await
                .map(|()| Duration::ZERO)
        } else {
            self.advance_restore(&mut row, &mut progress).await
        };
        match result {
            Ok(delay) => {
                self.holds.cleared(&row);
                Ok((!row.step.is_terminal()).then_some(delay))
            }
            // Reload the row after a failed terminal checkpoint: the store
            // write may have failed, or only the following gauge update did.
            Err(error) if row.step.is_terminal() => {
                Err(HandlerError::new(&error.code, error.detail.to_string()))
            }
            Err(mut failure) => {
                // Before the residence write is planned, a cut that stays
                // unreadable cancels the restore and keeps the archive.
                let cut_expired = !aborting
                    && row.abort_requested.is_none()
                    && row.before_boundary()
                    && row.claim_take_body.is_none()
                    && progress.cut_wait_expired(&mut failure, now);
                // Once the intent is durable the write might have landed. Only
                // a confirmed loss may turn an uncertain claim into cleanup.
                let retry = !cut_expired
                    && (aborting
                        || !row.before_boundary()
                        || retryable(&failure)
                        || (row.claim_take_body.is_some() && failure.code != "restore_lost"));
                let delay = if retry {
                    let delay = progress.retry(&mut row, &failure, aborting, now);
                    if let Some(refusal) = &failure.refusal {
                        let op = match refusal.op {
                            Some(op) => op,
                            None => failure.detail["op"].as_str().unwrap_or("unknown"),
                        };
                        self.holds.held(
                            &row,
                            op,
                            hold_module(op, failure.detail["module_id"].as_str()),
                            &failure.code,
                            refusal.message.as_deref(),
                            refusal.detail.as_ref().unwrap_or(&Value::Null),
                        );
                    }
                    delay.min(POLL)
                } else {
                    let (code, detail) = if cut_expired {
                        // The participant's own detail is usually empty here;
                        // keep which module and call never became ready.
                        (failure.code, failure.detail)
                    } else {
                        terminal_error(failure)
                    };
                    progress.restore.as_mut().unwrap().failed_step = Some(step.into());
                    row.abort_requested = Some(json!({"reason":code,"detail":detail}));
                    row.protection_ticket = None;
                    progress.retry_at_ms = 0;
                    Duration::ZERO
                };
                self.save(&mut row, &progress)
                    .await
                    .map_err(|e| HandlerError::new(&e.code, e.detail.to_string()))?;
                Ok((!row.step.is_terminal()).then_some(delay))
            }
        }
    }

    async fn advance_restore(
        &mut self,
        row: &mut AgentMove,
        progress: &mut ReceiverProgress,
    ) -> Result<Duration, Failure> {
        let cut = DoorCut {
            cut_id: self.cut.clone(),
        };
        match row.step {
            Step::PickedUp if !row.plan["participants"].is_array() => {
                return self.takeover_restore(row, progress, &cut).await;
            }
            Step::PickedUp => {
                let mut plan = restore_plan(row)?;
                ignore_package_closure(&mut plan, progress);
                self.settle_pending(row, &plan, progress).await?;
                if !progress.restore.as_ref().unwrap().importing {
                    self.preconditions(row, &plan, progress).await?;
                    self.check_diverged(row, &plan, progress).await?;
                    if row.abort_requested.is_some() {
                        return Ok(Duration::ZERO);
                    }
                    // Recheck local writers after the divergence calls, which
                    // can race with a host session starting or writing locally.
                    self.local_writers(&plan, progress).await?;
                    progress.restore.as_mut().unwrap().importing = true;
                    self.save(row, progress).await?;
                }
                if row.abort_requested.is_none() {
                    self.import_participants(row, &plan, progress).await?;
                }
            }
            Step::Imported | Step::Staged => self.claim_restore(row, progress).await?,
            Step::Claimed => {
                // Accept lifts engram's write latch and closes abort. Do not
                // send it until the claim write has made this computer the holder.
                self.worker
                    .door
                    .accept(&cut)
                    .await
                    .map_err(|error| door_failure("cut.accept", error))?;
                Self::step(row, progress, Step::Activating);
                self.save(row, progress).await?;
            }
            Step::Activating => {
                let mut plan = restore_plan(row)?;
                ignore_package_closure(&mut plan, progress);
                self.activate_participants(row, &plan, progress).await?;
                self.install_bindings(row, &plan, progress).await?;
            }
            Step::Activated => {
                let reply = self
                    .worker
                    .door
                    .release(&cut)
                    .await
                    .map_err(|error| door_failure("cut.release", error))?;
                if reply.outcome != ReleaseOutcome::Published {
                    return Err(Failure::hold("door_protocol", Value::Null));
                }
                Self::step(row, progress, Step::Done);
                self.save(row, progress).await?;
            }
            _ => return Err(Failure::hold("invalid_state", Value::Null)),
        }
        Ok(Duration::ZERO)
    }

    async fn takeover_restore(
        &mut self,
        row: &mut AgentMove,
        progress: &mut ReceiverProgress,
        cut: &DoorCut,
    ) -> Result<Duration, Failure> {
        let takeover_polls = std::mem::take(&mut self.takeover_polls);
        let (state, code, detail) = if progress.restore.as_ref().unwrap().takeover_acknowledged {
            let status = self
                .worker
                .door
                .status_hub(cut)
                .await
                .map_err(|error| door_failure("cut.status", error))?;
            let takeover = status
                .takeover
                .ok_or_else(|| Failure::hold("door_protocol", Value::Null))?;
            (takeover.state, takeover.code, takeover.detail)
        } else {
            let archive_id = row
                .archive_id
                .clone()
                .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?;
            let archive = TakeoverArchive {
                archive_id,
                ticket: row
                    .protection_ticket
                    .as_ref()
                    .map(|ticket| ArchiveTicket(ticket.0.clone())),
            };
            progress.takeover_sent = true;
            self.save(row, progress).await?;
            if row.abort_requested.is_some() {
                return Ok(Duration::ZERO);
            }
            let reply = self
                .worker
                .door
                .takeover_archive(&self.cut, &archive)
                .await
                .map_err(|error| {
                    // This cut ID belongs to another operation. Do not send
                    // an abort for it when reporting the collision.
                    if error.code() == "id_reused" {
                        progress.takeover_sent = false;
                    }
                    door_failure("cut.takeover", error)
                })?;
            // A contradictory display label can only stop a restore. The
            // sealed plan, not the label, is what authorizes proceeding.
            if reply
                .agent_id
                .as_ref()
                .is_some_and(|id| id != &row.agent_id)
            {
                return Err(Failure::hold(
                    "archive_agent_mismatch",
                    json!({"agent_id":reply.agent_id}),
                ));
            }
            progress.restore.as_mut().unwrap().takeover_acknowledged = true;
            row.protection_ticket = None;
            self.save(row, progress).await?;
            (reply.takeover, reply.code, None)
        };
        if row.abort_requested.is_some() {
            return Ok(Duration::ZERO);
        }
        match state {
            TakeoverState::Taken => {
                let (plan, items) = read_restore_plan(
                    &self.worker.door,
                    &self.cut,
                    &row.agent_id,
                    source_cut(row)?,
                )
                .await
                .map_err(restore_failure)?;
                let mut carried: Vec<_> = plan
                    .participants
                    .iter()
                    .filter(|p| p.carried)
                    .map(|p| p.module.as_str())
                    .collect();
                if !carried.is_empty() {
                    // The sealed plan is only visible after takeover. Refuse
                    // before calling participants or writing a residence claim.
                    let hub = self
                        .worker
                        .hub()
                        .ok_or_else(|| Failure::hold("hub_not_ready", Value::Null))?;
                    if !hub
                        .fleet_advertises(MOVE_WAITING_OP)
                        .await
                        .map_err(restore_failure)?
                    {
                        carried.sort_unstable();
                        return Err(restore_failure(waiting_unsupported(carried.into_iter())));
                    }
                    progress.hub_items = Some(items);
                }
                freeze_plan(row, plan)?;
                Self::step(row, progress, Step::PickedUp);
                self.save(row, progress).await?;
                Ok(Duration::ZERO)
            }
            TakeoverState::InProgress => {
                self.takeover_polls = takeover_polls.saturating_add(1);
                Ok(backoff(self.takeover_polls).min(super::hub::TAKEOVER_POLL))
            }
            TakeoverState::Failed | TakeoverState::Aborted => Err(Failure::hold(
                code.as_deref()
                    .unwrap_or(if state == TakeoverState::Aborted {
                        "cut_takeover_closed"
                    } else {
                        "failed"
                    }),
                detail.unwrap_or(Value::Null),
            )),
            TakeoverState::NotStarted => Err(Failure::hold("door_protocol", Value::Null)),
        }
    }

    pub(super) async fn check_restore_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut ReceiverProgress,
        supervisor: &SupervisorListResponse,
        catalog: &ModuleTable,
    ) -> Result<(), Failure> {
        if plan.participants.iter().any(|p| p.carried) {
            self.decide_waiting(row, plan, progress, supervisor, catalog)
                .await?;
        }
        if progress.skipped_absent.is_none() {
            let absent = absent_participants(plan, supervisor, catalog);
            let mut missing = Vec::new();
            for participant in &plan.participants {
                let module = &participant.module_id;
                if progress.waits(plan, module) {
                    continue;
                }
                let reason = if absent.contains(&participant) {
                    Some(MissingReason::Absent)
                } else {
                    let configured = supervisor.modules.iter().find(|m| &m.module_id == module);
                    let registered = catalog.running().find(|m| m.module_id.as_ref() == module);
                    if !configured.is_some_and(|m| m.enabled)
                        || !registered.is_some_and(|m| m.ready)
                    {
                        return Err(Failure::hold(
                            "participant_unavailable",
                            json!({"module_id":module}),
                        ));
                    }
                    let client = self.client(module).await?;
                    let description = client
                        .describe()
                        .await
                        .map_err(|e| Failure::participant(module, "agent_data.describe", e))?;
                    let formats = description
                        .formats
                        .map(crate::hub_moves::Formats::from)
                        .filter(|f| f.valid());
                    let unreadable = participant.refs.iter().any(|reference| {
                        let kind = &reference.ref_kind;
                        let written = row.plan["formats"][module][kind].as_str();
                        !description.ref_kinds.contains(kind)
                            || (!participant.carried
                                && !crate::hub_moves::Formats::can_read(formats.as_ref(), written))
                    });
                    unreadable.then_some(MissingReason::FormatUnreadable)
                };
                if let Some(reason) = reason {
                    missing.push(Missing {
                        module: module.clone(),
                        optional: participant.optional,
                        reason,
                    });
                }
            }
            progress.skipped_absent =
                Some(missing.iter().map(|entry| entry.module.clone()).collect());
            progress.restore.as_mut().unwrap().missing = missing;
            self.save(row, progress).await?;
        }
        let missing = &progress.restore.as_ref().unwrap().missing;
        if missing.iter().any(|entry| !entry.optional) {
            return Err(Failure::hold(
                "restore_runner_missing",
                json!({"missing":missing}),
            ));
        }
        Ok(())
    }

    async fn claim_restore(
        &self,
        row: &mut AgentMove,
        progress: &mut ReceiverProgress,
    ) -> Result<(), Failure> {
        fn claim_failure(mut error: HandlerError) -> Failure {
            if error.code == "location_moved" {
                error.code = "restore_lost".into();
            }
            restore_failure(error)
        }

        let hub = self
            .worker
            .hub()
            .ok_or_else(|| Failure::hold("hub_not_ready", Value::Null))?;
        if let Some(body) = &row.claim_take_body {
            let expected = row
                .claim_take_version
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?;
            let landed = hub
                .transfer_restore(&row.agent_id, &self.cut, expected, body, source_cut(row)?)
                .await
                .map_err(claim_failure)?;
            match landed {
                crate::hub_residence::RestoreTransfer::Landed(revision) => {
                    row.claim_landed_version = Some(checked_version(revision)?);
                    Self::step(row, progress, Step::Claimed);
                }
                crate::hub_residence::RestoreTransfer::Replan(body) => {
                    // Send the replacement only after its episode is durable.
                    row.claim_take_body = Some(body);
                }
            }
        } else {
            let generation = row
                .claim_version
                .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?;
            let (expected, body) = hub
                .plan_restore(&row.agent_id, generation, &self.cut, source_cut(row)?)
                .await
                .map_err(claim_failure)?;
            row.claim_take_version = Some(checked_version(expected)?);
            row.claim_take_body = Some(body);
            // The store fences a cancel or retirement against the first claim
            // intent. The next tick reads the durable decision before writing.
            let result = self.save(row, progress).await;
            if result.as_ref().is_err_and(|failure| failure.code == "gone") {
                // No intent was recorded. Let the abort path clean up the imports
                // instead of treating the claim as a write that might have landed.
                row.claim_take_version = None;
                row.claim_take_body = None;
            }
            return result;
        }
        self.save(row, progress).await
    }

    async fn cleanup_restore(
        &mut self,
        row: &mut AgentMove,
        progress: &mut ReceiverProgress,
        step: &str,
    ) -> Result<(), Failure> {
        if progress.restore.as_ref().unwrap().failed_step.is_none() {
            progress.restore.as_mut().unwrap().failed_step = Some(step.into());
            self.save(row, progress).await?;
        }
        if row.plan["participants"].is_array() {
            let mut plan = restore_plan(row)?;
            ignore_package_closure(&mut plan, progress);
            self.settle_pending(row, &plan, progress).await?;
            self.abort_participants(row, &plan, progress).await?;
        }
        if progress.takeover_sent {
            let cut = DoorCut {
                cut_id: self.cut.clone(),
            };
            match self.worker.door.abort_archive(&cut).await {
                Ok(reply) if reply.outcome == ReleaseOutcome::Aborted => {}
                Ok(_) => return Err(Failure::hold("door_protocol", Value::Null)),
                Err(DoorError::Refused { code, .. }) if code == "not_found" => {}
                Err(error) => return Err(door_failure("cut.abort", error)),
            }
        }
        let request = row.abort_requested.as_ref().unwrap_or(&Value::Null);
        row.reason = Some(match request["reason"].as_str() {
            None | Some("operator") => "cancelled".into(),
            Some(code) => code.into(),
        });
        row.detail = request
            .get("detail")
            .filter(|detail| !detail.is_null())
            .cloned();
        Self::step(row, progress, Step::Aborted);
        row.plan["_receiver"] = json!(progress);
        self.worker.save(row, true).await?;
        Ok(())
    }
}
