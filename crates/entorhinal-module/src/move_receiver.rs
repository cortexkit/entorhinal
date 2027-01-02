//! Receive hub-published moves, import their data, then make them live.

use crate::module_table::ModuleTable;
use crate::{
    door_client::CutRequest as DoorCut,
    hub_moves::{Decision, SeenMove, State as HubState},
    hub_residence::{MovePosition, MoveTransfer, Residence},
    move_driver::{
        backoff, cut_not_ready, cut_wait_expired, digest_reason, hold_module, participant_action,
        retry_wait, skipped_streams, HoldLog, HubReady, PeerRefusal, RefusalLog, SkippedStreams,
        Worker, CUT_NOT_READY_NOTE, POLL,
    },
    participant_client::{AgentRef, ClientError, CutRequest, ImportReply, ParticipantClient, Refs},
    participant_discovery::Participant,
    session_move::StagedError,
    HandlerError, LivenessState, SessionKey,
};
use cortexkit_role_agent_data::errors::DriverAction;
use cortexkit_role_agent_data::{
    busy::BusyState,
    describe::CARRIED_IMPORT,
    diverged::DivergedState,
    request::{Carried, CarriedKind, CarriedStream},
};
use entorhinal_core::{
    move_record::{self as wire, MoveReason, MoveRecord, MoveRecordState as State},
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep as Step},
    session_carry::{
        is_binding_ref_kind, CarriedAgentState, CarriedInstall, SESSION_BINDINGS_KIND,
    },
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};
use subc_client_rs::SupervisorListResponse;

mod hub;
mod restore;

const MOVE_RECORD_GONE: &str = "move_record_gone";
/// The longest wait between checks of a Fonso that is still working here.
const AGENT_BUSY_RETRY: Duration = Duration::from_secs(10);

fn error(code: &str) -> HandlerError {
    HandlerError::new(code, code)
}
fn checked_version(version: u64) -> Result<i64, HandlerError> {
    i64::try_from(version).map_err(|_| error("record_version_unknown"))
}

fn pickup_row(record: &MoveRecord, peer: &str, version: i64, now: i64) -> AgentMove {
    AgentMove {
        cut_id: record.cut_id.clone(),
        agent_id: record.agent_id.clone(),
        side: MoveSide::Receiver,
        peer: peer.to_owned(),
        step: Step::PickedUp,
        plan: json!(record),
        request_body: None,
        record_version: version,
        claim_version: Some(record.claim_version as i64),
        claim_take_body: None,
        claim_take_version: None,
        claim_landed_version: None,
        seal_sent: false,
        abort_requested: None,
        hold: None,
        cut_accept: None,
        reason: None,
        detail: None,
        request_key: None,
        attempts: 0,
        activated_at_ms: None,
        created_at_ms: now,
        updated_at_ms: now,
        kind: None,
        archive_id: None,
        protection_ticket: None,
    }
}

pub(crate) async fn poll_hub(worker: &Worker, hub: &Residence) -> Result<(), HandlerError> {
    for seen in hub.watched_moves().await {
        let cut = seen.body.cut_id.clone();
        if seen.body.receiver != hub.move_box() || seen.body.state != HubState::Published {
            continue;
        }
        let lookup = cut.clone();
        if worker.sql(move |s| s.agent_move(&lookup)).await?.is_some() {
            continue;
        }
        let plan = seen.body.participant_plan();
        let mut row = pickup_row(
            &plan,
            &seen.writer,
            checked_version(seen.revision)?,
            (worker.clock)(),
        );
        row.plan["_hub_move"] = json!(seen);
        if let Err(e) = worker.sql(move |s| Ok(s.admit_received_move(&row))).await? {
            if !matches!(e.code.as_str(), "move_in_progress" | "move_cap") {
                tracing::debug!(code = e.code, "hub move not admitted");
            }
        }
    }
    Ok(())
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Progress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hub_decision: Option<Decision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hub_return: Option<MoveTransfer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hub_items: Option<Vec<crate::door_client::CutItem>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hub_accepted: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    hub_activated: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    hub_imported: Vec<String>,
    #[serde(default)]
    aborted: Vec<String>,
    #[serde(default)]
    touched: Vec<String>,
    #[serde(default)]
    errors: Vec<Value>,
    #[serde(default)]
    retry_at_ms: i64,
    /// A forward retry must not delay a newly requested abort.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retry_is_cleanup: bool,
    /// The failures in a row behind `retry_at_ms`. Rows written before this
    /// field existed decode as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_streak: Option<RetryStreak>,
    #[serde(default)]
    pending: Option<PendingCall>,
    #[serde(default)]
    take_failed: bool,
    #[serde(default)]
    contract_violation: Option<Value>,
    #[serde(default)]
    activation_fork: Option<Value>,
    /// Check the last takeover's status before resending. A disk-full refusal
    /// or failed job clears this flag so the next retry resumes the job.
    #[serde(default)]
    takeover_sent: bool,
    /// Plan participants this machine leaves out of the whole receiver side of the
    /// move: each was neither configured nor registered here when the
    /// preconditions ran, and it was optional or had no data in the cut.
    /// `None` means the preconditions have not decided yet. Every later step and
    /// every restart reads this set instead of asking the daemon again, so a
    /// module installed mid-move is never called for a cut it never saw.
    /// Rows written before this field existed decode as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skipped_absent: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    skipped_streams: SkippedStreams,
    /// Entries each participant reported dropping while it imported this cut,
    /// keyed by participant, then by the staged stream's `sessionRef`, then by
    /// the participant's own reason, with the count it gave. Each participant's
    /// latest import reply replaces its whole entry, so a resent import after
    /// a lost reply or a restart never counts the same drops twice. Absent
    /// when no participant reported drops, so rows without losses keep the
    /// bytes they had before this field existed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    dropped: BTreeMap<String, ImportDrops>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore: Option<restore::Progress>,
    /// Plan participants whose data stays waiting here for their module: the
    /// plan's `waiting` list plus each carried participant this computer
    /// cannot import yet (its module isn't running or doesn't advertise
    /// `carried_import`). Decided once with the preconditions; `None` before.
    /// These modules are never called for this cut; activation writes their
    /// waiting rows instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    waiting_here: Option<Vec<String>>,
    /// When a participant first answered that this cut is not readable yet,
    /// with no success or different failure of `diverged` or `import` since.
    /// Kept in the checkpoint so a restart does not start the wait again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut_not_ready_since_ms: Option<i64>,
    /// The call whose refusal started that wait. Every retry repeats
    /// `diverged` before `import`, so only this call's own success ends the
    /// wait; otherwise a refused `import` would start a new one on each retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut_not_ready_call: Option<PendingCall>,
}

/// How many times in a row the same call failed the same way. The retry delay
/// grows with this count and not with the row's `attempts`, which counts every
/// failure of the step: a new cause must not inherit an earlier one's delay.
#[derive(Clone, Serialize, Deserialize)]
struct RetryStreak {
    code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    op: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    module_id: Option<String>,
    failures: i64,
}

/// One participant's reported drops: `sessionRef` to reason to count.
type ImportDrops = BTreeMap<String, BTreeMap<String, u64>>;
impl Progress {
    fn skips(&self, module: &str) -> bool {
        self.skipped_absent
            .as_ref()
            .is_some_and(|skipped| skipped.iter().any(|m| m == module))
    }
    /// Whether this receiver leaves the module's data waiting.
    fn waits(&self, plan: &MoveRecord, module: &str) -> bool {
        plan.waiting.iter().any(|m| m == module)
            || self
                .waiting_here
                .as_ref()
                .is_some_and(|waiting| waiting.iter().any(|m| m == module))
    }
    fn optional_skips(&self, plan: &MoveRecord) -> Vec<String> {
        plan.participants
            .iter()
            .filter(|p| p.optional && self.skips(&p.module_id))
            .map(|p| p.module_id.clone())
            .collect()
    }
    /// Count one more failure and set the deadline for the next try.
    fn retry(
        &mut self,
        row: &mut AgentMove,
        failure: &Failure,
        cleanup: bool,
        now: i64,
    ) -> Duration {
        row.attempts = row.attempts.saturating_add(1);
        let mut streak = RetryStreak {
            code: failure.code.clone(),
            op: failure.detail["op"].as_str().map(str::to_owned),
            module_id: failure.detail["module_id"].as_str().map(str::to_owned),
            failures: 1,
        };
        if let Some(last) = self.retry_streak.as_ref().filter(|last| {
            cleanup == self.retry_is_cleanup
                && last.code == streak.code
                && last.op == streak.op
                && last.module_id == streak.module_id
        }) {
            streak.failures = last.failures.saturating_add(1);
        }
        let mut delay = backoff(streak.failures);
        if streak.code == "agent_busy" {
            // Nothing wakes the move when the session ends its turn, so a
            // long delay would keep an idle Fonso waiting.
            delay = delay.min(AGENT_BUSY_RETRY);
        }
        self.retry_streak = Some(streak);
        self.retry_at_ms = now.saturating_add(delay.as_millis() as i64);
        self.retry_is_cleanup = cleanup;
        delay
    }
    fn clear_cut_wait(&mut self) {
        self.cut_not_ready_since_ms = None;
        self.cut_not_ready_call = None;
    }
    /// A participant's `diverged` or `import` succeeded: it can read the cut.
    fn cut_call_succeeded(&mut self, module: &str, op: &str) {
        if self
            .cut_not_ready_call
            .as_ref()
            .is_some_and(|call| call.module == module && call.op == op)
        {
            self.clear_cut_wait();
        }
    }
    /// Record a failed step in the wait for a readable cut, and return whether
    /// that wait has reached its deadline. The caller must then stop retrying
    /// and abort. Only a participant's `diverged` or `import` counts: both run
    /// after the cut was taken over, so time spent downloading it never does.
    fn cut_wait_expired(&mut self, failure: &mut Failure, now: i64) -> bool {
        let Some((module, op)) = failure.cut_call() else {
            return false;
        };
        if !failure.waits_for_cut() {
            self.clear_cut_wait();
            return false;
        }
        let call = PendingCall {
            module: module.into(),
            op: op.into(),
        };
        self.cut_not_ready_call.get_or_insert(call);
        let since = *self.cut_not_ready_since_ms.get_or_insert(now);
        if !cut_wait_expired(since, now) {
            return false;
        }
        failure.detail["note"] = json!(CUT_NOT_READY_NOTE);
        // The refusal settles a call whose earlier reply was lost. Cleanup
        // would otherwise replay it and wait for the same cut again.
        self.pending = None;
        true
    }
    /// Keep what one participant's import reply says it dropped, replacing
    /// anything an earlier reply from the same participant recorded.
    fn record_drops(&mut self, module: &str, reply: &ImportReply) {
        let drops: ImportDrops = reply
            .items
            .iter()
            .filter_map(|item| {
                item.dropped
                    .clone()
                    .map(|dropped| (item.session_ref.clone(), dropped))
            })
            .collect();
        if drops.is_empty() {
            self.dropped.remove(module);
        } else {
            self.dropped.insert(module.to_owned(), drops);
        }
    }
}

/// What participants dropped while importing this move's data on this
/// machine, one `{participant, session_ref, reason, count}` entry per reason,
/// with reasons and counts exactly as the participants reported them. Empty
/// for source rows, for moves nothing was dropped from, and for aborted moves,
/// whose staged imports were discarded and never became the agent's data.
pub(crate) fn import_losses(row: &AgentMove) -> Vec<Value> {
    if row.side != MoveSide::Receiver || row.step == Step::Aborted {
        return Vec::new();
    }
    let Some(dropped) = row.plan["_receiver"]
        .get("dropped")
        .cloned()
        .and_then(|value| serde_json::from_value::<BTreeMap<String, ImportDrops>>(value).ok())
    else {
        return Vec::new();
    };
    let mut losses = Vec::new();
    for (participant, streams) in dropped {
        for (session_ref, reasons) in streams {
            for (reason, count) in reasons {
                losses.push(json!({
                    "participant": participant,
                    "session_ref": session_ref,
                    "reason": reason,
                    "count": count,
                }));
            }
        }
    }
    losses
}

/// The plan participants this receiver calls: every one except those
/// recorded as skipped because they are absent here, and those whose data
/// waits here for its module.
fn called<'a>(plan: &'a MoveRecord, progress: &Progress) -> Vec<&'a wire::MoveParticipant> {
    plan.participants
        .iter()
        .filter(|p| !progress.skips(&p.module_id) && !progress.waits(plan, &p.module_id))
        .collect()
}

/// The streams the cut carries for one module, as carried descriptors.
fn module_streams(
    items: &[crate::door_client::CutItem],
    module: &str,
) -> Vec<entorhinal_core::agent_waiting::CarriedStream> {
    let stream = format!("reserved:{module}");
    items
        .iter()
        .filter(|item| item.stream == stream)
        .map(|item| entorhinal_core::agent_waiting::CarriedStream {
            session_ref: item.session_ref.clone(),
            floor: item.floor.unwrap_or(0),
            end: item.end_offset,
            digest: item.digest.clone(),
        })
        .collect()
}

/// The `carried` member for a participant whose streams it did not export
/// on this move.
pub(crate) fn carried_member(
    kind: CarriedKind,
    agent_id: &str,
    streams: &[entorhinal_core::agent_waiting::CarriedStream],
) -> Result<Carried, &'static str> {
    Carried::new(
        kind,
        agent_id,
        streams
            .iter()
            .map(|s| CarriedStream::new(s.session_ref.clone(), s.floor, s.end, s.digest.clone()))
            .collect::<Result<_, _>>()?,
    )
}

fn ignore_package_closure(plan: &mut MoveRecord, progress: &mut Progress) {
    plan.participants.retain_mut(|p| {
        if crate::move_readiness::keep_live_refs(p) {
            true
        } else {
            if progress
                .pending
                .as_ref()
                .is_some_and(|call| call.module == p.module_id)
            {
                progress.pending = None;
            }
            false
        }
    });
}

/// Plan participants this machine neither configures nor registers.
fn absent_participants<'a>(
    plan: &'a MoveRecord,
    supervisor: &SupervisorListResponse,
    catalog: &ModuleTable,
) -> Vec<&'a wire::MoveParticipant> {
    let absent = |module: &str| {
        !supervisor.modules.iter().any(|m| m.module_id == module)
            && !catalog.running().any(|m| m.module_id.as_ref() == module)
    };
    plan.participants
        .iter()
        .filter(|p| absent(&p.module_id))
        .collect()
}

/// Participants a receiver row recorded as skipped, for move status.
/// Empty for source rows and for rows whose preconditions have not run yet.
pub(crate) fn skipped_participants(row: &AgentMove) -> Vec<String> {
    if row.side != MoveSide::Receiver {
        return Vec::new();
    }
    row.plan["_receiver"]["skipped_absent"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m.as_str().map(str::to_owned))
        .collect()
}
#[derive(Clone, Serialize, Deserialize)]
struct PendingCall {
    module: String,
    op: String,
}

struct Failure {
    code: String,
    detail: Value,
    reason: Option<MoveReason>,
    diagnostic: bool,
    violation: bool,
    action: Option<DriverAction>,
    /// Set when the door or a participant answered with a refusal, as opposed
    /// to a lost reply or a local store or record error.
    refusal: Option<Box<PeerRefusal>>,
}
impl Failure {
    fn hold(code: &str, detail: Value) -> Self {
        Self {
            code: code.into(),
            detail,
            reason: None,
            diagnostic: false,
            violation: false,
            action: None,
            refusal: None,
        }
    }
    fn abort(reason: MoveReason, detail: Value) -> Self {
        Self {
            reason: Some(reason),
            ..Self::hold("abort", detail)
        }
    }
    fn participant(module: &str, op: &str, e: ClientError) -> Self {
        let (code, detail, violation, refused, message) = match e {
            ClientError::Refused(r) => (r.code, r.detail, false, true, r.message),
            ClientError::ContractViolation {
                code,
                detail,
                message,
                ..
            } => (code, detail, true, true, message),
            ClientError::OutcomeUnknown => ("unavailable".into(), None, false, false, None),
            ClientError::InvalidReply(message) => (
                "invalid_reply".into(),
                Some(json!({"message":message})),
                true,
                false,
                None,
            ),
        };
        let reason = digest_reason(&code, detail.as_ref());
        let refusal_detail = detail.clone();
        let mut detail = json!({"module_id":module,"op":op,"code":code,"detail":detail});
        if let Some(reason) = reason {
            detail["reason"] = json!(reason);
        }
        if let Some(message) = &message {
            detail["message"] = json!(message);
        }
        let mut failure = Self::hold(&code, detail);
        failure.violation = violation;
        if refused {
            failure.refusal = Some(Box::new(PeerRefusal {
                message,
                detail: refusal_detail,
                op: None,
            }));
        }
        failure.action = participant_action(op, &code);
        failure.violation |= failure.action.is_none();
        if !failure.violation
            && matches!(
                failure.action,
                Some(DriverAction::Abort | DriverAction::TerminalForStep)
            )
        {
            failure.reason = Some(match code.as_str() {
                "local_advanced" if op == "agent_data.import" => MoveReason::Diverged,
                "incompatible_version" => MoveReason::IncompatibleVersion,
                _ => MoveReason::ParticipantRefused,
            });
            if code == "incompatible_version" {
                failure.detail["note"] = json!("Upgrade this machine to import the cut's format");
            }
        }
        failure
    }

    fn import(p: &wire::MoveParticipant, e: ClientError) -> Self {
        let mut failure = Self::participant(&p.module_id, "agent_data.import", e);
        if failure.reason == Some(MoveReason::Diverged) {
            let reason = failure.detail["message"]
                .as_str()
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .unwrap_or("The destination computer already has data that is not in the copy being moved.");
            failure.detail["reason"] = json!(reason);
            failure.detail["state"] = json!("advanced");
            let reference = ["ref", "sessionRef", "session_ref"]
                .into_iter()
                .filter_map(|key| failure.detail["detail"].get(key).and_then(Value::as_str))
                .find(|reference| !reference.trim().is_empty())
                .or(match p.refs.as_slice() {
                    [reference] => Some(reference.reference.as_str()),
                    _ => None,
                });
            if let Some(reference) = reference {
                failure.detail["ref"] = json!(reference);
            }
        }
        failure
    }

    /// The participant and method when a `diverged` or `import` call failed.
    fn cut_call(&self) -> Option<(&str, &str)> {
        let op = self.detail["op"]
            .as_str()
            .filter(|op| matches!(*op, "agent_data.diverged" | "agent_data.import"))?;
        Some((self.detail["module_id"].as_str()?, op))
    }

    /// Whether a participant's `diverged` or `import` failed only because it
    /// cannot read the cut yet. `cut_import_pending` is not one of the
    /// participant contract's codes, so it arrives marked as a violation.
    fn waits_for_cut(&self) -> bool {
        self.cut_call().is_some()
            && cut_not_ready(&self.code)
            && (!self.violation || self.code == "cut_import_pending")
    }

    /// Whether an activation failure only asks for a later retry, so the
    /// remaining participants can be activated first. Refusals such as `busy`
    /// (`RetryLater`) and `unavailable` (`Retry`) may clear once another
    /// participant is live. A failed `route.open` carries no `DriverAction`,
    /// and the driver already retries it with backoff. Forks, aborts and
    /// contract violations must stop activation immediately.
    fn deferrable_activation(&self) -> bool {
        if self.violation || self.reason.is_some() {
            return false;
        }
        match self.action {
            Some(DriverAction::Retry | DriverAction::RetryLater) => true,
            None => self.refusal.is_none() && self.detail["op"].as_str() == Some("route.open"),
            _ => false,
        }
    }

    fn hold_message(&self) -> Option<String> {
        self.refusal
            .as_deref()
            .filter(|_| self.detail["module_id"].is_string())
            .and_then(PeerRefusal::hold_message)
    }
}
impl From<HandlerError> for Failure {
    fn from(e: HandlerError) -> Self {
        Self::hold(&e.code, e.detail.unwrap_or(json!({"message":e.message})))
    }
}
pub(crate) struct Receiver {
    worker: Worker,
    cut: String,
    clients: BTreeMap<String, ParticipantClient>,
    liveness: Arc<Mutex<LivenessState>>,
    abort_held: bool,
    refusals: RefusalLog,
    holds: HoldLog,
    hub_ready: HubReady,
    /// Checks in a row that found engram still taking over the hub cut. Kept
    /// in memory only: a restart checks often again.
    takeover_polls: i64,
}
impl Receiver {
    pub(crate) fn new(worker: Worker, cut: String, liveness: Arc<Mutex<LivenessState>>) -> Self {
        Self {
            worker,
            cut,
            clients: BTreeMap::new(),
            liveness,
            abort_held: false,
            refusals: RefusalLog::default(),
            holds: HoldLog::default(),
            hub_ready: HubReady::default(),
            takeover_polls: 0,
        }
    }
    /// Resume participant aborts after an operator repairs corrupted undo bytes.
    /// A participant's abort refusal with digest_mismatch means its undo data
    /// is corrupted. Pause cleanup until repair and operator retry or restart;
    /// restart retries once, then pauses again if the participant still refuses.
    pub(crate) fn retry_held_abort(&mut self) {
        self.abort_held = false;
    }
    pub(crate) async fn run(mut self) {
        let mut signals = self.worker.wake.subscribe();
        // The saved deadline can come from before a restart, and the hub may
        // have become ready before this task subscribed.
        self.hub_ready.note();
        let mut delay = Duration::ZERO;
        loop {
            tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = signals.notified() => {} }
            if signals.take_hub_change() {
                self.hub_ready.note();
            }
            if self.worker.store.upgrade().is_none() {
                return;
            }
            if self
                .worker
                .consume_abort_retry(&self.cut)
                .await
                .unwrap_or(false)
            {
                self.retry_held_abort();
            }
            match self.tick().await {
                Ok(Some(next)) => delay = next,
                Ok(None) => return,
                Err(_) => delay = POLL,
            }
            #[cfg(test)]
            signals.finished();
        }
    }
    async fn save(&self, row: &mut AgentMove, progress: &Progress) -> Result<(), Failure> {
        row.plan["_receiver"] = serde_json::to_value(progress)
            .map_err(|e| Failure::hold("plan_malformed", json!({"error":e.to_string()})))?;
        self.worker.save(row, false).await?;
        Ok(())
    }
    /// Drop the retry deadline of a move that was waiting for the hub once the
    /// hub is ready again. The deadline is saved as cleared, so a step that
    /// succeeds without a checkpoint of its own does not wait for it later.
    /// Also ignore a deadline that a clock set back since has made meaningless.
    async fn skip_hub_wait(
        &mut self,
        row: &mut AgentMove,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        let code = match &progress.retry_streak {
            Some(streak) => Some(streak.code.as_str()),
            None => row.hold.as_ref().and_then(|hold| hold["code"].as_str()),
        };
        if self.hub_ready.ends_wait(&self.worker, code) && progress.retry_at_ms != 0 {
            progress.retry_at_ms = 0;
            progress.retry_streak = None;
            self.save(row, progress).await?;
        }
        let now = (self.worker.clock)();
        if progress.retry_at_ms > now && retry_wait(now, progress.retry_at_ms).is_none() {
            progress.retry_at_ms = 0;
        }
        Ok(())
    }
    async fn client(&mut self, module: &str) -> Result<ParticipantClient, Failure> {
        if let Some(client) = self.clients.get(module) {
            return Ok(client.clone());
        }
        let transport = self
            .worker
            .discovery
            .open_participant(module)
            .await
            .map_err(|e| {
                Failure::hold(
                    "participant_unavailable",
                    json!({"module_id":module,"op":"route.open","error":format!("{e:?}")}),
                )
            })?;
        let client = ParticipantClient::new(&Participant {
            module_id: module.into(),
            transport,
        });
        self.clients.insert(module.into(), client.clone());
        Ok(client)
    }
    async fn discovery_lists(&self) -> Result<(SupervisorListResponse, Arc<ModuleTable>), Failure> {
        let supervisor = self.worker.discovery.supervisor_list().await.map_err(|e| {
            Failure::hold(
                "unavailable",
                json!({"op":"supervisor.list","error":format!("{e:?}")}),
            )
        })?;
        let catalog = self.worker.discovery.table().await.map_err(|e| {
            Failure::hold(
                "unavailable",
                json!({"op":"catalog.list","error":format!("{e:?}")}),
            )
        })?;
        Ok((supervisor, catalog))
    }
    async fn decide_skipped_absent(
        &self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
        supervisor: &SupervisorListResponse,
        catalog: &ModuleTable,
    ) -> Result<(), Failure> {
        if progress.skipped_absent.is_some() {
            return Ok(());
        }
        let absent: Vec<_> = absent_participants(plan, supervisor, catalog)
            .into_iter()
            .filter(|p| !p.carried && !plan.waiting.contains(&p.module_id))
            .collect();
        // The sealed manifest proves whether a required participant with refs
        // carries no data and names the streams lost for an optional skip.
        let items = if let Some(items) = &progress.hub_items {
            items.clone()
        } else if absent.iter().any(|p| p.optional || !p.refs.is_empty()) {
            let read = self
                .worker
                .door
                .read(&DoorCut {
                    cut_id: self.cut.clone(),
                })
                .await
                .map_err(|e| {
                    let mut failure =
                        Failure::hold(e.code(), json!({"op":"cut.read","error":format!("{e:?}")}));
                    if let crate::door_client::DoorError::Refused {
                        message, detail, ..
                    } = e
                    {
                        failure.refusal = Some(Box::new(PeerRefusal {
                            message,
                            detail,
                            op: None,
                        }));
                    }
                    failure
                })?;
            if read.author != plan.from {
                tracing::warn!(cut = %self.cut, expected_author = %plan.from, author = %read.author,
                    "sealed cut author does not match move source");
                let mut failure = Failure::hold(
                    "cut_author_mismatch",
                    json!({"op":"cut.read","expected_author":plan.from,"author":read.author}),
                );
                failure.diagnostic = true;
                return Err(failure);
            }
            read.items
        } else {
            Vec::new()
        };
        progress.skipped_absent = Some(
            absent
                .into_iter()
                .filter(|p| {
                    p.optional
                        || p.refs.is_empty()
                        || !items
                            .iter()
                            .any(|item| item.stream == format!("reserved:{}", p.module_id))
                })
                .map(|p| p.module_id.clone())
                .collect(),
        );
        progress.skipped_streams = skipped_streams(&items, &progress.optional_skips(plan));
        self.save(row, progress).await
    }
    /// Decide once which carried participants this computer can import now,
    /// and keep the rest waiting with the plan's own `waiting` list.
    async fn decide_waiting(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
        supervisor: &SupervisorListResponse,
        catalog: &ModuleTable,
    ) -> Result<(), Failure> {
        if progress.waiting_here.is_some() {
            return Ok(());
        }
        let mut waiting = plan.waiting.clone();
        for p in plan
            .participants
            .iter()
            .filter(|p| p.carried && !plan.waiting.contains(&p.module_id))
        {
            let running = supervisor
                .modules
                .iter()
                .any(|m| m.module_id == p.module_id && m.enabled)
                && catalog
                    .running()
                    .any(|m| m.module_id.as_ref() == p.module_id && m.ready);
            let importable = running && {
                let description = self
                    .client(&p.module_id)
                    .await?
                    .describe()
                    .await
                    .map_err(|e| Failure::participant(&p.module_id, "agent_data.describe", e))?;
                description
                    .features
                    .is_some_and(|features| features.iter().any(|f| f == CARRIED_IMPORT))
            };
            if !importable {
                waiting.push(p.module_id.clone());
            }
        }
        waiting.sort();
        waiting.dedup();
        progress.waiting_here = Some(waiting);
        self.save(row, progress).await
    }

    /// The request for `import` and `activate`, or for `diverged` (which never
    /// names `sourceCutId`): a carried participant also gets its streams from
    /// this cut, under their names.
    fn participant_request(
        &self,
        row: &AgentMove,
        progress: &Progress,
        p: &wire::MoveParticipant,
    ) -> Result<CutRequest, Failure> {
        self.with_carried(row, progress, p, self.data_request(row, p)?)
    }

    fn diverged_request(
        &self,
        row: &AgentMove,
        progress: &Progress,
        p: &wire::MoveParticipant,
    ) -> Result<CutRequest, Failure> {
        self.with_carried(row, progress, p, self.request(p)?)
    }

    fn with_carried(
        &self,
        row: &AgentMove,
        progress: &Progress,
        p: &wire::MoveParticipant,
        mut request: CutRequest,
    ) -> Result<CutRequest, Failure> {
        if p.carried {
            let items = progress
                .hub_items
                .as_deref()
                .ok_or_else(|| Failure::hold("plan_malformed", json!({"op":"cut.read"})))?;
            request.carried = Some(
                carried_member(
                    CarriedKind::Move,
                    &row.agent_id,
                    &module_streams(items, &p.module_id),
                )
                .map_err(|e| Failure::hold("plan_malformed", json!({"message":e})))?,
            );
        }
        Ok(request)
    }

    fn request(&self, p: &wire::MoveParticipant) -> Result<CutRequest, Failure> {
        Ok(CutRequest::new(
            Refs::new(
                p.refs
                    .iter()
                    .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
                    .collect(),
            )
            .map_err(|_| Failure::hold("invalid_refs", json!({"op":"plan.read"})))?,
            cortexkit_role_agent_data::refs::CutId::new(self.cut.clone())
                .map_err(|_| Failure::hold("invalid_cut_id", json!({"op":"plan.read"})))?,
        ))
    }

    fn data_request(
        &self,
        row: &AgentMove,
        p: &wire::MoveParticipant,
    ) -> Result<CutRequest, Failure> {
        let mut request = self.request(p)?;
        if row.kind == Some(MoveKind::Restore) && !p.carried {
            request.source_cut_id = Some(
                cortexkit_role_agent_data::refs::CutId::new(restore::source_cut(row)?.to_owned())
                    .map_err(|_| Failure::hold("invalid_cut_id", Value::Null))?,
            );
        }
        Ok(request)
    }
    fn step(row: &mut AgentMove, progress: &mut Progress, step: Step) {
        row.step = step;
        row.attempts = 0;
        row.hold = None;
        progress.retry_at_ms = 0;
        progress.retry_is_cleanup = false;
        progress.retry_streak = None;
        progress.clear_cut_wait();
    }

    pub(crate) async fn tick(&mut self) -> Result<Option<Duration>, HandlerError> {
        let mut row = self.worker.row(&self.cut).await?;
        if row.step.is_terminal() {
            return Ok(None);
        }
        if row.kind == Some(MoveKind::Restore) {
            return self.tick_restore(row).await;
        }
        let mut plan_value = row.plan.clone();
        // Release metadata is local bookkeeping, never part of the shared plan.
        let hub_plan: SeenMove = if let Some(plan) = plan_value.as_object_mut() {
            plan.remove("_cut_release");
            plan.remove("_hub_move")
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| HandlerError::new("plan_malformed", e.to_string()))?
                .ok_or_else(|| error("plan_malformed"))?
        } else {
            return Err(error("plan_malformed"));
        };
        let progress_value = plan_value
            .as_object_mut()
            .and_then(|v| v.remove("_receiver"));
        let mut progress: Progress = progress_value
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| HandlerError::new("plan_malformed", e.to_string()))?
            .unwrap_or_default();
        let mut plan: MoveRecord = serde_json::from_value(plan_value)
            .map_err(|e| HandlerError::new("plan_malformed", e.to_string()))?;
        wire::check_pinned_plan(&hub_plan.body.participant_plan(), &plan)
            .map_err(|err| error(err.code()))?;
        ignore_package_closure(&mut plan, &mut progress);
        let mut aborting =
            row.abort_requested.is_some() && row.step.before_boundary(MoveSide::Receiver);
        let result: Result<Duration, Failure> = async {
            let hub_move = self.read_hub_move(&hub_plan, &row).await?;
            if let Some((_, seen)) = &hub_move {
                row.record_version = checked_version(seen.revision)?;
                if seen.body.state == HubState::Aborted
                    && matches!(
                        row.step,
                        Step::PickedUp | Step::Imported | Step::Staged | Step::Claimed
                    )
                    && row.abort_requested.is_none()
                {
                    row.reason = seen.body.reason.clone().map(String::from);
                    row.detail = seen.body.detail.clone();
                    row.abort_requested = Some(json!({"reason":row.reason,"detail":row.detail}));
                    aborting = true;
                    self.save(&mut row, &progress).await?;
                }
            } else {
                aborting = true;
                // Proof of absence supersedes a hold from the missing move,
                // but not a participant's contract violation.
                let hub_conflict = progress
                    .contract_violation
                    .as_ref()
                    .is_some_and(|detail| detail["op"] == "hub.move");
                if hub_conflict {
                    progress.contract_violation = None;
                }
                if progress.hub_decision.is_none() || hub_conflict {
                    progress.hub_decision = Some(Decision::Abort);
                    row.abort_requested
                        .get_or_insert_with(|| json!({"reason":MOVE_RECORD_GONE}));
                    self.save(&mut row, &progress).await?;
                }
            }
            if progress.contract_violation.is_some() || progress.activation_fork.is_some() {
                return Ok(POLL);
            }
            if self.abort_held {
                return Ok(POLL);
            }
            // Finish the move when the source reports release, even if accepting
            // a previous move-back cut is still failing or waiting for its retry deadline.
            if row.step == Step::Activated
                && hub_move
                    .as_ref()
                    .is_some_and(|(_, seen)| seen.body.state == HubState::Released)
            {
                Self::step(&mut row, &mut progress, Step::Done);
                self.save(&mut row, &progress).await?;
                return Ok(Duration::ZERO);
            }
            self.skip_hub_wait(&mut row, &mut progress).await?;
            let now = (self.worker.clock)();
            if !aborting || progress.retry_is_cleanup {
                if let Some(remaining) = retry_wait(now, progress.retry_at_ms) {
                    return Ok(remaining.min(POLL));
                }
            }
            if let Some((hub, seen)) = hub_move {
                self.advance_hub(&hub, &seen, &hub_plan, &mut row, &plan, &mut progress)
                    .await
            } else {
                self.cleanup(&mut row, &plan, &mut progress, Some(MOVE_RECORD_GONE))
                    .await?;
                Ok(Duration::ZERO)
            }
        }
        .await;
        match result {
            Ok(_) if row.step.is_terminal() => {
                if row.hold.is_none() {
                    self.holds.cleared(&row);
                }
                Ok(None)
            }
            Ok(delay) => {
                if row.hold.is_none() {
                    self.holds.cleared(&row);
                }
                Ok(Some(
                    if matches!(row.step, Step::Claimed | Step::Activating | Step::Activated) {
                        POLL
                    } else {
                        delay
                    },
                ))
            }
            Err(mut f) => {
                if f.code == "cut_import_pending" && f.detail["module_id"].is_string() {
                    // Engram may still be blocking reads while it installs the
                    // cut. A participant can pass up that transient refusal;
                    // retry the step even though it is not a participant code.
                    f.violation = false;
                    f.reason = None;
                    f.action = Some(DriverAction::RetryWithinStep);
                }
                if !aborting
                    && row.abort_requested.is_none()
                    && row.step.before_boundary(MoveSide::Receiver)
                    && progress.cut_wait_expired(&mut f, (self.worker.clock)())
                {
                    f.reason = Some(MoveReason::ParticipantRefused);
                }
                if !f.violation
                    && f.detail["op"] == "agent_data.abort"
                    && f.action == Some(DriverAction::RetryAfterOperator)
                {
                    self.abort_held = true;
                    f.detail["state"] = json!("stuck");
                    f.detail["step"] = json!(row.step);
                    f.detail["move_error"] = json!(true);
                    row.detail = Some(f.detail.clone());
                    if let Some(message) = f.hold_message() {
                        f.detail["message"] = json!(message);
                    }
                    row.hold = Some(f.detail);
                    // The stored hold owns the detail now; use its wire fields for logging.
                    let hold = row.hold.as_ref().unwrap();
                    self.holds.held(
                        &row,
                        hold["op"].as_str().unwrap_or("unknown"),
                        hold_module(
                            hold["op"].as_str().unwrap_or("unknown"),
                            hold["module_id"].as_str(),
                        ),
                        &f.code,
                        f.refusal.as_ref().and_then(|r| r.message.as_deref()),
                        f.refusal
                            .as_ref()
                            .and_then(|r| r.detail.as_ref())
                            .unwrap_or(&Value::Null),
                    );
                    progress.retry_at_ms = 0;
                    self.save(&mut row, &progress)
                        .await
                        .map_err(|e| HandlerError::new(&e.code, e.detail.to_string()))?;
                    return Ok(Some(POLL));
                }
                let accepted_during_abort =
                    f.detail["op"] == "cut.abort" && f.code == "cut_accepted";
                if accepted_during_abort {
                    tracing::error!(cut_id = %self.cut, "engram accepted a cut whose hub move was aborted");
                }
                let irreversible =
                    accepted_during_abort || !row.step.before_boundary(MoveSide::Receiver);
                if irreversible {
                    f.reason = None;
                    f.diagnostic = true;
                    if f.action == Some(DriverAction::TerminalForStep) {
                        f.detail["note"] = json!(
                            "Activation cannot safely finish; operator fork resolution is required"
                        );
                        progress.activation_fork = Some(f.detail.clone());
                        row.detail = Some(f.detail.clone());
                    }
                }
                if f.violation || f.diagnostic || f.reason == Some(MoveReason::ClaimMoved) {
                    progress.errors.push(f.detail.clone());
                }
                if f.violation {
                    progress.contract_violation = Some(f.detail.clone());
                }
                let mut delay = Duration::ZERO;
                if let Some(reason) = f.reason.as_ref() {
                    if progress.hub_decision == Some(Decision::Abort) {
                        let op = f.detail["op"].as_str().unwrap_or("unknown");
                        self.holds.held(
                            &row,
                            op,
                            hold_module(op, f.detail["module_id"].as_str()),
                            &f.code,
                            f.refusal.as_ref().and_then(|r| r.message.as_deref()),
                            f.refusal
                                .as_ref()
                                .and_then(|r| r.detail.as_ref())
                                .unwrap_or(&Value::Null),
                        );
                    } else if let Some(refusal) = &f.refusal {
                        self.refusals.note(
                            &self.cut,
                            f.detail["module_id"].as_str().unwrap_or("engram"),
                            f.detail["op"].as_str().unwrap_or("unknown"),
                            &f.code,
                            refusal.message.as_deref(),
                        );
                    }
                    row.reason = Some(String::from(reason.clone()));
                    row.detail = Some(f.detail.clone());
                    row.abort_requested = Some(json!({"reason":row.reason,"detail":row.detail}));
                    if progress.hub_decision == Some(Decision::Abort) {
                        // The move is already aborting, so the next pass
                        // repeats the same cleanup calls. Back off as any
                        // other retry does (1 s doubling to 5 minutes); the
                        // failure count and deadline are saved below, so a
                        // restart keeps waiting. Reaching a new step resets
                        // both.
                        delay = progress.retry(&mut row, &f, true, (self.worker.clock)());
                    } else {
                        progress.retry_at_ms = 0;
                    }
                } else {
                    // A forward checkpoint can pick up a concurrent abort
                    // request without having tried cleanup yet.
                    let cleanup = aborting || progress.hub_decision == Some(Decision::Abort);
                    delay = progress.retry(&mut row, &f, cleanup, (self.worker.clock)());
                    self.holds.held(
                        &row,
                        f.detail["op"].as_str().unwrap_or("unknown"),
                        hold_module(
                            f.detail["op"].as_str().unwrap_or("unknown"),
                            f.detail["module_id"].as_str(),
                        ),
                        &f.code,
                        f.refusal.as_ref().and_then(|r| r.message.as_deref()),
                        f.refusal
                            .as_ref()
                            .and_then(|r| r.detail.as_ref())
                            .unwrap_or(&Value::Null),
                    );
                    let message = f.hold_message();
                    let mut detail = f.detail;
                    if let Some(message) = &message {
                        detail["message"] = json!(message);
                    }
                    let mut hold = json!({"code":f.code,"detail":detail,"move_error":f.violation || f.diagnostic});
                    for key in ["module_id", "ref", "reason_code", "reason", "op", "note"] {
                        if let Some(value) = detail.get(key) {
                            hold[key] = value.clone();
                        }
                    }
                    if let Some(message) = message {
                        hold["message"] = json!(message);
                    }
                    row.hold = Some(hold);
                }
                self.save(&mut row, &progress)
                    .await
                    .map_err(|e| HandlerError::new(&e.code, e.detail.to_string()))?;
                Ok(Some(delay.min(POLL)))
            }
        }
    }

    async fn preconditions(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        if !self
            .worker
            .sql(RegistryStore::move_authority_cut_over)
            .await?
        {
            return Err(Failure::abort(
                MoveReason::ReceiverPrecondition,
                json!({"code":"authority_not_cut_over"}),
            ));
        }
        if self
            .worker
            .sql(RegistryStore::identity_log_status)
            .await?
            .state
            != "enabled"
        {
            return Err(Failure::abort(
                MoveReason::ReceiverPrecondition,
                json!({"code":"identity_log_disabled"}),
            ));
        }
        let (supervisor, catalog) = self.discovery_lists().await?;
        if row.kind == Some(MoveKind::Restore) {
            self.check_restore_participants(row, plan, progress, &supervisor, &catalog)
                .await?;
        } else {
            // The source plans every module that declares agent data, even one with
            // no data for this agent. A module that is not on this machine at all cannot
            // hold local data for the agent. Skip an optional module or one that
            // carries no data for the rest of the move. Decide once and persist the set:
            // later steps and restarts must not call a module this machine never checked.
            // A configured but disabled or warming module is not absent: it may still
            // keep data on disk, so the move holds below until it is enabled and
            // its fork check (agent_data.diverged) can run.
            self.decide_skipped_absent(row, plan, progress, &supervisor, &catalog)
                .await?;
            self.decide_waiting(row, plan, progress, &supervisor, &catalog)
                .await?;
            for p in called(plan, progress) {
                let configured = supervisor
                    .modules
                    .iter()
                    .find(|m| m.module_id == p.module_id);
                let registered = catalog
                    .running()
                    .find(|m| m.module_id.as_ref() == p.module_id);
                if configured.is_none() && registered.is_none() {
                    return Err(Failure::abort(
                        MoveReason::ReceiverPrecondition,
                        json!({"code":"participant_unavailable","module_id":p.module_id,"absent":true}),
                    ));
                }
                if !configured.is_some_and(|m| m.enabled) || !registered.is_some_and(|m| m.ready) {
                    return Err(Failure::hold(
                        "participant_unavailable",
                        json!({"module_id":p.module_id,"state":configured.map(|m| &m.state),"not_ready":registered.and_then(|m| m.not_ready.as_ref())}),
                    ));
                }
                let client = self.client(&p.module_id).await?;
                let description = client
                    .describe()
                    .await
                    .map_err(|e| Failure::participant(&p.module_id, "agent_data.describe", e))?;
                if let Some(r) = p
                    .refs
                    .iter()
                    .find(|r| !description.ref_kinds.contains(&r.ref_kind))
                {
                    return Err(Failure::abort(
                        MoveReason::ReceiverPrecondition,
                        json!({"code":"participant_unavailable","module_id":p.module_id,"ref_kind":r.ref_kind}),
                    ));
                }
            }
        }
        let id = plan.agent_id.clone();
        let agent = self
            .worker
            .sql(move |s| s.agent_row(&id))
            .await?
            .ok_or_else(|| Failure::hold("unknown_agent", json!({"agent_id":plan.agent_id})))?;
        if let Some(gone) = agent.gone() {
            return Err(Failure::abort(MoveReason::Gone, gone));
        }
        if let Some(project) = agent.project_id {
            let checked_out = self
                .worker
                .sql(move |s| s.project_checked_out_for_move(&project))
                .await?;
            if !checked_out {
                return Err(Failure::abort(
                    MoveReason::ProjectNotCheckedOut,
                    json!({"code":"project_not_checked_out"}),
                ));
            }
        }
        self.local_writers(plan, progress).await
    }

    /// The session bindings and data references the source carried for this
    /// move, as this machine imported them; none when the move carries no
    /// bindings stream. A live carried ref or a data reference that doesn't fit
    /// the refs the move names breaks the agent-data contract and holds the
    /// move; finished metadata need not name a ref.
    async fn carried_state(&self, plan: &MoveRecord) -> Result<CarriedAgentState, Failure> {
        let carries = plan
            .participants
            .iter()
            .any(|p| p.refs.iter().any(|r| r.ref_kind == SESSION_BINDINGS_KIND));
        if !carries {
            return Ok(CarriedAgentState::default());
        }
        let refs: std::collections::BTreeSet<_> = plan
            .participants
            .iter()
            .flat_map(|p| p.refs.clone())
            .filter(|r| is_binding_ref_kind(&r.ref_kind))
            .collect();
        let (cut, agent) = (self.cut.clone(), plan.agent_id.clone());
        let staged = self
            .worker
            .sql(move |s| Ok(crate::session_move::staged_state(s, &cut, &agent, &refs)))
            .await?;
        match staged {
            Ok(carried) => Ok(carried),
            Err(StagedError::OutsideMove(r)) => {
                let mut failure = Failure::hold(
                    "contract_violation",
                    json!({"module_id":"entorhinal","op":"agent_data.import","code":"contract_violation",
                        "ref_kind":r.ref_kind,"ref":r.reference,
                        "message":"the source carried a session binding the move does not name"}),
                );
                failure.violation = true;
                Err(failure)
            }
            Err(StagedError::DataRefs(message)) => {
                let mut failure = Failure::hold(
                    "contract_violation",
                    json!({"module_id":"entorhinal","op":"agent_data.import","code":"contract_violation",
                        "message":message}),
                );
                failure.violation = true;
                Err(failure)
            }
            Err(StagedError::Unreadable(error)) => Err(error.into()),
        }
    }

    fn count_installed(&self, installed: CarriedInstall) {
        if !installed.skipped_finished.is_empty() {
            tracing::warn!(cut = %self.cut,
                skipped = installed.skipped_finished.len(),
                collisions = ?installed.skipped_finished,
                "finished session metadata skipped because local bindings own its host keys");
        }
        let health = &self.worker.health;
        health
            .session_bindings_installed
            .fetch_add(installed.installed, Ordering::Relaxed);
        health
            .session_bindings_placeholders
            .fetch_add(installed.placeholders, Ordering::Relaxed);
        if installed.placeholders > 0 {
            // Once per move: the activation transaction runs once per cut.
            tracing::warn!(
                cut = %self.cut,
                placeholders = installed.placeholders,
                "carried session bindings collided with bindings on this machine and were installed as placeholders"
            );
        }
    }

    async fn local_writers(
        &mut self,
        plan: &MoveRecord,
        progress: &Progress,
    ) -> Result<(), Failure> {
        let refs: Vec<_> = plan
            .participants
            .iter()
            .flat_map(|p| p.refs.clone())
            .filter(|r| is_binding_ref_kind(&r.ref_kind))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let owned_refs = refs.clone();
        let bindings = self
            .worker
            .sql(move |s| {
                s.session_bindings_for_refs(
                    &owned_refs
                        .iter()
                        .map(|r| (r.ref_kind.as_str(), r.reference.as_str()))
                        .collect::<Vec<_>>(),
                )
            })
            .await?;
        let mut held = std::collections::BTreeSet::new();
        for (r, binding) in refs.iter().zip(&bindings) {
            let Some(binding) = binding else {
                continue;
            };
            if binding.agent_id != plan.agent_id {
                return Err(Failure::abort(
                    MoveReason::ReceiverPrecondition,
                    json!({"code":"ref_bound_elsewhere","ref_kind":r.ref_kind,"ref":r.reference,"agent_id":binding.agent_id}),
                ));
            }
            held.insert(r.clone());
        }
        {
            let state = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
            for (r, binding) in refs.iter().zip(&bindings) {
                let Some(binding) = binding else {
                    continue;
                };
                let (Some(harness), Some(session)) = (&binding.harness, &binding.session_id) else {
                    continue;
                };
                let key = SessionKey::new(harness, session);
                let answer = state.answer(&key);
                if answer.state == "gone" {
                    continue;
                }
                let active = answer.state == "active";
                return Err(Failure::hold(
                    "agent_busy",
                    json!({"ref":r.reference,"ref_kind":r.ref_kind,
                    "reason_code":if active {"session_active"} else {"liveness_unknown"},"note":answer.cause}),
                ));
            }
        }
        for p in called(plan, progress) {
            let local: Vec<_> = p
                .refs
                .iter()
                .filter(|r| held.contains(*r))
                .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
                .collect();
            if local.is_empty() {
                continue;
            }
            let client = self.client(&p.module_id).await?;
            let answer = client
                .busy(&local)
                .await
                .map_err(|e| Failure::participant(&p.module_id, "agent_data.busy", e))?;
            if let Some((reference, verdict)) = local
                .iter()
                .zip(&answer.refs)
                .find(|(_, r)| r.state != BusyState::Idle)
            {
                return Err(Failure::hold(
                    "agent_busy",
                    json!({"module_id":p.module_id,"ref":reference.r#ref,
                    "reason_code":verdict.reason_code,"note":verdict.reason}),
                ));
            }
        }
        Ok(())
    }

    async fn settle_pending(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        if let Some(pending) = progress.pending.clone() {
            // A skipped participant has no refs, so a call left pending for it
            // (by a receiver that ran before the skip was decided) changed no
            // data worth recovering; it is never called again.
            if progress.skips(&pending.module) {
                progress.pending = None;
                return self.save(row, progress).await;
            }
            let p = plan
                .participants
                .iter()
                .find(|p| p.module_id == pending.module)
                .ok_or_else(|| Failure::hold("plan_malformed", Value::Null))?;
            let client = self.client(&p.module_id).await?;
            client
                .status(&self.request(p)?)
                .await
                .map_err(|e| Failure::participant(&p.module_id, "agent_data.status", e))?;
            self.holds.succeeded(row, "agent_data.status", &p.module_id);
            // Persisted progress names the participant calls already sent. After
            // restart, recover a lost import reply before aborting staging: the
            // import may still be changing the data that abort needs to discard.
            match pending.op.as_str() {
                "agent_data.import" => {
                    let reply = client
                        .import(&self.participant_request(row, progress, p)?)
                        .await
                        .map_err(|e| Failure::import(p, e));
                    match reply {
                        Ok(reply) => {
                            progress.record_drops(&p.module_id, &reply);
                            if progress.hub_items.is_some() || row.kind == Some(MoveKind::Restore) {
                                progress.hub_imported.push(p.module_id.clone());
                            }
                        }
                        Err(failure) => {
                            if failure.reason.is_none() {
                                return Err(failure);
                            }
                            // A terminal import refusal settles the pending call,
                            // so cleanup need not replay it before aborting staging.
                            progress.pending = None;
                            self.save(row, progress).await?;
                            return if row.abort_requested.is_some() {
                                Ok(())
                            } else {
                                Err(failure)
                            };
                        }
                    }
                }
                "agent_data.diverged" => {
                    client
                        .diverged(&self.diverged_request(row, progress, p)?)
                        .await
                        .map_err(|e| Failure::participant(&p.module_id, &pending.op, e))?;
                }
                "agent_data.abort" => {
                    client
                        .abort(&self.data_request(row, p)?)
                        .await
                        .map_err(|e| Failure::participant(&p.module_id, &pending.op, e))?;
                    progress.aborted.push(p.module_id.clone());
                }
                "agent_data.activate" => {
                    let answer = client
                        .activate(&self.participant_request(row, progress, p)?)
                        .await;
                    match answer {
                        Ok(_) => {
                            if progress.hub_decision == Some(Decision::Activate)
                                || row.kind == Some(MoveKind::Restore)
                            {
                                progress.hub_activated.push(p.module_id.clone());
                            }
                        }
                        Err(e @ ClientError::Refused(_)) => {
                            // A refusal is a definitive answer that activation
                            // did not run. Leaving `pending` set after a `busy`
                            // refusal would pin every recovery and cleanup on
                            // replaying this one call, starving the others.
                            progress.pending = None;
                            self.save(row, progress).await?;
                            let failure = Failure::participant(&p.module_id, &pending.op, e);
                            if failure.deferrable_activation() {
                                // Report no pending failure here so the caller
                                // retries unactivated participants in its own
                                // passes (or runs their abort steps).
                                return Ok(());
                            }
                            return Err(failure);
                        }
                        Err(e) => {
                            // OutcomeUnknown keeps `pending` so recovery
                            // reconciles the call before any new one is sent.
                            return Err(Failure::participant(&p.module_id, &pending.op, e));
                        }
                    }
                }
                _ => {}
            }
            if matches!(
                pending.op.as_str(),
                "agent_data.import"
                    | "agent_data.diverged"
                    | "agent_data.abort"
                    | "agent_data.activate"
            ) {
                self.holds.succeeded(row, &pending.op, &p.module_id);
            }
            progress.cut_call_succeeded(&p.module_id, &pending.op);
            progress.pending = None;
            self.save(row, progress).await?;
        }
        Ok(())
    }
    async fn check_diverged(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        for p in called(plan, progress) {
            if progress.hub_imported.contains(&p.module_id) {
                continue;
            }
            let client = self.client(&p.module_id).await?;
            progress.pending = Some(PendingCall {
                module: p.module_id.clone(),
                op: "agent_data.diverged".into(),
            });
            if !progress.touched.contains(&p.module_id) {
                progress.touched.push(p.module_id.clone());
            }
            self.save(row, progress).await?;
            if row.kind == Some(MoveKind::Restore) && row.abort_requested.is_some() {
                progress.pending = None;
                return self.save(row, progress).await;
            }
            let answer = client
                .diverged(&self.diverged_request(row, progress, p)?)
                .await;
            if answer.is_ok() {
                progress.cut_call_succeeded(&p.module_id, "agent_data.diverged");
            }
            if !matches!(answer, Err(ClientError::OutcomeUnknown)) {
                progress.pending = None;
                self.save(row, progress).await?;
            }
            let answer =
                answer.map_err(|e| Failure::participant(&p.module_id, "agent_data.diverged", e))?;
            self.holds
                .succeeded(row, "agent_data.diverged", &p.module_id);
            if let Some((reference, r)) =
                p.refs.iter().zip(&answer.refs).find(|(_, r)| {
                    matches!(r.state, DivergedState::Advanced | DivergedState::Unknown)
                })
            {
                // Preserve the participant's validated reason beside the ref.
                let mut detail =
                    json!({"module_id":p.module_id,"ref":reference.reference,"state":r.state});
                if let Some(reason) = &r.reason {
                    detail["reason"] = json!(reason);
                }
                return Err(Failure::abort(MoveReason::Diverged, detail));
            }
        }
        Ok(())
    }

    async fn import_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        for p in called(plan, progress) {
            if progress.hub_imported.contains(&p.module_id) {
                continue;
            }
            let client = self.client(&p.module_id).await?;
            progress.pending = Some(PendingCall {
                module: p.module_id.clone(),
                op: "agent_data.import".into(),
            });
            self.save(row, progress).await?;
            if row.kind == Some(MoveKind::Restore) && row.abort_requested.is_some() {
                progress.pending = None;
                return self.save(row, progress).await;
            }
            let answer = client
                .import(&self.participant_request(row, progress, p)?)
                .await;
            // Drops are durable before the receiver goes on to the next participant.
            if let Ok(reply) = &answer {
                progress.record_drops(&p.module_id, reply);
                progress.hub_imported.push(p.module_id.clone());
                progress.cut_call_succeeded(&p.module_id, "agent_data.import");
            }
            if !matches!(answer, Err(ClientError::OutcomeUnknown)) {
                progress.pending = None;
                self.save(row, progress).await?;
            }
            answer.map_err(|e| Failure::import(p, e))?;
            self.holds.succeeded(row, "agent_data.import", &p.module_id);
        }
        // Every binding and data reference the source carried must be one the
        // plan names, checked while the move can still be stopped.
        self.carried_state(plan).await?;
        Self::step(row, progress, Step::Imported);
        self.save(row, progress).await
    }

    async fn activate_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        self.settle_pending(row, plan, progress).await?;
        loop {
            let mut made_progress = false;
            let mut deferred: Option<Failure> = None;
            for p in called(plan, progress) {
                if progress.hub_activated.contains(&p.module_id) {
                    continue;
                }
                let client = match self.client(&p.module_id).await {
                    Ok(client) => client,
                    Err(failure) => {
                        if failure.deferrable_activation() {
                            deferred.get_or_insert(failure);
                            continue;
                        }
                        return Err(failure);
                    }
                };
                progress.pending = Some(PendingCall {
                    module: p.module_id.clone(),
                    op: "agent_data.activate".into(),
                });
                self.save(row, progress).await?;
                let answer = client
                    .activate(&self.participant_request(row, progress, p)?)
                    .await;
                match answer {
                    Ok(_) => {
                        progress.hub_activated.push(p.module_id.clone());
                        progress.pending = None;
                        self.save(row, progress).await?;
                        self.holds
                            .succeeded(row, "agent_data.activate", &p.module_id);
                        made_progress = true;
                    }
                    Err(error) => {
                        if matches!(error, ClientError::OutcomeUnknown) {
                            // Activation may have gone live on the participant.
                            // Leave `pending` set so `settle_pending` reconciles
                            // it before any further activation call goes out.
                            return Err(Failure::participant(
                                &p.module_id,
                                "agent_data.activate",
                                error,
                            ));
                        }
                        progress.pending = None;
                        self.save(row, progress).await?;
                        let failure =
                            Failure::participant(&p.module_id, "agent_data.activate", error);
                        if failure.deferrable_activation() {
                            deferred.get_or_insert(failure);
                            continue;
                        }
                        return Err(failure);
                    }
                }
            }
            let Some(failure) = deferred else {
                return Ok(());
            };
            if !made_progress {
                // No participant activated in this pass, so repeating now
                // would spin on the same refusals. Let the move driver back
                // off on the first deferred failure instead.
                return Err(failure);
            }
            // Another participant went live, so deferred participants may be
            // ready now without waiting for backoff. Every repeated pass
            // activates at least one new participant, bounding the loop by
            // the number of called participants.
        }
    }

    /// The cut's items as sealed, each with the floor `cut.read` reports for
    /// it after `cut.accept`: where a plain read of this computer's copy can
    /// start. A stream the accepted cut doesn't list holds the activation.
    async fn accepted_items(
        &self,
        progress: &Progress,
    ) -> Result<Vec<crate::door_client::CutItem>, Failure> {
        let manifest = progress
            .hub_items
            .clone()
            .ok_or_else(|| Failure::hold("plan_malformed", json!({"op":"cut.read"})))?;
        let read = self
            .worker
            .door
            .read(&DoorCut {
                cut_id: self.cut.clone(),
            })
            .await
            .map_err(|error| {
                let mut failure =
                    Failure::hold(error.code(), json!({"op":"cut.read","code":error.code()}));
                if let crate::door_client::DoorError::Refused {
                    message, detail, ..
                } = error
                {
                    failure.refusal = Some(Box::new(PeerRefusal {
                        message,
                        detail,
                        op: None,
                    }));
                }
                failure
            })?;
        manifest
            .into_iter()
            .map(|mut item| {
                let accepted = read
                    .items
                    .iter()
                    .find(|r| r.session_ref == item.session_ref && r.stream == item.stream)
                    .ok_or_else(|| {
                        Failure::hold(
                            "cut_item_missing",
                            json!({"op":"cut.read","sessionRef":item.session_ref}),
                        )
                    })?;
                item.floor = accepted.floor;
                Ok(item)
            })
            .collect()
    }

    async fn install_bindings(
        &self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        let mut next = row.clone();
        let mut activated_progress = progress.clone();
        Self::step(&mut next, &mut activated_progress, Step::Activated);
        next.activated_at_ms = Some((self.worker.clock)());
        next.updated_at_ms = (self.worker.clock)();
        next.plan["_receiver"] = serde_json::to_value(&activated_progress)
            .map_err(|e| Failure::hold("plan_malformed", json!({"error":e.to_string()})))?;
        let refs = plan
            .participants
            .iter()
            .flat_map(|p| p.refs.clone())
            .filter(|r| is_binding_ref_kind(&r.ref_kind))
            .collect::<Vec<_>>();
        let CarriedAgentState {
            bindings,
            data_refs,
        } = self.carried_state(plan).await?;
        let waits = plan
            .participants
            .iter()
            .any(|p| progress.waits(plan, &p.module_id));
        // Read the floors only now, after `cut.accept`: until the import is
        // accepted a stream reports the manifest's floor, which can lie below
        // where this computer's copy actually starts. A restart before the
        // activation commit reads them again.
        let items = if waits {
            self.accepted_items(progress).await?
        } else {
            Vec::new()
        };
        let waiting: Vec<_> = plan
            .participants
            .iter()
            .filter(|p| progress.waits(plan, &p.module_id))
            .map(|p| entorhinal_core::agent_waiting::WaitingModule {
                module: p.module_id.clone(),
                streams: module_streams(&items, &p.module_id),
                refs: p.refs.clone(),
            })
            .collect();
        let (activated, installed) = self
            .worker
            .sql(move |s| {
                Ok(s.activate_agent_move_with_data_refs(
                    &next, &refs, &bindings, &data_refs, &waiting,
                ))
            })
            .await?
            .map_err(HandlerError::from)?;
        *row = activated;
        self.count_installed(installed);
        *progress = activated_progress;
        self.worker.gauges().await?;
        self.worker.wake.notify_one();
        // Waiting rows may have been written: a module that runs here already
        // can import them now.
        self.worker.wake.waiting.notify_one();
        Ok(())
    }

    async fn advance(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
        observed: MoveRecord,
        hub: (&Residence, &SeenMove),
    ) -> Result<(), Failure> {
        let (hub, seen) = hub;
        match row.step {
            Step::PickedUp => {
                self.settle_pending(row, plan, progress).await?;
                self.preconditions(row, plan, progress).await?;
                self.check_diverged(row, plan, progress).await?;
                // Diverged asks each participant whether this machine has data past
                // the cut. A host can write while that call is in flight, so recheck
                // session-binding ownership and active local writers before import.
                self.local_writers(plan, progress).await?;
                self.import_participants(row, plan, progress).await?;
            }
            Step::Imported => {
                if observed.state == State::Published {
                    let mut staged = observed.clone();
                    staged.skipped = progress.optional_skips(plan);
                    let mut body = seen.body.clone();
                    body.state = HubState::Staged;
                    body.skipped = staged.skipped;
                    row.record_version = checked_version(hub.write_move(&body, Some(seen)).await?)?;
                } else if observed.state != State::Staged && observed.state != State::Claimed {
                    return Err(Failure::hold(
                        "invalid_state",
                        json!({"state":observed.state}),
                    ));
                }
                Self::step(row, progress, Step::Staged);
                self.save(row, progress).await?;
            }
            Step::Activating => {
                self.activate_participants(row, plan, progress).await?;
                // Resend activation even if its CAS landed before a crash. The
                // pinned participant operations are idempotent for this cut.
                if observed.state == State::Claimed {
                    let mut body = seen.body.clone();
                    body.state = HubState::Activated;
                    row.record_version = checked_version(hub.write_move(&body, Some(seen)).await?)?;
                } else if !matches!(observed.state, State::Activated | State::Released) {
                    return Err(Failure::hold(
                        "invalid_state",
                        json!({"state":observed.state}),
                    ));
                }
                self.install_bindings(row, plan, progress).await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn cleanup(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
        reason_override: Option<&str>,
    ) -> Result<(), Failure> {
        // An abort can arrive before the preconditions decided which absent
        // participants to skip. Decide here with the same rule, before any
        // participant call, so cleanup never waits on a module this machine lacks.
        // A module that was absent did not stage anything to undo.
        // Persisting the set makes a restart mid-cleanup skip the same modules.
        self.settle_pending(row, plan, progress).await?;
        let request = row
            .abort_requested
            .clone()
            .ok_or_else(|| Failure::hold("abort_request_missing", Value::Null))?;
        row.reason = reason_override
            .or_else(|| request["reason"].as_str())
            .map(str::to_owned);
        row.detail = if reason_override.is_none() {
            request.get("detail").filter(|d| !d.is_null()).cloned()
        } else {
            None
        };
        self.abort_participants(row, plan, progress).await?;
        // Discard participant staging before clearing the door's write block.
        self.abort_hub_cut().await?;
        Self::step(row, progress, Step::Aborted);
        self.save(row, progress).await
    }

    async fn abort_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &MoveRecord,
        progress: &mut Progress,
    ) -> Result<(), Failure> {
        for p in called(plan, progress) {
            if progress.aborted.contains(&p.module_id) || !progress.touched.contains(&p.module_id) {
                continue;
            }
            // Diverged checks for data past the cut; import stages received data.
            // A participant missing before either call has nothing to undo. Save
            // which modules we called so one that disappears afterward must
            // discard its staged data when it returns, before abort can finish.
            // The same holds for a participant the preconditions refused for
            // not declaring one of its ref kinds (an older version of it): it
            // was never called for this cut, and it would refuse an abort
            // naming a ref kind it does not know, so asking would never end.
            if !progress.touched.contains(&p.module_id)
                && row.detail.as_ref().is_some_and(|d| {
                    d["module_id"] == p.module_id
                        && (d["absent"] == true
                            || (d["code"] == "participant_unavailable"
                                && d["ref_kind"].is_string()))
                })
            {
                continue;
            }
            let client = self.client(&p.module_id).await?;
            progress.pending = Some(PendingCall {
                module: p.module_id.clone(),
                op: "agent_data.abort".into(),
            });
            self.save(row, progress).await?;
            client
                .abort(&self.data_request(row, p)?)
                .await
                .map_err(|e| Failure::participant(&p.module_id, "agent_data.abort", e))?;
            self.holds.succeeded(row, "agent_data.abort", &p.module_id);
            progress.pending = None;
            progress.aborted.push(p.module_id.clone());
            self.save(row, progress).await?;
        }
        Ok(())
    }
}

/// Accept is a diagnostic task, not a move checkpoint. It can outlive a finished
/// move, and even a hung door call cannot prevent release or timed takeover.
pub(crate) struct CutAccept {
    worker: Worker,
    cut: String,
}

impl CutAccept {
    pub(crate) fn new(worker: Worker, cut: String) -> Self {
        Self { worker, cut }
    }

    pub(crate) async fn run(self) {
        let mut signals = self.worker.wake.subscribe();
        let mut delay = Duration::ZERO;
        loop {
            tokio::select! { _ = tokio::time::sleep(delay) => {}, _ = signals.notified() => {} }
            signals.handled();
            if self.worker.store.upgrade().is_none() {
                return;
            }
            match self.tick().await {
                Ok(Some(next)) => delay = next,
                Ok(None) => return,
                Err(_) => delay = POLL,
            }
            #[cfg(test)]
            signals.finished();
        }
    }

    pub(crate) async fn tick(&self) -> Result<Option<Duration>, HandlerError> {
        let row = self.worker.row(&self.cut).await?;
        let Some(accept) = row.cut_accept.filter(|a| a["state"] == "pending") else {
            return Ok(None);
        };
        let now = (self.worker.clock)();
        let retry_at = accept["retry_at_ms"].as_i64().unwrap_or(0);
        if let Some(remaining) = retry_wait(now, retry_at) {
            return Ok(Some(remaining.min(POLL)));
        }
        let attempts = accept["attempts"].as_i64().unwrap_or(0).saturating_add(1);
        // The hub driver accepted the cut before activating any participant.
        let lifted = serde_json::from_value(row.plan["_receiver"]["hub_accepted"].clone())
            .map_err(|_| error("plan_malformed"))?;
        let result: Result<_, crate::door_client::DoorError> =
            Ok(crate::door_client::AcceptReply { lifted });
        let (state, delay) = match result {
            Ok(reply) => (json!({"state":"accepted","lifted":reply.lifted}), None),
            Err(e) if e.code() == "unavailable" => {
                let delay = backoff(attempts);
                (
                    json!({"state":"pending","code":e.code(),"attempts":attempts,
                    "retry_at_ms":(self.worker.clock)().saturating_add(delay.as_millis() as i64)}),
                    Some(delay.min(POLL)),
                )
            }
            Err(e) => (
                json!({"state":"refused","code":e.code(),"detail":format!("{e:?}")}),
                None,
            ),
        };
        let cut = self.cut.clone();
        let now = (self.worker.clock)();
        self.worker
            .sql(move |s| s.set_move_cut_accept(&cut, &state, now))
            .await?;
        self.worker.gauges().await?;
        Ok(delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fake_daemon::{DaemonSnapshot, FakeDaemon},
        fake_door::FakeDoor,
        fake_participant::{Effect, FakeParticipant},
        log_client::TransportError,
        move_driver::{MoveWake, SqlOperations},
        participant_client::Refusal,
        participant_discovery::{provider_role, ParticipantDiscovery},
        tests::scratch_descriptor,
        two_machine_acceptance::occipital_samples::{
            assert_recorded_request, load_samples, Sample, CARRIED, CARRIED_REFUSALS,
        },
        HealthGauges,
    };
    use std::path::PathBuf;

    struct CancelledTransport;

    #[async_trait::async_trait]
    impl crate::log_client::LogTransport for CancelledTransport {
        async fn call(&self, _: &str, _: Value) -> Result<Vec<u8>, TransportError> {
            Ok(br#"{"outcome":"cancelled"}"#.to_vec())
        }
    }

    #[tokio::test]
    async fn receiver_cancelled_participant_is_not_a_contract_violation() {
        let client = ParticipantClient::new(&crate::participant_discovery::Participant {
            module_id: "data".into(),
            transport: Arc::new(CancelledTransport),
        });
        let cut = CutRequest::new(
            Refs::new(vec![AgentRef::new("session", "s1")]).unwrap(),
            cortexkit_role_agent_data::refs::CutId::new("0123456789abcdef0123456789abcdef")
                .unwrap(),
        );
        let error = client.prepare(&cut).await.unwrap_err();
        let failure = Failure::participant("data", "agent_data.prepare", error);
        assert!(!failure.violation);
        assert!(failure.reason.is_none());
        assert_eq!(failure.code, "unavailable");
    }

    struct BusyDiscovery {
        daemon: FakeDaemon,
        participant: Arc<FakeParticipant>,
    }

    #[async_trait::async_trait]
    impl ParticipantDiscovery for BusyDiscovery {
        async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
            self.daemon.supervisor_list().await
        }
        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            self.daemon.table().await
        }
        async fn open_participant(
            &self,
            _: &str,
        ) -> Result<Arc<dyn crate::log_client::LogTransport>, TransportError> {
            Ok(self.participant.clone())
        }
    }

    struct Fixture {
        worker: Worker,
        liveness: Arc<Mutex<LivenessState>>,
        row: AgentMove,
        daemon: FakeDaemon,
        slot: Arc<Mutex<Option<RegistryStore>>>,
        _dir: PathBuf,
    }

    impl Fixture {
        fn new(plan: &MoveRecord) -> Self {
            let (_dir, descriptor) = scratch_descriptor("receiver-kept-fixture");
            let store = RegistryStore::open(&descriptor).unwrap();
            let slot = Arc::new(Mutex::new(Some(store)));
            let daemon = FakeDaemon::new(DaemonSnapshot::new(
                1,
                vec![
                    json!({"module_id":"present","state":"running","enabled":true,"live":true,"health":"ok"}),
                ],
                vec![
                    json!({"module_id":"present","ready":true,"roles":[provider_role()],"control_ops":[],
                    "capabilities":{"provides":["agent-data/v1"],"requires":[]}}),
                ],
            ));
            let worker = Worker {
                store: Arc::downgrade(&slot),
                sql_operations: Arc::new(SqlOperations::default()),
                door: FakeDoor::new([2; 16]).client(),
                discovery: Arc::new(daemon.clone()),
                health: Arc::new(HealthGauges::default()),
                clock: || 1000,
                wake: Arc::new(MoveWake::default()),
            };
            let row = AgentMove {
                cut_id: plan.cut_id.clone(),
                agent_id: plan.agent_id.clone(),
                side: MoveSide::Receiver,
                peer: plan.from.clone(),
                step: Step::PickedUp,
                plan: json!(plan),
                request_body: None,
                record_version: 1,
                claim_version: Some(1),
                claim_take_body: None,
                claim_take_version: None,
                claim_landed_version: None,
                seal_sent: true,
                abort_requested: None,
                hold: None,
                cut_accept: None,
                reason: None,
                detail: None,
                request_key: None,
                attempts: 0,
                activated_at_ms: None,
                created_at_ms: 1000,
                updated_at_ms: 1000,
                kind: None,
                archive_id: None,
                protection_ticket: None,
            };
            slot.lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .insert_agent_move(&row)
                .unwrap();
            Self {
                worker,
                liveness: Arc::new(Mutex::new(LivenessState::default())),
                row,
                daemon,
                slot,
                _dir,
            }
        }

        fn receiver(&self) -> Receiver {
            Receiver::new(
                self.worker.clone(),
                self.row.cut_id.clone(),
                self.liveness.clone(),
            )
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.slot.lock().unwrap().take();
            let _ = std::fs::remove_dir_all(&self._dir);
        }
    }

    fn plan(participants: Value) -> MoveRecord {
        serde_json::from_value(json!({
            "v":1,"cut_id":"aabb0123456789abcdef0123456789ab",
            "agent_id":"agent_0123456789abcdef","from":"01".repeat(16),"to":"02".repeat(16),
            "claim_version":1,"state":"published","participants":participants,
            "reason":null,"detail":null
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn local_advanced_import_reports_a_reason_and_only_names_a_known_ref() {
        const EXPLANATION: &str = "This computer has messages missing from the cut.";
        const FALLBACK: &str =
            "The destination computer already has data that is not in the copy being moved.";
        for (refs, detail, message, expected_ref, expected_reason) in [
            (
                &["s1"][..],
                None,
                Some("  This computer has messages missing from the cut.  "),
                Some("s1"),
                EXPLANATION,
            ),
            (
                &["s1"][..],
                Some(json!({"ref":"ref-from-refusal","sessionRef":"unused"})),
                Some(EXPLANATION),
                Some("ref-from-refusal"),
                EXPLANATION,
            ),
            (
                &["s1", "s2"][..],
                Some(json!({"ref":" ","sessionRef":"s2"})),
                Some(EXPLANATION),
                Some("s2"),
                EXPLANATION,
            ),
            (
                &["s1", "s2"][..],
                Some(json!({"session_ref":"s2"})),
                Some("  "),
                Some("s2"),
                FALLBACK,
            ),
            (&["s1", "s2"][..], None, None, None, FALLBACK),
        ] {
            let refs: Vec<_> = refs
                .iter()
                .map(|reference| json!({"ref_kind":"session","ref":reference}))
                .collect();
            let plan = plan(json!([{"module_id":"present","refs":refs,"external":[]}]));
            let fixture = Fixture::new(&plan);
            let participant = Arc::new(FakeParticipant::new(&["session"], Vec::new()));
            participant.script(
                "agent_data.import",
                Effect::Refuse(Refusal {
                    code: "local_advanced".into(),
                    detail: detail.clone(),
                    message: message.map(str::to_owned),
                }),
            );
            let mut receiver = fixture.receiver();
            receiver.clients.insert(
                "present".into(),
                ParticipantClient::new(&crate::participant_discovery::Participant {
                    module_id: "present".into(),
                    transport: participant,
                }),
            );
            let failure = receiver
                .import_participants(&mut fixture.row.clone(), &plan, &mut Progress::default())
                .await
                .expect_err("local changes must stop the import");
            assert_eq!(failure.reason, Some(MoveReason::Diverged));
            assert_eq!(failure.detail["state"], "advanced");
            assert_eq!(failure.detail["reason"], expected_reason);
            assert_eq!(
                failure.detail.get("ref").and_then(Value::as_str),
                expected_ref
            );
            if expected_ref.is_none() {
                assert!(failure.detail.get("ref").is_none());
            }
            assert_eq!(failure.detail["module_id"], "present");
            assert_eq!(failure.detail["op"], "agent_data.import");
            assert_eq!(failure.detail["code"], "local_advanced");
            assert_eq!(failure.detail["detail"], json!(detail));
            assert_eq!(
                failure.detail.get("message").and_then(Value::as_str),
                message
            );
        }
    }

    /// A receiver row and the cut's recorded stream items for one of
    /// Occipital's onward-move requests. Its ids and stream descriptors stay
    /// exactly as recorded.
    fn occipital_move_fixture(
        sample: &Sample,
    ) -> (Fixture, MoveRecord, Progress, Arc<FakeParticipant>) {
        let params = &sample.request.params;
        let cut = params["cutId"].as_str().unwrap();
        let agent = params["carried"]["agent_id"].as_str().unwrap();
        let plan: MoveRecord = serde_json::from_value(json!({
            "v":1,"cut_id":cut,"agent_id":agent,
            "from":"01".repeat(16),"to":"02".repeat(16),
            "claim_version":1,"state":"published",
            "participants":[{
                "module_id":"occipital","optional":true,
                "refs":params["refs"],"external":[],"carried":true
            }],
            "reason":null,"detail":null
        }))
        .unwrap();
        let items = params["carried"]["streams"]
            .as_array()
            .unwrap()
            .iter()
            .map(|stream| crate::door_client::CutItem {
                session_ref: stream["sessionRef"].as_str().unwrap().into(),
                stream: "reserved:occipital".into(),
                floor: Some(stream["floor"].as_u64().unwrap()),
                end_offset: stream["end"].as_u64().unwrap(),
                digest: stream["digest"].as_str().unwrap().into(),
            })
            .collect();
        let progress = Progress {
            hub_items: Some(items),
            ..Default::default()
        };
        let mut fixture = Fixture::new(&plan);
        fixture.daemon.restart(DaemonSnapshot::new(
            2,
            vec![json!({"module_id":"occipital","state":"running","enabled":true,"live":true,"health":"ok"})],
            vec![json!({"module_id":"occipital","ready":true,"roles":[provider_role()],"control_ops":[],
                "capabilities":{"provides":["agent-data/v1"],"requires":[]}})],
        ));
        let participant = Arc::new(FakeParticipant::new(&["agent"], Vec::new()));
        fixture.worker.discovery = Arc::new(BusyDiscovery {
            daemon: fixture.daemon.clone(),
            participant: participant.clone(),
        });
        (fixture, plan, progress, participant)
    }

    /// Occipital's recorded `describe` enables the receiver's carried path.
    /// The receiver itself then builds diverged, import and activate; the fake
    /// participant serves the corresponding recorded reply to each one.
    #[tokio::test]
    async fn occipital_carried_move_requests_and_replies_match_the_recording() {
        let samples = load_samples();
        let (fixture, plan, mut progress, participant) =
            occipital_move_fixture(&samples[CARRIED][4]);
        for index in [0, 4, 5, 6] {
            let sample = &samples[CARRIED][index];
            participant.script(&sample.op, Effect::Reply(sample.reply["result"].clone()));
        }
        let supervisor = fixture.worker.discovery.supervisor_list().await.unwrap();
        let catalog = fixture.worker.discovery.table().await.unwrap();
        let mut receiver = fixture.receiver();
        let mut row = fixture.row.clone();
        receiver
            .decide_waiting(&mut row, &plan, &mut progress, &supervisor, &catalog)
            .await
            .unwrap_or_else(|error| panic!("describe carried_import: {}", error.code));
        assert_eq!(progress.waiting_here, Some(Vec::new()));
        receiver
            .check_diverged(&mut row, &plan, &mut progress)
            .await
            .unwrap_or_else(|error| panic!("diverged: {}", error.code));
        receiver
            .import_participants(&mut row, &plan, &mut progress)
            .await
            .unwrap_or_else(|error| panic!("import: {}", error.code));
        receiver
            .activate_participants(&mut row, &plan, &mut progress)
            .await
            .unwrap_or_else(|error| panic!("activate: {}", error.code));
        assert_eq!(progress.hub_activated, ["occipital"]);

        let calls = participant.wire_calls();
        assert_eq!(calls.len(), 4);
        for (index, (method, params)) in [0, 4, 5, 6].into_iter().zip(calls) {
            assert_recorded_request(
                &format!("{CARRIED}[{index}]"),
                &samples[CARRIED][index],
                &method,
                &params,
            );
        }
    }

    /// A whole-stream reader cannot import a stream whose floor is above zero.
    /// The recorded refusal reaches the receiver as a final abort, not a retry.
    #[tokio::test]
    async fn occipital_carried_move_floor_unsupported_aborts() {
        let samples = load_samples();
        let sample = &samples[CARRIED_REFUSALS][0];
        let (fixture, plan, mut progress, participant) = occipital_move_fixture(sample);
        participant.script(
            &sample.op,
            Effect::Refuse(Refusal {
                code: sample.reply["code"].as_str().unwrap().into(),
                detail: serde_json::from_value(sample.reply["detail"].clone()).unwrap(),
                message: Some(sample.reply["message"].as_str().unwrap().into()),
            }),
        );
        let mut receiver = fixture.receiver();
        let mut row = fixture.row.clone();
        let error = receiver
            .import_participants(&mut row, &plan, &mut progress)
            .await
            .expect_err("floor_unsupported refuses the import");
        assert_eq!(error.code, "floor_unsupported");
        assert_eq!(error.action, Some(DriverAction::Abort));
        assert_eq!(error.reason, Some(MoveReason::ParticipantRefused));
        let calls = participant.wire_calls();
        assert_eq!(calls.len(), 1, "a final refusal is not retried");
        assert_recorded_request("carried-refusals.json[0]", sample, &calls[0].0, &calls[0].1);
    }

    #[tokio::test]
    async fn claustrum_agent_data_samples_receiver_imports_activates_or_aborts() {
        use crate::two_machine_acceptance::claustrum_samples as vault;

        let samples = vault::load();
        for (name, exchanges) in &samples {
            let restore = matches!(
                name.as_str(),
                "archive-and-restore" | "restore-without-epoch"
            );
            let cut = if restore {
                vault::RESTORE_CUT
            } else {
                vault::SOURCE_CUT
            };
            let mut plan = plan(json!([{
                "module_id": vault::MODULE,
                "refs":[{"ref_kind":"agent","ref":vault::AGENT}],"external":[]
            }]));
            plan.cut_id = cut.into();
            plan.agent_id = vault::AGENT.into();
            let fixture = Fixture::new(&plan);
            let mut row = fixture.row.clone();
            if restore {
                row.kind = Some(MoveKind::Restore);
                row.plan["source_cut_id"] = json!(vault::SOURCE_CUT);
            }
            let mut receiver = fixture.receiver();
            let mut progress = Progress::default();
            let ops: &[&str] = match name.as_str() {
                "abort-before-import" => &[],
                "abort-after-import" => &[
                    "agent_data.diverged",
                    "agent_data.import",
                    "agent_data.abort",
                ],
                _ => &[
                    "agent_data.diverged",
                    "agent_data.import",
                    "agent_data.activate",
                ],
            };
            let replay = vault::Replay::for_driver(name, exchanges, "receiver", ops);
            receiver
                .clients
                .insert(vault::MODULE.into(), replay.client());

            if !ops.is_empty() {
                receiver
                    .check_diverged(&mut row, &plan, &mut progress)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: diverged: {} {}", e.code, e.detail));
                receiver
                    .import_participants(&mut row, &plan, &mut progress)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: import: {} {}", e.code, e.detail));
                assert_eq!(row.step, Step::Imported, "{name}");
                assert_eq!(progress.hub_imported, [vault::MODULE], "{name}");
                let losses = import_losses(&row);
                if name == "restore-without-epoch" {
                    assert_eq!(losses.len(), 1, "{name}");
                    assert_eq!(losses[0]["participant"], vault::MODULE, "{name}");
                    assert_eq!(losses[0]["reason"], "fleet_key_unavailable", "{name}");
                    assert_eq!(losses[0]["count"], 1, "{name}");
                } else {
                    assert!(losses.is_empty(), "{name}: {losses:?}");
                }
            }
            if name.starts_with("abort-") {
                // Before the receiver has called a participant there is nothing
                // for it to undo. The client-only test in claustrum_samples.rs
                // replays the recorded receiver abort even in that scenario.
                receiver
                    .abort_participants(&mut row, &plan, &mut progress)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: abort: {} {}", e.code, e.detail));
                let aborted: &[&str] = if ops.is_empty() {
                    &[]
                } else {
                    &[vault::MODULE]
                };
                assert_eq!(progress.aborted, aborted, "{name}");
            } else {
                receiver
                    .activate_participants(&mut row, &plan, &mut progress)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: activate: {} {}", e.code, e.detail));
                assert_eq!(progress.hub_activated, [vault::MODULE], "{name}");
            }
            replay.assert_done();
        }
    }

    #[tokio::test]
    async fn catalog_state_stopped_participant_is_absent_and_legacy_entry_is_present() {
        use crate::fake_daemon::WireDaemon;
        use crate::{log_client::SubcConnector, participant_discovery::SubcParticipantDiscovery};

        let scratch = cortexkit_test_support::ScratchDir::new("move-receiver-catalog-state");
        let connection_file = scratch.path().join("subc.json");
        let connector = Arc::new(SubcConnector::from_args([
            "--subc".into(),
            connection_file.clone().into_os_string(),
        ]));
        let daemon = FakeDaemon::new(DaemonSnapshot::new(
            1,
            vec![],
            vec![
                json!({"module_id":"stopped","state":"stopped","ready":false,"roles":[],"control_ops":[]}),
                json!({"module_id":"legacy","ready":true,"roles":[provider_role()],"control_ops":[]}),
            ],
        ));
        let _wire = WireDaemon::start(daemon, &connection_file).await;
        let discovery = SubcParticipantDiscovery::new(connector);
        let supervisor = discovery.supervisor_list().await.unwrap();
        let catalog = discovery.table().await.unwrap();
        let plan = plan(json!([
            {"module_id":"legacy","optional":true,"refs":[],"external":[]},
            {"module_id":"stopped","optional":true,"refs":[],"external":[]}
        ]));
        let absent = absent_participants(&plan, &supervisor, &catalog);
        assert_eq!(
            absent
                .iter()
                .map(|p| p.module_id.as_str())
                .collect::<Vec<_>>(),
            ["stopped"]
        );
    }

    #[tokio::test]
    async fn receiver_optional_absence_and_restart_keep_the_recorded_skip() {
        let plan = plan(json!([
            {"module_id":"optional","optional":true,"refs":[],"external":[]},
            {"module_id":"itemless","refs":[{"ref_kind":"session","ref":"r"}],"external":[]},
            {"module_id":"present","refs":[{"ref_kind":"session","ref":"p"}],"external":[]}
        ]));
        let f = Fixture::new(&plan);
        let supervisor = f.worker.discovery.supervisor_list().await.unwrap();
        let catalog = f.worker.discovery.table().await.unwrap();
        let mut row = f.row.clone();
        let mut progress = Progress {
            hub_items: Some(Vec::new()),
            ..Default::default()
        };
        f.receiver()
            .decide_skipped_absent(&mut row, &plan, &mut progress, &supervisor, &catalog)
            .await
            .unwrap_or_else(|error| panic!("decide skipped participants: {}", error.code));
        assert_eq!(
            progress.skipped_absent,
            Some(vec!["optional".into(), "itemless".into()])
        );
        assert_eq!(skipped_participants(&row), ["optional", "itemless"]);

        // Reopening the driver uses the persisted decision, even if the participant appears.
        let restored = f.receiver();
        let mut restored_row = f.worker.row(&row.cut_id).await.unwrap();
        let mut restored_progress: Progress =
            serde_json::from_value(restored_row.plan["_receiver"].clone()).unwrap();
        f.daemon.restart(DaemonSnapshot::new(
            2,
            vec![
                json!({"module_id":"optional","state":"running","enabled":true,"live":true,"health":"ok"}),
                json!({"module_id":"itemless","state":"running","enabled":true,"live":true,"health":"ok"}),
            ],
            vec![],
        ));
        let supervisor = f.worker.discovery.supervisor_list().await.unwrap();
        let catalog = f.worker.discovery.table().await.unwrap();
        restored
            .decide_skipped_absent(
                &mut restored_row,
                &plan,
                &mut restored_progress,
                &supervisor,
                &catalog,
            )
            .await
            .unwrap_or_else(|error| panic!("decide skipped participants: {}", error.code));
        assert_eq!(
            skipped_participants(&restored_row),
            ["optional", "itemless"]
        );
    }

    #[tokio::test]
    async fn receiver_disabled_or_required_with_items_is_not_absent() {
        let plan = plan(json!([
            {"module_id":"disabled","refs":[],"external":[]},
            {"module_id":"required","refs":[{"ref_kind":"session","ref":"r"}],"external":[]}
        ]));
        let f = Fixture::new(&plan);
        f.daemon.restart(DaemonSnapshot::new(
            2,
            vec![json!({"module_id":"disabled","state":"stopped","enabled":false,"live":false,"health":"ok"})],
            vec![json!({"module_id":"disabled","ready":false,"roles":[provider_role()],"control_ops":[],
                "capabilities":{"provides":["agent-data/v1"],"requires":[]}})],
        ));
        let supervisor = f.worker.discovery.supervisor_list().await.unwrap();
        let catalog = f.worker.discovery.table().await.unwrap();
        let mut row = f.row.clone();
        let mut progress = Progress {
            hub_items: Some(vec![crate::door_client::CutItem {
                session_ref: "11".repeat(16),
                stream: "reserved:required".into(),
                end_offset: 1,
                digest: "a".repeat(64),
                floor: None,
            }]),
            ..Default::default()
        };
        f.receiver()
            .decide_skipped_absent(&mut row, &plan, &mut progress, &supervisor, &catalog)
            .await
            .unwrap_or_else(|error| panic!("decide skipped participants: {}", error.code));
        assert_eq!(progress.skipped_absent, Some(Vec::new()));
        assert!(skipped_participants(&row).is_empty());
    }

    #[test]
    fn receiver_recorded_drops_are_replaced_and_an_empty_reply_clears_them() {
        let mut progress = Progress::default();
        let first: ImportReply = serde_json::from_value(json!({"items":[{
            "sessionRef":"s","endOffset":1,"digest":"d",
            "dropped":{"queued_event":2,"older":1}
        }]}))
        .unwrap();
        progress.record_drops("data", &first);
        assert_eq!(progress.dropped["data"]["s"]["queued_event"], 2);
        let second: ImportReply = serde_json::from_value(json!({"items":[{
            "sessionRef":"s","endOffset":2,"digest":"e","dropped":{"newer":1}
        }]}))
        .unwrap();
        progress.record_drops("data", &second);
        assert_eq!(progress.dropped["data"]["s"].len(), 1);
        assert_eq!(progress.dropped["data"]["s"]["newer"], 1);
        let empty = ImportReply::new(Vec::new());
        progress.record_drops("data", &empty);
        assert!(!progress.dropped.contains_key("data"));
    }

    #[test]
    fn cut_wait_starts_at_a_participants_refusal_and_expires_at_the_deadline() {
        const MINUTE: i64 = 60_000;
        const IMPORT: &str = "agent_data.import";
        const DIVERGED: &str = "agent_data.diverged";
        let refused = |module: &str, op: &str, code: &str| {
            Failure::participant(
                module,
                op,
                ClientError::Refused(Refusal {
                    code: code.into(),
                    detail: None,
                    message: None,
                }),
            )
        };
        let not_ready = |module: &str, op: &str| refused(module, op, "cut_not_ready");

        // Rows saved before the wait was recorded still decode, and a row
        // without one serializes as before.
        let mut progress: Progress = serde_json::from_value(json!({})).unwrap();
        assert_eq!(progress.cut_not_ready_since_ms, None);
        assert!(json!(progress).get("cut_not_ready_since_ms").is_none());
        assert!(json!(progress).get("cut_not_ready_call").is_none());

        // Backup and Restore's own refusals name no participant.
        let mut door = Failure::hold("cut_not_ready", json!({"op":"cut.status"}));
        assert!(!progress.cut_wait_expired(&mut door, 0));
        assert_eq!(progress.cut_not_ready_since_ms, None);

        assert!(!progress.cut_wait_expired(&mut not_ready("a", IMPORT), MINUTE));
        // Each retry asks about local data again before it imports; those
        // answers don't show that the import can read the cut.
        progress.cut_call_succeeded("a", DIVERGED);
        progress.cut_call_succeeded("b", IMPORT);
        progress = serde_json::from_value(json!(progress)).unwrap();
        assert!(!progress.cut_wait_expired(&mut not_ready("a", IMPORT), 16 * MINUTE - 1));
        let mut last = not_ready("a", IMPORT);
        assert!(progress.cut_wait_expired(&mut last, 16 * MINUTE));
        assert_eq!(last.detail["note"], CUT_NOT_READY_NOTE);

        progress.cut_call_succeeded("a", IMPORT);
        assert_eq!(progress.cut_not_ready_since_ms, None);

        // A different refusal ends the wait, and so does the next step.
        assert!(!progress.cut_wait_expired(&mut not_ready("a", DIVERGED), 0));
        assert!(!progress.cut_wait_expired(&mut refused("a", DIVERGED, "busy"), MINUTE));
        assert!(!progress.cut_wait_expired(&mut not_ready("a", DIVERGED), 15 * MINUTE));
        assert_eq!(progress.cut_not_ready_since_ms, Some(15 * MINUTE));
        let f = Fixture::new(&plan(json!([])));
        Receiver::step(&mut f.row.clone(), &mut progress, Step::Imported);
        assert_eq!(progress.cut_not_ready_since_ms, None);
    }

    #[tokio::test]
    async fn corrupted_persisted_receiver_refs_return_a_named_error_without_panicking() {
        let plan = plan(json!([{"module_id":"data","refs":[
            {"ref_kind":"session","ref":"duplicate"},
            {"ref_kind":"session","ref":"duplicate"}
        ],"external":[]}]));
        let f = Fixture::new(&plan);
        let error = f.receiver().request(&plan.participants[0]);
        assert_eq!(error.err().unwrap().code, "invalid_refs");
    }

    #[test]
    fn receiver_row_without_a_recorded_skip_decodes_and_skips_nothing() {
        let plan = plan(json!([]));
        let f = Fixture::new(&plan);
        let progress: Progress = serde_json::from_value(json!({})).unwrap();
        assert_eq!(progress.skipped_absent, None);
        assert!(skipped_participants(&f.row).is_empty());
    }
    #[tokio::test]
    async fn receiver_local_liveness_holds_only_already_bound_refs() {
        let plan = plan(json!([{"module_id":"present",
            "refs":[{"ref_kind":"session","ref":"r"}],"external":[]}]));
        let mut f = Fixture::new(&plan);
        f.worker.discovery = Arc::new(BusyDiscovery {
            daemon: f.daemon.clone(),
            participant: Arc::new(FakeParticipant::new(
                &["session"],
                vec![AgentRef::new("session", "r")],
            )),
        });
        let store = f.slot.lock().unwrap().clone().unwrap();
        store
            .apply_entry("fixture.agent", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0123456789abcdef','Agent','R','assistant',1,1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
            .unwrap();
        store
            .apply_entry("fixture.binding", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms) VALUES('session','r','agent_0123456789abcdef','host','s','/project','move',1000)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let progress = Progress::default();
        let error = f.receiver().local_writers(&plan, &progress).await;
        assert_eq!(error.err().unwrap().code, "agent_busy");
        crate::liveness_bus::tests::reconcile(&mut f.liveness.lock().unwrap());
        f.receiver()
            .local_writers(&plan, &progress)
            .await
            .unwrap_or_else(|error| panic!("local writer recheck: {}", error.code));
    }
    #[tokio::test]
    async fn receiver_preconditions_abort_or_hold_with_named_codes() {
        let plan = plan(json!([]));
        let f = Fixture::new(&plan);
        let mut row = f.row.clone();
        let mut progress = Progress::default();
        let error = f
            .receiver()
            .preconditions(&mut row, &plan, &mut progress)
            .await
            .err()
            .unwrap();
        assert_eq!(error.detail["code"], "authority_not_cut_over");
        let store = f.slot.lock().unwrap().clone().unwrap();
        store
            .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
            .unwrap();
        let error = f
            .receiver()
            .preconditions(&mut row, &plan, &mut progress)
            .await
            .err()
            .unwrap();
        assert_eq!(error.detail["code"], "identity_log_disabled");
        store
            .apply_entry("fixture.hub", "{}", "fixture", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let error = f
            .receiver()
            .preconditions(&mut row, &plan, &mut progress)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "unknown_agent");
        store
            .apply_entry("fixture.agent", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0123456789abcdef','Agent','R','assistant',1,1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        f.receiver()
            .preconditions(&mut row, &plan, &mut progress)
            .await
            .unwrap_or_else(|error| panic!("receiver preconditions: {}", error.code));
    }

    /// Backup and Restore's `cut.read` reports the floor a stream trimmed
    /// before the move still starts at here. The receiver keeps it in the
    /// waiting row, and the late import hands it to the participant.
    #[test]
    fn trimmed_cut_read_floor_reaches_the_waiting_row_and_the_carried_streams() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/engram-archive-v1/cut-read-restore-trimmed.json");
        let sample: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let mut read: crate::door_client::ReadReply =
            serde_json::from_value(sample["reply"]["result"].clone()).unwrap();
        assert_eq!(read.items[0].floor, Some(15));
        // The sample is an Entorhinal stream, which never waits; only its
        // writer label differs from a waiting module's stream.
        read.items[0].stream = "reserved:browser".into();
        let streams = module_streams(&read.items, "browser");
        assert_eq!(
            streams,
            [entorhinal_core::agent_waiting::CarriedStream {
                session_ref: "0d".repeat(16),
                floor: 15,
                end: 37,
                digest: read.items[0].digest.clone(),
            }]
        );

        let f = Fixture::new(&plan(json!([])));
        let store = f.slot.lock().unwrap().clone().unwrap();
        let mut row = f.row.clone();
        row.step = Step::Activating;
        assert!(store.update_agent_move(&row).unwrap());
        row.step = Step::Activated;
        row.activated_at_ms = Some(1000);
        store
            .activate_agent_move_with_waiting(
                &row,
                &[],
                &[],
                &[entorhinal_core::agent_waiting::WaitingModule {
                    module: "browser".into(),
                    streams,
                    refs: vec![],
                }],
            )
            .unwrap();
        let rows = store.list_agent_waiting().unwrap();
        assert_eq!(rows[0].streams[0].floor, 15);
        let carried = carried_member(CarriedKind::Late, &row.agent_id, &rows[0].streams).unwrap();
        assert_eq!(
            serde_json::to_value(&carried).unwrap()["streams"][0]["floor"],
            15
        );
        assert_eq!(
            serde_json::to_value(&carried).unwrap()["streams"][0]["end"],
            37
        );
    }

    const HERE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const AWAY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    fn simulated_clock() -> i64 {
        thread_local! {
            static START: tokio::time::Instant = tokio::time::Instant::now();
        }
        1_000 + START.with(|start| start.elapsed().as_millis() as i64)
    }

    /// A move that `AWAY` published to this computer, with its sealed cut and
    /// a hub that is ready.
    async fn published_move(participants: Value) -> (Fixture, crate::ProjectsHandler) {
        use crate::{
            door_client::{CutItem, SealRequest, SealedCut},
            hub_moves::Move,
            hub_residence::{install_observed_claim, move_wake_tests::install_observed_move},
        };

        let mut plan = plan(participants);
        plan.from = AWAY.into();
        plan.to = HERE.into();
        let mut f = Fixture::new(&plan);
        let handler = crate::ProjectsHandler::with_runtime("receiver-hub".into(), simulated_clock);
        let store = f.slot.lock().unwrap().clone().unwrap();
        store
            .apply_entry("fixture.agent", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0123456789abcdef','Agent','R','assistant',1,1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
            .unwrap();
        *handler.store.lock().unwrap() = Some(store.clone());
        install_observed_claim(&handler, &plan.agent_id, AWAY);
        let seen = SeenMove {
            body: Move::published(
                &plan,
                1,
                SealedCut {
                    manifest_sha256: "opaque-manifest".into(),
                    sealed_key: "opaque-key".into(),
                },
            ),
            revision: 2,
            writer: AWAY.into(),
            writer_ep: 0,
        };
        install_observed_move(&handler, &seen).await;

        let source = FakeDoor::new([0xbb; 16]);
        let item = CutItem {
            session_ref: "11".repeat(16),
            stream: "reserved:present".into(),
            end_offset: 42,
            digest: "a".repeat(64),
            floor: None,
        };
        source.set_stream(item.clone());
        source
            .client()
            .seal_hub(&SealRequest {
                agent_id: None,
                claim_epoch: None,
                cut_id: plan.cut_id.clone(),
                items: vec![item],
                receiver: Some(HERE.into()),
                archive: None,
            })
            .await
            .unwrap();
        f.worker.door = source.for_author([0xaa; 16]).client();
        f.worker.clock = simulated_clock;
        f.worker.wake = handler.move_wake.clone();
        f.worker.wake.attach_hub(handler.residence().as_ref());
        f.row.plan["_hub_move"] = json!(seen);
        assert!(store.update_agent_move(&f.row).unwrap());
        (f, handler)
    }

    async fn close(handler: crate::ProjectsHandler) {
        handler.hub_residence.lock().unwrap().take();
        handler.hub_sql.wait().await;
        handler.store.lock().unwrap().take();
    }

    /// How long the saved row still waits before its next try.
    fn retry_in(row: &AgentMove) -> i64 {
        row.plan["_receiver"]["retry_at_ms"].as_i64().unwrap() - simulated_clock()
    }

    #[tokio::test(start_paused = true)]
    async fn receiver_busy_backoff_is_capped_and_a_new_cause_starts_over() {
        use crate::hub_residence::move_wake_tests::disconnect;

        let (mut f, handler) = published_move(json!([{"module_id":"present",
            "refs":[{"ref_kind":"session","ref":"r"}],"external":[]}]))
        .await;
        f.worker.discovery = Arc::new(BusyDiscovery {
            daemon: f.daemon.clone(),
            participant: Arc::new(FakeParticipant::new(
                &["session"],
                vec![AgentRef::new("session", "r")],
            )),
        });
        f.slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .apply_entry("fixture.binding", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms) VALUES('session','r','agent_0123456789abcdef','host','s','/project','move',1000)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let cut = f.row.cut_id.clone();

        for (attempt, seconds) in [1, 2, 4, 8, 10, 10, 10, 10, 10, 10, 10, 10]
            .into_iter()
            .enumerate()
        {
            // A new receiver each time, so the count has to survive restarts.
            let delay = f.receiver().tick().await.unwrap();
            assert_eq!(delay, Some(Duration::from_secs(seconds)), "{attempt}");
            let row = f.worker.row(&cut).await.unwrap();
            assert_eq!(row.hold.as_ref().unwrap()["code"], "agent_busy");
            assert_eq!(row.attempts, attempt as i64 + 1);
            assert_eq!(retry_in(&row), seconds as i64 * 1_000, "{attempt}");
            tokio::time::advance(Duration::from_secs(seconds)).await;
        }

        disconnect(&handler.residence().unwrap());
        for seconds in [1, 2] {
            f.receiver().tick().await.unwrap();
            let row = f.worker.row(&cut).await.unwrap();
            assert_eq!(row.hold.as_ref().unwrap()["code"], "hub_not_ready");
            assert_eq!(retry_in(&row), seconds * 1_000);
        }
        assert_eq!(f.worker.row(&cut).await.unwrap().attempts, 14);
        close(handler).await;
    }

    #[tokio::test(start_paused = true)]
    async fn receiver_and_cut_acceptance_retry_at_once_after_the_clock_is_set_back() {
        let (mut f, handler) = published_move(json!([])).await;
        let door = FakeDoor::new([0xaa; 16]);
        f.worker.door = door.client();
        door.script(
            "cut.takeover",
            crate::fake_door::Effect::Reply(
                json!({"takeover":"in_progress","sessionRef":null,"code":null}),
            ),
        );
        let ahead = simulated_clock() + 86_400_000;
        let store = f.slot.lock().unwrap().clone().unwrap();
        f.row.plan["_receiver"] = json!({"retry_at_ms":ahead});
        assert!(store.update_agent_move(&f.row).unwrap());
        assert_eq!(
            f.receiver().tick().await.unwrap(),
            Some(Duration::from_secs(1)),
            "the takeover was not started"
        );

        let mut row = f.worker.row(&f.row.cut_id).await.unwrap();
        row.plan["_receiver"]["hub_accepted"] = json!([]);
        row.cut_accept = Some(json!({"state":"pending","attempts":1,"retry_at_ms":ahead}));
        assert!(store.update_agent_move(&row).unwrap());
        drop(store);
        let accept = CutAccept::new(f.worker.clone(), row.cut_id);
        assert_eq!(
            accept.tick().await.unwrap(),
            None,
            "the pending acceptance kept waiting"
        );
        close(handler).await;
    }

    #[tokio::test(start_paused = true)]
    async fn receiver_checks_an_unfinished_takeover_after_1_2_4_then_5_seconds() {
        use crate::fake_door::Effect as DoorEffect;

        let (mut f, handler) = published_move(json!([])).await;
        let door = FakeDoor::new([0xaa; 16]);
        f.worker.door = door.client();
        door.script(
            "cut.takeover",
            DoorEffect::Reply(json!({"takeover":"in_progress","sessionRef":null,"code":null})),
        );
        let pending = || {
            DoorEffect::Reply(json!({"state":"sealed",
                "takeover":{"state":"in_progress","sessionRef":null,"code":null}}))
        };
        let cut = f.row.cut_id.clone();
        let mut receiver = f.receiver();
        for (check, seconds) in [1, 2, 4, 5, 5].into_iter().enumerate() {
            if check > 0 {
                door.script("cut.status", pending());
            }
            let delay = receiver.tick().await.unwrap();
            assert_eq!(delay, Some(Duration::from_secs(seconds)), "check {check}");
            let row = f.worker.row(&cut).await.unwrap();
            assert_eq!(row.step, Step::PickedUp);
            assert!(row.hold.is_none());
            tokio::time::advance(Duration::from_secs(seconds)).await;
        }

        // The count is not stored, so a restarted receiver checks soon again.
        door.script("cut.status", pending());
        let mut restarted = f.receiver();
        assert_eq!(
            restarted.tick().await.unwrap(),
            Some(Duration::from_secs(1))
        );

        // A finished takeover moves on at once and forgets the count.
        door.script(
            "cut.status",
            DoorEffect::Reply(json!({"state":"sealed",
                "takeover":{"state":"taken","sessionRef":null,"code":null}})),
        );
        door.script(
            "cut.read",
            DoorEffect::Reply(json!({"items":[],"author":AWAY})),
        );
        assert_eq!(restarted.tick().await.unwrap(), Some(Duration::ZERO));
        assert_eq!(restarted.takeover_polls, 0);
        assert_eq!(f.worker.row(&cut).await.unwrap().step, Step::Imported);
        close(handler).await;
    }

    #[tokio::test(start_paused = true)]
    async fn restore_checks_an_unfinished_takeover_after_1_2_4_then_5_seconds() {
        use crate::fake_door::Effect as DoorEffect;
        use crate::session_move::restore_plan::{plan_session_ref, RestorePlan};
        use entorhinal_catalog::sha256_hex;

        let (mut f, handler) = published_move(json!([])).await;
        let cut = f.row.cut_id.clone();
        let source_cut = "11111111111111111111111111111111";
        let mut row = f.worker.row(&cut).await.unwrap();
        let to = row.plan["to"].clone();
        row.kind = Some(MoveKind::Restore);
        row.archive_id = Some(source_cut.into());
        row.plan = json!({"source_cut_id": source_cut, "to": to});
        f.slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap();

        let door = FakeDoor::new([0xaa; 16]);
        f.worker.door = door.client();
        door.script(
            "cut.takeover",
            DoorEffect::Reply(json!({"takeover":"in_progress","sessionRef":null,"code":null})),
        );
        let pending = || {
            DoorEffect::Reply(json!({"state":"sealed",
                "takeover":{"state":"in_progress","sessionRef":null,"code":null}}))
        };
        let mut receiver = f.receiver();
        for (check, seconds) in [1, 2, 4, 5, 5].into_iter().enumerate() {
            if check > 0 {
                door.script("cut.status", pending());
            }
            let delay = receiver.tick().await.unwrap();
            assert_eq!(delay, Some(Duration::from_secs(seconds)), "check {check}");
            let row = f.worker.row(&cut).await.unwrap();
            assert_eq!(row.step, Step::PickedUp);
            assert!(row.hold.is_none());
            tokio::time::advance(Duration::from_secs(seconds)).await;
        }

        // The count is not stored, so a restarted receiver checks soon again.
        door.script("cut.status", pending());
        let mut restarted = f.receiver();
        assert_eq!(
            restarted.tick().await.unwrap(),
            Some(Duration::from_secs(1))
        );

        // A finished takeover freezes the restore plan immediately and forgets the count.
        let plan_bytes = serde_json::to_vec(&RestorePlan {
            v: 1,
            agent_id: row.agent_id.clone(),
            pin_digest: None,
            participants: Vec::new(),
        })
        .unwrap();
        let plan_ref = plan_session_ref(&row.agent_id, source_cut);
        let plan_digest = sha256_hex(&plan_bytes);
        door.script(
            "cut.status",
            DoorEffect::Reply(json!({"state":"sealed",
                "takeover":{"state":"taken","sessionRef":null,"code":null}})),
        );
        door.script(
            "cut.read",
            DoorEffect::Reply(json!({
                "items": [{
                    "sessionRef": plan_ref,
                    "stream": "reserved:entorhinal",
                    "endOffset": plan_bytes.len(),
                    "digest": plan_digest,
                }],
                "author": "00000000000000000000000000000000",
            })),
        );
        let plan_hex: String = plan_bytes.iter().map(|b| format!("{b:02x}")).collect();
        door.script(
            "session.read",
            DoorEffect::Reply(json!({
                "sourceCutId": source_cut,
                "fromOffset": 0,
                "endOffset": plan_bytes.len(),
                "streamEnd": plan_bytes.len(),
                "digest": plan_digest,
                "bytes": plan_hex,
            })),
        );
        assert_eq!(restarted.tick().await.unwrap(), Some(Duration::ZERO));
        assert_eq!(restarted.takeover_polls, 0);
        let frozen = f.worker.row(&cut).await.unwrap();
        assert!(
            frozen.abort_requested.is_none(),
            "{:?}",
            frozen.abort_requested
        );
        assert!(frozen.plan["participants"].is_array(), "{}", frozen.plan);
        close(handler).await;
    }

    #[tokio::test(start_paused = true)]
    async fn receiver_held_on_the_hub_retries_as_soon_as_the_hub_is_ready() {
        use crate::hub_residence::move_wake_tests::{disconnect, reconnect};

        for restarted in [false, true] {
            let (f, handler) = published_move(json!([])).await;
            let cut = f.row.cut_id.clone();
            let residence = handler.residence().unwrap();
            let seen = disconnect(&residence);
            let mut driver = tokio::spawn(f.receiver().run());
            tokio::time::sleep(Duration::from_secs(600)).await;
            let row = f.worker.row(&cut).await.unwrap();
            assert_eq!(row.step, Step::PickedUp);
            assert_eq!(row.hold.as_ref().unwrap()["code"], "hub_not_ready");
            assert!(retry_in(&row) > 60_000, "{}", retry_in(&row));

            if restarted {
                // The hub is ready before the new receiver starts listening,
                // so only the saved deadline tells it that it was waiting.
                driver.abort();
                let _ = driver.await;
                reconnect(&residence, seen);
                driver = tokio::spawn(f.receiver().run());
            } else {
                reconnect(&residence, seen);
            }
            let ready = tokio::time::Instant::now();
            while f.worker.row(&cut).await.unwrap().step == Step::PickedUp {
                assert!(
                    ready.elapsed() < Duration::from_millis(500),
                    "still held with the hub ready (restarted: {restarted})"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(f.worker.row(&cut).await.unwrap().step, Step::Imported);
            driver.abort();
            let _ = driver.await;
            drop(residence);
            close(handler).await;
        }
    }

    #[test]
    fn receiver_progress_without_a_retry_streak_decodes_and_starts_one() {
        let mut row = Fixture::new(&plan(json!([]))).row.clone();
        row.attempts = 12;
        let mut progress: Progress = serde_json::from_value(json!({"retry_at_ms":5})).unwrap();
        assert!(json!(progress).get("retry_streak").is_none());
        let hold = |code: &str, detail| Failure::hold(code, detail);
        let mut retry =
            |failure: &Failure, cleanup| progress.retry(&mut row, failure, cleanup, 0).as_secs();
        let busy = hold("busy", json!({"module_id":"a","op":"agent_data.import"}));
        assert_eq!(retry(&busy, false), 1);
        assert_eq!(retry(&busy, false), 2);
        // Another module, operation, code or cleanup is another cause.
        for (failure, cleanup) in [
            (
                hold("busy", json!({"module_id":"b","op":"agent_data.import"})),
                false,
            ),
            (
                hold("busy", json!({"module_id":"b","op":"agent_data.diverged"})),
                false,
            ),
            (
                hold(
                    "unavailable",
                    json!({"module_id":"b","op":"agent_data.diverged"}),
                ),
                false,
            ),
            (
                hold(
                    "unavailable",
                    json!({"module_id":"b","op":"agent_data.diverged"}),
                ),
                true,
            ),
        ] {
            assert_eq!(retry(&failure, cleanup), 1);
            assert_eq!(retry(&failure, cleanup), 2);
        }
        assert_eq!(row.attempts, 22);
    }

    /// Wraps a `FakeParticipant` and refuses `agent_data.activate` with `busy`
    /// while `busy` is set, recording every activate attempt in order. A
    /// refused attempt never reaches `inner`, just as on the wire.
    struct GatedActivate {
        module: String,
        inner: Arc<FakeParticipant>,
        busy: Arc<std::sync::atomic::AtomicBool>,
        attempts: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl crate::log_client::LogTransport for GatedActivate {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
            if method == "agent_data.activate" {
                self.attempts.lock().unwrap().push(self.module.clone());
                if self.busy.load(Ordering::SeqCst) {
                    return Err(TransportError::Refusal {
                        code: "busy".into(),
                        detail: None,
                        message: Some("another participant is not live yet".into()),
                    });
                }
            }
            self.inner.call(method, params).await
        }
    }

    struct ActivationHarness {
        fixture: Fixture,
        plan: MoveRecord,
        row: AgentMove,
        progress: Progress,
        receiver: Receiver,
        prefrontal: Arc<FakeParticipant>,
        thalamus: Arc<FakeParticipant>,
        prefrontal_busy: Arc<std::sync::atomic::AtomicBool>,
        attempts: Arc<Mutex<Vec<String>>>,
    }

    fn gated_client(
        module: &str,
        inner: Arc<FakeParticipant>,
        busy: Arc<std::sync::atomic::AtomicBool>,
        attempts: Arc<Mutex<Vec<String>>>,
    ) -> ParticipantClient {
        ParticipantClient::new(&Participant {
            module_id: module.into(),
            transport: Arc::new(GatedActivate {
                module: module.into(),
                inner,
                busy,
                attempts,
            }),
        })
    }

    /// Two imported participants in the plan's alphabetical order (`prefrontal`
    /// first, `thalamus` second), with the row checkpointed at `Activating` and
    /// `prefrontal` refusing `activate` with `busy` until its flag is cleared.
    async fn imported_activation_harness() -> ActivationHarness {
        let plan = plan(json!([
            {"module_id":"prefrontal","refs":[{"ref_kind":"session","ref":"s-prefrontal"}],"external":[]},
            {"module_id":"thalamus","refs":[{"ref_kind":"session","ref":"s-thalamus"}],"external":[]}
        ]));
        assert_eq!(
            plan.participants
                .iter()
                .map(|p| p.module_id.as_str())
                .collect::<Vec<_>>(),
            ["prefrontal", "thalamus"]
        );
        let fixture = Fixture::new(&plan);
        let prefrontal = Arc::new(FakeParticipant::new(&["session"], Vec::new()));
        let thalamus = Arc::new(FakeParticipant::new(&["session"], Vec::new()));
        let prefrontal_busy = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let attempts = Arc::new(Mutex::new(Vec::new()));

        let mut receiver = fixture.receiver();
        receiver.clients.insert(
            "prefrontal".into(),
            gated_client(
                "prefrontal",
                prefrontal.clone(),
                prefrontal_busy.clone(),
                attempts.clone(),
            ),
        );
        receiver.clients.insert(
            "thalamus".into(),
            gated_client(
                "thalamus",
                thalamus.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                attempts.clone(),
            ),
        );
        let mut row = fixture.row.clone();
        let mut progress = Progress {
            hub_decision: Some(Decision::Activate),
            ..Default::default()
        };
        receiver
            .import_participants(&mut row, &plan, &mut progress)
            .await
            .unwrap_or_else(|error| {
                panic!("both participants import: {} {}", error.code, error.detail)
            });
        Receiver::step(&mut row, &mut progress, Step::Activating);
        receiver
            .save(&mut row, &progress)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "save Activating checkpoint: {} {}",
                    error.code, error.detail
                )
            });

        ActivationHarness {
            fixture,
            plan,
            row,
            progress,
            receiver,
            prefrontal,
            thalamus,
            prefrontal_busy,
            attempts,
        }
    }

    #[tokio::test]
    async fn receiver_activation_defers_busy_until_later_participant_activates() {
        let mut h = imported_activation_harness().await;
        let prefrontal_busy = h.prefrontal_busy.clone();
        h.thalamus.after("agent_data.activate", move || {
            prefrontal_busy.store(false, Ordering::SeqCst);
        });

        h.receiver
            .activate_participants(&mut h.row, &h.plan, &mut h.progress)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "prefrontal's busy refusal must be deferred until thalamus activates: {} {}",
                    error.code, error.detail
                )
            });

        assert_eq!(h.progress.hub_activated, ["thalamus", "prefrontal"]);
        assert!(h.progress.pending.is_none());
        assert_eq!(
            h.attempts.lock().unwrap().as_slice(),
            ["prefrontal", "thalamus", "prefrontal"]
        );
        let persisted = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
        assert_eq!(
            persisted.plan["_receiver"]["hub_activated"],
            json!(["thalamus", "prefrontal"])
        );
        assert!(persisted.plan["_receiver"]["pending"].is_null());
    }

    #[tokio::test]
    async fn receiver_activation_persistent_busy_returns_error_and_retry_skips_activated() {
        let mut h = imported_activation_harness().await;

        let error = h
            .receiver
            .activate_participants(&mut h.row, &h.plan, &mut h.progress)
            .await
            .expect_err("a persistent busy refusal returns once a pass makes no progress");
        assert_eq!(error.code, "busy");
        assert_eq!(error.detail["module_id"], "prefrontal");
        assert_eq!(error.action, Some(DriverAction::RetryLater));
        assert!(!error.violation);
        assert!(error.reason.is_none());
        assert_eq!(h.progress.hub_activated, ["thalamus"]);
        assert!(h.progress.pending.is_none());
        assert_eq!(
            h.attempts.lock().unwrap().as_slice(),
            ["prefrontal", "thalamus", "prefrontal"]
        );
        let persisted = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
        let persisted_progress: Progress =
            serde_json::from_value(persisted.plan["_receiver"].clone()).unwrap();
        assert_eq!(persisted_progress.hub_activated, ["thalamus"]);
        assert!(persisted_progress.pending.is_none());

        // A later turn with `prefrontal` still busy calls only `prefrontal`.
        let before_retry = h.attempts.lock().unwrap().len();
        let retry_error = h
            .receiver
            .activate_participants(&mut h.row, &h.plan, &mut h.progress)
            .await
            .expect_err("prefrontal is still busy");
        assert_eq!(retry_error.code, "busy");
        assert_eq!(retry_error.detail["module_id"], "prefrontal");
        assert_eq!(h.attempts.lock().unwrap()[before_retry..], ["prefrontal"]);

        // Once `prefrontal` is no longer busy, a retry finishes without
        // calling `thalamus` again.
        h.prefrontal_busy.store(false, Ordering::SeqCst);
        h.receiver
            .activate_participants(&mut h.row, &h.plan, &mut h.progress)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "prefrontal activates once it is no longer busy: {} {}",
                    error.code, error.detail
                )
            });
        assert_eq!(h.progress.hub_activated, ["thalamus", "prefrontal"]);
        assert_eq!(
            h.attempts.lock().unwrap()[before_retry + 1..],
            ["prefrontal"]
        );
    }

    #[tokio::test]
    async fn receiver_activation_terminal_or_unknown_refusal_stops_immediately() {
        for code in ["local_advanced", "digest_mismatch"] {
            let mut h = imported_activation_harness().await;
            h.prefrontal_busy.store(false, Ordering::SeqCst);
            h.prefrontal.script(
                "agent_data.activate",
                Effect::Refuse(Refusal {
                    code: code.into(),
                    detail: None,
                    message: Some(format!("{code} refusal")),
                }),
            );

            let error = h
                .receiver
                .activate_participants(&mut h.row, &h.plan, &mut h.progress)
                .await
                .expect_err("terminal refusal stops activation");
            assert_eq!(error.code, code, "{code}");
            assert_eq!(error.action, Some(DriverAction::TerminalForStep), "{code}");
            assert_eq!(error.reason, Some(MoveReason::ParticipantRefused), "{code}");
            assert_eq!(
                h.attempts.lock().unwrap().as_slice(),
                ["prefrontal"],
                "{code}: thalamus must not be activated after {code}"
            );
            assert!(h.progress.hub_activated.is_empty(), "{code}");
            assert!(h.progress.pending.is_none(), "{code}");
            let persisted = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
            assert!(persisted.plan["_receiver"]["pending"].is_null(), "{code}");
        }

        // An unknown outcome maps to code `unavailable` and `DriverAction::Retry`,
        // so checking only the driver action would wrongly defer it.
        let mut h = imported_activation_harness().await;
        h.prefrontal_busy.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            h.prefrontal.script(
                "agent_data.activate",
                Effect::LoseReply(TransportError::NoReply),
            );
        }

        let error = h
            .receiver
            .activate_participants(&mut h.row, &h.plan, &mut h.progress)
            .await
            .expect_err("an unknown activation outcome stops activation");
        assert_eq!(error.code, "unavailable");
        assert_eq!(error.action, Some(DriverAction::Retry));
        assert!(error.refusal.is_none());
        assert_eq!(
            h.attempts.lock().unwrap().as_slice(),
            ["prefrontal", "prefrontal"],
            "thalamus must not be activated after OutcomeUnknown"
        );
        assert!(h.progress.hub_activated.is_empty());
        let pending = h.progress.pending.as_ref().expect("pending call kept");
        assert_eq!(pending.module, "prefrontal");
        assert_eq!(pending.op, "agent_data.activate");
        let persisted = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
        assert_eq!(
            persisted.plan["_receiver"]["pending"]["module"],
            "prefrontal"
        );
        assert_eq!(
            persisted.plan["_receiver"]["pending"]["op"],
            "agent_data.activate"
        );
    }

    #[tokio::test]
    async fn receiver_activation_settle_pending_busy_lets_other_participants_activate() {
        let mut h = imported_activation_harness().await;
        // A crash after sending `prefrontal`'s activate but before recording
        // its outcome leaves `pending` pinned on restart.
        h.progress.pending = Some(PendingCall {
            module: "prefrontal".into(),
            op: "agent_data.activate".into(),
        });
        h.receiver
            .save(&mut h.row, &h.progress)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "persist pending activation: {} {}",
                    error.code, error.detail
                )
            });

        let prefrontal_busy = h.prefrontal_busy.clone();
        h.thalamus.after("agent_data.activate", move || {
            prefrontal_busy.store(false, Ordering::SeqCst);
        });

        // Reopen the receiver and reload persisted progress, as after restart.
        let mut restarted = h.fixture.receiver();
        restarted.clients.insert(
            "prefrontal".into(),
            gated_client(
                "prefrontal",
                h.prefrontal.clone(),
                h.prefrontal_busy.clone(),
                h.attempts.clone(),
            ),
        );
        restarted.clients.insert(
            "thalamus".into(),
            gated_client(
                "thalamus",
                h.thalamus.clone(),
                Arc::new(std::sync::atomic::AtomicBool::new(false)),
                h.attempts.clone(),
            ),
        );
        let mut restored_row = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
        let mut restored_progress: Progress =
            serde_json::from_value(restored_row.plan["_receiver"].clone()).unwrap();
        assert_eq!(
            restored_progress
                .pending
                .as_ref()
                .map(|p| p.module.as_str()),
            Some("prefrontal")
        );

        restarted
            .activate_participants(&mut restored_row, &h.plan, &mut restored_progress)
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "a busy refusal during settle_pending must not starve thalamus: {} {}",
                    error.code, error.detail
                )
            });

        assert_eq!(restored_progress.hub_activated, ["thalamus", "prefrontal"]);
        assert!(restored_progress.pending.is_none());
        // One activate from `settle_pending`, then `prefrontal` deferred in
        // pass 1, `thalamus` activating, and `prefrontal` succeeding in pass 2.
        assert_eq!(
            h.attempts.lock().unwrap().as_slice(),
            ["prefrontal", "prefrontal", "thalamus", "prefrontal"]
        );
        let persisted = h.fixture.worker.row(&h.row.cut_id).await.unwrap();
        assert!(persisted.plan["_receiver"]["pending"].is_null());
        assert_eq!(
            persisted.plan["_receiver"]["hub_activated"],
            json!(["thalamus", "prefrontal"])
        );
    }
}
