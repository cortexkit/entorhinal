//! Restartable source half of the move protocol. Recovery uses the participant
//! and ref set recorded at admission, never a fresh daemon discovery result.

use crate::{
    archive_ops::{label_participants, Formats},
    door_client::{
        ArchiveLabel, ArchiveTicket, ArchiveWriteState, CutItem, CutRequest as DoorCut, DoorError,
        HandoffState, HubStatusReply, ReleaseOutcome, SealArchive, SealRequest, SealState,
        StatusReply,
    },
    hub_moves::{self, SeenMove, State as HubState},
    hub_residence::{MovePosition, MoveTransfer, Residence},
    move_driver::{
        backoff, digest_reason, hold_module, participant_action, retry_wait, skipped_streams,
        HoldLog, HubReady, PeerRefusal, RefusalLog, SkippedStreams, Worker, POLL,
    },
    participant_client::{
        AgentRef, ClientError, CutRequest, ParticipantClient, Refs, ReleaseRequest,
    },
    participant_discovery::Participant,
    session_move::restore_plan::{PLAN_FORMAT, PLAN_KIND},
    HandlerError,
};
use cortexkit_role_agent_data::{
    errors::{codes::BUSY, DriverAction},
    prepare::PreparedItem,
    refs::CutId,
    release::ArchiveId,
};
use entorhinal_core::{
    agent_waiting::CarriedStream as WaitingStream,
    move_record::{
        self as wire, ExternalRef, MoveParticipant, MoveReason, MoveRecord,
        MoveRecordState as State,
    },
    move_store::{AgentMove, MoveKind, MoveStep as Step},
    session_carry::is_binding_ref_kind,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

pub(super) mod keep_copy;
mod seal_owner;

#[derive(Clone, Default, Serialize, Deserialize)]
struct Progress {
    #[serde(default)]
    aborted: Vec<String>,
    #[serde(default)]
    prepared: bool,
    #[serde(default)]
    items: Vec<CutItem>,
    /// Once the receiver has staged an optional plan, it cannot change which
    /// participants the source must leave untouched, even across a restart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skipped: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    skipped_streams: SkippedStreams,
    #[serde(default)]
    errors: Vec<Value>,
    #[serde(default)]
    pending: Option<PendingCall>,
    #[serde(default)]
    retry_at_ms: i64,
    /// A forward retry must not delay a newly requested abort.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retry_is_cleanup: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_streak: Option<RetryStreak>,
    #[serde(default)]
    seal_state: Option<SealState>,
    #[serde(default)]
    handoff_state: Option<HandoffState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release_holder_box: Option<String>,
    #[serde(default)]
    enforced: BTreeMap<String, bool>,
    #[serde(default)]
    contract_violation: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    published_at_ms: Option<i64>,
    /// The refusal code the door gave for this cut's `cut.seal`, recorded when
    /// the refusal happened. A refused seal created no cut at the door, so
    /// cleanup must neither re-send the seal (the door would refuse it again,
    /// forever) nor abort a cut the door never held. A lost seal reply leaves
    /// this unset: the door may hold the cut, so cleanup re-seals and aborts.
    /// Optional and absent by default, so rows written before this field
    /// existed still decode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal_refused: Option<String>,
    /// A failed hub upload cannot be restarted by replaying the seal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    terminal_hub_seal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed_cut: Option<crate::door_client::SealedCut>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    handing: Option<(SeenMove, MoveTransfer)>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    publish_started: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    exports_with_items: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive_writer_ep: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_step: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keep_copy: Option<keep_copy::Recovery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seal_owner: Option<seal_owner::Owner>,
}

impl Progress {
    fn participant_succeeded(&mut self, op: &str, module_id: &str) {
        // Preparing and exporting replay earlier calls. Only success of the
        // outstanding call clears its failures; earlier replies are replays.
        if self
            .retry_streak
            .as_ref()
            .is_some_and(|streak| streak.matches(op, Some(module_id)))
        {
            self.retry_streak = None;
            self.retry_at_ms = 0;
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct RetryStreak {
    op: String,
    module_id: Option<String>,
    failures: i64,
    /// The last failure's code. Rows written before this field existed decode
    /// as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<String>,
}

impl RetryStreak {
    fn matches(&self, op: &str, module_id: Option<&str>) -> bool {
        self.op == op && self.module_id.as_deref() == module_id
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingCall {
    module_id: String,
    op: String,
}

enum ReleaseDestination<'a> {
    Computer { skipped: &'a [String] },
    Archive(ArchiveId),
}

#[derive(Clone, Serialize, Deserialize)]
struct Plan {
    agent_id: String,
    from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    to: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peer_label: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    part_display_names: BTreeMap<String, String>,
    claim_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hub_gen: Option<i64>,
    participants: Vec<MoveParticipant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pin_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<ArchiveLabel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    formats: Option<Formats>,
    /// The admitted writes, kept apart from the prepared formats in `formats`
    /// so a retry validates against the same declarations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    archive_writes: Option<Formats>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    archive_reads: BTreeMap<String, Vec<String>>,
    #[serde(
        default,
        rename = "_archive_wait",
        skip_serializing_if = "Option::is_none"
    )]
    archive_wait: Option<Value>,
    /// Each module whose data was still waiting on this computer when the
    /// move was admitted, with the waiting row's cut and streams. The source
    /// seals those streams instead of asking the module to export.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    carried: BTreeMap<String, CarriedData>,
    /// The modules the person was told would wait on the destination. A
    /// destination that lacks another module stops the move before the seal.
    /// Absent on rows admitted before this was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    approved_waiting: Option<Vec<String>>,
    /// The modules whose `prepare` takes `others`, as their descriptions said
    /// at admission. Kept here and not on `participants`, which goes into the
    /// shared move record that older computers decode strictly.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    prepare_others: BTreeSet<String>,
    /// Receiver formats captured at admission, not shared in the hub record.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    prepare_receiver_reads: BTreeMap<String, Vec<String>>,
    /// The hub move record's `waiting` list, decided just before the seal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    waiting: Vec<String>,
    #[serde(default, rename = "_source")]
    source: Progress,
}

/// One carried module's waiting data, as its waiting row recorded it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CarriedData {
    pub(crate) cut_id: String,
    pub(crate) streams: Vec<WaitingStream>,
}

/// The sealed cut item for one carried stream. Its writer label is the
/// owning module's, as when the module first exported it.
fn carried_item(module: &str, stream: &WaitingStream) -> CutItem {
    CutItem {
        session_ref: stream.session_ref.clone(),
        stream: format!("reserved:{module}"),
        end_offset: stream.end,
        digest: stream.digest.clone(),
        floor: None,
    }
}

impl Plan {
    fn confirm_archive_formats(
        &mut self,
        participant: &MoveParticipant,
        items: &[PreparedItem],
    ) -> Result<(), Failure> {
        let module = &participant.module_id;
        let unconfirmed = |kind: &str| {
            let mut failure = Failure::new("agent_data.prepare", "archive_format_unconfirmed");
            failure.detail = json!({"module_id":module,"ref_kind":kind});
            failure
        };
        let writes = self.archive_writes.as_ref().or(self.formats.as_ref());
        let declared = |kind: &str| writes?.get(module)?.get(kind).map(String::as_str);
        for reference in &participant.refs {
            if declared(&reference.ref_kind).is_none() {
                return Err(unconfirmed(&reference.ref_kind));
            }
        }

        let mut prepared = BTreeMap::new();
        for item in items {
            let kind = item.ref_kind.as_str();
            let format = item.format.as_str();
            if module == "entorhinal" {
                let expected = if kind == PLAN_KIND {
                    Some(PLAN_FORMAT)
                } else {
                    declared(kind)
                };
                if expected != Some(format) {
                    return Err(unconfirmed(kind));
                }
                continue;
            }
            if declared(kind) != Some(format)
                && !self
                    .archive_reads
                    .get(module)
                    .is_some_and(|reads| reads.contains(&item.format))
            {
                return Err(unconfirmed(kind));
            }
            if prepared
                .insert(kind, format)
                .is_some_and(|previous| previous != format)
            {
                return Err(unconfirmed(kind));
            }
        }

        if !prepared.is_empty() {
            let formats = self.formats.get_or_insert_with(BTreeMap::new);
            formats.entry(module.clone()).or_default().extend(
                prepared
                    .into_iter()
                    .map(|(kind, format)| (kind.to_owned(), format.to_owned())),
            );
            if let Some(label) = &mut self.label {
                label.participants = label_participants(&self.participants, formats);
            }
        }
        Ok(())
    }

    fn hub_record(&self, cut: &str) -> Result<hub_moves::Move, Failure> {
        Ok(hub_moves::Move::published(
            &self.record(cut),
            self.hub_gen.ok_or_else(state_conflict)?,
            self.source.sealed_cut.clone().ok_or_else(state_conflict)?,
        ))
    }
    fn record(&self, cut: &str) -> MoveRecord {
        MoveRecord {
            v: 1,
            cut_id: cut.into(),
            agent_id: self.agent_id.clone(),
            from: self.from.clone(),
            to: self.to.clone(),
            claim_version: self.claim_version,
            participants: self.participants.clone(),
            pin_digest: self.pin_digest.clone(),
            state: State::Published,
            skipped: Vec::new(),
            waiting: self.waiting.clone(),
            reason: None,
            detail: None,
        }
    }
}

fn archive_step(row: &AgentMove, plan: &Plan, error: Option<&Failure>) -> &'static str {
    match row.step {
        Step::WaitingForTurn => "waiting_for_turn",
        Step::Preparing if error.map_or(plan.source.prepared, |e| e.op == "agent_data.export") => {
            "saving"
        }
        Step::Preparing => "freezing",
        Step::Exported => "sealing",
        Step::Sealed => "writing",
        Step::Written
            if row.claim_take_body.is_some() || error.is_some_and(|e| e.op == "archive.swap") =>
        {
            "moving_location"
        }
        Step::Written => "written",
        _ => "releasing",
    }
}

fn state_conflict() -> Failure {
    hub_failure(hub_moves::conflict())
}

fn record_unavailable() -> Failure {
    let mut failure = Failure::new("hub.move", "unavailable");
    failure.diagnostic = true;
    failure
}

fn hub_failure(error: HandlerError) -> Failure {
    let mut failure = Failure::new("hub.move", &error.code);
    if error.code == "participant_unavailable_on_target" {
        failure.refuse(Some(error.message.clone()));
    }
    failure.detail = error
        .detail
        .unwrap_or_else(|| json!({"message":error.message}));
    failure.diagnostic = error.code != "record_too_large";
    failure
}

struct Failure {
    code: String,
    detail: Value,
    op: String,
    module: Option<String>,
    diagnostic: bool,
    unknown: bool,
    malformed_reply: bool,
    contract_violation: bool,
    terminal_hub_seal: bool,
    /// Set when the door or a participant answered with a refusal (or a
    /// terminal seal state), as opposed to a lost reply or a local store or
    /// record error. Boxed to keep `Result<_, Failure>` small.
    refusal: Option<Box<PeerRefusal>>,
}

impl Failure {
    fn new(op: &str, code: &str) -> Self {
        Self {
            code: code.into(),
            detail: Value::Null,
            op: op.into(),
            module: None,
            diagnostic: false,
            unknown: false,
            malformed_reply: false,
            contract_violation: false,
            terminal_hub_seal: false,
            refusal: None,
        }
    }
    fn participant(op: &str, module: &str, error: ClientError) -> Self {
        let malformed_reply = matches!(error, ClientError::InvalidReply(_));
        let (code, detail, unknown, contract_violation, message) = match error {
            ClientError::Refused(r) => (
                r.code,
                r.detail.unwrap_or(Value::Null),
                false,
                false,
                r.message,
            ),
            ClientError::ContractViolation {
                code,
                detail,
                message,
                ..
            } => (code, detail.unwrap_or(Value::Null), false, true, message),
            ClientError::OutcomeUnknown => ("unavailable".into(), Value::Null, true, false, None),
            ClientError::InvalidReply(detail) => {
                ("unavailable".into(), json!(detail), true, false, None)
            }
        };
        Self {
            code,
            detail,
            op: op.into(),
            module: Some(module.into()),
            diagnostic: false,
            refusal: (!unknown).then(|| {
                Box::new(PeerRefusal {
                    message,
                    detail: None,
                    op: None,
                })
            }),
            unknown,
            malformed_reply,
            contract_violation,
            terminal_hub_seal: false,
        }
    }
    fn door(op: &str, error: DoorError) -> Self {
        let mut failure = Self::new(op, error.code());
        match error {
            DoorError::Refused {
                detail, message, ..
            } => {
                failure.detail = detail.unwrap_or(Value::Null);
                failure.refuse(message);
            }
            DoorError::OutcomeUnknown => {
                failure.code = "unavailable".into();
                failure.unknown = true;
            }
            DoorError::InvalidReply(_) => {
                failure.code = "unavailable".into();
                failure.unknown = true;
                failure.malformed_reply = true;
            }
        }
        failure
    }
    fn hub_seal(op: &str, error: DoorError) -> Self {
        let mut failure = Self::door(op, error);
        failure.terminal_hub_seal =
            matches!(failure.code.as_str(), "cut_store_full" | "key_unavailable");
        failure
    }
    fn refuse(&mut self, message: Option<String>) {
        self.refusal = Some(Box::new(PeerRefusal {
            message,
            detail: None,
            op: None,
        }));
    }
    fn refused(&self) -> bool {
        self.refusal.is_some()
    }
    fn message(&self) -> Option<&str> {
        self.refusal.as_ref().and_then(|r| r.message.as_deref())
    }
    fn hold_with_message(&self, mut hold: Value) -> Value {
        if self.code == "participant_unavailable_on_target" {
            hold["message"] = json!(self.message());
            hold["causes"] = self.detail["causes"].clone();
            return hold;
        }
        if let Some(message) = self
            .refusal
            .as_deref()
            .filter(|_| self.module.is_some())
            .and_then(PeerRefusal::hold_message)
        {
            hold["message"] = json!(message);
        }
        hold
    }
    fn detail(&self) -> Value {
        let mut detail = json!({"op":self.op,"code":self.code,"detail":self.detail,
            "contract_violation":self.contract_violation});
        if let Some(module) = &self.module {
            detail["module_id"] = json!(module);
        }
        if let Some(message) = self.message() {
            detail["message"] = json!(message);
        }
        if let Some(reason) = digest_reason(&self.code, Some(&self.detail)) {
            detail["reason"] = json!(reason);
        }
        detail
    }
    /// The detail stored for a failed archive save. It is the peer's own
    /// detail; a message from the door is added as `message`, because nothing
    /// else in the stored row keeps it.
    fn archive_detail(&self) -> Value {
        let Some(message) = self.message().filter(|_| self.module.is_none()) else {
            return self.detail.clone();
        };
        let mut detail = match &self.detail {
            Value::Null => json!({}),
            Value::Object(_) => self.detail.clone(),
            other => json!({"detail":other}),
        };
        detail["message"] = json!(message);
        detail
    }
    fn action(&self) -> Option<DriverAction> {
        if self.op == "route.open" {
            // No participant answered, so there is no participant refusal to map to a
            // driver action: retry.
            return Some(DriverAction::Retry);
        }
        self.module
            .as_ref()
            .and_then(|_| participant_action(&self.op, &self.code))
    }
    fn retryable(&self) -> bool {
        !self.contract_violation
            && !self.terminal_hub_seal
            && if self.module.is_some() {
                matches!(
                    self.action(),
                    Some(DriverAction::RetryWithinStep | DriverAction::Retry)
                )
            } else {
                matches!(
                    self.code.as_str(),
                    "cut_not_ready"
                        | "unavailable"
                        | "handoff_not_covered"
                        | "cut_store_full"
                        | "hub_unavailable"
                )
            }
    }

    fn archive_retryable(&self, busy_retry: bool) -> bool {
        if self.op == "cut.status" {
            // A poll refusal is not a failed save job. Engram only proves the
            // accepted cut is gone when it explicitly returns not_found.
            return self.code != "not_found";
        }
        if self.contract_violation || self.malformed_reply {
            return false;
        }
        self.unknown
            || self.op == "store"
            || (self.op == "archive.swap"
                && !matches!(
                    self.code.as_str(),
                    "location_moved" | "membership_changed" | "record_invalid"
                ))
            || if self.module.is_some() {
                match self.action() {
                    Some(DriverAction::Retry | DriverAction::RetryWithinStep) => true,
                    Some(DriverAction::RetryLater) if self.archive_prepare_busy() => busy_retry,
                    Some(DriverAction::RetryLater) => true,
                    _ => false,
                }
            } else {
                self.refused()
                    && matches!(self.code.as_str(), "cut_not_ready" | "archive_not_written")
                    && self.op != "archive.write"
            }
    }

    fn archive_prepare_busy(&self) -> bool {
        self.op == "agent_data.prepare" && self.code == BUSY
    }

    fn pending_outcome(&self, kind: Option<MoveKind>) -> bool {
        // A malformed archive reply still means the call finished. The
        // participant can be aborted without replaying the broken reply.
        self.unknown && !(kind == Some(MoveKind::Archive) && self.malformed_reply)
    }
}
impl From<HandlerError> for Failure {
    fn from(e: HandlerError) -> Self {
        let mut failure = Self::new("store", &e.code);
        failure.detail = json!(e.message);
        failure.diagnostic = true;
        failure
    }
}
pub(crate) struct Source {
    worker: Worker,
    cut: String,
    clients: BTreeMap<String, ParticipantClient>,
    resumed: bool,
    last_poll: Option<tokio::time::Instant>,
    abort_held: bool,
    refusals: RefusalLog,
    holds: HoldLog,
    hub_ready: HubReady,
}

impl Source {
    pub(crate) fn new(worker: Worker, cut: String) -> Self {
        Self {
            worker,
            cut,
            clients: BTreeMap::new(),
            resumed: false,
            last_poll: None,
            abort_held: false,
            refusals: RefusalLog::default(),
            holds: HoldLog::default(),
            hub_ready: HubReady::default(),
        }
    }

    /// Resume participant aborts after an operator repairs corrupted undo bytes.
    /// A digest refusal pauses cleanup for this driver instance; restarting
    /// retries once, then pauses again if the participant still refuses.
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
            tokio::select! {
                _ = tokio::time::sleep(delay) => {},
                _ = signals.notified() => {},
            }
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

    async fn save(&self, row: &mut AgentMove, plan: &Plan, clear: bool) -> Result<(), Failure> {
        row.plan =
            serde_json::to_value(plan).map_err(|_| Failure::new("plan.save", "plan_malformed"))?;
        if plan.hub_gen.is_some() && row.step == Step::Released && plan.source.keep_copy.is_none() {
            // The receiver releases the hub objects; the source still has a
            // local reservation. Queue its release with the terminal checkpoint
            // so a restart cannot miss it. The store preserves any prior outcome.
            row.plan["_cut_release"] = json!({"state":"pending","attempts":0,"retry_at_ms":0});
        }
        self.worker.save(row, clear).await?;
        Ok(())
    }

    /// Drop the retry deadline of a move that was waiting for the hub once the
    /// hub is ready again. The deadline is saved as cleared, so a step that
    /// succeeds without a checkpoint of its own does not wait for it later.
    async fn skip_hub_wait(&mut self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        let code = plan
            .source
            .retry_streak
            .as_ref()
            .and_then(|streak| streak.code.as_deref())
            .or_else(|| row.hold.as_ref().and_then(|hold| hold["code"].as_str()));
        if self.hub_ready.ends_wait(&self.worker, code) && plan.source.retry_at_ms != 0 {
            plan.source.retry_at_ms = 0;
            plan.source.retry_streak = None;
            self.save(row, plan, false).await?;
        }
        Ok(())
    }

    fn change_step(row: &mut AgentMove, plan: &mut Plan, step: Step) {
        row.step = step;
        row.attempts = 0;
        row.hold = None;
        plan.source.retry_at_ms = 0;
        plan.source.retry_is_cleanup = false;
        plan.source.retry_streak = None;
    }

    pub(crate) async fn tick(&mut self) -> Result<Option<Duration>, HandlerError> {
        let mut row = self.worker.row(&self.cut).await?;
        if row.step.is_terminal() {
            return Ok(None);
        }
        let mut plan: Plan = serde_json::from_value(row.plan.clone())
            .map_err(|e| HandlerError::new("plan_malformed", e.to_string()))?;
        if plan.hub_gen.is_none() {
            return Err(HandlerError::new(
                "plan_malformed",
                "hub move generation is missing",
            ));
        }
        // Poll the shared move record even during a long backoff. Reads that
        // fail signature, author, or persisted-plan checks cannot advance the row.
        let archive = row.kind == Some(MoveKind::Archive);
        let watching =
            !archive && matches!(row.step, Step::Sealed | Step::Published | Step::Releasing);
        let poll =
            !archive && (watching || self.last_poll.is_none_or(|last| last.elapsed() >= POLL));
        let mut hub_seen = None;
        let observed = if poll {
            self.last_poll = Some(tokio::time::Instant::now());
            let read = self.read_hub_move(&plan).await.map(|seen| {
                hub_seen = seen;
                hub_seen
                    .as_ref()
                    .map(|seen| (seen.body.participant_plan(), seen.revision))
            });
            match read {
                Ok(record) => record,
                Err(error) => {
                    let aborting = row.abort_requested.is_some() && row.step != Step::Releasing;
                    return self.failed(&mut row, &mut plan, error, aborting).await;
                }
            }
        } else {
            None
        };
        if let Some((record, version)) = observed.as_ref().filter(|_| watching) {
            row.record_version = *version as i64;
            if matches!(
                record.state,
                State::Staged | State::Claimed | State::Activated | State::Released
            ) && plan.source.skipped.is_none()
                && plan.participants.iter().any(|p| p.optional)
            {
                plan.source.skipped_streams = skipped_streams(&plan.source.items, &record.skipped);
                plan.source.skipped = Some(record.skipped.clone());
                self.save(&mut row, &plan, false)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
            }
            if record.state == State::Aborted && row.step != Step::Releasing {
                let reason = record.reason.clone().map(String::from);
                if row.reason != reason || row.abort_requested.is_none() {
                    row.detail = record.detail.clone();
                }
                row.reason = reason;
                row.abort_requested = Some(json!({"reason":row.reason,"detail":row.detail}));
                self.save(&mut row, &plan, false)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
            } else if record.state != State::Published
                && row.abort_requested.is_some()
                && !hub_seen
                    .as_ref()
                    .is_some_and(|seen| seen.body.state == HubState::Staged)
            {
                self.refuse_abort(&mut row, &plan, record.state).await?;
            }
            if record.state == State::Activated && row.step != Step::Releasing {
                Self::change_step(&mut row, &mut plan, Step::Releasing);
                self.save(&mut row, &plan, true)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
                self.holds.cleared(&row);
            }
        }
        if plan.source.contract_violation.is_some() {
            if observed
                .as_ref()
                .is_some_and(|(record, _)| record.state == State::Released)
            {
                self.forget_carried(&row, &plan)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
                Self::change_step(&mut row, &mut plan, Step::Released);
                self.save(&mut row, &plan, true)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
                self.holds.cleared(&row);
                return Ok(None);
            }
            return Ok(Some(POLL));
        }
        if self.abort_held {
            return Ok(Some(POLL));
        }
        self.skip_hub_wait(&mut row, &mut plan)
            .await
            .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
        let aborting = row.abort_requested.is_some()
            && if archive {
                row.before_boundary()
            } else {
                row.step != Step::Releasing
            };
        let now = (self.worker.clock)();
        if !aborting || plan.source.retry_is_cleanup {
            if let Some(remaining) = retry_wait(now, plan.source.retry_at_ms) {
                return Ok(Some(remaining.min(POLL)));
            }
        }
        let result = if aborting {
            self.cleanup(&mut row, &mut plan, observed, hub_seen.as_ref())
                .await
        } else {
            self.advance(&mut row, &mut plan, observed, hub_seen.as_ref())
                .await
        };
        match result {
            Ok(delay) => {
                if row.hold.is_none() {
                    self.holds.cleared(&row);
                }
                Ok(if row.step.is_terminal() {
                    None
                } else {
                    Some(delay)
                })
            }
            Err(error) => self.failed(&mut row, &mut plan, error, aborting).await,
        }
    }

    async fn failed(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        error: Failure,
        aborting: bool,
    ) -> Result<Option<Duration>, HandlerError> {
        if row.kind.is_none() && error.code == "move_state_conflict" && !error.terminal_hub_seal {
            // An inconsistent move/residence pair cannot authorize an abort or a handover.
            let detail = error.detail();
            plan.source.contract_violation = Some(detail.clone());
            row.hold = Some(error.hold_with_message(detail.clone()));
            self.log_hold(row, &error);
            row.detail = Some(detail);
            self.save(row, plan, false)
                .await
                .map_err(|failure| HandlerError::new(&failure.code, failure.detail.to_string()))?;
            return Ok(Some(POLL));
        }
        let busy_retry = !error.contract_violation
            && error.action() == Some(DriverAction::RetryLater)
            && error.op == "agent_data.prepare"
            && row.attempts < 8;
        if row.kind == Some(MoveKind::Archive) {
            return self
                .archive_failed(row, plan, error, aborting, busy_retry)
                .await;
        }
        let cleanup = row.abort_requested.is_some();
        if !error.contract_violation
            && error.op == "agent_data.abort"
            && error.action() == Some(DriverAction::RetryAfterOperator)
        {
            self.abort_held = true;
            let mut detail = error.detail();
            detail["state"] = json!("stuck");
            detail["step"] = json!(row.step);
            detail["move_error"] = json!(true);
            row.detail = Some(detail.clone());
            row.hold = Some(error.hold_with_message(detail));
            self.log_hold(row, &error);
            plan.source.retry_at_ms = 0;
            self.save(row, plan, false)
                .await
                .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
            return Ok(Some(POLL));
        }
        let unknown_action = error.module.is_some() && error.action().is_none();
        if error.contract_violation || unknown_action {
            let detail = error.detail();
            if !plan.source.errors.contains(&detail) {
                plan.source.errors.push(detail.clone());
            }
            if unknown_action || cleanup || row.step == Step::Releasing {
                // Unknown actions cannot be executed safely. Release cannot be
                // rolled back, and cleanup cannot trust a broken contract.
                // Stop calls durably rather than retrying in either case.
                plan.source.contract_violation = Some(detail.clone());
                row.detail = Some(detail.clone());
                row.hold = Some(error.hold_with_message(detail));
                self.log_hold(row, &error);
                plan.source.retry_at_ms = 0;
                self.save(row, plan, false)
                    .await
                    .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
                return Ok(Some(POLL));
            }
        }
        let retry = !error.contract_violation
            && (error.diagnostic
                || error.unknown
                || error.retryable()
                || busy_retry
                || cleanup
                || row.step == Step::Releasing);
        if error.diagnostic {
            let diagnostic = json!({"code":error.code,"op":error.op});
            if !plan.source.errors.contains(&diagnostic) {
                plan.source.errors.push(diagnostic);
            }
        }
        if retry {
            // A forward call can pick up an operator request while saving its
            // result. Backoff belongs to the path that ran.
            let delay = self.retry(row, plan, aborting, Some(&error));
            row.hold = Some(error.hold_with_message(
                json!({"code":error.code,"module_id":error.module,"op":error.op,
                "move_error":row.step == Step::Releasing && !error.retryable()}),
            ));
            self.log_hold(row, &error);
            self.save(row, plan, false)
                .await
                .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
            Ok(Some(delay.min(POLL)))
        } else {
            if error.refused() {
                self.refusals.note(
                    &self.cut,
                    error.module.as_deref().unwrap_or("engram"),
                    &error.op,
                    &error.code,
                    error.message(),
                );
            }
            let reason = if error.terminal_hub_seal {
                plan.source.terminal_hub_seal = true;
                MoveReason::from(error.code.clone())
            } else if error.op.starts_with("cut.") {
                MoveReason::DoorRefused
            } else if matches!(error.code.as_str(), "move_too_large" | "record_too_large") {
                MoveReason::MoveTooLarge
            } else if matches!(
                error.code.as_str(),
                "participant_unavailable_on_target" | "agent_data_waiting" | "waiting_changed"
            ) {
                MoveReason::Other(error.code.clone())
            } else if error.code == "inbox_full" {
                MoveReason::ReceiverInboxFull
            } else {
                MoveReason::ParticipantRefused
            };
            let reason = String::from(reason);
            // Only a seal refused before the door ever reported the cut proves
            // the door holds nothing; once the step is sealed the door
            // published the cut, whatever a later replay answers.
            if error.op == "cut.seal" && error.refused() && row.step == Step::Exported {
                plan.source.seal_refused = Some(error.code.clone());
            }
            let detail = error.detail();
            let detail = if error.terminal_hub_seal {
                wire::bounded_detail(&detail)
            } else {
                detail
            };
            row.abort_requested = Some(json!({"reason":reason,"detail":detail}));
            row.reason = Some(reason);
            row.detail = Some(detail);
            self.save(row, plan, false)
                .await
                .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
            Ok(Some(Duration::ZERO))
        }
    }

    fn log_hold(&mut self, row: &AgentMove, error: &Failure) {
        self.holds.held(
            row,
            &error.op,
            hold_module(&error.op, error.module.as_deref()),
            &error.code,
            error.message(),
            &error.detail,
        );
    }

    async fn archive_failed(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        error: Failure,
        aborting: bool,
        busy_retry: bool,
    ) -> Result<Option<Duration>, HandlerError> {
        // After sending a swap, an ambiguous error is not permission to undo
        // the participants. Only a proven loss can still enter cleanup.
        let swap_unsettled = row.claim_take_body.is_some()
            && !matches!(error.code.as_str(), "location_moved" | "membership_changed");
        let delay = if aborting
            || !row.before_boundary()
            || swap_unsettled
            || error.archive_retryable(busy_retry)
        {
            if error.op == "cut.status" {
                row.hold = Some(json!({"code":error.code,"op":error.op}));
            }
            let delay = self.retry(row, plan, aborting, Some(&error));
            self.log_hold(row, &error);
            delay
        } else {
            if error.refused() {
                self.refusals.note(
                    &self.cut,
                    error.module.as_deref().unwrap_or("engram"),
                    &error.op,
                    &error.code,
                    error.message(),
                );
            }
            if error.op == "cut.seal" && error.refused() && row.step == Step::Exported {
                plan.source.seal_refused = Some(error.code.clone());
                row.protection_ticket = None;
            }
            let code = if error.malformed_reply {
                if error.module.is_some() {
                    "participant_protocol"
                } else {
                    "door_protocol"
                }
            } else if error.archive_prepare_busy() && !error.contract_violation {
                "agent_busy"
            } else {
                &error.code
            };
            row.abort_requested = Some(json!({"reason":code,"detail":error.archive_detail()}));
            plan.source.failed_step = Some(archive_step(row, plan, Some(&error)).into());
            Duration::ZERO
        };
        self.save(row, plan, false)
            .await
            .map_err(|f| HandlerError::new(&f.code, f.detail.to_string()))?;
        Ok(Some(delay.min(POLL)))
    }

    fn retry(
        &self,
        row: &mut AgentMove,
        plan: &mut Plan,
        cleanup: bool,
        failure: Option<&Failure>,
    ) -> Duration {
        // Keep the served retry tally and the bounded prepare-busy budget
        // separate from the backoff for one call.
        row.attempts = row.attempts.saturating_add(1);
        plan.source.retry_streak = failure.map(|failure| RetryStreak {
            op: failure.op.clone(),
            module_id: failure.module.clone(),
            failures: plan
                .source
                .retry_streak
                .as_ref()
                .filter(|streak| {
                    cleanup == plan.source.retry_is_cleanup
                        && streak.matches(&failure.op, failure.module.as_deref())
                })
                .map_or(1, |streak| streak.failures.saturating_add(1)),
            code: Some(failure.code.clone()),
        });
        // Waiting for an archive write to finish is polling, not a failure.
        let delay = backoff(
            plan.source
                .retry_streak
                .as_ref()
                .map_or(row.attempts, |streak| streak.failures),
        );
        plan.source.retry_at_ms = (self.worker.clock)().saturating_add(delay.as_millis() as i64);
        plan.source.retry_is_cleanup = cleanup;
        delay
    }

    async fn client(
        &mut self,
        progress: &mut Progress,
        module: &str,
    ) -> Result<ParticipantClient, Failure> {
        if let Some(client) = self.clients.get(module) {
            return Ok(client.clone());
        }
        let transport = self
            .worker
            .discovery
            .open_participant(module)
            .await
            .map_err(|e| {
                let mut failure = Failure::new("route.open", "unavailable");
                failure.module = Some(module.into());
                failure.detail = json!({"error":format!("{e:?}")});
                failure
            })?;
        progress.participant_succeeded("route.open", module);
        let client = ParticipantClient::new(&Participant {
            module_id: module.into(),
            transport,
        });
        self.clients.insert(module.into(), client.clone());
        Ok(client)
    }

    fn request(&self, participant: &MoveParticipant) -> Result<CutRequest, Failure> {
        Ok(CutRequest::new(
            Refs::new(
                participant
                    .refs
                    .iter()
                    .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
                    .collect(),
            )
            .map_err(|_| Failure::new("plan.read", "invalid_refs"))?,
            CutId::new(self.cut.clone())
                .map_err(|_| Failure::new("plan.read", "invalid_cut_id"))?,
        ))
    }

    /// The `prepare` request for `participant`. A module that asked for it at
    /// admission also gets the rest of the cut in `others`, always, even when
    /// nothing else is in it, so it can tell an incomplete cut from an older
    /// entorhinal. References to whole-agent and entorhinal-owned data are left
    /// out: they say nothing about which pieces of a chat the cut holds.
    fn prepare_request(
        &self,
        participant: &MoveParticipant,
        participants: &[MoveParticipant],
        prepare_others: &BTreeSet<String>,
        prepare_receiver_reads: &BTreeMap<String, Vec<String>>,
    ) -> Result<CutRequest, Failure> {
        let request = self.request(participant)?;
        let request = if let Some(reads) = prepare_receiver_reads.get(&participant.module_id) {
            request.with_receiver_reads(reads.clone())
        } else {
            request
        };
        if !prepare_others.contains(&participant.module_id) {
            return Ok(request);
        }
        let others: BTreeSet<_> = participants
            .iter()
            .flat_map(|p| &p.refs)
            .filter(|r| is_binding_ref_kind(&r.ref_kind) && !participant.refs.contains(r))
            .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
            .collect();
        let invalid = || Failure::new("plan.read", "invalid_refs");
        let others = Refs::new(others.into_iter().collect()).map_err(|_| invalid())?;
        request.with_others(others).map_err(|_| invalid())
    }

    fn hub(&self) -> Result<std::sync::Arc<Residence>, Failure> {
        self.worker.hub().ok_or_else(|| {
            hub_failure(HandlerError::new(
                "hub_not_ready",
                "hub move watch is not installed",
            ))
        })
    }

    async fn read_hub_move(&self, plan: &Plan) -> Result<Option<SeenMove>, Failure> {
        let seen = self
            .hub()?
            .watched_move(&self.cut)
            .await
            .map_err(hub_failure)?;
        if let Some(seen) = &seen {
            plan.hub_record(&self.cut)?
                .pin(&seen.body)
                .map_err(hub_failure)?;
            if plan
                .source
                .skipped
                .as_ref()
                .is_some_and(|skipped| skipped != &seen.body.skipped)
            {
                return Err(state_conflict());
            }
        }
        Ok(seen)
    }

    /// Decide, just before the seal, which participants wait on the
    /// destination. A participant whose data travels (it exported items, or
    /// it is carried) and that the destination's node record doesn't list
    /// waits there, unless it is one a chat needs to run or some fleet
    /// computer cannot read `waiting` yet; then the move stops, as before.
    async fn check_target(&self, plan: &mut Plan) -> Result<(), Failure> {
        let hub = self.hub()?;
        let target = hub.watched_node(&plan.to).await.map_err(hub_failure)?;
        let mut participants = plan.participants.clone();
        participants.retain_mut(crate::move_readiness::keep_live_refs);
        let missing: Vec<&MoveParticipant> = target.as_ref().map_or_else(Vec::new, |target| {
            participants
                .iter()
                .filter(|p| {
                    !target.supports(p)
                        && (p.carried || plan.source.exports_with_items.contains(&p.module_id))
                })
                .collect()
        });
        let carried: Vec<String> = participants
            .iter()
            .filter(|p| p.carried)
            .map(|p| p.module_id.clone())
            .collect();
        let readable = if carried.is_empty() && missing.is_empty() {
            false
        } else {
            hub.fleet_advertises(hub_moves::MOVE_WAITING_OP)
                .await
                .map_err(hub_failure)?
        };
        if !carried.is_empty() && !readable {
            let mut failure = Failure::new("move.export", "agent_data_waiting");
            failure.detail = json!({"modules":carried});
            return Err(failure);
        }
        let mut waiting = Vec::new();
        for p in missing {
            // Only a module the destination doesn't run at all leaves its
            // data waiting there. One it runs without a planned ref kind
            // can't import it now or later, so that stops the move as before.
            let runs = target
                .as_ref()
                .is_some_and(|t| t.participants.iter().any(|q| q.module == p.module_id));
            if !runs && readable && hub_moves::can_wait(&p.module_id) {
                waiting.push(p.module_id.clone());
            } else if !p.optional || p.carried {
                let part = crate::move_admission::module_display_name(
                    &p.module_id,
                    &plan.part_display_names,
                );
                let error = crate::move_admission::part_unavailable_on_target(
                    &p.module_id,
                    &part,
                    plan.peer_label.as_deref().unwrap_or("the target computer"),
                );
                let mut failure = Failure::new("move.export", &error.code);
                failure.detail = error.detail.expect("missing part has structured detail");
                failure.refuse(Some(error.message));
                return Err(failure);
            }
        }
        waiting.sort();
        if let Some(module) = plan
            .approved_waiting
            .as_ref()
            .and_then(|approved| waiting.iter().find(|m| !approved.contains(m)))
        {
            let mut failure = Failure::new("move.export", "waiting_changed");
            failure.detail = json!({"module":module,"waiting":waiting});
            return Err(failure);
        }
        plan.waiting = waiting;
        Ok(())
    }

    async fn freeze_export(&mut self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        let mut participants = plan.participants.clone();
        participants.retain_mut(crate::move_readiness::keep_live_refs);
        let prepared_participants = plan.source.prepared.then(|| participants.clone());
        let mut prepared_items = vec![Vec::new(); participants.len()];
        let cut = participants.clone();
        let archive = row.kind == Some(MoveKind::Archive);
        let mut order: Vec<_> = (0..participants.len()).collect();
        if archive {
            // Entorhinal seals the restore plan from the checkpoint, so it
            // must prepare after the other modules' formats are saved.
            order.sort_by_key(|&index| participants[index].module_id == "entorhinal");
            if plan.archive_writes.is_none() {
                plan.archive_writes = plan.formats.clone();
            }
        }
        for index in order {
            let participant = &mut participants[index];
            if participant.carried {
                // Its data is waiting here: the module neither prepares nor
                // exports, and the waiting streams are sealed below.
                continue;
            }
            let client = self
                .client(&mut plan.source, &participant.module_id)
                .await?;
            let request = self.prepare_request(
                participant,
                &cut,
                &plan.prepare_others,
                &plan.prepare_receiver_reads,
            )?;
            plan.source.pending = Some(PendingCall {
                module_id: participant.module_id.clone(),
                op: "agent_data.prepare".into(),
            });
            self.save(row, plan, false).await?;
            let reply = match client.prepare(&request).await {
                Ok(reply) => reply,
                Err(e) => {
                    let failure =
                        Failure::participant("agent_data.prepare", &participant.module_id, e);
                    if !failure.pending_outcome(row.kind) {
                        plan.source.pending = None;
                        self.save(row, plan, false).await?;
                    }
                    return Err(failure);
                }
            };
            if archive {
                plan.confirm_archive_formats(participant, &reply.items)
                    .inspect_err(|_| {
                        // The participant answered and may be frozen. Cleanup can
                        // abort it without replaying the completed prepare call.
                        plan.source.pending = None;
                    })?;
            }
            participant.external = reply
                .external
                .into_iter()
                .map(|external| {
                    serde_json::to_value(external)
                        .and_then(serde_json::from_value::<ExternalRef>)
                        .map_err(|_| Failure::new("agent_data.prepare", "invalid_external_ref"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            prepared_items[index].extend(reply.items.into_iter().map(|item| CutItem {
                session_ref: item.session_ref,
                stream: item.stream,
                end_offset: item.end_offset,
                digest: item.digest,
                floor: None,
            }));
            plan.source
                .participant_succeeded("agent_data.prepare", &participant.module_id);
            self.holds
                .succeeded(row, "agent_data.prepare", &participant.module_id);
            plan.source.pending = None;
            self.save(row, plan, false).await?;
            if row.abort_requested.is_some() {
                return Ok(());
            }
        }
        let mut items: Vec<_> = prepared_items.into_iter().flatten().collect();
        for participant in participants.iter().filter(|p| p.carried) {
            let carried = plan
                .carried
                .get(&participant.module_id)
                .ok_or_else(|| Failure::new("plan.read", "plan_malformed"))?;
            items.extend(
                carried
                    .streams
                    .iter()
                    .map(|stream| carried_item(&participant.module_id, stream)),
            );
        }
        if let Some(prepared) = prepared_participants {
            // An unsealed cut can be prepared again without the retired stream,
            // but its remaining items must still match the earlier prepare.
            let retired = entorhinal_catalog::sha256_hex(
                format!("package-closure/v1:{}:{}", plan.agent_id, self.cut).as_bytes(),
            );
            let previous_items = plan.source.items.iter().filter(|item| {
                item.stream != "reserved:entorhinal" || item.session_ref != retired[..32]
            });
            if participants != prepared || !items.iter().eq(previous_items) {
                let mut error = Failure::new("agent_data.prepare", "plan_mismatch");
                error.diagnostic = true;
                return Err(error);
            }
        }
        plan.participants = participants;
        plan.source.items = items;
        plan.source.prepared = true;
        self.save(row, plan, false).await?;
        if row.kind.is_none() {
            wire::encode_move_record(&format!("move:{}", self.cut), &plan.record(&self.cut))
                .map_err(|e| {
                    let mut failure = Failure::new("move.encode", e.code());
                    failure.detail = json!({"limit":wire::MOVE_BODY_CAP});
                    failure
                })?;
        }
        for participant in plan.participants.clone() {
            if participant.carried {
                continue;
            }
            let client = self
                .client(&mut plan.source, &participant.module_id)
                .await?;
            plan.source.pending = Some(PendingCall {
                module_id: participant.module_id.clone(),
                op: "agent_data.export".into(),
            });
            self.save(row, plan, false).await?;
            let result = client.export(&self.request(&participant)?).await;
            match result {
                Ok(export) => {
                    plan.source
                        .participant_succeeded("agent_data.export", &participant.module_id);
                    self.holds
                        .succeeded(row, "agent_data.export", &participant.module_id);
                    if !export.items.is_empty()
                        && !plan
                            .source
                            .exports_with_items
                            .contains(&participant.module_id)
                    {
                        plan.source.exports_with_items.push(participant.module_id);
                    }
                }
                Err(e) => {
                    let failure =
                        Failure::participant("agent_data.export", &participant.module_id, e);
                    if !failure.pending_outcome(row.kind) {
                        plan.source.pending = None;
                        self.save(row, plan, false).await?;
                    }
                    return Err(failure);
                }
            }
            plan.source.pending = None;
            self.save(row, plan, false).await?;
            if row.abort_requested.is_some() {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn advance(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        observed: Option<(MoveRecord, u64)>,
        hub_seen: Option<&SeenMove>,
    ) -> Result<Duration, Failure> {
        if row.kind.is_none() && !self.resumed && row.step == Step::Exported && !row.seal_sent {
            self.freeze_export(row, plan).await?;
            if row.abort_requested.is_some() {
                return Ok(Duration::ZERO);
            }
            self.resumed = true;
        }
        match row.step {
            Step::Preparing => {
                self.freeze_export(row, plan).await?;
                if row.abort_requested.is_some() {
                    return Ok(Duration::ZERO);
                }
                self.resumed = true;
                Self::change_step(row, plan, Step::Exported);
                self.save(row, plan, false).await?;
                Ok(Duration::ZERO)
            }
            _ if row.kind == Some(MoveKind::Archive) => self.advance_archive(row, plan).await,
            Step::Exported => {
                let status = self.seal_hub(row, plan).await?;
                if plan.source.seal_state != Some(status.state) {
                    row.attempts = 0;
                    plan.source.retry_at_ms = 0;
                }
                plan.source.retry_streak = None;
                plan.source.seal_state = Some(status.state);
                match status.state {
                    SealState::Sealed => {
                        let (Some(manifest_sha256), Some(sealed_key)) =
                            (status.manifest_sha256, status.sealed_key)
                        else {
                            return Err(state_conflict());
                        };
                        if manifest_sha256.is_empty() || sealed_key.is_empty() {
                            return Err(state_conflict());
                        }
                        plan.source.sealed_cut = Some(crate::door_client::SealedCut {
                            manifest_sha256,
                            sealed_key,
                        });
                        Self::change_step(row, plan, Step::Sealed);
                        self.save(row, plan, false).await?;
                        Ok(Duration::ZERO)
                    }
                    SealState::Pending => {
                        row.attempts += 1;
                        let delay = backoff(row.attempts);
                        plan.source.retry_at_ms = (self.worker.clock)() + delay.as_millis() as i64;
                        self.save(row, plan, false).await?;
                        Ok(delay.min(POLL))
                    }
                    state => {
                        let mut failure = Failure::new(
                            "cut.status",
                            if state == SealState::Failed {
                                "failed"
                            } else {
                                "aborted"
                            },
                        );
                        failure.detail = status.failure.unwrap_or(Value::Null);
                        failure.refuse(None);
                        Err(failure)
                    }
                }
            }
            Step::Sealed => {
                if hub_seen.is_none() {
                    self.publish_hub(row, plan).await?;
                }
                plan.source
                    .published_at_ms
                    .get_or_insert_with(|| (self.worker.clock)());
                Self::change_step(row, plan, Step::Published);
                self.save(row, plan, false).await?;
                Ok(Duration::ZERO)
            }
            Step::Published => {
                if let Some(seen) = hub_seen {
                    if matches!(seen.body.state, HubState::Staged | HubState::Handing) {
                        return self.hand_over(row, plan, seen).await;
                    }
                    if seen.body.state == HubState::Handed {
                        let hub = self.hub()?;
                        let position = hub.move_position(&seen.body).await.map_err(hub_failure)?;
                        if position == MovePosition::Source {
                            let position = hub
                                .move_live_position(&seen.body)
                                .await
                                .map_err(hub_failure)?;
                            if !matches!(position, MovePosition::Receiver | MovePosition::Returned)
                            {
                                return Err(state_conflict());
                            }
                        } else if !matches!(
                            position,
                            MovePosition::Receiver | MovePosition::Returned
                        ) {
                            return Err(state_conflict());
                        }
                    }
                }
                if let Some((record, _)) = observed {
                    if record.state == State::Released {
                        self.forget_carried(row, plan).await?;
                        Self::change_step(row, plan, Step::Released);
                        self.save(row, plan, true).await?;
                    }
                }
                Ok(POLL)
            }
            Step::Releasing => self.release(row, plan, observed, hub_seen).await,
            _ => Ok(POLL),
        }
    }

    fn door_cut(&self) -> DoorCut {
        DoorCut {
            cut_id: self.cut.clone(),
        }
    }

    async fn advance_archive(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<Duration, Failure> {
        match row.step {
            Step::Exported => {
                if !row.seal_sent {
                    if !plan.carried.is_empty()
                        && !self
                            .hub()?
                            .fleet_advertises(hub_moves::MOVE_WAITING_OP)
                            .await
                            .map_err(hub_failure)?
                    {
                        let mut failure = Failure::new("archive.seal", "agent_data_waiting");
                        failure.detail = json!({"modules":plan.carried.keys().collect::<Vec<_>>()});
                        return Err(failure);
                    }
                    self.choose_seal_owner(plan).await?;
                    row.seal_sent = true;
                    self.save(row, plan, false).await?;
                    if row.abort_requested.is_some() {
                        row.seal_sent = false;
                        self.save(row, plan, false).await?;
                        return Ok(Duration::ZERO);
                    }
                }
                self.seal_archive(row, plan).await?;
            }
            Step::Sealed => {
                let status = self
                    .worker
                    .door
                    .status(&self.door_cut())
                    .await
                    // Archive holds report the door's own error code (a malformed
                    // reply is `door_protocol`), which the archive samples pin.
                    .map_err(|e| Failure::new("cut.status", e.code()))?;
                let Some(progress) = status.archive else {
                    return Err(Failure::new("cut.status", "door_protocol"));
                };
                match (progress.state, status.state) {
                    (ArchiveWriteState::Writing, SealState::Pending) => {
                        row.hold = None;
                        let delay = self.retry(row, plan, false, None);
                        self.save(row, plan, false).await?;
                        return Ok(delay.min(POLL));
                    }
                    (ArchiveWriteState::Written, SealState::Sealed) => {
                        // Engram names the file after the sealing cut; its
                        // status reports the write state but no separate id.
                        if !crate::hub_membership::box_id(&self.cut) {
                            return Err(Failure::new("archive.write", "invalid_cut_id"));
                        }
                        row.archive_id = Some(self.cut.clone());
                        Self::change_step(row, plan, Step::Written);
                        self.save(row, plan, false).await?;
                    }
                    (ArchiveWriteState::Failed, _) => {
                        let mut failure = Failure::new(
                            "archive.write",
                            progress.code.as_deref().unwrap_or("door_protocol"),
                        );
                        failure.detail = progress.detail.unwrap_or(Value::Null);
                        failure.refuse(progress.message);
                        return Err(failure);
                    }
                    _ => return Err(Failure::new("cut.status", "door_protocol")),
                }
            }
            Step::Written => self.swap_to_archive(row, plan).await?,
            Step::LocationMoved | Step::Releasing => {
                if row.claim_landed_version.is_none() {
                    return Err(Failure::new("archive.release", "swap_not_recorded"));
                }
                if row.step == Step::LocationMoved {
                    Self::change_step(row, plan, Step::Releasing);
                    self.save(row, plan, false).await?;
                } else {
                    self.release_archive(row, plan).await?;
                }
            }
            _ => return Ok(POLL),
        }
        Ok(Duration::ZERO)
    }

    async fn seal_archive(&self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        let label = plan
            .label
            .clone()
            .ok_or_else(|| Failure::new("plan.read", "plan_malformed"))?;
        let reply = self
            .worker
            .door
            .seal(&SealRequest {
                cut_id: self.cut.clone(),
                agent_id: plan
                    .source
                    .seal_owner
                    .as_ref()
                    .map(|owner| owner.agent_id.clone()),
                claim_epoch: plan
                    .source
                    .seal_owner
                    .as_ref()
                    .map(|owner| owner.claim_epoch),
                items: plan.source.items.clone(),
                receiver: None,
                archive: Some(SealArchive {
                    ticket: row
                        .protection_ticket
                        .as_ref()
                        .map(|ticket| ArchiveTicket(ticket.0.clone())),
                    label,
                }),
            })
            .await
            .map_err(|e| Failure::door("cut.seal", e))?;
        plan.source.seal_state = Some(reply.state);
        Self::change_step(row, plan, Step::Sealed);
        row.protection_ticket = None;
        self.save(row, plan, false).await
    }

    async fn swap_to_archive(&self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        fn swap_error(error: HandlerError) -> Failure {
            let mut failure = Failure::new("archive.swap", &error.code);
            failure.detail = error.detail.unwrap_or(Value::Null);
            failure
        }

        let hub = self
            .worker
            .hub()
            .ok_or_else(|| Failure::new("archive.swap", "hub_not_ready"))?;
        if let Some(body) = &row.claim_take_body {
            let expected = row
                .claim_take_version
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Failure::new("archive.swap", "swap_revision_missing"))?;
            let writer_ep = plan
                .source
                .archive_writer_ep
                .ok_or_else(|| Failure::new("archive.swap", "swap_writer_missing"))?;
            let landed = hub
                .transfer_archive(&row.agent_id, &self.cut, expected, writer_ep, body)
                .await
                .map_err(swap_error)?;
            row.claim_landed_version = Some(landed as i64);
            Self::change_step(row, plan, Step::LocationMoved);
        } else {
            let generation = plan
                .hub_gen
                .ok_or_else(|| Failure::new("plan.read", "plan_malformed"))?;
            let archive_id = row
                .archive_id
                .as_deref()
                .ok_or_else(|| Failure::new("plan.read", "archive_id_missing"))?;
            let (expected, writer_ep, body) = hub
                .plan_archive(&row.agent_id, generation, &self.cut, archive_id)
                .await
                .map_err(swap_error)?;
            row.claim_take_version = Some(expected as i64);
            row.claim_take_body = Some(body);
            plan.source.archive_writer_ep = Some(writer_ep);
            // If a cancel already won, the store does not record the swap
            // intent. Read the stored row again before the compare-and-swap.
        }
        self.save(row, plan, false).await
    }

    fn seal_request(&self, plan: &Plan) -> SealRequest {
        SealRequest {
            cut_id: self.cut.clone(),
            agent_id: plan
                .source
                .seal_owner
                .as_ref()
                .map(|owner| owner.agent_id.clone()),
            claim_epoch: plan
                .source
                .seal_owner
                .as_ref()
                .map(|owner| owner.claim_epoch),
            items: plan.source.items.clone(),
            receiver: Some(plan.to.clone()),
            archive: None,
        }
    }

    async fn seal_hub(&self, row: &mut AgentMove, plan: &mut Plan) -> Result<StatusReply, Failure> {
        if row.seal_sent {
            match self.worker.door.status_hub(&self.door_cut()).await {
                Ok(status) => return Self::check_hub_upload(status),
                Err(DoorError::Refused { code, .. }) if code == "not_found" => {}
                Err(error) => return Err(Failure::hub_seal("cut.status", error)),
            }
        } else {
            self.check_target(plan).await?;
            self.choose_seal_owner(plan).await?;
            row.seal_sent = true;
            self.save(row, plan, false).await?;
            if row.abort_requested.is_some() {
                // No seal was sent, so cleanup has no door work to settle.
                row.seal_sent = false;
                self.save(row, plan, false).await?;
                return Err(hub_failure(HandlerError::new(
                    "abort_requested",
                    "move was cancelled before seal",
                )));
            }
        }
        let sealed = self
            .worker
            .door
            .seal_hub(&self.seal_request(plan))
            .await
            .map_err(|e| Failure::hub_seal("cut.seal", e))?;
        Self::check_hub_upload(sealed)?;
        let status = self
            .worker
            .door
            .status_hub(&self.door_cut())
            .await
            .map_err(|e| Failure::hub_seal("cut.status", e))?;
        Self::check_hub_upload(status)
    }

    fn check_hub_upload(status: HubStatusReply) -> Result<StatusReply, Failure> {
        if let Some((code, detail, message)) = status.upload_failure() {
            // The upload job is terminal for this cut, even if the same code
            // would be retryable from a different door operation.
            let mut failure = Failure::new("cut.status", code);
            failure.detail = detail.cloned().unwrap_or(Value::Null);
            failure.refuse(message.map(str::to_owned));
            failure.terminal_hub_seal = true;
            return Err(failure);
        }
        Ok(status.status)
    }

    async fn publish_hub(&self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        let body = plan.hub_record(&self.cut)?;
        if !plan.source.publish_started {
            plan.source.publish_started = true;
            self.save(row, plan, false).await?;
        }
        match self.hub()?.write_move(&body, None).await {
            Ok(revision) => {
                row.record_version = revision as i64;
                Ok(())
            }
            Err(error) => {
                if error.code == "record_too_large" {
                    plan.source.publish_started = false;
                    self.save(row, plan, false).await?;
                }
                Err(hub_failure(error))
            }
        }
    }

    async fn hand_over(
        &self,
        row: &mut AgentMove,
        plan: &mut Plan,
        seen: &SeenMove,
    ) -> Result<Duration, Failure> {
        let hub = self.hub()?;
        if plan.source.handing.is_none() {
            if seen.body.state != HubState::Staged {
                return Err(state_conflict());
            }
            let transfer = hub
                .plan_transfer(&seen.body, None, plan.peer_label.as_deref())
                .await
                .map_err(hub_failure)?;
            plan.source.handing = Some((seen.clone(), transfer));
            self.save(row, plan, false).await?;
            if row.abort_requested.is_some() {
                return Ok(Duration::ZERO);
            }
        }
        let (staged, transfer) = plan.source.handing.as_ref().ok_or_else(state_conflict)?;
        hub.settle_catalog_uses(&row.agent_id)
            .await
            .map_err(hub_failure)?;
        let mut handing = staged.body.clone();
        handing.state = HubState::Handing;
        let handing_revision = match hub.write_move(&handing, Some(staged)).await {
            Ok(revision) => revision,
            // A competing receiver abort may have bumped the staged revision.
            Err(error) if error.code == "hub_write_superseded" => return Ok(POLL),
            Err(error) => return Err(hub_failure(error)),
        };
        if let Err(error) = hub.transfer_move(&handing, transfer, false).await {
            if error.code == "hub_write_superseded" {
                if hub
                    .move_live_position(&handing)
                    .await
                    .map_err(hub_failure)?
                    == MovePosition::Forced
                {
                    return Ok(POLL);
                }
                return Err(state_conflict());
            }
            return Err(hub_failure(error));
        }
        let mut handed = handing.clone();
        handed.state = HubState::Handed;
        let previous = SeenMove {
            body: handing,
            revision: handing_revision,
            writer: plan.from.clone(),
            writer_ep: staged.writer_ep,
        };
        match hub.write_move(&handed, Some(&previous)).await {
            Ok(_) => Ok(POLL),
            // The receiver can finish directly from handing after residence lands.
            Err(error) if error.code == "hub_write_superseded" => Ok(POLL),
            Err(error) => Err(hub_failure(error)),
        }
    }

    async fn refuse_abort(
        &self,
        row: &mut AgentMove,
        plan: &Plan,
        state: State,
    ) -> Result<(), HandlerError> {
        row.abort_requested = None;
        row.reason = None;
        row.detail =
            Some(json!({"code":"invalid_state","state":state,"message":"the receiver must abort"}));
        self.save(row, plan, true)
            .await
            .map_err(|e| HandlerError::new(&e.code, e.detail.to_string()))
    }

    async fn settle_pending(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<(), Failure> {
        let Some(pending) = plan.source.pending.clone() else {
            return Ok(());
        };
        let mut participant = plan
            .participants
            .iter()
            .find(|p| p.module_id == pending.module_id)
            .ok_or_else(|| Failure::new("plan.read", "pending_participant_missing"))?
            .clone();
        if !crate::move_readiness::keep_live_refs(&mut participant) {
            plan.source.pending = None;
            return self.save(row, plan, false).await;
        }
        let client = self.client(&mut plan.source, &pending.module_id).await?;
        let request = self.request(&participant)?;
        client
            .status(&request)
            .await
            .map_err(|e| Failure::participant("agent_data.status", &pending.module_id, e))?;
        plan.source
            .participant_succeeded("agent_data.status", &pending.module_id);
        self.holds
            .succeeded(row, "agent_data.status", &pending.module_id);
        let result = if pending.op == "agent_data.prepare" {
            let request = self.prepare_request(
                &participant,
                &plan.participants,
                &plan.prepare_others,
                &plan.prepare_receiver_reads,
            )?;
            client.prepare(&request).await.map(|_| ())
        } else {
            client.export(&request).await.map(|_| ())
        };
        match result {
            Ok(()) => {
                plan.source
                    .participant_succeeded(&pending.op, &pending.module_id);
                self.holds.succeeded(row, &pending.op, &pending.module_id);
            }
            Err(error) => {
                let failure = Failure::participant(&pending.op, &pending.module_id, error);
                if failure.pending_outcome(row.kind)
                    || (row.kind.is_none() && failure.contract_violation)
                {
                    return Err(failure);
                }
            }
        }
        plan.source.pending = None;
        self.save(row, plan, false).await
    }

    async fn cleanup(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        observed: Option<(MoveRecord, u64)>,
        hub_seen: Option<&SeenMove>,
    ) -> Result<Duration, Failure> {
        if row.kind == Some(MoveKind::Archive) {
            return self.cleanup_archive(row, plan).await;
        }
        self.settle_pending(row, plan).await?;
        let request = row
            .abort_requested
            .clone()
            .unwrap_or_else(|| json!({"reason":"operator","detail":null}));
        let reason: MoveReason =
            serde_json::from_value(request.get("reason").cloned().unwrap_or(json!("operator")))
                .unwrap_or(MoveReason::Operator);
        row.reason = Some(String::from(reason.clone()));
        row.detail = request.get("detail").cloned().filter(|v| !v.is_null());
        self.save(row, plan, false).await?;
        let shared = matches!(row.step, Step::Sealed | Step::Published);
        if shared {
            if plan.hub_gen.is_some() && hub_seen.is_none() && plan.source.publish_started {
                // Settle a pending publication before undoing the participants' freeze.
                self.publish_hub(row, plan).await?;
                return Ok(POLL);
            }
            match observed {
                Some((record, _))
                    if record.state == State::Published
                        || hub_seen.is_some_and(|seen| seen.body.state == HubState::Staged) =>
                {
                    let aborted = wire::aborted_record(&record, reason, row.detail.as_ref());
                    let seen = hub_seen.ok_or_else(state_conflict)?;
                    let mut next = seen.body.clone();
                    next.state = HubState::Aborted;
                    next.reason = aborted.reason;
                    next.detail = aborted.detail;
                    match self.hub()?.write_move(&next, Some(seen)).await {
                        Ok(_) => {}
                        Err(error) if error.code == "hub_write_superseded" => {}
                        Err(error) => return Err(hub_failure(error)),
                    }
                    return Ok(POLL);
                }
                Some((record, _)) if record.state == State::Aborted => {
                    let seen = hub_seen.ok_or_else(state_conflict)?;
                    let hub = self.hub()?;
                    let mut reconciled = None;
                    if let Some((staged, _)) = &plan.source.handing {
                        let mut handing = staged.body.clone();
                        handing.state = HubState::Handing;
                        match hub.write_move(&handing, Some(staged)).await {
                            Ok(_) => {}
                            Err(error) if error.code == "hub_write_superseded" => {}
                            Err(error) if error.code == "hub_write_unsettled" => {
                                // The current value does not say whether
                                // Handing ever landed. Continue only after
                                // re-reading a verified abort.
                                let revision =
                                    error.detail.as_ref().and_then(|d| d["revision"].as_u64());
                                reconciled = self.read_hub_move(plan).await?.filter(|current| {
                                    revision.is_some_and(|revision| current.revision >= revision)
                                        && current.body.state == HubState::Aborted
                                });
                                if reconciled.is_none() {
                                    return Err(hub_failure(error));
                                }
                            }
                            Err(error) => return Err(hub_failure(error)),
                        }
                    }
                    let seen = reconciled.as_ref().unwrap_or(seen);
                    if !matches!(
                        hub.move_position(&seen.body).await.map_err(hub_failure)?,
                        MovePosition::Source | MovePosition::Returned
                    ) || hub
                        .move_member(&plan.from)
                        .await
                        .map_err(hub_failure)?
                        .is_none()
                    {
                        return Err(state_conflict());
                    }
                    if row.seal_sent {
                        self.abort_door_cut().await?;
                    }
                    self.abort_participants(row, plan).await?;
                    Self::change_step(row, plan, Step::Aborted);
                    self.save(row, plan, true).await?;
                    return Ok(Duration::ZERO);
                }
                Some((record, _)) => {
                    self.refuse_abort(row, plan, record.state).await?;
                    return Ok(Duration::ZERO);
                }
                None if row.step == Step::Published => {
                    return Err(record_unavailable());
                }
                None => {}
            }
        }
        self.abort_participants(row, plan).await?;
        if row.seal_sent && plan.source.terminal_hub_seal {
            // A failed hub upload may still have reserved space. Abort the
            // original cut without replaying its terminal seal.
            self.abort_door_cut().await?;
        } else if row.seal_sent && plan.source.seal_refused.is_none() {
            // seal_sent is durable before the send, so it does not prove the door
            // received the seal. Repeat the identical seal so the door reaches a
            // known state, then abort that cut.
            let resealed = self
                .worker
                .door
                .seal(&self.seal_request(plan))
                .await
                .map_err(|e| Failure::door("cut.seal", e));
            match resealed {
                Ok(_) => self.abort_door_cut().await?,
                // The door replays an identical seal it already accepted, so a
                // permanent refusal before the cut was ever reported sealed
                // means it never created this cut and there is nothing to
                // abort. Record that durably so a restart does not send the
                // refused seal again.
                Err(failure)
                    if failure.refused() && !failure.retryable() && row.step == Step::Exported =>
                {
                    self.refusals.note(
                        &self.cut,
                        "engram",
                        &failure.op,
                        &failure.code,
                        failure.message(),
                    );
                    plan.source.seal_refused = Some(failure.code);
                    self.save(row, plan, false).await?;
                }
                Err(failure) => return Err(failure),
            }
        }
        Self::change_step(row, plan, Step::Aborted);
        self.save(row, plan, true).await?;
        Ok(Duration::ZERO)
    }

    async fn cleanup_archive(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<Duration, Failure> {
        if plan.source.failed_step.is_none() {
            plan.source.failed_step = Some(archive_step(row, plan, None).into());
            self.save(row, plan, false).await?;
        }
        if row.step != Step::WaitingForTurn {
            self.settle_pending(row, plan).await?;
            self.abort_participants(row, plan).await?;
        }
        if row.seal_sent && plan.source.seal_refused.is_none() {
            if row.step == Step::Exported {
                // A restart may not know whether the ticket-bearing seal
                // reached engram. Settle the identical request before aborting.
                if let Err(failure) = self.seal_archive(row, plan).await {
                    if failure.refused() && !failure.archive_retryable(false) {
                        plan.source.seal_refused = Some(failure.code);
                        row.protection_ticket = None;
                        self.save(row, plan, false).await?;
                    } else if !failure.malformed_reply {
                        return Err(failure);
                    }
                }
            }
            if plan.source.seal_refused.is_none() {
                match self.worker.door.abort_archive(&self.door_cut()).await {
                    Ok(reply) if reply.outcome == ReleaseOutcome::Aborted => {}
                    Ok(_) => return Err(Failure::new("cut.abort", "door_protocol")),
                    Err(DoorError::Refused { code, .. }) if code == "not_found" => {}
                    Err(error) => return Err(Failure::door("cut.abort", error)),
                }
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
        Self::change_step(row, plan, Step::Aborted);
        self.save(row, plan, true).await?;
        Ok(Duration::ZERO)
    }

    /// The Fonso has left with its carried data, so this computer no longer
    /// keeps it waiting. Runs before the released checkpoint: while the move is
    /// still open no late import can start, so none ever runs for these cuts.
    async fn forget_carried(&self, row: &AgentMove, plan: &Plan) -> Result<(), Failure> {
        for (module, carried) in &plan.carried {
            let (agent, module, cut) =
                (row.agent_id.clone(), module.clone(), carried.cut_id.clone());
            self.worker
                .sql(move |store| store.remove_agent_waiting(&agent, &module, &cut))
                .await?;
        }
        Ok(())
    }

    async fn abort_door_cut(&self) -> Result<(), Failure> {
        match self.worker.door.abort(&self.door_cut()).await {
            Ok(_) => Ok(()),
            // The door answers not_found for a cut it does not hold, including
            // one it never accepted. Nothing is left to abort.
            Err(DoorError::Refused { code, .. }) if code == "not_found" => Ok(()),
            Err(error) => Err(Failure::door("cut.abort", error)),
        }
    }

    async fn abort_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<(), Failure> {
        let mut participants = plan.participants.clone();
        participants.retain_mut(crate::move_readiness::keep_live_refs);
        for participant in participants {
            if participant.carried || plan.source.aborted.contains(&participant.module_id) {
                continue;
            }
            self.client(&mut plan.source, &participant.module_id)
                .await?
                .abort(&self.request(&participant)?)
                .await
                .map_err(|e| Failure::participant("agent_data.abort", &participant.module_id, e))?;
            plan.source
                .participant_succeeded("agent_data.abort", &participant.module_id);
            self.holds
                .succeeded(row, "agent_data.abort", &participant.module_id);
            plan.source.aborted.push(participant.module_id.clone());
            self.save(row, plan, false).await?;
        }
        Ok(())
    }

    async fn release(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        observed: Option<(MoveRecord, u64)>,
        hub_seen: Option<&SeenMove>,
    ) -> Result<Duration, Failure> {
        let Some((record, _)) = observed else {
            return Err(record_unavailable());
        };
        if record.state == State::Released {
            self.forget_carried(row, plan).await?;
            Self::change_step(row, plan, Step::Released);
            self.save(row, plan, true).await?;
            return Ok(Duration::ZERO);
        }
        if record.state != State::Activated {
            return Err(Failure::new("hub.move", "invalid_state"));
        }
        if plan.source.keep_copy.is_some() {
            self.finish_keep_copy(row, plan).await?;
        } else {
            self.release_handoff(row, plan).await?;
        }
        self.release_participants(
            row,
            plan,
            ReleaseDestination::Computer {
                skipped: &record.skipped,
            },
        )
        .await?;
        let seen = hub_seen.ok_or_else(state_conflict)?;
        let mut body = seen.body.clone();
        body.state = HubState::Released;
        row.record_version = self
            .hub()?
            .write_move(&body, Some(seen))
            .await
            .map_err(hub_failure)? as i64;
        self.forget_carried(row, plan).await?;
        Self::change_step(row, plan, Step::Released);
        self.save(row, plan, true).await?;
        Ok(Duration::ZERO)
    }

    async fn release_handoff(&self, row: &mut AgentMove, plan: &mut Plan) -> Result<(), Failure> {
        let handoff = match self.worker.door.handoff(&self.door_cut()).await {
            Ok(handoff) => handoff,
            Err(error) if keep_copy::history_changed(&error) => {
                self.start_keep_copy(row, plan, false).await?;
                return self.finish_keep_copy(row, plan).await;
            }
            Err(error) => return Err(Failure::door("cut.handoff", error)),
        };
        if plan.source.handoff_state != Some(handoff.state) {
            // The first handoff checkpoint must precede any participant release.
            // An existing checkpoint without a box means omit it, even on an
            // older row: the participant may already have accepted that request.
            if plan.source.handoff_state.is_none() && plan.source.enforced.is_empty() {
                plan.source.release_holder_box = Some(plan.to.clone());
            }
            row.attempts = 0;
            plan.source.retry_at_ms = 0;
            plan.source.retry_streak = None;
            plan.source.handoff_state = Some(handoff.state);
            self.save(row, plan, false).await?;
        }
        if !matches!(
            handoff.state,
            HandoffState::Released | HandoffState::TakenOver
        ) {
            let status = self
                .worker
                .door
                .status(&self.door_cut())
                .await
                .map_err(|e| Failure::door("cut.status", e))?;
            if !status.handoff.is_some_and(|h| {
                matches!(h.state, HandoffState::Released | HandoffState::TakenOver)
            }) {
                if handoff
                    .code
                    .as_deref()
                    .is_some_and(keep_copy::changes_chats)
                {
                    self.start_keep_copy(row, plan, false).await?;
                    return self.finish_keep_copy(row, plan).await;
                }
                return Err(Failure::new(
                    "cut.handoff",
                    handoff.code.as_deref().unwrap_or("handoff_not_covered"),
                ));
            }
        }
        Ok(())
    }

    async fn release_archive(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
    ) -> Result<(), Failure> {
        let archive_id = row
            .archive_id
            .clone()
            .and_then(|id| ArchiveId::new(id).ok())
            .ok_or_else(|| Failure::new("archive.release", "archive_id_missing"))?;
        self.release_participants(row, plan, ReleaseDestination::Archive(archive_id))
            .await?;
        self.release_archive_door(row, plan).await?;
        self.forget_carried(row, plan).await?;
        Self::change_step(row, plan, Step::Done);
        self.save(row, plan, true).await
    }

    async fn release_participants(
        &mut self,
        row: &mut AgentMove,
        plan: &mut Plan,
        destination: ReleaseDestination<'_>,
    ) -> Result<(), Failure> {
        let mut participants = plan.participants.clone();
        participants.retain_mut(crate::move_readiness::keep_live_refs);
        for participant in participants {
            if participant.carried || plan.source.enforced.contains_key(&participant.module_id) {
                continue;
            }
            if matches!(destination, ReleaseDestination::Computer { skipped }
                if participant.optional && skipped.binary_search(&participant.module_id).is_ok())
            {
                continue;
            }
            let request = self.request(&participant)?;
            let release = match &destination {
                ReleaseDestination::Computer { .. } => {
                    let release =
                        ReleaseRequest::new(request.refs, request.cut_id, plan.to.clone());
                    match &plan.source.release_holder_box {
                        Some(box_id) => release
                            .with_holder_box(box_id.clone())
                            .map_err(|_| Failure::new("agent_data.release", "plan_malformed"))?,
                        None => release,
                    }
                }
                ReleaseDestination::Archive(archive_id) => {
                    ReleaseRequest::to_archive(request.refs, request.cut_id, archive_id.clone())
                }
            };
            let reply = self
                .client(&mut plan.source, &participant.module_id)
                .await?
                .release(&release)
                .await
                .map_err(|e| {
                    Failure::participant("agent_data.release", &participant.module_id, e)
                })?;
            plan.source
                .participant_succeeded("agent_data.release", &participant.module_id);
            self.holds
                .succeeded(row, "agent_data.release", &participant.module_id);
            plan.source
                .enforced
                .entry(participant.module_id)
                .or_insert(reply.enforced);
            self.save(row, plan, false).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fake_daemon::{DaemonSnapshot, FakeDaemon},
        fake_door::{Effect as DoorEffect, FakeDoor},
        fake_participant::{Effect as ParticipantEffect, FakeParticipant},
        log_client::TransportError,
        move_driver::{MoveWake, SqlOperations},
        participant_client::Refusal,
        participant_discovery::{provider_role, ParticipantDiscovery},
        tests::scratch_descriptor,
        HealthGauges,
    };
    use entorhinal_core::{move_store::MoveSide, RegistryStore};
    use std::sync::{Arc, Mutex};
    use subc_client_rs::SupervisorListResponse;

    #[test]
    fn hub_seal_treats_hub_unavailable_as_retryable() {
        let unavailable = Failure::hub_seal(
            "cut.seal",
            DoorError::Refused {
                code: "hub_unavailable".into(),
                detail: None,
                message: None,
            },
        );
        assert!(!unavailable.terminal_hub_seal);
        assert!(unavailable.retryable());

        for terminal in ["cut_store_full", "key_unavailable"] {
            let failure = Failure::hub_seal(
                "cut.seal",
                DoorError::Refused {
                    code: terminal.into(),
                    detail: None,
                    message: None,
                },
            );
            assert!(failure.terminal_hub_seal, "{terminal} must be terminal");
            assert!(!failure.retryable(), "{terminal} must not retry");
        }
    }

    thread_local! { static ARCHIVE_TIME: std::cell::Cell<i64> = const { std::cell::Cell::new(1_000) }; }

    struct Fixture {
        worker: Worker,
        door: FakeDoor,
        slot: Arc<Mutex<Option<RegistryStore>>>,
        _dir: std::path::PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let (_dir, descriptor) = scratch_descriptor("source-failure");
            let store = RegistryStore::open(&descriptor).unwrap();
            let slot = Arc::new(Mutex::new(Some(store)));
            let door = FakeDoor::new([1; 16]);
            let worker = Worker {
                store: Arc::downgrade(&slot),
                sql_operations: Arc::new(SqlOperations::default()),
                door: door.client(),
                discovery: Arc::new(FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![]))),
                health: Arc::new(HealthGauges::default()),
                clock: || 1000,
                wake: Arc::new(MoveWake::default()),
            };
            let row = AgentMove {
                cut_id: "aabb0123456789abcdef0123456789ab".into(),
                agent_id: "agent_0123456789abcdef".into(),
                side: MoveSide::Source,
                peer: "02".repeat(16),
                step: Step::Preparing,
                plan: json!({"agent_id":"agent_0123456789abcdef","from":"01".repeat(16),
                    "to":"02".repeat(16),"claim_version":1,"hub_gen":1,"participants":[]}),
                request_body: None,
                record_version: 0,
                claim_version: Some(1),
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
                door,
                slot,
                _dir,
            }
        }

        fn source(&self) -> Source {
            Source::new(
                self.worker.clone(),
                "aabb0123456789abcdef0123456789ab".into(),
            )
        }
        fn row(&self) -> AgentMove {
            self.slot
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .agent_move("aabb0123456789abcdef0123456789ab")
                .unwrap()
                .unwrap()
        }

        fn store_archive(&self, mut row: AgentMove) {
            row.kind = Some(MoveKind::Archive);
            row.peer = "01".repeat(16);
            row.plan.as_object_mut().unwrap().remove("to");
            row.plan["label"] = json!({"agentId":row.agent_id,"name":"Agent",
                "computerName":"Computer","participants":[{"module":"data","format":"data"}]});
            assert!(self
                .slot
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .update_agent_move(&row)
                .unwrap());
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.slot.lock().unwrap().take();
            let _ = std::fs::remove_dir_all(&self._dir);
        }
    }

    struct Discovery {
        peers: BTreeMap<String, Arc<FakeParticipant>>,
    }

    #[async_trait::async_trait]
    impl ParticipantDiscovery for Discovery {
        async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
            Ok(DaemonSnapshot::new(
                1,
                self.peers
                    .keys()
                    .map(|id| json!({"module_id":id,"state":"running","enabled":true,"live":true,"health":"ok"}))
                    .collect(),
                vec![],
            )
            .supervisor)
        }

        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            Ok(crate::module_table::ModuleTable::from_catalog(DaemonSnapshot::new(
                1,
                vec![],
                self.peers
                    .keys()
                    .map(|id| json!({"module_id":id,"ready":true,"roles":[provider_role()],"control_ops":[],
                        "capabilities":{"provides":["agent-data/v1"],"requires":[]}}))
                    .collect(),
            )
            .catalog))
        }

        async fn open_participant(
            &self,
            module_id: &str,
        ) -> Result<Arc<dyn crate::log_client::LogTransport>, TransportError> {
            Ok(self.peers[module_id].clone())
        }
    }

    #[tokio::test]
    async fn claustrum_agent_data_samples_source_exports_releases_or_aborts() {
        use crate::two_machine_acceptance::claustrum_samples as vault;

        let samples = vault::load();
        for (name, exchanges) in &samples {
            let fixture = Fixture::new();
            let archived = matches!(
                name.as_str(),
                "archive-and-restore" | "restore-without-epoch"
            );
            let early_abort = name == "abort-before-import";
            let abort = name.starts_with("abort-");
            let mut row = fixture.row();
            row.cut_id = vault::SOURCE_CUT.into();
            row.agent_id = vault::AGENT.into();
            row.peer = if archived {
                "01".repeat(16)
            } else {
                vault::ARCHIVE_OR_BOX.into()
            };
            let mut plan: Plan = serde_json::from_value(json!({
                "agent_id":row.agent_id,"from":"01".repeat(16),"to":if archived { "" } else { vault::ARCHIVE_OR_BOX },
                "claim_version":1,"hub_gen":1,
                "participants":[{"module_id":vault::MODULE,
                    "refs":[{"ref_kind":"agent","ref":vault::AGENT}],"external":[]}],
            })).unwrap();
            if archived {
                row.kind = Some(MoveKind::Archive);
                plan.formats = Some(BTreeMap::from([(
                    vault::MODULE.into(),
                    BTreeMap::from([("agent".into(), vault::FORMAT.into())]),
                )]));
            } else {
                plan.source.release_holder_box = Some(vault::ARCHIVE_OR_BOX.into());
            }
            if early_abort {
                row.abort_requested = Some(json!({"reason":"operator"}));
            }
            row.plan = serde_json::to_value(&plan).unwrap();
            fixture
                .slot
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .insert_agent_move(&row)
                .unwrap();
            let ops: &[&str] = if early_abort {
                &["agent_data.prepare", "agent_data.abort"]
            } else if abort {
                &[
                    "agent_data.prepare",
                    "agent_data.export",
                    "agent_data.abort",
                ]
            } else {
                &[
                    "agent_data.prepare",
                    "agent_data.export",
                    "agent_data.release",
                ]
            };
            let replay = vault::Replay::for_driver(name, exchanges, "source", ops);
            let mut source = Source::new(fixture.worker.clone(), row.cut_id.clone());
            source.clients.insert(vault::MODULE.into(), replay.client());

            source
                .freeze_export(&mut row, &mut plan)
                .await
                .unwrap_or_else(|e| panic!("{name}: freeze/export: {} {}", e.code, e.detail));
            if !early_abort {
                let expected = exchanges[2].reply["result"]["items"].as_array().unwrap();
                assert!(plan.source.prepared, "{name}");
                assert_eq!(plan.source.items.len(), expected.len(), "{name}");
                for (actual, expected) in plan.source.items.iter().zip(expected) {
                    assert_eq!(
                        actual.session_ref,
                        expected["sessionRef"].as_str().unwrap(),
                        "{name}"
                    );
                    assert_eq!(
                        actual.stream,
                        expected["stream"].as_str().unwrap(),
                        "{name}"
                    );
                    assert_eq!(
                        actual.end_offset,
                        expected["endOffset"].as_u64().unwrap(),
                        "{name}"
                    );
                    assert_eq!(
                        actual.digest,
                        expected["digest"].as_str().unwrap(),
                        "{name}"
                    );
                }
                let exporters: &[&str] = if expected.is_empty() {
                    &[]
                } else {
                    &[vault::MODULE]
                };
                assert_eq!(plan.source.exports_with_items, exporters, "{name}");
            }
            if abort {
                source
                    .abort_participants(&mut row, &mut plan)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: abort: {} {}", e.code, e.detail));
                assert_eq!(plan.source.aborted, [vault::MODULE], "{name}");
            } else {
                let target = if archived {
                    ReleaseDestination::Archive(ArchiveId::new(vault::ARCHIVE_OR_BOX).unwrap())
                } else {
                    ReleaseDestination::Computer { skipped: &[] }
                };
                source
                    .release_participants(&mut row, &mut plan, target)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: release: {} {}", e.code, e.detail));
                assert_eq!(
                    plan.source.enforced.get(vault::MODULE),
                    Some(&true),
                    "{name}"
                );
            }
            replay.assert_done();
        }
    }

    async fn release_fixture(
        second_optional: bool,
    ) -> (
        Fixture,
        Arc<FakeParticipant>,
        Arc<FakeParticipant>,
        SeenMove,
    ) {
        let mut f = Fixture::new();
        let a = Arc::new(FakeParticipant::new(
            &["agent"],
            vec![AgentRef::new("agent", "agent_0123456789abcdef")],
        ));
        let b = Arc::new(FakeParticipant::new(
            &["agent"],
            vec![AgentRef::new("agent", "agent_0123456789abcdef")],
        ));
        f.worker.discovery = Arc::new(Discovery {
            peers: BTreeMap::from([("a".into(), a.clone()), ("b".into(), b.clone())]),
        });
        let item = crate::door_client::CutItem {
            session_ref: "11".repeat(16),
            stream: "reserved:a".into(),
            end_offset: 42,
            digest: "a".repeat(64),
            floor: None,
        };
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        plan.participants = serde_json::from_value(json!([
            {"module_id":"a","refs":[{"ref_kind":"agent","ref":"agent_0123456789abcdef"}],"external":[]},
            {"module_id":"b","optional":second_optional,"refs":[{"ref_kind":"agent","ref":"agent_0123456789abcdef"}],"external":[]}
        ]))
        .unwrap();
        plan.source.items = vec![item.clone()];
        plan.source.sealed_cut = Some(crate::door_client::SealedCut {
            manifest_sha256: "manifest".into(),
            sealed_key: "sealed-key".into(),
        });
        row.step = Step::Releasing;
        row.seal_sent = true;
        row.record_version = 2;
        row.plan = serde_json::to_value(&plan).unwrap();
        f.slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap();
        let participant_request = CutRequest::new(
            Refs::new(vec![AgentRef::new("agent", "agent_0123456789abcdef")]).unwrap(),
            CutId::new(row.cut_id.clone()).unwrap(),
        );
        for (module, peer) in [("a", &a), ("b", &b)] {
            let client = ParticipantClient::new(&Participant {
                module_id: module.into(),
                transport: peer.clone(),
            });
            client.prepare(&participant_request).await.unwrap();
            client.export(&participant_request).await.unwrap();
        }
        f.door.set_stream(item.clone());
        f.door
            .client()
            .seal_hub(&SealRequest {
                cut_id: row.cut_id.clone(),
                agent_id: None,
                claim_epoch: None,
                items: vec![item],
                receiver: Some("02".repeat(16)),
                archive: None,
            })
            .await
            .unwrap();
        f.door.script(
            "cut.handoff",
            DoorEffect::Handoff(crate::door_client::HandoffReply {
                state: HandoffState::Released,
                session_ref: None,
                code: None,
            }),
        );
        let mut body = plan
            .hub_record(&row.cut_id)
            .unwrap_or_else(|error| panic!("hub record: {}", error.code));
        body.state = HubState::Activated;
        body.skipped = if second_optional {
            vec!["b".into()]
        } else {
            vec![]
        };
        let seen = SeenMove {
            body,
            revision: 2,
            writer: "02".repeat(16),
            writer_ep: 1,
        };
        (f, a, b, seen)
    }

    fn prepare_retry_fixture(refusals: [usize; 3]) -> (Fixture, [Arc<FakeParticipant>; 3]) {
        thread_local! {
            static START: std::cell::Cell<tokio::time::Instant> =
                std::cell::Cell::new(tokio::time::Instant::now());
        }
        START.set(tokio::time::Instant::now());
        let mut f = Fixture::new();
        f.worker.clock = || 1_000 + START.get().elapsed().as_millis() as i64;
        let mut row = f.row();
        let peers = refusals.map(|count| {
            let peer = Arc::new(FakeParticipant::new(
                &["agent"],
                vec![AgentRef::new("agent", &row.agent_id)],
            ));
            for _ in 0..count {
                peer.script(
                    "agent_data.prepare",
                    ParticipantEffect::Refuse(Refusal {
                        code: "unavailable".into(),
                        detail: None,
                        message: Some("lease_acquiring".into()),
                    }),
                );
            }
            peer
        });
        let modules = ["a", "b", "c"];
        f.worker.discovery = Arc::new(Discovery {
            peers: modules
                .map(str::to_owned)
                .into_iter()
                .zip(peers.clone())
                .collect(),
        });
        row.plan["participants"] = json!(modules.map(|module_id| json!({
            "module_id":module_id,"refs":[{"ref_kind":"agent","ref":row.agent_id}],"external":[]
        })));
        assert!(f
            .slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap());
        (f, peers)
    }

    fn prepare_counts(peers: &[Arc<FakeParticipant>; 3]) -> [usize; 3] {
        std::array::from_fn(|i| {
            peers[i]
                .wire_calls()
                .iter()
                .filter(|(op, _)| op == "agent_data.prepare")
                .count()
        })
    }

    #[tokio::test(start_paused = true)]
    async fn source_failed_upload_aborts_with_both_door_reply_shapes() {
        let recorded: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/engram-archive-v1.3/abort-hub-failed.json"
        ))
        .unwrap();
        assert_eq!(recorded["method"], "cut.abort");
        for (body, finishes) in [
            (recorded["reply"]["result"].clone(), true),
            (json!({"outcome":"failed","reservationDropped":true}), true),
            (json!({"outcome":"aborted","reservationDropped":true}), true),
            (
                json!({"outcome":"published","reservationDropped":true}),
                true,
            ),
            (json!({"handoff":"aborted","state":"published"}), true),
            // A newer door may add members; both shapes tolerate them.
            (
                json!({"outcome":"aborted","reservationDropped":true,"extra":1}),
                true,
            ),
            (
                json!({"handoff":"aborted","state":"published","extra":1}),
                true,
            ),
            (json!({"outcome":"aborted"}), false),
        ] {
            let f = Fixture::new();
            let mut row = f.row();
            row.step = Step::Exported;
            row.seal_sent = true;
            f.slot
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .update_agent_move(&row)
                .unwrap();
            f.door.script("cut.status", DoorEffect::Reply(json!({
                "state":"pending", "upload":{"state":"failed","code":"hub_unavailable","detail":{"stage":"upload"}}
            })));
            f.door.script("cut.abort", DoorEffect::Reply(body.clone()));
            let mut source = f.source();
            source.last_poll = Some(tokio::time::Instant::now());
            let ((), lines) = RefusalLog::capture(async {
                assert!(source.tick().await.unwrap().is_some());
                let failed = f.row();
                assert_eq!(failed.plan["_source"]["terminal_hub_seal"], true);
                assert_eq!(
                    failed.abort_requested.as_ref().unwrap()["reason"],
                    "hub_unavailable"
                );
                let _ = source.tick().await.unwrap();
            })
            .await;
            let row = f.row();
            eprintln!(
                "abort reply {body}: step={:?}; hold={:?}; logs={lines:?}",
                row.step, row.hold
            );
            if finishes {
                assert_eq!(row.step, Step::Aborted, "{body}; logs={lines:?}");
                assert!(row.hold.is_none(), "{body}; logs={lines:?}");
            } else {
                assert_eq!(row.hold.as_ref().unwrap()["op"], "cut.abort", "{body}");
                assert!(lines
                    .iter()
                    .any(|line| line.contains("WARN") && line.contains("cut.abort")));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cut_history_failures_stop_at_once_and_keep_engrams_message() {
        const LOST: &str = "This Fonso can't be moved or archived: the older part of a long conversation was only in the cloud backup, and that has ended. The chat itself goes on working here.";
        const UNTRUSTED: &str = "This Fonso can't be moved or archived: part of the older history of a conversation in the cloud backup couldn't be verified.";
        let lost: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/engram-archive-v1.4/seal-history-lost.json"
        ))
        .unwrap();
        let untrusted: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/engram-archive-v1.4/status-write-history-untrusted.json"
        ))
        .unwrap();
        let lost = &lost["reply"];
        let refusal = || {
            DoorEffect::FailBefore(TransportError::Refusal {
                code: lost["code"].as_str().unwrap().into(),
                detail: Some(lost["detail"].clone()),
                message: Some(lost["message"].as_str().unwrap().into()),
            })
        };
        let untrusted = &untrusted["reply"]["result"];
        let aborted = || DoorEffect::Reply(json!({"outcome":"aborted","reservationDropped":true}));

        // Each case: archive or move, the step it stops at, the stored reason
        // and message, and every door call from the first try to the abort.
        for (archive, step, reason, message, ops) in [
            (
                true,
                Step::Exported,
                "cut_history_lost",
                LOST,
                &["cut.seal"][..],
            ),
            (
                true,
                Step::Sealed,
                "cut_history_untrusted",
                UNTRUSTED,
                &["cut.status", "cut.abort"],
            ),
            (
                false,
                Step::Exported,
                "door_refused",
                LOST,
                &["cut.status", "cut.seal"],
            ),
            (
                false,
                Step::Exported,
                "cut_history_untrusted",
                UNTRUSTED,
                &["cut.status", "cut.abort"],
            ),
        ] {
            let f = Fixture::new();
            let mut row = f.row();
            row.step = step;
            row.seal_sent = true;
            row.plan["_source"]["items"] = json!([CutItem {
                session_ref: "11".repeat(16),
                stream: "reserved:data".into(),
                end_offset: 1,
                digest: "a".repeat(64),
                floor: None,
            }]);
            if archive {
                f.store_archive(row);
            } else {
                assert!(f
                    .slot
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .update_agent_move(&row)
                    .unwrap());
            }
            if message == LOST {
                f.door
                    .script("cut.status", DoorEffect::Refuse("not_found".into()));
                f.door.script("cut.seal", refusal());
            } else {
                f.door.script(
                    "cut.status",
                    DoorEffect::Reply(if archive {
                        untrusted.clone()
                    } else {
                        json!({"state":"pending","upload":untrusted["archive"]})
                    }),
                );
                f.door.script("cut.abort", aborted());
            }

            let mut source = f.source();
            source.last_poll = Some(tokio::time::Instant::now());
            assert_eq!(source.tick().await.unwrap(), Some(Duration::ZERO));
            let stopping = f.row();
            assert_eq!(stopping.plan["_source"]["retry_at_ms"], 0, "{reason}");
            let request = stopping.abort_requested.unwrap();
            assert_eq!(request["reason"], reason, "archive: {archive}");
            assert_eq!(request["detail"]["message"], message, "archive: {archive}");
            assert_eq!(source.tick().await.unwrap(), None);
            let failed = f.row();
            assert_eq!(failed.step, Step::Aborted);
            assert_eq!(failed.reason.as_deref(), Some(reason));
            assert_eq!(failed.detail.unwrap()["message"], message);
            assert_eq!(
                f.door
                    .calls()
                    .iter()
                    .map(|call| call.request.op())
                    .collect::<Vec<_>>(),
                ops,
                "archive: {archive}, {reason}"
            );
        }
    }

    #[test]
    fn archive_detail_adds_only_a_door_message_and_keeps_the_doors_detail() {
        let mut failure = Failure::new("archive.write", "verify_failed");
        failure.detail = json!("fsync");
        failure.refuse(None);
        assert_eq!(failure.archive_detail(), json!("fsync"));
        failure.refuse(Some("Try again.".into()));
        assert_eq!(
            failure.archive_detail(),
            json!({"detail":"fsync","message":"Try again."})
        );
        failure.detail = json!({"stream":"reserved:data"});
        assert_eq!(
            failure.archive_detail(),
            json!({"stream":"reserved:data","message":"Try again."})
        );
        // Participants' messages were never part of an archive's detail.
        failure.module = Some("data".into());
        assert_eq!(failure.archive_detail(), json!({"stream":"reserved:data"}));
    }

    #[tokio::test(start_paused = true)]
    async fn source_abort_hold_logs_once_then_clears() {
        ARCHIVE_TIME.set(1_000);
        let mut f = Fixture::new();
        f.worker.clock = || ARCHIVE_TIME.get();
        let mut row = f.row();
        row.seal_sent = true;
        row.abort_requested = Some(json!({"reason":"operator"}));
        row.plan["_source"] = json!({"terminal_hub_seal":true});
        f.slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap();
        for _ in 0..3 {
            f.door.script(
                "cut.abort",
                DoorEffect::FailBefore(TransportError::Refusal {
                    code: "unavailable".into(),
                    message: Some("door temporarily offline".into()),
                    detail: Some(json!({"reason":"disk busy"})),
                }),
            );
        }
        f.door.script(
            "cut.abort",
            DoorEffect::Reply(json!({"handoff":"aborted","state":"aborted"})),
        );
        let mut source = f.source();
        source.last_poll = Some(tokio::time::Instant::now());
        let ((), lines) = RefusalLog::capture(async {
            for attempt in 1..=3 {
                assert!(source.tick().await.unwrap().is_some());
                let row = f.row();
                assert_eq!(row.hold.as_ref().unwrap()["op"], "cut.abort");
                assert_eq!(row.attempts, attempt);
                ARCHIVE_TIME.set(row.plan["_source"]["retry_at_ms"].as_i64().unwrap());
            }
            assert_eq!(source.tick().await.unwrap(), None);
            assert_eq!(f.row().step, Step::Aborted);
        })
        .await;
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].contains("WARN"), "{lines:?}");
        for field in [
            "cut.abort",
            "unavailable",
            "door temporarily offline",
            "disk busy",
            "agent_0123456789abcdef",
            "source",
            "engram",
        ] {
            assert!(lines[0].contains(field), "missing {field}: {lines:?}");
        }
        assert!(
            lines[1].contains("INFO") && lines[1].contains("cleared after 3 attempts"),
            "{lines:?}"
        );
    }

    #[tokio::test]
    async fn source_hold_log_tracks_identity_and_bounds_json() {
        let f = Fixture::new();
        let row = f.row();
        let ((), lines) = RefusalLog::capture(async {
            let mut log = HoldLog::default();
            let detail = json!({"text":"é".repeat(400)});
            log.held(
                &row,
                "cut.abort",
                "engram",
                "unavailable",
                Some("offline"),
                &detail,
            );
            log.held(
                &row,
                "cut.abort",
                "engram",
                "unavailable",
                Some("offline"),
                &detail,
            );
            log.held(&row, "cut.abort", "engram", "busy", None, &Value::Null);
            log.held(&row, "cut.abort", "data", "busy", None, &Value::Null);
            log.held(&row, "agent_data.abort", "data", "busy", None, &Value::Null);
            log.succeeded(&row, "agent_data.abort", "other");
            log.succeeded(&row, "agent_data.abort", "data");
            log.held(&row, "agent_data.abort", "data", "busy", None, &Value::Null);
        })
        .await;
        assert_eq!(lines.len(), 6, "{lines:?}");
        assert!(lines[4].contains("cleared after 1 attempts"));
        let detail = lines[0]
            .split(";detail=")
            .nth(1)
            .unwrap()
            .split(";attempts=")
            .next()
            .unwrap();
        assert!(detail.len() <= 512);
        assert!(detail.starts_with("{\"text\":\""));
    }

    #[tokio::test(start_paused = true)]
    async fn source_prepare_retry_starts_at_one_second_for_each_new_participant() {
        let (f, peers) = prepare_retry_fixture([1, 1, 1]);
        let mut source = f.source();
        // The fixture tests the local source driver; no hub poll is due here.
        source.last_poll = Some(tokio::time::Instant::now());
        for (i, (module, calls)) in [("a", [1, 0, 0]), ("b", [2, 1, 0]), ("c", [3, 2, 1])]
            .into_iter()
            .enumerate()
        {
            let delay = source.tick().await.unwrap();
            assert_eq!(prepare_counts(&peers), calls, "{module}");
            let row = f.row();
            assert_eq!(row.step, Step::Preparing);
            assert_eq!(row.attempts, i as i64 + 1);
            let hold = row.hold.unwrap();
            assert_eq!(hold["module_id"], module);
            assert_eq!(hold["code"], "unavailable");
            assert_eq!(delay, Some(Duration::from_secs(1)), "{module}");

            tokio::time::advance(Duration::from_millis(999)).await;
            assert_eq!(source.tick().await.unwrap(), Some(Duration::from_millis(1)));
            assert_eq!(prepare_counts(&peers), calls, "{module} retried early");
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(source.tick().await.unwrap(), Some(Duration::ZERO));
        assert_eq!(prepare_counts(&peers), [4, 3, 2]);
        assert_eq!(f.row().step, Step::Exported);
    }

    #[tokio::test(start_paused = true)]
    async fn source_prepare_retry_backs_off_for_the_same_participant_across_restarts() {
        let delays = [1, 2, 4, 8, 16, 32, 64, 128, 256, 300, 300];
        let (f, peers) = prepare_retry_fixture([0, delays.len(), 0]);
        for (i, secs) in delays.into_iter().enumerate() {
            let mut source = f.source();
            source.last_poll = Some(tokio::time::Instant::now());
            let delay = Duration::from_secs(secs);
            assert_eq!(source.tick().await.unwrap(), Some(delay.min(POLL)));
            assert_eq!(prepare_counts(&peers), [i + 1, i + 1, 0]);
            assert_eq!(
                f.row().plan["_source"]["retry_at_ms"],
                (f.worker.clock)() + secs as i64 * 1_000,
            );
            tokio::time::advance(delay).await;
        }
        let mut source = f.source();
        source.last_poll = Some(tokio::time::Instant::now());
        assert_eq!(source.tick().await.unwrap(), Some(Duration::ZERO));
        let complete = delays.len() + 1;
        assert_eq!(prepare_counts(&peers), [complete, complete, 1]);
        assert_eq!(f.row().step, Step::Exported);
    }

    #[tokio::test(start_paused = true)]
    async fn source_retries_at_once_after_the_clock_is_set_back() {
        let (f, peers) = prepare_retry_fixture([0, 1, 0]);
        let mut source = f.source();
        source.last_poll = Some(tokio::time::Instant::now());
        assert_eq!(source.tick().await.unwrap(), Some(Duration::from_secs(1)));
        // The deadline was saved while the clock ran a day ahead.
        let mut row = f.row();
        row.plan["_source"]["retry_at_ms"] = json!((f.worker.clock)() + 86_400_000);
        assert!(f
            .slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap());

        let mut source = f.source();
        source.last_poll = Some(tokio::time::Instant::now());
        assert_eq!(source.tick().await.unwrap(), Some(Duration::ZERO));
        assert_eq!(prepare_counts(&peers), [2, 2, 1]);
        assert_eq!(f.row().step, Step::Exported);
    }

    #[tokio::test]
    async fn archive_prepare_keeps_the_bounded_busy_retry_then_unfreezes_every_participant() {
        use cortexkit_role_agent_data::busy::{BusyEntry, BusyState};

        ARCHIVE_TIME.set(1_000);
        let mut f = Fixture::new();
        f.worker.clock = || ARCHIVE_TIME.get();
        let mut row = f.row();
        let agent = AgentRef::new("agent", &row.agent_id);
        let first = Arc::new(FakeParticipant::new(&["agent"], vec![agent.clone()]));
        let busy = Arc::new(FakeParticipant::new(&["agent"], vec![agent.clone()]));
        busy.set_busy(
            agent,
            BusyEntry::new(BusyState::Busy).with_reason_code("run_active"),
        );
        f.worker.discovery = Arc::new(Discovery {
            peers: [
                ("first".into(), first.clone()),
                ("busy".into(), busy.clone()),
            ]
            .into(),
        });
        row.plan["participants"] = json!([
            {"module_id":"first","refs":[{"ref_kind":"agent","ref":row.agent_id}],"external":[]},
            {"module_id":"busy","refs":[{"ref_kind":"agent","ref":row.agent_id}],"external":[]},
        ]);
        row.plan["formats"] = json!({"first":{"agent":"test/v1"},"busy":{"agent":"test/v1"}});
        f.store_archive(row);

        for attempt in 1..=8 {
            assert!(f.source().tick().await.unwrap().is_some());
            let backoff = f.row();
            assert_eq!(backoff.step, Step::Preparing);
            assert_eq!(backoff.attempts, attempt);
            assert!(backoff.abort_requested.is_none());
            assert_eq!(first.frozen().len(), 1);
            ARCHIVE_TIME.set(backoff.plan["_source"]["retry_at_ms"].as_i64().unwrap());
        }
        f.source().tick().await.unwrap();
        let cancelling = f.row();
        let request = cancelling.abort_requested.unwrap();
        assert_eq!(request["reason"], "agent_busy");
        assert_eq!(request["detail"]["refs"][0]["reason_code"], "run_active");
        assert_eq!(f.source().tick().await.unwrap(), None);
        let failed = f.row();
        assert_eq!(failed.step, Step::Aborted);
        assert_eq!(failed.reason.as_deref(), Some("agent_busy"));
        assert_eq!(failed.detail, request.get("detail").cloned());
        assert_eq!(failed.plan["_source"]["failed_step"], "freezing");
        assert!(first.frozen().is_empty());
        assert!(matches!(
            busy.calls().last().unwrap(),
            crate::participant_client::Request::Abort(_)
        ));
        assert!(f.door.calls().is_empty());
    }

    #[tokio::test]
    async fn archive_ticket_unknown_erases_ticket_and_cancels_without_resealing() {
        use entorhinal_core::move_store::ProtectionTicket;

        let f = Fixture::new();
        let mut row = f.row();
        row.step = Step::Exported;
        row.protection_ticket = Some(ProtectionTicket("example-ticket".into()));
        let item = CutItem {
            session_ref: "11".repeat(16),
            stream: "reserved:data".into(),
            end_offset: 1,
            digest: "a".repeat(64),
            floor: None,
        };
        f.door.set_stream(item.clone());
        row.plan["_source"]["items"] = json!([item]);
        f.store_archive(row);
        f.door.script(
            "cut.seal",
            DoorEffect::ArchiveRefuse("archive_ticket_unknown".into(), None),
        );
        f.source().tick().await.unwrap();
        assert_eq!(
            f.row().abort_requested.unwrap()["reason"],
            "archive_ticket_unknown"
        );
        assert!(f.row().protection_ticket.is_none());
        assert_eq!(f.source().tick().await.unwrap(), None);
        let failed = f.row();
        assert_eq!(failed.step, Step::Aborted);
        assert_eq!(failed.reason.as_deref(), Some("archive_ticket_unknown"));
        assert_eq!(failed.plan["_source"]["failed_step"], "sealing");
        assert_eq!(f.door.calls().len(), 1);
    }

    #[tokio::test]
    async fn archive_cancels_after_a_malformed_prepare_reply_without_repeating_the_freeze() {
        let mut f = Fixture::new();
        let mut row = f.row();
        let data = Arc::new(FakeParticipant::new(
            &["agent"],
            vec![AgentRef::new("agent", &row.agent_id)],
        ));
        f.worker.discovery = Arc::new(Discovery {
            peers: [("data".into(), data.clone())].into(),
        });
        row.plan["participants"] = json!([
            {"module_id":"data","refs":[{"ref_kind":"agent","ref":row.agent_id}],"external":[]},
        ]);
        f.store_archive(row);
        data.script("agent_data.prepare", ParticipantEffect::Reply(json!(false)));

        f.source().tick().await.unwrap();
        assert_eq!(
            f.row().abort_requested.unwrap()["reason"],
            "participant_protocol"
        );
        assert_eq!(data.frozen().len(), 1);
        assert_eq!(f.source().tick().await.unwrap(), None);
        assert_eq!(f.row().step, Step::Aborted);
        assert!(data.frozen().is_empty());
        assert!(matches!(
            data.calls().as_slice(),
            [
                crate::participant_client::Request::Prepare(_),
                crate::participant_client::Request::Abort(_)
            ]
        ));
    }

    #[tokio::test]
    async fn source_missing_driver_action_holds_without_abort_or_retry_after_restart() {
        let f = Fixture::new();
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        // An unknown op has the same missing-action signal as a future driver action.
        let error = Failure::participant(
            "agent_data.future",
            "data",
            ClientError::Refused(Refusal {
                code: "participant_failed".into(),
                detail: None,
                message: None,
            }),
        );
        assert!(error.action().is_none());
        f.source()
            .failed(&mut row, &mut plan, error, false)
            .await
            .unwrap_or_else(|error| panic!("source failure: {}", error.code));
        let held = f.row();
        assert_eq!(held.step, Step::Preparing);
        assert!(held.abort_requested.is_none());
        assert_eq!(held.attempts, 0);
        assert!(held.plan["_source"]["contract_violation"].is_object());
        assert_eq!(held.hold.unwrap()["module_id"], "data");
    }

    #[test]
    fn participant_contract_violations_are_never_retryable_by_code() {
        let violation = Failure::participant(
            "agent_data.prepare",
            "data",
            ClientError::ContractViolation {
                op: "agent_data.prepare",
                code: "busy".into(),
                detail: None,
                message: None,
            },
        );
        assert!(violation.contract_violation);
        assert!(!violation.retryable());
        let refused = Failure::participant(
            "agent_data.prepare",
            "data",
            ClientError::Refused(Refusal {
                code: "busy".into(),
                detail: None,
                message: None,
            }),
        );
        assert!(!refused.contract_violation);
        assert_eq!(refused.action(), Some(DriverAction::RetryLater));
    }

    #[test]
    fn participant_refusal_message_is_kept_in_the_stored_detail() {
        for (error, expected) in [
            (
                ClientError::Refused(Refusal {
                    code: "busy".into(),
                    detail: None,
                    message: Some("still running".into()),
                }),
                Some("still running"),
            ),
            (
                ClientError::ContractViolation {
                    op: "agent_data.prepare",
                    code: "busy".into(),
                    detail: None,
                    message: Some("bad reply".into()),
                },
                Some("bad reply"),
            ),
            (ClientError::OutcomeUnknown, None),
        ] {
            let failure = Failure::participant("agent_data.prepare", "data", error);
            assert_eq!(failure.detail()["message"].as_str(), expected);
        }
    }
    #[tokio::test]
    async fn source_release_enforcement_is_persisted_per_module_across_a_mid_release_restart() {
        let (f, a, b, seen) = release_fixture(false).await;
        b.script(
            "agent_data.release",
            ParticipantEffect::Refuse(Refusal {
                code: "unavailable".into(),
                detail: None,
                message: None,
            }),
        );
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        let observed = Some((seen.body.participant_plan(), seen.revision));
        let error = f
            .source()
            .release(&mut row, &mut plan, observed.clone(), Some(&seen))
            .await;
        assert_eq!(error.err().unwrap().code, "unavailable");
        let saved: Plan = serde_json::from_value(f.row().plan).unwrap();
        assert!(saved.source.enforced.contains_key("a"));
        assert!(!saved.source.enforced.contains_key("b"));
        assert_eq!(
            saved.source.release_holder_box.as_deref(),
            Some(row.plan["to"].as_str().unwrap())
        );

        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        let error = f
            .source()
            .release(&mut row, &mut plan, observed, Some(&seen))
            .await;
        assert_eq!(error.err().unwrap().code, "hub_not_ready");
        let a_calls: Vec<_> = a
            .wire_calls()
            .into_iter()
            .filter(|(method, _)| method == "agent_data.release")
            .collect();
        let b_calls: Vec<_> = b
            .wire_calls()
            .into_iter()
            .filter(|(method, _)| method == "agent_data.release")
            .collect();
        assert_eq!(a_calls.len(), 1);
        assert_eq!(b_calls.len(), 2);
        for (_, params) in a_calls.iter().chain(&b_calls) {
            assert_eq!(params["holder"], row.plan["to"]);
            assert_eq!(params["holderBox"], row.plan["to"]);
        }
    }

    #[tokio::test]
    async fn optional_move_source_keeps_skipped_data_but_releases_required_no_items() {
        let (f, a, b, seen) = release_fixture(true).await;
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        let observed = Some((seen.body.participant_plan(), seen.revision));
        let error = f
            .source()
            .release(&mut row, &mut plan, observed, Some(&seen))
            .await;
        assert_eq!(error.err().unwrap().code, "hub_not_ready");
        assert_eq!(
            a.wire_calls()
                .iter()
                .filter(|(method, _)| method == "agent_data.release")
                .count(),
            1
        );
        assert!(!b
            .wire_calls()
            .iter()
            .any(|(method, _)| method == "agent_data.release"));
        assert!(b.tombstones().is_empty());
    }
    #[tokio::test]
    async fn source_abort_waits_for_unknown_prepare_to_settle_even_after_restart() {
        let (f, a, b, _) = release_fixture(false).await;
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        row.step = Step::Preparing;
        row.seal_sent = false;
        row.abort_requested = Some(json!({"reason":"operator","detail":null}));
        plan.source.pending = Some(PendingCall {
            module_id: "a".into(),
            op: "agent_data.prepare".into(),
        });
        f.source()
            .cleanup(&mut row, &mut plan, None, None)
            .await
            .unwrap_or_else(|error| panic!("source cleanup: {}", error.code));
        assert_eq!(row.step, Step::Aborted);
        let ops: Vec<_> = a
            .calls()
            .iter()
            .map(|request| request.op().method())
            .collect();
        let status = ops
            .iter()
            .rposition(|op| *op == "agent_data.status")
            .unwrap();
        let prepare = ops
            .iter()
            .rposition(|op| *op == "agent_data.prepare")
            .unwrap();
        let abort = ops
            .iter()
            .rposition(|op| *op == "agent_data.abort")
            .unwrap();
        assert!(status < prepare && prepare < abort, "{ops:?}");
        assert!(b
            .calls()
            .iter()
            .any(|request| request.op().method() == "agent_data.abort"));
    }
    #[test]
    fn source_refusals_log_once_per_code_and_keep_the_message_in_detail() {
        let mut log = RefusalLog::default();
        for _ in 0..2 {
            log.note(
                "cut",
                "data",
                "agent_data.prepare",
                "busy",
                Some("still running"),
            );
        }
        log.note(
            "cut",
            "data",
            "agent_data.prepare",
            "participant_failed",
            Some("failed safely"),
        );
        assert_eq!(log.lines.len(), 2);
        assert!(log.lines[0].contains("still running"));
        assert!(log.lines[1].contains("failed safely"));
        assert!(!log.lines.join("\n").contains("session-secret"));
    }

    /// Reads one of Thalamus's recorded move replies for a host (OpenCode 2,
    /// Pi or Claude Code). Their checksums are pinned in
    /// `participant_client_thalamus_samples_tests`.
    fn thalamus_sample(host: &str, step: &str) -> Value {
        let name = format!("tests/fixtures/thalamus-agent-data-moves-v2/{host}/{step}.json");
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(&name);
        serde_json::from_slice(&std::fs::read(path).unwrap_or_else(|e| panic!("{name}: {e}")))
            .unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    const THALAMUS_HOSTS: [(&str, &str); 3] = [
        ("opencode2", "opencode2-session"),
        ("pi", "pi-session"),
        ("claude-code", "claude-code-session"),
    ];

    // The source seals the cut with the items prepare answered, before export
    // runs. Thalamus's prepare already covers the runner-state frame that ends
    // the cut, so the sealed items must be prepare's sessionRef, stream,
    // endOffset and digest unchanged, ending where export ends. A prepare
    // retry with the same answer must keep that plan, and a different answer
    // must be refused as plan_mismatch, which shows the retry check can fail.
    #[tokio::test]
    async fn thalamus_samples_seal_at_prepares_values_and_an_identical_retry_keeps_the_plan() {
        for (host, kind) in THALAMUS_HOSTS {
            let prepare = thalamus_sample(host, "prepare")["result"].clone();
            let export = thalamus_sample(host, "export")["result"].clone();
            let item = prepare["items"][0].clone();
            let session = AgentRef::new(kind, item["ref"].as_str().unwrap());

            let mut f = Fixture::new();
            let thalamus = Arc::new(FakeParticipant::new(&[kind], vec![session.clone()]));
            f.worker.discovery = Arc::new(Discovery {
                peers: BTreeMap::from([("thalamus".into(), thalamus.clone())]),
            });
            let mut row = f.row();
            let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
            plan.participants = serde_json::from_value(json!([
                {"module_id":"thalamus","refs":[{"ref_kind":kind,"ref":session.r#ref}],"external":[]}
            ]))
            .unwrap();
            row.plan = serde_json::to_value(&plan).unwrap();
            let answer = |prepare: Value| {
                thalamus.script("agent_data.prepare", ParticipantEffect::Reply(prepare));
                thalamus.script(
                    "agent_data.export",
                    ParticipantEffect::Reply(export.clone()),
                );
            };

            let mut source = f.source();
            answer(prepare.clone());
            source
                .freeze_export(&mut row, &mut plan)
                .await
                .unwrap_or_else(|e| panic!("{host}: prepare and export: {}", e.code));
            let sealed = serde_json::to_value(source.seal_request(&plan)).unwrap();
            assert_eq!(
                sealed["items"],
                json!([{
                    "sessionRef": item["sessionRef"],
                    "stream": item["stream"],
                    "endOffset": item["endOffset"],
                    "digest": item["digest"],
                }]),
                "{host}: cut.seal items"
            );
            assert_eq!(
                sealed["items"][0]["endOffset"], export["items"][0]["endOffset"],
                "{host}: the sealed end is export's end"
            );
            assert_eq!(plan.source.exports_with_items, ["thalamus"], "{host}");

            let first = plan.source.items.clone();
            answer(prepare.clone());
            source
                .freeze_export(&mut row, &mut plan)
                .await
                .unwrap_or_else(|e| panic!("{host}: identical prepare retry: {}", e.code));
            assert_eq!(plan.source.items, first, "{host}: retry changed the plan");

            let mut shorter = prepare.clone();
            shorter["items"][0]["endOffset"] = json!(item["endOffset"].as_u64().unwrap() - 1);
            answer(shorter);
            let refused = source.freeze_export(&mut row, &mut plan).await;
            assert_eq!(
                refused.err().map(|e| e.code),
                Some("plan_mismatch".to_owned()),
                "{host}: a changed prepare retry"
            );
            assert_eq!(
                plan.source.items, first,
                "{host}: refused retry kept the plan"
            );
        }
    }

    // The source records each participant's `enforced` answer to release, per
    // module. Thalamus answers `{"enforced": true}`; the other participant here
    // answers false so the recorded value is shown to come from each reply.
    // Entorhinal sends only holder releases today, so the archive-target reply
    // (the same body) is checked only by the client decode test.
    #[tokio::test]
    async fn thalamus_samples_release_enforcement_is_recorded() {
        for (host, _) in THALAMUS_HOSTS {
            let reply = thalamus_sample(host, "release-holder")["result"].clone();
            assert_eq!(reply, json!({"enforced": true}), "{host}: release-holder");
            let (f, a, b, seen) = release_fixture(false).await;
            a.script("agent_data.release", ParticipantEffect::Reply(reply));
            b.set_enforced(false);
            let mut row = f.row();
            let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
            let observed = Some((seen.body.participant_plan(), seen.revision));
            // Both releases are sent before the hub write, which this fixture
            // has no hub for.
            let error = f
                .source()
                .release(&mut row, &mut plan, observed, Some(&seen))
                .await;
            assert_eq!(error.err().unwrap().code, "hub_not_ready", "{host}");
            let saved: Plan = serde_json::from_value(f.row().plan).unwrap();
            assert_eq!(saved.source.enforced.get("a"), Some(&true), "{host}");
            assert_eq!(saved.source.enforced.get("b"), Some(&false), "{host}");
        }
    }

    /// Reads one exchange from Occipital's recorded agent-data samples. Their
    /// checksums are pinned in `two_machine_acceptance`'s `occipital_samples`.
    fn occipital_sample(file: &str, index: usize) -> Value {
        let name = format!("tests/fixtures/occipital-agent-data-v3/{file}");
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(&name);
        let samples: Value =
            serde_json::from_slice(&std::fs::read(path).unwrap_or_else(|e| panic!("{name}: {e}")))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        samples[index].clone()
    }

    // Occipital answers both a release to another computer and a release to
    // an archive file `{"enforced": true}`. Fed through the source's release
    // the same way as Thalamus's reply above, each must be recorded as true
    // for the module that answered it; the other participant answers false so
    // the recorded value is shown to come from each reply.
    #[tokio::test]
    async fn occipital_samples_release_enforcement_is_recorded() {
        for (file, index, op) in [
            ("release.json", 0, "holder"),
            ("archive.json", 0, "archive"),
        ] {
            let sample = occipital_sample(file, index);
            assert_eq!(sample["op"], "agent_data.release", "{file}[{index}]");
            assert!(
                sample["request"]["params"].get(op).is_some(),
                "{file}[{index}]: releases to {op}"
            );
            let reply = sample["reply"]["result"].clone();
            assert_eq!(reply, json!({"enforced": true}), "{file}[{index}]");
            let (f, a, b, seen) = release_fixture(false).await;
            a.script("agent_data.release", ParticipantEffect::Reply(reply));
            b.set_enforced(false);
            let mut row = f.row();
            let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
            let observed = Some((seen.body.participant_plan(), seen.revision));
            // Both releases are sent before the hub write, which this fixture
            // has no hub for.
            let error = f
                .source()
                .release(&mut row, &mut plan, observed, Some(&seen))
                .await;
            assert_eq!(error.err().unwrap().code, "hub_not_ready", "{file}");
            let saved: Plan = serde_json::from_value(f.row().plan).unwrap();
            assert_eq!(saved.source.enforced.get("a"), Some(&true), "{file}");
            assert_eq!(saved.source.enforced.get("b"), Some(&false), "{file}");
        }
    }

    // Basal answers its release to an archive file `{"enforced": true}`, and
    // the same again when the release is repeated: from then on it holds the
    // agent's flows and refuses changes to them. Fed through the source's
    // release the same way as Occipital's reply above, each must be recorded
    // as true for the module that answered it; the other participant answers
    // false so the recorded value is shown to come from each reply. The
    // samples' checksums are pinned in `two_machine_acceptance`'s
    // `basal_archive_samples`.
    #[tokio::test]
    async fn basal_archive_samples_release_enforcement_is_recorded() {
        let name = "tests/fixtures/basal-agent-data-archive-v1/source-archive.json";
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(name);
        let samples: Vec<Value> =
            serde_json::from_slice(&std::fs::read(path).unwrap_or_else(|e| panic!("{name}: {e}")))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        for exchange in ["release-archive", "release-archive-repeat"] {
            let sample = samples
                .iter()
                .find(|s| s["name"] == exchange)
                .unwrap_or_else(|| panic!("{name}[{exchange}]: missing"));
            assert_eq!(
                sample["request"]["method"], "agent_data.release",
                "{name}[{exchange}]"
            );
            assert!(
                sample["request"]["params"].get("archive").is_some(),
                "{name}[{exchange}]: releases to an archive"
            );
            let reply = sample["reply"]["result"].clone();
            assert_eq!(reply, json!({"enforced": true}), "{name}[{exchange}]");
            let (f, a, b, seen) = release_fixture(false).await;
            a.script("agent_data.release", ParticipantEffect::Reply(reply));
            b.set_enforced(false);
            let mut row = f.row();
            let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
            let observed = Some((seen.body.participant_plan(), seen.revision));
            // Both releases are sent before the hub write, which this fixture
            // has no hub for.
            let error = f
                .source()
                .release(&mut row, &mut plan, observed, Some(&seen))
                .await;
            assert_eq!(error.err().unwrap().code, "hub_not_ready", "{exchange}");
            let saved: Plan = serde_json::from_value(f.row().plan).unwrap();
            assert_eq!(saved.source.enforced.get("a"), Some(&true), "{exchange}");
            assert_eq!(saved.source.enforced.get("b"), Some(&false), "{exchange}");
        }
    }

    // AFT answers its release to an archive file `{"enforced": false}`: it
    // records the release but does not yet refuse later local writes. Fed
    // through the source's release the same way as Occipital's reply above,
    // the false must be recorded for the module that answered it; the other
    // participant answers true so the recorded value is shown to come from
    // each reply rather than a default. The sample's checksums are pinned in
    // `participant_client_aft_samples_tests`.
    #[tokio::test]
    async fn aft_samples_release_enforcement_is_recorded() {
        let name = "tests/fixtures/aft-agent-data-archive-v1/02-release-archive.json";
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(name);
        let sample: Value =
            serde_json::from_slice(&std::fs::read(path).unwrap_or_else(|e| panic!("{name}: {e}")))
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(sample["request"]["method"], "agent_data.release", "{name}");
        assert!(
            sample["request"]["params"].get("archive").is_some(),
            "{name}: releases to an archive"
        );
        let reply = sample["response"]["result"].clone();
        assert_eq!(reply, json!({"enforced": false}), "{name}");
        let (f, a, b, seen) = release_fixture(false).await;
        a.script("agent_data.release", ParticipantEffect::Reply(reply));
        b.set_enforced(true);
        let mut row = f.row();
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        let observed = Some((seen.body.participant_plan(), seen.revision));
        // Both releases are sent before the hub write, which this fixture
        // has no hub for.
        let error = f
            .source()
            .release(&mut row, &mut plan, observed, Some(&seen))
            .await;
        assert_eq!(error.err().unwrap().code, "hub_not_ready", "{name}");
        let saved: Plan = serde_json::from_value(f.row().plan).unwrap();
        assert_eq!(saved.source.enforced.get("a"), Some(&false), "{name}");
        assert_eq!(saved.source.enforced.get("b"), Some(&true), "{name}");
    }

    /// The receiver finished while this computer's hub was away. The source
    /// must notice when the hub is back, not when a long retry comes due.
    #[tokio::test(start_paused = true)]
    async fn source_waiting_for_its_target_retries_as_soon_as_the_hub_is_ready() {
        use crate::hub_residence::{
            install_observed_claim,
            move_wake_tests::{disconnect, install_observed_move, reconnect},
        };
        const HERE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        const AWAY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        thread_local! {
            static START: tokio::time::Instant = tokio::time::Instant::now();
        }
        fn clock() -> i64 {
            1_000 + START.with(|start| start.elapsed().as_millis() as i64)
        }

        let mut f = Fixture::new();
        let handler = crate::ProjectsHandler::with_runtime("source-hub".into(), clock);
        *handler.store.lock().unwrap() = f.slot.lock().unwrap().clone();
        let mut row = f.row();
        install_observed_claim(&handler, &row.agent_id, AWAY);
        row.step = Step::Published;
        row.seal_sent = true;
        row.plan["from"] = json!(HERE);
        row.plan["to"] = json!(AWAY);
        let mut plan: Plan = serde_json::from_value(row.plan.clone()).unwrap();
        plan.source.sealed_cut = Some(crate::door_client::SealedCut {
            manifest_sha256: "manifest".into(),
            sealed_key: "sealed-key".into(),
        });
        row.plan = json!(plan);
        assert!(f
            .slot
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .update_agent_move(&row)
            .unwrap());
        let mut body = plan
            .hub_record(&row.cut_id)
            .unwrap_or_else(|error| panic!("hub record: {}", error.code));
        body.state = HubState::Released;
        install_observed_move(
            &handler,
            &SeenMove {
                body,
                revision: 2,
                writer: HERE.into(),
                writer_ep: 0,
            },
        )
        .await;
        f.worker.clock = clock;
        f.worker.wake = handler.move_wake.clone();
        let residence = handler.residence().unwrap();
        f.worker.wake.attach_hub(Some(&residence));

        let seen = disconnect(&residence);
        let driver = tokio::spawn(f.source().run());
        tokio::time::sleep(Duration::from_secs(600)).await;
        let held = f.row();
        assert_eq!(held.step, Step::Published);
        assert_eq!(held.hold.as_ref().unwrap()["code"], "hub_not_ready");
        let wait = held.plan["_source"]["retry_at_ms"].as_i64().unwrap() - clock();
        assert!(wait > 60_000, "{wait}");

        reconnect(&residence, seen);
        tokio::time::timeout(Duration::from_millis(500), driver)
            .await
            .expect("the source is still held with the hub ready")
            .unwrap();
        assert_eq!(f.row().step, Step::Released);

        drop(residence);
        handler.hub_residence.lock().unwrap().take();
        handler.hub_sql.wait().await;
        handler.store.lock().unwrap().take();
    }
}
