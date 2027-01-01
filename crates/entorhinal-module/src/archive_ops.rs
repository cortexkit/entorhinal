//! Admit archive and restore cuts, and expose their committed progress.

use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    door_client::{ArchiveLabel, ArchiveParticipant},
    encode_result,
    hub_moves::MOVE_WAITING_OP,
    liveness_bus::Read,
    move_admission::{
        busy_refusal, carried_data, carried_participants, check_live_ref_cap, freeze_participants,
        move_busy, plan_move_participants, prepare_others, prepare_receiver_reads_for_archive,
        waiting_unsupported, BusyProbe,
    },
    move_driver::{backoff, retry_wait, Worker},
    participant_client::{AgentRef, ParticipantClient, PlannedParticipant},
    participant_discovery::Participant,
    session_move::DATA_REFS_FORMAT,
    sessions::MoveLiveness,
    HandlerError, LivenessState, ProjectsHandler, RouteKey, SessionKey,
};
use entorhinal_core::{
    agent::{self, AgentAvatar, AgentRow},
    claim_cache::AgentWhere,
    move_record::{MoveParticipant, MoveRef},
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep, ProtectionTicket},
    session_carry::SESSION_BINDINGS_KIND,
    RegistryStore, SessionBinding,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) const ARCHIVE: &str = "agent.archive";
pub(super) const RESTORE: &str = "agent.restore";
pub(super) const ARCHIVES: &str = "agent.archives";
pub(super) const ARCHIVE_STATUS: &str = "agent.archive_status";
pub(super) const RESTORE_STATUS: &str = "agent.restore_status";
pub(super) const ARCHIVE_CANCEL: &str = "agent.archive_cancel";
pub(super) const RESTORE_CANCEL: &str = "agent.restore_cancel";

const WAIT: &str = "_archive_wait";
const LIVENESS: &str = "agent.session_liveness";
pub(super) type Formats = BTreeMap<String, BTreeMap<String, String>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StatusRequest {
    pub(super) cut_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelRequest {
    cut_id: String,
    request_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_id: String,
    request_key: String,
    protection: Option<Protection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Protection {
    ticket: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreRequest {
    agent_id: String,
    archive_id: String,
    request_key: String,
    protection: Option<Protection>,
}

#[derive(PartialEq, Eq)]
struct RestoreSnapshot {
    agent: AgentRow,
    own: String,
    writer: String,
    generation: i64,
    source_cut: String,
}

#[derive(PartialEq, Eq)]
struct Snapshot {
    own: String,
    generation: i64,
    last_cut: Option<String>,
    refs: Vec<MoveRef>,
    data_refs: Vec<MoveRef>,
    participants: Vec<MoveParticipant>,
    formats: Formats,
    archive_reads: BTreeMap<String, Vec<String>>,
    prepare_others: BTreeSet<String>,
    prepare_receiver_reads: BTreeMap<String, Vec<String>>,
    carried: serde_json::Map<String, Value>,
    label: ArchiveLabel,
}

fn claim_unavailable() -> HandlerError {
    HandlerError::new("claim_unavailable", "the Fonso's claim is not current")
}

fn held_here(location: AgentWhere) -> Result<AgentWhere, HandlerError> {
    if location.stale || location.epoch == 0 {
        Err(claim_unavailable())
    } else if location.archive_id.is_some() {
        Err(HandlerError::new("agent_archived", "the Fonso is archived"))
    } else if location.status != "held_here" {
        Err(HandlerError {
            code: "held_elsewhere".into(),
            message: "the Fonso is held by another computer".into(),
            detail: Some(
                json!({"holder":location.holder,"holder_name":location.holder_name,"epoch":location.epoch}),
            ),
        })
    } else {
        Ok(location)
    }
}

pub(super) fn label_participants(
    participants: &[MoveParticipant],
    formats: &Formats,
) -> Vec<ArchiveParticipant> {
    participants
        .iter()
        .filter_map(|p| {
            let first_kind = p.refs.iter().map(|r| &r.ref_kind).min()?;
            // The label only displays one format. Restore uses the complete
            // per-kind map in entorhinal's sealed plan item instead.
            Some(ArchiveParticipant {
                module: p.module_id.clone(),
                format: formats
                    .get(&p.module_id)
                    .and_then(|writes| writes.get(first_kind))
                    .unwrap_or(&p.module_id)
                    .clone(),
            })
        })
        .collect()
}

fn stale() -> HandlerError {
    HandlerError::new(
        "operator_approval_stale",
        "the archive changed during approval",
    )
}

fn restore_location(location: &AgentWhere, archive: &str) -> Result<(), HandlerError> {
    if location.stale {
        return Err(claim_unavailable());
    }
    if location.archive_id.as_deref() == Some(archive)
        && location.cut_id.as_deref() == Some(archive)
    {
        return Ok(());
    }
    let mut detail = json!({"status":location.status});
    if let Some(holder) = &location.holder {
        detail["holder"] = json!(holder);
    }
    if let Some(archive_id) = &location.archive_id {
        detail["archive_id"] = json!(archive_id);
    }
    Err(HandlerError {
        code: "archive_superseded".into(),
        message: "the requested archive is not the Fonso's current residence".into(),
        detail: Some(detail),
    })
}

pub(super) fn read_status(
    store: &RegistryStore,
    kind: MoveKind,
    cut_id: &str,
) -> Result<Value, HandlerError> {
    let row = store
        .agent_move(cut_id)?
        .filter(|row| row.kind == Some(kind))
        .ok_or_else(|| {
            HandlerError::new("unknown_cut", "no local cut of this kind has that cut_id")
        })?;
    let mut view =
        json!({"cut_id":row.cut_id,"agent_id":row.agent_id,"state":cut_state(&row, kind)});
    crate::move_source::keep_copy::show_fact(&mut view, &row);
    Ok(view)
}

fn modules(row: &AgentMove) -> impl Iterator<Item = &str> {
    row.plan["participants"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(move |participant| {
            row.kind != Some(MoveKind::Archive) || participant["carried"] != true
        })
        .filter_map(|participant| participant["module_id"].as_str())
}

pub(super) fn cut_state(row: &AgentMove, kind: MoveKind) -> Value {
    use MoveStep::*;

    let source = &row.plan["_source"];
    let receiver = &row.plan["_receiver"];
    let restore = &receiver["restore"];
    if row.step == Aborted {
        let step = match kind {
            MoveKind::Archive => source["failed_step"]
                .as_str()
                .or_else(|| row.plan[WAIT]["failed_step"].as_str())
                .unwrap_or("freezing"),
            MoveKind::Restore => restore["failed_step"].as_str().unwrap_or("taking_over"),
        };
        let code = row.reason.as_deref().unwrap_or("invalid_state");
        let mut state = json!({"kind":"failed","step":step,"code":code});
        if let Some(detail) = row.detail.as_ref().filter(|detail| !detail.is_null()) {
            state["detail"] = detail.clone();
        }
        return state;
    }
    if row.step.is_terminal() {
        return json!({"kind":"done"});
    }
    if row.abort_requested.is_some() {
        return json!({"kind":"cancelling"});
    }
    match (kind, row.step) {
        (MoveKind::Archive, WaitingForTurn) => {
            let mut state = json!({"kind":"waiting_for_turn"});
            let turn = &row.plan[WAIT]["turn"];
            for key in ["module", "run_id", "harness", "session"] {
                if let Some(value) = turn[key].as_str() {
                    state[key] = json!(value);
                }
            }
            state
        }
        (MoveKind::Archive, Preparing) if source["prepared"] == true => {
            let module = source["pending"]["module_id"]
                .as_str()
                .or_else(|| modules(row).next())
                .unwrap_or("entorhinal");
            json!({"kind":"saving","module":module})
        }
        (MoveKind::Archive, Exported) => json!({"kind":"sealing"}),
        (MoveKind::Archive, Sealed) => {
            let mut state = json!({"kind":"writing"});
            if let Some(code) = row
                .hold
                .as_ref()
                .filter(|hold| hold["op"] == "cut.status")
                .and_then(|hold| hold["code"].as_str())
            {
                state["hold"] = json!({"op":"cut.status","code":code});
            }
            state
        }
        (MoveKind::Archive, Written) if row.claim_take_body.is_none() => json!({"kind":"written"}),
        (MoveKind::Archive, Written) => json!({"kind":"moving_location"}),
        (MoveKind::Archive, LocationMoved | Releasing) => {
            let waiting_on = modules(row)
                .filter(|module| source["enforced"].get(*module).is_none())
                .chain(["engram"])
                .collect::<Vec<_>>();
            json!({"kind":"releasing","waiting_on":waiting_on})
        }
        (MoveKind::Archive, _) => json!({"kind":"freezing"}),
        (MoveKind::Restore, PickedUp) if !row.plan["participants"].is_array() => {
            json!({"kind":"taking_over"})
        }
        (MoveKind::Restore, PickedUp) if restore["importing"] != true => {
            let missing = restore["missing"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            json!({"kind":"checking","missing":missing})
        }
        (MoveKind::Restore, PickedUp) => {
            restore_participant_state(row, "importing", "hub_imported")
        }
        (MoveKind::Restore, Imported | Staged) => json!({"kind":"claiming"}),
        (MoveKind::Restore, Claimed | Activating) => {
            restore_participant_state(row, "activating", "hub_activated")
        }
        (MoveKind::Restore, Activated) => json!({"kind":"releasing","waiting_on":["engram"]}),
        (MoveKind::Restore, _) => json!({"kind":"taking_over"}),
    }
}

fn restore_participant_state(row: &AgentMove, kind: &str, completed: &str) -> Value {
    let progress = &row.plan["_receiver"];
    let listed = |list: &Value, module: &str| {
        list.as_array()
            .is_some_and(|modules| modules.iter().any(|m| m == module))
    };
    let next = modules(row).find(|module| {
        !listed(&progress["skipped_absent"], module)
            && !listed(&progress["waiting_here"], module)
            && !listed(&progress[completed], module)
    });
    // After the last participant, entorhinal validates or installs bindings
    // before checkpointing the next state.
    let module = progress["pending"]["module"]
        .as_str()
        .or(next)
        .unwrap_or("entorhinal");
    json!({"kind":kind,"module":module})
}

fn archive_fonso_summary(verb: &str, name: &str, id: &str) -> String {
    use entorhinal_core::prompt_text::quote_verbatim as quote;
    format!("{verb} Fonso {} ({})", quote(name), quote(id))
}

fn cancel_archive_summary(cut: &str, id: &str) -> String {
    use entorhinal_core::prompt_text::quote_verbatim as quote;
    format!("cancel archive {} for Fonso {}", quote(cut), quote(id))
}

#[test]
fn prompt_text_archive_restore_and_cancel_escape_names() {
    use entorhinal_core::prompt_text::fixtures::assert_prompt;
    for verb in ["archive", "restore"] {
        assert_prompt(&format!(r#"{verb} Fonso "Sample Name" ("ID")"#), |name| {
            archive_fonso_summary(verb, name, "ID")
        });
        assert_eq!(
            archive_fonso_summary(verb, r"Team\Fonso", "ID"),
            format!(r#"{verb} Fonso "Team\Fonso" ("ID")"#),
        );
    }
    assert_prompt(r#"cancel archive "Sample Name" for Fonso "ID""#, |cut| {
        cancel_archive_summary(cut, "ID")
    });
}

impl ProjectsHandler {
    pub(super) async fn read_archive_protection(
        &self,
    ) -> Result<Option<super::door_client::ArchiveProtection>, HandlerError> {
        use super::door_client::{DoorError, ARCHIVE_PROTECTION};
        let error = match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.door_client.archive_protection(),
        )
        .await
        {
            Ok(Ok(protection)) => return Ok(protection),
            Ok(Err(error)) => error,
            Err(_) => DoorError::OutcomeUnknown,
        };
        tracing::warn!(target: "move", module = "engram", op = ARCHIVE_PROTECTION, code = error.code(), "archive protection check failed");
        Err(HandlerError::new(
            "unavailable",
            "the holder could not check archive protection; retry",
        ))
    }

    pub(super) fn archives(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {}

        if !params.is_object() {
            return Err(HandlerError::new(
                "invalid_params",
                "expected an empty object",
            ));
        }
        let Request {} = serde_json::from_value(params).map_err(super::invalid_params)?;
        let rows = self.with_agent_store(|store| Ok(store.list_archive_cuts()?))?;
        let archives: Vec<_> = rows
            .into_iter()
            .filter_map(|row| {
                let kind = row.kind?;
                let mut cut = json!({
                    "cut_id": row.cut_id,
                    "kind": kind,
                    "agent_id": row.agent_id,
                    "state": cut_state(&row, kind),
                    "open": !row.step.is_terminal(),
                    "cancel_requested": row.abort_requested.is_some(),
                    "created_at_ms": row.created_at_ms,
                    "updated_at_ms": row.updated_at_ms,
                });
                if let Some(archive_id) = row.archive_id {
                    cut["archive_id"] = json!(archive_id);
                }
                Some(cut)
            })
            .collect();
        encode_result(json!({"archives": archives}))
    }

    pub(super) fn archive_status(
        &self,
        params: Value,
        kind: MoveKind,
    ) -> Result<Vec<u8>, HandlerError> {
        let request: StatusRequest =
            serde_json::from_value(params).map_err(super::invalid_params)?;
        let store = self.with_agent_store(|store| Ok(store.clone()))?;
        encode_result(read_status(&store, kind, &request.cut_id)?)
    }

    pub(super) async fn cancel_archive(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.archive_admission(method, key).await?;
        let request: CancelRequest =
            serde_json::from_value(params).map_err(super::invalid_params)?;
        if request.request_key.is_empty() {
            return Err(HandlerError::new(
                "invalid_request",
                "request_key must be nonempty",
            ));
        }
        let kind = if method == RESTORE_CANCEL {
            MoveKind::Restore
        } else {
            MoveKind::Archive
        };
        let confirmation = if method == ARCHIVE_CANCEL
            && self.admission_for(key).paired_app_device().is_some()
        {
            let cut = request.cut_id.clone();
            let row = self
                .move_sql(received, move |handler| {
                    handler
                        .with_store(|store| store.agent_move(&cut))?
                        .filter(|row| row.kind == Some(kind))
                        .ok_or_else(|| {
                            HandlerError::new(
                                "unknown_cut",
                                "no local cut of this kind has that cut_id",
                            )
                        })
                })
                .await?;
            if !row.needs_archive_cancel()? {
                return encode_result(json!({"cut_id":row.cut_id,"state":cut_state(&row, kind)}));
            }
            let summary = cancel_archive_summary(&row.cut_id, &row.agent_id);
            Some(self.confirm_move_control(&summary, key, received).await?)
        } else {
            None
        };
        let row = self
            .move_sql(received, move |handler| {
                if confirmation
                    .as_ref()
                    .is_some_and(|guard| *guard.cancelled.borrow())
                {
                    return Err(OperatorConfirmError::Declined.into());
                }
                handler.with_agent_store(|store| {
                    store.request_archive_cancel(&request.cut_id, kind, (handler.clock)())
                })
            })
            .await?;
        if !row.step.is_terminal() {
            self.start_move_driver();
            self.move_wake.notify_one();
            self.move_wake.notify_waiters();
        }
        encode_result(json!({"cut_id":row.cut_id,"state":cut_state(&row, kind)}))
    }

    async fn archive_admission(&self, method: &str, key: RouteKey) -> Result<bool, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write(method, admission.flow_id.as_deref())?;
        if admission.principal == Some(Principal::Direct)
            || matches!(method, ARCHIVE | ARCHIVE_CANCEL) && admission.paired_app_device().is_some()
        {
            return Ok(true);
        }
        if matches!(&admission.principal, Some(Principal::Reserved { module_id }) if module_id != "engram")
            && self.move_orchestrator(&admission).await
        {
            return Ok(false);
        }
        Err(HandlerError::new(
            "caller_forbidden",
            if matches!(method, ARCHIVE_CANCEL | RESTORE_CANCEL) {
                "caller cannot cancel archive or restore cuts"
            } else if method == RESTORE {
                "caller cannot restore Fonsos"
            } else {
                "caller cannot archive Fonsos"
            },
        ))
    }

    async fn archive_snapshot(
        &self,
        received: Instant,
        agent_id: &str,
    ) -> Result<(Snapshot, Vec<PlannedParticipant>), HandlerError> {
        let hub = self.residence().filter(|_| self.hub_backend_selected());
        let location_hub = hub.clone();
        let id = agent_id.to_owned();
        let (agent, own, location, refs, data_refs, waiting) = self
            .move_sql(received, move |handler| {
                if handler
                    .with_store(|store| store.hub_move_held(handler.hub_move_clock_ms(store)?))?
                {
                    return Err(super::hub_move::moving());
                }
                let agent = handler
                    .with_store(|store| store.agent_row(&id))?
                    .ok_or_else(|| HandlerError::new("unknown_agent", "unknown Fonso"))?;
                if let Some(gone) = agent.gone() {
                    return Err(HandlerError {
                        code: "gone".into(),
                        message: "Fonso is gone".into(),
                        detail: Some(gone),
                    });
                }
                handler.with_agent_store(|store| store.ensure_agent_has_no_live_reports(&id))?;
                let hub = location_hub.ok_or_else(claim_unavailable)?;
                let location = held_here(handler.with_agent_store(|store| {
                    hub.with_context(|context| store.hub_agent_where(&id, context))
                })?)?;
                let own = hub.move_box().to_owned();
                let (refs, data_refs) = handler.with_store(|store| {
                    Ok((store.agent_bound_refs(&id)?, store.agent_data_refs(&id)?))
                })?;
                let waiting = handler.with_store(|store| store.agent_waiting_rows(&id))?;
                Ok((agent, own, location, refs, data_refs, waiting))
            })
            .await?;

        check_live_ref_cap(&refs, &data_refs)?;
        if !waiting.is_empty()
            && !hub
                .ok_or_else(claim_unavailable)?
                .fleet_advertises(MOVE_WAITING_OP)
                .await?
        {
            return Err(waiting_unsupported(
                waiting.iter().map(|r| r.module.as_str()),
            ));
        }
        if let Some(row) = waiting.iter().find(|row| row.importing) {
            return Err(HandlerError {
                code: "move_in_progress".into(),
                message: "waiting data for the Fonso is being imported".into(),
                detail: Some(json!({"late_import":row.module})),
            });
        }
        let available = self.discover_move_participants().await?;
        let planned = [&refs[..], &data_refs[..]].concat();
        let mut plan = plan_move_participants(&available, agent_id, &planned, true).await?;
        plan.retain(|p| {
            !p.refs.is_empty() && !waiting.iter().any(|r| r.module == p.client.module_id)
        });
        if !plan.iter().any(|p| {
            p.client.module_id == "entorhinal"
                && p.refs.iter().any(|r| r.ref_kind == SESSION_BINDINGS_KIND)
        }) {
            return Err(HandlerError {
                code: "participant_unavailable".into(),
                message: "entorhinal cannot carry the archive restore plan".into(),
                detail: Some(json!({"module_id":"entorhinal"})),
            });
        }
        if let Some(p) = plan.iter().find(|p| !p.description.archive) {
            return Err(HandlerError {
                code: "archive_runner_unready".into(),
                message: "a participant does not support archives".into(),
                detail: Some(json!({"module":p.client.module_id})),
            });
        }
        let mut archive_reads = BTreeMap::new();
        let mut formats: Formats = plan
            .iter()
            .filter_map(|p| {
                let formats = crate::hub_moves::Formats::from(p.description.formats.clone()?);
                if !formats.valid() {
                    return None;
                }
                archive_reads.insert(p.client.module_id.clone(), formats.reads);
                let writes: BTreeMap<_, _> = formats
                    .writes
                    .into_iter()
                    .filter(|(kind, _)| p.refs.iter().any(|r| r.ref_kind == *kind))
                    .collect();
                (!writes.is_empty()).then(|| (p.client.module_id.clone(), writes))
            })
            .collect();
        if !data_refs.is_empty() {
            // Entorhinal describes the format it writes without data
            // references. The file's restore plan must name the one it holds.
            if let Some(writes) = formats.get_mut("entorhinal") {
                writes.insert(SESSION_BINDINGS_KIND.into(), DATA_REFS_FORMAT.into());
            }
        }
        let mut participants = freeze_participants(&plan);
        if !waiting.is_empty() {
            participants.extend(carried_participants(&waiting));
            participants.sort_by(|a, b| a.module_id.cmp(&b.module_id));
        }
        let label = ArchiveLabel {
            agent_id: agent.agent_id,
            name: agent.name,
            computer_name: location.holder_name.unwrap_or_else(|| own.clone()),
            avatar_fingerprint: agent.avatar.map(|avatar| {
                agent::avatar_fingerprint(&AgentAvatar {
                    genome: avatar.genome,
                    avatar_type: Some(avatar.avatar_type),
                    version: avatar.version,
                })
            }),
            participants: label_participants(&participants, &formats),
        };
        Ok((
            Snapshot {
                own,
                generation: location.epoch,
                last_cut: location.cut_id,
                refs,
                data_refs,
                participants,
                formats,
                archive_reads,
                prepare_others: prepare_others(&plan),
                prepare_receiver_reads: prepare_receiver_reads_for_archive(&plan),
                carried: carried_data(&waiting),
                label,
            },
            plan,
        ))
    }

    pub(super) async fn admit_archive(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let confirm = self.archive_admission(ARCHIVE, key).await?;
        self.require_not_replaced()?;
        let paired_app = self.admission_for(key).paired_app_device().is_some();
        // Never echo a malformed protection value in a decode error.
        if params.get("protection").is_some_and(Value::is_null) {
            return Err(HandlerError::new(
                "invalid_request",
                "invalid archive request",
            ));
        }
        let request: Request = serde_json::from_value(params)
            .map_err(|_| HandlerError::new("invalid_request", "invalid archive request"))?;
        if !agent::valid_agent_id(&request.agent_id)
            || request.request_key.is_empty()
            || request
                .protection
                .as_ref()
                .is_some_and(|p| p.ticket.is_empty())
        {
            return Err(HandlerError::new(
                "invalid_request",
                "invalid archive request",
            ));
        }
        if paired_app && request.protection.is_some() {
            return Err(HandlerError::new(
                "protection_not_remote",
                "a paired desktop cannot supply an archive password ticket",
            ));
        }
        let body = json!({"agent_id":request.agent_id});
        if let Some(row) = self
            .archive_replay(received, &request.request_key, MoveKind::Archive, &body)
            .await?
        {
            return encode_result(json!({"cut_id":row.cut_id}));
        }
        if self.health.hub.movement.moves_held()
            || self
                .move_sql(received, |handler| {
                    handler
                        .with_store(|store| store.hub_move_held(handler.hub_move_clock_ms(store)?))
                })
                .await?
        {
            return Err(super::hub_move::moving());
        }
        if let Err(error) = self.move_open_check(received, &request.agent_id).await {
            if error.code == "move_in_progress" {
                if let Some(row) = self
                    .archive_replay(received, &request.request_key, MoveKind::Archive, &body)
                    .await?
                {
                    return encode_result(json!({"cut_id":row.cut_id}));
                }
            }
            return Err(error);
        }
        let (mut snapshot, mut plan) = self.archive_snapshot(received, &request.agent_id).await?;
        use super::door_client::ArchiveProtection;
        if self.read_archive_protection().await? == Some(ArchiveProtection::PasswordRequired)
            && request.protection.is_none()
        {
            return Err(HandlerError::new(
                "archive_protection_unavailable",
                "the holder requires a password to protect the archive",
            ));
        }
        if paired_app {
            // Refuse unknown liveness before asking. Check it again after confirmation.
            classify_busy(
                &self.move_busy(received, &snapshot.refs, &plan).await?,
                false,
            )?;
        }
        let mut confirmation = None;
        if confirm {
            let summary =
                archive_fonso_summary("archive", &snapshot.label.name, &snapshot.label.agent_id);
            let deadline = received + super::shared_write::OPERATOR_BOUND;
            let mut guard = self.confirm_move_control(&summary, key, received).await?;
            let refreshed = tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
                result = timeout_at(deadline, self.archive_snapshot(received, &request.agent_id)) => {
                    result.map_err(|_| HandlerError::from(OperatorConfirmError::Declined))?.map_err(|error| {
                        if matches!(error.code.as_str(), "has_reports" | "agent_data_waiting" | "hub_moving") { error } else { stale() }
                    })?
                }
            };
            if snapshot != refreshed.0 {
                return Err(stale());
            }
            (snapshot, plan) = refreshed;
            confirmation = Some(guard);
        }

        let busy = self.move_busy(received, &snapshot.refs, &plan);
        let busy = if let Some(guard) = confirmation.as_mut() {
            tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
                result = timeout_at(received + super::shared_write::OPERATOR_BOUND, busy) => {
                    result.map_err(|_| HandlerError::from(OperatorConfirmError::Declined))??
                }
            }
        } else {
            busy.await?
        };
        let now = (self.clock)();
        let mut stored_plan = json!({"agent_id":request.agent_id,"from":snapshot.own,
            "claim_version":snapshot.generation,"hub_gen":snapshot.generation,
            "participants":snapshot.participants,"formats":snapshot.formats,
            "archive_writes":snapshot.formats,"label":snapshot.label});
        if !snapshot.archive_reads.is_empty() {
            stored_plan["archive_reads"] = json!(snapshot.archive_reads);
        }
        if !snapshot.carried.is_empty() {
            stored_plan["carried"] = Value::Object(snapshot.carried);
        }
        if !snapshot.prepare_others.is_empty() {
            stored_plan["prepare_others"] = json!(snapshot.prepare_others);
        }
        if !snapshot.prepare_receiver_reads.is_empty() {
            stored_plan["prepare_receiver_reads"] = json!(snapshot.prepare_receiver_reads);
        }
        let step = match classify_busy(&busy, false)? {
            Busy::Running(entry) => {
                let turn = turn(entry, self.move_sql(received, binding_read(entry)).await?);
                stored_plan[WAIT] = json!({"turn":turn,"retry_at_ms":now.saturating_add(1000)});
                MoveStep::WaitingForTurn
            }
            Busy::Idle => MoveStep::Preparing,
            Busy::Unknown => unreachable!("unknown is refused at admission"),
        };
        let mut random = [0; 16];
        getrandom::getrandom(&mut random)
            .map_err(|e| HandlerError::new("storage_error", e.to_string()))?;
        let row = AgentMove {
            cut_id: super::log_client::encode_hex(&random),
            agent_id: request.agent_id,
            side: MoveSide::Source,
            peer: snapshot.own,
            step,
            plan: stored_plan,
            request_body: Some(body),
            record_version: 0,
            claim_version: Some(snapshot.generation),
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: Some(request.request_key),
            attempts: i64::from(step == MoveStep::WaitingForTurn),
            activated_at_ms: None,
            created_at_ms: now,
            updated_at_ms: now,
            kind: Some(MoveKind::Archive),
            archive_id: None,
            protection_ticket: request.protection.map(|p| ProtectionTicket(p.ticket)),
        };
        let row = self
            .move_sql(received, move |handler| {
                if confirmation.as_ref().is_some_and(|g| {
                    *g.cancelled.borrow()
                        || Instant::now() >= received + super::shared_write::OPERATOR_BOUND
                }) {
                    return Err(OperatorConfirmError::Declined.into());
                }
                if handler.health.hub.movement.moves_held() {
                    return Err(super::hub_move::moving());
                }
                let now = handler.with_store(|store| handler.hub_move_clock_ms(store))?;
                handler.with_agent_store(|store| {
                    store.ensure_agent_has_no_live_reports(&row.agent_id)
                })?;
                handler.with_agent_store(|store| {
                    store.admit_agent_move_with_data_refs(
                        &row,
                        &snapshot.refs,
                        &snapshot.data_refs,
                        now,
                    )
                })
            })
            .await?;
        encode_result(json!({"cut_id":row.cut_id}))
    }

    fn restore_snapshot(
        &self,
        agent_id: &str,
        archive_id: &str,
    ) -> Result<RestoreSnapshot, HandlerError> {
        let store = self.with_store(|store| Ok(store.clone()))?;
        let agent = store
            .agent_row(agent_id)?
            .ok_or_else(|| HandlerError::new("unknown_agent", "unknown Fonso"))?;
        if let Some(gone) = agent.gone() {
            return Err(HandlerError {
                code: "gone".into(),
                message: "Fonso is gone".into(),
                detail: Some(gone),
            });
        }
        let hub = self
            .residence()
            .filter(|_| self.hub_backend_selected())
            .ok_or_else(claim_unavailable)?;
        let location = hub.with_context(|context| store.hub_agent_where(agent_id, context))?;
        restore_location(&location, archive_id)?;
        let writer = hub
            .restore_writer(&store, agent_id, location.epoch, archive_id)
            .map_err(|error| {
                if error.code == "hub_not_ready" {
                    claim_unavailable()
                } else {
                    error
                }
            })?;
        Ok(RestoreSnapshot {
            agent,
            own: hub.move_box().into(),
            writer,
            generation: location.epoch,
            source_cut: location.cut_id.ok_or_else(claim_unavailable)?,
        })
    }

    pub(super) async fn admit_restore(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let direct = self.archive_admission(RESTORE, key).await?;
        let invalid = || HandlerError::new("invalid_request", "invalid restore request");
        if params.get("protection").is_some_and(Value::is_null) {
            return Err(invalid());
        }
        let request: RestoreRequest = serde_json::from_value(params).map_err(|_| invalid())?;
        if !agent::valid_agent_id(&request.agent_id)
            || !super::hub_membership::box_id(&request.archive_id)
            || request.request_key.is_empty()
            || request
                .protection
                .as_ref()
                .is_some_and(|p| p.ticket.is_empty())
        {
            return Err(invalid());
        }
        let body = json!({"agent_id":request.agent_id,"archive_id":request.archive_id});
        if let Some(row) = self
            .archive_replay(received, &request.request_key, MoveKind::Restore, &body)
            .await?
        {
            return encode_result(json!({"cut_id":row.cut_id}));
        }
        if self.health.hub.movement.moves_held() {
            return Err(super::hub_move::moving());
        }
        let (agent_id, archive_id) = (request.agent_id.clone(), request.archive_id.clone());
        let snapshot = self
            .move_sql(received, move |handler| {
                handler.restore_snapshot(&agent_id, &archive_id)
            })
            .await?;
        if let Err(error) = self.move_open_check(received, &request.agent_id).await {
            if error.code == "move_in_progress" {
                if let Some(row) = self
                    .archive_replay(received, &request.request_key, MoveKind::Restore, &body)
                    .await?
                {
                    return encode_result(json!({"cut_id":row.cut_id}));
                }
            }
            return Err(error);
        }
        self.discover_move_participants().await?;
        let confirmation = if direct {
            let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
            if !self.route_admissions().contains_key(&key) {
                return Err(OperatorConfirmError::Declined.into());
            }
            let summary =
                archive_fonso_summary("restore", &snapshot.agent.name, &snapshot.agent.agent_id);
            tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
                result = timeout_at(received + super::shared_write::OPERATOR_BOUND, self.operator_confirmer.confirm_operator(&summary, key)) => {
                    result.map_err(|_| HandlerError::from(OperatorConfirmError::Declined))??;
                }
            }
            Some(guard)
        } else {
            None
        };

        let mut random = [0; 16];
        let cut_id = loop {
            getrandom::getrandom(&mut random)
                .map_err(|e| HandlerError::new("storage_error", e.to_string()))?;
            let candidate = super::log_client::encode_hex(&random);
            if candidate != request.archive_id {
                break candidate;
            }
        };
        let now = (self.clock)();
        let row = AgentMove {
            cut_id,
            agent_id: request.agent_id,
            side: MoveSide::Receiver,
            peer: snapshot.writer.clone(),
            step: MoveStep::PickedUp,
            plan: json!({"from":snapshot.writer,"to":snapshot.own,"source_cut_id":snapshot.source_cut}),
            request_body: Some(body),
            record_version: 0,
            claim_version: Some(snapshot.generation),
            claim_take_body: None,
            claim_take_version: None,
            claim_landed_version: None,
            seal_sent: false,
            abort_requested: None,
            hold: None,
            cut_accept: None,
            reason: None,
            detail: None,
            request_key: Some(request.request_key),
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: now,
            updated_at_ms: now,
            kind: Some(MoveKind::Restore),
            archive_id: Some(request.archive_id.clone()),
            protection_ticket: request.protection.map(|p| ProtectionTicket(p.ticket)),
        };
        let row = self
            .move_sql(received, move |handler| {
                if confirmation.as_ref().is_some_and(|g| {
                    *g.cancelled.borrow()
                        || Instant::now() >= received + super::shared_write::OPERATOR_BOUND
                }) {
                    return Err(OperatorConfirmError::Declined.into());
                }
                let refreshed = handler
                    .restore_snapshot(&row.agent_id, &request.archive_id)
                    .map_err(|error| {
                        if confirmation.is_some() && error.code != "archive_superseded" {
                            stale()
                        } else {
                            error
                        }
                    })?;
                if snapshot != refreshed {
                    return Err(stale());
                }
                if handler.health.hub.movement.moves_held() {
                    return Err(super::hub_move::moving());
                }
                let now = handler.with_store(|store| handler.hub_move_clock_ms(store))?;
                handler.with_agent_store(|store| store.admit_received_move_at(&row, now))
            })
            .await?;
        encode_result(json!({"cut_id":row.cut_id}))
    }

    async fn archive_replay(
        &self,
        received: Instant,
        key: &str,
        kind: MoveKind,
        body: &Value,
    ) -> Result<Option<AgentMove>, HandlerError> {
        let key = key.to_owned();
        let found = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| store.agent_move_by_request_key(&key))
            })
            .await?;
        if found
            .as_ref()
            .is_some_and(|row| !row.replays(Some(kind), Some(body)))
        {
            return Err(HandlerError::new(
                "request_key_reused",
                "request key belongs to a different move request",
            ));
        }
        Ok(found)
    }
}

enum Busy<'a> {
    Idle,
    Running(&'a Value),
    Unknown,
}

fn classify_busy(busy: &[Value], waiting: bool) -> Result<Busy<'_>, HandlerError> {
    let has = |entry: &Value, code: &str| entry["reason_code"] == code;
    if busy.iter().any(|entry| has(entry, "delegated_work_open")) {
        return Err(busy_refusal("delegated_work_open", busy.to_vec()));
    }
    let running: Vec<_> = busy
        .iter()
        .filter(|entry| has(entry, "run_active"))
        .collect();
    let belongs_to_turn = |entry: &Value| {
        has(entry, "run_active")
            || (entry["participant"] == LIVENESS
                && has(entry, "session_active")
                && running.iter().any(|turn| {
                    turn["ref_kind"] == entry["ref_kind"] && turn["ref"] == entry["ref"]
                }))
    };
    if busy
        .iter()
        .any(|entry| !(belongs_to_turn(entry) || waiting && has(entry, "liveness_unknown")))
    {
        return Err(busy_refusal("agent_busy", busy.to_vec()));
    }
    Ok(match running.first() {
        Some(entry) => Busy::Running(entry),
        None if busy.is_empty() => Busy::Idle,
        None => Busy::Unknown,
    })
}

#[derive(Serialize)]
struct Turn<'a> {
    module: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session: Option<String>,
}

fn turn(entry: &Value, binding: Option<SessionBinding>) -> Turn<'_> {
    let (harness, session) = binding.map_or((None, None), |binding| {
        (binding.harness, binding.session_id)
    });
    Turn {
        module: &entry["participant"],
        run_id: entry["detail"]["run_id"].as_str(),
        harness,
        session,
    }
}

fn read_binding(
    store: &RegistryStore,
    entry: &Value,
) -> Result<Option<SessionBinding>, entorhinal_core::RegistryError> {
    match (entry["ref_kind"].as_str(), entry["ref"].as_str()) {
        (Some(kind), Some(reference)) => Ok(store
            .session_bindings_for_refs(&[(kind, reference)])?
            .pop()
            .flatten()),
        _ => Ok(None),
    }
}

fn binding_read(
    entry: &Value,
) -> impl FnOnce(&ProjectsHandler) -> Result<Option<SessionBinding>, HandlerError> + Send + 'static
{
    let entry = entry.clone();
    move |handler| handler.with_store(|store| read_binding(store, &entry))
}

pub(super) async fn run_wait(worker: Worker, cut: &str, liveness: Arc<Mutex<LivenessState>>) {
    let mut signals = worker.wake.subscribe();
    loop {
        let delay = match wait_tick(&worker, cut, &liveness).await {
            Ok(Some(delay)) => delay,
            Ok(None) => return,
            Err(_) => Duration::from_secs(1),
        };
        tokio::select! {
            _ = tokio::time::sleep(delay) => {},
            _ = signals.notified() => signals.handled(),
        }
    }
}

async fn wait_tick(
    worker: &Worker,
    cut: &str,
    liveness: &Mutex<LivenessState>,
) -> Result<Option<Duration>, HandlerError> {
    let mut row = worker.row(cut).await?;
    if row.kind != Some(MoveKind::Archive)
        || row.step != MoveStep::WaitingForTurn
        || row.abort_requested.is_some()
    {
        return Ok(None);
    }
    let due = row.plan[WAIT]["retry_at_ms"].as_i64().unwrap_or_default();
    if let Some(remaining) = retry_wait((worker.clock)(), due) {
        return Ok(Some(remaining.min(Duration::from_secs(30))));
    }

    let participants: Vec<MoveParticipant> =
        serde_json::from_value(row.plan["participants"].clone())
            .map_err(|_| HandlerError::new("invalid_state", "invalid archive participants"))?;
    let participants: Vec<_> = participants.into_iter().filter(|p| !p.carried).collect();
    let mut routes = Vec::new();
    for participant in &participants {
        let refs: Vec<_> = participant
            .refs
            .iter()
            .map(|r| AgentRef::new(&r.ref_kind, &r.reference))
            .collect();
        let client = worker
            .discovery
            .open_participant(&participant.module_id)
            .await
            .ok()
            .map(|transport| {
                ParticipantClient::new(&Participant {
                    module_id: participant.module_id.clone(),
                    transport,
                })
            });
        routes.push((refs, client));
    }
    let probes: Vec<_> = participants
        .iter()
        .zip(&routes)
        .map(|(p, (refs, client))| BusyProbe {
            module: &p.module_id,
            refs,
            client: client.as_ref(),
        })
        .collect();

    // Re-read the current open bindings, not only the refs the participant
    // plan froze. A host that opened during the wait may not be a participant.
    let id = row.agent_id.clone();
    let (refs, bindings) = worker
        .sql(move |store| {
            let refs = store.agent_bound_refs(&id)?;
            let keys: Vec<_> = refs
                .iter()
                .map(|r| (r.ref_kind.as_str(), r.reference.as_str()))
                .collect();
            let bindings = store.session_bindings_for_refs(&keys)?;
            Ok((refs, bindings))
        })
        .await?;
    let answers = {
        let state = liveness.lock().unwrap_or_else(|e| e.into_inner());
        bindings
            .iter()
            .map(|binding| match binding {
                Some(binding) => match (&binding.harness, &binding.session_id) {
                    (Some(harness), Some(session)) => {
                        match state.read(&SessionKey::new(harness, session)) {
                            Read::Idle => MoveLiveness::Idle {
                                runner: binding.runner.clone(),
                            },
                            Read::Active => MoveLiveness::Active,
                            Read::Gone => MoveLiveness::Gone,
                            Read::Unknown(cause) => MoveLiveness::Unknown(cause.map(str::to_owned)),
                        }
                    }
                    _ => MoveLiveness::Gone,
                },
                None => MoveLiveness::Unknown(None),
            })
            .collect()
    };
    let busy = move_busy(&refs, answers, &probes).await;
    match classify_busy(&busy, true) {
        Ok(Busy::Idle) => {
            row.step = MoveStep::Preparing;
            row.attempts = 0;
            row.plan
                .as_object_mut()
                .expect("decoded archive plan")
                .remove(WAIT);
            worker.save(&mut row, false).await?;
            Ok(None)
        }
        Ok(result) => {
            if let Busy::Running(entry) = result {
                let raw = entry.clone();
                let binding = worker.sql(move |store| read_binding(store, &raw)).await?;
                row.plan[WAIT]["turn"] = json!(turn(entry, binding));
            }
            row.attempts = row.attempts.saturating_add(1);
            let delay = backoff(row.attempts).min(Duration::from_secs(30));
            row.plan[WAIT]["retry_at_ms"] =
                json!((worker.clock)().saturating_add(delay.as_millis() as i64));
            worker.save(&mut row, false).await?;
            Ok(Some(delay))
        }
        Err(error) => {
            // Ask the driver to finish the failure. When saving this request,
            // keep an operator cancel instead if it reached the store first.
            row.abort_requested = Some(json!({"reason":error.code,"detail":error.detail}));
            row.plan[WAIT]["failed_step"] = json!("waiting_for_turn");
            worker.save(&mut row, false).await?;
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_ops::OperatorConfirmer,
        fake_daemon::{DaemonSnapshot, FakeDaemon},
        fake_participant::FakeParticipant,
        hub_residence::{install_observed_archive, install_observed_claim, install_observed_node},
        liveness_bus::tests::{put, reconcile},
        log_client::{LogTransport, TransportError},
        move_driver::SqlOperations,
        participant_discovery::{provider_role, ParticipantDiscovery},
        sessions::{FakeResolver, ProviderResolution, ORCHESTRATOR_CAPABILITY},
        tests::{flow_stamp, reserved, scratch_descriptor},
        RouteAdmission,
    };
    use async_trait::async_trait;
    use cortexkit_role_agent_data::busy::{BusyEntry as BusyRef, BusyState};
    use entorhinal_core::session_carry::PACKAGE_CLOSURE_KIND;
    use entorhinal_core::shared_entry::MemberName;
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicI64, Ordering},
    };
    use subc_client_rs::{CatalogList, HandlerOutcome, SupervisorListResponse};

    const HERE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const AWAY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const RELAY: RouteKey = (81, 1);
    const DIRECT: RouteKey = (82, 1);
    const ENGRAM: RouteKey = (83, 1);
    const OTHER: RouteKey = (84, 1);
    const SCOPED: RouteKey = (85, 1);
    const AGENT_ROUTE: RouteKey = (86, 1);
    const TICKET: &str = "bearer-secret-not-in-any-view";

    struct Discovery {
        daemon: FakeDaemon,
        participants: BTreeMap<String, Arc<FakeParticipant>>,
    }

    #[async_trait]
    impl ParticipantDiscovery for Discovery {
        async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
            self.daemon.supervisor_list().await
        }

        async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
            self.daemon.catalog_list().await
        }

        async fn open_participant(
            &self,
            module: &str,
        ) -> Result<Arc<dyn LogTransport>, TransportError> {
            self.daemon.open_participant(module).await?;
            Ok(self.participants[module].clone())
        }
    }

    type OnPrompt = Box<dyn FnOnce() + Send>;

    #[derive(Default)]
    struct Prompt {
        calls: Mutex<Vec<String>>,
        on_prompt: Mutex<Option<OnPrompt>>,
    }

    #[async_trait]
    impl OperatorConfirmer for Prompt {
        async fn confirm_operator(
            &self,
            summary: &str,
            _: RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            self.calls.lock().unwrap().push(summary.into());
            if let Some(action) = self.on_prompt.lock().unwrap().take() {
                action();
            }
            Ok(())
        }
    }

    struct Fixture {
        handler: Arc<ProjectsHandler>,
        discovery: Arc<Discovery>,
        prompt: Arc<Prompt>,
        agent: String,
        dir: PathBuf,
    }

    impl Fixture {
        async fn new(name: &str, clock: fn() -> i64) -> Self {
            let (dir, descriptor) = scratch_descriptor(name);
            let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), clock);
            let store = RegistryStore::open(&descriptor).unwrap();
            store
                .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
                .unwrap();
            *handler.store.lock().unwrap() = Some(store);
            handler.health.store_ready.store(true, Ordering::Relaxed);
            let resolver = FakeResolver::new();
            resolver.set(
                ORCHESTRATOR_CAPABILITY,
                ProviderResolution::Provider("prefrontal".into()),
            );
            handler.provider_resolver = resolver;
            for (key, principal) in [
                (RELAY, reserved("prefrontal")),
                (DIRECT, Principal::Direct),
                (ENGRAM, reserved("engram")),
                (OTHER, reserved("other")),
                (SCOPED, reserved("prefrontal")),
            ] {
                let stamp = flow_stamp(Some("flow_archive"));
                handler.route_admissions().insert(
                    key,
                    RouteAdmission::from_bind(Some(principal), (key == SCOPED).then_some(&stamp)),
                );
            }
            let modules = ["entorhinal", "runner"];
            let discovery = Arc::new(Discovery {
                daemon: FakeDaemon::new(DaemonSnapshot::new(1,
                    modules.iter().map(|module| json!({"module_id":module,"state":"running","enabled":true,"live":true,"health":"ok"})).collect(),
                    modules.iter().map(|module| json!({"module_id":module,"ready":true,"not_ready":null,"control_ops":[],"roles":[provider_role()],
                        "capabilities":{"provides":["agent-data/v1"],"requires":[],"must_never_reach":[]}})).collect(),
                )),
                participants: [
                    ("entorhinal".into(), Arc::new(FakeParticipant::new(&[SESSION_BINDINGS_KIND, PACKAGE_CLOSURE_KIND], vec![]))),
                    ("runner".into(), Arc::new(FakeParticipant::new(&["agent", "session"], vec![]))),
                ].into(),
            });
            for participant in discovery.participants.values() {
                participant.set_archive(true);
            }
            handler.participant_discovery = discovery.clone();
            handler.door_client = crate::fake_door::FakeDoor::new([0xaa; 16]).client();
            let prompt = Arc::new(Prompt::default());
            handler.operator_confirmer = prompt.clone();
            let handler = Arc::new(handler);
            let agent = result(handler.handle_served_request(&body("agent.create", json!({
                "name":"Archive me","role":"assistant","tag":"test","request_key":"create",
             })), RELAY).await)["agent"]["agent_id"].as_str().unwrap().to_owned();
            handler.route_admissions().insert(
                AGENT_ROUTE,
                RouteAdmission::from_bind(Some(reserved(&agent)), None),
            );
            discovery.participants["entorhinal"].hold(AgentRef::new(SESSION_BINDINGS_KIND, &agent));
            discovery.participants["runner"].hold(AgentRef::new("agent", &agent));
            Self {
                handler,
                discovery,
                prompt,
                agent,
                dir,
            }
        }

        fn store(&self) -> RegistryStore {
            self.handler.with_store(|store| Ok(store.clone())).unwrap()
        }

        fn runner(&self) -> &FakeParticipant {
            &self.discovery.participants["runner"]
        }

        fn bind(&self, session: &str, runner: &str) {
            self.store().apply_entry("fixture", "{}", "fixture", None, |tx| {
                tx.execute("INSERT INTO session_binding(ref_kind,ref,agent_id,harness,session_id,project_root,registered_by,registered_at_ms,runner) VALUES('session',?2,?1,'host',?2,'/project','host',1000,?3)",
                    rusqlite::params![self.agent, session, runner])?;
                Ok(())
            }).unwrap();
            self.runner().hold(AgentRef::new("session", session));
        }

        fn set_liveness(&self, session: &str, state: &str) {
            let mut liveness = self.handler.liveness.lock().unwrap();
            reconcile(&mut liveness);
            liveness
                .bus
                .apply(put(session, "host", session, state))
                .unwrap();
        }

        fn worker(&self) -> Worker {
            Worker {
                store: Arc::downgrade(&self.handler.store),
                sql_operations: Arc::new(SqlOperations::default()),
                door: self.handler.door_client.clone(),
                discovery: self.discovery.clone(),
                health: self.handler.health.clone(),
                clock: self.handler.clock,
                wake: self.handler.move_wake.clone(),
            }
        }

        async fn serve(&self, key: RouteKey, method: &str, params: Value) -> HandlerOutcome {
            self.handler
                .handle_served_request(&body(method, params), key)
                .await
        }

        async fn admit(&self, key: RouteKey) -> Result<Value, HandlerError> {
            self.handler.admit_archive(json!({"agent_id":self.agent,"request_key":"archive","protection":{"ticket":TICKET}}), key, Instant::now())
                .await.map(|bytes| serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn body(method: &str, params: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
    }

    fn result(outcome: HandlerOutcome) -> Value {
        match outcome {
            HandlerOutcome::Response(bytes) => {
                serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone()
            }
            other => panic!("expected a result, got {other:?}"),
        }
    }

    fn code(outcome: HandlerOutcome) -> String {
        match outcome {
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                code
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    struct Notices(tokio::sync::mpsc::UnboundedSender<Value>);

    #[async_trait]
    impl crate::watches::WatchTransport for Notices {
        async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
            self.0.send(serde_json::from_slice(&body).unwrap()).unwrap();
            Ok(())
        }

        async fn ended(&self) {
            std::future::pending().await
        }
    }

    async fn waiting_archive(f: &Fixture) -> String {
        install_observed_claim(&f.handler, &f.agent, HERE);
        f.bind("s", "runner");
        f.set_liveness("s", "active");
        f.runner()
            .set_busy(AgentRef::new("session", "s"), running("run-one"));
        f.admit(RELAY).await.unwrap()["cut_id"]
            .as_str()
            .unwrap()
            .into()
    }

    #[tokio::test]
    async fn archive_progress_watch_tracks_commits_and_a_late_watch_reads_cancelled() {
        let f = Fixture::new("archive-progress-watch", || 700).await;
        let cut = waiting_archive(&f).await;
        let args = json!({"cut_id":cut});
        let waiting = json!({"cut_id":cut,"agent_id":f.agent,"state":{
            "kind":"waiting_for_turn","module":"runner","run_id":"run-one","harness":"host","session":"s"
        }});
        assert_eq!(
            result(f.serve(SCOPED, ARCHIVE_STATUS, args.clone()).await),
            waiting
        );

        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        let watch_body = body(crate::watches::ARCHIVE, args.clone());
        let handler = f.handler.clone();
        let request = watch_body.clone();
        let watch =
            tokio::spawn(
                async move { handler.serve_watch(&Notices(send), &request, SCOPED).await },
            );
        let failed = json!({"cut_id":cut,"agent_id":f.agent,"state":{
            "kind":"failed","step":"waiting_for_turn","code":"cancelled"
        }});
        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(notices.recv().await.unwrap(), waiting);
            let mut row = f.store().agent_move(&cut).unwrap().unwrap();
            row.plan[WAIT]["turn"]["run_id"] = json!("run-two");
            f.store().update_agent_move(&row).unwrap();
            let mut changed = waiting;
            changed["state"]["run_id"] = json!("run-two");
            assert_eq!(notices.recv().await.unwrap(), changed);

            let reply = result(
                f.serve(
                    DIRECT,
                    ARCHIVE_CANCEL,
                    json!({"cut_id":cut,"request_key":"cancel"}),
                )
                .await,
            );
            assert_eq!(reply, json!({"cut_id":cut,"state":{"kind":"cancelling"}}));
            let mut final_notice = notices.recv().await.unwrap();
            if final_notice["state"]["kind"] == "cancelling" {
                final_notice = notices.recv().await.unwrap();
            }
            assert_eq!(final_notice, failed);
            assert!(matches!(watch.await.unwrap(), HandlerOutcome::Streamed));
            assert!(notices.recv().await.is_none());

            let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
            assert!(matches!(
                f.handler
                    .serve_watch(&Notices(send), &watch_body, RELAY)
                    .await,
                HandlerOutcome::Streamed
            ));
            assert_eq!(notices.recv().await.unwrap(), failed);
            assert!(notices.recv().await.is_none());
        })
        .await
        .expect("watch sends the committed snapshots and ends at failed");
        f.handler.stop_move_driver().await;
        let row = f.store().agent_move(&cut).unwrap().unwrap();
        assert!(row.claim_take_body.is_none());
        assert!(f.prompt.calls.lock().unwrap().is_empty());
        assert_eq!(
            result(
                f.serve(
                    RELAY,
                    ARCHIVE_CANCEL,
                    json!({"cut_id":cut,"request_key":"again"})
                )
                .await
            ),
            json!({"cut_id":cut,"state":failed["state"]})
        );
        f.handler.stop_move_driver().await;
    }

    #[tokio::test]
    async fn archive_progress_kind_and_swap_start_are_strict() {
        let f = Fixture::new("archive-progress-swap", || 700).await;
        let cut = waiting_archive(&f).await;
        let store = f.store();
        let mut row = store.agent_move(&cut).unwrap().unwrap();
        row.step = MoveStep::Written;
        row.claim_take_body = Some(json!({"swap":"started"}));
        store.checkpoint_agent_move(&row, false).unwrap();
        let args = json!({"cut_id":cut,"request_key":"cancel"});
        let status_args = json!({"cut_id":cut});
        assert_eq!(
            result(f.serve(RELAY, ARCHIVE_STATUS, status_args.clone()).await)["state"],
            json!({"kind":"moving_location"})
        );
        assert_eq!(
            code(f.serve(RELAY, ARCHIVE_CANCEL, args.clone()).await),
            "cancel_too_late"
        );
        assert_eq!(
            code(f.serve(RELAY, RESTORE_CANCEL, args.clone()).await),
            "unknown_cut"
        );
        assert_eq!(
            code(f.serve(RELAY, RESTORE_STATUS, status_args).await),
            "unknown_cut"
        );
        for key in [ENGRAM, OTHER, AGENT_ROUTE] {
            assert_eq!(
                code(f.serve(key, ARCHIVE_CANCEL, args.clone()).await),
                "caller_forbidden"
            );
        }
        assert!(store
            .agent_move(&cut)
            .unwrap()
            .unwrap()
            .abort_requested
            .is_none());

        row.reason = Some("location_moved".into());
        row.detail = Some(json!({"holder":AWAY}));
        row.plan["_source"]["failed_step"] = json!("moving_location");
        row.abort_requested = Some(json!({"reason":row.reason,"detail":row.detail}));
        store.checkpoint_agent_move(&row, false).unwrap();
        assert_eq!(
            cut_state(
                &store
                    .request_archive_cancel(&cut, MoveKind::Archive, 900)
                    .unwrap(),
                MoveKind::Archive
            ),
            json!({"kind":"cancelling"})
        );
        row.step = MoveStep::Aborted;
        store.checkpoint_agent_move(&row, true).unwrap();
        assert_eq!(
            result(f.serve(RELAY, ARCHIVE_CANCEL, args).await),
            json!({"cut_id":cut,"state":{
                "kind":"failed","step":"moving_location","code":"location_moved","detail":{"holder":AWAY}
            }})
        );
        row.cut_id = "plain-move".into();
        row.kind = None;
        row.request_key = None;
        row.abort_requested = None;
        row.protection_ticket = None;
        store.insert_agent_move(&row).unwrap();
        for method in [ARCHIVE_STATUS, RESTORE_STATUS] {
            assert_eq!(
                code(f.serve(RELAY, method, json!({"cut_id":"plain-move"})).await),
                "unknown_cut"
            );
        }
        for method in [ARCHIVE_CANCEL, RESTORE_CANCEL] {
            assert_eq!(
                code(
                    f.serve(
                        RELAY,
                        method,
                        json!({"cut_id":"plain-move","request_key":"cancel"})
                    )
                    .await
                ),
                "unknown_cut"
            );
        }
        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        let request = body(crate::watches::ARCHIVE, json!({"cut_id":"plain-move"}));
        assert_eq!(
            code(f.handler.serve_watch(&Notices(send), &request, RELAY).await),
            "unknown_cut"
        );
        assert!(notices.recv().await.is_none());
    }

    #[tokio::test]
    async fn restore_progress_watch_ends_at_done_and_cancel_refuses_swap_start() {
        let f = Fixture::new("restore-progress-watch", || 700).await;
        let store = f.store();
        let mut row = crate::session_move::archive_tests::row(
            "restore",
            MoveSide::Receiver,
            Some(MoveKind::Restore),
            json!({}),
        );
        row.agent_id = f.agent.clone();
        store.insert_agent_move(&row).unwrap();
        let params = json!({"cut_id":"restore"});
        assert_eq!(
            code(f.serve(RELAY, ARCHIVE_STATUS, params.clone()).await),
            "unknown_cut"
        );
        let initial = result(f.serve(RELAY, RESTORE_STATUS, params.clone()).await);
        assert_eq!(
            initial,
            json!({"cut_id":"restore","agent_id":f.agent,"state":{"kind":"taking_over"}})
        );
        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        let handler = f.handler.clone();
        let request = body(crate::watches::RESTORE, params);
        let watch =
            tokio::spawn(async move { handler.serve_watch(&Notices(send), &request, RELAY).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            assert_eq!(notices.recv().await.unwrap(), initial);
            row.plan = json!({"participants":[],"_receiver":{"restore":{"missing":[
                {"module":"optional","optional":true,"reason":"absent"}
            ]}}});
            store.checkpoint_agent_move(&row, false).unwrap();
            assert_eq!(
                notices.recv().await.unwrap()["state"],
                json!({"kind":"checking","missing":[
                    {"module":"optional","optional":true,"reason":"absent"}
                ]})
            );

            row.step = MoveStep::Imported;
            row.claim_take_body = Some(json!({"swap":"started"}));
            store.checkpoint_agent_move(&row, false).unwrap();
            assert_eq!(
                notices.recv().await.unwrap()["state"],
                json!({"kind":"claiming"})
            );
            let args = json!({"cut_id":"restore","request_key":"cancel"});
            assert_eq!(
                code(f.serve(RELAY, RESTORE_CANCEL, args.clone()).await),
                "cancel_too_late"
            );
            row.step = MoveStep::Done;
            store.checkpoint_agent_move(&row, false).unwrap();
            assert_eq!(
                notices.recv().await.unwrap()["state"],
                json!({"kind":"done"})
            );
            assert!(matches!(watch.await.unwrap(), HandlerOutcome::Streamed));
            assert!(notices.recv().await.is_none());
            assert_eq!(
                code(f.serve(RELAY, RESTORE_CANCEL, args).await),
                "cancel_too_late"
            );
        })
        .await
        .expect("watch sends restore status and ends at done");
    }

    #[tokio::test]
    async fn restore_progress_cancel_wins_against_stale_swap_and_replays_while_cancelling() {
        let f = Fixture::new("restore-progress-cancel", || 700).await;
        let store = f.store();
        let mut row = crate::session_move::archive_tests::row(
            "restore",
            MoveSide::Receiver,
            Some(MoveKind::Restore),
            json!({}),
        );
        row.agent_id = f.agent.clone();
        store.insert_agent_move(&row).unwrap();
        store
            .request_archive_cancel("restore", MoveKind::Restore, 701)
            .unwrap();
        row.claim_take_body = Some(json!({"swap":"attempt"}));
        let saved = store.checkpoint_agent_move(&row, false).unwrap();
        assert!(saved.claim_take_body.is_none());
        assert_eq!(saved.abort_requested.unwrap()["reason"], "operator");

        let reply = result(
            f.serve(
                RELAY,
                RESTORE_CANCEL,
                json!({"cut_id":"restore","request_key":"again"}),
            )
            .await,
        );
        assert_eq!(
            reply,
            json!({"cut_id":"restore","state":{"kind":"cancelling"}})
        );
        let (send, mut notices) = tokio::sync::mpsc::unbounded_channel();
        let request = body(crate::watches::RESTORE, json!({"cut_id":"restore"}));
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            f.handler.serve_watch(&Notices(send), &request, RELAY),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, HandlerOutcome::Streamed));
        let mut final_notice = notices.recv().await.unwrap();
        if final_notice["state"]["kind"] == "cancelling" {
            final_notice = notices.recv().await.unwrap();
        }
        assert_eq!(
            final_notice["state"],
            json!({"kind":"failed","step":"taking_over","code":"cancelled"})
        );
        assert!(store
            .agent_move("restore")
            .unwrap()
            .unwrap()
            .claim_take_body
            .is_none());
        f.handler.stop_move_driver().await;
    }

    fn running(run_id: &str) -> BusyRef {
        let mut sample: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/broca-busy-run-id-1201/running.json"
        ))
        .unwrap();
        let entry = &mut sample["result"]["refs"][0];
        entry["detail"]["run_id"] = json!(run_id);
        serde_json::from_value(entry.take()).unwrap()
    }

    #[tokio::test]
    async fn archive_admission_refuses_live_head_reports() {
        let f = Fixture::new("archive-head-reports", || 1000).await;
        let store = f.store();
        let writer = store.with_principal("test");
        writer
            .create_workspace_at(
                entorhinal_core::CreateWorkspaceRequest {
                    workspace_id: "W".into(),
                    name: "Workspace".into(),
                },
                1000,
            )
            .unwrap();
        let owner = "agent_1010101010101010";
        let report = "agent_2020202020202020";
        for (id, name, supervisor) in [(owner, "CEO", None), (report, "CTO", Some(owner))] {
            writer
                .agent_mutation_with_id(
                    "agent.create",
                    json!({
                        "role":"workspace_head", "name":name, "tag":"Workspace lead",
                        "workspace_id":"W", "supervisor_agent_id":supervisor, "request_key":name,
                    }),
                    1000,
                    Some(id),
                )
                .unwrap();
        }
        for route in [DIRECT, RELAY] {
            let refused = crate::served_vectors::refusal(
                f.serve(
                    route,
                    ARCHIVE,
                    json!({
                        "agent_id":owner,"request_key":"archive-owner",
                    }),
                )
                .await,
            );
            assert_eq!(refused["code"], "has_reports");
            assert_eq!(refused["detail"]["reports"], json!([report]));
        }
    }

    #[tokio::test]
    async fn archive_admission_route_and_location_refusals() {
        let f = Fixture::new("archive-routes", || 700).await;
        let args = json!({"agent_id":f.agent,"request_key":"archive"});
        f.store()
            .set_move_setting(entorhinal_core::move_store::MoveSetting {
                lid_close_moves: true,
            })
            .unwrap();
        for key in [ENGRAM, OTHER, AGENT_ROUTE, (999, 1)] {
            assert_eq!(
                code(f.serve(key, ARCHIVE, args.clone()).await),
                "caller_forbidden"
            );
        }
        for method in [ARCHIVE, RESTORE, ARCHIVE_CANCEL, RESTORE_CANCEL] {
            assert_eq!(
                code(f.serve(SCOPED, method, args.clone()).await),
                "flow_scope_not_admitted"
            );
            assert_eq!(
                code(
                    f.handler
                        .handle_request(&body(method, args.clone()), DIRECT)
                ),
                "served_path_required"
            );
        }
        install_observed_claim(&f.handler, &f.agent, AWAY);
        let error = f.admit(RELAY).await.unwrap_err();
        assert_eq!(error.code, "held_elsewhere");
        assert_eq!(
            error.detail.unwrap(),
            json!({"holder":AWAY,"holder_name":null,"epoch":1})
        );
        assert_eq!(
            code(
                f.serve(
                    RELAY,
                    crate::move_admission::MOVE,
                    json!({"agent_id":f.agent,"request_key":"move","to":HERE})
                )
                .await
            ),
            "not_holder"
        );
        assert!(f.prompt.calls.lock().unwrap().is_empty());
        let archived = Fixture::new("archive-archived", || 700).await;
        install_observed_archive(&archived.handler, &archived.agent);
        assert_eq!(
            archived.admit(RELAY).await.unwrap_err().code,
            "agent_archived"
        );
    }

    #[tokio::test]
    async fn archive_admission_busy_refusals_match_move_detail() {
        let f = Fixture::new("archive-admission-busy", || 700).await;
        install_observed_claim(&f.handler, &f.agent, HERE);
        f.bind("s", "runner");
        f.set_liveness("s", "active");
        let reference = AgentRef::new("session", "s");
        f.runner().set_busy(
            reference.clone(),
            BusyRef::new(BusyState::Busy).with_reason_code("delegated_work_open"),
        );
        let error = f.admit(RELAY).await.unwrap_err();
        assert_eq!(error.code, "delegated_work_open");
        assert_eq!(
            error.detail.unwrap()["refs"],
            json!([
                {"ref_kind":"session","ref":"s","participant":"agent.session_liveness","reason_code":"session_active","reason":null},
                {"ref_kind":"session","ref":"s","participant":"runner","reason_code":"delegated_work_open","reason":null}
            ])
        );
        f.runner()
            .set_busy(reference, BusyRef::new(BusyState::Idle));
        assert_eq!(f.admit(RELAY).await.unwrap_err().code, "agent_busy");
        f.runner().set_archive(false);
        let error = f.admit(RELAY).await.unwrap_err();
        assert_eq!(error.code, "archive_runner_unready");
        assert_eq!(error.detail, Some(json!({"module":"runner"})));
        assert!(f.store().list_open_agent_moves().unwrap().is_empty());
    }

    #[tokio::test]
    async fn archive_admission_presence_revalidates_residence_plan_and_label() {
        for change in ["residence", "plan", "label"] {
            let f = Fixture::new(change, || 700).await;
            install_observed_claim(&f.handler, &f.agent, HERE);
            let handler = f.handler.clone();
            let agent = f.agent.clone();
            let runner = f.discovery.participants["runner"].clone();
            let store = f.store();
            *f.prompt.on_prompt.lock().unwrap() = Some(Box::new(move || match change {
                "residence" => {
                    handler.hub_residence.lock().unwrap().take();
                    install_observed_claim(&handler, &agent, AWAY);
                }
                "plan" => runner.set_optional(),
                _ => {
                    store
                        .set_member_name(
                            MemberName {
                                author: HERE.into(),
                                display_name: "Studio".into(),
                            },
                            "test",
                        )
                        .unwrap();
                }
            }));
            assert_eq!(
                f.admit(DIRECT).await.unwrap_err().code,
                "operator_approval_stale",
                "{change}"
            );
            assert_eq!(
                f.prompt.calls.lock().unwrap().as_slice(),
                [format!("archive Fonso \"Archive me\" (\"{}\")", f.agent)]
            );
            assert!(f.store().list_open_agent_moves().unwrap().is_empty());
        }
        let f = Fixture::new("archive-turn-ends-in-prompt", || 700).await;
        install_observed_claim(&f.handler, &f.agent, HERE);
        f.bind("s", "runner");
        f.set_liveness("s", "idle");
        let runner = f.discovery.participants["runner"].clone();
        let reference = AgentRef::new("session", "s");
        runner.set_busy(reference.clone(), running("run-during-prompt"));
        *f.prompt.on_prompt.lock().unwrap() = Some(Box::new(move || {
            runner.set_busy(reference, BusyRef::new(BusyState::Idle));
        }));
        let reply = f.admit(DIRECT).await.unwrap();
        let row = f
            .store()
            .agent_move(reply["cut_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(row.step, MoveStep::Preparing);
    }

    #[tokio::test]
    async fn archive_admission_freezes_live_formats_and_keeps_ticket_out_of_views() {
        let f = Fixture::new("archive-row", || 700).await;
        install_observed_claim(&f.handler, &f.agent, HERE);
        f.store()
            .set_member_name(
                MemberName {
                    author: HERE.into(),
                    display_name: "Studio".into(),
                },
                "test",
            )
            .unwrap();
        install_observed_node(&f.handler, HERE, json!({"v":1,"box":HERE,"engram_hub_cuts":true,"written_at":10,"participants":[
            {"module":"entorhinal","optional":false,"ref_kinds":["package-closure","session-bindings"],
                "formats":{"writes":{"session-bindings":"bindings/1","package-closure":"pins/1"},"reads":[]}},
            {"module":"runner","optional":false,"ref_kinds":["agent","session"],"formats":{"writes":{},"reads":[]}}
        ]})).await;
        f.discovery.participants["entorhinal"].set_formats(
            cortexkit_role_agent_data::describe::Formats::new(
                [
                    (SESSION_BINDINGS_KIND.into(), "bindings/2".into()),
                    (PACKAGE_CLOSURE_KIND.into(), "pins/2".into()),
                ]
                .into(),
                vec!["bindings/2".into(), "pins/2".into()],
            ),
        );
        f.runner()
            .set_formats(cortexkit_role_agent_data::describe::Formats::new(
                [("agent".into(), "runner/1".into())].into(),
                vec!["runner/1".into()],
            ));
        // Keep the served driver waiting so this test can inspect admission
        // independently of the seal's later ticket cleanup.
        f.runner()
            .set_busy(AgentRef::new("agent", &f.agent), running("archive-row"));
        let reply = result(
            f.serve(
                RELAY,
                ARCHIVE,
                json!({"agent_id":f.agent,"request_key":"archive","protection":{"ticket":TICKET}}),
            )
            .await,
        );
        f.handler.stop_move_driver().await;
        let cut = reply["cut_id"].as_str().unwrap();
        assert_eq!(reply, json!({"cut_id":cut}));
        let mut row = f.store().agent_move(cut).unwrap().unwrap();
        assert_eq!(row.kind, Some(MoveKind::Archive));
        assert_eq!(row.step, MoveStep::WaitingForTurn);
        assert_eq!(row.side, MoveSide::Source);
        assert_eq!(row.peer, HERE);
        assert_eq!(row.request_body, Some(json!({"agent_id":f.agent})));
        assert_eq!(row.protection_ticket, Some(ProtectionTicket(TICKET.into())));
        assert_eq!(
            row.plan["participants"][0],
            json!({"module_id":"entorhinal","refs":[{"ref_kind":"session-bindings","ref":f.agent}],"external":[]})
        );
        assert_eq!(
            row.plan["formats"],
            json!({"entorhinal":{"session-bindings":"bindings/2"},"runner":{"agent":"runner/1"}})
        );
        let mut label = row.plan["label"].clone();
        let fingerprint = label
            .as_object_mut()
            .unwrap()
            .remove("avatarFingerprint")
            .unwrap();
        let fingerprint = fingerprint.as_str().unwrap();
        assert_eq!(fingerprint.len(), 32);
        assert!(fingerprint
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)));
        assert_eq!(
            label,
            json!({"agentId":f.agent,"name":"Archive me","computerName":"Studio","participants":[
                {"module":"entorhinal","format":"bindings/2"},
                {"module":"runner","format":"runner/1"},
            ]})
        );
        let serialized = serde_json::to_string(&row).unwrap();
        assert!(!serialized.contains(TICKET) && !serialized.contains("protection_ticket"));
        assert!(!format!("{row:?}").contains(TICKET));
        let status = f
            .serve(RELAY, crate::move_ops::STATUS, json!({"cut_id":cut}))
            .await;
        assert!(!format!("{status:?}").contains(TICKET));
        assert_eq!(code(status), "unknown_move");
        let replay = result(f.serve(RELAY, ARCHIVE, json!({"agent_id":f.agent,"request_key":"archive","protection":{"ticket":"replacement"}})).await);
        f.handler.stop_move_driver().await;
        assert_eq!(replay, reply);
        assert_eq!(
            f.store()
                .agent_move(cut)
                .unwrap()
                .unwrap()
                .protection_ticket,
            Some(ProtectionTicket(TICKET.into()))
        );
        row.step = MoveStep::Sealed;
        assert!(f
            .store()
            .checkpoint_agent_move(&row, false)
            .unwrap()
            .protection_ticket
            .is_none());
        assert!(f
            .store()
            .agent_move(cut)
            .unwrap()
            .unwrap()
            .protection_ticket
            .is_none());
    }

    #[test]
    fn archive_admission_label_displays_first_kind_without_defining_restore_formats() {
        use crate::session_move::{archive_tests::row, restore_plan::RestorePlan};
        let participants: Vec<MoveParticipant> = serde_json::from_value(json!([
            {"module_id":"one","refs":[{"ref_kind":"agent","ref":"a"},{"ref_kind":"session","ref":"r"}],"external":[]},
            {"module_id":"several","refs":[{"ref_kind":"session","ref":"r"},{"ref_kind":"agent","ref":"a"}],"external":[]},
            {"module_id":"none","refs":[{"ref_kind":"agent","ref":"a"},{"ref_kind":"session","ref":"r"}],"external":[]},
            {"module_id":"empty","refs":[],"external":[]}
        ])).unwrap();
        let formats: Formats = serde_json::from_value(json!({
            "one":{"agent":"shared/1","session":"shared/1","unadmitted":"unrelated/1"},
            "several":{"agent":"agent/1","session":"session/2"},
            "none":{"session":"session/2"},
        }))
        .unwrap();
        let display = label_participants(&participants, &formats);
        assert_eq!(
            serde_json::to_value(display).unwrap(),
            json!([
                {"module":"one","format":"shared/1"},
                {"module":"several","format":"agent/1"},
                {"module":"none","format":"none"},
            ])
        );
        let mut row = row(
            "display-only",
            MoveSide::Source,
            Some(MoveKind::Archive),
            json!({
                "participants":participants,"formats":formats,"label":{"participants":[{"module":"one","format":"shared/1"}]},
            }),
        );
        let plan = RestorePlan::from_archive(&row).unwrap();
        assert_eq!(
            plan.participants[1].formats,
            Some(formats["several"].clone())
        );
        row.plan["label"] = json!({"participants":[{"module":"several","format":"wrong/1"}]});
        assert_eq!(RestorePlan::from_archive(&row).unwrap(), plan);
    }

    #[tokio::test]
    async fn archive_admission_wait_clock_resumes_updates_run_and_caps_backoff() {
        static NOW: AtomicI64 = AtomicI64::new(700);
        let f = Fixture::new("archive-wait-clock", || NOW.load(Ordering::Relaxed)).await;
        install_observed_claim(&f.handler, &f.agent, HERE);
        install_observed_node(
            &f.handler,
            AWAY,
            json!({"v":1,"box":AWAY,"written_at":700,
            "participants":[],"install_pin_digest":null,"install_incarnation_digest":null,
            "install_trust_waiting":[]}),
        )
        .await;
        f.bind("s", "runner");
        f.set_liveness("s", "active");
        let reference = AgentRef::new("session", "s");
        f.runner().set_busy(reference.clone(), running("run-one"));
        assert_eq!(
            code(
                f.serve(
                    RELAY,
                    crate::move_admission::MOVE,
                    json!({
                        "agent_id":f.agent,"request_key":"move-while-running","to":AWAY,
                    })
                )
                .await
            ),
            "agent_busy"
        );
        let reply = f.admit(RELAY).await.unwrap();
        let cut = reply["cut_id"].as_str().unwrap();
        let read = || f.store().agent_move(cut).unwrap().unwrap();
        assert_eq!(read().step, MoveStep::WaitingForTurn);
        assert_eq!(
            read().plan[WAIT]["turn"],
            json!({"module":"runner","run_id":"run-one","harness":"host","session":"s"})
        );
        assert_eq!(read().plan[WAIT]["retry_at_ms"], 1700);

        // A new task has only the stored checkpoint and a liveness bus that
        // hasn't been reconciled yet. Neither losing the old process nor an
        // early wake should forget the turn or issue an early probe.
        let worker = f.worker();
        *f.handler.liveness.lock().unwrap() = LivenessState::default();
        f.runner()
            .set_busy(reference.clone(), BusyRef::new(BusyState::Idle));
        let calls = f.runner().calls().len();
        NOW.store(1699, Ordering::Relaxed);
        assert_eq!(
            wait_tick(&worker, cut, &f.handler.liveness).await.unwrap(),
            Some(Duration::from_millis(1))
        );
        assert_eq!(f.runner().calls().len(), calls);
        NOW.store(1700, Ordering::Relaxed);
        assert_eq!(
            wait_tick(&worker, cut, &f.handler.liveness).await.unwrap(),
            Some(Duration::from_secs(2))
        );
        assert_eq!(read().plan[WAIT]["turn"]["run_id"], "run-one");
        assert_eq!(read().step, MoveStep::WaitingForTurn);

        f.set_liveness("s", "active");
        f.runner().set_busy(reference.clone(), running("run-two"));
        for (now, after) in [(3700, 4), (7700, 8), (15700, 16), (31700, 30), (61700, 30)] {
            NOW.store(now, Ordering::Relaxed);
            assert_eq!(
                wait_tick(&worker, cut, &f.handler.liveness).await.unwrap(),
                Some(Duration::from_secs(after))
            );
            assert_eq!(read().plan[WAIT]["turn"]["run_id"], "run-two");
            assert_eq!(read().plan[WAIT]["retry_at_ms"], now + after as i64 * 1000);
        }
        f.runner()
            .set_busy(reference, BusyRef::new(BusyState::Idle));
        f.set_liveness("s", "idle");
        // The saved deadline is 91700. Seen from a clock that was set back by
        // more than any backoff, it is stale, so the archive goes on at once.
        NOW.store(91700 - 24 * 60 * 60 * 1000, Ordering::Relaxed);
        assert_eq!(
            wait_tick(&worker, cut, &f.handler.liveness).await.unwrap(),
            None
        );
        assert_eq!(read().step, MoveStep::Preparing);
        assert_eq!(read().attempts, 0);
        assert_eq!(
            read().protection_ticket,
            Some(ProtectionTicket(TICKET.into()))
        );
    }

    #[tokio::test]
    async fn archive_admission_wait_fails_from_waiting_for_new_nonparticipant_session() {
        static NOW: AtomicI64 = AtomicI64::new(700);
        let f = Fixture::new("archive-wait-failure", || NOW.load(Ordering::Relaxed)).await;
        install_observed_claim(&f.handler, &f.agent, HERE);
        f.bind("s", "runner");
        f.bind("other", "local-only-host");
        f.set_liveness("s", "active");
        f.runner()
            .set_busy(AgentRef::new("session", "s"), running("run-one"));
        let reply = f.admit(RELAY).await.unwrap();
        let cut = reply["cut_id"].as_str().unwrap();
        f.set_liveness("other", "active");
        NOW.store(1700, Ordering::Relaxed);
        f.handler.start_move_driver();
        f.handler.move_wake.notify_one();
        let row = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let row = f.worker().row(cut).await.unwrap();
                if row.step == MoveStep::Aborted {
                    break row;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the restarted driver dispatches the archive wait");
        f.handler.stop_move_driver().await;
        assert_eq!(row.reason.as_deref(), Some("agent_busy"));
        assert_eq!(row.plan[WAIT]["failed_step"], "waiting_for_turn");
        assert_eq!(
            row.detail.unwrap()["refs"][0],
            json!({"ref_kind":"session","ref":"other",
            "participant":"agent.session_liveness","reason_code":"session_active","reason":null})
        );
        assert!(row.protection_ticket.is_none());
    }
}
