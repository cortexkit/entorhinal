//! Check a move without side effects, then insert its durable checkpoint in a
//! transaction that prevents new session registrations from racing the move.

use super::{
    agent_ops::OperatorConfirmError,
    encode_result,
    hub_moves::{can_wait, Formats, Node, MOVE_WAITING_OP},
    hub_residence::Residence,
    participant_client::{
        self, AgentRef, EndAccountWaitError, ParticipantClient, PlannedParticipant,
    },
    participant_discovery::{
        discover_participants, discover_participants_with_capabilities, Participant,
    },
    sessions::MoveLiveness,
    shared_write::OPERATOR_BOUND,
    HandlerError, ProjectsHandler, RouteKey,
};
use cortexkit_role_agent_data::{
    busy::BusyState,
    describe::{PREPARE_OTHERS, PREPARE_RECEIVER_READS},
};
use entorhinal_core::{
    agent::{AgentRow, OPERATOR_SUMMARY_LIMIT},
    agent_waiting::WaitingRow,
    folder_presence,
    move_record::{MoveParticipant, MoveRef},
    move_store::{AgentMove, MoveKind, MoveSide, MoveStep},
    session_carry::{PACKAGE_CLOSURE_KIND, SESSION_BINDINGS_KIND},
    RegistryStore,
};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::session_move::DATA_REFS_FORMAT;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(super) const MOVE: &str = "agent.move";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveRequest {
    agent_id: String,
    to: String,
    request_key: String,
}

fn reply(row: &AgentMove) -> Result<Vec<u8>, HandlerError> {
    encode_result(json!({"cut_id":row.cut_id, "step":row.step}))
}

/// An `unknown_member` refusal that names the computers the operator can use.
/// `known` holds every other member display name, sorted. The `ck agents
/// move` text output prints the message, while `--json` also carries the
/// structured `detail`.
fn unknown_member_refusal(to: &str, known: Vec<String>) -> HandlerError {
    let message = if known.is_empty() {
        format!(
            "no computer is named \"{to}\" here; no computers are known here (names from ck projects log name)"
        )
    } else {
        format!(
            "no computer is named \"{to}\" here; known computers: {} (names from ck projects log name)",
            known.join(", ")
        )
    };
    HandlerError {
        code: "unknown_member".into(),
        message,
        detail: Some(json!({"to": to, "known": known})),
    }
}

/// A `project_not_checked_out` refusal that tells the operator how to add the
/// missing folder. Names in the message have control characters escaped, since
/// it is printed to a terminal; `detail` carries them as stored.
fn project_not_checked_out_refusal(
    agent_name: &str,
    project_id: &str,
    project_name: &str,
    peer: &str,
    peer_name: &str,
) -> HandlerError {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let computer = escape(peer_name);
    HandlerError {
        code: "project_not_checked_out".into(),
        message: format!(
            "{}'s project {} has no folder on {computer} yet. Add one on {computer} with: ck projects add-root {} <folder>",
            escape(agent_name),
            escape(project_name),
            escape(project_id),
        ),
        detail: Some(json!({
            "project_id": project_id,
            "project_name": project_name,
            "peer": peer,
            "peer_name": peer_name,
        })),
    }
}

fn workspace_not_checked_out_refusal(
    agent_name: &str,
    workspace_id: &str,
    workspace_name: &str,
    peer: &str,
    peer_name: &str,
) -> HandlerError {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let computer = escape(peer_name);
    HandlerError {
        code: "workspace_not_checked_out".into(),
        message: format!(
            "{}'s workspace {} has no folder on {computer} yet. Set one on {computer} with: ck workspaces root {} <folder>",
            escape(agent_name),
            escape(workspace_name),
            escape(workspace_id),
        ),
        detail: Some(json!({
            "workspace_id": workspace_id,
            "workspace_name": workspace_name,
            "peer": peer,
            "peer_name": peer_name,
        })),
    }
}

fn move_summary(name: &str, id: &str, peer: &str) -> String {
    use entorhinal_core::prompt_text::quote_verbatim as quote;
    format!(
        "move Fonso {} ({}) to {}",
        quote(name),
        quote(id),
        quote(peer)
    )
}

pub(super) fn module_display_name(
    module: &str,
    display_names: &BTreeMap<String, String>,
) -> String {
    if let Some(name) = display_names
        .get(module)
        .map(|name| name.trim())
        .filter(|name| !name.is_empty())
    {
        return name.to_owned();
    }
    if module == "entorhinal" {
        return "Fonsos and Projects".to_owned();
    }
    let title = module
        .split(['-', '_'])
        .filter(|word| !word.is_empty())
        .map(|word| {
            let mut chars = word.chars();
            let first = chars.next().unwrap();
            format!("{}{}", first.to_uppercase(), chars.as_str().to_lowercase())
        })
        .collect::<Vec<_>>()
        .join(" ");
    if title.is_empty() {
        module.to_owned()
    } else {
        title
    }
}

pub(super) fn part_unavailable_on_target(module: &str, part: &str, computer: &str) -> HandlerError {
    use cortexkit_causes::{Cause, Group, Value as CauseValue};
    use entorhinal_core::prompt_text::escape_untrusted as escape;

    let cause = Cause::new("move_part_not_on_target", Group::SETTINGS)
        .with_module(crate::MODULE_ID)
        .with_value("part", CauseValue::String(part.into()))
        .with_value("computer", CauseValue::String(computer.into()));
    HandlerError {
        code: "participant_unavailable_on_target".into(),
        message: format!(
            "{} isn't running on {}. Turn it on or install it there, then move the Fonso again.",
            escape(part),
            escape(computer)
        ),
        detail: Some(json!({"module": module, "causes": [cause]})),
    }
}

fn move_confirmation_for_modules(
    name: &str,
    id: &str,
    peer: &str,
    own: &str,
    waiting: &[&str],
    staying: &[&str],
    display_names: &BTreeMap<String, String>,
) -> Result<String, HandlerError> {
    let waiting: Vec<_> = waiting
        .iter()
        .map(|module| module_display_name(module, display_names))
        .collect();
    let staying: Vec<_> = staying
        .iter()
        .map(|module| module_display_name(module, display_names))
        .collect();
    let waiting: Vec<_> = waiting.iter().map(String::as_str).collect();
    let staying: Vec<_> = staying.iter().map(String::as_str).collect();
    move_confirmation(name, id, peer, own, &waiting, &staying)
}

/// The whole confirmation of a move: what moves where, the modules in `waiting`
/// that the Fonso can't use on `peer` until they are installed there, and the
/// modules in `staying` whose data stays on `own`. The prompt clips a longer
/// text at its end, where the consequences are, so past
/// [`OPERATOR_SUMMARY_LIMIT`] the modules are counted instead of named. A move
/// that still doesn't fit is refused rather than confirmed without them.
fn move_confirmation(
    name: &str,
    id: &str,
    peer: &str,
    own: &str,
    waiting: &[&str],
    staying: &[&str],
) -> Result<String, HandlerError> {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let summary = move_summary(name, id, peer);
    let (name, peer, own) = (escape(name), escape(peer), escape(own));
    let named = waiting
        .iter()
        .map(|module| {
            let module = escape(module);
            format!("; {name} can't use {module} on {peer} until it's installed there")
        })
        .chain(
            staying
                .iter()
                .map(|module| format!("; {} data stays on {own}", escape(module))),
        )
        .collect::<String>();
    let modules = |count: usize| match count {
        1 => "1 module".to_owned(),
        _ => format!("{count} modules"),
    };
    let mut counted = String::new();
    let mut shortest = String::new();
    if !waiting.is_empty() {
        let missing = modules(waiting.len());
        counted.push_str(&format!(
            "; {name} can't use {missing} on {peer} until installed there"
        ));
        shortest.push_str(&format!("; can't use {missing} there until installed"));
    }
    if !staying.is_empty() {
        let left = modules(staying.len());
        counted.push_str(&format!("; data of {left} stays on {own}"));
        shortest.push_str(&format!("; data of {left} stays on this computer"));
    }
    [named, counted, shortest]
        .into_iter()
        .map(|consequences| format!("{summary}{consequences}"))
        .find(|text| text.chars().count() <= OPERATOR_SUMMARY_LIMIT)
        .ok_or_else(|| {
            HandlerError::new(
                "operator_summary_too_long",
                "the move does not fit in one presence prompt",
            )
        })
}

#[test]
fn move_confirmation_uses_module_display_names() {
    let names = BTreeMap::from([
        (
            "cerebellum".to_owned(),
            " Browser and Computer Use ".to_owned(),
        ),
        ("unsafe".to_owned(), "Unsafe\nName".to_owned()),
        ("word-guard".to_owned(), "  ".to_owned()),
    ]);
    let text = move_confirmation_for_modules(
        "Ada",
        "ID",
        "desk",
        "home",
        &["cerebellum"],
        &["cerebellum"],
        &names,
    )
    .unwrap();
    assert_eq!(text, "move Fonso \"Ada\" (\"ID\") to \"desk\"; Ada can't use Browser and Computer Use on desk until it's installed there; Browser and Computer Use data stays on home");
    let text = move_confirmation_for_modules(
        "Ada",
        "ID",
        "desk",
        "home",
        &["word-guard"],
        &["unsafe"],
        &names,
    )
    .unwrap();
    assert_eq!(text, "move Fonso \"Ada\" (\"ID\") to \"desk\"; Ada can't use Word Guard on desk until it's installed there; Unsafe\\u{a}Name data stays on home");
    assert_eq!(
        module_display_name("entorhinal", &names),
        "Fonsos and Projects"
    );
    assert_eq!(module_display_name("--__", &names), "--__");
    assert_eq!(module_display_name("MIXED_case", &names), "Mixed Case");
}

#[test]
fn prompt_text_move_consequences_escape_names_and_never_get_clipped() {
    use entorhinal_core::prompt_text::fixtures::assert_prompt;
    assert_prompt(
        "move Fonso \"Ada\" (\"ID\") to \"Sample Name\"; Ada can't use quill on Sample Name until it's installed there",
        |peer| move_confirmation("Ada", "ID", peer, "own", &["quill"], &[]).unwrap(),
    );
    assert_prompt(
        "move Fonso \"Sample Name\" (\"ID\") to \"desk\"; Sample Name can't use quill on desk until it's installed there",
        |name| move_confirmation(name, "ID", "desk", "own", &["quill"], &[]).unwrap(),
    );
    let id = "agent_0123456789abcdef";
    let modules = ["module-a", "module-b", "module-c", "module-d", "module-e"];
    let own = "0123456789abcdef";
    assert_eq!(
        move_confirmation("Ada", id, "desk", own, &["quill"], &["notes"]).unwrap(),
        "move Fonso \"Ada\" (\"agent_0123456789abcdef\") to \"desk\"; Ada can't use quill on desk until it's installed there; notes data stays on 0123456789abcdef",
    );
    assert_eq!(
        move_confirmation("Ada", id, "desk", own, &modules, &modules).unwrap(),
        "move Fonso \"Ada\" (\"agent_0123456789abcdef\") to \"desk\"; Ada can't use 5 modules on desk until installed there; data of 5 modules stays on 0123456789abcdef",
    );
    // Long names leave room only for the shortest form, then for none.
    let long = "n".repeat(24);
    let text = move_confirmation(&long, id, &"p".repeat(30), own, &modules, &modules[..1]).unwrap();
    assert!(text.ends_with(
        "; can't use 5 modules there until installed; data of 1 module stays on this computer"
    ));
    assert!(text.chars().count() <= OPERATOR_SUMMARY_LIMIT);
    let refused =
        move_confirmation(&long, id, &"p".repeat(200), own, &modules, &modules).unwrap_err();
    assert_eq!(refused.code, "operator_summary_too_long");
}

#[test]
fn prompt_text_move_escapes_fonso_and_destination_names() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        r#"move Fonso "Sample Name" ("ID") to "Sample Name""#,
        |name| move_summary(name, "ID", name),
    );
    assert_eq!(
        move_summary(r"Team\Fonso", "ID", r"Fleet\Computer"),
        r#"move Fonso "Team\Fonso" ("ID") to "Fleet\Computer""#,
    );
}

impl ProjectsHandler {
    pub(super) async fn admit_move(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        // The commit refuses `waiting_changed` when a late import finished, or
        // a waiting row changed, after admission read the rows. Admission then
        // reads them again and plans the move afresh, asking the person again
        // since the plan they confirmed changed. A second change in that
        // window reaches the caller.
        match self.admit_move_once(params.clone(), key, received).await {
            Err(error) if error.code == "waiting_changed" => {
                self.admit_move_once(params, key, received).await
            }
            outcome => outcome,
        }
    }

    async fn admit_move_once(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admission_for(key);
        super::refuse_flow_write(MOVE, admission.flow_id.as_deref())?;
        let direct = admission.principal == Some(Principal::Direct);
        let paired_device = admission.paired_move_device().is_some();
        let engram = matches!(&admission.principal, Some(Principal::Reserved { module_id }) if module_id == "engram");
        if engram {
            if !self
                .move_sql(received, |handler| {
                    handler.with_store(RegistryStore::move_setting)
                })
                .await?
                .lid_close_moves
            {
                return Err(HandlerError::new(
                    "caller_forbidden",
                    "lid-close moves are off",
                ));
            }
        } else if !direct && !paired_device && !self.move_orchestrator(&admission).await {
            return Err(HandlerError::new(
                "caller_forbidden",
                "caller cannot move Fonsos",
            ));
        }
        self.require_unfenced()?;
        let request: MoveRequest = serde_json::from_value(params)
            .map_err(|e| HandlerError::new("invalid_request", e.to_string()))?;
        if request.request_key.is_empty() {
            return Err(HandlerError::new(
                "invalid_request",
                "request_key must be nonempty",
            ));
        }
        // The submitted target string, not its current resolved display name,
        // identifies a resend. A rename cannot redirect an admitted request.
        let request_body = json!({"agent_id":request.agent_id,"to":request.to});
        if let Some(bytes) = self
            .move_replay(received, &request.request_key, &request_body)
            .await?
        {
            return Ok(bytes);
        }
        if self.health.hub.movement.moves_held() {
            return Err(crate::hub_move::moving());
        }
        let agent_id = request.agent_id.clone();
        let agent = self
            .move_sql(received, move |handler| {
                if handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    store.hub_move_held(now)
                })? {
                    return Err(crate::hub_move::moving());
                }
                if !handler.with_store(RegistryStore::move_authority_cut_over)? {
                    return Err(HandlerError::new(
                        "authority_not_cut_over",
                        "Fonso identity authority is not cut over",
                    ));
                }
                if handler
                    .with_store(RegistryStore::identity_log_status)?
                    .state
                    != "enabled"
                {
                    return Err(HandlerError::new(
                        "identity_log_disabled",
                        "moves require the identity log enabled",
                    ));
                }
                handler
                    .with_store(|s| s.agent_row(&agent_id))?
                    .ok_or_else(|| HandlerError::new("unknown_agent", "unknown Fonso"))
            })
            .await?;
        if let Some(gone) = agent.gone() {
            return Err(HandlerError {
                code: "gone".into(),
                message: "Fonso is gone".into(),
                detail: Some(gone),
            });
        }
        if !self.hub_backend_selected() {
            return Err(HandlerError::new(
                "hub_not_ready",
                "hub move backend is not selected",
            ));
        }
        let hub = self
            .residence()
            .ok_or_else(|| HandlerError::new("hub_not_ready", "hub move watch is not installed"))?;
        let (mut claim_version, own) = hub.move_origin(&request.agent_id).await?;
        let to = request.to.clone();
        let (peer, peer_name, peer_has_name) = match self
            .move_sql(received, move |handler| {
                handler.with_agent_store(|s| s.resolve_move_member(&to))
            })
            .await
        {
            Err(error)
                if error.code == "unknown_member" && crate::hub_membership::box_id(&request.to) =>
            {
                (request.to.clone(), request.to.clone(), false)
            }
            Err(error) if error.code == "unknown_member" => {
                let own_box = own.clone();
                let known = self
                    .move_sql(received, move |handler| {
                        handler.with_store(|store| store.known_move_member_names(&own_box))
                    })
                    .await?;
                return Err(unknown_member_refusal(&request.to, known));
            }
            result => {
                let (peer, name) = result?;
                (peer, name, true)
            }
        };
        if hub.move_member(&peer).await?.is_none() {
            let own_box = own.clone();
            let known = self
                .move_sql(received, move |handler| {
                    handler.with_store(|store| store.known_move_member_names(&own_box))
                })
                .await?;
            return Err(unknown_member_refusal(&request.to, known));
        }
        if peer == own {
            return Err(HandlerError::new(
                "invalid_request",
                "target is this machine",
            ));
        }
        if let Err(error) = self.move_open_check(received, &request.agent_id).await {
            if error.code == "move_in_progress" {
                // Another resend can commit while the hub reads residence.
                // Replay that key before refusing the occupied slot.
                if let Some(bytes) = self
                    .move_replay(received, &request.request_key, &request_body)
                    .await?
                {
                    return Ok(bytes);
                }
            }
            return Err(error);
        }
        let agent_id = request.agent_id.clone();
        // Data references are planned and probed with the sessions, but only
        // `refs` are sessions whose liveness can be asked.
        let (refs, data_refs) = self
            .move_sql(received, move |handler| {
                handler.with_store(|s| {
                    Ok((
                        s.agent_bound_refs(&agent_id)?,
                        s.agent_data_refs(&agent_id)?,
                    ))
                })
            })
            .await?;
        check_live_ref_cap(&refs, &data_refs)?;
        let discovered =
            discover_participants_with_capabilities(self.participant_discovery.as_ref())
                .await
                .map_err(|e| HandlerError {
                    code: e.code().into(),
                    message: "participant unavailable".into(),
                    detail: Some(e.detail),
                })?;
        let end_account_wait = discovered.end_account_wait;
        let mut available = discovered.participants;
        // Entorhinal's own participant carries the agent's session bindings,
        // with their network history, in a stream of its own. Every enabled
        // entorhinal serves that participant, and discovery refuses the move
        // when a participant is unready, so outside test fixtures that leave
        // entorhinal out of discovery every agent with bindings carries them.
        let carrier = available.iter().any(|p| p.module_id == "entorhinal");
        if !data_refs.is_empty() && !carrier {
            // Without that stream the receiver would take each data reference
            // in the move record for a session.
            return Err(HandlerError {
                code: "participant_unavailable".into(),
                message: "entorhinal cannot carry the Fonso's data references".into(),
                detail: Some(json!({"module_id":"entorhinal"})),
            });
        }
        let agent_id = request.agent_id.clone();
        let carry_bindings = carrier
            && (!data_refs.is_empty()
                || self
                    .move_sql(received, move |handler| {
                        handler.with_store(|s| s.agent_has_bindings(&agent_id))
                    })
                    .await?);
        // Entorhinal participates in a move only to carry session bindings and
        // data references.
        if !carry_bindings {
            available.retain(|p| p.module_id != "entorhinal");
        }
        let mut plan = plan_move_participants(
            &available,
            &request.agent_id,
            &[&refs[..], &data_refs[..]].concat(),
            carry_bindings,
        )
        .await?;
        // Data still waiting here for a module travels as carried streams: its
        // module, even if it runs here now, takes no part in prepare or export.
        let agent_id = request.agent_id.clone();
        let waiting_rows: Vec<_> = self
            .move_sql(received, move |handler| {
                handler.with_store(|s| s.agent_waiting_rows(&agent_id))
            })
            .await?
            .into_iter()
            .filter(|row| !row.retired)
            .collect();
        if let Some(row) = waiting_rows.iter().find(|row| row.importing) {
            return Err(HandlerError {
                code: "move_in_progress".into(),
                message: "waiting data for the Fonso is being imported".into(),
                detail: Some(json!({"late_import":row.module})),
            });
        }
        let waits_readable = hub.fleet_advertises(MOVE_WAITING_OP).await?;
        if !waiting_rows.is_empty() && !waits_readable {
            return Err(waiting_unsupported(
                waiting_rows.iter().map(|r| r.module.as_str()),
            ));
        }
        plan.retain(|p| !waiting_rows.iter().any(|r| r.module == p.client.module_id));
        let (target, readiness) = match hub.watched_node_readiness(&peer).await? {
            Some((node, readiness)) => (Some(node), readiness),
            None => (None, None),
        };
        if let Some(node) = &target {
            check_receiver_support(
                &plan,
                node,
                !data_refs.is_empty(),
                &discovered.display_names,
                &agent.name,
                peer_has_name.then_some(peer_name.as_str()),
            )?;
        }
        self.move_target_folder(received, &hub, &agent, target.as_ref(), &peer, &peer_name)
            .await?;
        let carried = carried_participants(&waiting_rows);
        // The modules the destination doesn't run whose data will wait there,
        // as the person is told before confirming. Unknown without its record.
        let approved_waiting: Option<Vec<String>> = target.as_ref().map(|node| {
            let mut modules: Vec<String> = freeze_participants(&plan)
                .iter()
                .chain(&carried)
                .filter(|p| {
                    waits_readable
                        && can_wait(&p.module_id)
                        && !node.participants.iter().any(|t| t.module == p.module_id)
                })
                .map(|p| p.module_id.clone())
                .collect();
            modules.sort();
            modules
        });
        self.move_sql(received, move |handler| {
            let selection = handler.with_store(RegistryStore::catalog_install_selection)?;
            crate::move_readiness::check(&selection, readiness).map_err(Into::into)
        })
        .await?;
        if direct || paired_device {
            self.move_idle_allowing_account_pause(
                &request.agent_id,
                received,
                &refs,
                &plan,
                &end_account_wait,
            )
            .await?;
        }
        let mut confirmation = None;
        if direct || paired_device {
            let waiting: Vec<&str> = approved_waiting
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            let mut staying: Vec<&str> = Vec::new();
            if let Some(target) = &target {
                for participant in plan.iter().filter(|p| p.description.optional) {
                    let module = &participant.client.module_id;
                    if waiting.contains(&module.as_str()) {
                        continue;
                    }
                    if !target.participants.iter().any(|p| {
                        &p.module == module
                            && participant
                                .refs
                                .iter()
                                .all(|r| p.ref_kinds.contains(&r.ref_kind))
                    }) {
                        staying.push(module);
                    }
                }
            }
            let summary = move_confirmation_for_modules(
                &agent.name,
                &agent.agent_id,
                &peer_name,
                &own,
                &waiting,
                &staying,
                &discovered.display_names,
            )?;
            let mut guard = self.confirm_move_control(&summary, key, received).await?;
            let recheck = async {
                let (version, refreshed_own) = hub.move_origin(&request.agent_id).await?;
                if refreshed_own != own {
                    return Err(HandlerError::new(
                        "claim_integrity_failed",
                        "self author changed",
                    ));
                }
                self.move_open_check(received, &request.agent_id).await?;
                let (target, readiness) = hub.watched_node_readiness(&peer).await?.unzip();
                self.move_target_folder(received, &hub, &agent, target.as_ref(), &peer, &peer_name)
                    .await?;
                let readiness = readiness.flatten();
                self.move_sql(received, move |handler| {
                    let selection = handler.with_store(RegistryStore::catalog_install_selection)?;
                    crate::move_readiness::check(&selection, readiness).map_err(Into::into)
                })
                .await?;
                self.move_idle_or_end_account_wait(
                    &request.agent_id,
                    received,
                    &refs,
                    &plan,
                    &end_account_wait,
                )
                .await?;
                Ok::<_, HandlerError>(version)
            };
            let rechecked = tokio::select! {
                biased;
                _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
                result = recheck => result,
            };
            claim_version = match rechecked {
                Ok(version) => version,
                Err(error) => {
                    if error.code == "move_in_progress" {
                        if let Some(bytes) = self
                            .move_replay(received, &request.request_key, &request_body)
                            .await?
                        {
                            return Ok(bytes);
                        }
                    }
                    return Err(error);
                }
            };
            confirmation = Some(guard);
        } else {
            self.move_idle_or_end_account_wait(
                &request.agent_id,
                received,
                &refs,
                &plan,
                &end_account_wait,
            )
            .await?;
        }
        let mut participants = freeze_participants(&plan);
        participants.extend(carried);
        participants.sort_by(|a, b| a.module_id.cmp(&b.module_id));
        let carried_data = carried_data(&waiting_rows);
        let mut random = [0u8; 16];
        getrandom::getrandom(&mut random)
            .map_err(|e| HandlerError::new("storage_error", e.to_string()))?;
        let now = (self.clock)();
        let mut move_plan = json!({"agent_id":agent.agent_id,"from":own,"to":peer,"claim_version":claim_version,"hub_gen":claim_version,"participants":participants});
        move_plan["peer_label"] = json!(peer_name);
        let display_names: BTreeMap<_, _> = participants
            .iter()
            .filter_map(|p| {
                discovered
                    .display_names
                    .get(&p.module_id)
                    .map(|name| (&p.module_id, name))
            })
            .collect();
        if !display_names.is_empty() {
            move_plan["part_display_names"] = json!(display_names);
        }
        if !carried_data.is_empty() {
            move_plan["carried"] = Value::Object(carried_data);
        }
        if let Some(approved) = approved_waiting {
            move_plan["approved_waiting"] = json!(approved);
        }
        let others = prepare_others(&plan);
        if !others.is_empty() {
            move_plan["prepare_others"] = json!(others);
        }
        let receiver_reads = prepare_receiver_reads_for_move(&plan, target.as_ref());
        if !receiver_reads.is_empty() {
            move_plan["prepare_receiver_reads"] = json!(receiver_reads);
        }
        let row = AgentMove {
            cut_id: super::log_client::encode_hex(&random),
            agent_id: request.agent_id,
            side: MoveSide::Source,
            peer: peer.clone(),
            step: MoveStep::Preparing,
            plan: move_plan,
            request_body: Some(request_body),
            record_version: 0,
            claim_version: Some(claim_version),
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
            kind: None,
            archive_id: None,
            protection_ticket: None,
        };
        let row = self
            .move_sql(received, move |handler| {
                if confirmation.as_ref().is_some_and(|g| *g.cancelled.borrow()) {
                    return Err(OperatorConfirmError::Declined.into());
                }
                if handler.health.hub.movement.moves_held() {
                    return Err(crate::hub_move::moving());
                }
                let now = handler.with_store(|store| handler.hub_move_clock_ms(store))?;
                handler.with_agent_store(|s| {
                    s.admit_agent_move_with_data_refs(&row, &refs, &data_refs, now)
                })
            })
            .await?;
        reply(&row)
    }

    /// Refuse a move to a computer known to have no folder for the Fonso's
    /// project or workspace, before anyone confirms it or the Fonso is frozen.
    /// A computer publishes its folders only while every member lists
    /// `folder_presence.set`, so in a fleet with an older member, or without
    /// the target's node record, a missing row says nothing. The receiver
    /// still checks for a missing project folder itself.
    async fn move_target_folder(
        &self,
        received: Instant,
        hub: &Residence,
        agent: &AgentRow,
        target: Option<&Node>,
        peer: &str,
        peer_name: &str,
    ) -> Result<(), HandlerError> {
        if agent.project_id.is_none() && agent.workspace_id.is_none() {
            return Ok(());
        }
        if !target.is_some_and(|node| node.advertises(folder_presence::OP))
            || !hub.fleet_advertises(folder_presence::OP).await?
        {
            return Ok(());
        }
        let machine = peer.to_owned();
        if let Some(project_id) = agent.project_id.as_deref() {
            let id = project_id.to_owned();
            let project = self
                .move_sql(received, move |handler| {
                    handler.with_store(|s| s.project_folder_presence_for_move(&id, &machine))
                })
                .await?;
            if let Some(project) = project.filter(|p| !p.rootless && !p.present_on_machine) {
                return Err(project_not_checked_out_refusal(
                    &agent.name,
                    project_id,
                    &project.name,
                    peer,
                    peer_name,
                ));
            }
        } else if let Some(workspace_id) = agent.workspace_id.as_deref() {
            let id = workspace_id.to_owned();
            let workspace = self
                .move_sql(received, move |handler| {
                    handler.with_store(|s| s.workspace_folder_presence_for_move(&id, &machine))
                })
                .await?;
            if let Some(workspace) = workspace.filter(|w| !w.present_on_machine) {
                return Err(workspace_not_checked_out_refusal(
                    &agent.name,
                    workspace_id,
                    &workspace.name,
                    peer,
                    peer_name,
                ));
            }
        }
        Ok(())
    }

    async fn move_replay(
        &self,
        received: Instant,
        key: &str,
        body: &Value,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        let key = key.to_owned();
        let Some(row) = self
            .move_sql(received, move |handler| {
                handler.with_store(|s| s.agent_move_by_request_key(&key))
            })
            .await?
        else {
            return Ok(None);
        };
        if !row.replays(None, Some(body)) {
            return Err(HandlerError::new(
                "request_key_reused",
                "request key belongs to a different move request",
            ));
        }
        reply(&row).map(Some)
    }

    pub(super) async fn move_open_check(
        &self,
        received: Instant,
        agent_id: &str,
    ) -> Result<(), HandlerError> {
        let rows = self
            .move_sql(received, |handler| {
                handler.with_store(RegistryStore::list_open_agent_moves)
            })
            .await?;
        if let Some(row) = rows.iter().find(|row| row.agent_id == agent_id) {
            let mut detail = json!({"cut_id":row.cut_id,"step":row.step});
            if let Some(kind) = row.kind {
                detail["kind"] = json!(kind);
            }
            let message = match row.kind {
                Some(MoveKind::Archive) => "Fonso has an open archive",
                Some(MoveKind::Restore) => "Fonso has an open restore",
                None => "Fonso has an open move",
            };
            return Err(HandlerError {
                code: "move_in_progress".into(),
                message: message.into(),
                detail: Some(detail),
            });
        }
        if rows.len() >= 4 {
            return Err(HandlerError::new("move_cap", "four moves are already open"));
        }
        Ok(())
    }
}

pub(super) fn check_live_ref_cap(
    refs: &[MoveRef],
    data_refs: &[MoveRef],
) -> Result<(), HandlerError> {
    // Synthetic refs don't occupy a live session slot.
    let planned = refs.len() + data_refs.len();
    if planned > 256 {
        return Err(HandlerError {
            code: "live_ref_cap".into(),
            message: "too many live session references".into(),
            detail: Some(json!({"live_refs":planned,"cap":256})),
        });
    }
    Ok(())
}

const REFUSAL_MESSAGE_MAX_CHARS: usize = 240;

/// The participant's own explanation for a refusal, flattened to one line and
/// length-capped so an untrusted message cannot inject line breaks, terminal
/// control sequences, or unbounded text into error surfaces.
fn participant_refusal_message(error: &participant_client::ClientError) -> Option<String> {
    let participant_client::ClientError::Refused(refusal) = error else {
        return None;
    };
    let raw = refusal.message.as_deref()?;
    let mut cleaned = String::new();
    let mut pending_space = false;
    for ch in raw.chars() {
        if ch.is_whitespace() || ch.is_control() {
            pending_space = !cleaned.is_empty();
            continue;
        }
        if pending_space {
            cleaned.push(' ');
            pending_space = false;
        }
        cleaned.push(ch);
    }
    let capped: String = cleaned.chars().take(REFUSAL_MESSAGE_MAX_CHARS).collect();
    let capped = capped.trim_end();
    (!capped.is_empty()).then(|| capped.to_owned())
}

pub(super) async fn plan_move_participants(
    available: &[Participant],
    agent_id: &str,
    refs: &[MoveRef],
    carry_bindings: bool,
) -> Result<Vec<PlannedParticipant>, HandlerError> {
    let mut wire_refs: Vec<_> = refs
        .iter()
        .filter(|r| r.ref_kind != PACKAGE_CLOSURE_KIND)
        .map(|r| AgentRef::new(r.ref_kind.clone(), r.reference.clone()))
        .collect();
    if carry_bindings {
        wire_refs.push(AgentRef::new(SESSION_BINDINGS_KIND, agent_id));
    }
    let plan_error = |e: participant_client::PlanError| {
        let (detail, message) = match e {
            participant_client::PlanError::RefKindUnavailable(kind) => (
                json!({"ref_kind":kind}),
                "participant cannot cover move refs".into(),
            ),
            participant_client::PlanError::Participant { module_id, error } => {
                let message = participant_refusal_message(&error)
                    .map(|msg| format!("{module_id}: {msg}"))
                    .unwrap_or_else(|| "participant cannot cover move refs".into());
                let detail = json!({"module_id":module_id,"op":"agent_data.describe","error":format!("{error:?}")});
                (detail, message)
            }
        };
        HandlerError {
            code: "participant_unavailable".into(),
            message,
            detail: Some(detail),
        }
    };
    let described = participant_client::describe_participants(available)
        .await
        .map_err(plan_error)?;
    // Agent-wide data has no session binding; older participant sets need not carry it.
    if described
        .iter()
        .any(|p| p.description.ref_kinds.iter().any(|kind| kind == "agent"))
    {
        wire_refs.push(AgentRef::new("agent", agent_id));
    }
    let plan = participant_client::plan_participants(described, &wire_refs).map_err(plan_error)?;
    // The wire caps each participant's ref set independently of the session cap.
    if let Some(participant) = plan
        .iter()
        .max_by_key(|p| p.refs.len())
        .filter(|p| p.refs.len() > 256)
    {
        return Err(HandlerError {
            code: "live_ref_cap".into(),
            message: "too many participant references".into(),
            detail: Some(
                json!({"live_refs":refs.len(),"cap":256,"module_id":participant.client.module_id,"participant_refs":participant.refs.len()}),
            ),
        });
    }
    Ok(plan)
}

/// The planned modules whose `prepare` takes the rest of the cut in `others`.
/// Kept in the local checkpoint, so a restarted source repeats the same
/// request. Never add it to the move record's participants: older computers
/// refuse a record with an unknown member.
pub(super) fn prepare_others(plan: &[PlannedParticipant]) -> BTreeSet<String> {
    plan.iter()
        .filter(|p| {
            p.description
                .features
                .iter()
                .flatten()
                .any(|feature| feature == PREPARE_OTHERS)
        })
        .map(|p| p.client.module_id.clone())
        .collect()
}

pub(super) fn prepare_receiver_reads_for_move(
    plan: &[PlannedParticipant],
    target: Option<&Node>,
) -> BTreeMap<String, Vec<String>> {
    let Some(target) = target else {
        return BTreeMap::new();
    };
    prepare_receiver_reads(plan, |p| {
        let receiver = target
            .participants
            .iter()
            .find(|r| r.module == p.client.module_id)?;
        Some(receiver.formats.as_ref()?.reads.clone())
    })
}

pub(super) fn prepare_receiver_reads_for_archive(
    plan: &[PlannedParticipant],
) -> BTreeMap<String, Vec<String>> {
    prepare_receiver_reads(plan, |p| {
        let formats = Formats::from(p.description.formats.clone()?);
        formats.valid().then_some(formats.reads)
    })
}

fn prepare_receiver_reads(
    plan: &[PlannedParticipant],
    reads_for: impl Fn(&PlannedParticipant) -> Option<Vec<String>>,
) -> BTreeMap<String, Vec<String>> {
    plan.iter()
        .filter(|p| {
            p.description
                .features
                .iter()
                .flatten()
                .any(|feature| feature == PREPARE_RECEIVER_READS)
        })
        .filter_map(|p| {
            let mut reads = reads_for(p)?;
            let mut seen = BTreeSet::new();
            // An empty list still tells the participant that reads were advertised.
            reads.retain(|read| !read.is_empty() && seen.insert(read.clone()));
            Some((p.client.module_id.clone(), reads))
        })
        .collect()
}

/// Refuse a move that the receiver's published record says it can't take,
/// before anyone confirms the move and before anything is frozen: a required
/// module there that lacks a planned ref kind, or can't read a format this
/// computer writes. A module missing from the record is judged elsewhere.
fn check_receiver_support(
    plan: &[PlannedParticipant],
    target: &Node,
    carries_data_refs: bool,
    display_names: &BTreeMap<String, String>,
    agent_name: &str,
    peer_name: Option<&str>,
) -> Result<(), HandlerError> {
    let unreadable = |module: &str, kind: &str, format: &str| {
        let module_label = module_display_name(module, display_names);
        let message = if let Some(name) = peer_name.map(str::trim).filter(|name| !name.is_empty()) {
            format!("{name} has an older version of {module_label}. Update CortexKit on {name}, then move {agent_name} again.")
        } else {
            format!("The target computer has an older version of {module_label}. Update CortexKit on the target computer, then move {agent_name} again.")
        };
        HandlerError {
            code: "receiver_format_unsupported".into(),
            message,
            detail: Some(json!({"module":module,"ref_kind":kind,"format":format})),
        }
    };
    for participant in plan {
        let module = &participant.client.module_id;
        let receiver = target.participants.iter().find(|p| &p.module == module);
        if let Some(receiver) = receiver
            .filter(|receiver| !participant.description.optional && !receiver.ref_kinds.is_empty())
        {
            if let Some(missing) = participant
                .refs
                .iter()
                .find(|r| !receiver.ref_kinds.contains(&r.ref_kind))
            {
                let kind = &missing.ref_kind;
                return Err(HandlerError {
                    code: "participant_unavailable".into(),
                    message: format!("{module} on the receiver does not take {kind} data"),
                    detail: Some(json!({"module":module,"ref_kind":kind,"receiver":true})),
                });
            }
        }
        // Undeclared formats are unconfirmed, not compatible. But moves
        // between computers (unlike archives) worked before modules declared
        // formats, and some still don't, so only a declared mismatch stops
        // admission here; the receiver's import still checks what it can read.
        let (Some(source), Some(receiver)) = (
            participant.description.formats.as_ref(),
            receiver.and_then(|p| p.formats.as_ref()),
        ) else {
            continue;
        };
        for reference in &participant.refs {
            let kind = &reference.ref_kind;
            let Some(written) = source.writes.get(kind) else {
                continue;
            };
            if !Formats::can_read(Some(receiver), Some(written)) {
                return Err(unreadable(module, kind, written));
            }
        }
    }
    if carries_data_refs {
        // `describe` names v2 as the format entorhinal writes, so the loop
        // above never checks the one that carries data references.
        let formats = target
            .participants
            .iter()
            .find(|p| p.module == "entorhinal")
            .and_then(|p| p.formats.as_ref());
        if !Formats::can_read(formats, Some(DATA_REFS_FORMAT)) {
            return Err(unreadable(
                "entorhinal",
                SESSION_BINDINGS_KIND,
                DATA_REFS_FORMAT,
            ));
        }
    }
    Ok(())
}

pub(super) fn freeze_participants(plan: &[PlannedParticipant]) -> Vec<MoveParticipant> {
    plan.iter()
        .map(|p| MoveParticipant {
            module_id: p.client.module_id.clone(),
            optional: p.description.optional,
            refs: p
                .refs
                .iter()
                .map(|r| MoveRef {
                    ref_kind: r.ref_kind.clone(),
                    reference: r.r#ref.clone(),
                })
                .collect(),
            external: vec![],
            carried: false,
        })
        .collect()
}

pub(super) fn carried_participants(rows: &[WaitingRow]) -> Vec<MoveParticipant> {
    rows.iter()
        .map(|row| MoveParticipant {
            module_id: row.module.clone(),
            refs: row.refs.clone(),
            external: vec![],
            optional: false,
            carried: true,
        })
        .collect()
}

pub(super) fn carried_data(rows: &[WaitingRow]) -> serde_json::Map<String, Value> {
    rows.iter()
        .map(|row| {
            (
                row.module.clone(),
                json!({"cut_id":row.cut_id,"streams":row.streams}),
            )
        })
        .collect()
}

pub(super) fn waiting_unsupported<'a>(modules: impl Iterator<Item = &'a str>) -> HandlerError {
    HandlerError {
        code: "agent_data_waiting".into(),
        message: "some computers can't carry data still waiting for its module yet".into(),
        detail: Some(json!({"modules":modules.collect::<Vec<_>>()})),
    }
}

impl ProjectsHandler {
    pub(super) async fn discover_move_participants(
        &self,
    ) -> Result<Vec<Participant>, HandlerError> {
        discover_participants(self.participant_discovery.as_ref())
            .await
            .map_err(|e| HandlerError {
                code: e.code().into(),
                message: "participant unavailable".into(),
                detail: Some(e.detail),
            })
    }

    async fn move_idle(
        &self,
        received: Instant,
        refs: &[MoveRef],
        plan: &[PlannedParticipant],
    ) -> Result<(), HandlerError> {
        let busy = self.move_busy(received, refs, plan).await?;
        if busy.is_empty() {
            Ok(())
        } else {
            Err(busy_refusal("agent_busy", busy))
        }
    }

    /// Before "Verify it's you", allow a lone account-limit pause to reach the
    /// prompt, but never end it before the person confirms. Any other busy
    /// state refuses immediately.
    async fn move_idle_allowing_account_pause(
        &self,
        agent_id: &str,
        received: Instant,
        refs: &[MoveRef],
        plan: &[PlannedParticipant],
        end_account_wait: &BTreeSet<String>,
    ) -> Result<(), HandlerError> {
        let busy = self.move_busy(received, refs, plan).await?;
        if busy.is_empty()
            || account_limit_pause_only(agent_id, &busy, plan, end_account_wait).is_some()
        {
            Ok(())
        } else {
            Err(busy_refusal("agent_busy", busy))
        }
    }

    /// Check idle after confirmation (or directly for unconfirmed moves).
    /// When only an account-limit pause on a chat and that chat's settling
    /// session state block the move, ask the runner to end the pause and wait
    /// briefly for liveness to settle.
    async fn move_idle_or_end_account_wait(
        &self,
        agent_id: &str,
        received: Instant,
        refs: &[MoveRef],
        plan: &[PlannedParticipant],
        end_account_wait: &BTreeSet<String>,
    ) -> Result<(), HandlerError> {
        let busy = self.move_busy(received, refs, plan).await?;
        if busy.is_empty() {
            return Ok(());
        }
        let Some(client) = account_limit_pause_only(agent_id, &busy, plan, end_account_wait) else {
            return Err(busy_refusal("agent_busy", busy));
        };
        let end_deadline =
            (Instant::now() + Duration::from_secs(25)).min(received + OPERATOR_BOUND);
        let ended = match timeout_at(end_deadline, client.end_account_wait(agent_id)).await {
            Ok(Ok(ended)) => ended,
            Ok(Err(EndAccountWaitError::RetryableBusy { detail, message })) => {
                return Err(HandlerError {
                    code: "agent_busy".into(),
                    message: message
                        .unwrap_or_else(|| "the runner has not ended the account wait".into()),
                    detail: Some(json!({
                        "refs": busy,
                        "retryable": true,
                        "end_account_wait": detail,
                    })),
                });
            }
            Ok(Err(EndAccountWaitError::Refused(refusal))) => {
                return Err(end_account_wait_unavailable(
                    client,
                    json!({"refusal": {
                        "code": refusal.code,
                        "detail": refusal.detail,
                        "message": refusal.message,
                    }}),
                ));
            }
            Ok(Err(EndAccountWaitError::OutcomeUnknown)) => {
                return Err(end_account_wait_unavailable(
                    client,
                    json!({"error": "outcome_unknown"}),
                ));
            }
            Ok(Err(EndAccountWaitError::InvalidReply(message))) => {
                return Err(end_account_wait_unavailable(
                    client,
                    json!({"error": "invalid_reply", "message": message}),
                ));
            }
            Err(_) => {
                return Err(end_account_wait_unavailable(
                    client,
                    json!({"error": "timeout"}),
                ));
            }
        };
        if ended {
            let deadline = (Instant::now() + Duration::from_secs(5)).min(received + OPERATOR_BOUND);
            let mut last_busy = self.move_busy(received, refs, plan).await?;
            while !last_busy.is_empty() {
                if Instant::now() >= deadline {
                    return Err(busy_refusal("agent_busy", last_busy));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                last_busy = self.move_busy(received, refs, plan).await?;
            }
            Ok(())
        } else {
            self.move_idle(received, refs, plan).await
        }
    }

    pub(super) async fn move_busy(
        &self,
        received: Instant,
        refs: &[MoveRef],
        plan: &[PlannedParticipant],
    ) -> Result<Vec<Value>, HandlerError> {
        let answers = self.read_move_liveness(received, refs).await?;
        let probes: Vec<_> = plan
            .iter()
            .map(|p| BusyProbe {
                module: &p.client.module_id,
                refs: &p.refs,
                client: Some(&p.client),
            })
            .collect();
        Ok(move_busy(refs, answers, &probes).await)
    }
}

fn end_account_wait_unavailable(client: &ParticipantClient, extra: Value) -> HandlerError {
    let mut detail = json!({
        "module_id": client.module_id,
        "op": participant_client::END_ACCOUNT_WAIT_METHOD,
    });
    if let (Some(object), Value::Object(extra)) = (detail.as_object_mut(), extra) {
        object.extend(extra);
    }
    HandlerError {
        code: "participant_unavailable".into(),
        message: format!(
            "{} did not confirm ending the account wait",
            client.module_id
        ),
        detail: Some(detail),
    }
}

/// Fail closed unless the runner advertised `end-account-wait/v1`, the only
/// agent-level pause is `account_limit_pause` on this Fonso's own `agent` ref,
/// and every other busy entry is that exact chat settling with a planned
/// participant or `agent.session_liveness` (`session_active` only).
fn account_limit_pause_only<'a>(
    agent_id: &str,
    busy: &[Value],
    plan: &'a [PlannedParticipant],
    end_account_wait: &BTreeSet<String>,
) -> Option<&'a ParticipantClient> {
    let mut pauses = busy
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry["reason_code"].as_str() == Some("account_limit_pause"));
    let (pause_index, pause) = pauses.next()?;
    if pauses.next().is_some() {
        return None;
    }
    if pause["ref_kind"].as_str() != Some("agent") || pause["ref"].as_str() != Some(agent_id) {
        return None;
    }
    let module_id = pause["participant"].as_str()?;
    if !end_account_wait.contains(module_id) {
        return None;
    }
    let client = &plan
        .iter()
        .find(|participant| participant.client.module_id == module_id)?
        .client;
    let paused_ref = pause["detail"]["ref"]
        .as_str()
        .filter(|reference| !reference.is_empty())?;
    let paused_ref_kind = match pause["detail"].get("ref_kind") {
        None | Some(Value::Null) => None,
        Some(value) => match value.as_str() {
            Some(kind) if !kind.is_empty() => Some(kind),
            _ => return None,
        },
    };

    for (index, entry) in busy.iter().enumerate() {
        if index == pause_index {
            continue;
        }
        if entry["ref"].as_str() != Some(paused_ref) {
            return None;
        }
        let kind_matches = match paused_ref_kind {
            Some(kind) => entry["ref_kind"].as_str() == Some(kind),
            None => entry["ref_kind"]
                .as_str()
                .is_some_and(|kind| kind != "agent"),
        };
        if !kind_matches {
            return None;
        }
        if entry["participant"].as_str() == Some("agent.session_liveness") {
            if entry["reason_code"].as_str() != Some("session_active") {
                return None;
            }
            continue;
        }
        if matches!(
            entry["reason_code"].as_str(),
            Some("busy_unknown" | "liveness_unknown" | "delegated_work_open")
        ) {
            return None;
        }
        let participant_id = entry["participant"].as_str()?;
        let entry_kind = entry["ref_kind"].as_str()?;
        let covered = plan.iter().any(|participant| {
            participant.client.module_id == participant_id
                && participant
                    .refs
                    .iter()
                    .any(|held| held.ref_kind == entry_kind && held.r#ref == paused_ref)
        });
        if !covered {
            return None;
        }
    }
    Some(client)
}

pub(super) struct BusyProbe<'a> {
    pub(super) module: &'a str,
    pub(super) refs: &'a [AgentRef],
    pub(super) client: Option<&'a ParticipantClient>,
}

pub(super) fn busy_refusal(code: &str, busy: Vec<Value>) -> HandlerError {
    HandlerError {
        code: code.into(),
        message: "Fonso is not idle".into(),
        detail: Some(json!({"refs":busy})),
    }
}

pub(super) async fn move_busy(
    refs: &[MoveRef],
    answers: Vec<MoveLiveness>,
    plan: &[BusyProbe<'_>],
) -> Vec<Value> {
    let freezes = |runner: &str, reference: &MoveRef| {
        plan.iter().any(|p| {
            p.module == runner
                && p.refs.iter().any(|held| {
                    held.ref_kind == reference.ref_kind && held.r#ref == reference.reference
                })
        })
    };
    let mut busy = Vec::new();
    for (reference, answer) in refs.iter().zip(answers) {
        let (reason_code, reason) = match answer {
            MoveLiveness::Gone => continue,
            // An idle session is safe to move only when the module that
            // runs it takes part in the move for that exact ref: its
            // `prepare` refuses while a turn runs and freezes the session
            // before answering. A host that is not a participant (such as
            // an OpenCode or Pi process) can keep writing during the move,
            // so its session must be closed first.
            MoveLiveness::Idle {
                runner: Some(runner),
            } if freezes(&runner, reference) => continue,
            MoveLiveness::Idle { .. } | MoveLiveness::Active => ("session_active", None),
            MoveLiveness::Unknown(cause) => ("liveness_unknown", cause),
        };
        busy.push(json!({"ref_kind":reference.ref_kind,"ref":reference.reference,"participant":"agent.session_liveness",
                "reason_code":reason_code, "reason":reason}));
    }
    for participant in plan {
        let result = if let Some(client) = participant.client {
            client
                .busy(participant.refs)
                .await
                .map_err(|error| format!("Err({error:?})"))
        } else {
            Err("participant route unavailable".into())
        };
        match result {
            Ok(answer) if answer.refs.len() == participant.refs.len() => {
                for (reference, verdict) in participant.refs.iter().zip(answer.refs) {
                    if verdict.state != BusyState::Idle {
                        let mut entry = json!({"ref_kind":reference.ref_kind,"ref":reference.r#ref,"participant":participant.module,
                                "reason_code":verdict.reason_code,"reason":verdict.reason});
                        if let Some(detail) = verdict.detail {
                            entry["detail"] = detail;
                        }
                        busy.push(entry);
                    }
                }
            }
            answer => {
                let reason = match answer {
                    Ok(answer) => format!("Ok({answer:?})"),
                    Err(reason) => reason,
                };
                for reference in participant.refs {
                    busy.push(json!({"ref_kind":reference.ref_kind,"ref":reference.r#ref,"participant":participant.module,
                            "reason_code":"busy_unknown","reason":reason}));
                }
                if participant.refs.is_empty() {
                    busy.push(json!({"participant":participant.module,"reason_code":"busy_unknown","reason":reason}));
                }
            }
        }
    }
    busy
}

#[cfg(test)]
mod tests {
    use super::super::{
        agent_ops::{OperatorConfirmError, OperatorConfirmer},
        fake_daemon::{DaemonSnapshot, FakeDaemon},
        fake_participant::{Effect, FakeParticipant},
        log_client::{LogTransport, TransportError},
        participant_discovery::{provider_role, ParticipantDiscovery},
        sessions::{FakeResolver, ProviderResolution, ORCHESTRATOR_CAPABILITY},
        tests::{flow_stamp, reserved, scratch_descriptor},
        RouteAdmission,
    };
    use super::*;
    use async_trait::async_trait;
    use std::sync::{Arc, Mutex};
    use subc_client_rs::{HandlerOutcome, SupervisorListResponse};

    const DIRECT: RouteKey = (80, 1);
    const ORCH: RouteKey = (81, 1);
    const ENGRAM: RouteKey = (82, 1);
    const OTHER: RouteKey = (83, 1);
    const TARGET: &str = "02020202020202020202020202020202";

    #[derive(Default)]
    struct Prompt {
        summaries: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl OperatorConfirmer for Prompt {
        async fn confirm_operator(
            &self,
            summary: &str,
            _: RouteKey,
        ) -> Result<(), OperatorConfirmError> {
            self.summaries.lock().unwrap().push(summary.into());
            Ok(())
        }
    }

    struct Discovery {
        daemon: FakeDaemon,
        participant: Arc<FakeParticipant>,
        overrides: std::sync::Mutex<std::collections::BTreeMap<String, Arc<FakeParticipant>>>,
    }

    impl Discovery {
        fn use_participant(&self, module_id: &str, participant: Arc<FakeParticipant>) {
            self.overrides
                .lock()
                .unwrap()
                .insert(module_id.to_owned(), participant);
        }
    }

    #[async_trait]
    impl ParticipantDiscovery for Discovery {
        async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
            self.daemon.supervisor_list().await
        }

        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            self.daemon.table().await
        }

        async fn open_participant(
            &self,
            module_id: &str,
        ) -> Result<Arc<dyn LogTransport>, TransportError> {
            self.daemon.open_participant(module_id).await?;
            if let Some(participant) = self.overrides.lock().unwrap().get(module_id) {
                return Ok(participant.clone());
            }
            Ok(self.participant.clone())
        }
    }

    fn snapshot() -> DaemonSnapshot {
        DaemonSnapshot::new(
            1,
            vec![
                json!({"module_id":"data","state":"running","enabled":true,"live":true,"health":"ok"}),
            ],
            vec![
                json!({"module_id":"data","ready":true,"not_ready":null,"control_ops":[],"roles":[provider_role()],
                "capabilities":{"provides":["agent-data/v1"],"requires":[],"must_never_reach":[]}}),
            ],
        )
    }

    struct Fixture {
        handler: Arc<ProjectsHandler>,
        discovery: Arc<Discovery>,
        prompt: Arc<Prompt>,
        descriptor: cortexkit_store_types::StorageDescriptor,
        dir: std::path::PathBuf,
    }

    impl Fixture {
        async fn new(cut_over: bool) -> Self {
            let (dir, descriptor) = scratch_descriptor("move-admission");
            let f = Self::open(dir, descriptor, false);
            if cut_over {
                let mut source = f.descriptor.clone();
                source.backend = cortexkit_store_types::StorageBackend::Sqlite {
                    path: f.dir.join("snapshot.db").to_string_lossy().into_owned(),
                };
                source.storage_namespace.push_str("-source");
                let store = RegistryStore::open(&source).unwrap();
                store
                    .apply_entry("fixture", "{}", "fixture", None, |tx| {
                        tx.execute_batch("DROP TABLE agent_name_claim; DROP TABLE agent;")
                    })
                    .unwrap();
                drop(store);
                result(f.handler.handle_request(
                    &body(
                        "agent.import",
                        json!({"snapshot_path":f.dir.join("snapshot.db"),"request_key":"cutover"}),
                    ),
                    ORCH,
                ));
            }
            f
        }

        async fn migrated() -> Self {
            use crate::sharing_baselines::{artifacts, force_membership, rows, BASELINE_AGENT};
            let (dir, descriptor) = scratch_descriptor("move-admission-migrated");
            let cortexkit_store_types::StorageBackend::Sqlite { path } = &descriptor.backend else {
                unreachable!();
            };
            std::fs::copy(artifacts().join("native-installed.db"), path).unwrap();
            let pre = rusqlite::Connection::open(path).unwrap();
            assert_eq!(
                rows(&pre, "SELECT agent_id FROM claim_cache"),
                vec![vec![json!(BASELINE_AGENT)]]
            );
            drop(pre);

            let f = Self::open(dir, descriptor, true);
            assert!(f.handler.hub_backend_selected());
            force_membership(&f.handler, false);
            f.handler.catalog_sql.wait().await;
            assert_eq!(f.store().identity_log_status().unwrap().state, "enabled");
            assert!(f.store().move_authority_cut_over().unwrap());
            f
        }

        fn open(
            dir: std::path::PathBuf,
            descriptor: cortexkit_store_types::StorageDescriptor,
            migrated: bool,
        ) -> Self {
            let discovery = Arc::new(Discovery {
                daemon: FakeDaemon::new(snapshot()),
                participant: Arc::new(FakeParticipant::new(&["session"], vec![])),
                overrides: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            });
            let prompt = Arc::new(Prompt::default());
            let resolver = FakeResolver::new();
            resolver.set(
                ORCHESTRATOR_CAPABILITY,
                ProviderResolution::Provider("prefrontal".into()),
            );
            let mut handler = ProjectsHandler::with_runtime("0123456789abcdef".into(), || 700);
            handler.participant_discovery = discovery.clone();
            handler.operator_confirmer = prompt.clone();
            handler.provider_resolver = resolver;
            let store = RegistryStore::open(&descriptor).unwrap();
            if migrated {
                crate::sharing_baselines::install_handler(&handler, store);
            } else {
                *handler.store.lock().unwrap() = Some(store);
            }
            for (key, principal) in [
                (DIRECT, Principal::Direct),
                (ORCH, reserved("prefrontal")),
                (ENGRAM, reserved("engram")),
                (OTHER, reserved("other")),
            ] {
                handler
                    .route_admissions()
                    .insert(key, RouteAdmission::from_bind(Some(principal), None));
            }
            Self {
                handler: Arc::new(handler),
                discovery,
                prompt,
                descriptor,
                dir,
            }
        }

        fn store(&self) -> RegistryStore {
            self.handler.with_store(|s| Ok(s.clone())).unwrap()
        }

        async fn call(&self, key: RouteKey, method: &str, params: Value) -> HandlerOutcome {
            self.handler
                .handle_served_request(&body(method, params), key)
                .await
        }

        async fn create(&self) -> String {
            result(
                self.call(
                    ORCH,
                    "agent.create",
                    json!({"name":"ENTO","role":"assistant","tag":"test","request_key":"create"}),
                )
                .await,
            )["agent"]["agent_id"]
                .as_str()
                .unwrap()
                .into()
        }

        fn install_unselected_hub(&self) {
            self.store()
                .apply_entry("fixture.hub_state", "{}", "fixture", None, |tx| {
                    tx.execute(
                        "UPDATE identity_log_state SET state='enabled',hub_log_base=0 WHERE id=1",
                        [],
                    )?;
                    tx.execute(
                        "INSERT INTO member_name(author,display_name) VALUES(?1,'Studio')",
                        [TARGET],
                    )?;
                    Ok(())
                })
                .unwrap();
            assert!(!self.handler.hub_backend_selected());
            assert!(self.handler.residence().is_none());
        }

        async fn move_(&self, key: RouteKey, id: &str) -> HandlerOutcome {
            self.call(
                key,
                MOVE,
                json!({"agent_id":id,"to":"Studio","request_key":"move"}),
            )
            .await
        }

        fn assert_no_side_effects(&self) {
            assert!(self.prompt.summaries.lock().unwrap().is_empty());
            assert!(self.discovery.daemon.calls().is_empty());
            assert!(self.store().list_agent_moves().unwrap().is_empty());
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
            other => panic!("expected response: {other:?}"),
        }
    }

    fn code(outcome: HandlerOutcome) -> String {
        match outcome {
            HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } => {
                code
            }
            other => panic!("expected refusal: {other:?}"),
        }
    }

    async fn participant_busy_refusal(entry: Value) -> Value {
        let f = Fixture::new(false).await;
        let refs = [
            AgentRef::new("session", "s1"),
            AgentRef::new("session", "s2"),
        ];
        for reference in &refs {
            f.discovery.participant.hold(reference.clone());
        }
        f.discovery.participant.script(
            "agent_data.busy",
            Effect::Reply(json!({"refs":[{"state":"idle"}, entry]})),
        );
        let participants = discover_participants(f.discovery.as_ref()).await.unwrap();
        let described = participant_client::describe_participants(&participants)
            .await
            .unwrap();
        let plan = participant_client::plan_participants(described, &refs).unwrap();
        let refusal = f
            .handler
            .move_idle(Instant::now(), &[], &plan)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "agent_busy");
        refusal.detail.unwrap()
    }

    async fn describe_plan_error(module_id: &str, effect: Effect) -> HandlerError {
        let fake = Arc::new(FakeParticipant::new(&["session"], vec![]));
        fake.script("agent_data.describe", effect);
        let transport: Arc<dyn LogTransport> = fake;
        let participants = [Participant {
            module_id: module_id.into(),
            transport,
        }];
        plan_move_participants(&participants, "agent_0000000000000042", &[], true)
            .await
            .err()
            .expect("expected participant plan refusal")
    }

    #[tokio::test]
    async fn plan_move_participants_surfaces_describe_refusal_message() {
        let error = describe_plan_error(
            "opencode",
            Effect::Refuse(participant_client::Refusal {
                code: "unavailable".into(),
                detail: None,
                message: Some("OpenCode isn't installed on this computer".into()),
            }),
        )
        .await;
        assert_eq!(error.code, "participant_unavailable");
        assert_eq!(
            error.message,
            "opencode: OpenCode isn't installed on this computer"
        );
        let detail = error.detail.as_ref().unwrap();
        assert_eq!(detail["module_id"], "opencode");
        assert_eq!(detail["op"], "agent_data.describe");
        assert!(detail["error"]
            .as_str()
            .unwrap()
            .contains("OpenCode isn't installed on this computer"));
    }

    #[tokio::test]
    async fn plan_move_participants_refusal_message_is_cleaned_capped_and_fallback_kept() {
        let messy = describe_plan_error(
            "opencode",
            Effect::Refuse(participant_client::Refusal {
                code: "unavailable".into(),
                detail: None,
                message: Some(format!(
                    "  OpenCode\n\t isn't\r\ninstalled \x1b[31mhere\x1b[0m: {} ",
                    "a".repeat(300)
                )),
            }),
        )
        .await;
        let msg = messy.message.strip_prefix("opencode: ").unwrap();
        assert_eq!(msg.chars().count(), REFUSAL_MESSAGE_MAX_CHARS);
        assert!(!msg.chars().any(char::is_control));
        assert!(!msg.contains("  "));
        assert!(
            msg.starts_with("OpenCode isn't installed [31mhere [0m:"),
            "{msg}"
        );
        assert_eq!(messy.detail.unwrap()["module_id"], "opencode");

        for effect in [
            Effect::Refuse(participant_client::Refusal {
                code: "unavailable".into(),
                detail: None,
                message: Some(" \n\t \r\n ".into()),
            }),
            Effect::Refuse(participant_client::Refusal {
                code: "unavailable".into(),
                detail: None,
                message: None,
            }),
            Effect::Reply(json!({"unexpected": true})),
        ] {
            let error = describe_plan_error("opencode", effect).await;
            assert_eq!(error.code, "participant_unavailable");
            assert_eq!(error.message, "participant cannot cover move refs");
            let detail = error.detail.unwrap();
            assert_eq!(detail["module_id"], "opencode");
            assert_eq!(detail["op"], "agent_data.describe");
        }

        let uncovered = plan_move_participants(&[], "agent_0000000000000042", &[], true)
            .await
            .err()
            .expect("expected uncovered ref kind refusal");
        assert_eq!(uncovered.code, "participant_unavailable");
        assert_eq!(uncovered.message, "participant cannot cover move refs");
        assert_eq!(
            uncovered.detail,
            Some(json!({"ref_kind": SESSION_BINDINGS_KIND}))
        );
    }

    #[tokio::test]
    async fn participant_busy_detail_is_passed_through_to_the_matching_ref() {
        let detail = json!({
            "open_work":[{"kind":"worker","id":"w1","title":"t","state":"running"}],
            "total":1,
        });
        let refusal = participant_busy_refusal(json!({
            "state":"busy",
            "reason_code":"delegated_work_open",
            "reason":"Delegated work is still open",
            "detail":detail,
        }))
        .await;
        assert_eq!(
            refusal,
            json!({"refs":[{
                "ref_kind":"session","ref":"s2","participant":"data",
                "reason_code":"delegated_work_open","reason":"Delegated work is still open",
                "detail":detail,
            }]})
        );
    }

    // Prefrontal's published `agent_data.busy` detail captures (one unfinished
    // delegation, and 55 cut to keep the entry under its limit) live in
    // `tests/fixtures/prefrontal-agent-data-busy-detail-v1/replies.json`
    // (prefrontal commit cac848bf7c). Each busy entry must refuse the move as
    // `agent_busy` with its `detail` passed through byte-for-byte and its
    // `reason_code` kept.
    #[tokio::test]
    async fn prefrontal_busy_detail_samples_refuse_the_move_as_agent_busy() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/prefrontal-agent-data-busy-detail-v1");
        let replies: Value = serde_json::from_slice(
            &std::fs::read(root.join("replies.json")).expect("busy detail samples are present"),
        )
        .expect("busy detail samples are JSON");
        let cases = replies.as_array().expect("busy detail samples are a list");
        assert_eq!(
            cases
                .iter()
                .map(|case| case["name"].as_str().unwrap_or("<unnamed>"))
                .collect::<Vec<_>>(),
            ["one-item", "truncated"],
            "the published case list changed"
        );
        let mut failures = Vec::new();
        for case in cases {
            let name = case["name"].as_str().unwrap_or("<unnamed>");
            let entries = case["reply"]["result"]["refs"]
                .as_array()
                .unwrap_or_else(|| panic!("{name}: busy reply has no refs"));
            if entries.len() != 1 {
                failures.push(format!("{name}: expected one busy entry"));
                continue;
            }
            let entry = &entries[0];
            if entry["reason_code"] != json!("delegated_work_open") {
                failures.push(format!("{name}: reason_code is not kept"));
                continue;
            }
            let refusal = participant_busy_refusal(entry.clone()).await;
            let expected = json!({"refs": [{
                "ref_kind": "session", "ref": "s2", "participant": "data",
                "reason_code": entry["reason_code"],
                "reason": entry["reason"],
                "detail": entry["detail"],
            }]});
            if refusal != expected {
                failures.push(format!("{name}: agent_busy detail differs"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    // Broca's `agent_data.busy` run-id captures (a running turn naming its
    // run, a queued send, and an idle session) live in
    // `tests/fixtures/broca-busy-run-id-1201/running.json` and its siblings
    // (broca serve path `busy_names_the_running_run_without_changing_other_replies`).
    // The running entry must refuse the move as `agent_busy` with its
    // `detail` (`run_id`) passed through byte-for-byte and its `reason_code`
    // kept. The queued entry refuses without `detail`, and the idle entry
    // lets the move continue. Queued and idle entries carry no `detail`.
    #[tokio::test]
    async fn broca_busy_run_id_samples_refuse_the_move_as_agent_busy() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/broca-busy-run-id-1201");
        let running: Value = serde_json::from_slice(
            &std::fs::read(root.join("running.json")).expect("busy running sample is present"),
        )
        .expect("busy running sample is JSON");
        let queued: Value = serde_json::from_slice(
            &std::fs::read(root.join("queued.json")).expect("busy queued sample is present"),
        )
        .expect("busy queued sample is JSON");
        let idle: Value = serde_json::from_slice(
            &std::fs::read(root.join("idle.json")).expect("busy idle sample is present"),
        )
        .expect("busy idle sample is JSON");
        let running_entry = running["result"]["refs"]
            .as_array()
            .and_then(|entries| entries.first())
            .unwrap_or_else(|| panic!("running: busy reply has no refs"))
            .clone();
        let queued_entry = queued["result"]["refs"]
            .as_array()
            .and_then(|entries| entries.first())
            .unwrap_or_else(|| panic!("queued: busy reply has no refs"))
            .clone();
        let idle_entry = idle["result"]["refs"]
            .as_array()
            .and_then(|entries| entries.first())
            .unwrap_or_else(|| panic!("idle: busy reply has no refs"))
            .clone();
        assert_eq!(
            running_entry["state"],
            json!("busy"),
            "running: state is not kept"
        );
        assert_eq!(
            running_entry["reason_code"],
            json!("run_active"),
            "running: reason_code is not kept"
        );
        assert_eq!(
            running_entry["detail"],
            json!({"run_id": "synthetic-run"}),
            "running: detail does not name its run"
        );
        assert_eq!(
            queued_entry["state"],
            json!("busy"),
            "queued: state is not kept"
        );
        assert_eq!(
            queued_entry["reason_code"],
            json!("send_queued"),
            "queued: reason_code is not kept"
        );
        assert!(
            queued_entry.get("detail").is_none(),
            "queued: entry must carry no detail"
        );
        assert_eq!(
            idle_entry["state"],
            json!("idle"),
            "idle: state is not kept"
        );
        assert!(
            idle_entry.get("detail").is_none(),
            "idle: entry must carry no detail"
        );
        assert!(
            idle_entry.get("reason_code").is_none(),
            "idle: entry must carry no reason_code"
        );
        let refusal = participant_busy_refusal(running_entry.clone()).await;
        let expected = json!({"refs": [{
            "ref_kind": "session", "ref": "s2", "participant": "data",
            "reason_code": running_entry["reason_code"],
            "reason": running_entry["reason"],
            "detail": running_entry["detail"],
        }]});
        assert_eq!(refusal, expected, "running: agent_busy detail differs");
        let refusal = participant_busy_refusal(queued_entry.clone()).await;
        let expected = json!({"refs": [{
            "ref_kind": "session", "ref": "s2", "participant": "data",
            "reason_code": queued_entry["reason_code"],
            "reason": queued_entry["reason"],
        }]});
        assert_eq!(refusal, expected, "queued: agent_busy refusal differs");
        assert!(
            refusal["refs"][0].get("detail").is_none(),
            "queued: refusal must carry no detail"
        );
        let f = Fixture::new(false).await;
        let refs = [
            AgentRef::new("session", "s1"),
            AgentRef::new("session", "s2"),
        ];
        for reference in &refs {
            f.discovery.participant.hold(reference.clone());
        }
        f.discovery.participant.script(
            "agent_data.busy",
            Effect::Reply(json!({"refs":[{"state":"idle"}, idle_entry]})),
        );
        let participants = discover_participants(f.discovery.as_ref()).await.unwrap();
        let described = participant_client::describe_participants(&participants)
            .await
            .unwrap();
        let plan = participant_client::plan_participants(described, &refs).unwrap();
        f.handler
            .move_idle(Instant::now(), &[], &plan)
            .await
            .expect("idle: the move continues");
    }

    // Thalamus's recorded `agent_data.busy` replies for OpenCode 2, Pi and
    // Claude Code live in `tests/fixtures/thalamus-agent-data-moves-v2/<host>/`
    // (`busy-running.json` and `busy-idle.json`; checksums are pinned in
    // `participant_client_thalamus_samples_tests`). A running entry must
    // refuse the move as `agent_busy` with its `detail` (`run_id`) passed
    // through unchanged and its `reason_code` kept; an idle entry lets the
    // move continue.
    #[tokio::test]
    async fn thalamus_busy_samples_refuse_a_running_session_and_pass_an_idle_one() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/thalamus-agent-data-moves-v2");
        let entry = |host: &str, step: &str| -> Value {
            let name = format!("{host}/{step}.json");
            let reply: Value = serde_json::from_slice(
                &std::fs::read(root.join(&name)).unwrap_or_else(|e| panic!("{name}: {e}")),
            )
            .unwrap_or_else(|e| panic!("{name}: {e}"));
            let entries = reply["result"]["refs"]
                .as_array()
                .unwrap_or_else(|| panic!("{name}: busy reply has no refs"));
            assert_eq!(entries.len(), 1, "{name}: one busy entry");
            entries[0].clone()
        };
        for host in ["opencode2", "pi", "claude-code"] {
            let running = entry(host, "busy-running");
            assert!(
                running["detail"]["run_id"].is_string(),
                "{host}: running entry names its run"
            );
            let refusal = participant_busy_refusal(running.clone()).await;
            let expected = json!({"refs": [{
                "ref_kind": "session", "ref": "s2", "participant": "data",
                "reason_code": running["reason_code"],
                "reason": running["reason"],
                "detail": running["detail"],
            }]});
            assert_eq!(refusal, expected, "{host}: agent_busy detail differs");

            let idle = entry(host, "busy-idle");
            let f = Fixture::new(false).await;
            let refs = [
                AgentRef::new("session", "s1"),
                AgentRef::new("session", "s2"),
            ];
            for reference in &refs {
                f.discovery.participant.hold(reference.clone());
            }
            f.discovery.participant.script(
                "agent_data.busy",
                Effect::Reply(json!({"refs":[{"state":"idle"}, idle]})),
            );
            let participants = discover_participants(f.discovery.as_ref()).await.unwrap();
            let described = participant_client::describe_participants(&participants)
                .await
                .unwrap();
            let plan = participant_client::plan_participants(described, &refs).unwrap();
            f.handler
                .move_idle(Instant::now(), &[], &plan)
                .await
                .unwrap_or_else(|e| panic!("{host}: idle must let the move continue: {e:?}"));
        }
    }

    #[tokio::test]
    async fn participant_busy_detail_is_omitted_when_absent() {
        let refusal = participant_busy_refusal(json!({"state":"busy"})).await;
        assert_eq!(
            refusal,
            json!({"refs":[{
                "ref_kind":"session","ref":"s2","participant":"data",
                "reason_code":null,"reason":null,
            }]})
        );
    }

    fn existing_move(id: &str, key: &str, target: &str) -> AgentMove {
        AgentMove {
            cut_id: format!("{key:0<32}"),
            agent_id: id.into(),
            side: MoveSide::Source,
            peer: TARGET.into(),
            step: MoveStep::Preparing,
            plan: json!({"agent_id":id,"from":"01".repeat(16),"to":TARGET,
                "claim_version":1,"hub_gen":1,"participants":[]}),
            request_body: Some(json!({"agent_id":id,"to":target})),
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
            request_key: Some(key.into()),
            attempts: 0,
            activated_at_ms: None,
            created_at_ms: 700,
            updated_at_ms: 700,
            kind: None,
            archive_id: None,
            protection_ticket: None,
        }
    }

    #[tokio::test]
    async fn move_open_check_names_archives_and_restores_without_changing_moves() {
        let f = Fixture::new(true).await;
        for (i, kind, message, step, detail_kind) in [
            (1, None, "Fonso has an open move", "preparing", None),
            (
                2,
                Some(MoveKind::Archive),
                "Fonso has an open archive",
                "preparing",
                Some("archive"),
            ),
            (
                3,
                Some(MoveKind::Restore),
                "Fonso has an open restore",
                "picked_up",
                Some("restore"),
            ),
        ] {
            let id = format!("agent_{i:016x}");
            let mut row = existing_move(&id, &format!("{i:x}"), TARGET);
            row.kind = kind;
            if kind == Some(MoveKind::Restore) {
                row.side = MoveSide::Receiver;
                row.step = MoveStep::PickedUp;
            }
            f.store().insert_agent_move(&row).unwrap();
            let error = f
                .handler
                .move_open_check(Instant::now(), &id)
                .await
                .unwrap_err();
            assert_eq!(error.code, "move_in_progress");
            assert_eq!(error.message, message);
            let mut detail = json!({"cut_id":row.cut_id,"step":step});
            if let Some(kind) = detail_kind {
                detail["kind"] = json!(kind);
            }
            assert_eq!(error.detail, Some(detail));
        }
    }

    #[tokio::test]
    async fn admission_and_validation_precede_the_unselected_backend_refusal() {
        let f = Fixture::migrated().await;
        let id = crate::sharing_baselines::BASELINE_AGENT;
        assert!(super::super::MUTATING_METHODS.contains(&MOVE));
        assert!(super::super::SELF_ADMITTED_METHODS.contains(&MOVE));
        assert!(!super::super::agent_operation_description(MOVE).is_empty());
        assert_eq!(
            code(f.handler.handle_request(&body(MOVE, json!({})), DIRECT)),
            "served_path_required"
        );
        assert_eq!(code(f.move_(OTHER, id).await), "caller_forbidden");
        assert_eq!(code(f.move_(ENGRAM, id).await), "caller_forbidden");
        f.handler.route_admissions().insert(
            OTHER,
            RouteAdmission::from_bind(Some(Principal::Direct), Some(&flow_stamp(Some("flow")))),
        );
        assert_eq!(code(f.move_(OTHER, id).await), "flow_scope_not_admitted");
        for bad in [
            json!({}),
            json!({"agent_id":id,"to":"Studio","request_key":""}),
            json!({"agent_id":id,"to":"Studio","request_key":"move","extra":true}),
        ] {
            assert_eq!(code(f.call(DIRECT, MOVE, bad).await), "invalid_request");
        }
        for caller in [DIRECT, ORCH] {
            assert_eq!(code(f.move_(caller, id).await), "hub_not_ready");
        }
        f.store()
            .set_move_setting(entorhinal_core::move_store::MoveSetting {
                lid_close_moves: true,
            })
            .unwrap();
        assert_eq!(code(f.move_(ENGRAM, id).await), "hub_not_ready");
        f.store()
            .apply_entry("fixture.retire", "{}", "fixture", None, |tx| {
                assert_eq!(
                    tx.execute(
                        "UPDATE agent SET terminal_reason='retired',terminal_at_ms=701 WHERE agent_id=?1",
                        [id]
                    )?,
                    1
                );
                Ok(())
            })
            .unwrap();
        for caller in [DIRECT, ENGRAM] {
            assert_eq!(code(f.move_(caller, id).await), "gone");
        }
        f.assert_no_side_effects();
    }

    #[tokio::test]
    async fn authority_identity_unknown_and_gone_keep_their_order() {
        let f = Fixture::new(false).await;
        assert_eq!(
            code(f.move_(DIRECT, "unknown").await),
            "authority_not_cut_over"
        );
        let f = Fixture::new(true).await;
        assert_eq!(
            code(f.move_(DIRECT, "unknown").await),
            "identity_log_disabled"
        );
        let id = f.create().await;
        f.install_unselected_hub();
        assert_eq!(code(f.move_(ORCH, "unknown").await), "unknown_agent");
        assert_eq!(code(f.move_(ORCH, &id).await), "hub_not_ready");
        f.assert_no_side_effects();

        let f = Fixture::new(true).await;
        let id = f.create().await;
        result(
            f.call(
                ORCH,
                "agent.dispose",
                json!({"agent_id":id,"request_key":"dispose"}),
            )
            .await,
        );
        f.install_unselected_hub();
        assert_eq!(code(f.move_(ORCH, &id).await), "gone");
        assert_eq!(code(f.move_(ORCH, "unknown").await), "unknown_agent");
        f.assert_no_side_effects();
    }

    #[tokio::test]
    async fn request_key_replay_precedes_selection_and_target_rename() {
        let f = Fixture::migrated().await;
        let id = crate::sharing_baselines::BASELINE_AGENT;
        f.store()
            .set_member_name(
                entorhinal_core::shared_entry::MemberName {
                    author: TARGET.into(),
                    display_name: "Studio".into(),
                },
                "fixture",
            )
            .unwrap();
        let row = existing_move(id, "move", "Studio");
        let expected = result(HandlerOutcome::Response(reply(&row).unwrap()));
        f.store().insert_agent_move(&row).unwrap();
        assert_eq!(result(f.move_(ORCH, id).await), expected);
        assert_eq!(result(f.move_(DIRECT, id).await), expected);
        f.store()
            .set_member_name(
                entorhinal_core::shared_entry::MemberName {
                    author: TARGET.into(),
                    display_name: "Renamed".into(),
                },
                "fixture",
            )
            .unwrap();
        assert_eq!(result(f.move_(ORCH, id).await), expected);
        assert_eq!(
            code(
                f.call(
                    ORCH,
                    MOVE,
                    json!({"agent_id":id,"to":"Renamed","request_key":"move"}),
                )
                .await
            ),
            "request_key_reused"
        );
        assert_eq!(code(f.move_(OTHER, id).await), "caller_forbidden");
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
        assert!(f.discovery.daemon.calls().is_empty());
        assert_eq!(f.store().list_agent_moves().unwrap(), vec![row]);
    }

    /// A Fonso held here whose data participant writes format `writer`.
    async fn held_fonso(writer: Option<&str>) -> (Fixture, String) {
        use crate::hub_residence::install_observed_claim;
        use cortexkit_role_agent_data::describe::{DescribeReply, Formats};

        let f = Fixture::new(true).await;
        let agent = f.create().await;
        install_observed_claim(&f.handler, &agent, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        let mut description = DescribeReply::new(vec!["agent".into()], vec![], false);
        if let Some(writer) = writer {
            description = description.with_formats(Formats::new(
                [("agent".into(), writer.into())].into(),
                vec![writer.into()],
            ));
        }
        f.discovery.participant.hold(AgentRef::new("agent", &agent));
        f.discovery
            .participant
            .script("agent_data.describe", Effect::Reply(json!(description)));
        (f, agent)
    }

    async fn format_move(writer: Option<&str>, reader: Option<&str>) -> (Fixture, String) {
        use crate::hub_residence::install_observed_node;

        let (f, agent) = held_fonso(writer).await;
        let mut target = json!({"module":"data","optional":false,"ref_kinds":["agent"]});
        if let Some(reader) = reader {
            target["formats"] = json!({"writes":{"agent":"data/1"},"reads":[reader]});
        }
        install_observed_node(
            &f.handler,
            TARGET,
            json!({"v":1,"box":TARGET,"engram_hub_cuts":true,"written_at":700,
                "participants":[target],"install_pin_digest":null,
                "install_incarnation_digest":null,"install_trust_waiting":[]}),
        )
        .await;
        (f, agent)
    }

    #[test]
    fn move_receiver_reads_snapshot_keeps_empty_and_omits_unknown_receivers() {
        use cortexkit_role_agent_data::describe::DescribeReply;

        let plan: Vec<_> = ["full", "empty", "unknown", "missing", "legacy"]
            .into_iter()
            .map(|module| {
                let mut description = DescribeReply::new(vec!["agent".into()], vec![], false);
                if module != "legacy" {
                    description = description
                        .with_features(vec![PREPARE_RECEIVER_READS.into()])
                        .unwrap();
                }
                PlannedParticipant {
                    client: ParticipantClient::new(&Participant {
                        module_id: module.into(),
                        transport: Arc::new(FakeParticipant::new(&["agent"], vec![])),
                    }),
                    refs: vec![],
                    description,
                }
            })
            .collect();
        let target: Node = serde_json::from_value(json!({"v":1,"box":TARGET,"written_at":700,
        "participants":[
            {"module":"full","optional":false,"ref_kinds":["agent"],
                "formats":{"writes":{},"reads":["test/v2","","test/v1","test/v2"]}},
            {"module":"empty","optional":false,"ref_kinds":["agent"],
                "formats":{"writes":{},"reads":[]}},
            {"module":"unknown","optional":false,"ref_kinds":["agent"]},
            {"module":"legacy","optional":false,"ref_kinds":["agent"],
                "formats":{"writes":{},"reads":["test/v1"]}}
        ]}))
        .unwrap();
        assert_eq!(
            json!(prepare_receiver_reads_for_move(&plan, Some(&target))),
            json!({"empty":[],"full":["test/v2","test/v1"]})
        );
        assert!(prepare_receiver_reads_for_move(&plan, None).is_empty());
    }

    #[test]
    fn archive_receiver_reads_snapshot_uses_only_valid_local_formats_and_feature() {
        use cortexkit_role_agent_data::describe::{DescribeReply, Formats};

        let plan: Vec<_> = [
            ("full", Some(vec!["test/v2", "test/v1", "test/v2"])),
            ("invalid", Some(vec![""])),
            ("empty", Some(vec![])),
            ("unknown", None),
            ("legacy", Some(vec!["test/v1"])),
        ]
        .into_iter()
        .map(|(module, reads)| {
            let mut description = DescribeReply::new(vec!["agent".into()], vec![], false);
            if module != "legacy" {
                description = description
                    .with_features(vec![PREPARE_RECEIVER_READS.into()])
                    .unwrap();
            }
            if let Some(reads) = reads {
                description = description.with_formats(Formats::new(
                    BTreeMap::new(),
                    reads.into_iter().map(str::to_owned).collect(),
                ));
            }
            PlannedParticipant {
                client: ParticipantClient::new(&Participant {
                    module_id: module.into(),
                    transport: Arc::new(FakeParticipant::new(&["agent"], vec![])),
                }),
                refs: vec![],
                description,
            }
        })
        .collect();
        assert_eq!(
            json!(prepare_receiver_reads_for_archive(&plan)),
            json!({"empty":[],"full":["test/v2","test/v1"]})
        );
    }

    #[test]
    fn receiver_format_guidance_names_computer_module_and_fonso() {
        use cortexkit_role_agent_data::describe::{DescribeReply, Formats};

        let participant = Participant {
            module_id: "basal".into(),
            transport: Arc::new(FakeParticipant::new(&["agent"], vec![])),
        };
        let plan = vec![PlannedParticipant {
            client: ParticipantClient::new(&participant),
            refs: vec![AgentRef::new("agent", "fern-shop")],
            description: DescribeReply::new(vec!["agent".into()], vec![], false).with_formats(
                Formats::new(
                    [("agent".into(), "basal-flows/2".into())].into(),
                    vec!["basal-flows/2".into()],
                ),
            ),
        }];
        let target: Node = serde_json::from_value(json!({"v":1,"box":TARGET,"written_at":700,
            "participants":[{"module":"basal","optional":false,"ref_kinds":["agent"],
                "formats":{"writes":{"agent":"basal-flows/1"},"reads":["basal-flows/1"]}}]}))
        .unwrap();
        let names = BTreeMap::from([("basal".into(), "Automations".into())]);
        let error =
            check_receiver_support(&plan, &target, false, &names, "fern-shop", Some("Willow"))
                .unwrap_err();
        assert_eq!(error.code, "receiver_format_unsupported");
        assert_eq!(error.message, "Willow has an older version of Automations. Update CortexKit on Willow, then move fern-shop again.");
        assert_eq!(
            error.detail,
            Some(json!({"module":"basal","ref_kind":"agent","format":"basal-flows/2"}))
        );

        let error = check_receiver_support(
            &plan,
            &target,
            false,
            &BTreeMap::new(),
            "fern-shop",
            Some("  "),
        )
        .unwrap_err();
        assert_eq!(error.message, "The target computer has an older version of Basal. Update CortexKit on the target computer, then move fern-shop again.");

        let error = check_receiver_support(&[], &target, true, &BTreeMap::new(), "fern-shop", None)
            .unwrap_err();
        assert_eq!(error.message, "The target computer has an older version of Fonsos and Projects. Update CortexKit on the target computer, then move fern-shop again.");
        assert_eq!(
            error.detail,
            Some(
                json!({"module":"entorhinal","ref_kind":SESSION_BINDINGS_KIND,"format":DATA_REFS_FORMAT})
            )
        );
    }

    #[tokio::test]
    async fn plain_move_format_mismatch_refuses_before_freeze() {
        let (f, agent) = format_move(Some("data/2"), Some("data/1")).await;
        let outcome = f
            .call(
                DIRECT,
                MOVE,
                json!({"agent_id":agent,"to":TARGET,"request_key":"move"}),
            )
            .await;
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = outcome
        else {
            panic!("expected a format refusal: {outcome:?}");
        };
        assert_eq!(code, "receiver_format_unsupported");
        assert_eq!(message, "The target computer has an older version of Data. Update CortexKit on the target computer, then move ENTO again.");
        assert_eq!(
            detail,
            json!({"module":"data","ref_kind":"agent","format":"data/2"})
        );
        assert!(f.store().list_agent_moves().unwrap().is_empty());
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
        let calls = f.discovery.participant.wire_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "agent_data.describe");
    }

    #[tokio::test]
    async fn plain_move_format_matching_or_undeclared_proceeds() {
        for (writer, reader) in [
            (Some("data/2"), Some("data/2")),
            (None, Some("data/1")),
            (Some("data/2"), None),
        ] {
            let (f, agent) = format_move(writer, reader).await;
            let admitted = result(
                f.call(
                    DIRECT,
                    MOVE,
                    json!({"agent_id":agent,"to":TARGET,"request_key":"move"}),
                )
                .await,
            );
            assert_eq!(admitted["step"], "preparing");
            let cut = admitted["cut_id"].as_str().unwrap();
            let row = f.store().agent_move(cut).unwrap().unwrap();
            assert_eq!(row.plan["participants"][0]["module_id"], "data");
            assert_eq!(row.plan["participants"][0]["refs"][0]["ref_kind"], "agent");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn install_readiness_refuses_a_legacy_node_before_checkpoint() {
        crate::two_machine_acceptance::drive(async {
            let f = Fixture::new(true).await;
            let agent = f.create().await;
            crate::hub_residence::install_observed_claim(&f.handler, &agent, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
            crate::hub_residence::install_observed_node(&f.handler, TARGET,
                json!({"v":1,"box":TARGET,"engram_hub_cuts":true,"written_at":700,"participants":[]})).await;
            let outcome = f.call(DIRECT, MOVE, json!({"agent_id":agent,"to":TARGET,"request_key":"legacy-node"})).await;
            let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
                panic!("expected a readiness refusal: {outcome:?}");
            };
            assert_eq!(code, "install_set_not_ready");
            assert_eq!(detail["published"], json!({"pin_digest":null,"incarnation_digest":null}));
            assert!(f.store().list_agent_moves().unwrap().is_empty());
            assert!(f.prompt.summaries.lock().unwrap().is_empty());
            assert!(f.discovery.participant.wire_calls().iter().all(|(op, _)| op == "agent_data.describe"));
        }).await;
    }

    #[tokio::test]
    async fn unknown_move_target_names_known_computers() {
        let (f, agent) = format_move(None, None).await;
        for (author, name) in [
            ("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "Here"),
            ("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "vm-scratch"),
            ("cccccccccccccccccccccccccccccccc", "ufuk-mac"),
        ] {
            f.store()
                .set_member_name(
                    entorhinal_core::shared_entry::MemberName {
                        author: author.into(),
                        display_name: name.into(),
                    },
                    "fixture",
                )
                .unwrap();
        }
        let outcome = f
            .call(
                ORCH,
                MOVE,
                json!({"agent_id":agent,"to":"mac-studio","request_key":"move"}),
            )
            .await;
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = outcome
        else {
            panic!("expected an unknown_member refusal: {outcome:?}");
        };
        assert_eq!(code, "unknown_member");
        assert_eq!(
            detail,
            json!({"to":"mac-studio","known":["ufuk-mac","vm-scratch"]})
        );
        assert_eq!(
            message,
            "no computer is named \"mac-studio\" here; known computers: ufuk-mac, vm-scratch (names from ck projects log name)"
        );
        assert!(f.store().list_agent_moves().unwrap().is_empty());
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
    }

    const SOURCE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const THIRD: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    struct FolderCase {
        /// The target and the third computer list `folder_presence.set`.
        target_lists_op: bool,
        third_lists_op: bool,
        rootless: bool,
        /// Computers that published a folder for the project or workspace.
        folders: &'static [&'static str],
    }

    const NO_FOLDER: FolderCase = FolderCase {
        target_lists_op: true,
        third_lists_op: true,
        rootless: false,
        folders: &[SOURCE, THIRD],
    };

    async fn folder_move_fleet(case: &FolderCase) -> (Fixture, String) {
        use crate::hub_residence::install_observed_node;
        let (f, agent) = held_fonso(None).await;
        for (computer, lists_op) in [
            (SOURCE, true),
            (TARGET, case.target_lists_op),
            (THIRD, case.third_lists_op),
        ] {
            let ops = if lists_op {
                vec![folder_presence::OP]
            } else {
                vec![]
            };
            install_observed_node(
                &f.handler,
                computer,
                json!({"v":1,"box":computer,"engram_hub_cuts":true,"written_at":700,
                    "participants":[{"module":"data","optional":false,"ref_kinds":["agent"]}],
                    "shared_ops":ops,"install_pin_digest":null,
                    "install_incarnation_digest":null,"install_trust_waiting":[]}),
            )
            .await;
        }
        (f, agent)
    }

    /// A Fonso named ENTO on project "Field notes" in a fleet of three.
    async fn folder_move(case: &FolderCase) -> (Fixture, String) {
        let (f, agent) = folder_move_fleet(case).await;
        f.store()
            .apply_entry("fixture.folders", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO project(project_id,name,rootless) VALUES('pj-field','Field notes',?1)",
                    [case.rootless],
                )?;
                tx.execute(
                    "UPDATE agent SET role='head',project_id='pj-field' WHERE agent_id=?1",
                    [&agent],
                )?;
                tx.execute(
                    "INSERT INTO member_name(author,display_name) VALUES(?1,'Studio')",
                    [TARGET],
                )?;
                for computer in case.folders {
                    tx.execute(
                        "INSERT INTO folder_presence VALUES(?1,'project','pj-field',NULL)",
                        [computer],
                    )?;
                }
                // A folder for something else on the target doesn't count.
                tx.execute(
                    "INSERT INTO folder_presence VALUES(?1,'workspace','pj-field',NULL)",
                    [TARGET],
                )?;
                Ok(())
            })
            .unwrap();
        (f, agent)
    }

    async fn workspace_folder_move(case: &FolderCase) -> (Fixture, String) {
        let (f, agent) = folder_move_fleet(case).await;
        f.store()
            .apply_entry("fixture.folders", "{}", "fixture", None, |tx| {
                tx.execute(
                    "INSERT INTO workspace(workspace_id,name) VALUES('wk-field','Field notes')",
                    [],
                )?;
                tx.execute(
                    "UPDATE agent SET role='workspace_head',workspace_id='wk-field' WHERE agent_id=?1",
                    [&agent],
                )?;
                tx.execute(
                    "INSERT INTO member_name(author,display_name) VALUES(?1,'Studio')",
                    [TARGET],
                )?;
                for computer in case.folders {
                    tx.execute(
                        "INSERT INTO folder_presence VALUES(?1,'workspace','wk-field',NULL)",
                        [computer],
                    )?;
                }
                // A project folder with the same id doesn't count as a workspace folder.
                tx.execute(
                    "INSERT INTO folder_presence VALUES(?1,'project','wk-field',NULL)",
                    [TARGET],
                )?;
                Ok(())
            })
            .unwrap();
        (f, agent)
    }

    fn assert_no_folder_refusal(outcome: HandlerOutcome) {
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = outcome
        else {
            panic!("expected a project_not_checked_out refusal: {outcome:?}");
        };
        assert_eq!(code, "project_not_checked_out");
        assert_eq!(
            message,
            "ENTO's project Field notes has no folder on Studio yet. Add one on Studio with: ck projects add-root pj-field <folder>"
        );
        assert_eq!(
            detail,
            json!({"project_id":"pj-field","project_name":"Field notes","peer":TARGET,"peer_name":"Studio"})
        );
    }

    fn assert_no_workspace_folder_refusal(outcome: HandlerOutcome) {
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = outcome
        else {
            panic!("expected a workspace_not_checked_out refusal: {outcome:?}");
        };
        assert_eq!(code, "workspace_not_checked_out");
        assert_eq!(
            message,
            "ENTO's workspace Field notes has no folder on Studio yet. Set one on Studio with: ck workspaces root wk-field <folder>"
        );
        assert_eq!(
            detail,
            json!({"workspace_id":"wk-field","workspace_name":"Field notes","peer":TARGET,"peer_name":"Studio"})
        );
    }

    #[tokio::test]
    async fn move_without_a_project_folder_on_the_target_refuses_before_confirmation() {
        let (f, agent) = folder_move(&NO_FOLDER).await;
        for caller in [DIRECT, ORCH] {
            assert_no_folder_refusal(f.move_(caller, &agent).await);
        }
        assert!(f.prompt.summaries.lock().unwrap().is_empty());
        assert!(f.store().list_agent_moves().unwrap().is_empty());
        assert!(f.discovery.participant.frozen().is_empty());
        assert!(f
            .discovery
            .participant
            .wire_calls()
            .iter()
            .all(|(op, _)| op == "agent_data.describe"));
    }

    #[tokio::test]
    async fn move_without_a_workspace_folder_on_the_target_refuses_before_confirmation() {
        let (f, agent) = workspace_folder_move(&NO_FOLDER).await;
        for caller in [DIRECT, ORCH] {
            assert_no_workspace_folder_refusal(f.move_(caller, &agent).await);
            assert!(f.prompt.summaries.lock().unwrap().is_empty());
            assert!(f.store().list_agent_moves().unwrap().is_empty());
            assert!(f.discovery.participant.frozen().is_empty());
            assert!(f
                .discovery
                .participant
                .wire_calls()
                .iter()
                .all(|(op, _)| op == "agent_data.describe"));
        }
    }

    #[tokio::test]
    async fn move_proceeds_unless_the_target_is_known_to_lack_the_project_folder() {
        for (name, case) in [
            (
                "folder on the target",
                FolderCase {
                    folders: &[TARGET],
                    ..NO_FOLDER
                },
            ),
            (
                "rootless project",
                FolderCase {
                    rootless: true,
                    ..NO_FOLDER
                },
            ),
            (
                "older target",
                FolderCase {
                    target_lists_op: false,
                    ..NO_FOLDER
                },
            ),
            // The target publishes no folders while any member can't read them.
            (
                "older third computer",
                FolderCase {
                    third_lists_op: false,
                    folders: &[],
                    ..NO_FOLDER
                },
            ),
        ] {
            let (f, agent) = folder_move(&case).await;
            let outcome = f.move_(DIRECT, &agent).await;
            assert!(
                matches!(outcome, HandlerOutcome::Response(_)),
                "{name}: {outcome:?}"
            );
            assert_eq!(result(outcome)["step"], "preparing", "{name}");
            assert_eq!(f.prompt.summaries.lock().unwrap().len(), 1, "{name}");
            assert_eq!(f.store().list_agent_moves().unwrap().len(), 1, "{name}");
        }
    }

    #[tokio::test]
    async fn move_proceeds_unless_the_target_is_known_to_lack_the_workspace_folder() {
        for (name, case) in [
            (
                "folder on the target",
                FolderCase {
                    folders: &[TARGET],
                    ..NO_FOLDER
                },
            ),
            (
                "older target",
                FolderCase {
                    target_lists_op: false,
                    ..NO_FOLDER
                },
            ),
            (
                "older third computer",
                FolderCase {
                    third_lists_op: false,
                    folders: &[],
                    ..NO_FOLDER
                },
            ),
        ] {
            let (f, agent) = workspace_folder_move(&case).await;
            let outcome = f.move_(DIRECT, &agent).await;
            assert!(
                matches!(outcome, HandlerOutcome::Response(_)),
                "{name}: {outcome:?}"
            );
            assert_eq!(result(outcome)["step"], "preparing", "{name}");
            assert_eq!(f.prompt.summaries.lock().unwrap().len(), 1, "{name}");
            assert_eq!(f.store().list_agent_moves().unwrap().len(), 1, "{name}");
        }
    }

    /// Removes the target's folder while the person is confirming the move.
    struct FolderRemoved(RegistryStore, &'static str);

    #[async_trait]
    impl OperatorConfirmer for FolderRemoved {
        async fn confirm_operator(&self, _: &str, _: RouteKey) -> Result<(), OperatorConfirmError> {
            self.0
                .apply_entry("fixture.remove_folder", "{}", "fixture", None, |tx| {
                    assert_eq!(
                        tx.execute(
                            "DELETE FROM folder_presence WHERE machine=?1 AND subject_kind=?2",
                            [TARGET, self.1],
                        )?,
                        1,
                    );
                    Ok(())
                })
                .unwrap();
            Ok(())
        }
    }

    #[tokio::test]
    async fn move_refuses_when_the_target_folder_is_removed_during_confirmation() {
        let (mut f, agent) = folder_move(&FolderCase {
            folders: &[TARGET],
            ..NO_FOLDER
        })
        .await;
        let confirmer = Arc::new(FolderRemoved(f.store(), "project"));
        // The residence keeps weak handles to the handler's parts, not to the
        // handler, so the fixture still owns it alone.
        Arc::get_mut(&mut f.handler).unwrap().operator_confirmer = confirmer;
        assert_no_folder_refusal(f.move_(DIRECT, &agent).await);
        assert!(f.store().list_agent_moves().unwrap().is_empty());
    }

    #[tokio::test]
    async fn move_refuses_when_the_target_workspace_folder_is_removed_during_confirmation() {
        let (mut f, agent) = workspace_folder_move(&FolderCase {
            folders: &[TARGET],
            ..NO_FOLDER
        })
        .await;
        let confirmer = Arc::new(FolderRemoved(f.store(), "workspace"));
        Arc::get_mut(&mut f.handler).unwrap().operator_confirmer = confirmer;
        assert_no_workspace_folder_refusal(f.move_(DIRECT, &agent).await);
        assert!(f.store().list_agent_moves().unwrap().is_empty());
        assert!(f.discovery.participant.frozen().is_empty());
    }

    #[test]
    fn missing_folder_refusal_escapes_control_characters_in_names() {
        let refusal = project_not_checked_out_refusal("A\nB", "pj-field", "C\x1bD", TARGET, "E\rF");
        assert_eq!(
            refusal.message,
            r"A\u{a}B's project C\u{1b}D has no folder on E\u{d}F yet. Add one on E\u{d}F with: ck projects add-root pj-field <folder>"
        );
        assert_eq!(refusal.detail.unwrap()["peer_name"], "E\rF");
    }

    #[test]
    fn missing_workspace_folder_refusal_escapes_control_characters_in_message_only() {
        let refusal =
            workspace_not_checked_out_refusal("A\nB", "wk-\tfield", "C\x1bD", TARGET, "E\rF");
        assert_eq!(
            refusal.message,
            r"A\u{a}B's workspace C\u{1b}D has no folder on E\u{d}F yet. Set one on E\u{d}F with: ck workspaces root wk-\u{9}field <folder>"
        );
        assert_eq!(
            refusal.detail.unwrap(),
            json!({"workspace_id":"wk-\tfield","workspace_name":"C\x1bD","peer":TARGET,"peer_name":"E\rF"})
        );
    }

    #[tokio::test]
    async fn selected_backend_without_residence_watch_is_not_ready() {
        let f = Fixture::new(true).await;
        let id = f.create().await;
        f.install_unselected_hub();
        f.handler
            .health
            .hub_membership
            .store(1, std::sync::atomic::Ordering::Relaxed);
        assert!(f.handler.hub_backend_selected());
        assert!(f.handler.residence().is_none());
        assert_eq!(code(f.move_(DIRECT, &id).await), "hub_not_ready");
        f.assert_no_side_effects();
    }

    mod account_wait_tests {
        use super::*;
        use crate::liveness_bus::tests::{put, reconcile};
        use crate::participant_client::Refusal;
        use crate::participant_discovery::END_ACCOUNT_WAIT_CAPABILITY;
        use cortexkit_role_agent_data::busy::{BusyEntry, BusyState};

        const PRE: &str = "prefrontal";
        const RUNNER: &str = "broca";
        const SESSION_REF_KIND: &str = "pi-session";
        const CHAT_REF: &str = "chat-session-1";
        const HARNESS: &str = "pi";
        const SESSION_ID: &str = "native-session-1";

        /// Drive a paused-clock future to completion. Steps of 100ms let the
        /// move driver's 100ms poll sleeps fire while keeping every SQL step's
        /// fresh 20s deadline far away. Never measures real elapsed time.
        async fn drive_paused<F: std::future::Future>(future: F) -> F::Output {
            tokio::pin!(future);
            let started = Instant::now();
            loop {
                tokio::select! {
                    biased;
                    result = &mut future => return result,
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {
                        tokio::time::advance(Duration::from_millis(50)).await;
                    }
                }
                assert!(
                    Instant::now().duration_since(started) < Duration::from_secs(90),
                    "paused move did not finish within 90s of virtual time"
                );
            }
        }

        struct RecordingConfirmer {
            outcome: Result<(), OperatorConfirmError>,
            prefrontal: Arc<FakeParticipant>,
            events: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl OperatorConfirmer for RecordingConfirmer {
            async fn confirm_operator(
                &self,
                summary: &str,
                _: RouteKey,
            ) -> Result<(), OperatorConfirmError> {
                assert!(!summary.is_empty());
                assert!(
                    self.prefrontal.end_account_wait_calls().is_empty(),
                    "end_account_wait must never be called before Verify it's you"
                );
                self.events.lock().unwrap().push("confirm".into());
                self.outcome
            }
        }

        fn set_pause_busy(prefrontal: &FakeParticipant, agent_id: &str, detail: Value) {
            prefrontal.set_busy(
                AgentRef::new("agent", agent_id),
                BusyEntry::new(BusyState::Busy)
                    .with_reason_code("account_limit_pause")
                    .with_reason("waiting for account usage limit reset")
                    .with_detail(detail)
                    .unwrap(),
            );
        }

        struct Scenario {
            f: Fixture,
            agent_id: String,
            prefrontal: Arc<FakeParticipant>,
            broca: Arc<FakeParticipant>,
            events: Arc<Mutex<Vec<String>>>,
        }

        impl Scenario {
            async fn new(
                capability: bool,
                confirm: Result<(), OperatorConfirmError>,
                pause_detail: Value,
                liveness: Option<&str>,
            ) -> Self {
                let mut f = Fixture::new(true).await;
                let prefrontal = Arc::new(FakeParticipant::new(&["agent"], vec![]));
                let events = Arc::new(Mutex::new(Vec::new()));
                Arc::get_mut(&mut f.handler).unwrap().operator_confirmer =
                    Arc::new(RecordingConfirmer {
                        outcome: confirm,
                        prefrontal: prefrontal.clone(),
                        events: events.clone(),
                    });
                let agent_id = f.create().await;
                prefrontal.hold(AgentRef::new("agent", &agent_id));
                set_pause_busy(&prefrontal, &agent_id, pause_detail);

                let broca = Arc::new(FakeParticipant::new(
                    &[SESSION_REF_KIND],
                    vec![AgentRef::new(SESSION_REF_KIND, CHAT_REF)],
                ));
                f.discovery.use_participant(PRE, prefrontal.clone());
                f.discovery.use_participant(RUNNER, broca.clone());

                let mut pre_provides = vec![cortexkit_role_agent_data::PROVIDES];
                if capability {
                    pre_provides.push(END_ACCOUNT_WAIT_CAPABILITY);
                }
                f.discovery.daemon.restart(DaemonSnapshot::new(
                    2,
                    vec![
                        json!({"module_id":PRE,"state":"running","enabled":true,"live":true,"health":"ok"}),
                        json!({"module_id":RUNNER,"state":"running","enabled":true,"live":true,"health":"ok"}),
                    ],
                    vec![
                        json!({"module_id":PRE,"ready":true,"not_ready":null,"control_ops":[],"roles":[provider_role()],
                            "capabilities":{"provides":pre_provides,"requires":[],"must_never_reach":[]}}),
                        json!({"module_id":RUNNER,"ready":true,"not_ready":null,"control_ops":[],"roles":[provider_role()],
                            "capabilities":{"provides":["agent-data/v1"],"requires":[],"must_never_reach":[]}}),
                    ],
                ));

                f.store()
                    .register_session(&entorhinal_core::SessionRegistration {
                        agent_id: &agent_id,
                        ref_kind: SESSION_REF_KIND,
                        session_ref: CHAT_REF,
                        harness: HARNESS,
                        session_id: SESSION_ID,
                        project_root: None,
                        registered_by: "host",
                        runner: Some(RUNNER),
                        role: None,
                        network: None,
                        now_ms: 700,
                    })
                    .unwrap();
                if let Some(state) = liveness {
                    let mut mirror = f.handler.liveness.lock().unwrap();
                    reconcile(&mut mirror);
                    mirror
                        .bus
                        .apply(put("live-key", HARNESS, SESSION_ID, state))
                        .unwrap();
                }

                crate::hub_residence::install_observed_claim(&f.handler, &agent_id, SOURCE);
                crate::hub_residence::install_observed_node(
                    &f.handler,
                    TARGET,
                    json!({
                        "v":1,"box":TARGET,"engram_hub_cuts":true,"written_at":700,
                        "participants":[
                            {"module":PRE,"optional":false,"ref_kinds":["agent"]},
                            {"module":RUNNER,"optional":false,"ref_kinds":[SESSION_REF_KIND]},
                        ],
                        "install_pin_digest":null,"install_incarnation_digest":null,
                        "install_trust_waiting":[]
                    }),
                )
                .await;

                Self {
                    f,
                    agent_id,
                    prefrontal,
                    broca,
                    events,
                }
            }

            async fn move_to(&self, key: RouteKey, request_key: &str) -> HandlerOutcome {
                self.f
                    .call(
                        key,
                        MOVE,
                        json!({"agent_id":self.agent_id,"to":TARGET,"request_key":request_key}),
                    )
                    .await
            }

            fn end_wait_count(&self) -> usize {
                self.prefrontal.end_account_wait_calls().len()
            }

            /// Clear Prefrontal's agent-level pause after `end_account_wait`
            /// answers, without changing session liveness.
            fn clear_pause_after_end(&self) {
                let prefrontal = self.prefrontal.clone();
                let agent_ref = AgentRef::new("agent", &self.agent_id);
                let events = self.events.clone();
                self.prefrontal.after(
                    crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                    move || {
                        events.lock().unwrap().push("end_account_wait".into());
                        prefrontal.set_busy(agent_ref, BusyEntry::new(BusyState::Idle));
                    },
                );
            }

            fn assert_agent_busy(&self, outcome: HandlerOutcome) -> Value {
                let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
                    panic!("expected agent_busy with detail, got {outcome:?}");
                };
                assert_eq!(code, "agent_busy");
                assert!(detail["refs"].is_array(), "{detail}");
                assert!(self.f.store().list_agent_moves().unwrap().is_empty());
                detail
            }
        }

        #[test]
        fn account_limit_pause_only_enforces_every_fail_closed_rule() {
            let plan = vec![
                PlannedParticipant {
                    client: ParticipantClient::new(&Participant {
                        module_id: "prefrontal".into(),
                        transport: Arc::new(FakeParticipant::new(&[], vec![])),
                    }),
                    refs: vec![AgentRef::new("agent", "head")],
                    description: cortexkit_role_agent_data::describe::DescribeReply::new(
                        vec!["agent".into()],
                        vec![],
                        false,
                    ),
                },
                PlannedParticipant {
                    client: ParticipantClient::new(&Participant {
                        module_id: "broca".into(),
                        transport: Arc::new(FakeParticipant::new(&[], vec![])),
                    }),
                    refs: vec![AgentRef::new("pi-session", "chat-1")],
                    description: cortexkit_role_agent_data::describe::DescribeReply::new(
                        vec!["pi-session".into()],
                        vec![],
                        false,
                    ),
                },
            ];
            let enabled = BTreeSet::from(["prefrontal".to_owned(), "broca".to_owned()]);
            let pause = json!({
                "ref_kind":"agent","ref":"head","participant":"prefrontal",
                "reason_code":"account_limit_pause","reason":"paused",
                "detail":{"ref":"chat-1","ref_kind":"pi-session"},
            });
            let liveness_active = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"agent.session_liveness",
                "reason_code":"session_active","reason":null,
            });

            // Positive cases.
            for (label, busy) in [
                ("pause alone", vec![pause.clone()]),
                (
                    "liveness active same chat",
                    vec![pause.clone(), liveness_active.clone()],
                ),
            ] {
                let client = account_limit_pause_only("head", &busy, &plan, &enabled)
                    .unwrap_or_else(|| panic!("{label}: expected Some(client)"));
                assert_eq!(client.module_id, "prefrontal");
            }
            // detail.ref_kind null is treated as omitted, and a non-liveness
            // planned participant with a non-excluded reason on the chat is allowed.
            let mut pause_null_kind = pause.clone();
            pause_null_kind["detail"]["ref_kind"] = Value::Null;
            let broca_run_active = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"broca",
                "reason_code":"run_active","reason":"turn still cancelling",
            });
            assert!(account_limit_pause_only(
                "head",
                &[pause_null_kind, broca_run_active.clone()],
                &plan,
                &enabled,
            )
            .is_some());
            // Omitted detail.ref_kind also matches a non-agent ref_kind.
            let mut pause_no_kind = pause.clone();
            pause_no_kind["detail"]
                .as_object_mut()
                .unwrap()
                .remove("ref_kind");
            assert!(account_limit_pause_only(
                "head",
                &[pause_no_kind.clone(), liveness_active.clone()],
                &plan,
                &enabled,
            )
            .is_some());

            // Negative cases.
            let mut wrong_ref_kind = pause.clone();
            wrong_ref_kind["ref_kind"] = json!("pi-session");
            let mut wrong_agent = pause.clone();
            wrong_agent["ref"] = json!("other-agent");
            let mut other_participant = pause.clone();
            other_participant["participant"] = json!("broca");
            let mut empty_detail_ref = pause.clone();
            empty_detail_ref["detail"]["ref"] = json!("");
            let mut non_string_ref = pause.clone();
            non_string_ref["detail"]["ref"] = json!(7);
            let mut no_detail = pause.clone();
            no_detail.as_object_mut().unwrap().remove("detail");

            let mut kind_empty = pause.clone();
            kind_empty["detail"]["ref_kind"] = json!("");
            let mut kind_number = pause.clone();
            kind_number["detail"]["ref_kind"] = json!(12);
            let mut kind_bool = pause.clone();
            kind_bool["detail"]["ref_kind"] = json!(true);
            let mut kind_array = pause.clone();
            kind_array["detail"]["ref_kind"] = json!(["pi-session"]);
            let mut kind_object = pause.clone();
            kind_object["detail"]["ref_kind"] = json!({"kind":"pi-session"});

            let different_chat = json!({
                "ref_kind":"pi-session","ref":"other-chat","participant":"agent.session_liveness",
                "reason_code":"session_active",
            });
            let agent_level_other_reason = json!({
                "ref_kind":"agent","ref":"head","participant":"broca",
                "reason_code":"run_active",
            });
            let liveness_unknown = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"agent.session_liveness",
                "reason_code":"liveness_unknown",
            });
            let liveness_busy_unknown = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"agent.session_liveness",
                "reason_code":"busy_unknown",
            });
            let liveness_other_reason = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"agent.session_liveness",
                "reason_code":"turn_in_flight",
            });
            let mut broca_delegated = broca_run_active.clone();
            broca_delegated["reason_code"] = json!("delegated_work_open");
            let mut broca_busy_unknown = broca_run_active.clone();
            broca_busy_unknown["reason_code"] = json!("busy_unknown");
            let mut broca_liveness_unknown = broca_run_active.clone();
            broca_liveness_unknown["reason_code"] = json!("liveness_unknown");
            let broca_wrong_chat = json!({
                "ref_kind":"pi-session","ref":"chat-2","participant":"broca",
                "reason_code":"run_active",
            });
            let broca_wrong_kind = json!({
                "ref_kind":"broca-session","ref":"chat-1","participant":"broca",
                "reason_code":"run_active",
            });
            let uncovered_participant = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"unknown-module",
                "reason_code":"run_active",
            });
            // broca's entry has ref_kind "pi-session" but we test a participant in plan
            // whose refs do not cover that ref:
            let prefrontal_on_chat = json!({
                "ref_kind":"pi-session","ref":"chat-1","participant":"prefrontal",
                "reason_code":"run_active",
            });

            let negatives: Vec<(&str, Vec<Value>, BTreeSet<String>)> = vec![
                ("empty busy", vec![], enabled.clone()),
                (
                    "no pause entry",
                    vec![liveness_active.clone()],
                    enabled.clone(),
                ),
                (
                    "two pause entries",
                    vec![pause.clone(), pause.clone()],
                    enabled.clone(),
                ),
                (
                    "two pauses one with same chat ref in detail",
                    vec![
                        pause.clone(),
                        json!({"ref_kind":"agent","ref":"head","participant":"prefrontal","reason_code":"account_limit_pause"}),
                    ],
                    enabled.clone(),
                ),
                (
                    "wrong ref_kind on pause",
                    vec![wrong_ref_kind],
                    enabled.clone(),
                ),
                ("wrong agent on pause", vec![wrong_agent], enabled.clone()),
                (
                    "pause participant not in end_account_wait",
                    vec![other_participant],
                    BTreeSet::from(["prefrontal".to_owned()]),
                ),
                ("empty detail.ref", vec![empty_detail_ref], enabled.clone()),
                (
                    "non-string detail.ref",
                    vec![non_string_ref],
                    enabled.clone(),
                ),
                ("missing detail", vec![no_detail], enabled.clone()),
                ("empty detail.ref_kind", vec![kind_empty], enabled.clone()),
                ("number detail.ref_kind", vec![kind_number], enabled.clone()),
                ("bool detail.ref_kind", vec![kind_bool], enabled.clone()),
                ("array detail.ref_kind", vec![kind_array], enabled.clone()),
                ("object detail.ref_kind", vec![kind_object], enabled.clone()),
                (
                    "different chat ref",
                    vec![pause.clone(), different_chat],
                    enabled.clone(),
                ),
                (
                    "agent-level other busy reason",
                    vec![pause.clone(), agent_level_other_reason.clone()],
                    enabled.clone(),
                ),
                (
                    "liveness_unknown from session_liveness",
                    vec![pause.clone(), liveness_unknown],
                    enabled.clone(),
                ),
                (
                    "busy_unknown from session_liveness",
                    vec![pause.clone(), liveness_busy_unknown],
                    enabled.clone(),
                ),
                (
                    "session_liveness other reason code",
                    vec![pause.clone(), liveness_other_reason],
                    enabled.clone(),
                ),
                (
                    "delegated_work_open from planned participant",
                    vec![pause.clone(), broca_delegated],
                    enabled.clone(),
                ),
                (
                    "busy_unknown from planned participant",
                    vec![pause.clone(), broca_busy_unknown],
                    enabled.clone(),
                ),
                (
                    "liveness_unknown from planned participant",
                    vec![pause.clone(), broca_liveness_unknown],
                    enabled.clone(),
                ),
                (
                    "wrong chat on planned participant",
                    vec![pause.clone(), broca_wrong_chat],
                    enabled.clone(),
                ),
                (
                    "wrong ref_kind on planned participant",
                    vec![pause.clone(), broca_wrong_kind],
                    enabled.clone(),
                ),
                (
                    "participant not in plan",
                    vec![pause.clone(), uncovered_participant],
                    enabled.clone(),
                ),
                (
                    "planned participant does not cover that ref",
                    vec![pause.clone(), prefrontal_on_chat],
                    enabled.clone(),
                ),
            ];
            for (label, busy, caps) in negatives {
                assert!(
                    account_limit_pause_only("head", &busy, &plan, &caps).is_none(),
                    "{label}: expected None"
                );
            }

            // Participant in end_account_wait but absent from plan fails closed.
            let pause_other_cap = json!({
                "ref_kind":"agent","ref":"head","participant":"cap-only",
                "reason_code":"account_limit_pause",
                "detail":{"ref":"chat-1"},
            });
            let caps_with_extra = BTreeSet::from(["cap-only".to_owned(), "prefrontal".to_owned()]);
            assert!(
                account_limit_pause_only("head", &[pause_other_cap], &plan, &caps_with_extra,)
                    .is_none()
            );

            // When detail.ref_kind is omitted, another agent-kind entry fails closed.
            assert!(account_limit_pause_only(
                "head",
                &[pause_no_kind, agent_level_other_reason],
                &plan,
                &enabled,
            )
            .is_none());
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_capability_absent_refuses_agent_busy_without_calling_it() {
            for key in [DIRECT, ORCH] {
                let s = Scenario::new(
                    false,
                    Ok(()),
                    json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                    Some("active"),
                )
                .await;
                let outcome = drive_paused(s.move_to(key, "move-a")).await;
                s.assert_agent_busy(outcome);
                assert_eq!(s.end_wait_count(), 0);
                assert!(s.events.lock().unwrap().is_empty());
            }
        }

        #[tokio::test(start_paused = true)]
        async fn account_limit_pause_declined_confirmation_never_calls_end_account_wait() {
            let s = Scenario::new(
                true,
                Err(OperatorConfirmError::Declined),
                json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                Some("active"),
            )
            .await;
            let outcome = drive_paused(s.move_to(DIRECT, "move-b")).await;
            assert_eq!(code(outcome), "operator_declined");
            // Prompt ran (pre-confirm passed), yet end_account_wait never ran.
            assert_eq!(s.events.lock().unwrap().as_slice(), ["confirm"]);
            assert_eq!(s.end_wait_count(), 0);
            assert!(s.f.store().list_agent_moves().unwrap().is_empty());
        }

        #[tokio::test(start_paused = true)]
        async fn account_limit_pause_confirmed_move_ends_after_confirm_and_polls_liveness() {
            let s = Scenario::new(
                true,
                Ok(()),
                json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                Some("active"),
            )
            .await;
            // Liveness stays Active right after the wait ends, then settles to
            // idle 250ms later (after two 100ms poll sleeps). One hook per method.
            let liveness = s.f.handler.liveness.clone();
            let agent_id = s.agent_id.clone();
            let prefrontal = s.prefrontal.clone();
            let events = s.events.clone();
            s.prefrontal.after(
                crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                move || {
                    events.lock().unwrap().push("end_account_wait".into());
                    prefrontal.set_busy(
                        AgentRef::new("agent", agent_id),
                        BusyEntry::new(BusyState::Idle),
                    );
                    let liveness = liveness.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        liveness
                            .lock()
                            .unwrap()
                            .bus
                            .apply(put("live-key", HARNESS, SESSION_ID, "idle"))
                            .unwrap();
                    });
                },
            );

            let busy_before = s
                .broca
                .wire_calls()
                .iter()
                .filter(|(method, _)| method == "agent_data.busy")
                .count();
            let outcome = drive_paused(s.move_to(DIRECT, "move-c")).await;
            let admitted = result(outcome);
            assert_eq!(admitted["step"], "preparing");

            assert_eq!(
                s.prefrontal.end_account_wait_calls(),
                vec![s.agent_id.clone()]
            );
            assert_eq!(
                s.events.lock().unwrap().as_slice(),
                ["confirm", "end_account_wait"]
            );
            let busy_after = s
                .broca
                .wire_calls()
                .iter()
                .filter(|(method, _)| method == "agent_data.busy")
                .count()
                - busy_before;
            assert!(
                busy_after >= 4,
                "expected initial busy read plus multiple polls while liveness settles, got {busy_after}"
            );
            assert_eq!(s.f.store().list_agent_moves().unwrap().len(), 1);
            assert!(s.prefrontal.frozen().is_empty(), "admission never freezes");
        }

        #[tokio::test(start_paused = true)]
        async fn account_limit_pause_without_ref_kind_matches_ref_on_unconfirmed_move() {
            for detail in [
                json!({"ref": CHAT_REF}),
                json!({"ref": CHAT_REF, "ref_kind": Value::Null}),
            ] {
                let s = Scenario::new(true, Ok(()), detail, Some("idle")).await;
                s.clear_pause_after_end();
                let outcome = drive_paused(s.move_to(ORCH, "move-d")).await;
                assert_eq!(result(outcome)["step"], "preparing");
                assert_eq!(s.end_wait_count(), 1);
                assert!(
                    s.events.lock().unwrap().as_slice() == ["end_account_wait"],
                    "unconfirmed moves never prompt: {:?}",
                    s.events.lock().unwrap()
                );
            }
        }

        #[tokio::test(start_paused = true)]
        async fn account_limit_pause_with_omitted_ref_kind_matches_session_active_liveness() {
            // Omitted detail.ref_kind also matches an active session's
            // ref_kind (non-"agent") on the same ref.
            let s = Scenario::new(true, Ok(()), json!({"ref": CHAT_REF}), Some("active")).await;
            let liveness = s.f.handler.liveness.clone();
            let prefrontal = s.prefrontal.clone();
            let agent_id = s.agent_id.clone();
            s.prefrontal.after(
                crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                move || {
                    prefrontal.set_busy(
                        AgentRef::new("agent", agent_id),
                        BusyEntry::new(BusyState::Idle),
                    );
                    liveness
                        .lock()
                        .unwrap()
                        .bus
                        .apply(put("live-key", HARNESS, SESSION_ID, "idle"))
                        .unwrap();
                },
            );
            let outcome = drive_paused(s.move_to(DIRECT, "move-d2")).await;
            assert_eq!(result(outcome)["step"], "preparing");
            assert_eq!(s.end_wait_count(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn account_limit_pause_alongside_other_busy_refuses_before_confirm() {
            // Each case keeps the account_limit_pause entry and adds one
            // disallowed busy entry. For DIRECT the refusal must precede any
            // prompt; for ORCH it must also refuse and never call end.
            for case in ["unrelated-ref", "delegated-work", "liveness-unknown"] {
                for key in [DIRECT, ORCH] {
                    let liveness = if case == "liveness-unknown" {
                        None // mirror not authoritative -> liveness_unknown
                    } else {
                        Some("active")
                    };
                    let s = Scenario::new(
                        true,
                        Ok(()),
                        json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                        liveness,
                    )
                    .await;
                    match case {
                        "unrelated-ref" => {
                            // A second active session bound to the same Fonso.
                            s.f.store()
                                .register_session(&entorhinal_core::SessionRegistration {
                                    agent_id: &s.agent_id,
                                    ref_kind: "pi-session",
                                    session_ref: "other-chat-ref",
                                    harness: HARNESS,
                                    session_id: "other-native-session",
                                    project_root: None,
                                    registered_by: "host",
                                    runner: Some(RUNNER),
                                    role: None,
                                    network: None,
                                    now_ms: 701,
                                })
                                .unwrap();
                            s.f.handler
                                .liveness
                                .lock()
                                .unwrap()
                                .bus
                                .apply(put("live-key-2", HARNESS, "other-native-session", "active"))
                                .unwrap();
                        }
                        "delegated-work" => {
                            s.broca.set_busy(
                                AgentRef::new(SESSION_REF_KIND, CHAT_REF),
                                BusyEntry::new(BusyState::Busy)
                                    .with_reason_code("delegated_work_open")
                                    .with_reason("delegated work is still open"),
                            );
                        }
                        "liveness-unknown" => {}
                        _ => unreachable!(),
                    }
                    let outcome = drive_paused(s.move_to(key, "move-e")).await;
                    s.assert_agent_busy(outcome);
                    assert_eq!(s.end_wait_count(), 0, "{case}: end_account_wait called");
                    assert!(
                        s.events.lock().unwrap().is_empty(),
                        "{case}: prompt shown before refusal"
                    );
                }
            }
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_false_rechecks_idle_once_and_admits_or_refuses() {
            // When the pause has already settled (liveness idle), ended: false
            // leads to one move_idle re-check and admits.
            let idle = Scenario::new(
                true,
                Ok(()),
                json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                Some("idle"),
            )
            .await;
            idle.prefrontal.set_end_account_wait(false);
            idle.clear_pause_after_end();
            let outcome = drive_paused(idle.move_to(DIRECT, "move-f1")).await;
            assert_eq!(result(outcome)["step"], "preparing");
            assert_eq!(idle.end_wait_count(), 1);

            // When liveness is still active, ended: false's single move_idle
            // re-check refuses agent_busy and does not call end_account_wait again.
            let active = Scenario::new(
                true,
                Ok(()),
                json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                Some("active"),
            )
            .await;
            active.prefrontal.set_end_account_wait(false);
            active.clear_pause_after_end();
            let outcome = drive_paused(active.move_to(DIRECT, "move-f2")).await;
            active.assert_agent_busy(outcome);
            assert_eq!(active.end_wait_count(), 1);
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_retryable_busy_refuses_agent_busy_with_retryable_detail() {
            for (message, expected_message) in [
                (
                    Some("limit wait still cancelling"),
                    "limit wait still cancelling",
                ),
                (None, "the runner has not ended the account wait"),
            ] {
                let s = Scenario::new(
                    true,
                    Ok(()),
                    json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                    Some("active"),
                )
                .await;
                s.prefrontal.script(
                    crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                    Effect::Refuse(Refusal {
                        code: "busy".into(),
                        detail: Some(json!({"retryable": true})),
                        message: message.map(str::to_owned),
                    }),
                );
                let outcome = drive_paused(s.move_to(ORCH, "move-g")).await;
                let HandlerOutcome::ErrorWithDetail {
                    code: got,
                    message: got_message,
                    detail,
                } = outcome
                else {
                    panic!("expected agent_busy with detail, got {outcome:?}");
                };
                assert_eq!(got, "agent_busy");

                assert_eq!(got_message, expected_message);
                assert!(s.f.store().list_agent_moves().unwrap().is_empty());
                assert_eq!(detail["retryable"], true);
                assert_eq!(detail["end_account_wait"], json!({"retryable": true}));
                assert!(detail["refs"]
                    .as_array()
                    .is_some_and(|refs| !refs.is_empty()));
                assert_eq!(s.end_wait_count(), 1);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_unknown_agent_caller_forbidden_and_other_failures_fail_closed() {
            for code_str in ["unknown_agent", "caller_forbidden", "invalid_request"] {
                let s = Scenario::new(
                    true,
                    Ok(()),
                    json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                    Some("active"),
                )
                .await;
                s.prefrontal.script(
                    crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                    Effect::Refuse(Refusal {
                        code: code_str.into(),
                        detail: Some(json!({"why": code_str})),
                        message: Some("refused by prefrontal".into()),
                    }),
                );
                let outcome = drive_paused(s.move_to(DIRECT, "move-h")).await;
                let HandlerOutcome::ErrorWithDetail {
                    code: got, detail, ..
                } = outcome
                else {
                    panic!("expected participant_unavailable error, got {outcome:?}");
                };
                assert_eq!(got, "participant_unavailable");

                assert_eq!(detail["module_id"], PRE);
                assert_eq!(detail["op"], "runner_head.end_account_wait");
                assert_eq!(detail["refusal"]["code"], code_str);
                assert_eq!(detail["refusal"]["detail"], json!({"why": code_str}));
                assert_eq!(s.end_wait_count(), 1);
                assert!(s.f.store().list_agent_moves().unwrap().is_empty());
            }

            // Non-retryable busy (retryable absent or false) also fails closed.
            for refusal_detail in [None, Some(json!({"retryable": false}))] {
                let s = Scenario::new(
                    true,
                    Ok(()),
                    json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                    Some("active"),
                )
                .await;
                s.prefrontal.script(
                    crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                    Effect::Refuse(Refusal {
                        code: "busy".into(),
                        detail: refusal_detail.clone(),
                        message: None,
                    }),
                );
                let outcome = drive_paused(s.move_to(ORCH, "move-busy-other")).await;
                let HandlerOutcome::ErrorWithDetail {
                    code: got, detail, ..
                } = outcome
                else {
                    panic!("expected participant_unavailable for non-retryable busy");
                };
                assert_eq!(got, "participant_unavailable");
                assert_eq!(
                    detail["refusal"]["detail"],
                    refusal_detail.unwrap_or(Value::Null)
                );
            }

            // OutcomeUnknown (lost reply) and InvalidReply fail closed.
            for effect in [
                Effect::LoseReply(TransportError::NoReply),
                Effect::Reply(json!({"ended": "yes"})),
                Effect::Reply(json!({"ended": true, "extra": 1})),
            ] {
                let s = Scenario::new(
                    true,
                    Ok(()),
                    json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                    Some("active"),
                )
                .await;
                s.prefrontal
                    .script(crate::participant_client::END_ACCOUNT_WAIT_METHOD, effect);
                let outcome = drive_paused(s.move_to(ORCH, "move-unknown")).await;
                let HandlerOutcome::ErrorWithDetail {
                    code: got, detail, ..
                } = outcome
                else {
                    panic!("expected participant_unavailable");
                };
                assert_eq!(got, "participant_unavailable");

                assert_eq!(detail["module_id"], PRE);
                assert_eq!(detail["op"], "runner_head.end_account_wait");
                assert_eq!(s.end_wait_count(), 1);
            }
        }

        struct NeverAnswersTransport {
            inner: Arc<FakeParticipant>,
        }

        #[async_trait]
        impl LogTransport for NeverAnswersTransport {
            async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
                if method == crate::participant_client::END_ACCOUNT_WAIT_METHOD {
                    std::future::pending::<()>().await;
                    unreachable!();
                }
                self.inner.call(method, params).await
            }
        }

        struct HangingDiscovery {
            inner: Arc<Discovery>,
            prefrontal_transport: Arc<NeverAnswersTransport>,
        }

        #[async_trait]
        impl ParticipantDiscovery for HangingDiscovery {
            async fn supervisor_list(&self) -> Result<SupervisorListResponse, TransportError> {
                self.inner.supervisor_list().await
            }

            async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
                self.inner.table().await
            }

            async fn open_participant(
                &self,
                module_id: &str,
            ) -> Result<Arc<dyn LogTransport>, TransportError> {
                if module_id == PRE {
                    self.inner.daemon.open_participant(module_id).await?;
                    return Ok(self.prefrontal_transport.clone());
                }
                self.inner.open_participant(module_id).await
            }
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_timeout_fails_closed_on_paused_clock() {
            let mut s = Scenario::new(true, Ok(()), json!({"ref": CHAT_REF}), Some("active")).await;
            let prefrontal = s.prefrontal.clone();
            let inner = s.f.discovery.clone();
            Arc::get_mut(&mut s.f.handler)
                .unwrap()
                .participant_discovery = Arc::new(HangingDiscovery {
                inner,
                prefrontal_transport: Arc::new(NeverAnswersTransport { inner: prefrontal }),
            });

            let started = Instant::now();
            let outcome = drive_paused(s.move_to(DIRECT, "move-timeout")).await;
            let HandlerOutcome::ErrorWithDetail {
                code: got, detail, ..
            } = outcome
            else {
                panic!(
                    "expected timeout to fail closed with participant_unavailable, got {outcome:?}"
                );
            };
            assert_eq!(got, "participant_unavailable");

            assert_eq!(detail["module_id"], PRE);
            assert_eq!(detail["op"], "runner_head.end_account_wait");
            assert_eq!(detail["error"], "timeout");
            assert!(Instant::now().duration_since(started) >= Duration::from_secs(25));
            assert!(s.f.store().list_agent_moves().unwrap().is_empty());
        }

        #[tokio::test(start_paused = true)]
        async fn end_account_wait_poll_window_expires_to_agent_busy_when_busy_persists() {
            // ended: true, but the session liveness never settles: the 5s poll
            // window expires and refuses agent_busy with the last busy entries.
            let s = Scenario::new(
                true,
                Ok(()),
                json!({"ref": CHAT_REF, "ref_kind": SESSION_REF_KIND}),
                Some("active"),
            )
            .await;
            s.prefrontal.set_end_account_wait(true);
            let prefrontal = s.prefrontal.clone();
            let agent_id = s.agent_id.clone();
            s.prefrontal.after(
                crate::participant_client::END_ACCOUNT_WAIT_METHOD,
                move || {
                    prefrontal.set_busy(
                        AgentRef::new("agent", agent_id),
                        BusyEntry::new(BusyState::Idle),
                    );
                },
            );
            let started = Instant::now();
            let outcome = drive_paused(s.move_to(ORCH, "move-poll-timeout")).await;
            let detail = s.assert_agent_busy(outcome);
            assert_eq!(s.end_wait_count(), 1);
            assert!(detail["refs"].as_array().is_some_and(|refs| {
                refs.iter()
                    .any(|entry| entry["reason_code"] == json!("session_active"))
            }));
            let elapsed = Instant::now().duration_since(started);
            assert!(elapsed >= Duration::from_secs(5), "elapsed {elapsed:?}");
            assert!(elapsed < Duration::from_secs(8), "elapsed {elapsed:?}");
        }
    }
}
