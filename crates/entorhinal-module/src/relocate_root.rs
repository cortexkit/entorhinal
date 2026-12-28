//! Serve a local folder relocation after one operator check tied to the request route.

use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

use cortexkit_causes::{Cause, Group};
use entorhinal_core::{
    relocate_root::{BusyInputs, Precheck, Request},
    RegistryError,
};
use serde::Serialize;
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout, timeout_at, Instant};

use crate::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    invalid_params,
    liveness_bus::Read,
    paired_app::paired_suffix_for_members,
    principal_label,
    shared_write::{FOLDER_ACCESS_BOUND, OPERATOR_BOUND},
    HandlerError, LivenessState, ProjectsHandler, RouteKey, SessionKey,
};

pub(super) const METHOD: &str = entorhinal_core::relocate_root::OP;
pub(crate) const PROJECT_FOLDER_FOLLOW_CAPABILITY: &str = "project-folder-follow/v1";
const SQL_BOUND: Duration = Duration::from_secs(25);
const COORDINATOR_DISCOVERY_BOUND: Duration = Duration::from_secs(5);

impl ProjectsHandler {
    pub(super) async fn relocate_root(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(METHOD)?;
        let admission = self.admission_for(key);
        crate::refuse_flow_write(METHOD, admission.flow_id.as_deref())?;
        let device = admission.paired_app_device().map(str::to_owned);
        if (device.is_some() && admission.claim_scope().is_some())
            || (device.is_none() && !matches!(admission.principal, Some(Principal::Direct)))
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "Relocating a project folder requires a local operator or an unclaimed paired app route",
            ));
        }
        if self
            .health
            .hub
            .movement
            .join_applying
            .load(Ordering::Acquire)
        {
            return Err(HandlerError::new(
                "hub_join_in_progress",
                "Wait for the store to finish joining the hub",
            ));
        }
        let request: Request = serde_json::from_value(params).map_err(invalid_params)?;
        let receipt_request = request.clone();
        if let Some(reply) = self
            .served_hub_sql()
            .run(
                received + SQL_BOUND,
                "relocate_root_receipt",
                move |store| Ok(store.relocate_root_receipt(receipt_request)?),
            )
            .await?
        {
            return Ok(reply);
        }
        let root = request.to_root.clone();
        self.probe_folder_access(
            [root.clone()],
            &admission.disconnected,
            Instant::now() + FOLDER_ACCESS_BOUND,
        )
        .await
        .map_err(|mut error| {
            if matches!(
                error.code.as_str(),
                "folder_access_pending" | "folder_access_required"
            ) {
                error.code = "folder_access_required".into();
                let mut detail = error.detail.take().unwrap_or_else(|| json!({}));
                detail["which"] = json!("toRoot");
                detail["root"] = json!(root);
                error.detail = Some(detail);
            }
            error
        })?;

        let machine = self.health.origin.daemon_id().map(str::to_owned);
        let receipt_recheck = request.clone();
        let (precheck, suffix) = self
            .served_hub_sql()
            .run(
                Instant::now() + SQL_BOUND,
                "relocate_root_precheck",
                move |store| {
                    let precheck = store.precheck_relocate_root(request)?;
                    let suffix = if matches!(precheck, Precheck::Ready(_)) {
                        device
                            .map(|device| {
                                let display_name =
                                    store.node_self().ok().and_then(|node| node.display_name);
                                let members = store.fleet_computer_labels().unwrap_or_default();
                                paired_suffix_for_members(
                                    &device,
                                    display_name.as_deref(),
                                    machine.as_deref(),
                                    &members,
                                )
                            })
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    Ok((precheck, suffix))
                },
            )
            .await?;
        let plan = match precheck {
            Precheck::Ready(plan) => plan,
            Precheck::Cached(reply) => return Ok(reply),
        };
        self.check_coordinator_follow().await?;
        check_busy(
            plan.from_root(),
            plan.busy_inputs(),
            &self.liveness.lock().unwrap(),
        )?;
        let summary = plan.summary(&suffix)?;
        // Take the confirmation slot only after precheck and busy validation
        // succeed so read-only refusals are never masked by another prompt.
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if receipt_recheck.request_key.is_some() {
            if let Some(reply) = self
                .served_hub_sql()
                .run(
                    Instant::now() + SQL_BOUND,
                    "relocate_root_receipt",
                    move |store| Ok(store.relocate_root_receipt(receipt_recheck)?),
                )
                .await?
            {
                return Ok(reply);
            }
        }
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        // A relocation always asks, even for trusted local Desktop routes.
        let answer = tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => Err(OperatorConfirmError::Declined),
            answer = timeout_at(received + OPERATOR_BOUND, self.operator_confirmer.confirm_operator(&summary, key)) => {
                answer.unwrap_or(Err(OperatorConfirmError::PresenceUnavailableWithReason("timeout")))
            }
        };
        answer?;
        let principal = principal_label(admission.principal.as_ref());
        let now = (self.clock)();
        let liveness = self.liveness.clone();
        let disconnected = admission.disconnected;
        let commits = self.commits.clone();
        self.served_hub_sql()
            .run(
                Instant::now() + SQL_BOUND,
                "relocate_root_commit",
                move |store| {
                    if disconnected.is_cancelled() {
                        return Err(OperatorConfirmError::Declined.into());
                    }
                    let from_root = plan.from_root().to_owned();
                    let commit =
                        store
                            .with_principal(&principal)
                            .relocate_root(*plan, now, |inputs| {
                                if disconnected.is_cancelled() {
                                    return Err(RegistryError::Domain {
                                        code: "operator_declined".into(),
                                        message: "The connection closed before relocation".into(),
                                        detail: None,
                                    });
                                }
                                check_busy(&from_root, inputs, &liveness.lock().unwrap())
                            })?;
                    if commit.changed {
                        commits.notify_waiters();
                    }
                    Ok(commit.reply)
                },
            )
            .await
    }

    async fn check_coordinator_follow(&self) -> Result<(), HandlerError> {
        let not_running = || {
            chats_cannot_follow(
                "Wait for Agent Coordination to start before relocating this folder.",
                Cause::new("agent_coordination_not_running", Group::WAIT),
            )
        };
        let (supervisor, catalog) = timeout(COORDINATOR_DISCOVERY_BOUND, async {
            tokio::try_join!(
                self.participant_discovery.supervisor_list(),
                self.participant_discovery.catalog_list(),
            )
        })
        .await
        .map_err(|_| not_running())?
        .map_err(|_| not_running())?;
        let configured = supervisor
            .modules
            .iter()
            .any(|m| m.module_id == "prefrontal");
        let running = catalog.modules.iter().find(|m| m.module_id == "prefrontal");
        if !configured && running.is_none() {
            return Ok(());
        }
        let Some(entry) = running.filter(|entry| entry.ready) else {
            return Err(not_running());
        };
        if entry.capabilities.as_ref().is_some_and(|caps| {
            caps.provides
                .iter()
                .any(|cap| cap == PROJECT_FOLDER_FOLLOW_CAPABILITY)
        }) {
            // This version of Projects cannot reserve the folder move with Agent Coordination.
            return Err(chats_cannot_follow(
                "Update Agents and Projects before relocating this folder.",
                Cause::new("agents_and_projects_too_old", Group::UPDATE),
            ));
        }
        Err(chats_cannot_follow(
            "Update Agent Coordination before relocating this folder.",
            Cause::new("agent_coordination_too_old", Group::UPDATE),
        ))
    }
}

fn chats_cannot_follow(message: &str, cause: Cause) -> HandlerError {
    HandlerError {
        code: "chats_cannot_follow".into(),
        message: message.into(),
        detail: Some(json!({"causes": [cause]})),
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "camelCase")]
struct BusyAgent<'a> {
    agent_id: &'a str,
    name: &'a str,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
}

fn check_busy(
    root: &str,
    inputs: &BusyInputs,
    liveness: &LivenessState,
) -> Result<(), RegistryError> {
    let mut agents = BTreeSet::new();
    for row in &inputs.checkpoints {
        agents.insert(BusyAgent {
            agent_id: &row.agent_id,
            name: &row.name,
            state: row.state,
            harness: None,
            session_id: None,
        });
    }
    for row in &inputs.sessions {
        let harness = row.harness.as_deref();
        let session_id = row.session_id.as_deref();
        let state = match (harness, session_id) {
            (Some(harness), Some(session_id)) if !harness.is_empty() && !session_id.is_empty() => {
                match liveness.read(&SessionKey::new(harness, session_id)) {
                    Read::Active => "active",
                    Read::Unknown(_) => "unknown",
                    Read::Idle | Read::Gone => continue,
                }
            }
            _ => "unknown",
        };
        agents.insert(BusyAgent {
            agent_id: &row.agent_id,
            name: &row.name,
            state,
            harness,
            session_id,
        });
    }
    if agents.is_empty() {
        return Ok(());
    }
    Err(RegistryError::Domain {
        code: "root_busy".into(),
        message: "Finish or pause the listed Fonsos before relocating this folder".into(),
        detail: Some(json!({"which":"fromRoot", "root":root, "agents": agents})),
    })
}
