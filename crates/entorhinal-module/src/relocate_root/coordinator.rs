//! Client for Agent Coordination's project folder follow protocol.

use std::time::Duration;

use async_trait::async_trait;
use cortexkit_causes::{Cause, Group, MAX_CAUSES};
use entorhinal_core::relocate_root::Plan;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::timeout;

use crate::{
    log_client::{encode_hex, service_call_error, warn_call_error, SubcConnector, TransportError},
    HandlerError, ProjectsHandler,
};

use super::PROJECT_FOLDER_FOLLOW_CAPABILITY;

const MODULE: &str = "prefrontal";
const FOLDER_CHECK: &str = "project.folder_check";
const FOLDER_HOLD: &str = "project.folder_hold";
const COORDINATOR_DISCOVERY_BOUND: Duration = Duration::from_secs(5);
const FOLDER_CHECK_BOUND: Duration = Duration::from_secs(10);
const FOLDER_HOLD_BOUND: Duration = Duration::from_secs(15);
const MIN_HOLD_REMAINING_MS: i64 = 10_000;

#[async_trait]
pub(crate) trait FolderFollowTransport: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError>;
}

#[async_trait]
impl FolderFollowTransport for SubcConnector {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|_| TransportError::Unavailable)?;
        self.consumer()
            .await?
            .call(
                RouteTarget::ManagementSurface {
                    module_id: MODULE.into(),
                },
                BindIdentity::new("ck-entorhinal", "project-folder-follow"),
                body,
                CallOptions::default(),
            )
            .await
            .map_err(|error| {
                warn_call_error(MODULE, "management_surface", method, &error);
                service_call_error(error)
            })
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct BlockedItem {
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    count: Option<u64>,
    causes: Vec<Cause>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    result: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckReply {
    ready: bool,
    #[serde(rename = "chats")]
    _chats: u64,
    blocked: Vec<BlockedItem>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldReply {
    held: bool,
    #[serde(rename = "chats")]
    _chats: u64,
    held_until_ms: i64,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum HoldReply {
    Held(HeldReply),
    Blocked(CheckReply),
}

#[derive(Debug)]
enum CheckOutcome {
    Ready,
    Blocked(Vec<BlockedItem>),
}

#[derive(Debug)]
enum HoldOutcome {
    Held { held_until_ms: i64 },
    Blocked { blocked: Vec<BlockedItem> },
}

#[derive(Debug)]
struct MalformedReply;

fn normalize_blocked(mut blocked: Vec<BlockedItem>) -> Result<Vec<BlockedItem>, MalformedReply> {
    for item in &mut blocked {
        if item.kind.is_empty() || item.causes.is_empty() {
            return Err(MalformedReply);
        }
        for cause in &mut item.causes {
            cause.check().map_err(|_| MalformedReply)?;
            if cause.module.is_none() {
                cause.module = Some(MODULE.into());
            }
        }
    }
    Ok(blocked)
}

fn decode_check(bytes: &[u8]) -> Result<CheckOutcome, MalformedReply> {
    let reply: Envelope<CheckReply> = serde_json::from_slice(bytes).map_err(|_| MalformedReply)?;
    match (reply.result.ready, reply.result.blocked.is_empty()) {
        (true, true) => Ok(CheckOutcome::Ready),
        (false, false) => Ok(CheckOutcome::Blocked(normalize_blocked(
            reply.result.blocked,
        )?)),
        _ => Err(MalformedReply),
    }
}

fn decode_hold(bytes: &[u8]) -> Result<HoldOutcome, MalformedReply> {
    let reply: Envelope<HoldReply> = serde_json::from_slice(bytes).map_err(|_| MalformedReply)?;
    match reply.result {
        HoldReply::Held(reply) if reply.held && reply.held_until_ms > 0 => Ok(HoldOutcome::Held {
            held_until_ms: reply.held_until_ms,
        }),
        HoldReply::Blocked(reply) if !reply.ready && !reply.blocked.is_empty() => {
            Ok(HoldOutcome::Blocked {
                blocked: normalize_blocked(reply.blocked)?,
            })
        }
        _ => Err(MalformedReply),
    }
}

fn blocked_error(blocked: &[BlockedItem]) -> HandlerError {
    let mut causes = Vec::new();
    let update = Group::from(Group::UPDATE);
    let mut needs_update = false;
    for cause in blocked.iter().flat_map(|item| &item.causes) {
        needs_update |= cause.group == update;
        if causes.len() < MAX_CAUSES && !causes.contains(&cause) {
            causes.push(cause);
        }
    }
    HandlerError {
        code: "chats_cannot_follow".into(),
        message: if needs_update {
            "Update chat programs before relocating this folder."
        } else {
            "Wait for running chats or work to finish before relocating this folder."
        }
        .into(),
        detail: Some(json!({"causes": causes, "blocked": blocked})),
    }
}

#[derive(PartialEq, Eq)]
pub(super) enum CoordinatorState {
    Absent,
    Capable,
}

impl ProjectsHandler {
    pub(super) async fn check_coordinator_follow(
        &self,
        plan: &Plan,
    ) -> Result<CoordinatorState, HandlerError> {
        let (supervisor, catalog) = timeout(COORDINATOR_DISCOVERY_BOUND, async {
            tokio::try_join!(
                self.participant_discovery.supervisor_list(),
                self.participant_discovery.catalog_list(),
            )
        })
        .await
        .map_err(|_| coordinator_unavailable())?
        .map_err(|_| coordinator_unavailable())?;
        let configured = supervisor.modules.iter().any(|m| m.module_id == MODULE);
        let running = catalog.modules.iter().find(|m| m.module_id == MODULE);
        if !configured && running.is_none() {
            return Ok(CoordinatorState::Absent);
        }
        let Some(entry) = running.filter(|entry| entry.ready) else {
            return Err(coordinator_unavailable());
        };
        if !entry.capabilities.as_ref().is_some_and(|caps| {
            caps.provides
                .iter()
                .any(|cap| cap == PROJECT_FOLDER_FOLLOW_CAPABILITY)
        }) {
            return Err(chats_cannot_follow(
                "Update Agent Coordination before relocating this folder.",
                Cause::new("agent_coordination_too_old", Group::UPDATE),
            ));
        }
        let params = json!({"project_id": plan.project_id(), "root": plan.from_root()});
        let reply = self
            .folder_follow_call(FOLDER_CHECK, params, FOLDER_CHECK_BOUND)
            .await?;
        match decode_check(&reply).map_err(|_| malformed_reply(FOLDER_CHECK))? {
            CheckOutcome::Ready => Ok(CoordinatorState::Capable),
            CheckOutcome::Blocked(blocked) => Err(blocked_error(&blocked)),
        }
    }

    pub(super) async fn hold_coordinator_folder(&self, plan: &Plan) -> Result<i64, HandlerError> {
        for _ in 0..2 {
            let mut random = [0; 16];
            getrandom::getrandom(&mut random).map_err(|error| {
                tracing::warn!(%error, "could not generate a project folder hold key");
                coordinator_unavailable()
            })?;
            let request_key = format!("relocate-hold:{}", encode_hex(&random));
            let params = json!({
                "project_id": plan.project_id(), "root": plan.from_root(), "request_key": request_key,
            });
            let reply = self
                .folder_follow_call(FOLDER_HOLD, params, FOLDER_HOLD_BOUND)
                .await?;
            match decode_hold(&reply).map_err(|_| malformed_reply(FOLDER_HOLD))? {
                HoldOutcome::Held { held_until_ms } => {
                    if held_until_ms.saturating_sub((self.clock)()) >= MIN_HOLD_REMAINING_MS {
                        return Ok(held_until_ms);
                    }
                }
                HoldOutcome::Blocked { blocked } => return Err(blocked_error(&blocked)),
            }
        }
        Err(folder_changing())
    }

    async fn folder_follow_call(
        &self,
        method: &str,
        params: Value,
        bound: Duration,
    ) -> Result<Vec<u8>, HandlerError> {
        match timeout(bound, self.folder_follow.call(method, params)).await {
            Ok(Ok(reply)) => return Ok(reply),
            Ok(Err(TransportError::Refusal { code, .. })) => {
                if method == FOLDER_HOLD && code == "busy" {
                    return Err(folder_changing());
                }
                tracing::warn!(method, %code, "Agent Coordination refused the project folder call");
            }
            Ok(Err(TransportError::Unavailable | TransportError::NoReply)) => {
                tracing::warn!(
                    method,
                    "Agent Coordination did not answer the project folder call"
                );
            }
            Err(_) => tracing::warn!(method, "Agent Coordination project folder call timed out"),
        }
        Err(coordinator_unavailable())
    }
}

fn malformed_reply(method: &str) -> HandlerError {
    tracing::warn!(
        method,
        "Agent Coordination returned a malformed project folder reply"
    );
    coordinator_unavailable()
}

fn coordinator_unavailable() -> HandlerError {
    chats_cannot_follow(
        "Wait for Agent Coordination to start before relocating this folder.",
        Cause::new("agent_coordination_not_running", Group::WAIT),
    )
}

pub(super) fn folder_changing() -> HandlerError {
    chats_cannot_follow(
        "Project chats changed while preparing the move. Try relocating this folder again.",
        Cause::new("project_folder_changing", Group::WAIT).with_module(MODULE),
    )
}

fn chats_cannot_follow(message: &str, cause: Cause) -> HandlerError {
    HandlerError {
        code: "chats_cannot_follow".into(),
        message: message.into(),
        detail: Some(json!({"causes": [cause]})),
    }
}

#[cfg(test)]
#[path = "coordinator_tests.rs"]
pub(crate) mod tests;
