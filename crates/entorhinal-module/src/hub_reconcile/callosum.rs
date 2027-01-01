use async_trait::async_trait;
use entorhinal_core::hub_reconcile::{IncidentIdentity, PERMISSION_RECOVERY_MESSAGE};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, CatalogList};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{timeout_at, Duration, Instant};

use crate::{
    log_client::{service_call_error, SubcConnector, TransportError},
    HandlerError,
};

const MODULE: &str = "callosum";
const CAPABILITY: &str = "permission-recovery/v1";
const HOLD: &str = "callosum.permission_recovery_hold";
const START: &str = "callosum.permission_recovery_start";
const STATUS: &str = "callosum.permission_recovery_status";
pub(crate) const CALL_BUDGET: Duration = Duration::from_secs(2);

#[async_trait]
pub(crate) trait PermissionRecoveryClient: Send + Sync {
    async fn advertises_permission_recovery(&self, deadline: Instant)
        -> Result<bool, HandlerError>;
    async fn hold(
        &self,
        incident: &IncidentIdentity,
        deadline: Instant,
    ) -> Result<HoldOutcome, HandlerError>;
    async fn start(
        &self,
        incident: &IncidentIdentity,
        recovery_id: &str,
        witnesses: &[String],
        deadline: Instant,
    ) -> Result<HoldOutcome, HandlerError>;
    async fn status(
        &self,
        incident_id: &str,
        deadline: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError>;
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum HoldOutcome {
    Held,
    Finished(TerminalPhase),
    GuardsPending { modules: Option<Vec<String>> },
    GroupNotReady,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TerminalPhase {
    Complete,
    Overridden,
}

impl TerminalPhase {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Overridden => "overridden",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldReply {
    held: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishedReply {
    held: bool,
    phase: TerminalPhase,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Holding,
    Waiting,
    Refilling,
    Complete,
    Overridden,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Done {
    None,
    Pending,
    Acknowledged,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PermissionRecoveryStatus {
    phase: Phase,
    done: Done,
    blockers: Vec<Value>,
    more_blockers: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    held: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    blocked_modules: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    missing_witnesses: Option<Vec<String>>,
}

impl PermissionRecoveryStatus {
    pub(crate) fn terminal_phase(&self) -> Option<TerminalPhase> {
        match self.phase {
            Phase::Complete => Some(TerminalPhase::Complete),
            Phase::Overridden => Some(TerminalPhase::Overridden),
            _ => None,
        }
    }

    pub(crate) fn missing_witnesses(&self) -> &[String] {
        self.missing_witnesses.as_deref().unwrap_or_default()
    }
}

pub(crate) fn unavailable() -> HandlerError {
    HandlerError::new(
        "permission_recovery_unavailable",
        PERMISSION_RECOVERY_MESSAGE,
    )
}

pub(super) fn conflict() -> HandlerError {
    HandlerError::new(
        "recovery_conflict",
        "A different permission recovery start plan is already recorded",
    )
}

fn decode_hold(reply: Result<Vec<u8>, TransportError>) -> Result<HoldOutcome, HandlerError> {
    match reply {
        Ok(bytes) => {
            if let Ok(HeldReply { held: true }) = serde_json::from_slice(&bytes) {
                Ok(HoldOutcome::Held)
            } else if let Ok(FinishedReply { held: false, phase }) = serde_json::from_slice(&bytes)
            {
                Ok(HoldOutcome::Finished(phase))
            } else {
                Err(unavailable())
            }
        }
        Err(TransportError::Refusal { code, detail, .. }) if code == "guards_pending" => {
            let modules = detail
                .as_ref()
                .and_then(|detail| detail.get("modules"))
                .map(|modules| serde_json::from_value(modules.clone()))
                .transpose()
                .map_err(|_| unavailable())?;
            Ok(HoldOutcome::GuardsPending { modules })
        }
        Err(TransportError::Refusal { code, .. }) if code == "fed_not_ready" => {
            Ok(HoldOutcome::GroupNotReady)
        }
        Err(TransportError::Refusal {
            code,
            message,
            detail,
        }) if matches!(
            code.as_str(),
            "recovery_conflict" | "fed_bad_request" | "fed_not_authorized"
        ) =>
        {
            let message = message.unwrap_or_else(|| "Callosum refused permission recovery".into());
            Err(HandlerError {
                code,
                message,
                detail,
            })
        }
        Err(_) => Err(unavailable()),
    }
}

fn decode_status(
    reply: Result<Vec<u8>, TransportError>,
) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
    match reply {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| unavailable()),
        Err(TransportError::Refusal { code, .. }) if code == "recovery_unknown" => Ok(None),
        Err(_) => Err(unavailable()),
    }
}

fn incident_params(incident: &IncidentIdentity) -> Value {
    json!({"incident_id": incident.incident_id, "fleet_id": incident.fleet_id,
        "hub_id": incident.hub_id, "origin": incident.origin})
}

fn request(method: &str, params: Value) -> Value {
    json!({"method": method, "params": params})
}

fn hold_request(incident: &IncidentIdentity) -> Value {
    request(HOLD, incident_params(incident))
}

pub(super) fn valid_witnesses(witnesses: &[String]) -> bool {
    witnesses
        .iter()
        .all(|id| entorhinal_catalog::is_hex(id, 32))
        && witnesses.windows(2).all(|pair| pair[0] < pair[1])
}

fn start_request(incident: &IncidentIdentity, recovery_id: &str, witnesses: &[String]) -> Value {
    assert!(valid_witnesses(witnesses) && witnesses.binary_search(&incident.origin).is_ok());
    let mut params = incident_params(incident);
    params["recovery_id"] = json!(recovery_id);
    params["witnesses"] = json!(witnesses);
    request(START, params)
}

fn status_request(incident_id: &str) -> Value {
    request(STATUS, json!({"incident_id": incident_id}))
}

fn advertised(catalog: &CatalogList) -> bool {
    catalog.modules.iter().any(|entry| {
        entry.module_id == MODULE
            && entry.is_present()
            && entry.is_running()
            && entry.capabilities.as_ref().is_some_and(|capabilities| {
                capabilities
                    .provides
                    .iter()
                    .any(|value| value == CAPABILITY)
            })
    })
}

#[async_trait]
impl PermissionRecoveryClient for SubcConnector {
    async fn advertises_permission_recovery(
        &self,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        timeout_at(deadline, self.installed_catalog())
            .await
            .map_err(|_| unavailable())?
            .map(|catalog| advertised(&catalog))
            .map_err(|_| unavailable())
    }

    async fn hold(
        &self,
        incident: &IncidentIdentity,
        deadline: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        decode_hold(call(self, hold_request(incident), deadline).await)
    }

    async fn start(
        &self,
        incident: &IncidentIdentity,
        recovery_id: &str,
        witnesses: &[String],
        deadline: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        decode_hold(
            call(
                self,
                start_request(incident, recovery_id, witnesses),
                deadline,
            )
            .await,
        )
    }

    async fn status(
        &self,
        incident_id: &str,
        deadline: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        decode_status(call(self, status_request(incident_id), deadline).await)
    }
}

async fn call(
    connector: &SubcConnector,
    body: Value,
    deadline: Instant,
) -> Result<Vec<u8>, TransportError> {
    timeout_at(deadline, async {
        let consumer = connector.consumer().await?;
        consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: MODULE.into(),
                },
                BindIdentity::new(crate::MODULE_ID, "permission-recovery"),
                serde_json::to_vec(&body).map_err(|_| TransportError::Unavailable)?,
                CallOptions::default(),
            )
            .await
            .map_err(service_call_error)
    })
    .await
    .map_err(|_| TransportError::NoReply)?
}

#[cfg(test)]
pub(crate) struct Unadvertised;

#[cfg(test)]
#[async_trait]
impl PermissionRecoveryClient for Unadvertised {
    async fn advertises_permission_recovery(&self, _: Instant) -> Result<bool, HandlerError> {
        Ok(false)
    }

    async fn hold(&self, _: &IncidentIdentity, _: Instant) -> Result<HoldOutcome, HandlerError> {
        panic!("hold called without the permission recovery capability")
    }

    async fn start(
        &self,
        _: &IncidentIdentity,
        _: &str,
        _: &[String],
        _: Instant,
    ) -> Result<HoldOutcome, HandlerError> {
        panic!("start called without the permission recovery capability")
    }

    async fn status(
        &self,
        _: &str,
        _: Instant,
    ) -> Result<Option<PermissionRecoveryStatus>, HandlerError> {
        panic!("status called without the permission recovery capability")
    }
}

pub(crate) fn default_client(
    connector: std::sync::Arc<SubcConnector>,
) -> std::sync::Arc<dyn PermissionRecoveryClient> {
    #[cfg(not(test))]
    {
        connector
    }
    #[cfg(test)]
    {
        let _ = connector;
        std::sync::Arc::new(Unadvertised)
    }
}

#[cfg(test)]
mod tests;
