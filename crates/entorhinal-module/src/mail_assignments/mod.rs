mod commit;
mod prepare;
mod provider_client;
mod reads;
mod sync;

#[cfg(test)]
mod fake_mail_source;
#[cfg(test)]
mod tests;

use std::{
    sync::{atomic::AtomicI64, Arc, Mutex},
    time::Duration,
};

use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;
use subc_protocol::{
    scope::{FederatedPeerClass, ScopeKind},
    Principal,
};
use tokio::{
    sync::{watch, Notify},
    task::JoinHandle,
    time::{timeout_at, Instant},
};

use crate::{
    hub_identity_log::SharedLog, hub_write::HubSql, HandlerError, ProjectsHandler, RouteAdmission,
    RouteKey,
};
use provider_client::{MailSourceClient, Providers};

pub(super) const PREPARE: &str = "mail.prepare";
pub(super) const COMMIT: &str = "mail.commit";
pub(super) const RESULT: &str = "mail.result";
pub(super) const READ: &str = "mail.assignments_read";
pub(super) const WATCH: &str = "mail.assignments_watch";
pub(super) const ACTIVE: &str = "mail.active";
pub(super) const RESTRICTIONS: &str = "mail.restrictions";
pub(super) const ACCESS: &str = "mail.access";
pub(super) const ACK: &str = "mail.restriction_ack";
pub(super) const CAPABILITY: &str = "mail-assignments/v1";
pub(super) const OPERATIONS: &[(&str, bool, &str)] = &[
    (
        PREPARE,
        true,
        "Prepare a review of a Fonso mail assignment change.",
    ),
    (
        COMMIT,
        true,
        "Commit a reviewed mail assignment change after required operator verification.",
    ),
    (
        RESULT,
        false,
        "Read the recorded outcome of a mail assignment commit request.",
    ),
    (
        READ,
        false,
        "Read a Fonso's mail assignments and restriction confirmation.",
    ),
    (
        WATCH,
        false,
        "Watch for changes to a Fonso's mail assignments and restriction confirmation.",
    ),
    (
        ACTIVE,
        false,
        "List active mail assignments for Fonsos held on this computer.",
    ),
    (
        RESTRICTIONS,
        false,
        "List stored managed mail restrictions.",
    ),
    (
        ACCESS,
        false,
        "Read mail access for this source and Fonso, optionally checking the live hub.",
    ),
    (
        ACK,
        true,
        "Record that the calling source enforces a Fonso's mail restriction.",
    ),
];

const BOUND: Duration = Duration::from_secs(5);
struct FreshFlight {
    log: Arc<dyn SharedLog>,
    ready: watch::Receiver<Option<bool>>,
}

pub(super) struct Mail {
    client: Arc<dyn MailSourceClient>,
    wake: Arc<Notify>,
    task: Mutex<Option<JoinHandle<()>>>,
    fresh: Arc<Mutex<Option<FreshFlight>>>,
    commit: tokio::sync::Mutex<()>,
    pub(super) ack_revision: Arc<AtomicI64>,
    #[cfg(test)]
    ids: Option<AtomicI64>,
    #[cfg(test)]
    fresh_joined: std::sync::atomic::AtomicUsize,
}

impl Default for Mail {
    fn default() -> Self {
        Self {
            client: provider_client::client(),
            wake: Arc::default(),
            task: Mutex::default(),
            fresh: Arc::default(),
            commit: tokio::sync::Mutex::default(),
            ack_revision: Arc::default(),
            #[cfg(test)]
            ids: None,
            #[cfg(test)]
            fresh_joined: Default::default(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentRequest {
    agent_id: String,
}

pub(super) fn watch_agent(params: Value) -> Result<String, HandlerError> {
    let request: AgentRequest = decode(params)?;
    validate_id(&request.agent_id)?;
    Ok(request.agent_id)
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params).map_err(crate::invalid_params)
}

fn validate_id(id: &str) -> Result<(), HandlerError> {
    if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
        return Err(HandlerError::new(
            "invalid_params",
            "Invalid mail identifier",
        ));
    }
    Ok(())
}

fn revision(text: &str) -> Result<i64, HandlerError> {
    text.parse::<i64>()
        .ok()
        .filter(|value| *value > 0 && value.to_string() == text)
        .ok_or_else(|| HandlerError::new("invalid_params", "Invalid mail revision"))
}

fn changed() -> HandlerError {
    HandlerError::new(
        "changed_since_review",
        "The mail assignment or restriction changed. Review it again.",
    )
}

fn hub_not_ready() -> HandlerError {
    HandlerError::new(
        "hub_not_ready",
        "Current shared mail access could not be verified",
    )
}

fn forbidden() -> HandlerError {
    HandlerError::new(
        "caller_forbidden",
        "This route may not perform that mail operation",
    )
}

fn operator(admission: &RouteAdmission) -> Result<String, HandlerError> {
    if admission.is_unscoped_local() && matches!(admission.principal, Some(Principal::Direct)) {
        return Ok("direct".into());
    }
    if admission.flow_id.is_none()
        && admission.scope.as_ref().is_some_and(|scope| {
            scope.kind == ScopeKind::Federated && scope.attributes.agent_id.is_none()
        })
    {
        if let Some(peer) = admission.paired_peer().filter(|peer| {
            matches!(
                peer.peer_class,
                FederatedPeerClass::App | FederatedPeerClass::Phone
            ) && peer.remote_claim.is_none()
        }) {
            return Ok(format!("callosum:{}", peer.pairing_id));
        }
    }
    Err(forbidden())
}

pub(super) fn admit_read(admission: &RouteAdmission) -> Result<(), HandlerError> {
    admission
        .principal
        .as_ref()
        .map(|_| ())
        .ok_or_else(forbidden)
}

fn admit_active(admission: &RouteAdmission) -> Result<(), HandlerError> {
    let allowed = match admission.principal.as_ref() {
        Some(Principal::Direct) => true,
        Some(Principal::Reserved { module_id }) => {
            matches!(module_id.as_str(), "prefrontal" | "basal")
        }
        _ => false,
    };
    if allowed && admission.is_unscoped_local() {
        Ok(())
    } else {
        Err(forbidden())
    }
}

impl ProjectsHandler {
    fn mail_sql(&self) -> HubSql {
        self.served_hub_sql()
    }

    fn mail_id(&self) -> Result<String, HandlerError> {
        #[cfg(test)]
        if let Some(ids) = &self.mail.ids {
            return Ok(format!(
                "{:032x}",
                ids.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
        }
        Ok(entorhinal_core::mail_assignments::new_mail_assignment_id()?)
    }

    fn mail_box(&self) -> Result<String, HandlerError> {
        self.health
            .origin
            .daemon_id()
            .map(str::to_owned)
            .ok_or_else(|| {
                HandlerError::new(
                    "computer_unreachable",
                    "This computer's identity is not available",
                )
            })
    }

    async fn mail_providers(&self, deadline: Instant) -> Result<Providers, HandlerError> {
        timeout_at(deadline, self.mail.client.providers())
            .await
            .map_err(|_| hub_not_ready())?
    }

    async fn mail_provider(
        &self,
        admission: &RouteAdmission,
        requested: Option<String>,
        allow_direct: bool,
        deadline: Instant,
    ) -> Result<String, HandlerError> {
        if !admission.is_unscoped_local() {
            return Err(forbidden());
        }
        match admission.principal.as_ref() {
            Some(Principal::Direct) if allow_direct => {
                let module = requested.ok_or_else(|| {
                    HandlerError::new("invalid_params", "Direct mail access requires module_id")
                })?;
                validate_id(&module)?;
                Ok(module)
            }
            Some(Principal::Reserved { module_id }) if requested.is_none() => {
                if self
                    .mail_providers(deadline)
                    .await?
                    .get(module_id)
                    .is_some_and(|state| state.ready())
                {
                    Ok(module_id.clone())
                } else {
                    Err(forbidden())
                }
            }
            _ => Err(forbidden()),
        }
    }

    pub(super) async fn serve_mail(
        &self,
        method: &str,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        // A foreign copy must never serve provider authorization as local truth.
        self.admit_store_write()?;
        let admission = self.admission_for(route);
        let deadline = received + BOUND;
        match method {
            PREPARE => {
                self.mail_prepare(params, operator(&admission)?, deadline)
                    .await
            }
            COMMIT => {
                self.mail_commit(
                    params,
                    operator(&admission)?,
                    route,
                    admission.disconnected,
                    received,
                )
                .await
            }
            RESULT => {
                self.mail_result(params, operator(&admission)?, deadline)
                    .await
            }
            READ => {
                admit_read(&admission)?;
                self.mail_assignments_read(params, deadline).await
            }
            ACTIVE => {
                admit_active(&admission)?;
                self.mail_active(params, deadline).await
            }
            RESTRICTIONS => {
                admit_read(&admission)?;
                self.mail_restrictions(params, deadline).await
            }
            ACCESS => self.mail_access(params, &admission, deadline).await,
            ACK => {
                self.mail_restriction_ack(params, &admission, deadline)
                    .await
            }
            _ => Err(HandlerError::new(
                "unknown_method",
                "Unknown mail operation",
            )),
        }
    }
}
