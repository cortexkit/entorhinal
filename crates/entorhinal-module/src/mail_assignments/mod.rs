mod commit;
pub(super) mod end_all;
mod history;
mod operator;
mod prepare;
mod provider_client;
mod reads;
mod sync;

#[cfg(test)]
mod fake_mail_source;
#[cfg(test)]
mod tests;

use std::{
    sync::{atomic::AtomicI64, Arc, Mutex, Weak},
    time::Duration,
};

use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;
use subc_protocol::Principal;
use tokio::{
    sync::{watch, Notify},
    task::JoinHandle,
    time::{timeout_at, Instant},
};

use crate::{
    hub_identity_log::SharedLog, hub_write::HubSql, HandlerError, ProjectsHandler, RouteAdmission,
    RouteKey,
};
#[cfg(test)]
pub(super) use commit::sample_questions;
use operator::Operator;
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
pub(super) const PHONE_CAPABILITY: &str = "mail-assignments-phone/v1";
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
        "Read one Fonso's mail assignments and restriction confirmation, or every Fonso's assignments.",
    ),
    (
        WATCH,
        false,
        "Watch for changes to one Fonso's or every Fonso's mail assignments and restriction confirmation.",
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

/// What the last live check of the main computer found. While the connection
/// comes and goes, as in the minute after the main computer starts, a check and
/// the subscription can contradict each other. A provider that reads a list and
/// then checks live must get one answer from both.
struct Reached {
    log: Weak<dyn SharedLog>,
    ok: bool,
    until: Instant,
}

const BOUND: Duration = Duration::from_secs(5);
struct FreshFlight {
    log: Arc<dyn SharedLog>,
    ready: watch::Receiver<Option<bool>>,
}

pub(super) struct Mail {
    client: Arc<dyn MailSourceClient>,
    history_client: Arc<crate::log_client::SubcConnector>,
    wake: Arc<Notify>,
    /// Wakes the page's watches after a read of the page was refused.
    pub(super) reread: Arc<Notify>,
    task: Mutex<Option<JoinHandle<()>>>,
    history: history::History,
    fresh: Arc<Mutex<Option<FreshFlight>>>,
    reached: Arc<Mutex<Option<Reached>>>,
    commit: tokio::sync::Mutex<()>,
    pub(super) ack_revision: Arc<AtomicI64>,
    #[cfg(test)]
    ids: Option<AtomicI64>,
    #[cfg(test)]
    fresh_joined: std::sync::atomic::AtomicUsize,
}

impl Mail {
    pub(super) fn new(client: Arc<crate::log_client::SubcConnector>) -> Self {
        Self {
            history_client: client.clone(),
            client,
            wake: Arc::default(),
            reread: Arc::default(),
            task: Mutex::default(),
            history: history::History::default(),
            fresh: Arc::default(),
            reached: Arc::default(),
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
    agent_id: Option<String>,
}

/// The Fonso that a page asks about. Without one, it asks about all of them.
pub(super) fn watch_agent(params: Value) -> Result<Option<String>, HandlerError> {
    let request: AgentRequest = decode(params)?;
    if let Some(agent) = &request.agent_id {
        validate_id(agent)?;
    }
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
        "This computer couldn't check which mail this Fonso may read right now.",
    )
}

fn forbidden() -> HandlerError {
    HandlerError::new(
        "caller_forbidden",
        "This route may not perform that mail operation",
    )
}

const REREAD_AFTER: std::time::Duration = std::time::Duration::from_secs(5);

pub(super) const OPERATOR_APP_ID: &str = "alfonso-desktop";

pub(super) fn admit_operator(admission: &RouteAdmission) -> Result<(), HandlerError> {
    Operator::from_route(admission).map(|_| ())
}

fn admit_active(admission: &RouteAdmission) -> Result<(), HandlerError> {
    let allowed = matches!(
        admission.principal.as_ref(),
        Some(Principal::Reserved { module_id })
            if matches!(module_id.as_str(), "prefrontal" | "basal")
    );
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
        deadline: Instant,
    ) -> Result<String, HandlerError> {
        let module_id = Self::mail_provider_module(admission)?;
        if self
            .mail_providers(deadline)
            .await?
            .get(module_id)
            .is_some_and(|state| state.ready())
        {
            Ok(module_id.to_owned())
        } else {
            Err(forbidden())
        }
    }

    fn mail_provider_module(admission: &RouteAdmission) -> Result<&str, HandlerError> {
        if !admission.is_unscoped_local() {
            return Err(forbidden());
        }
        let Some(Principal::Reserved { module_id }) = admission.principal.as_ref() else {
            return Err(forbidden());
        };
        Ok(module_id)
    }

    /// An app reads the page again only when its watch tells it to. Nothing else
    /// may happen after a refusal, so the watch says so a moment later.
    fn mail_reread_later(&self, code: &str) {
        tracing::info!(target: "mail", code, "the mail page's read was refused; asking for another");
        let reread = self.mail.reread.clone();
        tokio::spawn(async move {
            tokio::time::sleep(REREAD_AFTER).await;
            reread.notify_waiters();
        });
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
                self.mail_prepare(params, Operator::from_route(&admission)?, deadline)
                    .await
            }
            COMMIT => {
                self.mail_commit(
                    params,
                    Operator::from_route(&admission)?,
                    route,
                    admission.disconnected.clone(),
                    received,
                )
                .await
            }
            RESULT => {
                self.mail_result(params, Operator::from_route(&admission)?.key(), deadline)
                    .await
            }
            READ => {
                admit_operator(&admission)?;
                let reply = self.mail_assignments_read(params, deadline).await;
                // A malformed request stays refused, so reading again can't help.
                if let Some(error) = reply.as_ref().err().filter(|e| e.code != "invalid_params") {
                    self.mail_reread_later(&error.code);
                }
                reply
            }
            ACTIVE => {
                admit_active(&admission)?;
                self.mail_active(params, deadline).await
            }
            RESTRICTIONS => {
                self.mail_provider(&admission, deadline).await?;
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
