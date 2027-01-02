//! Call-bound Cingulate transport. No card operation uses an unscoped route;
//! only calls that this module makes for itself do.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, CloseRouteOptions, RouteHandle, SubcConsumer};
use subc_protocol::{
    scope::{ScopeSelector, ScopeStamp},
    BindIdentity, RouteTarget,
};
use tokio::time::{timeout_at, Instant};

use crate::log_client::SubcConnector;

pub(super) const CALL_BUDGET: Duration = Duration::from_secs(115);
pub(super) const AWAIT_MS: i64 = 100_000;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct Owner {
    pub scope_ref: String,
    pub epoch: i64,
}
pub(super) fn request_bytes(method: &str, params: &Value) -> Result<Vec<u8>, ConsentError> {
    serde_json::to_vec(&json!({"method":method,"params":params}))
        .map_err(|_| ConsentError::InvalidReply)
}

impl Owner {
    pub fn from_stamp(stamp: &ScopeStamp) -> Result<Self, ConsentError> {
        Ok(Self {
            scope_ref: stamp.scope_ref.clone(),
            epoch: i64::try_from(stamp.scope_epoch).map_err(|_| ConsentError::InvalidReply)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ConsentError {
    Refused(String),
    Ambiguous,
    InvalidReply,
}

#[async_trait]
pub(super) trait ConsentRoute: Send + Sync {
    async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, ConsentError>;
    async fn close(&self);
}

#[async_trait]
pub(super) trait ConsentConnector: Send + Sync {
    async fn open(
        &self,
        stamp: &ScopeStamp,
        deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError>;

    /// Opens a route as this module itself, for calls that Approvals takes
    /// from modules and that belong to no caller's card.
    async fn open_unscoped(
        &self,
        _deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        Err(ConsentError::Refused("consent_unavailable".into()))
    }
}

/// Whether Approvals still has to send the permission to the other computers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PublishState {
    Queued,
    Published,
}

/// What Approvals did with one signed permission.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(super) struct PublishedRecord {
    pub id: String,
    // Read by the wire tests only: an accepted permission counts
    // whatever its digest and publish state are.
    #[cfg_attr(not(test), allow(dead_code))]
    pub record_digest: String,
    #[cfg_attr(not(test), allow(dead_code))]
    pub state: PublishState,
    /// The container that counts when Approvals already had the same
    /// permission signed by another device. It replaces the one sent.
    pub stays_b64url: Option<String>,
}

/// Calls to Approvals that this module makes for itself.
pub(super) struct ConsentClient<'a> {
    pub connector: &'a dyn ConsentConnector,
    pub deadline: Instant,
}

impl ConsentClient<'_> {
    /// Hands signed permissions to Approvals, which sends them to the
    /// computers they name. The replies come in the order of the containers.
    /// Sending the same container again is safe. A different permission under
    /// an id already sent is refused `elicitation_request_conflict`.
    ///
    /// `subject_names` are display names by subject id. Pass them only when
    /// Approvals declares `APPROVALS_PUBLISH_NAMES`: versions without it
    /// refuse the member, so it is sent only when there are names.
    pub async fn fleet_record_publish(
        &self,
        containers_b64url: &[String],
        subject_names: Option<&BTreeMap<String, String>>,
    ) -> Result<Vec<PublishedRecord>, ConsentError> {
        #[derive(Deserialize)]
        struct Reply {
            records: Vec<PublishedRecord>,
        }
        if containers_b64url.is_empty() {
            return Ok(vec![]);
        }
        let mut params = json!({"containers_b64url":containers_b64url});
        if let Some(names) = subject_names.filter(|names| !names.is_empty()) {
            params["subject_names"] = json!(names);
        }
        let route = timeout_at(self.deadline, self.connector.open_unscoped(self.deadline))
            .await
            .map_err(|_| ConsentError::Ambiguous)??;
        let reply = bounded_call(
            route.as_ref(),
            "fleet.record_publish",
            params,
            self.deadline,
        )
        .await;
        // The outcome is known, so closing may not outlast the caller's wait.
        let _ = timeout_at(self.deadline, route.close()).await;
        serde_json::from_value::<Reply>(reply?)
            .ok()
            .map(|reply| reply.records)
            .filter(|records| records.len() == containers_b64url.len())
            .ok_or(ConsentError::InvalidReply)
    }
}

pub(super) struct SubcCingulate {
    pub connector: Arc<SubcConnector>,
}

fn call_error(error: CallError) -> ConsentError {
    if let Some(refusal) = error.route_open_refusal() {
        return ConsentError::Refused(refusal.code.clone());
    }
    match error {
        CallError::Module(body) if body.code != "cancelled" => ConsentError::Refused(body.code),
        _ => ConsentError::Ambiguous,
    }
}

#[async_trait]
impl ConsentConnector for SubcCingulate {
    async fn open(
        &self,
        stamp: &ScopeStamp,
        deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        let selector = ScopeSelector::new(
            stamp.owner.clone(),
            stamp.scope_ref.clone(),
            Some(stamp.scope_epoch),
        );
        self.open_route(Some(selector), deadline).await
    }

    async fn open_unscoped(
        &self,
        deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        self.open_route(None, deadline).await
    }
}

impl SubcCingulate {
    async fn open_route(
        &self,
        scope: Option<ScopeSelector>,
        deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        static NEXT_ROUTE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let consumer = timeout_at(deadline, self.connector.consumer())
            .await
            .map_err(|_| ConsentError::Ambiguous)?
            .map_err(|_| ConsentError::Refused("consent_unavailable".into()))?;
        crate::current_directory::read_current_directory(std::env::current_dir)
            .map_err(|_| ConsentError::Refused("consent_unavailable".into()))?;
        // The SDK caches routes by identity. A unique activity prevents one held
        // call's close from tearing down another call under the same owner.
        let activity = format!(
            "agent consent {}",
            NEXT_ROUTE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let identity = BindIdentity::new("ck-entorhinal", activity);
        let target = RouteTarget::ManagementSurface {
            module_id: "cingulate".into(),
        };
        let options = CallOptions {
            timeout: deadline.saturating_duration_since(Instant::now()),
            ..Default::default()
        };
        let handle = timeout_at(deadline, async {
            match scope {
                Some(scope) => {
                    consumer
                        .open_route_scoped(target, identity, scope, options)
                        .await
                }
                None => consumer.open_route(target, identity, options).await,
            }
        })
        .await
        .map_err(|_| ConsentError::Ambiguous)?
        .map_err(|error| {
            crate::log_client::warn_call_error(
                "cingulate",
                "management_surface",
                "route.open",
                &error,
            );
            call_error(error)
        })?;
        Ok(Box::new(SubcConsentRoute {
            consumer,
            handle,
            closed: std::sync::atomic::AtomicBool::new(false),
        }))
    }
}

struct SubcConsentRoute {
    consumer: Arc<SubcConsumer>,
    handle: RouteHandle,
    closed: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl ConsentRoute for SubcConsentRoute {
    async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, ConsentError> {
        let bytes = request_bytes(method, &params)?;
        let reply = self
            .consumer
            .request(
                &self.handle,
                bytes,
                CallOptions {
                    timeout: deadline.saturating_duration_since(Instant::now()),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| {
                if method == "consent.request" && params.get("words").is_some() {
                    if let CallError::Module(body) = &error {
                        if body.code != "cancelled" {
                            // Approvals includes the invalid field path in its message.
                            tracing::warn!(code = %body.code, message = ?body.message, "Approvals refused localized card; filing in English");
                        }
                    }
                }
                crate::log_client::warn_call_error(
                    "cingulate",
                    "management_surface",
                    method,
                    &error,
                );
                call_error(error)
            })?;
        serde_json::from_slice::<Value>(&reply)
            .ok()
            .and_then(|envelope| envelope.get("result").cloned())
            .ok_or(ConsentError::InvalidReply)
    }

    async fn close(&self) {
        if let Err(error) = self
            .consumer
            .close_handle(&self.handle, CloseRouteOptions::default())
            .await
        {
            crate::log_client::warn_call_error(
                "cingulate",
                "management_surface",
                "route.close",
                &error,
            );
        }
        self.closed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Drop for SubcConsentRoute {
    fn drop(&mut self) {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        // Cancellation of the held tool call must also release its carrier.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let consumer = self.consumer.clone();
            let handle = self.handle;
            runtime.spawn(async move {
                if let Err(error) = consumer
                    .close_handle(&handle, CloseRouteOptions::default())
                    .await
                {
                    crate::log_client::warn_call_error(
                        "cingulate",
                        "management_surface",
                        "route.close",
                        &error,
                    );
                }
            });
        }
    }
}

pub(super) async fn bounded_call(
    route: &dyn ConsentRoute,
    method: &str,
    params: Value,
    deadline: Instant,
) -> Result<Value, ConsentError> {
    if Instant::now() >= deadline {
        return Err(ConsentError::Ambiguous);
    }
    timeout_at(deadline, route.call(method, params, deadline))
        .await
        .map_err(|_| ConsentError::Ambiguous)?
}

#[cfg(test)]
#[path = "consent_wire_tests.rs"]
mod tests;
