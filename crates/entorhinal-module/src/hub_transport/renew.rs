use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{timeout_at, Instant};

use super::{configured::warn_refusal, Hub};
use crate::{
    hub_move::HubRef,
    hub_restore::{Reason, RenewClient, Renewed},
    log_client::{service_call_error, TransportError},
    HandlerError,
};

const METHOD: &str = "ckbus.hub_renew";

#[async_trait]
impl RenewClient for Hub {
    async fn configured(&self, deadline: Instant) -> Result<HubRef, HandlerError> {
        timeout_at(deadline, self.configured_hub())
            .await
            .map_err(|_| unavailable())?
    }

    async fn require_capability(
        &self,
        module: &str,
        capability: &str,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        timeout_at(deadline, async {
            let consumer = self.bus_consumer().await.map_err(|_| unavailable())?;
            let catalog = consumer.catalog_list().await.map_err(|_| unavailable())?;
            let entry = catalog
                .modules
                .iter()
                .find(|entry| entry.module_id == module && entry.is_present() && entry.is_running())
                .ok_or_else(unavailable)?;
            Ok(entry
                .capabilities
                .as_ref()
                .is_some_and(|caps| caps.provides.iter().any(|cap| cap == capability)))
        })
        .await
        .map_err(|_| unavailable())?
    }

    async fn renew(
        &self,
        request_key: &str,
        expected_hub_id: &str,
        reason: Reason,
        deadline: Instant,
    ) -> Result<Renewed, HandlerError> {
        timeout_at(deadline, async {
            let consumer = self.bus_consumer().await.map_err(|_| unavailable())?;
            let reply = consumer.call(
                RouteTarget::ManagementSurface { module_id: "ckbus".into() },
                BindIdentity::new(crate::MODULE_ID, "restore-hub-renew"),
                serde_json::to_vec(&json!({"method": METHOD, "params": {
                    "request_key": request_key, "expected_hub_id": expected_hub_id, "reason": reason.wire(),
                }})).expect("serializable renew request"),
                CallOptions::default(),
            ).await.map_err(|error| match service_call_error(error) {
                TransportError::Refusal { code, detail, message } => {
                    warn_refusal(METHOD, &code);
                    HandlerError {
                        code, detail, message: message.unwrap_or_else(|| "The message bus refused to renew the shared list.".into()),
                    }
                }
                _ => unavailable(),
            })?;
            decode(&reply)
        }).await.map_err(|_| unavailable())?
    }
}

fn decode(reply: &[u8]) -> Result<Renewed, HandlerError> {
    #[derive(Deserialize)]
    #[serde(tag = "state", rename_all = "snake_case")]
    enum State {
        Renewing,
        Renewed { hub_id: String },
    }

    let mut reply: Value = serde_json::from_slice(reply).map_err(|_| unavailable())?;
    let result = reply["result"].take();
    if let Some(error) = result.get("error").or_else(|| reply.get("error")) {
        if let Some(code) = error["code"].as_str() {
            warn_refusal(METHOD, code);
            return Err(HandlerError {
                code: code.into(),
                message: "The message bus refused to renew the shared list.".into(),
                detail: error.get("detail").cloned(),
            });
        }
    }
    match serde_json::from_value(result).map_err(|_| unavailable())? {
        State::Renewing => Ok(Renewed::Renewing),
        State::Renewed { hub_id } if entorhinal_catalog::is_hex(&hub_id, 64) => {
            Ok(Renewed::Renewed { hub_id })
        }
        State::Renewed { .. } => Err(unavailable()),
    }
}

fn unavailable() -> HandlerError {
    HandlerError::new(
        "hub_unavailable",
        "The message bus could not confirm the shared list's setup.",
    )
}
