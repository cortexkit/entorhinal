//! Read the local choice without opening a connection to the chosen hub.

use std::{collections::BTreeSet, sync::Mutex};

use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{timeout, Duration};

use super::Hub;
use crate::{hub_leave::not_ready, hub_move::HubRef, HandlerError};

const METHOD: &str = "ckbus.hub_status";

pub(super) fn warn_refusal(method: &'static str, code: &str) {
    static SEEN: Mutex<BTreeSet<(&'static str, String)>> = Mutex::new(BTreeSet::new());
    if SEEN.lock().unwrap().insert((method, code.to_owned())) {
        tracing::warn!(
            module = "ckbus",
            method,
            code,
            "message bus refused the hub request"
        );
    }
}

#[derive(Deserialize)]
struct Status {
    hub: Option<NamedHub>,
}

#[derive(Deserialize)]
struct NamedHub {
    id: String,
    generation: String,
}

pub(crate) fn decode_status(result: Value) -> Result<HubRef, HandlerError> {
    let status: Status = serde_json::from_value(result).map_err(|_| not_ready())?;
    let hub = status.hub.ok_or_else(not_ready)?;
    if !entorhinal_catalog::is_hex(&hub.id, 64) {
        return Err(not_ready());
    }
    let generation = hub.generation.parse().map_err(|_| not_ready())?;
    Ok(HubRef {
        id: hub.id,
        generation,
    })
}

impl Hub {
    pub(crate) async fn configured_hub(&self) -> Result<HubRef, HandlerError> {
        timeout(Duration::from_secs(3), async {
            let consumer = self.bus_consumer().await.map_err(|_| not_ready())?;
            let reply = consumer
                .call(
                    RouteTarget::ManagementSurface {
                        module_id: "ckbus".into(),
                    },
                    BindIdentity::new(crate::MODULE_ID, "hub-leave"),
                    serde_json::to_vec(&json!({"method":METHOD,"params":{}}))
                        .map_err(|_| not_ready())?,
                    CallOptions::default(),
                )
                .await
                .map_err(|error| {
                    if let CallError::Module(body) = &error {
                        warn_refusal(METHOD, &body.code);
                    }
                    crate::log_client::warn_call_error(
                        "ckbus",
                        "management_surface",
                        METHOD,
                        &error,
                    );
                    not_ready()
                })?;
            let mut value: Value = serde_json::from_slice(&reply).map_err(|_| not_ready())?;
            if let Some(code) = value["error"]["code"].as_str() {
                warn_refusal(METHOD, code);
            }
            decode_status(value["result"].take())
        })
        .await
        .map_err(|_| not_ready())?
    }
}
