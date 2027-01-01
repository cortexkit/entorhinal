//! Read the local choice without opening a connection to the chosen hub.

use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{timeout, Duration};

use super::Hub;
use crate::{hub_leave::not_ready, hub_move::HubRef, HandlerError};

const METHOD: &str = "ckbus.hub_status";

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
                    crate::log_client::warn_call_error(
                        "ckbus",
                        "management_surface",
                        METHOD,
                        &error,
                    );
                    not_ready()
                })?;
            let mut value: Value = serde_json::from_slice(&reply).map_err(|_| not_ready())?;
            decode_status(value["result"].take())
        })
        .await
        .map_err(|_| not_ready())?
    }
}
