use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use entorhinal_core::mail_assignments::{MailAckReason, MailSource};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{log_client::SubcConnector, HandlerError};

pub(super) const CAPABILITY: &str = "mail-source/v1";

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Availability {
    Ready {
        #[serde(skip_serializing)]
        incarnation: Option<String>,
        #[serde(skip_serializing)]
        spawn: Option<u64>,
        last_exit_ms: Option<u64>,
    },
    Restarting,
    TooOld,
}

impl Availability {
    pub(super) fn ready(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }
}

pub(super) type Providers = BTreeMap<String, Availability>;

#[derive(Debug, Deserialize)]
pub(super) struct Addresses {
    pub source: MailSource,
    pub addresses: Vec<Address>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Address {
    pub address_id: String,
    pub address: String,
    pub account_name: String,
    pub can_assign: bool,
    pub reason: Option<String>,
}

#[async_trait]
pub(super) trait MailSourceClient: Send + Sync {
    async fn providers(&self) -> Result<Providers, HandlerError>;
    async fn source_addresses(&self, module: &str) -> Result<Addresses, HandlerError>;
}

pub(super) fn client() -> Arc<dyn MailSourceClient> {
    Arc::new(SubcConnector::from_args(std::env::args_os()))
}

fn discovery_unavailable() -> HandlerError {
    HandlerError::new("hub_not_ready", "Mail provider discovery is unavailable")
}

pub(super) fn source_unavailable() -> HandlerError {
    HandlerError::new(
        "source_unavailable",
        "The mail source cannot be read right now",
    )
}

#[async_trait]
impl MailSourceClient for SubcConnector {
    async fn providers(&self) -> Result<Providers, HandlerError> {
        // Unit tests without a daemon must not open the operator's connection.
        #[cfg(test)]
        if crate::log_client::subc_connection_file(std::env::args_os()).is_none() {
            return Err(discovery_unavailable());
        }
        let consumer = self.consumer().await.map_err(|_| discovery_unavailable())?;
        let (running, supervisor, live_catalog) = tokio::try_join!(
            consumer.resolve_providers(CAPABILITY),
            consumer.supervisor_list(),
            consumer.catalog_list(),
        )
        .map_err(|_| discovery_unavailable())?;
        let installed = self
            .installed_catalog()
            .await
            .map_err(|_| discovery_unavailable())?;
        let live_spawns: BTreeMap<String, (Option<String>, Option<u64>)> = live_catalog
            .modules
            .into_iter()
            .map(|entry| (entry.module_id, (entry.incarnation, entry.spawn)))
            .collect();
        let mut providers: Providers = installed
            .modules
            .into_iter()
            .filter(|entry| {
                entry
                    .capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.provides.iter().any(|cap| cap == CAPABILITY))
            })
            .map(|entry| (entry.module_id, Availability::Restarting))
            .collect();
        providers.extend(running.iter().map(|module| {
            let (incarnation, spawn) = live_spawns.get(module).cloned().unwrap_or((None, None));
            (
                module.clone(),
                Availability::Ready {
                    incarnation,
                    spawn,
                    last_exit_ms: None,
                },
            )
        }));
        for entry in supervisor.modules {
            if known_source(&entry.module_id).is_none() && !providers.contains_key(&entry.module_id)
            {
                continue;
            }
            let availability = if entry.live && running.contains(&entry.module_id) {
                let (incarnation, catalog_spawn) = live_spawns
                    .get(&entry.module_id)
                    .cloned()
                    .unwrap_or((None, None));
                Availability::Ready {
                    incarnation,
                    spawn: catalog_spawn.or(entry.spawn_generation),
                    last_exit_ms: entry.last_exit_ms,
                }
            } else if entry.live {
                Availability::TooOld
            } else {
                Availability::Restarting
            };
            providers.insert(entry.module_id, availability);
        }
        Ok(providers)
    }

    async fn source_addresses(&self, module: &str) -> Result<Addresses, HandlerError> {
        // The person reads one sentence for every failure, so the log must name
        // the cause. Never log the reply: it lists mail addresses.
        let failed = |code: &str| {
            tracing::warn!(target: "mail_assignments", module, code, "mail source addresses unavailable");
            source_unavailable()
        };
        let consumer = self
            .consumer()
            .await
            .map_err(|_| failed("service_unreachable"))?;
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: module.into(),
                },
                BindIdentity::new("ck-entorhinal", "mail-assignments"),
                br#"{"method":"mail.source_addresses","params":{}}"#.to_vec(),
                CallOptions::default(),
            )
            .await
            .map_err(|error| match error {
                CallError::Module(body) => failed(&body.code),
                error => match error.route_open_refusal() {
                    Some(refusal) => failed(&refusal.code),
                    None => failed(&error.to_string()),
                },
            })?;
        if let Ok(value) = serde_json::from_slice::<Value>(&reply) {
            if let Some(code) = value["error"]["code"].as_str() {
                return Err(failed(code));
            }
        }
        decode_addresses(&reply).map_err(|_| failed("reply_invalid"))
    }
}

pub(super) fn decode_addresses(reply: &[u8]) -> Result<Addresses, HandlerError> {
    let mut value: Value = serde_json::from_slice(reply).map_err(|_| source_unavailable())?;
    if value.get("error").is_some() {
        return Err(source_unavailable());
    }
    let result = value.get_mut("result").map(Value::take).unwrap_or(value);
    serde_json::from_value(result).map_err(|_| source_unavailable())
}

pub(super) fn known_source(module: &str) -> Option<MailSource> {
    match module {
        "plexus" => Some(MailSource::Gmail),
        "cerebellum" => Some(MailSource::AppleMail),
        _ => None,
    }
}

pub(super) fn too_old(computer: &str, module: &str) -> HandlerError {
    HandlerError {
        code: "too_old".into(),
        message: "Update the mail provider before changing assignments".into(),
        detail: Some(json!({"computer_id":computer,"module_id":module})),
    }
}

pub(super) fn waiting_reason(availability: &Availability) -> MailAckReason {
    match availability {
        Availability::Ready { .. } => MailAckReason::NotConfirmed,
        Availability::Restarting => MailAckReason::Restarting,
        Availability::TooOld => MailAckReason::TooOld,
    }
}
