use std::collections::BTreeMap;

use async_trait::async_trait;
use entorhinal_core::mail_assignments::{MailAckReason, MailSource};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::{log_client::SubcConnector, module_table::ModuleTable, HandlerError};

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
    async fn fresh_providers(&self) -> Result<Providers, HandlerError> {
        self.providers().await
    }
    async fn source_addresses(&self, module: &str) -> Result<Addresses, HandlerError>;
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

impl SubcConnector {
    async fn mail_provider_snapshot(&self, fresh: bool) -> Result<Providers, HandlerError> {
        // Unit tests without a daemon must not open the operator's connection.
        #[cfg(test)]
        if crate::log_client::subc_connection_file(std::env::args_os()).is_none() {
            return Err(discovery_unavailable());
        }
        let consumer = self.consumer().await.map_err(|_| discovery_unavailable())?;
        let (supervisor, catalog) = tokio::try_join!(
            async {
                consumer
                    .supervisor_list()
                    .await
                    .map_err(|_| discovery_unavailable())
            },
            async {
                if fresh {
                    // A mail restriction acknowledgement must match the provider
                    // process running now, even if its restart notice is still in flight.
                    self.fresh_table().await
                } else {
                    self.table().await
                }
                .map_err(|_| discovery_unavailable())
            },
        )?;
        Ok(provider_availability(&catalog, supervisor))
    }
}

fn provider_availability(
    catalog: &ModuleTable,
    supervisor: subc_client_rs::SupervisorListResponse,
) -> Providers {
    // Like the SDK's capability lookup, running claimants need not be ready to
    // accept a new route. The supervisor separately reports whether they live.
    let mut providers: Providers = catalog
        .modules
        .iter()
        .filter(|entry| entry.provides(CAPABILITY))
        .map(|entry| {
            let availability = if entry.is_running() {
                Availability::Ready {
                    incarnation: entry.incarnation.as_deref().map(str::to_owned),
                    spawn: entry.spawn,
                    last_exit_ms: None,
                }
            } else {
                Availability::Restarting
            };
            (entry.module_id.to_string(), availability)
        })
        .collect();
    for entry in supervisor.modules {
        if known_source(&entry.module_id).is_none() && !providers.contains_key(&entry.module_id) {
            continue;
        }
        let availability = if entry.live {
            match providers.get_mut(&entry.module_id) {
                Some(Availability::Ready {
                    spawn,
                    last_exit_ms,
                    ..
                }) => {
                    *spawn = spawn.or(entry.spawn_generation);
                    *last_exit_ms = entry.last_exit_ms;
                    continue;
                }
                _ => Availability::TooOld,
            }
        } else {
            Availability::Restarting
        };
        providers.insert(entry.module_id, availability);
    }
    providers
}

#[async_trait]
impl MailSourceClient for SubcConnector {
    async fn providers(&self) -> Result<Providers, HandlerError> {
        self.mail_provider_snapshot(false).await
    }

    async fn fresh_providers(&self) -> Result<Providers, HandlerError> {
        self.mail_provider_snapshot(true).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fake_daemon::DaemonSnapshot;

    #[test]
    fn one_inventory_classifies_mail_providers_and_keeps_supervisor_spawn_fallback() {
        let process = |module_id, live, spawn_generation| {
            json!({"module_id":module_id, "enabled":true, "state":"running", "health":"ok",
                   "live":live, "spawn_generation":spawn_generation, "last_exit_ms":123})
        };
        let provider = |module_id, state, spawn| {
            json!({"module_id":module_id, "state":state, "ready":false, "roles":[], "control_ops":[],
                    "capabilities":{"provides":[CAPABILITY]}, "incarnation":"daemon", "spawn":spawn})
        };
        let snapshot = DaemonSnapshot::new(
            1,
            vec![process("plexus", true, 8), process("cerebellum", true, 9)],
            vec![
                provider("plexus", "running", None),
                provider("away", "restarting", Some(10)),
                provider("external", "running", Some(7)),
            ],
        );
        let table = ModuleTable::from_catalog(snapshot.catalog);
        let providers = provider_availability(&table, snapshot.supervisor);
        assert_eq!(
            providers,
            BTreeMap::from([
                ("away".into(), Availability::Restarting),
                ("cerebellum".into(), Availability::TooOld),
                (
                    "external".into(),
                    Availability::Ready {
                        incarnation: Some("daemon".into()),
                        spawn: Some(7),
                        last_exit_ms: None
                    }
                ),
                (
                    "plexus".into(),
                    Availability::Ready {
                        incarnation: Some("daemon".into()),
                        spawn: Some(8),
                        last_exit_ms: Some(123)
                    }
                ),
            ])
        );
    }
}
