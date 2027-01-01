//! Consumer discovery and shared catalog helpers for computer install generations.
use crate::catalog_blob::CatalogError;
use crate::catalog_consumer::{self, ConsumerDiscovery};
use crate::catalog_trust::{CatalogTrust, InstallRecords};
use crate::HandlerError;
use entorhinal_core::RegistryStore;
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

pub(crate) type TrustFactory =
    dyn Fn(RegistryStore, &str) -> Result<CatalogTrust, CatalogError> + Send + Sync;
pub const AGENT_GENERATION: &str = "catalog.agent_generation";
pub const ACK_ACTIVATION: &str = "catalog.ack_activation";
pub const REMOVE_PREVIEW: &str = "catalog.agent_remove_preview";
pub const REMOVE: &str = "catalog.agent_remove";

pub trait LocalCapabilities: Send + Sync {
    fn tokens(&self, catalog: &subc_client_rs::CatalogList) -> Vec<String>;
}
/// Convert only ready modules' declared cap-* capabilities through the shared
/// catalog adapter. Malformed declarations confer nothing and warn once per name.
#[derive(Default)]
pub struct DaemonCapabilities {
    bad_names: Mutex<BTreeSet<String>>,
}
impl LocalCapabilities for DaemonCapabilities {
    fn tokens(&self, catalog: &subc_client_rs::CatalogList) -> Vec<String> {
        let mut tokens = BTreeSet::new();
        for module in catalog.modules.iter().filter(|module| module.ready) {
            for name in module
                .capabilities
                .iter()
                .flat_map(|caps| &caps.provides)
                .filter(|name| name.starts_with("cap-"))
            {
                match entorhinal_catalog::resolver::manifest_to_capability(name) {
                    Ok(token) => {
                        tokens.insert(token);
                    }
                    Err(_) => {
                        if self.bad_names.lock().unwrap().insert(name.clone()) {
                            tracing::warn!(capability = %name, "ignoring malformed catalog capability declaration");
                        }
                    }
                }
            }
        }
        tokens.into_iter().collect()
    }
}
pub struct CatalogAgent {
    pub consumers: Arc<dyn ConsumerDiscovery>,
    pub sources: Arc<TrustFactory>,
    pub capabilities: Arc<dyn LocalCapabilities>,
    pub(super) install_records: InstallRecords,
    pub(super) tasks: Arc<Mutex<CatalogTasks>>,
    /// The code and module of the install worker's last failure, when the
    /// failure names a module. Kept in memory only, beside the stored code.
    pub(super) install_failure_context: crate::catalog_install_target::FailureContextSlot,
}

#[derive(Default)]
pub(super) struct CatalogTasks {
    pub install: Option<tokio::task::JoinHandle<()>>,
}
impl Default for CatalogAgent {
    fn default() -> Self {
        Self {
            consumers: Arc::new(catalog_consumer::SubcConsumers(Arc::new(
                crate::log_client::SubcConnector::from_args(std::env::args_os().skip(1)),
            ))),
            sources: Arc::new(CatalogTrust::for_scope),
            capabilities: Arc::new(DaemonCapabilities::default()),
            install_records: Arc::default(),
            tasks: Arc::default(),
            install_failure_context: Arc::default(),
        }
    }
}

impl From<crate::catalog_network::NetworkError> for HandlerError {
    fn from(e: crate::catalog_network::NetworkError) -> Self {
        Self {
            code: e.code().into(),
            message: format!("{e:?}"),
            detail: e.detail().cloned(),
        }
    }
}
impl From<entorhinal_core::catalog_resolution::CatalogResolveError> for HandlerError {
    fn from(e: entorhinal_core::catalog_resolution::CatalogResolveError) -> Self {
        match e {
            entorhinal_core::catalog_resolution::CatalogResolveError::Store(e) => e.into(),
            entorhinal_core::catalog_resolution::CatalogResolveError::Refusal(v) => {
                let code = v["code"].as_str().unwrap_or("resolution_failed");
                let kind_slot_taken = code == "kind_slot_taken";
                Self {
                    code: code.into(),
                    message: if kind_slot_taken {
                        "A profile or persona swap isn't available yet.".into()
                    } else {
                        "catalog resolution refused".into()
                    },
                    detail: if kind_slot_taken
                        || matches!(code, "role_mismatch" | "name_kind_mismatch")
                    {
                        v.get("detail").cloned()
                    } else {
                        Some(v)
                    },
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "catalog_agent_tests.rs"]
pub(crate) mod tests;
pub(super) fn generation_reply(
    generation: &entorhinal_core::catalog_agent::CatalogGeneration,
) -> Value {
    let mut reply = serde_json::to_value(generation).unwrap();
    if let Some(object) = reply.as_object_mut() {
        object.remove("publisher_facts");
        object.remove("card_id");
        object.remove("installed_by");
    }
    // Attach the publisher facts recorded at install. A pin with no recorded
    // fact gets no `publisher` object, rather than a guessed one or a panic on
    // stored data; consumers refuse such a package by name.
    if let Some(closure) = reply["closure"].as_array_mut() {
        for pin in closure {
            let fact = pin["name"].as_str().and_then(|name| {
                generation
                    .publisher_facts
                    .iter()
                    .find(|fact| fact.name == name)
            });
            if let Some(fact) = fact {
                pin["publisher"] = json!({
                    "fingerprint": fact.fingerprint,
                    "scope": fact.scope,
                    "first_party": fact.first_party,
                });
            }
        }
    }
    let statuses = &generation.pinned_status;
    if !statuses.is_empty() {
        reply["pinned_status"] = json!(statuses.iter().map(|s| {
            let mut status = json!({"name":s["name"],"version":s["version"],"state":s["state"],"reason":s["reason"]});
            if let Some(since) = s.get("stale_since_ms") { status["stale_since_ms"] = since.clone(); }
            status
        }).collect::<Vec<_>>());
    }
    reply
}

pub(super) async fn refresh(trust: &mut CatalogTrust) -> Result<(), HandlerError> {
    let applied = trust.apply_scope_feed().await?;
    if let Some(e) = applied.refusal {
        return Err(e.into());
    }
    for (_, result) in applied.results {
        result?;
    }
    Ok(())
}
