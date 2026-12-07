//! Operator trust uses authenticated pins, never a caller-supplied capability set.
use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    catalog_app_install::TRUST_PUBLISHER,
    catalog_blob::{BlobStore, CatalogError},
    catalog_network::{Limits, RegistryClient},
    catalog_ops::PUBLISHER_TRUST,
    encode_result, HandlerError, ProjectsHandler, RouteKey,
};
use entorhinal_catalog::{archive, is_hex, names, record, sha256_hex};
use entorhinal_core::{
    agent::consent::{ConsentRequest, RequestState},
    catalog_agent::{app_trust_identity, CatalogPin},
    catalog_grants::{Operation, PublisherGrant},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PublisherPin {
    pub name: String,
    pub version: String,
    pub publisher_fingerprint: String,
    pub manifest_sha256: String,
    pub archive_sha256: String,
}
impl From<CatalogPin> for PublisherPin {
    fn from(p: CatalogPin) -> Self {
        Self {
            name: p.name,
            version: p.version,
            publisher_fingerprint: p.publisher_fingerprint,
            manifest_sha256: p.manifest_sha256,
            archive_sha256: p.archive_sha256,
        }
    }
}
/// Only a local pin implementation can supply the authenticated closure. Pins
/// and their publisher/digest bindings must not originate in request parameters.
pub trait PinSource: Send + Sync {
    fn pins(
        &self,
        store: &RegistryStore,
        agent: &str,
        publisher: &str,
    ) -> Result<Vec<PublisherPin>, CatalogError>;
}
struct StoredPins;
impl PinSource for StoredPins {
    fn pins(
        &self,
        store: &RegistryStore,
        agent: &str,
        publisher: &str,
    ) -> Result<Vec<PublisherPin>, CatalogError> {
        Ok(store
            .catalog_pins(agent)
            .map_err(|e| CatalogError::new("storage_error", e.to_string()))?
            .into_iter()
            .filter(|p| p.publisher_fingerprint == publisher)
            .map(PublisherPin::from)
            .collect())
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TrustRequest {
    publisher_fingerprint: String,
    agent_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AppTrustRequest {
    agent_id: String,
    fingerprint: String,
    request_key: String,
}

fn validate_fingerprint(fingerprint: &str) -> Result<(), HandlerError> {
    if !is_hex(fingerprint, 64) {
        return Err(HandlerError::new(
            "invalid_params",
            "publisher fingerprint must be 64 lower-case hex",
        ));
    }
    Ok(())
}

fn trust_pins(
    store: &RegistryStore,
    source: &dyn PinSource,
    request: &TrustRequest,
    receipt: Option<&ConsentRequest>,
    now: i64,
) -> Result<Vec<PublisherPin>, HandlerError> {
    let mut pins = source.pins(store, &request.agent_id, &request.publisher_fingerprint)?;
    if let Some(receipt) = receipt {
        pins.extend(
            store
                .catalog_app_trust_pins(
                    &request.agent_id,
                    &receipt.identity.request_key,
                    &request.publisher_fingerprint,
                    now,
                )?
                .into_iter()
                .map(PublisherPin::from),
        );
        pins.sort_unstable();
        pins.dedup();
    }
    Ok(pins)
}

fn trust_reply(id: &str) -> Result<Vec<u8>, HandlerError> {
    encode_result(json!({"outcome":"trusted","id":id,"operation":"install"}))
}
fn unavailable(pin: &PublisherPin) -> CatalogError {
    CatalogError {
        code: "manifest_unavailable",
        message: format!("manifest unavailable for {}@{}", pin.name, pin.version),
        detail: Some(json!({"name":pin.name,"version":pin.version})),
    }
}
async fn ceiling(
    store: &RegistryStore,
    pins: &[PublisherPin],
    publisher: &str,
    client: impl Fn(&str) -> Result<RegistryClient, CatalogError> + Send + Sync + 'static,
    sql: &Arc<crate::move_driver::SqlOperations>,
) -> Result<Vec<String>, CatalogError> {
    if pins.is_empty() {
        return Err(CatalogError::new(
            "manifest_unavailable",
            "no authenticated pins from this publisher",
        ));
    }
    let mut tokens = BTreeSet::new();
    let client = Arc::new(client);
    for pin in pins {
        let result = async {
            if pin.publisher_fingerprint != publisher || !is_hex(&pin.manifest_sha256, 64) {
                return Err(unavailable(pin));
            }
            let mapped = names::map_name(&pin.name).map_err(|_| unavailable(pin))?;
            if mapped.canonical != pin.name
                || mapped.scope == "cortexkit"
                || pin
                    .version
                    .parse::<entorhinal_catalog::semver::Version>()
                    .is_err()
            {
                return Err(unavailable(pin));
            }
            let folder = store.store_folder().to_path_buf();
            let held = pin.clone();
            let manifest =
                match crate::catalog_sql::run(sql.tracked(move || cached_manifest(&folder, &held)))
                    .await?
                {
                    Some(bytes) => bytes,
                    None => {
                        let client = client.clone();
                        let scope = format!("@{}", mapped.scope);
                        let client =
                            crate::catalog_sql::run(sql.tracked(move || client(&scope))).await?;
                        client
                            .fetch_manifest(&format!(
                                "v1/packages/{}/{}/{}/ck.json",
                                mapped.scope, mapped.name, pin.version
                            ))
                            .await
                            .map_err(|_| unavailable(pin))?
                    }
                };
            if manifest.len() > 65_536 || sha256_hex(&manifest) != pin.manifest_sha256 {
                return Err(unavailable(pin));
            }
            let manifest = record::parse_manifest(&manifest).map_err(|_| unavailable(pin))?;
            if manifest.name != pin.name || manifest.version != pin.version {
                return Err(unavailable(pin));
            }
            Ok(manifest.requires.capabilities)
        }
        .await
        .map_err(|_| unavailable(pin))?;
        tokens.extend(result);
    }
    Ok(tokens.into_iter().collect())
}
fn cached_manifest(
    folder: &std::path::Path,
    pin: &PublisherPin,
) -> Result<Option<Vec<u8>>, CatalogError> {
    // block_in_place panics on a current-thread runtime: tests fail before any
    // disk I/O if this helper is accidentally called outside the blocking pool.
    #[cfg(test)]
    tokio::task::block_in_place(|| {});
    match BlobStore::new(folder)?.read_verified(&pin.archive_sha256) {
        Ok(bytes) => archive::read(&bytes)
            .ok()
            .and_then(|members| members.get("ck.json").map(|bytes| bytes.to_vec()))
            .map(Some)
            .ok_or_else(|| unavailable(pin)),
        Err(e) if e.code == "blob_unknown" => Ok(None),
        Err(_) => Err(unavailable(pin)),
    }
}
impl ProjectsHandler {
    pub(super) async fn catalog_trust_publisher(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(TRUST_PUBLISHER, key)?;
        let p: AppTrustRequest = serde_json::from_value(params).map_err(super::invalid_params)?;
        validate_fingerprint(&p.fingerprint)?;
        let identity = app_trust_identity(&p.agent_id, &p.request_key, &p.fingerprint);
        identity.validate()?;
        let _lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| crate::tool_provider::writes::pending(None))?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let deadline = received + std::time::Duration::from_secs(60);
        let receipt = crate::catalog_sql::until(deadline, "publisher trust evidence", move || {
            store.consent_request(&identity)?.ok_or_else(|| {
                HandlerError::new(
                    "manifest_unavailable",
                    "no publisher refusal for this app install request",
                )
            })
        })
        .await?;
        if receipt.state == RequestState::Applied {
            return trust_reply(
                receipt
                    .outcome
                    .as_ref()
                    .and_then(|v| v["id"].as_str())
                    .ok_or_else(|| {
                        HandlerError::new("consent_lost", "publisher trust receipt has no grant id")
                    })?,
            );
        }
        self.catalog_publisher_trust_request(
            TrustRequest {
                agent_id: p.agent_id,
                publisher_fingerprint: p.fingerprint,
            },
            key,
            received,
            Arc::new(StoredPins),
            Some(receipt),
        )
        .await
    }

    pub(super) async fn catalog_publisher_trust(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.catalog_publisher_trust_from(params, key, received, Arc::new(StoredPins))
            .await
    }
    pub(crate) async fn catalog_publisher_trust_from(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
        source: Arc<dyn PinSource>,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PUBLISHER_TRUST, key)?;
        let p: TrustRequest = serde_json::from_value(params).map_err(super::invalid_params)?;
        validate_fingerprint(&p.publisher_fingerprint)?;
        self.catalog_publisher_trust_request(p, key, received, source, None)
            .await
    }

    async fn catalog_publisher_trust_request(
        &self,
        p: TrustRequest,
        key: RouteKey,
        received: Instant,
        source: Arc<dyn PinSource>,
        receipt: Option<ConsentRequest>,
    ) -> Result<Vec<u8>, HandlerError> {
        let store = self.with_store(|s| Ok(s.clone()))?;
        let deadline = received + std::time::Duration::from_secs(60);
        let db = store.clone();
        let initial_source = source.clone();
        let initial_request = TrustRequest {
            agent_id: p.agent_id.clone(),
            publisher_fingerprint: p.publisher_fingerprint.clone(),
        };
        let evidence = receipt.clone();
        let clock = self.clock;
        let pins = crate::catalog_sql::until(
            deadline,
            "publisher trust pins",
            self.catalog_sql.tracked(move || {
                let agent = db
                    .agent_row(&initial_request.agent_id)?
                    .ok_or_else(|| HandlerError::new("unknown_agent", "unknown placement agent"))?;
                if agent.status != "live" {
                    return Err(HandlerError::new("gone", "placement agent is not live"));
                }
                trust_pins(
                    &db,
                    initial_source.as_ref(),
                    &initial_request,
                    evidence.as_ref(),
                    clock(),
                )
            }),
        )
        .await?;
        let client_store = store.clone();
        let ceiling = timeout_at(
            deadline,
            ceiling(
                &store,
                &pins,
                &p.publisher_fingerprint,
                move |scope| RegistryClient::for_scope(&client_store, scope, Limits::MODULE),
                &self.catalog_sql,
            ),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("publisher trust manifests"))??;
        let summary = format!(
            "Trust publisher {} for install at agent {}",
            p.publisher_fingerprint, p.agent_id
        );
        let summary = trust_summary(summary, &ceiling);
        if summary.chars().count() > 200 {
            return Err(HandlerError::new(
                "invalid_params",
                "confirmation summary exceeds 200 characters",
            ));
        }
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline,self.operator_confirmer.confirm_operator(&summary,key)) => { result.map_err(|_| crate::catalog_sql::expired("publisher trust confirmation"))??; }
        }
        let writer = tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline,self.writer.clone().lock_owned()) => result.map_err(|_| crate::catalog_sql::expired("publisher trust writer admission"))?,
        };
        if *guard.cancelled.borrow() {
            return Err(OperatorConfirmError::Declined.into());
        }
        if Instant::now() >= deadline {
            return Err(crate::catalog_sql::expired("publisher trust write"));
        }
        let principal = json!(self.admission_for(key).principal);
        crate::catalog_sql::until(
            deadline,
            "publisher trust write",
            self.catalog_sql.tracked(move || {
                let (_writer, _confirmation) = (writer, guard);
                let now = clock();
                let latest = trust_pins(&store, source.as_ref(), &p, receipt.as_ref(), now)?;
                if latest != pins {
                    return Err(HandlerError::new(
                        "manifest_unavailable",
                        "authenticated pins changed during confirmation",
                    ));
                }
                let mut random = [0u8; 16];
                getrandom::getrandom(&mut random)
                    .map_err(|e| HandlerError::new("store_error", e.to_string()))?;
                let grant = PublisherGrant {
                    id: format!("pg_{}", entorhinal_catalog::hex(&random)),
                    publisher_fingerprint: p.publisher_fingerprint,
                    operation: Operation::Install,
                    placement_agent_id: p.agent_id,
                    ceiling,
                    card_ref: None,
                    granted_at_ms: now,
                    revoked_at_ms: None,
                };
                let id = if let Some(receipt) = receipt {
                    store.insert_app_publisher_grant(&grant, &principal, &receipt)?
                } else {
                    store.insert_publisher_grant(&grant, &principal)?
                };
                trust_reply(&id)
            }),
        )
        .await
    }
}
fn trust_summary(identity: String, ceiling: &[String]) -> String {
    let tokens = if ceiling.is_empty() {
        "none".into()
    } else {
        ceiling.join(", ")
    };
    let summary = format!("{identity}; capabilities: {tokens}");
    if summary.chars().count() <= 200 {
        summary
    } else {
        identity
    }
}
#[cfg(test)]
#[path = "catalog_grants_tests.rs"]
mod tests;
