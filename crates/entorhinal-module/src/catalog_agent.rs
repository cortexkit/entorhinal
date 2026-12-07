//! Agent installs prepare a persistent plan before requesting consent in
//! `catalog_install`. Direct operator removals preview exact pin drops before
//! asking the operator to confirm in person. Both commit through the shared
//! catalog pin writer.
use crate::catalog_blob::CatalogError;
use crate::catalog_consumer::{self, ConsumerDiscovery};
use crate::catalog_sql;
use crate::catalog_trust::CatalogTrust;
use crate::{
    encode_result, tool_provider::encode_tool_reply, HandlerError, Principal, ProjectsHandler,
    RouteAdmission, RouteKey,
};
use entorhinal_catalog::{names, record::VerifiedPackage};
use entorhinal_core::catalog_agent::{CatalogSpec, CatalogTarget, PreparedPackage, PreparedPlan};
use entorhinal_core::catalog_resolution::CatalogSubject;
use entorhinal_core::RegistryStore;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::time::Instant;

pub(crate) type TrustFactory =
    dyn Fn(RegistryStore, &str) -> Result<CatalogTrust, CatalogError> + Send + Sync;
pub const AGENT_GENERATION: &str = "catalog.agent_generation";
pub const ACK_ACTIVATION: &str = "catalog.ack_activation";
pub const REMOVE_PREVIEW: &str = "catalog.agent_remove_preview";
pub const REMOVE: &str = "catalog.agent_remove";

pub(super) fn admit_remove(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if matches!(admission.principal, Some(Principal::Direct))
        && admission.scope.is_none()
        && admission.flow_id.is_none()
    {
        Ok(())
    } else {
        Err(HandlerError::new(
            "caller_forbidden",
            "agent package removal requires a Direct operator",
        ))
    }
}

pub(super) fn check_remove_residence(
    store: &RegistryStore,
    residence: Option<&Arc<crate::hub_residence::Residence>>,
    agent: &str,
) -> Result<(), HandlerError> {
    if let Some(residence) = residence {
        let location = residence.with_context(|context| store.hub_agent_where(agent, context))?;
        if location.archive_id.is_some() {
            return Err(HandlerError::new("agent_archived", "the agent is archived"));
        }
        if location.known
            && !location.stale
            && location.status == "held_elsewhere"
            && location.holder.is_some()
            && location.epoch >= 1
        {
            return Err(HandlerError::new(
                "held_elsewhere",
                "remove packages on the agent's holding computer",
            ));
        }
    }
    Ok(())
}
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
    pub(super) tasks: Arc<Mutex<CatalogTasks>>,
    #[cfg(test)]
    finished: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    authorized: tokio::sync::Notify,
}

#[derive(Default)]
pub(super) struct CatalogTasks {
    preparing: BTreeSet<String>,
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
            tasks: Arc::default(),
            #[cfg(test)]
            finished: Arc::default(),
            #[cfg(test)]
            authorized: tokio::sync::Notify::new(),
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    operation: String,
    target: Value,
    package: String,
    range: String,
}
pub(super) fn failure(error: &HandlerError) -> Value {
    json!({"code":error.code,"message":error.message,"detail":error.detail})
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
impl CatalogAgent {
    fn start(
        &self,
        slot: crate::consent::StoreSlot,
        plan: entorhinal_core::catalog_agent::CatalogPlan,
        clock: fn() -> i64,
    ) {
        if !self
            .tasks
            .lock()
            .unwrap()
            .preparing
            .insert(plan.plan_id.clone())
        {
            return;
        }
        let consumers = self.consumers.clone();
        let sources = self.sources.clone();
        let capabilities = self.capabilities.clone();
        let tasks = self.tasks.clone();
        #[cfg(test)]
        let finished = self.finished.clone();
        tokio::spawn(async move {
            let result = prepare_and_save(
                &slot,
                &plan,
                consumers.as_ref(),
                &sources,
                capabilities.as_ref(),
                clock,
                true,
            )
            .await;
            if let Err(error) = result {
                let slot = slot.clone();
                let plan = plan.clone();
                let _ = catalog_sql::run(move || {
                    crate::consent::open_store(&slot)?
                        .catalog_plan_failed(&plan.plan_id, &plan.agent_id, failure(&error))
                        .map_err(HandlerError::from)
                })
                .await;
            }
            tasks.lock().unwrap().preparing.remove(&plan.plan_id);
            #[cfg(test)]
            finished.notify_one();
        });
    }
}

pub(super) async fn prepare_and_save(
    slot: &crate::consent::StoreSlot,
    plan: &entorhinal_core::catalog_agent::CatalogPlan,
    daemon: &dyn ConsumerDiscovery,
    factory: &Arc<TrustFactory>,
    capabilities: &dyn LocalCapabilities,
    clock: fn() -> i64,
    validate_card: bool,
) -> Result<(), HandlerError> {
    let detail = prepare(slot, plan, daemon, factory, capabilities).await?;
    let slot = slot.clone();
    let plan = plan.clone();
    catalog_sql::run(move || {
        let store = crate::consent::open_store(&slot)?;
        if validate_card {
            preview_card(&store, &plan, &detail)?;
        }
        store.catalog_save_prepared(&plan.plan_id, &plan.agent_id, &detail)?;
        store.catalog_plan_ready(
            &plan.plan_id,
            &plan.agent_id,
            detail.packages.into_iter().map(|p| p.pin).collect(),
            clock(),
        )?;
        Ok(())
    })
    .await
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

fn consumer_generation_reply(
    generation: &entorhinal_core::catalog_agent::CatalogGeneration,
) -> Value {
    let mut reply = generation_reply(generation);
    if let Some(card_id) = &generation.card_id {
        reply["card_id"] = json!(card_id);
    }
    if let Some(installed_by) = &generation.installed_by {
        reply["installed_by"] = json!(installed_by);
    }
    reply
}
fn kind_slot_error(
    conflict: entorhinal_core::catalog_agent::CatalogKindSlotConflict,
) -> HandlerError {
    HandlerError {
        code: "kind_slot_taken".into(),
        message: "A profile or persona swap isn't available yet.".into(),
        detail: Some(json!({
            "kind": conflict.kind,
            "held": conflict.held,
            "requested": conflict.requested,
        })),
    }
}

pub(super) async fn prepare(
    slot: &crate::consent::StoreSlot,
    plan: &entorhinal_core::catalog_agent::CatalogPlan,
    daemon: &dyn ConsumerDiscovery,
    factory: &Arc<TrustFactory>,
    capabilities: &dyn LocalCapabilities,
) -> Result<PreparedPlan, HandlerError> {
    let db = slot.clone();
    let agent = plan.agent_id.clone();
    let pins = catalog_sql::run(move || {
        crate::consent::open_store(&db)?
            .catalog_pins(&agent)
            .map_err(HandlerError::from)
    })
    .await?;
    let mut queue: VecDeque<_> = pins
        .iter()
        .map(|p| p.name.clone())
        .chain([plan.spec.package.clone()])
        .collect();
    let mut scopes = BTreeMap::<String, CatalogTrust>::new();
    // Refresh status for the requested package and every currently pinned
    // publisher scope before selecting any candidate version.
    for name in queue.iter() {
        let scope = format!(
            "@{}",
            names::map_name(name)
                .map_err(|_| HandlerError::new("name_invalid", "invalid package name"))?
                .scope
        );
        if let std::collections::btree_map::Entry::Vacant(entry) = scopes.entry(scope.clone()) {
            let mut trust = open_trust(slot, factory, scope.clone()).await?;
            refresh(&mut trust).await?;
            entry.insert(trust);
        }
    }
    let db = slot.clone();
    let held = pins.clone();
    if let Some(status) = catalog_sql::run(move || {
        crate::consent::open_store(&db)?
            .catalog_blocked_pin(&held)
            .map_err(HandlerError::from)
    })
    .await?
    {
        return Err(status_refusal(&status));
    }
    let mut seen = BTreeSet::new();
    let mut candidates = Vec::<VerifiedPackage>::new();
    let mut first_party = BTreeMap::<(String, String), bool>::new();
    let mut excluded = BTreeMap::<String, Vec<HandlerError>>::new();
    while let Some(name) = queue.pop_front() {
        if !seen.insert(name.clone()) {
            continue;
        }
        if seen.len() > 256 {
            return Err(HandlerError::new("resolution_limit", "too many packages"));
        }
        let scope = format!(
            "@{}",
            names::map_name(&name)
                .map_err(|_| HandlerError::new("name_invalid", "invalid package name"))?
                .scope
        );
        if !scopes.contains_key(&scope) {
            let mut trust = open_trust(slot, factory, scope.clone()).await?;
            refresh(&mut trust).await?;
            scopes.insert(scope.clone(), trust);
        }
        let trust = scopes.get_mut(&scope).expect("scope was opened above");
        for version in trust.versions(&name).await? {
            if candidates.len() >= 1024 {
                return Err(HandlerError::new(
                    "resolution_limit",
                    "too many candidate versions",
                ));
            }
            let (verified, root_certified) =
                match trust.verify_version_with_provenance(&name, &version).await {
                    Ok(package) => package,
                    Err(error) => {
                        excluded.entry(name.clone()).or_default().push(error.into());
                        continue;
                    }
                };
            queue.extend(verified.manifest.requires.packages.keys().cloned());
            first_party.insert((name.clone(), version), root_certified);
            candidates.push(verified);
        }
    }
    let catalog = daemon.catalog_list().await.map_err(|e| HandlerError {
        code: "consumer_unavailable".into(),
        message: format!("daemon catalog: {e:?}"),
        detail: Some(json!({"module_id":"daemon"})),
    })?;
    let caps = capabilities.tokens(&catalog);
    let subject = if plan.operation == "install" {
        CatalogSubject::Install(plan.spec.clone())
    } else {
        CatalogSubject::Upgrade(plan.spec.clone())
    };
    let db = slot.clone();
    let agent = plan.agent_id.clone();
    let resolved_candidates = candidates.clone();
    let resolved_caps = caps.clone();
    let resolved = catalog_sql::run(move || {
        crate::consent::open_store(&db)?
            .catalog_resolve(&agent, subject, &resolved_candidates, &resolved_caps)
            .map_err(HandlerError::from)
    })
    .await
    .map_err(|mut error| {
        // Only surface an excluded candidate's failure when resolution needs
        // that package. Unselected versions and their dependencies may fail.
        let needed = error
            .detail
            .as_ref()
            .and_then(|v| v["package"].as_str())
            .map(str::to_owned)
            .or_else(|| {
                (error.code == "pinned_manifest_missing")
                    .then(|| {
                        pins.iter()
                            .find(|p| {
                                !candidates.iter().any(|v| {
                                    v.record.name == p.name && v.record.version == p.version
                                })
                            })
                            .map(|p| p.name.clone())
                    })
                    .flatten()
            });
        if let Some(errors) = needed
            .as_ref()
            .filter(|_| {
                matches!(
                    error.code.as_str(),
                    "package_not_found" | "no_matching_version" | "pinned_manifest_missing"
                )
            })
            .and_then(|name| excluded.get_mut(name))
        {
            if !errors.is_empty() {
                let preferred = errors
                    .iter()
                    .position(|e| {
                        matches!(e.code.as_str(), "version_tombstoned" | "version_revoked")
                    })
                    .unwrap_or(0);
                return errors.remove(preferred);
            }
        }
        let missing: Vec<_> = candidates
            .iter()
            .flat_map(|p| {
                p.manifest
                    .requires
                    .capabilities
                    .iter()
                    .filter(|t| !caps.contains(t))
                    .map(|t| json!({"package":p.record.name,"capability":t}))
            })
            .collect();
        if !missing.is_empty() {
            error.detail.get_or_insert_with(|| json!({}))["missing_capabilities"] = json!(missing);
        }
        error
    })?;
    if let Some(pin) = resolved.closure.iter().find(|pin| {
        pin.kind == entorhinal_catalog::Kind::Plugin
            || (pin.kind == entorhinal_catalog::Kind::Role && pin.root)
    }) {
        return Err(HandlerError {
            code: "kind_not_allowed".into(),
            message: "plugins and standalone roles belong on the computer install target".into(),
            detail: Some(json!({"field":"spec.package","name":pin.name})),
        });
    }
    if let Some(conflict) =
        entorhinal_core::catalog_agent::kind_slot_conflict(&resolved.closure, &plan.spec.package)
    {
        return Err(kind_slot_error(conflict));
    }
    let db = slot.clone();
    let grants = catalog_sql::run(move || {
        crate::consent::open_store(&db)?
            .publisher_grants()
            .map_err(HandlerError::from)
    })
    .await?;
    let operation = entorhinal_core::catalog_grants::authorization_operation(
        &plan.operation,
        &pins,
        &resolved.closure,
    );
    let mut packages = Vec::new();
    for pin in resolved.closure {
        let verified = candidates
            .iter()
            .find(|v| v.record.name == pin.name && v.record.version == pin.version)
            .expect("resolver returns only verified candidates");
        let root_certified = first_party
            .get(&(pin.name.clone(), pin.version.clone()))
            .copied()
            .unwrap_or(false);
        let scripts = &verified.manifest.body["scripts"];
        let has_scripts = scripts.as_array().is_some_and(|a| !a.is_empty())
            || scripts.as_object().is_some_and(|a| !a.is_empty())
            || (verified.manifest.kind == entorhinal_catalog::Kind::Flow
                && !verified.manifest.body["script"].is_null());
        let mut package = PreparedPackage {
            pin,
            trust: "first_contact".into(),
            capabilities: verified.manifest.requires.capabilities.clone(),
            has_scripts,
            root_certified,
        };
        if entorhinal_core::catalog_grants::coverage(
            &[package.coverage()],
            &grants,
            operation,
            &plan.agent_id,
            true,
        ) == entorhinal_core::catalog_grants::Coverage::Covered
        {
            package.trust = "trusted".into();
        }
        packages.push(package);
    }
    let consumers = catalog_consumer::discover(daemon, &packages).await?;
    let checks =
        catalog_consumer::check(&consumers, &plan.plan_id, Some(&plan.agent_id), &packages).await?;
    Ok(PreparedPlan {
        packages,
        moves: serde_json::to_value(resolved.resolution.moves).unwrap(),
        checks,
    })
}

async fn open_trust(
    slot: &crate::consent::StoreSlot,
    factory: &Arc<TrustFactory>,
    scope: String,
) -> Result<CatalogTrust, HandlerError> {
    let slot = slot.clone();
    let factory = factory.clone();
    catalog_sql::run(move || {
        let store = crate::consent::open_store(&slot)?;
        let mut trust = factory(store, &scope)?;
        trust.use_weak_store(slot);
        Ok(trust)
    })
    .await
}
fn status_refusal(status: &Value) -> HandlerError {
    HandlerError {
        code: if status["state"] == "tombstoned" {
            "version_tombstoned"
        } else {
            "version_revoked"
        }
        .into(),
        message: "pinned package status blocks preparation".into(),
        detail: Some(
            json!({"name":status["name"],"version":status["version"],"reason":status["reason"]}),
        ),
    }
}
fn preview_card(
    store: &RegistryStore,
    plan: &entorhinal_core::catalog_agent::CatalogPlan,
    detail: &PreparedPlan,
) -> Result<Value, HandlerError> {
    use entorhinal_core::agent::consent::{ConsentRequest, RequestIdentity, RequestState};
    let identity = RequestIdentity {
        agent_id: plan.agent_id.clone(),
        tool: "catalog_install".into(),
        request_key: plan.plan_id.clone(),
    };
    let row = ConsentRequest {
        identity,
        args_digest: cortexkit_role_tool_provider::catalog::composition_digest(
            &json!({"plan_id":plan.plan_id}),
        )
        .unwrap(),
        scope_ref: String::new(),
        scope_epoch: 0,
        created_at_ms: 0,
        elicitation_id: None,
        settlement: None,
        state: RequestState::Awaiting,
        outcome: None,
    };
    let operation = entorhinal_core::catalog_grants::authorization_operation(
        &plan.operation,
        &store.catalog_pins(&plan.agent_id)?,
        &detail
            .packages
            .iter()
            .map(|p| p.pin.clone())
            .collect::<Vec<_>>(),
    );
    let context = crate::consent::CardContext {
        caller_label: store
            .agent_row(&plan.agent_id)?
            .ok_or_else(|| HandlerError::new("gone", "agent disappeared"))?
            .name,
        target_kind: "catalog_plan".into(),
        target_label: plan.plan_id.clone(),
        target_scope: json!({"operation":operation.as_str(),"target":{"plan_id":plan.plan_id,"base_pin_digest":plan.base_pin_digest,"prepared":detail}}),
        approves_folder: false,
    };
    crate::consent::render_card(&row,&context).map_err(|e| {
        let mut e = HandlerError::from(e);
        e.detail = Some(json!({"module_id":detail.checks.iter().max_by_key(|c|c.card_section.len()).map(|c|&c.module_id),"modules":detail.checks.iter().map(|c|&c.module_id).collect::<Vec<_>>() }));
        e
    })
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

impl ProjectsHandler {
    #[inline(never)]
    pub(super) fn catalog_agent_remove_preview(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, HandlerError>> {
        Box::pin(async move {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Preview {
                agent_id: String,
                package: String,
            }
            admit_remove(&self.admission_for(key))?;
            let args: Preview = serde_json::from_value(params).map_err(crate::invalid_params)?;
            let store = self.with_store(|s| Ok(s.clone()))?;
            let residence = self.residence();
            catalog_sql::until(
                received + super::catalog_ops::READ_BOUND,
                REMOVE_PREVIEW,
                move || {
                    check_remove_residence(&store, residence.as_ref(), &args.agent_id)?;
                    encode_result(store.catalog_remove_preview(&args.agent_id, &args.package)?)
                },
            )
            .await
        })
    }

    #[inline(never)]
    pub(super) fn catalog_agent_remove(
        &self,
        request: super::WireRequest,
        key: RouteKey,
        received: Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, HandlerError>> {
        Box::pin(async move {
            let caller = request.params["agent_id"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let reply = self.write_wait(request, key, received).await?;
            let envelope: Value = serde_json::from_slice(&reply).map_err(crate::invalid_params)?;
            let generation_id = envelope["result"]["generation_id"]
                .as_str()
                .ok_or_else(|| HandlerError::new("invalid_reply", "missing generation id"))?;
            self.prefetch_catalog(
                &caller,
                generation_id,
                Instant::now() + super::catalog_ops::READ_BOUND,
            )
            .await?;
            Ok(reply)
        })
    }

    pub(super) fn admit_catalog_activation(
        &self,
        key: crate::RouteKey,
    ) -> Result<(), HandlerError> {
        let admission = self.admission_for(key);
        if admission.flow_id.is_some()
            || !matches!(admission.principal,Some(subc_protocol::Principal::Reserved {ref module_id}) if module_id == crate::WRITER_MODULE)
        {
            return Err(HandlerError::new(
                "caller_forbidden",
                "catalog activation is reserved to core",
            ));
        }
        Ok(())
    }
    pub fn catalog_activation(
        &self,
        method: &str,
        params: Value,
        key: crate::RouteKey,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_catalog_activation(key)?;
        activation_on_store(
            &self.with_store(|s| Ok(s.clone()))?,
            method,
            params,
            (self.clock)(),
        )
    }
    pub(super) async fn catalog_activation_wait(
        &self,
        method: String,
        params: Value,
        key: crate::RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_catalog_activation(key)?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let now = (self.clock)();
        catalog_sql::until(
            received + std::time::Duration::from_secs(25),
            "catalog activation",
            move || activation_on_store(&store, &method, params, now),
        )
        .await
    }
    pub async fn execute_catalog_tool(
        &self,
        name: &str,
        mut arguments: Map<String, Value>,
        admission: RouteAdmission,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let stamp = admission
            .scope
            .as_ref()
            .expect("tool admission requires a daemon stamp");
        let caller = stamp
            .attributes
            .agent_id
            .as_deref()
            .expect("tool admission requires an agent");
        let store = self.with_store(|s| Ok(s.clone()))?;
        match name {
            "catalog_prepare" => {
                let spec: Spec =
                    serde_json::from_value(arguments.remove("spec").unwrap_or(Value::Null))
                        .map_err(crate::invalid_params)?;
                if !matches!(spec.operation.as_str(), "install" | "upgrade")
                    || spec.target.get("agent_id").is_none()
                {
                    return Err(HandlerError::new(
                        "operation_not_yet_supported",
                        "only agent installs and upgrades are supported",
                    ));
                }
                if spec.target != json!({"agent_id":caller}) {
                    return Err(HandlerError::new(
                        "caller_forbidden",
                        "agents can prepare only for themselves",
                    ));
                }
                let key = arguments["request_key"]
                    .as_str()
                    .expect("request key validated");
                let plan_id = format!(
                    "plan:{}",
                    entorhinal_catalog::sha256_hex(
                        serde_json::to_vec(&json!([caller, key])).unwrap()
                    )
                );
                let db = store.clone();
                let agent = caller.to_owned();
                let worker_id = plan_id.clone();
                let clock = self.clock;
                let plan = catalog_sql::until(deadline, "catalog_prepare", move || {
                    db.catalog_create_plan(
                        &worker_id,
                        &agent,
                        CatalogTarget::Agent(agent.clone()),
                        &spec.operation,
                        CatalogSpec {
                            package: spec.package,
                            range: spec.range,
                        },
                        clock(),
                    )?;
                    db.catalog_plan(&worker_id, &agent)
                        .map_err(HandlerError::from)
                })
                .await?;
                if plan.state == "pending" {
                    self.catalog_agent
                        .start(Arc::downgrade(&self.store), plan, self.clock);
                }
                encode_tool_reply(json!({"plan_id":plan_id,"state":"pending"}))
            }
            "catalog_plan" => {
                let id = arguments["plan_id"]
                    .as_str()
                    .expect("validated plan id")
                    .to_owned();
                let caller = caller.to_owned();
                catalog_sql::until(deadline, "catalog_plan", move || {
                    let plan = store.catalog_plan(&id, &caller)?;
                    let mut value = serde_json::to_value(&plan).unwrap();
                    if plan.state == "ready" {
                        let detail = store.catalog_prepared(&id, &caller)?;
                        if detail.picks().is_some() {
                            use entorhinal_core::agent::consent::RequestIdentity;
                            let identity = RequestIdentity {
                                agent_id: caller.clone(),
                                tool: "catalog_install".into(),
                                request_key: id.clone(),
                            };
                            if let Some(refusal) = store
                                .consent_request(&identity)?
                                .and_then(|row| row.outcome)
                                .and_then(|mut outcome| outcome.get_mut("error").map(Value::take))
                                .filter(|error| {
                                    matches!(
                                        error["code"].as_str(),
                                        Some(
                                            "presence_required"
                                                | "pick_invalid"
                                                | "card_changed"
                                                | "consent_picks_unsupported"
                                        )
                                    )
                                })
                            {
                                // The terminal write refusal is the source of
                                // truth for both install replay and plan status.
                                value["state"] = json!("failed");
                                value["refusal"] = refusal;
                                return encode_tool_reply(value);
                            }
                        }
                        value["closure"] = json!(detail.packages);
                        value["moves"] = detail.moves.clone();
                        let checks = json!(detail
                            .checks
                            .iter()
                            .map(|check| json!({
                                "module_id": check.module_id,
                                "kinds": check.kinds,
                                "card_section_bytes": check.card_section.len(),
                            }))
                            .collect::<Vec<_>>());
                        let mut card = preview_card(&store, &plan, &detail)?;
                        // The preview repeats the full check data in its scope and
                        // human-readable facts. Only Cingulate needs that text.
                        let body = card.as_object_mut().expect("rendered consent card");
                        for field in ["facts", "card_picks", "picks_digest"] {
                            body.remove(field);
                        }
                        card["scope"]["target"]["target"]["prepared"]["checks"] = checks.clone();
                        value["checks"] = checks;
                        value["card"] = card;
                    }
                    encode_tool_reply(value)
                })
                .await
            }
            "catalog_generation" => {
                let caller = caller.to_owned();
                catalog_sql::until(deadline, "catalog_generation", move || encode_tool_reply(
                json!({"generations":store.catalog_agent_generations(&caller)?.iter().map(generation_reply).collect::<Vec<_>>()}),
            )).await
            }
            "catalog_install" => {
                // The install may wait minutes for a consent card; it opens the
                // store for each stretch of work instead of holding this handle.
                drop(store);
                // Only install calls need the large consent and write future.
                // Keep it off the stack of the shared request dispatcher.
                Box::pin(self.install_catalog_plan(
                    caller,
                    stamp,
                    arguments["plan_id"].as_str().expect("validated plan id"),
                    deadline,
                ))
                .await
            }
            _ => Err(HandlerError::new("unknown_tool", "unknown catalog tool")),
        }
    }
    pub(super) async fn prefetch_catalog(
        &self,
        caller: &str,
        generation_id: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let db = self.with_store(|store| Ok(store.clone()))?;
        let agent = caller.to_owned();
        let id = generation_id.to_owned();
        let Some(detail) = catalog_sql::until(deadline, "catalog prefetch read", move || {
            let generation = db.catalog_generation(&id, &agent)?;
            if !matches!(generation.state.as_str(), "approved" | "installed") {
                return Ok(None);
            }
            Ok(Some(db.catalog_prepared(&generation.plan_id, &agent)?))
        })
        .await?
        else {
            return Ok(());
        };
        let result = catalog_consumer::prefetch(
            self.catalog_agent.consumers.as_ref(),
            generation_id,
            Some(caller),
            &detail.packages,
            &detail.checks,
            deadline,
        )
        .await;
        let store = self.with_store(|store| Ok(store.clone()))?;
        let caller = caller.to_owned();
        let generation_id = generation_id.to_owned();
        catalog_sql::until(deadline, "catalog prefetch result", move || {
            match result {
                Ok(()) => {
                    store.catalog_generation_ready(&generation_id, &caller)?;
                }
                Err(e) => store.catalog_prefetch_error(&generation_id, &caller, failure(&e))?,
            }
            Ok(())
        })
        .await
    }
    async fn refuse_catalog_write(
        &self,
        store: &RegistryStore,
        row: &entorhinal_core::agent::consent::ConsentRequest,
        target: &Value,
        authorization: entorhinal_core::agent::consent::Authorization,
        error: HandlerError,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let store = store.clone();
        let row = row.clone();
        let target = target.clone();
        let now = (self.clock)();
        catalog_sql::until(deadline, "catalog install refusal", move || {
            crate::tool_provider::writes::refuse_write(
                &store,
                &row,
                "catalog_install",
                &target,
                authorization,
                error,
                now,
            )
        })
        .await
    }
    async fn install_catalog_plan(
        &self,
        caller: &str,
        stamp: &subc_protocol::scope::ScopeStamp,
        id: &str,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        use crate::consent::{CardContext, ConsentCall, ConsentDecision};
        use crate::tool_provider::writes::{pending, replay};
        use entorhinal_core::agent::consent::{
            Authorization, ConsentCommit, ConsentRequest, ConsentWrite, RequestIdentity,
            RequestState,
        };
        // Hold the store slot weakly, so the handle below can be released for
        // the consent card wait and opened again once the card settles.
        let slot = Arc::downgrade(&self.store);
        let mut store = crate::consent::open_store(&slot)?;
        let identity = RequestIdentity {
            agent_id: caller.into(),
            tool: "catalog_install".into(),
            request_key: id.into(),
        };
        let arguments = json!({"plan_id":id});
        let digest = cortexkit_role_tool_provider::catalog::composition_digest(&arguments)
            .expect("JSON arguments canonicalize");
        let db = store.clone();
        let read_identity = identity.clone();
        let saved = catalog_sql::until(deadline, "catalog install consent read", move || {
            db.consent_request(&read_identity)
                .map_err(HandlerError::from)
        })
        .await?;
        if let Some(row) = &saved {
            if row.args_digest != digest {
                return Err(HandlerError::new(
                    "request_key_conflict",
                    "install arguments changed",
                ));
            }
            if row.state != RequestState::Awaiting {
                let outcome = row.outcome.clone().ok_or_else(|| {
                    HandlerError::new("consent_lost", "terminal request has no outcome")
                })?;
                if let Some(generation) = outcome["generation_id"].as_str() {
                    drop(store);
                    self.prefetch_catalog(caller, generation, deadline).await?;
                }
                return replay(outcome);
            }
        }
        let lease = self
            .consent_coordinator
            .try_lease(&identity)
            .ok_or_else(|| pending(saved.as_ref().and_then(|s| s.elicitation_id.clone())))?;
        let row = saved.clone().unwrap_or(ConsentRequest {
            identity,
            args_digest: digest,
            scope_ref: stamp.scope_ref.clone(),
            scope_epoch: i64::try_from(stamp.scope_epoch)
                .map_err(|_| HandlerError::new("caller_forbidden", "scope epoch out of range"))?,
            created_at_ms: (self.clock)(),
            elicitation_id: None,
            settlement: None,
            state: RequestState::Awaiting,
            outcome: None,
        });
        let db = store.clone();
        let plan_id = id.to_owned();
        let agent = caller.to_owned();
        let fresh = catalog_sql::until(deadline, "catalog install target", move || {
            db.catalog_install_target(&plan_id, &agent)
                .map_err(HandlerError::from)
        })
        .await;
        let target = match fresh {
            Ok(target) => target,
            Err(e) if e.code == "catalog_timeout" => return Err(e),
            Err(e) if saved.is_some() => {
                return self
                    .refuse_catalog_write(
                        &store,
                        &row,
                        &Value::Null,
                        Authorization::Card {
                            id: row.elicitation_id.clone().unwrap_or_default(),
                            answer: "deny".into(),
                        },
                        e,
                        deadline,
                    )
                    .await
            }
            Err(e) => return Err(e),
        };
        let plan = if saved.is_some() {
            let db = store.clone();
            let identity = row.identity.clone();
            let plan = catalog_sql::until(deadline, "catalog install saved plan", move || {
                db.consent_write_plan(&identity).map_err(HandlerError::from)
            })
            .await?
            .ok_or_else(|| HandlerError::new("consent_lost", "missing saved catalog target"))?;
            if plan.tool != "catalog_install"
                || plan.arguments != arguments
                || plan.target != target
            {
                return self
                    .refuse_catalog_write(
                        &store,
                        &row,
                        &target,
                        Authorization::Card {
                            id: row.elicitation_id.clone().unwrap_or_default(),
                            answer: "deny".into(),
                        },
                        HandlerError::new("plan_stale", "approved catalog target changed"),
                        deadline,
                    )
                    .await;
            }
            plan
        } else {
            ConsentWrite {
                tool: "catalog_install".into(),
                arguments,
                target,
                grant_class: None,
                scope_id: None,
                folder_checkout: None,
            }
        };
        let detail: PreparedPlan = serde_json::from_value(plan.target["prepared"].clone())
            .map_err(crate::invalid_params)?;
        let needs_picks = detail.picks().is_some();
        if needs_picks && saved.is_none() {
            let catalog =
                tokio::time::timeout_at(deadline, self.catalog_agent.consumers.catalog_list())
                    .await
                    .map_err(|_| {
                        HandlerError::new("catalog_timeout", "Cingulate capability check timed out")
                    })?
                    .map_err(|_| {
                        HandlerError::new(
                            "consent_unavailable",
                            "cannot check Cingulate capabilities",
                        )
                    })?;
            if !catalog.modules.iter().any(|entry| {
                entry.module_id == "cingulate"
                    && entry.capabilities.as_ref().is_some_and(|caps| {
                        caps.provides
                            .iter()
                            .any(|name| name == crate::consent::CARD_PICKS_CAPABILITY)
                    })
            }) {
                return self
                    .refuse_catalog_write(
                        &store,
                        &row,
                        &plan.target,
                        Authorization::Card {
                            id: String::new(),
                            answer: "deny".into(),
                        },
                        HandlerError::new(
                            "consent_picks_unsupported",
                            "Cingulate does not support install-card picks",
                        ),
                        deadline,
                    )
                    .await;
            }
        }
        let db = store.clone();
        let plan_id = id.to_owned();
        let agent = caller.to_owned();
        let next = detail
            .packages
            .iter()
            .map(|p| p.pin.clone())
            .collect::<Vec<_>>();
        let (op, grants, caller_label) =
            catalog_sql::until(deadline, "catalog install authorization", move || {
                Ok((
                    entorhinal_core::catalog_grants::authorization_operation(
                        &db.catalog_plan(&plan_id, &agent)?.operation,
                        &db.catalog_pins(&agent)?,
                        &next,
                    ),
                    db.publisher_grants()?,
                    db.agent_row(&agent)?
                        .ok_or_else(|| HandlerError::new("gone", "agent disappeared"))?
                        .name,
                ))
            })
            .await?;

        let covered = !needs_picks
            && saved.is_none()
            && entorhinal_core::catalog_grants::coverage(
                &detail
                    .packages
                    .iter()
                    .map(PreparedPackage::coverage)
                    .collect::<Vec<_>>(),
                &grants,
                op,
                caller,
                true,
            ) == entorhinal_core::catalog_grants::Coverage::Covered;
        let mut attempt = None;
        let authorization = if covered {
            Authorization::PublisherGrants {
                ids: grants
                    .iter()
                    .filter(|g| {
                        g.placement_agent_id == caller
                            && g.operation == op
                            && g.revoked_at_ms.is_none()
                    })
                    .map(|g| g.id.clone())
                    .collect(),
            }
        } else {
            let context = CardContext {
                caller_label,
                target_kind: "catalog_plan".into(),
                target_label: id.into(),
                target_scope: json!({"operation":op.as_str(),"target":plan.target}),
                approves_folder: false,
            };
            drop(store);
            let obtained = self
                .consent_coordinator
                .obtain_leased(
                    ConsentCall {
                        store: slot.clone(),
                        connector: self.consent_connector.as_ref(),
                        stamp,
                        deadline,
                        now_ms: &self.clock,
                    },
                    &row,
                    &context,
                    Some(&plan),
                    lease,
                )
                .await;
            attempt = Some(obtained?);
            store = crate::consent::open_store(&slot)?;
            match &attempt.as_ref().expect("attempt assigned above").decision {
                ConsentDecision::Pending(id) => return Err(pending(id.clone())),
                ConsentDecision::Replay(outcome) => return replay(outcome.clone()),
                ConsentDecision::Refused("consent_unavailable") => {
                    return Err(HandlerError::new(
                        "consent_unavailable",
                        "Cingulate is unavailable",
                    ))
                }
                ConsentDecision::Refused(code) => {
                    return self
                        .refuse_catalog_write(
                            &store,
                            &row,
                            &plan.target,
                            Authorization::Card {
                                id: row.elicitation_id.clone().unwrap_or_default(),
                                answer: "deny".into(),
                            },
                            HandlerError::new(code, "consent did not authorize installation"),
                            deadline,
                        )
                        .await
                }
                ConsentDecision::Approved(answer) => Authorization::Card {
                    id: answer.elicitation_id.clone(),
                    answer: answer.choice.clone().unwrap_or_default(),
                },
            }
        };
        let commit = ConsentCommit {
            request: row.clone(),
            authorization: authorization.clone(),
            action: "catalog_install".into(),
            target: json!(plan),
            granted: None,
            now_ms: (self.clock)(),
        };
        #[cfg(test)]
        self.catalog_agent.authorized.notify_one();
        let result = self
            .catalog_install_write_wait(id.into(), commit, deadline)
            .await;
        let outcome = match result {
            Ok(body) => {
                let envelope: Value =
                    serde_json::from_slice(&body).map_err(crate::invalid_params)?;
                let outcome = envelope["result"].clone();
                self.prefetch_catalog(
                    caller,
                    outcome["generation_id"].as_str().ok_or_else(|| {
                        HandlerError::new("invalid_reply", "missing generation id")
                    })?,
                    deadline,
                )
                .await?;
                replay(outcome)
            }
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "plan_stale"
                        | "gone"
                        | "invalid_reply"
                        | "consent_lost"
                        | "presence_required"
                        | "pick_invalid"
                        | "card_changed"
                ) =>
            {
                self.refuse_catalog_write(&store, &row, &plan.target, authorization, e, deadline)
                    .await
            }
            Err(e) => Err(e),
        };
        drop(attempt);
        outcome
    }
}

fn activation_on_store(
    store: &RegistryStore,
    method: &str,
    params: Value,
    now: i64,
) -> Result<Vec<u8>, HandlerError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Read {
        agent_id: String,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Ack {
        agent_id: String,
        generation_id: String,
    }
    if method == ACK_ACTIVATION {
        let args: Ack = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let generation = store.catalog_activate_generation(&args.generation_id, &args.agent_id, now).map_err(|e| {
            let mut error = HandlerError::from(e);
            if error.code == "activation_blocked" {
                if let Ok(g) = store.catalog_generation(&args.generation_id, &args.agent_id) {
                    if let Ok(Some(status)) = store.catalog_blocked_pin(&g.closure) {
                        error.detail = Some(json!({"name":status["name"],"version":status["version"],"reason":status["reason"]}));
                    }
                }
            }
            error
        })?;
        let generation = store.catalog_generation(&generation.generation_id, &args.agent_id)?;
        if generation.state == "superseded" {
            return Err(HandlerError::new(
                "invalid_transition",
                format!(
                    "generation {} is superseded; a newer generation is active",
                    args.generation_id
                ),
            ));
        }
        return encode_result(json!({"generation":generation_reply(&generation)}));
    }
    let args: Read = serde_json::from_value(params).map_err(crate::invalid_params)?;
    let generations = store.catalog_agent_generations(&args.agent_id)?;
    let active = generations
        .iter()
        .find(|g| matches!(g.state.as_str(), "active" | "degraded"));
    let ready = generations
        .iter()
        .filter(|g| {
            g.state == "ready"
                && active.is_none_or(|a| {
                    (g.created_at_ms, &g.generation_id) > (a.created_at_ms, &a.generation_id)
                })
        })
        .collect::<Vec<_>>();
    encode_result(
        json!({"active":active.map(consumer_generation_reply),"ready":ready.into_iter().map(consumer_generation_reply).collect::<Vec<_>>()}),
    )
}
