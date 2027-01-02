//! Each consumer capability declares one package kind; none is a wildcard.
use crate::log_client::{LogTransport, SubcConnector, TransportError};
use crate::{HandlerError, WRITER_MODULE};
use async_trait::async_trait;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::{
    CardPicks, CheckedFlow, ConnectionNeed, ConsumerCheck, PreparedPackage,
};
use futures_util::{stream::FuturesOrdered, StreamExt};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use subc_client_rs::{CatalogEntry, CatalogList};
use subc_protocol::{manifest::ProviderRole, RouteTarget};

pub const SKILL: &str = "ck-catalog-consumer-skill/v1";
pub const PERSONA: &str = "ck-catalog-consumer-persona/v1";
pub const FLOW: &str = "ck-catalog-consumer-flow/v1";
pub const MEMORY_PROFILE: &str = "ck-catalog-consumer-memory-profile/v1";
pub const ROLE: &str = "ck-catalog-consumer-role/v1";
pub const PLUGIN: &str = "ck-catalog-consumer-plugin/v1";
pub const ABILITY: &str = "ck-catalog-consumer-ability/v1";
pub(crate) const CHECK_REPLACES: &str = "ck-catalog-consumer-check-replaces/v1";
const REPLACED_PACKAGE_UNAVAILABLE: &str = "replaced_package_unavailable";
#[cfg(test)]
pub const CAPABILITIES: &[&str] = &[SKILL, PERSONA, FLOW, MEMORY_PROFILE, ROLE, PLUGIN, ABILITY];
pub const SERVICE: &str = "catalog-consumer";
const ROLE_NOT_PROVIDED: &str = "role_not_provided";
const CARD_FACTS_MAX_BYTES: usize = 16_384;
const FLOW_ENTRY_MAX_BYTES: usize = 16 * 1024;
const MAX_CHECKS_IN_FLIGHT: usize = 8;
/// Reply feature for a `grant` on `card_picks.sections[]`: permission records
/// that the person signs while answering the picks. It is listed in a check's
/// `accepts` only when Approvals can put the records on the card and collect
/// the signature.
pub(crate) const PICKS_GRANT: &str = "picks.grant";
/// Approvals declares this when its cards take a section `grant`.
pub(crate) const APPROVALS_OPTION_GRANT: &str = "option-grant/v1";
/// Approvals declares this when `fleet.record_publish` takes `subject_names`.
/// Older versions refuse the request if it has that member.
pub(crate) const APPROVALS_PUBLISH_NAMES: &str = "fleet-record-publish-names/v1";
/// A module declares this when it accepts one signature over a list of
/// permissions, instead of one signature for each.
pub(crate) const SIGNATURE_LIST: &str = "signature-list/v1";
pub(crate) mod review_v2;
pub fn parse_kind(capability: &str) -> Option<Kind> {
    match capability {
        SKILL => Some(Kind::Skill),
        PERSONA => Some(Kind::Persona),
        FLOW => Some(Kind::Flow),
        MEMORY_PROFILE => Some(Kind::MemoryProfile),
        ROLE => Some(Kind::Role),
        PLUGIN => Some(Kind::Plugin),
        ABILITY => Some(Kind::Ability),
        _ => None,
    }
}

#[async_trait]
pub(crate) trait ConsumerDiscovery: Send + Sync {
    /// Running registrations only.
    async fn catalog_list(&self) -> Result<CatalogList, TransportError>;
    async fn installed_catalog(&self) -> Result<CatalogList, TransportError> {
        self.catalog_list().await
    }
    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError>;
}
pub struct SubcConsumers(pub Arc<SubcConnector>);
#[async_trait]
impl ConsumerDiscovery for SubcConsumers {
    async fn catalog_list(&self) -> Result<CatalogList, TransportError> {
        self.0.running_catalog().await
    }
    async fn installed_catalog(&self) -> Result<CatalogList, TransportError> {
        self.0.installed_catalog().await
    }
    async fn open(&self, module: &str) -> Result<Arc<dyn LogTransport>, TransportError> {
        self.0
            .open_internal_service(
                RouteTarget::InternalService {
                    module_id: module.into(),
                    service_id: SERVICE.into(),
                },
                SERVICE,
            )
            .await
    }
}
fn unavailable(module: &str, reason: impl std::fmt::Debug) -> HandlerError {
    HandlerError {
        code: "consumer_unavailable".into(),
        message: format!("catalog consumer {module} is unavailable"),
        detail: Some(json!({"module_id":module,"reason":format!("{reason:?}")})),
    }
}

pub(super) fn is_missing_role(error: &HandlerError) -> bool {
    error.code == "consumer_unavailable"
        && error.detail.as_ref().and_then(|d| d["reason"].as_str()) == Some(ROLE_NOT_PROVIDED)
}

const NO_CONSUMER: &str = "no consumer for ";

pub(super) fn names_no_consumer(error: &HandlerError) -> bool {
    error.code == "consumer_unavailable"
        && error.detail.as_ref().is_some_and(|d| {
            d["module_id"] == WRITER_MODULE
                && d["reason"].as_str().is_some_and(|r| {
                    // `unavailable` formats the input as Debug, including quotes.
                    r.strip_prefix('"')
                        .is_some_and(|s| s.starts_with(NO_CONSUMER))
                })
        })
}

/// A final consumer refusal, carrying the refusal details unchanged.
fn refused(module: &str, refusals: Value) -> HandlerError {
    HandlerError {
        code: "consumer_refused".into(),
        message: format!("{module} refused the plan"),
        detail: Some(json!({"module_id":module,"refusals":refusals})),
    }
}

fn check_refused(consumer: &Consumer, refusals: Value) -> HandlerError {
    if consumer.check_replaces
        && refusals.as_array().is_some_and(|items| {
            items
                .iter()
                .filter_map(|item| item["reason"].as_str())
                .any(|reason| {
                    reason
                        .split_once(':')
                        .map_or(reason, |(code, _)| code)
                        .trim()
                        == REPLACED_PACKAGE_UNAVAILABLE
                })
        })
    {
        return HandlerError {
            detail: Some(
                json!({"module_id":consumer.module,"reason":REPLACED_PACKAGE_UNAVAILABLE,
                "refusals":refusals,"retryable":true}),
            ),
            ..unavailable(&consumer.module, REPLACED_PACKAGE_UNAVAILABLE)
        };
    }
    refused(&consumer.module, refusals)
}

pub(super) fn is_replaced_package_unavailable(error: &HandlerError) -> bool {
    error.code == "consumer_unavailable"
        && error
            .detail
            .as_ref()
            .is_some_and(|detail| detail["reason"] == REPLACED_PACKAGE_UNAVAILABLE)
}
fn route_unavailable(module: &str, error: TransportError) -> HandlerError {
    let mut refusal = unavailable(module, &error);
    refusal
        .detail
        .as_mut()
        .expect("unavailable carries module detail")["route_refusal"] = match error {
        TransportError::Refusal { code, detail, .. } => json!({"code":code,"detail":detail}),
        TransportError::Unavailable => json!({"code":"unavailable"}),
        TransportError::NoReply => json!({"code":"outcome_unknown"}),
    };
    refusal
}
pub struct Consumer {
    module: String,
    display_name: String,
    kinds: Vec<Kind>,
    declared_kinds: Vec<Kind>,
    check_replaces: bool,
    route: Arc<dyn LogTransport>,
}

pub(super) type Replacements = BTreeMap<String, PreparedPackage>;

impl Consumer {
    pub(super) fn consumes(&self, kind: Kind) -> bool {
        self.kinds.contains(&kind)
    }

    pub(super) fn checks_replacements_for(&self, kind: Kind) -> bool {
        self.check_replaces && self.consumes(kind)
    }

    fn replacement<'a>(
        &self,
        package: &PreparedPackage,
        replacements: &'a Replacements,
    ) -> Option<&'a PreparedPackage> {
        self.check_replaces
            .then(|| replacements.get(&package.pin.name))
            .flatten()
    }
}
/// The modules listed by the daemon, except those turned off in its settings.
/// A module that is turned off counts as missing, so its packages are skipped
/// on this computer. Any other module that is not running, including one the
/// daemon reports as `disabled` while it is stopped for an update, stays here,
/// so its packages wait for it instead of leaving the install generation.
pub(super) struct InstalledCatalog {
    enabled: Vec<CatalogEntry>,
}

fn strip_asks(facts: &mut serde_json::Map<String, Value>) {
    for row in facts.values_mut().filter_map(Value::as_object_mut) {
        row.remove("asks");
    }
}

impl InstalledCatalog {
    pub(super) async fn read(daemon: &dyn ConsumerDiscovery) -> Result<Self, HandlerError> {
        let catalog = daemon
            .installed_catalog()
            .await
            .map_err(|e| unavailable("daemon", e))?;
        // `configured_enabled` is the `enabled` value from the daemon's
        // settings file. The runtime state cannot tell a module turned off on
        // purpose apart from one stopped for an update: both read `disabled`.
        // An absent value (older daemon, or no settings entry) is unknown, so
        // the module is kept and waited for rather than skipped.
        let mut enabled: Vec<_> = catalog
            .modules
            .into_iter()
            .filter(|entry| entry.configured_enabled != Some(false))
            .collect();
        enabled.sort_by(|a, b| a.module_id.cmp(&b.module_id));
        Ok(Self { enabled })
    }

    pub(super) fn consumer_ids(&self) -> BTreeSet<String> {
        self.enabled
            .iter()
            .filter(|entry| declared_kinds(entry).next().is_some())
            .map(|entry| entry.module_id.clone())
            .collect()
    }

    /// Whether the daemon lists `module` and its settings don't turn it off.
    /// A module that is listed but not running yet still counts as on.
    pub(super) fn lists_enabled(&self, module: &str) -> bool {
        self.enabled.iter().any(|entry| entry.module_id == module)
    }

    pub(super) fn kinds(&self) -> Vec<Kind> {
        self.enabled.iter().flat_map(declared_kinds).collect()
    }

    /// The listed modules, not turned off, that declare they consume `kind`,
    /// in module ID order.
    pub(super) fn consumers_of(&self, kind: Kind) -> Vec<String> {
        self.enabled
            .iter()
            .filter(|entry| declared_kinds(entry).any(|declared| declared == kind))
            .map(|entry| entry.module_id.clone())
            .collect()
    }

    /// Name the package only if the reply identifies one requested version,
    /// or if the failing module was asked about just one package.
    pub(super) fn attribute_install_failure(
        &self,
        error: HandlerError,
        packages: &[PreparedPackage],
    ) -> HandlerError {
        let Some(entry) = error
            .detail
            .as_ref()
            .and_then(|detail| detail.get("module_id"))
            .and_then(Value::as_str)
            .and_then(|id| self.enabled.iter().find(|entry| entry.module_id == id))
        else {
            return error;
        };
        let kinds: Vec<_> = declared_kinds(entry).collect();
        attribute_package(
            error,
            packages.iter().filter(|p| kinds.contains(&p.pin.kind)),
        )
    }

    /// Capability tokens (`cap/<area>[.<verb>]@<major>`) that listed modules
    /// not turned off declare, whether or not they are running yet. A token
    /// declared only by a module that is starting or updating is on its way,
    /// so packages needing it wait instead of being left out. Malformed
    /// declarations confer nothing.
    pub(super) fn capability_tokens(&self) -> BTreeSet<String> {
        self.enabled
            .iter()
            .flat_map(declared_capabilities)
            .filter(|name| name.starts_with("cap-"))
            .filter_map(|name| entorhinal_catalog::resolver::manifest_to_capability(name).ok())
            .collect()
    }

    pub(super) fn require_known_kinds(&self) -> Result<(), HandlerError> {
        // The daemon can list a non-running module without its declarations.
        // Missing declarations are not evidence that the module consumes nothing.
        if let Some(entry) = self
            .enabled
            .iter()
            .find(|entry| !entry.is_running() && entry.capabilities.is_none())
        {
            return Err(unavailable(&entry.module_id, &entry.state));
        }
        Ok(())
    }

    pub(super) async fn discover(
        &self,
        daemon: &dyn ConsumerDiscovery,
        packages: &[PreparedPackage],
    ) -> Result<Vec<Consumer>, HandlerError> {
        let needed: Vec<_> = packages.iter().map(|package| package.pin.kind).collect();
        let mut required = Vec::new();
        for entry in &self.enabled {
            let kinds: Vec<_> = declared_kinds(entry)
                .filter(|kind| needed.contains(kind))
                .collect();
            if kinds.is_empty() {
                continue;
            }
            let module = &entry.module_id;
            if !entry.is_running() {
                return Err(unavailable(module, &entry.state));
            }
            if !entry.ready {
                return Err(unavailable(module, &entry.not_ready));
            }
            // The daemon can report a missing role as target_unavailable without
            // saying whether the target will come back. The SDK retries that answer.
            if !entry.roles.iter().any(|role| {
                matches!(role, ProviderRole::InternalService { service_id, .. } if service_id == SERVICE)
            }) {
                return Err(HandlerError {
                    code: "consumer_unavailable".into(),
                    message: format!("catalog consumer {module} does not provide the {SERVICE} role"),
                    detail: Some(json!({"module_id": module, "reason": ROLE_NOT_PROVIDED})),
                });
            }
            required.push((entry, kinds));
        }
        let mut consumers = Vec::new();
        for (entry, kinds) in required {
            let module = &entry.module_id;
            let route = daemon
                .open(module)
                .await
                .map_err(|e| route_unavailable(module, e))?;
            let display_name = entry
                .display_name
                .as_deref()
                .filter(|name| !name.trim().is_empty())
                .unwrap_or(module)
                .to_owned();
            consumers.push(Consumer {
                module: module.clone(),
                display_name,
                kinds,
                declared_kinds: declared_kinds(entry).collect(),
                check_replaces: declared_capabilities(entry).any(|s| s == CHECK_REPLACES),
                route,
            });
        }
        for kind in needed {
            if !consumers
                .iter()
                .any(|consumer| consumer.kinds.contains(&kind))
            {
                return Err(unavailable(WRITER_MODULE, format!("{NO_CONSUMER}{kind:?}")));
            }
        }
        Ok(consumers)
    }
}

fn attribute_package<'a>(
    mut error: HandlerError,
    requested: impl Iterator<Item = &'a PreparedPackage> + Clone,
) -> HandlerError {
    if let Some(detail) = error.detail.as_mut().and_then(Value::as_object_mut) {
        if let Some((name, version)) = failed_package(detail, requested) {
            detail.insert("package".into(), json!(format!("{name}@{version}")));
        }
    }
    error
}

fn failed_package<'a>(
    detail: &serde_json::Map<String, Value>,
    requested: impl Iterator<Item = &'a PreparedPackage> + Clone,
) -> Option<(&'a str, &'a str)> {
    let mut found = None;
    let identities = detail
        .get("refusals")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let name = row["package"].as_str().or_else(|| row["name"].as_str())?;
            Some((name, row["version"].as_str()))
        });
    for (name, version) in identities {
        let mut matches = requested
            .clone()
            .filter(|p| p.pin.name == name && version.is_none_or(|v| p.pin.version == v));
        let package = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        let identity = (package.pin.name.as_str(), package.pin.version.as_str());
        if found.is_some_and(|prior| prior != identity) {
            return None;
        }
        found = Some(identity);
    }
    found.or_else(|| {
        let mut requested = requested;
        let p = requested.next()?;
        requested
            .next()
            .is_none()
            .then_some((p.pin.name.as_str(), p.pin.version.as_str()))
    })
}

fn declared_capabilities(entry: &CatalogEntry) -> impl Iterator<Item = &str> {
    entry
        .capabilities
        .iter()
        .flat_map(|caps| &caps.provides)
        .map(String::as_str)
}

fn declared_kinds(entry: &CatalogEntry) -> impl Iterator<Item = Kind> + '_ {
    declared_capabilities(entry).filter_map(parse_kind)
}

/// Whether every one of the running `modules` declares `capability`. A daemon
/// that can't be read counts as no.
pub(super) async fn modules_declare(
    daemon: &dyn ConsumerDiscovery,
    modules: &BTreeSet<&str>,
    capability: &str,
) -> bool {
    daemon.catalog_list().await.is_ok_and(|catalog| {
        modules.iter().all(|module| {
            catalog.modules.iter().any(|entry| {
                entry.module_id == *module
                    && declared_capabilities(entry).any(|declared| declared == capability)
            })
        })
    })
}

/// Whether the running Approvals module declares `capability`. A daemon that
/// can't be read counts as no.
pub(super) async fn approvals_declares(daemon: &dyn ConsumerDiscovery, capability: &str) -> bool {
    modules_declare(daemon, &["cingulate"].into(), capability).await
}

pub async fn discover(
    daemon: &dyn ConsumerDiscovery,
    packages: &[PreparedPackage],
) -> Result<Vec<Consumer>, HandlerError> {
    InstalledCatalog::read(daemon)
        .await?
        .discover(daemon, packages)
        .await
}
fn subset<'a>(consumer: &Consumer, packages: &'a [PreparedPackage]) -> Vec<&'a PreparedPackage> {
    packages
        .iter()
        .filter(|p| consumer.kinds.contains(&p.pin.kind))
        .collect()
}

pub(super) fn dependency_closure<'a>(
    roots: impl IntoIterator<Item = &'a str>,
    requires: &'a BTreeMap<String, Vec<String>>,
) -> BTreeSet<&'a str> {
    let mut reached = BTreeSet::new();
    let mut pending: Vec<_> = roots.into_iter().collect();
    while let Some(name) = pending.pop() {
        if reached.insert(name) {
            pending.extend(requires.get(name).into_iter().flatten().map(String::as_str));
        }
    }
    reached
}

fn wire_packages(packages: &[&PreparedPackage]) -> Vec<Value> {
    packages
        .iter()
        .map(|package| wire_package(package))
        .collect()
}

fn wire_package(package: &PreparedPackage) -> Value {
    if package.pin.source.github().is_some() {
        json!(package.pin)
    } else {
        json!(package)
    }
}
async fn call(
    consumer: &Consumer,
    method: &str,
    args: Value,
    deadline: tokio::time::Instant,
) -> Result<Value, HandlerError> {
    let bytes = call_bytes(consumer, method, args, deadline).await?;
    decode_reply(consumer, &bytes)
}

async fn call_bytes(
    consumer: &Consumer,
    method: &str,
    args: Value,
    deadline: tokio::time::Instant,
) -> Result<Vec<u8>, HandlerError> {
    tokio::time::timeout_at(
        deadline.min(tokio::time::Instant::now() + std::time::Duration::from_secs(20)),
        consumer.route.call(method, args),
    )
    .await
    .map_err(|e| unavailable(&consumer.module, e))?
    .map_err(|e| unavailable(&consumer.module, e))
}

/// A check is read-only. An older consumer can refuse an unknown feature, or
/// optional text can make its response unreadable. Retry without the feature
/// in either case. Both checks share one transport time budget.
async fn check_wire(
    consumer: &Consumer,
    params: Value,
    words: bool,
    raw_limit: usize,
) -> (Result<Vec<u8>, TransportError>, bool) {
    if words {
        let mut offered = params.clone();
        let offered_accepts = offered
            .as_object_mut()
            .expect("check parameters")
            .entry("accepts")
            .or_insert_with(|| json!([]));
        let accepts = offered_accepts.as_array_mut().expect("accepts is an array");
        accepts.push(json!(crate::consent_words::ACCEPTS));
        accepts.sort_unstable_by(|a, b| a.as_str().cmp(&b.as_str()));
        let reply = consumer.route.call("catalog_consumer.check", offered).await;
        match &reply {
            Err(TransportError::Refusal { .. }) => (),
            Ok(bytes) if bytes.len() > raw_limit => (),
            Ok(bytes)
                if serde_json::from_slice::<Value>(bytes)
                    .ok()
                    .and_then(|mut envelope| envelope.as_object_mut()?.remove("result"))
                    .is_none_or(|value| value["ok"] == false) => {}
            _ => return (reply, true),
        }
    }
    (
        consumer.route.call("catalog_consumer.check", params).await,
        false,
    )
}

fn decode_reply(consumer: &Consumer, bytes: &[u8]) -> Result<Value, HandlerError> {
    let mut value: Value =
        serde_json::from_slice(bytes).map_err(|e| unavailable(&consumer.module, e))?;
    value
        .as_object_mut()
        .and_then(|object| object.remove("result"))
        .ok_or_else(|| unavailable(&consumer.module, "invalid reply"))
}
fn with_agent(mut params: Value, agent_id: Option<&str>) -> Value {
    if let Some(agent_id) = agent_id {
        params["agent_id"] = json!(agent_id);
    }
    params
}

/// Checks packages the way agent-scoped generations did, without skip codes.
#[cfg(test)]
pub async fn check(
    consumers: &[Consumer],
    plan_id: &str,
    agent_id: Option<&str>,
    packages: &[PreparedPackage],
) -> Result<Vec<ConsumerCheck>, HandlerError> {
    Ok(check_details(
        consumers, plan_id, agent_id, packages, None, None, None, false,
    )
    .await?
    .checks)
}

/// Checks the packages of this computer's install generation. Consumers may
/// leave out newly added packages that need a module turned off on this
/// computer; those come back with the module that is off. `active` names the
/// packages with any version in this computer's active generation: leaving
/// one of those out would make its consumer remove what is already installed,
/// so a consumer may not skip them.
pub(super) async fn check_install_target(
    consumers: &[Consumer],
    plan_id: &str,
    packages: &[PreparedPackage],
    active: &BTreeSet<String>,
) -> Result<(Vec<ConsumerCheck>, ModuleOff), HandlerError> {
    // The computer-wide target belongs to no Alfonso, so consumers receive no
    // agent_id.
    let result = check_details(
        consumers,
        plan_id,
        None,
        packages,
        None,
        None,
        Some(active),
        false,
    )
    .await?;
    Ok((result.checks, result.module_off))
}

pub(super) struct CheckedFlowSection {
    pub label: String,
    pub flows: Vec<CheckedFlow>,
}

#[derive(Default)]
pub(super) struct ReviewChecks {
    pub checks: Vec<ConsumerCheck>,
    pub card_words: crate::consent_words::Consumers,
    pub flows: BTreeMap<String, CheckedFlowSection>,
    pub module_off: ModuleOff,
}

pub(super) struct ReviewContext<'a> {
    pub installed: &'a [&'a PreparedPackage],
    pub replacements: &'a Replacements,
    pub requires: &'a BTreeMap<String, Vec<String>>,
    pub persona_flows: Option<&'a [PreparedPackage]>,
    /// Ask consumers for a `grant` on their pick sections. Only for picks
    /// that go onto an Approvals card, when Approvals takes them.
    pub picks_grant: bool,
    pub card_words: bool,
}

pub(super) async fn check_review(
    consumers: &[Consumer],
    plan_id: &str,
    added: &[PreparedPackage],
    context: &ReviewContext<'_>,
    connect_ref: Option<&str>,
) -> Result<ReviewChecks, HandlerError> {
    check_details(
        consumers,
        plan_id,
        None,
        added,
        connect_ref,
        Some(context),
        None,
        context.picks_grant,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn request_check<'a>(
    consumer: &Consumer,
    plan_id: &str,
    agent_id: Option<&str>,
    packages: &'a [PreparedPackage],
    connect_ref: Option<&str>,
    context: Option<&'a ReviewContext<'a>>,
    skip_codes: &[&str],
    picks_grant: bool,
) -> (
    Vec<&'a PreparedPackage>,
    usize,
    Result<(Value, bool), HandlerError>,
) {
    let mut checked = subset(consumer, packages);
    let added_count = checked.len();
    if let Some(context) = context {
        if !context.installed.is_empty() && added_count != 0 {
            let required = dependency_closure(
                checked.iter().map(|pkg| pkg.pin.name.as_str()),
                context.requires,
            );
            checked.extend(context.installed.iter().copied().filter(|pkg| {
                pkg.pin.kind != Kind::Flow
                    && consumer.declared_kinds.contains(&pkg.pin.kind)
                    && required.contains(pkg.pin.name.as_str())
            }));
        }
        if consumer.kinds.contains(&Kind::Flow) {
            checked.extend(context.persona_flows.into_iter().flatten());
        }
    }
    let mut wire = wire_packages(&checked);
    if let Some(context) = context {
        for (row, package) in wire.iter_mut().zip(&checked[..added_count]) {
            if let Some(held) = consumer.replacement(package, context.replacements) {
                row["replaces"] = wire_package(held);
            }
        }
    }
    for package in &mut wire[added_count..] {
        package["status"] = json!("present");
    }
    let mut params = with_agent(json!({"plan_id":plan_id,"packages":wire}), agent_id);
    if let Some(connect_ref) = connect_ref {
        params["connect_ref"] = json!(connect_ref);
    }
    if !skip_codes.is_empty() {
        params["skip_codes"] = json!(skip_codes);
    }
    if picks_grant {
        params["accepts"] = json!([PICKS_GRANT]);
    }
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        check_wire(
            consumer,
            params,
            context.is_some_and(|c| c.card_words),
            usize::MAX,
        ),
    )
    .await
    .map_err(|e| unavailable(&consumer.module, e))
    .and_then(|(raw, words)| {
        let raw = raw.map_err(|e| unavailable(&consumer.module, e))?;
        Ok((decode_reply(consumer, &raw)?, words))
    });
    (checked, added_count, reply)
}

#[allow(clippy::too_many_arguments)]
async fn check_details(
    consumers: &[Consumer],
    plan_id: &str,
    agent_id: Option<&str>,
    packages: &[PreparedPackage],
    connect_ref: Option<&str>,
    context: Option<&ReviewContext<'_>>,
    // Some when the request lists `module_off` in `skip_codes`: the packages
    // with a version in this computer's active generation, which a consumer
    // may not skip.
    skips: Option<&BTreeSet<String>>,
    picks_grant: bool,
) -> Result<ReviewChecks, HandlerError> {
    let skip_codes: &[&str] = if skips.is_some() { &[MODULE_OFF] } else { &[] };
    let active = skips.cloned().unwrap_or_default();
    let persona_review = context.is_some_and(|context| context.persona_flows.is_some());
    let mut ordered: Vec<_> = consumers.iter().collect();
    ordered.sort_by_key(|consumer| consumer.module.as_str());
    let mut calls = FuturesOrdered::new();
    let mut remaining = ordered.iter().copied();
    let request = |consumer| {
        request_check(
            consumer,
            plan_id,
            agent_id,
            packages,
            connect_ref,
            context,
            skip_codes,
            picks_grant,
        )
    };
    for consumer in remaining.by_ref().take(MAX_CHECKS_IN_FLIGHT) {
        calls.push_back(request(consumer));
    }

    // Validate in module order even if a later consumer replies first, so
    // both the proof order and the first reported refusal stay deterministic.
    let mut result = ReviewChecks::default();
    let mut has_picks = false;
    for consumer in ordered.iter().copied() {
        let (checked, added_count, reply) = calls.next().await.expect("queued check for module");
        if let Some(next) = remaining.next() {
            calls.push_back(request(next));
        }
        let (mut reply, accepted_words) = reply?;
        let words =
            crate::consent_words::take_consumer_words(&mut reply, &consumer.module, accepted_words);
        if reply["ok"] != true {
            return Err(check_refused(consumer, reply["refusals"].clone()));
        }
        check_skipped(
            &reply,
            &consumer.module,
            &checked[..added_count],
            (skip_codes, &active),
            &mut result.module_off,
        )?;
        let invalid_section = || HandlerError {
            code: "consumer_contract_violation".into(),
            message: format!("{} returned no human card text", consumer.module),
            detail: Some(json!({"module_id":consumer.module,"field":"card_section"})),
        };
        if persona_review && added_count == 0 {
            // Informational checks do not contribute install consent text,
            // picks, connection needs or approval proof facts.
            if reply
                .get("card_section")
                .is_some_and(|text| !text.is_string())
            {
                return Err(invalid_section());
            }
            collect_flow_section(
                &mut result,
                consumer,
                check_flows(&reply, consumer, &checked, true)?,
            );
            continue;
        }
        let section = reply["card_section"]
            .as_str()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(invalid_section)?
            .to_owned();
        let card_facts = reply
            .get("card_facts")
            .map(|facts| {
                let contract_error = || HandlerError {
                    code: "consumer_contract_violation".into(),
                    message: format!(
                        "{} returned card_facts that is not a canonicalizable JSON object",
                        consumer.module
                    ),
                    detail: Some(json!({"module_id":consumer.module,"field":"card_facts"})),
                };
                let mut object = facts.as_object().cloned().ok_or_else(contract_error)?;
                strip_asks(&mut object);
                let canonical = entorhinal_catalog::jcs::to_string(&Value::Object(object.clone()))
                    .map_err(|_| contract_error())?;
                if canonical.len() > CARD_FACTS_MAX_BYTES {
                    return Err(HandlerError {
                        code: "card_facts_too_large".into(),
                        message: format!(
                            "{} returned more than {CARD_FACTS_MAX_BYTES} bytes of card_facts",
                            consumer.module
                        ),
                        detail: Some(json!({"module_id":consumer.module,"field":"card_facts"})),
                    });
                }
                Ok(object)
            })
            .transpose()
            .map_err(|mut error| {
                if skips.is_some() {
                    let detail = error.detail.get_or_insert_with(|| json!({}));
                    if let Some(fields) = detail.as_object_mut() {
                        fields.insert("module_id".into(), json!(&consumer.module));
                    }
                }
                error
            })?;
        let picks = reply
            .get("card_picks")
            .map(|picks| {
                if picks_grant {
                    CardPicks::from_check_with_grants(picks, &consumer.module)
                } else {
                    CardPicks::from_check(picks)
                }
            })
            .transpose()?;
        if picks.is_some() && std::mem::replace(&mut has_picks, true) {
            return Err(HandlerError {
                code: "consumer_contract_violation".into(),
                message: "more than one consumer supplied install-card picks".into(),
                detail: Some(json!({"module_id":consumer.module,"field":"card_picks"})),
            });
        }
        // Store the display name only when it changes the card label, so stored
        // plans and review digests for unchanged installs keep their bytes when
        // a module advertises no display name.
        let display_name =
            (consumer.display_name != consumer.module).then(|| consumer.display_name.clone());
        let singular = connect_ref.is_some()
            && matches!(&checked[..added_count], [package] if package.pin.kind == Kind::Flow);
        let flows = check_flows(&reply, consumer, &checked, singular || persona_review)?;
        let review_flow = if persona_review {
            collect_flow_section(&mut result, consumer, flows);
            None
        } else {
            flows.into_iter().next()
        };
        result.checks.push(ConsumerCheck {
            module_id: consumer.module.clone(),
            kinds: consumer
                .kinds
                .iter()
                .copied()
                .filter(|kind| {
                    checked.len() == added_count
                        || checked[..added_count]
                            .iter()
                            .any(|pkg| pkg.pin.kind == *kind)
                })
                .collect(),
            card_section: section,
            card_facts,
            picks,
            needs: check_needs(&reply, &consumer.module)?,
            review_flow,
            display_name,
        });
        if let Some(words) = words {
            result.card_words.insert(consumer.module.clone(), words);
        }
    }
    Ok(result)
}

fn collect_flow_section(result: &mut ReviewChecks, consumer: &Consumer, flows: Vec<CheckedFlow>) {
    if !flows.is_empty() {
        result.flows.insert(
            consumer.module.clone(),
            CheckedFlowSection {
                label: entorhinal_core::catalog_agent::section_label(
                    &[Kind::Flow],
                    &consumer.display_name,
                ),
                flows,
            },
        );
    }
}

fn check_flows(
    reply: &Value,
    consumer: &Consumer,
    checked: &[&PreparedPackage],
    capture: bool,
) -> Result<Vec<CheckedFlow>, HandlerError> {
    let Some(flows) = reply.get("flows") else {
        return Ok(vec![]);
    };
    let module = &consumer.module;
    let malformed = || HandlerError {
        code: "consumer_contract_violation".into(),
        message: format!("{module} returned invalid structured flows"),
        detail: Some(json!({"module_id":module,"field":"flows"})),
    };
    if !consumer.declared_kinds.contains(&Kind::Flow) {
        return Err(malformed());
    }
    let mut identities = BTreeSet::new();
    let mut entries = Vec::new();
    for entry in flows.as_array().ok_or_else(malformed)? {
        let name = entry["name"].as_str().ok_or_else(malformed)?;
        let version = entry["version"].as_str().ok_or_else(malformed)?;
        let flow = &entry["flow"];
        if !has_field_count(entry, 3)
            || !valid_flow(flow)
            || !checked
                .iter()
                .any(|package| package.pin.name == name && package.pin.version == version)
            || !identities.insert((name, version))
            || entorhinal_catalog::jcs::to_string(entry)
                .map_err(|_| malformed())?
                .len()
                > FLOW_ENTRY_MAX_BYTES
        {
            return Err(malformed());
        }
        if capture {
            entries.push(CheckedFlow {
                name: name.into(),
                version: version.into(),
                flow: flow.clone(),
            });
        }
    }
    Ok(entries)
}

fn has_field_count(value: &Value, count: usize) -> bool {
    value
        .as_object()
        .is_some_and(|object| object.len() == count)
}

/// Access lists are never empty: a consumer with nothing to report sends
/// `["Nothing"]`, so the desktop never receives an incomplete view.
fn non_empty_access(list: &Value) -> bool {
    list.as_array().is_some_and(|values| {
        !values.is_empty()
            && values
                .iter()
                .all(|value| value.as_str().is_some_and(|text| !text.trim().is_empty()))
    })
}

fn valid_flow(flow: &Value) -> bool {
    let text = ["title", "purpose", "explanation", "runs"];
    let access = ["can_read", "can_change"];
    let text_row = |value: &Value, first: &str, second: &str| {
        has_field_count(value, 2) && value[first].is_string() && value[second].is_string()
    };
    has_field_count(flow, text.len() + access.len() + 3)
        && text.iter().all(|field| flow[*field].is_string())
        && access.iter().all(|field| non_empty_access(&flow[*field]))
        && flow["warnings"]
            .as_array()
            .is_some_and(|values| values.iter().all(Value::is_string))
        && flow["extra"]
            .as_array()
            .is_some_and(|values| values.iter().all(|row| text_row(row, "label", "value")))
        && text_row(&flow["source"], "language", "text")
}

/// The only `skipped` code this build understands. The computer-wide install
/// target lists it in the check request's `skip_codes`, and a consumer may
/// answer with a `skipped` entry only for a code the request listed.
pub(super) const MODULE_OFF: &str = "module_off";

/// Packages a consumer's check left out of this computer's install generation
/// because they need a module that is turned off here: package name to the
/// id of that module.
pub(super) type ModuleOff = BTreeMap<String, String>;

fn check_skipped(
    reply: &Value,
    module: &str,
    added: &[&PreparedPackage],
    (skip_codes, active): (&[&str], &BTreeSet<String>),
    skipped: &mut ModuleOff,
) -> Result<(), HandlerError> {
    let Some(entries) = reply.get("skipped") else {
        return Ok(());
    };
    let malformed = || HandlerError {
        code: "consumer_contract_violation".into(),
        message: format!("{module} returned invalid skipped packages"),
        detail: Some(json!({"module_id":module,"field":"skipped"})),
    };
    let mut seen = BTreeSet::new();
    for entry in entries.as_array().ok_or_else(malformed)? {
        let field = |name: &str| entry.get(name).and_then(Value::as_str);
        let (Some(package), Some(version), Some(code), Some(off)) = (
            field("package"),
            field("version"),
            field("code"),
            field("module"),
        ) else {
            return Err(malformed());
        };
        if !has_field_count(entry, 4)
            || code != MODULE_OFF
            || !skip_codes.contains(&code)
            || off.trim().is_empty()
            || off.len() > 128
            || off.chars().any(char::is_control)
            // Only a newly added package can be skipped. Leaving out one that
            // has any version installed here would make its consumer remove
            // it, with its state and approvals.
            || !added
                .iter()
                .any(|p| p.pin.name == package && p.pin.version == version)
            || active.contains(package)
            || !seen.insert(package)
        {
            return Err(malformed());
        }
        skipped
            .entry(package.to_owned())
            .or_insert_with(|| off.to_owned());
    }
    Ok(())
}

fn check_needs(reply: &Value, module: &str) -> Result<Vec<ConnectionNeed>, HandlerError> {
    let Some(needs) = reply.get("needs") else {
        return Ok(vec![]);
    };
    let malformed = || HandlerError {
        code: "consumer_contract_violation".into(),
        message: format!("{module} returned invalid connection needs"),
        detail: Some(json!({"module_id":module,"field":"needs"})),
    };
    needs
        .as_array()
        .ok_or_else(malformed)?
        .iter()
        .map(|need| {
            let provider = need
                .get("provider")
                .and_then(Value::as_str)
                .filter(|provider| !provider.is_empty() && provider.len() <= 128)
                .ok_or_else(malformed)?;
            let resource = need
                .get("resource")
                .map(|value| {
                    value
                        .as_str()
                        .filter(|resource| valid_resource(resource))
                        .map(str::to_owned)
                        .ok_or_else(malformed)
                })
                .transpose()?;
            Ok(ConnectionNeed {
                provider: provider.to_owned(),
                resource,
            })
        })
        .collect()
}

fn valid_resource(resource: &str) -> bool {
    if resource.is_empty() || resource.len() > 2_048 || resource.chars().any(char::is_control) {
        return false;
    }
    let Ok(url) = reqwest::Url::parse(resource) else {
        return false;
    };
    (resource.starts_with("https://") && url.host_str().is_some())
        || (resource.starts_with("http://")
            && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
}

#[cfg(test)]
#[tokio::test]
async fn catalog_state_stopped_consumer_is_unavailable() {
    use crate::fake_daemon::{DaemonSnapshot, FakeDaemon, WireDaemon};

    let scratch = cortexkit_test_support::ScratchDir::new("catalog-consumer-state");
    let connection_file = scratch.path().join("subc.json");
    let connector = Arc::new(SubcConnector::from_args([
        "--subc".into(),
        connection_file.clone().into_os_string(),
    ]));
    let configured = json!({
        "module_id":"consumer","state":"stopped","enabled":true,"live":false,"health":"ok"
    });
    let entry = json!({
        "module_id":"consumer","state":"stopped","ready":false,"roles":[],"control_ops":[],
        "capabilities":{"provides":[ABILITY],"requires":[]}
    });
    let daemon = FakeDaemon::new(DaemonSnapshot::new(1, vec![configured], vec![entry]));
    let _wire = WireDaemon::start(daemon, &connection_file).await;

    let daemon = SubcConsumers(connector);
    let installed = InstalledCatalog::read(&daemon).await.unwrap();
    assert_eq!(installed.kinds(), [Kind::Ability]);
    let error = discover(
        &daemon,
        &[PreparedPackage {
            pin: entorhinal_core::catalog_agent::CatalogPin {
                name: "@example/ability-test".into(),
                version: "1.0.0".into(),
                kind: Kind::Ability,
                role: None,
                source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                    entorhinal_core::catalog_pin_source::CatalogDigests {
                        manifest_sha256: "01".repeat(32),
                        archive_sha256: "02".repeat(32),
                        publisher_fingerprint: "03".repeat(32),
                    },
                ),
                root: true,
                range: Some("=1.0.0".into()),
            },
            trust: "trusted".into(),
            capabilities: vec![],
            has_scripts: false,
            root_certified: false,
        }],
    )
    .await
    .err()
    .expect("a stopped catalog entry must not account for an enabled consumer");
    assert_eq!(error.code, "consumer_unavailable");
    assert_eq!(error.detail.unwrap()["module_id"], "consumer");
}

#[cfg(test)]
#[tokio::test]
async fn catalog_consumer_checks_overlap_in_module_order() {
    struct Rendezvous(Arc<tokio::sync::Barrier>);

    #[async_trait]
    impl LogTransport for Rendezvous {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, TransportError> {
            assert_eq!(method, "catalog_consumer.check");
            self.0.wait().await;
            Ok(br#"{"result":{"ok":true,"card_section":"Review"}}"#.to_vec())
        }
    }

    let route = Arc::new(Rendezvous(Arc::new(tokio::sync::Barrier::new(2))));
    let consumers = ["zeta", "alpha"].map(|name| Consumer {
        module: name.into(),
        display_name: name.into(),
        kinds: vec![Kind::Persona],
        declared_kinds: vec![Kind::Persona],
        check_replaces: false,
        route: route.clone(),
    });
    let checks = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        check(&consumers, "preview", None, &[]),
    )
    .await
    .expect("both checks must enter the barrier")
    .unwrap();
    assert_eq!(
        checks
            .iter()
            .map(|check| check.module_id.as_str())
            .collect::<Vec<_>>(),
        ["alpha", "zeta"]
    );
}

#[cfg(test)]
#[test]
fn catalog_consumer_check_accepts_skipped_only_for_requested_codes() {
    let package = PreparedPackage {
        pin: entorhinal_core::catalog_agent::CatalogPin {
            name: "@example/flow".into(),
            version: "1.0.0".into(),
            kind: Kind::Flow,
            role: None,
            source: entorhinal_core::catalog_pin_source::PinSource::Catalog(
                entorhinal_core::catalog_pin_source::CatalogDigests {
                    manifest_sha256: "01".repeat(32),
                    archive_sha256: "02".repeat(32),
                    publisher_fingerprint: "03".repeat(32),
                },
            ),
            root: true,
            range: Some("=1.0.0".into()),
        },
        trust: "trusted".into(),
        capabilities: vec![],
        has_scripts: false,
        root_certified: false,
    };
    let entry =
        json!({"package":"@example/flow","version":"1.0.0","code":MODULE_OFF,"module":"plexus"});
    let read = |reply: Value, codes: &[&str]| {
        let mut skipped = ModuleOff::new();
        check_skipped(
            &reply,
            "automations",
            &[&package],
            (codes, &BTreeSet::new()),
            &mut skipped,
        )
        .map(|()| skipped)
    };
    let refused = |result: Result<ModuleOff, HandlerError>| {
        let error = result.unwrap_err();
        assert_eq!(error.code, "consumer_contract_violation");
        assert_eq!(
            error.detail,
            Some(json!({"module_id":"automations","field":"skipped"}))
        );
    };
    assert_eq!(
        read(json!({"skipped":[entry]}), &[MODULE_OFF]).unwrap(),
        ModuleOff::from([("@example/flow".into(), "plexus".into())])
    );
    // A request without skip codes accepts no entries; empty and absent lists
    // mean nothing was skipped.
    refused(read(json!({"skipped":[entry]}), &[]));
    for reply in [json!({}), json!({"skipped":[]})] {
        assert!(read(reply.clone(), &[]).unwrap().is_empty());
        assert!(read(reply, &[MODULE_OFF]).unwrap().is_empty());
    }
    // A code must be both known here and listed in the request.
    let mut other = entry.clone();
    other["code"] = json!("catalog_unavailable");
    refused(read(
        json!({"skipped":[other]}),
        &[MODULE_OFF, "catalog_unavailable"],
    ));
    // Only newly added packages can be skipped: not one sent as present, and
    // not one with any version in this computer's active generation.
    let reply = json!({"skipped":[entry]});
    let mut skipped = ModuleOff::new();
    let present = check_skipped(
        &reply,
        "automations",
        &[],
        (&[MODULE_OFF], &BTreeSet::new()),
        &mut skipped,
    );
    refused(present.map(|()| skipped.clone()));
    let active = BTreeSet::from(["@example/flow".to_owned()]);
    let installed = check_skipped(
        &reply,
        "automations",
        &[&package],
        (&[MODULE_OFF], &active),
        &mut skipped,
    );
    refused(installed.map(|()| skipped));
}

#[cfg(test)]
#[test]
fn catalog_consumer_check_validates_connection_needs() {
    assert!(check_needs(&json!({}), "fake").unwrap().is_empty());
    let provider = "é".repeat(64);
    assert_eq!(
        check_needs(&json!({"needs":[{"provider":provider}]}), "fake").unwrap(),
        vec![ConnectionNeed {
            provider,
            resource: None,
        }]
    );
    let prefix = "https://example.com/";
    let longest = format!("{prefix}{}", "x".repeat(2_048 - prefix.len()));
    for resource in [
        "https://Mcp.example.com/team-a",
        "http://localhost:3000/mcp",
        "http://127.0.0.1/mcp",
        "http://[::1]/mcp",
        &longest,
    ] {
        let needs = json!({"needs":[{"provider":"mcp","resource":resource}]});
        assert_eq!(
            check_needs(&needs, "fake").unwrap(),
            vec![ConnectionNeed {
                provider: "mcp".into(),
                resource: Some(resource.into()),
            }]
        );
    }
    for needs in [
        Value::Null,
        json!({"provider":"google"}),
        json!(["google"]),
        json!([{}]),
        json!([{"provider":true}]),
        json!([{"provider":""}]),
        json!([{"provider":"é".repeat(65)}]),
    ] {
        match check_needs(&json!({"needs":needs}), "fake") {
            Ok(_) => panic!("accepted malformed needs: {needs}"),
            Err(error) => {
                assert_eq!(error.code, "consumer_contract_violation");
                assert_eq!(
                    error.detail,
                    Some(json!({"module_id":"fake","field":"needs"}))
                );
            }
        }
    }
}
#[cfg(test)]
pub(super) async fn prefetch(
    daemon: &dyn ConsumerDiscovery,
    generation: &str,
    agent_id: Option<&str>,
    packages: &[PreparedPackage],
    checks: &[ConsumerCheck],
    deadline: tokio::time::Instant,
) -> Result<(), HandlerError> {
    prefetch_consumers(
        daemon, generation, agent_id, None, packages, checks, deadline,
    )
    .await
    .map(|_| ())
}

pub(super) struct PrefetchCard {
    pub id: String,
    pub modules: std::collections::BTreeSet<String>,
}

fn check_github_hashes(
    reply: &Value,
    requested: &[&PreparedPackage],
    module: &str,
) -> Result<(), HandlerError> {
    let expected: BTreeMap<_, _> = requested
        .iter()
        .filter_map(|p| {
            Some((
                p.pin.name.as_str(),
                (&p.pin.version, &p.pin.source.github()?.content_sha256),
            ))
        })
        .collect();
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Report {
        name: String,
        content_sha256: String,
    }
    let malformed = || unavailable(module, "invalid github_skills prefetch reply");
    let reports: Vec<Report> = reply
        .get("github_skills")
        .map(|reports| serde_json::from_value(reports.clone()).map_err(|_| malformed()))
        .transpose()?
        .unwrap_or_default();
    let mut actual = BTreeMap::new();
    for report in reports {
        if !expected.contains_key(report.name.as_str())
            || !entorhinal_catalog::is_hex(&report.content_sha256, 64)
            || actual.insert(report.name, report.content_sha256).is_some()
        {
            return Err(malformed());
        }
    }
    if reply["ready"] != true {
        return Ok(());
    }
    for (name, (version, hash)) in &expected {
        if let Some(reported) = actual.get(*name).filter(|reported| *reported != *hash) {
            return Err(HandlerError {
                code: "source_hash_mismatch".into(),
                message: format!("GitHub skill {name} has a different content hash"),
                detail: Some(
                    json!({"module_id":module,"name":name,"version":version,"expected":hash,"actual":reported}),
                ),
            });
        }
    }
    if expected.len() != actual.len() {
        let mut missing = expected
            .iter()
            .filter(|(name, _)| !actual.contains_key(**name));
        let mut detail = json!({"module_id":module});
        if let (Some((name, (version, _))), None) = (missing.next(), missing.next()) {
            detail["name"] = json!(name);
            detail["version"] = json!(version);
        }
        return Err(HandlerError {
            code: "source_hash_pending".into(),
            message: "waiting for the skill consumer to report GitHub content hashes".into(),
            detail: Some(detail),
        });
    }
    Ok(())
}

pub(super) async fn prefetch_consumers(
    daemon: &dyn ConsumerDiscovery,
    generation: &str,
    agent_id: Option<&str>,
    card: Option<&PrefetchCard>,
    packages: &[PreparedPackage],
    checks: &[ConsumerCheck],
    deadline: tokio::time::Instant,
) -> Result<std::collections::BTreeSet<String>, HandlerError> {
    if packages.is_empty() {
        return Ok(Default::default());
    }
    // The daemon can change capabilities between checking and prefetching.
    // Attribute failures to the packages in this request, not the earlier one.
    let consumers = tokio::time::timeout_at(deadline, async {
        let catalog = InstalledCatalog::read(daemon).await?;
        catalog
            .discover(daemon, packages)
            .await
            .map_err(|error| catalog.attribute_install_failure(error, packages))
    })
    .await
    .map_err(|e| unavailable("daemon", e))??;
    for checked in checks {
        if !consumers.iter().any(|c| {
            c.module == checked.module_id && checked.kinds.iter().all(|k| c.kinds.contains(k))
        }) {
            return Err(attribute_package(
                unavailable(
                    &checked.module_id,
                    "checked consumer disappeared or changed kinds",
                ),
                packages
                    .iter()
                    .filter(|p| checked.kinds.contains(&p.pin.kind)),
            ));
        }
    }
    for consumer in &consumers {
        let requested = subset(consumer, packages);
        let mut params = with_agent(
            json!({"generation_id":generation,"packages":wire_packages(&requested)}),
            agent_id,
        );
        if let Some(card) = card.filter(|card| card.modules.contains(&consumer.module)) {
            params["card_id"] = json!(card.id);
        }
        let attribute = |error| attribute_package(error, requested.iter().copied());
        let reply = call(consumer, "catalog_consumer.prefetch", params, deadline)
            .await
            .map_err(attribute)?;
        check_github_hashes(&reply, &requested, &consumer.module).map_err(attribute)?;
        if reply["ready"] != true {
            if let Some(refusals) = reply.get("refusals").and_then(|r| r.as_array()) {
                return Err(attribute(refused(
                    &consumer.module,
                    Value::Array(refusals.clone()),
                )));
            }
            return Err(attribute(unavailable(
                &consumer.module,
                "prefetch not ready",
            )));
        }
    }
    Ok(consumers
        .into_iter()
        .map(|consumer| consumer.module)
        .collect())
}
