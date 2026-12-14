//! Install review v2: a read-only review an app prepares, reads and applies
//! by id (`catalog.review_prepare`, `catalog.review_get`,
//! `catalog.review_source`, `catalog.review_compare`, `catalog.review_apply`
//! and `catalog.review_status`). Preparing resolves, verifies and checks the
//! change exactly like `catalog.install_target_set`, but never prompts and
//! never writes the selection; the review is stored in a machine-local table.
use super::{Candidates, Change, InstallAdd, InstallUpdate, ProposeFacts, ReviewUse, Work};
use crate::catalog_consumer::{
    self,
    review_v2::{self as consumer_v2, Content, ReviewPackage},
};
use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::{jcs, names, sha256_hex, Kind};
use entorhinal_core::catalog_agent::{mint_connect_ref, CatalogPin, PreparedPackage};
use entorhinal_core::catalog_review_v2::{review_unknown, StoredReview};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use subc_protocol::scope::FederatedPeerClass;
use tokio::time::{timeout_at, Instant};

mod apply;
pub(crate) use apply::{check_selections, review_changed};

pub(crate) const PREPARE: &str = "catalog.review_prepare";
pub(crate) const GET: &str = "catalog.review_get";
pub(crate) const SOURCE: &str = "catalog.review_source";
pub(crate) const COMPARE: &str = "catalog.review_compare";
pub(crate) const APPLY: &str = "catalog.review_apply";
pub(crate) const STATUS: &str = "catalog.review_status";
pub(crate) const METHODS: [&str; 6] = [PREPARE, GET, SOURCE, COMPARE, APPLY, STATUS];
/// A whole review reply (prepare, get, and a `review_changed` detail).
const MAX_REVIEW: usize = 2 * 1_048_576;
const MAX_CHUNK: usize = 1_048_576;
const MAX_USERS: usize = 256;
/// Time for the checks and the write after the person confirms.
const BUDGET_AFTER_CONFIRMATION: std::time::Duration = std::time::Duration::from_secs(60);

/// Cutover switch for the parts of review v2 that retire the old install
/// review paths: `agent.create`'s old `approval: {ask_id}` form for a reviewed
/// persona refuses `review_required`, and the `catalog_install` tool's consent
/// card carries a v2 `review_id`. It stays off until both apps and prefrontal
/// use v2; the new operations above are served either way.
pub(crate) const LEGACY_REVIEW_RETIRED: bool = false;

pub(crate) fn handles(method: &str) -> bool {
    METHODS.contains(&method)
}

/// Apps only: the local operator route (including the trusted desktop), a
/// paired desktop (`app`) or a paired phone (`phone`), never an agent or flow
/// claim. Returns the paired peer's class, if any.
pub(crate) fn admit(
    admission: &crate::RouteAdmission,
) -> Result<Option<FederatedPeerClass>, HandlerError> {
    let forbidden = || {
        HandlerError::new(
            "caller_forbidden",
            "install reviews are for the operator's apps: this computer, a paired desktop or a paired phone",
        )
    };
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "install reviews are not accepted on a flow-scoped route",
        ));
    }
    if matches!(admission.principal, Some(subc_protocol::Principal::Direct))
        && admission.is_unscoped_local()
    {
        return Ok(None);
    }
    match admission.paired_peer() {
        Some(peer)
            if matches!(
                peer.peer_class,
                FederatedPeerClass::App | FederatedPeerClass::Phone
            ) && admission.claim_scope().is_none() =>
        {
            Ok(Some(peer.peer_class))
        }
        _ => Err(forbidden()),
    }
}

/// The change a review covers, as the app sends it.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ReviewChange {
    Add(InstallAdd),
    Update(InstallUpdate),
    Remove(RemoveName),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RemoveName {
    name: String,
}

impl ReviewChange {
    /// The equivalent `catalog.install_target_set` edit under `request_key`.
    pub(crate) fn change(&self, request_key: &str) -> Result<Change, HandlerError> {
        Change::decode(match self {
            Self::Add(add) => json!({"request_key":request_key,"add":[add]}),
            Self::Update(update) => json!({"request_key":request_key,"update":update}),
            Self::Remove(remove) => json!({"request_key":request_key,"remove":[remove.name]}),
        })
    }

    fn subject(&self) -> &str {
        match self {
            Self::Add(add) => &add.name,
            Self::Update(update) => &update.name,
            Self::Remove(remove) => &remove.name,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Prepare {
    change: ReviewChange,
    review: String,
    #[serde(default)]
    replaces: Option<String>,
}

/// What a stored review is bound to besides its visible content.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct Binding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
    /// A hire's new Alfonso and its project.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hire: Option<Value>,
}

/// A freshly built review and the proposal it was built from.
pub(crate) struct Built {
    pub body: Value,
    pub internal: Value,
    pub digest: String,
    pub proposal: super::Proposal,
}

fn review_id() -> Result<String, HandlerError> {
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| HandlerError::new("entropy_unavailable", "cannot allocate review id"))?;
    Ok(format!("review-{:032x}", u128::from_be_bytes(bytes)))
}

fn too_large(packages: &Value) -> HandlerError {
    HandlerError {
        code: "review_too_large".into(),
        message: format!("the install review exceeds {MAX_REVIEW} bytes"),
        detail: Some(json!({"packages":packages})),
    }
}

/// `{package, version}` for each row of a review's `packages`.
fn package_refs(body: &Value) -> Value {
    Value::Array(
        body["packages"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| json!({"package":row["name"],"version":row["version"]}))
            .collect(),
    )
}

pub(crate) fn change_digest(change: &ReviewChange, binding: &Binding) -> String {
    sha256_hex(
        jcs::to_string(&json!({"change":change,"binding":binding}))
            .expect("review changes are canonicalizable"),
    )
}

impl Built {
    pub(crate) fn store(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        hire_key: Option<(&str, &str)>,
        now: i64,
    ) -> Result<StoredReview, HandlerError> {
        let review = StoredReview {
            id: review_id()?,
            digest: self.digest.clone(),
            change_digest: change_digest(change, binding),
            requested_by: binding.requested_by.clone(),
            hire_key: hire_key.map(|(key, _)| key.to_owned()),
            args_digest: hire_key.map(|(_, digest)| digest.to_owned()),
            body: self.body.clone(),
            internal: self.internal.clone(),
            created_at_ms: now,
            expires_at_ms: now.saturating_add(crate::consent::CARD_LIFETIME_MS),
            replaced_by: None,
        };
        let size = jcs::to_string(&review.reply())
            .map_err(|_| HandlerError::new("invalid_reply", "review is not canonical JSON"))?
            .len();
        if size > MAX_REVIEW {
            return Err(too_large(&package_refs(&self.body)));
        }
        Ok(review)
    }
}

/// The selection-independent identity of one script a consumer named.
fn source_ref(package: &str, version: &str, member: &str) -> String {
    format!(
        "src-{}",
        &sha256_hex(format!("{package}\n{version}\n{member}"))[..32]
    )
}

fn publisher(pin: &CatalogPin, certified: Option<bool>) -> Option<Value> {
    let digests = pin.source.catalog()?;
    let scope = names::map_name(&pin.name).ok()?.scope;
    let mut publisher =
        json!({"scope":format!("@{scope}"),"fingerprint":digests.publisher_fingerprint});
    if certified == Some(true) {
        publisher["first_party"] = json!(true);
    }
    Some(publisher)
}

struct Rows<'a> {
    facts: &'a ProposeFacts,
}

impl Rows<'_> {
    fn manifest(&self, pin: &CatalogPin) -> Option<&entorhinal_catalog::record::Manifest> {
        self.facts
            .candidates
            .get(&(pin.name.clone(), pin.version.clone()))
            .map(|(verified, _)| &verified.manifest)
    }

    fn parents(&self, name: &str) -> Vec<&str> {
        let mut parents: Vec<_> = self
            .facts
            .requires
            .iter()
            .filter(|(_, children)| children.iter().any(|child| child == name))
            .map(|(parent, _)| parent.as_str())
            .collect();
        parents.sort_unstable();
        parents
    }

    fn row(
        &self,
        pin: &CatalogPin,
        status: &str,
        from: Option<&CatalogPin>,
        summary: &str,
    ) -> Value {
        let certified = self
            .facts
            .candidates
            .get(&(pin.name.clone(), pin.version.clone()))
            .map(|(_, certified)| *certified);
        let parents = if status == "removed" {
            vec![]
        } else {
            self.parents(&pin.name)
        };
        let mut row = json!({"name":pin.name,"version":pin.version,"kind":pin.kind,
            "status":status,"parents":parents,"summary":summary});
        if let Some(from) = from {
            row["from_version"] = json!(from.version);
        }
        match (publisher(pin, certified), pin.source.github()) {
            (Some(publisher), _) => row["publisher"] = publisher,
            (None, Some(skill)) => {
                row["source"] = json!("github");
                row["content_sha256"] = json!(skill.content_sha256);
            }
            (None, None) => {}
        }
        row
    }
}

fn archive_ref(pin: &CatalogPin) -> Value {
    match (pin.source.catalog(), pin.source.github()) {
        (Some(d), _) => json!({"version":pin.version,"archive_sha256":d.archive_sha256}),
        (None, Some(skill)) => json!({"version":pin.version,"content_sha256":skill.content_sha256}),
        (None, None) => json!({"version":pin.version}),
    }
}

impl Work {
    /// Builds a review of `change` from a fresh resolution and fresh consumer
    /// checks. Nothing is written.
    pub(crate) async fn build_review(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        connect_ref: &str,
        now: i64,
        deadline: Instant,
    ) -> Result<Built, HandlerError> {
        let edit = change.change("review-v2")?;
        let removing = matches!(change, ReviewChange::Remove(_));
        let review_use = if binding.hire.is_some() {
            ReviewUse::Hire
        } else {
            ReviewUse::App
        };
        let (proposal, facts) = self
            .propose_detailed(
                edit,
                now,
                (!removing).then_some(connect_ref),
                deadline,
                review_use,
            )
            .await?;
        let next = &proposal.selection.closure;
        let old = &facts.old;
        let rows = Rows { facts: &facts };
        // The packages this change brings, changes or keeps: the edited root
        // and its dependencies in the new closure.
        let mut reached = BTreeSet::new();
        let mut queue: VecDeque<&str> = VecDeque::new();
        if !removing {
            queue.push_back(change.subject());
        }
        while let Some(name) = queue.pop_front() {
            if reached.insert(name.to_owned()) {
                queue.extend(
                    facts
                        .requires
                        .get(name)
                        .into_iter()
                        .flatten()
                        .map(String::as_str),
                );
            }
        }
        let mut packages = Vec::new();
        let mut checked = Vec::new();
        let mut update_rows = Vec::new();
        for pin in next.iter().filter(|pin| reached.contains(&pin.name)) {
            let before = old.closure.iter().find(|held| held.name == pin.name);
            let status = match before {
                Some(held) if held.version == pin.version && held.same_content(pin) => "present",
                Some(_) => "updated",
                None => "added",
            };
            let summary = rows
                .manifest(pin)
                .map_or_else(String::new, |manifest| manifest.summary.clone());
            packages.push(rows.row(
                pin,
                status,
                before.filter(|_| status == "updated"),
                &summary,
            ));
            if status == "updated" {
                let held = before.expect("updated package was held");
                update_rows.push(
                    json!({"package":pin.name,"from":archive_ref(held),"to":archive_ref(pin)}),
                );
            }
            let applicable = facts.applicable.contains(&pin.name);
            if applicable && (status != "present" || pin.kind == Kind::Flow && facts.flow_consumer)
            {
                checked.push((pin.name.clone(), status == "present"));
            }
        }
        for name in old.leaving(&proposal.selection) {
            let pin = old
                .closure
                .iter()
                .find(|pin| pin.name == name)
                .expect("leaving package was held");
            let summary = self.held_summary(pin).await;
            packages.push(rows.row(pin, "removed", None, &summary));
        }
        packages.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        let subject = packages
            .iter()
            .find(|row| row["name"] == change.subject())
            .ok_or_else(|| {
                HandlerError::new("not_found", "the review subject is not in the closure")
            })?;
        let subject = json!({"name":subject["name"],"version":subject["version"],
            "kind":subject["kind"],"summary":subject["summary"]});

        let prepared: Vec<PreparedPackage> = checked
            .iter()
            .map(|(name, _)| {
                facts
                    .packages
                    .iter()
                    .find(|pkg| pkg.pin.name == *name)
                    .expect("checked package is prepared")
                    .clone()
            })
            .collect();
        let review_packages: Vec<_> = prepared
            .iter()
            .zip(&checked)
            .map(|(package, (_, present))| ReviewPackage {
                package,
                present: *present,
            })
            .collect();
        let sections = if review_packages.is_empty() {
            vec![]
        } else {
            let consumers = catalog_consumer::discover(self.daemon.as_ref(), &prepared).await?;
            let plan = format!(
                "install-review-v2:{}",
                proposal
                    .selection
                    .digest()
                    .map_err(entorhinal_core::RegistryError::from)?
            );
            timeout_at(
                deadline,
                consumer_v2::check(&consumers, &plan, &review_packages, Some(connect_ref)),
            )
            .await
            .map_err(|_| crate::catalog_sql::expired("check install review"))??
        };
        let (sections, sources, picks, needs) = assemble(sections, &facts.candidates, connect_ref)?;

        let mut body = json!({
            "complete":true,
            "change":change,
            "subject":subject,
            "packages":packages,
            "sections":sections,
            "sources":sources.iter().map(|s| json!({"source_ref":s["source_ref"],"package":s["package"],
                "version":s["version"],"language":s["language"],"bytes":s["bytes"],"sha256":s["sha256"]})).collect::<Vec<_>>(),
        });
        if let Some(agent) = &binding.requested_by {
            body["requested_by"] = json!({"agent_id":agent});
        }
        if let Some(picks) = &picks {
            body["picks"] = picks.clone();
        }
        if !needs.is_empty() {
            body["needs"] = json!(needs);
        }
        if let Some(update) = &proposal.update_review {
            let users = update["used_by"].as_array().cloned().unwrap_or_default();
            let total = update["used_by_total"]
                .as_u64()
                .unwrap_or(users.len() as u64);
            body["update"] = json!({
                "package":change.subject(),
                "rows":update_rows,
                "used_by":users.iter().take(MAX_USERS).collect::<Vec<_>>(),
                "used_by_total":total,
                "truncated":total > MAX_USERS as u64,
            });
        }
        // The connection reference and provider-only needs are left out of
        // the digest: a provider can connect while the person decides, which
        // removes its need without changing what is approved.
        let mut bound = body.clone();
        if let Some(rows) = bound.get_mut("needs").and_then(Value::as_array_mut) {
            rows.retain(|row| row.get("resource").is_some());
            for row in rows.iter_mut() {
                row.as_object_mut().expect("need row").remove("connect_ref");
            }
        }
        let digest = sha256_hex(
            jcs::to_string(&json!({"review":bound,"binding":binding}))
                .map_err(|_| HandlerError::new("invalid_reply", "review is not canonical JSON"))?,
        );
        let mut internal = json!({"connect_ref":connect_ref,"sources":sources});
        if let Some(hire) = &binding.hire {
            internal["hire"] = hire.clone();
        }
        if let Some(picks) = picks {
            internal["card_picks"] = picks;
        }
        Ok(Built {
            body,
            internal,
            digest,
            proposal,
        })
    }

    /// The signed summary of a package leaving the selection, read from its
    /// verified manifest blob; empty if this computer no longer holds it.
    async fn held_summary(&self, pin: &CatalogPin) -> String {
        let Some(digest) = pin.source.catalog().map(|d| d.manifest_sha256.clone()) else {
            return String::new();
        };
        self.db(move |store| {
            Ok(
                entorhinal_core::catalog_blob::read_verified(store.store_folder(), &digest)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .and_then(|manifest| manifest["summary"].as_str().map(str::to_owned))
                    .unwrap_or_default(),
            )
        })
        .await
        .unwrap_or_default()
    }
}

type Assembled = (Vec<Value>, Vec<Value>, Option<Value>, Vec<Value>);

/// Turns validated consumer sections into review sections, script sources,
/// picks and connection needs. Every script a flow consumer names must be a
/// file the package's signed manifest lists with the same digest and size.
fn assemble(
    sections: Vec<consumer_v2::Section>,
    candidates: &Candidates,
    connect_ref: &str,
) -> Result<Assembled, HandlerError> {
    let mut rows = Vec::new();
    let mut sources = BTreeMap::new();
    let mut picks = None;
    let mut needs = Vec::new();
    for section in sections {
        let module = section.module_id.clone();
        let mut row = json!({"module_id":module,"label":section.label});
        match section.content {
            Content::Flows(entries) => {
                let mut facts = Vec::new();
                for entry in entries {
                    let name = entry["name"].as_str().expect("validated flow name");
                    let version = entry["version"].as_str().expect("validated flow version");
                    let (verified, _) = candidates
                        .get(&(name.to_owned(), version.to_owned()))
                        .expect("checked flows were verified");
                    let mut flow = entry["flow"].clone();
                    let source = flow["source"].clone();
                    if !consumer_v2::source_listed(&verified.manifest, &source) {
                        return Err(HandlerError {
                            code: "consumer_contract_violation".into(),
                            message: format!(
                                "{module} named a script that {name}@{version} does not sign"
                            ),
                            detail: Some(json!({"module_id":module,"field":"flows",
                                "package":name,"version":version})),
                        });
                    }
                    let member = source["member"].as_str().expect("validated member");
                    let reference = source_ref(name, version, member);
                    sources.insert(
                        reference.clone(),
                        json!({"source_ref":reference,"package":name,"version":version,
                            "language":source["language"],"bytes":source["bytes"],
                            "sha256":source["sha256"],"member":member,
                            "archive_sha256":verified.record.archive_sha256}),
                    );
                    flow["source"] = json!({"language":source["language"],"bytes":source["bytes"],
                        "sha256":source["sha256"],"source_ref":reference});
                    facts.push(json!({"package":name,"version":version,
                        "status":entry["status"],"flow":flow}));
                }
                row["facts"] = json!(facts);
            }
            Content::Facts(facts) => row["facts"] = json!(facts),
            Content::Text(text) => {
                row["text"] = json!(text);
                row["packages"] = json!(section
                    .packages
                    .iter()
                    .map(|(name, version)| json!({"package":name,"version":version}))
                    .collect::<Vec<_>>());
            }
        }
        if let Some(section_picks) = section.picks {
            picks = Some(section_picks);
        }
        for (need, package, version) in section.needs {
            let mut need_row = json!({"provider":need.provider,"consumer":module,
                "connect_ref":connect_ref,"package":package,"version":version});
            if let Some(resource) = need.resource {
                need_row["resource"] = json!(resource);
            }
            needs.push(need_row);
        }
        rows.push(row);
    }
    let key = |row: &Value| {
        (
            row["provider"].as_str().map(str::to_owned),
            row["consumer"].as_str().map(str::to_owned),
            row["resource"].as_str().map(str::to_owned),
            row["package"].as_str().map(str::to_owned),
        )
    };
    needs.sort_by_key(key);
    needs.dedup();
    Ok((rows, sources.into_values().collect(), picks, needs))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ById {
    review_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceRead {
    review_id: String,
    source_ref: String,
    #[serde(default)]
    offset: Option<u64>,
    #[serde(default)]
    length: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompareRead {
    review_id: String,
    package: String,
}

impl ProjectsHandler {
    pub(crate) async fn serve_review_v2(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(method)?;
        let peer = admit(&self.admission_for(key))?;
        match method {
            PREPARE => Box::pin(self.review_prepare(params, received)).await,
            GET => {
                let ById { review_id } = serde_json::from_value(params).map_err(invalid_params)?;
                let review = self.stored_review(&review_id, received).await?;
                encode_result(review.reply())
            }
            SOURCE => self.review_source(params, received).await,
            COMPARE => self.review_compare(params, received).await,
            APPLY => Box::pin(self.review_apply(params, key, peer, received)).await,
            STATUS => self.review_status(params, received).await,
            _ => unreachable!("review method was matched by handles"),
        }
    }

    pub(crate) async fn stored_review(
        &self,
        id: &str,
        received: Instant,
    ) -> Result<StoredReview, HandlerError> {
        let id = id.to_owned();
        self.install_work()
            .db_until(
                received + super::BUDGET,
                "read install review",
                move |store| Ok(store.catalog_review_v2(&id)?),
            )
            .await?
            .ok_or_else(|| review_unknown().into())
    }

    async fn review_prepare(
        &self,
        params: Value,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let Prepare {
            change,
            review,
            replaces,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        if review != "v2" {
            return Err(HandlerError::new("invalid_params", "review must be \"v2\""));
        }
        let deadline = received + super::BUDGET;
        let binding = Binding::default();
        let now = (self.clock)();
        let work = self.install_work();
        // A replacement keeps the connection reference the app may already
        // have used for a Connect button.
        let connect_ref = match &replaces {
            Some(old) => {
                let old = self.stored_review(old, received).await?;
                old.check_current(now)?;
                if old.change_digest != change_digest(&change, &binding) {
                    return Err(HandlerError::new(
                        "replace_mismatch",
                        "a replacement must review the same change for the same requester",
                    ));
                }
                old.internal["connect_ref"]
                    .as_str()
                    .map(str::to_owned)
                    .map_or_else(mint_connect_ref, Ok)?
            }
            None => mint_connect_ref()?,
        };
        let built = timeout_at(
            deadline,
            work.build_review(&change, &binding, &connect_ref, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired(PREPARE))??;
        let stored = built.store(&change, &binding, None, now)?;
        let saved = stored.clone();
        work.db_until(deadline, "save install review", move |store| {
            Ok(store.catalog_review_v2_save(&saved, replaces.as_deref(), now)?)
        })
        .await?;
        encode_result(stored.reply())
    }

    async fn review_source(
        &self,
        params: Value,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let read: SourceRead = serde_json::from_value(params).map_err(invalid_params)?;
        let length = read.length.unwrap_or(MAX_CHUNK as u64);
        if length == 0 || length > MAX_CHUNK as u64 {
            return Err(HandlerError::new(
                "invalid_params",
                "length must be between 1 and 1048576",
            ));
        }
        let review = self.stored_review(&read.review_id, received).await?;
        if (self.clock)() >= review.expires_at_ms {
            return Err(HandlerError::new(
                "review_expired",
                "the install review expired; prepare a new one",
            ));
        }
        let source = review.internal["sources"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|source| source["source_ref"] == read.source_ref.as_str())
            .cloned()
            .ok_or_else(|| {
                HandlerError::new("source_unknown", "the review names no such source")
            })?;
        let archive = source["archive_sha256"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let member = source["member"].as_str().unwrap_or_default().to_owned();
        let expected = source["sha256"].as_str().unwrap_or_default().to_owned();
        let offset = read.offset.unwrap_or(0);
        let mismatch = || {
            HandlerError::new(
                "source_mismatch",
                "the script no longer matches the review; prepare a new review",
            )
        };
        let bytes = self
            .install_work()
            .db_until(
                received + super::BUDGET,
                "read review source",
                move |store| {
                    // `read_verified` hashes the whole archive before returning it.
                    let archive = entorhinal_core::catalog_blob::read_verified(
                        store.store_folder(),
                        &archive,
                    )
                    .map_err(|_| mismatch())?;
                    let members = super::update::read(&archive).map_err(|_| mismatch())?;
                    let bytes = members.get(member.as_str()).ok_or_else(mismatch)?;
                    if sha256_hex(bytes) != expected {
                        return Err(mismatch());
                    }
                    Ok(bytes.to_vec())
                },
            )
            .await?;
        let total = bytes.len() as u64;
        if offset > total {
            return Err(HandlerError::new(
                "invalid_params",
                "offset is past the end of the source",
            ));
        }
        let end = offset.saturating_add(length).min(total);
        use base64::Engine as _;
        encode_result(json!({
            "bytes":base64::engine::general_purpose::STANDARD.encode(&bytes[offset as usize..end as usize]),
            "offset":offset,
            "total":total,
            "sha256":source["sha256"],
            "language":source["language"],
            "expires_at_ms":review.expires_at_ms,
        }))
    }

    async fn review_compare(
        &self,
        params: Value,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let read: CompareRead = serde_json::from_value(params).map_err(invalid_params)?;
        let review = self.stored_review(&read.review_id, received).await?;
        let row = review.body["update"]["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|row| row["package"] == read.package.as_str())
            .cloned()
            .ok_or_else(|| HandlerError {
                code: "not_in_review".into(),
                message: "the review does not update this package".into(),
                detail: Some(json!({"field":"package","package":read.package})),
            })?;
        let (Some(from), Some(to)) = (
            row["from"]["archive_sha256"].as_str().map(str::to_owned),
            row["to"]["archive_sha256"].as_str().map(str::to_owned),
        ) else {
            return Err(super::github::diff_unavailable());
        };
        let users = review.body["update"]["used_by"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let cap = super::update::MAX_REPLY;
        #[cfg(test)]
        let cap = self.install_update_reply_limit.unwrap_or(cap);
        self.install_work()
            .db_until(
                received + super::BUDGET,
                "compare reviewed packages",
                move |store| {
                    let read = |digest: &str| {
                        entorhinal_core::catalog_blob::read_verified(store.store_folder(), digest)
                            .map_err(|error| HandlerError::new(error.code, error.message))
                    };
                    let (before, after) = (read(&from)?, read(&to)?);
                    super::update::Comparison::new(
                        &super::update::read(&before)?,
                        &super::update::read(&after)?,
                        users,
                    )?
                    .reply(cap)
                },
            )
            .await
    }

    async fn review_status(
        &self,
        params: Value,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Status {
            #[serde(default)]
            request_key: Option<String>,
            #[serde(default)]
            review_id: Option<String>,
        }
        let status: Status = serde_json::from_value(params).map_err(invalid_params)?;
        let attempt = self
            .install_work()
            .db_until(
                received + super::BUDGET,
                "read review attempt",
                move |store| {
                    Ok(match (status.request_key, status.review_id) {
                        (Some(key), None) => store.catalog_review_v2_attempt(&key)?,
                        (None, Some(id)) => store.catalog_review_v2_attempt_for_review(&id)?,
                        _ => {
                            return Err(HandlerError::new(
                                "invalid_params",
                                "send exactly one of request_key or review_id",
                            ))
                        }
                    })
                },
            )
            .await?;
        let Some(attempt) = attempt else {
            return encode_result(json!({"state":"unknown"}));
        };
        let mut reply = json!({"state":attempt.state});
        if let Some(generation) = attempt.reply.as_ref().and_then(|r| r.get("generation")) {
            reply["generation"] = generation.clone();
        }
        if let Some(code) = attempt.code {
            reply["code"] = json!(code);
        }
        encode_result(reply)
    }
}

impl ProjectsHandler {
    /// With the cutover switch on, an Alfonso's `catalog_install` card
    /// carries a v2 review of the same add, bound to that Alfonso, so the apps
    /// can read it with `catalog.review_get`.
    pub(crate) async fn prepare_tool_review(
        &self,
        add: InstallAdd,
        agent: &str,
        connect_ref: &str,
        deadline: Instant,
    ) -> Result<String, HandlerError> {
        let change = ReviewChange::Add(add);
        let binding = Binding {
            requested_by: Some(agent.to_owned()),
            hire: None,
        };
        let now = (self.clock)();
        let work = self.install_work();
        let built = timeout_at(
            deadline,
            work.build_review(&change, &binding, connect_ref, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("prepare install review"))??;
        let stored = built.store(&change, &binding, None, now)?;
        let id = stored.id.clone();
        work.db_until(deadline, "save install review", move |store| {
            Ok(store.catalog_review_v2_save(&stored, None, now)?)
        })
        .await?;
        Ok(id)
    }

    /// The re-checks `catalog.review_apply` runs, for an approved card: the
    /// review must be current and still prepare to the same digest.
    pub(crate) async fn recheck_tool_review(
        &self,
        id: &str,
        received: Instant,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let review = self.stored_review(id, received).await?;
        review.check_current((self.clock)())?;
        let change: ReviewChange = serde_json::from_value(review.body["change"].clone())
            .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))?;
        let binding = Binding {
            requested_by: review.requested_by.clone(),
            hire: None,
        };
        self.recheck(&review, &change, &binding, deadline).await?;
        Ok(())
    }
}
