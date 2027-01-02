//! Install review v2: a read-only review an app prepares, reads and applies
//! by id (`catalog.review_prepare`, `catalog.review_get`,
//! `catalog.review_source`, `catalog.review_compare`,
//! `catalog.review_picked_grants`, `catalog.review_apply`,
//! `catalog.review_apply_checked` and `catalog.review_status`). Preparing resolves,
//! verifies and checks the change, but never prompts or writes the selection;
//! the review is stored in a machine-local table.
use super::{
    Candidates, Change, ExactUpdate, InstallAdd, InstallSelection, InstallUpdate, Proposal,
    ProposeFacts, Requirements, ReviewUse, SelectionPlan, Work,
};
use crate::catalog_consumer::{
    self,
    review_v2::{self as consumer_v2, Content, ReviewPackage},
    PICKS_GRANT,
};
use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_catalog::{jcs, names, sha256_hex, Kind};
use entorhinal_core::catalog_agent::{
    mint_connect_ref, CatalogPin, ConsumerCheck, PreparedPackage, PreparedPlan,
};
use entorhinal_core::catalog_review_v2::{review_unknown, StoredReview};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use subc_protocol::scope::FederatedPeerClass;
use tokio::time::{timeout_at, Instant};

mod apply;
mod approve_here;
mod changelog;
mod desktop_update;
mod flow_access;
mod grants;
mod incomplete;
use apply::check_complete;
pub(crate) use apply::{check_selections, review_changed};
use incomplete::Incomplete;
pub(crate) use incomplete::Unchecked;

pub(crate) const PREPARE: &str = "catalog.review_prepare";
pub(crate) const PACKAGE_CHANGELOG: &str = "package.changelog";
pub(crate) const GET: &str = "catalog.review_get";
pub(crate) const SOURCE: &str = "catalog.review_source";
pub(crate) const COMPARE: &str = "catalog.review_compare";
pub(crate) const PICKED_GRANTS: &str = "catalog.review_picked_grants";
pub(crate) const APPLY: &str = "catalog.review_apply";
pub(crate) const APPLY_CHECKED: &str = "catalog.review_apply_checked";
pub(crate) const STATUS: &str = "catalog.review_status";
pub(crate) const METHODS: [&str; 8] = [
    PREPARE,
    GET,
    SOURCE,
    COMPARE,
    PICKED_GRANTS,
    APPLY,
    APPLY_CHECKED,
    STATUS,
];
pub(super) const FLEET_KEY_PREFIX: &str = "review-v2-";
/// A whole review reply (prepare, get, and a `review_changed` detail), without
/// the permissions of its picks, which have a limit of their own.
pub(crate) const MAX_REVIEW: usize = 2 * 1_048_576;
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
    Update(ReviewUpdate),
    Remove(RemoveName),
    ApproveHere(approve_here::ApproveHere),
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum ReviewUpdate {
    Single(InstallUpdate),
    Roots(Vec<ExactUpdate>),
}

impl<'de> Deserialize<'de> for ReviewUpdate {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if let Some(updates) = value.as_array() {
            if updates.iter().any(|row| !row.is_object()) {
                return Err(serde::de::Error::custom(
                    "update array items must be objects",
                ));
            }
            Vec::deserialize(value).map(Self::Roots)
        } else {
            InstallUpdate::deserialize(value).map(Self::Single)
        }
        .map_err(serde::de::Error::custom)
    }
}

fn local_update_only() -> HandlerError {
    HandlerError {
        code: "invalid_params".into(),
        message: "an update array requires the local operator route".into(),
        detail: Some(json!({"field":"change.update"})),
    }
}

fn check_review_route(review: &StoredReview, paired: bool) -> Result<(), HandlerError> {
    if paired && review.body["change"]["update"].is_array() {
        return Err(local_update_only());
    }
    Ok(())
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
            Self::Update(ReviewUpdate::Single(update)) => {
                json!({"request_key":request_key,"update":update})
            }
            Self::Update(ReviewUpdate::Roots(updates)) => {
                return Change::update_roots(request_key, updates)
            }
            Self::Remove(remove) => json!({"request_key":request_key,"remove":[remove.name]}),
            Self::ApproveHere(_) => {
                return Err(HandlerError::new(
                    "invalid_request",
                    "local approval does not edit the install selection",
                ))
            }
        })
    }

    pub(super) fn subject(&self) -> &str {
        match self {
            Self::Add(add) => &add.name,
            Self::Update(ReviewUpdate::Single(update)) => &update.name,
            Self::Update(ReviewUpdate::Roots(updates)) => &updates[0].name,
            Self::Remove(remove) => &remove.name,
            Self::ApproveHere(approval) => &approval.name,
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
    #[serde(default)]
    accepts: Accepts,
}

/// The optional review features an app says it can show. A name this build
/// doesn't know changes nothing, so a newer app can list it to any computer.
#[derive(Default, Deserialize)]
#[serde(try_from = "Vec<String>")]
struct Accepts(Vec<String>);

impl TryFrom<Vec<String>> for Accepts {
    type Error = &'static str;

    fn try_from(features: Vec<String>) -> Result<Self, Self::Error> {
        let token = |feature: &String| {
            (1..=64).contains(&feature.len())
                && feature.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'.')
                })
        };
        if features.len() > 16 {
            return Err("accepts must list at most 16 features");
        }
        if !features.iter().all(token) {
            return Err("accepts must list lowercase ASCII feature names of 1 to 64 bytes");
        }
        if features.iter().collect::<BTreeSet<_>>().len() != features.len() {
            return Err("accepts must list each feature once");
        }
        Ok(Self(features))
    }
}

impl Accepts {
    fn lists(&self, feature: &str) -> bool {
        self.0.iter().any(|listed| listed == feature)
    }

    fn picks(&self) -> consumer_v2::AcceptedPicks {
        consumer_v2::AcceptedPicks {
            packages: self.lists(consumer_v2::PICKS_PACKAGES),
            grant: self.lists(PICKS_GRANT),
        }
    }
}

/// An app that can't show a pick section about several plugins must not offer
/// the review: the person would approve plugins the app didn't name. The same
/// holds for a section with permissions, which the app would have to sign.
fn check_shown_by(review: &StoredReview, accepts: &Accepts) -> Result<(), HandlerError> {
    for (member, feature) in [
        ("packages", consumer_v2::PICKS_PACKAGES),
        ("grant", PICKS_GRANT),
    ] {
        let used = review.body["picks"]["sections"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|section| section.get(member).is_some());
        if used && !accepts.lists(feature) {
            return Err(HandlerError {
                code: "review_requires_newer_app".into(),
                message: "This review requires a newer version of Alfonso.".into(),
                detail: Some(json!({"feature":feature})),
            });
        }
    }
    Ok(())
}

/// How one review build checks the change and presents it to the app.
#[derive(Clone, Copy)]
struct CheckOptions<'a> {
    connect_ref: &'a str,
    /// Only the initial check for an Approvals card can ask for its words.
    card_words: bool,
    /// Refuse when a stopped module's declared kinds are unknown.
    require_known_kinds: bool,
    /// What the app that prepared the review can show in its pick sections.
    picks: consumer_v2::AcceptedPicks,
    /// What that app can show beside access growth.
    wording: flow_access::Wording,
    /// Whether that app can show publisher changelogs.
    changelog: bool,
}

/// Later checks must use the same features as preparation, or an unchanged
/// review could look changed.
fn asked_feature(internal: &Value, feature: &str) -> bool {
    internal["accepts"]
        .as_array()
        .is_some_and(|features| features.iter().any(|asked| asked == feature))
}

fn asked_picks(internal: &Value) -> consumer_v2::AcceptedPicks {
    consumer_v2::AcceptedPicks {
        packages: asked_feature(internal, consumer_v2::PICKS_PACKAGES),
        grant: asked_feature(internal, PICKS_GRANT),
    }
}

fn asked_flow_wording(internal: &Value) -> flow_access::Wording {
    flow_access::Wording::from_accepts(|feature| asked_feature(internal, feature))
}

fn asked_changelog(internal: &Value) -> bool {
    asked_feature(internal, PACKAGE_CHANGELOG)
}

/// What a stored review is bound to besides its visible content.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct Binding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
    /// A hire's new agent and its project or workspace placement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hire: Option<Value>,
}

/// A freshly built review and the proposal it was built from.
pub(crate) struct Built<T = super::Proposal> {
    pub body: Value,
    pub internal: Value,
    pub digest: String,
    pub proposal: T,
    authority: Value,
}

/// A built review with the consumer answers that only classify the change and
/// are not part of what the person reads.
pub(crate) struct UpdateReview {
    pub(crate) built: Built,
    card_words: crate::consent_words::Consumers,
    pub(super) no_new_asks: BTreeSet<(String, String)>,
    pub(super) manual_needs: bool,
    pub(super) old: super::InstallSelection,
    pub(super) candidates: super::Candidates,
}

pub(super) fn review_id() -> Result<String, HandlerError> {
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

pub(crate) fn check_review_size(reply: &Value) -> Result<(), HandlerError> {
    let mut reply = reply.clone();
    grants::check_size(&grants::take(&mut reply))?;
    let size = jcs::to_string(&reply)
        .map_err(|_| HandlerError::new("invalid_reply", "review is not canonical JSON"))?
        .len();
    if size > MAX_REVIEW {
        return Err(too_large(&package_refs(&reply)));
    }
    Ok(())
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

impl<T> Built<T> {
    fn matches(&self, review: &StoredReview, binding: &Binding) -> Result<bool, HandlerError> {
        if self.digest == review.digest {
            return Ok(true);
        }
        // A provider can become connected while the card is open. An offered
        // need may disappear, but an added or changed need requires a new press.
        let offered = review.body["needs"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let current = self.body["needs"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let same = |a: &Value, b: &Value| {
            ["provider", "consumer", "package", "version", "resource"]
                .iter()
                .all(|field| a[*field] == b[*field])
        };
        if current
            .iter()
            .any(|need| !offered.iter().any(|old| same(old, need)))
            || offered.iter().any(|old| {
                old.get("resource").is_some() && !current.iter().any(|need| same(old, need))
            })
        {
            return Ok(false);
        }
        let mut body = self.body.clone();
        if !offered.is_empty() {
            body["needs"] = json!(offered);
        }
        Ok(digest(&body, binding, &self.authority)? == review.digest)
    }

    pub(crate) fn store(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        hire_key: Option<(&str, &str)>,
        now: i64,
    ) -> Result<StoredReview, HandlerError> {
        let mut review = StoredReview {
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
        let mut issued = BTreeMap::new();
        for source in review.internal["sources"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            let stable = source["source_ref"].as_str().expect("assembled source");
            let hash = sha256_hex(format!("{}:{stable}", review.id));
            let reference = format!("src-{}", &hash[..32]);
            issued.insert(stable.to_owned(), reference.clone());
            source["source_ref"] = json!(reference);
        }
        for source in review.body["sources"].as_array_mut().into_iter().flatten() {
            source["source_ref"] =
                json!(issued[source["source_ref"].as_str().expect("review source")]);
        }
        for section in review.body["sections"].as_array_mut().into_iter().flatten() {
            for entry in section
                .get_mut("facts")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
            {
                if let Some(reference) = entry.pointer_mut("/flow/source/source_ref") {
                    if let Some(new_reference) =
                        reference.as_str().and_then(|last| issued.get(last))
                    {
                        *reference = json!(new_reference);
                    }
                }
            }
        }
        if let Err(error) = check_review_size(&review.reply()) {
            // Publisher notes must not push an otherwise valid review over the limit.
            if error.code != "review_too_large" || !changelog::strip(&mut review.body) {
                return Err(error);
            }
            check_review_size(&review.reply())?;
        }
        Ok(review)
    }
}

fn digest(body: &Value, binding: &Binding, authority: &Value) -> Result<String, HandlerError> {
    let mut bound = body.clone();
    changelog::strip(&mut bound);
    for row in bound
        .get_mut("needs")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        row.as_object_mut().expect("need row").remove("connect_ref");
    }
    grants::strip_minted(&mut bound);
    jcs::to_string(&json!({"review":bound,"binding":binding,"authority":authority}))
        .map(sha256_hex)
        .map_err(|_| HandlerError::new("invalid_reply", "review is not canonical JSON"))
}

#[cfg(test)]
#[test]
fn agent_plugins_bundled_skills_are_bound_to_the_review_digest() {
    let mut body = json!({"packages":[{"name":"@example/plugin-notes","bundled_skills":[
        {"name":"notes","path":"skills/notes/SKILL.md"}
    ]}]});
    let binding = Binding::default();
    let authority = json!({});
    let before = digest(&body, &binding, &authority).unwrap();
    body["packages"][0]["bundled_skills"][0]["path"] = json!("skills/other/SKILL.md");
    assert_ne!(before, digest(&body, &binding, &authority).unwrap());
    body["packages"][0]
        .as_object_mut()
        .unwrap()
        .remove("bundled_skills");
    assert_ne!(before, digest(&body, &binding, &authority).unwrap());
}

#[cfg(test)]
#[test]
fn option_grant_review_digest_ignores_only_what_every_check_mints() {
    let grant = json!({"issuer":"plexus","fleet_id":"f","computers":["c"],"issued_at_ms":1,
        "deliver_until_ms":2,"expires_at_ms":null,"access":[{"subject":{"kind":"package","id":"p"}}],
        "records":[{"grant_id":"a","holders":{"ada":{}}},{"grant_id":"b","holders":{"bob":{}}}],
        "subject_names":{"p":"Mail"}});
    let bound = |grant: &Value| {
        let body = json!({"picks":{"sections":[{"key":"mail","grant":grant}]}});
        digest(&body, &Binding::default(), &json!({})).unwrap()
    };
    let shown = bound(&grant);
    for path in ["/issued_at_ms", "/deliver_until_ms", "/records/0/grant_id"] {
        let mut minted = grant.clone();
        *minted.pointer_mut(path).unwrap() = json!("new");
        assert_eq!(bound(&minted), shown, "{path}");
    }
    for path in [
        "/issuer",
        "/fleet_id",
        "/computers",
        "/expires_at_ms",
        "/access/0/subject/id",
        "/records/0/holders",
        "/subject_names/p",
    ] {
        let mut changed = grant.clone();
        *changed.pointer_mut(path).unwrap() = json!("new");
        assert_ne!(bound(&changed), shown, "{path}");
    }
    let mut merged = grant.clone();
    merged["records"] = json!([{"grant_id":"a","holders":{"ada":{},"bob":{}}}]);
    assert_ne!(bound(&merged), shown, "one record for both");
}

#[cfg(test)]
#[test]
fn option_grant_review_size_counts_grants_apart_from_the_review() {
    let review = |text: usize, grant: usize| {
        json!({"text":"x".repeat(text),"picks":{"sections":[
            {"key":"a","grant":"x".repeat(grant)},{"key":"b","grant":"x".repeat(grant)}]}})
    };
    let field = |reply: &Value| {
        let error = check_review_size(reply).unwrap_err();
        assert_eq!(error.code, "review_too_large");
        error.detail.unwrap()["field"].clone()
    };
    // Each grant is a JSON string here, so its two quotes count as well.
    let half = 128 * 1024 - 2;
    check_review_size(&review(MAX_REVIEW - 100, half)).unwrap();
    assert_eq!(field(&review(0, half + 1)), "grant");
    assert_eq!(field(&review(MAX_REVIEW, 0)), Value::Null);
}

#[cfg(test)]
#[test]
fn pick_section_note_is_bound_to_the_review_digest() {
    let mut body = json!({"picks":{"sections":[{"key":"alfonsos","kind":"alfonso",
        "label":"Give more Fonsos access to Linear?","min":0,"max":1,
        "options":[{"id":"agent_0000000000000001","label":"Ada"}],
        "package":"@cortexkit/plugin-linear","version":"2.0.0"}]}});
    let binding = Binding::default();
    let authority = json!({});
    let without = digest(&body, &binding, &authority).unwrap();
    let section = &mut body["picks"]["sections"][0];
    section["note"] = json!("Fonsos that already use it keep their access.");
    let noted = digest(&body, &binding, &authority).unwrap();
    assert_ne!(without, noted);
    body["picks"]["sections"][0]["note"] = json!("Fonsos keep their access.");
    assert_ne!(noted, digest(&body, &binding, &authority).unwrap());
}

/// A stable key for hashing a review before its local source handles are issued.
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
    candidates: &'a Candidates,
    requires: &'a super::Requirements,
}

impl Rows<'_> {
    fn manifest(&self, pin: &CatalogPin) -> Option<&entorhinal_catalog::record::Manifest> {
        self.candidates
            .get(&(pin.name.clone(), pin.version.clone()))
            .map(|(verified, _)| &verified.manifest)
    }

    fn parents(&self, name: &str) -> Vec<&str> {
        let mut parents: Vec<_> = self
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
        if let Some((verified, _)) = self
            .candidates
            .get(&(pin.name.clone(), pin.version.clone()))
            .filter(|(verified, _)| !verified.bundled_skills.is_empty())
        {
            row["bundled_skills"] = json!(verified.bundled_skills);
        }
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

fn reached_packages(subject: &str, requires: &super::Requirements) -> BTreeSet<String> {
    let mut reached = BTreeSet::new();
    let mut queue = VecDeque::from([subject]);
    while let Some(name) = queue.pop_front() {
        if reached.insert(name.to_owned()) {
            queue.extend(requires.get(name).into_iter().flatten().map(String::as_str));
        }
    }
    reached
}

pub(super) fn signed_default_review_required() -> HandlerError {
    HandlerError::new(
        "install_review_required",
        "this starter package needs a person to review its changes before installation",
    )
}

impl Work {
    #[allow(clippy::too_many_arguments)]
    async fn review_sections(
        &self,
        prepared: &[PreparedPackage],
        packages: &[ReviewPackage<'_>],
        requires: &Requirements,
        pin_digest: &str,
        connect_ref: Option<&str>,
        deadline: Instant,
        require_known_kinds: bool,
        accepted: consumer_v2::AcceptedFeatures,
        signed_default: bool,
    ) -> Result<Result<Vec<consumer_v2::Section>, Unchecked>, HandlerError> {
        if prepared.is_empty() {
            return Ok(Ok(vec![]));
        }
        let plan = format!("install-review-v2:{pin_digest}");
        let result = timeout_at(deadline, async {
            // The daemon's module list is not a module, so a failure to read
            // it names no module in the review.
            let catalog = super::InstalledCatalog::read(self.daemon.as_ref())
                .await
                .map_err(|error| (error, false))?;
            let checked = async {
                // Automatic updates must not treat a non-running module whose row
                // lists no declarations as consuming nothing.
                if require_known_kinds {
                    catalog.require_known_kinds()?;
                }
                let consumers = catalog.discover(self.daemon.as_ref(), prepared).await?;
                let replaced: Vec<_> = packages
                    .iter()
                    .filter_map(|pkg| pkg.before.map(|before| (pkg.package.pin.kind, before)))
                    .collect();
                // A legacy check cannot attest that an updated package keeps its
                // existing access if it was not told what the package replaces.
                if signed_default
                    && replaced.iter().any(|&(kind, _)| {
                        matches!(
                            kind,
                            Kind::Plugin | Kind::Flow | Kind::Ability | Kind::MemoryProfile
                        ) && consumers.iter().any(|consumer| {
                            consumer.consumes(kind) && !consumer.checks_replacements_for(kind)
                        })
                    })
                {
                    return Err(signed_default_review_required());
                }
                let mut replacements = catalog_consumer::Replacements::new();
                self.check_replacements(&consumers, &replaced, &mut replacements)
                    .await?;
                consumer_v2::check(
                    &consumers,
                    &plan,
                    packages,
                    requires,
                    &replacements,
                    connect_ref,
                    accepted,
                )
                .await
            };
            checked.await.map_err(|error| (error, true))
        })
        .await
        .map_err(|_| crate::catalog_sql::expired("check install review"))?;
        match result {
            Ok(sections) => Ok(Ok(sections)),
            Err((error, module_failure))
                if error.code == "consumer_unavailable"
                    && !catalog_consumer::is_replaced_package_unavailable(&error)
                    && (signed_default
                        || error
                            .detail
                            .as_ref()
                            .is_none_or(|d| d["reason"] != "review_v2_unsupported")) =>
            {
                Ok(Err(Unchecked::consumer_failed(&error, module_failure)))
            }
            Err((error, _)) => Err(error),
        }
    }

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
        Ok(self
            .build_update_review(change, binding, connect_ref, now, deadline, false)
            .await?
            .built)
    }

    pub(super) async fn build_update_review(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        connect_ref: &str,
        now: i64,
        deadline: Instant,
        require_known_kinds: bool,
    ) -> Result<UpdateReview, HandlerError> {
        let options = CheckOptions {
            connect_ref,
            card_words: false,
            require_known_kinds,
            picks: Default::default(),
            wording: Default::default(),
            changelog: false,
        };
        self.build_review_with(change, binding, options, now, deadline)
            .await
    }

    /// Builds a review the way `options` says. The other builders accept no
    /// optional app features: no app asked for them there.
    async fn build_review_with(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        mut options: CheckOptions<'_>,
        now: i64,
        deadline: Instant,
    ) -> Result<UpdateReview, HandlerError> {
        // Permissions are of use only while Approvals can take them.
        options.picks.grant = options.picks.grant
            && catalog_consumer::approvals_declares(
                self.daemon.as_ref(),
                catalog_consumer::APPROVALS_OPTION_GRANT,
            )
            .await;
        let edit = change.change("review-v2")?;
        let removing = matches!(change, ReviewChange::Remove(_));
        let review_use = if binding.hire.is_some() {
            ReviewUse::V2Hire
        } else {
            ReviewUse::V2
        };
        let work = self.for_pass();
        let resolved = work
            .propose_detailed(
                edit,
                now,
                (!removing).then_some(options.connect_ref),
                deadline,
                review_use,
            )
            .await?;
        work.review_proposal(change, binding, options, deadline, resolved, false)
            .await
    }

    /// Checks the exact selection that passed the signed-default publisher and
    /// version checks, without resolving it again as an ordinary add.
    pub(super) async fn build_signed_default_review(
        &self,
        change: Change,
        resolved: (InstallSelection, SelectionPlan),
        now: i64,
        deadline: Instant,
    ) -> Result<UpdateReview, HandlerError> {
        let review = ReviewChange::Add(change.add[0].clone());
        let connect_ref = mint_connect_ref()?;
        let options = CheckOptions {
            connect_ref: &connect_ref,
            card_words: false,
            require_known_kinds: true,
            picks: consumer_v2::AcceptedPicks {
                packages: true,
                grant: false,
            },
            wording: Default::default(),
            changelog: false,
        };
        let resolved = self
            .propose_resolved(
                change,
                resolved,
                now,
                Some(&connect_ref),
                deadline,
                ReviewUse::V2,
            )
            .await?;
        self.review_proposal(
            &review,
            &Binding::default(),
            options,
            deadline,
            resolved,
            true,
        )
        .await
    }

    async fn review_proposal(
        &self,
        change: &ReviewChange,
        binding: &Binding,
        options: CheckOptions<'_>,
        deadline: Instant,
        (mut proposal, facts): (Proposal, ProposeFacts),
        signed_default: bool,
    ) -> Result<UpdateReview, HandlerError> {
        let CheckOptions {
            connect_ref,
            card_words,
            require_known_kinds,
            picks: asked,
            wording,
            changelog,
        } = options;
        let removing = matches!(change, ReviewChange::Remove(_));
        let next = &proposal.selection.closure;
        let old = &facts.old;
        let rows = Rows {
            candidates: &facts.candidates,
            requires: &facts.requires,
        };
        // Include each updated package and its dependencies. A shared dependency
        // can also change the closure of a root not named in the batch.
        let mut reached = reached_packages(change.subject(), &facts.requires);
        let batch = if let ReviewChange::Update(ReviewUpdate::Roots(updates)) = change {
            for update in &updates[1..] {
                reached.extend(reached_packages(&update.name, &facts.requires));
            }
            true
        } else {
            false
        };
        if batch || signed_default {
            reached.extend(
                next.iter()
                    .filter(|pin| {
                        !old.closure.iter().any(|held| {
                            held.name == pin.name
                                && held.version == pin.version
                                && held.same_content(pin)
                        })
                    })
                    .map(|pin| pin.name.clone()),
            );
        }
        let mut packages = Vec::new();
        let mut subject_title = None;
        let mut complete = !facts.discovery_unavailable;
        let mut incomplete = Incomplete::default();
        let mut checked = Vec::new();
        let mut update_rows = Vec::new();
        let mut changelog_inputs = Vec::new();
        for pin in next
            .iter()
            .filter(|pin| reached.contains(pin.name.as_str()))
        {
            let before = old.closure.iter().find(|held| held.name == pin.name);
            let status = match before {
                Some(held) if held.version == pin.version && held.same_content(pin) => "present",
                Some(_) => "updated",
                None => "added",
            };
            let manifest = rows.manifest(pin);
            if pin.name == change.subject() {
                subject_title = manifest.and_then(|m| m.title.clone());
            }
            let summary = manifest.map_or("", |m| m.summary.as_str());
            packages.push(rows.row(pin, status, before.filter(|_| status == "updated"), summary));
            if changelog && !removing && status != "present" {
                changelog_inputs.extend(changelog::Input::new(pin, manifest, before));
            }
            if status == "updated" {
                let held = before.expect("updated package was held");
                update_rows.push(
                    json!({"package":pin.name,"from":archive_ref(held),"to":archive_ref(pin)}),
                );
            }
            let applicable = facts.applicable.contains(&pin.name);
            complete &= applicable;
            if facts.discovery_unavailable {
                incomplete.add(pin, &Unchecked::catalog_unreadable());
            } else if !applicable {
                for reason in facts.left_out.get(&pin.name).into_iter().flatten() {
                    incomplete.add(pin, reason);
                }
            }
            if !removing && applicable {
                checked.push((
                    pin.name.clone(),
                    status == "present",
                    before.filter(|_| status == "updated"),
                ));
            }
        }
        for name in old.leaving(&proposal.selection) {
            let pin = old
                .closure
                .iter()
                .find(|pin| pin.name == name)
                .expect("leaving package was held");
            let (summary, title, first_party) = self.held_display(pin, deadline).await?;
            if pin.name == change.subject() {
                subject_title = title;
            }
            let mut row = rows.row(pin, "removed", None, &summary);
            if first_party {
                row["publisher"]["first_party"] = json!(true);
            }
            packages.push(row);
        }
        packages.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        let subject = packages
            .iter()
            .find(|row| row["name"] == change.subject())
            .ok_or_else(|| {
                HandlerError::new("not_found", "the review subject is not in the closure")
            })?;
        let mut subject = json!({"name":subject["name"],"version":subject["version"],
            "kind":subject["kind"],"summary":subject["summary"]});
        if let Some(title) = subject_title {
            subject["title"] = json!(title);
        }

        let review_packages: Vec<_> = checked
            .iter()
            .map(|(name, present, before)| ReviewPackage {
                package: facts
                    .packages
                    .iter()
                    .find(|pkg| pkg.pin.name == *name)
                    .expect("checked package is prepared"),
                present: *present,
                before: *before,
            })
            .collect();
        // Only existing present-flow views can require a consumer that has
        // no added packages to review.
        let requested: Vec<_> = review_packages
            .iter()
            .filter(|pkg| !pkg.present || pkg.package.pin.kind == Kind::Flow && facts.flow_consumer)
            .map(|pkg| pkg.package.clone())
            .collect();
        let sections = self
            .review_sections(
                &requested,
                &review_packages,
                &facts.requires,
                &proposal
                    .selection
                    .digest()
                    .map_err(entorhinal_core::RegistryError::from)?,
                Some(connect_ref),
                deadline,
                require_known_kinds,
                consumer_v2::AcceptedFeatures {
                    picks: asked,
                    template: wording.template,
                    card_words,
                },
                signed_default,
            )
            .await?;
        if let Err(reason) = &sections {
            incomplete.add_all(requested.iter().map(|pkg| &pkg.pin), reason);
        }
        let mut sections = sections.ok();
        let card_words = sections
            .iter_mut()
            .flatten()
            .filter_map(|section| Some((section.module_id.clone(), section.card_words.take()?)))
            .collect();
        complete &= sections.is_some();
        let mut asks = BTreeMap::new();
        for section in sections.iter().flatten() {
            for package in &section.packages {
                let safe = section.no_new_asks.contains(package);
                asks.entry(package.clone())
                    .and_modify(|previous| *previous &= safe)
                    .or_insert(safe);
            }
        }
        let no_new_asks = asks
            .into_iter()
            .filter_map(|(package, safe)| safe.then_some(package))
            .collect();
        let manual_needs = sections
            .iter()
            .flatten()
            .any(|section| section.manual_needs);
        let (sections, sources, picks, needs, mut checks) = assemble_with_wording(
            sections.unwrap_or_default(),
            &facts.candidates,
            connect_ref,
            wording,
        )?;
        // The body carries the grants and the review digest covers them. The
        // proof leaves them out, because their ids and times differ each check.
        for picks in checks.iter_mut().filter_map(|check| check.picks.as_mut()) {
            picks.section_grants.clear();
        }
        let mut proof = json!(checks);
        for check in proof.as_array_mut().expect("proof checks") {
            check.as_object_mut().expect("proof check").remove("needs");
        }
        if !removing {
            proposal.review_detail = Some(Box::new(PreparedPlan {
                packages: facts.packages.clone(),
                moves: Value::Null,
                checks,
                connect_ref: Some(connect_ref.into()),
                persona_review: None,
            }));
        }

        let mut body = json!({
            "complete":complete,
            "change":change,
            "subject":subject,
            "packages":packages,
            "sections":sections,
            "sources":sources.iter().map(|s| json!({"source_ref":s["source_ref"],"package":s["package"],
                "version":s["version"],"language":s["language"],"bytes":s["bytes"],"sha256":s["sha256"]})).collect::<Vec<_>>(),
        });
        // A complete review has no `incomplete` member at all.
        if !complete {
            body["incomplete"] = incomplete.to_json();
        }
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
        // Appearance alone does not bind the archive or an unrelated base edit.
        // Exact pins exclude commit-time metadata such as who approved and when.
        let authority = json!({
            "base":proposal.base_pin_digest,
            "incarnations":proposal.base_incarnation_digest,
            "roots":proposal.selection.pins.iter().map(super::InstallPin::exact_pin).collect::<Vec<_>>(),
            "closure":proposal.selection.closure,
            "used_by":proposal.used_by_digest(),
            "proof":proof,
        });
        let digest = digest(&body, binding, &authority)?;
        self.add_package_changelogs(change.subject(), &mut body, changelog_inputs, deadline)
            .await;
        let mut internal = json!({"connect_ref":connect_ref,"sources":sources});
        if let Some(hire) = &binding.hire {
            internal["hire"] = hire.clone();
        }
        let mut accepts = Vec::new();
        if wording.growth_text {
            accepts.push(consumer_v2::FLOW_GROWTH_TEXT);
        }
        accepts.extend(wording.template.features());
        if changelog {
            accepts.push(PACKAGE_CHANGELOG);
        }
        if asked.grant {
            accepts.push(PICKS_GRANT);
        }
        if asked.packages {
            accepts.push(consumer_v2::PICKS_PACKAGES);
        }
        if !accepts.is_empty() {
            internal["accepts"] = json!(accepts);
        }
        if picks.is_some() {
            // Selections are checked against the picks alone. The grants are
            // kept beside them: later checks mint new ids and times, but the
            // person signs what this review shows.
            let mut shown = json!({"picks":picks});
            let grants = grants::take(&mut shown);
            internal["card_picks"] = shown["picks"].take();
            if !grants.is_empty() {
                internal["grants"] = json!(grants);
            }
        }
        if let Some(digest) = proposal.used_by_digest() {
            internal["used_by_digest"] = json!(digest);
            internal["uses_by_package"] = json!(facts.uses_by_package);
        }
        Ok(UpdateReview {
            card_words,
            built: Built {
                body,
                internal,
                digest,
                proposal,
                authority,
            },
            no_new_asks,
            manual_needs,
            old: facts.old,
            candidates: facts.candidates,
        })
    }

    /// The removed archive may no longer be available from its registry.
    async fn held_display(
        &self,
        pin: &CatalogPin,
        deadline: Instant,
    ) -> Result<(String, Option<String>, bool), HandlerError> {
        let Some(digests) = pin.source.catalog() else {
            return Ok((String::new(), None, false));
        };
        let digest = digests.manifest_sha256.clone();
        let manifest = self
            .db_until(deadline, "read held package manifest", move |store| {
                Ok(
                    entorhinal_core::catalog_blob::read_verified(store.store_folder(), &digest)
                        .ok()
                        .and_then(|bytes| entorhinal_catalog::record::parse_manifest(&bytes).ok()),
                )
            })
            .await?
            .ok_or_else(|| HandlerError {
                code: "review_incomplete".into(),
                message: "the verified manifest of a removed package is not held here".into(),
                detail: Some(json!({"packages":[{"package":pin.name,"version":pin.version}]})),
            })?;
        let scope = names::map_name(&pin.name).expect("catalog pin name").scope;
        let first_party = if scope == "cortexkit" {
            let trust = self.open_trust(format!("@{scope}")).await?;
            trust
                .certifies_publisher(&digests.publisher_fingerprint)
                .await?
        } else {
            false
        };
        Ok((manifest.summary, manifest.title, first_party))
    }
}

type Assembled = (
    Vec<Value>,
    Vec<Value>,
    Option<Value>,
    Vec<Value>,
    Vec<ConsumerCheck>,
);

/// Turns validated consumer sections into review sections, script sources,
/// picks and connection needs. Every script a flow consumer names must be a
/// file the package's signed manifest lists with the same digest and size.
pub(crate) fn assemble(
    sections: Vec<consumer_v2::Section>,
    candidates: &Candidates,
    connect_ref: &str,
) -> Result<Assembled, HandlerError> {
    assemble_with_wording(sections, candidates, connect_ref, Default::default())
}

fn assemble_with_wording(
    sections: Vec<consumer_v2::Section>,
    candidates: &Candidates,
    connect_ref: &str,
    wording: flow_access::Wording,
) -> Result<Assembled, HandlerError> {
    let mut rows = Vec::new();
    let mut sources = BTreeMap::new();
    let mut picks = None;
    let mut needs = Vec::new();
    let mut checks = Vec::new();
    for mut section in sections {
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
                                "{module} did not name the signed executable of {name}@{version}"
                            ),
                            detail: Some(json!({"module_id":module,"field":"flows",
                                "package":name,"version":version})),
                        });
                    }
                    if source["bytes"].as_u64().expect("validated source length")
                        > consumer_v2::MAX_SCRIPT_BYTES
                    {
                        return Err(HandlerError {
                            code: "review_too_large".into(),
                            message: format!("the script of {name}@{version} exceeds 1 MiB"),
                            detail: Some(json!({"packages":[{"package":name,"version":version}]})),
                        });
                    }
                    flow_access::attach(
                        &mut section.proof,
                        name,
                        verified.record.flow_version,
                        &mut flow,
                        wording,
                    )?;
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
        checks.push(section.proof);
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
    Ok((rows, sources.into_values().collect(), picks, needs, checks))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Get {
    review_id: String,
    #[serde(default)]
    accepts: Accepts,
}

fn filter_review_wording(reply: &mut Value, wording: flow_access::Wording) {
    for section in reply
        .get_mut("sections")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        for fact in section
            .get_mut("facts")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(access) = fact.pointer_mut("/flow/update/access") {
                wording.filter(access);
            }
        }
    }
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
        let admission = self.admission_for(key);
        if method == PREPARE
            && params["change"]["update"].is_array()
            && !(matches!(admission.principal, Some(subc_protocol::Principal::Direct))
                && admission.is_unscoped_local())
        {
            return Err(local_update_only());
        }
        let peer = admit(&admission)?;
        match method {
            PREPARE => Box::pin(self.review_prepare(params, received)).await,
            GET => {
                let Get { review_id, accepts } =
                    serde_json::from_value(params).map_err(invalid_params)?;
                let review = self.stored_review(&review_id, received).await?;
                check_review_route(&review, peer.is_some())?;
                check_shown_by(&review, &accepts)?;
                let mut reply = review.reply();
                filter_review_wording(
                    &mut reply,
                    flow_access::Wording::from_accepts(|f| accepts.lists(f)),
                );
                if !accepts.lists(PACKAGE_CHANGELOG) {
                    changelog::strip(&mut reply);
                }
                encode_result(reply)
            }
            SOURCE => self.review_source(params, peer.is_some(), received).await,
            COMPARE => self.review_compare(params, peer.is_some(), received).await,
            PICKED_GRANTS => {
                self.review_picked_grants(params, peer.is_some(), received)
                    .await
            }
            APPLY | APPLY_CHECKED => {
                let checked = method == APPLY_CHECKED;
                Box::pin(self.review_apply(params, key, peer, received, checked))
                    .await
                    .map_err(|mut error| {
                        if checked && error.code == "review_changed" {
                            if let Some(detail) = &mut error.detail {
                                changelog::strip(detail);
                            }
                        }
                        error
                    })
            }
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
            accepts,
        } = serde_json::from_value(params).map_err(invalid_params)?;
        if review != "v2" {
            return Err(HandlerError::new("invalid_params", "review must be \"v2\""));
        }
        let deadline = received + super::BUDGET;
        let binding = Binding::default();
        let now = (self.clock)();
        let work = self.install_work().without_trust_writes();
        // A replacement keeps the connection reference the app may already
        // have used for a Connect button.
        let connect_ref = match &replaces {
            Some(old) => {
                let id = old.clone();
                let clock = self.clock;
                let old = work
                    .db_until(deadline, "check pending review replacement", move |store| {
                        Ok(store.catalog_review_v2_for_replacement(&id, clock())?)
                    })
                    .await?;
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
        let stored = timeout_at(deadline, async {
            match &change {
                ReviewChange::ApproveHere(_) => {
                    let mut built = work
                        .build_approval_review(&change, &binding, &connect_ref, deadline, None)
                        .await?;
                    if accepts.lists(PACKAGE_CHANGELOG) {
                        built.internal["accepts"] = json!([PACKAGE_CHANGELOG]);
                    }
                    built.store(&change, &binding, None, now)
                }
                _ => work
                    .build_review_with(
                        &change,
                        &binding,
                        CheckOptions {
                            card_words: false,
                            connect_ref: &connect_ref,
                            require_known_kinds: false,
                            picks: accepts.picks(),
                            wording: flow_access::Wording::from_accepts(|f| accepts.lists(f)),
                            changelog: accepts.lists(PACKAGE_CHANGELOG),
                        },
                        now,
                        deadline,
                    )
                    .await?
                    .built
                    .store(&change, &binding, None, now),
            }
        })
        .await
        .map_err(|_| crate::catalog_sql::expired(PREPARE))??;
        let saved = stored.clone();
        let clock = self.clock;
        work.db_until(deadline, "save install review", move |store| {
            Ok(store.catalog_review_v2_save(&saved, replaces.as_deref(), None, clock)?)
        })
        .await?;
        encode_result(stored.reply())
    }

    async fn review_source(
        &self,
        params: Value,
        paired: bool,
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
        check_review_route(&review, paired)?;
        review.check_current((self.clock)())?;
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
        let clock = self.clock;
        let bytes = self
            .install_work()
            .db_until(
                received + super::BUDGET,
                "read review source",
                move |store| {
                    store
                        .catalog_review_v2(&read.review_id)?
                        .ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?
                        .check_current(clock())?;
                    // `read_verified` hashes the whole archive before returning it.
                    let archive = entorhinal_core::catalog_blob::read_verified(
                        store.store_folder(),
                        &archive,
                    )
                    .map_err(|_| mismatch())?;
                    let members = super::update::read(&archive).map_err(|_| mismatch())?;
                    let bytes = members.get(member.as_str()).ok_or_else(mismatch)?;
                    if bytes.len() as u64 > consumer_v2::MAX_SCRIPT_BYTES
                        || sha256_hex(bytes) != expected
                    {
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
        paired: bool,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let read: CompareRead = serde_json::from_value(params).map_err(invalid_params)?;
        let review = self.stored_review(&read.review_id, received).await?;
        check_review_route(&review, paired)?;
        review.check_current((self.clock)())?;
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
        let mut users = review.body["update"]["used_by"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let stored_total = review.body["update"]["used_by_total"]
            .as_u64()
            .and_then(|total| usize::try_from(total).ok())
            .unwrap_or(users.len());
        let total = if let Some(totals) = review.internal.get("uses_by_package") {
            users.retain(|row| row["package"] == read.package.as_str());
            totals[&read.package]
                .as_u64()
                .and_then(|total| usize::try_from(total).ok())
                .unwrap_or_default()
        } else {
            stored_total
        };
        let uses = entorhinal_core::catalog_use::UseSummary {
            users,
            total,
            digest: review.internal["used_by_digest"]
                .as_str()
                .unwrap_or_default()
                .into(),
            by_package: BTreeMap::new(),
        };
        let cap = super::update::MAX_REPLY;
        #[cfg(test)]
        let cap = self.install_update_reply_limit.unwrap_or(cap);
        let clock = self.clock;
        self.install_work()
            .db_until(
                received + super::BUDGET,
                "compare reviewed packages",
                move |store| {
                    store
                        .catalog_review_v2(&read.review_id)?
                        .ok_or_else(entorhinal_core::catalog_review_v2::review_unknown)?
                        .check_current(clock())?;
                    let read = |digest: &str| {
                        entorhinal_core::catalog_blob::read_verified(store.store_folder(), digest)
                            .map_err(|error| HandlerError::new(error.code, error.message))
                    };
                    let (before, after) = (read(&from)?, read(&to)?);
                    super::update::Comparison::new(
                        &super::update::read(&before)?,
                        &super::update::read(&after)?,
                        uses,
                    )?
                    .reply_for_review(cap)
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
        let clock = self.clock;
        let attempt = self
            .install_work()
            .db_until(
                received + super::BUDGET,
                "read review attempt",
                move |store| {
                    let now = clock();
                    let attempt = match (status.request_key, status.review_id) {
                        (Some(key), None) => store.catalog_review_v2_attempt(&key, now)?,
                        (None, Some(id)) => store.catalog_review_v2_attempt_for_review(&id, now)?,
                        _ => {
                            return Err(HandlerError::new(
                                "invalid_params",
                                "send exactly one of request_key or review_id",
                            ))
                        }
                    };
                    attempt
                        .map(|attempt| apply::recover_attempt(&store, attempt, now, false))
                        .transpose()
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
        card_words: bool,
        deadline: Instant,
    ) -> Result<(String, super::Proposal, crate::consent_words::Consumers), HandlerError> {
        let change = ReviewChange::Add(add);
        let binding = Binding {
            requested_by: Some(agent.to_owned()),
            hire: None,
        };
        let now = (self.clock)();
        let work = self.install_work().without_trust_writes();
        let options = CheckOptions {
            connect_ref,
            card_words,
            require_known_kinds: false,
            picks: Default::default(),
            wording: Default::default(),
            changelog: false,
        };
        let UpdateReview {
            built, card_words, ..
        } = timeout_at(
            deadline,
            work.build_review_with(&change, &binding, options, now, deadline),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("prepare install review"))??;
        let stored = built.store(&change, &binding, None, now)?;
        check_complete(&stored)?;
        let id = stored.id.clone();
        let clock = self.clock;
        work.db_until(deadline, "save install review", move |store| {
            Ok(store.catalog_review_v2_save(&stored, None, None, clock)?)
        })
        .await?;
        Ok((id, built.proposal, card_words))
    }

    /// The re-checks `catalog.review_apply` runs, for an approved card: the
    /// review must be current and still prepare to the same digest.
    pub(crate) async fn recheck_tool_review(
        &self,
        id: &str,
        agent: &str,
        edit: &Change,
        deadline: Instant,
    ) -> Result<super::Proposal, HandlerError> {
        let review = self.stored_review(id, Instant::now()).await?;
        if review.requested_by.as_deref() != Some(agent) || review.hire_key.is_some() {
            return Err(HandlerError::new(
                "invalid_request",
                "the review is not bound to this install card",
            ));
        }
        let key = edit.request_key.clone();
        let saved = self
            .install_work()
            .db_until(deadline, "read authorized card write", move |store| {
                Ok(store.hub_install_continuation(&key)?)
            })
            .await?;
        if let Some(saved) = saved.filter(|saved| {
            saved
                .review_fence
                .as_ref()
                .is_some_and(|fence| fence.id == id && fence.digest == review.digest)
        }) {
            return serde_json::from_value(saved.install_replan.ok_or_else(|| {
                HandlerError::new("consent_lost", "authorized card write has no install plan")
            })?)
            .map_err(invalid_params);
        }
        review.check_current((self.clock)())?;
        let change: ReviewChange = serde_json::from_value(review.body["change"].clone())
            .map_err(|_| HandlerError::new("consent_lost", "stored review has no change"))?;
        let binding = Binding {
            requested_by: review.requested_by.clone(),
            hire: None,
        };
        let mut proposal = self
            .recheck(&review, &change, &binding, deadline, None)
            .await?
            .built
            .proposal;
        proposal.review_fence = Some(entorhinal_core::catalog_review_v2::ReviewFence {
            id: review.id,
            digest: review.digest,
            attempt_key: None,
            grant_ids: vec![],
        });
        Ok(proposal)
    }
}
