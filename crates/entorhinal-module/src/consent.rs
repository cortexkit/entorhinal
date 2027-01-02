//! Consent acquisition and read-only recovery, separate from authorized writes.
//!
//! A decision is returned to the tool executor, which commits the mutation (or
//! refusal), audit and terminal request together. Feed capture never executes it.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, Weak},
};

use cortexkit_role_tool_provider::catalog::composition_digest;
use entorhinal_core::{
    agent::{
        consent::{
            CardPolicy, ConsentRequest, GrantContainer, RecordedPicks, RecordedSettlement,
            RequestIdentity, RequestState,
        },
        AgentMutationError,
    },
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::scope::ScopeStamp;
use tokio::time::{timeout_at, Instant};

use crate::consent_client::{
    bounded_call, ConsentConnector, ConsentError, ConsentRoute, Owner, AWAIT_MS,
};

pub(super) const CARD_LIFETIME_MS: i64 = 600_000;
pub(super) const AMBIGUOUS_LIFETIME_MS: i64 = 660_000;
pub(super) const RETENTION_MS: i64 = 86_400_000;
/// Small backward clock-step grace so a routine NTP adjustment does not reject
/// a just-settled card, while a settlement dated far in the future cannot stay
/// fresh past `RETENTION_MS` after a clock correction.
const CLOCK_SKEW_GRACE_MS: i64 = 60_000;

/// The handler's store slot, held weakly while a consent card is waiting.
/// A card wait can last minutes, and a strong handle kept across it would hold
/// the SQLite file open after the module closes its store. Each SQL job
/// upgrades the slot for that job alone.
pub(super) type StoreSlot = Weak<Mutex<Option<RegistryStore>>>;

/// The open store for one SQL job, or `store_unavailable` when the module has
/// closed it since the wait began, in which case the job writes nothing.
pub(super) fn open_store(slot: &StoreSlot) -> Result<RegistryStore, AgentMutationError> {
    slot.upgrade()
        .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).clone())
        .ok_or_else(|| domain_error("store_unavailable", "the store was closed during consent"))
}

fn domain_error(code: &str, message: &str) -> AgentMutationError {
    AgentMutationError {
        code: code.into(),
        message: message.into(),
        detail: None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub agent_id: String,
    pub tool: String,
    pub request_key: String,
    pub args_digest: String,
}

impl Binding {
    pub fn for_request(row: &ConsentRequest) -> Self {
        Self {
            agent_id: row.identity.agent_id.clone(),
            tool: row.identity.tool.clone(),
            request_key: row.identity.request_key.clone(),
            args_digest: row.args_digest.clone(),
        }
    }
    fn identity(&self) -> RequestIdentity {
        RequestIdentity {
            agent_id: self.agent_id.clone(),
            tool: self.tool.clone(),
            request_key: self.request_key.clone(),
        }
    }
}

/// Canonicalize the tuple as a JSON array, not a delimiter-joined string: keys
/// may contain any printable ASCII, including whichever delimiter was chosen.
pub(super) fn external_key(key: &RequestIdentity) -> String {
    let digest = composition_digest(&json!([key.agent_id, key.tool, key.request_key]))
        .expect("this function constructs only JSON strings, which have a canonical encoding");
    format!("ent1:{digest}")
}

pub(super) struct CardContext {
    pub caller_label: String,
    pub target_kind: String,
    pub target_label: String,
    pub target_scope: Value,
    pub approves_folder: bool,
    pub applies_to_every_computer: bool,
    pub everyday: bool,
    pub words: bool,
    pub consumer_words: crate::consent_words::Consumers,
    /// What the Catalog calls the kind of a new project, such as "Software".
    /// Without it the card shows the kind's identifier.
    pub kind_title: Option<String>,
    pub policy: CardPolicy,
}

#[cfg(test)]
pub(super) fn render_card(
    row: &ConsentRequest,
    context: &CardContext,
) -> Result<Value, AgentMutationError> {
    Ok(render_filing(row, context)?.english)
}

pub(super) fn render_filing(
    row: &ConsentRequest,
    context: &CardContext,
) -> Result<crate::consent_words::Filing, AgentMutationError> {
    use crate::consent_words::{CardText, Filing};
    let (caller, target) = (&context.caller_label, &context.target_label);
    let (action, prompt, title_code, prompt_code) = match row.identity.tool.as_str() {
        "projects_create_workspace" => (
            "create workspace",
            format!("{caller} wants to create the workspace \"{target}\"."),
            "create_workspace_title",
            "create_workspace_prompt",
        ),
        "projects_register" => (
            "add project",
            format!("{caller} wants to add the project \"{target}\"."),
            "register_project_title",
            "register_project_prompt",
        ),
        "catalog_install" if context.target_scope["operation"] == "install" => (
            "install",
            format!("{caller} wants to install {target}."),
            "install_packages_title",
            "install_packages_prompt",
        ),
        _ => {
            return Err(domain_error(
                "invalid_request",
                "this action has no consent card",
            ))
        }
    };
    let approve = if context.policy == CardPolicy::PublisherCheck {
        CardText::literal(
            "Install and trust this publisher once",
            "trust_publisher_for_install",
        )
    } else {
        CardText::literal("Allow once", "approve_once")
    };
    let mut options = vec![json!({"id":"approve_once", "label":approve.english, "effect":"grant"})];
    let mut option_words = json!({"approve_once":{"label":approve.words}});
    if context.policy == CardPolicy::Standard && row.identity.tool == "projects_register" {
        let always = CardText::literal(
            "Always allow new projects in this workspace",
            "always_approve_for_workspace",
        );
        options.push(
            json!({"id":"approve_always_workspace", "label":always.english, "effect":"grant"}),
        );
        option_words["approve_always_workspace"] = json!({"label":always.words});
    }
    let deny = CardText::literal("Don't allow", "deny");
    options.push(json!({"id":"deny", "label":deny.english, "effect":"decline"}));
    option_words["deny"] = json!({"label":deny.words});
    let key = external_key(&row.identity);
    let values = json!({"caller":caller,"target":target});
    let title = CardText::phrase(
        format!("{caller}: {action} {target}"),
        title_code,
        values.clone(),
    );
    let mut prompt = CardText::phrase(prompt, prompt_code, values);
    if context.policy == CardPolicy::PublisherCheck {
        let check = if context.target_scope["fleet"] == true {
            CardText::literal(
                "If you allow it, this computer also trusts the outside publishers named here, for this installation only.",
                "approve_outside_publishers_here",
            )
        } else {
            CardText::literal(
                "It includes packages from an outside publisher that you haven't approved yet.",
                "install_has_unapproved_publisher",
            )
        };
        prompt = CardText::join("sentences", " ", vec![prompt, check]);
    }
    if row.identity.tool == "projects_register" && context.approves_folder {
        let folder = CardText::literal(
            "All Fonsos on this computer may then use the project's folder.",
            "approve_project_folder_here",
        );
        prompt = CardText::join("sentences", " ", vec![prompt, folder]);
    }
    let mut complete = context.words && title.valid() && prompt.valid();
    let mut words = json!({"title":title.words,"prompt":prompt.words,"target":{"label":"as_written"},"options":option_words});
    let mut fact_words = Vec::new();
    let mut card = json!({
        "kind":"consent",
        "title":title.english,
        "prompt":prompt.english,
        "target":{"kind":context.target_kind, "label":context.target_label},
        "urgency":"high", "options":options, "default":"deny", "on_expiry":"deny",
        "material_damage":false, "late_execution":"notify_only", "expires_in_ms":CARD_LIFETIME_MS,
        "scope":{"action":row.identity.tool, "target":context.target_scope},
        "dedup_key":key, "requester_ref":key, "binding":Binding::for_request(row),
    });
    if context.applies_to_every_computer {
        card["applies_to"] = json!("every_computer");
    }
    if context.everyday {
        card["everyday"] = json!(true);
    }
    if context.policy.requires_presence() {
        card["require_presence"] = json!(true);
    }
    if row.identity.tool == "projects_register" {
        if let Some(domain) = context.target_scope["domain"].as_str() {
            let label = CardText::literal("Kind of project", "project_kind");
            let domain = context.kind_title.as_deref().unwrap_or(domain);
            card["facts"] = json!([{"label":label.english,"value":domain}]);
            if !domain.is_empty() {
                fact_words.push(json!({"label":label.words,"value":"as_written"}));
            } else {
                fact_words.push(json!({"label":label.words}));
            }
        }
    }
    if row.identity.tool == "catalog_install" {
        let checks: Vec<entorhinal_core::catalog_agent::ConsumerCheck> =
            serde_json::from_value(context.target_scope["target"]["prepared"]["checks"].clone())
                .map_err(|_| {
                    domain_error("consumer_contract_violation", "missing human card sections")
                })?;
        card["facts"] = entorhinal_core::catalog_agent::catalog_facts(&checks)?;
        let mut in_order: Vec<_> = checks.iter().collect();
        in_order.sort_by_key(|check| &check.module_id);
        for (index, check) in in_order.into_iter().enumerate() {
            let Some(label) = crate::consent_words::catalog_label(check) else {
                complete = false;
                continue;
            };
            complete &= label.valid();
            card["facts"][index]["label"] = json!(label.english);
            if let Some(consumer) = context.consumer_words.get(&check.module_id) {
                fact_words.push(json!({"label":label.words,"value":consumer.section}));
            } else {
                complete = false;
            }
        }
        let packages = &context.target_scope["target"]["prepared"]["packages"];
        let named = context.policy == CardPolicy::PublisherCheck
            || packages
                .as_array()
                .is_some_and(|p| p.iter().any(|p| p["source"] == "github"));
        if named {
            let packages: Vec<entorhinal_core::catalog_agent::PreparedPackage> =
                serde_json::from_value(packages.clone()).map_err(|_| {
                    domain_error("invalid_request", "invalid package pins on consent card")
                })?;
            let facts = card["facts"]
                .as_array_mut()
                .expect("catalog facts are an array");
            if context.policy == CardPolicy::PublisherCheck {
                let publishers = crate::consent_words::outside_publishers(&packages);
                if publishers.is_empty() {
                    return Err(domain_error(
                        "invalid_request",
                        "the card asks to trust a publisher that it can't name",
                    ));
                }
                // Who is to be trusted comes before what the package can do.
                for (index, value) in publishers.into_iter().enumerate() {
                    let label = CardText::literal("Outside publisher", "outside_publisher");
                    facts.insert(index, json!({"label":label.english,"value":value}));
                    fact_words.insert(index, json!({"label":label.words,"value":"as_written"}));
                }
            }
            for (label, value) in crate::consent_words::github_facts(&packages) {
                complete &= value.valid();
                facts.push(json!({"label":label.english,"value":value.english}));
                fact_words.push(json!({"label":label.words,"value":value.words}));
            }
        }
        add_catalog_picks(&mut card, &checks);
        if let Some(check) = checks.iter().find(|check| check.picks.is_some()) {
            if let Some(consumer) = context.consumer_words.get(&check.module_id) {
                words["picks"] = json!(consumer.picks);
            } else {
                complete = false;
            }
        }
    }
    if row.identity.tool == "catalog_install" {
        check_catalog_card_size(&card)?;
    }
    if !fact_words.is_empty() {
        words["facts"] = json!(fact_words);
    }
    Ok(Filing {
        english: card,
        words: complete.then_some(words),
    })
}

pub(super) const CARD_PICKS_CAPABILITY: &str = "consent-card-picks/v1";
pub(super) const CARD_APPLIES_TO_CAPABILITY: &str = "card-applies-to/v1";
pub(super) const CARD_CHECK_SETTING_CAPABILITY: &str = "card-check-setting/v1";

fn add_catalog_picks(card: &mut Value, checks: &[entorhinal_core::catalog_agent::ConsumerCheck]) {
    let Some(picks) = checks.iter().find_map(|check| check.picks.as_ref()) else {
        return;
    };
    card["card_picks"] = picks.card_picks.clone();
    // Cingulate's card decoder refuses section members it does not know, and a
    // review v2 section may carry an explanatory `note` and a `preselected`
    // list of the options an app ticks at first. The label still asks the
    // question, and `picks_digest` keeps covering the consumer's picks.
    for section in card["card_picks"]["sections"]
        .as_array_mut()
        .into_iter()
        .flatten()
    {
        if let Some(section) = section.as_object_mut() {
            section.remove("note");
            section.remove("preselected");
            let grant = section["key"]
                .as_str()
                .and_then(|key| picks.section_grants.get(key));
            if let Some(grant) = grant {
                section.insert("grant".into(), grant.clone());
            }
        }
    }
    card["picks_digest"] = json!(picks.picks_digest);
    card["require_presence"] = json!(true);
    // The full checked plan is kept locally; the card needs only one copy of
    // the picks, in the fields that the answering UI receives.
    if let Some(checks) = card["scope"]["target"]["target"]["prepared"]["checks"].as_array_mut() {
        for check in checks {
            if let Some(check) = check.as_object_mut() {
                check.remove("picks");
            }
        }
    }
}

/// Shortens the card's lifetime so that nobody can sign a permission after its
/// `deliver_until_ms`, when no computer accepts it any more. Returns whether
/// any time to answer is left.
fn bound_card_lifetime(card: &mut Value, now: i64) -> bool {
    let earliest = card["card_picks"]["sections"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|section| section["grant"]["deliver_until_ms"].as_i64())
        .min();
    let Some(earliest) = earliest else {
        return true;
    };
    let left = earliest.saturating_sub(now).min(CARD_LIFETIME_MS);
    card["expires_in_ms"] = json!(left);
    left > 0
}

pub(super) const CATALOG_CARD_MAX_BYTES: usize = 1_310_720;
pub(super) fn check_catalog_card_size(card: &Value) -> Result<(), AgentMutationError> {
    // Cingulate's generic decoder (crates/cingulate-decode/src/lib.rs) requires
    // nonblank facts but has no per-field limits. ck-cingulate/src/lib.rs:647
    // limits the entire method/params envelope to 1,310,720 bytes.
    let bytes = crate::consent_client::request_bytes("consent.request", card)
        .map_err(|_| domain_error("card_too_large", "card cannot be encoded"))?;
    if bytes.len() > CATALOG_CARD_MAX_BYTES {
        return Err(domain_error(
            "card_too_large",
            "composite consent request exceeds Cingulate's envelope limit",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ConsentDecision {
    Approved(RecordedSettlement),
    Refused(&'static str),
    Pending(Option<String>),
    Replay(Value),
}

// The lease spans the executor's terminal commit, not just its Cingulate wait.
// Releasing it earlier would let a concurrent retry consume the same answer.
type RequestSlot = (String, String, String);
#[derive(Default)]
pub(super) struct ConsentCoordinator {
    active: Arc<Mutex<HashSet<RequestSlot>>>,
}

pub(super) struct ConsentAttempt {
    pub decision: ConsentDecision,
    _lease: Option<RequestLease>,
}
pub(super) struct RequestLease {
    active: Arc<Mutex<HashSet<RequestSlot>>>,
    key: RequestSlot,
}
impl Drop for RequestLease {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

pub(super) struct ConsentCall<'a> {
    pub store: StoreSlot,
    pub connector: &'a dyn ConsentConnector,
    pub stamp: &'a ScopeStamp,
    pub deadline: Instant,
    pub now_ms: &'a (dyn Fn() -> i64 + Send + Sync),
}

impl ConsentCoordinator {
    pub fn try_lease(&self, identity: &RequestIdentity) -> Option<RequestLease> {
        let key = (
            identity.agent_id.clone(),
            identity.tool.clone(),
            identity.request_key.clone(),
        );
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        active.insert(key.clone()).then(|| RequestLease {
            active: self.active.clone(),
            key,
        })
    }

    pub async fn obtain_leased(
        &self,
        call: ConsentCall<'_>,
        row: &ConsentRequest,
        context: &CardContext,
        plan: Option<&entorhinal_core::agent::consent::ConsentWrite>,
        lease: RequestLease,
    ) -> Result<ConsentAttempt, AgentMutationError> {
        let card = render_filing(row, context)?;
        let saved_row = row.clone();
        let plan = plan.cloned();
        let (saved, inserted) = sql(&call.store, call.deadline, move |store| {
            store.consent_transaction(|tx| {
                let row = &saved_row;
                let inserted = tx.request(&row.identity)?.is_none();
                let saved = tx.begin_request(row)?;
                if let Some(plan) = &plan {
                    tx.save_write_plan(&row.identity, plan)?;
                }
                Ok((saved, inserted))
            })
        })
        .await?;
        let decision = match resolve(&call, &saved, card, inserted).await? {
            ConsentDecision::Approved(answer)
                if context.policy != CardPolicy::Standard
                    && answer.choice.as_deref() != Some("approve_once") =>
            {
                ConsentDecision::Refused("invalid_reply")
            }
            ConsentDecision::Approved(answer)
                if context.policy.requires_presence()
                    && answer.picks.as_ref().and_then(|p| p.presence.as_deref())
                        != Some("verified") =>
            {
                ConsentDecision::Refused("presence_required")
            }
            decision => decision,
        };
        Ok(ConsentAttempt {
            decision,
            _lease: Some(lease),
        })
    }
    /// Call only after caller, key, target and cap validation. The supplied row
    /// describes that validated target; stamp identity comes from route admission.
    pub async fn obtain(
        &self,
        call: ConsentCall<'_>,
        row: &ConsentRequest,
        context: &CardContext,
    ) -> Result<ConsentAttempt, AgentMutationError> {
        row.identity.validate()?;
        let owner = Owner::from_stamp(call.stamp)
            .map_err(|_| domain_error("caller_forbidden", "invalid scope epoch"))?;
        if call.stamp.attributes.agent_id.as_deref() != Some(row.identity.agent_id.as_str())
            || row.scope_ref != owner.scope_ref
            || row.scope_epoch != owner.epoch
        {
            return Err(domain_error(
                "caller_forbidden",
                "request must use the stamped caller and scope",
            ));
        }
        let saved = open_store(&call.store)?.consent_request(&row.identity)?;
        if saved
            .as_ref()
            .is_some_and(|saved| saved.args_digest != row.args_digest)
        {
            return Err(domain_error(
                "request_key_conflict",
                "request key has different arguments",
            ));
        }
        let lease = self.try_lease(&row.identity);
        if lease.is_none() {
            return Ok(ConsentAttempt {
                decision: ConsentDecision::Pending(saved.and_then(|saved| saved.elicitation_id)),
                _lease: None,
            });
        }
        self.obtain_leased(
            call,
            row,
            context,
            None,
            lease.expect("this function returned above if no lease was acquired"),
        )
        .await
    }
}

fn recorded_decision(row: &ConsentRequest, now: i64) -> Option<ConsentDecision> {
    let answer = row.settlement.as_ref()?;
    let age = now.saturating_sub(answer.settled_at_ms);
    if age >= RETENTION_MS {
        return Some(ConsentDecision::Refused("consent_lost"));
    }
    Some(match (answer.state.as_ref(), answer.choice.as_deref()) {
        ("answered", Some("approve_once")) => {
            if age < -CLOCK_SKEW_GRACE_MS {
                return Some(ConsentDecision::Refused("consent_lost"));
            }
            ConsentDecision::Approved(answer.clone())
        }
        ("answered", Some("approve_always_workspace" | "approve_always_publisher")) => {
            if age < -CLOCK_SKEW_GRACE_MS {
                return Some(ConsentDecision::Refused("consent_lost"));
            }
            // The executor checks the approval against the saved action's grant
            // class and scope. A mismatch commits a terminal
            // refusal instead of a write or a broader standing permission.
            ConsentDecision::Approved(answer.clone())
        }
        ("answered", Some("deny")) => ConsentDecision::Refused("consent_declined"),
        ("expired", _) => ConsentDecision::Refused("consent_expired"),
        _ => ConsentDecision::Refused("consent_lost"),
    })
}

async fn resolve(
    call: &ConsentCall<'_>,
    row: &ConsentRequest,
    card: crate::consent_words::Filing,
    inserted: bool,
) -> Result<ConsentDecision, AgentMutationError> {
    if row.state != RequestState::Awaiting {
        return row
            .outcome
            .clone()
            .map(ConsentDecision::Replay)
            .ok_or_else(|| domain_error("consent_lost", "terminal request has no outcome"));
    }
    let owner = Owner::from_stamp(call.stamp)
        .map_err(|_| domain_error("caller_forbidden", "invalid scope epoch"))?;
    if row.scope_ref != owner.scope_ref || row.scope_epoch != owner.epoch {
        return Ok(ConsentDecision::Refused("consent_lost"));
    }
    if let Some(decision) = recorded_decision(row, (call.now_ms)()) {
        return Ok(decision);
    }
    let route = match timeout_at(
        call.deadline,
        call.connector.open(call.stamp, call.deadline),
    )
    .await
    {
        Ok(Ok(route)) => route,
        _ if inserted => {
            let identity = row.identity.clone();
            sql(&call.store, call.deadline, move |store| {
                store.consent_transaction(|tx| tx.delete_awaiting(&identity))
            })
            .await?;
            return Ok(ConsentDecision::Refused("consent_unavailable"));
        }
        _ => return Ok(unresolved(row, (call.now_ms)())),
    };
    let result = resolve_on_route(call, row, card, inserted, route.as_ref(), &owner).await;
    // Closing the consent route does not change its resolved decision, and uses
    // the tool call's remaining deadline so cleanup cannot prolong the call.
    let _ = timeout_at(call.deadline, route.close()).await;
    result
}

/// The answer for a request whose card is unknown or still open: it stays
/// pending, unless Cingulate never returned a card id and the request is too
/// old for one to arrive. A clock that was set back can leave the creation time
/// in the future. Counting the distance both ways still ends such a request,
/// while a small correction does not end one whose card may yet be answered.
fn unresolved(row: &ConsentRequest, now: i64) -> ConsentDecision {
    if row.elicitation_id.is_none()
        && now.abs_diff(row.created_at_ms) >= AMBIGUOUS_LIFETIME_MS.unsigned_abs()
    {
        ConsentDecision::Refused("consent_lost")
    } else {
        ConsentDecision::Pending(row.elicitation_id.clone())
    }
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static AFTER_ELICITATION_COMMIT: std::cell::RefCell<Option<Box<dyn FnOnce() + Send>>>;
}

pub(super) async fn file_card(
    route: &dyn ConsentRoute,
    card: crate::consent_words::Filing,
    deadline: Instant,
) -> Result<Value, ConsentError> {
    if let Some(localized) = card.localized() {
        match bounded_call(route, "consent.request", localized, deadline).await {
            // A refusal leaves no card. A cancellation or unknown outcome can
            // leave a real card, so never try another body in those cases.
            Err(ConsentError::Refused(code)) if code != "cancelled" => (),
            result => return result,
        }
    }
    bounded_call(route, "consent.request", card.english, deadline).await
}

async fn resolve_on_route(
    call: &ConsentCall<'_>,
    row: &ConsentRequest,
    mut card: crate::consent_words::Filing,
    inserted: bool,
    route: &dyn ConsentRoute,
    owner: &Owner,
) -> Result<ConsentDecision, AgentMutationError> {
    let mut current = row.clone();
    if inserted {
        if !bound_card_lifetime(&mut card.english, (call.now_ms)()) {
            // Forget the unsent card, so that a retry gets a new offer.
            let identity = row.identity.clone();
            sql(&call.store, call.deadline, move |store| {
                store.consent_transaction(|tx| tx.delete_awaiting(&identity))
            })
            .await?;
            return Ok(ConsentDecision::Refused("consent_expired"));
        }
        match file_card(route, card, call.deadline).await {
            Ok(reply) => {
                let Some(id) = reply
                    .get("elicitation_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                else {
                    return Ok(unresolved(row, (call.now_ms)()));
                };
                let identity = row.identity.clone();
                let saved_id = id.to_owned();
                #[cfg(test)]
                let after_commit = AFTER_ELICITATION_COMMIT
                    .try_with(|hook| hook.borrow_mut().take())
                    .ok()
                    .flatten();
                sql(&call.store, call.deadline, move |store| {
                    store.consent_transaction(|tx| tx.set_elicitation(&identity, &saved_id))?;
                    // The row is visible, but the SQL worker still owns its store clone.
                    #[cfg(test)]
                    if let Some(after_commit) = after_commit {
                        after_commit();
                    }
                    Ok(())
                })
                .await?;
                current.elicitation_id = Some(id.to_owned());
            }
            Err(ConsentError::Refused(code)) if code != "cancelled" => {
                let identity = row.identity.clone();
                sql(&call.store, call.deadline, move |store| {
                    store.consent_transaction(|tx| tx.delete_awaiting(&identity))
                })
                .await?;
                return Ok(ConsentDecision::Refused("consent_unavailable"));
            }
            // A cancelled or unreadable reply may arrive after Cingulate recorded
            // the card. Resending could create a second card after the first was answered.
            Err(_) => return Ok(unresolved(row, (call.now_ms)())),
        }
    }
    let Some(id) = current.elicitation_id.as_deref() else {
        let capture = capture_feed(&call.store, route, owner, call.deadline).await;
        if !capture.complete {
            return Ok(unresolved(row, (call.now_ms)()));
        }
        let identity = row.identity.clone();
        let saved = sql(&call.store, call.deadline, move |store| {
            store.consent_request(&identity)
        })
        .await?
        .ok_or_else(|| {
            domain_error(
                "consent_lost",
                "awaiting request disappeared during feed capture",
            )
        })?;
        return Ok(recorded_decision(&saved, (call.now_ms)())
            .unwrap_or_else(|| unresolved(&saved, (call.now_ms)())));
    };
    if !inserted {
        match bounded_call(
            route,
            "consent.get",
            json!({"elicitation_id":id}),
            call.deadline,
        )
        .await
        {
            Ok(record) => match inspect_record_wait(call, &current, &record).await? {
                RecordDecision::Settled(decision) => return Ok(decision),
                RecordDecision::Mismatch => {
                    return Ok(ConsentDecision::Pending(Some(id.to_owned())))
                }
                RecordDecision::Pending => {}
            },
            Err(ConsentError::Refused(code))
                if code == "elicitation_not_found" || code == "elicitation_not_owner" =>
            {
                return Ok(ConsentDecision::Refused("consent_lost"))
            }
            Err(_) => return Ok(ConsentDecision::Pending(Some(id.to_owned()))),
        }
    }
    let awaited = bounded_call(
        route,
        "consent.await",
        json!({"elicitation_id":id, "timeout_ms":AWAIT_MS}),
        call.deadline,
    )
    .await;
    if let Ok(record) = awaited {
        match inspect_record_wait(call, &current, &record).await? {
            RecordDecision::Settled(decision) => return Ok(decision),
            RecordDecision::Mismatch => return Ok(ConsentDecision::Pending(Some(id.to_owned()))),
            RecordDecision::Pending => {}
        }
    }
    // Detach a pending consent request before returning the tool call, so an
    // answer cannot execute a write after its caller has left. If an answer races
    // with detach, it still belongs to this call and can be applied before return.
    if let Ok(record) = bounded_call(
        route,
        "consent.detach",
        json!({"elicitation_id":id}),
        call.deadline,
    )
    .await
    {
        if let RecordDecision::Settled(decision) =
            inspect_record_wait(call, &current, &record).await?
        {
            return Ok(decision);
        }
    }
    Ok(ConsentDecision::Pending(Some(id.to_owned())))
}

enum RecordDecision {
    Pending,
    Mismatch,
    Settled(ConsentDecision),
}

fn inspect_record(
    store: &RegistryStore,
    row: &ConsentRequest,
    record: &Value,
    now: i64,
) -> Result<RecordDecision, AgentMutationError> {
    if record.get("binding") != Some(&json!(Binding::for_request(row)))
        || record["elicitation_id"].as_str() != row.elicitation_id.as_deref()
    {
        return Ok(RecordDecision::Mismatch);
    }
    if record["state"] == "pending" {
        return Ok(RecordDecision::Pending);
    }
    let Some(answer) = settlement(record) else {
        if matches!(
            record["state"].as_str(),
            Some("answered" | "expired" | "withdrawn")
        ) {
            // The binding and card ID match this request, but a malformed final
            // answer cannot authorize a write. Finish with refusal rather than
            // repeatedly waiting for a card that has already been resolved.
            return Ok(RecordDecision::Settled(ConsentDecision::Refused(
                "invalid_reply",
            )));
        }
        return Ok(RecordDecision::Mismatch);
    };
    store.consent_transaction(|tx| {
        tx.record_settlement(
            &row.identity,
            &row.args_digest,
            &row.scope_ref,
            row.scope_epoch,
            &answer,
        )
    })?;
    let saved = store
        .consent_request(&row.identity)?
        .ok_or_else(|| domain_error("consent_lost", "request disappeared after settlement"))?;
    Ok(RecordDecision::Settled(
        recorded_decision(&saved, now).unwrap_or(ConsentDecision::Refused("consent_lost")),
    ))
}

fn settlement(record: &Value) -> Option<RecordedSettlement> {
    // Expired retention records keep only card identity, not the request binding
    // or answer. They cannot authorize a write or settle a pending request.
    if record["kind"] != "consent" || !record.get("binding")?.is_object() {
        return None;
    }
    let state = record["state"].as_str()?;
    if !matches!(state, "answered" | "expired" | "withdrawn") {
        return None;
    }
    let picks = ["picks_digest", "presence", "selections"]
        .into_iter()
        .any(|field| record.get(field).is_some())
        .then(|| {
            Box::new(RecordedPicks {
                picks_digest: record["picks_digest"].as_str().map(str::to_owned),
                presence: record["presence"].as_str().map(str::to_owned),
                selections: record.get("selections").cloned(),
            })
        });
    let grant_containers: Vec<GrantContainer> = match record.get("grant_containers") {
        Some(containers) => serde_json::from_value(containers.clone()).ok()?,
        None => vec![],
    };
    Some(RecordedSettlement {
        state: state.into(),
        choice: if state == "answered" {
            Some(record["answered_choice_id"].as_str()?.to_owned())
        } else {
            None
        },
        elicitation_id: record["elicitation_id"].as_str()?.to_owned(),
        settled_at_ms: record["answered_at_ms"].as_i64()?,
        picks,
        grant_containers,
    })
}

#[cfg(test)]
pub(super) fn read_sample_settlement(record: &Value) -> Option<RecordedSettlement> {
    settlement(record)
}

#[derive(Debug)]
pub(super) struct CaptureReport {
    pub cursor: i64,
    pub complete: bool,
}

/// Copy Cingulate's answer feed into local request settlements without applying
/// writes or finishing requests. This is safe before or after the executor's
/// terminal commit. Feed reads and acknowledgements share the tool call deadline;
/// acknowledge only answers already saved, so reconnect cannot lose a decision.
pub(super) async fn capture_feed(
    store: &StoreSlot,
    route: &dyn ConsentRoute,
    owner: &Owner,
    deadline: Instant,
) -> CaptureReport {
    let scope_ref = owner.scope_ref.clone();
    let epoch = owner.epoch;
    let Ok(mut cursor) = sql(store, deadline, move |store| {
        Ok(store.consent_feed_cursor(&scope_ref, epoch)?)
    })
    .await
    else {
        return CaptureReport {
            cursor: 0,
            complete: false,
        };
    };
    loop {
        let page =
            match bounded_call(route, "consent.answers", json!({"since":cursor}), deadline).await {
                Ok(page) => page,
                Err(_) => {
                    return CaptureReport {
                        cursor,
                        complete: false,
                    }
                }
            };
        let Some(records) = page["records"].as_array() else {
            return CaptureReport {
                cursor,
                complete: false,
            };
        };
        let Some(next) = page["cursor"].as_i64().filter(|next| *next >= cursor) else {
            return CaptureReport {
                cursor,
                complete: false,
            };
        };
        let continuation = page.get("continuation");
        if continuation.is_some_and(|value| value.as_i64() != Some(next) || next <= cursor) {
            return CaptureReport {
                cursor,
                complete: false,
            };
        }
        let records = records.clone();
        let owner = owner.clone();
        let commit = sql(store, deadline, move |store| {
            store.consent_transaction(|tx| {
                for record in &records {
                    let Some(answer) = settlement(record) else {
                        continue;
                    };
                    let Ok(binding) = serde_json::from_value::<Binding>(record["binding"].clone())
                    else {
                        continue;
                    };
                    let key = binding.identity();
                    if key.validate().is_err() {
                        continue;
                    }
                    tx.record_settlement(
                        &key,
                        &binding.args_digest,
                        &owner.scope_ref,
                        owner.epoch,
                        &answer,
                    )?;
                }
                tx.save_feed_cursor(&owner.scope_ref, owner.epoch, next)
            })
        })
        .await;
        if commit.is_err() {
            return CaptureReport {
                cursor,
                complete: false,
            };
        }
        cursor = next;
        match bounded_call(route, "consent.ack", json!({"cursor":cursor}), deadline).await {
            Ok(reply) if reply["ok"] == true => {}
            _ => {
                return CaptureReport {
                    cursor,
                    complete: false,
                }
            }
        }
        if continuation.is_none() {
            return CaptureReport {
                cursor,
                complete: true,
            };
        }
    }
}

#[cfg(test)]
#[path = "consent_tests.rs"]
mod tests;

// Keep transactions out of async consent waits, including catalog installation.
async fn sql<T: Send + 'static>(
    store: &StoreSlot,
    deadline: Instant,
    work: impl FnOnce(&RegistryStore) -> Result<T, AgentMutationError> + Send + 'static,
) -> Result<T, AgentMutationError> {
    let store = open_store(store)?;
    crate::catalog_sql::until(deadline, "consent SQL", move || {
        work(&store).map_err(crate::HandlerError::from)
    })
    .await
    .map_err(|error| AgentMutationError {
        // Consent serves hiring tools as well as catalog installs, so its
        // deadline refusal names consent rather than the catalog helper's code.
        code: if error.code == "catalog_timeout" {
            "consent_timeout".into()
        } else {
            error.code
        },
        message: error.message,
        detail: error.detail,
    })
}

async fn inspect_record_wait(
    call: &ConsentCall<'_>,
    row: &ConsentRequest,
    record: &Value,
) -> Result<RecordDecision, AgentMutationError> {
    let row = row.clone();
    let record = record.clone();
    let now = (call.now_ms)();
    sql(&call.store, call.deadline, move |store| {
        inspect_record(store, &row, &record, now)
    })
    .await
}
