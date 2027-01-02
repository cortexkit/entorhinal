//! In-tree Cingulate. A dedup key refreshes only a pending card raised by the
//! same owner; settlements receive positions in one store-wide answer log.
//! Requester references correlate records but are intentionally not unique.

use async_trait::async_trait;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};
use subc_protocol::scope::ScopeStamp;
use tokio::time::Instant;

use crate::{
    consent::{CARD_LIFETIME_MS, RETENTION_MS},
    consent_client::{ConsentConnector, ConsentError, ConsentRoute, Owner},
};
#[path = "consent_decoder.rs"]
pub(crate) mod decoder;

#[derive(Clone)]
pub(crate) enum Effect {
    Refuse(&'static str),
    LoseReply,
    FailBefore,
    Hang,
    SignalAndHang(Arc<tokio::sync::Notify>),
    Answer(&'static str),
    AnswerWithPresence,
    Record(Value),
}
#[derive(Clone, Debug)]
pub(crate) struct Call {
    pub owner: Owner,
    pub method: String,
    pub params: Value,
    pub deadline: Instant,
}
#[derive(Clone)]
struct Card {
    owner: Owner,
    body: Value,
    created: i64,
    expires: i64,
    state: String,
    choice: Option<String>,
    verified_presence: bool,
    selections: Option<Value>,
    grant_containers: Vec<Value>,
    settled: Option<i64>,
    cursor: Option<i64>,
    acked: bool,
    detached: bool,
}
#[derive(Default)]
struct State {
    now: i64,
    takes_card_words: bool,
    next_id: u64,
    cursor: i64,
    cards: BTreeMap<String, Card>,
    scripts: BTreeMap<String, VecDeque<Effect>>,
    calls: Vec<Call>,
    opened: Vec<ScopeStamp>,
    closed: usize,
    page_size: usize,
    /// The first container that arrived for each permission id.
    published: BTreeMap<String, Published>,
}
struct Published {
    payload_digest: Value,
    record_digest: String,
    container: String,
    sent: bool,
}
#[derive(Clone, Default)]
pub(crate) struct FakeCingulate {
    state: Arc<Mutex<State>>,
}

impl FakeCingulate {
    pub fn take_card_words(&self) {
        self.state.lock().unwrap().takes_card_words = true;
    }

    pub fn new() -> Self {
        let fake = Self::default();
        fake.state.lock().unwrap().page_size = 100;
        fake.set_now(1_000);
        fake
    }
    pub fn now(&self) -> i64 {
        self.state.lock().unwrap().now
    }
    pub fn set_now(&self, now: i64) {
        self.state.lock().unwrap().now = now;
    }
    pub fn script(&self, method: &str, effect: Effect) {
        self.state
            .lock()
            .unwrap()
            .scripts
            .entry(method.into())
            .or_default()
            .push_back(effect);
    }
    pub fn calls(&self) -> Vec<Call> {
        self.state.lock().unwrap().calls.clone()
    }
    pub fn routes(&self) -> (Vec<ScopeStamp>, usize) {
        let s = self.state.lock().unwrap();
        (s.opened.clone(), s.closed)
    }
    pub fn page_size(&self, size: usize) {
        self.state.lock().unwrap().page_size = size;
    }
    pub fn answer(&self, id: &str, choice: &str) {
        let mut s = self.state.lock().unwrap();
        assert!(s.cards[id].body["options"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["id"] == choice
                && (o["effect"] == "decline"
                    || (s.cards[id].body.get("card_picks").is_none()
                        && s.cards[id].body["require_presence"] != true))));
        settle(&mut s, id, "answered", Some(choice.into()));
    }
    pub fn answer_picks(
        &self,
        id: &str,
        digest: &str,
        selections: &Value,
        verified_presence: bool,
    ) -> Result<(), &'static str> {
        let mut s = self.state.lock().unwrap();
        sweep(&mut s);
        let card = s.cards.get_mut(id).unwrap();
        if card.state != "pending" || card.body.get("card_picks").is_none() {
            return Err("elicitation_invalid_choice");
        }
        if card.body["picks_digest"] != digest {
            return Err("elicitation_card_changed");
        }
        let sections = card.body["card_picks"]["sections"].as_array().unwrap();
        if selections
            .as_object()
            .is_none_or(|obj| obj.len() != sections.len())
            || sections.iter().any(|section| {
                let key = section["key"].as_str().unwrap();
                selections[key].as_array().is_none_or(|ids| {
                    let mut unique = std::collections::HashSet::new();
                    let count = ids.len() as u64;
                    count < section["min"].as_u64().unwrap()
                        || count > section["max"].as_u64().unwrap()
                        || ids.iter().any(|id| {
                            !id.as_str().is_some_and(|id| unique.insert(id))
                                || !section["options"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .any(|option| &option["id"] == id)
                        })
                })
            })
        {
            return Err("elicitation_pick_invalid");
        }
        if card.body["require_presence"] == true && !verified_presence {
            return Err("elicitation_presence_required");
        }
        card.verified_presence = card.body["require_presence"] == true;
        card.selections = Some(selections.clone());
        settle(&mut s, id, "answered", Some("approve_once".into()));
        Ok(())
    }
    /// Approves a card like `answer_picks`, with the permissions behind the
    /// selections signed by `device`. The real service publishes them itself.
    pub fn answer_picks_signed(
        &self,
        id: &str,
        selections: &Value,
        device: u8,
    ) -> Result<(), &'static str> {
        let body = self.state.lock().unwrap().cards[id].body.clone();
        let containers = sign_picks(&body["card_picks"], selections, device);
        let digest = body["picks_digest"].as_str().unwrap();
        self.answer_picks(id, digest, selections, true)?;
        let mut s = self.state.lock().unwrap();
        s.cards.get_mut(id).unwrap().grant_containers = containers;
        Ok(())
    }
    /// Marks a permission as sent to the other computers.
    pub fn finish_publishing(&self, grant_id: &str) {
        let mut s = self.state.lock().unwrap();
        s.published.get_mut(grant_id).unwrap().sent = true;
    }
    pub fn record(&self, id: &str) -> Value {
        let s = self.state.lock().unwrap();
        project(id, &s.cards[id], false)
    }
    pub fn card_count(&self) -> usize {
        self.state.lock().unwrap().cards.len()
    }
}

/// The `grant_containers` for the selected options of a card's sections. The
/// signature is `device` repeated: nothing in this module verifies it.
pub(crate) fn sign_picks(picks: &Value, selections: &Value, device: u8) -> Vec<Value> {
    use cortexkit_fleet_records::{encode_container, Record, Signer};
    let signer = Signer::Device {
        fingerprint: format!("{device:02x}").repeat(32),
    };
    let mut containers = Vec::new();
    for section in picks["sections"].as_array().unwrap() {
        let Some(grant) = section.get("grant") else {
            continue;
        };
        let key = section["key"].as_str().unwrap();
        let ticked: Vec<_> = selections[key]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap())
            .collect();
        for picked in cingulate_grant::picked(grant, &ticked).unwrap() {
            let record = Record::decode(&picked.record).unwrap();
            let container =
                encode_container(&record, &signer, &[device; 64], Some(&picked.payload)).unwrap();
            containers.push(json!({"grant_id":picked.grant_id,"section":key,
                "container_b64url":URL_SAFE_NO_PAD.encode(container)}));
        }
    }
    containers
}

/// The owner of a route that this module opened for itself.
fn own_route() -> Owner {
    Owner {
        scope_ref: String::new(),
        epoch: 0,
    }
}

fn publish(s: &mut State, params: &Value) -> Result<Value, ConsentError> {
    let invalid = || refused("elicitation_invalid_request");
    let containers = params["containers_b64url"]
        .as_array()
        .filter(|containers| (1..=64).contains(&containers.len()))
        .ok_or_else(invalid)?;
    let mut checked = Vec::new();
    for container in containers {
        let text = container.as_str().ok_or_else(invalid)?;
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid())?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let record = cortexkit_fleet_records::Record::decode(body["record"].to_string().as_bytes())
            .map_err(|_| invalid())?;
        let id = body["record"]["id"].as_str().ok_or_else(invalid)?;
        let payload_digest = &body["record"]["payload_digest"];
        if s.published
            .get(id)
            .is_some_and(|first| first.payload_digest != *payload_digest)
        {
            return Err(refused("elicitation_request_conflict"));
        }
        let record_digest = record.canonical_digest().map_err(|_| invalid())?;
        checked.push((id.to_owned(), text, payload_digest.clone(), record_digest));
    }
    let records: Vec<_> = checked
        .into_iter()
        .map(|(id, text, payload_digest, record_digest)| {
            let first = s.published.entry(id.clone()).or_insert(Published {
                payload_digest,
                record_digest,
                container: text.to_owned(),
                sent: false,
            });
            let mut row = json!({"id":id,"record_digest":first.record_digest,
                "state":if first.sent { "published" } else { "queued" }});
            if first.container != text {
                row["stays_b64url"] = json!(first.container);
            }
            row
        })
        .collect();
    Ok(json!({"records":records}))
}

#[async_trait]
impl ConsentConnector for FakeCingulate {
    async fn open_unscoped(
        &self,
        _deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        Ok(Box::new(FakeRoute {
            fake: self.clone(),
            owner: own_route(),
            closed: std::sync::atomic::AtomicBool::new(false),
        }))
    }
    async fn open(
        &self,
        stamp: &ScopeStamp,
        _deadline: Instant,
    ) -> Result<Box<dyn ConsentRoute>, ConsentError> {
        if !stamp.owner_authorized
            || stamp
                .attributes
                .agent_id
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
        {
            return Err(ConsentError::Refused(
                "elicitation_requester_refused".into(),
            ));
        }
        self.state.lock().unwrap().opened.push(stamp.clone());
        Ok(Box::new(FakeRoute {
            fake: self.clone(),
            owner: Owner::from_stamp(stamp)?,
            closed: std::sync::atomic::AtomicBool::new(false),
        }))
    }
}

struct FakeRoute {
    fake: FakeCingulate,
    owner: Owner,
    closed: std::sync::atomic::AtomicBool,
}
impl FakeRoute {
    fn close_once(&self) {
        if !self.closed.swap(true, std::sync::atomic::Ordering::Relaxed) {
            self.fake.state.lock().unwrap().closed += 1;
        }
    }
}
impl Drop for FakeRoute {
    fn drop(&mut self) {
        self.close_once();
    }
}

#[async_trait]
impl ConsentRoute for FakeRoute {
    async fn close(&self) {
        self.close_once();
    }
    async fn call(
        &self,
        method: &str,
        params: Value,
        deadline: Instant,
    ) -> Result<Value, ConsentError> {
        let effect = {
            let mut s = self.fake.state.lock().unwrap();
            s.calls.push(Call {
                owner: self.owner.clone(),
                method: method.into(),
                params: params.clone(),
                deadline,
            });
            s.scripts.get_mut(method).and_then(VecDeque::pop_front)
        };
        match &effect {
            Some(Effect::Refuse(code)) => return Err(ConsentError::Refused((*code).into())),
            Some(Effect::FailBefore) => return Err(ConsentError::Ambiguous),
            Some(Effect::Hang) => return std::future::pending().await,
            Some(Effect::SignalAndHang(entered)) => {
                entered.notify_one();
                return std::future::pending().await;
            }
            Some(Effect::Record(record)) => return Ok(record.clone()),
            _ => {}
        }
        let mut s = self.fake.state.lock().unwrap();
        sweep(&mut s);
        if let Some(Effect::Answer(choice)) = effect.as_ref() {
            let id = params["elicitation_id"].as_str().unwrap();
            assert!(
                *choice == "deny"
                    || (s.cards[id].body["require_presence"] != true
                        && s.cards[id].body.get("card_picks").is_none())
            );
            settle(&mut s, id, "answered", Some((*choice).into()));
        }
        if matches!(effect, Some(Effect::AnswerWithPresence)) {
            let id = params["elicitation_id"].as_str().unwrap();
            let card = s.cards.get_mut(id).unwrap();
            assert_eq!(card.body["require_presence"], true);
            assert!(card.body.get("card_picks").is_none());
            card.verified_presence = true;
            settle(&mut s, id, "answered", Some("approve_once".into()));
        }
        let result = execute(&mut s, &self.owner, method, params)?;
        if matches!(effect, Some(Effect::LoseReply)) {
            Err(ConsentError::Ambiguous)
        } else {
            Ok(result)
        }
    }
}

fn settle(s: &mut State, id: &str, state: &str, choice: Option<String>) {
    let card = s.cards.get_mut(id).unwrap();
    if card.state != "pending" {
        return;
    }
    s.cursor += 1;
    card.state = state.into();
    card.choice = choice;
    card.settled = Some(s.now);
    card.cursor = Some(s.cursor);
}
fn sweep(s: &mut State) {
    let due = s
        .cards
        .iter()
        .filter(|(_, c)| c.state == "pending" && c.expires <= s.now)
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    for id in due {
        settle(s, &id, "expired", None);
    }
}
fn project(id: &str, c: &Card, detach: bool) -> Value {
    let mut record = c.body.clone();
    let o = record.as_object_mut().unwrap();
    o.insert("elicitation_id".into(), json!(id));
    o.insert("created_at_ms".into(), json!(c.created));
    o.insert("expires_at_ms".into(), json!(c.expires));
    o.insert("state".into(), json!(c.state));
    if let Some(choice) = &c.choice {
        o.insert("answered_choice_id".into(), json!(choice));
    }
    if let Some(time) = c.settled {
        o.insert("answered_at_ms".into(), json!(time));
    }
    if c.verified_presence {
        o.insert("presence".into(), json!("verified"));
    }
    if let Some(selections) = &c.selections {
        o.insert("selections".into(), selections.clone());
    }
    if !c.grant_containers.is_empty() {
        o.insert("grant_containers".into(), json!(c.grant_containers));
    }
    if detach && c.detached {
        o.insert("detached".into(), json!(true));
    }
    record
}
fn comparable(body: &Value) -> Value {
    let mut v = body.clone();
    for key in ["expires_in_ms", "dedup_key", "requester_ref"] {
        v.as_object_mut().unwrap().remove(key);
    }
    v
}
fn refused(code: &str) -> ConsentError {
    ConsentError::Refused(code.into())
}

fn execute(
    s: &mut State,
    owner: &Owner,
    method: &str,
    mut params: Value,
) -> Result<Value, ConsentError> {
    // Cards belong to a caller's scope; permissions come from the module itself.
    if (method == "fleet.record_publish") != (*owner == own_route()) {
        return Err(refused("elicitation_requester_refused"));
    }
    match method {
        "fleet.record_publish" => publish(s, &params),
        "consent.request" => {
            // The English decoder predates card words. Keep them separately
            // for the pending-card comparison and leave requester reads alone.
            let words = if s.takes_card_words {
                params
                    .as_object_mut()
                    .and_then(|params| params.remove("words"))
            } else {
                None
            };
            let mut body = decoder::decode(params).map_err(refused)?;
            if let Some(words) = words {
                body["words"] = words;
            }
            let expires = s.now + body["expires_in_ms"].as_i64().unwrap_or(CARD_LIFETIME_MS);
            let key = body["dedup_key"].as_str();
            let matched = key.and_then(|key| {
                s.cards
                    .iter()
                    .find(|(_, c)| {
                        &c.owner == owner && c.state == "pending" && c.body["dedup_key"] == key
                    })
                    .map(|(id, _)| id.clone())
            });
            if let Some(id) = matched {
                if comparable(&s.cards[&id].body) == comparable(&body) {
                    let c = s.cards.get_mut(&id).unwrap();
                    c.expires = expires;
                    c.body = body;
                    c.detached = false;
                    return Ok(json!({"elicitation_id":id}));
                }
                settle(s, &id, "withdrawn", None);
            }
            s.next_id += 1;
            let id = format!("el_{}", s.next_id);
            s.cards.insert(
                id.clone(),
                Card {
                    owner: owner.clone(),
                    body,
                    created: s.now,
                    expires,
                    state: "pending".into(),
                    choice: None,
                    verified_presence: false,
                    selections: None,
                    grant_containers: vec![],
                    settled: None,
                    cursor: None,
                    acked: false,
                    detached: false,
                },
            );
            Ok(json!({"elicitation_id":id}))
        }
        "consent.get" | "consent.await" | "consent.detach" => {
            let id = params["elicitation_id"]
                .as_str()
                .ok_or_else(|| refused("elicitation_invalid_request"))?;
            let c = s
                .cards
                .get_mut(id)
                .filter(|c| &c.owner == owner)
                .ok_or_else(|| refused("elicitation_not_owner"))?;
            if c.acked || c.settled.is_some_and(|time| s.now - time >= RETENTION_MS) {
                return Err(refused("elicitation_not_found"));
            }
            if method == "consent.await" && params["timeout_ms"].as_i64().is_none_or(|n| n < 0) {
                return Err(refused("elicitation_invalid_request"));
            }
            if method == "consent.detach" && c.state == "pending" {
                c.detached = true;
            }
            Ok(project(id, c, method == "consent.detach"))
        }
        "consent.answers" => {
            let since = params["since"]
                .as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| refused("elicitation_invalid_request"))?;
            let mut cards = s
                .cards
                .iter()
                .filter(|(_, c)| {
                    &c.owner == owner
                        && !c.acked
                        && c.cursor.is_some_and(|pos| pos > since)
                        && c.state != "withdrawn"
                })
                .collect::<Vec<_>>();
            cards.sort_by_key(|(_, c)| c.cursor);
            let partial = cards.len() > s.page_size;
            cards.truncate(s.page_size);
            let cursor = if partial {
                cards.last().unwrap().1.cursor.unwrap()
            } else {
                s.cursor
            };
            let records = cards
                .iter()
                .map(|(id, c)| {
                    if s.now - c.settled.unwrap() >= RETENTION_MS {
                        json!({"elicitation_id":id, "state":"expired", "settled_at":c.settled})
                    } else {
                        project(id, c, false)
                    }
                })
                .collect::<Vec<_>>();
            let mut page = json!({"records":records, "cursor":cursor});
            if partial {
                page["continuation"] = json!(cursor);
            }
            Ok(page)
        }
        "consent.ack" => {
            let cursor = params["cursor"]
                .as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| refused("elicitation_invalid_request"))?;
            for c in s.cards.values_mut() {
                if &c.owner == owner && c.cursor.is_some_and(|pos| pos <= cursor) {
                    c.acked = true;
                }
            }
            Ok(json!({"ok":true}))
        }
        _ => Err(refused("unknown_method")),
    }
}
