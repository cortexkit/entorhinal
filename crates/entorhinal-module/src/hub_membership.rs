//! Membership discovery verifies entries without applying them or moving the log cursor.
#![allow(dead_code)]

pub(super) mod peers;
mod read;
mod recovery;
pub(crate) use recovery::RecoveryHistory;
mod vouch;
pub(super) use read::{admit, METHOD};
#[cfg(test)]
pub(super) mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_claustrum_client::{CredentialResolver, PublicKeyAlgorithm};
use entorhinal_core::hub_store::{HubAnchor, MEMBERSHIP_OPS};
use futures_util::{
    stream::{self, BoxStream},
    StreamExt,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::{watch, Mutex, Notify},
    time::{timeout_at, Instant},
};

use crate::{
    fleet_record::{self, UnverifiedRecord, VerifiedRecord, LOG_KEY},
    hub_write::Transport,
    HandlerError,
};
use vouch::{Direct, MemberVouch, Vouch, VouchedKey};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    pub version: String,
    #[serde(rename = "pub")]
    pub public: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MemberKey {
    pub box_id: String,
    pub fingerprint: String,
    pub version: String,
    #[serde(rename = "pub")]
    pub public: String,
    pub history: Vec<Key>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Removed {
    pub box_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub removal_id: Option<String>,
    pub epoch: u64,
    pub key_history: Vec<Key>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Admitted {
    box_id: String,
    after_removal_id: String,
    request_id: String,
}

pub(super) fn box_id(value: &str) -> bool {
    fleet_record::is_hex(value, 32)
}

fn invalid(message: &str) -> HandlerError {
    HandlerError::new("record_invalid", message)
}

fn episode_invalid() -> HandlerError {
    HandlerError::new(
        "member_episode_invalid",
        "record writer was not authorized in that episode",
    )
}

pub(super) fn unknown_key() -> HandlerError {
    HandlerError::new(
        "signature_invalid",
        "no trusted fleet record key for the writer episode",
    )
}

pub(super) fn writer_unknown(writer: &str) -> HandlerError {
    HandlerError {
        code: "writer_unknown".into(),
        message: format!("no trusted fleet record key or current roster entry for writer {writer}"),
        detail: Some(serde_json::json!({"writer":writer})),
    }
}

#[derive(Clone, Debug)]
enum Event {
    Key(MemberKey),
    Removed(Removed),
    Admitted(Admitted),
    Vouch(MemberVouch),
}

fn valid_key(key: &Key) -> bool {
    entorhinal_catalog::decode_hex::<32>(&key.public)
        .is_some_and(|public| peers::key_id(&public) == key.version)
}

fn valid_history(keys: &[Key]) -> bool {
    let mut versions = BTreeSet::new();
    keys.iter()
        .all(|key| valid_key(key) && versions.insert(&key.version))
}

impl Event {
    fn decode(record: &UnverifiedRecord) -> Result<Self, HandlerError> {
        let body = record
            .unsealed()
            .ok_or_else(|| invalid("membership must be unsealed"))?;
        let bad_body = || invalid("invalid hub membership body");
        fn decode<T: serde::de::DeserializeOwned>(body: &Value) -> Option<T> {
            T::deserialize(body).ok()
        }
        match record.header().kind.as_str() {
            "member.key" => {
                let key: MemberKey = decode(body).ok_or_else(bad_body)?;
                if key.box_id != record.header().writer
                    || key.version != record.key_version()
                    || key.fingerprint.is_empty()
                    || !valid_history(&key.history)
                    || !key
                        .history
                        .iter()
                        .any(|item| item.version == key.version && item.public == key.public)
                {
                    return Err(bad_body());
                }
                Ok(Self::Key(key))
            }
            "member.removed" => {
                let removed: Removed = decode(body).ok_or_else(bad_body)?;
                if !box_id(&removed.box_id)
                    || removed.epoch == 0
                    || removed.removal_id.as_deref() == Some("")
                    || !valid_history(&removed.key_history)
                {
                    return Err(bad_body());
                }
                Ok(Self::Removed(removed))
            }
            "member.admitted" => {
                let admitted: Admitted = decode(body).ok_or_else(bad_body)?;
                if !box_id(&admitted.box_id)
                    || admitted.after_removal_id.is_empty()
                    || admitted.request_id.is_empty()
                {
                    return Err(bad_body());
                }
                Ok(Self::Admitted(admitted))
            }
            entorhinal_core::hub_store::MEMBER_VOUCH => {
                let vouch: MemberVouch = decode(body).ok_or_else(bad_body)?;
                if !vouch.valid(&record.header().writer) {
                    return Err(bad_body());
                }
                Ok(Self::Vouch(vouch))
            }
            _ => Err(bad_body()),
        }
    }
}

struct Candidate {
    record: UnverifiedRecord,
    event: Event,
}

impl Candidate {
    fn parse(bytes: &[u8]) -> Option<Self> {
        if !UnverifiedRecord::membership_kind(bytes) {
            return None;
        }
        let record = UnverifiedRecord::parse(LOG_KEY, bytes).ok()?;
        let event = Event::decode(&record).ok()?;
        Some(Self { record, event })
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct BoxState {
    episode: u64,
    closed: Option<Closure>,
    admission_request: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Closure {
    epoch: u64,
    removal_id: Option<String>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Timeline {
    boxes: BTreeMap<String, BTreeMap<u64, BoxState>>,
    removals: BTreeMap<String, u64>,
    anonymous: BTreeMap<(String, u64), u64>,
    admissions: BTreeMap<(String, String), String>,
}

impl Timeline {
    fn duplicate_before(&self, removal: &Removed, sequence: u64) -> bool {
        let previous = if let Some(id) = &removal.removal_id {
            self.removals.get(id)
        } else {
            self.anonymous.get(&(removal.box_id.clone(), removal.epoch))
        };
        previous.is_some_and(|first| *first < sequence)
    }
    // The writer is checked against the state preceding its own entry.
    fn before(&self, box_id: &str, sequence: u64) -> BoxState {
        self.boxes
            .get(box_id)
            .and_then(|events| events.range(..sequence).next_back())
            .map(|(_, state)| state.clone())
            .unwrap_or_default()
    }

    /// The sequence of the removal that closed this episode.
    fn closed_at(&self, (box_id, episode): &Episode) -> Option<u64> {
        self.boxes
            .get(box_id)?
            .iter()
            .find(|(_, state)| state.episode == *episode && state.closed.is_some())
            .map(|(sequence, _)| *sequence)
    }

    fn transition(&mut self, sequence: u64, event: &Event) -> Result<Option<u64>, HandlerError> {
        match event {
            Event::Key(_) | Event::Vouch(_) => Ok(None),
            Event::Removed(removal) => {
                let mut state = self.before(&removal.box_id, sequence);
                if self.duplicate_before(removal, sequence) {
                    return Ok(None);
                }
                let linked = if let Some(closed) = &state.closed {
                    if closed.epoch != removal.epoch
                        || closed.removal_id.is_some()
                        || removal.removal_id.is_none()
                    {
                        return Err(invalid("removal does not close or link an episode"));
                    }
                    true
                } else {
                    false
                };
                state.closed = Some(Closure {
                    epoch: removal.epoch,
                    removal_id: removal.removal_id.clone(),
                });
                if let Some(id) = &removal.removal_id {
                    self.removals.insert(id.clone(), sequence);
                }
                self.anonymous
                    .entry((removal.box_id.clone(), removal.epoch))
                    .or_insert(sequence);
                let closes = (!linked).then_some(state.episode);
                self.boxes
                    .entry(removal.box_id.clone())
                    .or_default()
                    .insert(sequence, state);
                Ok(closes)
            }
            Event::Admitted(admission) => {
                let id = (admission.box_id.clone(), admission.after_removal_id.clone());
                if self.admissions.contains_key(&id) {
                    return Ok(None);
                }
                let state = self.before(&admission.box_id, sequence);
                if state.closed.and_then(|closed| closed.removal_id).as_ref()
                    != Some(&admission.after_removal_id)
                {
                    return Err(invalid("admission does not follow the named removal"));
                }
                self.admissions.insert(id, admission.request_id.clone());
                self.boxes
                    .entry(admission.box_id.clone())
                    .or_default()
                    .insert(
                        sequence,
                        BoxState {
                            episode: state.episode + 1,
                            closed: None,
                            admission_request: Some(admission.request_id.clone()),
                        },
                    );
                Ok(None)
            }
        }
    }
}

pub(super) fn reconcile_members(
    entries: &[entorhinal_core::hub_reconcile::RetainedEntry],
    anchors: &[HubAnchor],
) -> Result<(BTreeSet<String>, BTreeSet<String>), HandlerError> {
    let mut timeline = Timeline::default();
    let mut proven = BTreeSet::new();
    let mut unproven = BTreeSet::new();
    for (index, entry) in entries.iter().enumerate() {
        let sequence = index as u64 + 1;
        let record = UnverifiedRecord::parse(LOG_KEY, &entry.bytes)?;
        let header = record.header();
        let membership = MEMBERSHIP_OPS.contains(&header.kind.as_str());
        let Some(signer) = &entry.signer else {
            if membership {
                return Err(invalid("applied membership entry is missing its signer"));
            }
            // Framed snapshots can backfill raw bytes without journal signers.
            // The unsigned writer claim cannot prove membership on its own.
            unproven.insert(header.writer.clone());
            continue;
        };
        let event = membership.then(|| Event::decode(&record)).transpose()?;
        let record = record.verify(signer)?;
        let header = record.header();
        let writer = timeline.before(&header.writer, sequence);
        if writer.closed.is_some() || writer.episode != header.writer_ep || !box_id(&header.writer)
        {
            return Err(episode_invalid());
        }
        proven.insert(header.writer.clone());
        if let Some(event) = event {
            if let Event::Admitted(admitted) = &event {
                proven.insert(admitted.box_id.clone());
            }
            timeline.transition(sequence, &event)?;
        }
    }
    let after_tip = entries.len() as u64 + 1;
    for anchor in anchors {
        let state = timeline.before(&anchor.box_id, after_tip);
        if box_id(&anchor.box_id) && state.episode == anchor.episode {
            proven.insert(anchor.box_id.clone());
        }
    }
    let removed: BTreeSet<_> = timeline
        .boxes
        .into_iter()
        .filter_map(|(id, events)| {
            events
                .last_key_value()
                .is_some_and(|(_, state)| state.closed.is_some())
                .then_some(id)
        })
        .collect();
    if unproven
        .iter()
        .any(|id| !proven.contains(id) && !removed.contains(id))
    {
        return Err(HandlerError::new(
            "reconcile_history_incomplete",
            "Retained history cannot establish every permission witness",
        ));
    }
    proven.retain(|id| !removed.contains(id));
    Ok((proven, removed))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PeerAnchor {
    pub box_id: String,
    pub fingerprint: String,
    pub generation: Option<u64>,
    pub fleet_record_ed25519: Key,
    /// False for a computer another computer introduced. It signs its own
    /// entries like any member, but it can't vouch for others.
    pub verified_by_person: bool,
}

/// Return current computer peers only, with the key bound to Callosum's machine id.
#[async_trait]
pub(super) trait PeerKeysRead: Send + Sync {
    async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError>;
    async fn own_fingerprint(&self) -> Result<String, HandlerError>;
    async fn computer_display_name(&self, _box_id: &str) -> Option<String> {
        None
    }

    fn peer_key_updates(
        self: Arc<Self>,
    ) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>>
    where
        Self: 'static,
    {
        poll_peer_keys(self, Instant::now() + PEER_POLL_PERIOD)
    }

    async fn fleet_peers(&self) -> Result<Vec<(String, String)>, HandlerError> {
        Ok(self
            .peer_keys_read()
            .await?
            .into_iter()
            .map(|peer| (peer.box_id, peer.fingerprint))
            .collect())
    }

    /// The paired computers that the vault can wrap a fleet key for, each with its
    /// machine id if Callosum knows it. A mint has to account for exactly these.
    async fn wrap_peers(&self) -> Result<Vec<(Option<String>, String)>, HandlerError> {
        Ok(self
            .fleet_peers()
            .await?
            .into_iter()
            .map(|(id, fingerprint)| (Some(id), fingerprint))
            .collect())
    }
}

const PEER_POLL_PERIOD: Duration = Duration::from_secs(5);

type PeerRoster = Result<Vec<PeerAnchor>, HandlerError>;

fn poll_peer_keys<P: PeerKeysRead + ?Sized + 'static>(
    source: Arc<P>,
    first: Instant,
) -> BoxStream<'static, PeerRoster> {
    let mut ticks = tokio::time::interval_at(first, PEER_POLL_PERIOD);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    stream::unfold((source, ticks), |(source, mut ticks)| async move {
        ticks.tick().await;
        let peers = source.peer_keys_read().await;
        Some((peers, (source, ticks)))
    })
    .boxed()
}

pub(super) struct AnchorSource {
    pub peers: Arc<dyn PeerKeysRead>,
    pub own_box: String,
    pub signer: Arc<dyn CredentialResolver>,
}

impl AnchorSource {
    async fn own_anchor(&self) -> Result<PeerAnchor, HandlerError> {
        let (fingerprint, public) = tokio::try_join!(self.peers.own_fingerprint(), async {
            self.signer
                .public_key(fleet_record::CREDENTIAL_ID)
                .await
                .map_err(|error| fleet_record::public_key_unavailable(&error))
        })?;
        if public.algorithm != PublicKeyAlgorithm::Ed25519 {
            return Err(invalid("fleet anchor is not Ed25519"));
        }
        Ok(PeerAnchor {
            box_id: self.own_box.clone(),
            fingerprint,
            generation: None,
            fleet_record_ed25519: Key {
                version: public.key_id,
                public: public.public_key_hex,
            },
            verified_by_person: true,
        })
    }

    fn combine(
        &self,
        mut peers: Vec<PeerAnchor>,
        own: PeerAnchor,
    ) -> Result<Vec<PeerAnchor>, HandlerError> {
        peers.retain(|peer| peer.box_id != self.own_box);
        peers.push(own);
        let mut boxes = BTreeSet::new();
        if peers.iter().any(|peer| {
            !box_id(&peer.box_id)
                || peer.fingerprint.is_empty()
                || !valid_key(&peer.fleet_record_ed25519)
                || !boxes.insert(&peer.box_id)
        }) {
            return Err(invalid("invalid current fleet anchor reply"));
        }
        peers.sort_by(|left, right| left.box_id.cmp(&right.box_id));
        Ok(peers)
    }

    async fn read(&self, deadline: Instant) -> Result<Vec<PeerAnchor>, HandlerError> {
        timeout_at(deadline, async {
            let (peers, own) = tokio::try_join!(self.peers.peer_keys_read(), self.own_anchor())?;
            self.combine(peers, own)
        })
        .await
        .map_err(|_| HandlerError::new("hub_unavailable", "fleet anchor read timed out"))?
    }
}

type Episode = (String, u64);
type Keys = BTreeMap<Episode, BTreeMap<String, String>>;

fn insert(keys: &mut Keys, episode: &Episode, key: &Key) -> Result<(), HandlerError> {
    let versions = keys.entry(episode.clone()).or_default();
    if versions
        .get(&key.version)
        .is_some_and(|public| public != &key.public)
    {
        return Err(invalid("conflicting fleet key history for one episode"));
    }
    versions.insert(key.version.clone(), key.public.clone());
    Ok(())
}

fn lookup<'a>(keys: &'a Keys, episode: &Episode, version: &str) -> Option<&'a str> {
    keys.get(episode)?.get(version).map(String::as_str)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Proof {
    timeline: Timeline,
    anchors: Keys,
    history: Keys,
    published: BTreeMap<Episode, u64>,
    last_publication: BTreeMap<Episode, (u64, MemberKey)>,
    fingerprints: BTreeMap<String, BTreeMap<u64, String>>,
    verified: BTreeMap<u64, [u8; 32]>,
    /// Latest vouch per voucher and subject, from directly verified entries.
    vouches: BTreeMap<(String, Episode), Vouch>,
    /// Keys known only through vouches. Never merged into `anchors` or
    /// `history`, which may verify a vouch.
    vouched: BTreeMap<Episode, BTreeMap<String, VouchedKey>>,
    /// Subjects whose vouchers disagree, with the computers that do.
    vouch_conflicts: BTreeMap<Episode, BTreeSet<String>>,
    /// Key histories from directly verified removals, to check vouches against.
    removed_keys: Keys,
}

/// Which keys a verification pass may use.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Direct,
    Vouched,
}

impl Proof {
    fn check_episode(
        &self,
        record: &UnverifiedRecord,
        sequence: u64,
    ) -> Result<Episode, HandlerError> {
        let header = record.header();
        let state = self.timeline.before(&header.writer, sequence);
        if state.closed.is_some() || state.episode != header.writer_ep {
            return Err(episode_invalid());
        }
        Ok((header.writer.clone(), state.episode))
    }

    fn key(&self, record: &UnverifiedRecord, episode: &Episode, sequence: u64) -> Option<&str> {
        let version = record.key_version();
        if episode.1 == 0 || record.header().kind == "member.key" {
            lookup(&self.anchors, episode, version)
                .or_else(|| lookup(&self.history, episode, version))
        } else if self
            .published
            .get(episode)
            .is_some_and(|first| *first < sequence)
        {
            lookup(&self.history, episode, version)
        } else {
            None
        }
    }

    fn log_key(&self, record: &UnverifiedRecord, sequence: u64) -> Result<String, HandlerError> {
        let episode = self.check_episode(record, sequence)?;
        if MEMBERSHIP_OPS.contains(&record.header().kind.as_str()) {
            Event::decode(record)?;
        }
        let key = if let Some(key) = self.key(record, &episode, sequence) {
            key
        } else if lookup(&self.anchors, &episode, record.key_version()).is_some()
            || lookup(&self.history, &episode, record.key_version()).is_some()
        {
            // This key is known but cannot authorize an ordinary entry
            // before its publication in the new episode.
            return Err(unknown_key());
        } else if let Some(vouchers) = self.vouch_conflicts.get(&episode) {
            return Err(vouch::conflict(&episode.0, vouchers));
        } else if let Some(key) = self.vouched_key(record, &episode, sequence) {
            key
        } else if self.covering_key(record, &episode, sequence).is_some() {
            return Err(unknown_key());
        } else {
            return Err(writer_unknown(&record.header().writer));
        };
        if MEMBERSHIP_OPS.contains(&record.header().kind.as_str())
            && self.verified.get(&sequence) != Some(&record.signing_id())
        {
            return Err(unknown_key());
        }
        Ok(key.to_owned())
    }
}

fn scoped_anchors(timeline: &Timeline, head: u64, current: &[PeerAnchor]) -> Vec<HubAnchor> {
    current
        .iter()
        .filter_map(|peer| {
            let state = timeline.before(&peer.box_id, head.saturating_add(1));
            state.closed.is_none().then(|| HubAnchor {
                box_id: peer.box_id.clone(),
                episode: state.episode,
                version: peer.fleet_record_ed25519.version.clone(),
                public_key: entorhinal_catalog::decode_hex::<32>(&peer.fleet_record_ed25519.public)
                    .expect("validated anchor")
                    .to_vec(),
            })
        })
        .collect()
}

fn derive(
    timeline: &Timeline,
    candidates: &BTreeMap<u64, Candidate>,
    anchors: impl IntoIterator<Item = HubAnchor>,
    direct: &Direct<'_>,
    removed_vouchers: &BTreeSet<Episode>,
) -> Result<Proof, HandlerError> {
    let mut proof = Proof {
        timeline: timeline.clone(),
        ..Proof::default()
    };
    for anchor in anchors {
        insert(
            &mut proof.anchors,
            &(anchor.box_id, anchor.episode),
            &Key {
                version: anchor.version,
                public: entorhinal_catalog::hex(&anchor.public_key),
            },
        )?;
    }
    // Only the latest directly anchored publication can supply a box's own history.
    let mut publications = BTreeMap::new();
    for (&sequence, candidate) in candidates {
        if let Event::Key(key) = &candidate.event {
            let Ok(episode) = proof.check_episode(&candidate.record, sequence) else {
                continue;
            };
            if lookup(&proof.anchors, &episode, &key.version) == Some(&key.public)
                && candidate.record.signed_by(&key.public)
            {
                publications.insert(episode, key);
            }
        }
    }
    for (episode, key) in publications {
        for key in &key.history {
            if lookup(&proof.anchors, &episode, &key.version)
                .is_some_and(|public| public != key.public)
            {
                return Err(invalid("fleet key history conflicts with an anchor"));
            }
            insert(&mut proof.history, &episode, key)?;
        }
    }

    verify_candidates(&mut proof, timeline, candidates, Pass::Direct, direct)?;
    // A vouch usually lands after the entries it explains, so read every
    // directly verified vouch before checking any entry with a vouched key.
    proof.collect_vouched(direct, removed_vouchers);
    if !proof.vouched.is_empty() {
        verify_candidates(&mut proof, timeline, candidates, Pass::Vouched, direct)?;
    }

    let mut next = Timeline::default();
    proof.verified.retain(|sequence, _| {
        next.transition(*sequence, &candidates[sequence].event)
            .is_ok()
    });
    proof.timeline = next;
    Ok(proof)
}

fn verify_candidates(
    proof: &mut Proof,
    timeline: &Timeline,
    candidates: &BTreeMap<u64, Candidate>,
    pass: Pass,
    direct: &Direct<'_>,
) -> Result<(), HandlerError> {
    // Removal copies can lead to other removal copies. Start with roots each
    // time; a cycle of copies without an independent signature proves nothing.
    while proof.verified.len() < candidates.len() {
        let before = proof.verified.len();
        for (&sequence, candidate) in candidates {
            if proof.verified.contains_key(&sequence) {
                continue;
            }
            let Ok(episode) = proof.check_episode(&candidate.record, sequence) else {
                continue;
            };
            let signer = match pass {
                Pass::Direct => proof.key(&candidate.record, &episode, sequence),
                Pass::Vouched => proof
                    .key(&candidate.record, &episode, sequence)
                    .or_else(|| proof.vouched_key(&candidate.record, &episode, sequence)),
            };
            let Some(signer) = signer.filter(|key| candidate.record.signed_by(key)) else {
                continue;
            };
            match &candidate.event {
                Event::Key(key) => {
                    if signer != key.public {
                        continue;
                    }
                    proof
                        .published
                        .entry(episode)
                        .and_modify(|first| *first = (*first).min(sequence))
                        .or_insert(sequence);
                    // Fingerprints name computers outside the log too, where a
                    // vouch proves nothing.
                    if pass == Pass::Direct {
                        proof
                            .fingerprints
                            .entry(key.fingerprint.clone())
                            .or_default()
                            .insert(sequence, key.box_id.clone());
                    }
                    let latest = proof
                        .last_publication
                        .entry((key.box_id.clone(), candidate.record.header().writer_ep))
                        .or_insert_with(|| (sequence, key.clone()));
                    if latest.0 < sequence {
                        *latest = (sequence, key.clone());
                    }
                }
                // The removal itself counts in either pass, but keys copied by a
                // vouched computer would be a second hop.
                Event::Removed(_) if pass == Pass::Vouched => {}
                Event::Removed(removed) => {
                    let target = timeline.before(&removed.box_id, sequence);
                    if target.closed.is_none() && !timeline.duplicate_before(removed, sequence) {
                        let episode = (removed.box_id.clone(), target.episode);
                        for key in &removed.key_history {
                            insert(&mut proof.history, &episode, key)?;
                            insert(&mut proof.removed_keys, &episode, key)?;
                        }
                    }
                }
                Event::Vouch(vouch) if pass == Pass::Direct && direct.accepts_fleet(vouch) => {
                    let latest = Vouch {
                        sequence,
                        writer_ep: candidate.record.header().writer_ep,
                        body: vouch.clone(),
                    };
                    let id = (candidate.record.header().writer.clone(), vouch.subject());
                    let known = proof.vouches.entry(id).or_insert_with(|| latest.clone());
                    if known.sequence < sequence {
                        *known = latest;
                    }
                }
                Event::Admitted(_) | Event::Vouch(_) => {}
            }
            proof
                .verified
                .insert(sequence, candidate.record.signing_id());
        }
        if before == proof.verified.len() {
            break;
        }
    }
    Ok(())
}

fn resolve(
    candidates: &BTreeMap<u64, Candidate>,
    persisted: &[HubAnchor],
    current: &[PeerAnchor],
    head: u64,
    direct: &Direct<'_>,
) -> Result<(Proof, Vec<HubAnchor>), HandlerError> {
    // The roster drops a removed computer, but its removal may be signed by a
    // computer that only its own vouch explains. Start by taking every voucher
    // that left the roster for a removed one, then drop those whose removal the
    // log does not show: a computer a person merely unpaired can't vouch.
    let mut removed: BTreeSet<Episode> = persisted
        .iter()
        .filter(|anchor| direct.peer(&anchor.box_id).is_none())
        .map(|anchor| (anchor.box_id.clone(), anchor.episode))
        .collect();
    loop {
        let result = converge(candidates, persisted, current, head, direct, &removed);
        let kept: BTreeSet<Episode> = match &result {
            Ok((proof, _)) => removed
                .iter()
                .filter(|episode| proof.timeline.closed_at(episode).is_some())
                .cloned()
                .collect(),
            Err(_) => BTreeSet::new(),
        };
        if kept == removed {
            return result;
        }
        removed = kept;
    }
}

fn converge(
    candidates: &BTreeMap<u64, Candidate>,
    persisted: &[HubAnchor],
    current: &[PeerAnchor],
    head: u64,
    direct: &Direct<'_>,
    removed_vouchers: &BTreeSet<Episode>,
) -> Result<(Proof, Vec<HubAnchor>), HandlerError> {
    let mut timeline = Timeline::default();
    for _ in 0..=candidates.len() {
        let scoped = scoped_anchors(&timeline, head, current);
        let proof = derive(
            &timeline,
            candidates,
            persisted.iter().chain(&scoped).cloned(),
            direct,
            removed_vouchers,
        )?;
        if proof.timeline == timeline {
            return Ok((proof, scoped));
        }
        timeline = proof.timeline;
    }
    Err(HandlerError::new(
        "membership_discovery_unresolved",
        "membership discovery did not converge",
    ))
}

#[derive(Default)]
struct Scan {
    loaded: bool,
    through: u64,
    candidates: BTreeMap<u64, Candidate>,
}

#[derive(Default)]
struct View {
    proof: Proof,
    current: Vec<PeerAnchor>,
    through: Option<u64>,
}

pub(super) struct Membership<T> {
    transport: Arc<T>,
    sql: crate::hub_write::HubSql,
    source: AnchorSource,
    scan: Mutex<Scan>,
    view: RwLock<View>,
    changed: watch::Sender<u64>,
    commit_wake: Option<Arc<Notify>>,
    fleet: RwLock<Option<String>>,
}

impl<T: Transport> Membership<T> {
    pub(super) fn new(
        transport: Arc<T>,
        sql: crate::hub_write::HubSql,
        source: AnchorSource,
    ) -> Self {
        Self {
            transport,
            sql,
            source,
            scan: Mutex::default(),
            view: RwLock::default(),
            changed: watch::channel(0).0,
            commit_wake: None,
            fleet: RwLock::default(),
        }
    }

    pub(super) fn with_commit_wake(mut self, commits: Arc<Notify>) -> Self {
        self.commit_wake = Some(commits);
        self
    }

    pub(super) async fn discover(&self, head: u64, deadline: Instant) -> Result<(), HandlerError> {
        let current = self.source.read(deadline).await?;
        self.scan_with(head, Some(current), deadline).await
    }

    /// The caller is deciding whether it may replace this list. Don't trust
    /// membership checkpoints from the installed list or save any from this one.
    pub(super) async fn owns_hub_log(
        &self,
        session: &crate::hub_transport::Session,
        head: u64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let current = [timeout_at(deadline, self.source.own_anchor())
            .await
            .map_err(|_| invalid("local anchor read timed out"))??];
        let mut candidates = BTreeMap::new();
        let mut fleet = None;
        for sequence in 1..=head {
            let Some(bytes) = session.log_entry(sequence, deadline).await? else {
                return Ok(false);
            };
            let record = UnverifiedRecord::parse(crate::fleet_record::LOG_KEY, &bytes)?;
            if record.header().writer != self.own_box() {
                return Ok(false);
            }
            if sequence == 1 {
                fleet = crate::hub_identity_log::fleet_id(&bytes);
            }
            if let Some(candidate) = Candidate::parse(&bytes) {
                candidates.insert(sequence, candidate);
            }
        }
        let (proof, _) = resolve(
            &candidates,
            &[],
            &current,
            head,
            &Direct {
                own_box: self.own_box(),
                fleet_id: fleet.as_deref(),
                roster: &current,
            },
        )?;
        for sequence in 1..=head {
            let Some(bytes) = session.log_entry(sequence, deadline).await? else {
                return Ok(false);
            };
            let record = UnverifiedRecord::parse(crate::fleet_record::LOG_KEY, &bytes)?;
            if record.header().writer != self.own_box()
                || !record.signed_by(&proof.log_key(&record, sequence)?)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub(super) async fn discover_cached(
        &self,
        head: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let initialized = self.view.read().unwrap().through.is_some();
        if initialized {
            self.scan_with(head, None, deadline).await
        } else {
            self.discover(head, deadline).await
        }
    }

    pub(super) async fn refresh_peers(
        &self,
        peers: Vec<PeerAnchor>,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let Some(mut own) = self.current_anchor(&self.source.own_box) else {
            return Ok(false);
        };
        own.fingerprint = timeout_at(deadline, self.source.peers.own_fingerprint())
            .await
            .map_err(|_| {
                HandlerError::new("hub_unavailable", "local fingerprint read timed out")
            })??;
        self.refresh_with(self.source.combine(peers, own)?, deadline)
            .await
    }

    pub(super) async fn refresh_own(&self, deadline: Instant) -> Result<bool, HandlerError> {
        let peers = self.view.read().unwrap().current.clone();
        if peers.is_empty() {
            return Ok(false);
        }
        let own = timeout_at(deadline, self.source.own_anchor())
            .await
            .map_err(|_| HandlerError::new("hub_unavailable", "local anchor read timed out"))??;
        self.refresh_with(self.source.combine(peers, own)?, deadline)
            .await
    }

    async fn refresh_with(
        &self,
        current: Vec<PeerAnchor>,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        if self.view.read().unwrap().current != current {
            let head = self.transport.log_head(deadline).await?;
            self.scan_with(head, Some(current), deadline).await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn scan_with(
        &self,
        head: u64,
        current: Option<Vec<PeerAnchor>>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let mut scan = timeout_at(deadline, self.scan.lock())
            .await
            .map_err(|_| HandlerError::new("hub_unavailable", "membership discovery busy"))?;
        if !scan.loaded {
            let saved = self
                .sql
                .run(deadline, "hub_membership_scan", |store| {
                    Ok(store.hub_membership_scan()?)
                })
                .await?;
            scan.through = saved.through;
            for (sequence, bytes) in saved.candidates {
                if let Some(candidate) = Candidate::parse(&bytes) {
                    scan.candidates.insert(sequence, candidate);
                }
            }
            scan.loaded = true;
        }
        while scan.through < head {
            let start = scan.through;
            let end = head.min(start.saturating_add(128));
            let mut through = start;
            let mut parsed = Vec::new();
            let mut raw = Vec::new();
            let result = async {
                for sequence in start + 1..=end {
                    let bytes = self
                        .transport
                        .log_entry(sequence, deadline)
                        .await?
                        .ok_or_else(|| {
                            HandlerError::new(
                                "hub_log_gap",
                                format!("membership discovery missing sequence {sequence}"),
                            )
                        })?;
                    if let Some(candidate) = Candidate::parse(&bytes) {
                        raw.push((sequence, bytes));
                        parsed.push((sequence, candidate));
                    }
                    through = sequence;
                }
                Ok::<_, HandlerError>(())
            }
            .await;
            if through > start {
                // The scan deadline may already have expired while reading the
                // batch from the hub. Give SQLite its own short budget so
                // scanned progress checkpoints durably and the next retry
                // advances past it instead of re-reading from `start`.
                let checkpoint_deadline = Instant::now() + Duration::from_secs(5);
                self.sql
                    .run(
                        checkpoint_deadline,
                        "checkpoint_hub_membership_scan",
                        move |store| Ok(store.checkpoint_hub_membership_scan(through, &raw)?),
                    )
                    .await?;
                scan.through = through;
                scan.candidates.extend(parsed);
            }
            result?;
        }
        let through = scan.through;
        let current = {
            let view = self.view.read().unwrap();
            let current = current.unwrap_or_else(|| view.current.clone());
            if view.through == Some(through) && view.current == current {
                return Ok(());
            }
            current
        };
        let anchors = self
            .sql
            .run(deadline, "hub_anchors", |store| Ok(store.hub_anchors()?))
            .await?;
        let vouching = scan
            .candidates
            .values()
            .any(|candidate| matches!(candidate.event, Event::Vouch(_)));
        let fleet = if vouching {
            Some(self.fleet_id(deadline).await?)
        } else {
            None
        };
        let result = resolve(
            &scan.candidates,
            &anchors,
            &current,
            through,
            &Direct {
                own_box: &self.source.own_box,
                fleet_id: fleet.as_deref(),
                roster: &current,
            },
        );
        match result {
            Ok((proof, scoped)) => {
                self.sql
                    .run(deadline, "persist_hub_anchors", move |store| {
                        Ok(store.persist_hub_anchors(&scoped)?)
                    })
                    .await?;
                let mut view = self.view.write().unwrap();
                let changed = view.current != current || view.proof != proof;
                *view = View {
                    proof,
                    current,
                    through: Some(through),
                };
                drop(view);
                if changed {
                    self.changed.send_modify(|generation| *generation += 1);
                    // The cached roster can change a read without a journal
                    // commit, for example when a computer leaves the roster.
                    if let Some(wake) = &self.commit_wake {
                        wake.notify_waiters();
                    }
                }
                Ok(())
            }
            Err(error) => {
                let old = std::mem::take(&mut *self.view.write().unwrap());
                if old.through.is_some() {
                    if let Some(wake) = &self.commit_wake {
                        wake.notify_waiters();
                    }
                }
                Err(error)
            }
        }
    }

    pub(super) fn through(&self) -> Option<u64> {
        self.view.read().unwrap().through
    }

    pub(super) fn cached_roster(&self) -> Option<Vec<PeerAnchor>> {
        let view = self.view.read().unwrap();
        view.through?;
        Some(view.current.clone())
    }

    pub(super) fn own_box(&self) -> &str {
        &self.source.own_box
    }

    pub(super) fn current_anchor(&self, box_id: &str) -> Option<PeerAnchor> {
        self.view
            .read()
            .unwrap()
            .current
            .iter()
            .find(|peer| peer.box_id == box_id)
            .cloned()
    }

    pub(super) fn log_key(
        &self,
        record: &UnverifiedRecord,
        sequence: u64,
    ) -> Result<String, HandlerError> {
        self.view.read().unwrap().proof.log_key(record, sequence)
    }

    pub(super) async fn verify_log(
        &self,
        record: UnverifiedRecord,
        sequence: u64,
        deadline: Instant,
    ) -> Result<(String, VerifiedRecord), HandlerError> {
        let mut key = self.log_key(&record, sequence);
        if key.as_ref().is_err_and(|error| {
            matches!(
                error.code.as_str(),
                "writer_unknown"
                    | "vouch_conflict"
                    | "signature_invalid"
                    | "member_episode_invalid"
            )
        }) {
            let head = self.transport.log_head(deadline).await?;
            self.discover_cached(head, deadline).await?;
            key = self.log_key(&record, sequence);
        }
        let key = key?;
        let verified = record.verify(&key)?;
        Ok((key, verified))
    }

    pub(super) fn saved_key(&self, record: &UnverifiedRecord) -> Result<String, HandlerError> {
        let header = record.header();
        let view = self.view.read().unwrap();
        let episode = (header.writer.clone(), header.writer_ep);
        lookup(&view.proof.anchors, &episode, record.key_version())
            .or_else(|| lookup(&view.proof.history, &episode, record.key_version()))
            .map(str::to_owned)
            .ok_or_else(|| writer_unknown(&header.writer))
    }

    pub(super) fn open_episode(&self, box_id: &str, applied: u64) -> Option<u64> {
        let view = self.view.read().unwrap();
        view.through?;
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        state.closed.is_none().then_some(state.episode)
    }

    pub(super) fn published_in_open_episode(&self, box_id: &str, episode: u64, head: u64) -> bool {
        let view = self.view.read().unwrap();
        let state = view.proof.timeline.before(box_id, head.saturating_add(1));
        state.closed.is_none()
            && state.episode == episode
            && view
                .proof
                .published
                .get(&(box_id.to_owned(), episode))
                .is_some_and(|first| *first <= head)
    }

    pub(super) fn current_member_episode(&self, box_id: &str, applied: u64) -> Option<u64> {
        let view = self.view.read().unwrap();
        view.through?;
        if !view.current.iter().any(|peer| peer.box_id == box_id) {
            return None;
        }
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        state.closed.is_none().then_some(state.episode)
    }

    /// Every current member with its open episode as of `applied`, the same
    /// answer [`Self::current_member_episode`] gives one box at a time. `None`
    /// while the roster has not loaded, so a caller can tell an unknown fleet
    /// from an empty one.
    pub(super) fn current_member_episodes(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        let view = self.view.read().unwrap();
        view.through?;
        Some(
            view.current
                .iter()
                .filter_map(|peer| {
                    let state = view
                        .proof
                        .timeline
                        .before(&peer.box_id, applied.saturating_add(1));
                    state
                        .closed
                        .is_none()
                        .then(|| (peer.box_id.clone(), state.episode))
                })
                .collect(),
        )
    }

    /// The current members, plus those this computer knows only through a
    /// vouch. A shared operation needs support from all of them; nothing else
    /// may treat a vouched computer as a member.
    pub(super) fn shared_op_members(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        let mut members = self.current_member_episodes(applied)?;
        members.extend(self.view.read().unwrap().proof.vouched_members(applied));
        Some(members)
    }

    /// Paired computers do not participate in mail enforcement until they
    /// have published a key for their current identity-log membership episode.
    pub(super) fn joined_members(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        let mut members = self.shared_op_members(applied)?;
        members.retain(|(id, episode)| {
            id == self.own_box() || self.published_in_open_episode(id, *episode, applied)
        });
        members.sort_unstable();
        members.dedup();
        Some(members)
    }

    pub(super) fn require_known_member(
        &self,
        box_id: &str,
        episode: u64,
        applied: u64,
    ) -> Result<(), HandlerError> {
        let view = self.view.read().unwrap();
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        if !self::box_id(box_id)
            || view.current.iter().any(|peer| peer.box_id == box_id)
            || episode < state.episode
            || (episode == state.episode && state.closed.is_some())
        {
            return Ok(());
        }
        Err(writer_unknown(box_id))
    }

    pub(super) fn episode_closed(&self, box_id: &str, episode: u64, applied: u64) -> bool {
        let view = self.view.read().unwrap();
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        episode < state.episode || (episode == state.episode && state.closed.is_some())
    }

    pub(super) fn can_write(&self, applied: u64) -> Option<u64> {
        let view = self.view.read().unwrap();
        view.through?;
        let box_id = &self.source.own_box;
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        if state.closed.is_some() {
            return None;
        }
        if state.episode != 0
            && !view
                .proof
                .published
                .get(&(box_id.clone(), state.episode))
                .is_some_and(|sequence| *sequence <= applied)
        {
            return None;
        }
        Some(state.episode)
    }

    pub(super) fn removed_at(
        &self,
        box_id: &str,
        applied: u64,
    ) -> Option<(u64, u64, Option<String>)> {
        let view = self.view.read().unwrap();
        let state = view
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1));
        state
            .closed
            .map(|closed| (state.episode, closed.epoch, closed.removal_id))
    }

    pub(super) fn removal_applied(
        &self,
        box_id: &str,
        epoch: u64,
        id: Option<&str>,
        applied: u64,
    ) -> bool {
        let view = self.view.read().unwrap();
        let history = &view.proof.timeline;
        let position = match id {
            Some(id) => history.removals.get(id),
            None => history.anonymous.get(&(box_id.to_owned(), epoch)),
        };
        position.is_some_and(|position| *position <= applied)
    }

    pub(super) fn admission_request(&self, box_id: &str, removal_id: &str) -> Option<String> {
        self.view
            .read()
            .unwrap()
            .proof
            .timeline
            .admissions
            .get(&(box_id.to_owned(), removal_id.to_owned()))
            .cloned()
    }

    pub(super) fn episode_join_request(&self, box_id: &str, applied: u64) -> Option<String> {
        self.view
            .read()
            .unwrap()
            .proof
            .timeline
            .before(box_id, applied.saturating_add(1))
            .admission_request
    }

    pub(super) fn box_for_fingerprint(&self, fingerprint: &str, applied: u64) -> Option<String> {
        let view = self.view.read().unwrap();
        view.proof
            .fingerprints
            .get(fingerprint)?
            .range(..=applied)
            .next_back()
            .map(|(_, id)| id.clone())
    }
}

#[derive(Clone, Copy)]
pub(super) enum Sight {
    FirstOrAfterGap,
    ReplacesCached,
    ReconfirmsCached,
    /// Only reads which shared operations a member's build supports. The one
    /// KV read that may use a vouched key.
    SharedOpSupport,
}

impl<T: Transport> Membership<T> {
    pub(super) fn publication(&self, applied: u64) -> Option<(u64, MemberKey)> {
        let view = self.view.read().unwrap();
        if view.through? > applied {
            return None;
        }
        let peer = view
            .current
            .iter()
            .find(|peer| peer.box_id == self.source.own_box)?;
        let state = view
            .proof
            .timeline
            .before(&peer.box_id, applied.saturating_add(1));
        if state.closed.is_some() {
            return None;
        }
        let episode = (peer.box_id.clone(), state.episode);
        let key = &peer.fleet_record_ed25519;
        if view
            .proof
            .last_publication
            .get(&episode)
            .is_some_and(|(_, last)| {
                last.version == key.version
                    && last.public == key.public
                    && last.fingerprint == peer.fingerprint
            })
        {
            return None;
        }
        let mut history = BTreeMap::new();
        for keys in [&view.proof.history, &view.proof.anchors] {
            if let Some(keys) = keys.get(&episode) {
                history.extend(keys.clone());
            }
        }
        Some((
            state.episode,
            MemberKey {
                box_id: peer.box_id.clone(),
                fingerprint: peer.fingerprint.clone(),
                version: key.version.clone(),
                public: key.public.clone(),
                history: history
                    .into_iter()
                    .map(|(version, public)| Key { version, public })
                    .collect(),
            },
        ))
    }

    pub(super) fn history(&self, box_id: &str, episode: u64) -> Vec<Key> {
        let view = self.view.read().unwrap();
        let episode = (box_id.to_owned(), episode);
        let mut history = BTreeMap::new();
        for keys in [&view.proof.history, &view.proof.anchors] {
            if let Some(keys) = keys.get(&episode) {
                history.extend(keys.clone());
            }
        }
        history
            .into_iter()
            .map(|(version, public)| Key { version, public })
            .collect()
    }

    pub(super) fn kv_key(
        &self,
        record: &UnverifiedRecord,
        applied: u64,
        sight: Sight,
    ) -> Result<Option<String>, HandlerError> {
        let view = self.view.read().unwrap();
        if view.through.is_none() {
            return Ok(None);
        }
        let header = record.header();
        if header.kind == "wrapreq" {
            if header.key.strip_prefix("wrapreq.") != Some(&header.writer) {
                return Err(invalid("wrap request writer differs from its box id"));
            }
            return Ok(view
                .current
                .iter()
                .find(|peer| {
                    peer.box_id == header.writer
                        && peer.fleet_record_ed25519.version == record.key_version()
                })
                .map(|peer| peer.fleet_record_ed25519.public.clone()));
        }
        let state = view
            .proof
            .timeline
            .before(&header.writer, applied.saturating_add(1));
        let current = state.closed.is_none() && state.episode == header.writer_ep;
        if header.writer_ep > state.episode {
            return Ok(None);
        }
        if !current && matches!(sight, Sight::ReplacesCached) {
            return Err(episode_invalid());
        }
        let episode = (header.writer.clone(), header.writer_ep);
        Ok(if header.writer_ep == 0 {
            lookup(&view.proof.anchors, &episode, record.key_version())
                .or_else(|| lookup(&view.proof.history, &episode, record.key_version()))
        } else if view
            .proof
            .published
            .get(&episode)
            .is_some_and(|first| *first <= applied)
        {
            lookup(&view.proof.history, &episode, record.key_version())
        } else {
            None
        }
        .or_else(|| {
            matches!(sight, Sight::SharedOpSupport)
                .then(|| view.proof.vouched_node_key(record, applied))
                .flatten()
        })
        .map(str::to_owned))
    }

    pub(super) async fn verify_kv(
        &self,
        record: UnverifiedRecord,
        applied: u64,
        sight: Sight,
        deadline: Instant,
    ) -> Result<(VerifiedRecord, Option<u64>), HandlerError> {
        let (key, arrival_head) = match self.kv_key(&record, applied, sight)? {
            Some(key) => (key, None),
            None => {
                // Hold this unverified value (don't apply or refuse it yet)
                // while key discovery scans to the log head seen on its
                // arrival. The roster may still be missing the writer.
                let head = self.transport.log_head(deadline).await?;
                self.discover_cached(head, deadline).await?;
                (
                    self.kv_key(&record, applied.max(head), sight)?
                        .ok_or_else(|| writer_unknown(&record.header().writer))?,
                    Some(head),
                )
            }
        };
        Ok((record.verify(&key)?, arrival_head))
    }
}

pub(super) fn validate_kv_body(record: &VerifiedRecord, body: &Value) -> Result<(), HandlerError> {
    let header = record.header();
    for field in ["writer", "author"] {
        if let Some(value) = body.get(field) {
            if !value.as_str().is_some_and(box_id)
                || (field == "writer" && value.as_str() != Some(&header.writer))
            {
                return Err(invalid("invalid fleet KV writer or author"));
            }
        }
    }
    if matches!(header.kind.as_str(), "residence" | "role")
        && !body["holder"].as_str().is_some_and(|holder| {
            box_id(holder)
                || holder
                    .strip_prefix("engram:")
                    .is_some_and(|author| !author.is_empty())
        })
        && !(header.kind == "residence" && crate::hub_residence::valid_archive_body(body))
    {
        return Err(invalid("invalid fleet KV holder"));
    }
    Ok(())
}
