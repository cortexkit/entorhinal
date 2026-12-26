//! One-hop vouching for hub log signatures. A computer that a person paired
//! with this one can state, in the log, which fleet-record keys a third
//! computer uses. That lets this computer follow the log past entries signed
//! by a computer it has never met, and nothing else.
//!
//! Vouched keys stay in their own maps. Keeping them out of the anchors and the
//! key histories is what makes the trust one hop long: a vouch is only read
//! after it verified with a key from those maps.

use super::*;

const VOUCH_KIND: &str = "ck-fleet-member-vouch/v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberVouch {
    vouch_kind: String,
    /// The first log entry's id, so a vouch can't be replayed in another fleet.
    pub(super) fleet_id: String,
    pub(super) box_id: String,
    pub(super) fingerprint: String,
    pub(super) episode: u64,
    pub(super) version: String,
    #[serde(rename = "pub")]
    pub(super) public: String,
    pub(super) history: Vec<Key>,
}

fn holds(history: &[Key], version: &str, public: &str) -> bool {
    history
        .iter()
        .any(|key| key.version == version && key.public == public)
}

impl MemberVouch {
    pub(super) fn valid(&self, writer: &str) -> bool {
        self.vouch_kind == VOUCH_KIND
            && box_id(&self.fleet_id)
            && box_id(&self.box_id)
            && self.box_id != writer
            && fleet_record::is_hex(&self.fingerprint, 32)
            && self.episode <= entorhinal_catalog::MAX_SAFE_INTEGER
            && valid_history(&self.history)
            && holds(&self.history, &self.version, &self.public)
    }

    pub(super) fn subject(&self) -> Episode {
        (self.box_id.clone(), self.episode)
    }

    /// Two vouchers agree when one's current key is in the other's history: one
    /// of them may not have seen the latest rotation yet. Key versions are
    /// hashes of the keys, so an unrelated key never shows up as a clash
    /// between equal versions. A fingerprint can change while the keys stay the
    /// same, so it is not compared.
    fn agrees(&self, other: &Self) -> bool {
        holds(&other.history, &self.version, &self.public)
            || holds(&self.history, &other.version, &other.public)
    }

    fn agrees_with_removal(&self, history: &BTreeMap<String, String>) -> bool {
        // The vouched history contains the current key.
        self.history
            .iter()
            .any(|key| history.get(&key.version) == Some(&key.public))
    }
}

/// One voucher's latest vouch for a computer's episode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Vouch {
    pub(super) sequence: u64,
    pub(super) writer_ep: u64,
    pub(super) body: MemberVouch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct VouchedKey {
    public: String,
    /// The sequence of the voucher's own removal, or `None` while at least one
    /// voucher for this key is still a member.
    until: Option<u64>,
}

impl VouchedKey {
    /// The removal entry itself still counts, as for any other writer: an entry
    /// is judged by the state before it. The vouched computer may be the one
    /// that removed its voucher, and refusing that entry would undo the removal
    /// it proves.
    fn covers(&self, sequence: u64) -> bool {
        self.until.is_none_or(|end| sequence <= end)
    }
}

/// What this computer knows directly when it judges vouches.
#[derive(Clone, Copy)]
pub(super) struct Direct<'a> {
    pub(super) own_box: &'a str,
    pub(super) fleet_id: Option<&'a str>,
    pub(super) roster: &'a [PeerAnchor],
}

impl Direct<'_> {
    pub(super) fn accepts_fleet(&self, vouch: &MemberVouch) -> bool {
        self.fleet_id == Some(vouch.fleet_id.as_str())
    }

    pub(super) fn peer(&self, box_id: &str) -> Option<&PeerAnchor> {
        self.roster.iter().find(|peer| peer.box_id == box_id)
    }
}

pub(super) fn conflict(subject: &str, vouchers: &BTreeSet<String>) -> HandlerError {
    let names = vouchers
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" and ");
    HandlerError {
        code: "vouch_conflict".into(),
        message: format!(
            "the keys vouched for {subject} by {names} do not agree; pair this computer directly with {subject}"
        ),
        detail: Some(serde_json::json!({"subject_box_id":subject,"vouchers":vouchers})),
    }
}

impl Proof {
    /// Collect the keys that directly verified vouches support. Call it after
    /// every directly verifiable entry has been checked and before any vouched
    /// key is used.
    ///
    /// `removed` lists the vouchers that left the roster because they were
    /// removed. The saved direct key stands in for the pairing they had.
    pub(super) fn collect_vouched(&mut self, direct: &Direct<'_>, removed: &BTreeSet<Episode>) {
        let known: BTreeSet<&str> = self
            .anchors
            .keys()
            .map(|(id, _)| id.as_str())
            .chain(direct.roster.iter().map(|peer| peer.box_id.as_str()))
            .chain([direct.own_box])
            .collect();
        let mut subjects: BTreeMap<Episode, Vec<(&str, &Vouch)>> = BTreeMap::new();
        for ((voucher, subject), vouch) in &self.vouches {
            if voucher != direct.own_box
                && !known.contains(subject.0.as_str())
                && match direct.peer(voucher) {
                    Some(peer) => peer.verified_by_person,
                    None => removed.contains(&(voucher.clone(), vouch.writer_ep)),
                }
            {
                subjects
                    .entry(subject.clone())
                    .or_default()
                    .push((voucher, vouch));
            }
        }
        let mut vouched: BTreeMap<Episode, BTreeMap<String, VouchedKey>> = BTreeMap::new();
        let mut conflicts: BTreeMap<Episode, BTreeSet<String>> = BTreeMap::new();
        for (subject, vouches) in subjects {
            let mut disagreeing = BTreeSet::new();
            for (index, (voucher, vouch)) in vouches.iter().enumerate() {
                for (other, second) in &vouches[index + 1..] {
                    if !vouch.body.agrees(&second.body) {
                        disagreeing.extend([(*voucher).to_owned(), (*other).to_owned()]);
                    }
                }
                if self
                    .removed_keys
                    .get(&subject)
                    .is_some_and(|history| !vouch.body.agrees_with_removal(history))
                {
                    disagreeing.insert((*voucher).to_owned());
                }
            }
            if !disagreeing.is_empty() {
                conflicts.insert(subject, disagreeing);
                continue;
            }
            let keys = vouched.entry(subject).or_default();
            for (voucher, vouch) in vouches {
                let until = self
                    .timeline
                    .closed_at(&(voucher.to_owned(), vouch.writer_ep));
                for key in &vouch.body.history {
                    keys.entry(key.version.clone())
                        .and_modify(|known| {
                            known.until = known.until.zip(until).map(|(a, b)| a.max(b));
                        })
                        .or_insert_with(|| VouchedKey {
                            public: key.public.clone(),
                            until,
                        });
                }
            }
        }
        self.vouched = vouched;
        self.vouch_conflicts = conflicts;
    }

    pub(super) fn vouched_key(
        &self,
        record: &UnverifiedRecord,
        episode: &Episode,
        sequence: u64,
    ) -> Option<&str> {
        // A readmitted computer publishes its key before anything else, for a
        // vouched key as for a directly known one.
        if episode.1 != 0
            && record.header().kind != "member.key"
            && self
                .published
                .get(episode)
                .is_none_or(|first| *first >= sequence)
        {
            return None;
        }
        self.covering_key(record, episode, sequence)
    }

    /// The vouched key for this position, even if the computer has not yet
    /// published a key in its episode.
    pub(super) fn covering_key(
        &self,
        record: &UnverifiedRecord,
        episode: &Episode,
        sequence: u64,
    ) -> Option<&str> {
        self.vouched
            .get(episode)?
            .get(record.key_version())
            .filter(|key| key.covers(sequence))
            .map(|key| key.public.as_str())
    }

    /// The key for a vouched computer's capability list or receiver holds. KV records have no log
    /// position to compare with a voucher's removal, so a voucher must still be
    /// a member.
    pub(super) fn vouched_node_key(&self, record: &UnverifiedRecord, applied: u64) -> Option<&str> {
        let header = record.header();
        let state = self
            .timeline
            .before(&header.writer, applied.saturating_add(1));
        let episode = (header.writer.clone(), header.writer_ep);
        let own_node = match header.kind.as_str() {
            "node" => header.key.strip_prefix("node."),
            "nodehold" => header.key.strip_prefix("nodehold."),
            _ => None,
        } == Some(header.writer.as_str());
        if !own_node
            || state.closed.is_some()
            || state.episode != header.writer_ep
            || (episode.1 != 0
                && self
                    .published
                    .get(&episode)
                    .is_none_or(|first| *first > applied))
        {
            return None;
        }
        self.vouched
            .get(&episode)?
            .get(record.key_version())
            .filter(|key| key.until.is_none())
            .map(|key| key.public.as_str())
    }

    /// Members this computer knows only through a vouch by a current member.
    pub(super) fn vouched_members(&self, applied: u64) -> Vec<Episode> {
        self.vouched
            .iter()
            .filter(|((id, episode), keys)| {
                let state = self.timeline.before(id, applied.saturating_add(1));
                state.closed.is_none()
                    && state.episode == *episode
                    && keys.values().any(|key| key.until.is_none())
            })
            .map(|(subject, _)| subject.clone())
            .collect()
    }

    fn direct_history(&self, episode: &Episode) -> Vec<Key> {
        let mut history = BTreeMap::new();
        for keys in [&self.history, &self.anchors] {
            if let Some(keys) = keys.get(episode) {
                history.extend(keys.clone());
            }
        }
        history
            .into_iter()
            .map(|(version, public)| Key { version, public })
            .collect()
    }
}

impl<T: Transport> Membership<T> {
    /// The first entry's id names the fleet. It never changes for one log, so
    /// one read is enough.
    pub(crate) async fn fleet_id(&self, deadline: Instant) -> Result<String, HandlerError> {
        if let Some(fleet) = self.known_fleet() {
            return Ok(fleet);
        }
        let bytes = self
            .transport
            .log_entry(1, deadline)
            .await?
            .ok_or_else(|| HandlerError::new("hub_log_gap", "the hub log has no first entry"))?;
        let fleet = crate::hub_identity_log::fleet_id(&bytes)
            .ok_or_else(|| invalid("the first hub log entry has no fleet id"))?;
        *self.fleet.write().unwrap() = Some(fleet.clone());
        Ok(fleet)
    }

    pub(super) fn known_fleet(&self) -> Option<String> {
        self.fleet.read().unwrap().clone()
    }

    /// The next vouch this computer owes the log at `applied`, with its body
    /// ready to sign. `None` means every computer it may vouch for is covered.
    pub(crate) async fn next_vouch(
        &self,
        applied: u64,
        deadline: Instant,
    ) -> Result<Option<(u64, MemberVouch)>, HandlerError> {
        // Learn whether there is anyone to vouch for before reading the fleet
        // id from the hub.
        let known = self.known_fleet();
        let next = self.unpublished_vouch(applied, known.as_deref().unwrap_or_default());
        if next.is_none() || known.is_some() {
            return Ok(next);
        }
        let fleet = self.fleet_id(deadline).await?;
        Ok(self.unpublished_vouch(applied, &fleet))
    }

    fn unpublished_vouch(&self, applied: u64, fleet: &str) -> Option<(u64, MemberVouch)> {
        let episode = self.can_write(applied)?;
        let view = self.view.read().unwrap();
        if view.through? > applied {
            return None;
        }
        let proof = &view.proof;
        let own_box = &self.source.own_box;
        let vouch = |subject: Episode, fingerprint: &str, key: &Key| {
            let vouch = MemberVouch {
                vouch_kind: VOUCH_KIND.into(),
                fleet_id: fleet.into(),
                fingerprint: fingerprint.into(),
                version: key.version.clone(),
                public: key.public.clone(),
                history: proof.direct_history(&subject),
                box_id: subject.0,
                episode: subject.1,
            };
            // A computer whose identity can't be stated in the format gets no
            // vouch rather than an entry every member refuses.
            let same_shape = MemberVouch {
                fleet_id: "0".repeat(32),
                ..vouch.clone()
            };
            same_shape.valid(own_box).then_some(vouch)
        };
        let peers = view.current.iter().filter_map(|peer| {
            let state = proof
                .timeline
                .before(&peer.box_id, applied.saturating_add(1));
            if &peer.box_id == own_box || !peer.verified_by_person || state.closed.is_some() {
                return None;
            }
            vouch(
                (peer.box_id.clone(), state.episode),
                &peer.fingerprint,
                &peer.fleet_record_ed25519,
            )
        });
        // A later member still has to verify what a departed computer wrote. Its
        // own last publication names the key and fingerprint it left with.
        let departed = proof.anchors.keys().filter_map(|subject| {
            let listed = view.current.iter().find(|peer| peer.box_id == subject.0);
            if &subject.0 == own_box
                || listed.is_some_and(|peer| !peer.verified_by_person)
                || proof
                    .timeline
                    .closed_at(subject)
                    .is_none_or(|end| end > applied)
            {
                return None;
            }
            let (_, last) = proof.last_publication.get(subject)?;
            let key = Key {
                version: last.version.clone(),
                public: last.public.clone(),
            };
            vouch(subject.clone(), &last.fingerprint, &key)
        });
        let next = peers.chain(departed).find(|vouch| {
            proof
                .vouches
                .get(&(own_box.clone(), vouch.subject()))
                .is_none_or(|last| last.writer_ep != episode || last.body != *vouch)
        });
        next.map(|vouch| (episode, vouch))
    }
}
