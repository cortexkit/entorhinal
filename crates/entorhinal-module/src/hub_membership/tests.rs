use super::*;
use crate::hub_write::tests::TestKeys;

pub(crate) fn anchor(box_id: &str, keys: &TestKeys) -> PeerAnchor {
    PeerAnchor {
        box_id: box_id.into(),
        fingerprint: format!("fingerprint-{box_id}"),
        generation: Some(1),
        fleet_record_ed25519: Key {
            version: keys.key_version(),
            public: keys.public_hex(),
        },
        verified_by_person: true,
    }
}

pub(crate) struct Roster(pub Vec<PeerAnchor>);

#[async_trait]
impl PeerKeysRead for Roster {
    async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError> {
        Ok(self.0.clone())
    }
    async fn own_fingerprint(&self) -> Result<String, HandlerError> {
        Ok("self-fingerprint".into())
    }
}

pub(crate) struct ChangingRoster(pub watch::Sender<Vec<PeerAnchor>>);

#[async_trait]
impl PeerKeysRead for ChangingRoster {
    async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError> {
        Ok(self.0.borrow().clone())
    }

    async fn own_fingerprint(&self) -> Result<String, HandlerError> {
        Ok("self-fingerprint".into())
    }

    fn peer_key_updates(
        self: Arc<Self>,
    ) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>> {
        stream::unfold(self.0.subscribe(), |mut roster| async {
            roster.changed().await.ok()?;
            let peers = roster.borrow_and_update().clone();
            Some((Ok(peers), roster))
        })
        .boxed()
    }
}

use crate::fleet_record::Header;
use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use serde_json::json;

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "cccccccccccccccccccccccccccccccc";
const D: &str = "dddddddddddddddddddddddddddddddd";

async fn entry_bytes(
    sequence: u64,
    writer: (&str, u64),
    keys: &Arc<TestKeys>,
    kind: &str,
    body: Value,
) -> Vec<u8> {
    let signer = ClaustrumCredentialResolver::with_target(keys.clone(), 0);
    let prepared = fleet_record::prepare(
        &signer,
        keys.as_ref(),
        &Header {
            kind: kind.into(),
            key: LOG_KEY.into(),
            writer: writer.0.into(),
            writer_ep: writer.1,
            entry_id: format!("{sequence:032x}"),
        },
        &body,
    )
    .await
    .unwrap();
    prepared.into_bytes()
}

async fn candidate(
    sequence: u64,
    writer: (&str, u64),
    keys: &Arc<TestKeys>,
    kind: &str,
    body: Value,
) -> (u64, Candidate) {
    let bytes = entry_bytes(sequence, writer, keys, kind, body).await;
    let record = UnverifiedRecord::parse(LOG_KEY, &bytes).unwrap();
    let event = Event::decode(&record).unwrap();
    (sequence, Candidate { record, event })
}

/// The id `candidate` gives the entry at sequence 1.
const FLEET: &str = "00000000000000000000000000000001";

fn seen_by<'a>(own_box: &'a str, roster: &'a [PeerAnchor]) -> Direct<'a> {
    Direct {
        own_box,
        fleet_id: Some(FLEET),
        roster,
    }
}

fn removal(target: &str, keys: &TestKeys) -> Value {
    json!({"box_id":target,"removal_id":format!("remove-{target}"),"epoch":2,
           "key_history":[{"version":keys.key_version(),"pub":keys.public_hex()}]})
}

#[tokio::test]
async fn hub_membership_transitive_removal_proofs_are_order_independent_and_revoke_outside_episode()
{
    let a = Arc::new(TestKeys::with_seed(10));
    let b = Arc::new(TestKeys::with_seed(11));
    let c = TestKeys::with_seed(12);
    let d = TestKeys::with_seed(13);
    let current = [anchor(A, &a)];
    let mut states = Vec::new();
    for order in [[1, 2, 3], [3, 2, 1], [2, 1, 3]] {
        let mut candidates = BTreeMap::new();
        for sequence in order {
            let (writer, keys, target, removed) = match sequence {
                1 => (B, &b, C, &c),
                2 => (A, &a, B, b.as_ref()),
                _ => (B, &b, D, &d),
            };
            let (sequence, candidate) = candidate(
                sequence,
                (writer, 0),
                keys,
                "member.removed",
                removal(target, removed),
            )
            .await;
            candidates.insert(sequence, candidate);
        }
        let (proof, _) = resolve(&candidates, &[], &current, 3, &seen_by(A, &current)).unwrap();
        assert_eq!(proof.verified.keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert!(proof.history.contains_key(&(C.into(), 0)));
        assert!(!proof.history.contains_key(&(D.into(), 0)));
        states.push(proof);
    }
    assert_eq!(states[0], states[1]);
    assert_eq!(states[0], states[2]);
}

#[tokio::test]
async fn hub_membership_current_anchor_and_reused_key_are_scoped_to_the_readmitted_episode() {
    let a = Arc::new(TestKeys::with_seed(17));
    let b = Arc::new(TestKeys::with_seed(18));
    let mut candidates = BTreeMap::new();
    candidates.extend([
        candidate(1, (B, 0), &b, "member.removed", removal(A, &a)).await,
        candidate(2, (B, 0), &b, "member.admitted", json!({"box_id":A,"after_removal_id":format!("remove-{A}"),"request_id":"rejoin"})).await,
        candidate(4, (A, 1), &a, "member.key", json!({"box_id":A,"fingerprint":"new-fingerprint","version":a.key_version(),"pub":a.public_hex(),"history":[{"version":a.key_version(),"pub":a.public_hex()}]})).await,
    ]);
    let current = [anchor(A, &a), anchor(B, &b)];
    let (proof, persisted) = resolve(&candidates, &[], &current, 4, &seen_by(A, &current)).unwrap();
    assert_eq!(
        persisted
            .iter()
            .find(|anchor| anchor.box_id == A)
            .unwrap()
            .episode,
        1
    );
    assert!(!proof.anchors.contains_key(&(A.into(), 0)));
    assert!(proof.history.contains_key(&(A.into(), 0)));
    assert!(proof.history.contains_key(&(A.into(), 1)));
    let sign = ClaustrumCredentialResolver::with_target(a.clone(), 0);
    let ordinary = fleet_record::prepare(
        &sign,
        a.as_ref(),
        &Header {
            kind: "member.set_name".into(),
            key: LOG_KEY.into(),
            writer: A.into(),
            writer_ep: 1,
            entry_id: "00112233445566778899aabbccddeeff".into(),
        },
        &json!({"op":"member.set_name","author":A,"display_name":"A"}),
    )
    .await
    .unwrap();
    let record = UnverifiedRecord::parse(LOG_KEY, &ordinary.into_bytes()).unwrap();
    assert_eq!(
        proof.log_key(&record, 3).unwrap_err().code,
        "signature_invalid"
    );
    assert_eq!(proof.log_key(&record, 5).unwrap(), a.public_hex());
}

fn key(keys: &TestKeys) -> Key {
    Key {
        version: keys.key_version(),
        public: keys.public_hex(),
    }
}

pub(crate) fn own_key(box_id: &str, keys: &TestKeys) -> Value {
    json!({"box_id":box_id,"fingerprint":box_id,"version":keys.key_version(),
           "pub":keys.public_hex(),"history":[key(keys)]})
}

/// A vouch whose current key is the last of `keys`.
fn vouch(subject: (&str, u64), keys: &[&TestKeys]) -> Value {
    let current = key(keys.last().unwrap());
    json!({"vouch_kind":"ck-fleet-member-vouch/v1","fleet_id":FLEET,"box_id":subject.0,
           "fingerprint":subject.0,"episode":subject.1,"version":current.version,"pub":current.public,
           "history":keys.iter().map(|keys| key(keys)).collect::<Vec<_>>()})
}

async fn record(
    at: &str,
    writer: (&str, u64),
    keys: &Arc<TestKeys>,
    kind: &str,
) -> UnverifiedRecord {
    let prepared = fleet_record::prepare(
        &ClaustrumCredentialResolver::with_target(keys.clone(), 0),
        keys.as_ref(),
        &Header {
            kind: kind.into(),
            key: at.into(),
            writer: writer.0.into(),
            writer_ep: writer.1,
            entry_id: "ab".repeat(16),
        },
        &json!({"op":kind}),
    )
    .await
    .unwrap();
    UnverifiedRecord::parse(at, &prepared.into_bytes()).unwrap()
}

/// What `C`, or another computer, makes of the signed membership entries.
struct Log {
    entries: BTreeMap<u64, Candidate>,
    persisted: Vec<HubAnchor>,
    roster: Vec<PeerAnchor>,
}

impl Log {
    fn new(roster: Vec<PeerAnchor>) -> Self {
        Self {
            entries: BTreeMap::new(),
            persisted: Vec::new(),
            roster,
        }
    }

    async fn add(
        &mut self,
        sequence: u64,
        writer: (&str, u64),
        keys: &Arc<TestKeys>,
        kind: &str,
        body: Value,
    ) {
        let (sequence, entry) = candidate(sequence, writer, keys, kind, body).await;
        self.entries.insert(sequence, entry);
    }

    async fn vouch(&mut self, sequence: u64, voucher: &str, keys: &Arc<TestKeys>, body: Value) {
        self.add(sequence, (voucher, 0), keys, "member.vouch", body)
            .await;
    }

    fn proof(&self) -> Proof {
        let (proof, _) = resolve(
            &self.entries,
            &self.persisted,
            &self.roster,
            100,
            &seen_by(C, &self.roster),
        )
        .unwrap();
        proof
    }

    /// The key that verifies an ordinary entry at `sequence`, or the refusal.
    async fn key_at(
        &self,
        sequence: u64,
        writer: (&str, u64),
        keys: &Arc<TestKeys>,
    ) -> Result<String, String> {
        let record = record(LOG_KEY, writer, keys, "member.set_name").await;
        self.proof()
            .log_key(&record, sequence)
            .map_err(|error| error.code)
    }

    fn saved_anchor(&mut self, box_id: &str, keys: &TestKeys) {
        self.persisted.push(HubAnchor {
            box_id: box_id.into(),
            episode: 0,
            version: keys.key_version(),
            public_key: entorhinal_catalog::decode_hex::<32>(&keys.public_hex())
                .unwrap()
                .to_vec(),
        });
    }
}

fn keys(seed: u8) -> Arc<TestKeys> {
    Arc::new(TestKeys::with_seed(seed))
}

fn introduced(box_id: &str, keys: &TestKeys) -> PeerAnchor {
    PeerAnchor {
        verified_by_person: false,
        ..anchor(box_id, keys)
    }
}

#[tokio::test]
async fn hub_membership_vouch_after_the_entries_it_explains_verifies_them() {
    let (a, b) = (keys(20), keys(21));
    let mut log = Log::new(vec![anchor(A, &a)]);
    log.add(2, (B, 0), &b, "member.key", own_key(B, &b)).await;
    assert_eq!(
        log.key_at(3, (B, 0), &b).await.unwrap_err(),
        "writer_unknown"
    );

    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    let proof = log.proof();
    assert_eq!(
        proof.log_key(&log.entries[&2].record, 2).unwrap(),
        b.public_hex()
    );
    assert_eq!(
        proof.log_key(&log.entries[&4].record, 4).unwrap(),
        a.public_hex()
    );
    assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(proof.published[&(B.into(), 0)], 2);
    assert!(!proof
        .anchors
        .keys()
        .chain(proof.history.keys())
        .any(|(id, _)| id == B));
    assert!(
        proof.fingerprints.is_empty(),
        "the log fingerprint of a vouched computer is not proven"
    );
}

#[tokio::test]
async fn hub_membership_direct_knowledge_wins_over_any_vouch() {
    let (a, b, wrong) = (keys(20), keys(21), keys(29));
    let mut log = Log::new(vec![anchor(A, &a), anchor(B, &b)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&wrong])).await;
    assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(
        log.key_at(5, (B, 0), &wrong).await.unwrap_err(),
        "writer_unknown"
    );

    // The same holds once only the saved key from that pairing is left.
    log.roster.pop();
    log.saved_anchor(B, &b);
    assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(
        log.key_at(5, (B, 0), &wrong).await.unwrap_err(),
        "writer_unknown"
    );
    assert!(log.proof().vouched.is_empty());

    // A vouch about this computer never adds a key for it either.
    let mut log = Log::new(vec![anchor(A, &a)]);
    log.vouch(4, A, &a, vouch((C, 0), &[&wrong])).await;
    assert_eq!(
        log.key_at(5, (C, 0), &wrong).await.unwrap_err(),
        "writer_unknown"
    );
}

#[tokio::test]
async fn hub_membership_vouch_is_one_hop_long() {
    let (a, b, d) = (keys(20), keys(21), keys(22));
    let mut log = Log::new(vec![anchor(A, &a)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    log.vouch(5, B, &b, vouch((D, 0), &[&d])).await;
    assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(
        log.key_at(6, (D, 0), &d).await.unwrap_err(),
        "writer_unknown"
    );
    // The refused vouch is still a valid entry, so it does not stop the log.
    let proof = log.proof();
    assert_eq!(
        proof.log_key(&log.entries[&5].record, 5).unwrap(),
        b.public_hex()
    );

    // A key list inside a vouched computer's removal would be a second hop too.
    // The removal itself counts.
    log.add(7, (B, 0), &b, "member.removed", removal(D, &d))
        .await;
    assert_eq!(
        log.key_at(6, (D, 0), &d).await.unwrap_err(),
        "writer_unknown"
    );
    assert_eq!(
        log.key_at(8, (D, 0), &d).await.unwrap_err(),
        "member_episode_invalid"
    );
}

#[tokio::test]
async fn hub_membership_introduced_computer_signs_for_itself_but_cannot_vouch() {
    let (a, b) = (keys(20), keys(21));
    let mut log = Log::new(vec![introduced(A, &a)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    assert_eq!(log.key_at(5, (A, 0), &a).await.unwrap(), a.public_hex());
    assert!(log.proof().log_key(&log.entries[&4].record, 4).is_ok());
    assert_eq!(
        log.key_at(3, (B, 0), &b).await.unwrap_err(),
        "writer_unknown"
    );

    // Neither can one that left the roster without being removed.
    log.roster.clear();
    log.saved_anchor(A, &a);
    assert_eq!(log.key_at(5, (A, 0), &a).await.unwrap(), a.public_hex());
    assert_eq!(
        log.key_at(3, (B, 0), &b).await.unwrap_err(),
        "writer_unknown"
    );
}

#[tokio::test]
async fn hub_membership_vouchers_agree_across_a_rotation_and_a_new_fingerprint() {
    let (a, d, old, new) = (keys(20), keys(22), keys(23), keys(24));
    for (first, second) in [(A, D), (D, A)] {
        let mut log = Log::new(vec![anchor(A, &a), anchor(D, &d)]);
        let signer = |id| if id == A { &a } else { &d };
        log.vouch(4, first, signer(first), vouch((B, 0), &[&old]))
            .await;
        let mut rotated = vouch((B, 0), &[&old, &new]);
        rotated["fingerprint"] = json!("9".repeat(32));
        log.vouch(5, second, signer(second), rotated).await;
        assert_eq!(log.key_at(3, (B, 0), &old).await.unwrap(), old.public_hex());
        assert_eq!(log.key_at(6, (B, 0), &new).await.unwrap(), new.public_hex());
    }
}

#[tokio::test]
async fn hub_membership_vouchers_with_unrelated_keys_are_refused_by_name() {
    let (a, d, b, evil) = (keys(20), keys(22), keys(21), keys(29));
    let mut log = Log::new(vec![anchor(A, &a), anchor(D, &d)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    log.vouch(5, D, &d, vouch((B, 0), &[&evil])).await;
    for signer in [&b, &evil] {
        let record = record(LOG_KEY, (B, 0), signer, "member.set_name").await;
        let error = log.proof().log_key(&record, 6).unwrap_err();
        assert_eq!(error.code, "vouch_conflict");
        assert_eq!(
            error.detail.unwrap(),
            json!({"subject_box_id":B,"vouchers":[A, D]})
        );
        assert!(error
            .message
            .contains(&format!("pair this computer directly with {B}")));
    }
    // A voucher's later vouch replaces its earlier one and can settle this.
    log.vouch(6, D, &d, vouch((B, 0), &[&b])).await;
    assert_eq!(log.key_at(7, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(
        log.key_at(7, (B, 0), &evil).await.unwrap_err(),
        "writer_unknown"
    );
    // Pairing directly settles it as well.
    log.vouch(7, D, &d, vouch((B, 0), &[&evil])).await;
    assert_eq!(
        log.key_at(8, (B, 0), &b).await.unwrap_err(),
        "vouch_conflict"
    );
    log.roster.push(anchor(B, &b));
    assert_eq!(log.key_at(8, (B, 0), &b).await.unwrap(), b.public_hex());
}

#[tokio::test]
async fn hub_membership_vouch_that_contradicts_a_signed_removal_is_refused() {
    let (a, d, b, evil) = (keys(20), keys(22), keys(21), keys(29));
    for (vouched, code) in [(&b, None), (&evil, Some("vouch_conflict"))] {
        let mut log = Log::new(vec![anchor(A, &a), anchor(D, &d)]);
        log.add(5, (D, 0), &d, "member.removed", removal(B, &b))
            .await;
        log.vouch(6, A, &a, vouch((B, 0), &[vouched])).await;
        // The removal's own key list proves the old key without any vouch.
        assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
        let result = log.key_at(3, (B, 0), vouched).await;
        assert_eq!(result.err().as_deref(), code);
    }
}

#[tokio::test]
async fn hub_membership_vouch_cannot_readmit_a_removed_computer() {
    let (a, b) = (keys(20), keys(21));
    let mut log = Log::new(vec![anchor(A, &a)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    let mut removed = removal(B, &b);
    removed["key_history"] = json!([]);
    log.add(6, (A, 0), &a, "member.removed", removed).await;
    assert_eq!(log.key_at(5, (B, 0), &b).await.unwrap(), b.public_hex());
    assert_eq!(
        log.key_at(7, (B, 0), &b).await.unwrap_err(),
        "member_episode_invalid"
    );

    log.add(
        8,
        (A, 0),
        &a,
        "member.admitted",
        json!({"box_id":B,"after_removal_id":format!("remove-{B}"),"request_id":"rejoin"}),
    )
    .await;
    log.add(9, (B, 1), &b, "member.key", own_key(B, &b)).await;
    let proof = log.proof();
    assert_eq!(
        proof.log_key(&log.entries[&9].record, 9).unwrap_err().code,
        "writer_unknown"
    );
    assert_eq!(
        log.key_at(10, (B, 1), &b).await.unwrap_err(),
        "writer_unknown"
    );
    assert_eq!(
        log.key_at(10, (B, 0), &b).await.unwrap_err(),
        "member_episode_invalid"
    );

    // A vouch for the new episode covers it, after the computer's own key entry.
    log.vouch(11, A, &a, vouch((B, 1), &[&b])).await;
    assert_eq!(
        log.key_at(9, (B, 1), &b).await.unwrap_err(),
        "signature_invalid"
    );
    assert_eq!(log.key_at(10, (B, 1), &b).await.unwrap(), b.public_hex());
}

#[tokio::test]
async fn hub_membership_removed_voucher_covers_only_entries_before_its_removal() {
    let (a, b, d) = (keys(20), keys(21), keys(22));
    let node = format!("node.{B}");
    let record = record(&node, (B, 0), &b, "node").await;
    let mut log = Log::new(vec![anchor(A, &a), anchor(D, &d)]);
    log.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    assert_eq!(
        log.proof().vouched_node_key(&record, 6),
        Some(b.public_hex().as_str())
    );

    log.add(6, (D, 0), &d, "member.removed", removal(A, &a))
        .await;
    // The roster drops a removed computer; its saved key says it was paired.
    let mut left = Log::new(vec![anchor(D, &d)]);
    left.saved_anchor(A, &a);
    left.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    left.add(6, (D, 0), &d, "member.removed", removal(A, &a))
        .await;
    for log in [&log, &left] {
        assert_eq!(log.key_at(5, (B, 0), &b).await.unwrap(), b.public_hex());
        assert_eq!(
            log.key_at(7, (B, 0), &b).await.unwrap_err(),
            "writer_unknown"
        );
        assert_eq!(log.proof().vouched_node_key(&record, 7), None);
        assert!(log.proof().vouched_members(7).is_empty());
    }

    // Another voucher that is still a member keeps the key usable.
    log.vouch(8, D, &d, vouch((B, 0), &[&b])).await;
    assert_eq!(log.key_at(7, (B, 0), &b).await.unwrap(), b.public_hex());
    assert!(log.proof().vouched_node_key(&record, 8).is_some());
}

#[tokio::test]
async fn hub_membership_vouched_computer_can_remove_its_only_voucher() {
    let (a, b) = (keys(20), keys(21));
    let mut listed = Log::new(vec![anchor(A, &a)]);
    listed.vouch(4, A, &a, vouch((B, 0), &[&b])).await;
    listed
        .add(10, (B, 0), &b, "member.removed", removal(A, &a))
        .await;
    // Callosum drops the removed computer, before or after this log is read.
    let mut dropped = Log::new(vec![]);
    dropped.saved_anchor(A, &a);
    dropped.entries = std::mem::take(&mut listed.entries);
    for listed in [true, false] {
        dropped.roster = if listed { vec![anchor(A, &a)] } else { vec![] };
        let proof = dropped.proof();
        assert_eq!(proof.timeline.closed_at(&(A.into(), 0)), Some(10));
        assert_eq!(
            proof.log_key(&dropped.entries[&10].record, 10).unwrap(),
            b.public_hex()
        );
        assert_eq!(dropped.key_at(9, (B, 0), &b).await.unwrap(), b.public_hex());
        assert_eq!(
            dropped.key_at(11, (B, 0), &b).await.unwrap_err(),
            "writer_unknown"
        );
        assert_eq!(
            dropped.key_at(11, (A, 0), &a).await.unwrap_err(),
            "member_episode_invalid"
        );
    }
}

#[tokio::test]
async fn hub_membership_vouch_from_another_fleet_is_ignored() {
    let (a, b) = (keys(20), keys(21));
    let mut foreign = vouch((B, 0), &[&b]);
    foreign["fleet_id"] = json!("f".repeat(32));
    let mut log = Log::new(vec![anchor(A, &a)]);
    log.vouch(4, A, &a, foreign.clone()).await;
    assert!(log.proof().log_key(&log.entries[&4].record, 4).is_ok());
    assert_eq!(
        log.key_at(3, (B, 0), &b).await.unwrap_err(),
        "writer_unknown"
    );
    // A replayed vouch doesn't displace the one for this fleet.
    log.vouch(5, A, &a, vouch((B, 0), &[&b])).await;
    log.vouch(6, A, &a, foreign).await;
    assert_eq!(log.key_at(3, (B, 0), &b).await.unwrap(), b.public_hex());
}

#[tokio::test]
async fn hub_membership_vouch_body_is_checked_strictly() {
    let (a, b, other) = (keys(20), keys(21), keys(29));
    let good = vouch((B, 0), &[&b]);
    let decode = |body: Value| async {
        let bytes = entry_bytes(4, (A, 0), &a, "member.vouch", body).await;
        Candidate::parse(&bytes).is_some()
    };
    assert!(decode(good.clone()).await);
    for (field, value) in [
        ("vouch_kind", json!("ck-fleet-member-vouch/v2")),
        ("fleet_id", json!("1")),
        ("box_id", json!(A)),
        ("box_id", json!("B".repeat(32))),
        ("fingerprint", json!("AB".repeat(16))),
        ("episode", json!(entorhinal_catalog::MAX_SAFE_INTEGER + 1)),
        ("version", json!(other.key_version())),
        ("pub", json!(other.public_hex())),
        ("history", json!([])),
        ("history", json!([key(&other)])),
        ("history", json!([key(&b), key(&b)])),
        ("extra", json!(true)),
    ] {
        let mut bad = good.clone();
        bad[field] = value.clone();
        // Canonical JSON can't hold this number, so no signed entry has it.
        if field == "episode" {
            assert!(!serde_json::from_value::<MemberVouch>(bad).unwrap().valid(A));
        } else {
            assert!(!decode(bad).await, "{field}: {value}");
        }
    }
}

/// The hub log as another computer would fetch it.
#[derive(Default)]
struct HubLog(std::sync::Mutex<Vec<Vec<u8>>>);

impl Transport for HubLog {
    async fn log_entry(&self, sequence: u64, _: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
        Ok(self.0.lock().unwrap().get(sequence as usize - 1).cloned())
    }
    async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(self.0.lock().unwrap().len() as u64)
    }
    async fn kv_entry(
        &self,
        _: &str,
        _: Instant,
    ) -> Result<Option<crate::hub_write::KvEntry>, HandlerError> {
        unreachable!()
    }
    async fn kv_fence_entry(
        &self,
        _: &str,
        _: Instant,
    ) -> Result<Option<crate::hub_write::KvEntry>, HandlerError> {
        unreachable!()
    }
    async fn send(
        &self,
        _: &entorhinal_core::hub_store::HubAttemptWrite,
        _: &str,
        _: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        unreachable!()
    }
}

struct Reader {
    membership: Membership<HubLog>,
    store: entorhinal_core::RegistryStore,
    /// The SQL runner holds this slot weakly.
    _slot: Arc<std::sync::Mutex<Option<entorhinal_core::RegistryStore>>>,
    _dir: Scratch,
}

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Reader {
    fn new(own_box: &str, own: &Arc<TestKeys>, roster: Vec<PeerAnchor>) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor("hub-member-vouch");
        let store = entorhinal_core::RegistryStore::open(&descriptor).unwrap();
        let slot = Arc::new(std::sync::Mutex::new(Some(store.clone())));
        let membership = Membership::new(
            Arc::new(HubLog::default()),
            crate::hub_write::HubSql::new(&slot, Arc::default()),
            AnchorSource {
                peers: Arc::new(Roster(roster)),
                own_box: own_box.into(),
                signer: Arc::new(ClaustrumCredentialResolver::with_target(own.clone(), 0)),
            },
        );
        Self {
            membership,
            store,
            _slot: slot,
            _dir: Scratch(dir),
        }
    }

    async fn append(
        &self,
        writer: (&str, u64),
        keys: &Arc<TestKeys>,
        kind: &str,
        body: Value,
    ) -> u64 {
        let sequence = self.head() + 1;
        let bytes = entry_bytes(sequence, writer, keys, kind, body).await;
        self.membership.transport.0.lock().unwrap().push(bytes);
        sequence
    }

    fn head(&self) -> u64 {
        self.membership.transport.0.lock().unwrap().len() as u64
    }

    async fn discover(&self) {
        self.membership.discover(self.head(), soon()).await.unwrap();
    }

    async fn next_vouch(&self) -> Option<(u64, Value)> {
        self.membership
            .next_vouch(self.head(), soon())
            .await
            .unwrap()
            .map(|(episode, vouch)| (episode, serde_json::to_value(vouch).unwrap()))
    }
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

fn name(author: &str) -> Value {
    json!({"op":"member.set_name","author":author,"display_name":"Name"})
}

#[tokio::test]
async fn hub_membership_vouched_key_reads_only_shared_op_support_and_is_never_saved() {
    let (a, b, c) = (keys(20), keys(21), keys(22));
    let reader = Reader::new(C, &c, vec![anchor(A, &a)]);
    reader.append((A, 0), &a, "member.set_name", name(A)).await;
    reader
        .append((B, 0), &b, "member.key", own_key(B, &b))
        .await;
    let vouched_at = reader
        .append((A, 0), &a, "member.vouch", vouch((B, 0), &[&b]))
        .await;
    reader.discover().await;

    let sights = [
        Sight::FirstOrAfterGap,
        Sight::ReplacesCached,
        Sight::ReconfirmsCached,
        Sight::SharedOpSupport,
    ];
    let records = [
        ("wrapreq", format!("wrapreq.{B}")),
        ("wrap", format!("wrap.1.{B}.{C}")),
        ("wrapjoin", format!("wrapjoin.{C}.request")),
        ("epoch", "epoch".into()),
        ("residence", "residence.agent".into()),
        ("role", "role.studio".into()),
        ("roleprefer", "roleprefer.studio".into()),
        ("rolehandback", "rolehandback.studio".into()),
        ("move", "move.cut".into()),
        // A vouch does not let a writer publish another computer's signals.
        ("node", format!("node.{A}")),
        ("nodehold", format!("nodehold.{A}")),
    ];
    for (kind, at) in &records {
        let bytes = record(at, (B, 0), &b, kind).await;
        for sight in sights {
            let key = reader.membership.kv_key(&bytes, vouched_at, sight);
            assert_eq!(key.unwrap(), None, "{at}");
        }
    }
    let mut signals = Vec::new();
    for kind in ["node", "nodehold"] {
        let support = record(&format!("{kind}.{B}"), (B, 0), &b, kind).await;
        for sight in sights {
            let key = reader.membership.kv_key(&support, vouched_at, sight);
            let read_only = matches!(sight, Sight::SharedOpSupport);
            assert_eq!(key.unwrap(), read_only.then(|| b.public_hex()), "{kind}");
        }
        signals.push(support);
    }

    // A shared operation waits for the vouched computer. Nothing else counts it.
    let membership = &reader.membership;
    let ids = |members: Option<Vec<(String, u64)>>| {
        let mut ids: Vec<_> = members.unwrap().into_iter().map(|(id, _)| id).collect();
        ids.sort();
        ids
    };
    assert_eq!(ids(membership.shared_op_members(vouched_at)), [A, B, C]);
    assert_eq!(ids(membership.current_member_episodes(vouched_at)), [A, C]);
    assert_eq!(membership.current_member_episode(B, vouched_at), None);
    assert!(membership.require_known_member(B, 0, vouched_at).is_err());
    assert_eq!(membership.box_for_fingerprint(B, vouched_at), None);
    let anchors = reader.store.hub_anchors().unwrap();
    assert!(anchors.iter().all(|anchor| anchor.box_id != B));

    let removed = reader
        .append((A, 0), &a, "member.removed", removal(A, &a))
        .await;
    reader.discover().await;
    for signal in &signals {
        let key = membership.kv_key(signal, removed, Sight::SharedOpSupport);
        assert_eq!(key.unwrap(), None);
    }
    assert_eq!(ids(membership.shared_op_members(removed)), [C]);
}

#[tokio::test]
async fn hub_membership_vouches_are_drafted_once_for_person_paired_computers() {
    let (a, b, b_new, c, d) = (keys(20), keys(21), keys(24), keys(22), keys(23));
    let paired = |box_id: &str, keys: &TestKeys| PeerAnchor {
        fingerprint: box_id.into(),
        ..anchor(box_id, keys)
    };
    let mut roster = vec![
        paired(B, &b),
        PeerAnchor {
            verified_by_person: false,
            ..paired(C, &c)
        },
        paired(D, &d),
    ];
    let mut reader = Reader::new(A, &a, roster.clone());
    reader.append((A, 0), &a, "member.set_name", name(A)).await;
    for (id, keys) in [(B, &b), (C, &c), (D, &d)] {
        reader
            .append((id, 0), keys, "member.key", own_key(id, keys))
            .await;
    }
    for (subject, keys) in [(B, &b), (D, &d)] {
        reader.discover().await;
        let (episode, body) = reader.next_vouch().await.unwrap();
        assert_eq!((episode, &body), (0, &vouch((subject, 0), &[keys])));
        reader.append((A, 0), &a, "member.vouch", body).await;
        assert_eq!(
            reader.next_vouch().await.unwrap().1["box_id"],
            subject,
            "not known until discovery reads it"
        );
    }
    reader.discover().await;
    assert_eq!(
        reader.next_vouch().await,
        None,
        "never for an introduced one"
    );

    // A rotation is vouched again, with the earlier key still in the history.
    roster[0] = paired(B, &b_new);
    reader.membership.source.peers = Arc::new(Roster(roster.clone()));
    reader.discover().await;
    let (_, body) = reader.next_vouch().await.unwrap();
    let mut rotated = vouch((B, 0), &[&b, &b_new]);
    rotated["history"]
        .as_array_mut()
        .unwrap()
        .sort_by(|a, b| a["version"].as_str().cmp(&b["version"].as_str()));
    assert_eq!(body, rotated);
    reader.append((A, 0), &a, "member.vouch", body).await;

    // A departed computer keeps its vouch, so later members can still read what
    // it wrote. One removed before it was vouched for gets one then.
    reader
        .append((A, 0), &a, "member.removed", removal(D, &d))
        .await;
    roster.pop();
    reader.membership.source.peers = Arc::new(Roster(roster));
    reader.discover().await;
    assert_eq!(reader.next_vouch().await, None);
    let last = reader
        .membership
        .view
        .write()
        .unwrap()
        .proof
        .vouches
        .remove(&(A.into(), (D.into(), 0)));
    assert!(last.is_some());
    assert_eq!(reader.next_vouch().await.unwrap().1, vouch((D, 0), &[&d]));
}

#[tokio::test]
async fn hub_membership_upgraded_build_finds_a_vouch_an_older_scan_skipped() {
    let (a, b, c) = (keys(20), keys(21), keys(22));
    for applied in [None, Some(1)] {
        let reader = Reader::new(C, &c, vec![anchor(A, &a)]);
        reader.append((A, 0), &a, "member.set_name", name(A)).await;
        let held = reader
            .append((B, 0), &b, "member.key", own_key(B, &b))
            .await;
        let vouch_at = reader
            .append((A, 0), &a, "member.vouch", vouch((B, 0), &[&b]))
            .await;
        // What a build without `member.vouch` saves after reading all three:
        // one row for the key entry it knows, and its cursor.
        let known = reader.membership.transport.0.lock().unwrap()[1].clone();
        reader
            .store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO hub_membership_scan(sequence,candidate) VALUES(2,?1),(3,NULL)",
                    [&known],
                )?;
                if let Some(applied) = applied {
                    tx.execute(
                        "UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=?1,last_seen_head=?1",
                        [applied],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        reader.discover().await;
        let record = UnverifiedRecord::parse(LOG_KEY, &known).unwrap();
        assert_eq!(
            reader.membership.log_key(&record, held).unwrap(),
            b.public_hex()
        );
        // The repaired scan is not read again.
        let saved = reader.store.hub_membership_scan().unwrap();
        assert_eq!(saved.through, vouch_at);
        assert_eq!(
            saved
                .candidates
                .iter()
                .map(|(at, _)| *at)
                .collect::<Vec<_>>(),
            [held, vouch_at]
        );
    }
}

#[test]
fn hub_membership_vouch_conflict_and_blocked_vouches_show_in_health() {
    let health = Arc::new(crate::HealthGauges::default());
    crate::hub_transport::Hub::new(crate::log_client::SubcConnector::default(), health.clone())
        .activate();
    let report = || {
        let mut metrics = json!({});
        health.hub.report(&mut metrics);
        metrics
    };
    let quiet = report();
    assert!(quiet.get("hubLogHold").is_none() && quiet.get("hubVouchBlockedBy").is_none());

    let vouchers = BTreeSet::from([A.to_owned(), D.to_owned()]);
    health
        .hub
        .set_log_hold(Some(&super::vouch::conflict(B, &vouchers)));
    health.hub.set_vouch_blocked_by(vec!["Studio Mac".into()]);
    let metrics = report();
    assert_eq!(
        metrics["hubLogHold"],
        json!({"code":"vouch_conflict","writer":B,"vouchers":[A, D]})
    );
    assert_eq!(metrics["hubVouchBlockedBy"], json!(["Studio Mac"]));
    health.hub.set_log_hold(None);
    health.hub.set_vouch_blocked_by(Vec::new());
    assert_eq!(report(), quiet);
}
