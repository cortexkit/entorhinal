use std::{
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64},
};

use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use entorhinal_core::hub_store::{HubAttemptSend, HubAttemptWrite};

use super::*;
use crate::{
    fleet_record::Header,
    hub_moves::{
        node_hold_key, node_key, Node, NodeHold, NodeHoldEntry, Participant, NODE_HOLD_TTL_MS,
    },
    hub_write::tests::TestKeys,
    move_driver::{advertised_participant, InvalidFormats},
};
use async_nats::jetstream::kv::Entry;
use cortexkit_role_agent_data::describe::{DescribeReply, Formats};
use std::collections::BTreeMap;

mod first_place;
mod lower_revision;
mod reclaim;

impl Residence {
    pub(crate) fn kv_watch_caught_up(&self) -> bool {
        self.watched.read().unwrap().initial
    }

    pub(crate) fn kv_delivery_held(&self, key: &str) -> bool {
        self.watched.read().unwrap().held.contains(key)
    }

    pub(crate) async fn wait_for_kv_watch_caught_up(&self) {
        loop {
            let caught_up = self.link.notified();
            tokio::pin!(caught_up);
            caught_up.as_mut().enable();
            if self.kv_watch_caught_up() {
                return;
            }
            caught_up.await;
        }
    }
}

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const ROLE_KEY: &str = "role.connector_home";
const AGENT: &str = "agent_0000000000000042";
const CREATE_ID: &str = "00000000000000000000000000000042";
const NODE_WITHOUT_FORMATS: &str = concat!(
    r#"{"box":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engram_hub_cuts":true,"participants":["#,
    r#"{"module":"runner","optional":false,"ref_kinds":["session"]}],"v":1,"written_at":0}"#,
);
const NODE_WITH_FORMATS: &str = concat!(
    r#"{"box":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","engram_hub_cuts":true,"participants":["#,
    r#"{"formats":{"reads":["session/2","session/1"],"writes":{"session":"session/2"}},"#,
    r#""module":"runner","optional":false,"ref_kinds":["session"]}],"v":1,"written_at":0}"#,
);

struct Image;

impl SnapshotClaims for Image {
    fn claim(&self, _: &str) -> Option<(Option<String>, i64)> {
        None
    }
    fn hub_ready(&self) -> bool {
        true
    }
}

type ArchiveWrite = (u64, String, u64, Value);
type RecoveryInput = (
    HubSql,
    tokio::sync::mpsc::UnboundedSender<Result<(), String>>,
);

struct TestBackend {
    keys: Arc<TestKeys>,
    applied: AtomicU64,
    writer_episode: AtomicU64,
    peer_episode_closed: AtomicBool,
    writes: AtomicU64,
    reply_code: &'static str,
    reclaim_sends: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Instant>>>,
    advertised_node: std::sync::Mutex<Option<Value>>,
    archive_write: std::sync::Mutex<Option<ArchiveWrite>>,
    restore_write: std::sync::Mutex<Option<ArchiveWrite>>,
    first_place_write: std::sync::Mutex<Option<ArchiveWrite>>,
    fenced_residence: std::sync::Mutex<Option<hub_write::KvEntry>>,
    /// A computer whose membership join entry this backend has not applied
    /// yet: it is neither a current nor a known member.
    joining: std::sync::Mutex<Option<&'static str>>,
    recovery_input: Mutex<Option<RecoveryInput>>,
}

impl TestBackend {
    fn not_joined(&self, holder: &str) -> bool {
        *self.joining.lock().unwrap() == Some(holder)
    }
}

#[async_trait]
impl Backend for TestBackend {
    async fn observe_recovery(
        &self,
        key: &str,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let Some((sql, saved)) = self.recovery_input.lock().unwrap().clone() else {
            return Ok(());
        };
        let scope = crate::hub_recovery::snapshot(&sql, deadline).await?;
        let signer = ClaustrumCredentialResolver::with_target(self.keys.clone(), 0);
        let result = crate::hub_recovery::Service {
            sql,
            snapshot: scope,
            membership: self,
            signer: &signer,
            vault: self.keys.as_ref(),
            machine: A,
            bucket: None,
            deadline,
        }
        .observe_bucket(key, bytes)
        .await;
        saved
            .send(
                result
                    .as_ref()
                    .map(|_| ())
                    .map_err(|error| error.code.clone()),
            )
            .unwrap();
        result
    }
    fn membership_ready(&self) -> bool {
        true
    }
    fn current_member(&self, holder: &str, applied: u64) -> Option<u64> {
        let episode = if holder == A {
            self.writer_episode.load(Ordering::Relaxed)
        } else {
            0
        };
        (!self.episode_closed(holder, episode, applied) && !self.not_joined(holder))
            .then_some(episode)
    }
    fn current_members(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        Some(
            [A, B]
                .into_iter()
                .filter_map(|holder| {
                    self.current_member(holder, applied)
                        .map(|episode| (holder.to_owned(), episode))
                })
                .collect(),
        )
    }
    fn require_known_member(&self, holder: &str, _: u64, _: u64) -> Result<(), HandlerError> {
        if self.not_joined(holder) {
            return Err(HandlerError::new(
                "writer_unknown",
                "join entry not applied",
            ));
        }
        Ok(())
    }
    fn anchor_changes(&self) -> watch::Receiver<u64> {
        watch::channel(0).1
    }
    fn episode_closed(&self, holder: &str, episode: u64, applied: u64) -> bool {
        episode == 0
            && applied >= 2
            && (holder == A || (holder == B && self.peer_episode_closed.load(Ordering::Relaxed)))
    }
    async fn applied(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(self.applied.load(Ordering::Relaxed))
    }
    async fn writer_episode(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(self.writer_episode.load(Ordering::Relaxed))
    }
    async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
        Ok(self.applied.load(Ordering::Relaxed))
    }
    async fn wait_through(&self, _: u64, _: Instant) -> Result<(), HandlerError> {
        Ok(())
    }
    async fn kv_fence_entry(
        &self,
        residence_key: &str,
        _: Instant,
    ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
        assert_eq!(residence_key, key(AGENT));
        Ok(self
            .fenced_residence
            .lock()
            .unwrap()
            .as_ref()
            .map(|entry| hub_write::KvEntry {
                revision: entry.revision,
                value: entry.value.clone(),
            }))
    }
    async fn verify(
        &self,
        key: &str,
        bytes: &[u8],
        _: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        let record = UnverifiedRecord::parse(key, bytes)?.verify(&self.keys.public_hex())?;
        let body = serde_json::from_slice(&record.open(self.keys.as_ref()).await?).unwrap();
        let applied = self.applied.load(Ordering::Relaxed);
        Ok(AcceptedKv {
            writer_current: self.current_member(&record.header().writer, applied)
                == Some(record.header().writer_ep),
            record,
            body,
            applied,
        })
    }
    async fn record_applied(
        &self,
        _: &VerifiedRecord,
        _: u64,
        _: Instant,
    ) -> Result<(), HandlerError> {
        Ok(())
    }
    async fn write(
        &self,
        request: &hub_write::Request<'_>,
        step: &Step,
        _: Option<hub_write::NextStep<'_>>,
        _: Option<&dyn LogReplan>,
        _: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        if let Some(sends) = self
            .reclaim_sends
            .lock()
            .unwrap()
            .as_ref()
            .filter(|_| step.name == RECLAIM)
        {
            let _ = sends.send(Instant::now());
        }
        if step.name == "node.advertise" {
            let Payload::Record { body, .. } = &step.payload else {
                panic!("node advertisement must be a record");
            };
            *self.advertised_node.lock().unwrap() = Some(body.clone());
        }
        if step.name == "archive.transfer" {
            let Payload::Record { kind, body, .. } = &step.payload else {
                panic!("archive swap must write a residence record");
            };
            assert_eq!(kind, "residence");
            *self.archive_write.lock().unwrap() = Some((
                request.writer_ep,
                step.key.clone(),
                step.expected,
                body.clone(),
            ));
            if self.reply_code == "archive_write_ok" {
                return Ok(hub_write::Landed {
                    op_id: CREATE_ID.into(),
                    position: Some(step.expected + 1),
                });
            }
        }
        if step.name == "archive.restore" {
            let Payload::Record { kind, body, .. } = &step.payload else {
                panic!("restore claim must write a residence record");
            };
            assert_eq!(kind, "residence");
            *self.restore_write.lock().unwrap() = Some((
                request.writer_ep,
                step.key.clone(),
                step.expected,
                body.clone(),
            ));
            if self.reply_code == "restore_write_ok" {
                return Ok(hub_write::Landed {
                    op_id: CREATE_ID.into(),
                    position: Some(step.expected + 1),
                });
            }
        }
        if step.name == super::first_place::REPAIR_FIRST_PLACE {
            let Payload::Record { kind, body, .. } = &step.payload else {
                panic!("first residence repair must write a residence record");
            };
            assert_eq!(kind, "residence");
            *self.first_place_write.lock().unwrap() = Some((
                request.writer_ep,
                step.key.clone(),
                step.expected,
                body.clone(),
            ));
            if self.reply_code == "first_place_write_ok" {
                return Ok(hub_write::Landed {
                    op_id: CREATE_ID.into(),
                    position: Some(step.expected + 1),
                });
            }
        }
        if self.reply_code == "kv_history_unavailable" {
            let mut error = HandlerError::new("hub_write_unsettled", "test write reply");
            error.detail =
                Some(json!({"reason":"kv_history_unavailable","revision":step.expected + 1}));
            return Err(error);
        }
        Err(HandlerError::new(self.reply_code, "test write reply"))
    }
}

impl crate::hub_recovery::Proof for TestBackend {
    fn ready(&self, _: u64) -> bool {
        true
    }
    fn own_signing_ep(&self, _: u64) -> Option<u64> {
        Some(0)
    }
    fn episode_at(&self, id: &str, _: u64) -> Option<u64> {
        [A, B].contains(&id).then_some(0)
    }
    fn first_admitted(&self, _: &str, _: u64, _: u64) -> Option<u64> {
        None
    }
    fn closed_at(&self, _: &str, _: u64, _: u64) -> Option<u64> {
        None
    }
    fn signed(&self, envelope: &UnverifiedRecord, _: u64) -> Result<(), HandlerError> {
        if envelope.signed_by(&self.keys.public_hex()) {
            Ok(())
        } else {
            Err(HandlerError::new(
                "signature_invalid",
                "Test signature does not match",
            ))
        }
    }
}

/// Install a ready read-side service over one claim already accepted by the watch.
pub(crate) fn install_observed_claim(handler: &ProjectsHandler, agent: &str, holder: &str) {
    install_observed_body(
        handler,
        agent,
        json!(Record::new(holder, 0, 1, false)),
        b"observed claim",
    );
}

pub(crate) fn install_observed_archive(handler: &ProjectsHandler, agent: &str) {
    install_observed_body(
        handler,
        agent,
        json!({
            "v":1,"holder":{"kind":"archive","archive_id":"de".repeat(16)},
            "gen":2,"writer":A,"forced":false,
        }),
        b"observed claim",
    );
}

pub(crate) async fn observe_restore_claim(handler: &ProjectsHandler, agent: &str, here: bool) {
    let holder = if here { A } else { B };
    let body = json!(Record::new(holder, 0, 1, false));
    let key = key(agent);
    let keys = Arc::new(TestKeys::new());
    let signer = ClaustrumCredentialResolver::with_target(keys.clone(), 0);
    let header = Header {
        kind: "residence".into(),
        key: key.clone(),
        writer: holder.into(),
        writer_ep: 0,
        entry_id: CREATE_ID.into(),
    };
    let bytes = crate::fleet_record::prepare(&signer, keys.as_ref(), &header, &body)
        .await
        .unwrap()
        .into_bytes();
    if let Some(residence) = handler.residence() {
        handler
            .with_store(|store| {
                store.record_hub_kv(&key, 1, Some((&bytes, Some(&body))), (handler.clock)())?;
                Ok(())
            })
            .unwrap();
        residence.watched.write().unwrap().revisions.insert(key, 1);
    } else {
        install_observed_body(handler, agent, body, &bytes);
    }
    handler.commits.notify_waiters();
}

fn install_observed_body(handler: &ProjectsHandler, agent: &str, body: Value, bytes: &[u8]) {
    let store = handler.with_store(|s| Ok(s.clone())).unwrap();
    store
        .apply_entry("fixture.hub_claim", "{}", "test", None, |tx| {
            tx.execute(
                "UPDATE identity_log_state SET state='enabled', hub_log_base=0, hub_ready=1 WHERE id=1",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    store
        .record_hub_kv(
            &key(agent),
            1,
            Some((bytes, Some(&body))),
            (handler.clock)(),
        )
        .unwrap();
    attach_observed_claims(handler, &[agent]);
}

/// Attach a caught-up read service without rewriting its accepted claims.
pub(crate) fn attach_observed_claims(handler: &ProjectsHandler, agents: &[&str]) {
    let store = handler.with_store(|s| Ok(s.clone())).unwrap();
    let revisions = agents
        .iter()
        .map(|agent| {
            let key = key(agent);
            let revision = store.hub_kv_cached(&key).unwrap().unwrap().revision;
            (key, revision)
        })
        .collect();
    let service = Arc::new(Residence {
        backend: Arc::new(TestBackend {
            keys: Arc::new(TestKeys::new()),
            applied: AtomicU64::new(1),
            writer_episode: AtomicU64::new(0),
            peer_episode_closed: AtomicBool::new(false),
            writes: AtomicU64::new(0),
            reply_code: "unexpected_write",
            reclaim_sends: Default::default(),
            advertised_node: Default::default(),
            archive_write: Default::default(),
            restore_write: Default::default(),
            first_place_write: Default::default(),
            fenced_residence: Default::default(),
            joining: Default::default(),
            recovery_input: Default::default(),
        }),
        snapshot: Arc::new(Image),
        box_id: A.into(),
        base: 0,
        sql: HubSql::new(&handler.store, handler.hub_sql.clone()),
        health: handler.health.clone(),
        commits: handler.commits.clone(),
        recovery_wake: Notify::new(),
        watched: RwLock::new(Watched {
            initial: true,
            revisions,
            ..Watched::default()
        }),
        node_overflow: Mutex::default(),
        clock: handler.clock,
        role_leases: Arc::downgrade(&handler.role_leases),
        link: Notify::new(),
        move_wake: Arc::downgrade(&handler.move_wake),
        watches: Arc::downgrade(&handler.watches),
    });
    assert!(service.ready());
    assert!(handler
        .hub_residence
        .lock()
        .unwrap()
        .replace(Running {
            service,
            fenced: false,
            watch: tokio::spawn(std::future::pending()),
            recovery: None,
            permissions: tokio::spawn(std::future::pending()),
            seed: None,
            epochs: None,
        })
        .is_none());
    handler.health.hub_membership.store(1, Ordering::Release);
}

/// Cache `box_id`'s signed `node.<box>` record, written in episode 0, as the
/// watch accepts it, on a residence [`install_observed_claim`] or
/// [`install_observed_archive`] installed.
pub(crate) async fn install_observed_node(handler: &ProjectsHandler, box_id: &str, body: Value) {
    let key = node_key(box_id);
    let keys = Arc::new(TestKeys::new());
    let signer = ClaustrumCredentialResolver::with_target(keys.clone(), 0);
    let header = Header {
        kind: "node".into(),
        key: key.clone(),
        writer: box_id.into(),
        writer_ep: 0,
        entry_id: CREATE_ID.into(),
    };
    let bytes = crate::fleet_record::prepare(&signer, keys.as_ref(), &header, &body)
        .await
        .unwrap()
        .into_bytes();
    let store = handler.with_store(|s| Ok(s.clone())).unwrap();
    store
        .record_hub_kv(
            &key,
            1,
            Some((bytes.as_slice(), Some(&body))),
            (handler.clock)(),
        )
        .unwrap();
    let residence = handler.residence().unwrap();
    residence.watched.write().unwrap().revisions.insert(key, 1);
}

#[test]
fn hub_residence_archived_codec_preserves_computer_body_bytes() {
    let before = concat!(
        r#"{"v":1,"holder":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","holder_ep":0,"gen":1,"#,
        r#""writer":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","forced":false}"#,
    );
    let record: Record = serde_json::from_str(before).unwrap();
    assert_eq!(record.holder.computer(), Some(A));
    assert_eq!(serde_json::to_string(&record).unwrap(), before);
    assert_eq!(
        serde_json::to_string(&Record::new(A, 0, 1, false)).unwrap(),
        before
    );
}

struct Fixture {
    residence: Arc<Residence>,
    slot: Arc<std::sync::Mutex<Option<RegistryStore>>>,
    backend: Arc<TestBackend>,
    clock: Arc<AtomicU64>,
    _leases: Arc<role_leases::Leases>,
    path: PathBuf,
}

#[tokio::test]
async fn hub_recovery_fenced_residence_keeps_old_read_replies_and_saves_bucket_hold() {
    use futures_util::StreamExt as _;

    let f = Fixture::new("fenced-recovery-readiness", "unexpected_write");
    let hub = "1".repeat(64);
    let fleet = "2".repeat(32);
    let incident_id = "3".repeat(32);
    let store = f.residence.sql.test_store();
    store.initialize_hub_join_replay(&hub).unwrap();
    let db = rusqlite::Connection::open(store.store_folder().join("store.db")).unwrap();
    db.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,last_applied_position=1,last_seen_head=1 WHERE id=1", []).unwrap();
    db.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin,entry_id,log_position)
                VALUES('hub.snapshot','{}','log',0,'entorhinal','local','log',?1,1)", [&fleet]).unwrap();
    drop(db);
    let handler = ProjectsHandler::with_runtime("fenced-recovery-readiness".into(), || 0);
    *handler.store.lock().unwrap() = Some(store.clone());
    handler.health.origin.set_daemon(Some(A.into()));
    install_observed_claim(&handler, AGENT, A);
    handler.hub_residence.lock().unwrap().take();
    let fence = f
        .residence
        .sql
        .test_store()
        .record_hub_reconcile_incident(
            &store.reconcile_installed_log().unwrap().unwrap(),
            &entorhinal_core::hub_reconcile::IncidentIdentity {
                incident_id: "5".repeat(32),
                fleet_id: fleet.clone(),
                hub_id: hub.clone(),
                origin: A.into(),
            },
            entorhinal_core::hub_reconcile::Cause::HubLogGap,
            1,
            Some(0),
        )
        .unwrap()
        .unwrap();
    crate::hub_move::restore_reconcile_fence(
        &handler.health,
        store.installed_hub_id().unwrap(),
        &fence,
    );
    let deadline = Instant::now() + BUDGET;
    let reply = |value: Result<Vec<u8>, HandlerError>| {
        value.map_err(|error| (error.code, error.message, error.detail))
    };
    let before_where = reply(handler.agent_where(json!({"agent_id":AGENT})));
    let before_mail = reply(handler.mail_active(json!({}), deadline).await);

    let key = format!("recovery.hold.{incident_id}.{B}");
    let value = f
        .sign(
            &key,
            "recovery",
            B,
            &"4".repeat(32),
            json!({
                "v":1,"incident_id":incident_id,"fleet_id":fleet,"hub_id":hub,"origin":B,
            }),
        )
        .await;
    let (saved, mut finished) = tokio::sync::mpsc::unbounded_channel();
    *f.backend.recovery_input.lock().unwrap() = Some((f.residence.sql.clone(), saved));
    let delivery = WatchedEntry {
        key: key.clone(),
        revision: 1,
        value,
        operation: Operation::Put,
    };
    let feed = crate::hub_transport::test_kv_feed(f.residence.health.clone(), move || {
        futures_util::stream::iter([
            (0, KvDelivery::CaughtUp),
            (
                1,
                KvDelivery::Entry(WatchedEntry {
                    key: delivery.key.clone(),
                    revision: delivery.revision,
                    value: delivery.value.clone(),
                    operation: Operation::Put,
                }),
            ),
        ])
        .chain(futures_util::stream::pending())
    });
    *handler.hub_residence.lock().unwrap() = Some(Running {
        service: f.residence.clone(),
        fenced: true,
        watch: tokio::spawn(f.residence.clone().watch(feed, true)),
        recovery: None,
        permissions: tokio::spawn(std::future::pending()),
        seed: None,
        epochs: None,
    });
    assert_eq!(finished.recv().await, Some(Ok(())));
    assert!(matches!(
        f.residence
            .sql
            .test_store()
            .hub_recovery_record(&key)
            .unwrap(),
        Some(entorhinal_core::hub_recovery::StoredRecoveryRecord::Verified { .. })
    ));
    assert!(!f.residence.watched.read().unwrap().initial);
    assert!(handler.residence().is_none());
    assert_eq!(
        reply(handler.agent_where(json!({"agent_id":AGENT}))),
        before_where
    );
    assert_eq!(
        reply(
            handler
                .mail_active(json!({}), Instant::now() + BUDGET)
                .await
        ),
        before_mail
    );
    handler.stop_hub_residence().await;
}

impl Fixture {
    fn new(name: &str, reply_code: &'static str) -> Self {
        let (path, descriptor) = crate::tests::scratch_descriptor(name);
        let store = RegistryStore::open(&descriptor).unwrap();
        let backend = Arc::new(TestBackend {
            keys: Arc::new(TestKeys::new()),
            applied: AtomicU64::new(1),
            writer_episode: AtomicU64::new(0),
            peer_episode_closed: AtomicBool::new(false),
            writes: AtomicU64::new(0),
            reply_code,
            reclaim_sends: Default::default(),
            advertised_node: Default::default(),
            archive_write: Default::default(),
            restore_write: Default::default(),
            first_place_write: Default::default(),
            fenced_residence: Default::default(),
            joining: Default::default(),
            recovery_input: Default::default(),
        });
        let clock = Arc::new(AtomicU64::new(1_000));
        let mut leases = role_leases::Leases::default();
        let lease_clock = clock.clone();
        leases.sample_clock(move || lease_clock.load(Ordering::Relaxed));
        let leases = Arc::new(leases);
        let slot = Arc::new(std::sync::Mutex::new(Some(store)));
        let residence = Arc::new(Residence {
            backend: backend.clone(),
            snapshot: Arc::new(Image),
            box_id: A.into(),
            base: 0,
            sql: HubSql::new(&slot, Arc::default()),
            health: Arc::new(HealthGauges::default()),
            commits: Arc::new(Notify::new()),
            recovery_wake: Notify::new(),
            watched: RwLock::default(),
            node_overflow: Mutex::default(),
            clock: || 0,
            role_leases: Arc::downgrade(&leases),
            link: Notify::new(),
            move_wake: Weak::new(),
            watches: Weak::new(),
        });
        Self {
            residence,
            slot,
            backend,
            clock,
            _leases: leases,
            path,
        }
    }

    async fn sign(&self, key: &str, kind: &str, writer: &str, id: &str, body: Value) -> Vec<u8> {
        let signer = ClaustrumCredentialResolver::with_target(self.backend.keys.clone(), 0);
        let header = Header {
            kind: kind.into(),
            key: key.into(),
            writer: writer.into(),
            writer_ep: 0,
            entry_id: id.into(),
        };
        crate::fleet_record::prepare(&signer, self.backend.keys.as_ref(), &header, &body)
            .await
            .unwrap()
            .into_bytes()
    }

    async fn role_entry(&self, holder: &str, revision: u64) -> Entry {
        let record = role_leases::Record::new(holder, 0, revision as i64, false);
        let value = self
            .sign(
                ROLE_KEY,
                "role",
                holder,
                &format!("{revision:032x}"),
                json!(record),
            )
            .await;
        Entry {
            bucket: "residence".into(),
            key: ROLE_KEY.into(),
            value: value.into(),
            revision,
            delta: 0,
            created: async_nats::datetime::DateTime::UNIX_EPOCH,
            operation: Operation::Put,
            seen_current: true,
        }
    }

    async fn residence_entry(&self, writer: &str, revision: u64, body: Value) -> Entry {
        let key = key(AGENT);
        let value = self
            .sign(&key, "residence", writer, &format!("{revision:032x}"), body)
            .await;
        Entry {
            bucket: "residence".into(),
            key,
            value: value.into(),
            revision,
            delta: 0,
            created: async_nats::datetime::DateTime::UNIX_EPOCH,
            operation: Operation::Put,
            seen_current: true,
        }
    }

    /// Accepts an archived residence for [`AGENT`] at revision 1, written by
    /// `A` at generation 2, and returns the cached row.
    async fn observe_archive(&self) -> HubKvCached {
        let body = json!({
            "v":1,"holder":{"kind":"archive","archive_id":"de".repeat(16)},
            "gen":2,"writer":A,"forced":false,
        });
        self.residence
            .observe(
                &self.residence_entry(A, 1, body).await,
                Instant::now() + BUDGET,
            )
            .await
            .unwrap();
        let cached = self.cached_residence();
        assert_eq!(cached.accepted_revision, Some(1));
        cached
    }

    fn cached_residence(&self) -> HubKvCached {
        self.residence
            .sql
            .test_store()
            .hub_kv_cached(&key(AGENT))
            .unwrap()
            .unwrap()
    }

    fn fence_residence(&self, entry: &Entry) {
        *self.backend.fenced_residence.lock().unwrap() = Some(hub_write::KvEntry {
            revision: entry.revision,
            value: Some(entry.value.to_vec()),
        });
    }

    fn archive_predecessor(&self, holder: &str, holder_ep: u64) {
        let key = key(AGENT);
        self.residence
            .sql
            .test_store()
            .record_hub_kv(
                &key,
                7,
                Some((
                    b"observed claim",
                    Some(&json!(Record::new(holder, holder_ep, 4, false))),
                )),
                1000,
            )
            .unwrap();
        let mut watched = self.residence.watched.write().unwrap();
        watched.initial = true;
        watched.revisions.insert(key, 7);
    }

    async fn archive_observe(&self, body: Value) {
        self.residence
            .observe(
                &self.residence_entry(A, 8, body).await,
                Instant::now() + BUDGET,
            )
            .await
            .unwrap();
    }

    async fn judge_node(&self, body: Value) -> Result<AcceptedKv, HandlerError> {
        let key = node_key(A);
        let bytes = self.sign(&key, "node", A, CREATE_ID, body).await;
        self.residence
            .judge_move_signal(&key, &bytes, None, Instant::now() + BUDGET)
            .await
    }

    async fn applied_create(&self, step: &str) -> HubAttemptWrite {
        let mut write = HubAttemptWrite {
            request_key: "create".into(),
            params_digest: "digest".into(),
            key: LOG_KEY.into(),
            expected: 0,
            value: self
                .sign(LOG_KEY, CREATE, A, CREATE_ID, json!({"agent_id":AGENT}))
                .await,
            step: format!("{}{CREATE}", hub_write::CONTINUE),
        };
        let send = |op_id: &str| HubAttemptSend {
            op_id: op_id.into(),
            sent_at_ms: 1,
            process: "test".into(),
        };
        let store = &self.residence.sql.test_store();
        assert!(store
            .persist_hub_attempt(&write, &send(CREATE_ID), None)
            .unwrap());
        if step == CREATE_KV {
            let prior = store.hub_attempt("create").unwrap().unwrap();
            let id = "00000000000000000000000000000043";
            write.key = key(AGENT);
            write.value = self
                .sign(
                    &write.key,
                    "residence",
                    A,
                    id,
                    json!(Record::new(A, 0, 1, false)),
                )
                .await;
            write.step = CREATE_KV.into();
            assert!(store
                .advance_hub_attempt(&prior, CREATE_ID, &write, &send(id))
                .unwrap());
        }
        let payload = json!({"entry":{"row":{
            "agent_id":AGENT, "name":"Created", "name_version":1, "name_normalization_version":1,
            "tag":"test", "labels":[], "role":"assistant", "status":"active",
            "created_at_ms":1,"updated_at_ms":1,"agent_generation":1
        }}});
        store.apply_entry(CREATE, &payload.to_string(), "test", None, |tx| {
            tx.execute("UPDATE registry_journal SET entry_id=?1,log_position=1 WHERE seq=last_insert_rowid()", [CREATE_ID])?;
            tx.execute("INSERT INTO hub_log_writer(position,entry_id,box,episode) VALUES(1,?1,?2,0)", [CREATE_ID,A])?;
            Ok(())
        }).unwrap();
        assert!(store.hub_created_agent("create").unwrap().is_some());
        write
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.slot.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

mod restore_driver {
    use super::*;
    use crate::{
        agent_ops::tests::Yes,
        door_client::{DoorClient, Request as DoorRequest},
        fake_daemon::{DaemonSnapshot, FakeDaemon},
        fake_door::{Effect, FakeDoor, RestorePhase},
        fake_participant::{Effect as ParticipantEffect, FakeParticipant},
        log_client::{LogConnector, LogTransport, TransportError},
        move_driver::{MoveWake, SqlOperations, Worker},
        move_receiver::Receiver,
        participant_client::{AgentRef, Refusal},
        participant_discovery::{provider_role, ParticipantDiscovery},
        session_move::restore_plan::plan_session_ref,
        RouteAdmission,
    };
    use cortexkit_role_agent_data::diverged::DivergedState;
    use entorhinal_core::move_store::{AgentMove, MoveStep as Step};

    const ARCHIVE: &str = "10101010101010101010101010101010";
    const TICKET: &str = "restore-checkpoint-secret";
    const DIRECT: RouteKey = (82, 1);
    thread_local! { static NOW: std::cell::Cell<i64> = const { std::cell::Cell::new(1_000) }; }

    struct Discovery(FakeDaemon, Arc<FakeParticipant>);

    #[async_trait]
    impl ParticipantDiscovery for Discovery {
        async fn supervisor_list(
            &self,
        ) -> Result<subc_client_rs::SupervisorListResponse, TransportError> {
            self.0.supervisor_list().await
        }

        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            self.0.table().await
        }

        async fn open_participant(
            &self,
            module: &str,
        ) -> Result<Arc<dyn LogTransport>, TransportError> {
            assert_eq!(module, "runner");
            Ok(self.1.clone())
        }
    }

    #[derive(Clone)]
    struct AlterRead(FakeDoor, &'static str);

    #[async_trait]
    impl LogConnector for AlterRead {
        async fn connect(&self) -> Result<Arc<dyn LogTransport>, TransportError> {
            Ok(Arc::new(self.clone()))
        }
    }

    #[async_trait]
    impl LogTransport for AlterRead {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
            let bytes = self.0.call(method, params).await?;
            let field = match (self.1, method) {
                ("cut_author_mismatch", "cut.read") => "author",
                ("archive_superseded", "session.read") => "sourceCutId",
                _ => return Ok(bytes),
            };
            let mut reply: Value = serde_json::from_slice(&bytes).unwrap();
            reply["result"][field] = json!(B);
            Ok(serde_json::to_vec(&reply).unwrap())
        }
    }

    struct RestoreFixture {
        hub: Fixture,
        handler: ProjectsHandler,
        participant: Arc<FakeParticipant>,
        door: FakeDoor,
    }

    impl RestoreFixture {
        async fn new(
            name: &str,
            cas_reply: &'static str,
            extra: Value,
            fault: &'static str,
        ) -> Self {
            let hub = Fixture::new(name, cas_reply);
            hub.archive_predecessor(B, 0);
            hub.residence
                .observe(
                    &hub.residence_entry(
                        B,
                        8,
                        json!({
                            "v":1,"holder":{"kind":"archive","archive_id":ARCHIVE},"gen":5,
                            "writer":B,"forced":false,"cut_id":ARCHIVE,
                        }),
                    )
                    .await,
                    Instant::now() + BUDGET,
                )
                .await
                .unwrap();
            let store = hub.residence.sql.test_store();
            store
                .apply_entry("agent.cutover", "{}", "fixture", None, |_| Ok(()))
                .unwrap();
            store.apply_entry("fixture.restore", "{}", "fixture", None, |tx| {
                tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES(?1,'Agent','R','assistant',1,1)", [AGENT])?;
                tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,hub_ready=1 WHERE id=1", [])?;
                Ok(())
            }).unwrap();
            let source = FakeDoor::new([0xbb; 16]);
            let door = source.for_author([0xaa; 16]);
            let mut runner = json!({"module":"runner","optional":false,
                "refs":[{"refKind":"agent","ref":AGENT}]});
            if fault != "unconfirmed_format" {
                runner["formats"] = json!({"agent":"runner/v1"});
            }
            let mut participants = vec![runner];
            if !extra.is_null() {
                participants.push(extra);
            }
            let plan =
                serde_json::to_vec(&json!({"v":1,"agentId":AGENT,"participants":participants}))
                    .unwrap();
            let plan_ref = plan_session_ref(
                AGENT,
                if fault == "archive_plan_unreadable" {
                    A
                } else {
                    ARCHIVE
                },
            );
            source.call("session.admit", json!({"sessionRef":plan_ref,"fromOffset":0,"bytes":entorhinal_catalog::hex(&plan)})).await.unwrap();
            let label_agent = if fault == "archive_agent_mismatch" {
                "agent_0000000000000099"
            } else {
                AGENT
            };
            source.call("cut.seal", json!({"cutId":ARCHIVE,"items":[{
                "sessionRef":plan_ref,"stream":"reserved:entorhinal","endOffset":plan.len(),
                "digest":entorhinal_catalog::sha256_hex(&plan)
            }],"archive":{"ticket":TICKET,"label":{"agentId":label_agent,"name":"Agent",
                "computerName":"Source","participants":[{"module":"display-only","format":"display/1"}]}}})).await.unwrap();
            source
                .call("cut.status", json!({"cutId":ARCHIVE}))
                .await
                .unwrap();
            source
                .call("cut.release", json!({"cutId":ARCHIVE}))
                .await
                .unwrap();
            let participant = Arc::new(FakeParticipant::new(&["agent"], Vec::new()));
            if fault != "unconfirmed_format" {
                participant.set_formats(cortexkit_role_agent_data::describe::Formats::new(
                    [("agent".into(), "runner/v1".into())].into(),
                    vec!["runner/v1".into()],
                ));
            }
            let daemon = FakeDaemon::new(DaemonSnapshot::new(
                1,
                vec![
                    json!({"module_id":"runner","state":"running","enabled":true,"live":true,"health":"ok"}),
                ],
                vec![
                    json!({"module_id":"runner","ready":true,"roles":[provider_role()],"control_ops":[],
                    "capabilities":{"provides":["agent-data/v1"],"requires":[]}}),
                ],
            ));
            NOW.set(1_000);
            let mut handler = ProjectsHandler::with_runtime("restore-driver".into(), || NOW.get());
            *handler.store.lock().unwrap() = Some(store);
            handler.health.store_ready.store(true, Ordering::Relaxed);
            handler.health.hub_membership.store(1, Ordering::Relaxed);
            *handler.hub_residence.lock().unwrap() = Some(Running {
                service: hub.residence.clone(),
                fenced: false,
                watch: tokio::spawn(std::future::pending()),
                recovery: None,
                permissions: tokio::spawn(std::future::pending()),
                seed: None,
                epochs: None,
            });
            handler.operator_confirmer = Arc::new(Yes);
            handler.participant_discovery = Arc::new(Discovery(daemon, participant.clone()));
            handler.door_client = DoorClient::new(Arc::new(AlterRead(door.clone(), fault)));
            handler.route_admissions().insert(
                DIRECT,
                RouteAdmission::from_bind(Some(subc_protocol::Principal::Direct), None),
            );
            Self {
                hub,
                handler,
                participant,
                door,
            }
        }

        async fn admit(&self, archive: &str, key: &str) -> Result<String, HandlerError> {
            let bytes = self
                .handler
                .admit_restore(
                    json!({"agent_id":AGENT,"archive_id":archive,
                "request_key":key,"protection":{"ticket":TICKET}}),
                    DIRECT,
                    Instant::now(),
                )
                .await?;
            Ok(
                serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["cut_id"]
                    .as_str()
                    .unwrap()
                    .into(),
            )
        }

        fn row(&self, cut: &str) -> AgentMove {
            self.hub
                .residence
                .sql
                .test_store()
                .agent_move(cut)
                .unwrap()
                .unwrap()
        }

        fn apply_retire(&self) {
            use entorhinal_core::agent::{replay_agent_entry, AgentChangeEntry};

            let store = self.hub.residence.sql.test_store();
            let mut agent = store.agent_row(AGENT).unwrap().unwrap();
            agent.status = "retired".into();
            agent.terminal_at_ms = Some(1_001);
            agent.updated_at_ms = 1_001;
            agent.agent_generation += 1;
            let payload = json!({"entry":AgentChangeEntry::new("agent.dispose", agent, vec![])});
            store
                .apply_entry(
                    "agent.dispose",
                    &payload.to_string(),
                    "fixture",
                    None,
                    |tx| {
                        assert!(replay_agent_entry(tx, "agent.dispose", &payload)?);
                        Ok(())
                    },
                )
                .unwrap();
        }

        async fn tick(&self, cut: &str) {
            let wake = Arc::new(MoveWake::default());
            wake.attach_hub(Some(&self.hub.residence));
            let worker = Worker {
                store: Arc::downgrade(&self.hub.slot),
                sql_operations: Arc::new(SqlOperations::default()),
                door: self.handler.door_client.clone(),
                discovery: self.handler.participant_discovery.clone(),
                health: self.handler.health.clone(),
                clock: self.handler.clock,
                wake,
            };
            Receiver::new(worker, cut.into(), self.handler.liveness.clone())
                .tick()
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn restore_driver_admits_checks_claims_and_restarts_at_claimed() {
        let f = RestoreFixture::new(
            "restore-driver-winner",
            "restore_write_ok",
            json!({
                "module":"optional","optional":true,"refs":[{"refKind":"agent","ref":AGENT}]
            }),
            "",
        )
        .await;
        let wrong = f.admit(A, "restore").await.unwrap_err();
        assert_eq!(wrong.code, "archive_superseded");
        assert_eq!(
            wrong.detail,
            Some(json!({"status":"archived","archive_id":ARCHIVE}))
        );

        let cut = f.admit(ARCHIVE, "restore").await.unwrap();
        assert_ne!(cut, ARCHIVE);
        assert_eq!(f.admit(ARCHIVE, "restore").await.unwrap(), cut);
        let admitted = f.row(&cut);
        assert_eq!(admitted.claim_version, Some(5));
        assert_eq!(admitted.peer, B);
        assert_eq!(admitted.plan["source_cut_id"], ARCHIVE);
        assert_eq!(admitted.plan["from"], B);
        assert_eq!(admitted.plan["to"], A);
        assert_eq!(
            admitted.request_body,
            Some(json!({"agent_id":AGENT,"archive_id":ARCHIVE}))
        );
        assert!(admitted.protection_ticket.is_some());

        f.tick(&cut).await;
        let acknowledged = f.row(&cut);
        assert!(acknowledged.protection_ticket.is_none());
        assert!(!serde_json::to_string(&acknowledged)
            .unwrap()
            .contains(TICKET));
        let takeover = f
            .door
            .calls()
            .into_iter()
            .find_map(|call| match call.request {
                DoorRequest::Takeover(request) => Some(request),
                _ => None,
            })
            .unwrap();
        assert_eq!(takeover.cut_id, cut);
        assert_eq!(takeover.archive.unwrap().archive_id, ARCHIVE);
        f.tick(&cut).await;
        assert_eq!(f.row(&cut).plan["participants"][1]["module_id"], "runner");
        f.tick(&cut).await;
        assert_eq!(f.row(&cut).step, Step::Imported);
        assert_eq!(
            f.row(&cut).plan["_receiver"]["restore"]["missing"],
            json!([
                {"module":"optional","optional":true,"reason":"absent"}
            ])
        );
        f.tick(&cut).await;
        assert_eq!(f.row(&cut).claim_take_version, Some(8));
        let wrong_predecessor = f
            .hub
            .residence
            .plan_restore(AGENT, 5, &cut, A)
            .await
            .unwrap_err();
        assert_eq!(wrong_predecessor.code, "location_moved");
        assert!(f.hub.backend.restore_write.lock().unwrap().is_none());
        f.tick(&cut).await;
        assert_eq!(f.row(&cut).step, Step::Claimed);
        let (_, _, expected, body) = f.hub.backend.restore_write.lock().unwrap().clone().unwrap();
        assert_eq!(expected, 8);
        assert_eq!(
            body,
            json!({"v":1,"holder":A,"holder_ep":0,"gen":6,"writer":A,"forced":false,"cut_id":cut})
        );
        f.hub
            .residence
            .observe(
                &f.hub.residence_entry(A, 9, body).await,
                Instant::now() + BUDGET,
            )
            .await
            .unwrap();

        for expected in [Step::Activating, Step::Activated, Step::Done] {
            f.tick(&cut).await;
            assert_eq!(f.row(&cut).step, expected);
        }
        assert_eq!(f.door.restore(&cut).unwrap().phase, RestorePhase::Released);
        let data_calls = f.participant.wire_calls();
        for (method, source) in [
            ("agent_data.diverged", Value::Null),
            ("agent_data.import", json!(ARCHIVE)),
            ("agent_data.activate", json!(ARCHIVE)),
        ] {
            let (_, params) = data_calls.iter().find(|(op, _)| op == method).unwrap();
            assert_eq!(params["cutId"], cut);
            assert_eq!(params["sourceCutId"], source, "{method}");
        }
        let old = f.admit(ARCHIVE, "second").await.unwrap_err();
        assert_eq!(old.code, "archive_superseded");
        assert_eq!(old.detail, Some(json!({"status":"held_here","holder":A})));
    }

    #[tokio::test]
    async fn restore_driver_lost_claim_aborts_its_imports() {
        let f = RestoreFixture::new(
            "restore-driver-loser",
            "hub_write_unsettled",
            Value::Null,
            "",
        )
        .await;
        let cut = f.admit(ARCHIVE, "restore").await.unwrap();
        for _ in 0..4 {
            f.tick(&cut).await;
        }
        assert_eq!(f.row(&cut).step, Step::Imported);
        assert_eq!(f.row(&cut).claim_take_version, Some(8));
        assert!(!f.participant.staged().is_empty());
        let mut winner = Record::new(B, 0, 6, false);
        winner.cut_id = Some("20".repeat(16));
        f.hub
            .residence
            .observe(
                &f.hub.residence_entry(B, 9, json!(winner)).await,
                Instant::now() + BUDGET,
            )
            .await
            .unwrap();
        f.tick(&cut).await;
        f.tick(&cut).await;
        let failed = f.row(&cut);
        assert_eq!(failed.step, Step::Aborted);
        assert_eq!(
            failed.plan["_receiver"]["restore"]["failed_step"],
            "claiming"
        );
        assert_eq!(failed.reason.as_deref(), Some("restore_lost"));
        assert_eq!(failed.detail, Some(json!({"holder":B})));
        assert!(f.participant.staged().is_empty());
        assert_eq!(f.door.restore(&cut).unwrap().phase, RestorePhase::Aborted);
        let calls = f.participant.wire_calls();
        let (_, abort) = calls
            .iter()
            .find(|(op, _)| op == "agent_data.abort")
            .unwrap();
        assert_eq!(abort["sourceCutId"], ARCHIVE);
        assert_eq!(abort["cutId"], cut);
        assert!(!calls.iter().any(|(op, _)| op == "agent_data.activate"));
    }

    #[tokio::test]
    async fn restore_driver_aborts_retired_before_claim() {
        let f = RestoreFixture::new(
            "restore-retired-before",
            "restore_write_ok",
            Value::Null,
            "",
        )
        .await;
        let cut = f.admit(ARCHIVE, "before-retire").await.unwrap();
        for _ in 0..3 {
            f.tick(&cut).await;
        }
        assert_eq!(f.row(&cut).step, Step::Imported);
        assert!(!f.participant.staged().is_empty());

        f.apply_retire();
        f.tick(&cut).await;
        f.tick(&cut).await;
        let row = f.row(&cut);
        assert_eq!(row.step, Step::Aborted);
        assert_eq!(row.reason.as_deref(), Some("gone"));
        let detail = Some(json!({"reason":"deleted","at":1_001}));
        assert_eq!(row.detail, detail);
        let readmission = f.admit(ARCHIVE, "after-retire").await.unwrap_err();
        assert_eq!(readmission.code, "gone");
        assert_eq!(readmission.detail, detail);
        assert!(row.claim_take_body.is_none());
        assert!(f.hub.backend.restore_write.lock().unwrap().is_none());
        assert!(f.participant.staged().is_empty());
        assert_eq!(f.door.restore(&cut).unwrap().phase, RestorePhase::Aborted);
        let calls = f.participant.wire_calls();
        let (_, abort) = calls
            .iter()
            .find(|(op, _)| op == "agent_data.abort")
            .unwrap();
        assert_eq!(abort["sourceCutId"], ARCHIVE);
        assert_eq!(abort["cutId"], cut);
        assert!(!calls.iter().any(|(op, _)| op == "agent_data.activate"));
    }

    #[tokio::test]
    async fn restore_driver_retire_after_claim_does_not_interrupt_activation() {
        let f =
            RestoreFixture::new("restore-retired-after", "restore_write_ok", Value::Null, "").await;
        let cut = f.admit(ARCHIVE, "restore").await.unwrap();
        for _ in 0..5 {
            f.tick(&cut).await;
        }
        assert_eq!(f.row(&cut).step, Step::Claimed);

        f.apply_retire();
        for expected in [Step::Activating, Step::Activated, Step::Done] {
            f.tick(&cut).await;
            assert_eq!(f.row(&cut).step, expected);
        }
        let calls = f.participant.wire_calls();
        assert!(calls.iter().any(|(op, _)| op == "agent_data.activate"));
        assert!(!calls.iter().any(|(op, _)| op == "agent_data.abort"));
    }

    #[tokio::test(start_paused = true)]
    async fn archive_review_rejoined_receiver_can_settle_an_unsent_claim() {
        crate::two_machine_acceptance::drive(async {
            let f = RestoreFixture::new(
                "restore-rejoined-before-send",
                "restore_write_ok",
                Value::Null,
                "",
            )
            .await;
            let cut = f.admit(ARCHIVE, "before-rejoin").await.unwrap();
            for _ in 0..4 {
                f.tick(&cut).await;
            }
            let intent = f.row(&cut);
            assert_eq!(intent.step, Step::Imported);
            let body = intent.claim_take_body.unwrap();
            assert_eq!(body["holder_ep"], 0);
            assert!(f.hub.backend.restore_write.lock().unwrap().is_none());

            // The archive remains at the fenced revision; only the receiver's
            // membership changed before it could send its prepared write.
            f.hub.backend.applied.store(4, Ordering::Relaxed);
            f.hub.backend.writer_episode.store(4, Ordering::Relaxed);
            // A stale watch alone is not proof that the old intent was unsent.
            f.tick(&cut).await;
            assert_eq!(f.row(&cut).claim_take_body, Some(body));
            assert!(f.row(&cut).abort_requested.is_none());
            assert!(f.hub.backend.restore_write.lock().unwrap().is_none());

            let cached = f.hub.cached_residence();
            f.hub
                .fence_residence(&f.hub.residence_entry(B, 8, cached.body.unwrap()).await);
            NOW.set(NOW.get() + 60_000);
            f.tick(&cut).await;
            let resumed = f.row(&cut);
            assert_eq!(resumed.step, Step::Imported);
            assert_eq!(resumed.claim_take_version, Some(8));
            let replacement = resumed.claim_take_body.unwrap();
            assert_eq!(replacement["holder_ep"], 4);
            assert!(f.hub.backend.restore_write.lock().unwrap().is_none());

            f.tick(&cut).await;
            assert_eq!(f.row(&cut).step, Step::Claimed);
            assert_eq!(
                *f.hub.backend.restore_write.lock().unwrap(),
                Some((4, key(AGENT), 8, replacement))
            );
        })
        .await;
    }

    #[tokio::test]
    async fn archive_review_restore_refuses_undeclared_format_pairs() {
        let f = RestoreFixture::new(
            "restore-unconfirmed-format",
            "unexpected_write",
            Value::Null,
            "unconfirmed_format",
        )
        .await;
        let cut = f.admit(ARCHIVE, "unconfirmed-format").await.unwrap();
        for _ in 0..4 {
            f.tick(&cut).await;
        }
        let row = f.row(&cut);
        assert_eq!(row.step, Step::Aborted);
        assert_eq!(row.reason.as_deref(), Some("restore_runner_missing"));
        assert_eq!(
            row.detail,
            Some(
                json!({"missing":[{"module":"runner","optional":false,"reason":"format_unreadable"}]})
            )
        );
        assert!(f
            .participant
            .wire_calls()
            .iter()
            .all(|(op, _)| op != "agent_data.import"));
    }

    #[tokio::test]
    async fn restore_driver_rejects_bad_author_source_label_or_plan_before_checking() {
        for code in [
            "cut_author_mismatch",
            "archive_superseded",
            "archive_agent_mismatch",
            "archive_plan_unreadable",
            "archive_ticket_unknown",
        ] {
            let f = RestoreFixture::new(code, "unexpected_write", Value::Null, code).await;
            let cut = f.admit(ARCHIVE, "restore").await.unwrap();
            if code == "archive_ticket_unknown" {
                f.door
                    .script("cut.takeover", Effect::ArchiveRefuse(code.into(), None));
            }
            for _ in 0..3 {
                f.tick(&cut).await;
            }
            let failed = f.row(&cut);
            assert_eq!(failed.step, Step::Aborted, "{code}: {failed:?}");
            assert_eq!(failed.reason.as_deref(), Some(code));
            assert_eq!(
                failed.plan["_receiver"]["restore"]["failed_step"],
                "taking_over"
            );
            assert!(failed.protection_ticket.is_none());
            if code == "archive_plan_unreadable" {
                assert_eq!(failed.detail, Some(json!({"reason":"missing"})));
            }
            assert!(f.participant.wire_calls().is_empty());
            assert_eq!(f.hub.backend.writes.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn restore_driver_rejects_missing_required_participant_and_divergence_before_import() {
        for (name, diverged) in [
            ("restore_runner_missing", None),
            ("advanced", Some(DivergedState::Advanced)),
            ("unknown", Some(DivergedState::Unknown)),
        ] {
            let missing = if diverged.is_none() {
                json!({"module":"required","optional":false,"refs":[{"refKind":"agent","ref":AGENT}]})
            } else {
                Value::Null
            };
            let f = RestoreFixture::new(name, "unexpected_write", missing, "").await;
            let cut = f.admit(ARCHIVE, "restore").await.unwrap();
            if let Some(state) = diverged {
                let reference = AgentRef::new("agent", AGENT);
                f.participant.hold(reference.clone());
                f.participant.set_diverged(reference, state);
            }
            for _ in 0..4 {
                f.tick(&cut).await;
            }
            let failed = f.row(&cut);
            assert_eq!(failed.step, Step::Aborted, "{name}: {failed:?}");
            assert_eq!(
                failed.plan["_receiver"]["restore"]["failed_step"],
                "checking"
            );
            if name == "restore_runner_missing" {
                assert_eq!(failed.reason.as_deref(), Some(name));
                assert_eq!(
                    failed.detail,
                    Some(
                        json!({"missing":[{"module":"required","optional":false,"reason":"absent"}]})
                    )
                );
            } else {
                assert_eq!(failed.reason.as_deref(), Some("diverged"));
                assert_eq!(failed.detail.unwrap()["state"], name);
            }
            assert!(!f
                .participant
                .wire_calls()
                .iter()
                .any(|(op, _)| op == "agent_data.import"));
            assert_eq!(f.hub.backend.writes.load(Ordering::Relaxed), 0);
        }
    }

    /// Each tick runs on a new receiver, so the wait has to survive restarts.
    #[tokio::test]
    async fn restore_driver_cut_not_ready_aborts_after_fifteen_minutes() {
        const DEADLINE: i64 = 900_000;
        for (op, code, failed_step) in [
            ("agent_data.import", "cut_not_ready", "importing"),
            ("agent_data.import", "cut_import_pending", "importing"),
            ("agent_data.diverged", "cut_not_ready", "checking"),
            ("agent_data.diverged", "cut_import_pending", "checking"),
        ] {
            let case = format!("{op} {code}");
            let f =
                RestoreFixture::new("restore-cut-not-ready", "unexpected_write", Value::Null, "")
                    .await;
            let cut = f.admit(ARCHIVE, "restore").await.unwrap();
            // Waiting for the archive to be taken over is never cut short,
            // even when Backup and Restore answers with the same code.
            while NOW.get() < 1_200_000 {
                f.door.script(
                    "cut.takeover",
                    Effect::ArchiveRefuse("cut_not_ready".into(), None),
                );
                f.tick(&cut).await;
                let row = f.row(&cut);
                assert!(row.abort_requested.is_none(), "{case}");
                let progress = &row.plan["_receiver"];
                assert!(progress.get("cut_not_ready_since_ms").is_none());
                NOW.set(progress["retry_at_ms"].as_i64().unwrap());
            }
            for _ in 0..2 {
                f.tick(&cut).await;
            }
            assert!(f.row(&cut).plan["participants"].is_array(), "{case}");

            for _ in 0..30 {
                f.participant.script(
                    op,
                    ParticipantEffect::Refuse(Refusal {
                        code: code.into(),
                        detail: None,
                        message: None,
                    }),
                );
            }
            let started = NOW.get();
            let mut refusals = 0;
            loop {
                f.tick(&cut).await;
                let row = f.row(&cut);
                assert_eq!(row.step, Step::PickedUp, "{case}");
                let waited = NOW.get() - started;
                if row.abort_requested.is_some() {
                    assert!(waited >= DEADLINE, "{case}: aborted after {waited}");
                    break;
                }
                assert!(waited < DEADLINE, "{case}: still retrying after {waited}");
                refusals += 1;
                let progress = &row.plan["_receiver"];
                assert_eq!(progress["cut_not_ready_since_ms"], started, "{case}");
                NOW.set(progress["retry_at_ms"].as_i64().unwrap());
            }
            assert!(refusals > 5, "{case}: {refusals} retries");
            f.tick(&cut).await;

            let failed = f.row(&cut);
            assert_eq!(failed.step, Step::Aborted, "{case}");
            assert_eq!(failed.reason.as_deref(), Some(code), "{case}");
            let detail = failed.detail.unwrap();
            assert_eq!(detail["module_id"], "runner", "{case}");
            assert_eq!(detail["op"], op, "{case}");
            assert_eq!(detail["note"], "cut was not ready within 15 minutes");
            assert_eq!(
                failed.plan["_receiver"]["restore"]["failed_step"], failed_step,
                "{case}"
            );
            assert_eq!(f.door.restore(&cut).unwrap().phase, RestorePhase::Aborted);
            // The Fonso still lives in the archive, which can be restored again.
            assert_eq!(f.hub.backend.writes.load(Ordering::Relaxed), 0);
            assert_eq!(
                f.hub.cached_residence().body.unwrap()["holder"]["archive_id"],
                ARCHIVE
            );
            assert_ne!(f.admit(ARCHIVE, "again").await.unwrap(), cut, "{case}");
        }
    }
}

mod archive_driver {
    use super::*;
    use crate::{
        door_client::Request as DoorRequest,
        fake_door::{Effect, FakeDoor},
        log_client::{LogTransport, TransportError},
        move_driver::{MoveWake, SqlOperations, Worker},
        move_source::Source,
        participant_discovery::ParticipantDiscovery,
        session_move::{archive_tests::row, restore_plan::plan_session_ref},
    };
    use entorhinal_core::{
        move_store::{MoveKind, MoveSide, MoveStep as Step, ProtectionTicket},
        session_carry::SESSION_BINDINGS_KIND,
    };

    const CUT: &str = "10101010101010101010101010101010";
    const TICKET: &str = "example-private-ticket";

    thread_local! { static NOW: std::cell::Cell<i64> = const { std::cell::Cell::new(1_000) }; }

    struct OwnParticipant {
        handler: ProjectsHandler,
        calls: std::sync::Mutex<Vec<(String, Value)>>,
    }

    #[async_trait]
    impl LogTransport for OwnParticipant {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, TransportError> {
            self.calls
                .lock()
                .unwrap()
                .push((method.into(), params.clone()));
            let reply = crate::session_move::execute_participant(
                &self.handler.session_move_context(),
                method,
                params,
            )
            .await
            .map_err(|error| TransportError::Refusal {
                code: error.code,
                detail: error.detail,
                message: Some(error.message),
            })?;
            Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
        }
    }

    struct Discovery(Arc<OwnParticipant>);

    #[async_trait]
    impl ParticipantDiscovery for Discovery {
        async fn supervisor_list(
            &self,
        ) -> Result<subc_client_rs::SupervisorListResponse, TransportError> {
            unreachable!("archive recovery uses the recorded plan")
        }

        // Asked for what Engram takes with a seal; the plan itself is recorded.
        async fn table(&self) -> Result<Arc<crate::module_table::ModuleTable>, TransportError> {
            Ok(crate::module_table::ModuleTable::from_catalog(
                crate::fake_daemon::DaemonSnapshot::new(1, vec![], vec![]).catalog,
            ))
        }

        async fn open_participant(
            &self,
            module: &str,
        ) -> Result<Arc<dyn LogTransport>, TransportError> {
            assert_eq!(module, "entorhinal");
            Ok(self.0.clone())
        }
    }

    fn archive_worker(f: &Fixture, door: &FakeDoor) -> (Worker, Arc<OwnParticipant>) {
        let store = f.residence.sql.test_store();
        let mut handler = ProjectsHandler::with_runtime("archive-driver".into(), || NOW.get());
        handler.door_client = door.client();
        *handler.store.lock().unwrap() = Some(store.clone());
        let peer = Arc::new(OwnParticipant {
            handler,
            calls: Default::default(),
        });
        let mut archive = row(
            CUT,
            MoveSide::Source,
            Some(MoveKind::Archive),
            json!({
                "agent_id":AGENT,"from":A,"claim_version":4,"hub_gen":4,
                "participants":[{"module_id":"entorhinal","refs":[{"ref_kind":SESSION_BINDINGS_KIND,"ref":AGENT}],"external":[]}],
                "label":{"agentId":AGENT,"name":"Agent","computerName":"Computer",
                    "participants":[{"module":"entorhinal","format":"entorhinal"}]},
                "formats":{"entorhinal":{"session-bindings":"session-bindings/v2"}},
            }),
        );
        archive.agent_id = AGENT.into();
        archive.peer = A.into();
        archive.protection_ticket = Some(ProtectionTicket(TICKET.into()));
        archive.request_body = Some(json!({"agent_id":AGENT,"request_key":"archive-file"}));
        store.insert_agent_move(&archive).unwrap();
        let wake = Arc::new(MoveWake::default());
        wake.attach_hub(Some(&f.residence));
        let worker = Worker {
            store: Arc::downgrade(&f.slot),
            sql_operations: Arc::new(SqlOperations::default()),
            door: door.client(),
            discovery: Arc::new(Discovery(peer.clone())),
            health: f.residence.health.clone(),
            clock: || NOW.get(),
            wake,
        };
        (worker, peer)
    }

    #[tokio::test]
    async fn archive_driver_restarts_through_seal_swap_and_release() {
        NOW.set(1_000);
        let f = Fixture::new("archive-driver-restarts", "archive_write_ok");
        f.archive_predecessor(A, 0);
        let door = FakeDoor::new([0xaa; 16]);
        let (worker, participant) = archive_worker(&f, &door);
        let drive = || Source::new(worker.clone(), CUT.into());
        let store = f.residence.sql.test_store();
        let read = || store.agent_move(CUT).unwrap().unwrap();
        let methods = || {
            participant
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(op, _)| op.clone())
                .collect::<Vec<_>>()
        };
        let writes = || f.backend.writes.load(Ordering::Relaxed);

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Exported);
        assert_eq!(methods(), ["agent_data.prepare", "agent_data.export"]);
        for _ in 0..2 {
            door.script("cut.seal", Effect::LoseReply(TransportError::NoReply));
        }
        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Exported);
        assert!(read().seal_sent);
        assert_eq!(
            read().protection_ticket,
            Some(ProtectionTicket(TICKET.into()))
        );
        assert_eq!(writes(), 0);

        NOW.set(2_000);
        drive().tick().await.unwrap();
        let sealed = read();
        assert_eq!(sealed.step, Step::Sealed);
        assert!(sealed.protection_ticket.is_none());
        assert!(sealed.archive_id.is_none());
        assert!(!serde_json::to_string(&sealed).unwrap().contains(TICKET));
        let seals: Vec<_> = door
            .calls()
            .into_iter()
            .filter_map(|call| match call.request {
                DoorRequest::Seal(seal) => Some(seal),
                _ => None,
            })
            .collect();
        assert_eq!(seals.len(), 3);
        assert!(seals.iter().all(|seal| seal == &seals[0]));
        let seal = &seals[0];
        assert_eq!(seal.cut_id, CUT);
        assert!(seal.receiver.is_none());
        let archive = serde_json::to_value(seal.archive.as_ref().unwrap()).unwrap();
        assert_eq!(
            archive,
            json!({"ticket":TICKET,"label":sealed.plan["label"]})
        );
        assert!(seal
            .items
            .iter()
            .any(|item| item.session_ref == plan_session_ref(AGENT, CUT)));
        assert_eq!(
            sealed.plan["formats"]["entorhinal"]["session-bindings"],
            "session-bindings/v2"
        );

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Written);
        assert_eq!(read().archive_id.as_deref(), Some(CUT));
        assert_eq!(writes(), 0);

        drive().tick().await.unwrap();
        let starting = read();
        assert_eq!(starting.step, Step::Written);
        assert_eq!(starting.claim_take_version, Some(7));
        let body = starting.claim_take_body.unwrap();
        assert_eq!(
            body,
            json!({"v":1,"holder":{"kind":"archive","archive_id":CUT},
            "holder_ep":0,"gen":5,"writer":A,"forced":false,"cut_id":CUT})
        );
        assert_eq!(writes(), 0);

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::LocationMoved);
        assert_eq!(read().claim_landed_version, Some(8));
        assert_eq!(
            *f.backend.archive_write.lock().unwrap(),
            Some((0, key(AGENT), 7, body.clone()))
        );
        f.archive_observe(body.clone()).await;
        assert_eq!(f.cached_residence().body, Some(body));

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Releasing);
        assert_eq!(methods(), ["agent_data.prepare", "agent_data.export"]);
        door.script(
            "cut.release",
            Effect::ArchiveRefuse("archive_not_written".into(), None),
        );
        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Releasing);
        assert_eq!(
            read().plan["_source"]["enforced"],
            json!({"entorhinal":true})
        );
        assert_eq!(participant.calls.lock().unwrap()[2].1["archive"], CUT);

        NOW.set(3_000);
        assert_eq!(drive().tick().await.unwrap(), None);
        assert_eq!(read().step, Step::Done);
        assert_eq!(
            methods(),
            [
                "agent_data.prepare",
                "agent_data.export",
                "agent_data.release"
            ]
        );
        assert!(door
            .calls()
            .iter()
            .all(|call| !matches!(call.request, DoorRequest::Handoff(_))));
        assert_eq!(writes(), 1, "no hub move record was written");
    }

    #[tokio::test]
    async fn archive_review_rejoined_source_aborts_only_when_the_leader_proves_no_swap() {
        NOW.set(1_000);
        let f = Fixture::new("archive-source-rejoined", "archive_write_ok");
        f.archive_predecessor(A, 0);
        let door = FakeDoor::new([0xaa; 16]);
        let (worker, participant) = archive_worker(&f, &door);
        let drive = || Source::new(worker.clone(), CUT.into());
        for _ in 0..4 {
            drive().tick().await.unwrap();
        }
        let store = f.residence.sql.test_store();
        let read = || store.agent_move(CUT).unwrap().unwrap();
        let intent = read().claim_take_body.unwrap();
        f.backend.applied.store(4, Ordering::Relaxed);
        f.backend.writer_episode.store(4, Ordering::Relaxed);

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::Written);
        assert_eq!(read().claim_take_body, Some(intent));
        assert!(read().abort_requested.is_none());
        assert!(f.backend.archive_write.lock().unwrap().is_none());
        assert!(!door
            .calls()
            .iter()
            .any(|call| matches!(call.request, DoorRequest::Abort(_))));

        let previous = f
            .residence_entry(A, 7, json!(Record::new(A, 0, 4, false)))
            .await;
        f.fence_residence(&previous);
        NOW.set(61_000);
        drive().tick().await.unwrap();
        assert_eq!(
            read().abort_requested.unwrap()["reason"],
            "membership_changed"
        );
        assert_eq!(drive().tick().await.unwrap(), None);
        assert_eq!(read().step, Step::Aborted);
        assert_eq!(read().reason.as_deref(), Some("membership_changed"));
        assert!(f.backend.archive_write.lock().unwrap().is_none());
        assert!(matches!(
            door.calls().last().unwrap().request,
            DoorRequest::Abort(_)
        ));
        assert_eq!(
            participant.calls.lock().unwrap().last().unwrap().0,
            "agent_data.abort"
        );
    }

    #[tokio::test]
    async fn archive_review_rejoined_source_recovers_a_landed_swap_from_the_leader() {
        NOW.set(1_000);
        let f = Fixture::new("archive-source-rejoined-landed", "archive_write_ok");
        f.archive_predecessor(A, 0);
        let door = FakeDoor::new([0xaa; 16]);
        let (worker, _) = archive_worker(&f, &door);
        let drive = || Source::new(worker.clone(), CUT.into());
        for _ in 0..4 {
            drive().tick().await.unwrap();
        }
        let store = f.residence.sql.test_store();
        let read = || store.agent_move(CUT).unwrap().unwrap();
        let intent = read().claim_take_body.unwrap();
        f.backend.applied.store(4, Ordering::Relaxed);
        f.backend.writer_episode.store(4, Ordering::Relaxed);
        f.fence_residence(&f.residence_entry(A, 8, intent).await);

        drive().tick().await.unwrap();
        assert_eq!(read().step, Step::LocationMoved);
        assert_eq!(read().claim_landed_version, Some(8));
        assert!(read().abort_requested.is_none());
        assert!(f.backend.archive_write.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn archive_driver_lost_swap_cancels_the_sealed_cut() {
        NOW.set(1_000);
        let f = Fixture::new("archive-driver-lost", "hub_write_unsettled");
        f.archive_predecessor(A, 0);
        let door = FakeDoor::new([0xaa; 16]);
        let (worker, participant) = archive_worker(&f, &door);
        let drive = || Source::new(worker.clone(), CUT.into());
        for _ in 0..4 {
            drive().tick().await.unwrap();
        }
        let store = f.residence.sql.test_store();
        let read = || store.agent_move(CUT).unwrap().unwrap();
        assert!(read().claim_take_body.is_some());
        let mut moved = Record::new(B, 0, 5, false);
        moved.writer = A.into();
        f.archive_observe(json!(moved)).await;

        drive().tick().await.unwrap();
        let cancelling = read();
        assert_eq!(cancelling.step, Step::Written);
        assert_eq!(
            cancelling.abort_requested.unwrap()["reason"],
            "location_moved"
        );
        assert!(cancelling.claim_landed_version.is_none());
        assert_eq!(drive().tick().await.unwrap(), None);
        let failed = read();
        assert_eq!(failed.step, Step::Aborted);
        assert_eq!(failed.reason.as_deref(), Some("location_moved"));
        assert_eq!(failed.detail, Some(json!({"holder":B})));
        assert_eq!(failed.plan["_source"]["failed_step"], "moving_location");
        assert_eq!(f.cached_residence().body.unwrap()["holder"], B);
        assert!(matches!(
            door.calls().last().unwrap().request,
            DoorRequest::Abort(_)
        ));
        assert_eq!(
            participant.calls.lock().unwrap().last().unwrap().0,
            "agent_data.abort"
        );
        assert!(door
            .calls()
            .iter()
            .all(|call| !matches!(call.request, DoorRequest::Release(_))));
    }

    #[tokio::test]
    async fn archive_swap_requires_the_admitted_generation_and_current_local_episode() {
        for (holder, holder_ep, generation, code) in [
            (B, 0, 4, "location_moved"),
            (A, 9, 4, "location_moved"),
            (A, 0, 3, "location_moved"),
            (A, 0, 5, "hub_not_ready"),
        ] {
            let f = Fixture::new("archive-swap-invalid-predecessor", "unexpected_write");
            f.archive_predecessor(holder, holder_ep);
            let refused = f
                .residence
                .plan_archive(AGENT, generation, CUT, CUT)
                .await
                .unwrap_err();
            assert_eq!(
                refused.code, code,
                "holder={holder}, ep={holder_ep}, gen={generation}"
            );
            assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0);
        }
    }

    #[tokio::test]
    async fn archive_swap_uncertainty_needs_the_intended_generation_to_settle() {
        for observed_intent in [true, false] {
            let f = Fixture::new("archive-swap-uncertainty", "hub_write_unsettled");
            f.archive_predecessor(A, 0);
            let (expected, episode, body) =
                f.residence.plan_archive(AGENT, 4, CUT, CUT).await.unwrap();
            let observed = if observed_intent {
                body.clone()
            } else {
                let mut later = Record::new(B, 0, 6, false);
                later.writer = A.into();
                json!(later)
            };
            f.archive_observe(observed).await;
            let outcome = f
                .residence
                .transfer_archive(AGENT, CUT, expected, episode, &body)
                .await;
            if observed_intent {
                assert_eq!(outcome.unwrap(), 8);
            } else {
                assert_eq!(outcome.unwrap_err().code, "hub_write_unsettled");
            }
        }
    }
}

fn receiver_hold_body() -> Value {
    json!({"v":1,"box":B,"holds":{
        CREATE_ID: {"op":"cut.takeover","code":"receiver_disk_full","updated_at":1000}
    }})
}

#[test]
fn hub_nodehold_validates_bounded_receiver_hold_maps() {
    let good = receiver_hold_body();
    let valid =
        |body: Value| serde_json::from_value::<NodeHold>(body).is_ok_and(|body| body.valid_for(B));
    assert!(valid(good.clone()));
    assert!(!NodeHold::deserialize(&good).unwrap().valid_for(A));
    assert!(
        !NodeHold::deserialize(&json!({"v":1,"box":"bad","holds":{}}))
            .unwrap()
            .valid_for("bad")
    );
    for (field, value) in [
        ("op", json!("")),
        ("op", json!("a".repeat(65))),
        ("code", json!("")),
        ("code", json!("a".repeat(65))),
        ("message", json!("é".repeat(129))),
        ("updated_at", json!(-1)),
        ("unexpected", json!(true)),
    ] {
        let mut bad = good.clone();
        bad["holds"][CREATE_ID][field] = value;
        assert!(!valid(bad), "accepted invalid {field}");
    }
    for (field, value) in [("v", json!(2)), ("unexpected", json!(true))] {
        let mut bad = good.clone();
        bad[field] = value;
        assert!(!valid(bad));
    }
    let mut bad = good.clone();
    bad["holds"] = json!({"bad":good["holds"][CREATE_ID]});
    assert!(!valid(bad));
    let mut too_many = good.clone();
    for cut in 0..16 {
        too_many["holds"][format!("{cut:032x}")] = good["holds"][CREATE_ID].clone();
    }
    assert!(!valid(too_many));

    let mut hold = good["holds"][CREATE_ID].clone();
    hold["message"] = json!(format!("x{}", "é".repeat(128)));
    let entry = NodeHoldEntry::from_checkpoint(&hold, 1000).unwrap();
    assert_eq!(
        entry.message.as_deref(),
        Some(format!("x{}", "é".repeat(127)).as_str())
    );
    assert!(entry.fresh(1000 + NODE_HOLD_TTL_MS));
    assert!(!entry.fresh(1001 + NODE_HOLD_TTL_MS));
    assert!(entry.fresh(1000 - NODE_HOLD_TTL_MS));
    assert!(!entry.fresh(999 - NODE_HOLD_TTL_MS));
}

#[tokio::test]
async fn hub_nodehold_rejects_spoofed_writer_and_accepts_only_put_clears() {
    let fixture = Fixture::new("nodehold-check", "unused");
    let key = node_hold_key(B);
    let good = receiver_hold_body();
    let empty = json!({"v":1,"box":B,"holds":{}});
    assert!(!delete_allowed_without_epoch(&key, Some(&empty)));
    let mut entry = Entry {
        bucket: "residence".into(),
        key: key.clone(),
        value: fixture
            .sign(&key, "nodehold", A, CREATE_ID, good.clone())
            .await
            .into(),
        revision: 1,
        delta: 0,
        created: async_nats::datetime::DateTime::UNIX_EPOCH,
        operation: Operation::Put,
        seen_current: true,
    };
    let store = fixture.residence.sql.test_store();
    let cached = || store.hub_kv_cached(&key).unwrap().unwrap();
    let deadline = Instant::now() + BUDGET;
    fixture.residence.observe(&entry, deadline).await.unwrap();
    assert!(cached().integrity_failed);
    assert!(cached().body.is_none());

    for (revision, body) in [(2, good), (3, empty.clone())] {
        entry.revision = revision;
        entry.value = fixture
            .sign(
                &key,
                "nodehold",
                B,
                &format!("{revision:032x}"),
                body.clone(),
            )
            .await
            .into();
        fixture.residence.observe(&entry, deadline).await.unwrap();
        let row = cached();
        assert!(!row.integrity_failed);
        assert_eq!(row.accepted_revision, Some(revision));
        assert_eq!(row.body, Some(body));
    }

    entry.revision = 4;
    entry.operation = Operation::Delete;
    entry.value = Default::default();
    fixture.residence.observe(&entry, deadline).await.unwrap();
    let row = cached();
    assert!(row.integrity_failed);
    assert_eq!(row.accepted_revision, Some(3));
    assert_eq!(row.body, Some(empty));
}

#[tokio::test]
async fn hub_node_record_advertisement_keeps_legacy_bytes() {
    let f = Fixture::new("node-advertisement", "captured_node");
    f.residence.watched.write().unwrap().initial = true;
    let error = f
        .residence
        .advertise_node(
            vec![Participant {
                module: "runner".into(),
                ref_kinds: vec!["session".into()],
                optional: false,
                formats: None,
            }],
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "captured_node");
    let mut body = f.backend.advertised_node.lock().unwrap().take().unwrap();
    assert_eq!(body, node_with_install_readiness(NODE_WITHOUT_FORMATS));

    // The new fields are additive; the rest still matches the legacy record.
    for field in [
        "shared_ops",
        "install_pin_digest",
        "install_incarnation_digest",
        "install_trust_waiting",
    ] {
        body.as_object_mut().unwrap().remove(field);
    }
    assert_eq!(
        entorhinal_catalog::jcs::to_string(&body).unwrap(),
        NODE_WITHOUT_FORMATS
    );
}

fn node_with_install_readiness(record: &str) -> Value {
    let mut body: Value = serde_json::from_str(record).unwrap();
    body["shared_ops"] = json!([
        "agent.head_handover",
        "agent.move.waiting",
        "agent.set_supervisor",
        "catalog.auto_update_audit",
        "catalog.auto_update_tried",
        "catalog.auto_updates_set",
        "catalog.cutover",
        "catalog.install.connect_ref",
        "catalog.install.defaults",
        "catalog.install.github",
        "catalog.install_set",
        "catalog.install_target_set",
        "folder_presence.set",
        "mail.assignments",
        "mail.end_all",
        "member.vouch",
        "project.removal",
        "project.rootless",
        "project.unplace"
    ]);
    body["install_pin_digest"] = Value::Null;
    body["install_incarnation_digest"] = Value::Null;
    body["install_trust_waiting"] = json!([]);
    body
}

/// Collects what a scoped `tracing` subscriber prints, so a test can check
/// the warnings one call logs without installing a global subscriber.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The record-side form of [`runner_formats`], as a reader decodes it.
fn runner_record_formats() -> crate::hub_moves::Formats {
    runner_formats().into()
}

fn runner_formats() -> Formats {
    Formats::new(
        [("session".into(), "session/2".into())].into(),
        vec!["session/2".into(), "session/1".into()],
    )
}

/// Builds the node record this computer would sign from the given `describe`
/// replies, the way the advertisement loop does, and returns its body with
/// the log text printed while the participants were built. `invalid` carries
/// the remembered bad declarations from one build to the next, as the loop
/// does across ticks.
async fn advertise_described(
    f: &Fixture,
    invalid: &mut InvalidFormats,
    described: Vec<(&str, DescribeReply)>,
) -> (Value, String) {
    let logs = Logs::default();
    let output = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || output.clone())
        .finish();
    let participants = crate::test_logs::with_default(subscriber, || {
        described
            .into_iter()
            .map(|(module, reply)| advertised_participant(module.into(), reply, invalid))
            .collect()
    });
    f.residence.watched.write().unwrap().initial = true;
    let error = f
        .residence
        .advertise_node(participants, true)
        .await
        .unwrap_err();
    assert_eq!(error.code, "captured_node");
    let body = f.backend.advertised_node.lock().unwrap().take().unwrap();
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    (body, logs)
}

#[tokio::test]
async fn hub_node_record_advertises_declared_formats() {
    let f = Fixture::new("node-declared-formats", "captured_node");
    let reply = DescribeReply::new(vec!["session".into()], Vec::new(), false)
        .with_formats(runner_formats());
    let (body, logs) =
        advertise_described(&f, &mut InvalidFormats::new(), vec![("runner", reply)]).await;
    assert_eq!(body, node_with_install_readiness(NODE_WITH_FORMATS));
    assert!(!logs.contains("WARN"), "unexpected warning: {logs}");
    let accepted = f.judge_node(body).await.unwrap();
    let node: Node = serde_json::from_value(accepted.body).unwrap();
    assert_eq!(node.participants[0].formats, Some(runner_record_formats()));
}

#[tokio::test]
async fn hub_node_record_drops_formats_beyond_record_limits() {
    let f = Fixture::new("node-invalid-declared-formats", "captured_node");
    let reply = DescribeReply::new(vec!["session".into()], Vec::new(), false)
        .with_formats(Formats::new(BTreeMap::new(), vec!["session 2".into()]));
    let (body, logs) =
        advertise_described(&f, &mut InvalidFormats::new(), vec![("runner", reply)]).await;
    assert_eq!(body, node_with_install_readiness(NODE_WITHOUT_FORMATS));
    assert_eq!(logs.matches("WARN").count(), 1, "logs: {logs}");
    assert!(logs.contains("module=runner"), "logs: {logs}");
    f.judge_node(body).await.unwrap();
}

#[tokio::test]
async fn hub_node_record_keeps_each_participants_own_formats() {
    let f = Fixture::new("node-mixed-formats", "captured_node");
    let kinds = || vec!["session".into()];
    let too_many_reads = Formats::new(BTreeMap::new(), vec!["f".into(); 65]);
    let (body, logs) = advertise_described(
        &f,
        &mut InvalidFormats::new(),
        vec![
            (
                "alpha",
                DescribeReply::new(kinds(), Vec::new(), false).with_formats(runner_formats()),
            ),
            (
                "beta",
                DescribeReply::new(kinds(), Vec::new(), false).with_formats(too_many_reads),
            ),
            ("gamma", DescribeReply::new(kinds(), Vec::new(), false)),
        ],
    )
    .await;
    assert_eq!(logs.matches("WARN").count(), 1, "logs: {logs}");
    assert!(logs.contains("module=beta"), "logs: {logs}");
    let accepted = f.judge_node(body).await.unwrap();
    let node: Node = serde_json::from_value(accepted.body).unwrap();
    let formats: Vec<_> = node
        .participants
        .iter()
        .map(|p| (p.module.as_str(), p.formats.clone()))
        .collect();
    assert_eq!(
        formats,
        [
            ("alpha", Some(runner_record_formats())),
            ("beta", None),
            ("gamma", None),
        ]
    );
}

#[tokio::test]
async fn hub_node_record_warns_once_per_bad_formats_declaration() {
    let f = Fixture::new("node-bad-formats-warn-once", "captured_node");
    let mut invalid = InvalidFormats::new();
    let describe = |formats: Option<Formats>| {
        let reply = DescribeReply::new(vec!["session".into()], Vec::new(), false);
        let reply = match formats {
            Some(formats) => reply.with_formats(formats),
            None => reply,
        };
        vec![("runner", reply)]
    };
    let bad = |token: &str| Some(Formats::new(BTreeMap::new(), vec![token.into()]));
    // Each step is one advertisement tick: what runner declares, and how many
    // warnings that tick should log.
    let ticks = [
        ("first bad declaration", bad("session 2"), 1),
        ("same bad declaration again", bad("session 2"), 0),
        ("changed bad declaration", bad("session 3"), 1),
        ("changed one repeated", bad("session 3"), 0),
        ("valid declaration", Some(runner_formats()), 0),
        ("earlier bad one after a valid one", bad("session 2"), 1),
        ("no declaration", None, 0),
        ("bad again after none", bad("session 2"), 1),
    ];
    for (tick, formats, warnings) in ticks {
        let (body, logs) = advertise_described(&f, &mut invalid, describe(formats)).await;
        assert_eq!(logs.matches("WARN").count(), warnings, "{tick}: {logs}");
        if warnings > 0 {
            assert!(logs.contains("module=runner"), "{tick}: {logs}");
        }
        f.judge_node(body).await.unwrap();
    }
}

#[tokio::test]
async fn hub_node_record_round_trips_with_and_without_formats() {
    let f = Fixture::new("node-formats-round-trip", "unexpected_write");
    for (before, has_formats) in [(NODE_WITH_FORMATS, true), (NODE_WITHOUT_FORMATS, false)] {
        let accepted = f
            .judge_node(serde_json::from_str(before).unwrap())
            .await
            .unwrap();
        let node: Node = serde_json::from_value(accepted.body).unwrap();
        assert_eq!(node.v, 1);
        assert_eq!(node.participants[0].formats.is_some(), has_formats);
        let after = serde_json::to_value(node).unwrap();
        assert_eq!(entorhinal_catalog::jcs::to_string(&after).unwrap(), before);
    }
}

#[tokio::test]
async fn hub_node_record_refuses_invalid_formats() {
    let f = Fixture::new("invalid-node-formats", "unexpected_write");
    let node_with_formats = |formats| {
        let mut node: Value = serde_json::from_str(NODE_WITHOUT_FORMATS).unwrap();
        node["participants"][0]["formats"] = formats;
        node
    };
    let writes = |len| {
        (0..len)
            .map(|i| (format!("ref-{i}"), json!("f")))
            .collect::<serde_json::Map<_, _>>()
    };
    let mut max_writes = writes(31);
    let max_token = "~".repeat(128);
    max_writes.insert(max_token.clone(), json!(max_token));
    let mut max_reads = vec!["f"; 63];
    max_reads.push(&max_token);
    f.judge_node(node_with_formats(
        json!({"writes": max_writes, "reads": max_reads}),
    ))
    .await
    .unwrap();

    let mut invalid = vec![
        (json!({"writes": writes(33), "reads": []}), "record_invalid"),
        (
            json!({"writes": {}, "reads": vec!["f"; 65]}),
            "record_invalid",
        ),
        (
            json!({"writes": {}, "reads": [], "extra": true}),
            "invalid_params",
        ),
    ];
    for token in [
        "".into(),
        "a".repeat(129),
        "a b".into(),
        "\n".into(),
        "é".into(),
        "\x7f".into(),
    ] {
        invalid.extend([
            (
                json!({"writes": {(&token): "f"}, "reads": []}),
                "record_invalid",
            ),
            (
                json!({"writes": {"ref": token}, "reads": []}),
                "record_invalid",
            ),
            (json!({"writes": {}, "reads": [token]}), "record_invalid"),
        ]);
    }
    for (formats, code) in invalid {
        let error = f
            .judge_node(node_with_formats(formats.clone()))
            .await
            .err()
            .unwrap_or_else(|| panic!("accepted invalid formats: {formats}"));
        assert_eq!(error.code, code, "formats: {formats}");
    }
}

#[tokio::test]
async fn hub_audit_regression_closed_create_episode_concludes_recovery() {
    let f = Fixture::new("closed-create-episode", "member_episode_invalid");
    let log_step = format!("{}{CREATE}", hub_write::CONTINUE);
    f.applied_create(&log_step).await;
    f.backend.applied.store(2, Ordering::Relaxed);
    assert!(
        !f.residence.recover_creates(&log_step).await.unwrap(),
        "closed create episode kept the recovery loop armed"
    );
    assert_eq!(f.backend.writes.load(Ordering::Relaxed), 0);
    let outcome = f
        .residence
        .sql
        .test_store()
        .hub_attempt("create")
        .unwrap()
        .unwrap()
        .outcome
        .unwrap();
    assert_eq!(outcome.value["code"], "residence_create_episode_closed");
}

#[tokio::test]
async fn hub_audit_regression_create_reply_keeps_applied_agent_when_claim_is_unsettled() {
    let f = Fixture::new("settled-agent-create", "hub_write_unsettled");
    f.applied_create(CREATE_KV).await;
    let saved = f
        .residence
        .sql
        .test_store()
        .hub_attempt("create")
        .unwrap()
        .unwrap();
    hub_write::refuse_attempt(
        &f.residence.sql,
        &saved,
        HandlerError::new("hub_write_unsettled", "KV history unavailable"),
        Instant::now() + BUDGET,
    )
    .await
    .unwrap();
    let bytes = f
        .residence
        .create("create", "digest", None, Instant::now() + BUDGET)
        .await
        .unwrap();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["result"]["agent"]["agent_id"], AGENT);
}

#[tokio::test]
async fn hub_audit_regression_role_acquisition_held_until_expiry_or_applied_removal() {
    for removed in [false, true] {
        let f = Fixture::new("early-role-acquire", "unexpected_write");
        let deadline = Instant::now() + BUDGET;
        f.residence
            .observe(&f.role_entry(A, 1).await, deadline)
            .await
            .unwrap();
        let early = HeldDelivery {
            entry: f.role_entry(B, 2).await.into(),
            arrival_head: None,
            waiting_for_anchor: false,
            waiting_for_membership: false,
            lease_retry_at: None,
        };
        let mut pending = HashMap::new();
        f.residence.observe_or_hold(early, &mut pending).await;
        assert!(
            pending.contains_key(ROLE_KEY),
            "accepted early acquisition without expiry or a removal"
        );
        assert_eq!(
            pending[ROLE_KEY].lease_retry_at,
            Some(1_000 + role_leases::LEASE_MS)
        );
        let held = f
            .residence
            .sql
            .test_store()
            .hub_kv_cached(ROLE_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(held.revision, 2);
        assert_eq!(held.accepted_revision, Some(1));
        assert!(!held.integrity_failed);
        let at = if removed {
            f.backend.applied.store(2, Ordering::Relaxed);
            1_001
        } else {
            1_000 + role_leases::LEASE_MS
        };
        f.clock.store(at, Ordering::Relaxed);
        let early = pending.remove(ROLE_KEY).unwrap();
        f.residence.observe_or_hold(early, &mut pending).await;
        assert!(pending.is_empty());
        let cached = f
            .residence
            .sql
            .test_store()
            .hub_kv_cached(ROLE_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(cached.accepted_revision, Some(2));
        assert!(!cached.integrity_failed);
    }
}

#[tokio::test]
async fn hub_audit_regression_role_acquisition_after_expiry_is_not_held() {
    let f = Fixture::new("ordinary-role-expiry", "unexpected_write");
    let deadline = Instant::now() + BUDGET;
    f.residence
        .observe(&f.role_entry(A, 1).await, deadline)
        .await
        .unwrap();
    f.clock.fetch_add(role_leases::LEASE_MS, Ordering::Relaxed);
    f.residence
        .observe(&f.role_entry(B, 2).await, deadline)
        .await
        .unwrap();
    assert_eq!(
        f.residence
            .sql
            .test_store()
            .hub_kv_cached(ROLE_KEY)
            .unwrap()
            .unwrap()
            .accepted_revision,
        Some(2)
    );
}

#[tokio::test]
async fn hub_restore_claim_over_archive_is_accepted_from_a_current_member() {
    let f = Fixture::new("restore-claim-accepted", "unexpected_write");
    f.observe_archive().await;
    let restore = Record {
        cut_id: Some("c".repeat(32)),
        ..Record::new(B, 0, 3, false)
    };
    f.residence
        .observe(
            &f.residence_entry(B, 2, json!(restore)).await,
            Instant::now() + BUDGET,
        )
        .await
        .unwrap();
    let cached = f.cached_residence();
    assert_eq!(cached.accepted_revision, Some(2));
    assert!(!cached.integrity_failed);
    let body: Record = serde_json::from_value(cached.body.unwrap()).unwrap();
    assert_eq!(body.holder.computer(), Some(B));
    assert_eq!(body.gen, 3);
}

#[tokio::test]
async fn hub_restore_claim_other_consecutive_records_over_archive_still_refuse() {
    let restore = || Record::new(B, 0, 3, false);
    let refused = [
        (
            "forced",
            B,
            json!(Record {
                forced: true,
                ..restore()
            }),
            1,
        ),
        (
            "seeded",
            B,
            json!(Record {
                seeded: Some(true),
                ..restore()
            }),
            1,
        ),
        (
            "names another holder",
            B,
            json!(Record {
                holder: Holder::Computer(A.into()),
                ..restore()
            }),
            1,
        ),
        (
            "names another holder episode",
            B,
            json!(Record {
                holder_ep: 1,
                ..restore()
            }),
            1,
        ),
        (
            "archives again",
            B,
            json!({
                "v":1,"holder":{"kind":"archive","archive_id":"ef".repeat(16)},
                "gen":3,"writer":B,"forced":false,
            }),
            1,
        ),
        // At applied position 2 the test backend has closed A's episode, so
        // A is a known member but no longer a current one.
        (
            "writer is not current",
            A,
            json!(Record::new(A, 0, 3, false)),
            2,
        ),
    ];
    for (case, writer, body, applied) in refused {
        let f = Fixture::new("restore-claim-refused", "unexpected_write");
        let old = f.observe_archive().await;
        f.backend.applied.store(applied, Ordering::Relaxed);
        let key = key(AGENT);
        let bytes = f.sign(&key, "residence", writer, CREATE_ID, body).await;
        let error = f
            .residence
            .judge(
                AGENT,
                &key,
                &bytes,
                Some(&old),
                &mut None,
                Instant::now() + BUDGET,
            )
            .await
            .err()
            .unwrap_or_else(|| panic!("{case}: accepted a record over an archive"));
        assert_eq!(error.code, "record_invalid", "{case}");
        assert_eq!(
            error.message, "cannot replace an archived residence",
            "{case}"
        );
    }
}

#[tokio::test]
async fn hub_restore_claim_regression_new_member_waits_for_its_join_entry() {
    let f = Fixture::new("restore-claim-new-member", "unexpected_write");
    f.observe_archive().await;
    *f.backend.joining.lock().unwrap() = Some(B);
    let entry = f
        .residence_entry(B, 2, json!(Record::new(B, 0, 3, false)))
        .await;
    let error = f
        .residence
        .observe(&entry, Instant::now() + BUDGET)
        .await
        .unwrap_err();
    assert_eq!(error.code, "writer_unknown");
    let held = f.cached_residence();
    assert_eq!(held.accepted_revision, Some(1));
    assert!(!held.integrity_failed);
    *f.backend.joining.lock().unwrap() = None;
    f.residence
        .observe(&entry, Instant::now() + BUDGET)
        .await
        .unwrap();
    let cached = f.cached_residence();
    assert_eq!(cached.accepted_revision, Some(2));
    assert!(!cached.integrity_failed);
}

#[tokio::test]
async fn hub_restore_claim_non_consecutive_record_over_archive_follows_ordinary_rules() {
    // This computer missed the restore and every record after it up to
    // generation 4, so the archive is still its cached previous record.
    for forced in [false, true] {
        let f = Fixture::new("restore-claim-non-consecutive", "unexpected_write");
        f.observe_archive().await;
        f.residence
            .observe(
                &f.residence_entry(B, 2, json!(Record::new(B, 0, 4, forced)))
                    .await,
                Instant::now() + BUDGET,
            )
            .await
            .unwrap();
        let cached = f.cached_residence();
        assert_eq!(cached.accepted_revision, Some(2), "forced: {forced}");
        assert!(!cached.integrity_failed, "forced: {forced}");
    }
}

#[tokio::test]
async fn has_device_removal_intake_pauses_while_join_target_or_seeding_holds() {
    struct StubIntake;
    #[async_trait::async_trait]
    impl crate::hub_epoch::RemovalIntake for StubIntake {
        async fn deliver_batch(&self, _: &[&[u8]], _: Instant) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    let f = Fixture::new("device-removal-join-pause", "unexpected_write");
    let handler = ProjectsHandler::new().unwrap();
    *handler.hub_residence.lock().unwrap() = Some(Running {
        service: f.residence.clone(),
        fenced: false,
        watch: tokio::spawn(std::future::pending()),
        recovery: None,
        permissions: tokio::spawn(std::future::pending()),
        seed: None,
        epochs: Some((Arc::new(StubIntake), tokio::spawn(std::future::pending()))),
    });
    assert!(handler.has_device_removal_intake());

    let target = crate::hub_join::Target {
        hub: crate::hub_move::HubRef {
            id: "22".repeat(32),
            generation: 2,
        },
        fleet: "ff".repeat(32),
        old_fleet: "ee".repeat(32),
    };
    handler
        .health
        .hub
        .movement
        .set_join_target(Some(target))
        .unwrap();
    assert!(!handler.has_device_removal_intake());

    handler.health.hub.movement.set_join_target(None).unwrap();
    assert!(handler.has_device_removal_intake());

    handler
        .health
        .hub
        .movement
        .set_installed(Some("11".repeat(32)));
    handler
        .health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(crate::hub_move::HubRef {
                id: "22".repeat(32),
                generation: 2,
            }),
            moving: false,
        });
    assert!(!handler.has_device_removal_intake());

    handler
        .health
        .hub
        .movement
        .set_installed(Some("22".repeat(32)));
    assert!(handler.has_device_removal_intake());

    handler
        .health
        .hub
        .movement
        .breach
        .store(true, Ordering::Release);
    assert!(!handler.has_device_removal_intake());
}
