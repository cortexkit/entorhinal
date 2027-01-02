use std::{collections::BTreeMap, path::PathBuf, sync::Mutex};

use cortexkit_claustrum_client::{ClaustrumCredentialResolver, CredentialErrorClass};
use serde_json::json;

use super::*;
use crate::{
    fleet_record::{self, Header},
    hub_membership::{
        tests::{anchor, ChangingRoster, Roster},
        PeerAnchor,
    },
    hub_write::{tests::TestKeys, KvEntry},
};
use entorhinal_core::hub_store::HubAttemptWrite;

const A: &str = "0123456789abcdef0123456789abcdef";
const B: &str = "fedcba9876543210fedcba9876543210";
const C: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[derive(Default)]
struct Positions {
    entries: Mutex<BTreeMap<u64, Vec<u8>>>,
    reads: Mutex<Vec<u64>>,
    hold: Mutex<Option<Arc<Notify>>>,
    fail_head: Mutex<Vec<HandlerError>>,
    head_calls: Mutex<Vec<Instant>>,
    expire_on_entry: Mutex<Option<u64>>,
    publish: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    // The connection used to install or join another hub, when a test has one.
    seed: Mutex<Option<(async_nats::Client, Arc<HealthGauges>)>>,
    tail_feed: Mutex<Option<Feed<LogDelivery>>>,
    tail_starts: Mutex<Vec<u64>>,
    reconcile_writes: std::sync::atomic::AtomicBool,
    reconcile_fault: Mutex<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
}

impl LogTransport for Positions {
    async fn join_keys(&self, prefix: &str, _: Instant) -> Result<Vec<String>, HandlerError> {
        if prefix == "move." {
            Ok(vec![])
        } else {
            Err(HandlerError::new(
                "hub_unavailable",
                "join key listing unavailable",
            ))
        }
    }

    async fn seed_session(&self, _: Instant) -> Result<Option<Session>, HandlerError> {
        let seed = self.seed.lock().unwrap().clone();
        Ok(seed.map(|(client, health)| Session::new(client, health)))
    }

    fn tail(self: &Arc<Self>, applied: u64) -> Feed<LogDelivery> {
        self.tail_starts.lock().unwrap().push(applied);
        self.tail_feed
            .lock()
            .unwrap()
            .take()
            .expect("test drives individual tail deliveries")
    }
}

mod hold_health;
mod reconcile;
mod replacement;
mod vouch_wake;

impl Transport for Positions {
    async fn log_entry(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        if self
            .reconcile_fault
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|fault| fault())
        {
            return Err(HandlerError::new(
                "hub_unavailable",
                "simulated recovery interruption",
            ));
        }
        self.reads.lock().unwrap().push(sequence);
        if *self.expire_on_entry.lock().unwrap() == Some(sequence) {
            *self.expire_on_entry.lock().unwrap() = None;
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::advance(remaining + Duration::from_millis(1)).await;
            return Err(HandlerError::new(
                "hub_unavailable",
                "hub request deadline elapsed",
            ));
        }
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            hold.notified().await;
        }
        Ok(self.entries.lock().unwrap().get(&sequence).cloned())
    }
    async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
        self.head_calls.lock().unwrap().push(Instant::now());
        if let Some(error) = self.fail_head.lock().unwrap().pop() {
            return Err(error);
        }
        Ok(self
            .entries
            .lock()
            .unwrap()
            .last_key_value()
            .map_or(0, |(head, _)| *head))
    }
    async fn kv_entry(&self, _: &str, _: Instant) -> Result<Option<KvEntry>, HandlerError> {
        unreachable!()
    }
    async fn kv_fence_entry(&self, key: &str, _: Instant) -> Result<Option<KvEntry>, HandlerError> {
        assert!(key == "epoch" || key.starts_with("node."));
        Ok(None)
    }
    async fn send(
        &self,
        write: &HubAttemptWrite,
        _: &str,
        _: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        if self.reconcile_writes.load(Ordering::Acquire) {
            if self
                .reconcile_fault
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|fault| fault())
            {
                return Err(HandlerError::new(
                    "hub_unavailable",
                    "simulated recovery interruption",
                ));
            }
            let mut entries = self.entries.lock().unwrap();
            let head = entries
                .last_key_value()
                .map_or(0, |(position, _)| *position);
            if write.expected != head {
                return Err(hub_write::moved());
            }
            entries.insert(head + 1, write.value.clone());
            return Ok(Some(head + 1));
        }
        let (started, release) = self
            .publish
            .lock()
            .unwrap()
            .take()
            .expect("unexpected send");
        assert_eq!(write.step, "member.key");
        started.send(()).unwrap();
        release.await.unwrap();
        Ok(Some(write.expected + 1))
    }
}

struct Scratch(
    PathBuf,
    Arc<std::sync::Mutex<Option<RegistryStore>>>,
    cortexkit_store_types::StorageDescriptor,
);
impl Drop for Scratch {
    fn drop(&mut self) {
        self.1.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn tail(base: i64) -> (Scratch, Tail<Positions, TestKeys>) {
    let fixture = tail_with(base, A, vec![anchor(B, &TestKeys::new())]);
    fixture
        .1
        .membership
        .discover(0, Instant::now() + READ_BUDGET)
        .await
        .unwrap();
    fixture
}

fn tail_with(
    base: i64,
    own_box: &str,
    current_peers: Vec<PeerAnchor>,
) -> (Scratch, Tail<Positions, TestKeys>) {
    let (path, descriptor) = crate::tests::scratch_descriptor("hub-identity-log-tail");
    let store = RegistryStore::open(&descriptor).unwrap();
    store.apply_entry("agent.cutover", "{}", "test", None, |tx| {
        tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=?1,last_applied_position=?1,last_seen_head=?1", [base])?;
        Ok(())
    }).unwrap();
    let keys = Arc::new(TestKeys::new());
    let peers = Arc::new(Roster(current_peers));
    let signer = Arc::new(ClaustrumCredentialResolver::with_target(keys.clone(), 0));
    let transport = Arc::new(Positions::default());
    let slot = Arc::new(std::sync::Mutex::new(Some(store)));
    let sql = HubSql::new(&slot, Arc::default());
    let membership = Arc::new(Membership::new(
        transport.clone(),
        sql.clone(),
        AnchorSource {
            own_box: own_box.into(),
            peers: peers.clone(),
            signer: signer.clone(),
        },
    ));
    (
        Scratch(path, slot, descriptor),
        Tail {
            permission_recovery: Arc::new(crate::hub_reconcile::callosum::Unadvertised),
            link: Arc::new(Link {
                transport,
                trust: keys.clone(),
                signer,
                vault: keys,
                peers,
            }),
            sql,
            health: Arc::new(HealthGauges::default()),
            commits: Arc::new(Notify::new()),
            base,
            applied: base,
            snapshot: Snapshot::default(),
            membership,
            writer: Arc::default(),
            connected_head: None,
            observed_head: None,
            compared_hub: None,
            epoch: None,
            highest_epoch: None,
            linked: Arc::default(),
        },
    )
}

async fn signed(
    tail: &Tail<Positions, TestKeys>,
    sequence: u64,
    id: u64,
    writer: &str,
    body: Value,
) -> LogDelivery {
    let kind = op(&body).unwrap().to_owned();
    signed_with(
        tail.link.signer.as_ref(),
        tail.link.vault.as_ref(),
        sequence,
        (writer, 0),
        &kind,
        body,
        id,
    )
    .await
}

async fn signed_with(
    signer: &dyn CredentialResolver,
    vault: &dyn EpochVault,
    sequence: u64,
    writer: (&str, u64),
    kind: &str,
    body: Value,
    id: u64,
) -> LogDelivery {
    let bytes = fleet_record::prepare(
        signer,
        vault,
        &Header {
            kind: kind.into(),
            key: LOG_KEY.into(),
            writer: writer.0.into(),
            writer_ep: writer.1,
            entry_id: format!("{id:032x}"),
        },
        &body,
    )
    .await
    .unwrap()
    .into_bytes();
    LogDelivery { sequence, bytes }
}

fn part(index: u64, count: u64) -> Value {
    json!({"op":SNAPSHOT,"snapshot_id":"snapshot","part":index,"parts":count,"tables":{}})
}

#[tokio::test]
async fn hub_reader_regression_lagging_tail_does_not_refuse_an_unlisted_member() {
    use crate::hub_transport::test_tail_feed;
    use futures_util::stream;
    let c = Arc::new(TestKeys::with_seed(41));
    let c_signer = ClaustrumCredentialResolver::with_target(c.clone(), 0);
    let (_a_dir, mut listed) = tail_with(0, A, vec![anchor(C, &c)]);
    let (_b_dir, mut lagging) = tail_with(0, B, vec![]);
    let peers = Arc::new(ChangingRoster(watch::channel(Vec::new()).0));
    Arc::get_mut(&mut lagging.link).unwrap().peers = peers.clone();
    lagging.membership = Arc::new(Membership::new(
        lagging.link.transport.clone(),
        lagging.sql.clone(),
        AnchorSource {
            own_box: B.into(),
            peers: peers.clone(),
            signer: lagging.link.signer.clone(),
        },
    ));
    let key = signed_with(
        &c_signer,
        listed.link.vault.as_ref(),
        1,
        (C, 0),
        "member.key",
        key_body(C, &c, &[&c]),
        1,
    )
    .await;
    for tail in [&mut listed, &mut lagging] {
        put(tail, &key);
        tail.reconnect().await.unwrap();
    }
    let delivery = move || LogDelivery {
        sequence: 1,
        bytes: key.bytes.clone(),
    };
    assert!(listed.apply(delivery()).await.unwrap());
    assert_eq!(listed.membership.current_member_episode(C, 1), Some(0));
    let error = lagging.apply(delivery()).await.unwrap_err();
    assert_eq!(lagging.membership.current_member_episode(C, 1), None);
    assert_eq!(error.code, "writer_unknown");
    assert!(error.message.contains(C));

    let successor = signed(&lagging, 2, 2, B, member(B)).await;
    put(&lagging, &successor);
    let health = lagging.health.clone();
    Hub::new(crate::log_client::SubcConnector::default(), health.clone()).activate();
    let store = lagging.sql.test_store();
    let feed = test_tail_feed(health.clone(), 0, move |cursor| {
        assert_eq!(cursor, 0, "the held entry was skipped");
        stream::iter([
            Some(delivery()),
            Some(LogDelivery {
                sequence: 2,
                bytes: successor.bytes.clone(),
            }),
        ])
        .chain(stream::pending())
    });
    let running = tokio::spawn(lagging.run(feed));
    wait_until(|| health.log_state.load(Ordering::Relaxed) == 9).await;
    let mut metrics = json!({});
    health.hub.report(&mut metrics);
    assert_eq!(
        metrics["hubLogHold"],
        json!({"code":"writer_unknown","writer":C})
    );
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        0
    );
    peers.0.send_replace(vec![anchor(C, &c)]);
    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 2).await;
    wait_until(|| health.hub_membership.load(Ordering::Acquire) == 2).await;
    assert_eq!(health.log_state.load(Ordering::Relaxed), 0);
    running.abort();
    let _ = running.await;
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("tail did not reach expected state");
}

#[tokio::test(start_paused = true)]
async fn hub_reader_regression_tail_reopens_and_restores_the_idle_barrier() {
    use crate::hub_transport::test_tail_feed;
    use futures_util::{stream, StreamExt};
    let (_scratch, tail) = tail(0).await;
    let health = tail.health.clone();
    let (error, rx) = tokio::sync::oneshot::channel();
    let (reopened, ready) = tokio::sync::oneshot::channel();
    let mut rx = Some(rx);
    let mut reopened = Some(reopened);
    let feed = test_tail_feed(health.clone(), 0, move |cursor| {
        assert_eq!(cursor, 0);
        let rx = rx.take();
        if rx.is_none() {
            reopened.take().unwrap().send(()).unwrap();
        }
        stream::iter(rx)
            .then(|error| async {
                error.await.unwrap();
                None
            })
            .chain(stream::pending())
    });
    let task = tokio::spawn(tail.run(feed));
    while health.hub_membership.load(Ordering::Acquire) != 2 {
        tokio::task::yield_now().await;
    }
    error.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .expect("idle tail did not reopen after heartbeat error")
        .unwrap();
    let barrier = async {
        while health.hub_membership.load(Ordering::Acquire) != 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), barrier)
        .await
        .expect("idle tail did not restore its membership barrier");
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn hub_reader_regression_tail_retries_storage_failures() {
    let (_scratch, tail) = tail(0).await;
    assert!(tail.retryable(&HandlerError::new("storage_error", "store busy")));
}

#[tokio::test]
async fn hub_membership_retries_an_unapplied_watch_roster_without_a_read() {
    use crate::hub_transport::test_tail_feed;
    use futures_util::stream::{self, BoxStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    struct WatchRoster {
        source: Arc<ChangingRoster>,
        reads: AtomicUsize,
        fail_once: AtomicBool,
        failed: Notify,
    }

    #[async_trait::async_trait]
    impl PeerKeysRead for WatchRoster {
        async fn peer_keys_read(&self) -> Result<Vec<PeerAnchor>, HandlerError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.source.peer_keys_read().await
        }

        async fn own_fingerprint(&self) -> Result<String, HandlerError> {
            if self.fail_once.swap(false, Ordering::Relaxed) {
                self.failed.notify_one();
                return Err(HandlerError::new("local_identity_unavailable", "retry"));
            }
            self.source.own_fingerprint().await
        }

        fn peer_key_updates(
            self: Arc<Self>,
        ) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>> {
            self.source.clone().peer_key_updates()
        }
    }

    let (_scratch, mut tail) = tail_with(0, A, vec![]);
    let peers = Arc::new(WatchRoster {
        source: Arc::new(ChangingRoster(watch::channel(Vec::new()).0)),
        reads: AtomicUsize::new(0),
        fail_once: AtomicBool::new(false),
        failed: Notify::new(),
    });
    Arc::get_mut(&mut tail.link).unwrap().peers = peers.clone();
    let membership = Arc::new(Membership::new(
        tail.link.transport.clone(),
        tail.sql.clone(),
        AnchorSource {
            own_box: A.into(),
            peers: peers.clone(),
            signer: tail.link.signer.clone(),
        },
    ));
    tail.membership = membership.clone();
    let health = tail.health.clone();
    Hub::new(crate::log_client::SubcConnector::default(), health.clone()).activate();
    let feed = test_tail_feed(health.clone(), 0, |_| stream::pending());
    let task = tokio::spawn(tail.run(feed));
    wait_until(|| health.hub_membership.load(Ordering::Acquire) == 2).await;
    assert_eq!(peers.reads.load(Ordering::Relaxed), 1, "initial discovery");

    let new_peer = anchor(C, &TestKeys::with_seed(41));
    peers.fail_once.store(true, Ordering::Relaxed);
    peers.source.0.send_replace(vec![new_peer.clone()]);
    tokio::time::timeout(Duration::from_secs(5), peers.failed.notified())
        .await
        .expect("the watch roster was not attempted");
    assert!(membership.current_anchor(C).is_none());
    wait_until(|| membership.current_anchor(C) == Some(new_peer.clone())).await;
    assert_eq!(
        peers.reads.load(Ordering::Relaxed),
        1,
        "no peer read on retry"
    );
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn hub_reader_regression_member_key_publication_does_not_delay_apply() {
    use crate::hub_transport::test_tail_feed;
    use futures_util::stream;
    let (_scratch, mut tail) = tail(0).await;
    let snapshot = signed(&tail, 1, 1, A, part(1, 1)).await;
    put(&tail, &snapshot);
    assert!(tail.apply(snapshot).await.unwrap());

    let (started, publishing) = tokio::sync::oneshot::channel();
    let (_release, withheld) = tokio::sync::oneshot::channel();
    *tail.link.transport.publish.lock().unwrap() = Some((started, withheld));
    let (append, delivery) = tokio::sync::oneshot::channel();
    let mut delivery = Some(delivery);
    let feed = test_tail_feed(tail.health.clone(), 1, move |cursor| {
        assert_eq!(cursor, 1);
        stream::iter(delivery.take())
            .then(|next| async { Some(next.await.unwrap()) })
            .chain(stream::pending())
    });
    let next = signed(&tail, 2, 2, B, member(B)).await;
    let transport = tail.link.transport.clone();
    let store = tail.sql.test_store();
    let task = tokio::spawn(tail.run(feed));
    tokio::time::timeout(Duration::from_secs(5), publishing)
        .await
        .expect("local key publication did not start")
        .unwrap();
    transport
        .entries
        .lock()
        .unwrap()
        .insert(2, next.bytes.clone());
    append
        .send(next)
        .unwrap_or_else(|_| panic!("tail dropped its feed"));
    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 2).await;
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn hub_reader_regression_membership_resumes_scan_from_the_durable_cursor() {
    let (_scratch, tail) = tail(0).await;
    let c = Arc::new(TestKeys::with_seed(41));
    let key = signed_with(
        &ClaustrumCredentialResolver::with_target(c.clone(), 0),
        tail.link.vault.as_ref(),
        1,
        (C, 0),
        "member.key",
        key_body(C, &c, &[&c]),
        1,
    )
    .await;
    put(&tail, &key);
    put(&tail, &signed(&tail, 2, 2, A, member(A)).await);
    let deadline = Instant::now() + READ_BUDGET;
    tail.membership.discover(2, deadline).await.unwrap();
    tail.link.transport.reads.lock().unwrap().clear();
    put(&tail, &signed(&tail, 3, 3, A, member(A)).await);
    let restarted = Membership::new(
        tail.link.transport.clone(),
        tail.sql.clone(),
        AnchorSource {
            own_box: A.into(),
            peers: Arc::new(Roster(vec![anchor(C, &c)])),
            signer: tail.link.signer.clone(),
        },
    );
    restarted.discover(3, deadline).await.unwrap();
    assert_eq!(*tail.link.transport.reads.lock().unwrap(), [3]);
    let record = UnverifiedRecord::parse(LOG_KEY, &key.bytes).unwrap();
    assert!(restarted.verify_log(record, 1, deadline).await.is_ok());
}

#[tokio::test]
async fn hub_identity_log_multipart_apply_is_atomic_and_redelivery_is_inert() {
    let (_dir, mut tail) = tail(17).await;
    let first = signed(&tail, 1, 1, A, part(1, 2)).await;
    let generation = tail.sql.test_store().generation().unwrap();
    assert!(!tail
        .apply(LogDelivery {
            sequence: 1,
            bytes: first.bytes.clone()
        })
        .await
        .unwrap());
    assert!(!tail
        .apply(LogDelivery {
            sequence: 1,
            bytes: first.bytes.clone()
        })
        .await
        .unwrap());
    assert_eq!(
        tail.sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        17
    );
    assert_eq!(tail.sql.test_store().generation().unwrap(), generation);
    assert_eq!(
        tail.sql
            .test_store()
            .journal_log_position(&format!("{:032x}", 1))
            .unwrap(),
        None
    );

    let second = signed(&tail, 2, 2, B, part(2, 2)).await;
    assert!(tail.apply(second).await.unwrap());
    assert_eq!(
        tail.sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        19
    );
    assert_eq!(
        tail.sql
            .test_store()
            .journal_log_position(&format!("{:032x}", 1))
            .unwrap(),
        Some(18)
    );
    assert_eq!(
        tail.sql
            .test_store()
            .journal_log_position(&format!("{:032x}", 2))
            .unwrap(),
        Some(19)
    );
    let generation = tail.sql.test_store().generation().unwrap();
    let commits = tail.commits.clone();
    let mut notified = std::pin::pin!(commits.notified());
    notified.as_mut().enable();
    assert!(!tail.apply(first).await.unwrap());
    assert!(futures_util::poll!(notified.as_mut()).is_pending());
    assert_eq!(tail.sql.test_store().generation().unwrap(), generation);

    let conflict = signed(&tail, 1, 3, A, part(1, 2)).await;
    assert_eq!(
        tail.apply(conflict).await.unwrap_err().code,
        "hub_log_position_conflict"
    );
    let gap = signed(&tail, 4, 4, A, part(1, 1)).await;
    assert_eq!(tail.apply(gap).await.unwrap_err().code, "hub_log_gap");
    let invalid = signed(&tail, 3, 3, A, member(B)).await;
    assert_eq!(tail.apply(invalid).await.unwrap_err().code, "apply_failed");
    assert_eq!(tail.sql.test_store().generation().unwrap(), generation);
    assert_eq!(
        tail.sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        19
    );
    assert!(futures_util::poll!(notified.as_mut()).is_pending());
}

fn member(author: &str) -> Value {
    json!({"op":"member.set_name","author":author,"display_name":"Fleet box"})
}

#[tokio::test]
async fn hub_identity_log_supersede_checks_the_entire_prefix_and_refuses_migrated_prefix() {
    let (_dir, mut migrated) = tail(17).await;
    let mut supersede = part(1, 1);
    supersede["supersedes_through"] = 17.into();
    let delivery = signed(&migrated, 1, 21, A, supersede).await;
    assert_eq!(
        migrated.apply(delivery).await.unwrap_err().code,
        "hub_supersede_migrated_prefix"
    );
    assert_eq!(
        migrated
            .sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        17
    );
    assert!(migrated.link.transport.reads.lock().unwrap().is_empty());

    for (writer, allowed) in [(A, true), (B, false)] {
        let (_dir, mut fresh) = tail(0).await;
        let before = signed(&fresh, 1, 31, A, member(A)).await;
        fresh
            .link
            .transport
            .entries
            .lock()
            .unwrap()
            .insert(1, before.bytes.clone());
        assert!(fresh.apply(before).await.unwrap());
        let mut supersede = part(1, 1);
        supersede["supersedes_through"] = 1.into();
        supersede["member_name"] = json!({"author":writer,"display_name":"Fleet box"});
        let delivery = signed(&fresh, 2, 32, writer, supersede).await;
        let result = fresh.apply(delivery).await;
        if allowed {
            assert!(result.unwrap());
        } else {
            assert_eq!(
                result.unwrap_err().message,
                "supersede replaces another box's entry at sequence 1"
            );
        }
        assert_eq!(*fresh.link.transport.reads.lock().unwrap(), [1]);
        assert_eq!(
            fresh
                .sql
                .test_store()
                .identity_log_status()
                .unwrap()
                .last_applied_position,
            if allowed { 2 } else { 1 }
        );
    }
}

fn key_body(box_id: &str, current: &TestKeys, history: &[&TestKeys]) -> Value {
    let key = |keys: &TestKeys| json!({"version":keys.key_version(),"pub":keys.public_hex()});
    json!({"box_id":box_id,"fingerprint":"tested-fingerprint","version":current.key_version(),
           "pub":current.public_hex(),"history":history.iter().map(|keys| key(keys)).collect::<Vec<_>>()})
}

fn removed(box_id: &str, history: &[&TestKeys]) -> Value {
    json!({"box_id":box_id,"removal_id":format!("remove-{box_id}"),"epoch":2,
           "key_history":history.iter().map(|k| json!({"version":k.key_version(),"pub":k.public_hex()})).collect::<Vec<_>>()})
}

fn put(tail: &Tail<Positions, TestKeys>, delivery: &LogDelivery) {
    tail.link
        .transport
        .entries
        .lock()
        .unwrap()
        .insert(delivery.sequence, delivery.bytes.clone());
}

#[tokio::test]
async fn hub_membership_cold_join_verifies_rotated_removed_snapshot_signer_and_stops_after_removal()
{
    let old = Arc::new(TestKeys::with_seed(11));
    let rotated = Arc::new(TestKeys::with_seed(12));
    let b = Arc::new(TestKeys::with_seed(13));
    let old_signer = ClaustrumCredentialResolver::with_target(old.clone(), 0);
    let rotated_signer = ClaustrumCredentialResolver::with_target(rotated.clone(), 0);
    let b_signer = ClaustrumCredentialResolver::with_target(b.clone(), 0);
    let (_scratch, mut tail) = tail_with(19, C, vec![anchor(B, &b)]);
    let vault = tail.link.vault.as_ref();
    let first = signed_with(&old_signer, vault, 1, (A, 0), SNAPSHOT, part(1, 1), 1).await;
    let keys = signed_with(
        &rotated_signer,
        vault,
        2,
        (A, 0),
        "member.key",
        key_body(A, &rotated, &[&old, &rotated]),
        2,
    )
    .await;
    let remove = signed_with(
        &b_signer,
        vault,
        3,
        (B, 0),
        "member.removed",
        removed(A, &[&old, &rotated]),
        3,
    )
    .await;
    let forged = signed_with(
        &old_signer,
        vault,
        4,
        (A, 0),
        "member.set_name",
        member(A),
        4,
    )
    .await;
    for entry in [&first, &keys, &remove, &forged] {
        put(&tail, entry);
    }

    let genesis = tail.sql.test_store().generation().unwrap();
    assert!(tail.sql.test_store().hub_anchors().unwrap().is_empty());
    tail.reconnect().await.unwrap();
    tail.update_barrier();
    assert_eq!(tail.health.hub_membership.load(Ordering::Acquire), 1);
    assert_eq!(tail.sequence(), 0);
    assert_eq!(tail.sql.test_store().generation().unwrap(), genesis);
    assert_eq!(
        tail.sql
            .test_store()
            .journal_log_position(&format!("{:032x}", 1))
            .unwrap(),
        None
    );
    assert!(tail
        .sql
        .test_store()
        .hub_anchors()
        .unwrap()
        .iter()
        .all(|anchor| anchor.box_id != A));

    for entry in [first, keys, remove] {
        assert!(tail.apply(entry).await.unwrap());
    }
    let verification = tail.sql.test_store().verify().unwrap();
    assert!(verification.ok, "{verification:?}");
    tail.sql.test_store().rebuild().unwrap();
    assert!(tail.sql.test_store().verify().unwrap().ok);
    assert!(tail
        .sql
        .test_store()
        .agent_changes(genesis, None)
        .unwrap()
        .entries
        .is_empty());
    assert_eq!(tail.membership.open_episode(A, 3), None);
    let error = tail.apply(forged).await.unwrap_err();
    assert_eq!(error.code, "member_episode_invalid");
    tail.stop(4, error).await;
    assert_eq!(tail.health.log_state.load(Ordering::Relaxed), 5);
    assert_eq!(
        tail.sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        22
    );
}

#[tokio::test]
async fn hub_membership_unanchored_removal_chain_cannot_verify_its_first_entry() {
    let a = Arc::new(TestKeys::with_seed(21));
    let b = Arc::new(TestKeys::with_seed(22));
    let (_scratch, mut tail) = tail_with(0, C, vec![]);
    let vault = tail.link.vault.as_ref();
    let a_signer = ClaustrumCredentialResolver::with_target(a.clone(), 0);
    let b_signer = ClaustrumCredentialResolver::with_target(b.clone(), 0);
    let first = signed_with(
        &a_signer,
        vault,
        1,
        (A, 0),
        "member.removed",
        removed(B, &[&b]),
        1,
    )
    .await;
    let second = signed_with(
        &b_signer,
        vault,
        2,
        (B, 0),
        "member.removed",
        removed(A, &[&a]),
        2,
    )
    .await;
    for entry in [&first, &second] {
        put(&tail, entry);
    }
    tail.reconnect().await.unwrap();
    let error = tail.apply(first).await.unwrap_err();
    assert_eq!(error.code, "writer_unknown");
    assert_eq!(
        tail.sql
            .test_store()
            .identity_log_status()
            .unwrap()
            .last_applied_position,
        0
    );
}

#[tokio::test]
async fn hub_membership_holds_unknown_kv_until_its_arrival_head_is_scanned() {
    let (_scratch, tail) = tail(0).await;
    let unrelated = signed(&tail, 1, 1, A, member(A)).await;
    put(&tail, &unrelated);
    let gate = Arc::new(Notify::new());
    *tail.link.transport.hold.lock().unwrap() = Some(gate.clone());
    let impostor = Arc::new(TestKeys::with_seed(67));
    let signer = ClaustrumCredentialResolver::with_target(impostor, 0);
    let key = format!("wrapreq.{A}");
    let prepared = fleet_record::prepare(
        &signer,
        tail.link.vault.as_ref(),
        &Header {
            kind: "wrapreq".into(),
            key: key.clone(),
            writer: A.into(),
            writer_ep: 0,
            entry_id: "10000000000000000000000000000000".into(),
        },
        &json!({"v":1,"request_id":"request"}),
    )
    .await
    .unwrap();
    let record = UnverifiedRecord::parse(&key, &prepared.into_bytes()).unwrap();
    let mut intake = std::pin::pin!(tail.membership.verify_kv(
        record,
        0,
        Sight::FirstOrAfterGap,
        Instant::now() + READ_BUDGET
    ));
    assert!(futures_util::poll!(intake.as_mut()).is_pending());
    assert_eq!(*tail.link.transport.reads.lock().unwrap(), [1]);
    assert_eq!(tail.sequence(), 0);
    gate.notify_one();
    assert_eq!(intake.await.unwrap_err().code, "writer_unknown");
    assert_eq!(tail.sequence(), 0);
}

#[tokio::test]
async fn hub_membership_reconnect_resets_the_barrier_until_the_observed_head_is_applied() {
    let (_scratch, mut tail) = tail(0).await;
    tail.reconnect().await.unwrap();
    tail.update_barrier();
    assert_eq!(tail.health.hub_membership.load(Ordering::Acquire), 2);
    assert!(tail.linked.load(Ordering::Acquire));
    let delivery = signed(&tail, 1, 1, A, member(A)).await;
    put(&tail, &delivery);
    tail.connected_head = None;
    tail.update_barrier();
    assert!(!tail.linked.load(Ordering::Acquire));
    assert_eq!(tail.health.hub_membership.load(Ordering::Acquire), 1);
    tail.reconnect().await.unwrap();
    tail.update_barrier();
    assert_eq!(tail.health.hub_membership.load(Ordering::Acquire), 1);
    assert!(!tail.linked.load(Ordering::Acquire));
    assert!(tail.apply(delivery).await.unwrap());
    tail.update_barrier();
    assert!(tail.linked.load(Ordering::Acquire));
    assert_eq!(tail.health.hub_membership.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn hub_membership_never_serves_local_role_generation_after_activation() {
    let (_scratch, tail) = tail(0).await;
    let handler = ProjectsHandler::with_runtime("membership-read".into(), || 700);
    *handler.store.lock().unwrap() = Some(tail.sql.test_store());
    tail.sql.test_store().apply_entry("agent.cutover", "{}", "test", None, |tx| {
        tx.execute("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_00001234','Test','','assistant',1,1)", [])?;
        Ok(())
    }).unwrap();
    tail.sql.test_store().observe_role_gen("test", 7).unwrap();
    let read = || {
        let location = handler
            .agent_where(json!({"agent_id":"agent_00001234"}))
            .unwrap();
        let role = handler.role_read(json!({"role":"test"})).unwrap();
        [location, role]
            .map(|bytes| serde_json::from_slice::<Value>(&bytes).unwrap()["result"].clone())
    };
    // Hub reads must not fall back to the local generation while membership
    // is loading or ready.
    let unclaimed = json!({"known":false,"status":"unclaimed","holder":null,
        "holder_name":null,"epoch":0,"cut_id":null,"read_at_ms":null,"stale":true});
    let [location, role] = read();
    assert_eq!(location, unclaimed);
    assert_eq!(role["epoch"], 7);
    assert_eq!(role["source"], "local");
    for state in [1, 2] {
        handler
            .health
            .hub_membership
            .store(state, Ordering::Release);
        let [location, role] = read();
        assert_eq!(location, unclaimed);
        assert_eq!(role["stale"], true);
        assert_eq!(role["epoch"], 0);
        assert!(role["holder"].is_null());
    }
}

/// Signs and serves keys like the wrapped resolver, but fails the next `fail`
/// public-key reads with an error of class `class`. `flaky_tail` starts it at
/// `Transport`, the class the vault client reports for a timed-out, dropped or
/// early-ended route handshake.
struct FlakyKey {
    inner: ClaustrumCredentialResolver,
    fail: Mutex<usize>,
    class: Mutex<CredentialErrorClass>,
    reads: Mutex<Vec<Instant>>,
}

impl CredentialResolver for FlakyKey {
    fn resolve<'a>(
        &'a self,
        raw_handle: &'a str,
        min_ttl_ms: Option<u64>,
        force_refresh: bool,
    ) -> cortexkit_claustrum_client::CredentialResolverFuture<
        'a,
        Result<
            cortexkit_claustrum_client::ResolvedCredential,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        self.inner.resolve(raw_handle, min_ttl_ms, force_refresh)
    }

    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> cortexkit_claustrum_client::CredentialResolverFuture<
        'a,
        Result<
            cortexkit_claustrum_client::ResolvedCredential,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        self.inner.get_scoped(credential_id)
    }

    fn sign<'a>(
        &'a self,
        credential_id: &'a str,
        payload: &'a [u8],
    ) -> cortexkit_claustrum_client::CredentialResolverFuture<
        'a,
        Result<
            cortexkit_claustrum_client::CredentialSignature,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        self.inner.sign(credential_id, payload)
    }

    fn public_key<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> cortexkit_claustrum_client::CredentialResolverFuture<
        'a,
        Result<
            cortexkit_claustrum_client::CredentialPublicKey,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        self.reads.lock().unwrap().push(Instant::now());
        let failing = {
            let mut fail = self.fail.lock().unwrap();
            let failing = *fail > 0;
            *fail = fail.saturating_sub(1);
            failing
        };
        if failing {
            let class = *self.class.lock().unwrap();
            let message = match class {
                CredentialErrorClass::AuthRequired => "credential route authentication failed",
                _ => "credential route authentication ServerProof timed out",
            };
            return Box::pin(async move {
                Err(cortexkit_claustrum_client::CredentialResolverError::new(
                    class, message,
                ))
            });
        }
        self.inner.public_key(credential_id)
    }
}

/// A tail for computer A that has applied the hub snapshot at sequence 1 and
/// reads its own fleet-record key through a `FlakyKey`. Its key publication
/// blocks in the transport while the returned channel ends stay alive.
async fn flaky_tail() -> (
    Scratch,
    Tail<Positions, TestKeys>,
    Arc<FlakyKey>,
    (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    ),
) {
    let (scratch, mut tail) = tail_with(0, A, vec![anchor(B, &TestKeys::new())]);
    let keys = Arc::new(FlakyKey {
        inner: ClaustrumCredentialResolver::with_target(Arc::new(TestKeys::new()), 0),
        fail: Default::default(),
        class: Mutex::new(CredentialErrorClass::Transport),
        reads: Mutex::default(),
    });
    Arc::get_mut(&mut tail.link).unwrap().signer = keys.clone();
    tail.membership = Arc::new(Membership::new(
        tail.link.transport.clone(),
        tail.sql.clone(),
        AnchorSource {
            own_box: A.into(),
            peers: tail.link.peers.clone(),
            signer: keys.clone(),
        },
    ));
    tail.membership
        .discover(0, Instant::now() + READ_BUDGET)
        .await
        .unwrap();
    let snapshot = signed(&tail, 1, 1, A, part(1, 1)).await;
    put(&tail, &snapshot);
    assert!(tail.apply(snapshot).await.unwrap());
    let (started, publishing) = tokio::sync::oneshot::channel();
    let (release, withheld) = tokio::sync::oneshot::channel();
    *tail.link.transport.publish.lock().unwrap() = Some((started, withheld));
    (scratch, tail, keys, (release, publishing))
}

/// A feed that delivers `entry` after every (re)connect.
fn feed_of(health: Arc<HealthGauges>, entry: LogDelivery) -> Feed<LogDelivery> {
    use futures_util::stream;
    crate::hub_transport::test_tail_feed(health, 1, move |cursor| {
        assert_eq!(cursor, 1);
        stream::iter([Some(LogDelivery {
            sequence: entry.sequence,
            bytes: entry.bytes.clone(),
        })])
        .chain(stream::pending())
    })
}

/// Runs a tail whose reconnect fails two reads of this computer's key with an
/// error of class `class`, checks that the tail keeps running, retries with a
/// doubling wait and then applies the next entry, and returns what the tail
/// logged meanwhile.
async fn tail_retries_own_key_read_with_backoff(class: CredentialErrorClass) -> String {
    let logs = Logs::default();
    let output = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || output.clone())
        .finish();
    // The test runtime runs on this one thread, so the spawned tail logs here.
    let _logging = crate::test_logs::set_default(subscriber);
    let (_scratch, tail, keys, _publication) = flaky_tail().await;
    let next = signed(&tail, 2, 2, B, member(B)).await;
    put(&tail, &next);
    let health = tail.health.clone();
    let store = tail.sql.test_store();
    // The reconnect re-reads this computer's key; the vault refuses twice.
    keys.reads.lock().unwrap().clear();
    *keys.class.lock().unwrap() = class;
    *keys.fail.lock().unwrap() = 2;
    let task = tokio::spawn(tail.run(feed_of(health.clone(), next)));
    wait_until(|| keys.reads.lock().unwrap().len() == 1).await;
    wait_until(|| health.log_state.load(Ordering::Relaxed) == KEY_READ_RETRYING).await;
    assert!(!task.is_finished(), "a failed key read stopped the tail");
    assert_ne!(health.hub_membership.load(Ordering::Acquire), 2);

    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 2).await;
    wait_until(|| health.hub_membership.load(Ordering::Acquire) == 2).await;
    assert_eq!(health.log_state.load(Ordering::Relaxed), 0);
    let reads = keys.reads.lock().unwrap().clone();
    assert!(reads.len() >= 3, "{reads:?}");
    // Each consecutive failure doubles the wait before the next read.
    let first = reads[1] - reads[0];
    let second = reads[2] - reads[1];
    assert!(
        first >= KEY_RETRY_MIN && first < KEY_RETRY_MIN * 2,
        "{first:?}"
    );
    assert!(
        second >= KEY_RETRY_MIN * 2 && second < KEY_RETRY_MIN * 3,
        "{second:?}"
    );
    assert!(!task.is_finished());
    task.abort();
    let _ = task.await;
    let bytes = logs.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

/// A key read that fails in the transport (a route handshake that timed out,
/// was dropped or ended early) is transient: the tail retries it and its
/// warning names the vault client's reason.
#[tokio::test(start_paused = true)]
async fn hub_reader_regression_tail_retries_a_transport_key_read_with_backoff() {
    let logged = tail_retries_own_key_read_with_backoff(CredentialErrorClass::Transport).await;
    let warning = logged
        .lines()
        .find(|line| line.contains("could not read a fleet-record key; retrying"))
        .unwrap_or_else(|| panic!("no retry warning in {logged:?}"));
    assert!(warning.contains("WARN"), "{warning}");
    assert!(warning.contains("credential_transport"), "{warning}");
    assert!(
        warning.contains("credential route authentication ServerProof timed out"),
        "{warning}"
    );
    assert!(!logged.contains("tail stopped"), "{logged}");
}

/// A key read the vault refuses as needing authentication is retried the same
/// way rather than stopping the tail.
#[tokio::test(start_paused = true)]
async fn hub_reader_regression_tail_retries_a_failed_own_key_read_with_backoff() {
    let logged = tail_retries_own_key_read_with_backoff(CredentialErrorClass::AuthRequired).await;
    assert!(logged.contains("credential_auth_required"), "{logged}");
    assert!(!logged.contains("tail stopped"), "{logged}");
}

/// Collects what a scoped `tracing` subscriber prints, so a test can check
/// the warnings a tail logs without installing a global subscriber.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn hub_reader_regression_tail_still_stops_on_a_bad_signature() {
    let (_scratch, tail, keys, _publication) = flaky_tail().await;
    let next = signed(&tail, 2, 2, B, member(B)).await;
    let mut envelope: Value = serde_json::from_slice(&next.bytes).unwrap();
    // A well-formed signature over different bytes.
    let other = signed(&tail, 2, 3, B, member(B)).await;
    let other: Value = serde_json::from_slice(&other.bytes).unwrap();
    assert_ne!(envelope["sig"], other["sig"]);
    envelope["sig"] = other["sig"].clone();
    let forged = LogDelivery {
        sequence: 2,
        bytes: serde_json::to_vec(&envelope).unwrap(),
    };
    put(&tail, &forged);
    let health = tail.health.clone();
    let store = tail.sql.test_store();
    // A key read fails first; the tail retries it, then still refuses the
    // forged entry.
    keys.reads.lock().unwrap().clear();
    *keys.fail.lock().unwrap() = 1;
    let task = tokio::spawn(tail.run(feed_of(health.clone(), forged)));
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("a bad signature did not stop the tail")
        .unwrap();
    assert_eq!(health.log_state.load(Ordering::Relaxed), 5);
    assert_eq!(keys.reads.lock().unwrap().len(), 2);
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        1
    );
}

/// The vault's answer to a record sealed by a fleet whose keys it lacks.
struct OtherFleetSealed;

#[async_trait::async_trait]
impl EpochVault for OtherFleetSealed {
    async fn seal(&self, _: &[u8], _: &[u8]) -> Result<fleet_record::SealedBody, HandlerError> {
        unreachable!("nothing is written while the hub is unidentified")
    }

    async fn open(&self, _: &[u8], _: &fleet_record::SealedBody) -> Result<Vec<u8>, HandlerError> {
        Err(HandlerError::new(
            "fleet_epoch_open_failed",
            "the record is sealed with another fleet's key",
        ))
    }
}

/// Serve `transport`'s log over the NATS protocol with the identity-log
/// permissions this module's hub credential has: DIRECT.GET answers, while STREAM.MSG.GET is
/// refused with a permissions violation and no reply. Returns the refused
/// subjects as they arrive.
async fn serve_hub_log(
    transport: &Arc<Positions>,
    health: &Arc<HealthGauges>,
) -> Arc<Mutex<Vec<String>>> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let denied = Arc::new(Mutex::new(Vec::new()));
    let (refused, log) = (denied.clone(), transport.clone());
    tokio::spawn(async move {
        let (reader, mut writer) = listener.accept().await.unwrap().0.into_split();
        let mut reader = BufReader::new(reader);
        writer
            .write_all(b"INFO {\"server_id\":\"hub\",\"version\":\"2.15.0\",\"proto\":1,\"headers\":true,\"max_payload\":1048576}\r\n")
            .await
            .unwrap();
        let mut inboxes: Vec<(String, String)> = Vec::new();
        let mut line = String::new();
        while matches!(reader.read_line(&mut line).await, Ok(read) if read > 0) {
            let command = std::mem::take(&mut line);
            let words = command.split_whitespace().collect::<Vec<_>>();
            match words[0] {
                "PING" => writer.write_all(b"PONG\r\n").await.unwrap(),
                "SUB" => inboxes.push((
                    words[1].trim_end_matches('*').into(),
                    words[words.len() - 1].into(),
                )),
                verb @ ("PUB" | "HPUB") => {
                    let mut body = vec![0; words[words.len() - 1].parse::<usize>().unwrap() + 2];
                    reader.read_exact(&mut body).await.unwrap();
                    let headers = if verb == "HPUB" {
                        words[words.len() - 2].parse().unwrap()
                    } else {
                        0
                    };
                    let (subject, inbox) = (words[1], words[2]);
                    if subject.ends_with("STREAM.MSG.GET.HUB_IDLOG") {
                        refused.lock().unwrap().push(subject.into());
                        let error = format!(
                            "-ERR 'Permissions Violation for Publish to \"{subject}\"'\r\n"
                        );
                        writer.write_all(error.as_bytes()).await.unwrap();
                        continue;
                    }
                    let (headers, payload) = if subject == "$JS.hub.API.DIRECT.GET.HUB_IDLOG" {
                        let request: Value = serde_json::from_slice(&body[headers..]).unwrap();
                        let sequence = request["seq"].as_u64().unwrap();
                        match log.entries.lock().unwrap().get(&sequence) {
                            Some(bytes) => (
                                format!("NATS/1.0\r\nNats-Stream: HUB_IDLOG\r\nNats-Subject: {LOG_KEY}\r\nNats-Sequence: {sequence}\r\nNats-Time-Stamp: 2026-12-24T22:38:34Z\r\n\r\n"),
                                bytes.clone(),
                            ),
                            None => ("NATS/1.0 404 Message Not Found\r\n\r\n".into(), vec![]),
                        }
                    } else {
                        ("NATS/1.0 503\r\n\r\n".into(), vec![])
                    };
                    let sid = &inboxes
                        .iter()
                        .find(|(prefix, _)| inbox.starts_with(prefix.as_str()))
                        .unwrap()
                        .1;
                    let mut reply = format!(
                        "HMSG {inbox} {sid} {} {}\r\n{headers}",
                        headers.len(),
                        headers.len() + payload.len()
                    )
                    .into_bytes();
                    reply.extend(payload);
                    reply.extend(b"\r\n");
                    writer.write_all(&reply).await.unwrap();
                }
                _ => {}
            }
        }
    });
    let client = async_nats::connect(address.to_string()).await.unwrap();
    *transport.seed.lock().unwrap() = Some((client, health.clone()));
    denied
}

fn observe_hub(health: &HealthGauges, id: &str) -> crate::hub_move::HubRef {
    let hub = crate::hub_move::HubRef {
        id: id.repeat(32),
        generation: 1,
    };
    health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState {
            hub: Some(hub.clone()),
            moving: false,
        });
    hub
}

/// A tail that installed hub `ab` and applied `applied` entries of its fleet's
/// log, whose vault cannot open any record it reads from now on.
async fn installed_tail(applied: u64) -> (Scratch, Tail<Positions, TestKeys>) {
    let (scratch, mut tail) = tail(0).await;
    for sequence in 1..=applied {
        let body = if sequence == 1 { part(1, 1) } else { member(A) };
        let entry = signed(&tail, sequence, sequence, A, body).await;
        put(&tail, &entry);
        assert!(tail.apply(entry).await.unwrap());
    }
    tail.sql
        .test_store()
        .record_first_hub_id(&"ab".repeat(32))
        .unwrap();
    observe_hub(&tail.health, "ab");
    Arc::get_mut(&mut tail.link).unwrap().vault = Arc::new(OtherFleetSealed);
    (scratch, tail)
}

/// Replace the connected hub's log with `count` entries of another fleet.
async fn connect_other_fleet(tail: &Tail<Positions, TestKeys>, count: u64) {
    let keys = TestKeys::new();
    let mut entries = BTreeMap::new();
    for sequence in 1..=count {
        let (kind, body) = if sequence == 1 {
            (SNAPSHOT, part(1, 1))
        } else {
            ("member.set_name", member(B))
        };
        let signer = tail.link.signer.as_ref();
        let id = 100 + sequence;
        let entry = signed_with(signer, &keys, sequence, (B, 0), kind, body, id).await;
        entries.insert(sequence, entry.bytes);
    }
    *tail.link.transport.entries.lock().unwrap() = entries;
}

fn other_fleet_target(hub: crate::hub_move::HubRef) -> crate::hub_join::Target {
    crate::hub_join::Target {
        hub,
        fleet: format!("{:032x}", 101),
        old_fleet: format!("{:032x}", 1),
    }
}

/// The leaf connection reaches another fleet's hub while the bus client still
/// reports the installed one. The tail must neither apply nor stop on that
/// fleet's entries, and must start the join once the new hub id is reported.
#[tokio::test]
async fn hub_identity_log_tail_waits_while_the_reported_hub_lags_the_connected_log() {
    use futures_util::stream;
    let (_scratch, tail) = installed_tail(1).await;
    connect_other_fleet(&tail, 3).await;
    let (health, transport) = (tail.health.clone(), tail.link.transport.clone());
    let denied = serve_hub_log(&transport, &health).await;
    let store = tail.sql.test_store();
    let opened = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let opens = opened.clone();
    let feed = crate::hub_transport::test_tail_feed(health.clone(), 1, move |cursor| {
        assert_eq!(cursor, 1, "another fleet's entry was applied");
        opens.fetch_add(1, Ordering::Relaxed);
        let entries = transport.entries.lock().unwrap().clone();
        stream::iter(entries.into_iter().filter(|(sequence, _)| *sequence > 1))
            .map(|(sequence, bytes)| Some(LogDelivery { sequence, bytes }))
            .chain(stream::pending())
    });
    let task = tokio::spawn(tail.run(feed));
    let state = || health.log_state.load(Ordering::Relaxed);
    wait_until(|| opened.load(Ordering::Relaxed) > 1 || state() != 0).await;
    assert_eq!(state(), 0, "the tail stopped on another fleet's log");
    assert!(!task.is_finished());
    assert_ne!(health.hub_membership.load(Ordering::Acquire), 2);
    assert_eq!(health.hub.movement.join_target(), None);

    let hub = observe_hub(&health, "cd");
    let target = || health.hub.movement.join_target();
    wait_until(|| target().is_some() || !denied.lock().unwrap().is_empty()).await;
    assert!(denied.lock().unwrap().is_empty(), "{denied:?}");
    assert_eq!(target(), Some(other_fleet_target(hub)));
    assert_eq!(state(), 0);
    assert!(!task.is_finished());
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        1
    );
    assert_eq!(store.installed_hub_id().unwrap(), Some("ab".repeat(32)));
    task.abort();
    let _ = task.await;
    health.hub.movement.join_fetch.lock().await.stop().await;
}

/// The residence bucket watch can notice a replaced hub before the bus client
/// reports its id, and even before the log is seen to differ.
#[tokio::test]
async fn hub_identity_log_reconnect_waits_after_a_bucket_reset_until_the_hub_is_identified() {
    let (_scratch, mut tail) = installed_tail(1).await;
    tail.reconnect().await.unwrap();
    tail.connected_head = None;
    tail.health.hub.mark_bucket_reset();
    let error = tail.reconnect().await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        (
            "hub_unavailable",
            "hub bucket was replaced; waiting for hub identity refresh"
        )
    );
    assert!(tail.retryable(&error));
    assert_eq!(tail.connected_head, None);

    connect_other_fleet(&tail, 3).await;
    let denied = serve_hub_log(&tail.link.transport, &tail.health).await;
    let hub = observe_hub(&tail.health, "cd");
    let error = tail.reconnect().await.unwrap_err();
    assert!(denied.lock().unwrap().is_empty(), "{denied:?}");
    assert_eq!(error.code, "join_pending");
    let movement = &tail.health.hub.movement;
    assert_eq!(movement.join_target(), Some(other_fleet_target(hub)));
    movement.join_fetch.lock().await.stop().await;
}

/// Another fleet's log can be shorter than the applied prefix. Without a
/// reported hub id that must not read as a gap, which would stop the tail.
#[tokio::test]
async fn hub_identity_log_reconnect_waits_on_another_fleets_shorter_log_without_a_hub_id() {
    let (_scratch, mut tail) = installed_tail(2).await;
    tail.health
        .hub
        .movement
        .observe(crate::hub_move::ConnectionState::default());
    connect_other_fleet(&tail, 1).await;
    let error = tail.reconnect().await.unwrap_err();
    assert_eq!(error.code, "hub_unavailable");
    assert!(error.message.contains("entry 1 differs"), "{error:?}");
}

struct MoveStatusHandler {
    dir: PathBuf,
    handler: ProjectsHandler,
}

#[test]
fn hub_identity_log_stop_message_uses_fence_cause() {
    let split = "This computer's shared list and the main computer's list went different ways; join again to bring them together.";
    for cause in ["lists_parted", "bucket_reset", "log_gap"] {
        assert_eq!(tail_stop_message(Some(cause)), split);
    }
    let unreadable = "This computer couldn't read or verify an entry in the shared list. A newer version may be needed.";
    for cause in ["signature_invalid", "record_unreadable"] {
        assert_eq!(tail_stop_message(Some(cause)), unreadable);
    }
    assert_eq!(
        tail_stop_message(None),
        "hub identity-log tail stopped and needs a module restart to resume syncing shared records"
    );
}

impl MoveStatusHandler {
    fn new(health: Arc<HealthGauges>, label: &str) -> Self {
        let (dir, descriptor) = crate::tests::scratch_descriptor(label);
        let store = RegistryStore::open(&descriptor).unwrap();
        let mut handler = ProjectsHandler::with_runtime("hub-identity-log-test".into(), || 700);
        handler.health = health;
        *handler.store.lock().unwrap() = Some(store);
        Self { dir, handler }
    }

    fn result(&self) -> (Value, cortexkit_agent_identity::HubMoveStatusReply) {
        use cortexkit_agent_identity as aid;
        let bytes = self.handler.hub_move_status(json!({})).unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        let decoded: aid::Outcome<aid::HubMoveStatusReply> =
            serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&decoded).unwrap(), value);
        let aid::Outcome::Success(success) = decoded else {
            panic!("expected a status reply, got {value}");
        };
        (value["result"].clone(), success.result)
    }
}

impl Drop for MoveStatusHandler {
    fn drop(&mut self) {
        self.handler.store.lock().unwrap().take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test]
async fn hub_identity_log_stop_records_only_explicit_fence_causes() {
    use cortexkit_agent_identity::{HubFenceCause, HubMoveState, Presence};

    type StopCauseCase = (
        &'static str,
        u64,
        Option<&'static str>,
        Option<HubFenceCause>,
        bool,
    );
    let cases: [StopCauseCase; 11] = [
        (
            "hub_log_position_conflict",
            6,
            Some("lists_parted"),
            Some(HubFenceCause::ListsParted),
            true,
        ),
        (
            "hub_invariant_breach",
            6,
            Some("lists_parted"),
            Some(HubFenceCause::ListsParted),
            true,
        ),
        (
            "record_invalid",
            6,
            Some("record_unreadable"),
            Some(HubFenceCause::RecordUnreadable),
            false,
        ),
        (
            "apply_failed",
            6,
            Some("record_unreadable"),
            Some(HubFenceCause::RecordUnreadable),
            false,
        ),
        ("store_unavailable", 6, None, None, false),
        ("identity_log_stalled", 6, None, None, false),
        ("unclassified_future_error", 6, None, None, false),
        ("hub_log_gap", 4, None, Some(HubFenceCause::LogGap), false),
        (
            "signature_invalid",
            5,
            None,
            Some(HubFenceCause::SignatureInvalid),
            false,
        ),
        (
            "member_episode_invalid",
            5,
            None,
            Some(HubFenceCause::SignatureInvalid),
            false,
        ),
        (
            "membership_discovery_unresolved",
            5,
            None,
            Some(HubFenceCause::SignatureInvalid),
            false,
        ),
    ];

    for (code, log_state, stored_cause, expected_cause, breach) in cases {
        let (_scratch, tail) = tail_with(0, A, vec![anchor(B, &TestKeys::new())]);
        let status = MoveStatusHandler::new(tail.health.clone(), "hub-identity-log-stop-cause");
        // A previous cause must never survive unless this stop names one again.
        tail.health
            .hub
            .movement
            .set_fence_cause("record_unreadable");
        tail.stop(1, HandlerError::new(code, "test stop")).await;

        assert_eq!(
            tail.health.log_state.load(Ordering::Relaxed),
            log_state,
            "{code}"
        );
        assert_eq!(
            tail.health.hub.movement.fence_cause(),
            stored_cause,
            "{code}: stored fence cause"
        );
        assert_eq!(
            tail.health.hub.movement.breach.load(Ordering::Acquire),
            breach,
            "{code}: breach flag"
        );

        let (result, reply) = status.result();
        assert_eq!(reply.state, HubMoveState::Fenced, "{code}");
        match expected_cause {
            Some(cause) => {
                assert_eq!(
                    result["cause"],
                    serde_json::to_value(&cause).unwrap(),
                    "{code}: wire cause"
                );
                assert_eq!(reply.cause, Presence::new(cause), "{code}");
            }
            None => {
                assert!(result.get("cause").is_none(), "{code}: {result}");
                assert_eq!(reply.cause, Presence::missing(), "{code}");
            }
        }
    }
}

#[tokio::test]
async fn hub_identity_log_store_unavailable_stop_omits_cause() {
    use cortexkit_agent_identity::{HubMoveState, Presence};
    use futures_util::stream;

    let (scratch, tail) = tail_with(0, A, vec![anchor(B, &TestKeys::new())]);
    let health = tail.health.clone();
    let status = MoveStatusHandler::new(health.clone(), "hub-identity-log-store-gone");
    health.hub.movement.set_fence_cause("lists_parted");

    // Dropping the slot drops the last strong reference the tail's SQL handle sees.
    drop(scratch);
    let feed = crate::hub_transport::test_tail_feed(health.clone(), 0, |_| stream::pending());
    tail.run(feed).await;

    assert_eq!(health.log_state.load(Ordering::Relaxed), 6);
    assert_eq!(health.hub.movement.fence_cause(), None);
    let (result, reply) = status.result();
    assert_eq!(reply.state, HubMoveState::Fenced);
    assert_eq!(result["state"], json!("fenced"));
    assert!(result.get("cause").is_none(), "{result}");
    assert_eq!(reply.cause, Presence::missing());
}

#[tokio::test]
async fn hub_identity_log_start_tail_clears_fence_cause() {
    use futures_util::stream;

    let (_scratch, tail) = tail_with(0, A, vec![anchor(B, &TestKeys::new())]);
    tail.stop(1, HandlerError::new("record_invalid", "bad record"))
        .await;
    assert_eq!(tail.health.log_state.load(Ordering::Relaxed), 6);
    assert_eq!(
        tail.health.hub.movement.fence_cause(),
        Some("record_unreadable")
    );

    *tail.link.transport.tail_feed.lock().unwrap() = Some(crate::hub_transport::test_tail_feed(
        tail.health.clone(),
        0,
        |_| stream::pending(),
    ));
    let log = IdentityLog::new(
        tail.sql.clone(),
        tail.health.clone(),
        tail.writer.clone(),
        tail.commits.clone(),
        A.parse().unwrap(),
        tail.base,
        Link {
            transport: tail.link.transport.clone(),
            trust: tail.link.trust.clone(),
            signer: tail.link.signer.clone(),
            vault: tail.link.vault.clone(),
            peers: tail.link.peers.clone(),
        },
    );
    let running = log.start_tail(0, 0);
    assert_eq!(tail.health.log_state.load(Ordering::Relaxed), 0);
    assert_eq!(tail.health.hub.movement.fence_cause(), None);
    assert!(!tail.health.hub.movement.breach.load(Ordering::Acquire));
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn hub_identity_log_fence_cause_clears_when_held_entry_applies() {
    use crate::hub_transport::test_tail_feed;
    use cortexkit_agent_identity::{HubMoveState, Presence};
    use futures_util::stream;

    let c = Arc::new(TestKeys::with_seed(41));
    let c_signer = ClaustrumCredentialResolver::with_target(c.clone(), 0);
    let (_a_dir, mut listed) = tail_with(0, A, vec![anchor(C, &c)]);
    let (_b_dir, mut lagging) = tail_with(0, B, vec![]);
    let peers = Arc::new(ChangingRoster(watch::channel(Vec::new()).0));
    Arc::get_mut(&mut lagging.link).unwrap().peers = peers.clone();
    lagging.membership = Arc::new(Membership::new(
        lagging.link.transport.clone(),
        lagging.sql.clone(),
        AnchorSource {
            own_box: B.into(),
            peers: peers.clone(),
            signer: lagging.link.signer.clone(),
        },
    ));
    let key = signed_with(
        &c_signer,
        listed.link.vault.as_ref(),
        1,
        (C, 0),
        "member.key",
        key_body(C, &c, &[&c]),
        1,
    )
    .await;
    for tail in [&mut listed, &mut lagging] {
        put(tail, &key);
        tail.reconnect().await.unwrap();
    }
    let delivery = move || LogDelivery {
        sequence: 1,
        bytes: key.bytes.clone(),
    };
    assert!(listed.apply(delivery()).await.unwrap());
    let error = lagging.apply(delivery()).await.unwrap_err();
    assert_eq!(error.code, "writer_unknown");

    let successor = signed(&lagging, 2, 2, B, member(B)).await;
    put(&lagging, &successor);

    lagging
        .health
        .hub
        .movement
        .set_fence_cause("record_unreadable");
    let health = lagging.health.clone();
    let status = MoveStatusHandler::new(health.clone(), "hub-identity-log-held-reset");
    Hub::new(crate::log_client::SubcConnector::default(), health.clone()).activate();
    let feed = test_tail_feed(health.clone(), 0, move |cursor| {
        assert_eq!(cursor, 0, "the held entry was skipped");
        stream::iter([
            Some(delivery()),
            Some(LogDelivery {
                sequence: 2,
                bytes: successor.bytes.clone(),
            }),
        ])
        .chain(stream::pending())
    });
    let running = tokio::spawn(lagging.run(feed));
    wait_until(|| health.log_state.load(Ordering::Relaxed) == 9).await;
    assert_eq!(
        health.hub.movement.fence_cause(),
        Some("record_unreadable"),
        "a hold is not a log_state reset"
    );

    peers.0.send_replace(vec![anchor(C, &c)]);
    wait_until(|| health.log_state.load(Ordering::Relaxed) == 0).await;
    assert_eq!(health.hub.movement.fence_cause(), None);

    running.abort();
    let _ = running.await;

    // A later unknown `log_state = 6` must not inherit the cleared cause.
    health.log_state.store(6, Ordering::Relaxed);
    let (result, reply) = status.result();
    assert_eq!(reply.state, HubMoveState::Fenced);
    assert!(result.get("cause").is_none(), "{result}");
    assert_eq!(reply.cause, Presence::missing());
}

/// Retryable errors in `Tail::reconnect` must back off, log a warning once per
/// distinct error code, surface `hubTailRetryError` and `hubNotReadySinceMs` in
/// health metrics, and log recovery and clear both gauges once the tail catches up.
#[tokio::test(start_paused = true)]
async fn hub_identity_log_tail_logs_backs_off_and_reports_retryable_reconnect_errors() {
    let logs = Logs::default();
    let output = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || output.clone())
        .finish();
    let _logging = crate::test_logs::set_default(subscriber);

    let (_scratch, mut tail) = tail(0).await;
    let first = signed(&tail, 1, 1, A, part(1, 1)).await;
    put(&tail, &first);
    assert!(tail.apply(first).await.unwrap());
    let next = signed(&tail, 2, 2, B, member(B)).await;
    put(&tail, &next);
    let health = tail.health.clone();
    let transport = tail.link.transport.clone();
    let store = tail.sql.test_store();
    Hub::new(crate::log_client::SubcConnector::default(), health.clone()).activate();
    // Popped from the back: fail twice with `hub_unavailable`, then succeed.
    *transport.fail_head.lock().unwrap() = vec![
        HandlerError::new("hub_unavailable", "simulated hub head timeout"),
        HandlerError::new("hub_unavailable", "simulated hub head timeout"),
    ];
    transport.head_calls.lock().unwrap().clear();

    let feed = feed_of(health.clone(), next);
    let task = tokio::spawn(tail.run(feed));
    wait_until(|| transport.head_calls.lock().unwrap().len() == 1).await;
    let mut during = json!({});
    health.hub.report(&mut during);
    assert_eq!(
        during["hubTailRetryError"],
        json!({
            "phase": "reconnect",
            "code": "hub_unavailable",
            "cause": "simulated hub head timeout"
        })
    );
    assert!(during["hubNotReadySinceMs"].is_i64(), "{during}");

    wait_until(|| store.identity_log_status().unwrap().last_applied_position == 2).await;
    wait_until(|| health.hub_membership.load(Ordering::Acquire) == 2).await;

    let mut after = json!({});
    health.hub.report(&mut after);
    assert!(after.get("hubTailRetryError").is_none(), "{after}");
    assert!(after.get("hubNotReadySinceMs").is_none(), "{after}");

    let calls = transport.head_calls.lock().unwrap().clone();
    assert!(calls.len() >= 3, "{calls:?}");
    let first = calls[1] - calls[0];
    let second = calls[2] - calls[1];
    assert!(
        first >= TAIL_RETRY_MIN && first < TAIL_RETRY_MIN * 2,
        "{first:?}"
    );
    assert!(
        second >= TAIL_RETRY_MIN * 2 && second < TAIL_RETRY_MIN * 3,
        "{second:?}"
    );

    task.abort();
    let _ = task.await;
    let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let warns: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains("tail hit a retryable error; retrying"))
        .collect();
    assert_eq!(
        warns.len(),
        1,
        "repeat retries with the same code should log one WARN: {logged}"
    );
    assert!(warns[0].contains("phase=\"reconnect\""), "{}", warns[0]);
    assert!(
        warns[0].contains("code=\"hub_unavailable\""),
        "{}",
        warns[0]
    );
    assert!(
        warns[0].contains("simulated hub head timeout"),
        "{}",
        warns[0]
    );
    assert!(
        logged.contains("hub identity-log tail recovered after retryable errors"),
        "{logged}"
    );
}

/// If the membership scan's hub deadline expires mid-batch, entries already
/// fetched in that batch must still checkpoint to SQLite using a fresh SQL
/// budget so the next retry resumes past them rather than re-reading forever.
#[tokio::test(start_paused = true)]
async fn hub_membership_scan_checkpoints_scanned_entries_when_deadline_expires() {
    let (_scratch, tail) = tail(0).await;
    put(&tail, &signed(&tail, 1, 1, A, member(A)).await);
    put(&tail, &signed(&tail, 2, 2, A, member(A)).await);
    put(&tail, &signed(&tail, 3, 3, A, member(A)).await);

    *tail.link.transport.expire_on_entry.lock().unwrap() = Some(2);
    let expired = tail
        .membership
        .discover(3, Instant::now() + READ_BUDGET)
        .await
        .unwrap_err();
    assert_eq!(expired.code, "hub_unavailable");

    // Sequence 1 completed before sequence 2 tripped the deadline and must be
    // durably checkpointed even though the scan deadline had already elapsed.
    assert_eq!(
        tail.sql.test_store().hub_membership_scan().unwrap().through,
        1
    );

    tail.link.transport.reads.lock().unwrap().clear();
    tail.membership
        .discover(3, Instant::now() + READ_BUDGET)
        .await
        .unwrap();
    assert_eq!(*tail.link.transport.reads.lock().unwrap(), [2, 3]);
    assert_eq!(
        tail.sql.test_store().hub_membership_scan().unwrap().through,
        3
    );
}

/// If the same hub rewinds and overwrites applied entries past this computer's
/// cursor (for example after a copy/use-again or hub snapshot rollback),
/// `Tail::reconnect` must detect that the hub's entry at `self.sequence()`
/// differs from the retained applied record and fail closed with
/// `hub_log_position_conflict` (`lists_parted`), never silently stitching later
/// entries onto diverged history.
#[tokio::test]
async fn hub_identity_log_reconnect_fences_when_applied_tip_diverges_on_same_hub() {
    let (_scratch, mut tail) = tail(0).await;
    let e1 = signed(&tail, 1, 1, A, part(1, 1)).await;
    let e2 = signed(&tail, 2, 2, A, member(A)).await;
    let e3 = signed(&tail, 3, 3, B, member(B)).await;
    for entry in [e1, e2, e3] {
        put(&tail, &entry);
        assert!(tail.apply(entry).await.unwrap());
    }
    assert_eq!(tail.sequence(), 3);

    // Positive control: unchanged tip plus a new entry 4 reconnects cleanly.
    let e4 = signed(&tail, 4, 4, A, member(A)).await;
    put(&tail, &e4);
    tail.reconnect().await.unwrap();

    // Now simulate the same hub keeping sequence 1 identical while replacing
    // sequences 2..=3 with different records and advancing head to 4.
    let alt2 = signed(
        &tail,
        2,
        22,
        A,
        json!({"op":"member.set_name","author":A,"display_name":"Forked box 2"}),
    )
    .await;
    let alt3 = signed(
        &tail,
        3,
        23,
        A,
        json!({"op":"member.set_name","author":A,"display_name":"Forked box 3"}),
    )
    .await;
    let alt4 = signed(
        &tail,
        4,
        24,
        A,
        json!({"op":"member.set_name","author":A,"display_name":"Forked box 4"}),
    )
    .await;
    put(&tail, &alt2);
    put(&tail, &alt3);
    put(&tail, &alt4);

    let err = tail
        .reconnect()
        .await
        .expect_err("diverged applied tip on same hub must refuse reconnect");
    assert_eq!(err.code, "hub_log_position_conflict", "{err:?}");
    assert!(
        err.message.contains("position 3"),
        "conflict message must name the conflicting position: {}",
        err.message
    );

    tail.stop(3, err).await;
    assert_eq!(tail.health.log_state.load(Ordering::Relaxed), 6);
    assert_eq!(tail.health.hub.movement.fence_cause(), Some("lists_parted"));
    assert!(tail.health.hub.movement.breach.load(Ordering::Acquire));
}

fn reconcile_log(
    tail: &Tail<Positions, TestKeys>,
    health: Arc<HealthGauges>,
) -> Arc<IdentityLog<Positions, TestKeys>> {
    Arc::new(IdentityLog::new(
        tail.sql.clone(),
        health,
        Arc::default(),
        Arc::default(),
        A.parse().unwrap(),
        tail.base,
        Link {
            transport: tail.link.transport.clone(),
            trust: tail.link.trust.clone(),
            signer: tail.link.signer.clone(),
            peers: tail.link.peers.clone(),
            vault: tail.link.vault.clone(),
        },
    ))
}

#[tokio::test]
async fn hub_identity_log_reconcile_gap_restarts_fenced_and_reports_empty_hub_branch() {
    let (_scratch, mut tail) = tail(0).await;
    for (position, body) in [(1, part(1, 1)), (2, member(A)), (3, member(A))] {
        let entry = signed(&tail, position, position, A, body).await;
        put(&tail, &entry);
        assert!(tail.apply(entry).await.unwrap());
    }
    let removal = signed_with(
        tail.link.signer.as_ref(),
        tail.link.vault.as_ref(),
        4,
        (A, 0),
        "member.removed",
        removed(B, &[&TestKeys::new()]),
        4,
    )
    .await;
    put(&tail, &removal);
    assert!(tail.apply(removal).await.unwrap());
    let store = tail.sql.test_store();
    store.record_first_hub_id(&"ab".repeat(32)).unwrap();
    observe_hub(&tail.health, "ab");
    tail.link
        .transport
        .entries
        .lock()
        .unwrap()
        .retain(|position, _| *position <= 2);
    let error = tail.reconnect().await.unwrap_err();
    assert_eq!(error.code, "hub_log_gap");
    tail.stop(5, error).await;
    let saved = store.hub_reconcile_incident().unwrap().unwrap();
    assert_eq!(saved.hub_head_at_detection, Some(2));
    assert_eq!(saved.local_applied_position, 4);
    assert_eq!(saved.identity.origin, A);
    assert!(entorhinal_catalog::is_hex(&saved.identity.incident_id, 32));

    let restarted: Arc<HealthGauges> = Arc::default();
    observe_hub(&restarted, "ab");
    let log = reconcile_log(&tail, restarted.clone());
    let Err(error) = log.start_installed_tail_for_test() else {
        panic!("a fenced store started tailing")
    };
    assert_eq!(error.code, "hub_log_gap");
    assert_eq!(restarted.log_state.load(Ordering::Acquire), 4);
    assert!(tail.link.transport.tail_starts.lock().unwrap().is_empty());
    let report = log
        .review_reconcile(Instant::now() + READ_BUDGET)
        .await
        .unwrap()
        .report;
    assert_eq!(report["incident_id"], saved.identity.incident_id);
    assert_eq!(report["common_prefix"], 2);
    assert_eq!(report["hub_head"], 2);
    assert_eq!(
        report["hub_branch_sha256"],
        entorhinal_catalog::sha256_hex([])
    );
    assert_eq!(report["items"], json!([]));
    assert_eq!(report["automatic"].as_array().unwrap().len(), 1);
    assert_eq!(
        report["automatic"][0]["category"],
        "self_attested_republish"
    );
    assert_eq!(report["automatic"][0]["position"], 3);
    assert_eq!(report["blockers"][0]["kind"], "member_removed_reopened");
    assert_eq!(report["blockers"][0]["removed_box_id"], B);
    assert_eq!(report["blockers"][0]["action"], "remove_again_now");
    assert_eq!(
        store.identity_log_status().unwrap().last_applied_position,
        4
    );
    assert_eq!(store.hub_reconcile_incident().unwrap(), Some(saved));
}

#[tokio::test]
async fn hub_identity_log_reconcile_fork_stops_at_first_mismatch_even_when_later_bytes_repeat() {
    let (_scratch, mut tail) = tail(0).await;
    for (position, body) in [
        (1, part(1, 1)),
        (2, member(A)),
        (3, member(A)),
        (4, member(A)),
    ] {
        let entry = signed(&tail, position, position, A, body).await;
        put(&tail, &entry);
        assert!(tail.apply(entry).await.unwrap());
    }
    let store = tail.sql.test_store();
    store.record_first_hub_id(&"ab".repeat(32)).unwrap();
    observe_hub(&tail.health, "ab");
    for (position, id) in [(2, 22), (4, 24), (5, 25)] {
        let forked = signed(&tail, position, id, A, member(A)).await;
        put(&tail, &forked);
    }
    let error = tail.reconnect().await.unwrap_err();
    assert_eq!(error.code, "hub_log_position_conflict");
    tail.stop(5, error).await;
    let first = store.hub_reconcile_incident().unwrap().unwrap();
    let error = tail.reconnect().await.unwrap_err();
    tail.stop(5, error).await;
    assert_eq!(store.hub_reconcile_incident().unwrap(), Some(first.clone()));

    let restarted: Arc<HealthGauges> = Arc::default();
    observe_hub(&restarted, "ab");
    let log = reconcile_log(&tail, restarted.clone());
    assert!(log.start_installed_tail_for_test().is_err());
    assert_eq!(restarted.log_state.load(Ordering::Acquire), 6);
    assert!(restarted.hub.movement.breach.load(Ordering::Acquire));
    let report = log
        .review_reconcile(Instant::now() + READ_BUDGET)
        .await
        .unwrap()
        .report;
    assert_eq!(report["common_prefix"], 1);
    assert_eq!(report["hub_head"], 5);
    assert_eq!(report["incident_id"], first.identity.incident_id);
    assert_eq!(report["automatic"].as_array().unwrap().len(), 3);
    assert_eq!(report["automatic"][1]["position"], 3);
    let changed = signed(&tail, 5, 55, A, member(A)).await;
    put(&tail, &changed);
    let updated = log
        .review_reconcile(Instant::now() + READ_BUDGET)
        .await
        .unwrap()
        .report;
    assert_eq!(report["hub_head"], updated["hub_head"]);
    assert_ne!(report["report_digest"], updated["report_digest"]);
}
