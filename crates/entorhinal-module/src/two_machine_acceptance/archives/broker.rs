use super::{machine::Gates, *};
use crate::{
    fleet_record::{self, Header, LOG_KEY},
    hub_identity_log::LogTransport,
    hub_transport::{test_kv_feed, test_tail_feed, Feed, KvDelivery, LogDelivery, WatchedEntry},
    hub_write::{KvEntry, Transport},
};
use entorhinal_core::hub_store::HubAttemptWrite;
use futures_util::stream;
use tokio::sync::{watch, Barrier, Notify};

/// Store signed envelopes, not decoded claims. The machines perform the same
/// verification and revision checks that they use with a real broker.
#[derive(Default)]
pub(super) struct Broker {
    bucket: Mutex<Vec<(String, Vec<u8>)>>,
    changed: watch::Sender<usize>,
    journal: Mutex<Vec<Vec<u8>>>,
    journal_changed: watch::Sender<usize>,
    race: Mutex<Option<Arc<Race>>>,
    pub(super) fail_fence: Mutex<Option<(&'static str, String)>>,
    pub(super) log_head: Gates,
    pub(super) offline_log: watch::Sender<Option<&'static str>>,
    pub(super) caught_up_delivery: Gates,
    pub(super) residence_delivery: Gates,
    /// Holds one computer's watch just before it delivers a move record.
    /// Named by `move_gate` with the revision about to be delivered.
    pub(super) move_delivery: Gates,
    /// Holds one computer just before it sends a move record. Named by
    /// `move_gate` with the revision that the write replaces.
    pub(super) move_send: Gates,
    pub(super) log_send: Gates,
    pub(super) before_log_send: Gates,
    pub(super) drop_log_sends: Mutex<bool>,
    pub(super) fail_node_sends: Mutex<bool>,
}

struct Race {
    revision: u64,
    arrivals: Barrier,
    committed: Notify,
}

pub(super) fn move_gate(box_id: &str, revision: u64) -> String {
    format!("{box_id}@{revision}")
}

impl Broker {
    pub(super) fn restore_log(&self, head: usize) {
        self.journal.lock().unwrap().truncate(head);
        self.journal_changed.send_replace(head);
    }

    pub(super) fn recovery_entries(&self) -> BTreeMap<String, Vec<u8>> {
        let latest: BTreeMap<_, _> = self
            .bucket
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with("recovery."))
            .cloned()
            .collect();
        latest
            .into_iter()
            .filter(|(_, bytes)| !bytes.is_empty())
            .collect()
    }

    pub(super) fn head(&self) -> usize {
        *self.changed.borrow()
    }

    pub(super) fn race(&self, revision: u64) {
        assert!(self
            .race
            .lock()
            .unwrap()
            .replace(Arc::new(Race {
                revision,
                arrivals: Barrier::new(2),
                committed: Notify::new(),
            }))
            .is_none());
    }

    pub(super) fn write(
        &self,
        key: &str,
        expected: u64,
        bytes: Vec<u8>,
    ) -> Result<u64, HandlerError> {
        let mut bucket = self.bucket.lock().unwrap();
        let current = bucket.iter().rposition(|(existing, _)| existing == key);
        if current.map_or(0, |index| index as u64 + 1) != expected {
            return Err(HandlerError::new("revision_moved", "KV revision moved"));
        }
        bucket.push((key.into(), bytes));
        self.changed.send_replace(bucket.len());
        Ok(bucket.len() as u64)
    }

    pub(super) async fn seed(&self, keys: &Arc<TestKeys>) {
        self.put_residence(
            keys,
            0,
            json!({"v":1,"writer":A,"holder":A,"gen":1,"forced":false,"seeded":true}),
        )
        .await;
    }

    pub(super) async fn put_residence(&self, keys: &Arc<TestKeys>, expected: u64, body: Value) {
        self.put_agent_residence(keys, AGENT, A, expected, body)
            .await;
    }

    pub(super) async fn put_agent_residence(
        &self,
        keys: &Arc<TestKeys>,
        agent: &str,
        writer: &str,
        expected: u64,
        body: Value,
    ) {
        let key = format!("residence.{agent}");
        let signed = fleet_record::prepare(
            &signer(keys),
            keys.as_ref(),
            &Header {
                kind: "residence".into(),
                key: key.clone(),
                writer: writer.into(),
                writer_ep: 0,
                entry_id: format!("{:032x}", expected + 1),
            },
            &body,
        )
        .await
        .unwrap();
        self.write(&key, expected, signed.into_bytes()).unwrap();
    }

    pub(super) fn corrupt_residence(&self, revision: u64) {
        let mut envelope: Value =
            serde_json::from_slice(&self.bucket.lock().unwrap()[revision as usize - 1].1).unwrap();
        envelope["sig"] = json!("0".repeat(128));
        self.write(
            &format!("residence.{AGENT}"),
            revision,
            entorhinal_catalog::jcs::to_string(&envelope)
                .unwrap()
                .into_bytes(),
        )
        .unwrap();
    }

    pub(super) fn watch(
        self: &Arc<Self>,
        health: Arc<HealthGauges>,
        box_id: &'static str,
        latest_only: bool,
    ) -> (Feed<KvDelivery>, watch::Receiver<Option<usize>>) {
        let broker = self.clone();
        let (processed, progress) = watch::channel(None);
        let feed = test_kv_feed(health, move || {
            let broker = broker.clone();
            let changed = broker.changed.subscribe();
            let initial = *changed.borrow();
            let processed = processed.clone();
            processed.send_replace(None);
            stream::unfold(
                (broker, changed, 0, false, processed),
                move |(broker, mut changed, mut index, caught_up, processed)| async move {
                    if latest_only && index < initial {
                        // The live bucket keeps only the last revision of a key.
                        let bucket = broker.bucket.lock().unwrap();
                        while index < initial
                            && bucket[index + 1..initial]
                                .iter()
                                .any(|(key, _)| key == &bucket[index].0)
                        {
                            index += 1;
                        }
                    }
                    // Residence asks for the next event only after handling the previous
                    // one. A delivered revision alone does not mean the cache is ready.
                    if caught_up {
                        processed
                            .send_if_modified(|previous| previous.replace(index) != Some(index));
                    }
                    if index == initial && !caught_up {
                        broker.caught_up_delivery.pause(box_id).await;
                        return Some((
                            (index as u64, KvDelivery::CaughtUp),
                            (broker, changed, index, true, processed),
                        ));
                    }
                    let mut lagged = false;
                    let (key, value) = loop {
                        let _ = changed.wait_for(|count| *count > index).await.unwrap();
                        let (entry, replaced) = {
                            let bucket = broker.bucket.lock().unwrap();
                            let entry = bucket[index].clone();
                            let replaced =
                                bucket[index + 1..].iter().any(|(key, _)| key == &entry.0);
                            (entry, replaced)
                        };
                        // The live bucket keeps one revision per key, so a watch
                        // that fell behind never receives the replaced ones.
                        if lagged && replaced {
                            index += 1;
                            continue;
                        }
                        if !lagged
                            && entry.0.starts_with("move.")
                            && broker
                                .move_delivery
                                .pause(&move_gate(box_id, index as u64 + 1))
                                .await
                        {
                            lagged = true;
                            continue;
                        }
                        break entry;
                    };
                    if key.starts_with("residence.") {
                        broker.residence_delivery.pause(box_id).await;
                    }
                    let revision = index as u64 + 1;
                    let operation = if value.is_empty() {
                        async_nats::jetstream::kv::Operation::Delete
                    } else {
                        async_nats::jetstream::kv::Operation::Put
                    };
                    let entry = WatchedEntry {
                        key,
                        revision,
                        value,
                        operation,
                    };
                    Some((
                        (revision, KvDelivery::Entry(entry)),
                        (broker, changed, index + 1, caught_up, processed),
                    ))
                },
            )
        });
        (feed, progress)
    }
}

pub(super) struct LinkTransport(pub Arc<Broker>, pub Arc<HealthGauges>, pub &'static str);

impl Transport for LinkTransport {
    async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
        self.0.log_head.pause(self.2).await;
        if *self.0.offline_log.borrow() == Some(self.2) {
            return Err(HandlerError::new("hub_unavailable", "hub log is offline"));
        }
        Ok(*self.0.journal_changed.borrow() as u64)
    }

    async fn log_entry(&self, position: u64, _: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
        Ok(position
            .checked_sub(1)
            .and_then(|index| self.0.journal.lock().unwrap().get(index as usize).cloned()))
    }

    async fn kv_entry(&self, key: &str, _: Instant) -> Result<Option<KvEntry>, HandlerError> {
        Ok(self
            .0
            .bucket
            .lock()
            .unwrap()
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, (stored, value))| {
                (stored == key).then(|| KvEntry {
                    revision: index as u64 + 1,
                    value: (!value.is_empty()).then(|| value.clone()),
                })
            }))
    }

    async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<KvEntry>, HandlerError> {
        {
            let mut failure = self.0.fail_fence.lock().unwrap();
            if failure
                .as_ref()
                .is_some_and(|(id, name)| *id == self.2 && name == key)
            {
                failure.take();
                return Err(HandlerError::new(
                    "hub_not_ready",
                    "test leader read failed",
                ));
            }
        }
        self.kv_entry(key, deadline).await
    }

    async fn before_send(&self, write: &HubAttemptWrite) {
        if write.key == LOG_KEY {
            self.0.before_log_send.pause(self.2).await;
        } else if write.key.starts_with("move.") {
            self.0
                .move_send
                .pause(&move_gate(self.2, write.expected))
                .await;
        }
    }

    async fn send(
        &self,
        write: &HubAttemptWrite,
        op_id: &str,
        _: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        if write.key == LOG_KEY {
            self.0.log_send.pause(self.2).await;
            if *self.0.drop_log_sends.lock().unwrap() {
                return Err(crate::hub_transport::unsettled(op_id));
            }
            let mut journal = self.0.journal.lock().unwrap();
            if journal.len() as u64 != write.expected {
                return Err(HandlerError::new(
                    "head_moved",
                    "the simulated journal advanced",
                ));
            }
            journal.push(write.value.clone());
            self.0.journal_changed.send_replace(journal.len());
            return Ok(Some(journal.len() as u64));
        }
        if write.key.starts_with("node.") && *self.0.fail_node_sends.lock().unwrap() {
            return Err(HandlerError::new("hub_not_ready", "test node send failed"));
        }
        let race = self.0.race.lock().unwrap().clone().filter(|race| {
            race.revision == write.expected && write.key == format!("residence.{AGENT}")
        });
        if let Some(race) = race {
            // Both signed writes wait at the same compare-and-swap. Ordering
            // the broker acknowledgments makes the recording reproducible.
            race.arrivals.wait().await;
            if self.2 == B {
                let revision = self
                    .0
                    .write(&write.key, write.expected, write.value.clone())
                    .unwrap();
                race.committed.notify_one();
                return Ok(Some(revision));
            }
            assert_eq!(self.2, C);
            race.committed.notified().await;
            self.0.race.lock().unwrap().take();
            let error = self
                .0
                .write(&write.key, write.expected, write.value.clone())
                .unwrap_err();
            assert_eq!(error.code, "revision_moved");
            return Err(error);
        }
        self.0
            .write(&write.key, write.expected, write.value.clone())
            .map(Some)
    }
}

impl LogTransport for LinkTransport {
    fn tail(self: &Arc<Self>, applied: u64) -> Feed<LogDelivery> {
        let broker = self.0.clone();
        let computer = self.2;
        test_tail_feed(self.1.clone(), applied, move |cursor| {
            stream::unfold(
                (
                    broker.clone(),
                    broker.journal_changed.subscribe(),
                    broker.offline_log.subscribe(),
                    cursor,
                ),
                move |(broker, mut progress, mut offline, cursor)| async move {
                    tokio::select! {
                        biased;
                        _ = offline.wait_for(|id| *id == Some(computer)) => return None,
                        result = progress.wait_for(|count| *count as u64 > cursor) => { result.ok()?; }
                    }
                    let bytes = broker.journal.lock().unwrap()[cursor as usize].clone();
                    let sequence = cursor + 1;
                    Some((
                        Some(LogDelivery { sequence, bytes }),
                        (broker, progress, offline, sequence),
                    ))
                },
            )
        })
    }

    async fn join_keys(
        &self,
        prefix: &str,
        deadline: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        crate::hub_recovery::Bucket::keys(self, prefix, usize::MAX, deadline).await
    }

    async fn kv_published_at(
        &self,
        _: &str,
        _: u64,
        _: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        Ok(Some(700))
    }

    async fn recovery_bucket(
        &self,
        hub: &str,
        fleet: &str,
        _: Instant,
    ) -> Result<Box<dyn crate::hub_recovery::Bucket>, HandlerError> {
        if self.1.hub.movement.installed_id().as_deref() != Some(hub)
            || self
                .0
                .journal
                .lock()
                .unwrap()
                .first()
                .and_then(|wire| crate::hub_identity_log::fleet_id(wire))
                .as_deref()
                != Some(fleet)
        {
            return Err(crate::hub_recovery::hub_not_ready());
        }
        Ok(Box::new(Self(self.0.clone(), self.1.clone(), self.2)))
    }
}

#[async_trait::async_trait]
impl crate::hub_recovery::Bucket for LinkTransport {
    async fn entry(&self, key: &str, deadline: Instant) -> Result<Option<KvEntry>, HandlerError> {
        self.kv_entry(key, deadline).await
    }

    async fn keys(
        &self,
        prefix: &str,
        limit: usize,
        _: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        let names: std::collections::BTreeSet<_> = self
            .0
            .bucket
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect();
        if names.len() > limit {
            return Err(crate::hub_recovery::hub_not_ready());
        }
        Ok(names.into_iter().collect())
    }

    async fn quota(&self, _: Instant) -> Result<crate::hub_recovery::Quota, HandlerError> {
        Ok(crate::hub_recovery::Quota {
            remaining: 60 * 1024 * 1024,
            sequence: self.0.head() as u64,
        })
    }

    fn write_bytes(&self, _: &str, size: usize, _: crate::hub_recovery::Quota) -> u64 {
        size as u64
    }

    async fn create(
        &self,
        key: &str,
        bytes: Vec<u8>,
        quota: crate::hub_recovery::Quota,
        _: Instant,
    ) -> Result<bool, HandlerError> {
        let mut bucket = self.0.bucket.lock().unwrap();
        if quota.sequence != bucket.len() as u64 || bucket.iter().any(|(name, _)| name == key) {
            return Ok(false);
        }
        bucket.push((key.into(), bytes));
        self.0.changed.send_replace(bucket.len());
        Ok(true)
    }

    async fn delete(&self, key: &str, expected: u64, _: Instant) -> Result<(), HandlerError> {
        self.0.write(key, expected, Vec::new()).map(|_| ())
    }
}
