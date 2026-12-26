//! Ordered session-liveness mirror. Only a live watch with a reconciliation
//! marker and a finished initial replay is authoritative. A key
//! updated after the marker replays later, so both conditions are necessary.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_bus_client::{BucketItem, BucketWatch, BusClient, BusClientOptions, Error};
use serde::Deserialize;

use super::{HealthGauges, LivenessState, Ordering, ProjectsHandler, SessionKey};

const MARKER: &str = "_reconciled";

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// How long a deleted session that may have registered again meanwhile gets to
/// show up in the bucket before its new registration counts as ended too.
const GONE_CONFIRM_DELAY: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    harness: String,
    session_id: String,
    state: State,
    last_activity_ms: i64,
    project_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Active,
    Idle,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reconciled {
    #[serde(rename = "bootId")]
    _boot_id: String,
    #[serde(rename = "sessions")]
    _sessions: u64,
}

#[derive(Default)]
pub(super) struct Mirror {
    sessions: BTreeMap<SessionKey, BTreeMap<u64, Entry>>,
    // Deletes have no value. Remember the identity decoded from each PUT, not
    // a split of the opaque KV key (harness and session ids may contain dots).
    keys: BTreeMap<String, (SessionKey, u64)>,
    // The registration revision when each session's newest PUT was applied.
    // A delete of that PUT can only speak for registrations up to it.
    vouched: BTreeMap<SessionKey, i64>,
    put_order: u64,
    reconciled: bool,
    watch_live: bool,
    initial_replay_finished: bool,
}

pub(super) enum Read<'a> {
    Active,
    Idle,
    Gone,
    Unknown(Option<&'a str>),
}

impl LivenessState {
    /// All liveness decisions select their source here. A missing bus key is
    /// evidence of absence only after the writer's reconciliation PUT and the
    /// watch's initial replay boundary have both arrived.
    pub(super) fn read(&self, key: &SessionKey) -> Read<'_> {
        if self.bus.authoritative() {
            return match self.bus.entry(key).map(|entry| &entry.state) {
                Some(State::Active) => Read::Active,
                Some(State::Idle) => Read::Idle,
                None => Read::Gone,
            };
        }
        Read::Unknown(None)
    }

    pub(super) fn readable(&self) -> bool {
        self.bus.authoritative()
    }

    pub(super) fn project_activity(&self, project_id: &str) -> Option<i64> {
        if self.bus.authoritative() {
            self.bus
                .sessions
                .values()
                .filter_map(|entries| entries.last_key_value().map(|(_, entry)| entry))
                .filter(|entry| entry.project_id.as_deref() == Some(project_id))
                .map(|entry| entry.last_activity_ms)
                .max()
        } else {
            None
        }
    }
}

impl Mirror {
    pub(super) fn watch_started(&mut self) {
        self.watch_live = true;
    }
    pub(super) fn finish_replay(&mut self) {
        self.initial_replay_finished = true;
    }
    pub(super) fn authoritative(&self) -> bool {
        self.watch_live && self.initial_replay_finished && self.reconciled
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    fn entry(&self, key: &SessionKey) -> Option<&Entry> {
        self.sessions
            .get(key)?
            .last_key_value()
            .map(|(_, entry)| entry)
    }

    fn remove_key(&mut self, key: &str) -> Option<SessionKey> {
        let (identity, order) = self.keys.remove(key)?;
        let entries = self.sessions.get_mut(&identity)?;
        entries.remove(&order);
        if entries.is_empty() {
            self.sessions.remove(&identity);
            return Some(identity);
        }
        None
    }

    pub(super) fn apply(&mut self, update: Update) -> Result<Option<SessionKey>, Failure> {
        match update {
            Update::Put(key, value) if key == MARKER => {
                serde_json::from_slice::<Reconciled>(&value).map_err(Failure::decode)?;
                self.reconciled = true;
            }
            Update::Delete(key) if key == MARKER => self.reconciled = false,
            Update::Put(key, value) if !key.starts_with('_') => {
                let entry: Entry = serde_json::from_slice(&value).map_err(Failure::decode)?;
                let identity = SessionKey::new(&entry.harness, &entry.session_id);
                // A key reassigned to another session leaves the old one
                // without a delete to report it.
                if let Some(replaced) = self.remove_key(&key) {
                    self.vouched.remove(&replaced);
                }
                self.vouched.insert(
                    identity.clone(),
                    entorhinal_core::RegistryStore::session_registration_revision(),
                );
                self.put_order += 1;
                self.keys.insert(key, (identity.clone(), self.put_order));
                self.sessions
                    .entry(identity)
                    .or_default()
                    .insert(self.put_order, entry);
            }
            Update::Delete(key) => {
                // An initial tombstone has no identity to decode. Do not infer
                // an end from absence: this bucket does not cover every host.
                return Ok(self.remove_key(&key));
            }
            Update::Put(_, _) => {}
        }
        Ok(None)
    }
}

pub(super) enum Update {
    Put(String, Vec<u8>),
    Delete(String),
}

pub(super) enum Delivery {
    Update(Update),
    CaughtUp,
    Reset,
}

#[derive(Debug)]
pub(super) struct Failure {
    kind: String,
    message: String,
    not_expected_back: bool,
}

impl Failure {
    fn new(kind: impl Into<String>, message: impl ToString) -> Self {
        Self {
            kind: kind.into(),
            message: message.to_string(),
            not_expected_back: false,
        }
    }

    fn connect(error: Error) -> Self {
        Self {
            not_expected_back: super::bus_changes::ckbus_not_expected_back(&error),
            ..Self::new("connect", error)
        }
    }

    fn decode(error: serde_json::Error) -> Self {
        Self::new("decode", error)
    }
}

// A fresh watch must replay the bucket in stream order, including tombstones.
// Keeping this boundary small lets tests drive outages without a NATS server.
#[async_trait]
pub(super) trait Source: Send {
    async fn watch_all(&mut self) -> Result<(), Failure>;
    async fn next(&mut self) -> Result<Delivery, Failure>;
}

struct BusSource {
    connector: super::log_client::SubcConnector,
    reachability: Arc<super::bus_health::Tracker>,
    client: Option<BusClient>,
    changes: Option<tokio::sync::watch::Receiver<u64>>,
    watch: Option<BucketWatch>,
}

impl BusSource {
    fn new(
        connector: super::log_client::SubcConnector,
        reachability: Arc<super::bus_health::Tracker>,
    ) -> Self {
        Self {
            connector,
            reachability,
            client: None,
            changes: None,
            watch: None,
        }
    }

    async fn open_watch(&mut self, module_id: &str) -> Result<(), Failure> {
        self.watch = None;
        if let Some(changes) = &mut self.changes {
            match changes.has_changed() {
                Ok(true) => {
                    changes.borrow_and_update();
                }
                Err(_) => {
                    self.client = None;
                    self.changes = None;
                }
                Ok(false) => {}
            }
        }
        if self.client.is_none() {
            let consumer = self
                .connector
                .consumer()
                .await
                .map_err(|e| Failure::new("credential", format!("{e:?}")))?;
            let mut options =
                BusClientOptions::new(module_id).map_err(|e| Failure::new("options", e))?;
            // The watch worker retries itself; health needs the first failure without SDK backoff.
            options.startup_grace = Duration::ZERO;
            let client = self
                .reachability
                .connect_bus(BusClient::connect(consumer, options))
                .await
                .map_err(Failure::connect)?;
            self.changes = Some(client.connection_changes());
            self.client = Some(client);
        }
        let client = self.client.as_ref().expect("connected bus client");
        let bucket = client
            .bucket(super::WRITER_MODULE, "session-liveness")
            .map_err(|e| Failure::new("bucket_name", e))?;
        self.watch = Some(bucket.watch().await.map_err(|e| Failure::new("watch", e))?);
        Ok(())
    }
}

#[async_trait]
impl Source for BusSource {
    async fn watch_all(&mut self) -> Result<(), Failure> {
        self.open_watch(super::MODULE_ID).await
    }

    async fn next(&mut self) -> Result<Delivery, Failure> {
        let changes = self.changes.as_mut().expect("connected change receiver");
        tokio::select! {
            biased;
            result = changes.changed() => {
                if result.is_err() { self.client = None; self.changes = None; }
                Err(Failure::new("connection_changed", "bus connection replaced"))
            }
            item = self.watch.as_mut().expect("opened watch").next() => match item {
                Ok(BucketItem::Put { key, value, .. }) => Ok(Delivery::Update(Update::Put(key, value.to_vec()))),
                // BucketWatch also reports PURGE as Delete, but prefrontal only
                // uses DEL and never purges this bucket.
                Ok(BucketItem::Delete { key, .. }) => Ok(Delivery::Update(Update::Delete(key))),
                Ok(BucketItem::CaughtUp) => Ok(Delivery::CaughtUp),
                Err(Error::BucketReset { bucket }) => {
                    tracing::warn!(target: "liveness", bucket, "bus liveness bucket replaced; replaying before trusting sessions");
                    Ok(Delivery::Reset)
                }
                Err(error) => Err(Failure::new("watch", error)),
                Ok(_) => Err(Failure::new("watch", "unknown bucket item")),
            },
        }
    }
}

struct Worker {
    liveness: Arc<Mutex<LivenessState>>,
    health: Arc<HealthGauges>,
    upkeep: Arc<super::session_upkeep::SessionUpkeep>,
    providers: Arc<dyn super::sessions::ProviderResolver>,
    clock: fn() -> i64,
    #[cfg(test)]
    failed: Arc<tokio::sync::Notify>,
}

impl Worker {
    fn gauges(&self, mirror: &Mirror) {
        self.health
            .liveness_bus_connected
            .store(mirror.watch_live, Ordering::Relaxed);
        self.health
            .liveness_bus_authoritative
            .store(mirror.authoritative(), Ordering::Relaxed);
        self.health
            .liveness_bus_sessions
            .store(mirror.sessions.len() as u64, Ordering::Relaxed);
    }

    fn clear(&self) {
        let mut state = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
        state.bus.clear();
        self.gauges(&state.bus);
    }

    fn apply(&self, delivery: Delivery) -> Result<bool, Failure> {
        let mut state = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
        let was_authoritative = state.bus.authoritative();
        let put_key = match &delivery {
            Delivery::Update(Update::Put(key, _)) => Some(key.clone()),
            _ => None,
        };
        let revision = entorhinal_core::RegistryStore::session_registration_revision();
        let deleted = match delivery {
            Delivery::Update(update) => state.bus.apply(update)?,
            Delivery::CaughtUp => {
                state.bus.finish_replay();
                None
            }
            Delivery::Reset => {
                state.bus.clear();
                state.bus.watch_started();
                None
            }
        };
        if state.bus.authoritative() {
            if !was_authoritative {
                self.upkeep
                    .cancel_where(|key| state.bus.sessions.contains_key(key));
            } else if let Some((key, _)) = put_key.as_ref().and_then(|key| state.bus.keys.get(key))
            {
                self.upkeep.cancel(key);
            }
        }
        if let Some(key) = deleted {
            let vouched = state.bus.vouched.remove(&key).unwrap_or(0);
            if state.bus.authoritative() {
                self.end(key, vouched, revision);
            }
        }
        self.gauges(&state.bus);
        Ok(state.bus.authoritative())
    }

    /// Queue the end of a session whose bucket key was deleted. The delete may
    /// be older than a registration that has already arrived over RPC, so it
    /// ends only a registration that the session's last PUT covered (up to
    /// `vouched`) at once. A registration between that PUT and the processing
    /// of the delete (up to `revision`) is ambiguous: the session either came
    /// back, and then its PUT follows shortly, or registered again before it
    /// went away. It ends only if the session is still absent after a delay. A
    /// bus that can't say then is asked again later, because nothing else would
    /// ever end that registration.
    fn end(&self, key: SessionKey, vouched: i64, revision: i64) {
        let stamp = entorhinal_core::GoneSession {
            harness: key.harness.clone(),
            session_id: key.session_id.clone(),
            runner: None,
            ended_at_ms: (self.clock)(),
            registration_revision: vouched,
        };
        if vouched < revision {
            let later = entorhinal_core::GoneSession {
                registration_revision: revision,
                ..stamp.clone()
            };
            let liveness = self.liveness.clone();
            let upkeep = self.upkeep.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(GONE_CONFIRM_DELAY).await;
                    let state = liveness.lock().unwrap_or_else(|e| e.into_inner());
                    if !state.bus.authoritative() {
                        continue;
                    }
                    if !state.bus.sessions.contains_key(&key) {
                        upkeep.push(vec![later]);
                    }
                    return;
                }
            });
        }
        self.upkeep.push(vec![stamp]);
    }

    async fn run(self, mut source: impl Source) {
        let mut backoff = INITIAL_BACKOFF;
        let mut outage: Option<(String, u64)> = None;
        let mut daemon_catalog = self.providers.catalog_changes();
        loop {
            if let Some(changes) = &mut daemon_catalog {
                changes.mark_unchanged();
            }
            self.clear();
            let result = async {
                source.watch_all().await?;
                {
                    let mut state = self.liveness.lock().unwrap_or_else(|e| e.into_inner());
                    state.bus.watch_started();
                    self.gauges(&state.bus);
                }
                loop {
                    if self.apply(source.next().await?)? {
                        backoff = INITIAL_BACKOFF;
                        if let Some((kind, attempts)) = outage.take() {
                            tracing::info!(target: "liveness", kind, attempts, "bus liveness recovered");
                        }
                    }
                }
                #[allow(unreachable_code)]
                Ok::<(), Failure>(())
            }.await;
            if let Err(error) = result {
                self.clear();
                self.health
                    .liveness_bus_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.health
                    .liveness_bus_parked
                    .store(error.not_expected_back, Ordering::Relaxed);
                #[cfg(test)]
                self.failed.notify_one();
                match &mut outage {
                    Some((kind, attempts)) if *kind == error.kind => *attempts += 1,
                    _ => {
                        tracing::warn!(target: "liveness", kind = error.kind, detail = error.message,
                            parked = error.not_expected_back, previous = ?outage, "bus liveness unavailable; sessions are unknown (repeats are counted, not logged)");
                        outage = Some((error.kind, 1));
                    }
                }
                if error.not_expected_back {
                    super::bus_changes::wait_for_catalog(&mut daemon_catalog).await;
                    self.health
                        .liveness_bus_parked
                        .store(false, Ordering::Relaxed);
                    continue;
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }
}

impl ProjectsHandler {
    fn liveness_bus_worker(&self) -> Worker {
        Worker {
            liveness: self.liveness.clone(),
            health: self.health.clone(),
            upkeep: self.session_upkeep.clone(),
            providers: self.provider_resolver.clone(),
            clock: self.clock,
            #[cfg(test)]
            failed: Arc::default(),
        }
    }

    #[cfg(not(test))]
    pub(super) fn start_liveness_bus(&self) {
        self.start_liveness_bus_with(super::log_client::SubcConnector::from_args(
            std::env::args_os().skip(1),
        ));
    }

    pub(super) fn start_liveness_bus_with(&self, connector: super::log_client::SubcConnector) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.liveness_bus_task.lock().unwrap();
        if task.is_none() {
            let source = BusSource::new(connector, self.health.local_bus.clone());
            *task = Some(tokio::spawn(self.liveness_bus_worker().run(source)));
        }
    }

    #[cfg(test)]
    pub(super) async fn stop_liveness_bus(&self) {
        let task = self.liveness_bus_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.liveness_bus_worker().clear();
    }
}

#[cfg(test)]
#[path = "liveness_bus_tests.rs"]
pub(super) mod tests;

#[cfg(test)]
mod late_delete_tests {
    use super::{
        tests::{marker, put},
        *,
    };
    use crate::sessions::tests::{provider, registration, result, Fixture, EXECUTIVE};

    fn updates(worker: &Worker, updates: impl IntoIterator<Item = Update>) {
        for update in updates {
            worker.apply(Delivery::Update(update)).unwrap();
        }
    }

    /// Two registered sessions the bucket reports active, each of which then
    /// registers again before the delete of its key is processed.
    async fn reregistered_before_delete(label: &str) -> (Fixture, String, Worker) {
        let f = Fixture::new(label, true);
        f.providers(
            provider(crate::WRITER_MODULE),
            provider(crate::WRITER_MODULE),
        );
        let agent = f.create("Reopened");
        let worker = f.handler.liveness_bus_worker();
        worker.liveness.lock().unwrap().bus.watch_started();
        for round in 0..2 {
            for session in ["back", "gone"] {
                result(
                    f.register(EXECUTIVE, registration(&agent, session, "broca", session))
                        .await,
                );
            }
            if round == 0 {
                let live = ["back", "gone"].map(|s| put(s, "broca", s, "active"));
                updates(&worker, live);
                updates(&worker, [marker()]);
                worker.apply(Delivery::CaughtUp).unwrap();
            }
        }
        updates(
            &worker,
            ["back", "gone"].map(|s| Update::Delete(s.to_owned())),
        );
        (f, agent, worker)
    }

    fn ended(f: &Fixture, agent: &str, session: &str) -> Option<i64> {
        f.handler
            .with_store(|store| Ok(store.agent_sessions_filtered(agent, None, 10, false)?))
            .unwrap()
            .sessions
            .into_iter()
            .find(|row| row.session.as_deref() == Some(session))
            .unwrap()
            .ended_at_ms
    }

    /// Run the end-stamp writer until it has emptied its queue once.
    async fn drain(f: &Fixture) {
        let mut done = std::pin::pin!(f.handler.session_upkeep.stamps_done.notified());
        done.as_mut().enable();
        f.handler.start_session_upkeep();
        done.await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_delete_processed_after_a_new_registration_does_not_end_it() {
        let (f, agent, worker) = reregistered_before_delete("late-delete").await;
        drain(&f).await;
        assert_eq!(ended(&f, &agent, "back"), None);
        assert_eq!(ended(&f, &agent, "gone"), None);

        // One session is reported again; the other never comes back.
        updates(&worker, [put("back", "broca", "back", "active")]);
        while ended(&f, &agent, "gone").is_none() {
            tokio::time::sleep(GONE_CONFIRM_DELAY).await;
        }
        assert_eq!(ended(&f, &agent, "back"), None);
        f.handler.stop_session_upkeep().await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_is_confirmed_after_the_bus_comes_back() {
        let (f, agent, worker) = reregistered_before_delete("late-delete-outage").await;
        drain(&f).await;

        // The bus is down when the end would be confirmed, and for a while
        // after that.
        worker.clear();
        tokio::time::sleep(GONE_CONFIRM_DELAY * 5 / 2).await;
        assert_eq!(ended(&f, &agent, "gone"), None);

        // The replay after the outage reports only one of the two sessions.
        worker.liveness.lock().unwrap().bus.watch_started();
        updates(&worker, [put("back", "broca", "back", "active"), marker()]);
        worker.apply(Delivery::CaughtUp).unwrap();
        for _ in 0..10 {
            if ended(&f, &agent, "gone").is_some() {
                break;
            }
            tokio::time::sleep(GONE_CONFIRM_DELAY).await;
        }
        assert!(
            ended(&f, &agent, "gone").is_some(),
            "the outage lost the end of the session"
        );
        assert_eq!(ended(&f, &agent, "back"), None);
        f.handler.stop_session_upkeep().await;
    }
}
