//! Revision hints and acknowledged placement facts on the same bus connection.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_bus_client::{BusClient, BusClientOptions, Error};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsRegister;
use cortexkit_bus_trait::Register;
use entorhinal_core::{placement::PlacementFact, user_profile::UserGetRequest, RegistryStore};
use serde::Serialize;
use tokio::sync::{watch, Notify};

use super::{move_driver::SqlOperations, HealthGauges, Ordering, ProjectsHandler};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
// While ck-bus is disabled, a client waits for the daemon's catalog to change
// before reconnecting. It still retries after this long, in case it missed a
// catalog change notice.
const CATALOG_WAIT_CAP: Duration = Duration::from_secs(15 * 60);
/// How many unpublished placement facts one read hands to the publisher.
const FACT_PAGE: usize = 64;
type Values = BTreeMap<&'static str, Vec<u8>>;
/// Each key's last written value, with the connection that carried it.
type Written = BTreeMap<&'static str, (u64, Vec<u8>)>;

pub(super) fn ckbus_not_expected_back(error: &Error) -> bool {
    matches!(
        error,
        Error::RouteRefused {
            expected_back: Some(false),
            ..
        }
    )
}

pub(super) async fn wait_for_catalog(changes: &mut Option<watch::Receiver<Option<u64>>>) {
    let _ = tokio::time::timeout(CATALOG_WAIT_CAP, async {
        if let Some(changes) = changes {
            if changes.changed().await.is_ok() {
                return;
            }
        }
        std::future::pending().await
    })
    .await;
}

#[derive(Serialize)]
struct Generation<'a> {
    generation: i64,
    incarnation: &'a str,
}

#[derive(Serialize)]
struct Token<'a> {
    token: &'a str,
}

#[derive(Serialize)]
struct Catalog {
    generation: u64,
}

#[derive(Debug)]
pub(super) struct Failure {
    message: String,
    not_expected_back: bool,
}

impl Failure {
    fn connect(error: Error) -> Self {
        Self {
            not_expected_back: ckbus_not_expected_back(&error),
            message: error.to_string(),
        }
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self {
            message,
            not_expected_back: false,
        }
    }
}

// This boundary keeps tests independent of an external NATS server. The real
// implementation only opens a provisioned register; it never creates a bucket.
#[async_trait]
pub(super) trait Sink: Send {
    async fn ready(&mut self) -> Result<(), Failure>;
    async fn put(&mut self, key: &str, value: Vec<u8>) -> Result<(), Failure>;
    async fn publish(&mut self, fact_id: &str, body: Vec<u8>) -> Result<(), Failure>;
    async fn connection_changed(&mut self);
    /// A number that changes with each new connection, including one that
    /// `ready`, `put` or `publish` noticed while working. A new connection may
    /// face a bucket ck-bus re-provisioned empty, so values written on an
    /// earlier connection may be gone.
    fn connection(&self) -> u64 {
        0
    }
}

struct BusSink {
    connector: super::log_client::SubcConnector,
    reachability: Arc<super::bus_health::Tracker>,
    client: Option<BusClient>,
    changes: Option<watch::Receiver<u64>>,
    register: Option<NatsRegister>,
    connection: u64,
}

impl BusSink {
    fn new(
        connector: super::log_client::SubcConnector,
        reachability: Arc<super::bus_health::Tracker>,
    ) -> Self {
        Self {
            connector,
            reachability,
            client: None,
            changes: None,
            register: None,
            connection: 0,
        }
    }

    async fn client(&mut self) -> Result<&BusClient, Failure> {
        self.client_for(super::MODULE_ID).await
    }

    async fn client_for(&mut self, module_id: &str) -> Result<&BusClient, Failure> {
        if let Some(changes) = self.changes.as_mut() {
            match changes.has_changed() {
                Ok(true) => {
                    changes.borrow_and_update();
                    self.register = None;
                    self.connection += 1;
                }
                Err(_) => {
                    self.client = None;
                    self.register = None;
                }
                Ok(false) => {}
            }
        }
        if self.client.is_none() {
            let consumer = self
                .connector
                .consumer()
                .await
                .map_err(|e| format!("{e:?}"))?;
            let mut options = BusClientOptions::new(module_id).map_err(|e| e.to_string())?;
            // The publisher retries itself; health needs the first failure without SDK backoff.
            options.startup_grace = Duration::ZERO;
            let client = self
                .reachability
                .connect_bus(BusClient::connect(consumer, options))
                .await
                .map_err(Failure::connect)?;
            self.changes = Some(client.connection_changes());
            self.client = Some(client);
            self.connection += 1;
        }
        Ok(self.client.as_ref().expect("connected client"))
    }

    async fn register(&mut self) -> Result<&NatsRegister, Failure> {
        self.client().await?;
        if self.register.is_none() {
            let client = self.client.as_ref().expect("connected client");
            let bucket = AccountNames::derive(client.acct())
                .and_then(|names| names.module_bucket_name(super::MODULE_ID, "changes"))
                .map_err(|e| e.to_string())?;
            self.register = Some(
                client
                    .connection()
                    .register(bucket)
                    .await
                    .map_err(|e| e.to_string())?,
            );
        }
        Ok(self.register.as_ref().expect("opened register"))
    }
}

#[async_trait]
impl Sink for BusSink {
    async fn ready(&mut self) -> Result<(), Failure> {
        self.register().await.map(|_| ())
    }

    async fn put(&mut self, key: &str, value: Vec<u8>) -> Result<(), Failure> {
        let result = self
            .register()
            .await?
            .put(key, value)
            .await
            .map_err(|e| e.to_string());
        if result.is_err() {
            self.register = None;
        }
        result.map(|_| ()).map_err(Failure::from)
    }

    async fn publish(&mut self, fact_id: &str, body: Vec<u8>) -> Result<(), Failure> {
        self.client()
            .await?
            .publish_event("placement_fact", 1, None, fact_id, body)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string().into())
    }

    async fn connection_changed(&mut self) {
        match self.changes.as_mut() {
            Some(changes) => {
                if changes.changed().await.is_err() {
                    self.client = None;
                    self.changes = None;
                }
                self.register = None;
                self.connection += 1;
            }
            None => std::future::pending().await,
        }
    }

    fn connection(&self) -> u64 {
        self.connection
    }
}

struct Worker {
    store: Weak<Mutex<Option<RegistryStore>>>,
    health: Arc<HealthGauges>,
    incarnation: String,
    commits: Arc<Notify>,
    reconcile_wake: Arc<dyn Fn() + Send + Sync>,
    watches: Arc<super::watches::Watches>,
    providers: Arc<dyn super::sessions::ProviderResolver>,
    sql: Arc<SqlOperations>,
    #[cfg(test)]
    idle: Arc<Notify>,
    #[cfg(test)]
    failed: Arc<Notify>,
}

impl ProjectsHandler {
    fn bus_changes_worker(&self) -> Worker {
        let commits = self.commits.clone();
        Worker {
            store: Arc::downgrade(&self.store),
            health: self.health.clone(),
            incarnation: self.incarnation.clone(),
            commits: self.commits.clone(),
            reconcile_wake: Arc::new(move || commits.notify_waiters()),
            watches: self.watches.clone(),
            providers: self.provider_resolver.clone(),
            sql: self.bus_changes_sql.clone(),
            #[cfg(test)]
            idle: Arc::default(),
            #[cfg(test)]
            failed: Arc::default(),
        }
    }

    pub(super) fn start_bus_changes(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.bus_changes_task.lock().unwrap();
        if task.is_none() {
            let worker = self.bus_changes_worker();
            let sink = BusSink::new(
                super::log_client::SubcConnector::from_args(std::env::args_os().skip(1)),
                self.health.local_bus.clone(),
            );
            *task = Some(tokio::spawn(worker.run(sink)));
        }
    }

    #[cfg(test)]
    pub(super) fn start_bus_changes_with_sink(&self, sink: impl Sink + 'static) -> Arc<Notify> {
        let worker = self.bus_changes_worker();
        let idle = worker.idle.clone();
        let mut task = self.bus_changes_task.lock().unwrap();
        assert!(task.is_none());
        *task = Some(tokio::spawn(worker.run(sink)));
        idle
    }

    pub(super) async fn stop_bus_changes(&self) {
        let task = self.bus_changes_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.bus_changes_sql.wait().await;
    }
}

impl Worker {
    async fn placement_sql<T: Send + 'static>(
        &self,
        action: impl FnOnce(RegistryStore) -> Result<T, entorhinal_core::RegistryError> + Send + 'static,
    ) -> Result<T, String> {
        let slot = self.store.clone();
        tokio::task::spawn_blocking(self.sql.tracked(move || {
            let slot = slot.upgrade().ok_or("placement store unavailable")?;
            let store = slot
                .lock()
                .unwrap()
                .clone()
                .ok_or("placement store unavailable")?;
            drop(slot);
            if store.is_foreign() {
                return Err("placement store is foreign".into());
            }
            action(store).map_err(|e| e.to_string())
        }))
        .await
        .map_err(|e| e.to_string())?
    }

    /// Publish every unpublished fact, oldest first.
    async fn publish_placement(&self, sink: &mut impl Sink) -> Result<(), Failure> {
        loop {
            // Counting reads the whole history, so do it once per drain. The
            // count after a drain also finds a fact that arrived behind it.
            let state = self
                .placement_sql(|store| store.placement_publication())
                .await?;
            let (mut published, mut unpublished) = (state.published, state.unpublished);
            self.report_placement(published, unpublished);
            if state.next.is_none() {
                return Ok(());
            }
            let mut after = i64::MIN;
            loop {
                let page = self
                    .placement_sql(move |store| store.placement_unpublished(after, FACT_PAGE))
                    .await?;
                let Some((last, _)) = page.last() else {
                    break;
                };
                after = *last;
                for (_, fact) in page {
                    let body = placement_body(&fact)?;
                    // The read job owns no store lease by the time the bus
                    // await begins.
                    sink.publish(&fact.fact_id, body).await?;
                    // Only an acknowledged message earns a local checkpoint.
                    self.placement_sql(move |store| {
                        store.placement_mark_published(&fact.fact_id, super::unix_millis())
                    })
                    .await?;
                    published += 1;
                    unpublished = unpublished.saturating_sub(1);
                    self.report_placement(published, unpublished);
                }
            }
        }
    }

    fn report_placement(&self, published: u64, unpublished: u64) {
        self.health
            .placement_facts_published
            .store(published, Ordering::Relaxed);
        self.health
            .placement_facts_unpublished
            .store(unpublished, Ordering::Relaxed);
    }

    async fn snapshot(&self) -> Result<Option<Values>, String> {
        let slot = self.store.clone();
        let incarnation = self.incarnation.clone();
        let wake = self.reconcile_wake.clone();
        let watches = self.watches.clone();
        let values = tokio::task::spawn_blocking(self.sql.tracked(move || {
            let Some(slot) = slot.upgrade() else {
                return Ok(None);
            };
            let Some(store) = slot.lock().unwrap().clone() else {
                return Ok(None);
            };
            drop(slot);
            if store.is_foreign() {
                return Ok(None);
            }
            // The store may have opened or been replaced after the worker started.
            // Attach the wakeup before reading the committed marker.
            store.set_waiting_change_listener(wake.clone());
            store.listen_for_reconcile_changes(&wake);
            let profile = store
                .user_get(UserGetRequest::default())
                .map_err(|e| e.to_string())?;
            let token = profile["token"].as_str().ok_or("profile token missing")?;
            let mut values = Values::new();
            values.insert(
                "registry",
                encode(&Generation {
                    generation: store.generation().map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            values.insert(
                "mail",
                encode(&Generation {
                    generation: store
                        .mail_change_generation()
                        .map_err(|e| e.to_string())?
                        .saturating_add(i64::try_from(watches.where_seq()).unwrap_or(i64::MAX)),
                    incarnation: &incarnation,
                })?,
            );
            values.insert(
                "agents",
                encode(&Generation {
                    generation: store.agent_change_generation().map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            values.insert(
                "project.removals",
                encode(&Generation {
                    generation: store.project_removals_head().map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            values.insert(
                "project.removal",
                encode(&Generation {
                    generation: store
                        .project_removal_receipt_head()
                        .map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            values.insert(
                "agent.waiting",
                encode(&Generation {
                    generation: store.agent_waiting_revision().map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            values.insert("profile", encode(&Token { token })?);
            let token = crate::themes::marker(&store).map_err(|error| error.message)?;
            values.insert("themes", encode(&Token { token: &token })?);
            let token = store.hub_reconcile_token().map_err(|e| e.to_string())?;
            values.insert("hub.reconcile", encode(&Token { token: &token })?);
            values.insert(
                "catalog.install",
                encode(&Generation {
                    generation: store
                        .catalog_install_revision()
                        .map_err(|e| e.to_string())?,
                    incarnation: &incarnation,
                })?,
            );
            Ok::<_, String>(Some(values))
        }))
        .await
        .map_err(|e| e.to_string())??;
        // Catalog generation is the same process-local counter served by the
        // status watch, not a registry sequence or the identity journal head.
        values
            .map(|mut values| {
                let token = self.health.fence.rest_token(&self.incarnation);
                values.insert("computer.rest", encode(&Token { token: &token })?);
                values.insert(
                    "catalog.status",
                    encode(&Catalog {
                        generation: self.watches.catalog_generation(),
                    })?,
                );
                values.insert(
                    "fleet_epoch",
                    encode(&Generation {
                        generation: self.health.fleet_epoch.generation(),
                        incarnation: &self.incarnation,
                    })?,
                );
                Ok(values)
            })
            .transpose()
    }

    async fn run(self, mut sink: impl Sink) {
        let mut last = Written::new();
        let mut published_join_change = 0;
        let mut backoff = INITIAL_BACKOFF;
        let mut failed_attempts = 0u64;
        let mut daemon_catalog = self.providers.catalog_changes();
        loop {
            if let Some(changes) = &mut daemon_catalog {
                changes.mark_unchanged();
            }
            // Register before reading so commits during SQL or a bus await are
            // observed on the next pass, including notify_waiters broadcasts.
            let commits = self.commits.notified();
            let catalog = self.watches.catalog_changed().notified();
            let residence = self.watches.where_changed().notified();
            let epoch = self.health.fleet_epoch.changed.notified();
            tokio::pin!(commits, catalog, residence, epoch);
            commits.as_mut().enable();
            catalog.as_mut().enable();
            residence.as_mut().enable();
            epoch.as_mut().enable();
            if self.store.strong_count() == 0 {
                return;
            }
            let join_change = self
                .health
                .hub
                .movement
                .join_changes
                .load(Ordering::Acquire);
            if join_change != published_join_change {
                last.remove("registry");
            }
            let markers = match self.snapshot().await {
                Ok(Some(values)) => publish(&mut sink, &mut last, values, &self.health).await,
                Ok(None) => {
                    tokio::time::sleep(INITIAL_BACKOFF).await;
                    continue;
                }
                Err(error) => Err(error.into()),
            };
            if markers.is_ok() {
                published_join_change = join_change;
            }
            // Try both outputs even when one fails: a missing KV bucket must
            // not strand facts, and an EVENT outage must not strand markers.
            // Drain the whole fact backlog in this pass, because a marker
            // failure below sleeps the backoff and would otherwise release
            // only one fact per backoff interval.
            // A connect refusal also prevents placement publication. Do not
            // make a second route attempt in the same pass after that refusal.
            let result = if markers.as_ref().is_err_and(|error| error.not_expected_back) {
                markers
            } else {
                let placement = self.publish_placement(&mut sink).await;
                if placement
                    .as_ref()
                    .is_err_and(|error| error.not_expected_back)
                {
                    placement
                } else {
                    markers.and(placement)
                }
            };
            if let Err(error) = result {
                self.health
                    .bus_changes_connected
                    .store(false, Ordering::Relaxed);
                self.health
                    .bus_changes_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.health
                    .bus_changes_parked
                    .store(error.not_expected_back, Ordering::Relaxed);
                #[cfg(test)]
                self.failed.notify_one();
                failed_attempts += 1;
                if failed_attempts == 1 {
                    tracing::warn!(target: "bus_changes", error = %error.message, parked = error.not_expected_back, "change publisher unavailable (repeats are not logged)");
                }
                if error.not_expected_back {
                    wait_for_catalog(&mut daemon_catalog).await;
                    self.health
                        .bus_changes_parked
                        .store(false, Ordering::Relaxed);
                } else {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                continue;
            }
            self.health
                .bus_changes_connected
                .store(true, Ordering::Relaxed);
            if failed_attempts != 0 {
                tracing::info!(target: "bus_changes", failed_attempts, "change publisher recovered");
                failed_attempts = 0;
            }
            backoff = INITIAL_BACKOFF;
            // Publishing facts may have moved to a new connection after the
            // markers went out, so write them again there.
            let connection = sink.connection();
            if last
                .values()
                .any(|(written_on, _)| *written_on != connection)
            {
                continue;
            }
            #[cfg(test)]
            self.idle.notify_one();
            tokio::select! {
                _ = &mut commits => {},
                _ = &mut catalog => {},
                _ = &mut residence => {},
                _ = &mut epoch => {},
                // A new connection may face a bucket ck-bus re-provisioned empty,
                // so every key is written again rather than trusting what this
                // process last put.
                _ = sink.connection_changed() => last.clear(),
            }
        }
    }
}

pub(super) fn placement_body(fact: &PlacementFact) -> Result<Vec<u8>, String> {
    let body = serde_json::to_vec(fact).map_err(|e| e.to_string())?;
    if body.len() >= 4096 {
        return Err("placement fact must be under 4 KiB".into());
    }
    Ok(body)
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    if bytes.len() > 512 {
        return Err("change marker exceeds 512 bytes".into());
    }
    Ok(bytes)
}

async fn publish(
    sink: &mut impl Sink,
    last: &mut Written,
    values: Values,
    health: &HealthGauges,
) -> Result<(), Failure> {
    sink.ready().await?;
    loop {
        let connection = sink.connection();
        for (key, value) in &values {
            if last
                .get(key)
                .is_some_and(|(written_on, old)| *written_on == connection && old == value)
            {
                continue;
            }
            sink.put(key, value.clone()).await?;
            last.insert(*key, (sink.connection(), value.clone()));
            health.bus_changes_puts.fetch_add(1, Ordering::Relaxed);
        }
        // If a put moved to a new connection, write the earlier keys there too.
        if sink.connection() == connection {
            return Ok(());
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::fake_daemon::{DaemonCall, DaemonSnapshot, FakeDaemon, WireDaemon};
    use tokio::sync::mpsc;
    use tokio::time::{timeout, Instant};

    #[tokio::test]
    async fn bus_changes_snapshot_omits_role_markers_and_skips_foreign_stores() {
        let handler = ProjectsHandler::with_runtime("bus-role".into(), || 700);
        let worker = handler.bus_changes_worker();
        assert!(worker.snapshot().await.unwrap().is_none());

        let file = crate::sharing_baselines::StoreFile::new("bus-role");
        let store = file.open();
        store.observe_role_gen("connector_home", 13).unwrap();
        *handler.store.lock().unwrap() = Some(store.clone());
        let values = worker.snapshot().await.unwrap().unwrap();
        assert!(!values.contains_key("role.connector_home"));
        assert!(values.contains_key("registry"));
        assert!(values.contains_key("catalog.install"));

        store
            .check_store_origin(Some("first-machine"), 700)
            .unwrap();
        store
            .check_store_origin(Some("second-machine"), 700)
            .unwrap();
        assert!(store.is_foreign());
        assert!(worker.snapshot().await.unwrap().is_none());
        handler.store.lock().unwrap().take();
    }

    pub(crate) async fn disabled_ckbus(
        handler: &mut ProjectsHandler,
        dir: &std::path::Path,
    ) -> (FakeDaemon, WireDaemon, crate::log_client::SubcConnector) {
        let daemon = FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![])).with_ckbus_disabled();
        let path = dir.join("subc.json");
        let wire = WireDaemon::start(daemon.clone(), &path).await;
        let args = ["--subc".into(), path.into_os_string()];
        handler.provider_resolver = Arc::new(crate::sessions::SubcProviderResolver::from_args(
            args.clone(),
        ));
        handler.provider_resolver.resolve_provider("unused").await;
        timeout(Duration::from_secs(5), async {
            while !handler.provider_resolver.cache_health().watch_live {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        (
            daemon,
            wire,
            crate::log_client::SubcConnector::from_args(args),
        )
    }

    pub(crate) async fn assert_wire_catalog_wakes(handler: &ProjectsHandler, daemon: &FakeDaemon) {
        let mut catalog = handler.provider_resolver.catalog_changes();
        assert_eq!(*catalog.as_ref().unwrap().borrow(), Some(1));
        daemon.catalog_notice(Some(2));
        timeout(Duration::from_secs(5), wait_for_catalog(&mut catalog))
            .await
            .unwrap();
        assert_eq!(*catalog.unwrap().borrow(), Some(2));
        assert_eq!(
            daemon
                .calls()
                .iter()
                .filter(|call| matches!(call, DaemonCall::CatalogWatch))
                .count(),
            1
        );
    }

    pub(crate) struct RefusedCkbus(pub(crate) mpsc::UnboundedSender<Instant>);

    impl RefusedCkbus {
        pub(crate) fn attempt(&self) -> Error {
            self.0.send(Instant::now()).unwrap();
            Error::RouteRefused {
                code: subc_protocol::error_codes::TARGET_UNAVAILABLE.into(),
                expected_back: Some(false),
            }
        }
    }

    #[async_trait]
    impl Sink for RefusedCkbus {
        async fn ready(&mut self) -> Result<(), Failure> {
            Err(Failure::connect(self.attempt()))
        }

        async fn put(&mut self, _: &str, _: Vec<u8>) -> Result<(), Failure> {
            panic!("write requires working ck-bus")
        }

        async fn publish(&mut self, _: &str, _: Vec<u8>) -> Result<(), Failure> {
            Err(Failure::connect(self.attempt()))
        }

        async fn connection_changed(&mut self) {
            std::future::pending().await
        }
    }

    pub(crate) async fn assert_disabled_ckbus_schedule(
        daemon: &FakeDaemon,
        failed: &Notify,
        mut attempts: mpsc::UnboundedReceiver<Instant>,
    ) {
        let first = timeout(Duration::from_secs(5), attempts.recv())
            .await
            .unwrap()
            .unwrap();
        failed.notified().await;
        assert!(
            timeout(Duration::from_secs(600), attempts.recv())
                .await
                .is_err(),
            "ck-bus retried before the catalog changed"
        );

        let notice_at = Instant::now();
        assert_eq!(notice_at - first, Duration::from_secs(600));
        daemon.catalog_notice(Some(2));
        let second = timeout(Duration::from_millis(1), attempts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second, notice_at);
        failed.notified().await;

        let parked_at = Instant::now();
        assert!(
            timeout(Duration::from_millis(899_999), attempts.recv())
                .await
                .is_err(),
            "ck-bus retried before the 15-minute cap"
        );
        let third = timeout(Duration::from_millis(2), attempts.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(third - parked_at, Duration::from_secs(900));
        failed.notified().await;
        assert_eq!(attempts.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    }

    #[tokio::test]
    async fn bus_changes_wire_refusal_and_catalog_notice() {
        let (dir, _) = crate::tests::scratch_descriptor("bus-changes-wire-ckbus");
        let mut handler = ProjectsHandler::with_runtime("bus-changes".into(), || 7);
        let (daemon, _wire, connector) = disabled_ckbus(&mut handler, &dir).await;
        let mut sink = BusSink::new(connector, handler.health.local_bus.clone());
        // The bus client shares credentials by module id across the process.
        let failure = sink
            .client_for("entorhinal-wire-publisher")
            .await
            .err()
            .expect("expected route refusal");
        assert!(failure.not_expected_back, "{failure:?}");
        assert!(failure
            .message
            .contains(subc_protocol::error_codes::TARGET_UNAVAILABLE));
        assert!(handler.health.local_bus.outage().is_some());
        assert_wire_catalog_wakes(&handler, &daemon).await;
        handler.provider_resolver.stop().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn bus_changes_waits_for_catalog_when_ckbus_disabled() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("bus-changes-disabled-ckbus");
        let mut handler = ProjectsHandler::with_runtime("bus-changes".into(), || 7);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        let daemon = FakeDaemon::new(DaemonSnapshot::new(1, vec![], vec![]));
        handler.provider_resolver = Arc::new(daemon.clone());
        let (attempts_tx, attempts) = mpsc::unbounded_channel();
        let worker = handler.bus_changes_worker();
        let failed = worker.failed.clone();
        *handler.bus_changes_task.lock().unwrap() =
            Some(tokio::spawn(worker.run(RefusedCkbus(attempts_tx))));
        assert_disabled_ckbus_schedule(&daemon, &failed, attempts).await;
        let metrics = subc_client_rs::ModuleHandler::health(&handler)
            .await
            .metrics
            .unwrap();
        assert_eq!(metrics["busChangesParkedCkbusNotExpectedBack"], true);
        assert_eq!(metrics["busChangesFailures"], 3);
        handler.stop_bus_changes().await;
        handler.provider_resolver.stop().await;
        drop(handler);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[derive(Default)]
    struct Bus {
        bucket: BTreeMap<String, Vec<u8>>,
        facts: Vec<String>,
        down: bool,
        /// The bus came back with an empty bucket; the next call notices it.
        reconnected: bool,
        /// Replace the connection and its bucket during the next publish.
        replace_on_publish: bool,
    }

    /// Notices a new connection while working, as the real sink does, and
    /// never through `connection_changed`.
    struct ReconnectingSink {
        bus: Arc<Mutex<Bus>>,
        connection: u64,
    }

    #[async_trait]
    impl Sink for ReconnectingSink {
        async fn ready(&mut self) -> Result<(), Failure> {
            let mut bus = self.bus.lock().unwrap();
            if bus.down {
                return Err("bus unavailable".to_string().into());
            }
            if std::mem::take(&mut bus.reconnected) {
                self.connection += 1;
            }
            Ok(())
        }

        async fn put(&mut self, key: &str, value: Vec<u8>) -> Result<(), Failure> {
            self.ready().await?;
            self.bus.lock().unwrap().bucket.insert(key.into(), value);
            Ok(())
        }

        async fn publish(&mut self, fact_id: &str, _: Vec<u8>) -> Result<(), Failure> {
            let mut bus = self.bus.lock().unwrap();
            if std::mem::take(&mut bus.replace_on_publish) {
                bus.bucket.clear();
                self.connection += 1;
            }
            bus.facts.push(fact_id.into());
            Ok(())
        }

        async fn connection_changed(&mut self) {
            std::future::pending().await
        }

        fn connection(&self) -> u64 {
            self.connection
        }
    }

    fn insert_facts(store: &RegistryStore, first: i64, last: i64) {
        store
            .apply_entry("fixture", "{}", "test", None, |tx| {
                tx.execute(
                    "INSERT INTO placement_fact(fact_id,pos,project_id,effective_from_ms,recorded_at_ms)
                     WITH RECURSIVE n(i) AS (SELECT ?1 UNION ALL SELECT i+1 FROM n WHERE i<?2)
                     SELECT 'fact-'||i,i,'pj-P',10,10 FROM n",
                    [first, last],
                )
            })
            .unwrap();
    }

    #[tokio::test]
    async fn bus_changes_rewrites_an_empty_bucket_noticed_during_a_pass() {
        let wait = |what: &'static str, notify: Arc<Notify>| async move {
            timeout(Duration::from_secs(10), notify.notified())
                .await
                .unwrap_or_else(|_| panic!("publisher never {what}"));
        };
        let file = crate::sharing_baselines::StoreFile::new("bus-replaced-bucket");
        let store = file.open();
        let handler = ProjectsHandler::with_runtime("bus-replaced".into(), || 700);
        *handler.store.lock().unwrap() = Some(store.clone());
        let bus = Arc::new(Mutex::new(Bus::default()));
        let worker = handler.bus_changes_worker();
        let (idle, failed) = (worker.idle.clone(), worker.failed.clone());
        *handler.bus_changes_task.lock().unwrap() =
            Some(tokio::spawn(worker.run(ReconnectingSink {
                bus: bus.clone(),
                connection: 0,
            })));
        wait("published", idle.clone()).await;
        let keys = || {
            bus.lock()
                .unwrap()
                .bucket
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        let all = keys();
        assert!(all.len() > 5, "{all:?}");

        // A commit during an outage starts a pass that fails. The retry then
        // meets the new connection itself, so the worker isn't told about it.
        bus.lock().unwrap().down = true;
        handler.commits.notify_waiters();
        wait("failed", failed).await;
        {
            let mut bus = bus.lock().unwrap();
            bus.bucket.clear();
            bus.reconnected = true;
            bus.down = false;
        }
        wait("recovered", idle.clone()).await;
        assert_eq!(keys(), all, "markers missing after the outage");

        // The same when publishing a fact is what meets the new connection.
        bus.lock().unwrap().replace_on_publish = true;
        insert_facts(&store, 1, 1);
        handler.commits.notify_waiters();
        wait("published the fact", idle).await;
        assert_eq!(bus.lock().unwrap().facts, ["fact-1"]);
        assert_eq!(keys(), all, "markers missing after the fact");
        handler.stop_bus_changes().await;
    }

    #[tokio::test]
    async fn bus_changes_placement_backlog_is_read_in_pages() {
        const FACTS: i64 = 200;
        let file = crate::sharing_baselines::StoreFile::new("bus-placement-pages");
        let store = file.open();
        insert_facts(&store, 1, FACTS);
        let handler = ProjectsHandler::with_runtime("bus-pages".into(), || 700);
        *handler.store.lock().unwrap() = Some(store.clone());
        let worker = handler.bus_changes_worker();
        let bus = Arc::new(Mutex::new(Bus::default()));
        let mut sink = ReconnectingSink {
            bus: bus.clone(),
            connection: 0,
        };
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = reads.clone();
        store.set_read_hook(Some(Arc::new(move || {
            count.fetch_add(1, Ordering::Relaxed);
        })));
        worker.publish_placement(&mut sink).await.unwrap();
        store.set_read_hook(None);

        let expected: Vec<_> = (1..=FACTS).map(|pos| format!("fact-{pos}")).collect();
        assert_eq!(bus.lock().unwrap().facts, expected);
        // Two counts and one read per page, plus the empty page that ends the
        // drain.
        let pages = 200usize.div_ceil(FACT_PAGE);
        assert_eq!(reads.load(Ordering::Relaxed), 2 + pages + 1);
        let gauges = &handler.health;
        assert_eq!(
            gauges.placement_facts_published.load(Ordering::Relaxed),
            200
        );
        assert_eq!(
            gauges.placement_facts_unpublished.load(Ordering::Relaxed),
            0
        );
        handler.bus_changes_sql.wait().await;
    }

    #[test]
    fn bus_changes_placement_body_bounded() {
        let fact = PlacementFact {
            fact_id: "x".repeat(4096),
            supersedes: None,
            project_id: "project".into(),
            workspace_id: None,
            effective_from_ms: 0,
            recorded_at_ms: 0,
        };
        assert!(placement_body(&fact).is_err());
    }

    #[test]
    fn bus_changes_marker_bytes_are_ordered_and_bounded() {
        assert_eq!(
            encode(&Generation {
                generation: 9,
                incarnation: "abc"
            })
            .unwrap(),
            br#"{"generation":9,"incarnation":"abc"}"#
        );
        assert_eq!(
            encode(&Token { token: "u1:abc" }).unwrap(),
            br#"{"token":"u1:abc"}"#
        );
        assert_eq!(
            encode(&Catalog { generation: 7 }).unwrap(),
            br#"{"generation":7}"#
        );
        for value in [
            encode(&Generation {
                generation: i64::MAX,
                incarnation: &"f".repeat(32),
            })
            .unwrap(),
            encode(&Token {
                token: &format!("u1:{}", "f".repeat(64)),
            })
            .unwrap(),
            encode(&Catalog {
                generation: u64::MAX,
            })
            .unwrap(),
        ] {
            assert!(value.len() < 512);
        }
        assert!(encode(&Token {
            token: &"x".repeat(512)
        })
        .is_err());
    }
}
