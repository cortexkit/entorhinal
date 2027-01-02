//! Bounded process-local subscriptions. SQLite is used only for short snapshots;
//! neither waiting nor transport backpressure owns a store or history lock.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use async_trait::async_trait;
use entorhinal_core::{move_store::MoveKind, SessionChanges};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{HandlerOutcome, RequestCtx};
use tokio::sync::{broadcast, Notify, Semaphore};
use tokio::time::Instant;

use crate::{archive_ops, HandlerError, ProjectsHandler, RouteKey, WireRequest};

pub(crate) const IDENTITY: &str = "agent.fleet_identity_watch";
pub(crate) const WHERE: &str = "agent.where_watch";
pub(crate) const ARCHIVE: &str = "agent.archive_watch";
pub(crate) const RESTORE: &str = "agent.restore_watch";
pub(crate) const CATALOG: &str = "catalog.status_watch";
pub(crate) const CATALOG_INSTALLED: &str = "catalog.installed_watch";
pub(crate) const PROJECT_COMPUTERS: &str = "project.computers_watch";
pub(crate) const COMPUTER_STATE: &str = "computer.state_watch";
pub(crate) const SESSIONS: &str = "agent.sessions_watch";
const NOTICE_LIMIT: usize = 192 * 1024;
const HISTORY_LIMIT: usize = 256;
/// Watches one route may hold open. Each holds one daemon request slot on its
/// route, so this stays well under the daemon's per-route in-flight limit, and
/// one caller (an app with many chats open, a phone) cannot crowd out others.
const WATCHES_PER_ROUTE: usize = 16;
/// Watches open across all routes. Each costs one task and a small history
/// cursor, so the bound is about runaway callers, not memory.
const WATCHES_TOTAL: usize = 64;
const QUIET: Duration = Duration::from_millis(200);
const CEILING: Duration = Duration::from_secs(1);

#[derive(Default)]
struct CatalogHistory {
    generation: u64,
    statuses: BTreeMap<(String, String), Value>,
    batches: VecDeque<(u64, BTreeSet<(String, String)>)>,
}

pub(crate) struct Watches {
    catalog_install_revision: std::sync::atomic::AtomicI64,
    slots: Semaphore,
    per_route: Mutex<BTreeMap<RouteKey, usize>>,
    where_seq: AtomicU64,
    changed: Notify,
    catalog: Mutex<CatalogHistory>,
    catalog_changed: Notify,
    pub(crate) installed_changed: Notify,
    sessions_changed: broadcast::Sender<Arc<SessionChanges>>,
    pub(crate) current_sessions: crate::current_sessions::State,
    /// The fleet at the newest journal generation any identity watch asked
    /// for, shared by every identity watch. The lock is held across a build,
    /// so watches woken by one commit wait for a single build.
    fleet: tokio::sync::Mutex<Option<Arc<SharedFleet>>>,
    #[cfg(test)]
    pub(crate) fleet_builds: std::sync::atomic::AtomicUsize,
    /// Inventory snapshots built by `catalog.installed` watches.
    #[cfg(test)]
    pub(crate) installed_builds: std::sync::atomic::AtomicUsize,
}

/// One fleet reply and its rows by agent id, built once for a journal
/// generation of this process's incarnation and never changed after.
pub(crate) struct SharedFleet {
    generation: i64,
    fleet: Value,
    rows: BTreeMap<String, Value>,
}

impl SharedFleet {
    fn new(fleet: Value) -> Self {
        Self {
            generation: fleet["generation"].as_i64().expect("fleet generation"),
            rows: fleet_rows(&fleet),
            fleet,
        }
    }
}

impl Default for Watches {
    fn default() -> Self {
        Self {
            slots: Semaphore::new(WATCHES_TOTAL),
            per_route: Mutex::default(),
            where_seq: AtomicU64::new(0),
            changed: Notify::new(),
            catalog: Mutex::default(),
            catalog_changed: Notify::new(),
            installed_changed: Notify::new(),
            catalog_install_revision: Default::default(),
            sessions_changed: broadcast::channel(HISTORY_LIMIT).0,
            current_sessions: Default::default(),
            fleet: tokio::sync::Mutex::new(None),
            #[cfg(test)]
            fleet_builds: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            installed_builds: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl Watches {
    pub(crate) fn catalog_generation(&self) -> u64 {
        self.catalog.lock().unwrap().generation
    }

    pub(crate) fn catalog_changed(&self) -> &Notify {
        &self.catalog_changed
    }

    pub(crate) fn observe_catalog_install_revision(&self, revision: i64) {
        if self
            .catalog_install_revision
            .swap(revision, Ordering::AcqRel)
            != revision
        {
            self.catalog_changed.notify_waiters();
            self.installed_changed.notify_waiters();
        }
    }

    /// Called with committed snapshots, after the blocking SQL job has released
    /// every store handle. Transport emission happens only in the watch task.
    pub(crate) fn observe_catalog(&self, statuses: BTreeMap<(String, String), Value>) {
        let mut history = self.catalog.lock().unwrap();
        let changes = statuses
            .keys()
            .chain(history.statuses.keys())
            .filter(|key| statuses.get(*key) != history.statuses.get(*key))
            .cloned()
            .collect::<BTreeSet<_>>();
        history.statuses = statuses;
        if changes.is_empty() {
            return;
        }
        history.generation += 1;
        let generation = history.generation;
        history.batches.push_back((generation, changes));
        if history.batches.len() > HISTORY_LIMIT {
            history.batches.pop_front();
        }
        drop(history);
        self.catalog_changed.notify_waiters();
    }
    pub(crate) fn resync_all(&self) {
        self.where_seq.fetch_add(1, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub(crate) fn where_seq(&self) -> u64 {
        self.where_seq.load(Ordering::Acquire)
    }

    pub(crate) fn where_changed(&self) -> &Notify {
        &self.changed
    }

    #[cfg(test)]
    pub(crate) fn where_resync_event(&self) -> &Notify {
        &self.changed
    }
}

#[async_trait]
pub(super) trait WatchTransport: Sync {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError>;
    async fn ended(&self);
}

#[async_trait]
impl WatchTransport for RequestCtx {
    async fn emit(&self, body: Vec<u8>) -> Result<(), HandlerError> {
        RequestCtx::emit(self, body)
            .await
            .map_err(|error| HandlerError::new("stream_closed", error.to_string()))
    }

    async fn ended(&self) {
        self.cancelled().await;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IdentityRequest {
    // Like fleet_identity, malformed opaque tokens are cache misses.
    token: Option<Value>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    incarnation: String,
    seq: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WhereRequest {
    #[serde(rename = "agentIds")]
    agent_ids: Option<Vec<String>>,
    cursor: Option<Cursor>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionsRequest {
    agent_id: String,
    #[serde(default)]
    open: bool,
}

struct Slot<'a>(&'a crate::HealthGauges);
impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.watches_open.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One route's share of the watch limit, returned when the watch ends.
struct RouteSlot<'a> {
    watches: &'a Watches,
    key: RouteKey,
}

impl Watches {
    fn take_route_slot(&self, key: RouteKey) -> Option<RouteSlot<'_>> {
        let mut held = self.per_route.lock().unwrap_or_else(|e| e.into_inner());
        let count = held.entry(key).or_default();
        if *count >= WATCHES_PER_ROUTE {
            return None;
        }
        *count += 1;
        Some(RouteSlot { watches: self, key })
    }
}

impl Drop for RouteSlot<'_> {
    fn drop(&mut self) {
        let mut held = self
            .watches
            .per_route
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(count) = held.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.key);
            }
        }
    }
}

pub(super) fn is_watch(method: &str) -> bool {
    matches!(
        method,
        IDENTITY
            | WHERE
            | ARCHIVE
            | RESTORE
            | CATALOG
            | CATALOG_INSTALLED
            | PROJECT_COMPUTERS
            | COMPUTER_STATE
            | crate::project_folder::WATCH
            | SESSIONS
            | crate::current_sessions::WATCH
            | crate::role_leases::WATCH
            | crate::mail_assignments::WATCH
            | crate::hub_recovery::WATCH
    )
}

fn decode<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params)
        .map_err(|error| HandlerError::new("invalid_request", error.to_string()))
}

impl ProjectsHandler {
    /// One termination point for cancellation, module drain and route drain.
    /// Returning Streamed lets the SDK send StreamEnd, never a dropped Response.
    pub(super) async fn serve_watch(
        &self,
        transport: &impl WatchTransport,
        body: &[u8],
        key: RouteKey,
    ) -> HandlerOutcome {
        let result = async {
            let request: WireRequest =
                decode(serde_json::from_slice(body).map_err(crate::invalid_params)?)?;
            let admission = self.admit(&request.method, key)?;
            if *self.draining.borrow() {
                return Err(HandlerError::new(
                    "module_draining",
                    "module is stopping; retry interrupted work after restart",
                ));
            }
            if request.method == crate::role_leases::WATCH {
                let role = self.open_role_lease_watch(request.params, key).await?;
                let mut draining = self.draining.subscribe();
                let end =
                    std::sync::Arc::new(std::sync::Mutex::new(crate::role_leases::WatchEnd::Other));
                let lease = self.serve_role_lease_with_end(transport, role, key, end.clone());
                tokio::pin!(lease);
                return tokio::select! {
                    biased;
                    _ = transport.ended() => {
                        *end.lock().unwrap() = crate::role_leases::WatchEnd::CallerClosed;
                        Ok(())
                    },
                    _ = draining.wait_for(|stopping| *stopping) => {
                        *end.lock().unwrap() = crate::role_leases::WatchEnd::ModuleDraining;
                        Ok(())
                    },
                    result = &mut lease => result,
                };
            }
            // Validate before consuming a slot, with exactly the existing read
            // contracts: no ambient fields and the same where_many id checks.
            let catalog = request.method == CATALOG;
            let installed = request.method == CATALOG_INSTALLED;
            let computers = request.method == PROJECT_COMPUTERS;
            let computer_state = request.method == COMPUTER_STATE;
            let folders = request.method == crate::project_folder::WATCH;
            let current_sessions = request.method == crate::current_sessions::WATCH;
            let recovery = request.method == crate::hub_recovery::WATCH;
            if recovery
                && !request
                    .params
                    .as_object()
                    .is_some_and(serde_json::Map::is_empty)
            {
                return Err(crate::hub_recovery::invalid_params());
            }
            let mail = (request.method == crate::mail_assignments::WATCH)
                .then(|| crate::mail_assignments::watch_agent(request.params.clone()))
                .transpose()?;
            if installed || computers || computer_state || folders || current_sessions {
                crate::catalog_installed::expect_empty(&request.method, request.params.clone())?;
            }
            let identity = if request.method == IDENTITY || catalog {
                Some(decode::<IdentityRequest>(request.params.clone())?)
            } else {
                None
            };
            let whereabouts = if request.method == WHERE {
                let request: WhereRequest = decode(request.params.clone())?;
                if let Some(ids) = &request.agent_ids {
                    crate::claims::validate_where_ids(ids)?;
                }
                Some(request)
            } else {
                None
            };
            let cut = match request.method.as_str() {
                ARCHIVE | RESTORE => Some((
                    decode::<archive_ops::StatusRequest>(request.params.clone())?,
                    if request.method == ARCHIVE {
                        MoveKind::Archive
                    } else {
                        MoveKind::Restore
                    },
                )),
                _ => None,
            };
            let sessions = if request.method == SESSIONS {
                Some(decode::<SessionsRequest>(request.params)?)
            } else {
                None
            };
            // Take both slots before any store read, so a refused watch costs
            // no SQL.
            let _route_slot = self.watches.take_route_slot(key).ok_or_else(|| {
                // Published in fleet-watch-v1's watch-capacity sample.
                HandlerError::new(
                    "watch_capacity",
                    format!("at most {WATCHES_PER_ROUTE} watches may be open"),
                )
            })?;
            let _permit = self.watches.slots.try_acquire().map_err(|_| {
                HandlerError::new(
                    "watch_capacity",
                    format!("at most {WATCHES_TOTAL} watches may be open on this machine"),
                )
            })?;
            self.health.watches_open.fetch_add(1, Ordering::Relaxed);
            let _slot = Slot(&self.health);
            let sessions = match sessions {
                Some(request) => {
                    let watches = Arc::downgrade(&self.watches);
                    self.with_agent_store(|store| {
                        store.set_session_change_listener(Arc::new(move |keys| {
                            if let Some(watches) = watches.upgrade() {
                                let _ = watches.sessions_changed.send(Arc::new(keys));
                            }
                        }));
                        Ok(())
                    })?;
                    // Subscribe before the snapshot so a concurrent commit is either
                    // already visible there or queued for the next notice.
                    let receiver = self.watches.sessions_changed.subscribe();
                    let initial = self.sessions_resync(&request).await?;
                    Some((request, receiver, initial))
                }
                None => None,
            };
            if whereabouts.is_some() || cut.is_some() {
                let watches = Arc::downgrade(&self.watches);
                self.with_agent_store(|store| {
                    store.set_where_change_listener(Arc::new(move || {
                        if let Some(watches) = watches.upgrade() {
                            watches.resync_all();
                        }
                    }));
                    Ok(())
                })?;
            }
            let mut draining = self.draining.subscribe();
            tokio::select! {
                biased;
                _ = transport.ended() => Ok(()),
                _ = draining.wait_for(|stopping| *stopping) => Ok(()),
                _ = admission.disconnected.cancelled(), if recovery => Ok(()),
                result = async {
                    if let Some(request) = identity {
                        if catalog { self.catalog_status_watch(transport,request).await }
                        else { self.identity_watch(transport, request).await }
                    } else if let Some(request) = whereabouts {
                        self.where_watch(transport, request).await
                    } else if installed {
                        self.catalog_installed_watch(transport).await
                    } else if computers {
                        self.project_computers_watch(transport).await
                    } else if computer_state {
                        self.computer_state_watch(transport).await
                    } else if let Some(agent) = mail {
                        self.mail_assignments_watch(transport, agent).await
                    } else if folders {
                        self.project_folder_watch(transport).await
                    } else if current_sessions {
                        self.current_sessions_watch(transport).await
                    } else if let Some((request, receiver, initial)) = sessions {
                        self.sessions_watch(transport, request, receiver, initial).await
                    } else if let Some((request, kind)) = cut {
                        self.archive_watch(transport, request, kind).await
                    } else if recovery {
                        self.permission_recovery_watch(transport).await
                    } else {
                        Err(HandlerError::new("unknown_method", "not a watch operation"))
                    }
                } => result,
            }
        }
        .await;
        match result {
            Ok(()) => HandlerOutcome::Streamed,
            Err(error) => error.into_outcome(),
        }
    }

    async fn permission_recovery_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let sql = self.served_hub_sql();
        let wake = sql.recovery_changed();
        let mut last = None;
        loop {
            let changed = wake.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let snapshot = crate::hub_recovery::snapshot(
                &sql,
                Instant::now() + crate::catch_up::READ_DEADLINE,
            )
            .await
            .map_err(|_| crate::hub_recovery::not_ready())?;
            if last != Some(snapshot.revision) {
                let notice = json!({"revision":snapshot.revision.to_string()});
                self.notice(transport, notice.clone(), notice).await?;
                last = Some(snapshot.revision);
            }
            changed.await;
            debounce(wake).await;
        }
    }

    /// Stream changed snapshots, not a history. A fast transition such as
    /// `cancelling` can be coalesced, but a committed terminal state persists
    /// and is sent even to a watcher that opens after the cut has finished.
    async fn archive_watch(
        &self,
        transport: &impl WatchTransport,
        request: archive_ops::StatusRequest,
        kind: MoveKind,
    ) -> Result<(), HandlerError> {
        let method = match kind {
            MoveKind::Archive => ARCHIVE,
            MoveKind::Restore => RESTORE,
        };
        let mut previous = None;
        loop {
            // Register before reading, so a commit is either in the snapshot
            // or prompts the next read, even while the transport is blocked.
            let changed = self.watches.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let cut = request.cut_id.clone();
            let status = self
                .read_blocking(method, move |store| {
                    archive_ops::read_status(store, kind, &cut)
                })
                .await?;
            if previous.as_ref() != Some(&status) {
                let body = serde_json::to_vec(&status).map_err(crate::invalid_params)?;
                transport.emit(body).await?;
                self.health.watch_notices.fetch_add(1, Ordering::Relaxed);
                if matches!(status["state"]["kind"].as_str(), Some("done" | "failed")) {
                    return Ok(());
                }
                previous = Some(status);
            }
            changed.await;
        }
    }

    pub(super) async fn notice(
        &self,
        transport: &impl WatchTransport,
        changes: Value,
        resync: Value,
    ) -> Result<(), HandlerError> {
        let mut body = serde_json::to_vec(&changes).map_err(crate::invalid_params)?;
        let resynced = body.len() > NOTICE_LIMIT || changes["kind"] == "resync";
        if body.len() > NOTICE_LIMIT {
            body = serde_json::to_vec(&resync).map_err(crate::invalid_params)?;
        }
        transport.emit(body).await?;
        self.health.watch_notices.fetch_add(1, Ordering::Relaxed);
        if resynced {
            self.health.watch_resyncs.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn catalog_status_watch(
        &self,
        transport: &impl WatchTransport,
        request: IdentityRequest,
    ) -> Result<(), HandlerError> {
        let notified = self.watches.catalog_changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut since = request
            .token
            .as_ref()
            .and_then(Value::as_str)
            .and_then(|token| {
                let (incarnation, generation) = token.rsplit_once(':')?;
                let generation = generation.parse::<u64>().ok()?;
                (incarnation == self.incarnation && token == format!("{incarnation}:{generation}"))
                    .then_some(generation)
            });
        loop {
            let (generation, changes) = {
                let history = self.watches.catalog.lock().unwrap();
                let changes = since
                    .filter(|seq| {
                        *seq <= history.generation
                            && history
                                .batches
                                .front()
                                .is_none_or(|(first, _)| *seq >= first - 1)
                    })
                    .map(|seq| {
                        history
                            .batches
                            .iter()
                            .filter(|(generation, _)| *generation > seq)
                            .flat_map(|(_, keys)| keys.iter().cloned())
                            .collect::<BTreeSet<_>>()
                    });
                (history.generation, changes)
            };
            let token = format!("{}:{generation}", self.incarnation);
            let resync = json!({"kind":"resync","token":token});
            match changes {
                None => self.notice(transport, resync.clone(), resync).await?,
                Some(changes) if !changes.is_empty() => {
                    let changes = changes
                        .into_iter()
                        .map(|(name, version)| json!({"name":name,"version":version}))
                        .collect::<Vec<_>>();
                    self.notice(transport,json!({"kind":"changes","token":token,"generation":generation,"changes":changes}),resync).await?;
                }
                Some(_) => {}
            }
            since = Some(generation);
            #[cfg(test)]
            self.health.watch_waiting.notify_waiters();
            (&mut notified).await;
            notified.set(self.watches.catalog_changed.notified());
            notified.as_mut().enable();
        }
    }

    async fn identity_watch(
        &self,
        transport: &impl WatchTransport,
        request: IdentityRequest,
    ) -> Result<(), HandlerError> {
        let notified = self.commits.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut rest_revision = self.health.fence.rest_revision();
        let since = request
            .token
            .as_ref()
            .and_then(Value::as_str)
            .and_then(|token| {
                let (incarnation, generation) = token.rsplit_once(':')?;
                let generation = generation.parse::<i64>().ok()?;
                (incarnation == self.incarnation && token == format!("{incarnation}:{generation}"))
                    .then_some(generation)
            });
        let (mut previous, resume) = match since {
            None => (self.shared_fleet().await?, None),
            // Resuming needs the journal range read in the same snapshot as
            // the fleet, so this one is built for this watch alone.
            Some(since) => {
                let incarnation = self.incarnation.clone();
                let snapshot = self
                    .read_blocking(IDENTITY, move |store| {
                        store
                            .agent_fleet_watch_snapshot(&incarnation, Some(since))
                            .map_err(HandlerError::from)
                    })
                    .await?;
                (Arc::new(SharedFleet::new(snapshot.fleet)), snapshot.resume)
            }
        };
        let resync = identity_resync(&previous.fleet);
        match resume {
            None => self.notice(transport, resync.clone(), resync).await?,
            Some(changed) if !changed.is_empty() => {
                let agents = changed
                    .iter()
                    .filter_map(|(id, version)| {
                        previous.rows.get(id).cloned().map(|mut row| {
                            row["version"] = json!(version);
                            row
                        })
                    })
                    .collect::<Vec<_>>();
                let removed = changed
                    .iter()
                    .filter(|(id, _)| !previous.rows.contains_key(*id))
                    .map(|(id, version)| json!({"agentId":id,"version":version}))
                    .collect::<Vec<_>>();
                self.notice(
                    transport,
                    identity_changes(&previous.fleet, agents, removed),
                    resync,
                )
                .await?;
            }
            Some(_) => {}
        }
        loop {
            #[cfg(test)]
            self.health.watch_waiting.notify_waiters();
            (&mut notified).await;
            notified.set(self.commits.notified());
            notified.as_mut().enable();
            debounce(&self.commits).await;
            let current = self.shared_fleet().await?;
            let rest_now = self.health.fence.rest_revision();
            if rest_revision != rest_now {
                rest_revision = rest_now;
                let resync = identity_resync(&current.fleet);
                self.notice(transport, resync.clone(), resync).await?;
                previous = current;
                continue;
            }
            let generation = &current.fleet["generation"];
            let agents = current
                .rows
                .iter()
                .filter(|(id, row)| previous.rows.get(*id) != Some(*row))
                .map(|(_, row)| {
                    let mut row = row.clone();
                    row["version"] = generation.clone();
                    row
                })
                .collect::<Vec<_>>();
            let removed = previous
                .rows
                .keys()
                .filter(|id| !current.rows.contains_key(*id))
                .map(|id| json!({"agentId":id,"version":generation}))
                .collect::<Vec<_>>();
            if !agents.is_empty() || !removed.is_empty() {
                self.notice(
                    transport,
                    identity_changes(&current.fleet, agents, removed),
                    identity_resync(&current.fleet),
                )
                .await?;
                previous = current;
            }
        }
    }

    /// The fleet at the current journal generation, built at most once per
    /// generation and shared by every identity watch. Each watch still keeps
    /// its own previous fleet, diff and notices.
    async fn shared_fleet(&self) -> Result<Arc<SharedFleet>, HandlerError> {
        let mut cached = self.watches.fleet.lock().await;
        let generation = self
            .read_blocking(IDENTITY, |store| {
                store.generation().map_err(HandlerError::from)
            })
            .await?;
        if let Some(fleet) = cached.as_ref().filter(|f| f.generation == generation) {
            return Ok(fleet.clone());
        }
        let incarnation = self.incarnation.clone();
        let snapshot = self
            .read_blocking(IDENTITY, move |store| {
                store
                    .agent_fleet_watch_snapshot(&incarnation, None)
                    .map_err(HandlerError::from)
            })
            .await?;
        #[cfg(test)]
        self.watches
            .fleet_builds
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let fleet = Arc::new(SharedFleet::new(snapshot.fleet));
        *cached = Some(fleet.clone());
        Ok(fleet)
    }

    async fn where_watch(
        &self,
        transport: &impl WatchTransport,
        request: WhereRequest,
    ) -> Result<(), HandlerError> {
        let notified = self.watches.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut cursor = request.cursor;
        loop {
            let seq = self.watches.where_seq.load(Ordering::Acquire);
            let current = cursor
                .as_ref()
                .is_some_and(|cursor| cursor.incarnation == self.incarnation && cursor.seq == seq);
            if !current {
                let resync =
                    json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
                self.notice(transport, resync.clone(), resync).await?;
            }
            cursor = Some(Cursor {
                incarnation: self.incarnation.clone(),
                seq,
            });
            #[cfg(test)]
            self.health.watch_waiting.notify_waiters();
            (&mut notified).await;
            notified.set(self.watches.changed.notified());
            notified.as_mut().enable();
            debounce(&self.watches.changed).await;
        }
    }

    async fn catalog_installed_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let mut previous = None;
        let mut seq = 0;
        loop {
            let commits = self.commits.notified();
            let installed = self.watches.installed_changed.notified();
            let membership = self.watches.changed.notified();
            tokio::pin!(commits, installed, membership);
            // Register before the snapshot so a commit during the read or
            // transport emission is checked on the next pass.
            commits.as_mut().enable();
            installed.as_mut().enable();
            membership.as_mut().enable();
            #[cfg(test)]
            self.watches
                .installed_builds
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let current = self
                .catalog_installed_snapshot(tokio::time::Instant::now())
                .await?;
            if previous.as_ref() != Some(&current) {
                let resync =
                    json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
                self.notice(transport, resync.clone(), resync).await?;
                seq += 1;
                previous = Some(current);
            }
            #[cfg(test)]
            self.health.watch_waiting.notify_waiters();
            tokio::select! { _ = commits => {}, _ = installed => {}, _ = membership => {} }
            // One write wakes several of these signals, and a busy fleet
            // writes several times a second. Rebuild once per burst, as the
            // other watches do; the next snapshot covers every change since.
            debounce_any(&[
                &self.commits,
                &self.watches.installed_changed,
                &self.watches.changed,
            ])
            .await;
        }
    }

    async fn project_computers_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let mut seq = 0;
        loop {
            let changed = self.commits.notified();
            tokio::pin!(changed);
            // A commit while the transport is blocked must prompt another
            // notice. The next notice covers all changes during the debounce.
            changed.as_mut().enable();
            let resync =
                json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
            self.notice(transport, resync.clone(), resync).await?;
            seq += 1;
            changed.await;
            debounce(&self.commits).await;
        }
    }

    async fn computer_state_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let reconcile_changed = Arc::new(Notify::new());
        let wake = reconcile_changed.clone();
        let listener: Arc<dyn Fn() + Send + Sync> = Arc::new(move || wake.notify_waiters());
        let fence_changed = &self.health.fence.changed;
        let sql = self.served_hub_sql();
        let mut previous: Option<(String, String)> = None;
        let mut seq = 0;
        loop {
            let reconcile = reconcile_changed.notified();
            let fence = fence_changed.notified();
            tokio::pin!(reconcile, fence);
            // A transition during the read or a blocked send must trigger
            // another read even if the watch has not started waiting yet.
            reconcile.as_mut().enable();
            fence.as_mut().enable();
            let wake = listener.clone();
            let reconcile_token = sql
                .run(
                    Instant::now() + crate::catch_up::READ_DEADLINE,
                    COMPUTER_STATE,
                    move |store| {
                        store.listen_for_reconcile_changes(&wake);
                        Ok(store.hub_reconcile_token()?)
                    },
                )
                .await?;
            let rest_token = self.health.fence.rest_token(&self.incarnation);
            let mut changed = Vec::with_capacity(2);
            if previous
                .as_ref()
                .is_none_or(|(token, _)| *token != reconcile_token)
            {
                changed.push("reconcile");
            }
            if previous
                .as_ref()
                .is_none_or(|(_, token)| *token != rest_token)
            {
                changed.push("rest");
            }
            if !changed.is_empty() {
                let notice = json!({"kind":"changed","changed":changed,"cursor":{"incarnation":self.incarnation,"seq":seq}});
                self.notice(transport, notice.clone(), notice).await?;
                seq += 1;
            }
            previous = Some((reconcile_token, rest_token));
            tokio::select! { _ = reconcile => {}, _ = fence => {} }
            debounce_any(&[&reconcile_changed, fence_changed]).await;
        }
    }

    async fn mail_assignments_watch(
        &self,
        transport: &impl WatchTransport,
        agent: Option<String>,
    ) -> Result<(), HandlerError> {
        let mut seq = 0u64;
        loop {
            let changed = self.commits.notified();
            let reread = self.mail.reread.notified();
            tokio::pin!(changed, reread);
            changed.as_mut().enable();
            reread.as_mut().enable();
            let mut notice =
                json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
            match &agent {
                Some(agent) => notice["agent_id"] = json!(agent),
                // Alfonso 0.6.0 reads this watch's notices like a reply and
                // ignores one that isn't in the same envelope.
                None => notice = json!({"result":notice}),
            }
            self.notice(transport, notice.clone(), notice).await?;
            seq = seq.saturating_add(1);
            tokio::select! { _ = changed => {}, _ = reread => {} }
            debounce(&self.commits).await;
        }
    }

    async fn project_folder_watch(
        &self,
        transport: &impl WatchTransport,
    ) -> Result<(), HandlerError> {
        let mut changes = self.project_folders.subscribe();
        let mut seq = 0;
        loop {
            changes.borrow_and_update();
            let resync =
                json!({"kind":"resync","cursor":{"incarnation":self.incarnation,"seq":seq}});
            self.notice(transport, resync.clone(), resync).await?;
            seq += 1;
            if changes.changed().await.is_err() {
                return Ok(());
            }
        }
    }

    async fn sessions_resync(&self, request: &SessionsRequest) -> Result<Value, HandlerError> {
        let (agent_id, open) = (request.agent_id.clone(), request.open);
        let page = self
            .read_blocking(SESSIONS, move |store| {
                store
                    .agent_sessions_filtered(
                        &agent_id,
                        None,
                        crate::sessions::SESSIONS_LIMIT_DEFAULT,
                        open,
                    )
                    .map_err(HandlerError::from)
            })
            .await?;
        Ok(if page.next.is_some() {
            json!({"kind":"resync","truncated":true})
        } else {
            json!({"kind":"resync","sessions":self.session_rows(page.sessions)})
        })
    }

    async fn sessions_watch(
        &self,
        transport: &impl WatchTransport,
        request: SessionsRequest,
        mut receiver: broadcast::Receiver<Arc<SessionChanges>>,
        initial: Value,
    ) -> Result<(), HandlerError> {
        let truncated = json!({"kind":"resync","truncated":true});
        let fence_changed = self.health.fence.changed.notified();
        tokio::pin!(fence_changed);
        fence_changed.as_mut().enable();
        let mut rest_revision = self.health.fence.rest_revision();
        self.notice(transport, initial, truncated.clone()).await?;
        loop {
            let mut keys = BTreeSet::new();
            let mut resync = false;
            while keys.is_empty() && !resync {
                #[cfg(test)]
                self.health.watch_waiting.notify_waiters();
                tokio::select! {
                    batch = receiver.recv() => { session_keys(batch, &request.agent_id, &mut keys, &mut resync)?; }
                    _ = &mut fence_changed => {
                        fence_changed.set(self.health.fence.changed.notified());
                        fence_changed.as_mut().enable();
                        let revision = self.health.fence.rest_revision();
                        resync = rest_revision != revision;
                        rest_revision = revision;
                    }
                }
            }
            let ceiling = tokio::time::sleep(CEILING);
            let quiet = tokio::time::sleep(QUIET);
            tokio::pin!(ceiling, quiet);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut ceiling => break,
                    _ = &mut quiet => break,
                    batch = receiver.recv() => {
                        if session_keys(batch, &request.agent_id, &mut keys, &mut resync)? {
                            quiet.as_mut().reset(tokio::time::Instant::now() + QUIET);
                        }
                    }
                }
            }
            if resync {
                self.notice(
                    transport,
                    self.sessions_resync(&request).await?,
                    truncated.clone(),
                )
                .await?;
                continue;
            }
            let keys = keys.into_iter().collect::<Vec<_>>();
            let (agent_id, open, changed) = (request.agent_id.clone(), request.open, keys.clone());
            let rows = self
                .read_blocking(SESSIONS, move |store| {
                    store
                        .changed_agent_sessions(&agent_id, &changed, open)
                        .map_err(|error| {
                            HandlerError::from(entorhinal_core::agent::AgentMutationError::from(
                                error,
                            ))
                        })
                })
                .await?;
            let present = rows
                .iter()
                .filter_map(|row| Some((row.harness.clone()?, row.session.clone()?)))
                .collect::<BTreeSet<_>>();
            let removed = keys
                .into_iter()
                .filter(|key| !present.contains(key))
                .map(|(harness, session)| json!({"harness":harness,"session":session}))
                .collect::<Vec<_>>();
            self.notice(
                transport,
                json!({"kind":"changes","sessions":self.session_rows(rows),"removed":removed}),
                truncated.clone(),
            )
            .await?;
        }
    }
}

fn session_keys(
    batch: Result<Arc<SessionChanges>, broadcast::error::RecvError>,
    agent: &str,
    keys: &mut BTreeSet<(String, String)>,
    resync: &mut bool,
) -> Result<bool, HandlerError> {
    match batch {
        Ok(batch) => {
            let mut relevant = batch.resync_agent.as_deref() == Some(agent);
            *resync |= relevant;
            for key in batch.keys.iter().filter(|key| key.agent_id == agent) {
                relevant = true;
                keys.insert((key.harness.clone(), key.session_id.clone()));
            }
            Ok(relevant)
        }
        Err(broadcast::error::RecvError::Lagged(_)) => {
            *resync = true;
            Ok(true)
        }
        Err(broadcast::error::RecvError::Closed) => Err(HandlerError::new(
            "stream_closed",
            "session change source closed",
        )),
    }
}

fn fleet_rows(fleet: &Value) -> BTreeMap<String, Value> {
    fleet["agents"]
        .as_array()
        .expect("fleet rows")
        .iter()
        .map(|row| {
            (
                row["agentId"].as_str().expect("agent id").to_owned(),
                row.clone(),
            )
        })
        .collect()
}

fn identity_resync(fleet: &Value) -> Value {
    json!({"kind":"resync","token":fleet["token"]})
}

fn identity_changes(fleet: &Value, agents: Vec<Value>, removed: Vec<Value>) -> Value {
    json!({"kind":"changes","token":fleet["token"],"generation":fleet["generation"],"logPosition":fleet["logPosition"],"agents":agents,"removed":removed})
}

async fn debounce(wake: &Notify) {
    debounce_any(&[wake]).await;
}

/// Wait until none of `wakes` has fired for `QUIET`, or for at most `CEILING`.
pub(super) async fn debounce_any(wakes: &[&Notify]) {
    let ceiling = tokio::time::sleep(CEILING);
    tokio::pin!(ceiling);
    loop {
        let woken =
            futures_util::future::select_all(wakes.iter().map(|wake| Box::pin(wake.notified())));
        tokio::select! {
            biased;
            _ = &mut ceiling => return,
            _ = tokio::time::sleep(QUIET) => return,
            _ = woken => {}
        }
    }
}
