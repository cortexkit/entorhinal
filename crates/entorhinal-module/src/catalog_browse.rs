//! Cached public Catalog discovery (`catalog.available`) and its background poller.
//!
//! Discovery rows come from the unsigned `/v1/browse` index. They live in
//! machine-local SQLite tables, answer `catalog.available` from the read-only
//! connection only, and are never read by install, review, trust or permission
//! paths. Network refreshes run off the request path in a separate task from
//! `catalog_poll`.

use crate::{
    catalog_blob::CatalogError,
    catalog_network::{NetworkError, RegistryClient},
    encode_result,
    move_driver::SqlOperations,
    HandlerError, Principal, ProjectsHandler,
};
use entorhinal_core::{
    catalog_browse::{BrowsePackage, BrowsePage, BROWSE_SCOPE},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

pub(super) const AVAILABLE: &str = "catalog.available";

const BROWSE_SCHEMA: &str = "ck-catalog-browse/v1";
/// At most 64 pages of 50 packages (3,200 packages) bound one refresh pass.
const MAX_PAGES: usize = 64;
pub(crate) const HOUR_MS: i64 = 3_600_000;
const HOUR: Duration = Duration::from_millis(HOUR_MS as u64);
const INITIAL_POLL_DELAY: Duration = Duration::from_secs(5);
/// While a lease-held store is still opening, check for it without HTTP calls.
const STORE_OPEN_RETRY: Duration = Duration::from_secs(1);
/// Minimum spacing between attempts triggered by `catalog.available` calls.
pub(crate) const ON_DEMAND_COOLDOWN: Duration = Duration::from_secs(60);

const DEFAULT_LIMIT: u64 = 100;
const MAX_LIMIT: u64 = 200;
const KNOWN_KINDS: [&str; 7] = [
    "skill",
    "flow",
    "persona",
    "memory",
    "plugin",
    "ability",
    "agent-plugin",
];

pub(super) fn admit(principal: Option<&Principal>, flow: Option<&str>) -> Result<(), HandlerError> {
    let allowed = match principal {
        Some(Principal::Direct) => true,
        Some(Principal::Reserved { module_id }) => module_id == "prefrontal",
        _ => false,
    };
    if flow.is_none() && allowed {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "catalog.available is available only to Prefrontal and the operator",
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AvailableRequest {
    #[serde(default)]
    kinds: Option<Vec<String>>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    limit: Option<u64>,
}

impl AvailableRequest {
    fn limit(&self) -> usize {
        self.limit.unwrap_or(DEFAULT_LIMIT) as usize
    }
}

fn invalid_request(message: impl Into<String>) -> HandlerError {
    HandlerError::new("invalid_request", message.into())
}

fn invalid_reply(message: impl Into<String>) -> CatalogError {
    CatalogError::new("invalid_reply", message.into())
}

fn decode_request(params: Value) -> Result<AvailableRequest, HandlerError> {
    let params = if params.is_null() {
        Value::Object(Default::default())
    } else {
        params
    };
    let request: AvailableRequest =
        serde_json::from_value(params).map_err(|error| invalid_request(error.to_string()))?;
    if let Some(limit) = request.limit {
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(invalid_request("limit must be an integer from 1 to 200"));
        }
    }
    if let Some(kinds) = &request.kinds {
        if kinds.is_empty()
            || kinds
                .iter()
                .any(|kind| !KNOWN_KINDS.contains(&kind.as_str()))
        {
            return Err(invalid_request(
                "kinds must be a non-empty list of known package kinds",
            ));
        }
    }
    if request.after.as_deref().is_some_and(str::is_empty) {
        return Err(invalid_request("after must be a non-empty string"));
    }
    Ok(request)
}

pub(crate) type ClientFactory =
    dyn Fn(&str, &[String]) -> Result<RegistryClient, CatalogError> + Send + Sync;

struct RefreshState {
    running: bool,
    last_attempt: Option<tokio::time::Instant>,
    attempts: u64,
    finished: u64,
}

/// Holds the single-flight claim for one refresh pass and always releases it,
/// including when the owning task is aborted mid-request.
struct RunningGuard {
    shared: Arc<BrowseRefresh>,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.running = false;
            state.finished = state.finished.saturating_add(1);
        }
        self.shared.done.notify_waiters();
    }
}

pub(crate) struct BrowseRefresh {
    slot: Weak<Mutex<Option<RegistryStore>>>,
    sql: Arc<SqlOperations>,
    clock: fn() -> i64,
    client_for: Mutex<Arc<ClientFactory>>,
    state: Mutex<RefreshState>,
    done: tokio::sync::Notify,
    stop: tokio::sync::watch::Sender<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for BrowseRefresh {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self
            .task
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            task.abort();
        }
    }
}

impl BrowseRefresh {
    pub(crate) fn new(
        slot: Weak<Mutex<Option<RegistryStore>>>,
        sql: Arc<SqlOperations>,
        clock: fn() -> i64,
    ) -> Self {
        let (stop, _) = tokio::sync::watch::channel(false);
        Self {
            slot,
            sql,
            clock,
            client_for: Mutex::new(Arc::new(|url, allowlist| {
                RegistryClient::new(url, allowlist, crate::catalog_network::Limits::MODULE)
            })),
            state: Mutex::new(RefreshState {
                running: false,
                last_attempt: None,
                attempts: 0,
                finished: 0,
            }),
            done: tokio::sync::Notify::new(),
            stop,
            task: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_client_factory<F>(&self, factory: F)
    where
        F: Fn(&str, &[String]) -> Result<RegistryClient, CatalogError> + Send + Sync + 'static,
    {
        *self
            .client_for
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Arc::new(factory);
    }

    fn has_local_store(&self) -> bool {
        self.slot.upgrade().is_some_and(|slot| {
            let guard = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.as_ref().is_some_and(|store| !store.is_foreign())
        })
    }

    fn try_acquire(self: &Arc<Self>, cooldown: Option<Duration>) -> Option<RunningGuard> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.running || *self.stop.borrow() {
            return None;
        }
        let now = tokio::time::Instant::now();
        if let Some(cooldown) = cooldown {
            if state
                .last_attempt
                .is_some_and(|last| now.saturating_duration_since(last) < cooldown)
            {
                return None;
            }
        }
        state.running = true;
        state.last_attempt = Some(now);
        state.attempts = state.attempts.saturating_add(1);
        drop(state);
        Some(RunningGuard {
            shared: Arc::clone(self),
        })
    }

    /// Start a non-blocking background refresh if none is running and the
    /// in-process cooldown since the last attempt has elapsed.
    pub(crate) fn trigger_on_demand(self: &Arc<Self>) {
        if *self.stop.borrow() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // Synchronous callers outside a Tokio runtime still get the SQLite answer.
            return;
        };
        let Some(guard) = self.try_acquire(Some(ON_DEMAND_COOLDOWN)) else {
            return;
        };
        let task = runtime.spawn(async move {
            if !*guard.shared.stop.borrow() {
                if let Err(error) = guard.shared.pass_once().await {
                    tracing::debug!(
                        target: "catalog",
                        code = %error.code,
                        "on-demand catalog browse refresh did not complete"
                    );
                }
            }
            drop(guard);
        });
        *self
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(task);
    }

    pub(crate) async fn run_loop(self: Arc<Self>, initial_delay: Duration, interval: Duration) {
        let mut stop_rx = self.stop.subscribe();
        if *stop_rx.borrow() {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(initial_delay) => {}
            _ = stop_rx.changed() => return,
        }
        loop {
            if *stop_rx.borrow() {
                return;
            }
            if self.slot.upgrade().is_none() {
                return;
            }
            if self.has_local_store() {
                // Single-flight with on-demand refreshes; failures simply wait
                // until the next scheduled tick with no quick retry.
                if let Some(guard) = self.try_acquire(None) {
                    if let Err(error) = self.pass_once().await {
                        tracing::debug!(
                            target: "catalog",
                            code = %error.code,
                            "hourly catalog browse refresh did not complete"
                        );
                    }
                    drop(guard);
                }
            } else {
                tokio::select! {
                    _ = tokio::time::sleep(STORE_OPEN_RETRY) => continue,
                    _ = stop_rx.changed() => return,
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = stop_rx.changed() => return,
            }
        }
    }

    pub(crate) async fn stop(&self) {
        self.stop.send_replace(true);
        let task = self
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }

    /// Fetch every page (or reuse 304-cached pages) and swap the full copy in
    /// one transaction. Any page or parse failure aborts before the commit.
    pub(crate) async fn pass_once(&self) -> Result<(), CatalogError> {
        let slot = self.slot.clone();
        let context = crate::catalog_sql::run::<_, CatalogError>(self.sql.tracked(
            move || -> Result<_, CatalogError> {
                let store = local_store(&slot)?;
                let Some(registry_url) = store
                    .catalog_registry_for_scope(BROWSE_SCOPE)
                    .map_err(store_error)?
                else {
                    // `@cortexkit` registry unmapped or removed: skip gracefully.
                    return Ok(None);
                };
                let allowlist = store
                    .catalog_registries()
                    .map_err(store_error)?
                    .into_iter()
                    .map(|registry| registry.url)
                    .collect::<Vec<_>>();
                let stored = store.browse_state_and_pages().map_err(store_error)?;
                Ok(Some((registry_url, allowlist, stored)))
            },
        ))
        .await?;
        let Some((registry_url, allowlist, stored)) = context else {
            return Ok(());
        };
        if *self.stop.borrow() {
            return Err(invalid_reply("browse refresh stopped before fetching"));
        }

        let client = (self
            .client_for
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone())(&registry_url, &allowlist)?;
        let stored_pages: &[BrowsePage] = match &stored {
            Some((url, _, pages)) if url == &registry_url => pages.as_slice(),
            _ => &[],
        };

        let mut cursor: Option<String> = None;
        let mut seen_cursors = BTreeSet::new();
        let mut pages = Vec::new();
        let mut packages = Vec::new();
        let mut complete = false;

        for page_index in 0..MAX_PAGES {
            if *self.stop.borrow() {
                return Err(invalid_reply("browse refresh stopped mid-pagination"));
            }
            let request_cursor = cursor.clone();
            let cursor_key = request_cursor.clone().unwrap_or_default();
            seen_cursors.insert(cursor_key.clone());
            let held = stored_pages
                .get(page_index)
                .filter(|page| page.cursor == cursor_key);
            let etag = held.and_then(|page| page.etag.as_deref());
            let reply = client
                .fetch_browse(request_cursor.as_deref(), etag)
                .await
                .map_err(network_error)?;

            let (raw_json, page_etag, page_packages, next_cursor) = if reply.not_modified {
                let held =
                    held.ok_or_else(|| invalid_reply("304 reply without a matching cached page"))?;
                let (page_packages, next_cursor) = parse_page(held.raw_json.as_bytes())?;
                (
                    held.raw_json.clone(),
                    reply.etag.or_else(|| held.etag.clone()),
                    page_packages,
                    next_cursor,
                )
            } else {
                let raw_json = String::from_utf8(reply.bytes)
                    .map_err(|error| invalid_reply(format!("browse page is not UTF-8: {error}")))?;
                let (page_packages, next_cursor) = parse_page(raw_json.as_bytes())?;
                (raw_json, reply.etag, page_packages, next_cursor)
            };
            pages.push(BrowsePage {
                cursor: cursor_key,
                etag: page_etag,
                raw_json,
            });
            packages.extend(page_packages);

            match next_cursor {
                None => {
                    complete = true;
                    break;
                }
                Some(next) if next.is_empty() => {
                    return Err(invalid_reply("browse page cursor must be non-empty"));
                }
                Some(next) if seen_cursors.contains(&next) => {
                    return Err(invalid_reply(format!("duplicate browse cursor: {next}")));
                }
                Some(next) => cursor = Some(next),
            }
        }
        if !complete {
            return Err(invalid_reply("browse pagination exceeded 64 pages"));
        }

        let read_at_ms = (self.clock)();
        let slot = self.slot.clone();
        crate::catalog_sql::run::<_, CatalogError>(self.sql.tracked(
            move || -> Result<(), CatalogError> {
                let store = local_store(&slot)?;
                let current = store
                    .catalog_registry_for_scope(BROWSE_SCOPE)
                    .map_err(store_error)?;
                if current.as_deref() != Some(registry_url.as_str()) {
                    return Err(CatalogError::new(
                        "registry_changed",
                        "the @cortexkit registry changed during browse refresh",
                    ));
                }
                store
                    .replace_browse_snapshot(&registry_url, read_at_ms, &pages, &packages)
                    .map_err(store_error)?;
                Ok(())
            },
        ))
        .await
    }

    #[cfg(test)]
    pub(crate) fn attempts(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .attempts
    }

    #[cfg(test)]
    pub(crate) async fn wait_for_finished(&self, target: u64) {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let finished = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .finished;
            if finished >= target {
                return;
            }
            notified.await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn wait_idle(&self) {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let running = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .running;
            if !running {
                return;
            }
            notified.await;
        }
    }
}

fn store_unavailable() -> CatalogError {
    CatalogError::new("store_unavailable", "catalog store is not available")
}

fn store_error(error: entorhinal_core::RegistryError) -> CatalogError {
    CatalogError::new("storage_error", error.to_string())
}

fn local_store(slot: &Weak<Mutex<Option<RegistryStore>>>) -> Result<RegistryStore, CatalogError> {
    let slot_arc = slot.upgrade().ok_or_else(store_unavailable)?;
    let store = slot_arc
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    store
        .filter(|store| !store.is_foreign())
        .ok_or_else(store_unavailable)
}

fn network_error(error: NetworkError) -> CatalogError {
    let code = error.code().into_owned();
    match error {
        NetworkError::Failed(error) => error,
        other => CatalogError::new(code, other.to_string()),
    }
}

#[derive(Deserialize)]
struct BrowseEnvelope {
    schema: String,
    packages: Vec<Value>,
    #[serde(default)]
    cursor: Option<String>,
}

fn parse_page(bytes: &[u8]) -> Result<(Vec<BrowsePackage>, Option<String>), CatalogError> {
    let envelope: BrowseEnvelope = serde_json::from_slice(bytes)
        .map_err(|error| invalid_reply(format!("malformed browse JSON: {error}")))?;
    if envelope.schema != BROWSE_SCHEMA {
        return Err(invalid_reply(format!(
            "unsupported browse schema: {}",
            envelope.schema
        )));
    }
    let mut packages = Vec::with_capacity(envelope.packages.len());
    for row in &envelope.packages {
        let field = |key: &str| row.get(key).and_then(Value::as_str);
        let name = field("name")
            .filter(|name| !name.is_empty())
            .ok_or_else(|| invalid_reply("browse package is missing a non-empty name"))?;
        let kind = field("kind")
            .filter(|kind| !kind.is_empty())
            .ok_or_else(|| invalid_reply(format!("browse package {name} is missing a kind")))?;
        let version = field("version")
            .filter(|version| !version.is_empty())
            .ok_or_else(|| invalid_reply(format!("browse package {name} is missing a version")))?;
        let publisher = name
            .split_once('/')
            .map(|(scope, _)| scope)
            .unwrap_or("")
            .to_owned();
        let platforms_json = row
            .get("ability")
            .and_then(|ability| ability.get("platforms"))
            .and_then(Value::as_array)
            .filter(|platforms| platforms.iter().all(Value::is_string))
            .map(|platforms| serde_json::to_string(platforms).expect("string array serializes"));
        packages.push(BrowsePackage {
            name: name.to_owned(),
            kind: kind.to_owned(),
            version: version.to_owned(),
            title: field("title").map(str::to_owned),
            summary: field("summary").unwrap_or("").to_owned(),
            publisher,
            first_party: row
                .get("first_party")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            published_at: field("published_at").map(str::to_owned),
            memory_role: row
                .get("memory")
                .and_then(|memory| memory.get("role"))
                .and_then(Value::as_str)
                .map(str::to_owned),
            platforms_json,
        });
    }
    Ok((packages, envelope.cursor))
}

impl ProjectsHandler {
    pub(super) fn start_catalog_browse(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self
            .catalog_browse_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if task.is_some() {
            return;
        }
        let browse = self.catalog_browse.clone();
        *task = Some(tokio::spawn(browse.run_loop(INITIAL_POLL_DELAY, HOUR)));
    }

    pub(super) async fn stop_catalog_browse(&self) {
        let task = self
            .catalog_browse_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.catalog_browse.stop().await;
    }

    pub(super) fn catalog_available(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let request = decode_request(params)?;
        let platform = std::env::consts::OS;
        #[cfg(test)]
        let platform = self.install_platform_override.unwrap_or(platform);
        let result = self.with_store(|store| {
            store.query_catalog_available(
                request.kinds.as_deref(),
                request.after.as_deref(),
                request.limit(),
                platform,
            )
        })?;
        let now_ms = (self.clock)();
        let stale = !result.ready
            || result
                .read_at_ms
                .is_none_or(|read_at_ms| now_ms.saturating_sub(read_at_ms) >= HOUR_MS);
        if stale {
            self.catalog_browse.trigger_on_demand();
        }
        encode_result(result)
    }
}

#[cfg(test)]
#[path = "catalog_browse_tests.rs"]
mod catalog_browse_tests;
