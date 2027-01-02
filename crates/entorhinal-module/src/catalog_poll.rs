//! Machine-local catalog status refresh and project pack availability.
use crate::{
    catalog_agent, catalog_blob::CatalogError, catalog_trust::CatalogTrust,
    move_driver::SqlOperations, sessions::ProviderResolver, HandlerError, HealthGauges,
    ProjectsHandler,
};
use entorhinal_core::{
    catalog_default_install::Failure, project_pack::PackIdentity, RegistryStore,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    Arc, Mutex, Weak,
};
use std::time::Duration;
use tokio::time::Instant;

#[path = "catalog_poll/check.rs"]
mod check;
#[path = "catalog_poll/feed_delta.rs"]
mod feed_delta;
#[path = "catalog_poll/updates.rs"]
mod updates;
pub(super) use check::{UpdateChecks, CHECK_UPDATES};

const HOUR_MS: u64 = 3_600_000;
const FAST_MS: u64 = 600_000;
fn fast_delay(failures: u64) -> Duration {
    Duration::from_millis(if failures == 0 {
        FAST_MS
    } else {
        (60_000 * (1u64 << failures.saturating_sub(1).min(4))).min(FAST_MS)
    })
}
/// When the ten-minute lane polls next. The deadline is kept in monotonic time
/// and in wall time: a sleeping computer stops the first clock but not the
/// staleness limit, which holds flows by wall time.
struct FastLane {
    failures: u64,
    due: Instant,
    scheduled_at_ms: i64,
    delay_ms: i64,
}
impl FastLane {
    fn new(delay: Duration, now_ms: i64) -> Self {
        Self {
            failures: 0,
            due: Instant::now() + delay,
            scheduled_at_ms: now_ms,
            delay_ms: delay.as_millis() as i64,
        }
    }
    fn schedule(&mut self, succeeded: bool, now_ms: i64) {
        let failures = if succeeded {
            0
        } else {
            self.failures.saturating_add(1)
        };
        *self = Self {
            failures,
            ..Self::new(fast_delay(failures), now_ms)
        };
    }
    /// A wall clock that is now earlier than when the delay started was set
    /// back, which can also mark flows stale, so that polls too. Each poll
    /// starts a new delay, so failures still back off.
    fn is_due(&self, now_ms: i64) -> bool {
        let waited = now_ms.saturating_sub(self.scheduled_at_ms);
        Instant::now() >= self.due || !(0..self.delay_ms).contains(&waited)
    }
}
const ERRORS: &[&str] = &[
    "catalog_poll_failed",
    "catalog_timeout",
    "store_unavailable",
    "storage_error",
    "store_error",
    "registry_unknown",
    crate::catalog_trust::REGISTRY_ROOT_UNAVAILABLE,
    "registry_changed",
    "registry_url_invalid",
    "registry_not_allowlisted",
    "invalid_reply",
    "statement_invalid",
    "key_conflict",
    "key_not_valid",
    "key_revoked",
    "signer_not_allowed",
    "status_terminal",
    "json_too_large",
    "registry_transport",
    "registry_redirect_invalid",
    "registry_redirect_limit",
    "registry_http_error",
    "publish_unavailable",
    "status_key_unavailable",
    "status_unavailable",
    "feed_rollback",
    "feed_after_unavailable",
    "status_invalid",
    "signature_invalid",
    "key_unknown",
    "record_mismatch",
    "scope_unmapped",
    "registry_timeout",
];
#[derive(Default)]
pub(crate) struct Gauges {
    pub(crate) builtin_root_unavailable: Arc<AtomicBool>,
    last_success: AtomicI64,
    succeeded: AtomicBool,
    last_error: AtomicU64,
    failures: AtomicU64,
    scopes: AtomicU64,
    pub(crate) kind_defaults_pending: AtomicU64,
    pub(crate) legacy_packs: AtomicU64,
    // Memory-only snapshot refreshed after store commits; health never reads SQLite.
    default_install_failures: Mutex<Vec<Failure>>,
    #[cfg(test)]
    completed_pack_pass: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Vec<PackIdentity>>>>,
    #[cfg(test)]
    completed_passes: AtomicU64,
    #[cfg(test)]
    completed: Mutex<Option<tokio::sync::mpsc::UnboundedSender<CompletedPass>>>,
}
#[cfg(test)]
#[derive(Debug)]
struct CompletedPass {
    number: u64,
    result: Result<(), Cow<'static, str>>,
    gauges: serde_json::Value,
}
impl Gauges {
    #[cfg(test)]
    fn completions(&self) -> tokio::sync::mpsc::UnboundedReceiver<CompletedPass> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        assert!(self.completed.lock().unwrap().replace(sender).is_none());
        receiver
    }

    // Project pack scans run independently of status polls. After processing
    // the due packs, each scan reports all of the packs it discovered.
    #[cfg(test)]
    pub(crate) fn pack_completions(
        &self,
    ) -> tokio::sync::mpsc::UnboundedReceiver<Vec<PackIdentity>> {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        assert!(self
            .completed_pack_pass
            .lock()
            .unwrap()
            .replace(sender)
            .is_none());
        receiver
    }

    pub(crate) fn set_default_install_failures(&self, mut failures: Vec<Failure>) {
        failures
            .sort_by(|a, b| (&a.name, &a.version, &a.code).cmp(&(&b.name, &b.version, &b.code)));
        *self
            .default_install_failures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = failures;
    }

    pub(crate) fn default_install_failures(&self) -> Vec<Failure> {
        self.default_install_failures
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    // A failed read leaves the previous snapshot rather than failing the store operation.
    pub(crate) fn refresh_default_install_failures(&self, store: &RegistryStore) {
        if let Ok(failures) = store.default_install_failures() {
            self.set_default_install_failures(failures);
        }
    }

    pub(crate) fn report(&self) -> serde_json::Value {
        let succeeded = self.succeeded.load(Ordering::Acquire);
        let success = self.last_success.load(Ordering::Relaxed);
        let error = self.last_error.load(Ordering::Relaxed);
        serde_json::json!({
            "catalogLastSuccessMs": succeeded.then_some(success),
            "catalogLastError": error.checked_sub(1).map(|i| ERRORS[i as usize]),
            "catalogBuiltinRootUnavailable": self.builtin_root_unavailable.load(Ordering::Relaxed),
            "catalogConsecutiveFailures": self.failures.load(Ordering::Relaxed),
            "catalogScopesPolled": self.scopes.load(Ordering::Relaxed),
            "catalogKindDefaultsPending": self.kind_defaults_pending.load(Ordering::Relaxed),
            "catalogLegacyPacks": self.legacy_packs.load(Ordering::Relaxed),
        })
    }
    fn finish(&self, result: Result<(), Cow<'static, str>>, now: i64) -> u64 {
        let failures = match &result {
            Ok(()) => {
                // Unix millisecond zero is a valid injected clock value.
                self.last_success.store(now, Ordering::Relaxed);
                self.succeeded.store(true, Ordering::Release);
                self.last_error.store(0, Ordering::Relaxed);
                self.failures.store(0, Ordering::Relaxed);
                0
            }
            Err(code) => {
                let index = ERRORS.iter().position(|c| *c == code.as_ref()).unwrap_or(0);
                self.last_error.store(index as u64 + 1, Ordering::Relaxed);
                self.failures
                    .fetch_add(1, Ordering::Relaxed)
                    .saturating_add(1)
            }
        };
        #[cfg(test)]
        {
            let number = self.completed_passes.fetch_add(1, Ordering::Relaxed) + 1;
            if let Some(sender) = self.completed.lock().unwrap().as_ref() {
                let _ = sender.send(CompletedPass {
                    number,
                    result,
                    gauges: self.report(),
                });
            }
        }
        failures
    }
}
fn waiting_for_person(code: &str) -> bool {
    matches!(
        code,
        "publisher_trust_required" | "install_review_required" | "pin_conflict"
    )
}

// Review and pin conflicts are not computer faults. They still appear in
// catalog.install_status so a person can act on them.
pub(crate) fn health_default_install_failures(failures: &[Failure]) -> Vec<&Failure> {
    failures
        .iter()
        .filter(|failure| !waiting_for_person(&failure.code))
        .collect()
}

pub(crate) fn default_install_summary(failures: &[&Failure]) -> Option<String> {
    // `set_default_install_failures` keeps the list sorted by name first, and
    // filtering preserves that order.
    let first = failures.first()?;
    if failures.len() == 1 {
        Some(format!(
            "Starter package {} could not be installed ({}).",
            first.name, first.code
        ))
    } else {
        Some(format!(
            "{} starter packages could not be installed, including {} ({}).",
            failures.len(),
            first.name,
            first.code
        ))
    }
}

/// The wait before the next hourly pass. A failed pass is retried after a
/// minute, because the first request after the computer wakes often fails on a
/// network that isn't back yet. The wait doubles with each further failure, up
/// to six hours.
fn delay(now: i64, offset: u64, failures: u64) -> Duration {
    let ms = if failures == 0 {
        HOUR_MS - (now.rem_euclid(HOUR_MS as i64) as u64 + HOUR_MS - offset) % HOUR_MS
    } else {
        (60_000 * (1u64 << (failures - 1).min(9))).min(6 * HOUR_MS)
    };
    Duration::from_millis(ms)
}
/// How long a default-install pass waits after its inputs change before it
/// runs again, so a burst of writes causes one pass.
const DEFAULTS_SETTLE: Duration = Duration::from_secs(1);
/// How often default installs are retried when nothing changed.
const DEFAULTS_RETRY: Duration = Duration::from_secs(60);
/// Retry held installs less often when inputs have not changed. Some changes,
/// such as a new publisher certificate, are only visible at the registry.
const WAITING_FOR_PERSON_RETRY: Duration = Duration::from_millis(HOUR_MS);

/// What decides the outcome of a default-install pass. Statuses, fetched
/// registry keys and recorded failures are left out because a pass writes them
/// itself while it verifies packages.
#[derive(PartialEq)]
struct DefaultInputs {
    signed: Vec<entorhinal_catalog::defaults::InstallEntry>,
    kinds: entorhinal_core::project_pack::defaults::FollowUp,
    selection: entorhinal_core::catalog_install_target::InstallSelection,
    registries: Vec<entorhinal_core::catalog::CatalogRegistry>,
    hub_state: String,
}

struct Worker {
    store: Weak<Mutex<Option<RegistryStore>>>,
    sources: Arc<catalog_agent::TrustFactory>,
    health: Arc<HealthGauges>,
    clock: fn() -> i64,
    wake: Arc<tokio::sync::Notify>,
    /// Counts this worker's blocking SQL jobs. Aborting the poll task does not
    /// stop a job already on the blocking pool, and that job holds a store
    /// handle, so stopping waits for the count to reach zero.
    sql: Arc<SqlOperations>,
    watches: Arc<crate::watches::Watches>,
    freshness_wake: Arc<tokio::sync::Notify>,
    pack_wake: Arc<tokio::sync::Notify>,
    defaults_wake: Arc<tokio::sync::Notify>,
    catalog_changes: Option<tokio::sync::watch::Receiver<Option<u64>>>,
    provider_resolver: Weak<dyn ProviderResolver>,
    defaults: Option<crate::catalog_install_target::defaults::DefaultWork>,
    update_work: Option<crate::catalog_install_target::Work>,
    automatic_wake: tokio::sync::Notify,
    checks: Arc<UpdateChecks>,
    feed_deltas: Mutex<feed_delta::FeedDeltaLog>,
    #[cfg(test)]
    test_update_caps: Option<Vec<String>>,
    snapshots: tokio::sync::Mutex<()>,
    commits: Arc<tokio::sync::Notify>,
}
impl Worker {
    async fn publish_statuses(&self) -> Result<(), Cow<'static, str>> {
        // The deadline and network lanes may finish together. Serialize their
        // snapshots so an older read cannot overwrite a newer watch observation.
        let _snapshot = self.snapshots.lock().await;
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let (statuses, install_revision) = crate::catalog_sql::run(self.sql.tracked(move || {
            let result = (|| {
                Ok::<_, entorhinal_core::RegistryError>((
                    store.catalog_served_statuses()?,
                    store.catalog_install_revision()?,
                ))
            })();
            result
                .map_err(|e| crate::catalog_blob::CatalogError::new("storage_error", e.to_string()))
        }))
        .await
        .map_err(|e| e.code)?;
        self.watches.observe_catalog(statuses);
        self.watches
            .observe_catalog_install_revision(install_revision);
        Ok(())
    }
    fn store(&self) -> Option<RegistryStore> {
        self.store
            .upgrade()?
            .lock()
            .unwrap()
            .clone()
            .filter(|s| !s.is_foreign())
    }
    async fn offset(&self) -> Result<u64, Cow<'static, str>> {
        let mut bytes = [0; 8];
        getrandom::getrandom(&mut bytes).map_err(|_| Cow::Borrowed("catalog_poll_failed"))?;
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        crate::catalog_sql::run(self.sql.tracked(move || {
            store
                .catalog_poll_offset(u64::from_le_bytes(bytes))
                .map_err(|e| crate::catalog_blob::CatalogError::new("storage_error", e.to_string()))
        }))
        .await
        .map_err(|e| e.code)
    }
    async fn pass(&self) -> Result<(), Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let scopes = crate::catalog_sql::run(self.sql.tracked(move || {
            store
                .catalog_pinned_scopes()
                .map_err(|e| crate::catalog_blob::CatalogError::new("storage_error", e.to_string()))
        }))
        .await
        .map_err(|e| e.code)?;
        let (fresh_scopes, statuses) = self.scopes(scopes).await;
        let defaults = self.defaults().await;
        let updates = self.maybe_updates(true, &fresh_scopes).await.map(|_| ());
        // One theme that can't be checked must not delay the next look at the
        // packages' revocations. The theme check writes its own warning.
        let _ = crate::themes::poll(
            self.store.clone(),
            self.sources.clone(),
            self.sql.clone(),
            self.commits.clone(),
            self.clock,
        )
        .await;
        statuses.and(defaults).and(updates)
    }

    fn defaults_trust_job(
        &self,
        store: RegistryStore,
    ) -> impl FnOnce() -> Result<Option<CatalogTrust>, CatalogError> + Send + 'static {
        let sources = self.sources.clone();
        let slot = self.store.clone();
        self.sql.tracked(move || {
            use entorhinal_core::catalog_defaults::SCOPE;
            if store
                .catalog_defaults()
                .map_err(|error| {
                    crate::catalog_blob::CatalogError::new("storage_error", error.to_string())
                })?
                .is_none()
            {
                return Ok(None);
            }
            let mut trust = sources(store, SCOPE)?;
            // Stopping the poller can leave its job result unclaimed. The
            // result must not own SQLite when the tracker reports idle.
            trust.use_weak_store(slot);
            Ok(Some(trust))
        })
    }

    async fn defaults(&self) -> Result<(), Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let trust = crate::catalog_sql::run(self.defaults_trust_job(store))
            .await
            .map_err(|error| error.code)?;
        if let Some(mut trust) = trust {
            trust.sql = self.sql.clone();
            trust.clock = self.clock;
            trust.poll_defaults().await.map_err(|error| error.code())?;
        }
        Ok(())
    }
    async fn fast_scopes(&self) -> Result<Vec<String>, Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let now = (self.clock)();
        crate::catalog_sql::run(self.sql.tracked(move || {
            store.catalog_advance_freshness(now).map_err(|e| {
                crate::catalog_blob::CatalogError::new("storage_error", e.to_string())
            })?;
            let pins = store.catalog_live_flow_pins().map_err(|e| {
                crate::catalog_blob::CatalogError::new("storage_error", e.to_string())
            })?;
            let blobs = crate::catalog_blob::BlobStore::new(store.store_folder())?;
            let mut fast = Vec::new();
            for pin in pins {
                let manifest = entorhinal_catalog::record::parse_manifest(
                    &blobs.read_verified(
                        &pin.source
                            .catalog()
                            .expect("flow has catalog digests")
                            .manifest_sha256,
                    )?,
                )
                .map_err(|e| {
                    crate::catalog_blob::CatalogError::new("invalid_reply", format!("{e:?}"))
                })?;
                if manifest.kind == entorhinal_catalog::Kind::Flow
                    && manifest.name == pin.name
                    && manifest.version == pin.version
                    && !manifest.requires.capabilities.is_empty()
                {
                    fast.push(pin);
                }
            }
            store.catalog_sync_fast_lane(&fast, now).map_err(|e| {
                crate::catalog_blob::CatalogError::new("storage_error", e.to_string())
            })?;
            Ok::<_, crate::catalog_blob::CatalogError>(
                fast.iter()
                    .filter_map(|p| {
                        entorhinal_catalog::names::map_name(&p.name)
                            .ok()
                            .map(|n| format!("@{}", n.scope))
                    })
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            )
        }))
        .await
        .map_err(|e| e.code)
    }
    fn scope_trust_job(
        &self,
        store: RegistryStore,
        scope: String,
    ) -> impl FnOnce() -> Result<CatalogTrust, CatalogError> + Send + 'static {
        let sources = self.sources.clone();
        let slot = self.store.clone();
        self.sql.tracked(move || {
            let mut trust = sources(store, &scope)?;
            trust.use_weak_store(slot);
            Ok(trust)
        })
    }

    async fn refresh_scope(&self, scope: &str) -> Result<(), Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let mut trust = crate::catalog_sql::run(self.scope_trust_job(store, scope.into()))
            .await
            .map_err(|e| e.code)?;
        trust.sql = self.sql.clone();
        trust.clock = self.clock;
        let revocations = trust.poll_scope_revocations().await.map_err(|e| e.code());
        // The feed is applied only after the registry-key list verifies.
        // Publisher revocations are checked even if the feed is unchanged.
        let applied = trust.apply_scope_feed().await.map_err(|e| e.code())?;
        if let Some(error) = applied.refusal.as_ref().or_else(|| {
            applied
                .results
                .iter()
                .find_map(|(_, result)| result.as_ref().err())
        }) {
            return Err(error.code.clone());
        }
        self.feed_deltas
            .lock()
            .unwrap()
            .record(scope, trust.registry(), applied);
        revocations
    }

    async fn scopes(
        &self,
        scopes: Vec<String>,
    ) -> (BTreeSet<String>, Result<(), Cow<'static, str>>) {
        let mut fresh = BTreeSet::new();
        let mut failure = None;
        for scope in scopes {
            self.health.catalog.scopes.fetch_add(1, Ordering::Relaxed);
            match self.refresh_scope(&scope).await {
                Ok(()) => {
                    fresh.insert(scope);
                }
                Err(error) => failure = Some(error),
            }
            if let Err(error) = self.publish_statuses().await {
                failure = Some(error);
            }
        }
        (fresh, failure.map_or(Ok(()), Err))
    }
    fn listen(&self) {
        if let Some(store) = self.store() {
            let freshness = self.freshness_wake.clone();
            let packs = self.pack_wake.clone();
            let defaults = self.defaults_wake.clone();
            let watches = Arc::downgrade(&self.watches);
            store.set_catalog_change_listener(Arc::new(move || {
                freshness.notify_one();
                packs.notify_one();
                defaults.notify_waiters();
                if let Some(watches) = watches.upgrade() {
                    watches.installed_changed.notify_waiters();
                }
            }));
        }
    }

    /// `None` when the store is closed or could not be read.
    async fn default_inputs(&self) -> Option<DefaultInputs> {
        let store = self.store()?;
        crate::catalog_sql::run(self.sql.tracked(move || {
            let mut registries = store.catalog_registries()?;
            for registry in &mut registries {
                registry.keys.clear();
            }
            Ok::<_, HandlerError>(DefaultInputs {
                signed: store.pending_default_installs()?,
                kinds: store.project_defaults_request(None)?,
                selection: store.catalog_install_selection()?,
                registries,
                hub_state: store.identity_log_status()?.state,
            })
        }))
        .await
        .ok()
    }

    /// Waits until a default-install pass that started from `before` is worth
    /// repeating, at the latest until `retry_at`. A pass writes to the catalog
    /// itself, other catalog writes don't matter to it, and a notification
    /// doesn't say what was written. Comparing the inputs ignores both, and
    /// finds a change that arrived while the pass was running.
    async fn wait_for_default_inputs(&self, before: &Option<DefaultInputs>, retry_at: Instant) {
        let mut settled = false;
        loop {
            let wake = self.defaults_wake.notified();
            let after = self.default_inputs().await;
            if after.is_some() && after != *before {
                if !settled {
                    tokio::time::sleep(DEFAULTS_SETTLE).await;
                }
                return;
            }
            tokio::select! {
                _ = wake => tokio::time::sleep(DEFAULTS_SETTLE).await,
                _ = tokio::time::sleep_until(retry_at) => return,
            }
            settled = true;
        }
    }

    async fn run_defaults(&self) {
        let Some(defaults) = &self.defaults else {
            return;
        };
        while self.store.upgrade().is_some() {
            let before = self.default_inputs().await;
            let deadline = Instant::now() + Duration::from_secs(30);
            if self.store().is_some() {
                let result = tokio::time::timeout_at(deadline, defaults.reconcile(deadline)).await;
                if let Ok(Err(error)) = result {
                    if !matches!(
                        error.code.as_str(),
                        "hub_not_ready" | "hub_unavailable" | "peer_build_too_old" | "head_moved"
                    ) {
                        tracing::warn!(code = %error.code, "kind default reconciliation will retry");
                    }
                }
            }
            self.wait_for_default_inputs(&before, Instant::now() + DEFAULTS_RETRY)
                .await;
        }
    }

    async fn run_signed_installs(&self) {
        let Some(defaults) = &self.defaults else {
            return;
        };
        let mut previous = None;
        // Packages of the last pass that need a person's approval. They are left
        // alone until an input changes or the hourly retry comes.
        let mut held = Vec::<Failure>::new();
        let mut capability_skipped = Vec::new();
        let mut check_held_at = Instant::now();
        let mut catalog_changes = self.catalog_changes.clone();
        let mut catalog_generation = None;
        while self.store.upgrade().is_some() {
            if let Some(changes) = &mut catalog_changes {
                changes.mark_unchanged();
                let generation = *changes.borrow();
                // A notification racing another wake may already have been
                // marked seen, but the new generation still invalidates skips.
                if generation != catalog_generation {
                    capability_skipped.clear();
                    catalog_generation = generation;
                }
            }
            let watch_live = catalog_changes.is_some() && self.catalog_watch_live();
            let before = self.default_inputs().await;
            let now = Instant::now();
            if before.is_none() || before != previous || !watch_live {
                capability_skipped.clear();
            }
            if before.is_none() || before != previous || now >= check_held_at {
                held.clear();
                check_held_at = now + WAITING_FOR_PERSON_RETRY;
            }
            let mut retry_at = now + DEFAULTS_RETRY;
            if self.store().is_some() {
                let result =
                    Box::pin(defaults.reconcile_signed_installs_except(&held, &capability_skipped))
                        .await;
                match result {
                    Ok(skipped) => {
                        capability_skipped = skipped;
                        held = self
                            .health
                            .catalog
                            .default_install_failures()
                            .into_iter()
                            .filter(|failure| waiting_for_person(&failure.code))
                            .collect();
                        let only_accounted_for = before.as_ref().is_some_and(|inputs| {
                            inputs.signed.iter().all(|entry| {
                                held.iter().any(|failure| {
                                    failure.name == entry.name && failure.version == entry.version
                                }) || watch_live
                                    && capability_skipped.iter().any(|(name, version)| {
                                        *name == entry.name && *version == entry.version
                                    })
                            })
                        });
                        retry_at = if only_accounted_for && !held.is_empty() {
                            check_held_at
                        } else if only_accounted_for && watch_live && !capability_skipped.is_empty()
                        {
                            now + WAITING_FOR_PERSON_RETRY
                        } else {
                            Instant::now() + DEFAULTS_RETRY
                        };
                    }
                    Err(error) => {
                        tracing::warn!(code = %error.code, "signed default install reconciliation will retry");
                    }
                }
            }
            tokio::select! {
                biased;
                closed = async {
                    match &mut catalog_changes {
                        Some(changes) => changes.changed().await.is_err(),
                        None => std::future::pending().await,
                    }
                } => {
                    if closed {
                        catalog_changes = None;
                    }
                    capability_skipped.clear();
                    tokio::time::sleep(DEFAULTS_SETTLE).await;
                }
                _ = self.wait_for_default_inputs(&before, retry_at) => {},
                _ = self.wait_for_catalog_watch_loss(watch_live && !capability_skipped.is_empty()) => {},
            }
            previous = before;
        }
    }

    fn catalog_watch_live(&self) -> bool {
        self.provider_resolver
            .upgrade()
            .is_some_and(|resolver| resolver.cache_health().watch_live)
    }

    async fn wait_for_catalog_watch_loss(&self, watching: bool) {
        // A disconnected watch may not emit a new generation. Check liveness
        // on the fallback cadence without contacting the registry while live.
        if watching {
            loop {
                tokio::time::sleep(DEFAULTS_RETRY).await;
                if !self.catalog_watch_live() {
                    return;
                }
            }
        }
        std::future::pending().await
    }

    async fn run_packs(&self) {
        let mut retry = BTreeMap::<PackIdentity, (u64, Instant)>::new();
        loop {
            let notified = self.pack_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.store.upgrade().is_none() {
                return;
            }
            let Some(store) = self.store() else {
                notified.await;
                continue;
            };
            self.listen();
            let ready = |pack: &PackIdentity| {
                retry
                    .get(pack)
                    .is_none_or(|&(_, due)| due <= Instant::now())
            };
            let result = crate::catalog_sql::run(
                self.sql
                    .tracked(move || Ok::<_, crate::HandlerError>(store.legacy_project_packs()?)),
            )
            .await;
            let packs = match result {
                Ok(value) => value,
                Err(error) => {
                    tracing::warn!(code = error.code, "project pack discovery failed");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            let due: Vec<_> = packs.iter().filter(|pack| ready(pack)).cloned().collect();
            retry.retain(|pack, _| packs.contains(pack));
            for pack in due {
                let held = pack.clone();
                let Some(db) = self.store() else { break };
                let result = match crate::catalog_sql::run(self.sql.tracked(move || {
                    Ok::<_, crate::HandlerError>(db.project_pack_needs_fetch(&held)?)
                }))
                .await
                {
                    Ok(false) => Ok(()),
                    Ok(true) => {
                        crate::project_pack::fetch_recorded(
                            self.store.clone(),
                            &self.sources,
                            &self.sql,
                            self.clock,
                            &pack,
                        )
                        .await
                    }
                    Err(error) => Err(error),
                };
                let failures = match result {
                    Ok(()) => 0,
                    Err(error) => {
                        tracing::warn!(
                            name = pack.name,
                            version = pack.version,
                            code = error.code,
                            "project pack fetch failed; will retry"
                        );
                        retry.get(&pack).map_or(1, |&(n, _)| n.saturating_add(1))
                    }
                };
                let interval = if failures == 0 {
                    Duration::from_millis(HOUR_MS)
                } else {
                    delay((self.clock)(), 0, failures)
                };
                retry.insert(pack, (failures, Instant::now() + interval));
            }
            #[cfg(test)]
            {
                let completion = self.health.catalog.completed_pack_pass.lock().unwrap();
                if let Some(sender) = completion.as_ref() {
                    let _ = sender.send(packs);
                }
            }
            if let Some(due) = retry.values().map(|&(_, due)| due).min() {
                tokio::select! { _ = notified => {}, _ = tokio::time::sleep_until(due) => {} }
            } else {
                notified.await;
            }
        }
    }
    async fn next_freshness_deadline(&self) -> Result<Option<i64>, Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        crate::catalog_sql::run(self.sql.tracked(move || {
            store
                .catalog_next_freshness_deadline()
                .map_err(|e| crate::catalog_blob::CatalogError::new("storage_error", e.to_string()))
        }))
        .await
        .map_err(|e| e.code)
    }
    async fn run_freshness(&self) {
        loop {
            let notified = self.freshness_wake.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.store.upgrade().is_none() {
                return;
            }
            if self.store().is_none() {
                notified.await;
                continue;
            }
            self.listen();
            if let Err(code) = self.fast_scopes().await {
                tracing::warn!(
                    code = %code,
                    "catalog freshness membership refresh failed; retaining known lanes"
                );
            }
            if let Err(code) = self.publish_statuses().await {
                tracing::warn!(code = %code, "catalog freshness watch snapshot failed");
            }
            match self.next_freshness_deadline().await {
                Ok(Some(deadline)) => {
                    let delay = Duration::from_millis(
                        deadline.saturating_sub((self.clock)()).max(0) as u64,
                    );
                    tokio::select! { _ = notified => {}, _ = tokio::time::sleep(delay) => {} }
                }
                Ok(None) => notified.await,
                Err(code) => {
                    tracing::warn!(code = %code, "catalog freshness deadline read failed");
                    tokio::select! { _ = notified => {}, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
                }
            }
        }
    }
    async fn run(self) {
        // Aborting the supervised task stops the network lanes; shutdown then
        // waits for their tracked blocking SQL jobs.
        tokio::join!(
            self.run_polls(Duration::ZERO),
            self.run_freshness(),
            self.run_packs(),
            self.run_defaults(),
            self.run_signed_installs(),
            self.run_automatic(),
        );
    }

    async fn run_automatic(&self) {
        while self.store.upgrade().is_some() {
            self.automatic_wake.notified().await;
            self.classify_automatic().await;
        }
    }

    async fn classify_automatic(&self) {
        if self.store().is_none() {
            return;
        }
        if let Some(work) = &self.update_work {
            if let Err(error) = work.check_automatic_updates().await {
                tracing::debug!(code = %error.code, "automatic update classification did not finish");
            }
        }
        #[cfg(test)]
        self.checks.automatic_done.notify_waiters();
    }
    async fn run_polls(&self, initial_delay: Duration) {
        let mut offset = None;
        let mut hourly = tokio::time::Instant::now() + initial_delay;
        // The health gauge counts failures of both lanes together, and a success
        // of either resets it. The hourly backoff needs its own count.
        let mut hourly_failures = 0u64;
        let mut fast = FastLane::new(initial_delay, (self.clock)());
        let mut themes_swept = false;
        loop {
            if self.store.upgrade().is_none() {
                return;
            }
            let Some(store) = self.store() else {
                self.wake.notified().await;
                self.pack_wake.notify_one();
                continue;
            };
            if !themes_swept {
                crate::themes::sweep_at_start(store, &self.sql).await;
                themes_swept = true;
            } else {
                drop(store);
            }
            self.listen();
            self.freshness_wake.notify_one();
            let fast_scopes = match self.fast_scopes().await {
                Ok(scopes) => Ok(scopes),
                Err(code) => {
                    tracing::warn!(
                        code = %code,
                        "catalog fast-lane manifest discovery failed; retaining known lanes"
                    );
                    match self.store() {
                        Some(store) => crate::catalog_sql::run(self.sql.tracked(move || {
                            store.catalog_fast_scopes().map_err(|e| {
                                crate::catalog_blob::CatalogError::new(
                                    "storage_error",
                                    e.to_string(),
                                )
                            })
                        }))
                        .await
                        .map_err(|e| e.code),
                        None => Err(Cow::Borrowed("store_unavailable")),
                    }
                }
            };
            if let Err(code) = self.publish_statuses().await {
                tracing::warn!(code = %code, "catalog status watch snapshot failed");
            }
            let now = tokio::time::Instant::now();
            if now >= hourly {
                let result = match offset {
                    Some(_) => self.pass().await,
                    None => match self.offset().await {
                        Ok(value) => {
                            offset = Some(value);
                            self.pass().await
                        }
                        Err(e) => Err(e),
                    },
                };
                let ok = result.is_ok();
                self.health.catalog.finish(result, (self.clock)());
                hourly_failures = if ok {
                    0
                } else {
                    hourly_failures.saturating_add(1)
                };
                hourly = tokio::time::Instant::now()
                    + delay((self.clock)(), offset.unwrap_or(0), hourly_failures);
                if fast_scopes.as_ref().is_ok_and(|s| !s.is_empty()) {
                    fast.schedule(ok, (self.clock)());
                }
            } else if fast.is_due((self.clock)()) {
                if let Ok(scopes) = fast_scopes {
                    if !scopes.is_empty() {
                        let (_, result) = self.scopes(scopes).await;
                        let ok = result.is_ok();
                        self.health.catalog.finish(result, (self.clock)());
                        fast.schedule(ok, (self.clock)());
                    }
                }
            }
            let next_update = match self.maybe_updates(false, &BTreeSet::new()).await {
                Ok(due) => due,
                Err(code) => {
                    tracing::warn!(code = %code, "catalog update check did not complete successfully");
                    None
                }
            };
            // Minute ticks discover registry scopes from flows newly pinned by
            // live agents, so network polling includes newly installed packages.
            // They also notice a fast lane that became overdue while the
            // computer slept. Freshness has its own exact-deadline timer. Hourly
            // retries retain their independent monotonic deadline and six-hour cap.
            let tick = tokio::time::Instant::now() + Duration::from_secs(60);
            let fast_due = if fast.due > tokio::time::Instant::now() {
                fast.due
            } else {
                tick
            };
            let due = hourly.min(fast_due).min(tick);
            tokio::select! {
                _ = tokio::time::sleep_until(next_update.map_or(due, |update| due.min(update))) => (),
                _ = self.checks.wake.notified() => (),
            }
        }
    }
}
impl ProjectsHandler {
    #[cfg(test)]
    pub(super) async fn catalog_poll_once(&self) -> Result<(), Cow<'static, str>> {
        let worker = self.catalog_poll_worker();
        worker.listen();
        let result = worker.pass().await;
        tokio::select! {
            biased;
            _ = worker.automatic_wake.notified() => worker.classify_automatic().await,
            _ = std::future::ready(()) => (),
        }
        result
    }

    #[cfg(test)]
    pub(super) async fn catalog_poll_unchecked_once(
        &self,
    ) -> Result<Option<Instant>, Cow<'static, str>> {
        self.catalog_poll_worker()
            .maybe_updates(false, &BTreeSet::new())
            .await
    }

    pub(super) async fn stop_catalog_poll(&self) {
        let task = self.catalog_poll_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        // Aborting the task leaves its blocking jobs, and the startup seed's,
        // still running with a store handle; wait until they have all ended.
        tokio::join!(self.catalog_sql.wait(), self.hub_sql.wait());
    }

    #[cfg(test)]
    pub(super) async fn start_catalog_poll_on_manual_check(&self) {
        let worker = self.catalog_poll_worker();
        let (ready, waiting) = tokio::sync::oneshot::channel();
        {
            let mut task = self.catalog_poll_task.lock().unwrap();
            assert!(task.is_none());
            *task = Some(tokio::spawn(async move {
                // Delaying the hourly pass doesn't stop the first loop iteration
                // from checking a new root. Wait until the manual call queues work.
                let manual = worker.checks.wake.notified();
                ready.send(()).unwrap();
                manual.await;
                tokio::join!(
                    worker.run_polls(Duration::from_secs(3_600)),
                    worker.run_automatic()
                );
            }));
        }
        waiting.await.unwrap();
    }

    pub(super) fn start_catalog_poll(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.catalog_poll_task.lock().unwrap();
        if task.is_some() {
            return;
        }
        let worker = self.catalog_poll_worker();
        *task = Some(tokio::spawn(worker.run()));
    }

    fn catalog_poll_worker(&self) -> Worker {
        Worker {
            store: Arc::downgrade(&self.store),
            sources: self.catalog_agent.sources.clone(),
            health: self.health.clone(),
            clock: self.clock,
            wake: self.catalog_poll_wake.clone(),
            sql: self.catalog_sql.clone(),
            watches: self.watches.clone(),
            freshness_wake: Arc::default(),
            pack_wake: Arc::default(),
            defaults_wake: Arc::default(),
            catalog_changes: self.provider_resolver.catalog_changes(),
            provider_resolver: Arc::downgrade(&self.provider_resolver),
            defaults: Some(self.kind_default_work()),
            update_work: Some(self.install_work()),
            automatic_wake: tokio::sync::Notify::new(),
            checks: self.catalog_update_checks.clone(),
            feed_deltas: Mutex::default(),
            #[cfg(test)]
            test_update_caps: None,
            snapshots: tokio::sync::Mutex::new(()),
            commits: self.commits.clone(),
        }
    }
}

#[cfg(test)]
#[path = "catalog_poll_tests.rs"]
mod tests;
