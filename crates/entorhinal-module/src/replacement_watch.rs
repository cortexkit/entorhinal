//! Read this computer's replacement fence from Connected Devices.

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Weak,
    },
    time::Duration,
};

use async_trait::async_trait;
use entorhinal_core::computer_replacement::{
    ComputerReplacement, IncomingReplacement, ReplacementState, ReplacementTransition,
};
use futures_util::{stream, stream::BoxStream, StreamExt};
use serde_json::{json, Value};
use subc_client_rs::{CallError, SubscribeOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::{
    sync::{Mutex, Notify},
    task::JoinHandle,
    time,
};
use tokio_util::sync::CancellationToken;

use super::{log_client::SubcConnector, HandlerError, ProjectsHandler, MODULE_ID};

const WATCH: &str = "callosum.replacement_watch";
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Gauge {
    // Zero means no fence. Offset account milliseconds by one so time zero is valid.
    timestamp: AtomicU64,
    pub(super) changed: Notify,
}

impl Gauge {
    pub(super) fn set(&self, row: Option<&ComputerReplacement>) {
        let next = row
            .filter(|r| r.is_fence_active())
            .map_or(0, |row| row.at_ms as u64 + 1);
        self.timestamp.store(next, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub(super) fn is_active(&self) -> bool {
        self.timestamp.load(Ordering::Acquire) != 0
    }

    pub(super) fn summary(&self) -> Option<String> {
        let at_ms = self.timestamp.load(Ordering::Acquire).checked_sub(1)? as i64;
        let date = chrono::DateTime::from_timestamp_millis(at_ms)
            .map(|date| format!(" on {}", date.format("%-d %B")))
            .unwrap_or_default();
        Some(format!("This computer was replaced by another of your computers{date}. Its Fonsos work there now."))
    }
}

fn decode_notice(bytes: &[u8]) -> Result<Option<IncomingReplacement>, serde_json::Error> {
    let reply: Value = serde_json::from_slice(bytes)?;
    let reply = reply.get("result").unwrap_or(&reply);
    let notice = reply
        .get("replacement")
        .ok_or_else(|| <serde_json::Error as serde::de::Error>::missing_field("replacement"))?;
    serde_json::from_value(notice.clone())
}

type Notices = BoxStream<'static, Result<Vec<u8>, WatchError>>;

#[derive(Debug)]
enum WatchError {
    Unsupported,
    Retry,
}

fn watch_error(error: CallError) -> WatchError {
    match &error {
        CallError::Module(body) if body.code == "unknown_method" => WatchError::Unsupported,
        CallError::Module(body) if body.code == "fed_not_ready" => WatchError::Retry,
        _ => {
            super::log_client::warn_call_error("callosum", "management_surface", WATCH, &error);
            WatchError::Retry
        }
    }
}

#[async_trait]
trait ReplacementSource: Send + Sync {
    async fn open(&self) -> Result<Notices, WatchError>;
}

struct CallosumReplacementSource(Arc<SubcConnector>);

#[async_trait]
impl ReplacementSource for CallosumReplacementSource {
    async fn open(&self) -> Result<Notices, WatchError> {
        let consumer = self.0.consumer().await.map_err(|_| WatchError::Retry)?;
        let watch = consumer
            .subscribe(
                RouteTarget::ManagementSurface {
                    module_id: "callosum".into(),
                },
                BindIdentity::new(MODULE_ID, "computer-replacement"),
                json!({"method": WATCH, "params": {}})
                    .to_string()
                    .into_bytes(),
                SubscribeOptions::default(),
            )
            .await
            .map_err(watch_error)?;
        Ok(stream::unfold(Some(watch), |watch| async {
            let mut watch = watch?;
            if let Some(notice) = watch.events().recv().await {
                return Some((Ok(notice), Some(watch)));
            }
            watch
                .closed()
                .await
                .err()
                .map(|error| (Err(watch_error(error)), None))
        })
        .boxed())
    }
}

pub(super) struct Worker {
    source: Arc<dyn ReplacementSource>,
    stop: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
    sql: Arc<super::move_driver::SqlOperations>,
}

impl Worker {
    pub(super) fn new(connector: Arc<SubcConnector>) -> Self {
        Self {
            source: Arc::new(CallosumReplacementSource(connector)),
            stop: CancellationToken::new(),
            task: Mutex::default(),
            sql: Arc::default(),
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl ProjectsHandler {
    pub(super) fn require_not_replaced(&self) -> Result<(), HandlerError> {
        // Admission keeps its existing behavior when storage is not yet ready
        // or belongs to another computer.
        let row = self
            .store
            .lock()
            .unwrap()
            .as_ref()
            .filter(|store| !store.is_foreign())
            .and_then(entorhinal_core::RegistryStore::active_replacement);
        if let Some(row) = row.filter(ComputerReplacement::is_fence_active) {
            return Err(row.refusal().into());
        }
        Ok(())
    }

    pub(super) fn start_replacement_watch(&self) {
        if self.replacement_watch.stop.is_cancelled()
            || !self.health.store_ready.load(Ordering::Acquire)
            || self.health.origin.is_foreign()
        {
            return;
        }
        let Some(handler) = self.this.get().cloned() else {
            return;
        };
        let Ok(mut task) = self.replacement_watch.task.try_lock() else {
            return;
        };
        if task.as_ref().is_none_or(JoinHandle::is_finished) {
            let source = self.replacement_watch.source.clone();
            let stop = self.replacement_watch.stop.clone();
            *task = Some(tokio::spawn(run(handler, source, stop)));
        }
    }

    pub(super) async fn stop_replacement_watch(&self) {
        self.replacement_watch.stop.cancel();
        let mut task = self.replacement_watch.task.lock().await;
        // Keep the handle in its slot until joined. A draining deadline can
        // cancel this wait, and the next shutdown wait must still join it.
        if let Some(join) = task.as_mut() {
            let _ = join.await;
        }
        task.take();
        self.replacement_watch.sql.wait().await;
    }

    pub(super) async fn apply_replacement_notice(
        &self,
        notice: Option<IncomingReplacement>,
        startup: bool,
    ) -> Result<(), HandlerError> {
        let slot = self.store.clone();
        let (transition, row) =
            tokio::task::spawn_blocking(self.replacement_watch.sql.tracked(move || {
                with_store(&slot, |store| {
                    let transition = store.record_replacement_notice(notice)?;
                    Ok((transition, store.active_replacement()))
                })
            }))
            .await
            .map_err(task_error)??;
        if matches!(transition, ReplacementTransition::NeedsKeptRejoin(_)) {
            self.hub_shared_log.lock().unwrap().take();
            self.watches.resync_all();
            self.commits.notify_waiters();
            self.start_catch_up();
            self.wake_uninstalled_catch_up();
            return Ok(());
        }
        let Some(row) = row.filter(ComputerReplacement::is_fence_active) else {
            return Ok(());
        };
        if startup || transition != ReplacementTransition::Unchanged {
            self.health.replacement.set(Some(&row));
            self.watches.resync_all();
            self.commits.notify_waiters();
        }
        if startup
            || transition != ReplacementTransition::Unchanged
            || row.state == ReplacementState::Kept
        {
            self.stop_hub_tasks().await;
        }
        // A pre-upgrade keep has no key provenance. Leave it fenced until
        // Connected Devices confirms whether the same computer key was kept.
        if let (ReplacementState::Kept, Some(same_key)) = (row.state, row.same_key) {
            let slot = self.store.clone();
            let clock = self.clock;
            let health = self.health.clone();
            let released =
                tokio::task::spawn_blocking(self.replacement_watch.sql.tracked(move || {
                    with_store(&slot, |store| {
                        let report = if same_key {
                            store.apply_replacement_same_key_lift(&row.id, row.at_ms)?
                        } else {
                            store.apply_replacement_kept(&row.id, row.at_ms, clock())?
                        };
                        if report.applied && !same_key {
                            super::enable::refresh(&health, store);
                            health.hub_membership.store(0, Ordering::Release);
                            if let Ok(generation) = store.generation() {
                                health.generation.fetch_max(generation, Ordering::Relaxed);
                            }
                        }
                        let current = store.active_replacement();
                        health.replacement.set(current.as_ref());
                        Ok(report.applied)
                    })
                }))
                .await
                .map_err(task_error)??;
            if released {
                // Recreate both the log tail and key-value watch. The
                // existing-log restart path only attaches a tail, not a
                // key-value watch.
                self.hub_shared_log.lock().unwrap().take();
                self.watches.resync_all();
                self.commits.notify_waiters();
                self.start_catch_up();
                self.wake_uninstalled_catch_up();
            }
        }
        Ok(())
    }
}

fn task_error(error: tokio::task::JoinError) -> HandlerError {
    HandlerError::new("storage_error", error.to_string())
}

fn with_store<T>(
    slot: &std::sync::Mutex<Option<entorhinal_core::RegistryStore>>,
    operation: impl FnOnce(&entorhinal_core::RegistryStore) -> Result<T, entorhinal_core::RegistryError>,
) -> Result<T, HandlerError> {
    let store = slot
        .lock()
        .unwrap()
        .as_ref()
        .filter(|store| !store.is_foreign())
        .cloned()
        .ok_or_else(|| {
            HandlerError::new(
                "storage_unavailable",
                "Local projects storage is not ready.",
            )
        })?;
    operation(&store).map_err(Into::into)
}

async fn run(
    handler: Weak<ProjectsHandler>,
    source: Arc<dyn ReplacementSource>,
    stop: CancellationToken,
) {
    let mut backoff = FIRST_RETRY;
    let mut startup = true;
    loop {
        let result = async {
            if !apply(&handler, None, startup).await? { return Ok(()) }
            startup = false;
            let mut notices = tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                open = time::timeout(MAX_RETRY, source.open()) => open.map_err(|_| WatchError::Retry)??,
            };
            let mut first = true;
            loop {
                let next = async {
                    if first {
                        time::timeout(MAX_RETRY, notices.next()).await.map_err(|_| WatchError::Retry)
                    } else {
                        Ok(notices.next().await)
                    }
                };
                let bytes = tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    item = next => item?.ok_or(WatchError::Retry)??,
                };
                match decode_notice(&bytes) {
                    Ok(notice) => {
                        if !apply(&handler, notice, false).await? { return Ok(()) }
                        first = false;
                        backoff = FIRST_RETRY;
                    }
                    Err(_) => tracing::warn!(method = WATCH, "discarding malformed Callosum replacement notice"),
                }
            }
        }.await;
        let delay = match result {
            Ok(()) => break,
            Err(WatchError::Unsupported) => MAX_RETRY,
            Err(WatchError::Retry) => backoff,
        };
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = time::sleep(delay) => backoff = (backoff * 2).min(MAX_RETRY),
        }
    }
}

async fn apply(
    handler: &Weak<ProjectsHandler>,
    notice: Option<IncomingReplacement>,
    startup: bool,
) -> Result<bool, WatchError> {
    let Some(handler) = handler.upgrade() else {
        return Ok(false);
    };
    match handler.apply_replacement_notice(notice, startup).await {
        Ok(()) => Ok(true),
        Err(error) if error.code == "invalid_request" => {
            tracing::warn!(
                method = WATCH,
                "discarding invalid Callosum replacement notice"
            );
            Ok(true)
        }
        Err(error) => {
            tracing::warn!(
                method = WATCH,
                code = error.code,
                "could not apply Callosum replacement notice; will retry"
            );
            Err(WatchError::Retry)
        }
    }
}

#[cfg(test)]
mod tests;
