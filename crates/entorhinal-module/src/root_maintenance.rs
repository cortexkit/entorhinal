//! Refresh folder evidence and bind previously unbound roots after the store
//! is installed. Folder I/O never runs in a database transaction here.
use super::{move_driver::SqlOperations, HealthGauges};
use entorhinal_core::{RegistryError, RegistryStore};
use std::{
    sync::{atomic::Ordering, Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const UPKEEP_BUDGET: Duration = Duration::from_secs(30);

pub(super) fn start(
    slot: &Arc<Mutex<Option<RegistryStore>>>,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    sql: Arc<SqlOperations>,
    root_records: bool,
) {
    if health.origin.is_foreign()
        || !health.store_ready.load(Ordering::Acquire)
        || (!root_records && health.origin.daemon_id().is_none())
    {
        return;
    }
    let slot = Arc::downgrade(slot);
    let deadline = Instant::now() + UPKEEP_BUDGET;
    let work = tokio::task::spawn_blocking(sql.tracked(move || -> Result<(), RegistryError> {
        let Some(store) = slot.upgrade().and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).clone()) else {
            return Ok(());
        };
        if store.is_foreign() || Instant::now() >= deadline {
            return Ok(());
        }
        let publish_commits = |before| -> Result<i64, RegistryError> {
            let generation = store.generation()?;
            health.generation.fetch_max(generation, Ordering::Relaxed);
            if generation > before {
                commits.notify_waiters();
            }
            Ok(generation)
        };
        let mut generation = store.generation()?;
        if let Some(machine) = health.origin.daemon_id() {
            store.refresh_folder_identities(machine, super::unix_millis(), deadline)?;
            generation = publish_commits(generation)?;
        }
        if root_records {
            let report = store.bind_startup_roots(deadline);
            publish_commits(generation)?;
            for entry in report?.iter().filter(|entry| entry.outcome != "bound") {
                tracing::warn!(target: "binding", root = %entry.root, outcome = %entry.outcome, "root left unbound");
            }
        }
        Ok(())
    }));
    tokio::spawn(async move {
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), work).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => {
                tracing::warn!(target: "binding", %error, "root maintenance failed")
            }
            Ok(Err(error)) => {
                tracing::warn!(target: "binding", %error, "root maintenance worker failed")
            }
            Err(_) => tracing::warn!(target: "binding", "root maintenance deadline expired"),
        }
    });
}
