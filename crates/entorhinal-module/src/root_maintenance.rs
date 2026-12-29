//! Maintain root bindings after the store is installed and when a read sees a
//! plain folder become a Git checkout. Folder I/O runs outside transactions.
use super::{move_driver::SqlOperations, HealthGauges};
use entorhinal_core::{RegistryError, RegistryStore};
use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const UPKEEP_BUDGET: Duration = Duration::from_secs(30);
const RUNNING: u8 = 1;
const PENDING: u8 = 2;

#[derive(Default)]
pub(super) struct Upgrades(Arc<AtomicU8>);

impl Upgrades {
    pub(super) fn kick(
        &self,
        store: &RegistryStore,
        health: &Arc<HealthGauges>,
        commits: &Arc<Notify>,
        sql: &Arc<SqlOperations>,
    ) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if store.is_foreign() || health.origin.is_foreign() {
            return;
        }
        if self.0.fetch_or(RUNNING | PENDING, Ordering::AcqRel) & RUNNING != 0 {
            return;
        }
        let state = self.0.clone();
        let store = store.clone();
        let health = health.clone();
        let commits = commits.clone();
        runtime.spawn_blocking(sql.tracked(move || {
            loop {
                state.fetch_and(!PENDING, Ordering::AcqRel);
                if let Err(error) =
                    upgrade(&store, &health, &commits, Instant::now() + UPKEEP_BUDGET)
                {
                    tracing::warn!(target: "binding", %error, "plain root upgrade failed");
                }
                // A read may see a new candidate while the current scan is
                // already past it. Coalesce such reads into a follow-up scan.
                if state
                    .compare_exchange(RUNNING, 0, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
            }
        }));
    }
}

fn publish_commits(
    store: &RegistryStore,
    health: &HealthGauges,
    commits: &Notify,
    before: i64,
) -> Result<i64, RegistryError> {
    let generation = store.generation()?;
    health.generation.fetch_max(generation, Ordering::Relaxed);
    if generation > before {
        commits.notify_waiters();
    }
    Ok(generation)
}

fn upgrade(
    store: &RegistryStore,
    health: &HealthGauges,
    commits: &Notify,
    deadline: Instant,
) -> Result<(), RegistryError> {
    if store.is_foreign() || health.origin.is_foreign() {
        return Ok(());
    }
    let before = store.generation()?;
    let result = store.upgrade_plain_roots_to_git(deadline);
    publish_commits(store, health, commits, before)?;
    result
}

pub(super) fn start(
    slot: &Arc<Mutex<Option<RegistryStore>>>,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    sql: Arc<SqlOperations>,
) {
    if health.origin.is_foreign() || !health.store_ready.load(Ordering::Acquire) {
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
        let mut generation = store.generation()?;
        if let Some(machine) = health.origin.daemon_id() {
            store.refresh_folder_identities(machine, super::unix_millis(), deadline)?;
            generation = publish_commits(&store, &health, &commits, generation)?;
        }
        let report = store.bind_startup_roots(deadline);
        publish_commits(&store, &health, &commits, generation)?;
        for entry in report?.iter().filter(|entry| entry.outcome != "bound") {
            tracing::warn!(target: "binding", root = %entry.root, outcome = %entry.outcome, "root left unbound");
        }
        upgrade(&store, &health, &commits, deadline)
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
