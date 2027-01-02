//! Maintain root bindings after the store is installed and when a read sees a
//! plain folder become a Git checkout. Folder I/O runs outside transactions.
use super::{move_driver::SqlOperations, HealthGauges};
use entorhinal_core::{RegistryError, RegistryStore, StartupBindPass, StartupBindingRetries};
use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex, Weak,
    },
    time::{Duration, Instant},
};
use tokio::sync::{watch, Notify};

const UPKEEP_BUDGET: Duration = Duration::from_secs(30);
const RUNNING: u8 = 1;
const PENDING: u8 = 2;

fn retry_delays() -> impl Iterator<Item = Duration> {
    [30, 120]
        .into_iter()
        .chain(std::iter::repeat_n(600, 10))
        .map(Duration::from_secs)
}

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
    draining: watch::Receiver<bool>,
) {
    if health.origin.is_foreign() || !health.store_ready.load(Ordering::Acquire) {
        return;
    }
    let maintenance = Maintenance {
        slot: Arc::downgrade(slot),
        health,
        commits,
        sql,
        draining,
    };
    let first = maintenance.run_pass(None);
    tokio::spawn(async move {
        let retry = first.await;
        let mut maintenance = maintenance;
        maintenance.retry(retry, retry_delays()).await;
    });
}

struct Maintenance {
    slot: Weak<Mutex<Option<RegistryStore>>>,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    sql: Arc<SqlOperations>,
    draining: watch::Receiver<bool>,
}

impl Maintenance {
    async fn retry(
        &mut self,
        mut retry: Option<StartupBindingRetries>,
        delays: impl Iterator<Item = Duration>,
    ) {
        for delay in delays {
            let Some(pending) = retry else { break };
            // Neither a store handle nor tracked SQL work survives the sleep.
            tokio::select! {
                biased;
                _ = self.draining.wait_for(|stopping| *stopping) => break,
                () = tokio::time::sleep(delay) => {}
            }
            retry = self.run_pass(Some(pending)).await;
        }
    }

    fn run_pass(
        &self,
        retry: Option<StartupBindingRetries>,
    ) -> impl std::future::Future<Output = Option<StartupBindingRetries>> {
        let slot = self.slot.clone();
        let health = self.health.clone();
        let commits = self.commits.clone();
        let draining = self.draining.clone();
        let deadline = Instant::now() + UPKEEP_BUDGET;
        let mut work = tokio::task::spawn_blocking(self.sql.tracked(move || {
            let store = slot
                .upgrade()
                .and_then(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()).clone());
            let Some(store) = store else { return Ok(None) };
            if *draining.borrow() || store.is_foreign() || health.origin.is_foreign() {
                return Ok(None);
            }
            bind_pass(&store, &health, &commits, retry, deadline)
        }));
        async move {
            let result = match tokio::time::timeout_at(deadline.into(), &mut work).await {
                Ok(result) => result,
                Err(_) => {
                    tracing::warn!(target: "binding", "root maintenance deadline expired");
                    // A blocking read can outlast the pass budget; keep its
                    // report so the roots it timed out on are not lost.
                    work.await
                }
            };
            match result {
                Ok(Ok(retry)) => retry,
                Ok(Err(error)) => {
                    tracing::warn!(target: "binding", %error, "root maintenance failed");
                    None
                }
                Err(error) => {
                    tracing::warn!(target: "binding", %error, "root maintenance worker failed");
                    None
                }
            }
        }
    }
}

fn bind_pass(
    store: &RegistryStore,
    health: &HealthGauges,
    commits: &Notify,
    retry: Option<StartupBindingRetries>,
    deadline: Instant,
) -> Result<Option<StartupBindingRetries>, RegistryError> {
    let startup = retry.is_none();
    let mut generation = store.generation()?;
    if startup {
        if let Some(machine) = health.origin.daemon_id() {
            store.refresh_folder_identities(machine, super::unix_millis(), deadline)?;
            generation = publish_commits(store, health, commits, generation)?;
        }
    }
    let report = match retry {
        None => store.bind_startup_roots(deadline),
        Some(retry) => store.retry_startup_roots(retry, deadline),
    };
    publish_commits(store, health, commits, generation)?;
    let StartupBindPass { entries, retry } = report?;
    for entry in entries.iter().filter(|entry| entry.outcome != "bound") {
        tracing::warn!(target: "binding", root = %entry.root, outcome = %entry.outcome, "root left unbound");
    }
    if startup {
        if let Err(error) = upgrade(store, health, commits, deadline) {
            tracing::warn!(target: "binding", %error, "plain root upgrade failed");
        }
    }
    Ok(retry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use entorhinal_core::{probe_registered_folder, FolderPresence, RegisterRequest};
    use futures_util::FutureExt;

    #[test]
    fn root_maintenance_retry_schedule_is_bounded() {
        assert_eq!(
            retry_delays()
                .map(|delay| delay.as_secs())
                .collect::<Vec<_>>(),
            [30, 120, 600, 600, 600, 600, 600, 600, 600, 600, 600, 600]
        );
    }

    #[tokio::test]
    async fn root_maintenance_retries_a_late_folder_and_notifies_readers() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("root-maintenance-retry");
        let path = dir.join("checkout");
        std::fs::create_dir(&path).unwrap();
        let root = RegistryStore::canonical_mutation_root(path.to_str().unwrap()).unwrap();
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .register(RegisterRequest {
                project_id: Some("pj-fixture".into()),
                name: "Fixture".into(),
                roots: vec![root.clone()],
                ..Default::default()
            })
            .unwrap();
        let before = store.generation().unwrap();
        let slot = Arc::new(Mutex::new(Some(store)));
        let (drain, draining) = watch::channel(false);
        let commits = Arc::new(Notify::new());
        let health = Arc::new(HealthGauges::default());
        let sql = Arc::<SqlOperations>::default();
        let mut maintenance = Maintenance {
            slot: Arc::downgrade(&slot),
            health: health.clone(),
            commits: commits.clone(),
            sql: sql.clone(),
            draining,
        };
        let (release, blocked) = std::sync::mpsc::channel::<()>();
        RegistryStore::before_root_read(root.clone(), move || {
            let _ = blocked.recv();
        });
        let retry = maintenance.run_pass(None).await;
        assert!(retry.is_some(), "the folder read timed out");
        assert_eq!(health.generation.load(Ordering::Acquire), before);

        let cancelled = maintenance.run_pass(None).await;
        assert!(cancelled.is_some());
        {
            let waiting = maintenance.retry(cancelled, retry_delays());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(waiting.as_mut()).is_pending());
            assert!(
                sql.wait().now_or_never().is_some(),
                "backoff holds no tracked SQL work"
            );
            drain.send_replace(true);
            assert!(
                futures_util::poll!(waiting.as_mut()).is_ready(),
                "draining cancels the backoff"
            );
        }
        let (_drain, draining) = watch::channel(false);
        maintenance.draining = draining;

        release.send(()).unwrap();
        // The abandoned system call may still be unwinding when the hook is
        // released. Wait until it is possible to read this folder again.
        tokio::time::timeout(UPKEEP_BUDGET, async {
            loop {
                let root = root.clone();
                let presence = tokio::task::spawn_blocking(move || {
                    probe_registered_folder(&root, Instant::now() + UPKEEP_BUDGET)
                })
                .await
                .unwrap();
                if matches!(presence, FolderPresence::Present) {
                    break;
                }
            }
        })
        .await
        .expect("folder worker finished");

        let notified = commits.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        maintenance
            .retry(retry, std::iter::once(Duration::ZERO))
            .await;
        assert!(
            notified.now_or_never().is_some(),
            "successful retry wakes readers"
        );
        assert!(health.generation.load(Ordering::Acquire) > before);
        drop(slot);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
