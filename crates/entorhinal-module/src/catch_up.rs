//! Starts the reader that applies new hub log entries to an installed store,
//! or finishes enabling or joining the hub before that reader can start.

use super::{hub_membership::PeerAnchor, hub_restore, HandlerError, HealthGauges, ProjectsHandler};
use entorhinal_core::hub_join::HubStartup;
use futures_util::StreamExt;
use std::collections::BTreeSet;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

const INTERVAL: Duration = Duration::from_secs(30);
// The probe asks ck-bus for a hub credential, and every probe is refused when ck-bus is disabled.
const PROBE_BACKOFF_START: Duration = Duration::from_secs(30);
const PROBE_BACKOFF_MAX: Duration = Duration::from_secs(15 * 60);
// `ck setup join` polls hub status for 60 seconds. A wake retries well inside that
// time, but status polling can't make this computer contact ck-bus more often than this.
const MIN_WOKEN_PROBE_GAP: Duration = Duration::from_secs(5);
pub(super) const READ_DEADLINE: Duration = Duration::from_secs(25);

/// When this computer, while not installed on a hub, may next contact ck-bus.
struct ProbeSchedule {
    /// When the last contact ended, whether or not it succeeded.
    last: Option<Instant>,
    /// The probe is skipped before this time.
    next: Option<Instant>,
    backoff: Duration,
    /// A wake came too soon after the last contact, so probe at `next` instead
    /// of waiting for the first tick after it.
    woken: bool,
}

impl ProbeSchedule {
    fn new() -> Self {
        Self {
            last: None,
            next: None,
            backoff: PROBE_BACKOFF_START,
            woken: false,
        }
    }

    /// Forget the backoff, because something suggests the hub may answer now.
    /// Returns whether ck-bus may be contacted immediately.
    fn wake(&mut self) -> bool {
        self.backoff = PROBE_BACKOFF_START;
        self.next = self
            .last
            .map(|last| last + MIN_WOKEN_PROBE_GAP)
            .filter(|earliest| *earliest > Instant::now());
        self.woken = self.next.is_some();
        !self.woken
    }

    fn woken_due(&self) -> Option<Instant> {
        self.next.filter(|_| self.woken)
    }

    fn contacted(&mut self) {
        self.last = Some(Instant::now());
        self.woken = false;
    }

    /// Probe again after the shortest gap instead of waiting for a tick.
    fn soon(&mut self) {
        self.next = Some(Instant::now() + MIN_WOKEN_PROBE_GAP);
        self.woken = true;
    }

    fn succeeded(&mut self) {
        self.next = None;
        self.backoff = PROBE_BACKOFF_START;
    }

    fn failed(&mut self) {
        self.next = Some(Instant::now() + self.backoff);
        self.backoff = (self.backoff * 2).min(PROBE_BACKOFF_MAX);
    }
}

/// Schedule the next attempt to start an installed log, waiting longer after
/// each failure. Without a new time the expired timer would fire again at once.
fn back_off(retry: &mut Option<Instant>, backoff: &mut Duration) {
    *retry = Some(Instant::now() + *backoff);
    *backoff = (*backoff * 2).min(Duration::from_secs(60));
}

/// Record the peers in `update` and return whether it adds one. A failed read
/// says nothing about pairing, so it leaves `known` unchanged.
fn adds_peer(known: &mut BTreeSet<String>, update: Result<Vec<PeerAnchor>, HandlerError>) -> bool {
    let Ok(peers) = update else {
        return false;
    };
    let current: BTreeSet<_> = peers.into_iter().map(|peer| peer.box_id).collect();
    let added = !current.is_subset(known);
    *known = current;
    added
}

struct Worker {
    health: Arc<HealthGauges>,
    hub_switch: super::hub_switch::Switch,
    hub_runtime: super::hub_switch::Runtime,
    wake: Arc<tokio::sync::Notify>,
    writer: Arc<tokio::sync::Mutex<()>>,
}

impl ProjectsHandler {
    pub(super) fn start_catch_up(&self) {
        if self.health.origin.is_foreign() || self.health.fence.is_active() {
            return;
        }
        let _ = self.with_store(|store| {
            if let Some(incident) = store.hub_reconcile_incident()? {
                crate::hub_move::restore_reconcile_fence(
                    &self.health,
                    store.installed_hub_id()?,
                    &incident,
                );
            }
            Ok(())
        });
        self.schedule_catch_up();
    }

    /// Start or resume a confirmed apply. The running process already holds the
    /// reconciliation fence, so this path need not read it synchronously.
    pub(super) fn schedule_catch_up(&self) {
        let Some(switch) = &self.hub_switch else {
            return;
        };
        let mut task = self.catch_up_task.lock().unwrap();
        if task.as_ref().is_none_or(|task| task.is_finished()) {
            self.health
                .observe_hub_setup(HealthGauges::HUB_SETUP_PROBING);
            let worker = Worker {
                health: self.health.clone(),
                hub_switch: switch.clone(),
                hub_runtime: super::hub_switch::Runtime::new(self),
                wake: self.catch_up_wake.clone(),
                writer: self.writer.clone(),
            };
            *task = Some(tokio::spawn(async move { worker.background().await }));
        }
    }

    /// Someone is asking about the hub, so retry finding it now instead of
    /// waiting out the backoff. The worker limits how often this contacts ck-bus.
    pub(super) fn wake_uninstalled_catch_up(&self) {
        if self.health.hub_membership.load(Ordering::Acquire) == 0 {
            self.catch_up_wake.notify_one();
        }
    }
}

impl Drop for ProjectsHandler {
    fn drop(&mut self) {
        if let Some(task) = self.folder_presence_task.get_mut().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.grant_revoke_task.get_mut().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.liveness_bus_task.get_mut().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.bus_changes_task.get_mut().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.catch_up_task.get_mut().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.hub_tail_task.lock().unwrap().take() {
            task.abort();
        }
        if let Some(task) = self.session_upkeep_task.get_mut().unwrap().take() {
            task.abort();
        }
    }
}

impl Worker {
    async fn background(self) {
        let mut switch_error = None;
        let mut gate_error = None;
        let mut ticks = tokio::time::interval(INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut hub_retry = Some(Instant::now());
        let mut backoff = Duration::from_secs(1);
        let mut probes = ProbeSchedule::new();
        let mut peer_updates = None;
        let mut known_peers = BTreeSet::new();
        let mut restore = hub_restore::Attempt::default();
        loop {
            let installed = self.health.hub_membership.load(Ordering::Acquire) != 0;
            if installed {
                // The installed hub log watches peer keys itself.
                peer_updates = None;
            } else if peer_updates.is_none() {
                peer_updates = Some(self.hub_switch.peer_key_updates().fuse());
            }
            let mut woken = false;
            tokio::select! {
                _ = ticks.tick(), if !installed => {},
                _ = self.wake.notified() => woken = true,
                _ = self.health.hub.movement.changed().notified(),
                    if installed && matches!(self.health.log_state.load(Ordering::Acquire), 4 | 6) => {},
                _ = async { tokio::time::sleep_until(probes.woken_due().expect("armed probe")).await },
                    if !installed && probes.woken_due().is_some() => probes.woken = false,
                // Pairing a computer can give this one a hub to join.
                Some(update) = async { peer_updates.as_mut().expect("peer watch").next().await },
                    if peer_updates.is_some() => {
                    if !adds_peer(&mut known_peers, update) {
                        continue;
                    }
                    woken = true;
                },
                _ = async { tokio::time::sleep_until(hub_retry.expect("armed retry")).await },
                    if installed && hub_retry.is_some() => {},
            }
            // An enable or a join may have installed the hub before its wake
            // arrived. That wake starts the log reader and is never delayed.
            if woken && self.health.hub_membership.load(Ordering::Acquire) == 0 && !probes.wake() {
                continue;
            }
            let deadline = Instant::now() + READ_DEADLINE;
            let sql = &self.hub_runtime.sql;
            match sql
                .run(deadline, "hub_startup_checkpoint", |store| {
                    Ok(store.hub_startup_checkpoint()?)
                })
                .await
            {
                Ok(HubStartup::OwnStart(_)) => {
                    self.health.hub_membership.store(1, Ordering::Release);
                    let Ok(_writer) = timeout_at(deadline, self.writer.lock()).await else {
                        back_off(&mut hub_retry, &mut backoff);
                        continue;
                    };
                    let result = async {
                        let start = sql
                            .run(deadline, "pending_hub_own_start", |store| {
                                if let Some(fence) = store.fence() {
                                    return Err(fence.refusal().into());
                                }
                                Ok(store.pending_hub_own_start()?)
                            })
                            .await?;
                        if let Some(start) = start {
                            self.hub_runtime.stop_for_join().await;
                            self.health.hub.movement.set_join_target(None)?;
                            Box::pin(hub_restore::start_own(
                                &self.hub_switch,
                                &self.hub_runtime,
                                start,
                                deadline,
                            ))
                            .await?;
                        }
                        Ok::<_, HandlerError>(())
                    }
                    .await;
                    if let Err(error) = &result {
                        if matches!(
                            error.code.as_str(),
                            "computer_removed" | "computer_replaced"
                        ) {
                            hub_restore::clear(&self.health);
                        } else {
                            hub_restore::observe_own(&self.health, Some(error));
                        }
                        if error.code != hub_restore::RENEWING {
                            log_switch_result(&mut gate_error, &result);
                        }
                        back_off(&mut hub_retry, &mut backoff);
                    } else {
                        hub_restore::clear(&self.health);
                        hub_retry = Some(Instant::now());
                        self.wake.notify_one();
                    }
                    continue;
                }
                Ok(HubStartup::Reconcile(_, _)) => {
                    let Ok(_writer) = timeout_at(deadline, self.writer.lock()).await else {
                        back_off(&mut hub_retry, &mut backoff);
                        continue;
                    };
                    let checkpoint = sql
                        .run(deadline, "refresh_reconcile_checkpoint", |store| {
                            Ok((
                                store.hub_startup_checkpoint()?,
                                store.pending_hub_reconcile()?,
                                store.hub_reconcile_status()?,
                                store.installed_hub_id()?,
                            ))
                        })
                        .await;
                    let (incident, base, pending, status, installed) = match checkpoint {
                        Ok((HubStartup::Reconcile(incident, base), pending, status, installed)) => {
                            (incident, base, pending, status, installed)
                        }
                        Ok(_) => {
                            hub_retry = Some(Instant::now());
                            continue;
                        }
                        Err(error) => {
                            log_switch_result(&mut switch_error, &Err::<(), _>(error));
                            back_off(&mut hub_retry, &mut backoff);
                            continue;
                        }
                    };
                    crate::hub_move::restore_reconcile_fence(&self.health, installed, &incident);
                    if let Some(pending) = pending {
                        if status.is_some_and(|status| {
                            status.incident_id == pending.incident_id && status.state == "failed"
                        }) {
                            break;
                        }
                        let incident_id = pending.incident_id.clone();
                        let result = async {
                            let existing = self.hub_runtime.shared.lock().unwrap().clone();
                            let log = if let Some(log) = existing {
                                log
                            } else {
                                self.hub_switch
                                    .reconcile_log(&self.hub_runtime, deadline)
                                    .await?
                            };
                            Box::pin(continue_reconcile(
                                &self.hub_runtime,
                                &self.hub_switch,
                                log,
                                pending,
                                deadline,
                            ))
                            .await
                        }
                        .await;
                        log_switch_result(&mut switch_error, &result);
                        if result.is_ok() {
                            break;
                        }
                        if let Err(error) = result {
                            let terminal = matches!(
                                error.code.as_str(),
                                "reconcile_report_stale"
                                    | "hub_migration_mismatch"
                                    | "hub_log_history_incomplete"
                                    | "hub_log_position_conflict"
                                    | "hub_log_gap"
                                    | "epoch_rollback"
                                    | "invalid_params"
                                    | "permission_recovery_unavailable"
                            );
                            let mut failure =
                                serde_json::json!({"code":error.code,"message":error.message});
                            if let Some(causes) = error
                                .detail
                                .and_then(|detail| detail.get("causes").cloned())
                            {
                                failure["causes"] = causes;
                            }
                            // The replay deadline may already have expired when an outage is recorded.
                            match sql
                                .apply(
                                    Instant::now() + READ_DEADLINE,
                                    "record_reconcile_error",
                                    move |store| {
                                        Ok(store.record_hub_reconcile_error(
                                            &incident_id,
                                            terminal,
                                            &failure,
                                        )?)
                                    },
                                )
                                .await
                            {
                                Ok(true) if terminal => break,
                                Ok(_) => (),
                                Err(error) => {
                                    log_switch_result(&mut switch_error, &Err::<(), _>(error))
                                }
                            }
                        }
                        back_off(&mut hub_retry, &mut backoff);
                        continue;
                    }
                    // Keep a connected log reader for the preview, but do not
                    // resume any ordinary join or tail while the fence exists.
                    let Some(base) = base else {
                        break;
                    };
                    let result = self
                        .hub_switch
                        .start_installed(&self.hub_runtime, base, deadline)
                        .await;
                    log_switch_result(&mut switch_error, &result);
                    if result.is_ok() {
                        break;
                    }
                    back_off(&mut hub_retry, &mut backoff);
                    continue;
                }
                Ok(HubStartup::Join(pending)) => {
                    self.health
                        .hub
                        .movement
                        .join_applying
                        .store(true, Ordering::Release);
                    self.health.hub_membership.store(1, Ordering::Release);
                    let started = Instant::now();
                    let mut timings = crate::hub_join::timing::Steps::default();
                    let result = Box::pin(self.hub_switch.resume_join(
                        &self.hub_runtime,
                        pending,
                        deadline,
                        &mut timings,
                    ))
                    .await;
                    timings.log("startup", started, &result);
                    log_switch_result(&mut switch_error, &result);
                    if result.is_ok() {
                        break;
                    }
                    if result.as_ref().is_err_and(crate::hub_join::stops_join) {
                        // Retrying cannot change this vault refusal. Wait for
                        // the next wake, such as another `hub.join_apply`.
                        hub_retry = None;
                        continue;
                    }
                    back_off(&mut hub_retry, &mut backoff);
                    continue;
                }
                Ok(HubStartup::Normal) => (),
                Err(_) if !sql.available() => break,
                Err(error) => {
                    log_switch_result(&mut switch_error, &Err::<(), _>(error));
                    back_off(&mut hub_retry, &mut backoff);
                    continue;
                }
            }
            if hub_restore::observing_own(&self.health) {
                hub_restore::clear(&self.health);
            }
            let Ok(_writer) = timeout_at(deadline, self.writer.lock()).await else {
                hub_retry = Some(Instant::now() + backoff);
                continue;
            };
            if !sql.available() {
                break;
            }
            let now = (self.hub_runtime.clock)();
            let backend = sql
                .run(deadline, "hub_startup_state", move |store| {
                    let foreign = store.is_foreign();
                    let restored = !foreign && store.complete_kept_hub_rejoin(now)?;
                    let base = store.hub_log_base()?;
                    let undo = if !foreign && base.is_some() {
                        hub_restore::undo_checkpoint(store)?
                    } else {
                        None
                    };
                    Ok((foreign, base, restored, undo))
                })
                .await;
            let (base, undo) = match backend {
                Ok((false, base, restored, undo)) => {
                    if restored {
                        self.hub_runtime.commits.notify_waiters();
                    }
                    (base, undo)
                }
                other => {
                    if other.is_err() {
                        log_switch_result(&mut switch_error, &other);
                    }
                    back_off(&mut hub_retry, &mut backoff);
                    continue;
                }
            };
            let switch = &self.hub_switch;
            if let Some(base) = base {
                if let Some(undo) = &undo {
                    hub_restore::observe(&self.health, None);
                    let result =
                        Box::pin(restore.undo(switch, &self.hub_runtime, base, undo, deadline))
                            .await;
                    if let Err(error) = result {
                        hub_restore::observe(&self.health, Some(&error));
                        if error.code != hub_restore::RENEWING {
                            log_switch_result(&mut gate_error, &Err::<(), _>(error));
                        }
                        back_off(&mut hub_retry, &mut backoff);
                        continue;
                    }
                    hub_restore::clear(&self.health);
                }
                let result = switch
                    .start_installed(&self.hub_runtime, base, deadline)
                    .await;
                probes.contacted();
                log_switch_result(&mut switch_error, &result);
                if result.is_ok() {
                    self.health.hub_switch_state.store(0, Ordering::Relaxed);
                    break;
                }
                back_off(&mut hub_retry, &mut backoff);
                continue;
            }
            let (planned, state, restore_run) = match sql
                .run(deadline, "hub_catch_up_state", |store| {
                    let state = store.identity_log_status()?.state;
                    let restore = if matches!(state.as_str(), "disabled" | "enabling") {
                        store.pending_restore_hub_start()?
                    } else {
                        None
                    };
                    Ok((store.hub_enable_plan()?.is_some(), state, restore))
                })
                .await
            {
                Ok(state) => state,
                Err(error) => {
                    log_switch_result(&mut switch_error, &Err::<(), _>(error));
                    back_off(&mut hub_retry, &mut backoff);
                    continue;
                }
            };
            if planned {
                if restore_run.is_some() {
                    hub_restore::observe(&self.health, None);
                }
                let result = self.finish_hub_switch(deadline).await;
                probes.contacted();
                self.observe_switch(&result);
                if result.is_ok() {
                    hub_restore::clear(&self.health);
                    self.wake.notify_one();
                }
                log_switch_result(&mut switch_error, &result);
                continue;
            }
            if probes.next.is_some_and(|due| Instant::now() < due) {
                continue;
            }
            let discovery_deadline = deadline.min(Instant::now() + Duration::from_secs(5));
            let head = switch.head(discovery_deadline).await;
            probes.contacted();
            log_switch_result(&mut switch_error, &head);
            let head = match head {
                Ok(head) => {
                    self.health
                        .observe_hub_setup(HealthGauges::HUB_SETUP_CONFIGURED);
                    probes.succeeded();
                    head
                }
                Err(_) => {
                    // `session` already recorded NotSetUp/Unreachable on health;
                    // otherwise a failed probe still leaves us probing.
                    if restore_run.is_some() && restore.retries_soon() {
                        probes.soon();
                    } else {
                        probes.failed();
                    }
                    continue;
                }
            };
            if state == "disabled" {
                if let Some(run) = &restore_run {
                    hub_restore::observe(&self.health, None);
                    let result =
                        Box::pin(restore.start(switch, &self.hub_runtime, run, head, deadline))
                            .await;
                    probes.contacted();
                    match result {
                        Ok(started) => {
                            hub_restore::clear(&self.health);
                            if started {
                                self.observe_switch(&Ok::<(), HandlerError>(()));
                                self.wake.notify_one();
                                continue;
                            }
                        }
                        Err(error) => {
                            hub_restore::observe(&self.health, Some(&error));
                            if error.code != hub_restore::RENEWING {
                                log_switch_result(&mut gate_error, &Err::<(), _>(error));
                            }
                            if restore.retries_soon() {
                                probes.soon();
                            }
                            continue;
                        }
                    }
                }
                let result = if head > 0 {
                    let result = self.finish_nonempty_hub(deadline).await;
                    probes.contacted();
                    result
                } else {
                    Err(super::hub_switch::waiting())
                };
                self.observe_switch(&result);
                if result.is_ok() {
                    if let Some(hub) = self.health.hub.movement.connection().hub {
                        let now = (self.hub_runtime.clock)();
                        if let Ok(true) = sql
                            .run(deadline, "record_empty_hub_join", move |store| {
                                Ok(store.record_empty_hub_join(&hub.id, now)?)
                            })
                            .await
                        {
                            self.health
                                .hub
                                .movement
                                .join_changes
                                .fetch_add(1, Ordering::Release);
                            self.hub_runtime.commits.notify_waiters();
                        }
                    }
                    self.wake.notify_one();
                }
                log_switch_result(&mut gate_error, &result);
            }
        }
    }

    async fn finish_nonempty_hub(&self, deadline: Instant) -> Result<(), HandlerError> {
        let sql = &self.hub_runtime.sql;
        let plan = sql
            .run(deadline, "kept_hub_rejoin_plan", |store| {
                Ok(store.kept_hub_rejoin_plan()?)
            })
            .await?;
        if let Some(plan) = plan {
            // Verify the full hub stream in a scratch copy and take a
            // recoverable backup before touching the live store.
            let target_position = self
                .hub_switch
                .verify_kept_rejoin_preview(&self.hub_runtime, &plan, deadline)
                .await?;
            sql.run(deadline, "backup_before_kept_rejoin", |store| {
                store.backup_before_kept_rejoin()?;
                Ok(())
            })
            .await?;
            if sql
                .run(deadline, "prepare_kept_hub_rejoin", move |store| {
                    Ok(store.prepare_kept_hub_rejoin(target_position)?)
                })
                .await?
            {
                self.hub_runtime.commits.notify_waiters();
            }
        }
        self.finish_hub_switch(deadline).await
    }

    async fn finish_hub_switch(&self, deadline: Instant) -> Result<(), HandlerError> {
        self.hub_switch.finish(&self.hub_runtime, deadline).await?;
        let now = (self.hub_runtime.clock)();
        if self
            .hub_runtime
            .sql
            .run(deadline, "complete_kept_hub_rejoin", move |store| {
                let restored = store.complete_kept_hub_rejoin(now)?;
                if restored {
                    store.remove_kept_rejoin_backup();
                }
                Ok(restored)
            })
            .await?
        {
            self.hub_runtime.commits.notify_waiters();
        }
        Ok(())
    }

    fn observe_switch<T>(&self, result: &Result<T, HandlerError>) {
        let state = match result.as_ref().err().map(|error| error.code.as_str()) {
            Some("hub_switch_waiting") => 1,
            Some("hub_migration_mismatch") => 2,
            _ => 0,
        };
        self.health.hub_switch_state.store(state, Ordering::Relaxed);
    }
}

async fn continue_reconcile(
    runtime: &crate::hub_switch::Runtime,
    switch: &crate::hub_switch::Switch,
    log: Arc<dyn crate::hub_identity_log::SharedLog>,
    pending: entorhinal_core::hub_reconcile::PendingReconcile,
    deadline: Instant,
) -> Result<serde_json::Value, HandlerError> {
    runtime.stop_for_join().await;
    let result = log.resume_reconcile(pending, deadline).await?;
    runtime.commits.notify_waiters();
    runtime.shared.lock().unwrap().take();
    let base = runtime
        .sql
        .run(deadline, "reconciled_hub_base", |s| {
            s.hub_log_base()?
                .ok_or_else(crate::hub_reconcile::not_needed)
        })
        .await?;
    switch.start_installed(runtime, base, deadline).await?;
    Ok(result)
}

/// Warn when the switch gate's error changes, so a gate retrying the same
/// failure logs it once rather than on every attempt.
fn log_switch_result<T>(last: &mut Option<String>, result: &Result<T, HandlerError>) {
    let current = result.as_ref().err().map(switch_gate_line);
    if current != *last {
        if let Some(line) = &current {
            tracing::warn!(target: "identity_log", "{line}");
        }
        *last = current;
    }
}

/// The switch gate's warning for `error`, with its underlying cause when it
/// carries one (such as the vault client's reason a key read failed), and the
/// computers it waits for, so the log says which one to look at.
fn switch_gate_line(error: &HandlerError) -> String {
    let mut line = format!("switch gate: {}: {}", error.code, error.message);
    if let Some(cause) = error.cause() {
        line.push_str(&format!(": {cause}"));
    }
    if let Some(computers) = error.detail.as_ref().and_then(|d| d.get("computers")) {
        line.push_str(&format!(": {computers}"));
    }
    line
}

#[cfg(test)]
mod tests {
    mod package_losses;
    use super::*;
    use crate::{
        hub_identity_log::{LocalReplan, SharedLog},
        hub_membership::Key,
        hub_switch::{Probe, Switch},
        sharing_baselines::StoreFile,
    };
    use cortexkit_claustrum_client::{CredentialErrorClass, CredentialResolverError};
    use entorhinal_core::{
        enable_state::HubSnapshot, remote_apply::RemoteEntry, HubContinuation, RegistryStore,
    };
    use futures_util::stream::{self, BoxStream};
    use serde_json::{json, Value};
    use std::sync::{atomic::AtomicBool, Mutex};
    use tokio::sync::mpsc;

    #[test]
    fn switch_gate_warning_names_the_vault_reason_a_key_read_failed() {
        let vault = CredentialResolverError::new(
            CredentialErrorClass::AuthRequired,
            "credential consumer could not read the launch nonce for the reserved principal",
        );
        let error = crate::fleet_record::public_key_unavailable(&vault);
        assert_eq!(error.code, vault.code());
        assert_eq!(error.message, "fleet record public key unavailable");
        assert_eq!(
            switch_gate_line(&error),
            format!(
                "switch gate: {}: fleet record public key unavailable: {vault}",
                vault.code()
            )
        );
        assert!(switch_gate_line(&error).contains("could not read the launch nonce"));
    }

    #[test]
    fn switch_gate_warning_without_a_cause_is_code_and_message() {
        let error = HandlerError::new("hub_switch_waiting", "waiting for the hub");
        assert_eq!(
            switch_gate_line(&error),
            "switch gate: hub_switch_waiting: waiting for the hub"
        );
    }

    const BOX: &str = "abababababababababababababababab";

    type Roster = Result<Vec<PeerAnchor>, HandlerError>;

    /// A hub that refuses discovery until `reachable`, then serves a snapshot
    /// to join from.
    struct FakeHub {
        store: RegistryStore,
        started: Instant,
        reachable: AtomicBool,
        probes: Mutex<Vec<u64>>,
        rosters: Mutex<Option<mpsc::UnboundedReceiver<Roster>>>,
        preimage: String,
    }

    #[async_trait::async_trait]
    impl Probe for FakeHub {
        fn activate(&self) {}

        async fn head(&self, _: Instant) -> Result<u64, HandlerError> {
            self.probes
                .lock()
                .unwrap()
                .push(self.started.elapsed().as_secs());
            if self.reachable.load(Ordering::SeqCst) {
                Ok(1)
            } else {
                Err(HandlerError::new("hub_unavailable", "ck-bus is disabled"))
            }
        }

        async fn local_box(&self, _: Instant) -> Result<String, HandlerError> {
            unreachable!("joining does not prepare an enable")
        }

        fn peer_key_updates(&self) -> BoxStream<'static, Roster> {
            let rosters = self.rosters.lock().unwrap().take().expect("one peer watch");
            stream::unfold(rosters, |mut rosters| async {
                Some((rosters.recv().await?, rosters))
            })
            .boxed()
        }

        async fn verify_kept_rejoin_preview(
            &self,
            _: &entorhinal_core::computer_replacement::KeptRejoinPlan,
            _: Instant,
        ) -> Option<Result<i64, HandlerError>> {
            Some(Ok(1))
        }

        async fn transfer_snapshot(
            &self,
            image: Option<&HubSnapshot>,
            _: Instant,
        ) -> Option<Result<bool, HandlerError>> {
            assert!(image.is_none(), "a join has no local image to publish");
            let snapshot: HubSnapshot = serde_json::from_str(&self.preimage).unwrap();
            let part = RemoteEntry {
                position: 1,
                entry_id: "01".repeat(16),
                author: BOX.into(),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: 1,
                kind: "snapshot".into(),
                entry: self.preimage.clone().into_bytes(),
            };
            self.store
                .install_hub_snapshot(&snapshot, &[(part, 0)], BOX)
                .unwrap();
            Some(Ok(true))
        }
    }

    struct InstalledLog;

    #[async_trait::async_trait]
    impl SharedLog for InstalledLog {
        async fn start_installed_tail(
            &self,
            _: Instant,
        ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
            Ok(tokio::spawn(std::future::pending()))
        }

        async fn applied(&self, _: Instant) -> Result<u64, HandlerError> {
            unreachable!()
        }

        async fn catch_up(&self, _: Instant) -> Result<(), HandlerError> {
            unreachable!()
        }

        async fn append_local(
            &self,
            _: &str,
            _: &str,
            _: u64,
            _: Value,
            _: Option<&HubContinuation>,
            _: LocalReplan,
            _: Instant,
        ) -> Result<Vec<u8>, HandlerError> {
            unreachable!()
        }
    }

    /// An empty computer whose ck-bus refuses every probe.
    struct Unpaired {
        handler: ProjectsHandler,
        hub: Arc<FakeHub>,
        rosters: mpsc::UnboundedSender<Roster>,
        _file: StoreFile,
    }

    impl Unpaired {
        fn start() -> Self {
            let source = StoreFile::new("probe-backoff-hub");
            let source_store = source.open();
            source_store
                .begin_hub_enable(&"cd".repeat(16), BOX)
                .unwrap();
            let preimage = source_store.hub_enable_plan().unwrap().unwrap().preimage;
            drop(source_store);

            let file = StoreFile::new("probe-backoff");
            let store = file.open();
            let mut handler = ProjectsHandler::with_runtime(BOX.into(), || 700);
            *handler.store.lock().unwrap() = Some(store.clone());
            *handler.hub_shared_log.lock().unwrap() = Some(Arc::new(InstalledLog));
            let (rosters, watched) = mpsc::unbounded_channel();
            let hub = Arc::new(FakeHub {
                store,
                started: Instant::now(),
                reachable: AtomicBool::new(false),
                probes: Mutex::default(),
                rosters: Mutex::new(Some(watched)),
                preimage,
            });
            handler.hub_switch = Some(Switch::with_probe(hub.clone()));
            handler.start_catch_up();
            Self {
                handler,
                hub,
                rosters,
                _file: file,
            }
        }

        /// Sleep until `seconds` after the start. The paused clock moves only
        /// while the worker is idle, so all its work up to then has finished.
        async fn at(&self, seconds: u64) {
            tokio::time::sleep_until(self.hub.started + Duration::from_secs(seconds)).await;
        }

        fn probes(&self) -> Vec<u64> {
            self.hub.probes.lock().unwrap().clone()
        }

        /// The probe at 450 s set a 480 s backoff, so the next is due at 930 s.
        async fn back_off(&self) {
            self.at(452).await;
            assert_eq!(self.probes(), BACKED_OFF);
        }

        fn assert_joined(&self) {
            assert_eq!(self.hub.store.hub_log_base().unwrap(), Some(0));
            assert_eq!(
                self.hub.store.identity_log_status().unwrap().state,
                "enabled"
            );
            let task = self.handler.catch_up_task.lock().unwrap();
            assert!(task.as_ref().unwrap().is_finished());
            assert!(self.rosters.is_closed(), "peer watch outlived the join");
        }

        async fn stop(self) {
            crate::tests::stop_catch_up(&self.handler).await;
        }
    }

    const BACKED_OFF: [u64; 5] = [0, 30, 90, 210, 450];

    fn peer(box_id: &str) -> PeerAnchor {
        PeerAnchor {
            box_id: box_id.repeat(16),
            fingerprint: box_id.repeat(16),
            generation: Some(1),
            fleet_record_ed25519: Key {
                version: "1".into(),
                public: "01".repeat(32),
            },
            verified_by_person: true,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_move_status_retries_a_backed_off_hub_probe_and_joins() {
        let computer = Unpaired::start();
        computer.back_off().await;
        computer.at(500).await;
        computer.hub.reachable.store(true, Ordering::SeqCst);
        computer.handler.hub_move_status(json!({})).unwrap();
        computer.at(506).await;
        assert_eq!(computer.probes(), [&BACKED_OFF[..], &[500]].concat());
        computer.assert_joined();
        computer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_kept_rejoin_waits_for_a_reachable_nonempty_hub() {
        use entorhinal_core::{
            computer_replacement::{IncomingReplacement, ReplacementState},
            RegisterRequest,
        };

        let computer = Unpaired::start();
        let store = &computer.hub.store;
        store
            .register(RegisterRequest {
                project_id: Some("pj-pre-keep".into()),
                name: "Pre-keep project".into(),
                ..Default::default()
            })
            .unwrap();
        store
            .record_replacement_notice(Some(IncomingReplacement {
                id: "other-computer".into(),
                by: None,
                at_ms: 10,
                state: ReplacementState::Kept,
                same_key: false,
            }))
            .unwrap();
        assert!(
            store
                .apply_replacement_kept("other-computer", 10, 20)
                .unwrap()
                .applied
        );
        computer.at(1).await;
        assert!(!store.enable_registry_is_empty().unwrap());
        assert_eq!(store.identity_log_status().unwrap().state, "disabled");

        computer.hub.reachable.store(true, Ordering::SeqCst);
        computer.handler.wake_uninstalled_catch_up();
        computer.at(7).await;
        computer.assert_joined();
        assert!(store.enable_registry_is_empty().unwrap());
        assert!(!store.complete_kept_hub_rejoin(21).unwrap());
        computer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_status_polling_does_not_flood_a_disabled_bus() {
        let computer = Unpaired::start();
        computer.back_off().await;
        // The last probe was at 450 s. Poll ten times between 452 and 455 s.
        for _ in 0..10 {
            computer.handler.hub_join_status(json!({})).unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        computer.at(456).await;
        let mut expected = [&BACKED_OFF[..], &[455]].concat();
        assert_eq!(computer.probes(), expected);

        // Without more polls, the backoff starts over and climbs to 15 minutes.
        // Probes land on the first 30-second tick after each delay ends.
        computer.at(4000).await;
        expected.extend([510, 570, 690, 930, 1410, 2310, 3210]);
        assert_eq!(computer.probes(), expected);
        assert_eq!(3210 - 2310, PROBE_BACKOFF_MAX.as_secs());
        computer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_new_peer_retries_a_backed_off_hub_probe_and_joins() {
        let computer = Unpaired::start();
        let send = |roster| computer.rosters.send(roster).unwrap();
        let unavailable = || Err(HandlerError::new("hub_unavailable", "no Callosum"));
        send(Ok(vec![]));
        computer.back_off().await;
        for _ in 0..3 {
            send(unavailable());
            send(Ok(vec![]));
        }
        computer.at(500).await;
        assert_eq!(computer.probes(), BACKED_OFF, "no peer was added");

        send(Ok(vec![peer("cd")]));
        computer.at(501).await;
        let mut expected = [&BACKED_OFF[..], &[500]].concat();
        assert_eq!(computer.probes(), expected);
        // A failed read must not make the same peer look new afterwards.
        send(unavailable());
        send(Ok(vec![peer("cd")]));
        computer.at(520).await;
        assert_eq!(computer.probes(), expected, "the peer was already known");

        computer.at(1000).await;
        expected.extend([540, 600, 720, 960]);
        assert_eq!(computer.probes(), expected);
        computer.hub.reachable.store(true, Ordering::SeqCst);
        send(Ok(vec![peer("cd"), peer("ef")]));
        computer.at(1006).await;
        expected.push(1000);
        assert_eq!(computer.probes(), expected);
        computer.assert_joined();
        computer.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_pauses_between_failed_store_reads() {
        for (what, damage) in [
            (
                "saved join",
                "INSERT INTO pending_join(id,hub_id,fleet_id,old_fleet_id,plan,step)
                 VALUES(1,'hub','fleet','old','not json',0)",
            ),
            (
                "log state",
                "UPDATE identity_log_state SET hub_log_base='damaged' WHERE id=1",
            ),
        ] {
            let file = StoreFile::new("catch-up-read-failure");
            let store = file.open();
            store
                .apply_entry("fixture", "{}", "test", None, |tx| tx.execute_batch(damage))
                .unwrap();
            assert!(store.pending_hub_join().is_err() || store.hub_log_base().is_err());

            let mut handler = ProjectsHandler::with_runtime(BOX.into(), || 700);
            *handler.store.lock().unwrap() = Some(store.clone());
            handler.health.hub_membership.store(1, Ordering::Release);
            let (_rosters, watched) = mpsc::unbounded_channel();
            handler.hub_switch = Some(Switch::with_probe(Arc::new(FakeHub {
                store: store.clone(),
                started: Instant::now(),
                reachable: AtomicBool::new(false),
                probes: Mutex::default(),
                rosters: Mutex::new(Some(watched)),
                preimage: String::new(),
            })));
            let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let flooded = Arc::new(tokio::sync::Notify::new());
            let (count, stop) = (reads.clone(), flooded.clone());
            store.set_read_hook(Some(Arc::new(move || {
                if count.fetch_add(1, Ordering::Relaxed) > 100 {
                    stop.notify_one();
                }
            })));
            handler.start_catch_up();
            // If the retry loop never pauses, the paused clock doesn't move and
            // the sleep never ends, so the read count ends the wait instead.
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(60)) => {}
                () = flooded.notified() => {}
            }
            let reads = reads.load(Ordering::Relaxed);
            assert!(
                (2..=20).contains(&reads),
                "{what}: {reads} reads in a minute"
            );
            store.set_read_hook(None);
            crate::tests::stop_catch_up(&handler).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_is_not_woken_by_status_reads_once_installed() {
        let file = StoreFile::new("installed-status-wake");
        let handler = ProjectsHandler::with_runtime(BOX.into(), || 700);
        *handler.store.lock().unwrap() = Some(file.open());
        for (membership, wakes) in [(0, true), (1, false)] {
            handler
                .health
                .hub_membership
                .store(membership, Ordering::Release);
            for read in [
                ProjectsHandler::hub_move_status,
                ProjectsHandler::hub_join_status,
            ] {
                read(&handler, json!({})).unwrap();
                let woken =
                    tokio::time::timeout(Duration::from_secs(1), handler.catch_up_wake.notified());
                assert_eq!(woken.await.is_ok(), wakes);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn catch_up_probe_sets_hub_setup_state_probing_then_configured() {
        let computer = Unpaired::start();
        assert_eq!(
            computer
                .handler
                .health
                .hub_setup_state
                .load(Ordering::Relaxed),
            HealthGauges::HUB_SETUP_PROBING
        );
        computer.back_off().await;
        assert_eq!(
            computer
                .handler
                .health
                .hub_setup_state
                .load(Ordering::Relaxed),
            HealthGauges::HUB_SETUP_PROBING,
            "a probe error other than NotSetUp leaves state probing"
        );
        computer.at(500).await;
        computer.hub.reachable.store(true, Ordering::SeqCst);
        computer.handler.hub_move_status(json!({})).unwrap();
        computer.at(506).await;
        assert_eq!(
            computer
                .handler
                .health
                .hub_setup_state
                .load(Ordering::Relaxed),
            HealthGauges::HUB_SETUP_CONFIGURED
        );
        computer.assert_joined();
        let hub = computer
            .hub
            .store
            .catalog_install_generation_snapshot()
            .unwrap()
            .hub;
        assert_eq!(hub.log_state, "enabled");
        assert!(
            !hub.hub_ready,
            "snapshot install leaves hub_ready unset until catch-up"
        );
        computer.stop().await;
    }
}
