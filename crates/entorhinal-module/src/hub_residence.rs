//! The hub-watched record of which computer holds each Fonso or role, and its local write paths.
#![allow(dead_code)] // Activated by the hub cutover coordinator.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{atomic::Ordering, Arc, Mutex, RwLock, Weak},
    time::Duration,
};

use async_nats::jetstream::kv::Operation;
use async_trait::async_trait;
use entorhinal_core::{
    claim_cache::{AgentWhereSource, HubClaimContext},
    hub_store::HubKvCached,
    RegistryStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    sync::{watch, Notify},
    time::{timeout_at, Instant},
};

use crate::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    encode_result,
    fleet_record::{UnverifiedRecord, VerifiedRecord, LOG_KEY},
    hub_identity_log::{AcceptedKv, IdentityLog, LogTransport},
    hub_membership::Sight,
    hub_transport::{check_kv_size, Feed, FeedEvent, KvDelivery, WatchedEntry, BUCKET_RESET},
    hub_write::{self, HubSql, LogReplan, Payload, Replanned, Step, Trust},
    role_leases, HandlerError, HealthGauges, ProjectsHandler, RouteKey,
};

pub(super) const TAKE: &str = "agent.take";
const CREATE: &str = "agent.create";
const CREATE_KV: &str = "residence.create";
const RECLAIM: &str = "residence.reclaim";
const BUDGET: Duration = Duration::from_secs(5);
mod first_place;
mod moves;
mod role_control;
mod targets;
#[cfg(test)]
mod tests;
pub(super) use moves::{Position as MovePosition, RestoreTransfer, Transfer as MoveTransfer};
use role_control::role_key_name;
#[cfg(test)]
pub(super) use tests::{
    attach_observed_claims, install_observed_archive, install_observed_claim,
    install_observed_node, observe_restore_claim,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    v: u64,
    holder: Holder,
    #[serde(default)]
    holder_ep: u64,
    gen: i64,
    writer: String,
    forced: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seeded: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum Holder {
    Computer(String),
    Tagged(TaggedHolder),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum TaggedHolder {
    Archive { archive_id: String },
}

impl Holder {
    fn computer(&self) -> Option<&str> {
        match self {
            Self::Computer(id) => Some(id),
            Self::Tagged(_) => None,
        }
    }

    fn archive_id(&self) -> Option<&str> {
        match self {
            Self::Computer(_) => None,
            Self::Tagged(TaggedHolder::Archive { archive_id }) => Some(archive_id),
        }
    }
}

impl Record {
    pub(super) fn computer(&self) -> Option<&str> {
        self.holder.computer()
    }

    pub(super) fn archive_writer(&self) -> Option<&str> {
        self.holder.archive_id().map(|_| self.writer.as_str())
    }

    pub(super) fn is_unmoved_create(&self) -> bool {
        self.gen == 1 && !self.forced && self.cut_id.is_none() && self.seeded != Some(true)
    }

    fn new(box_id: &str, episode: u64, generation: i64, forced: bool) -> Self {
        Self {
            v: 1,
            holder: Holder::Computer(box_id.into()),
            holder_ep: episode,
            gen: generation,
            writer: box_id.into(),
            forced,
            seeded: None,
            cut_id: None,
        }
    }

    fn forced_first(box_id: &str, episode: u64) -> (u64, Self) {
        // Older computers require generation > 1 for a forced claim, even
        // when there was no previous residence.
        (0, Self::new(box_id, episode, 2, true))
    }

    fn step(self, name: &str, key: String, expected: u64) -> Step {
        Step {
            name: name.into(),
            key,
            expected,
            payload: Payload::Record {
                kind: "residence".into(),
                body: json!(self),
                snapshot_id: None,
            },
        }
    }

    fn valid_archive(&self) -> bool {
        self.holder.archive_id().is_some_and(|archive_id| {
            crate::hub_membership::box_id(archive_id)
                && self.holder_ep == 0
                && self.gen > 1
                && !self.forced
                && self.seeded != Some(true)
        })
    }
}

pub(super) fn valid_archive_body(body: &Value) -> bool {
    Record::deserialize(body).is_ok_and(|record| record.v == 1 && record.valid_archive())
}

/// The snapshot installer supplies these claims from the applied image, never
/// by consulting cached claims from the legacy backend. A generation-zero image row
/// identifies a migrated agent that anybody may claim at revision zero.
pub(super) trait SnapshotClaims: Send + Sync {
    fn claim(&self, agent: &str) -> Option<(Option<String>, i64)>;
    fn hub_ready(&self) -> bool;
    fn required_keys(&self) -> &[String] {
        &[]
    }
    fn role(&self, _name: &str) -> Option<(Option<String>, i64)> {
        None
    }
}

#[derive(Clone)]
pub(super) struct Runtime {
    slot: Arc<std::sync::Mutex<Option<Running>>>,
    health: Arc<HealthGauges>,
    clock: fn() -> i64,
    role_leases: Arc<role_leases::Leases>,
    move_wake: Arc<crate::move_driver::MoveWake>,
    watches: Weak<crate::watches::Watches>,
    removal_wake: Arc<Notify>,
}

#[async_trait]
trait Backend: Send + Sync {
    async fn observe_recovery(
        &self,
        _key: &str,
        _bytes: Vec<u8>,
        _deadline: Instant,
    ) -> Result<(), HandlerError> {
        Ok(())
    }
    fn membership_ready(&self) -> bool;
    fn current_member(&self, holder: &str, applied: u64) -> Option<u64>;
    /// Every current member with its open episode; `None` until the roster loads.
    fn current_members(&self, applied: u64) -> Option<Vec<(String, u64)>>;
    fn require_known_member(
        &self,
        holder: &str,
        episode: u64,
        applied: u64,
    ) -> Result<(), HandlerError>;
    fn anchor_changes(&self) -> watch::Receiver<u64>;
    fn episode_closed(&self, holder: &str, episode: u64, applied: u64) -> bool;
    async fn applied(&self, deadline: Instant) -> Result<u64, HandlerError>;
    async fn writer_episode(&self, deadline: Instant) -> Result<u64, HandlerError>;
    async fn log_head(&self, deadline: Instant) -> Result<u64, HandlerError>;
    async fn check_head_handover(&self, _deadline: Instant) -> Result<(), HandlerError> {
        Err(not_ready())
    }
    async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<hub_write::KvEntry>, HandlerError>;
    async fn kv_published_at(
        &self,
        _key: &str,
        _revision: u64,
        _deadline: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        Ok(None)
    }
    async fn wait_through(&self, head: u64, deadline: Instant) -> Result<(), HandlerError>;
    async fn verify(
        &self,
        key: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError>;
    async fn record_applied(
        &self,
        record: &VerifiedRecord,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError>;
    async fn resume_catalog_use(
        &self,
        _attempt: &entorhinal_core::hub_store::HubAttempt,
        _replan: crate::hub_identity_log::LocalReplan,
        _deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        Err(not_ready())
    }
    async fn write(
        &self,
        request: &hub_write::Request<'_>,
        step: &Step,
        next: Option<hub_write::NextStep<'_>>,
        replan: Option<&dyn LogReplan>,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError>;
}

#[async_trait]
impl<T: LogTransport, U: Trust + Send + Sync + 'static> Backend for IdentityLog<T, U> {
    async fn observe_recovery(
        &self,
        key: &str,
        bytes: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        Box::pin(self.observe_recovery(key, bytes, deadline)).await
    }

    async fn check_head_handover(&self, deadline: Instant) -> Result<(), HandlerError> {
        self.require_head_handover(deadline).await
    }

    async fn kv_published_at(
        &self,
        key: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        self.kv_published_at(key, revision, deadline).await
    }
    fn membership_ready(&self) -> bool {
        self.membership_ready()
    }
    fn current_member(&self, holder: &str, applied: u64) -> Option<u64> {
        self.current_member_episode(holder, applied)
    }
    fn current_members(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        self.current_member_episodes(applied)
    }
    fn require_known_member(
        &self,
        holder: &str,
        episode: u64,
        applied: u64,
    ) -> Result<(), HandlerError> {
        self.require_known_member(holder, episode, applied)
    }
    fn anchor_changes(&self) -> watch::Receiver<u64> {
        self.anchor_changes()
    }
    fn episode_closed(&self, holder: &str, episode: u64, applied: u64) -> bool {
        self.episode_closed(holder, episode, applied)
    }
    async fn applied(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.applied_sequence(deadline).await
    }
    async fn writer_episode(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.writer_episode(deadline).await
    }
    async fn log_head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.log_head(deadline).await
    }
    async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
        self.kv_fence_entry(key, deadline).await
    }
    async fn wait_through(&self, head: u64, deadline: Instant) -> Result<(), HandlerError> {
        crate::hub_identity_log::wait_for_applied(self, head, deadline).await
    }
    async fn verify(
        &self,
        key: &str,
        bytes: &[u8],
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        // The generation is inside the sealed body. After opening it, the
        // residence rule checks whether a closed episode has a predecessor.
        let sight = if key.starts_with("nodehold.") {
            // A current member can vouch for the receiving computer's own signal.
            Sight::SharedOpSupport
        } else {
            Sight::FirstOrAfterGap
        };
        self.verify_kv(key, bytes, sight, deadline).await
    }
    async fn record_applied(
        &self,
        record: &VerifiedRecord,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.record_residence_applied(record, revision, deadline)
            .await
    }
    async fn resume_catalog_use(
        &self,
        attempt: &entorhinal_core::hub_store::HubAttempt,
        replan: crate::hub_identity_log::LocalReplan,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        crate::hub_identity_log::SharedLog::append_local(
            self,
            &attempt.write.request_key,
            &attempt.write.params_digest,
            attempt.write.expected,
            serde_json::json!({"op":entorhinal_core::catalog_use::ENTRY_OP}),
            None,
            replan,
            deadline,
        )
        .await
    }
    async fn write(
        &self,
        request: &hub_write::Request<'_>,
        step: &Step,
        next: Option<hub_write::NextStep<'_>>,
        replan: Option<&dyn LogReplan>,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        self.write_residence(request, step, next, replan, deadline)
            .await
    }
}

#[derive(Default)]
struct Watched {
    initial: bool,
    incarnation: u64,
    revisions: HashMap<String, u64>,
    role_seen: HashMap<String, (u64, u64)>,
    held: HashSet<String>,
    /// The writer of each held residence record whose key this computer does not
    /// have, because the two computers never paired.
    unmet: HashMap<String, String>,
    move_times: HashMap<String, i64>,
}

pub(super) struct Residence {
    backend: Arc<dyn Backend>,
    snapshot: Arc<dyn SnapshotClaims>,
    box_id: String,
    base: i64,
    sql: HubSql,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    recovery_wake: Notify,
    watched: RwLock<Watched>,
    node_overflow: Mutex<Option<crate::move_readiness::NodeOverflow>>,
    clock: fn() -> i64,
    role_leases: Weak<role_leases::Leases>,
    link: Notify,
    move_wake: Weak<crate::move_driver::MoveWake>,
    watches: Weak<crate::watches::Watches>,
}

pub(super) struct Running {
    pub service: Arc<Residence>,
    fenced: bool,
    watch: tokio::task::JoinHandle<()>,
    recovery: Option<tokio::task::JoinHandle<()>>,
    permissions: tokio::task::JoinHandle<()>,
    seed: Option<tokio::task::JoinHandle<()>>,
    epochs: Option<(
        Arc<dyn crate::hub_epoch::RemovalIntake>,
        tokio::task::JoinHandle<()>,
    )>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.watch.abort();
        if let Some(task) = &self.recovery {
            task.abort();
        }
        self.permissions.abort();
        if let Some(task) = &self.seed {
            task.abort();
        }
        if let Some((_, task)) = &self.epochs {
            task.abort();
        }
    }
}

pub(super) fn hub_backend_selected(health: &HealthGauges) -> bool {
    health
        .hub_membership
        .load(std::sync::atomic::Ordering::Acquire)
        != 0
}

impl ProjectsHandler {
    pub(super) fn hub_backend_selected(&self) -> bool {
        hub_backend_selected(&self.health)
    }

    /// Install the residence consumer on the activated hub backend. The caller
    /// supplies the live KV feed and the installed snapshot image.
    pub(super) fn activate_hub_residence<T: LogTransport, U: Trust + Send + Sync + 'static>(
        &self,
        log: Arc<IdentityLog<T, U>>,
        feed: Feed<KvDelivery>,
        snapshot: Arc<dyn SnapshotClaims>,
    ) -> Result<Arc<Residence>, HandlerError> {
        self.hub_residence_runtime().activate(log, feed, snapshot)
    }

    pub(super) fn hub_residence_runtime(&self) -> Runtime {
        Runtime {
            slot: self.hub_residence.clone(),
            health: self.health.clone(),
            clock: self.clock,
            role_leases: self.role_leases.clone(),
            move_wake: self.move_wake.clone(),
            watches: Arc::downgrade(&self.watches),
            removal_wake: self.device_removed_wake.clone(),
        }
    }
}

impl Runtime {
    pub(super) fn is_fenced(&self) -> bool {
        self.slot
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|running| running.fenced)
    }

    pub(super) fn activate<T: LogTransport, U: Trust + Send + Sync + 'static>(
        &self,
        log: Arc<IdentityLog<T, U>>,
        feed: Feed<KvDelivery>,
        snapshot: Arc<dyn SnapshotClaims>,
    ) -> Result<Arc<Residence>, HandlerError> {
        self.activate_with(log, feed, snapshot, false)
    }

    pub(super) fn activate_fenced<T: LogTransport, U: Trust + Send + Sync + 'static>(
        &self,
        log: Arc<IdentityLog<T, U>>,
        feed: Feed<KvDelivery>,
        snapshot: Arc<dyn SnapshotClaims>,
    ) -> Result<Arc<Residence>, HandlerError> {
        self.activate_with(log, feed, snapshot, true)
    }

    fn activate_with<T: LogTransport, U: Trust + Send + Sync + 'static>(
        &self,
        log: Arc<IdentityLog<T, U>>,
        feed: Feed<KvDelivery>,
        snapshot: Arc<dyn SnapshotClaims>,
        fenced: bool,
    ) -> Result<Arc<Residence>, HandlerError> {
        let mut running = self.slot.lock().unwrap();
        if running.is_some() {
            return Err(HandlerError::new(
                "hub_not_ready",
                "hub residence watch already installed",
            ));
        }
        let epochs = (!fenced)
            .then(|| crate::hub_epoch::Controller::new(log.clone()))
            .flatten()
            .zip(log.epoch_watch())
            .map(|(controller, feed)| {
                let watcher = controller.clone();
                let removal_wake = self.removal_wake.clone();
                let task = tokio::spawn(async move { watcher.watch(feed, removal_wake).await });
                (controller as Arc<dyn crate::hub_epoch::RemovalIntake>, task)
            });
        let permissions = tokio::spawn(Box::pin(log.clone().drive_recovery()));
        let service = Arc::new(Residence {
            sql: log.sql.clone(),
            box_id: log.box_id.to_string(),
            base: log.base,
            commits: log.commits.clone(),
            recovery_wake: Notify::new(),
            backend: log,
            snapshot,
            health: self.health.clone(),
            watched: RwLock::default(),
            node_overflow: Mutex::default(),
            clock: self.clock,
            role_leases: Arc::downgrade(&self.role_leases),
            link: Notify::new(),
            move_wake: Arc::downgrade(&self.move_wake),
            watches: self.watches.clone(),
        });
        *running = Some(Running {
            fenced,
            watch: tokio::spawn(service.clone().watch(feed, fenced)),
            recovery: (!fenced).then(|| tokio::spawn(service.clone().recover())),
            permissions,
            seed: None,
            epochs,
            service: service.clone(),
        });
        if running.as_ref().is_some_and(|hub| hub.epochs.is_some()) {
            self.removal_wake.notify_one();
        }
        if !fenced {
            self.role_leases.attach(Some(service.clone()));
            self.move_wake.attach_hub(Some(&service));
            if let Some(watches) = self.watches.upgrade() {
                watches.current_sessions.invalidate();
            }
        }
        Ok(service)
    }

    pub(super) fn start_seeds<T: LogTransport, U: Trust + Send + Sync + 'static>(
        &self,
        log: Arc<IdentityLog<T, U>>,
        seeds: Arc<crate::hub_switch::snapshot::Seeds>,
    ) {
        let mut slot = self.slot.lock().unwrap();
        let Some(running) = slot.as_mut() else {
            return;
        };
        running.seed = Some(tokio::spawn(async move {
            loop {
                let notified = log.commits.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !log.membership_ready() {
                    notified.await;
                    continue;
                }
                match seeds.write(&log, Instant::now() + BUDGET).await {
                    Ok(()) => return,
                    Err(error) if error.code == "store_unavailable" => return,
                    Err(error) => tracing::debug!(code = error.code, "snapshot seed deferred"),
                }
                tokio::select! { _ = notified => {}, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
            }
        }));
    }
}

pub(super) fn running_service(slot: &Mutex<Option<Running>>) -> Option<Arc<Residence>> {
    slot.lock()
        .unwrap()
        .as_ref()
        .filter(|running| !running.fenced)
        .map(|running| running.service.clone())
}

impl ProjectsHandler {
    fn device_removal_intake(&self) -> Option<Arc<dyn crate::hub_epoch::RemovalIntake>> {
        if self.health.origin.is_foreign() {
            return None;
        }
        let running = self.hub_residence.lock().unwrap();
        let (intake, _) = running.as_ref()?.epochs.as_ref()?;
        Some(intake.clone())
    }

    /// Only pull queued device removals while the hub can accept shared writes.
    /// While the hub is awaiting join confirmation, seeding, or otherwise
    /// cannot accept shared writes, every removal refuses and would drop and
    /// reopen the bus connection on each backoff tick.
    pub(super) fn has_device_removal_intake(&self) -> bool {
        self.health.hub.require_not_seeding().is_ok() && self.device_removal_intake().is_some()
    }

    pub(super) async fn hub_device_removed_batch(
        &self,
        items: &[&[u8]],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.device_removal_intake()
            .ok_or_else(not_ready)?
            .deliver_batch(items, deadline)
            .await
    }

    pub(super) fn residence(&self) -> Option<Arc<Residence>> {
        running_service(&self.hub_residence)
    }

    pub(super) fn with_agent_where_source<R>(
        &self,
        read: impl FnOnce(AgentWhereSource<'_>) -> R,
    ) -> R {
        with_agent_where_source(&self.hub_residence, &self.health, read)
    }

    pub(super) async fn stop_hub_residence(&self) {
        self.hub_residence_runtime().stop().await;
        self.hub_sql.wait().await;
    }
}

impl Runtime {
    pub(super) async fn stop(&self) {
        self.role_leases.attach(None);
        self.move_wake.attach_hub(None);
        let running = self.slot.lock().unwrap().take();
        if let Some(mut running) = running {
            if !running.fenced {
                if let Some(watches) = self.watches.upgrade() {
                    watches.current_sessions.invalidate();
                }
            }
            running.watch.abort();
            if let Some(recovery) = &running.recovery {
                recovery.abort();
            }
            running.permissions.abort();
            if let Some(seed) = &running.seed {
                seed.abort();
            }
            if let Some((_, epoch)) = &running.epochs {
                epoch.abort();
            }
            let _ = (&mut running.watch).await;
            if let Some(recovery) = &mut running.recovery {
                let _ = recovery.await;
            }
            let _ = (&mut running.permissions).await;
            if let Some(seed) = &mut running.seed {
                let _ = seed.await;
            }
            if let Some((_, epoch)) = &mut running.epochs {
                let _ = epoch.await;
            }
        }
    }
}

pub(super) fn with_agent_where_source<R>(
    slot: &Mutex<Option<Running>>,
    health: &HealthGauges,
    read: impl FnOnce(AgentWhereSource<'_>) -> R,
) -> R {
    match running_service(slot) {
        Some(residence) => residence.with_context(|context| read(AgentWhereSource::Hub(context))),
        None if hub_backend_selected(health) => read(AgentWhereSource::HubStarting),
        None => read(AgentWhereSource::Local),
    }
}

fn key(agent: &str) -> String {
    format!("residence.{agent}")
}

fn bad_record(message: &str) -> HandlerError {
    HandlerError::new("record_invalid", message)
}
fn not_ready() -> HandlerError {
    HandlerError::new("hub_not_ready", "hub residence has not caught up")
}
fn deferred(error: &HandlerError) -> bool {
    matches!(
        error.code.as_str(),
        "hub_unavailable"
            | "hub_not_ready"
            | "hub_membership_stale"
            | "epoch_key_unavailable"
            | "vault_unavailable"
            | "credential_unavailable"
            | "storage_error"
            | "hub_sql_timeout"
            | "store_unavailable"
            | "writer_unknown"
    )
}

impl Residence {
    pub(super) fn use_member_ids(&self, position: i64) -> std::collections::BTreeSet<String> {
        position
            .checked_sub(self.base)
            .and_then(|sequence| self.backend.current_members(sequence as u64))
            .into_iter()
            .flatten()
            .map(|(id, _)| id)
            .collect()
    }

    pub(crate) async fn settle_catalog_uses(
        self: &Arc<Self>,
        agent: &str,
    ) -> Result<(), HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let agent = agent.to_owned();
        let attempts = self
            .sql
            .run(deadline, "open_catalog_use_attempts", move |store| {
                Ok(store.open_catalog_use_attempts(&agent)?)
            })
            .await?;
        for entorhinal_core::hub_store::CatalogUseAttempt {
            attempt,
            incarnation,
            now,
        } in attempts
        {
            let replan = crate::catalog_use::replan(
                self.clone(),
                attempt.write.request_key.clone(),
                attempt.write.params_digest.clone(),
                incarnation,
                now,
            );
            if let Err(error) = self
                .backend
                .resume_catalog_use(&attempt, replan, deadline)
                .await
            {
                if self
                    .sql
                    .attempt(&attempt.write.request_key, deadline)
                    .await?
                    .is_some_and(|row| row.outcome.is_none())
                {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn not_ready(&self) -> HandlerError {
        self.health
            .hub
            .require_bucket()
            .err()
            .unwrap_or_else(not_ready)
    }

    pub(super) fn ready(&self) -> bool {
        self.ready_with(&self.watched.read().unwrap())
    }

    fn ready_with(&self, watched: &Watched) -> bool {
        self.health.hub.require_bucket().is_ok()
            && self.snapshot.hub_ready()
            && self.backend.membership_ready()
            && watched.initial
            && self
                .snapshot
                .required_keys()
                .iter()
                .all(|key| watched.revisions.contains_key(key) && !watched.held.contains(key))
    }

    fn fresh(&self, agent: &str, revision: Option<u64>) -> bool {
        if !self.ready() {
            return false;
        }
        let key = key(agent);
        let watched = self.watched.read().unwrap();
        self.health.hub.require_bucket().is_ok()
            && watched.initial
            && !watched.held.contains(&key)
            && revision.is_none_or(|revision| watched.revisions.get(&key) == Some(&revision))
    }

    pub(crate) fn with_context<R>(&self, read: impl FnOnce(&HubClaimContext<'_>) -> R) -> R {
        read(&HubClaimContext {
            local_box: &self.box_id,
            fresh: &|agent, revision| self.fresh(agent, revision),
            holder_current: &|holder, episode, position| {
                self.backend.membership_ready()
                    && position
                        .checked_sub(self.base)
                        .and_then(|sequence| self.backend.current_member(holder, sequence as u64))
                        == Some(episode)
            },
            seed_expected: &|agent| {
                self.snapshot
                    .claim(agent)
                    .is_some_and(|(_, generation)| generation > 0)
            },
        })
    }
}

pub(super) fn with_claim_context<R>(
    residence: Option<&Residence>,
    hub_selected: bool,
    read: impl FnOnce(Option<&HubClaimContext<'_>>) -> R,
) -> R {
    match residence {
        Some(residence) => residence.with_context(|context| read(Some(context))),
        None if hub_selected => read(Some(&HubClaimContext {
            local_box: "",
            fresh: &|_, _| false,
            holder_current: &|_, _, _| false,
            seed_expected: &|_| false,
        })),
        None => read(None),
    }
}

impl Residence {
    pub(super) fn box_id(&self) -> &str {
        &self.box_id
    }

    pub(super) async fn restore_claim(
        &self,
        agent: &str,
        deadline: Instant,
    ) -> Result<Option<(Record, String)>, HandlerError> {
        let cached = self.sql.cached(&key(agent), deadline).await?;
        if !self.fresh(agent, cached.as_ref().map(|row| row.revision))
            || cached.as_ref().is_some_and(|row| {
                row.integrity_failed || row.accepted_revision != Some(row.revision)
            })
        {
            return Err(not_ready());
        }
        let Some(row) = cached.filter(|row| row.body.is_some()) else {
            return Ok(None);
        };
        let wire = row.value.ok_or_else(not_ready)?;
        let record = UnverifiedRecord::parse(&key(agent), &wire)?;
        let body = serde_json::from_value(row.body.expect("filtered residence body"))
            .map_err(crate::invalid_params)?;
        Ok(Some((body, record.header().entry_id.clone())))
    }

    /// The computer that recorded where `agent` lives, when this computer can't
    /// verify the record because the two never paired. `None` while the watch
    /// isn't current: then any writer's key may still be on its way.
    pub(super) fn unmet_writer(&self, agent: &str) -> Option<String> {
        if !self.ready() {
            return None;
        }
        self.watched.read().unwrap().unmet.get(&key(agent)).cloned()
    }

    pub(super) async fn fence_restore_retirement(
        &self,
        agent: &str,
        entry_id: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        // A live watch may not have processed a move that has already landed.
        // Check the hub's current value before allowing a destructive write.
        let key = key(agent);
        let current = self.backend.kv_fence_entry(&key, deadline).await?;
        if let Some(current) = current {
            let cached = self.sql.cached(&key, deadline).await?;
            if let Some(bytes) = current.value.filter(|bytes| {
                cached.is_some_and(|row| {
                    row.accepted_revision == Some(current.revision)
                        && !row.integrity_failed
                        && row.value.as_ref() == Some(bytes)
                })
            }) {
                let record = UnverifiedRecord::parse(&key, &bytes)?;
                if record.header().entry_id == entry_id {
                    return Ok(());
                }
            }
        }
        Err(HandlerError::new(
            "plan_changed",
            "Fonso residence changed before retirement",
        ))
    }

    pub(super) async fn agent_creator(
        &self,
        agent: &str,
        through: i64,
        deadline: Instant,
    ) -> Result<Option<(String, u64)>, HandlerError> {
        let agent = agent.to_owned();
        self.sql
            .run(deadline, "hub_agent_creator", move |store| {
                Ok(store.hub_agent_creator_through(&agent, through)?)
            })
            .await
    }

    async fn created_agent(
        &self,
        request: &str,
        deadline: Instant,
    ) -> Result<Option<(i64, entorhinal_core::agent::AgentRow)>, HandlerError> {
        let request = request.to_owned();
        self.sql
            .run(deadline, "hub_created_agent", move |store| {
                Ok(store.hub_created_agent(&request)?)
            })
            .await
    }

    fn reset_role_watch(&self) {
        let mut watched = self.watched.write().unwrap();
        watched.initial = false;
        watched.incarnation += 1;
        watched.revisions.clear();
        watched.move_times.clear();
        self.link.notify_waiters();
    }

    /// Stop holding keys whose waiting delivery was dropped. The replay delivers
    /// each of them again if the bucket still has it, and otherwise nothing
    /// would ever settle the key.
    fn forget_dropped(&self, pending: &HashMap<String, HeldDelivery>) {
        let mut watched = self.watched.write().unwrap();
        watched.held.retain(|key| pending.contains_key(key));
        watched.unmet.retain(|key, _| pending.contains_key(key));
    }

    fn finish_initial_watch(&self) {
        let mut watched = self.watched.write().unwrap();
        if !watched.initial {
            watched.initial = true;
            self.link.notify_waiters();
            if let Some(wake) = self.move_wake.upgrade() {
                wake.hub_changed();
            }
        }
    }

    fn role_changed(&self, key: &str) {
        if let Some((name, leases)) = role_key_name(key).zip(self.role_leases.upgrade()) {
            leases.changed(name);
        }
    }

    async fn watch(self: Arc<Self>, mut feed: Feed<KvDelivery>, fenced: bool) {
        let mut pending: HashMap<String, HeldDelivery> = HashMap::new();
        let mut anchors = self.backend.anchor_changes();
        let mut retry = tokio::time::interval(Duration::from_secs(1));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        #[cfg(test)]
        let periodic_retry = !self
            .health
            .park_residence_periodic_retry
            .load(Ordering::Relaxed);
        #[cfg(not(test))]
        let periodic_retry = true;
        // The log can apply a computer's removal while this watch is still
        // judging a role record that replaces that computer as holder, so
        // re-judge the record when a commit arrives.
        let committed = self.commits.notified();
        tokio::pin!(committed);
        committed.as_mut().enable();
        let mut ready = false;
        let mut hub_installs = self.health.hub.movement.installs();
        loop {
            if !self.sql.available() {
                return;
            }
            let lease_retry = pending
                .values()
                .filter_map(|entry| entry.lease_retry_at)
                .min();
            let mut where_changed = false;
            tokio::select! {
                event = feed.next_event() => match event {
                    FeedEvent::BucketReset => {
                        self.reset_role_watch();
                        self.resync_where();
                        self.health.hub.wait_for_new_bucket().await;
                        pending.clear();
                        self.forget_dropped(&pending);
                        feed.replay();
                    }
                    FeedEvent::Connected | FeedEvent::Disconnected => {
                        let installs = self.health.hub.movement.installs();
                        if installs != hub_installs {
                            hub_installs = installs;
                            pending.clear();
                            self.watched.write().unwrap().role_seen.clear();
                        } else {
                            pending.retain(|key, _| role_key_name(key).is_none() && !key.starts_with("move.") && !is_node_signal(key));
                        }
                        self.reset_role_watch();
                        self.forget_dropped(&pending);
                    }
                    FeedEvent::Item(KvDelivery::CaughtUp) => {
                        if !fenced {
                            self.finish_initial_watch();
                        }
                    }
                    FeedEvent::Item(KvDelivery::Entry(entry)) => {
                        if fenced && !entry.key.starts_with("recovery.") {
                            continue;
                        }
                        if pending.get(&entry.key).is_none_or(|old| old.entry.revision <= entry.revision) {
                            let arrival_head = pending.remove(&entry.key)
                                .filter(|old| old.entry.revision == entry.revision)
                                .and_then(|old| old.arrival_head);
                            where_changed = self.observe_or_hold(HeldDelivery { entry, arrival_head, waiting_for_anchor: false, waiting_for_membership: false, lease_retry_at: None }, &mut pending).await;
                        }
                    }
                },
                Ok(()) = anchors.changed() => {
                    self.recovery_wake.notify_one();
                    // A roster change can change whether a remote holder has a verified box ID.
                    where_changed = ready;
                    let waiting: Vec<_> = pending.extract_if(|_, entry| entry.waiting_for_anchor).collect();
                    for (_, entry) in waiting {
                        where_changed |= self.observe_or_hold(entry, &mut pending).await;
                    }
                }
                _ = retry.tick(), if periodic_retry && pending.values().any(|entry| !entry.waiting_for_anchor && entry.lease_retry_at.is_none()) => {
                    let retrying: Vec<_> = pending.extract_if(|_, entry| !entry.waiting_for_anchor && entry.lease_retry_at.is_none()).collect();
                    for (_, entry) in retrying {
                        where_changed |= self.observe_or_hold(entry, &mut pending).await;
                    }
                }
                _ = &mut committed => {
                    committed.set(self.commits.notified());
                    committed.as_mut().enable();
                    // The log signals when its membership view becomes ready.
                    // Recheck deliveries deferred for that view without waiting for a retry tick.
                    let membership_ready = self.backend.membership_ready();
                    let retrying: Vec<_> = pending.extract_if(|_, entry| {
                        entry.lease_retry_at.is_some() || (membership_ready && entry.waiting_for_membership)
                    }).collect();
                    for (_, entry) in retrying {
                        where_changed |= self.observe_or_hold(entry, &mut pending).await;
                    }
                }
                _ = async {
                    let remaining = lease_retry.expect("armed lease retry").saturating_sub(self.role_clock_ms());
                    // The executor's time source can pause in suspend, unlike the lease clock.
                    tokio::time::sleep(Duration::from_millis(remaining.min(1_000))).await;
                }, if lease_retry.is_some() => {
                    let now = self.role_clock_ms();
                    let roles: Vec<_> = pending.extract_if(|_, entry| entry.lease_retry_at.is_some_and(|at| at <= now)).collect();
                    for (_, entry) in roles {
                        where_changed |= self.observe_or_hold(entry, &mut pending).await;
                    }
                }
            }
            let next_ready = self.ready();
            if where_changed || next_ready != ready {
                self.resync_where();
            }
            if next_ready && !ready {
                self.recovery_wake.notify_one();
                // The watch can catch up before the identity log does after a
                // restart or an outage. The move that `finish_initial_watch`
                // woke then found the hub not ready, so wake it again now.
                if let Some(wake) = self.move_wake.upgrade() {
                    wake.hub_changed();
                    wake.receiver_holds_changed();
                }
            }
            ready = next_ready;
        }
    }

    fn resync_where(&self) {
        if let Some(watches) = self.watches.upgrade() {
            watches.resync_all();
        }
    }

    async fn observe_or_hold(
        &self,
        mut delivery: HeldDelivery,
        pending: &mut HashMap<String, HeldDelivery>,
    ) -> bool {
        let key = delivery.entry.key.clone();
        if key.starts_with("recovery.") {
            if delivery.entry.operation == Operation::Put {
                let result = self
                    .backend
                    .observe_recovery(&key, delivery.entry.value.to_vec(), Instant::now() + BUDGET)
                    .await;
                if let Err(error) = result {
                    if !matches!(
                        error.code.as_str(),
                        "invalid_params"
                            | "signature_invalid"
                            | "recovery_scope_mismatch"
                            | "recovery_envelope_too_large"
                    ) {
                        pending.insert(key, delivery);
                    }
                }
            }
            return false;
        }
        let revision = delivery.entry.revision;
        let residence = key
            .strip_prefix("residence.")
            .is_some_and(entorhinal_core::agent::valid_agent_id);
        let before = (residence || key.starts_with("nodehold.")).then(|| {
            let watched = self.watched.read().unwrap();
            (
                watched.revisions.get(&key).copied(),
                watched.held.contains(&key),
            )
        });
        let deadline = Instant::now() + BUDGET;
        let mut result = self
            .observe_at(&delivery.entry, &mut delivery.arrival_head, deadline)
            .await;
        let mut move_time = None;
        if result.is_ok() && key.starts_with("move.") && delivery.entry.operation == Operation::Put
        {
            let accepted =
                self.watched.read().unwrap().revisions.get(&key) == Some(&delivery.entry.revision);
            if accepted {
                match self
                    .backend
                    .kv_published_at(&key, delivery.entry.revision, deadline)
                    .await
                {
                    Ok(time) => move_time = time,
                    Err(error) => result = Err(error),
                }
            }
        }
        delivery.lease_retry_at = result.as_ref().err().and_then(|error| {
            (error.code == "role_lease_awaiting_expiry")
                .then(|| error.detail.as_ref()?.get("until_ms")?.as_u64())
                .flatten()
        });
        delivery.waiting_for_anchor = result
            .as_ref()
            .is_err_and(|error| error.code == "writer_unknown");
        delivery.waiting_for_membership = result
            .as_ref()
            .is_err_and(|error| error.code == "hub_membership_stale");
        if delivery.waiting_for_anchor || delivery.lease_retry_at.is_some() {
            let held_key = key.clone();
            let revision = delivery.entry.revision;
            if let Err(error) = self
                .sql
                .run(deadline, "hold_hub_kv", move |store| {
                    Ok(store.hold_hub_kv(&held_key, revision)?)
                })
                .await
            {
                delivery.waiting_for_anchor = false;
                delivery.lease_retry_at = None;
                result = Err(error);
            }
        }
        let unmet = (residence && delivery.waiting_for_anchor)
            .then(|| UnverifiedRecord::parse(&key, &delivery.entry.value).ok())
            .flatten()
            .map(|record| record.header().writer.clone());
        let mut watched = self.watched.write().unwrap();
        if let Some(writer) = unmet {
            watched.unmet.insert(key.clone(), writer);
        } else {
            watched.unmet.remove(&key);
        }
        let settled = result.is_ok();
        if let Err(error) = result {
            // Losing the log or vault is not evidence that the value is bad.
            // Fence only the affected key and keep consuming the watch.
            watched.held.insert(delivery.entry.key.clone());
            tracing::debug!(target: "hub_residence", key = delivery.entry.key, code = error.code, "holding fleet KV delivery");
            pending.insert(delivery.entry.key.clone(), delivery);
        } else {
            watched.held.remove(&delivery.entry.key);
            if residence
                && delivery.entry.operation == Operation::Put
                && watched.revisions.get(&key) == Some(&revision)
            {
                self.recovery_wake.notify_one();
            }
            if key.starts_with("move.") {
                if delivery.entry.operation == Operation::Put
                    && watched.revisions.get(&key) == Some(&delivery.entry.revision)
                {
                    if let Some(ms) = move_time {
                        watched.move_times.insert(key.clone(), ms);
                    } else {
                        watched.move_times.remove(&key);
                    }
                } else if delivery.entry.operation != Operation::Put {
                    watched.move_times.remove(&key);
                }
            }
        }
        // A new put, delete or integrity refusal can change the answer. A
        // held revision can also change whether the cached answer is stale.
        let where_changed = before.is_some_and(|(old_revision, was_held)| {
            (settled && old_revision.is_none_or(|old| old < revision))
                || old_revision != watched.revisions.get(&key).copied()
                || was_held != watched.held.contains(&key)
        });
        drop(watched);
        // Notify only the affected role. Renewal events must not wake every
        // candidate on the machine.
        self.role_changed(&key);
        // A node deferred during replay can settle after the feed has drained.
        // Wake readers after the held state clears, not just at KV catch-up.
        if key.starts_with("move.")
            || key.starts_with("residence.")
            || (settled && is_node_signal(&key))
        {
            if let Some(wake) = self.move_wake.upgrade() {
                wake.hub_changed();
                // A checkpoint can clear the hold while its first Put is still
                // in flight. Reconcile again once our own record is visible.
                if settled && key.strip_prefix("nodehold.") == Some(self.box_id.as_str()) {
                    wake.receiver_holds_changed();
                }
            }
        }
        where_changed
    }

    #[cfg(test)]
    pub(super) async fn observe(
        &self,
        entry: &async_nats::jetstream::kv::Entry,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.observe_at(&entry.clone().into(), &mut None, deadline)
            .await
    }

    async fn observe_at(
        &self,
        entry: &WatchedEntry,
        arrival_head: &mut Option<u64>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        // Recovery has its own membership rules and machine-local evidence
        // table. It must not enter the residence cache that moves can carry.
        if entry.key.starts_with("recovery.") {
            return Ok(());
        }
        let _apply = timeout_at(deadline, self.health.hub.movement.residence_apply.lock())
            .await
            .map_err(|_| not_ready())?;
        self.health.hub.require_bucket()?;
        let key = entry.key.as_str();
        let revision = entry.revision;
        let value: &[u8] = match entry.operation {
            Operation::Put => &entry.value,
            Operation::Delete => b"DEL",
            Operation::Purge => b"PURGE",
        };
        let old = self.sql.cached(key, deadline).await?;
        if let Some(old) = &old {
            if revision == old.revision && old.integrity_failed {
                return Ok(());
            }
            if revision < old.revision {
                return self
                    .observe_lower_revision(key, entry, value, old, deadline)
                    .await;
            }
            if revision == old.revision && old.accepted_revision == Some(revision) {
                if old.value.as_deref() == Some(value)
                    && old.body.is_some() == (entry.operation == Operation::Put)
                {
                    self.accept(key, revision, value, old.body.as_ref(), deadline)
                        .await?;
                } else {
                    self.refuse(key, revision, "revision_bytes_differ", deadline)
                        .await?;
                }
                return Ok(());
            }
        }
        if entry.operation != Operation::Put {
            if self.delete_allowed(key, old.as_ref(), deadline).await? {
                self.accept(key, revision, value, None, deadline).await?;
            } else {
                self.refuse(key, revision, "delete_forbidden", deadline)
                    .await?;
            }
            return Ok(());
        }
        if key.starts_with("move.") || is_node_signal(key) {
            match self
                .judge_move_signal(key, value, old.as_ref(), deadline)
                .await
            {
                Ok(accepted) => {
                    self.accept(key, revision, value, Some(&accepted.body), deadline)
                        .await?;
                    self.backend
                        .record_applied(&accepted.record, revision, deadline)
                        .await
                        .ok();
                    return Ok(());
                }
                Err(error) if deferred(&error) => return Err(error),
                Err(error) => return self.refuse(key, revision, &error.code, deadline).await,
            }
        }
        let (name, role) = if let Some(role) = key.strip_prefix("role.") {
            if !role_leases::valid_role(role) {
                return self
                    .refuse(key, revision, "invalid_role_name", deadline)
                    .await;
            }
            (role, true)
        } else if let Some(agent) = key.strip_prefix("residence.") {
            if !entorhinal_core::agent::valid_agent_id(agent) {
                return self
                    .refuse(key, revision, "invalid_agent_id", deadline)
                    .await;
            }
            (agent, false)
        } else if let Some(name) = role_key_name(key) {
            return self
                .observe_role_signal(key, name, value, revision, deadline)
                .await;
        } else {
            return Ok(());
        };
        let result = if role {
            self.judge_role(name, key, value, old.as_ref(), deadline)
                .await
        } else {
            self.judge(name, key, value, old.as_ref(), arrival_head, deadline)
                .await
        };
        match result {
            Ok(accepted) => {
                self.accept(key, revision, value, Some(&accepted.body), deadline)
                    .await?;
                if let Err(error) = self
                    .backend
                    .record_applied(&accepted.record, revision, deadline)
                    .await
                {
                    tracing::debug!(target: "hub_residence", key, revision, code = error.code, "could not settle applied residence");
                }
                Ok(())
            }
            Err(error) if deferred(&error) || error.code == "role_lease_awaiting_expiry" => {
                Err(error)
            }
            Err(error) => self.refuse(key, revision, &error.code, deadline).await,
        }
    }

    async fn accept(
        &self,
        key: &str,
        revision: u64,
        value: &[u8],
        body: Option<&Value>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let saved_key = key.to_owned();
        let value = value.to_vec();
        let body = body.cloned();
        let now = (self.clock)();
        if self
            .sql
            .run(deadline, "record_hub_kv", move |store| {
                Ok(
                    store.record_hub_kv(
                        &saved_key,
                        revision,
                        Some((&value, body.as_ref())),
                        now,
                    )?,
                )
            })
            .await?
        {
            let mut watched = self.watched.write().unwrap();
            watched.revisions.insert(key.into(), revision);
            if key.starts_with("role.") {
                let seen = watched
                    .role_seen
                    .entry(key.into())
                    .or_insert((revision, self.role_clock_ms()));
                if seen.0 != revision {
                    *seen = (revision, self.role_clock_ms());
                }
            }
        }
        Ok(())
    }

    async fn observe_lower_revision(
        &self,
        key: &str,
        entry: &WatchedEntry,
        value: &[u8],
        old: &HubKvCached,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let revision = entry.revision;
        if entry.operation != Operation::Put
            || old.integrity_failed
            || old.accepted_revision != Some(old.revision)
        {
            tracing::warn!(
                target: "hub_residence",
                key,
                delivered_revision = revision,
                cached_revision = old.revision,
                reason = "not_accepted_put",
                "ignoring lower hub KV revision"
            );
            return Ok(());
        }
        let (Some(old_value), Some(old_body)) = (old.value.as_deref(), old.body.as_ref()) else {
            tracing::warn!(
                target: "hub_residence",
                key,
                delivered_revision = revision,
                cached_revision = old.revision,
                reason = "missing_cached_body",
                "ignoring lower hub KV revision"
            );
            return Ok(());
        };
        let Ok(prior_record) = UnverifiedRecord::parse(key, old_value) else {
            tracing::warn!(
                target: "hub_residence",
                key,
                delivered_revision = revision,
                cached_revision = old.revision,
                reason = "invalid_cached_record",
                "ignoring lower hub KV revision"
            );
            return Ok(());
        };
        let prior_header = prior_record.header();

        if let Some(role) = key.strip_prefix("role.") {
            if !role_leases::valid_role(role) {
                tracing::warn!(
                    target: "hub_residence",
                    key,
                    delivered_revision = revision,
                    cached_revision = old.revision,
                    reason = "invalid_role_name",
                    "ignoring lower hub KV revision"
                );
                return Ok(());
            }
            let Ok(prior) = serde_json::from_value::<role_leases::Record>(old_body.clone()) else {
                tracing::warn!(
                    target: "hub_residence",
                    key,
                    delivered_revision = revision,
                    cached_revision = old.revision,
                    reason = "invalid_cached_role",
                    "ignoring lower hub KV revision"
                );
                return Ok(());
            };
            let accepted = match self.backend.verify(key, value, deadline).await {
                Ok(accepted) => accepted,
                Err(error) if deferred(&error) => return Err(error),
                Err(error) => {
                    tracing::warn!(
                        target: "hub_residence",
                        key,
                        delivered_revision = revision,
                        cached_revision = old.revision,
                        code = error.code,
                        "ignoring unverified lower hub KV revision for role lease"
                    );
                    return Ok(());
                }
            };
            let Ok(body) = serde_json::from_value::<role_leases::Record>(accepted.body.clone())
            else {
                tracing::warn!(
                    target: "hub_residence",
                    key,
                    delivered_revision = revision,
                    cached_revision = old.revision,
                    reason = "invalid_role_body",
                    "ignoring lower hub KV revision"
                );
                return Ok(());
            };
            // Only rebase a role lease when the verified record carries the
            // exact same authority state and signer (an earlier renewal lost
            // by an unsynced hub crash). Any change in generation, holder,
            // episode, or signer is treated as a rollback and stays fenced.
            if body == prior
                && accepted.record.header().writer == prior_header.writer
                && accepted.record.header().writer_ep == prior_header.writer_ep
            {
                if self
                    .rebase_accepted(key, old.revision, revision, value, &accepted.body, deadline)
                    .await?
                {
                    tracing::warn!(
                        target: "hub_residence",
                        key,
                        delivered_revision = revision,
                        cached_revision = old.revision,
                        gen = body.gen,
                        "rebased unchanged role lease after lower hub KV revision"
                    );
                }
            } else {
                tracing::warn!(
                    target: "hub_residence",
                    key,
                    delivered_revision = revision,
                    cached_revision = old.revision,
                    delivered_gen = body.gen,
                    cached_gen = prior.gen,
                    reason = "authority_differs",
                    "ignoring lower hub KV revision"
                );
            }
            return Ok(());
        }

        // This computer is the sole author of its own node advertisement and
        // receiver-hold keys. Rebase them within the same membership episode so
        // an unsynced hub crash does not wedge publish_node / publish_node_holds,
        // while keeping peer node records and signed authority keys strictly
        // monotonic.
        let own_node_signal = key == crate::hub_moves::node_key(&self.box_id)
            || key == crate::hub_moves::node_hold_key(&self.box_id);
        if own_node_signal {
            let accepted = match self.judge_move_signal(key, value, None, deadline).await {
                Ok(accepted) => accepted,
                Err(error) if deferred(&error) => return Err(error),
                Err(error) => {
                    tracing::warn!(
                        target: "hub_residence",
                        key,
                        delivered_revision = revision,
                        cached_revision = old.revision,
                        code = error.code,
                        "ignoring unverified lower hub KV revision for own node record"
                    );
                    return Ok(());
                }
            };
            if accepted.record.header().writer == self.box_id
                && accepted.record.header().writer_ep == prior_header.writer_ep
            {
                if self
                    .rebase_accepted(key, old.revision, revision, value, &accepted.body, deadline)
                    .await?
                {
                    tracing::warn!(
                        target: "hub_residence",
                        key,
                        delivered_revision = revision,
                        cached_revision = old.revision,
                        "rebased own node record after lower hub KV revision"
                    );
                }
            } else {
                tracing::warn!(
                    target: "hub_residence",
                    key,
                    delivered_revision = revision,
                    cached_revision = old.revision,
                    reason = "episode_differs",
                    "ignoring lower hub KV revision for own node record"
                );
            }
            return Ok(());
        }

        tracing::warn!(
            target: "hub_residence",
            key,
            delivered_revision = revision,
            cached_revision = old.revision,
            "ignoring lower hub KV revision"
        );
        Ok(())
    }

    async fn rebase_accepted(
        &self,
        key: &str,
        expected_old_revision: u64,
        revision: u64,
        value: &[u8],
        body: &Value,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let saved_key = key.to_owned();
        let value = value.to_vec();
        let body = body.clone();
        let now = (self.clock)();
        let updated = self
            .sql
            .run(deadline, "rebase_hub_kv", move |store| {
                Ok(store.rebase_hub_kv(
                    &saved_key,
                    expected_old_revision,
                    revision,
                    &value,
                    &body,
                    now,
                )?)
            })
            .await?;
        if updated {
            let mut watched = self.watched.write().unwrap();
            watched.revisions.insert(key.into(), revision);
            if key.starts_with("role.") {
                watched
                    .role_seen
                    .insert(key.into(), (revision, self.role_clock_ms()));
            }
            drop(watched);
            self.link.notify_waiters();
        }
        Ok(updated)
    }

    async fn refuse(
        &self,
        key: &str,
        revision: u64,
        code: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let saved_key = key.to_owned();
        let now = (self.clock)();
        if self
            .sql
            .run(deadline, "record_hub_kv", move |store| {
                Ok(store.record_hub_kv(&saved_key, revision, None, now)?)
            })
            .await?
        {
            self.watched.write().unwrap().revisions.remove(key);
            self.health
                .hub
                .kv_records_refused
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(target: "hub_residence", key, revision, code, "refused fleet KV revision");
        }
        Ok(())
    }

    async fn delete_allowed(
        &self,
        key: &str,
        old: Option<&HubKvCached>,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        if let Some(mint) = key
            .strip_prefix("wrap.")
            .and_then(|rest| rest.split('.').nth(1))
        {
            let epoch = self
                .sql
                .cached("epoch", deadline)
                .await?
                .and_then(|row| row.body);
            return Ok(epoch
                .as_ref()
                .and_then(committed_mint)
                .is_some_and(|current| current != mint));
        }
        Ok(delete_allowed_without_epoch(
            key,
            old.and_then(|row| row.body.as_ref()),
        ))
    }

    async fn judge(
        &self,
        agent: &str,
        key: &str,
        bytes: &[u8],
        old: Option<&HubKvCached>,
        arrival_head: &mut Option<u64>,
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        check_kv_size(key, bytes.len())?;
        let mut accepted = self.backend.verify(key, bytes, deadline).await?;
        let body: Record =
            serde_json::from_value(accepted.body.clone()).map_err(crate::invalid_params)?;
        let previous = old
            .and_then(|old| old.body.as_ref())
            .cloned()
            .map(serde_json::from_value::<Record>)
            .transpose()
            .map_err(crate::invalid_params)?;
        if body.holder.archive_id().is_some() && !body.valid_archive() {
            return Err(bad_record("invalid archive residence body"));
        }
        let ordinary_first = body.gen == 1 && !body.forced && body.seeded != Some(true);
        let mut creator = if ordinary_first {
            self.agent_creator(agent, i64::MAX, deadline).await?
        } else {
            None
        };
        let mut seed = self.snapshot.claim(agent);
        let predecessor_current = body.forced
            && previous.as_ref().is_some_and(|prior| {
                prior.gen.checked_add(1) == Some(body.gen)
                    && prior.holder.computer().is_some_and(|holder| {
                        self.backend.current_member(holder, accepted.applied)
                            == Some(prior.holder_ep)
                    })
            });
        if arrival_head.is_some()
            || (ordinary_first && creator.is_none() && seed.is_none())
            || (body.seeded == Some(true) && seed.is_none())
            || predecessor_current
        {
            // KV can deliver a create, seed or forced take before the log
            // delivers the entry that makes it admissible.
            let head = if let Some(head) = *arrival_head {
                head
            } else {
                let head = self.backend.log_head(deadline).await?;
                *arrival_head = Some(head);
                head
            };
            self.backend.wait_through(head, deadline).await?;
            if ordinary_first {
                let through = i64::try_from(head)
                    .ok()
                    .and_then(|head| self.base.checked_add(head))
                    .ok_or_else(|| bad_record("hub log head is out of range"))?;
                creator = self.agent_creator(agent, through, deadline).await?;
            }
            seed = self.snapshot.claim(agent);
            accepted = self.backend.verify(key, bytes, deadline).await?;
        }
        let header = accepted.record.header();
        if body.writer != header.writer
            || body.v != 1
            || body.gen < 1
            || (body.forced && body.seeded == Some(true))
        {
            return Err(bad_record("invalid residence body"));
        }
        let consecutive = previous
            .as_ref()
            .filter(|old| old.gen.checked_add(1) == Some(body.gen));
        let is_current = |holder: &str, episode: u64| {
            self.backend.current_member(holder, accepted.applied) == Some(episode)
        };
        let writer_current = is_current(&header.writer, header.writer_ep);
        let historical =
            self.backend
                .episode_closed(&header.writer, header.writer_ep, accepted.applied)
                && consecutive.is_none();
        if !writer_current && !historical {
            self.backend.require_known_member(
                &header.writer,
                header.writer_ep,
                accepted.applied,
            )?;
        }
        let self_named = body.holder.computer() == Some(header.writer.as_str())
            && body.holder_ep == header.writer_ep;
        // The only record that may directly follow an archived residence is a
        // restore: an ordinary claim by a current member naming itself as the
        // holder. This check runs after the writer membership catch-up above,
        // so a restore by a member whose join entry has not been applied yet
        // waits for it instead of being refused for good. A non-consecutive
        // record over an archive is left to the ordinary rules below: this
        // computer may have missed the restore and later records.
        if consecutive.is_some_and(|old| old.holder.archive_id().is_some())
            && (body.forced || body.seeded == Some(true) || !self_named || !writer_current)
        {
            return Err(bad_record("cannot replace an archived residence"));
        }
        if body.forced {
            if let Some((prior, holder)) =
                consecutive.and_then(|prior| prior.holder.computer().map(|holder| (prior, holder)))
            {
                // A first snapshot can remember a Fonso on a computer that
                // has never belonged to this group. That signed place is
                // enough evidence to take it if the old holder isn't current.
                if prior.seeded != Some(true) || seed != Some((Some(holder.into()), prior.gen)) {
                    self.backend
                        .require_known_member(holder, prior.holder_ep, accepted.applied)?;
                }
            }
        }
        if (!writer_current && !historical)
            || previous.as_ref().is_some_and(|old| old.gen >= body.gen)
        {
            return Err(bad_record(
                "residence writer is not eligible or generation did not advance",
            ));
        }
        let valid = if body.forced {
            body.gen > 1
                && self_named
                && consecutive.is_none_or(|old| {
                    old.holder
                        .computer()
                        .is_some_and(|holder| !is_current(holder, old.holder_ep))
                })
        } else if body.seeded == Some(true) {
            previous.is_none()
                && body.holder_ep == 0
                && seed == Some((body.holder.computer().map(str::to_owned), body.gen))
        } else if body.gen == 1 {
            self_named
                && (creator == Some((header.writer.clone(), header.writer_ep))
                    || (creator.is_none() && seed == Some((None, 0))))
        } else {
            consecutive.is_none_or(|old| {
                // A restore over an archive already passed the archive check above.
                old.holder.archive_id().is_some()
                    || (old.holder.computer() == Some(header.writer.as_str())
                        && header.writer_ep == old.holder_ep)
            })
        };
        if !valid {
            return Err(bad_record("residence body is not authorized"));
        }
        Ok(accepted)
    }

    async fn judge_role(
        &self,
        name: &str,
        key: &str,
        bytes: &[u8],
        old: Option<&HubKvCached>,
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        check_kv_size(key, bytes.len())?;
        let mut accepted = self.backend.verify(key, bytes, deadline).await?;
        let body: role_leases::Record = serde_json::from_value(accepted.body.clone())
            .map_err(|error| bad_record(&error.to_string()))?;
        let previous = old
            .and_then(|row| row.body.as_ref())
            .cloned()
            .map(serde_json::from_value::<role_leases::Record>)
            .transpose()
            .map_err(crate::invalid_params)?;
        if body.forced
            && previous.as_ref().is_some_and(|prior| {
                prior.gen.checked_add(1) == Some(body.gen)
                    && prior.holder.as_deref().is_some_and(|holder| {
                        self.backend.current_member(holder, accepted.applied)
                            == Some(prior.holder_ep)
                    })
            })
        {
            // A forced write can arrive before the membership entry closing
            // the previous holder's episode reaches this computer's log tail.
            let head = self.backend.log_head(deadline).await?;
            self.backend.wait_through(head, deadline).await?;
            accepted = self.backend.verify(key, bytes, deadline).await?;
        }
        let header = accepted.record.header();
        let current = |holder: &str, episode| {
            self.backend.current_member(holder, accepted.applied) == Some(episode)
        };
        let writer_current = current(&header.writer, header.writer_ep);
        let historical =
            self.backend
                .episode_closed(&header.writer, header.writer_ep, accepted.applied);
        if !writer_current && !historical {
            self.backend.require_known_member(
                &header.writer,
                header.writer_ep,
                accepted.applied,
            )?;
        }
        if body.forced {
            if let Some(prior) = previous
                .as_ref()
                .filter(|prior| prior.gen.checked_add(1) == Some(body.gen))
            {
                if let Some(holder) = &prior.holder {
                    self.backend
                        .require_known_member(holder, prior.holder_ep, accepted.applied)?;
                }
            }
        }
        let seed = self.snapshot.role(name);
        if !role_leases::accepts(
            &body,
            previous.as_ref(),
            header,
            writer_current,
            historical,
            seed,
            current,
        ) {
            return Err(bad_record("role body is not authorized"));
        }
        if let Some((prior, holder)) = previous
            .as_ref()
            .and_then(|prior| prior.holder.as_deref().map(|holder| (prior, holder)))
        {
            // A self-acquire is not an owner-authorized handback. Check the
            // predecessor's local lease window, not the sender's clock or roster.
            if !body.forced
                && prior.gen.checked_add(1) == Some(body.gen)
                && body.holder.as_deref() == Some(&header.writer)
                && holder != header.writer
                && !self
                    .backend
                    .episode_closed(holder, prior.holder_ep, accepted.applied)
            {
                if let Some(until_ms) =
                    self.role_lease_deadline(key, old.and_then(|row| row.accepted_revision))
                {
                    let mut error = HandlerError::new(
                        "role_lease_awaiting_expiry",
                        "previous role lease has not expired here",
                    );
                    error.detail = Some(json!({"until_ms": until_ms}));
                    return Err(error);
                }
            }
        }
        Ok(accepted)
    }

    fn role_clock_ms(&self) -> u64 {
        self.role_leases
            .upgrade()
            .map_or_else(role_leases::monotonic_ms, |leases| leases.now())
    }

    pub(super) fn role_lease_is_live(&self, role: &str, revision: u64) -> bool {
        // A read must not start a new expiry window or change takeover timing.
        let now = self.role_clock_ms();
        self.watched
            .read()
            .unwrap()
            .role_seen
            .get(&format!("role.{role}"))
            .is_some_and(|&(seen_revision, seen_at)| {
                seen_revision == revision && seen_at.saturating_add(role_leases::LEASE_MS) > now
            })
    }

    #[cfg(test)]
    pub(super) fn role_seen_snapshot(&self) -> HashMap<String, (u64, u64)> {
        self.watched.read().unwrap().role_seen.clone()
    }

    fn role_lease_deadline(&self, key: &str, revision: Option<u64>) -> Option<u64> {
        let now = self.role_clock_ms();
        let mut watched = self.watched.write().unwrap();
        let revision = revision.expect("cached role body has an accepted revision");
        let seen = watched
            .role_seen
            .entry(key.into())
            .or_insert((revision, now));
        if seen.0 != revision {
            *seen = (revision, now);
        }
        let until = seen.1.saturating_add(role_leases::LEASE_MS);
        (until > now).then_some(until)
    }
}

impl Residence {
    // Served role reads are already running inside the tracked read job.
    pub(super) fn role_on_blocking(
        &self,
        store: &RegistryStore,
        name: &str,
    ) -> Result<role_leases::Observation, HandlerError> {
        let key = format!("role.{name}");
        let row = store.hub_kv_cached(&key)?;
        let applied = crate::hub_identity_log::hub_sequence(
            self.base,
            store.identity_log_status()?.last_applied_position,
        )?;
        self.role_observation(name, &key, row, applied, None)
    }

    fn role_observation(
        &self,
        name: &str,
        key: &str,
        row: Option<HubKvCached>,
        applied: u64,
        local_episode: Option<u64>,
    ) -> Result<role_leases::Observation, HandlerError> {
        let watched = self.watched.read().unwrap();
        let revision = row.as_ref().map_or(0, |row| row.revision);
        let ready = self.ready_with(&watched)
            && !watched.held.contains(key)
            && row.as_ref().map_or_else(
                || self.snapshot.role(name).is_none_or(|(_, gen)| gen == 0),
                |row| !row.integrity_failed && watched.revisions.get(key) == Some(&revision),
            );
        let record = row
            .and_then(|row| row.body)
            .map(serde_json::from_value::<role_leases::Record>)
            .transpose()
            .map_err(crate::invalid_params)?;
        Ok(role_leases::Observation {
            ready,
            watch: (
                watched.incarnation,
                self.health
                    .hub_membership_incarnation
                    .load(Ordering::Acquire),
            ),
            revision,
            local_episode,
            holder_current: record.as_ref().is_some_and(|record| {
                record.holder.as_deref().is_some_and(|holder| {
                    crate::hub_membership::box_id(holder)
                        && self.backend.current_member(holder, applied) == Some(record.holder_ep)
                })
            }),
            holder_removed: record.as_ref().is_some_and(|record| {
                record.holder.as_deref().is_some_and(|holder| {
                    crate::hub_membership::box_id(holder)
                        && self
                            .backend
                            .episode_closed(holder, record.holder_ep, applied)
                })
            }),
            record,
        })
    }
}

#[async_trait]
impl role_leases::Backend for Residence {
    fn local_box(&self) -> &str {
        &self.box_id
    }

    async fn role_high_water(&self, name: &str, deadline: Instant) -> Result<i64, HandlerError> {
        let name = name.to_owned();
        self.sql
            .run(deadline, "role_gen_high_water", move |store| {
                Ok(store.role_gen_high_water(&name)?)
            })
            .await
    }

    async fn role(
        &self,
        name: &str,
        deadline: Instant,
    ) -> Result<role_leases::Observation, HandlerError> {
        let key = format!("role.{name}");
        let row = self.sql.cached(&key, deadline).await?;
        let applied = self.backend.applied(deadline).await?;
        let local_episode = match self.backend.writer_episode(deadline).await {
            Ok(episode) => Some(episode),
            Err(error) if matches!(error.code.as_str(), "hub_not_ready" | BUCKET_RESET) => None,
            Err(error) => return Err(error),
        };
        self.role_observation(name, &key, row, applied, local_episode)
    }

    fn link_events(&self) -> (&Notify, &Notify) {
        (&self.link, &self.commits)
    }

    async fn preferred(
        &self,
        role: &str,
        deadline: Instant,
    ) -> Result<Option<role_leases::Preferred>, HandlerError> {
        self.cached_preference(role, deadline).await
    }

    async fn handback(
        &self,
        role: &str,
        box_id: &str,
        deadline: Instant,
    ) -> Result<Option<role_leases::CandidateRequest>, HandlerError> {
        self.cached_handback(role, box_id, deadline).await
    }

    async fn reread_offer(
        &self,
        role: &str,
        target: &role_leases::Preferred,
        gen: i64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        self.reread_role_offer(role, target, gen, deadline).await
    }

    async fn read_handback_revision(
        &self,
        role: &str,
        box_id: &str,
        deadline: Instant,
    ) -> Result<Option<u64>, HandlerError> {
        self.live_handback_revision(role, box_id, deadline).await
    }

    async fn put_handback(
        &self,
        role: &str,
        gen: i64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.request_role_handback(role, gen, deadline).await
    }

    async fn delete_handback(
        &self,
        role: &str,
        box_id: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.delete_role_handback(role, box_id, revision, deadline)
            .await
    }

    async fn write(
        &self,
        role: &str,
        change: &role_leases::Change,
        deadline: Instant,
    ) -> Result<role_leases::Confirmed, HandlerError> {
        if let Some(refusal) = self.health.fence.refusal() {
            return Err(refusal);
        }
        self.health.hub.require_bucket()?;
        if let Some(expected) = change.vacancy_preference {
            let competing = self
                .live_preference(role, deadline)
                .await?
                .filter(|p| p.box_id != self.box_id)
                .map_or(0, |p| p.revision);
            if competing != expected {
                return Err(HandlerError::new(
                    "revision_moved",
                    "the role preference changed",
                ));
            }
        }
        let key = format!("role.{role}");
        let body = json!(change.body);
        let digest = hub_write::params_digest(change.step, &json!([key, change.expected, body]))?;
        let request = hub_write::Request {
            request_key: &change.request_key,
            params_digest: &digest,
            writer: &self.box_id,
            writer_ep: change.writer_ep,
        };
        let step = Step {
            name: change.step.into(),
            key,
            expected: change.expected,
            payload: Payload::Record {
                kind: "role".into(),
                body,
                snapshot_id: None,
            },
        };
        let landed = self
            .backend
            .write(&request, &step, None, None, deadline)
            .await?;
        let revision = landed
            .position
            .ok_or_else(|| bad_record("landed role write has no revision"))?;
        self.raise_role_gen(role, change.body.gen, deadline).await?;
        let sent_ms = self
            .sql
            .attempt(&change.request_key, deadline)
            .await?
            .map(|row| hub_write::landed_send_ms(&row, &landed))
            .transpose()?
            .flatten();
        Ok(role_leases::Confirmed { revision, sent_ms })
    }
}

struct HeldDelivery {
    entry: WatchedEntry,
    arrival_head: Option<u64>,
    waiting_for_anchor: bool,
    waiting_for_membership: bool,
    lease_retry_at: Option<u64>,
}

pub(super) fn committed_mint(epoch: &Value) -> Option<&str> {
    match epoch["state"].as_str()? {
        "committed" => epoch["mint_id"].as_str(),
        "pending" => epoch["base_mint_id"].as_str(),
        _ => None,
    }
}

fn is_node_signal(key: &str) -> bool {
    key.starts_with("node.") || key.starts_with("nodehold.")
}

pub(super) fn delete_allowed_without_epoch(key: &str, last: Option<&Value>) -> bool {
    let Some((kind, suffix)) = key.split_once('.') else {
        return false;
    };
    !suffix.is_empty()
        && match kind {
            "wrapreq" | "rolehandback" | "wrapjoin" => true,
            "move" => last
                .is_some_and(|body| matches!(body["state"].as_str(), Some("released" | "aborted"))),
            _ => false,
        }
}

/// Runs the normal agent mutation, captures its log entry, and rolls back the
/// transaction. A rebase uses the ID and timestamp from the persisted log entry
/// and the avatar already drawn for the request.
pub(super) type CreatePreview =
    Arc<dyn Fn(&RegistryStore, Option<&Value>) -> Result<Value, HandlerError> + Send + Sync>;

pub(super) fn create_after_image(body: &Value) -> Option<&Value> {
    if body["op"] == CREATE {
        Some(body)
    } else if body["op"] == "project.shared" && body["agents"][0]["op"] == CREATE {
        body["agents"].get(0)
    } else {
        None
    }
}

struct CreateReplan<'a> {
    residence: &'a Residence,
    preview: CreatePreview,
}

impl CreateReplan<'_> {
    async fn body(&self, saved: Option<Value>, deadline: Instant) -> Result<Value, HandlerError> {
        let preview = self.preview.clone();
        let body = self
            .residence
            .sql
            .run(deadline, "preview_agent_create", move |store| {
                preview(store, saved.as_ref())
            })
            .await?;
        if body["op"] == "project.shared" {
            match self.residence.backend.check_head_handover(deadline).await {
                Ok(()) => (),
                Err(error) if crate::head_handover::bundle_unsupported(&error) => {
                    // The preview rolled back. Publish only the already-drawn
                    // head and let its residence holder adopt the reports.
                    return create_after_image(&body).cloned().ok_or_else(|| {
                        bad_record("head handover preview has no create after-image")
                    });
                }
                Err(error) => return Err(error),
            }
        }
        Ok(body)
    }
}

impl LogReplan for CreateReplan<'_> {
    fn wait_for_head(
        &self,
        head: u64,
        deadline: Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<(), HandlerError>> {
        Box::pin(self.residence.backend.wait_through(head, deadline))
    }

    fn after_image(
        &self,
        saved: Value,
        _id: String,
        deadline: Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<Replanned, HandlerError>> {
        Box::pin(async move {
            match self.body(Some(saved), deadline).await {
                Ok(body) => Ok(Replanned::Body(body)),
                Err(error) if deferred(&error) => Err(error),
                Err(error) => Ok(Replanned::Refused(error)),
            }
        })
    }
}

// A placeholder passed only when an existing attempt already holds the
// persisted bytes: the writer resends those bytes, and this step's own
// payload (an empty delete) is never sent.
fn resume_only() -> Step {
    Step {
        name: String::new(),
        key: LOG_KEY.into(),
        expected: 0,
        payload: Payload::Delete,
    }
}

impl Residence {
    async fn request_episode(
        &self,
        attempt: Option<&entorhinal_core::hub_store::HubAttempt>,
        deadline: Instant,
    ) -> Result<u64, HandlerError> {
        if let Some(attempt) = attempt {
            let record = UnverifiedRecord::parse(&attempt.write.key, &attempt.write.value)?;
            if record.header().writer != self.box_id {
                return Err(bad_record(
                    "saved residence writer differs from this computer",
                ));
            }
            Ok(record.header().writer_ep)
        } else {
            self.backend.writer_episode(deadline).await
        }
    }

    async fn create_write(
        &self,
        request_key: &str,
        digest: &str,
        attempt: Option<&entorhinal_core::hub_store::HubAttempt>,
        preview: Option<CreatePreview>,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        if let Some(attempt) = attempt {
            if attempt.write.params_digest != digest {
                return Err(HandlerError::new(
                    "request_key_conflict",
                    "request key has different arguments",
                ));
            }
        } else if !self.ready() {
            return Err(self.not_ready());
        }
        let writer_ep = self.request_episode(attempt, deadline).await?;
        let replan = preview.map(|preview| CreateReplan {
            residence: self,
            preview,
        });
        let first = if attempt.is_some() {
            resume_only()
        } else {
            let expected = self.backend.applied(deadline).await?;
            let replan = replan
                .as_ref()
                .ok_or_else(|| bad_record("create preview missing"))?;
            let body = replan.body(None, deadline).await?;
            let kind = if body["op"] == "project.shared" {
                "project.shared"
            } else {
                CREATE
            };
            Step {
                name: CREATE.into(),
                key: LOG_KEY.into(),
                expected,
                payload: Payload::Record {
                    kind: kind.into(),
                    body,
                    snapshot_id: None,
                },
            }
        };
        let next = |saved: &Value| {
            let agent = create_after_image(saved)
                .and_then(|entry| entry["agent_id"].as_str())
                .filter(|id| entorhinal_core::agent::valid_agent_id(id))
                .ok_or_else(|| bad_record("saved create has no valid Fonso id"))?;
            Ok(Record::new(&self.box_id, writer_ep, 1, false).step(CREATE_KV, key(agent), 0))
        };
        self.backend
            .write(
                &hub_write::Request {
                    request_key,
                    params_digest: digest,
                    writer: &self.box_id,
                    writer_ep,
                },
                &first,
                Some(&next),
                replan.as_ref().map(|plan| plan as &dyn LogReplan),
                deadline,
            )
            .await
    }

    pub(super) async fn create(
        &self,
        request_key: &str,
        digest: &str,
        preview: Option<CreatePreview>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let attempt = self.sql.attempt(request_key, deadline).await?;
        let landed = match self
            .create_write(request_key, digest, attempt.as_ref(), preview, deadline)
            .await
        {
            Ok(landed) => landed,
            Err(error) => {
                let kv = self
                    .sql
                    .attempt(request_key, deadline)
                    .await?
                    .filter(|row| row.write.step == CREATE_KV && row.write.params_digest == digest);
                // The log proves this request created the agent, even if the
                // KV bucket (which keeps one revision) can no longer show
                // whether its first residence write landed.
                if matches!(
                    error.code.as_str(),
                    "hub_write_superseded" | "hub_write_unsettled"
                ) && kv.as_ref().is_some_and(|row| row.outcome.is_some())
                {
                    if let Some((generation, row)) =
                        self.created_agent(request_key, deadline).await?
                    {
                        return encode_result(
                            json!({"agent": row.digest(), "generation":generation}),
                        );
                    }
                }
                if error.code == "hub_unavailable" {
                    if let Some(row) = kv {
                        let record = UnverifiedRecord::parse(&row.write.key, &row.write.value)?;
                        return Err(crate::hub_transport::unsettled(&record.header().entry_id));
                    }
                }
                return Err(error);
            }
        };
        loop {
            let notified = self.commits.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some((generation, row)) = self.created_agent(request_key, deadline).await? {
                return encode_result(json!({"agent": row.digest(), "generation":generation}));
            }
            timeout_at(deadline, notified)
                .await
                .map_err(|_| crate::hub_transport::unsettled(&landed.op_id))?;
        }
    }

    async fn recover(self: Arc<Self>) {
        let log_step = format!("{}{CREATE}", hub_write::CONTINUE);
        let initial_delay = Duration::from_secs(1);
        let mut retry_delay = initial_delay;
        loop {
            let committed = self.commits.notified();
            let notified = self.recovery_wake.notified();
            tokio::pin!(committed, notified);
            committed.as_mut().enable();
            notified.as_mut().enable();
            let mut unfinished = match self.recover_creates(&log_step).await {
                Ok(unfinished) => unfinished,
                Err(error) if error.code == "store_unavailable" => return,
                Err(error) => {
                    tracing::warn!(target: "hub_residence", code = error.code, "could not read open residence attempts");
                    true
                }
            };
            unfinished |= match self.recover_stale_episode_claims().await {
                Ok(unfinished) => unfinished,
                Err(error) if error.code == "store_unavailable" => return,
                Err(error) => {
                    tracing::debug!(target: "hub_residence", code = error.code, "could not recover own stale residence claims");
                    true
                }
            };
            unfinished |= match self.recover_first_places().await {
                Ok(unfinished) => unfinished,
                Err(error) if error.code == "store_unavailable" => return,
                Err(error) => {
                    tracing::debug!(target: "hub_residence", code = error.code, "could not recover missing first residence claims");
                    true
                }
            };
            if !unfinished {
                retry_delay = initial_delay;
            }
            tokio::select! {
                _ = committed => retry_delay = initial_delay,
                _ = notified => retry_delay = initial_delay,
                _ = tokio::time::sleep(retry_delay), if unfinished => {
                    retry_delay = (retry_delay * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    async fn recover_stale_episode_claims(self: &Arc<Self>) -> Result<bool, HandlerError> {
        if !self.ready() || self.health.fence.is_active() {
            return Ok(false);
        }
        let deadline = Instant::now() + BUDGET;
        let episode = self.backend.writer_episode(deadline).await?;
        if episode == 0 {
            return Ok(false);
        }
        let applied = self.backend.applied(deadline).await?;
        if self.backend.current_member(&self.box_id, applied) != Some(episode) {
            return Ok(false);
        }

        let residence = self.clone();
        let candidates = self
            .sql
            .run(deadline, "stale_residence_claims", move |store| {
                if store.fence().is_some() {
                    return Ok(Vec::new());
                }
                let now = residence
                    .health
                    .hub
                    .movement
                    .clock_ms(store, (residence.clock)())?;
                if store.hub_move_held(now)? || store.pending_hub_join()?.is_some() {
                    return Ok(Vec::new());
                }
                let open_move_agents: HashSet<_> = store
                    .list_open_agent_moves()?
                    .into_iter()
                    .map(|row| row.agent_id)
                    .collect();
                let mut candidates = Vec::new();
                for (agent_id, cached) in store.hub_kv_residence_rows()? {
                    let Some(body) = cached
                        .body
                        .and_then(|body| serde_json::from_value::<Record>(body).ok())
                    else {
                        continue;
                    };
                    if body.v != 1
                        || body.holder.computer() != Some(residence.box_id.as_str())
                        || body.holder_ep >= episode
                        || !residence.backend.episode_closed(
                            &residence.box_id,
                            body.holder_ep,
                            applied,
                        )
                        || !residence.fresh(&agent_id, Some(cached.revision))
                        || open_move_agents.contains(&agent_id)
                        || !store
                            .agent_row(&agent_id)?
                            .is_some_and(|row| row.gone().is_none())
                    {
                        continue;
                    }
                    candidates.push((agent_id, cached.revision, body));
                }
                Ok(candidates)
            })
            .await?;

        let mut unfinished = false;
        for (agent_id, revision, body) in candidates {
            if self.health.fence.is_active() {
                return Ok(false);
            }
            let Some(next_gen) = body.gen.checked_add(1).filter(|gen| *gen > 1) else {
                continue;
            };
            let request_key = format!("auto_reclaim:{agent_id}:{episode}:{revision}");
            let digest = hub_write::params_digest(
                RECLAIM,
                &json!({"agent_id": agent_id, "episode": episode, "revision": revision}),
            )?;
            let record = Record::new(&self.box_id, episode, next_gen, true);
            match self
                .backend
                .write(
                    &hub_write::Request {
                        request_key: &request_key,
                        params_digest: &digest,
                        writer: &self.box_id,
                        writer_ep: episode,
                    },
                    &record.step(RECLAIM, key(&agent_id), revision),
                    None,
                    None,
                    Instant::now() + BUDGET,
                )
                .await
            {
                Ok(landed) => {
                    tracing::info!(target: "hub_residence", agent_id, from_ep = body.holder_ep, to_ep = episode, gen = next_gen, revision = landed.position, "reclaimed own Fonso residence under current membership episode");
                }
                Err(error) if error.code == "store_unavailable" => return Err(error),
                Err(error) if reclaim_revision_moved(&error, revision) => {
                    tracing::debug!(target: "hub_residence", agent_id, revision, code = error.code, "a newer residence revision already exists");
                }
                Err(error) => {
                    tracing::debug!(target: "hub_residence", agent_id, revision, code = error.code, "own residence reclaim has not settled yet");
                    unfinished = true;
                }
            }
        }
        Ok(unfinished)
    }

    async fn recover_creates(&self, log_step: &str) -> Result<bool, HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let step = log_step.to_owned();
        let open = self
            .sql
            .run(deadline, "open_hub_attempts", move |store| {
                let mut open = store.open_hub_attempts(&step)?;
                open.extend(store.open_hub_attempts(CREATE_KV)?);
                Ok(open)
            })
            .await?;
        let mut unfinished = false;
        let ready = self.backend.membership_ready();
        for attempt in &open {
            let deadline = Instant::now() + BUDGET;
            // Do not start a log append that was never seen to land. Only
            // completion of an applied create is a restart obligation.
            if attempt.write.step == log_step {
                if self
                    .created_agent(&attempt.write.request_key, deadline)
                    .await?
                    .is_none()
                {
                    continue;
                }
                let writer_ep = self.request_episode(Some(attempt), deadline).await?;
                if self.backend.episode_closed(
                    &self.box_id,
                    writer_ep,
                    self.backend.applied(deadline).await?,
                ) {
                    let error = HandlerError::new(
                        "residence_create_episode_closed",
                        "the Fonso was created but its writer episode closed before residence could be written",
                    );
                    if !hub_write::refuse_attempt(&self.sql, attempt, error, deadline).await? {
                        // A concurrent retry may have advanced to the KV step.
                        unfinished |= self
                            .sql
                            .attempt(&attempt.write.request_key, deadline)
                            .await?
                            .is_some_and(|row| row.outcome.is_none());
                    }
                    continue;
                }
            }
            if !ready {
                unfinished = true;
                continue;
            }
            if let Err(error) = self
                .create_write(
                    &attempt.write.request_key,
                    &attempt.write.params_digest,
                    Some(attempt),
                    None,
                    deadline,
                )
                .await
            {
                tracing::debug!(target: "hub_residence", code = error.code, "residence create has not settled yet");
                unfinished |= self
                    .sql
                    .attempt(&attempt.write.request_key, deadline)
                    .await?
                    .is_some_and(|row| row.outcome.is_none());
            }
        }
        Ok(unfinished)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TakeInput {
    agent_id: String,
    #[serde(alias = "requestKey")]
    request_key: String,
}

impl Residence {
    async fn take_plan(
        &self,
        agent: &str,
        deadline: Instant,
    ) -> Result<(u64, Record), HandlerError> {
        self.take_plan_for(agent, None, deadline).await
    }

    pub(super) async fn restore_take_plan(
        &self,
        agent: &str,
        lost_boxes: &BTreeSet<String>,
        deadline: Instant,
    ) -> Result<(u64, Record), HandlerError> {
        self.take_plan_for(agent, Some(lost_boxes), deadline).await
    }

    async fn take_plan_for(
        &self,
        agent: &str,
        lost_boxes: Option<&BTreeSet<String>>,
        deadline: Instant,
    ) -> Result<(u64, Record), HandlerError> {
        let id = agent.to_owned();
        let Some(row) = self
            .sql
            .run(
                deadline,
                "agent_row",
                move |store| Ok(store.agent_row(&id)?),
            )
            .await?
        else {
            return Err(HandlerError::new("unknown_agent", "unknown Fonso"));
        };
        if row.gone().is_some() {
            return Err(HandlerError::new("gone", "Fonso is gone"));
        }
        let old = self.sql.cached(&key(agent), deadline).await?;
        if old.as_ref().is_some_and(|old| old.integrity_failed) {
            return Err(HandlerError::new(
                "claim_integrity_failed",
                "residence record was refused",
            ));
        }
        if !self.fresh(agent, old.as_ref().map(|old| old.revision)) {
            return Err(self.not_ready());
        }
        let episode = self.backend.writer_episode(deadline).await?;
        let Some(old) = old else {
            let creator = self.agent_creator(agent, i64::MAX, deadline).await?;
            if let Some(lost_boxes) = lost_boxes {
                let (creator_box, creator_ep) = creator
                    .filter(|(creator, _)| lost_boxes.contains(creator))
                    .ok_or_else(restore_target_changed)?;
                let applied = self.backend.applied(deadline).await?;
                if self.backend.current_member(&creator_box, applied) == Some(creator_ep) {
                    return Err(holder_is_member());
                }
                return Ok(Record::forced_first(&self.box_id, episode));
            }
            if creator.is_some() {
                return Err(HandlerError::new(
                    "claim_pending",
                    "the creating computer must write this residence",
                ));
            }
            if self.snapshot.claim(agent) != Some((None, 0)) {
                return Err(self.not_ready());
            }
            return Ok((0, Record::new(&self.box_id, episode, 1, false)));
        };
        let body: Record = serde_json::from_value(
            old.body
                .ok_or_else(|| bad_record("residence body missing"))?,
        )
        .map_err(crate::invalid_params)?;
        let Some(holder) = body.holder.computer() else {
            return Err(HandlerError::new("agent_archived", "the Fonso is archived"));
        };
        if lost_boxes.is_some_and(|boxes| !boxes.contains(holder)) {
            return Err(restore_target_changed());
        }
        let applied = self.backend.applied(deadline).await?;
        if self.backend.current_member(holder, applied) == Some(body.holder_ep) {
            return Err(holder_is_member());
        }
        let next = body
            .gen
            .checked_add(1)
            .ok_or_else(|| bad_record("residence generation exhausted"))?;
        Ok((old.revision, Record::new(&self.box_id, episode, next, true)))
    }

    async fn write_take(
        &self,
        input: &TakeInput,
        digest: &str,
        observed: Option<(u64, Record)>,
        lost_boxes: Option<&BTreeSet<String>>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let attempt = self.sql.attempt(&input.request_key, deadline).await?;
        if let Some(attempt) = &attempt {
            if attempt.write.params_digest != digest {
                return Err(HandlerError::new(
                    "request_key_conflict",
                    "request key has different arguments",
                ));
            }
        }
        let (step, writer_ep) = if attempt.is_some() {
            (
                resume_only(),
                self.request_episode(attempt.as_ref(), deadline).await?,
            )
        } else {
            let (revision, approved) = observed.ok_or_else(not_ready)?;
            let (current, record) = self
                .take_plan_for(&input.agent_id, lost_boxes, deadline)
                .await?;
            if revision != current || record.holder_ep != approved.holder_ep {
                return Err(HandlerError::new(
                    "revision_moved",
                    "residence changed after confirmation",
                ));
            }
            let episode = record.holder_ep;
            (record.step(TAKE, key(&input.agent_id), revision), episode)
        };
        let landed = self
            .backend
            .write(
                &hub_write::Request {
                    request_key: &input.request_key,
                    params_digest: digest,
                    writer: &self.box_id,
                    writer_ep,
                },
                &step,
                None,
                None,
                deadline,
            )
            .await?;
        encode_result(json!({"agent_id":input.agent_id,"revision":landed.position}))
    }

    pub(super) async fn write_restore_take(
        &self,
        agent: &str,
        request_key: String,
        plan: (u64, Record),
        lost_boxes: &BTreeSet<String>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let digest = hub_write::params_digest(TAKE, &json!({"agent_id":agent}))?;
        self.write_take(
            &TakeInput {
                agent_id: agent.into(),
                request_key,
            },
            &digest,
            Some(plan),
            Some(lost_boxes),
            deadline,
        )
        .await?;
        Ok(())
    }
}

fn reclaim_revision_moved(error: &HandlerError, expected: u64) -> bool {
    // The writer cannot prove which writes landed when only the latest entry
    // remains, but a newer revision still rules out retrying the stale write.
    matches!(
        error.code.as_str(),
        "revision_moved" | "hub_write_superseded"
    ) || (error.code == "hub_write_unsettled"
        && error.detail.as_ref().is_some_and(|detail| {
            detail["reason"] == "kv_history_unavailable"
                && detail["revision"]
                    .as_u64()
                    .is_some_and(|revision| revision > expected)
        }))
}

fn holder_is_member() -> HandlerError {
    HandlerError::new(
        "holder_is_member",
        "move the Fonso from its current computer instead; if that computer is gone, remove it from your account and paired devices first",
    )
}

fn restore_target_changed() -> HandlerError {
    HandlerError::new(
        "plan_changed",
        "the Fonso no longer belongs to the lost computer",
    )
}

impl ProjectsHandler {
    pub(super) fn admit_residence_take(&self, route: RouteKey) -> Result<(), HandlerError> {
        let admission = self.admission_for(route);
        crate::refuse_flow_write(TAKE, admission.flow_id.as_deref())?;
        if admission.principal != Some(subc_protocol::Principal::Direct) {
            return Err(HandlerError::new(
                "caller_forbidden",
                "agent.take requires Direct",
            ));
        }
        Ok(())
    }

    pub(super) async fn take_residence(
        &self,
        params: Value,
        route: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_residence_take(route)?;
        self.require_unfenced()?;
        let input: TakeInput = serde_json::from_value(params).map_err(crate::invalid_params)?;
        if !entorhinal_core::agent::valid_agent_id(&input.agent_id) || input.request_key.is_empty()
        {
            return Err(HandlerError::new(
                "invalid_request",
                "invalid agent_id or request_key",
            ));
        }
        self.health.hub.require_bucket()?;
        let digest = hub_write::params_digest(TAKE, &json!({"agent_id":input.agent_id}))?;
        let service = self.residence().ok_or_else(not_ready)?;
        if service
            .sql
            .attempt(&input.request_key, received + BUDGET)
            .await?
            .is_some()
        {
            return service
                .write_take(&input, &digest, None, None, received + BUDGET)
                .await;
        }
        let plan = service
            .take_plan(&input.agent_id, received + BUDGET)
            .await?;
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, route)?;
        if !self.route_admissions().contains_key(&route) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let summary = format!(
            "Take residence of Fonso '{}' at generation {} on this computer",
            entorhinal_core::prompt_text::escape_untrusted(&input.agent_id),
            plan.1.gen - 1
        );
        let bound = received + crate::shared_write::OPERATOR_BOUND;
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(bound, self.operator_confirmer.confirm_operator(&summary, route)) => {
                result.map_err(|_| HandlerError::from(OperatorConfirmError::Declined))??;
            }
        }
        if Instant::now() >= bound {
            return Err(OperatorConfirmError::Declined.into());
        }
        self.require_unfenced()?;
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => Err(OperatorConfirmError::Declined.into()),
            result = service.write_take(&input, &digest, Some(plan), None, bound.min(Instant::now() + BUDGET)) => result,
        }
    }
}

#[cfg(test)]
pub(crate) mod move_wake_tests {
    use super::*;
    use crate::{hub_moves::SeenMove, hub_transport::test_kv_feed, move_driver::MoveSignals};
    use cortexkit_claustrum_client::ClaustrumCredentialResolver;
    use futures_util::{stream, StreamExt};
    use std::sync::atomic::AtomicBool;

    /// Cache a move record as this computer's watch accepts it, on the
    /// residence `install_observed_claim` installed.
    pub(crate) async fn install_observed_move(handler: &ProjectsHandler, seen: &SeenMove) {
        let key = crate::hub_moves::move_key(&seen.body.cut_id);
        let keys = Arc::new(hub_write::tests::TestKeys::new());
        let signer = ClaustrumCredentialResolver::with_target(keys.clone(), 0);
        let header = crate::fleet_record::Header {
            kind: "move".into(),
            key: key.clone(),
            writer: seen.writer.clone(),
            writer_ep: seen.writer_ep,
            entry_id: seen.body.cut_id.clone(),
        };
        let body = json!(seen.body);
        let bytes = crate::fleet_record::prepare(&signer, keys.as_ref(), &header, &body)
            .await
            .unwrap()
            .into_bytes();
        handler
            .with_store(|s| Ok(s.clone()))
            .unwrap()
            .record_hub_kv(
                &key,
                seen.revision,
                Some((bytes.as_slice(), Some(&body))),
                (handler.clock)(),
            )
            .unwrap();
        let residence = handler.residence().unwrap();
        residence
            .watched
            .write()
            .unwrap()
            .revisions
            .insert(key, seen.revision);
    }

    /// Lose the hub watch, and return what it had seen for [`reconnect`].
    pub(crate) fn disconnect(residence: &Residence) -> HashMap<String, u64> {
        let seen = residence.watched.read().unwrap().revisions.clone();
        residence.reset_role_watch();
        seen
    }

    /// Replay the same records and finish catching up, as a reconnected watch.
    pub(crate) fn reconnect(residence: &Residence, seen: HashMap<String, u64>) {
        residence.watched.write().unwrap().revisions = seen;
        residence.finish_initial_watch();
    }

    struct LateImage(AtomicBool);

    impl SnapshotClaims for LateImage {
        fn claim(&self, _: &str) -> Option<(Option<String>, i64)> {
            None
        }
        fn hub_ready(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    async fn hub_changed(signals: &mut MoveSignals) -> bool {
        let woken = tokio::time::timeout(Duration::from_secs(5), signals.notified()).await;
        signals.take_hub_change() && woken.is_ok()
    }

    async fn until(what: &str, done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
    }

    /// A held residence record that the replacement bucket no longer has must
    /// not keep its Fonso blocked.
    #[tokio::test(start_paused = true)]
    async fn hub_residence_bucket_reset_forgets_a_held_key_missing_from_the_new_bucket() {
        const AGENT: &str = "agent_0000000000000042";
        let (dir, descriptor) = crate::tests::scratch_descriptor("residence-held-reset");
        let handler = ProjectsHandler::with_runtime("held-reset".into(), || 0);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        install_observed_claim(&handler, AGENT, &"b".repeat(32));
        let residence = handler.residence().unwrap();
        let hub = &handler.health.hub;

        // While the log is marked broken the watch can't judge an entry, so it
        // holds the one the old bucket delivers. The new bucket is empty.
        hub.movement.breach.store(true, Ordering::Release);
        let mut opened = false;
        let feed = test_kv_feed(handler.health.clone(), move || {
            let delivery = if std::mem::replace(&mut opened, true) {
                (0, KvDelivery::CaughtUp)
            } else {
                let entry = WatchedEntry {
                    key: key(AGENT),
                    revision: 2,
                    value: b"unread".to_vec(),
                    operation: Operation::Put,
                };
                (2, KvDelivery::Entry(entry))
            };
            stream::iter([delivery]).chain(stream::pending())
        });
        let watch = tokio::spawn(residence.clone().watch(feed, false));
        until("the entry is held", || {
            residence.kv_delivery_held(&key(AGENT))
        })
        .await;

        let before = residence.watched.read().unwrap().incarnation;
        hub.mark_bucket_reset();
        until("the watch sees the reset", || {
            residence.watched.read().unwrap().incarnation > before
        })
        .await;
        hub.movement.breach.store(false, Ordering::Release);
        hub.finish_move("new-hub".into());
        until("the new bucket is replayed", || residence.ready()).await;
        assert!(!residence.kv_delivery_held(&key(AGENT)));
        assert!(residence.fresh(AGENT, None));

        watch.abort();
        let _ = watch.await;
        drop(residence);
        handler.hub_residence.lock().unwrap().take();
        handler.hub_sql.wait().await;
        handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The watch can catch up before the rest of the hub state does. Moves
    /// woken by the catch-up are then still refused, so they need another wake
    /// when the residence becomes ready.
    #[tokio::test(start_paused = true)]
    async fn hub_residence_wakes_moves_when_it_becomes_ready_after_catching_up() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("residence-ready-wake");
        let handler = ProjectsHandler::with_runtime("ready-wake".into(), || 0);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        install_observed_claim(&handler, "agent_0000000000000042", &"b".repeat(32));
        let installed = handler.residence().unwrap();
        let image = Arc::new(LateImage(AtomicBool::new(false)));
        let residence = Arc::new(Residence {
            backend: installed.backend.clone(),
            snapshot: image.clone(),
            box_id: installed.box_id.clone(),
            base: 0,
            sql: HubSql::new(&handler.store, handler.hub_sql.clone()),
            health: handler.health.clone(),
            commits: handler.commits.clone(),
            recovery_wake: Notify::new(),
            watched: RwLock::default(),
            node_overflow: Mutex::default(),
            clock: handler.clock,
            role_leases: Arc::downgrade(&handler.role_leases),
            link: Notify::new(),
            move_wake: Arc::downgrade(&handler.move_wake),
            watches: Arc::downgrade(&handler.watches),
        });
        let mut signals = handler.move_wake.subscribe();
        let feed = test_kv_feed(handler.health.clone(), || {
            stream::iter([(1, KvDelivery::CaughtUp)]).chain(stream::pending())
        });
        let watch = tokio::spawn(residence.clone().watch(feed, false));
        assert!(hub_changed(&mut signals).await, "caught up");
        assert!(!residence.ready());

        image.0.store(true, Ordering::Release);
        handler.commits.notify_waiters();
        assert!(hub_changed(&mut signals).await, "became ready");
        assert!(residence.ready());

        watch.abort();
        let _ = watch.await;
        drop((residence, installed));
        handler.hub_residence.lock().unwrap().take();
        handler.hub_sql.wait().await;
        handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A `move_cached` call can read `None` from SQLite just before a deferred
    /// KV delivery writes the row and inserts its revision into `watched`.
    /// That stale `None` must report `hub_not_ready`, not absence.
    #[tokio::test]
    async fn move_cached_reports_not_ready_when_watched_revision_outruns_empty_sql_read() {
        let (dir, descriptor) = crate::tests::scratch_descriptor("move-cached-toctou");
        let handler = ProjectsHandler::with_runtime("move-cached-toctou".into(), || 0);
        *handler.store.lock().unwrap() = Some(RegistryStore::open(&descriptor).unwrap());
        install_observed_claim(&handler, "agent_0000000000000043", &"a".repeat(32));
        let residence = handler.residence().unwrap();
        let key = crate::hub_moves::node_key(&"b".repeat(32));
        residence
            .watched
            .write()
            .unwrap()
            .revisions
            .insert(key.clone(), 9);

        let err = residence
            .watched_node(&"b".repeat(32))
            .await
            .expect_err("watched revision ahead of SQLite read must report hub_not_ready");
        assert_eq!(err.code, "hub_not_ready");

        // Once SQLite records a tombstone at the same revision, absence is confirmed.
        handler
            .store
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .record_hub_kv(&key, 9, Some((&[], None)), 100)
            .unwrap();
        assert!(
            residence
                .watched_node(&"b".repeat(32))
                .await
                .unwrap()
                .is_none(),
            "confirmed tombstone at matching revision should still read as None"
        );

        handler.hub_residence.lock().unwrap().take();
        handler.hub_sql.wait().await;
        handler.store.lock().unwrap().take();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
