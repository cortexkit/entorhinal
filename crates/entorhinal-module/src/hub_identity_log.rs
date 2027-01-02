//! Ordered hub identity-log apply and durable appends. Cutover owns activation
//! and the first hub snapshot; this path starts from the installed hub base.
#![allow(dead_code)]

use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use cortexkit_bus_naming::federation::BoxId;
use cortexkit_claustrum_client::CredentialResolver;
use entorhinal_core::{
    hub_store::MEMBER_VOUCH,
    remote_apply::{snapshot_part_info, snapshot_supersedes_through, RemoteEntry},
    RegistryStore,
};
use futures_util::{future::BoxFuture, StreamExt};
use serde_json::Value;
use tokio::{
    sync::{watch, Notify},
    task::JoinSet,
    time::{timeout_at, Instant},
};

use crate::{
    fleet_record::{
        public_key_read_failed, vault::EpochVault, UnverifiedRecord, VerifiedRecord, LOG_KEY,
    },
    hub_epoch::EpochReader,
    hub_membership::{AnchorSource, Membership, PeerKeysRead, Sight},
    hub_transport::{Feed, FeedEvent, Hub, KvDelivery, LogDelivery, Session},
    hub_write::{
        self, HubSql, LogReplan, Payload, Replanned, Step, Transport, Trust, Writer,
        PROJECTION_SNAPSHOT_KIND as SNAPSHOT,
    },
    HandlerError, HealthGauges, ProjectsHandler,
};

const READ_BUDGET: Duration = Duration::from_secs(25);
/// The tail retries a failed fleet-record public key read after this wait,
/// doubling it for each consecutive failure up to `KEY_RETRY_MAX`, so a vault
/// that keeps refusing the read is not asked every second.
const KEY_RETRY_MIN: Duration = Duration::from_secs(1);
const KEY_RETRY_MAX: Duration = Duration::from_secs(30);
/// Retryable identity-log tail failures (reconnect or apply) back off from
/// `TAIL_RETRY_MIN` up to `TAIL_RETRY_MAX`, logging once per distinct code and
/// once on recovery rather than silently spinning every second.
const TAIL_RETRY_MIN: Duration = Duration::from_secs(1);
const TAIL_RETRY_MAX: Duration = Duration::from_secs(30);
/// `log_state` while the tail waits to retry a failed fleet-record key read.
/// Health reports the hub sync as degraded; nothing is fenced.
const KEY_READ_RETRYING: u64 = 7;
/// How long to wait before asking again whether every member can read a vouch.
/// A computer that needs an upgrade can hold it back for days.
const VOUCH_GATE_RETRY: Duration = Duration::from_secs(30);

pub(super) mod install_hub;
mod join;
pub(super) mod reconcile;
mod recovery;
mod writer_wait;
pub(super) use self::{
    install_hub::fleet_id,
    join::{remove_leftover_scratch, Scratch},
};

pub(super) trait LogTransport: Transport + Send + Sync + 'static {
    fn tail(self: &Arc<Self>, applied: u64) -> Feed<LogDelivery>;

    fn for_reconcile(self: &Arc<Self>, _hub: &str, _health: Arc<HealthGauges>) -> Arc<Self> {
        self.clone()
    }

    fn for_join(
        self: &Arc<Self>,
        _target: &crate::hub_join::Target,
        _cache: &crate::hub_join::log_cache::Cache,
        _deadline: Instant,
    ) -> impl Future<Output = Result<Arc<Self>, HandlerError>> + Send {
        async { Ok(self.clone()) }
    }

    fn recovery_bucket(
        &self,
        _hub: &str,
        _fleet: &str,
        _deadline: Instant,
    ) -> impl Future<Output = Result<Box<dyn crate::hub_recovery::Bucket>, HandlerError>> + Send
    {
        async { Err(crate::hub_recovery::hub_not_ready()) }
    }

    fn seed_session(
        &self,
        _deadline: Instant,
    ) -> impl std::future::Future<Output = Result<Option<Session>, HandlerError>> + Send {
        async { Ok(None) }
    }

    fn kv_published_at(
        &self,
        _key: &str,
        _revision: u64,
        _deadline: Instant,
    ) -> impl std::future::Future<Output = Result<Option<i64>, HandlerError>> + Send {
        async { Ok(None) }
    }

    fn join_keys(
        &self,
        _prefix: &str,
        _deadline: Instant,
    ) -> impl std::future::Future<Output = Result<Vec<String>, HandlerError>> + Send {
        async {
            Err(HandlerError::new(
                "hub_unavailable",
                "join key listing unavailable",
            ))
        }
    }

    fn epoch_watch(self: &Arc<Self>, _own_box: String) -> Option<Feed<KvDelivery>> {
        None
    }
}

impl LogTransport for Hub {
    fn tail(self: &Arc<Self>, applied: u64) -> Feed<LogDelivery> {
        self.tail(applied)
    }

    fn for_reconcile(self: &Arc<Self>, hub: &str, health: Arc<HealthGauges>) -> Arc<Self> {
        Hub::for_reconcile(self, hub, health)
    }

    async fn for_join(
        self: &Arc<Self>,
        target: &crate::hub_join::Target,
        cache: &crate::hub_join::log_cache::Cache,
        deadline: Instant,
    ) -> Result<Arc<Self>, HandlerError> {
        Hub::for_join(self, target, cache, deadline).await
    }

    async fn recovery_bucket(
        &self,
        hub: &str,
        fleet: &str,
        deadline: Instant,
    ) -> Result<Box<dyn crate::hub_recovery::Bucket>, HandlerError> {
        self.bound_recovery_bucket(hub, fleet, deadline).await
    }

    async fn seed_session(&self, deadline: Instant) -> Result<Option<Session>, HandlerError> {
        self.session(deadline).await.map(Some)
    }

    fn epoch_watch(self: &Arc<Self>, own_box: String) -> Option<Feed<KvDelivery>> {
        Some(self.epoch_watch(own_box))
    }

    async fn kv_published_at(
        &self,
        key: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        self.require_bucket()?;
        self.session(deadline)
            .await?
            .kv_published_at(key, revision, deadline)
            .await
    }

    async fn join_keys(
        &self,
        prefix: &str,
        deadline: Instant,
    ) -> Result<Vec<String>, HandlerError> {
        self.list_bucket_keys(prefix, deadline).await
    }
}

pub(super) struct Link<T, U> {
    pub transport: Arc<T>,
    pub trust: Arc<U>,
    pub signer: Arc<dyn CredentialResolver>,
    pub vault: Arc<dyn EpochVault>,
    pub peers: Arc<dyn PeerKeysRead>,
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Link<T, U> {
    fn writer<'a, V: Trust>(&'a self, sql: &'a HubSql, trust: &'a V) -> Writer<'a, T, V> {
        Writer {
            sql,
            transport: &self.transport,
            trust,
            signer: self.signer.as_ref(),
            vault: self.vault.as_ref(),
            replan: None,
        }
    }
}

struct MemberTrust<'a, T, U> {
    epoch: &'a U,
    epoch_reader: Option<&'a EpochReader<T>>,
    membership: &'a Membership<T>,
    sql: &'a HubSql,
    base: i64,
}

impl<T: LogTransport, U: Trust> Trust for MemberTrust<'_, T, U> {
    async fn writer_epoch(&self, deadline: Instant) -> Result<u64, HandlerError> {
        match self.epoch_reader {
            Some(reader) => reader.fence(deadline).await,
            None => self.epoch.writer_epoch(deadline).await,
        }
    }

    async fn verification_key(&self, record: &UnverifiedRecord) -> Result<String, HandlerError> {
        self.membership.saved_key(record)
    }

    async fn verify_remote(
        &self,
        record: UnverifiedRecord,
        log_position: Option<u64>,
        deadline: Instant,
    ) -> Result<VerifiedRecord, HandlerError> {
        if let Some(sequence) = log_position {
            self.membership
                .verify_log(record, sequence, deadline)
                .await
                .map(|(_, record)| record)
        } else {
            let applied = applied_sequence(self.sql, self.base, deadline).await?;
            self.membership
                .verify_kv(record, applied, Sight::FirstOrAfterGap, deadline)
                .await
                .map(|(record, _)| record)
        }
    }
}

pub(super) struct IdentityLog<T, U> {
    permission_recovery: Arc<dyn crate::hub_reconcile::callosum::PermissionRecoveryClient>,
    link: Arc<Link<T, U>>,
    pub(super) sql: HubSql,
    health: Arc<HealthGauges>,
    writer: Arc<tokio::sync::Mutex<()>>,
    pub(super) commits: Arc<Notify>,
    pub(super) box_id: BoxId,
    pub(super) base: i64,
    membership: Arc<Membership<T>>,
    pub(super) epoch: Option<Arc<EpochReader<T>>>,
    linked: Arc<AtomicBool>,
}

impl ProjectsHandler {
    pub(super) fn hub_sql(&self) -> HubSql {
        HubSql::new(&self.store, self.hub_sql.clone()).with_clock(self.clock)
    }

    pub(super) fn served_hub_sql(&self) -> HubSql {
        self.hub_sql()
            .with_refusal(self.health.store_refusal.clone())
    }

    pub(super) async fn stop_hub_tasks(&self) {
        // Stop activation before stopping the consumers it can install.
        if self.hub_switch.is_some() {
            let task = self.catch_up_task.lock().unwrap().take();
            if let Some(task) = task {
                task.abort();
                let _ = task.await;
            }
        }
        tokio::join!(self.stop_hub_tail(), self.stop_hub_residence());
        self.health
            .hub
            .movement
            .join_fetch
            .lock()
            .await
            .stop()
            .await;
    }

    pub(super) async fn stop_hub_tail(&self) {
        let task = self.hub_tail_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
        self.hub_sql.wait().await;
    }

    #[cfg(test)]
    pub(super) fn activate_hub_identity_log<T, U>(
        &self,
        box_id: BoxId,
        link: Link<T, U>,
    ) -> Result<IdentityLog<T, U>, HandlerError>
    where
        T: LogTransport,
        U: Trust + Send + Sync + 'static,
    {
        let sql = self.hub_sql();
        let base = sql.test_store().hub_log_base()?.ok_or_else(|| {
            HandlerError::new("hub_not_ready", "hub log base has not been installed")
        })?;
        if self.catch_up_task.lock().unwrap().is_some() || self.health.origin.is_foreign() {
            return Err(HandlerError::new(
                "hub_not_ready",
                "cannot start the hub identity-log tail",
            ));
        }
        let log = IdentityLog::new(
            sql,
            self.health.clone(),
            self.writer.clone(),
            self.commits.clone(),
            box_id,
            base,
            link,
        )
        .with_permission_recovery(self.permission_recovery.clone());
        let tail = log.start_installed_tail_for_test()?;
        *self.hub_tail_task.lock().unwrap() = Some(tail);
        Ok(log)
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(super) fn new(
        sql: HubSql,
        health: Arc<HealthGauges>,
        writer: Arc<tokio::sync::Mutex<()>>,
        commits: Arc<Notify>,
        box_id: BoxId,
        base: i64,
        link: Link<T, U>,
    ) -> Self {
        let link = Arc::new(link);
        let membership = Arc::new(
            Membership::new(
                link.transport.clone(),
                sql.clone(),
                AnchorSource {
                    own_box: box_id.to_string(),
                    peers: link.peers.clone(),
                    signer: link.signer.clone(),
                },
            )
            .with_commit_wake(commits.clone()),
        );
        let epoch = link.vault.control().map(|_| {
            Arc::new(EpochReader::new(
                link.transport.clone(),
                membership.clone(),
                sql.clone(),
                link.vault.clone(),
                box_id.to_string(),
                base,
                health.clone(),
            ))
        });
        Self {
            permission_recovery: crate::hub_reconcile::callosum::default_client(Arc::new(
                crate::log_client::SubcConnector::from_args(std::env::args_os().skip(1)),
            )),
            link,
            sql,
            health,
            writer,
            commits,
            box_id,
            base,
            membership,
            epoch,
            linked: Arc::default(),
        }
    }

    pub(super) fn with_permission_recovery(
        mut self,
        client: Arc<dyn crate::hub_reconcile::callosum::PermissionRecoveryClient>,
    ) -> Self {
        self.permission_recovery = client;
        self
    }

    fn tail(&self, applied: i64) -> Tail<T, U> {
        Tail {
            permission_recovery: self.permission_recovery.clone(),
            link: self.link.clone(),
            sql: self.sql.clone(),
            health: self.health.clone(),
            commits: self.commits.clone(),
            base: self.base,
            applied,
            snapshot: Snapshot::default(),
            membership: self.membership.clone(),
            writer: self.writer.clone(),
            connected_head: None,
            observed_head: None,
            compared_hub: None,
            epoch: self.epoch.clone(),
            highest_epoch: None,
            linked: self.linked.clone(),
        }
    }

    pub(super) async fn seed_after_restore_undo(
        &self,
        old: &str,
        hub: &crate::hub_move::HubRef,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let applied = self
            .sql
            .run(deadline, "restore_undo_applied", |store| {
                Ok(store.identity_log_status()?.last_applied_position)
            })
            .await?;
        self.tail(applied)
            .install_new_hub(old.into(), hub.clone(), false)
            .await
    }

    fn start_tail(&self, applied: i64, sequence: u64) -> tokio::task::JoinHandle<()> {
        let feed = self.link.transport.tail(sequence).with_durable_cursor();
        let tail = self.tail(applied);
        tail.clear_tail_fence();
        tokio::spawn(tail.run(feed))
    }

    pub(super) async fn start_installed_tail(
        &self,
        deadline: Instant,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
        let health = self.health.clone();
        let applied = self
            .sql
            .run(deadline, "identity_log_status", move |store| {
                reconcile::require_no_incident(&health, store)?;
                let applied = store.identity_log_status()?.last_applied_position;
                crate::enable::refresh(&health, store);
                Ok(applied)
            })
            .await?;
        Ok(self.start_tail(applied, hub_sequence(self.base, applied)?))
    }

    #[cfg(test)]
    pub(super) fn start_installed_tail_for_test(
        &self,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
        let store = self.sql.test_store();
        reconcile::require_no_incident(&self.health, &store)?;
        let applied = store.identity_log_status()?.last_applied_position;
        crate::enable::refresh(&self.health, &store);
        Ok(self.start_tail(applied, hub_sequence(self.base, applied)?))
    }

    pub(super) async fn discover_bootstrap_membership(
        &self,
        head: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.membership.discover(head, deadline).await
    }

    pub(super) async fn owns_hub_log(
        &self,
        session: &Session,
        head: u64,
        deadline: Instant,
    ) -> bool {
        self.membership
            .owns_hub_log(session, head, deadline)
            .await
            .unwrap_or(false)
    }

    pub(super) async fn ensure_bootstrap_key(
        self: &Arc<Self>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let Some(epoch) = &self.epoch else {
            return Ok(());
        };
        if !self.has_bootstrap_epoch(deadline).await? {
            // Computers paired at cutover can import the epoch key encrypted
            // for them when it was minted. A newly paired computer asks a
            // current member to encrypt the retained epoch keys for it.
            match epoch.fence(deadline).await {
                Ok(_) if self.has_bootstrap_epoch(deadline).await? => return Ok(()),
                Ok(_) => (),
                Err(error) if error.code == "epoch_key_unavailable" => (),
                Err(error) => return Err(error),
            }
            if let Some(controller) = crate::hub_epoch::Controller::new(self.clone()) {
                controller.joins(deadline).await?;
            }
        }
        Ok(())
    }

    async fn has_bootstrap_epoch(&self, deadline: Instant) -> Result<bool, HandlerError> {
        self.sql
            .run(deadline, "hub_has_epoch", |store| {
                Ok(store.hub_has_epoch(1)?)
            })
            .await
    }

    pub(super) async fn open_bootstrap_part(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> Result<(String, VerifiedRecord, Vec<u8>), HandlerError> {
        let bytes = self
            .link
            .transport
            .log_entry(sequence, deadline)
            .await?
            .ok_or_else(|| {
                HandlerError::new(
                    "hub_migration_mismatch",
                    "snapshot prefix has a missing sequence",
                )
            })?;
        let parsed = UnverifiedRecord::parse(LOG_KEY, &bytes)?;
        let (signer, record) = self
            .membership
            .verify_log(parsed, sequence, deadline)
            .await?;
        if let (Some(reader), Some(epoch)) = (&self.epoch, record.epoch()) {
            reader.require_for_open(epoch, deadline).await?;
        }
        let plaintext = timeout_at(deadline, record.open(self.link.vault.as_ref()))
            .await
            .map_err(|_| {
                HandlerError::new("hub_unavailable", "opening snapshot part timed out")
            })??;
        Ok((signer, record, plaintext))
    }
}

pub(super) struct PlannedAppend<'a> {
    pub request_key: &'a str,
    pub params_digest: &'a str,
    pub writer_ep: u64,
    /// Capture the applied sequence before reading the store to build `body`.
    pub expected: u64,
    pub body: Value,
}

pub(super) type LocalReplan =
    Arc<dyn Fn(&RegistryStore, &Value, &str) -> Result<Replanned, HandlerError> + Send + Sync>;

pub(super) type TargetReplan = Arc<
    dyn Fn(Value, String, Instant) -> BoxFuture<'static, Result<Replanned, HandlerError>>
        + Send
        + Sync,
>;

enum ReplanKind {
    Sql(LocalReplan),
    Install(TargetReplan),
}

pub(super) struct TargetAppend<'a> {
    pub key: &'a str,
    pub digest: &'a str,
    pub expected: u64,
    pub body: Value,
    pub continuation: Option<&'a entorhinal_core::HubContinuation>,
    pub replan: TargetReplan,
}

#[async_trait::async_trait]
pub(super) trait SharedLog: Send + Sync {
    async fn recovery(
        &self,
        _request: crate::hub_recovery::Request,
        _sql: HubSql,
        _deadline: Instant,
    ) -> Result<Value, HandlerError> {
        Err(crate::hub_recovery::hub_not_ready())
    }

    fn membership_roster(&self) -> Option<(i64, Vec<crate::hub_membership::PeerAnchor>)> {
        None
    }

    async fn resume_join(
        &self,
        _runtime: &crate::hub_switch::Runtime,
        _pending: entorhinal_core::hub_join::PendingJoin,
        _deadline: Instant,
        _timings: &mut crate::hub_join::timing::Steps,
    ) -> Result<Value, HandlerError> {
        Err(crate::hub_join::unavailable())
    }

    async fn join_plan(
        &self,
        target: &crate::hub_join::Target,
        now: i64,
        deadline: Instant,
    ) -> Result<entorhinal_core::hub_join::JoinPlan, HandlerError> {
        let _ = (target, now, deadline);
        Err(crate::hub_join::unavailable())
    }
    async fn reconcile_report(&self, _deadline: Instant) -> Result<Value, HandlerError> {
        Err(crate::hub_reconcile::not_needed())
    }
    async fn follow_reconcile_fence(
        &self,
        _deadline: Instant,
    ) -> Result<reconcile::follow::FenceState, HandlerError> {
        Ok(reconcile::follow::FenceState::Open)
    }
    async fn reconcile_review(
        &self,
        _deadline: Instant,
    ) -> Result<reconcile::Review, HandlerError> {
        Err(crate::hub_reconcile::not_needed())
    }
    async fn resume_reconcile(
        &self,
        _pending: entorhinal_core::hub_reconcile::PendingReconcile,
        _deadline: Instant,
    ) -> Result<Value, HandlerError> {
        Err(crate::hub_reconcile::not_needed())
    }
    async fn live_open_moves(&self, _deadline: Instant) -> Result<Vec<String>, HandlerError> {
        Err(HandlerError::new(
            "hub_unavailable",
            "fleet move scan unavailable",
        ))
    }
    async fn start_installed_tail(
        &self,
        deadline: Instant,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError>;
    async fn applied(&self, deadline: Instant) -> Result<u64, HandlerError>;
    async fn catch_up(&self, deadline: Instant) -> Result<(), HandlerError>;
    fn mail_members(&self, _applied: u64) -> Option<Vec<(String, u64)>> {
        None
    }
    fn mail_membership_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
    /// Whether the log subscription is up and the tail has applied everything
    /// the hub held when it last connected. Implementations that cannot tell
    /// must not claim to be connected.
    fn linked(&self) -> bool {
        false
    }
    async fn require_capability_for_write(
        &self,
        _op: &str,
        _deadline: Instant,
    ) -> Result<(), HandlerError> {
        Err(HandlerError::new(
            "hub_not_ready",
            "hub membership barrier has not passed",
        ))
    }
    async fn append_folder_presence(
        &self,
        _key: &str,
        _digest: &str,
        _expected: u64,
        _body: Value,
        _deadline: Instant,
    ) -> Result<(), HandlerError> {
        Err(HandlerError::new(
            "hub_not_ready",
            "folder presence writer is not available",
        ))
    }
    async fn append_target(
        &self,
        _append: TargetAppend<'_>,
        _deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        Err(HandlerError::new(
            "hub_not_ready",
            "hub install writer is not available",
        ))
    }
    #[allow(clippy::too_many_arguments)]
    async fn append_local(
        &self,
        key: &str,
        digest: &str,
        expected: u64,
        body: Value,
        continuation: Option<&entorhinal_core::HubContinuation>,
        replan: LocalReplan,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError>;
}

#[async_trait::async_trait]
impl<T: LogTransport, U: Trust + Send + Sync + 'static> SharedLog for IdentityLog<T, U> {
    fn mail_members(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        self.membership.joined_members(applied)
    }

    fn mail_membership_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.membership.changes())
    }

    fn linked(&self) -> bool {
        self.linked.load(Ordering::Acquire)
    }

    async fn recovery(
        &self,
        request: crate::hub_recovery::Request,
        sql: HubSql,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        Box::pin(self.run_recovery(request, sql, deadline)).await
    }

    fn membership_roster(&self) -> Option<(i64, Vec<crate::hub_membership::PeerAnchor>)> {
        Some((self.base, self.membership.cached_roster()?))
    }

    async fn require_capability_for_write(
        &self,
        op: &str,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.require_shared_op(op, deadline).await
    }

    async fn resume_join(
        &self,
        runtime: &crate::hub_switch::Runtime,
        pending: entorhinal_core::hub_join::PendingJoin,
        deadline: Instant,
        timings: &mut crate::hub_join::timing::Steps,
    ) -> Result<Value, HandlerError> {
        Box::pin(self.continue_join(runtime, pending, deadline, timings)).await
    }

    async fn join_plan(
        &self,
        target: &crate::hub_join::Target,
        now: i64,
        deadline: Instant,
    ) -> Result<entorhinal_core::hub_join::JoinPlan, HandlerError> {
        self.review_join(target, now, deadline).await
    }
    async fn reconcile_report(&self, deadline: Instant) -> Result<Value, HandlerError> {
        Ok(self.reconcile_review(deadline).await?.report)
    }
    async fn reconcile_review(&self, deadline: Instant) -> Result<reconcile::Review, HandlerError> {
        Box::pin(self.review_reconcile(deadline)).await
    }
    async fn resume_reconcile(
        &self,
        pending: entorhinal_core::hub_reconcile::PendingReconcile,
        deadline: Instant,
    ) -> Result<Value, HandlerError> {
        Box::pin(self.continue_reconcile(pending, deadline)).await
    }
    async fn live_open_moves(&self, deadline: Instant) -> Result<Vec<String>, HandlerError> {
        self.health.hub.require_bucket()?;
        let mut moves = Vec::new();
        let keys = self.link.transport.join_keys("move.", deadline).await?;
        for key in keys {
            let Some(cut) = key.strip_prefix("move.") else {
                continue;
            };
            let Some(bytes) = self
                .kv_fence_entry(&key, deadline)
                .await?
                .and_then(|entry| entry.value)
            else {
                continue;
            };
            let verified = async {
                let known = self
                    .verify_kv(&key, &bytes, Sight::FirstOrAfterGap, deadline)
                    .await?;
                let record: crate::hub_moves::Move =
                    serde_json::from_value(known.body).map_err(crate::invalid_params)?;
                record.judge(cut, &known.record.header().writer, None, true)?;
                Ok::<_, HandlerError>(record)
            }
            .await;
            match verified {
                Ok(record) if !record.state.terminal() => moves.push(cut.to_owned()),
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "record_invalid"
                            | "signature_invalid"
                            | "invalid_params"
                            | "move_state_conflict"
                    ) =>
                {
                    tracing::warn!(
                        cut,
                        code = error.code,
                        "ignoring an invalid fleet move in the hub admission scan"
                    );
                }
                Err(error) => return Err(error),
            }
        }
        Ok(moves)
    }
    async fn follow_reconcile_fence(
        &self,
        deadline: Instant,
    ) -> Result<reconcile::follow::FenceState, HandlerError> {
        reconcile::follow::follow_fence(
            &self.link.transport,
            &self.health,
            &self.sql,
            self.permission_recovery.as_ref(),
            deadline,
        )
        .await
    }

    async fn start_installed_tail(
        &self,
        deadline: Instant,
    ) -> Result<tokio::task::JoinHandle<()>, HandlerError> {
        IdentityLog::start_installed_tail(self, deadline).await
    }
    async fn applied(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.applied_sequence(deadline).await
    }

    async fn catch_up(&self, deadline: Instant) -> Result<(), HandlerError> {
        wait_for_applied(self, self.log_head(deadline).await?, deadline).await
    }

    async fn append_folder_presence(
        &self,
        key: &str,
        digest: &str,
        expected: u64,
        body: Value,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let machine = self.box_id.to_string();
        if body["op"] != entorhinal_core::folder_presence::OP || body["machine"] != machine {
            return Err(HandlerError::new(
                "record_invalid",
                "folder presence must name the local writer",
            ));
        }
        let writer_ep = self.writer_episode(deadline).await?;
        let landed = self
            .append(
                PlannedAppend {
                    request_key: key,
                    params_digest: digest,
                    writer_ep,
                    expected,
                    body,
                },
                move |store, _| crate::shared_write::replan_folder_presence(store, &machine),
                deadline,
            )
            .await?;
        wait_for_applied(
            self,
            landed.position.ok_or_else(position_conflict)?,
            deadline,
        )
        .await
    }

    async fn append_local(
        &self,
        key: &str,
        digest: &str,
        expected: u64,
        body: Value,
        continuation: Option<&entorhinal_core::HubContinuation>,
        replan: LocalReplan,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.append_served(
            key,
            digest,
            expected,
            body,
            continuation,
            ReplanKind::Sql(replan),
            deadline,
        )
        .await
    }

    async fn append_target(
        &self,
        append: TargetAppend<'_>,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.append_served(
            append.key,
            append.digest,
            append.expected,
            append.body,
            append.continuation,
            ReplanKind::Install(append.replan),
            deadline,
        )
        .await
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    #[allow(clippy::too_many_arguments)]
    async fn append_served(
        &self,
        key: &str,
        digest: &str,
        expected: u64,
        body: Value,
        continuation: Option<&entorhinal_core::HubContinuation>,
        replan: ReplanKind,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let writer_ep = self.writer_episode(deadline).await?;
        let landed = self
            .append_inner(
                PlannedAppend {
                    request_key: key,
                    params_digest: digest,
                    writer_ep,
                    expected,
                    body,
                },
                replan,
                Some(continuation),
                deadline,
            )
            .await?;
        let position = landed.position.ok_or_else(position_conflict)?;
        wait_for_applied(self, position, deadline)
            .await
            .map_err(|error| {
                if error.code == "hub_unavailable" {
                    crate::hub_transport::unsettled(&landed.op_id)
                } else {
                    error
                }
            })?;
        let key = key.to_owned();
        let digest = digest.to_owned();
        self.sql
            .run(deadline, "hub_local_reply", move |store| {
                Ok(store.hub_local_reply(&key, &digest)?)
            })
            .await?
            .ok_or_else(|| {
                HandlerError::new("storage_error", "hub tail applied without a local reply")
            })
    }
}

pub(super) struct AcceptedKv {
    pub record: VerifiedRecord,
    pub body: Value,
    pub writer_current: bool,
    pub applied: u64,
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> IdentityLog<T, U> {
    pub(super) fn epoch_watch(&self) -> Option<Feed<KvDelivery>> {
        self.link.transport.epoch_watch(self.box_id.to_string())
    }

    pub(super) async fn kv_published_at(
        &self,
        key: &str,
        revision: u64,
        deadline: Instant,
    ) -> Result<Option<i64>, HandlerError> {
        self.link
            .transport
            .kv_published_at(key, revision, deadline)
            .await
    }

    pub(super) fn peer_keys(&self) -> &dyn PeerKeysRead {
        self.link.peers.as_ref()
    }

    pub(super) fn anchor_changes(&self) -> watch::Receiver<u64> {
        self.membership.changes()
    }

    pub(super) fn require_known_member(
        &self,
        box_id: &str,
        episode: u64,
        applied: u64,
    ) -> Result<(), HandlerError> {
        self.membership
            .require_known_member(box_id, episode, applied)
    }

    pub(super) async fn write_epoch_step(
        &self,
        request_key: &str,
        digest: &str,
        step: &Step,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        let writer_ep = self.writer_episode(deadline).await?;
        self.write_epoch_step_as(writer_ep, request_key, digest, step, deadline)
            .await
    }

    pub(super) async fn write_first_archive(
        &self,
        request_key: &str,
        digest: &str,
        step: &Step,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        // The snapshot is installed, but the normal membership barrier is
        // still closed: starting the tail before seeding could mark it ready.
        self.health.hub.require_bucket()?;
        let applied = self.applied_sequence(deadline).await?;
        let episode = self.membership.can_write(applied).ok_or_else(|| {
            HandlerError::new(
                "hub_not_ready",
                "Waiting to finish setting up this computer.",
            )
        })?;
        self.write_epoch_step_as(episode, request_key, digest, step, deadline)
            .await
    }

    pub(super) async fn write_join_request(
        &self,
        writer_ep: u64,
        request_key: &str,
        expected: u64,
        body: Value,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let key = format!("wrapreq.{}", self.box_id);
        let digest = hub_write::params_digest(&key, &body)?;
        self.write_epoch_step_as(
            writer_ep,
            request_key,
            &digest,
            &Step {
                name: "wrapreq".into(),
                key,
                expected,
                payload: Payload::Record {
                    kind: "wrapreq".into(),
                    body,
                    snapshot_id: None,
                },
            },
            deadline,
        )
        .await?;
        Ok(())
    }

    async fn write_epoch_step_as(
        &self,
        writer_ep: u64,
        request_key: &str,
        digest: &str,
        step: &Step,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        let trust = MemberTrust {
            epoch: self.link.trust.as_ref(),
            epoch_reader: self.epoch.as_deref(),
            membership: &self.membership,
            sql: &self.sql,
            base: self.base,
        };
        self.link
            .writer(&self.sql, &trust)
            .run(
                &hub_write::Request {
                    request_key,
                    params_digest: digest,
                    writer: &self.box_id.to_string(),
                    writer_ep,
                },
                step,
                None,
                deadline,
            )
            .await
    }

    pub(super) fn membership_ready(&self) -> bool {
        self.health.hub_membership.load(Ordering::Acquire) == 2
    }

    pub(super) async fn holder_current(
        &self,
        holder: &str,
        episode: u64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        Ok(self.membership_ready()
            && self
                .membership
                .open_episode(holder, self.applied_sequence(deadline).await?)
                == Some(episode)
            && crate::hub_membership::box_id(holder))
    }

    pub(super) fn current_member_episode(&self, holder: &str, applied: u64) -> Option<u64> {
        self.membership.current_member_episode(holder, applied)
    }

    pub(super) fn current_member_episodes(&self, applied: u64) -> Option<Vec<(String, u64)>> {
        self.membership.current_member_episodes(applied)
    }

    fn shared_op_capability(op: &str) -> Option<&'static str> {
        match op {
            entorhinal_core::agent::SET_SUPERVISOR_OP => {
                Some(entorhinal_core::agent::SET_SUPERVISOR_OP)
            }
            entorhinal_core::catalog_auto_updates::SET_OP => {
                Some(entorhinal_core::catalog_auto_updates::SET_OP)
            }
            entorhinal_core::catalog_auto_updates::TRIED_OP => {
                Some(entorhinal_core::catalog_auto_updates::TRIED_OP)
            }
            entorhinal_core::UNPLACE_PROJECT_OP => Some(entorhinal_core::UNPLACE_PROJECT_OP),
            entorhinal_core::folder_presence::OP => Some(entorhinal_core::folder_presence::OP),
            "mail.assign" | "mail.move" | "mail.edit" | "mail.unassign" | "mail.activate"
            | "mail.computer_ack" | "mail.lift_limit" => {
                Some(entorhinal_core::mail_assignments::SHARED_OP)
            }
            entorhinal_core::mail_assignments::END_ALL_OP => {
                Some(entorhinal_core::mail_assignments::END_ALL_OP)
            }
            entorhinal_core::catalog_remove::OP
            | entorhinal_core::catalog_cutover::OP
            | entorhinal_core::project_pack::SET_OP
            | entorhinal_core::project_pack::defaults::ENTRY_OP => {
                Some(entorhinal_core::catalog_install_target::CUTOVER)
            }
            entorhinal_core::catalog_install_target::SET_OP
            | entorhinal_core::catalog_use::ENTRY_OP => {
                Some(entorhinal_core::catalog_install_target::INSTALL_SET)
            }
            _ => None,
        }
    }

    #[inline(never)]
    fn check_shared_op<'a>(
        &'a self,
        op: &'a str,
        deadline: Instant,
    ) -> BoxFuture<'a, Result<(), HandlerError>> {
        let Some(capability) = Self::shared_op_capability(op) else {
            return Box::pin(std::future::ready(Ok(())));
        };
        Box::pin(self.require_shared_op(capability, deadline))
    }

    fn field_shared_ops(body: &Value) -> Result<Vec<&'static str>, HandlerError> {
        use entorhinal_core::catalog_install_target::{
            requires_cutover, InstallPin, CONNECT_REF_OP, CUTOVER, INSTALL_SET, SET_OP,
        };
        use entorhinal_core::project_removal_receipt as receipt;
        let mut ops = Vec::new();
        let mut push = |op: &'static str| {
            if !ops.contains(&op) {
                ops.push(op);
            }
        };
        if body["op"] == "project.shared" {
            if let Some(agents) = body["agents"].as_array() {
                if agents
                    .iter()
                    .any(|agent| agent["op"] != "agent.set_namespace")
                {
                    push(entorhinal_core::agent::HEAD_HANDOVER_OP);
                }
                if agents
                    .iter()
                    .any(|agent| agent["op"] == entorhinal_core::agent::SET_SUPERVISOR_OP)
                {
                    push(entorhinal_core::agent::SET_SUPERVISOR_OP);
                }
            }
        }
        for (table, capability) in entorhinal_core::catalog_auto_updates::TABLE_OPS {
            if body["tables"].get(table).is_some() {
                push(capability);
            }
        }
        use entorhinal_core::catalog_auto_updates::{AUDIT_OP, SET_OP as SWITCH_OP, TRIED_OP};
        if body["op"] == SWITCH_OP && body["on"] == true {
            push(AUDIT_OP);
            push(TRIED_OP);
        }
        if body.get("automatic_audit").is_some() {
            push(AUDIT_OP);
        }
        if body["tables"].get(receipt::TABLE).is_some() {
            push(receipt::SHARED_OP);
        }
        if entorhinal_core::catalog_default_install::gated_fields(body) {
            push(entorhinal_core::catalog_default_install::SHARED_OP);
        }
        if body
            .pointer("/tables/project/upsert")
            .and_then(Value::as_array)
            .is_some_and(|rows| rows.iter().any(|row| row.get("rootless").is_some()))
        {
            push(entorhinal_core::PROJECT_ROOTLESS_OP);
        }
        let github = |pin: &Value| pin["source"] == "github";
        if [
            "/selection/pins",
            "/selection/closure",
            "/tables/catalog_install_pin/upsert",
        ]
        .into_iter()
        .any(|path| {
            body.pointer(path)
                .and_then(Value::as_array)
                .is_some_and(|pins| pins.iter().any(github))
        }) || body
            .pointer("/tables/catalog_install_lock/upsert")
            .and_then(Value::as_array)
            .is_some_and(|rows| {
                rows.iter()
                    .filter_map(|row| row["pin"].as_str())
                    .filter_map(|pin| serde_json::from_str::<Value>(pin).ok())
                    .any(|pin| github(&pin))
            })
        {
            push(entorhinal_core::catalog_pin_source::SHARED_OP);
        }
        if body
            .pointer("/selection/closure")
            .and_then(Value::as_array)
            .is_some_and(|pins| pins.iter().any(|pin| pin.get("connect_ref").is_some()))
            || body
                .pointer("/tables/catalog_install_lock/upsert")
                .and_then(Value::as_array)
                .is_some_and(|rows| {
                    rows.iter()
                        .filter_map(|row| row["pin"].as_str())
                        .any(crate::hub_switch::snapshot::pin_has_connect_ref)
                })
        {
            push(CONNECT_REF_OP);
        }
        if body["op"] == SET_OP {
            if let Some(pins) = body.pointer("/selection/pins") {
                let pins: Vec<InstallPin> =
                    serde_json::from_value(pins.clone()).map_err(crate::invalid_params)?;
                if pins.iter().any(requires_cutover) {
                    push(CUTOVER);
                }
            }
        }
        if matches!(
            body["op"].as_str(),
            Some(entorhinal_core::project_pack::defaults::ENTRY_OP | CUTOVER)
        ) && body["selection"].is_object()
        {
            push(INSTALL_SET);
        }
        Ok(ops)
    }

    pub(super) fn required_shared_ops_for_body(
        body: &Value,
    ) -> Result<Vec<&'static str>, HandlerError> {
        let mut ops = Vec::new();
        if let Some(op) = body["op"].as_str().and_then(Self::shared_op_capability) {
            ops.push(op);
        }
        for op in Self::field_shared_ops(body)? {
            if !ops.contains(&op) {
                ops.push(op);
            }
        }
        Ok(ops)
    }

    async fn check_shared_fields(
        &self,
        body: &mut Value,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        // Optional tried markers degrade gracefully on older peers instead of
        // blocking a manual catalog edit.
        if body.get("automatic_tried").is_some() {
            match self
                .require_shared_op(entorhinal_core::catalog_auto_updates::TRIED_OP, deadline)
                .await
            {
                Ok(()) => (),
                Err(error) if error.code == "peer_build_too_old" => {
                    if let Some(Value::Array(rows)) = body
                        .as_object_mut()
                        .and_then(|object| object.remove("automatic_tried"))
                    {
                        for row in rows {
                            tracing::info!(package = %row["package"], version = %row["version"],
                                "a fleet peer could not record the manual catalog tried marker");
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
        for op in Self::field_shared_ops(body)? {
            self.require_shared_op(op, deadline).await?;
        }
        Ok(())
    }

    async fn require_shared_op(&self, op: &str, deadline: Instant) -> Result<(), HandlerError> {
        let applied = self.applied_sequence(deadline).await?;
        let skip_self = self
            .health
            .hub
            .movement
            .join_applying
            .load(Ordering::Acquire);
        self.require_members_shared_op(op, applied, skip_self, deadline)
            .await
    }

    pub(super) async fn require_head_handover(
        &self,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.require_shared_op(entorhinal_core::agent::HEAD_HANDOVER_OP, deadline)
            .await?;
        self.require_shared_op(entorhinal_core::agent::SET_SUPERVISOR_OP, deadline)
            .await
    }

    pub(super) async fn require_bootstrap_shared_op(
        &self,
        op: &str,
        head: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.require_members_shared_op(op, head, true, deadline)
            .await
    }

    async fn require_members_shared_op(
        &self,
        op: &str,
        applied: u64,
        skip_self: bool,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.require_members_shared_op_with(
            op,
            applied,
            skip_self,
            |key| async move { self.kv_fence_entry(&key, deadline).await },
            deadline,
        )
        .await
    }

    pub(super) async fn require_members_shared_op_with<F, Fut>(
        &self,
        op: &str,
        applied: u64,
        skip_self: bool,
        fetch_kv: F,
        deadline: Instant,
    ) -> Result<(), HandlerError>
    where
        F: Fn(String) -> Fut,
        Fut: std::future::Future<Output = Result<Option<crate::hub_write::KvEntry>, HandlerError>>,
    {
        let members = self.membership.shared_op_members(applied).ok_or_else(|| {
            HandlerError::new("hub_not_ready", "hub membership barrier has not passed")
        })?;
        let boxes = members.iter().map(|(id, _)| id.clone()).collect();
        let names = self
            .sql
            .run(deadline, "catalog_peer_names", move |store| {
                Ok(store.catalog_computer_names(boxes)?)
            })
            .await?;
        let mut computers = Vec::new();
        let mut unknown = Vec::new();
        let self_id = skip_self.then(|| self.box_id.to_string());
        for ((box_id, episode), name) in members.into_iter().zip(names) {
            // Skip this computer while bootstrapping an empty hub or during a
            // hub join (preview and apply): its own `node.<self>` publisher is
            // paused until the log is installed and the join finishes, while
            // its running code already supports every op it emits.
            if self_id.as_deref() == Some(box_id.as_str()) {
                continue;
            }
            let key = crate::hub_moves::node_key(&box_id);
            let supports: Result<bool, HandlerError> = async {
                let Some(bytes) = fetch_kv(key.clone()).await?.and_then(|entry| entry.value) else {
                    // A paired computer publishes both a key entry in the log
                    // and its `node.<id>` advertisement only after joining this
                    // hub. A peer with neither is not following this hub's log
                    // yet, so it must not block fleet writes or joins. In an
                    // empty hub that is every peer: nobody can have advertised
                    // there, so waiting for them would never end.
                    return Ok(!self
                        .membership
                        .published_in_open_episode(&box_id, episode, applied));
                };
                let record = self
                    .verify_kv(&key, &bytes, Sight::SharedOpSupport, deadline)
                    .await?;
                let header = record.record.header();
                let node: crate::hub_moves::Node =
                    serde_json::from_value(record.body).map_err(crate::invalid_params)?;
                if header.kind != "node"
                    || header.writer != box_id
                    || !node.valid_advertisement(&box_id)
                {
                    return Err(HandlerError::new(
                        "record_invalid",
                        "invalid node advertisement",
                    ));
                }
                if header.writer_ep != episode {
                    return Err(HandlerError::new(
                        "member_episode_invalid",
                        "node advertisement is not from the current membership episode",
                    ));
                }
                Ok(node
                    .shared_ops
                    .is_some_and(|ops| ops.iter().any(|name| name == op)))
            }
            .await;
            match supports {
                Ok(true) => (),
                Ok(false) if op == entorhinal_core::mail_assignments::END_ALL_OP => {
                    return Err(crate::mail_assignments::end_all::computer_too_old(
                        &box_id, &name,
                    ));
                }
                Ok(false) if op == entorhinal_core::mail_assignments::SHARED_OP => {
                    return Err(HandlerError {
                        code: "too_old".into(),
                        message: "One of your computers can't handle mail assignments yet. Update it first.".into(),
                        detail: Some(serde_json::json!({"computer_id": box_id})),
                    });
                }
                Ok(false) => computers.push(name),
                Err(error) => {
                    tracing::warn!(
                        target: "identity_log",
                        %box_id,
                        code = %error.code,
                        message = %error.message,
                        "could not verify member's shared operation support"
                    );
                    unknown.push(name);
                }
            }
        }
        if !unknown.is_empty() {
            unknown.sort_unstable();
            return Err(HandlerError {
                code: "hub_unavailable".into(),
                message: "could not verify shared operation support for some computers".into(),
                detail: Some(serde_json::json!({"class":"transient","op":op,"computers":unknown})),
            });
        }
        if computers.is_empty() {
            return Ok(());
        }
        computers.sort_unstable();
        let (code, detail) = if matches!(
            op,
            entorhinal_core::agent::SET_SUPERVISOR_OP | entorhinal_core::UNPLACE_PROJECT_OP
        ) {
            (
                "fleet_not_ready",
                serde_json::json!({"computers":computers}),
            )
        } else {
            (
                "peer_build_too_old",
                serde_json::json!({"op":op,"computers":computers}),
            )
        };
        Err(HandlerError {
            code: code.into(),
            message: "some computers have not advertised support for this shared operation".into(),
            detail: Some(detail),
        })
    }

    pub(super) fn episode_closed(&self, holder: &str, episode: u64, applied: u64) -> bool {
        self.membership.episode_closed(holder, episode, applied)
    }

    pub(super) async fn log_head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.link.transport.log_head(deadline).await
    }

    pub(super) async fn kv_fence_entry(
        &self,
        key: &str,
        deadline: Instant,
    ) -> Result<Option<hub_write::KvEntry>, HandlerError> {
        self.link.transport.kv_fence_entry(key, deadline).await
    }

    pub(super) async fn writer_episode(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.health.hub.require_bucket()?;
        if self.membership_ready()
            || self
                .sql
                .run(deadline, "hub_log_base", |store| {
                    Ok(store.hub_log_base()?.is_none())
                })
                .await?
        {
            if let Some(episode) = self
                .membership
                .can_write(self.applied_sequence(deadline).await?)
            {
                return Ok(episode);
            }
        }
        Err(HandlerError::new(
            "hub_not_ready",
            "hub membership barrier has not passed",
        ))
    }

    pub(super) async fn write_residence(
        &self,
        request: &hub_write::Request<'_>,
        step: &Step,
        next: Option<hub_write::NextStep<'_>>,
        replan: Option<&dyn LogReplan>,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        self.health.hub.require_bucket()?;
        let _guard = timeout_at(deadline, self.writer.lock())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "waiting for the hub writer")
            })?;
        let key = request.request_key.to_owned();
        let row = self
            .sql
            .run(deadline, "hub_attempt", move |store| {
                Ok(store.hub_attempt(&key)?)
            })
            .await?;
        if row.as_ref().is_none_or(|row| row.outcome.is_none())
            && self.writer_episode(deadline).await? != request.writer_ep
        {
            return Err(HandlerError::new(
                "member_episode_invalid",
                "residence writer's episode has closed",
            ));
        }
        let trust = MemberTrust {
            epoch: self.link.trust.as_ref(),
            epoch_reader: self.epoch.as_deref(),
            membership: &self.membership,
            sql: &self.sql,
            base: self.base,
        };
        Writer {
            replan,
            ..self.link.writer(&self.sql, &trust)
        }
        .run(request, step, next, deadline)
        .await
    }

    pub(super) async fn record_residence_applied(
        &self,
        record: &VerifiedRecord,
        revision: u64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let trust = MemberTrust {
            epoch: self.link.trust.as_ref(),
            epoch_reader: self.epoch.as_deref(),
            membership: &self.membership,
            sql: &self.sql,
            base: self.base,
        };
        self.link
            .writer(&self.sql, &trust)
            .record_applied(record, revision, deadline)
            .await?;
        Ok(())
    }

    pub(super) async fn verify_kv(
        &self,
        key: &str,
        bytes: &[u8],
        sight: Sight,
        deadline: Instant,
    ) -> Result<AcceptedKv, HandlerError> {
        let record = UnverifiedRecord::parse(key, bytes)?;
        let join = matches!(
            record.header().kind.as_str(),
            "epoch" | "wrap" | "wrapreq" | "wrapjoin"
        );
        let applied = self.applied_sequence(deadline).await?;
        if let Some(epoch) = record.epoch() {
            let owned_key = key.to_owned();
            let old = self
                .sql
                .run(deadline, "hub_kv_cached", move |store| {
                    Ok(store.hub_kv_cached(&owned_key)?.and_then(|row| row.value))
                })
                .await?;
            if let Some(old) = old {
                let previous = UnverifiedRecord::parse(key, &old)?.epoch();
                reject_rollback(previous, Some(epoch))?;
            }
        }
        let record = if join {
            self.membership
                .verify_kv(record, applied, sight, deadline)
                .await?
                .0
        } else {
            let key = match self.membership.kv_key(&record, applied, sight)? {
                Some(key) => key,
                None => {
                    let head = self.link.transport.log_head(deadline).await?;
                    self.membership.discover_cached(head, deadline).await?;
                    self.membership
                        .kv_key(&record, applied.max(head), sight)?
                        .ok_or_else(|| {
                            crate::hub_membership::writer_unknown(&record.header().writer)
                        })?;
                    wait_for_applied(self, head, deadline).await?;
                    self.membership
                        .kv_key(&record, self.applied_sequence(deadline).await?, sight)?
                        .ok_or_else(|| {
                            crate::hub_membership::writer_unknown(&record.header().writer)
                        })?
                }
            };
            let verified = record.verify(&key)?;
            if !self.membership_ready() {
                return Err(HandlerError::new(
                    "hub_membership_stale",
                    "hub membership view is catching up",
                ));
            }
            verified
        };
        let applied = self.applied_sequence(deadline).await?;
        let writer_current = record.header().kind != "wrapreq"
            && self
                .membership
                .open_episode(&record.header().writer, applied)
                == Some(record.header().writer_ep);
        if matches!(sight, Sight::ReplacesCached)
            && record.header().kind != "wrapreq"
            && !writer_current
        {
            return Err(HandlerError::new(
                "member_episode_invalid",
                "replacement writer is not in its current episode",
            ));
        }
        if let (Some(reader), Some(epoch)) = (&self.epoch, record.epoch()) {
            reader.require_for_open(epoch, deadline).await?;
        }
        let body = timeout_at(deadline, record.open(self.link.vault.as_ref()))
            .await
            .map_err(|_| HandlerError::new("hub_unavailable", "fleet KV open timed out"))??;
        let body = serde_json::from_slice(&body).map_err(crate::invalid_params)?;
        crate::hub_membership::validate_kv_body(&record, &body)?;
        if !join && (!self.membership_ready() || self.applied_sequence(deadline).await? != applied)
        {
            return Err(HandlerError::new(
                "hub_membership_stale",
                "hub membership view is catching up",
            ));
        }
        Ok(AcceptedKv {
            record,
            body,
            writer_current,
            applied,
        })
    }

    pub(super) async fn applied_sequence(&self, deadline: Instant) -> Result<u64, HandlerError> {
        applied_sequence(&self.sql, self.base, deadline).await
    }

    /// Retry at the same position with the saved body. A new position needs a
    /// fresh body built against the applied store, not a copy of old rows.
    pub(super) async fn append(
        &self,
        plan: PlannedAppend<'_>,
        replan: impl Fn(&RegistryStore, &Value) -> Result<Replanned, HandlerError>
            + Send
            + Sync
            + 'static,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        self.append_inner(
            plan,
            ReplanKind::Sql(Arc::new(move |store, body, _| replan(store, body))),
            None,
            deadline,
        )
        .await
    }

    async fn append_inner(
        &self,
        mut plan: PlannedAppend<'_>,
        replan: ReplanKind,
        local: Option<Option<&entorhinal_core::HubContinuation>>,
        deadline: Instant,
    ) -> Result<hub_write::Landed, HandlerError> {
        self.health.hub.require_bucket()?;
        let kind = op(&plan.body)?.to_owned();
        let _guard = if local.is_none() {
            Some(
                timeout_at(deadline, self.writer.lock())
                    .await
                    .map_err(|_| {
                        HandlerError::new(
                            "identity_log_contended",
                            "waiting for the hub log writer",
                        )
                    })?,
            )
        } else {
            None
        };
        if matches!(self.health.log_state.load(Ordering::Relaxed), 4..=6) {
            return Err(HandlerError::new(
                "identity_log_stalled",
                "hub identity-log tail has stopped",
            ));
        }
        if self
            .membership
            .can_write(self.applied_sequence(deadline).await?)
            != Some(plan.writer_ep)
        {
            return Err(HandlerError::new(
                "member_episode_invalid",
                "local box cannot write in that membership episode",
            ));
        }
        let trust = MemberTrust {
            epoch: self.link.trust.as_ref(),
            epoch_reader: self.epoch.as_deref(),
            membership: &self.membership,
            sql: &self.sql,
            base: self.base,
        };
        // A use report or removal already saved for sending must still reach
        // the hub even if another computer's advertised supported ops changed
        // since it was saved. If the hub head moved and the entry has to be
        // planned again, the replan runs the op check itself.
        if !matches!(local, Some(None))
            || !matches!(
                kind.as_str(),
                entorhinal_core::catalog_use::ENTRY_OP
                    | entorhinal_core::catalog_remove::OP
                    | entorhinal_core::catalog_cutover::OP
                    | entorhinal_core::project_pack::SET_OP
                    | entorhinal_core::project_pack::defaults::ENTRY_OP
            )
        {
            self.check_shared_op(&kind, deadline).await?;
        }
        self.check_shared_fields(&mut plan.body, deadline).await?;
        if let Some(pins) = local
            .flatten()
            .map(|local| local.catalog_install_pins.clone())
            .filter(|pins| !pins.is_empty())
        {
            self.sql
                .run(
                    deadline,
                    "check catalog install before append",
                    move |store| Ok(store.check_catalog_install_pins(&pins)?),
                )
                .await?;
        }
        let planner = Planner {
            log: self,
            replan,
            writer_ep: plan.writer_ep,
        };
        let writer = Writer {
            replan: Some(&planner),
            ..self.link.writer(&self.sql, &trust)
        };
        let request = hub_write::Request {
            request_key: plan.request_key,
            params_digest: plan.params_digest,
            writer: &self.box_id.to_string(),
            writer_ep: plan.writer_ep,
        };
        let step = Step {
            name: if local.is_some() {
                format!("local:{kind}")
            } else {
                kind.clone()
            },
            key: LOG_KEY.into(),
            expected: plan.expected,
            payload: Payload::Record {
                kind,
                body: plan.body,
                snapshot_id: None,
            },
        };
        match local {
            Some(continuation) => {
                writer
                    .run_local(&request, &step, continuation, deadline)
                    .await
            }
            None => writer.run(&request, &step, None, deadline).await,
        }
    }
}

struct Planner<'a, T, U> {
    log: &'a IdentityLog<T, U>,
    replan: ReplanKind,
    writer_ep: u64,
}

impl<T, U> LogReplan for Planner<'_, T, U>
where
    T: LogTransport,
    U: Trust + Send + Sync + 'static,
{
    fn wait_for_head(
        &self,
        sequence: u64,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<(), HandlerError>> {
        Box::pin(wait_for_applied(self.log, sequence, deadline))
    }

    fn after_image(
        &self,
        saved: Value,
        id: String,
        deadline: Instant,
    ) -> BoxFuture<'_, Result<Replanned, HandlerError>> {
        let replan = &self.replan;
        let membership = self.log.membership.clone();
        let writer_ep = self.writer_ep;
        let base = self.log.base;
        Box::pin(async move {
            let saved_op = op(&saved)?;
            if let Err(error) = self.log.check_shared_op(saved_op, deadline).await {
                // Propagate hub failures without saving a refusal for the request key.
                if matches!(
                    saved_op,
                    entorhinal_core::catalog_use::ENTRY_OP
                        | entorhinal_core::catalog_remove::OP
                        | entorhinal_core::project_pack::SET_OP
                        | entorhinal_core::project_pack::defaults::ENTRY_OP
                ) && error.code == "peer_build_too_old"
                {
                    return Ok(Replanned::Refused(error));
                }
                return Err(error);
            }
            let replan = match replan {
                ReplanKind::Install(replan) => {
                    // Registry and consumer I/O run outside SQL. A result only
                    // describes the log position held throughout that work.
                    for _ in 0..3 {
                        let head = self.log.log_head(deadline).await?;
                        wait_for_applied(self.log, head, deadline).await?;
                        if membership.can_write(head) != Some(writer_ep) {
                            return Err(HandlerError::new(
                                "member_episode_invalid",
                                "local box cannot replan in that membership episode",
                            ));
                        }
                        let result = replan(saved.clone(), id.clone(), deadline).await;
                        if self.log.log_head(deadline).await? != head {
                            continue;
                        }
                        return Ok(match result? {
                            Replanned::WithLocal(mut body, local) if op(&body)? == saved_op => {
                                if let Err(error) =
                                    self.log.check_shared_fields(&mut body, deadline).await
                                {
                                    if error.code == "peer_build_too_old" {
                                        return Ok(Replanned::Refused(error));
                                    }
                                    return Err(error);
                                }
                                Replanned::AtHead(head, body, local)
                            }
                            Replanned::Refused(error) => Replanned::Refused(error),
                            _ => {
                                return Err(HandlerError::new(
                                    "record_invalid",
                                    "install replan changed the identity-log operation",
                                ))
                            }
                        });
                    }
                    return Err(hub_write::moved());
                }
                ReplanKind::Sql(replan) => replan.clone(),
            };
            let mut outcome = self
                .log
                .sql
                .run(deadline, "replan_hub_write", move |store| {
                    let applied =
                        hub_sequence(base, store.identity_log_status()?.last_applied_position)?;
                    if membership.can_write(applied) != Some(writer_ep) {
                        return Err(HandlerError::new(
                            "member_episode_invalid",
                            "local box cannot replan in that membership episode",
                        ));
                    }
                    let outcome = replan(store, &saved, &id)?;
                    if let Replanned::Body(body) | Replanned::WithLocal(body, _) = &outcome {
                        if op(body)? != op(&saved)? {
                            return Err(HandlerError::new(
                                "record_invalid",
                                "re-plan changed the identity-log operation",
                            ));
                        }
                    }
                    Ok(outcome)
                })
                .await?;
            if let Replanned::Body(body) | Replanned::WithLocal(body, _) = &mut outcome {
                if let Err(error) = self.log.check_shared_fields(body, deadline).await {
                    return if error.code == "peer_build_too_old" {
                        Ok(Replanned::Refused(error))
                    } else {
                        Err(error)
                    };
                }
            }
            Ok(outcome)
        })
    }
}

pub(super) async fn wait_for_applied<T: LogTransport, U: Trust + Send + Sync + 'static>(
    log: &IdentityLog<T, U>,
    sequence: u64,
    deadline: Instant,
) -> Result<(), HandlerError> {
    let unavailable = || {
        HandlerError::new(
            "hub_unavailable",
            format!("hub tail did not apply through sequence {sequence}"),
        )
    };
    timeout_at(deadline, async {
        loop {
            // Register before reading progress so a concurrent commit cannot
            // leave the re-plan parked behind a cursor it has already reached.
            let notified = log.commits.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if log.applied_sequence(deadline).await? >= sequence {
                return Ok(());
            }
            if matches!(log.health.log_state.load(Ordering::Relaxed), 4..=6) {
                return Err(unavailable());
            }
            notified.await;
        }
    })
    .await
    .map_err(|_| unavailable())?
}

pub(super) async fn applied_sequence(
    sql: &HubSql,
    base: i64,
    deadline: Instant,
) -> Result<u64, HandlerError> {
    sql.run(deadline, "identity_log_status", move |store| {
        hub_sequence(base, store.identity_log_status()?.last_applied_position)
    })
    .await
}

fn op(body: &Value) -> Result<&str, HandlerError> {
    body.get("op")
        .and_then(Value::as_str)
        .filter(|op| !op.is_empty())
        .ok_or_else(|| HandlerError::new("record_invalid", "identity-log body has no op"))
}

pub(super) fn hub_sequence(base: i64, applied: i64) -> Result<u64, HandlerError> {
    applied
        .checked_sub(base)
        .and_then(|sequence| u64::try_from(sequence).ok())
        .ok_or_else(|| {
            HandlerError::new("identity_log_stalled", "hub cursor precedes the log base")
        })
}

fn registry_position(base: i64, sequence: u64) -> Result<i64, HandlerError> {
    i64::try_from(sequence)
        .ok()
        .filter(|sequence| *sequence > 0)
        .and_then(|sequence| base.checked_add(sequence))
        .ok_or_else(|| HandlerError::new("identity_log_stalled", "invalid hub log sequence"))
}

#[derive(Default)]
struct Snapshot {
    // Held only until all parts can be installed in one store transaction.
    entries: Vec<RemoteEntry>,
    records: Vec<VerifiedRecord>,
    bytes: Vec<Vec<u8>>,
    identity: Option<(String, u64)>,
}

fn tail_stop_message(cause: Option<&str>) -> &'static str {
    match cause {
        Some("lists_parted" | "bucket_reset" | "log_gap") => {
            "This computer and your main computer are out of sync. Sync this computer again to bring them together."
        }
        Some("signature_invalid" | "record_unreadable") => {
            "This computer couldn't read or verify a change from your other computers. A newer version may be needed."
        }
        _ => "hub identity-log tail stopped and needs a module restart to resume syncing shared records",
    }
}

struct Tail<T, U> {
    permission_recovery: Arc<dyn crate::hub_reconcile::callosum::PermissionRecoveryClient>,
    link: Arc<Link<T, U>>,
    sql: HubSql,
    health: Arc<HealthGauges>,
    commits: Arc<Notify>,
    base: i64,
    applied: i64,
    snapshot: Snapshot,
    membership: Arc<Membership<T>>,
    writer: Arc<tokio::sync::Mutex<()>>,
    connected_head: Option<u64>,
    observed_head: Option<u64>,
    compared_hub: Option<reconcile::ComparedHub>,
    epoch: Option<Arc<EpochReader<T>>>,
    highest_epoch: Option<u64>,
    linked: Arc<AtomicBool>,
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    async fn run(mut self, mut feed: Feed<LogDelivery>) {
        while self.run_once(feed).await && self.wait_for_fence_resolution().await {
            self.clear_tail_fence();
            self.commits.notify_waiters();
            feed = self
                .link
                .transport
                .tail(self.sequence())
                .with_durable_cursor();
        }
    }

    fn clear_tail_fence(&self) {
        self.linked.store(false, Ordering::Release);
        self.health.hub_membership.store(1, Ordering::Release);
        self.health.hub.movement.clear_fence_cause();
        self.health.log_state.store(0, Ordering::Release);
        self.health
            .hub
            .movement
            .breach
            .store(false, Ordering::Release);
        self.health.hub.set_log_hold(None);
        self.health.hub.set_vouch_blocked_by(Vec::new());
    }

    async fn run_once(&mut self, mut feed: Feed<LogDelivery>) -> bool {
        let mut peers = self.link.peers.clone().peer_key_updates();
        let (keys, mut key_updates) = watch::channel(());
        let (caught_up, publications) = watch::channel(None);
        // Dropping the tail also stops its two background tasks.
        let mut tasks = JoinSet::new();
        tasks.spawn(watch_own_key(self.link.signer.clone(), keys));
        tasks.spawn(
            KeyPublisher(IdentityLog {
                permission_recovery: self.permission_recovery.clone(),
                link: self.link.clone(),
                sql: self.sql.clone(),
                health: self.health.clone(),
                writer: self.writer.clone(),
                commits: self.commits.clone(),
                box_id: self
                    .membership
                    .own_box()
                    .parse()
                    .expect("this computer's own box id"),
                base: self.base,
                membership: self.membership.clone(),
                epoch: self.epoch.clone(),
                linked: self.linked.clone(),
            })
            .run(publications),
        );
        let mut retry_at = None;
        let mut own_retry_at = None;
        let mut peer_retry = None;
        let mut blocked = false;
        let mut held = None;
        let mut replayed_for = 0;
        let mut key_retry = KEY_RETRY_MIN;
        let mut tail_retry = TailRetry::default();
        // Whether this tail run has persisted hub_ready = 1 after catching up.
        // Reset on every new tail start; a failed SQL write keeps this false and
        // schedules a timer retry so an idle log cannot leave hub_ready at 0.
        let mut hub_ready_marked = false;
        let mut hub_ready_retry_at: Option<Instant> = None;
        let mut kept_rejoin_done = false;
        let mut kept_rejoin_checked_at: Option<i64> = None;
        loop {
            if !self.sql.available() {
                tasks.abort_all();
                return self
                    .stop(self.sequence() + 1, hub_write::store_unavailable())
                    .await;
            }
            let anchor_change;
            tokio::select! {
                event = feed.next_event(), if retry_at.is_none() => { anchor_change = Ok(false); match event {
                    FeedEvent::BucketReset => unreachable!("log feeds do not watch a bucket"),
                    FeedEvent::Disconnected => {
                        self.connected_head = None;
                        self.snapshot = Snapshot::default();
                    }
                    FeedEvent::Connected => {
                        self.connected_head = None;
                        self.update_barrier();
                        match self.reconnect().await {
                            Ok(()) => {
                                blocked = false;
                                // Discovery just read the current roster and this
                                // computer's own key.
                                peer_retry = None;
                                self.key_read_recovered(&mut key_retry);
                                tail_retry.recovered(&self.health);
                                if let Some(epoch) = &self.epoch { epoch.membership_changed.notify_one(); }
                            }
                            Err(error) if error.code == "join_pending" => {
                                blocked = true;
                                tail_retry.clear(&self.health);
                            }
                            Err(error) if public_key_read_failed(&error) => {
                                retry_at = Some(self.key_read_retry(&mut key_retry, &error));
                            }
                            Err(error) if self.retryable(&error) => {
                                retry_at = Some(tail_retry.retry(&self.health, "reconnect", &error));
                            }
                            Err(error) => { tasks.abort_all(); return self.stop(self.sequence() + 1, error).await; }
                        }
                    }
                    // Keep polling for a reconnect, but do not apply anything
                    // after the held entry. Reopening replays from the durable cursor.
                    // A new membership entry may name the key the held entry
                    // needs. Reopen once for each, so discovery reads it.
                    FeedEvent::Item(delivery) if blocked => {
                        if held.is_some()
                            && delivery.sequence > replayed_for
                            && UnverifiedRecord::membership_kind(&delivery.bytes)
                            && self.membership.through().is_some_and(|through| through < delivery.sequence)
                        {
                            replayed_for = delivery.sequence;
                            self.snapshot = Snapshot::default();
                            feed.replay();
                        }
                    }
                    FeedEvent::Item(delivery) => {
                        let sequence = delivery.sequence;
                        match self.apply(delivery).await {
                            Ok(committed) => {
                                tail_retry.recovered(&self.health);
                                if committed { feed.applied(sequence); }
                                if held == Some(sequence) {
                                    held = None;
                                    self.health.hub.set_log_hold(None);
                                    self.health.hub.movement.clear_fence_cause();
                                    self.health.log_state.store(0, Ordering::Release);
                                }
                            }
                            Err(error) if matches!(error.code.as_str(), "writer_unknown" | "vouch_conflict") => {
                                tail_retry.clear(&self.health);
                                self.report_log_hold(&error).await;
                                self.health.log_state.store(9, Ordering::Relaxed);
                                tracing::debug!(target: "identity_log", sequence, message = error.message, "hub identity-log tail held");
                                held = Some(sequence);
                                blocked = true;
                                self.connected_head = None;
                                self.commits.notify_waiters();
                            }
                            Err(error) if public_key_read_failed(&error) => {
                                self.connected_head = None;
                                self.snapshot = Snapshot::default();
                                retry_at = Some(self.key_read_retry(&mut key_retry, &error));
                            }
                            Err(error) if self.retryable(&error) => {
                                self.connected_head = None;
                                self.snapshot = Snapshot::default();
                                retry_at = Some(tail_retry.retry(&self.health, "apply", &error));
                            }
                            Err(error) => { tasks.abort_all(); return self.stop(sequence, error).await; }
                        }
                    }
                }},
                _ = async { tokio::time::sleep_until(retry_at.expect("scheduled replay")).await }, if retry_at.is_some() => {
                    retry_at = None;
                    feed.replay();
                    anchor_change = Ok(false);
                }
                _ = async {
                    match hub_ready_retry_at {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                }, if hub_ready_retry_at.is_some() => {
                    hub_ready_retry_at = None;
                    anchor_change = Ok(false);
                }
                update = async {
                    tokio::select! {
                        biased;
                        Some(update) = peers.next() => update,
                        _ = async {
                            match peer_retry.as_ref() {
                                Some((at, _)) => tokio::time::sleep_until(*at).await,
                                None => std::future::pending().await,
                            }
                        } => Ok(peer_retry.take().expect("scheduled peer refresh").1),
                    }
                } => {
                    anchor_change = match update {
                        Ok(peers) => {
                            let result = self.membership.refresh_peers(peers.clone(), Instant::now() + READ_BUDGET).await;
                            // A watch will not repeat an unchanged roster if applying it fails.
                            peer_retry = result.as_ref().is_err_and(|error| self.retryable(error))
                                .then(|| (Instant::now() + Duration::from_secs(1), peers));
                            result
                        }
                        Err(error) => Err(error),
                    };
                }
                _ = async {
                    tokio::select! {
                        Ok(()) = key_updates.changed() => {},
                        _ = async {
                            match own_retry_at {
                                Some(at) => tokio::time::sleep_until(at).await,
                                None => std::future::pending().await,
                            }
                        } => {},
                    }
                } => {
                    anchor_change = self.membership.refresh_own(Instant::now() + READ_BUDGET).await;
                    own_retry_at = match &anchor_change {
                        // Before discovery there is no roster, and refresh_own
                        // returns without reading the key.
                        Ok(_) if self.membership.through().is_some() => {
                            self.key_read_recovered(&mut key_retry);
                            None
                        }
                        Ok(_) => None,
                        Err(error) if public_key_read_failed(error) => {
                            Some(self.key_read_retry(&mut key_retry, error))
                        }
                        Err(error) => self.retryable(error)
                            .then(|| Instant::now() + Duration::from_secs(1)),
                    };
                }
            }
            match anchor_change {
                Ok(true) => {
                    if let Some(epoch) = &self.epoch {
                        epoch.membership_changed.notify_one();
                    }
                    if blocked {
                        self.snapshot = Snapshot::default();
                        feed.replay();
                    }
                }
                Err(error) if !self.retryable(&error) && !public_key_read_failed(&error) => {
                    tasks.abort_all();
                    return self.stop(self.sequence() + 1, error).await;
                }
                _ => {}
            }
            self.update_barrier();
            let should_check_rejoin =
                !kept_rejoin_done && kept_rejoin_checked_at != Some(self.applied);
            if !self.caught_up() {
                hub_ready_retry_at = None;
            } else if !hub_ready_marked || should_check_rejoin {
                match self
                    .sql
                    .run(Instant::now() + READ_BUDGET, "mark_hub_ready", |store| {
                        let marked = store.mark_hub_ready()?;
                        let restored = store.complete_kept_hub_rejoin(crate::unix_millis())?;
                        if restored {
                            store.remove_kept_rejoin_backup();
                        }
                        let still_pending = store.kept_hub_rejoin_roots_pending()?;
                        Ok((marked || restored, still_pending))
                    })
                    .await
                {
                    Ok((marked, still_pending)) => {
                        hub_ready_marked = true;
                        hub_ready_retry_at = None;
                        kept_rejoin_done = !still_pending;
                        kept_rejoin_checked_at = Some(self.applied);
                        if marked {
                            self.commits.notify_waiters();
                        }
                    }
                    Err(error) => {
                        tracing::warn!(target: "identity_log", code = error.code, cause = error.message, "could not record hub store readiness after catch-up; retrying");
                        hub_ready_retry_at = Some(Instant::now() + Duration::from_secs(1));
                    }
                }
            }
            caught_up.send_replace(self.caught_up().then(|| self.sequence()));
        }
    }

    fn sequence(&self) -> u64 {
        hub_sequence(self.base, self.applied).expect("valid applied hub position")
    }

    fn set_join_target(
        &self,
        target: Option<crate::hub_join::Target>,
    ) -> Result<bool, HandlerError> {
        if self.health.hub.movement.set_join_target(target)? {
            self.commits.notify_waiters();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn retryable(&self, error: &HandlerError) -> bool {
        matches!(
            error.code.as_str(),
            "hub_unavailable"
                | "hub_write_unsettled"
                | "credential_unavailable"
                | "vault_unavailable"
                | "epoch_key_unavailable"
                | "hub_sql_timeout"
                | "storage_error"
                | "local_identity_unavailable"
        )
    }

    async fn stop(&self, sequence: u64, error: HandlerError) -> bool {
        self.linked.store(false, Ordering::Release);
        self.set_barrier(false);
        self.health.hub.set_log_hold(None);
        self.health.hub.set_tail_retry_error(None);
        let state = match error.code.as_str() {
            "hub_log_gap" => 4,
            "signature_invalid" | "member_episode_invalid" | "membership_discovery_unresolved" => 5,
            _ => 6,
        };
        let movement = &self.health.hub.movement;
        match error.code.as_str() {
            "hub_log_position_conflict" | "hub_invariant_breach" => {
                movement.set_fence_cause("lists_parted");
                movement.breach.store(true, Ordering::Release);
            }
            "record_invalid" | "apply_failed" => {
                movement.set_fence_cause("record_unreadable");
            }
            // Unknown, store, and transport failures do not establish a fence
            // cause; clear any earlier one so `hub.move_status` omits `cause`.
            _ => movement.clear_fence_cause(),
        }
        self.health.log_state.store(state, Ordering::Release);
        self.commits.notify_waiters();
        let open = self
            .persist_reconcile_fence(&error.code, self.observed_head)
            .await;
        let cause = movement.status_fence_cause(
            self.health.log_state.load(Ordering::Acquire),
            self.health.hub.bucket_was_reset() && !movement.seeding(),
        );
        // Name the cause `cause`: a field named `message` replaces the event's
        // own message, which would hide that the tail stopped.
        tracing::warn!(
            target: "identity_log",
            sequence,
            code = error.code,
            cause = error.message,
            detail = error.cause(),
            "{}",
            tail_stop_message(cause)
        );
        open
    }

    /// Return when to retry after a failed fleet-record public key read, and
    /// report the retry in health. The wait doubles with each consecutive
    /// failure, up to `KEY_RETRY_MAX`.
    fn key_read_retry(&self, delay: &mut Duration, error: &HandlerError) -> Instant {
        let wait = *delay;
        *delay = (wait * 2).min(KEY_RETRY_MAX);
        // A held writer entry keeps its own state; it is degraded already.
        let _ = self.health.log_state.compare_exchange(
            0,
            KEY_READ_RETRYING,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        if wait == KEY_RETRY_MIN {
            tracing::warn!(target: "identity_log", code = error.code, cause = error.message, detail = error.cause(), retry_ms = wait.as_millis() as u64, "hub identity-log tail could not read a fleet-record key; retrying");
        } else {
            tracing::debug!(target: "identity_log", code = error.code, retry_ms = wait.as_millis() as u64, "hub identity-log tail still cannot read a fleet-record key");
        }
        Instant::now() + wait
    }

    /// Reset the key-read backoff after a successful read of this computer's
    /// key, and clear the retrying state from health.
    fn key_read_recovered(&self, delay: &mut Duration) {
        *delay = KEY_RETRY_MIN;
        if self
            .health
            .log_state
            .compare_exchange(KEY_READ_RETRYING, 0, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            tracing::info!(target: "identity_log", "hub identity-log tail read its fleet-record key again");
        }
    }

    async fn reconnect(&mut self) -> Result<(), HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        self.observed_head = None;
        self.compared_hub = None;
        let connection = self.health.hub.movement.connection();
        let (installed, installed_log) = self
            .sql
            .run(deadline, "installed_hub_id", |store| {
                Ok((store.installed_hub_id()?, store.reconcile_installed_log()?))
            })
            .await?;
        self.health.hub.movement.set_installed(installed.clone());
        let head = self.link.transport.log_head(deadline).await?;
        if connection != self.health.hub.movement.connection() || connection.moving {
            return Err(HandlerError::new(
                "hub_unavailable",
                "hub changed during reconnect",
            ));
        }
        // Keep the observed head for an incident even if the remaining checks
        // refuse to reconnect. No readiness barrier is raised until success.
        self.observed_head = Some(head);
        let mut first_hub = None;
        if let Some(hub) = connection.hub {
            self.compared_hub = installed_log.map(|installed| reconcile::ComparedHub {
                hub_id: hub.id.clone(),
                installed,
            });
            if let Some(target) = self.health.hub.movement.join_target() {
                if hub != target.hub {
                    let movement = &self.health.hub.movement;
                    let mut fetch = movement.join_fetch.lock().await;
                    // A leave may have finalized while reconnect waited for
                    // the fetch slot. Do not drop that target's keys again.
                    if movement.join_target().as_ref() == Some(&target)
                        && !self
                            .sql
                            .run(deadline, "hub_leave_reserved", |store| {
                                Ok(store.hub_leave_reserved()?)
                            })
                            .await?
                    {
                        fetch.stop().await;
                        let keys = movement.join_keys.get();
                        crate::hub_join::JoinKeys::drop(keys.as_ref(), &target.fleet).await?;
                        self.set_join_target(None)?;
                    }
                }
            }
            match installed {
                None => first_hub = Some(hub.id),
                Some(old) if old != hub.id => {
                    if self
                        .sql
                        .run(deadline, "hub_leave_reserved", |store| {
                            Ok(store.hub_leave_reserved()?)
                        })
                        .await?
                    {
                        return Err(HandlerError::new(
                            "join_pending",
                            "waiting for the reserved return to the original hub",
                        ));
                    }
                    if self
                        .health
                        .hub
                        .movement
                        .join_applying
                        .load(Ordering::Acquire)
                    {
                        return Err(crate::hub_join::unavailable());
                    }
                    if self.sequence() > 0 {
                        self.name_current_fleet(deadline).await?;
                    }
                    self.install_new_hub(old, hub.clone(), true).await?;
                    if let Some(compared) = &mut self.compared_hub {
                        compared.installed.hub_id = hub.id;
                    }
                    return Ok(());
                }
                Some(_) => {}
            }
        }
        self.require_installed_log(deadline).await?;
        if let Some(id) = first_hub {
            let recorded = id.clone();
            let installed = self
                .sql
                .run(deadline, "record_first_hub_id", move |store| {
                    store.record_first_hub_id(&recorded)?;
                    Ok(store.reconcile_installed_log()?)
                })
                .await?;
            self.compared_hub = installed.map(|installed| reconcile::ComparedHub {
                hub_id: id.clone(),
                installed,
            });
            self.health.hub.movement.set_installed(Some(id));
        }
        if head < self.sequence() {
            return Err(HandlerError::new(
                "hub_log_gap",
                "hub head is behind the applied cursor",
            ));
        }
        self.verify_applied_tip(deadline).await?;
        self.membership.discover(head, deadline).await?;
        self.backfill().await?;
        if self.sequence() > 0 {
            self.name_current_fleet(deadline).await?;
        }
        if self.highest_epoch.is_none() {
            // The first entry and applied tip were checked against this hub,
            // and backfill verified any missing wire. Find the epoch in that
            // retained log instead of fetching an unsealed suffix again.
            for sequence in (1..=self.sequence()).rev() {
                let bytes = self.seed_bytes(sequence, deadline).await?;
                if let Some(epoch) = UnverifiedRecord::parse(LOG_KEY, &bytes)?.epoch() {
                    self.highest_epoch = Some(epoch);
                    break;
                }
            }
        }
        self.connected_head = Some(head);
        Ok(())
    }

    /// Refuse to resume from a hub that does not hold the installed fleet's
    /// log. NATS can switch the leaf connection to another hub minutes before
    /// the bus client reports the new hub id, and until then the reported id
    /// still matches the installed one. Reading on would apply another fleet's
    /// entries, or stop the tail for good on one this vault cannot open. The
    /// refusal is retryable: once the new id is reported, the next reconnect
    /// installs or joins that hub instead.
    async fn require_installed_log(&self, deadline: Instant) -> Result<(), HandlerError> {
        if self.sequence() == 0 {
            return Ok(());
        }
        let hub = &self.health.hub;
        let reason = if hub.bucket_was_reset() {
            "hub bucket was replaced; waiting for hub identity refresh"
        } else {
            let position = registry_position(self.base, 1)?;
            let retained = self
                .sql
                .run(deadline, "hub_log_wire", move |store| {
                    Ok(store.hub_log_wire(position)?)
                })
                .await?;
            // A store that applied its log before entry bytes were retained has
            // nothing to compare yet. The backfill checks each hub entry
            // against the journal before retaining it.
            let same = match retained {
                None => true,
                Some(first) => {
                    self.link.transport.log_entry(1, deadline).await?.as_ref() == Some(&first)
                }
            };
            if same {
                hub.set_awaiting_hub_id(false);
                return Ok(());
            }
            "connected hub log entry 1 differs from installed fleet; waiting for hub identity refresh"
        };
        if hub.set_awaiting_hub_id(true) {
            tracing::warn!(target: "identity_log", sequence = self.sequence(), cause = reason, "hub identity-log tail paused; retrying until the connected hub is identified");
        }
        Err(HandlerError::new("hub_unavailable", reason))
    }

    /// Compare the retained applied wire bytes at `self.sequence()` against the
    /// hub's current record at that sequence before streaming later entries.
    /// Checking only sequence 1 misses a same-hub fork where the hub rewound
    /// past an already-applied entry and later advanced beyond `self.sequence()`.
    async fn verify_applied_tip(&self, deadline: Instant) -> Result<(), HandlerError> {
        let sequence = self.sequence();
        if sequence <= 1 {
            return Ok(());
        }
        let position = registry_position(self.base, sequence)?;
        let Some(retained) = self
            .sql
            .run(deadline, "applied_tip_wire", move |store| {
                Ok(store.hub_log_wire(position)?)
            })
            .await?
        else {
            return Ok(());
        };
        match self.link.transport.log_entry(sequence, deadline).await? {
            Some(landed) if landed == retained => Ok(()),
            Some(_) => Err(position_conflict_at(sequence)),
            None => Err(HandlerError::new(
                "hub_log_gap",
                "missing applied hub log entry",
            )),
        }
    }

    /// Name the vault's current fleet after this hub log. Naming must never
    /// stop the hub tail: a vault that predates fleet scopes, or one that is
    /// briefly unavailable, still lets the registry stay in sync. The key
    /// source logs each distinct failure and blocks a later join when needed.
    async fn name_current_fleet(&self, deadline: Instant) -> Result<(), HandlerError> {
        let first = self.seed_bytes(1, deadline).await?;
        let fleet = install_hub::fleet_id(&first).ok_or_else(position_conflict)?;
        let keys = self.health.hub.movement.join_keys.get();
        match timeout_at(deadline, keys.name_current(&fleet)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::debug!(target: "identity_log", code = %error.code, "fleet naming deferred");
            }
            Err(_) => {
                tracing::debug!(target: "identity_log", "fleet naming timed out; deferred");
            }
        }
        Ok(())
    }

    async fn backfill(&mut self) -> Result<(), HandlerError> {
        if self
            .sql
            .run(
                Instant::now() + READ_BUDGET,
                "hub_log_wire_complete",
                |store| Ok(store.hub_log_wire_complete()?),
            )
            .await?
        {
            return Ok(());
        }
        let mut floor = None;
        // The base counts positions inherited from Engram, which were never
        // published to the hub. The first hub snapshot part starts at base + 1.
        for sequence in 1..=self.sequence() {
            let deadline = Instant::now() + READ_BUDGET;
            let position = registry_position(self.base, sequence)?;
            let bytes = self
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(position_conflict)?;
            let parsed =
                UnverifiedRecord::parse(LOG_KEY, &bytes).map_err(|_| position_conflict())?;
            let (_, record) = self
                .membership
                .verify_log(parsed, sequence, deadline)
                .await
                .map_err(|error| {
                    if self.retryable(&error) {
                        error
                    } else {
                        position_conflict()
                    }
                })?;
            reject_rollback(floor, record.epoch()).map_err(|_| position_conflict())?;
            if let (Some(reader), Some(epoch)) = (&self.epoch, record.epoch()) {
                reader.require_for_open(epoch, deadline).await?;
            }
            let plain = timeout_at(deadline, record.open(self.link.vault.as_ref()))
                .await
                .map_err(|_| {
                    HandlerError::new("hub_unavailable", "opening applied hub entry timed out")
                })?
                .map_err(|error| {
                    if self.retryable(&error) {
                        error
                    } else {
                        position_conflict()
                    }
                })?;
            let body: Value = serde_json::from_slice(&plain).map_err(|_| position_conflict())?;
            let header = record.header().clone();
            if header.kind != SNAPSHOT
                && !entorhinal_core::hub_store::MEMBERSHIP_OPS.contains(&header.kind.as_str())
                && op(&body).ok() != Some(header.kind.as_str())
            {
                return Err(position_conflict());
            }
            if !self
                .sql
                .run(deadline, "backfill_hub_log_wire", move |store| {
                    Ok(store.backfill_hub_log_wire(
                        position,
                        &header.entry_id,
                        &header.writer,
                        header.writer_ep,
                        &bytes,
                    )?)
                })
                .await?
            {
                return Err(position_conflict());
            }
            floor = record.epoch().or(floor);
        }
        self.highest_epoch = floor;
        Ok(())
    }

    fn caught_up(&self) -> bool {
        self.connected_head
            .is_some_and(|head| self.sequence() >= head)
    }

    fn update_barrier(&self) {
        let linked = self.caught_up();
        if self.linked.swap(linked, Ordering::AcqRel) != linked {
            self.commits.notify_waiters();
        }
        let ready = linked && self.membership.can_write(self.sequence()).is_some();
        self.set_barrier(ready);
    }

    fn set_barrier(&self, ready: bool) {
        let state = if ready { 2 } else { 1 };
        let previous = self.health.hub_membership.swap(state, Ordering::AcqRel);
        self.health.hub.record_barrier_state(ready);
        if previous != state {
            self.health
                .hub_membership_incarnation
                .fetch_add(1, Ordering::AcqRel);
            self.commits.notify_waiters();
        }
        if ready && previous != 2 {
            if let Some(epoch) = &self.epoch {
                epoch.ready.notify_one();
            }
        }
    }
}

struct TailRetry {
    delay: Duration,
    last_code: Option<String>,
}

impl Default for TailRetry {
    fn default() -> Self {
        Self {
            delay: TAIL_RETRY_MIN,
            last_code: None,
        }
    }
}

impl TailRetry {
    fn retry(&mut self, health: &HealthGauges, phase: &str, error: &HandlerError) -> Instant {
        let wait = self.delay;
        self.delay = (wait * 2).min(TAIL_RETRY_MAX);
        health.hub.set_tail_retry_error(Some((phase, error)));
        if self.last_code.as_deref() != Some(error.code.as_str()) {
            self.last_code = Some(error.code.clone());
            // Name the cause `cause`: a field named `message` replaces the
            // event's own message.
            tracing::warn!(
                target: "identity_log",
                phase,
                code = error.code,
                cause = error.message,
                detail = error.cause(),
                retry_ms = wait.as_millis() as u64,
                "hub identity-log tail hit a retryable error; retrying"
            );
        } else {
            tracing::debug!(
                target: "identity_log",
                phase,
                code = error.code,
                retry_ms = wait.as_millis() as u64,
                "hub identity-log tail still retrying"
            );
        }
        Instant::now() + wait
    }

    fn recovered(&mut self, health: &HealthGauges) {
        self.delay = TAIL_RETRY_MIN;
        health.hub.set_tail_retry_error(None);
        if self.last_code.take().is_some() {
            tracing::info!(
                target: "identity_log",
                "hub identity-log tail recovered after retryable errors"
            );
        }
    }

    fn clear(&mut self, health: &HealthGauges) {
        self.delay = TAIL_RETRY_MIN;
        self.last_code = None;
        health.hub.set_tail_retry_error(None);
    }
}

async fn watch_own_key(signer: Arc<dyn CredentialResolver>, changes: watch::Sender<()>) {
    let mut version = None;
    let mut backoff = Duration::from_secs(1);
    loop {
        if let Ok(Ok(mut watch)) =
            tokio::time::timeout(READ_BUDGET, signer.watch_scoped(None)).await
        {
            while let Some(notice) = watch.next().await {
                backoff = Duration::from_secs(1);
                if version.as_ref() != Some(&notice.keys) {
                    version = Some(notice.keys);
                    changes.send_replace(());
                }
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

/// Publishes this computer's own key, then its vouches for the computers a
/// person paired with it.
struct KeyPublisher<T, U>(IdentityLog<T, U>);

impl<T: LogTransport, U: Trust + Send + Sync + 'static> KeyPublisher<T, U> {
    async fn run(self, mut cursor: watch::Receiver<Option<u64>>) {
        let mut membership = self.0.membership.changes();
        let mut gate_until = None;
        loop {
            if !self.0.sql.available() {
                return;
            }
            let sequence = *cursor.borrow_and_update();
            let mut retry_at = None;
            if let Some(sequence) = sequence {
                if self.publish_key(sequence).await {
                    retry_at = Some(Instant::now() + Duration::from_secs(1));
                } else if self.0.membership.publication(sequence).is_none() {
                    // The cursor also moves for unrelated entries. Do not ask
                    // every member again each time.
                    if gate_until.is_none_or(|at| at <= Instant::now()) {
                        gate_until = self
                            .publish_vouch(sequence)
                            .await
                            .map(|wait| Instant::now() + wait);
                    }
                    retry_at = gate_until;
                }
            }
            let changed = tokio::select! {
                changed = cursor.changed() => changed,
                changed = membership.changed() => {
                    // A newly paired computer or changed proof can remove the
                    // reason publication was held, even on an idle log.
                    gate_until = None;
                    changed
                },
                () = async {
                    match retry_at {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => Ok(()),
            };
            if changed.is_err() {
                return;
            }
        }
    }

    // Return true when publication is deferred and should be retried.
    async fn publish_key(&self, sequence: u64) -> bool {
        let log = &self.0;
        let Some((episode, key)) = log.membership.publication(sequence) else {
            return false;
        };
        let deadline = Instant::now() + READ_BUDGET;
        let base = log.base;
        match log
            .sql
            .run(deadline, "hub_snapshot_applied", move |store| {
                Ok(store.hub_snapshot_applied(base)?)
            })
            .await
        {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => return error.code != "store_unavailable",
        }
        if let (Some(reader), Some(request)) = (
            &log.epoch,
            log.membership.episode_join_request(&key.box_id, sequence),
        ) {
            if !reader
                .admission_wrap_imported(&request, deadline)
                .await
                .unwrap_or(false)
            {
                return true;
            }
        }
        let digest = entorhinal_catalog::sha256_hex(
            serde_json::to_vec(&key).expect("serializable member.key"),
        );
        let body = serde_json::to_value(&key).expect("serializable member.key");
        self.write("member.key", body, &digest, episode, sequence, deadline)
            .await
    }

    /// Publish one vouch this computer owes the log. A landed entry moves the
    /// cursor, which asks for the next. Returns how long to wait before trying
    /// again if the vouch had to be put off.
    async fn publish_vouch(&self, sequence: u64) -> Option<Duration> {
        let log = &self.0;
        let soon = Some(Duration::from_secs(1));
        let deadline = Instant::now() + READ_BUDGET;
        let (episode, vouch) = match log.membership.next_vouch(sequence, deadline).await {
            Ok(Some(next)) => next,
            Ok(None) => {
                log.health.hub.set_vouch_blocked_by(Vec::new());
                return None;
            }
            Err(error) => {
                tracing::debug!(target: "identity_log", code = error.code, "could not prepare a hub member vouch");
                return Some(VOUCH_GATE_RETRY);
            }
        };
        if !log.membership_ready() {
            return soon;
        }
        // An older build can't read this unsealed entry and would stop its tail.
        if let Err(error) = log.require_shared_op(MEMBER_VOUCH, deadline).await {
            let computers = error
                .detail
                .as_ref()
                .and_then(|detail| detail["computers"].as_array())
                .into_iter()
                .flatten()
                .filter_map(|name| name.as_str().map(str::to_owned))
                .collect();
            log.health.hub.set_vouch_blocked_by(computers);
            tracing::debug!(target: "identity_log", code = error.code, "holding back a hub member vouch");
            return Some(VOUCH_GATE_RETRY);
        }
        log.health.hub.set_vouch_blocked_by(Vec::new());
        let body = serde_json::to_value(&vouch).expect("serializable member.vouch");
        let digest = entorhinal_catalog::sha256_hex(body.to_string());
        self.write(MEMBER_VOUCH, body, &digest, episode, sequence, deadline)
            .await
            .then_some(())
            .and(soon)
    }

    /// Append one unsealed membership entry at the applied head. Returns true
    /// if it was not written and should be retried.
    async fn write(
        &self,
        kind: &str,
        body: Value,
        digest: &str,
        episode: u64,
        sequence: u64,
        deadline: Instant,
    ) -> bool {
        let log = &self.0;
        let Ok(_guard) = log.writer.try_lock() else {
            return true;
        };
        let writer = log.membership.own_box();
        let request_key = format!("{kind}:{writer}:{sequence}:{digest}");
        let trust = MemberTrust {
            epoch: log.link.trust.as_ref(),
            epoch_reader: log.epoch.as_deref(),
            membership: &log.membership,
            sql: &log.sql,
            base: log.base,
        };
        let result = log
            .link
            .writer(&log.sql, &trust)
            .run(
                &hub_write::Request {
                    request_key: &request_key,
                    params_digest: digest,
                    writer,
                    writer_ep: episode,
                },
                &Step {
                    name: kind.into(),
                    key: LOG_KEY.into(),
                    expected: sequence,
                    payload: Payload::Record {
                        kind: kind.into(),
                        body,
                        snapshot_id: None,
                    },
                },
                None,
                deadline,
            )
            .await;
        if let Err(error) = result {
            tracing::debug!(target: "identity_log", kind, code = error.code, "hub membership entry not published yet");
            return true;
        }
        false
    }
}

impl<T: LogTransport, U: Trust + Send + Sync + 'static> Tail<T, U> {
    // Returns true only when this delivery has moved the durable cursor.
    async fn apply(&mut self, delivery: LogDelivery) -> Result<bool, HandlerError> {
        let deadline = Instant::now() + READ_BUDGET;
        let position = registry_position(self.base, delivery.sequence)?;
        let next = self
            .snapshot
            .entries
            .last()
            .map_or(self.applied, |last| last.position)
            .checked_add(1);
        if let Some(missing) = next.filter(|&next| position > next) {
            return Err(HandlerError::new(
                "hub_log_gap",
                format!("missing log position {missing}"),
            ));
        }
        let unverified = UnverifiedRecord::parse(LOG_KEY, &delivery.bytes)?;
        let id = &unverified.header().entry_id;
        let owned_id = id.clone();
        match self
            .sql
            .run(deadline, "journal_log_position", move |store| {
                Ok(store.journal_log_position(&owned_id)?)
            })
            .await?
        {
            Some(stored) if stored == position && position <= self.applied => return Ok(false),
            Some(_) => return Err(position_conflict()),
            None if position <= self.applied => return Err(position_conflict()),
            None => {}
        }
        for part in &self.snapshot.entries {
            if part.position == position && part.entry_id == *id {
                return Ok(false);
            }
            if part.position == position || part.entry_id == *id {
                return Err(position_conflict());
            }
        }
        if next != Some(position) {
            return Err(position_conflict());
        }
        let version = unverified.key_version().to_owned();
        let membership =
            entorhinal_core::hub_store::MEMBERSHIP_OPS.contains(&unverified.header().kind.as_str());
        let (signer, record, entry) = timeout_at(deadline, async {
            let (signer, record) = self
                .membership
                .verify_log(unverified, delivery.sequence, deadline)
                .await?;
            let floor = self
                .snapshot
                .records
                .last()
                .and_then(VerifiedRecord::epoch)
                .or(self.highest_epoch);
            reject_rollback(floor, record.epoch())?;
            if let (Some(reader), Some(e)) = (&self.epoch, record.epoch()) {
                reader.require_for_open(e, deadline).await?;
            }
            let entry = record.open(self.link.vault.as_ref()).await?;
            Ok::<_, HandlerError>((signer, record, entry))
        })
        .await
        .map_err(|_| {
            HandlerError::new(
                "hub_unavailable",
                "hub record verification or open timed out",
            )
        })??;
        let body: Value = serde_json::from_slice(&entry)
            .map_err(|error| HandlerError::new("record_invalid", error.to_string()))?;
        let header = record.header();
        if !membership && op(&body)? != header.kind {
            return Err(HandlerError::new(
                "record_invalid",
                "hub log envelope kind differs from body op",
            ));
        }
        let snapshot = header.kind == SNAPSHOT;
        let entry = RemoteEntry {
            position,
            entry_id: header.entry_id.clone(),
            author: header.writer.clone(),
            signer,
            key_id: version,
            envelope_version: 1,
            kind: if membership {
                header.kind.as_str()
            } else if snapshot {
                "snapshot"
            } else {
                "change"
            }
            .into(),
            entry,
        };
        if snapshot || self.snapshot.identity.is_some() {
            let (id, part, count) = snapshot_part_info(&entry)?;
            if self
                .snapshot
                .identity
                .get_or_insert_with(|| (id.clone(), count))
                != &(id, count)
                || part != self.snapshot.entries.len() as u64 + 1
            {
                return Err(HandlerError::new(
                    "record_invalid",
                    "hub snapshot parts are not in order",
                ));
            }
            self.snapshot.entries.push(entry);
            self.snapshot.records.push(record);
            self.snapshot.bytes.push(delivery.bytes);
            if part != count {
                return Ok(false);
            }
            let snapshot = std::mem::take(&mut self.snapshot);
            if let Some(through) = snapshot_supersedes_through(&snapshot.entries)? {
                self.check_supersede(through, &snapshot.entries, deadline)
                    .await?;
            }
            let episodes = snapshot
                .records
                .iter()
                .map(|record| record.header().writer_ep)
                .collect::<Vec<_>>();
            let health = self.health.clone();
            let entries = self
                .sql
                .apply(deadline, "apply_hub_remote_snapshot", move |store| {
                    store.apply_hub_remote_snapshot(
                        &snapshot.entries,
                        &episodes,
                        &snapshot.bytes,
                    )?;
                    refresh_committed(&health, store);
                    Ok(snapshot.entries)
                })
                .await?;
            self.highest_epoch = snapshot
                .records
                .last()
                .and_then(VerifiedRecord::epoch)
                .or(self.highest_epoch);
            if let Some(compared) = &mut self.compared_hub {
                if compared.installed.fleet_id.is_none() {
                    compared.installed.fleet_id = snapshot
                        .records
                        .first()
                        .map(|r| r.header().entry_id.clone());
                }
            }
            self.committed(
                position,
                &snapshot
                    .records
                    .last()
                    .expect("complete snapshot")
                    .header()
                    .entry_id,
            );
            for (entry, record) in entries.iter().zip(&snapshot.records) {
                self.settle_applied(record, hub_sequence(self.base, entry.position)?, deadline)
                    .await;
            }
        } else {
            let health = self.health.clone();
            let writer_ep = header.writer_ep;
            self.sql
                .apply(deadline, "apply_hub_remote_entry", move |store| {
                    store.apply_hub_remote_entry(&entry, writer_ep, &delivery.bytes)?;
                    refresh_committed(&health, store);
                    Ok(())
                })
                .await?;
            self.highest_epoch = record.epoch().or(self.highest_epoch);
            self.committed(position, &header.entry_id);
            if header.kind == "member.admitted" {
                if let Some(epoch) = &self.epoch {
                    epoch.membership_changed.notify_one();
                }
            }
            self.settle_applied(&record, delivery.sequence, deadline)
                .await;
        }
        Ok(true)
    }

    async fn check_supersede(
        &self,
        through: u64,
        entries: &[RemoteEntry],
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        if self.base > 0 {
            // The hub cannot prove authorship of the engram prefix. Replacing
            // its rows could delete identities written by another box.
            return Err(HandlerError::new(
                "hub_supersede_migrated_prefix",
                "supersede cannot replace the migrated log prefix",
            ));
        }
        let author = &entries[0].author;
        if entries.iter().any(|entry| &entry.author != author) {
            return Err(HandlerError::new(
                "record_invalid",
                "supersede parts have different box authors",
            ));
        }
        for sequence in 1..=through {
            let bytes = self
                .link
                .transport
                .log_entry(sequence, deadline)
                .await?
                .ok_or_else(|| {
                    HandlerError::new(
                        "hub_log_gap",
                        format!("supersede prefix is missing sequence {sequence}"),
                    )
                })?;
            let record = UnverifiedRecord::parse(LOG_KEY, &bytes)?;
            let key = self.membership.log_key(&record, sequence)?;
            let record = record.verify(&key)?;
            if &record.header().writer != author {
                return Err(HandlerError::new(
                    "record_invalid",
                    format!("supersede replaces another box's entry at sequence {sequence}"),
                ));
            }
        }
        Ok(())
    }

    fn committed(&mut self, position: i64, entry_id: &str) {
        self.applied = position;
        if let Some(compared) = &mut self.compared_hub {
            if position == self.base + 1 && compared.installed.fleet_id.is_none() {
                compared.installed.fleet_id = Some(entry_id.to_owned());
            }
            compared.installed.applied = position;
            compared.installed.tip_id = Some(entry_id.to_owned());
        }
        self.update_barrier();
        self.commits.notify_waiters();
    }

    async fn settle_applied(&self, record: &VerifiedRecord, sequence: u64, deadline: Instant) {
        let trust = MemberTrust {
            epoch: self.link.trust.as_ref(),
            epoch_reader: self.epoch.as_deref(),
            membership: &self.membership,
            sql: &self.sql,
            base: self.base,
        };
        if let Err(error) = self
            .link
            .writer(&self.sql, &trust)
            .record_applied(record, sequence, deadline)
            .await
        {
            // Journal and cursor have already committed; an open attempt can
            // still be settled by its exact sequence on the caller's retry.
            tracing::warn!(target: "identity_log", sequence, code = error.code, "could not record outcome for an applied hub entry");
        }
    }
}

fn refresh_committed(health: &HealthGauges, store: &RegistryStore) {
    crate::enable::refresh(health, store);
    if let Ok(generation) = store.generation() {
        health.generation.fetch_max(generation, Ordering::Relaxed);
    }
    health.catalog.refresh_default_install_failures(store);
}

fn reject_rollback(previous: Option<u64>, next: Option<u64>) -> Result<(), HandlerError> {
    if previous
        .zip(next)
        .is_some_and(|(previous, next)| next < previous)
    {
        return Err(HandlerError::new(
            "epoch_rollback",
            "sealed record uses an older fleet epoch",
        ));
    }
    Ok(())
}

fn position_conflict() -> HandlerError {
    HandlerError::new(
        "hub_log_position_conflict",
        "hub log position and entry ID disagree with the journal or buffered snapshot",
    )
}

fn position_conflict_at(sequence: u64) -> HandlerError {
    HandlerError::new(
        "hub_log_position_conflict",
        format!("hub log entry at position {sequence} differs from applied record"),
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod hub_ready_tail_tests {
    use super::*;
    use crate::hub_transport::test_tail_feed;
    use crate::hub_write::tests::TestKeys;
    use cortexkit_claustrum_client::ClaustrumCredentialResolver;

    const A: &str = "0123456789abcdef0123456789abcdef";
    const B: &str = "fedcba9876543210fedcba9876543210";

    struct StubLog;

    impl LogTransport for StubLog {
        fn tail(self: &Arc<Self>, _: u64) -> Feed<LogDelivery> {
            unreachable!("test supplies the feed directly")
        }
    }

    impl Transport for StubLog {
        async fn log_entry(&self, _: u64, _: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
            Ok(None)
        }

        async fn log_head(&self, _: Instant) -> Result<u64, HandlerError> {
            Ok(0)
        }

        async fn kv_entry(
            &self,
            _: &str,
            _: Instant,
        ) -> Result<Option<crate::hub_transport::KvEntry>, HandlerError> {
            Ok(None)
        }

        async fn kv_fence_entry(
            &self,
            _: &str,
            _: Instant,
        ) -> Result<Option<crate::hub_transport::KvEntry>, HandlerError> {
            Ok(None)
        }

        async fn send(
            &self,
            _: &entorhinal_core::hub_store::HubAttemptWrite,
            _: &str,
            _: Instant,
        ) -> Result<Option<u64>, HandlerError> {
            Err(HandlerError::new(
                "hub_unavailable",
                "no log writes expected while idle",
            ))
        }
    }

    struct Cleanup(
        std::path::PathBuf,
        Arc<std::sync::Mutex<Option<RegistryStore>>>,
    );

    impl Drop for Cleanup {
        fn drop(&mut self) {
            self.1.lock().unwrap().take();
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn idle_tail(base: i64) -> (Cleanup, RegistryStore, Tail<StubLog, TestKeys>) {
        let (dir, descriptor) = crate::tests::scratch_descriptor("hub-ready-tail");
        let store = RegistryStore::open(&descriptor).unwrap();
        store
            .apply_entry("agent.cutover", "{}", "test", None, |tx| {
                tx.execute(
                    "UPDATE identity_log_state SET state='enabled',hub_log_base=?1,last_applied_position=?1,last_seen_head=?1 WHERE id=1",
                    [base],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(
            !store
                .catalog_install_generation_snapshot()
                .unwrap()
                .hub
                .hub_ready
        );

        let keys = Arc::new(TestKeys::new());
        let peers = Arc::new(crate::hub_membership::tests::Roster(vec![
            crate::hub_membership::tests::anchor(A, &keys),
            crate::hub_membership::tests::anchor(B, &keys),
        ]));
        let signer = Arc::new(ClaustrumCredentialResolver::with_target(keys.clone(), 0));
        let transport = Arc::new(StubLog);
        let slot = Arc::new(std::sync::Mutex::new(Some(store.clone())));
        let sql = HubSql::new(&slot, Arc::default());
        let membership = Arc::new(Membership::new(
            transport.clone(),
            sql.clone(),
            AnchorSource {
                own_box: A.into(),
                peers: peers.clone(),
                signer: signer.clone(),
            },
        ));
        let tail = Tail {
            link: Arc::new(Link {
                transport,
                trust: keys.clone(),
                signer,
                vault: keys,
                peers,
            }),
            permission_recovery: Arc::new(crate::hub_reconcile::callosum::Unadvertised),
            sql,
            health: Arc::new(HealthGauges::default()),
            commits: Arc::new(Notify::new()),
            base,
            applied: base,
            snapshot: Snapshot::default(),
            membership,
            writer: Arc::default(),
            connected_head: None,
            observed_head: None,
            compared_hub: None,
            epoch: None,
            highest_epoch: None,
            linked: Arc::default(),
        };
        (Cleanup(dir, slot), store, tail)
    }

    async fn wait_until(mut ready: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("condition became true within timeout");
    }

    #[tokio::test]
    async fn hub_identity_log_tail_marks_hub_ready_on_zero_entry_catch_up() {
        let (cleanup, store, tail) = idle_tail(5);
        let health = tail.health.clone();
        let feed = test_tail_feed(health.clone(), 0, |_| futures_util::stream::pending());
        let task = tokio::spawn(tail.run(feed));

        wait_until(|| {
            store
                .catalog_install_generation_snapshot()
                .unwrap()
                .hub
                .hub_ready
        })
        .await;
        assert_eq!(health.hub_membership.load(Ordering::Acquire), 2);
        assert_eq!(
            store.identity_log_status().unwrap().last_applied_position,
            5
        );
        assert!(
            !store.mark_hub_ready().unwrap(),
            "hub_ready was already persisted"
        );

        task.abort();
        let _ = task.await;
        drop(cleanup);
    }

    #[tokio::test]
    async fn hub_identity_log_tail_retries_mark_hub_ready_after_sql_failure() {
        let (cleanup, store, tail) = idle_tail(0);
        store
            .apply_entry("test.fail_hub_ready", "{}", "test", None, |tx| {
                tx.execute_batch(
                    "CREATE TEMP TRIGGER fail_hub_ready BEFORE UPDATE OF hub_ready ON identity_log_state
                     WHEN NEW.hub_ready = 1
                     BEGIN SELECT RAISE(ABORT, 'transient test failure'); END;",
                )?;
                Ok(())
            })
            .unwrap();
        let health = tail.health.clone();
        let feed = test_tail_feed(health.clone(), 0, |_| futures_util::stream::pending());
        let task = tokio::spawn(tail.run(feed));

        // The tail catches up immediately and raises the barrier, while the
        // trigger fails mark_hub_ready across several timer retries. Feed is
        // idle (no further events), so only the retry timer can recover it.
        wait_until(|| health.hub_membership.load(Ordering::Acquire) == 2).await;
        tokio::time::sleep(Duration::from_millis(1_300)).await;
        assert!(
            !store
                .catalog_install_generation_snapshot()
                .unwrap()
                .hub
                .hub_ready
        );
        assert!(!task.is_finished(), "SQL failure must not stop the tail");

        store
            .apply_entry("test.allow_hub_ready", "{}", "test", None, |tx| {
                tx.execute_batch("DROP TRIGGER IF EXISTS fail_hub_ready")?;
                Ok(())
            })
            .unwrap();

        wait_until(|| {
            store
                .catalog_install_generation_snapshot()
                .unwrap()
                .hub
                .hub_ready
        })
        .await;
        assert!(!task.is_finished());

        task.abort();
        let _ = task.await;
        drop(cleanup);
    }
}
