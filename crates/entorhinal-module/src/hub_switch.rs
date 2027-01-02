//! Publishes the local registry as a snapshot on an empty hub or joins from an
//! existing snapshot. After installation, starts reading new hub log entries.

use std::sync::{Arc, Mutex};

use entorhinal_core::enable_state::HubSnapshot;
use futures_util::{
    stream::{self, BoxStream},
    StreamExt,
};
use subc_client_rs::CatalogList;
use tokio::time::{timeout_at, Instant};

use crate::{
    fleet_record::UnverifiedRecord,
    hub_identity_log::{IdentityLog, Link},
    hub_membership::{
        peers::{Callosum, LocalIdentity},
        PeerAnchor, PeerKeysRead,
    },
    hub_restore::{self, List, RenewClient, RestoreVault},
    hub_transport::{Hub, Session},
    hub_write::Trust,
    log_client::SubcConnector,
    HandlerError, HealthGauges, ProjectsHandler,
};

pub(super) mod snapshot;
const CUTS: &str = "engram-hub-cuts/v1";
pub(super) fn advertised_hub_cuts(catalog: &CatalogList, previous: bool) -> bool {
    let Some(engram) = catalog
        .modules
        .iter()
        .find(|module| module.module_id == "engram")
    else {
        return false;
    };
    if !engram.is_present() {
        return false;
    }
    // Starting or restarting: keep the last answer until engram is running
    // and its declarations are listed again.
    if !engram.is_running() {
        return previous;
    }
    engram
        .capabilities
        .as_ref()
        .is_some_and(|caps| caps.provides.iter().any(|cap| cap == CUTS))
}

#[derive(Clone)]
pub(super) struct Switch {
    probe: Arc<dyn Probe>,
}

#[async_trait::async_trait]
pub(super) trait Probe: Send + Sync {
    fn activate(&self);
    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError>;
    async fn first_log_entry(&self, deadline: Instant) -> Result<Option<Vec<u8>>, HandlerError> {
        let (hub, _) = self.transport().ok_or_else(crate::hub_leave::not_ready)?;
        hub.first_log_entry(deadline).await
    }
    async fn local_box(&self, deadline: Instant) -> Result<String, HandlerError>;
    fn transport(&self) -> Option<(&Arc<Hub>, &Arc<Callosum>)> {
        None
    }
    fn renew_client(&self) -> Option<&dyn RenewClient> {
        self.transport()
            .map(|(hub, _)| hub.as_ref() as &dyn RenewClient)
    }
    async fn restore_vault(
        &self,
        deadline: Instant,
    ) -> Result<Box<dyn RestoreVault>, HandlerError> {
        let (hub, _) = self.transport().ok_or_else(crate::hub_leave::not_ready)?;
        Ok(Box::new(hub.fleet_vault(deadline).await?))
    }
    async fn restore_session(&self, deadline: Instant) -> Result<Session, HandlerError> {
        let (hub, _) = self.transport().ok_or_else(crate::hub_leave::not_ready)?;
        hub.session(deadline).await
    }
    async fn forget_connection(&self) {
        if let Some((hub, _)) = self.transport() {
            hub.forget_connection().await;
        }
    }
    #[cfg(test)]
    async fn restore_owns_log(
        &self,
        _session: &Session,
        _head: u64,
        _deadline: Instant,
    ) -> Option<bool> {
        None
    }
    #[cfg(test)]
    async fn restore_undo_seed(
        &self,
        _old: &str,
        _hub: &crate::hub_move::HubRef,
        _deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        None
    }
    fn peer_key_updates(&self) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>> {
        stream::pending().boxed()
    }
    #[cfg(test)]
    async fn start_installed(
        &self,
        _runtime: &Runtime,
        _deadline: Instant,
    ) -> Option<Result<(), HandlerError>> {
        None
    }
    #[cfg(test)]
    async fn transfer_snapshot(
        &self,
        _image: Option<&HubSnapshot>,
        _deadline: Instant,
    ) -> Option<Result<bool, HandlerError>> {
        None
    }
    #[cfg(test)]
    async fn verify_kept_rejoin_preview(
        &self,
        _plan: &entorhinal_core::computer_replacement::KeptRejoinPlan,
        _deadline: Instant,
    ) -> Option<Result<i64, HandlerError>> {
        None
    }
}

struct DaemonProbe {
    hub: Arc<Hub>,
    peers: Arc<Callosum>,
}

#[async_trait::async_trait]
impl Probe for DaemonProbe {
    fn activate(&self) {
        self.hub.activate();
    }

    async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.hub.session(deadline).await?.log_head(deadline).await
    }

    async fn local_box(&self, deadline: Instant) -> Result<String, HandlerError> {
        Ok(self.hub.box_id(deadline).await?.to_string())
    }

    fn transport(&self) -> Option<(&Arc<Hub>, &Arc<Callosum>)> {
        Some((&self.hub, &self.peers))
    }

    fn peer_key_updates(&self) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>> {
        self.peers.clone().peer_key_updates()
    }
}

struct BootstrapTrust;

impl Trust for BootstrapTrust {
    async fn writer_epoch(&self, _deadline: Instant) -> Result<u64, HandlerError> {
        Err(HandlerError::new(
            "epoch_key_unavailable",
            "fleet epoch control is unavailable",
        ))
    }

    async fn verification_key(&self, _record: &UnverifiedRecord) -> Result<String, HandlerError> {
        Err(crate::hub_membership::unknown_key())
    }
}

type DaemonLog = IdentityLog<Hub, BootstrapTrust>;

#[derive(Clone)]
pub(super) struct Runtime {
    pub(super) permission_recovery:
        Arc<dyn crate::hub_reconcile::callosum::PermissionRecoveryClient>,
    pub(super) sql: crate::hub_write::HubSql,
    pub(super) health: Arc<HealthGauges>,
    pub(super) writer: Arc<tokio::sync::Mutex<()>>,
    pub(super) commits: Arc<tokio::sync::Notify>,
    pub(super) tail: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    pub(super) shared: Arc<Mutex<Option<Arc<dyn crate::hub_identity_log::SharedLog>>>>,
    residence: crate::hub_residence::Runtime,
    pub(super) clock: fn() -> i64,
}

impl Runtime {
    pub(super) fn new(handler: &ProjectsHandler) -> Self {
        Self {
            permission_recovery: handler.permission_recovery.clone(),
            sql: handler.hub_sql(),
            health: handler.health.clone(),
            writer: handler.writer.clone(),
            commits: handler.commits.clone(),
            tail: handler.hub_tail_task.clone(),
            shared: handler.hub_shared_log.clone(),
            residence: handler.hub_residence_runtime(),
            clock: handler.clock,
        }
    }

    pub(super) async fn stop_for_join(&self) {
        let tail = self.tail.lock().unwrap().take();
        if let Some(tail) = tail {
            tail.abort();
            let _ = tail.await;
        }
        self.residence.stop().await;
        self.sql.wait().await;
    }

    pub(super) async fn install_consumers<
        T: crate::hub_identity_log::LogTransport,
        U: Trust + Send + Sync + 'static,
    >(
        &self,
        log: Arc<IdentityLog<T, U>>,
        feed: crate::hub_transport::Feed<crate::hub_transport::KvDelivery>,
        seeds: Arc<snapshot::Seeds>,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        // The image cannot encode an archived holder. Send those records
        // after installing the image and before the tail can mark it ready.
        snapshot::write_first_archives(&log, deadline).await?;
        let tail = log.start_installed_tail(deadline).await?;
        if let Err(error) = self.residence.activate(log.clone(), feed, seeds) {
            tail.abort();
            return Err(error);
        }
        *self.tail.lock().unwrap() = Some(tail);
        *self.shared.lock().unwrap() = Some(log);
        Ok(())
    }
}

impl Switch {
    pub(super) async fn first_log_entry(
        &self,
        deadline: Instant,
    ) -> Result<Option<Vec<u8>>, HandlerError> {
        self.probe.first_log_entry(deadline).await
    }

    pub(super) fn renew_client(&self) -> Result<&dyn RenewClient, HandlerError> {
        self.probe
            .renew_client()
            .ok_or_else(crate::hub_leave::not_ready)
    }

    pub(super) async fn restore_vault(
        &self,
        deadline: Instant,
    ) -> Result<Box<dyn RestoreVault>, HandlerError> {
        self.probe.restore_vault(deadline).await
    }

    /// A session on the hub this computer has chosen. The connection can still
    /// name the hub from before its renewal.
    pub(super) async fn restore_session(
        &self,
        expected: &crate::hub_move::HubRef,
        deadline: Instant,
    ) -> Result<Session, HandlerError> {
        let mut session = self.probe.restore_session(deadline).await?;
        if session.hub.as_ref() != Some(expected) {
            self.probe.forget_connection().await;
            session = self.probe.restore_session(deadline).await?;
        }
        if session.hub.as_ref() != Some(expected) {
            return Err(hub_restore::changed());
        }
        Ok(session)
    }

    pub(super) async fn restore_list(
        &self,
        runtime: &Runtime,
        expected: &crate::hub_move::HubRef,
        head: u64,
        deadline: Instant,
    ) -> Result<List, HandlerError> {
        let session = self.restore_session(expected, deadline).await?;
        if session.log_head(deadline).await? != head {
            return Err(hub_restore::changed());
        }
        if head == 0 {
            return Ok(List::Empty);
        }
        if !self
            .restore_owns_log(runtime, &session, head, deadline)
            .await?
        {
            return Ok(List::Other);
        }
        // A successful scan covers the whole list only if no append landed
        // while it was being read. The caller still holds the shared writer.
        if session.log_head(deadline).await? != head {
            return Err(hub_restore::changed());
        }
        Ok(List::Own)
    }

    async fn restore_owns_log(
        &self,
        runtime: &Runtime,
        session: &Session,
        head: u64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        #[cfg(test)]
        if let Some(owns) = self.probe.restore_owns_log(session, head, deadline).await {
            return Ok(owns);
        }
        let log = self.identity_log(runtime, 0, deadline).await?;
        Ok(log.owns_hub_log(session, head, deadline).await)
    }

    pub(super) async fn restore_seed_landed(
        &self,
        runtime: &Runtime,
        base: i64,
        hub: &crate::hub_move::HubRef,
        head: u64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let session = self.restore_session(hub, deadline).await?;
        if session.log_head(deadline).await? != head {
            return Err(hub_restore::changed());
        }
        let applied = runtime
            .sql
            .run(deadline, "restore_undo_applied", |store| {
                Ok(store.identity_log_status()?.last_applied_position)
            })
            .await?;
        let through = head.min(crate::hub_identity_log::hub_sequence(base, applied)?);
        for sequence in 1..=through {
            let position = base + sequence as i64;
            let local = runtime
                .sql
                .run(deadline, "restore_undo_retained_wire", move |store| {
                    Ok(store.hub_log_wire(position)?)
                })
                .await?;
            if local.is_none() || session.log_entry(sequence, deadline).await? != local {
                return Ok(false);
            }
        }
        Ok(head == 0 || through > 0)
    }

    pub(super) async fn restore_undo_seed(
        &self,
        runtime: &Runtime,
        base: i64,
        old: &str,
        hub: &crate::hub_move::HubRef,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        #[cfg(test)]
        if let Some(result) = self.probe.restore_undo_seed(old, hub, deadline).await {
            return result;
        }
        self.identity_log(runtime, base, deadline)
            .await?
            .seed_after_restore_undo(old, hub, deadline)
            .await
    }

    pub(super) async fn configured_hub(&self) -> Result<crate::hub_move::HubRef, HandlerError> {
        let (hub, _) = self
            .probe
            .transport()
            .ok_or_else(crate::hub_leave::not_ready)?;
        hub.configured_hub().await
    }

    pub(super) async fn local_box(&self, deadline: Instant) -> Result<String, HandlerError> {
        self.probe.local_box(deadline).await
    }

    pub(super) async fn resume_join(
        &self,
        runtime: &Runtime,
        pending: entorhinal_core::hub_join::PendingJoin,
        deadline: Instant,
        timings: &mut crate::hub_join::timing::Steps,
    ) -> Result<serde_json::Value, HandlerError> {
        self.probe.activate();
        let log = self.identity_log(runtime, 0, deadline).await?;
        let changes = Box::pin(log.continue_join(runtime, pending, deadline, timings)).await?;
        // The join tail intentionally runs without the ordinary residence and
        // epoch watchers until replay and fresh claims have both completed.
        runtime.stop_for_join().await;
        runtime.shared.lock().unwrap().take();
        if let Some(base) = runtime
            .sql
            .run(deadline, "hub_join_base", |store| Ok(store.hub_log_base()?))
            .await?
        {
            crate::hub_join::timing::Steps::measure(
                &mut timings.consumers,
                self.start_installed(runtime, base, deadline),
            )
            .await?;
        }
        Ok(changes)
    }

    pub(super) async fn reconcile_log(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Result<Arc<dyn crate::hub_identity_log::SharedLog>, HandlerError> {
        self.probe.activate();
        Ok(self.identity_log(runtime, 0, deadline).await?)
    }
    #[cfg(test)]
    pub(super) fn with_probe(probe: Arc<dyn Probe>) -> Self {
        Self { probe }
    }

    pub(super) fn new(hub: Arc<Hub>) -> Self {
        Self {
            probe: Arc::new(DaemonProbe {
                hub,
                peers: Arc::new(Callosum {
                    connector: SubcConnector::from_args(std::env::args_os().skip(1)),
                    local: Arc::new(LocalIdentity::default()),
                    person_paired: Default::default(),
                }),
            }),
        }
    }

    async fn identity_log(
        &self,
        runtime: &Runtime,
        base: i64,
        deadline: Instant,
    ) -> Result<Arc<DaemonLog>, HandlerError> {
        let (hub, peers) = self
            .probe
            .transport()
            .ok_or_else(|| HandlerError::new("hub_unavailable", "hub switch has no transport"))?;
        // A module started without --subc has no supervised daemon connection to
        // reach the vault through.
        if crate::log_client::subc_connection_file(std::env::args_os().skip(1)).is_none() {
            return Err(HandlerError::new(
                "credential_unavailable",
                "supervised vault connection unavailable",
            ));
        }
        let box_id = hub.box_id(deadline).await?;
        let vault = hub.fleet_vault(deadline).await?;
        runtime
            .health
            .hub
            .movement
            .join_keys
            .set(Arc::new(vault.join_keys()));
        let signer = timeout_at(
            deadline,
            crate::fleet_record::vault::module_resolver(&peers.connector),
        )
        .await
        .map_err(|_| {
            HandlerError::new(
                "credential_unavailable",
                "deadline elapsed connecting to the vault",
            )
        })?
        .map_err(|error| HandlerError::new(error.code(), error.to_string()))?;
        Ok(Arc::new(
            IdentityLog::new(
                runtime.sql.clone(),
                runtime.health.clone(),
                runtime.writer.clone(),
                runtime.commits.clone(),
                box_id,
                base,
                Link {
                    transport: hub.clone(),
                    trust: Arc::new(BootstrapTrust),
                    signer: Arc::new(signer),
                    vault: Arc::new(vault),
                    peers: peers.clone(),
                },
            )
            .with_permission_recovery(runtime.permission_recovery.clone()),
        ))
    }

    pub(super) async fn start_installed(
        &self,
        runtime: &Runtime,
        base: i64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        self.probe.activate();
        let (installed, incident) = runtime
            .sql
            .run(deadline, "hub_reconcile_incident", |store| {
                Ok((store.installed_hub_id()?, store.hub_reconcile_incident()?))
            })
            .await?;
        if let Some(incident) = incident {
            use crate::hub_identity_log::reconcile::follow::{follow_fence, FenceState};
            crate::hub_move::restore_reconcile_fence(&runtime.health, installed, &incident);
            let existing = runtime.shared.lock().unwrap().clone();
            let resolution = if let Some(log) = &existing {
                log.follow_reconcile_fence(deadline).await
            } else if let Some((hub, _)) = self.probe.transport() {
                follow_fence(
                    hub,
                    &runtime.health,
                    &runtime.sql,
                    runtime.permission_recovery.as_ref(),
                    deadline,
                )
                .await
            } else {
                Ok(FenceState::Open)
            };
            if matches!(resolution, Ok(FenceState::Ended)) {
                return self.start_after_fence(runtime, base, deadline).await;
            }
            if existing.is_none() {
                let log = self.identity_log(runtime, base, deadline).await?;
                let snapshot = runtime
                    .sql
                    .run(deadline, "installed_hub_snapshot", |store| {
                        Ok(store.installed_hub_snapshot()?)
                    })
                    .await?;
                let (hub, _) = self.probe.transport().expect("daemon transport");
                runtime.residence.activate_fenced(
                    log.clone(),
                    hub.residence_watch(),
                    Arc::new(snapshot::Seeds::new(snapshot.image)),
                )?;
                *runtime.shared.lock().unwrap() = Some(log);
            }
            resolution?;
            return Err(HandlerError::new(
                incident.cause.as_str(),
                "This computer and your main computer are out of sync. Sync this computer again first.",
            ));
        }
        self.start_after_fence(runtime, base, deadline).await
    }

    async fn start_after_fence(
        &self,
        runtime: &Runtime,
        base: i64,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        {
            let tail = runtime.tail.lock().unwrap();
            if tail.as_ref().is_some_and(|tail| !tail.is_finished()) {
                return Ok(());
            }
        }
        if runtime.residence.is_fenced() {
            // The read-only startup watcher cannot renew roles or manage
            // fleet keys. Start normal hub consumers once the list is usable.
            runtime.stop_for_join().await;
            *runtime.shared.lock().unwrap() = None;
        }
        let existing = runtime.shared.lock().unwrap().clone();
        if let Some(log) = existing {
            // Residence and epoch watches already use this membership view.
            let tail = log.start_installed_tail(deadline).await?;
            *runtime.tail.lock().unwrap() = Some(tail);
            return Ok(());
        }
        #[cfg(test)]
        if let Some(result) = self.probe.start_installed(runtime, deadline).await {
            return result;
        }
        let snapshot = runtime
            .sql
            .run(deadline, "installed_hub_snapshot", |store| {
                Ok(store.installed_hub_snapshot()?)
            })
            .await?;
        let log = self.identity_log(runtime, base, deadline).await?;
        let seeds = Arc::new(snapshot::Seeds::new(snapshot.image));
        let (hub, _) = self.probe.transport().expect("daemon transport");
        runtime
            .install_consumers(log.clone(), hub.residence_watch(), seeds.clone(), deadline)
            .await?;
        runtime.residence.start_seeds(log, seeds);
        Ok(())
    }

    pub(super) async fn head(&self, deadline: Instant) -> Result<u64, HandlerError> {
        self.probe.head(deadline).await
    }

    /// The paired computers' keys, starting with the current ones. The watch
    /// lasts until the stream is dropped.
    pub(super) fn peer_key_updates(
        &self,
    ) -> BoxStream<'static, Result<Vec<PeerAnchor>, HandlerError>> {
        self.probe.peer_key_updates()
    }

    pub(super) async fn verify_kept_rejoin_preview(
        &self,
        runtime: &Runtime,
        plan: &entorhinal_core::computer_replacement::KeptRejoinPlan,
        deadline: Instant,
    ) -> Result<i64, HandlerError> {
        #[cfg(test)]
        if let Some(result) = self.probe.verify_kept_rejoin_preview(plan, deadline).await {
            return result;
        }
        let log = self.identity_log(runtime, 0, deadline).await?;
        Box::pin(log.verify_kept_rejoin_preview(plan, deadline)).await
    }

    pub(super) async fn finish(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let local = runtime
            .sql
            .run(deadline, "hub_enable_plan", |store| {
                Ok(store.hub_enable_plan()?)
            })
            .await?
            .map(|plan| {
                let snapshot: HubSnapshot = serde_json::from_str(&plan.preimage)
                    .map_err(|_| snapshot::mismatch("invalid saved hub enable image"))?;
                if snapshot.migration_id != plan.enable_id
                    || entorhinal_catalog::sha256_hex(plan.preimage.as_bytes())
                        != plan.snapshot_digest
                {
                    return Err(snapshot::mismatch(
                        "saved hub enable image differs from its plan",
                    ));
                }
                Ok(snapshot)
            })
            .transpose()?;
        let image = local.as_ref();
        if image.is_none() {
            runtime
                .sql
                .run(deadline, "check_enable_preconditions", |store| {
                    Ok(store.check_enable_preconditions(1)?)
                })
                .await?;
        }
        // Keep multipart verification and epoch recovery off the caller's stack.
        if !Box::pin(self.transfer_snapshot(runtime, image, deadline)).await? {
            return Err(waiting());
        }
        // Activation is retried independently after the base has committed.
        runtime
            .health
            .hub_membership
            .store(1, std::sync::atomic::Ordering::Release);
        let health = runtime.health.clone();
        runtime
            .sql
            .run(deadline, "identity_log_status", move |store| {
                crate::enable::refresh(&health, store);
                Ok(())
            })
            .await?;
        runtime.commits.notify_waiters();
        Ok(())
    }

    async fn transfer_snapshot(
        &self,
        runtime: &Runtime,
        image: Option<&HubSnapshot>,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        #[cfg(test)]
        if let Some(result) = self.probe.transfer_snapshot(image, deadline).await {
            return result;
        }
        let base = image.map_or(0, |image| image.engram_through);
        let log = self.identity_log(runtime, base, deadline).await?;
        snapshot::transfer(&log, image, deadline).await
    }

    pub(super) async fn prepare_enable(
        &self,
        runtime: &Runtime,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let box_id = self.probe.local_box(deadline).await?;
        let commits = runtime.commits.clone();
        runtime
            .sql
            .run(deadline, "begin_hub_enable", move |store| {
                store.begin_hub_enable(&crate::hub_write::new_op_id()?, &box_id)?;
                // Readers can see sharing is enabling before the snapshot
                // transfer finishes, even though no journal entry was added.
                commits.notify_waiters();
                Ok(())
            })
            .await
    }
}

pub(super) fn waiting() -> HandlerError {
    HandlerError::new(
        "hub_switch_waiting",
        "waiting for the fleet switch or operator enable",
    )
}

#[cfg(test)]
mod tests;
