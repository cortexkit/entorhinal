//! Resume sharing after a whole-store restore, without joining a different fleet.

use async_trait::async_trait;
use tokio::time::{timeout_at, Instant};

use crate::{
    hub_move::HubRef,
    hub_switch::{Runtime, Switch},
    HandlerError, HealthGauges,
};
use std::{io, path::PathBuf, sync::atomic::Ordering};

mod own;

pub(super) async fn start_own(
    switch: &Switch,
    runtime: &Runtime,
    start: entorhinal_core::hub_own_start::OwnStart,
    deadline: Instant,
) -> Result<(), HandlerError> {
    own::start(switch, runtime, start, deadline).await
}

pub(super) const BUS_UPDATE: &str = "restore_hub_bus_update";
pub(super) const VAULT_UPDATE: &str = "restore_hub_vault_update";
pub(super) const RENEWING: &str = "restore_hub_renewing";
const VAULT_CAPACITY: &str = "fleet_epoch_capacity";
const BUS_UPDATE_SUMMARY: &str =
    "Update CortexKit so that this computer can sync again after the restore.";
const VAULT_UPDATE_SUMMARY: &str =
    "Update Credential Vault so that this computer can sync again after the restore.";

#[derive(Clone, Copy)]
pub(super) enum Reason {
    Restored,
    RestoreUndone,
    Unpaired,
}

impl Reason {
    pub(super) fn wire(self) -> &'static str {
        match self {
            Self::Restored => "restored",
            Self::RestoreUndone => "restore_undone",
            Self::Unpaired => "unpaired",
        }
    }
}

fn request_key(prefix: &str, reason: Reason, run: &str, expected: &str) -> String {
    let digest = entorhinal_catalog::sha256_hex(format!("{}\n{run}\n{expected}", reason.wire()));
    format!("{prefix}:{}", &digest[..32])
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Renewed {
    Renewing,
    Renewed { hub_id: String },
}

pub(super) enum List {
    Empty,
    Own,
    Other,
}

#[async_trait]
pub(super) trait RenewClient: Send + Sync {
    async fn configured(&self, deadline: Instant) -> Result<HubRef, HandlerError>;
    async fn require_capability(
        &self,
        module: &str,
        capability: &str,
        deadline: Instant,
    ) -> Result<bool, HandlerError>;
    async fn renew(
        &self,
        request_key: &str,
        expected_hub_id: &str,
        reason: Reason,
        deadline: Instant,
    ) -> Result<Renewed, HandlerError>;
}

#[derive(PartialEq, Eq)]
pub(super) struct Fleets {
    pub current: Option<String>,
    pub held: Option<String>,
}

#[async_trait]
pub(super) trait RestoreVault: Send + Sync {
    async fn fleets(&self) -> Result<Fleets, HandlerError>;
    async fn begin(&self, expected: &str, key: &str) -> Result<(), HandlerError>;
    async fn drop_held(&self, fleet: &str) -> Result<(), HandlerError>;
    async fn adopt(&self, fleet: &str) -> Result<(), HandlerError>;
    async fn discard_pending(&self, fleet: &str) -> Result<(), HandlerError>;
}

pub(super) struct Undo {
    pub run: String,
    pub folder: PathBuf,
    pub installed: Option<String>,
    pub fleet: Option<String>,
}

pub(super) fn undo_checkpoint(
    store: &entorhinal_core::RegistryStore,
) -> Result<Option<Undo>, HandlerError> {
    let folder = store.store_folder();
    let Some(run) =
        entorhinal_core::store_restore::read_restore_undone(folder).map_err(marker_error)?
    else {
        return Ok(None);
    };
    Ok(Some(Undo {
        run,
        folder: folder.to_path_buf(),
        installed: store.installed_hub_id()?,
        fleet: store.restore_fleet()?.id,
    }))
}

fn marker_error(error: io::Error) -> HandlerError {
    HandlerError::new(
        "storage_error",
        format!("Could not update the restore undo marker: {error}"),
    )
}

#[derive(Default)]
pub(super) struct Attempt {
    // The bus finishes an accepted request even if this process goes away.
    // In this process don't consult the old list again while it is renewing.
    renewing: Option<HubRef>,
    last_refusal: Option<HubRef>,
    failures: u32,
}

/// Two minutes of tries every five seconds.
const QUICK_RETRIES: u32 = 24;

impl Attempt {
    /// Whether to try again soon. Right after a restore the other parts are
    /// still starting and the hub comes back with its new key, and until the
    /// list exists no Fonso can speak.
    pub(super) fn retries_soon(&mut self) -> bool {
        self.failures = self.failures.saturating_add(1);
        self.failures <= QUICK_RETRIES
    }

    /// `false` leaves the existing enable/join path to handle the hub.
    pub(super) async fn start(
        &mut self,
        switch: &Switch,
        runtime: &Runtime,
        run: &str,
        head: u64,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        let client = switch.renew_client()?;
        let hub = client.configured(deadline).await?;
        self.wait_for(&hub)?;
        if self.refused(&hub) {
            return Ok(false);
        }
        // Check before doing anything irreversible to the hub or the vault.
        runtime
            .sql
            .run(deadline, "check_restore_enable_preconditions", |store| {
                store.check_enable_preconditions(0)?;
                Ok(())
            })
            .await?;
        if head == 0 {
            require_vault(client, deadline).await?;
            if !matches!(
                switch.restore_list(runtime, &hub, 0, deadline).await?,
                List::Empty
            ) {
                return Err(changed());
            }
            prepare_vault(switch, runtime, run, &hub, Reason::Restored, deadline).await?;
            if !matches!(
                switch.restore_list(runtime, &hub, 0, deadline).await?,
                List::Empty
            ) {
                return Err(changed());
            }
            switch.prepare_enable(runtime, deadline).await?;
            switch.finish(runtime, deadline).await?;
            return Ok(true);
        }
        // The caller holds the shared writer lock until the renew call returns.
        // Finish the preflight before checking authors so nothing here can
        // append between the ownership check and the renew request.
        let capabilities = async {
            require_vault(client, deadline).await?;
            require(client, "ckbus", "bus-hub-renew/v1", BUS_UPDATE, deadline).await
        }
        .await;
        if !matches!(
            switch.restore_list(runtime, &hub, head, deadline).await?,
            List::Own
        ) {
            return Ok(false);
        }
        capabilities?;
        self.renew(client, hub, Reason::Restored, run, deadline)
            .await
    }

    pub(super) async fn undo(
        &mut self,
        switch: &Switch,
        runtime: &Runtime,
        base: i64,
        undo: &Undo,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let client = switch.renew_client()?;
        let hub = client.configured(deadline).await?;
        self.wait_for(&hub)?;
        let old = match undo.installed.as_deref() {
            Some(old) if old != hub.id && !self.refused(&hub) => old,
            _ => return finish_undo(runtime, undo, deadline).await,
        };
        let head = switch.head(deadline).await?;
        // A previous process may have begun restoring this very list but not
        // yet committed the new hub id. Go on copying our list there instead of
        // giving the hub another key and starting over.
        if switch
            .restore_seed_landed(runtime, base, &hub, head, deadline)
            .await?
        {
            let fleet = undo.fleet.as_deref().ok_or_else(|| {
                HandlerError::new(
                    "hub_not_ready",
                    "Fonsos and Projects can't tell which computers this computer was in sync with before the restore.",
                )
            })?;
            let vault = switch.restore_vault(deadline).await?;
            timeout_at(deadline, adopt_for_undo(vault.as_ref(), fleet))
                .await
                .map_err(|_| vault_timeout())??;
            switch
                .restore_undo_seed(runtime, base, old, &hub, deadline)
                .await?;
        } else {
            let capability =
                require(client, "ckbus", "bus-hub-renew/v1", BUS_UPDATE, deadline).await;
            if matches!(
                switch.restore_list(runtime, &hub, head, deadline).await?,
                List::Own
            ) {
                capability?;
                // A refusal leaves the other list intact and hands control to
                // the ordinary join path. An accepted renewal retries later.
                self.renew(client, hub, Reason::RestoreUndone, &undo.run, deadline)
                    .await?;
            }
        }
        finish_undo(runtime, undo, deadline).await
    }

    fn wait_for(&mut self, hub: &HubRef) -> Result<(), HandlerError> {
        if self.renewing.as_ref().is_some_and(|old| old.id == hub.id) {
            return Err(renewing());
        }
        self.renewing = None;
        Ok(())
    }

    fn refused(&self, hub: &HubRef) -> bool {
        self.last_refusal.as_ref() == Some(hub)
    }

    async fn renew(
        &mut self,
        client: &dyn RenewClient,
        hub: HubRef,
        reason: Reason,
        run: &str,
        deadline: Instant,
    ) -> Result<bool, HandlerError> {
        match request_renewal(client, &hub.id, reason, run, deadline).await {
            Ok(Renewed::Renewed { hub_id }) if hub_id == hub.id => Err(changed()),
            Ok(_) => {
                self.renewing = Some(hub);
                Err(renewing())
            }
            Err(error) if matches!(error.code.as_str(), "hub_elsewhere" | "hub_in_use") => {
                tracing::warn!(
                    code = error.code,
                    "The message bus kept the current shared list."
                );
                self.last_refusal = Some(hub);
                Ok(false)
            }
            Err(error) if error.code == "vault_too_old" => Err(update(VAULT_UPDATE)),
            Err(error) => Err(error),
        }
    }
}

async fn request_renewal(
    client: &dyn RenewClient,
    expected: &str,
    reason: Reason,
    run: &str,
    deadline: Instant,
) -> Result<Renewed, HandlerError> {
    let own = matches!(reason, Reason::Unpaired);
    let prefix = if own { "own-start-hub" } else { "restore-hub" };
    let key = request_key(prefix, reason, run, expected);
    match client.renew(&key, expected, reason, deadline).await {
        // Older buses use the same safe renewal but only know the restore
        // reason. All other refusals still describe the operator's choice.
        Err(error) if own && error.code == "bad request" => {
            client
                .renew(&key, expected, Reason::Restored, deadline)
                .await
        }
        result => result,
    }
}

async fn finish_undo(
    runtime: &Runtime,
    undo: &Undo,
    deadline: Instant,
) -> Result<(), HandlerError> {
    let folder = undo.folder.clone();
    runtime
        .sql
        .run(deadline, "clear_restore_undone", move |_| {
            entorhinal_core::store_restore::clear_restore_undone(&folder).map_err(marker_error)
        })
        .await
}

async fn require_vault(client: &dyn RenewClient, deadline: Instant) -> Result<(), HandlerError> {
    require(
        client,
        "claustrum",
        "vault-fleet-begin/v1",
        VAULT_UPDATE,
        deadline,
    )
    .await
}

async fn require(
    client: &dyn RenewClient,
    module: &str,
    cap: &str,
    code: &str,
    deadline: Instant,
) -> Result<(), HandlerError> {
    if client.require_capability(module, cap, deadline).await? {
        Ok(())
    } else {
        Err(update(code))
    }
}

async fn prepare_vault(
    switch: &Switch,
    runtime: &Runtime,
    run: &str,
    hub: &HubRef,
    reason: Reason,
    deadline: Instant,
) -> Result<(), HandlerError> {
    let vault = switch.restore_vault(deadline).await?;
    timeout_at(deadline, async {
        let fleets = vault.fleets().await?;
        let Some(current) = fleets.current.as_deref() else {
            return Ok(());
        };
        // An undo can make the old fleet current again, but its begin key
        // stays used. Bind the key to the hub this restore is about to fill.
        let own = matches!(reason, Reason::Unpaired);
        let prefix = if own {
            "own-start-vault"
        } else {
            "restore-vault"
        };
        let key = request_key(prefix, reason, run, &hub.id);
        let mut discarded = false;
        let mut dropped = false;
        loop {
            let result = begin_vault(vault.as_ref(), current, &key).await;
            let Err(error) = result else { return result };
            if own && error.code == "fleet_epoch_pending" && !discarded {
                vault.discard_pending(current).await?;
                discarded = true;
            } else if error.code == VAULT_CAPACITY && !dropped {
                let Some(held) = fleets.held.as_deref() else {
                    return Err(error);
                };
                if runtime
                    .sql
                    .run(deadline, "restore_held_fleet_needed", |store| {
                        Ok(
                            store.pending_hub_join()?.is_some()
                                || undo_checkpoint(store)?.is_some(),
                        )
                    })
                    .await?
                {
                    return Err(error);
                }
                if vault.fleets().await? != fleets {
                    return Err(error);
                }
                vault.drop_held(held).await?;
                dropped = true;
            } else {
                return Err(error);
            }
        }
    })
    .await
    .map_err(|_| vault_timeout())?
}

async fn begin_vault(
    vault: &dyn RestoreVault,
    current: &str,
    key: &str,
) -> Result<(), HandlerError> {
    match vault.begin(current, key).await {
        // If startup stopped while creating the first key, Vault can already
        // have an unnamed current fleet. Snapshot publishing resumes from its
        // saved image and recovers the first key before adding list entries.
        Err(error) if error.code == "fleet_unnamed" && vault.fleets().await?.current.is_none() => {
            Ok(())
        }
        result => result,
    }
}

async fn adopt_for_undo(vault: &dyn RestoreVault, fleet: &str) -> Result<(), HandlerError> {
    let fleets = vault.fleets().await?;
    if fleets.current.as_deref() == Some(fleet) {
        return Ok(());
    }
    match vault.adopt(fleet).await {
        Err(error)
            if error.code == "fleet_epoch_pending" && fleets.held.as_deref() == Some(fleet) =>
        {
            let Some(abandoned) = fleets.current.as_deref() else {
                return Err(error);
            };
            // Undo seeds the returning fleet, leaving the other fleet's rotation
            // unfinished. Select that fleet explicitly when checking for a pending key.
            vault.discard_pending(abandoned).await?;
            vault.adopt(fleet).await
        }
        result => result,
    }
}

fn vault_timeout() -> HandlerError {
    HandlerError::new(
        "vault_unavailable",
        "Vault did not answer before the deadline.",
    )
}

pub(super) fn changed() -> HandlerError {
    HandlerError::new(
        "hub_changed",
        "Something changed on your main computer while this computer was getting ready to sync again.",
    )
}

fn renewing() -> HandlerError {
    HandlerError::new(RENEWING, "Waiting until this computer can sync again.")
}

fn update(code: &str) -> HandlerError {
    HandlerError::new(
        code,
        match code {
            BUS_UPDATE => BUS_UPDATE_SUMMARY,
            _ => VAULT_UPDATE_SUMMARY,
        },
    )
}

pub(super) fn observe(health: &HealthGauges, error: Option<&HandlerError>) {
    health.restore_hub_state.store(
        match error.map(|e| e.code.as_str()) {
            Some(BUS_UPDATE) => 2,
            Some(VAULT_UPDATE) => 3,
            Some(VAULT_CAPACITY) => 4,
            _ => 1,
        },
        Ordering::Relaxed,
    );
}

pub(super) fn observe_own(health: &HealthGauges, error: Option<&HandlerError>) {
    health.restore_hub_state.store(
        match error.map(|e| e.code.as_str()) {
            Some(BUS_UPDATE) => 6,
            Some(VAULT_UPDATE) => 7,
            Some("hub_in_use") => 8,
            Some(VAULT_CAPACITY) => 9,
            _ => 5,
        },
        Ordering::Relaxed,
    );
}

pub(super) fn observing_own(health: &HealthGauges) -> bool {
    health.restore_hub_state.load(Ordering::Relaxed) >= 5
}

pub(super) fn clear(health: &HealthGauges) {
    health.restore_hub_state.store(0, Ordering::Relaxed);
}

pub(super) fn health(health: &HealthGauges) -> Option<(&'static str, &'static str)> {
    match health.restore_hub_state.load(Ordering::Relaxed) {
        1 => Some(("hub_seeding", "Getting this computer's Fonsos and projects ready to sync.")),
        2 => Some((BUS_UPDATE, BUS_UPDATE_SUMMARY)),
        3 => Some((VAULT_UPDATE, VAULT_UPDATE_SUMMARY)),
        4 => Some((VAULT_CAPACITY, "Credential Vault still holds keys from an earlier sync with other computers, so it has no room to get this computer ready to sync.")),
        5 => Some(("hub_seeding", "Getting this computer ready to sync on its own.")),
        6 => Some(("own_start_bus_update", "Update CortexKit to use this as your main computer.")),
        7 => Some(("own_start_vault_update", "Update Credential Vault to use this as your main computer.")),
        8 => Some(("hub_in_use", "Your other computers are still using this main computer.")),
        9 => Some((VAULT_CAPACITY, "Credential Vault has no room to keep the previous keys.")),
        _ => None,
    }
}
