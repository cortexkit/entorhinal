//! Track the configured hub separately from the one this store has installed.

use std::sync::{
    atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering},
    Mutex,
};

use entorhinal_core::{
    hub_move::{HubMoveAdmission, MoveRequest},
    RegistryError, RegistryStore,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::Instant;

use crate::{HandlerError, ProjectsHandler, RouteKey};

mod target_member;
pub(super) use target_member::{CallosumLabels, ComputerLabels};

pub(super) const ADMIT: &str = "hub.admit_move";
pub(super) const CANCEL: &str = "hub.cancel_move";
pub(super) const COMMITTED: &str = "hub.move_committed";
pub(super) const STATUS: &str = "hub.move_status";
pub(super) const WRITES: &[&str] = &[ADMIT, CANCEL];

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct HubRef {
    pub id: String,
    pub generation: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct ConnectionState {
    pub hub: Option<HubRef>,
    pub moving: bool,
}

/// A wall-clock sample and the monotonic clocks at that moment.
#[derive(Clone, Copy)]
struct ClockOrigin {
    wall_ms: i64,
    at: Instant,
    /// `role_leases::monotonic_ms`, which keeps counting during sleep.
    uptime_ms: u64,
}

#[derive(Default)]
pub(super) struct MoveState {
    connection: Mutex<ConnectionState>,
    #[cfg(test)]
    pub leave_hub_status: Mutex<Option<Value>>,
    installed: Mutex<Option<String>>,
    clock: Mutex<Option<ClockOrigin>>,
    changed: tokio::sync::Notify,
    installs: AtomicU64,
    join_target: Mutex<Option<(crate::hub_join::Target, String)>>,
    join_log: Mutex<Option<std::sync::Arc<crate::hub_join::log_cache::Cache>>>,
    pub join_wait: crate::hub_join::wait::JoinWait,
    pub join_keys: crate::hub_join::KeySource,
    pub join_fetch: tokio::sync::Mutex<crate::hub_join::fetch::Slot>,
    pub join_changes: AtomicU64,
    pub join_applying: AtomicBool,
    pub join_worker: tokio::sync::Mutex<()>,
    pub breach: AtomicBool,
    fence_cause: AtomicU8,
    preference_warnings: Mutex<std::collections::BTreeSet<(String, String)>>,
    pub residence_apply: tokio::sync::Mutex<()>,
}

impl MoveState {
    pub fn observe(&self, state: ConnectionState) {
        let mut old = self.connection.lock().unwrap();
        if *old != state {
            *old = state;
            self.changed.notify_waiters();
        }
    }

    pub fn observe_moving(&self) {
        let mut connection = self.connection.lock().unwrap();
        if !connection.moving {
            connection.moving = true;
            self.changed.notify_waiters();
        }
    }

    pub fn connection(&self) -> ConnectionState {
        self.connection.lock().unwrap().clone()
    }

    pub fn with_connection<R>(&self, f: impl FnOnce(&ConnectionState) -> R) -> R {
        f(&self.connection.lock().unwrap())
    }

    pub fn set_installed(&self, id: Option<String>) {
        let mut old = self.installed.lock().unwrap();
        if *old != id {
            *old = id;
            self.changed.notify_waiters();
        }
    }

    pub fn installed_id(&self) -> Option<String> {
        self.installed.lock().unwrap().clone()
    }

    pub fn installed_new_hub(&self, id: String) {
        self.installs.fetch_add(1, Ordering::AcqRel);
        self.set_installed(Some(id));
    }

    pub fn set_join_target(
        &self,
        hub: Option<crate::hub_join::Target>,
    ) -> Result<bool, RegistryError> {
        let mut target = self.join_target.lock().unwrap();
        if target.as_ref().map(|(target, _)| target) == hub.as_ref() {
            return Ok(false);
        }
        *target = match hub {
            Some(hub) => Some((hub, entorhinal_core::hub_leave::new_id()?)),
            None => None,
        };
        self.join_log.lock().unwrap().take();
        self.join_wait.reset(target.is_some());
        self.join_changes.fetch_add(1, Ordering::Release);
        self.changed.notify_waiters();
        Ok(true)
    }

    pub fn changed(&self) -> &tokio::sync::Notify {
        &self.changed
    }

    pub fn join_target(&self) -> Option<crate::hub_join::Target> {
        self.join_target
            .lock()
            .unwrap()
            .as_ref()
            .map(|(target, _)| target.clone())
    }

    pub fn join_log(
        &self,
        selected: &crate::hub_join::Target,
    ) -> std::sync::Arc<crate::hub_join::log_cache::Cache> {
        let target = self.join_target.lock().unwrap();
        if target
            .as_ref()
            .is_some_and(|(target, _)| target == selected)
        {
            self.join_log
                .lock()
                .unwrap()
                .get_or_insert_with(Default::default)
                .clone()
        } else {
            // A saved join can resume before a target has been selected in memory.
            Default::default()
        }
    }

    pub fn clear_join_log(&self, hub: &str, fleet: &str) {
        let target = self.join_target.lock().unwrap();
        if target
            .as_ref()
            .is_some_and(|(target, _)| target.hub.id == hub && target.fleet == fleet)
        {
            self.join_log.lock().unwrap().take();
        }
    }

    pub fn for_current_join(&self, selected: &crate::hub_join::Target, f: impl FnOnce()) {
        let current = self.join_target.lock().unwrap();
        if current
            .as_ref()
            .is_some_and(|(target, _)| target == selected)
        {
            f();
        }
    }

    fn with_join_target<R>(&self, f: impl FnOnce(Option<&str>) -> R) -> R {
        let target = self.join_target.lock().unwrap();
        f(target.as_ref().map(|(target, _)| target.hub.id.as_str()))
    }

    pub fn observed_join(
        &self,
        selected: &HubRef,
    ) -> Option<entorhinal_core::hub_leave::ObservedJoin> {
        self.join_target
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(target, _)| &target.hub == selected)
            .map(
                |(target, join_id)| entorhinal_core::hub_leave::ObservedJoin {
                    join_id: join_id.clone(),
                    hub_id: target.hub.id.clone(),
                    fleet_id: target.fleet.clone(),
                    old_fleet: target.old_fleet.clone(),
                },
            )
    }

    pub fn fetches_keys_for(&self, target: &crate::hub_join::Target) -> bool {
        !self.connection().moving && self.has_join_target(target)
    }

    /// The join target is still selected on this hub. Applying a join keeps it
    /// selected until replay ends, so the key fetch can run again before
    /// adoption; the apply stops that fetch itself before adopting.
    pub fn has_join_target(&self, target: &crate::hub_join::Target) -> bool {
        self.connection().hub.as_ref() == Some(&target.hub)
            && self.join_target().as_ref() == Some(target)
    }

    pub fn first_preference_warning(&self, hub_id: &str, role: &str) -> bool {
        self.preference_warnings
            .lock()
            .unwrap()
            .insert((hub_id.to_owned(), role.to_owned()))
    }

    pub fn installs(&self) -> u64 {
        self.installs.load(Ordering::Acquire)
    }

    pub fn join_waiting_confirmation(&self) -> bool {
        self.join_target().is_some() && !self.join_applying.load(Ordering::Acquire)
    }

    pub fn seeding(&self) -> bool {
        let connection = self.connection.lock().unwrap();
        let installed = self.installed.lock().unwrap();
        matches!((&connection.hub, &*installed), (Some(hub), Some(installed)) if &hub.id != installed)
    }

    /// True while switching hubs or while a confirmed hub join still has
    /// unpublished checkpoints in SQLite (`pending_join`).
    pub fn join_or_seeding(&self) -> bool {
        self.seeding() || self.join_applying.load(Ordering::Acquire)
    }

    pub fn moves_held(&self) -> bool {
        self.connection().moving || self.join_or_seeding()
    }

    /// Record the explicit cause of a stopped or durably fenced log tail.
    pub fn set_fence_cause(&self, cause: &'static str) {
        let code = match cause {
            "lists_parted" => 1,
            "record_unreadable" => 2,
            "hub_log_gap" => 3,
            _ => 0,
        };
        self.fence_cause.store(code, Ordering::Release);
    }

    pub fn clear_fence_cause(&self) {
        self.fence_cause.store(0, Ordering::Release);
    }

    /// The recorded cause, if the tail has not reset and the cause is known.
    pub fn fence_cause(&self) -> Option<&'static str> {
        match self.fence_cause.load(Ordering::Acquire) {
            1 => Some("lists_parted"),
            2 => Some("record_unreadable"),
            3 => Some("hub_log_gap"),
            _ => None,
        }
    }

    pub fn status_fence_cause(&self, log_state: u64, bucket_reset: bool) -> Option<&'static str> {
        if self.breach.load(Ordering::Acquire) {
            Some("lists_parted")
        } else if bucket_reset {
            Some("bucket_reset")
        } else {
            match log_state {
                4 => Some("log_gap"),
                5 => Some("signature_invalid"),
                6 => self.fence_cause(),
                _ => None,
            }
        }
    }

    pub async fn wait_seeding(&self, seeding: bool) {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            changed.as_mut().enable();
            if self.seeding() == seeding {
                return;
            }
            changed.await;
        }
    }

    pub fn clock_ms(&self, store: &RegistryStore, sample_ms: i64) -> Result<i64, RegistryError> {
        self.clock_ms_at(
            store,
            sample_ms,
            Instant::now(),
            crate::role_leases::monotonic_ms(),
        )
    }

    #[cfg(test)]
    pub(super) fn use_paused_clock(&self, wall_ms: i64) {
        // Test fixtures advance Tokio time explicitly. Ignore real uptime
        // so time spent processing requests cannot change their wire deadlines.
        *self.clock.lock().unwrap() = Some(ClockOrigin {
            wall_ms,
            at: Instant::now(),
            uptime_ms: u64::MAX,
        });
    }

    fn clock_ms_at(
        &self,
        store: &RegistryStore,
        sample_ms: i64,
        now: Instant,
        uptime_ms: u64,
    ) -> Result<i64, RegistryError> {
        let mut clock = self.clock.lock().unwrap();
        let origin = match *clock {
            Some(origin) => origin,
            None => {
                // Pair a wall sample with monotonic time once. After restart,
                // cap a restored hold at 30 minutes even if wall time went back.
                *clock.insert(ClockOrigin {
                    wall_ms: sample_ms.max(store.hub_move_clock_floor()?.unwrap_or(i64::MIN)),
                    at: now,
                    uptime_ms,
                })
            }
        };
        // `Instant` can stop while the computer sleeps, which would leave a new
        // hold's deadline in the past. Uptime includes sleep, so it is the
        // larger of the two; `Instant` stays so tests can move Tokio's clock.
        let elapsed = now
            .duration_since(origin.at)
            .as_millis()
            .max(u128::from(uptime_ms.saturating_sub(origin.uptime_ms)));
        Ok(origin
            .wall_ms
            .saturating_add(i64::try_from(elapsed).unwrap_or(i64::MAX)))
    }
}

pub(super) fn restore_reconcile_fence(
    health: &crate::HealthGauges,
    installed: Option<String>,
    incident: &entorhinal_core::hub_reconcile::Incident,
) {
    use entorhinal_core::hub_reconcile::Cause;
    let movement = &health.hub.movement;
    movement.set_installed(installed);
    movement.set_fence_cause(incident.cause.as_str());
    movement
        .breach
        .store(incident.cause == Cause::ListsParted, Ordering::Release);
    health.hub_membership.store(1, Ordering::Release);
    health.log_state.store(
        match incident.cause {
            Cause::ListsParted => 6,
            Cause::HubLogGap => 4,
        },
        Ordering::Release,
    );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Admit {
    request_key: String,
    #[serde(default, deserialize_with = "present_target")]
    target_machine_id: Option<Option<String>>,
    #[serde(default)]
    target_must_be_member: bool,
    #[serde(default)]
    own_lists: bool,
    #[serde(default)]
    join_id: Option<String>,
}

mod own_start;
pub(super) use own_start::plain_refusal as own_start_refusal;

impl Admit {
    fn for_store<'a>(&'a self, handler: &'a ProjectsHandler) -> MoveRequest<'a> {
        MoveRequest {
            key: &self.request_key,
            target: self.target_machine_id.as_ref().map(Option::as_deref),
            own: handler.health.origin.daemon_id(),
            target_must_be_member: self.target_must_be_member,
            hub_offline: handler.health.hub.explicitly_offline(),
            own_lists: self
                .own_lists
                .then_some(entorhinal_core::hub_move::OwnLists {
                    join_id: self.join_id.as_deref(),
                    selected: None,
                    observed: false,
                }),
        }
    }
}

fn present_target<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Option<String>>, D::Error> {
    Option::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Committed {
    request_key: String,
    #[serde(default)]
    target_hub_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cancel {
    #[serde(default)]
    request_key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

pub(super) fn moving() -> HandlerError {
    HandlerError::new("hub_moving", "hub is moving")
}

impl ProjectsHandler {
    pub(super) async fn hub_move_write(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admit(method, key)?;
        if method == COMMITTED {
            let request: Committed = crate::hub_leave::parse(params)?;
            crate::hub_leave::check_hex(&request.request_key, 32, "request_key")?;
            if let Some(target) = &request.target_hub_id {
                crate::hub_leave::check_hex(target, 64, "target_hub_id")?;
            }
            let own = self
                .move_sql(received, move |handler| {
                    handler.with_store(|store| {
                        let now = handler.hub_move_clock_ms(store)?;
                        handler.health.hub.movement.with_join_target(|target| {
                            store.commit_hub_move(
                                &request.request_key,
                                request.target_hub_id.as_deref(),
                                now,
                                target,
                            )
                        })?;
                        Ok(store
                            .pending_hub_own_start()?
                            .is_some_and(|start| start.request_key == request.request_key))
                    })
                })
                .await?;
            if own {
                self.health.hub.movement.set_join_target(None)?;
                self.wake_after_own_move();
            }
            return crate::encode_result(json!({}));
        }
        if method == CANCEL {
            let request: Cancel = serde_json::from_value(params).map_err(crate::invalid_params)?;
            if request.request_key.as_deref() == Some("") {
                return Err(HandlerError::new(
                    "invalid_request",
                    "request_key must be nonempty",
                ));
            }
            let callosum = matches!(admission.principal.as_ref(), Some(Principal::Reserved { module_id }) if module_id == "callosum");
            if callosum && request.request_key.is_none() {
                return Err(HandlerError::new(
                    "invalid_request",
                    "request_key is required for callosum hub.cancel_move",
                ));
            }
            let (cleared, own) = self
                .move_sql(received, move |handler| {
                    handler.with_store(|store| {
                        let now = handler.hub_move_clock_ms(store)?;
                        let own = store.hub_own_start_held()?;
                        Ok((
                            store.cancel_hub_move(now, request.request_key.as_deref(), callosum)?,
                            own,
                        ))
                    })
                })
                .await?;
            if cleared && own {
                self.wake_after_own_move();
            }
            return crate::encode_result(json!({"cleared": cleared}));
        }
        let targeting = params.get("target_machine_id").is_some()
            || params.get("target_must_be_member").is_some()
            || params.get("own_lists").is_some()
            || params.get("join_id").is_some();
        let member_flag = params.get("target_must_be_member").is_some();
        let request: Admit = if targeting {
            crate::hub_leave::parse(params)?
        } else {
            serde_json::from_value(params).map_err(crate::invalid_params)?
        };
        if request.own_lists {
            if member_flag {
                return Err(HandlerError::new(
                    "invalid_request",
                    "Choose this computer as your main computer.",
                ));
            }
            return self
                .admit_own_start(std::sync::Arc::new(request), received)
                .await
                .map_err(own_start_refusal);
        }
        if request.join_id.is_some() {
            return Err(HandlerError::new(
                "invalid_request",
                "The join review is only for starting on this computer.",
            ));
        }
        if request.request_key.is_empty() {
            return Err(HandlerError::new(
                "invalid_request",
                "request_key must be nonempty",
            ));
        }
        if let Some(Some(target)) = &request.target_machine_id {
            crate::hub_leave::check_hex(target, 32, "target_machine_id")?;
        } else if request.target_must_be_member && request.target_machine_id.is_none() {
            return Err(HandlerError::new(
                "invalid_params",
                "target_must_be_member requires a target_machine_id",
            ));
        }
        let request = std::sync::Arc::new(request);
        let precheck = request.clone();
        if let Some(result) = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    store.hub_move_admission_precheck(precheck.for_store(handler), now)
                })
            })
            .await?
        {
            return admission_reply(self, result).await;
        }
        let live = self.open_moves_for_hub_admission(received).await;
        let result = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    store.admit_hub_move(request.for_store(handler), now, live)
                })
            })
            .await?;
        admission_reply(self, result).await
    }

    async fn open_moves_for_hub_admission(&self, received: Instant) -> Option<Vec<String>> {
        let shared = self.hub_shared_log.lock().unwrap().clone();
        let live = if let Some(log) = shared {
            let deadline = received + std::time::Duration::from_secs(3);
            match tokio::time::timeout_at(deadline, log.live_open_moves(deadline)).await {
                Ok(Ok(moves)) => Some(moves),
                Ok(Err(error)) => {
                    tracing::info!(
                        code = error.code,
                        "live hub move scan failed; using verified cache"
                    );
                    None
                }
                Err(_) => {
                    tracing::info!("live hub move scan timed out; using verified cache");
                    None
                }
            }
        } else {
            None
        };
        tracing::info!(
            source = if live.is_some() {
                "live hub"
            } else {
                "verified cache"
            },
            "checking for open fleet moves before hub admission"
        );
        live
    }

    pub(super) fn hub_move_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        self.wake_uninstalled_catch_up();
        let (saved, incident) = self.with_store(|store| {
            Ok((
                store.hub_move_status(self.hub_move_clock_ms(store)?)?,
                store.hub_reconcile_incident()?,
            ))
        })?;
        let hub = &self.health.hub;
        let bucket_reset = hub.bucket_was_reset() && !hub.movement.seeding();
        let log_state = self
            .health
            .log_state
            .load(std::sync::atomic::Ordering::Acquire);
        let state = if incident.is_some() || bucket_reset || matches!(log_state, 4..=6) {
            "fenced"
        } else if hub.movement.join_target().is_some()
            || hub.movement.join_applying.load(Ordering::Acquire)
        {
            "join_pending"
        } else if hub.movement.seeding() {
            "seeding"
        } else if !saved.backfill_complete {
            "backfill_incomplete"
        } else {
            "installed"
        };
        let mut result = json!({
            "installed_hub_id": saved.installed_hub_id,
            "state": state,
            "moves_held": saved.persistent || saved.hold_until_ms.is_some() || hub.movement.moves_held(),
        });
        if let Some(until) = saved.hold_until_ms {
            result["hold_until_ms"] = json!(until);
        }
        if state == "fenced" {
            let cause = if let Some(incident) = incident {
                Some(match incident.cause {
                    entorhinal_core::hub_reconcile::Cause::ListsParted => "lists_parted",
                    entorhinal_core::hub_reconcile::Cause::HubLogGap => "log_gap",
                })
            } else {
                hub.movement.status_fence_cause(log_state, bucket_reset)
            };
            if let Some(cause) = cause {
                result["cause"] = json!(cause);
            }
        }
        crate::encode_result(result)
    }

    pub(super) fn hub_move_clock_ms(&self, store: &RegistryStore) -> Result<i64, RegistryError> {
        self.health.hub.movement.clock_ms(store, (self.clock)())
    }
}

async fn admission_reply(
    handler: &ProjectsHandler,
    result: HubMoveAdmission,
) -> Result<Vec<u8>, HandlerError> {
    match result {
        HubMoveAdmission::Admitted(until) => {
            crate::encode_result(json!({"admitted":true,"hold_until_ms":until}))
        }
        HubMoveAdmission::Persistent => {
            crate::encode_result(json!({"admitted":true,"persistent":true}))
        }
        HubMoveAdmission::Held(until) => Err(HandlerError {
            code: "hub_move_held".into(),
            message: "another hub move hold is active".into(),
            detail: Some(json!({"hold_until_ms": until})),
        }),
        HubMoveAdmission::RequestKeyReused => Err(HandlerError::new(
            "request_key_reused",
            "hub move request_key already used for an ended hold",
        )),
        HubMoveAdmission::AgentMoveOpen(moves) => Err(HandlerError {
            code: "agent_move_open".into(),
            message: "a Fonso move is open".into(),
            detail: Some(json!({"moves": moves})),
        }),
        HubMoveAdmission::RecoveryOpen(hub) => Err(handler.health.recovery.move_refusal(&hub)),
        HubMoveAdmission::BackfillIncomplete => Err(HandlerError::new(
            "backfill_incomplete",
            "the applied hub log or committed epoch is not yet retained",
        )),
        HubMoveAdmission::TargetNotJoined {
            machine_id,
            name,
            local,
        } => Err(target_member::refusal(handler, machine_id, name, local).await),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hold_admitted_after_sleep_ends_in_the_future_and_survives_a_restart() {
        const HOUR_MS: i64 = 3_600_000;
        let (dir, descriptor) = crate::tests::scratch_descriptor("hub-move-sleep");
        let store = RegistryStore::open(&descriptor).unwrap();
        let started_ms = 1_800_000_000_000;
        let process = MoveState::default();
        let at = Instant::now();
        assert_eq!(
            process.clock_ms_at(&store, started_ms, at, 5_000).unwrap(),
            started_ms
        );

        // Eight hours of sleep: only the clock that counts sleep moves on.
        let wall_ms = started_ms + 8 * HOUR_MS;
        let uptime_ms = 5_000 + 8 * HOUR_MS as u64;
        let now = process.clock_ms_at(&store, wall_ms, at, uptime_ms).unwrap();
        assert_eq!(now, wall_ms);
        let HubMoveAdmission::Admitted(until) =
            store.admit_hub_move("after-sleep", now, None).unwrap()
        else {
            panic!("the hold was not admitted");
        };
        assert_eq!(until, wall_ms + HOUR_MS / 2);

        let restarted = MoveState::default();
        let now = restarted
            .clock_ms_at(&store, wall_ms + 1_000, at, uptime_ms + 1_000)
            .unwrap();
        assert!(store.hub_move_held(now).unwrap());
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    use cortexkit_agent_identity as aid;

    struct StatusFixture {
        dir: std::path::PathBuf,
        handler: ProjectsHandler,
    }

    impl StatusFixture {
        fn new(label: &str) -> Self {
            let (dir, descriptor) = crate::tests::scratch_descriptor(label);
            let store = RegistryStore::open(&descriptor).unwrap();
            let hub_id = "11".repeat(32);
            store.record_first_hub_id(&hub_id).unwrap();
            let handler = ProjectsHandler::with_runtime("hub-move-test".into(), || 700);
            *handler.store.lock().unwrap() = Some(store);
            handler.health.hub.movement.set_installed(Some(hub_id));
            Self { dir, handler }
        }

        fn status(&self) -> (Value, aid::HubMoveStatusReply) {
            let bytes = self.handler.hub_move_status(json!({})).unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            let decoded: aid::Outcome<aid::HubMoveStatusReply> =
                serde_json::from_value(value.clone()).unwrap();
            assert_eq!(
                serde_json::to_value(&decoded).unwrap(),
                value,
                "HubMoveStatusReply round-trip changed the wire members"
            );
            let aid::Outcome::Success(success) = decoded else {
                panic!("expected a status reply, got {value}");
            };
            (value["result"].clone(), success.result)
        }
    }

    impl Drop for StatusFixture {
        fn drop(&mut self) {
            self.handler.store.lock().unwrap().take();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[tokio::test]
    async fn hub_move_status_fence_causes_match_contract_and_roundtrip() {
        use aid::{HubFenceCause, HubMoveState, Presence};

        type CauseCase = (&'static str, HubFenceCause, fn(&ProjectsHandler));
        let cases: [CauseCase; 6] = [
            ("lists_parted", HubFenceCause::ListsParted, |handler| {
                handler.health.log_state.store(6, Ordering::Relaxed);
                handler
                    .health
                    .hub
                    .movement
                    .breach
                    .store(true, Ordering::Release);
            }),
            ("lists_parted", HubFenceCause::ListsParted, |handler| {
                handler.health.log_state.store(6, Ordering::Relaxed);
                handler.health.hub.movement.set_fence_cause("lists_parted");
            }),
            ("bucket_reset", HubFenceCause::BucketReset, |handler| {
                handler.health.hub.mark_bucket_reset();
            }),
            ("log_gap", HubFenceCause::LogGap, |handler| {
                handler.health.log_state.store(4, Ordering::Relaxed);
            }),
            (
                "signature_invalid",
                HubFenceCause::SignatureInvalid,
                |handler| {
                    handler.health.log_state.store(5, Ordering::Relaxed);
                },
            ),
            (
                "record_unreadable",
                HubFenceCause::RecordUnreadable,
                |handler| {
                    handler.health.log_state.store(6, Ordering::Relaxed);
                    handler
                        .health
                        .hub
                        .movement
                        .set_fence_cause("record_unreadable");
                },
            ),
        ];

        for (word, cause, setup) in cases {
            assert_eq!(String::from(cause.clone()), word);
            let fixture = StatusFixture::new("hub-move-cause");
            setup(&fixture.handler);
            let (result, status) = fixture.status();
            assert_eq!(status.state, HubMoveState::Fenced, "{word}");
            assert_eq!(result["cause"], json!(word), "{word}");
            assert_eq!(status.cause, Presence::new(cause), "{word}");
        }

        // Bucket reset is named ahead of a log gap, and breach ahead of bucket reset.
        let fixture = StatusFixture::new("hub-move-cause-precedence");
        fixture.handler.health.log_state.store(4, Ordering::Relaxed);
        fixture.handler.health.hub.mark_bucket_reset();
        let (result, status) = fixture.status();
        assert_eq!(result["cause"], json!("bucket_reset"));
        assert_eq!(status.cause, Presence::new(HubFenceCause::BucketReset));

        fixture
            .handler
            .health
            .hub
            .movement
            .breach
            .store(true, Ordering::Release);
        let (result, status) = fixture.status();
        assert_eq!(result["cause"], json!("lists_parted"));
        assert_eq!(status.cause, Presence::new(HubFenceCause::ListsParted));
    }

    #[tokio::test]
    async fn hub_move_status_unknown_fence_omits_cause() {
        use aid::{HubMoveState, Presence};

        let fixture = StatusFixture::new("hub-move-unknown-cause");
        fixture.handler.health.log_state.store(6, Ordering::Relaxed);
        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::Fenced);
        assert_eq!(result["state"], json!("fenced"));
        assert!(result.get("cause").is_none(), "{result}");
        assert_eq!(status.cause, Presence::missing());

        fixture
            .handler
            .health
            .hub
            .movement
            .set_fence_cause("record_unreadable");
        fixture.handler.health.hub.movement.clear_fence_cause();
        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::Fenced);
        assert!(result.get("cause").is_none(), "{result}");
        assert!(status.cause.is_missing());

        // `cause` is omitted when unknown, never sent as JSON null.
        assert!(serde_json::from_value::<aid::HubMoveStatusReply>(json!({
            "installed_hub_id": Value::Null,
            "state": "fenced",
            "moves_held": false,
            "cause": Value::Null,
        }))
        .is_err());
    }

    #[tokio::test]
    async fn hub_move_status_non_fenced_states_omit_cause() {
        use aid::{HubMoveState, Presence};

        let fixture = StatusFixture::new("hub-move-non-fenced-cause");
        // Even a leftover stored cause must never appear outside `fenced`.
        fixture
            .handler
            .health
            .hub
            .movement
            .set_fence_cause("record_unreadable");

        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::Installed);
        assert_eq!(result["state"], json!("installed"));
        assert!(result.get("cause").is_none(), "{result}");
        assert_eq!(status.cause, Presence::missing());

        fixture
            .handler
            .health
            .hub
            .movement
            .observe(ConnectionState {
                hub: Some(HubRef {
                    id: "22".repeat(32),
                    generation: 2,
                }),
                moving: false,
            });
        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::Seeding);
        assert_eq!(result["state"], json!("seeding"));
        assert!(result.get("cause").is_none(), "{result}");
        assert!(status.cause.is_missing());

        fixture
            .handler
            .health
            .hub
            .movement
            .observe(ConnectionState::default());
        fixture
            .handler
            .health
            .hub
            .movement
            .set_join_target(Some(crate::hub_join::Target {
                hub: HubRef {
                    id: "22".repeat(32),
                    generation: 2,
                },
                fleet: "ff".repeat(32),
                old_fleet: "ee".repeat(32),
            }))
            .unwrap();
        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::JoinPending);
        assert_eq!(result["state"], json!("join_pending"));
        assert!(result.get("cause").is_none(), "{result}");
        assert!(status.cause.is_missing());

        fixture
            .handler
            .health
            .hub
            .movement
            .set_join_target(None)
            .unwrap();
        fixture
            .handler
            .with_store(|store| {
                store.apply_entry("fixture", "{}", "test", None, |tx| {
                    tx.execute(
                        "UPDATE identity_log_state SET state='enabled', hub_log_base=0,last_applied_position=1",
                        [],
                    )?;
                    Ok(())
                })
            })
            .unwrap();
        let (result, status) = fixture.status();
        assert_eq!(status.state, HubMoveState::BackfillIncomplete);
        assert_eq!(result["state"], json!("backfill_incomplete"));
        assert!(result.get("cause").is_none(), "{result}");
        assert!(status.cause.is_missing());
    }

    #[tokio::test]
    async fn set_join_target_wakes_changed_waiters() {
        let movement = MoveState::default();
        let target = crate::hub_join::Target {
            hub: HubRef {
                id: "22".repeat(32),
                generation: 2,
            },
            fleet: "ff".repeat(32),
            old_fleet: "ee".repeat(32),
        };
        let mut wait = std::pin::pin!(movement.changed().notified());
        wait.as_mut().enable();
        assert!(movement.set_join_target(Some(target)).unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut wait)
            .await
            .expect("setting join target should notify movement.changed");

        let mut wait = std::pin::pin!(movement.changed().notified());
        wait.as_mut().enable();
        assert!(movement.set_join_target(None).unwrap());
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut wait)
            .await
            .expect("clearing join target should notify movement.changed");
    }
}
