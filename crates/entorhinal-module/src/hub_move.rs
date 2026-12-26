//! Track the configured hub separately from the one this store has installed.

use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Mutex,
};

use entorhinal_core::{hub_move::HubMoveAdmission, RegistryError, RegistryStore};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::{HandlerError, ProjectsHandler, RouteKey};

pub(super) const ADMIT: &str = "hub.admit_move";
pub(super) const CANCEL: &str = "hub.cancel_move";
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
    installed: Mutex<Option<String>>,
    clock: Mutex<Option<ClockOrigin>>,
    changed: tokio::sync::Notify,
    installs: AtomicU64,
    join_target: Mutex<Option<crate::hub_join::Target>>,
    pub join_keys: crate::hub_join::KeySource,
    pub join_fetch: tokio::sync::Mutex<crate::hub_join::fetch::Slot>,
    pub join_changes: AtomicU64,
    pub join_applying: AtomicBool,
    pub join_worker: tokio::sync::Mutex<()>,
    pub breach: AtomicBool,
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

    pub fn set_join_target(&self, hub: Option<crate::hub_join::Target>) -> bool {
        let mut target = self.join_target.lock().unwrap();
        if *target == hub {
            return false;
        }
        *target = hub;
        self.join_changes.fetch_add(1, Ordering::Release);
        true
    }

    pub fn join_target(&self) -> Option<crate::hub_join::Target> {
        self.join_target.lock().unwrap().clone()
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

    pub fn seeding(&self) -> bool {
        let connection = self.connection.lock().unwrap();
        let installed = self.installed.lock().unwrap();
        matches!((&connection.hub, &*installed), (Some(hub), Some(installed)) if &hub.id != installed)
    }

    pub fn moves_held(&self) -> bool {
        self.connection().moving || self.seeding() || self.join_applying.load(Ordering::Acquire)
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Admit {
    request_key: String,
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
        self.admit(method, key)?;
        if method == CANCEL {
            let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
            let cleared = self
                .move_sql(received, |handler| {
                    handler.with_store(|store| {
                        let now = handler.hub_move_clock_ms(store)?;
                        store.cancel_hub_move(now)
                    })
                })
                .await?;
            return crate::encode_result(json!({"cleared": cleared}));
        }
        let request: Admit = serde_json::from_value(params).map_err(crate::invalid_params)?;
        if request.request_key.is_empty() {
            return Err(HandlerError::new(
                "invalid_request",
                "request_key must be nonempty",
            ));
        }
        let replay_key = request.request_key.clone();
        if let Some(until) = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| store.hub_move_replay(&replay_key))
            })
            .await?
        {
            return crate::encode_result(json!({"admitted": true, "hold_until_ms": until}));
        }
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
        let result = self
            .move_sql(received, move |handler| {
                handler.with_store(|store| {
                    let now = handler.hub_move_clock_ms(store)?;
                    store.admit_hub_move(&request.request_key, now, live)
                })
            })
            .await?;
        match result {
            HubMoveAdmission::Admitted(until) => {
                crate::encode_result(json!({"admitted":true,"hold_until_ms":until}))
            }
            HubMoveAdmission::AgentMoveOpen(moves) => Err(HandlerError {
                code: "agent_move_open".into(),
                message: "a Fonso move is open".into(),
                detail: Some(json!({"moves": moves})),
            }),
            HubMoveAdmission::BackfillIncomplete => Err(HandlerError::new(
                "backfill_incomplete",
                "the applied hub log or committed epoch is not yet retained",
            )),
        }
    }

    pub(super) fn hub_move_status(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = serde_json::from_value(params).map_err(crate::invalid_params)?;
        self.wake_uninstalled_catch_up();
        let saved =
            self.with_store(|store| store.hub_move_status(self.hub_move_clock_ms(store)?))?;
        let hub = &self.health.hub;
        let state = if hub.bucket_was_reset() && !hub.movement.seeding()
            || matches!(
                self.health
                    .log_state
                    .load(std::sync::atomic::Ordering::Relaxed),
                4..=6
            ) {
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
            "moves_held": saved.hold_until_ms.is_some() || hub.movement.moves_held(),
        });
        if let Some(until) = saved.hold_until_ms {
            result["hold_until_ms"] = json!(until);
        }
        crate::encode_result(result)
    }

    pub(super) fn hub_move_clock_ms(&self, store: &RegistryStore) -> Result<i64, RegistryError> {
        self.health.hub.movement.clock_ms(store, (self.clock)())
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
}
