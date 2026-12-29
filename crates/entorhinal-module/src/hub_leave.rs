//! Callosum reserves a standalone, unapplied join before switching the bus back.

use std::{sync::atomic::Ordering, time::Duration};

use entorhinal_core::hub_leave::{JoinBinding, Prepare, Reservation};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

use crate::{hub_join::JoinKeys, HandlerError, ProjectsHandler, RouteAdmission, RouteKey};

pub(super) const PREVIEW: &str = "hub.leave_preview";
pub(super) const PREPARE: &str = "hub.leave_prepare";
pub(super) const FINALIZE: &str = "hub.leave_finalize";
pub(super) const ABORT: &str = "hub.leave_abort";
pub(super) const METHODS: &[&str] = &[PREVIEW, PREPARE, FINALIZE, ABORT];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareRequest {
    request_key: String,
    join_id: String,
    hub_id: String,
    installed_hub_id: String,
    fleet_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AbortRequest {
    request_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinalizeRequest {
    request_key: String,
    reservation_id: String,
}

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if matches!(&admission.principal, Some(Principal::Reserved { module_id }) if module_id == "callosum")
        && admission.is_unscoped_local()
    {
        return Ok(());
    }
    Err(HandlerError::new(
        "caller_forbidden",
        "this hub operation requires a local reserved:callosum route",
    ))
}

pub(super) fn parse<T: DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params)
        .map_err(|_| HandlerError::new("invalid_request", "invalid hub request"))
}

pub(super) fn check_hex(value: &str, len: usize, field: &str) -> Result<(), HandlerError> {
    if entorhinal_catalog::is_hex(value, len) {
        return Ok(());
    }
    Err(HandlerError::new(
        "invalid_request",
        format!("{field} must be {len} lowercase hexadecimal digits"),
    ))
}

pub(super) fn held() -> HandlerError {
    HandlerError::new(
        "hub_move_held",
        "another hub move or leave holds the registry",
    )
}

fn not_ready() -> HandlerError {
    HandlerError::new("hub_not_ready", "the original hub is not ready yet; retry")
}

fn prepared(reservation: Reservation) -> Result<Vec<u8>, HandlerError> {
    crate::encode_result(
        json!({"reservation_id":reservation.reservation_id,"installed_hub_id":reservation.binding.installed_hub_id}),
    )
}

impl ProjectsHandler {
    pub(super) fn require_no_hub_leave(&self) -> Result<(), HandlerError> {
        if self.with_store(entorhinal_core::RegistryStore::hub_leave_reserved)? {
            return Err(held());
        }
        Ok(())
    }

    pub(super) fn hub_leave_preview(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = parse(params)?;
        let movement = &self.health.hub.movement;
        let candidate = self.with_store(|store| {
            // The bus watch can connect before the log reader loads the
            // installed hub from SQLite. A remote hub's fleet is still unknown
            // until the reader checks its first log entry.
            let seeding = movement.seeding()
                || match movement.connection().hub {
                    Some(hub) => store.installed_hub_id()?.is_some_and(|id| id != hub.id),
                    None => false,
                };
            store.hub_leave_preview(
                self.hub_move_clock_ms(store)?,
                self.health.origin.daemon_id(),
                movement.observed_join(),
                seeding,
            )
        })?;
        crate::encode_result(candidate.binding)
    }

    pub(super) async fn hub_leave(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(method, key)?;
        match method {
            PREVIEW => self.hub_leave_preview(params),
            PREPARE => self.prepare_hub_leave(parse(params)?, received).await,
            FINALIZE => self.finalize_hub_leave(parse(params)?, received).await,
            ABORT => {
                let request: AbortRequest = parse(params)?;
                check_hex(&request.request_key, 32, "request_key")?;
                let aborted = self
                    .move_sql(received, move |handler| {
                        handler.with_store(|store| store.hub_leave_abort(&request.request_key))
                    })
                    .await?;
                if aborted {
                    self.start_catch_up();
                    self.catch_up_wake.notify_one();
                }
                crate::encode_result(json!({}))
            }
            _ => unreachable!("only hub leave methods are dispatched here"),
        }
    }

    async fn prepare_hub_leave(
        &self,
        request: PrepareRequest,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        check_hex(&request.request_key, 32, "request_key")?;
        check_hex(&request.join_id, 32, "join_id")?;
        check_hex(&request.hub_id, 64, "hub_id")?;
        check_hex(&request.installed_hub_id, 64, "installed_hub_id")?;
        check_hex(&request.fleet_id, 32, "fleet_id")?;
        let binding = JoinBinding {
            join_id: request.join_id,
            hub_id: request.hub_id,
            installed_hub_id: request.installed_hub_id,
            fleet_id: request.fleet_id,
        };
        let movement = &self.health.hub.movement;
        let check = || {
            self.with_store(|store| {
                store.hub_leave_prepare_check(
                    &request.request_key,
                    &binding,
                    self.hub_move_clock_ms(store)?,
                    self.health.origin.daemon_id(),
                    movement.observed_join(),
                    movement.seeding(),
                )
            })
        };
        if let Prepare::Replay(reservation) = check()? {
            return prepared(reservation);
        }
        let deadline = Instant::now() + crate::catch_up::READ_DEADLINE;
        let _worker = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| not_ready())?;
        let mut fetch = timeout_at(deadline, movement.join_fetch.lock())
            .await
            .map_err(|_| not_ready())?;
        let checked = match check()? {
            Prepare::Replay(reservation) => return prepared(reservation),
            Prepare::CheckVault(checked) => checked,
        };
        let keys = movement.join_keys.ready().ok_or_else(not_ready)?;
        // The vault refuses to name an already named current fleet differently.
        // The vault can already have adopted the target fleet even if a crash
        // prevented SQLite from recording the adoption.
        timeout_at(deadline, keys.verify_current(&checked.old_fleet))
            .await
            .map_err(|_| not_ready())?
            .map_err(|error| {
                if error.code == "fleet_name_conflict" {
                    crate::hub_join::not_cancellable()
                } else {
                    error
                }
            })?;
        fetch.stop().await;
        let request_key = request.request_key;
        let reservation = self
            .move_sql(received, move |handler| {
                let movement = &handler.health.hub.movement;
                handler.with_store(|store| {
                    store.hub_leave_prepare(
                        &request_key,
                        &checked,
                        handler.hub_move_clock_ms(store)?,
                        handler.health.origin.daemon_id(),
                        movement.observed_join(),
                        movement.seeding(),
                    )
                })
            })
            .await?;
        prepared(reservation)
    }

    async fn finalize_hub_leave(
        &self,
        request: FinalizeRequest,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let key = request.request_key.as_str();
        let id = request.reservation_id.as_str();
        check_hex(key, 32, "request_key")?;
        check_hex(id, 32, "reservation_id")?;
        let check = || self.with_store(|store| store.hub_leave_finalize_check(key, id));
        let Some(reservation) = check()? else {
            return crate::encode_result(json!({}));
        };
        let movement = &self.health.hub.movement;
        let serving_origin = |connection: &crate::hub_move::ConnectionState| {
            !connection.moving
                && connection
                    .hub
                    .as_ref()
                    .is_some_and(|hub| hub.id == reservation.binding.installed_hub_id)
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        timeout_at(deadline, async {
            loop {
                let mut changed = std::pin::pin!(movement.changed().notified());
                changed.as_mut().enable();
                if serving_origin(&movement.connection()) {
                    break;
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| not_ready())?;
        let deadline = Instant::now() + crate::catch_up::READ_DEADLINE;
        let _worker = timeout_at(deadline, movement.join_worker.lock())
            .await
            .map_err(|_| not_ready())?;
        let mut fetch = timeout_at(deadline, movement.join_fetch.lock())
            .await
            .map_err(|_| not_ready())?;
        let Some(current) = check()? else {
            return crate::encode_result(json!({}));
        };
        if !serving_origin(&movement.connection()) {
            return Err(not_ready());
        }
        fetch.stop().await;
        let keys = movement.join_keys.ready().ok_or_else(not_ready)?;
        timeout_at(
            deadline,
            JoinKeys::drop(keys.as_ref(), &current.binding.fleet_id),
        )
        .await
        .map_err(|_| not_ready())?
        .map_err(|error| {
            if error.code == "fleet_is_current" {
                crate::hub_join::not_cancellable()
            } else {
                error
            }
        })?;
        let key_owned = key.to_owned();
        let id_owned = id.to_owned();
        let installed = current.binding.installed_hub_id.clone();
        let finalized = self
            .move_sql(received, move |handler| {
                handler.health.hub.movement.with_connection(|connection| {
                    if connection.moving
                        || !connection
                            .hub
                            .as_ref()
                            .is_some_and(|hub| hub.id == installed)
                    {
                        return Err(not_ready());
                    }
                    handler.with_store(|store| store.hub_leave_finalize(&key_owned, &id_owned))
                })
            })
            .await?;
        if finalized {
            movement.set_join_target(None)?;
            movement.join_applying.store(false, Ordering::Release);
            movement.join_changes.fetch_add(1, Ordering::Release);
            self.commits.notify_waiters();
            self.start_catch_up();
            self.catch_up_wake.notify_one();
        }
        crate::encode_result(json!({}))
    }
}
