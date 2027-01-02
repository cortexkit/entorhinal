//! Durable reservations and receipts for returning to an unapplied join's origin.

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{hub_move, mutations::domain, RegistryError, RegistryStore};

mod review;
use review::candidate;
pub use review::SelectedHub;
pub(crate) use review::V84_HUB_LEAVE_REVIEW;

#[cfg(test)]
mod tests;

pub(crate) const V80_HUB_LEAVE: &str = "
ALTER TABLE pending_join ADD COLUMN join_id TEXT;
ALTER TABLE hub_move_admission ADD COLUMN target TEXT NOT NULL DEFAULT '';
ALTER TABLE hub_move_admission ADD COLUMN persistent INTEGER NOT NULL DEFAULT 0;
ALTER TABLE identity_log_state ADD COLUMN hub_move_persistent INTEGER NOT NULL DEFAULT 0;
CREATE TABLE hub_move_receipt (
    request_key TEXT PRIMARY KEY NOT NULL,
    committed INTEGER NOT NULL CHECK(committed IN (0,1)),
    target_hub_id TEXT
);
CREATE TABLE hub_move_committed_hold (
    id INTEGER PRIMARY KEY CHECK(id=1),
    request_key TEXT NOT NULL REFERENCES hub_move_receipt(request_key)
);
CREATE TABLE hub_leave_reservation (
    id INTEGER PRIMARY KEY CHECK(id=1),
    request_key TEXT NOT NULL,
    reservation_id TEXT NOT NULL,
    join_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    installed_hub_id TEXT NOT NULL,
    fleet_id TEXT NOT NULL
);
CREATE TABLE hub_leave_receipt (
    request_key TEXT PRIMARY KEY NOT NULL,
    reservation_id TEXT,
    join_id TEXT,
    hub_id TEXT,
    installed_hub_id TEXT,
    fleet_id TEXT
);";

pub fn new_id() -> Result<String, RegistryError> {
    let mut bytes = [0; 16];
    getrandom::getrandom(&mut bytes).map_err(|e| RegistryError::Database(e.to_string()))?;
    Ok(entorhinal_catalog::hex(&bytes))
}

pub(crate) fn needs_join_id(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pending_join WHERE step=0 AND join_id IS NULL)",
        [],
        |r| r.get(0),
    )
}

pub(crate) fn backfill_join_id(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    let body: Option<String> = tx
        .query_row(
            "SELECT json_array('hub-leave/v1',hub_id,fleet_id,old_fleet_id,plan)
         FROM pending_join WHERE step=0 AND join_id IS NULL",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(body) = body {
        let hash = entorhinal_catalog::sha256_hex(body);
        tx.execute(
            "UPDATE pending_join SET join_id=?1 WHERE step=0 AND join_id IS NULL",
            [&hash[..32]],
        )?;
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct JoinBinding {
    pub join_id: String,
    pub hub_id: String,
    pub installed_hub_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fleet_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaveCandidate {
    pub binding: JoinBinding,
    pub old_fleet: String,
    target_generation: u64,
    saved_join_id: Option<String>,
    parted_incident_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservedJoin {
    pub join_id: String,
    pub hub_id: String,
    pub fleet_id: String,
    pub old_fleet: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Reservation {
    pub request_key: String,
    pub reservation_id: String,
    pub binding: JoinBinding,
    pub target_generation: Option<u64>,
    saved_join_id: Option<String>,
    parted_incident_id: Option<String>,
}

pub enum Prepare {
    Replay(Reservation),
    CheckVault(LeaveCandidate),
}

pub(crate) fn reserved(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_leave_reservation)",
        [],
        |r| r.get(0),
    )
}

pub(crate) fn held() -> RegistryError {
    domain(
        "hub_move_held",
        "another hub move or leave holds the registry",
    )
}

pub(crate) fn not_cancellable() -> RegistryError {
    domain(
        "join_not_cancellable",
        "this join has started changing this computer's keys or registry; it can only finish",
    )
}

pub(crate) fn reused() -> RegistryError {
    domain(
        "request_key_reused",
        "the request key is already bound to another request or was aborted",
    )
}

pub(crate) fn no_join() -> RegistryError {
    domain("no_join_pending", "there is no hub join waiting for review")
}

pub(crate) fn own_list_candidate(
    conn: &Connection,
    own: Option<&str>,
    selected: &SelectedHub,
) -> rusqlite::Result<Result<LeaveCandidate, RegistryError>> {
    review::candidate_for(conn, own, selected, true)
}

pub(crate) fn changed() -> RegistryError {
    domain(
        "join_report_changed",
        "the join report changed; review it again",
    )
}

fn read_binding(row: &rusqlite::Row<'_>) -> rusqlite::Result<Reservation> {
    Ok(Reservation {
        request_key: row.get(0)?,
        reservation_id: row.get(1)?,
        binding: JoinBinding {
            join_id: row.get(2)?,
            hub_id: row.get(3)?,
            installed_hub_id: row.get(4)?,
            fleet_id: row.get(5)?,
        },
        target_generation: row
            .get::<_, Option<String>>(6)?
            .map(|s| s.parse())
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    6,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?,
        saved_join_id: row.get(7)?,
        parted_incident_id: row.get(8)?,
    })
}

fn reservation(conn: &Connection) -> rusqlite::Result<Option<Reservation>> {
    conn.query_row(
        "SELECT request_key,reservation_id,join_id,hub_id,installed_hub_id,fleet_id,target_generation,saved_join_id,parted_incident_id FROM hub_leave_reservation",
        [], read_binding,
    ).optional()
}

// An existing receipt without a reservation id records that the request was aborted.
fn receipt(conn: &Connection, key: &str) -> rusqlite::Result<Option<Option<Reservation>>> {
    conn.query_row(
        "SELECT request_key,reservation_id,join_id,hub_id,installed_hub_id,fleet_id,target_generation,saved_join_id,parted_incident_id FROM hub_leave_receipt WHERE request_key=?1",
        [key],
        |r| if r.get::<_, Option<String>>(1)?.is_some() { read_binding(r).map(Some) } else { Ok(None) },
    ).optional()
}

fn replay_prepare(
    conn: &Connection,
    key: &str,
    binding: &JoinBinding,
) -> rusqlite::Result<Result<Option<Reservation>, RegistryError>> {
    let existing = match receipt(conn, key)? {
        Some(None) => return Ok(Err(reused())),
        Some(Some(done)) => Some(done),
        None => reservation(conn)?,
    };
    if let Some(existing) = existing {
        return Ok(if existing.request_key != key {
            Err(held())
        } else if &existing.binding == binding {
            Ok(Some(existing))
        } else {
            Err(reused())
        });
    }
    Ok(Ok(None))
}

fn prepare_check(
    conn: &Connection,
    key: &str,
    binding: &JoinBinding,
    now: i64,
    own: Option<&str>,
    selected: &SelectedHub,
) -> rusqlite::Result<Result<Prepare, RegistryError>> {
    match replay_prepare(conn, key, binding)? {
        Ok(Some(reservation)) => return Ok(Ok(Prepare::Replay(reservation))),
        Ok(None) => (),
        Err(error) => return Ok(Err(error)),
    }
    if hub_move::admission_held(conn, now)? || crate::hub_own_start::held(conn)? {
        return Ok(Err(held()));
    }
    Ok(candidate(conn, own, selected)?
        .map_err(|error| match &error {
            RegistryError::Domain { code, .. }
                if matches!(code.as_str(), "no_join_pending" | "hub_not_ready") =>
            {
                changed()
            }
            _ => error,
        })
        .and_then(|current| {
            if &current.binding == binding {
                Ok(Prepare::CheckVault(current))
            } else {
                Err(changed())
            }
        }))
}

// None means a matching finalize has already committed.
fn finalizing(
    conn: &Connection,
    key: &str,
    id: &str,
) -> rusqlite::Result<Result<Option<Reservation>, RegistryError>> {
    if let Some(done) = receipt(conn, key)? {
        return Ok(if done.is_some_and(|done| done.reservation_id == id) {
            Ok(None)
        } else {
            Err(reused())
        });
    }
    Ok(match reservation(conn)? {
        Some(active) if active.request_key == key && active.reservation_id == id => {
            Ok(Some(active))
        }
        Some(_) => Err(reused()),
        None => Err(no_join()),
    })
}

impl RegistryStore {
    pub fn hub_leave_reserved(&self) -> Result<bool, RegistryError> {
        self.read(reserved)
    }

    pub fn hub_leave_prepare_replay(
        &self,
        key: &str,
        binding: &JoinBinding,
    ) -> Result<Option<Reservation>, RegistryError> {
        self.read(|conn| replay_prepare(conn, key, binding))?
    }

    pub fn hub_leave_preview(
        &self,
        now: i64,
        own: Option<&str>,
        selected: &SelectedHub,
    ) -> Result<LeaveCandidate, RegistryError> {
        self.read(|conn| {
            if reserved(conn)?
                || hub_move::admission_held(conn, now)?
                || crate::hub_own_start::held(conn)?
            {
                return Ok(Err(held()));
            }
            candidate(conn, own, selected)
        })?
    }

    pub fn hub_leave_own_preview(
        &self,
        now: i64,
        own: Option<&str>,
        selected: &SelectedHub,
    ) -> Result<LeaveCandidate, RegistryError> {
        self.read(|conn| {
            if reserved(conn)?
                || hub_move::admission_held(conn, now)?
                || crate::hub_own_start::held(conn)?
            {
                return Ok(Err(held()));
            }
            own_list_candidate(conn, own, selected)
        })?
    }

    pub fn own_start_join_fleet(
        &self,
        own: Option<&str>,
        selected: &SelectedHub,
        join_id: &str,
        observed: bool,
    ) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            if let Err(error) = crate::hub_own_start::check_admission(
                conn,
                own,
                Some(join_id),
                Some(selected),
                observed,
            )? {
                return Ok(Err(error));
            }
            Ok(
                own_list_candidate(conn, own, selected)?
                    .map(|candidate| candidate.binding.fleet_id),
            )
        })?
    }

    pub fn hub_leave_prepare_check(
        &self,
        key: &str,
        binding: &JoinBinding,
        now: i64,
        own: Option<&str>,
        selected: &SelectedHub,
    ) -> Result<Prepare, RegistryError> {
        self.read(|conn| prepare_check(conn, key, binding, now, own, selected))?
    }

    pub fn hub_leave_prepare(
        &self,
        key: &str,
        checked: &LeaveCandidate,
        now: i64,
        own: Option<&str>,
        selected: &SelectedHub,
    ) -> Result<Reservation, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let current = match prepare_check(tx, key, &checked.binding, now, own, selected)? {
                    Ok(Prepare::Replay(existing)) => return Ok(Ok(existing)),
                    Ok(Prepare::CheckVault(current)) if &current == checked => current,
                    Ok(_) => return Ok(Err(changed())),
                    Err(e) => return Ok(Err(e)),
                };
                let reservation_id = match new_id() {
                    Ok(id) => id,
                    Err(e) => return Ok(Err(e)),
                };
                let binding = current.binding;
                tx.execute(
                    "INSERT INTO hub_leave_reservation VALUES(1,?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![
                        key,
                        reservation_id,
                        binding.join_id,
                        binding.hub_id,
                        binding.installed_hub_id,
                        binding.fleet_id,
                        current.target_generation.to_string(),
                        current.saved_join_id,
                        current.parted_incident_id,
                    ],
                )?;
                Ok(Ok(Reservation {
                    request_key: key.to_owned(),
                    reservation_id,
                    binding,
                    target_generation: Some(current.target_generation),
                    saved_join_id: current.saved_join_id,
                    parted_incident_id: current.parted_incident_id,
                }))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn hub_leave_abort(&self, key: &str) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if matches!(receipt(tx, key)?, Some(Some(_))) {
                    return Ok(Err(not_cancellable()));
                }
                tx.execute(
                    "INSERT OR IGNORE INTO hub_leave_receipt(request_key) VALUES(?1)",
                    [key],
                )?;
                Ok(Ok(tx.execute(
                    "DELETE FROM hub_leave_reservation WHERE request_key=?1",
                    [key],
                )? == 1))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn hub_leave_finalize_check(
        &self,
        key: &str,
        id: &str,
    ) -> Result<Option<Reservation>, RegistryError> {
        self.read(|conn| finalizing(conn, key, id))?
    }

    pub fn hub_leave_finalize(&self, key: &str, id: &str) -> Result<bool, RegistryError> {
        self.with_reconcile_changes(|tx| {
            let active = match finalizing(tx, key, id)? {
                Ok(Some(active)) => active,
                Ok(None) => return Ok(Ok(false)),
                Err(e) => return Ok(Err(e)),
            };
            if hub_move::installed_id(tx)?.as_ref() != Some(&active.binding.installed_hub_id)
                || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pending_join WHERE step!=0 OR join_id IS NOT ?1)",
                    [if active.target_generation.is_none() {
                        Some(active.binding.join_id.as_str())
                    } else {
                        active.saved_join_id.as_deref()
                    }], |r| r.get::<_, bool>(0),
                )?
            {
                return Ok(Err(not_cancellable()));
            }
            if let Some(expected) = &active.parted_incident_id {
                let Some(open) = review::parted_at(tx, &active.binding.hub_id)? else {
                    return Ok(Err(not_cancellable()));
                };
                if open.incident_id != *expected {
                    return Ok(Err(not_cancellable()));
                }
                crate::hub_reconcile::end_fence(tx, &open)?;
            }
            tx.execute("DELETE FROM pending_join WHERE step=0", [])?;
            tx.execute(
                "INSERT INTO hub_leave_receipt SELECT request_key,reservation_id,join_id,hub_id,installed_hub_id,fleet_id,target_generation,saved_join_id,parted_incident_id
                 FROM hub_leave_reservation WHERE id=1",
                [],
            )?;
            tx.execute("DELETE FROM hub_leave_reservation WHERE id=1", [])?;
            hub_move::clear_committed_hold(tx)?;
            Ok(Ok(true))
        }).map_err(RegistryError::Store)?
    }
}
