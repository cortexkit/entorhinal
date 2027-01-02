//! Machine-local state for a removal from the account.

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::json;

use crate::computer_replacement::{read_fence, ComputerFence};
use crate::{RegistryError, RegistryStore};

pub(crate) const V90_COMPUTER_REMOVAL: &str = "
CREATE TABLE computer_removal (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    at_ms INTEGER NOT NULL,
    in_force INTEGER NOT NULL CHECK (in_force IN (0, 1)),
    confirmed_at_ms INTEGER,
    confirmed_request_key TEXT,
    local_box TEXT
);";

pub const REST_REASON: &str = "removed_from_account";
pub const REST_MESSAGE: &str = "This computer was removed from your account, so its Fonsos may work on another computer now. They rest here.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovedBy {
    OtherDevice,
    ThisComputer,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemovalObservation {
    InAccount,
    AccountUnknown,
    Removed {
        at_ms: i64,
        by: RemovedBy,
        box_id: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputerRemoval {
    pub at_ms: i64,
    in_force: bool,
    confirmed_at_ms: Option<i64>,
    confirmed_request_key: Option<String>,
    pub(crate) local_box: Option<String>,
}

impl ComputerRemoval {
    pub(crate) fn is_resting(&self) -> bool {
        self.in_force && self.confirmed_at_ms.is_none()
    }

    pub(crate) fn refusal(&self) -> RegistryError {
        RegistryError::Domain {
            code: "computer_removed".into(),
            message: REST_MESSAGE.into(),
            detail: Some(json!({"at_ms": self.at_ms})),
        }
    }
}

pub(crate) fn read_removal(conn: &Connection) -> rusqlite::Result<Option<ComputerRemoval>> {
    let result = conn
        .query_row(
            "SELECT at_ms,in_force,confirmed_at_ms,confirmed_request_key,local_box
         FROM computer_removal WHERE id=1",
            [],
            |row| {
                Ok(ComputerRemoval {
                    at_ms: row.get(0)?,
                    in_force: row.get(1)?,
                    confirmed_at_ms: row.get(2)?,
                    confirmed_request_key: row.get(3)?,
                    local_box: row.get(4)?,
                })
            },
        )
        .optional();
    // Historical migration fixtures also use current readers on pre-removal stores.
    #[cfg(test)]
    if matches!(&result, Err(rusqlite::Error::SqliteFailure(_, Some(message))) if message == "no such table: computer_removal")
    {
        return Ok(None);
    }
    result
}

fn write_removal(conn: &Connection, row: Option<&ComputerRemoval>) -> rusqlite::Result<()> {
    if let Some(row) = row {
        conn.execute(
            "INSERT INTO computer_removal (id,at_ms,in_force,confirmed_at_ms,confirmed_request_key,local_box)
             VALUES (1,?1,?2,?3,?4,?5) ON CONFLICT(id) DO UPDATE SET
                at_ms=excluded.at_ms,in_force=excluded.in_force,confirmed_at_ms=excluded.confirmed_at_ms,
                confirmed_request_key=excluded.confirmed_request_key,local_box=excluded.local_box",
            params![row.at_ms,row.in_force,row.confirmed_at_ms,row.confirmed_request_key,row.local_box],
        )?;
    } else {
        conn.execute("DELETE FROM computer_removal WHERE id=1", [])?;
    }
    Ok(())
}

fn next_row(
    stored: Option<ComputerRemoval>,
    observation: RemovalObservation,
    capable: bool,
) -> Option<ComputerRemoval> {
    let promote = |mut row: ComputerRemoval| {
        row.in_force |= capable;
        row
    };
    match observation {
        RemovalObservation::InAccount => None,
        RemovalObservation::AccountUnknown => stored.map(promote),
        RemovalObservation::Removed { at_ms, by, box_id } => {
            if stored.as_ref().is_some_and(|row| row.at_ms > at_ms) {
                return stored;
            }
            match by {
                RemovedBy::ThisComputer => None,
                // An older writer can strip `by` from the exact same notice.
                RemovedBy::Unknown => stored.filter(|row| row.at_ms == at_ms),
                RemovedBy::OtherDevice => {
                    let in_force =
                        capable || stored.as_ref().is_some_and(ComputerRemoval::is_resting);
                    if let Some(mut row) = stored.filter(|row| row.at_ms == at_ms) {
                        if box_id.is_some() {
                            row.local_box = box_id;
                        }
                        return Some(promote(row));
                    }
                    Some(ComputerRemoval {
                        at_ms,
                        in_force,
                        confirmed_at_ms: None,
                        confirmed_request_key: None,
                        local_box: box_id,
                    })
                }
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RestStatus {
    pub rest: Option<RestDetails>,
}

#[derive(Debug, Serialize)]
pub struct RestDetails {
    pub reason: &'static str,
    pub at_ms: i64,
    pub fonsos: usize,
}

fn not_resting() -> RegistryError {
    RegistryError::Domain {
        code: "not_resting".into(),
        message: "The Fonsos on this computer are not resting.".into(),
        detail: None,
    }
}

fn check_end(
    conn: &Connection,
    at_ms: i64,
    request_key: &str,
) -> rusqlite::Result<Result<Option<ComputerRemoval>, RegistryError>> {
    let Some(row) = read_removal(conn)? else {
        return Ok(Err(not_resting()));
    };
    if row.confirmed_request_key.as_deref() == Some(request_key) {
        if row.at_ms == at_ms {
            return Ok(Ok(None));
        }
        return Ok(Err(RegistryError::Domain {
            code: "request_key_reused".into(),
            message: "This request was already used for a different removal.".into(),
            detail: None,
        }));
    }
    if row.at_ms != at_ms {
        return Ok(Err(RegistryError::Domain {
            code: "rest_changed".into(),
            message: "The computer's removal changed. Check whether its Fonsos are resting and try again.".into(),
            detail: Some(json!({"at_ms": row.at_ms})),
        }));
    }
    Ok(match read_fence(conn)? {
        Some(ComputerFence::Removed(_)) => Ok(Some(row)),
        _ => Err(not_resting()),
    })
}

impl RegistryStore {
    pub fn removal_waits_for_capability(&self) -> bool {
        !self.is_foreign()
            && self
                .computer_notices
                .read()
                .expect("computer notices lock")
                .removal
                .as_ref()
                .is_some_and(|row| !row.in_force)
    }

    pub fn record_removal(
        &self,
        observation: RemovalObservation,
        capable: bool,
    ) -> Result<(), RegistryError> {
        let mut notices = self
            .computer_notices
            .write()
            .expect("computer notices lock");
        let (after, changed) = self
            .db
            .with_conn_fenced(|tx| {
                let before = read_removal(tx)?;
                let after = next_row(before.clone(), observation, capable);
                let changed = before != after;
                if changed {
                    write_removal(tx, after.as_ref())?;
                }
                Ok((after, changed))
            })
            .map_err(RegistryError::Store)?;
        notices.removal = after;
        drop(notices);
        if changed {
            self.notify_current_sessions();
        }
        Ok(())
    }

    pub fn rest_status(&self) -> Result<RestStatus, RegistryError> {
        if self.is_foreign() {
            return Ok(RestStatus { rest: None });
        }
        self.read(|conn| {
            let rest = match read_fence(conn)? {
                Some(ComputerFence::Removed(row)) => Some(RestDetails {
                    reason: REST_REASON,
                    at_ms: row.at_ms,
                    fonsos: crate::claim_cache::count_resting_fonsos(conn, &row)?,
                }),
                _ => None,
            };
            Ok(RestStatus { rest })
        })
    }

    /// `None` means the same request already succeeded; otherwise return the
    /// number of living Fonsos to name in the operator's question.
    pub fn plan_end_rest(
        &self,
        at_ms: i64,
        request_key: &str,
    ) -> Result<Option<usize>, RegistryError> {
        self.read(|conn| {
            Ok(match check_end(conn, at_ms, request_key)? {
                Ok(Some(row)) => Ok(Some(crate::claim_cache::count_resting_fonsos(conn, &row)?)),
                Ok(None) => Ok(None),
                Err(error) => Err(error),
            })
        })?
    }

    pub fn end_rest(&self, at_ms: i64, key: &str, now: i64) -> Result<bool, RegistryError> {
        let mut notices = self
            .computer_notices
            .write()
            .expect("computer notices lock");
        let ended = self
            .db
            .with_conn_fenced(|tx| {
                let mut row = match check_end(tx, at_ms, key)? {
                    Ok(Some(row)) => row,
                    Ok(None) => return Ok(Ok::<_, RegistryError>(None)),
                    Err(error) => return Ok(Err(error)),
                };
                row.confirmed_at_ms = Some(now);
                row.confirmed_request_key = Some(key.to_owned());
                write_removal(tx, Some(&row))?;
                Ok(Ok(Some(row)))
            })
            .map_err(RegistryError::Store)??;
        if let Some(row) = ended {
            notices.removal = Some(row);
            drop(notices);
            self.notify_current_sessions();
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_rest_relearns_old_removal_after_opening_the_pre_update_store() {
        let f = crate::mutations::tests::Fixture::new("rest-migrate-descriptor");
        let mut old_descriptor = f.store.descriptor.as_ref().clone();
        let prior = &crate::MIGRATIONS[..crate::MIGRATIONS.len() - 1];
        // Build the pre-update file separately; an undo puts that file back,
        // not an older binary in front of a store from a newer migration.
        let pre_update = f.store.store_folder().join("pre-update").join("store.db");
        old_descriptor.module_id.push_str("-pre-update");
        old_descriptor.backend = cortexkit_store::StorageBackend::Sqlite {
            path: pre_update.to_string_lossy().into_owned(),
        };
        let old = RegistryStore::open_with_migrations(&old_descriptor, prior).unwrap();
        assert!(!old
            .read(|conn| conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='computer_removal')",
                [],
                |row| row.get::<_, bool>(0)
            ))
            .unwrap());
        drop(old);
        let updated = RegistryStore::open(&old_descriptor).unwrap();
        assert!(updated.fence().is_none());
        updated
            .record_removal(
                RemovalObservation::Removed {
                    at_ms: 10,
                    by: RemovedBy::OtherDevice,
                    box_id: None,
                },
                true,
            )
            .unwrap();
        assert!(matches!(updated.fence(), Some(ComputerFence::Removed(row)) if row.at_ms == 10));
    }
}
