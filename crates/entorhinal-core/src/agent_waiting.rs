//! Receiver-local notes for participant streams already carried by a move.

use std::sync::{Arc, Mutex};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::{move_record::MoveRef, RegistryError, RegistryStore};

pub(crate) const V64_AGENT_WAITING: &str = "
CREATE TABLE agent_waiting (
    agent_id TEXT NOT NULL,
    module TEXT NOT NULL CHECK(module <> 'entorhinal'),
    cut_id TEXT NOT NULL,
    since_ms INTEGER NOT NULL,
    streams_json TEXT NOT NULL,
    PRIMARY KEY (agent_id, module)
);
CREATE TABLE agent_waiting_marker (
    id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL
);
INSERT INTO agent_waiting_marker VALUES(1,0);
CREATE TRIGGER agent_waiting_added AFTER INSERT ON agent_waiting BEGIN
    UPDATE agent_waiting_marker SET revision=revision+1 WHERE id=1;
END;
CREATE TRIGGER agent_waiting_removed AFTER DELETE ON agent_waiting BEGIN
    UPDATE agent_waiting_marker SET revision=revision+1 WHERE id=1;
END;
";

pub(crate) const V65_AGENT_WAITING_REASONS: &str = "
ALTER TABLE agent_waiting ADD COLUMN reason TEXT NOT NULL DEFAULT 'not_installed'
    CHECK(reason IN ('not_installed', 'format_unreadable', 'import_failed'));
ALTER TABLE agent_waiting ADD COLUMN refusal_code TEXT;
ALTER TABLE agent_waiting ADD COLUMN refusal_message TEXT
    CHECK((reason = 'import_failed' AND refusal_code IS NOT NULL)
       OR (reason <> 'import_failed' AND refusal_code IS NULL AND refusal_message IS NULL));
CREATE TRIGGER agent_waiting_reason_changed
AFTER UPDATE OF reason, refusal_code, refusal_message ON agent_waiting
WHEN OLD.reason IS NOT NEW.reason OR OLD.refusal_code IS NOT NEW.refusal_code
    OR OLD.refusal_message IS NOT NEW.refusal_message
BEGIN
    UPDATE agent_waiting_marker SET revision=revision+1 WHERE id=1;
END;
";

/// The refs each waiting module's import and activate name, and whether a late
/// import holds the Fonso's move slot. `importing` survives a restart, so a
/// move or archive admitted after a crash still waits for the import to settle.
pub(crate) const V68_AGENT_WAITING_IMPORT: &str = "
ALTER TABLE agent_waiting ADD COLUMN refs_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE agent_waiting ADD COLUMN importing INTEGER NOT NULL DEFAULT 0
    CHECK(importing IN (0,1));
";
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedStream {
    #[serde(rename = "sessionRef")]
    pub session_ref: String,
    pub floor: u64,
    pub end: u64,
    pub digest: String,
}

pub struct WaitingModule {
    pub module: String,
    pub streams: Vec<CarriedStream>,
    /// The move refs this module's import and activate name.
    pub refs: Vec<MoveRef>,
}

/// One waiting row as the move driver reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingRow {
    pub agent_id: String,
    pub module: String,
    pub cut_id: String,
    pub since_ms: i64,
    pub streams: Vec<CarriedStream>,
    pub refs: Vec<MoveRef>,
    pub reason: WaitingReason,
    /// A late import holds the Fonso's move slot.
    pub importing: bool,
    /// The Fonso was retired, so the row's streams are to be discarded.
    pub retired: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitingModuleStatus {
    pub module: String,
    pub since_ms: i64,
    #[serde(flatten)]
    pub reason: WaitingReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum WaitingReason {
    NotInstalled,
    FormatUnreadable,
    ImportFailed { detail: WaitingRefusal },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WaitingRefusal {
    pub code: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct WaitingSince {
    pub since_ms: i64,
    pub cut_id: String,
}

type Listener = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct Notifications(Arc<Mutex<Option<Listener>>>);

pub(crate) fn insert_waiting_modules(
    tx: &Transaction<'_>,
    agent_id: &str,
    cut_id: &str,
    since_ms: i64,
    waiting: &[WaitingModule],
) -> rusqlite::Result<()> {
    for row in waiting {
        let streams = serde_json::to_string(&row.streams)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let refs = serde_json::to_string(&row.refs)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        tx.execute(
            "INSERT INTO agent_waiting(agent_id,module,cut_id,since_ms,streams_json,refs_json)
             VALUES(?1,?2,?3,?4,?5,?6)",
            params![agent_id, row.module, cut_id, since_ms, streams, refs],
        )?;
    }
    Ok(())
}

pub(crate) fn waiting_modules(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Vec<WaitingModuleStatus>> {
    let mut statement = conn.prepare_cached(
        "SELECT module,since_ms,reason,refusal_code,refusal_message
         FROM agent_waiting WHERE agent_id=?1 ORDER BY module",
    )?;
    let rows = statement.query_map([agent_id], |row| {
        let reason = decode_reason(row.get(2)?, row.get(3)?, row.get(4)?)?;
        Ok(WaitingModuleStatus {
            module: row.get(0)?,
            since_ms: row.get(1)?,
            reason,
        })
    })?;
    rows.collect()
}

fn decode_reason(
    reason: String,
    code: Option<String>,
    message: Option<String>,
) -> rusqlite::Result<WaitingReason> {
    Ok(match reason.as_str() {
        "not_installed" => WaitingReason::NotInstalled,
        "format_unreadable" => WaitingReason::FormatUnreadable,
        "import_failed" => WaitingReason::ImportFailed {
            detail: WaitingRefusal {
                code: code.ok_or(rusqlite::Error::InvalidQuery)?,
                message,
            },
        },
        _ => return Err(rusqlite::Error::InvalidQuery),
    })
}

fn reason_columns(reason: &WaitingReason) -> (&'static str, Option<&str>, Option<&str>) {
    match reason {
        WaitingReason::NotInstalled => ("not_installed", None, None),
        WaitingReason::FormatUnreadable => ("format_unreadable", None, None),
        WaitingReason::ImportFailed { detail } => (
            "import_failed",
            Some(detail.code.as_str()),
            detail.message.as_deref(),
        ),
    }
}

fn decode_json<T: serde::de::DeserializeOwned>(index: usize, text: String) -> rusqlite::Result<T> {
    serde_json::from_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn marker(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT revision FROM agent_waiting_marker WHERE id=1",
        [],
        |row| row.get(0),
    )
}

/// The module whose late import holds this Fonso's move slot, if any.
pub(crate) fn importing_module(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT module FROM agent_waiting WHERE agent_id=?1 AND importing=1 ORDER BY module LIMIT 1",
        [agent_id],
        |row| row.get(0),
    )
    .optional()
}

/// Every module with data waiting here for this Fonso, sorted.
pub(crate) fn waiting_module_names(
    conn: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut statement =
        conn.prepare_cached("SELECT module FROM agent_waiting WHERE agent_id=?1 ORDER BY module")?;
    let rows = statement.query_map([agent_id], |row| row.get(0))?;
    rows.collect()
}

fn waiting_rows(conn: &Connection, agent_id: Option<&str>) -> rusqlite::Result<Vec<WaitingRow>> {
    let mut statement = conn.prepare_cached(
        "SELECT w.agent_id,w.module,w.cut_id,w.since_ms,w.streams_json,w.refs_json,
                w.reason,w.refusal_code,w.refusal_message,w.importing,
                EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=w.agent_id AND a.terminal_reason='retired')
         FROM agent_waiting w WHERE ?1 IS NULL OR w.agent_id=?1
         ORDER BY w.agent_id,w.module",
    )?;
    let rows = statement.query_map([agent_id], |row| {
        Ok(WaitingRow {
            agent_id: row.get(0)?,
            module: row.get(1)?,
            cut_id: row.get(2)?,
            since_ms: row.get(3)?,
            streams: decode_json(4, row.get(4)?)?,
            refs: decode_json(5, row.get(5)?)?,
            reason: decode_reason(row.get(6)?, row.get(7)?, row.get(8)?)?,
            importing: row.get(9)?,
            retired: row.get(10)?,
        })
    })?;
    rows.collect()
}

impl RegistryStore {
    /// Every waiting row on this computer, for the move driver.
    pub fn list_agent_waiting(&self) -> Result<Vec<WaitingRow>, RegistryError> {
        self.read(|conn| waiting_rows(conn, None))
    }

    /// One Fonso's waiting rows, sorted by module.
    pub fn agent_waiting_rows(&self, agent_id: &str) -> Result<Vec<WaitingRow>, RegistryError> {
        self.read(|conn| waiting_rows(conn, Some(agent_id)))
    }

    /// Take the Fonso's move slot for a late import of this row. Refuses
    /// (returns false) while a move, archive or restore of the Fonso is open,
    /// once the row names a different cut or is gone, and for a Fonso that is
    /// no longer live here. Move and archive admission refuse while the slot is
    /// held, so an import never runs beside a later move of the same Fonso.
    pub fn claim_late_import(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
    ) -> Result<bool, RegistryError> {
        self.with_where_move_changes(|tx| {
            let blocked: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_move WHERE agent_id=?1
                     AND step NOT IN ('released','aborted','done','taken_over'))
                 OR NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1
                     AND terminal_reason IS NULL)",
                [agent_id],
                |row| row.get(0),
            )?;
            if blocked {
                return Ok(false);
            }
            Ok(tx.execute(
                "UPDATE agent_waiting SET importing=1
                 WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                [agent_id, module, cut_id],
            )? == 1)
        })
        .map_err(RegistryError::Store)
    }

    /// Settle a late import: `None` deletes the row after `activate`
    /// succeeded; a reason keeps it waiting with that reason. Either way the
    /// move slot is free again. Returns whether the row changed.
    pub fn finish_late_import(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
        outcome: Option<WaitingReason>,
    ) -> Result<bool, RegistryError> {
        let changed = self
            .with_where_move_changes(|tx| {
                let before = marker(tx)?;
                match &outcome {
                    None => {
                        tx.execute(
                            "DELETE FROM agent_waiting WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                            [agent_id, module, cut_id],
                        )?;
                    }
                    Some(reason) => {
                        let (reason, code, message) = reason_columns(reason);
                        tx.execute(
                            "UPDATE agent_waiting SET importing=0, reason=?4, refusal_code=?5,
                                 refusal_message=?6
                             WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                            params![agent_id, module, cut_id, reason, code, message],
                        )?;
                    }
                }
                Ok(marker(tx)? != before)
            })
            .map_err(RegistryError::Store)?;
        if changed {
            self.notify_waiting_change();
        }
        Ok(changed)
    }

    /// Free the move slot after a late import that may be retried as it is,
    /// without changing the row's reason.
    pub fn release_late_import(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
    ) -> Result<(), RegistryError> {
        self.with_where_move_changes(|tx| {
            tx.execute(
                "UPDATE agent_waiting SET importing=0
                 WHERE agent_id=?1 AND module=?2 AND cut_id=?3 AND importing=1",
                [agent_id, module, cut_id],
            )
        })
        .map_err(RegistryError::Store)?;
        Ok(())
    }

    /// Forget one stream of a retired Fonso's row once Backup and Restore
    /// has discarded it, deleting the row with its last stream. The row keeps
    /// every stream not yet discarded, so a restart resumes where this left off.
    /// Returns whether the row is gone.
    pub fn discarded_waiting_stream(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
        session_ref: &str,
    ) -> Result<bool, RegistryError> {
        let removed = self
            .with_where_move_changes(|tx| {
                let Some(streams) = tx
                    .query_row(
                        "SELECT streams_json FROM agent_waiting
                         WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                        [agent_id, module, cut_id],
                        |row| decode_json::<Vec<CarriedStream>>(0, row.get(0)?),
                    )
                    .optional()?
                else {
                    return Ok(false);
                };
                let left: Vec<_> = streams
                    .into_iter()
                    .filter(|stream| stream.session_ref != session_ref)
                    .collect();
                if left.is_empty() {
                    tx.execute(
                        "DELETE FROM agent_waiting WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                        [agent_id, module, cut_id],
                    )?;
                    return Ok(true);
                }
                let left = serde_json::to_string(&left)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                tx.execute(
                    "UPDATE agent_waiting SET streams_json=?4
                     WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                    params![agent_id, module, cut_id, left],
                )?;
                Ok(false)
            })
            .map_err(RegistryError::Store)?;
        if removed {
            self.notify_waiting_change();
        }
        Ok(removed)
    }

    /// Delete a retired Fonso's row that has no streams left to discard.
    pub fn remove_empty_waiting(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
    ) -> Result<bool, RegistryError> {
        let removed = self
            .with_where_move_changes(|tx| {
                tx.execute(
                    "DELETE FROM agent_waiting WHERE agent_id=?1 AND module=?2 AND cut_id=?3
                         AND streams_json='[]'",
                    [agent_id, module, cut_id],
                )
            })
            .map_err(RegistryError::Store)?
            != 0;
        if removed {
            self.notify_waiting_change();
        }
        Ok(removed)
    }
    /// Read the committed row without locking out moves or database writes.
    pub fn agent_waiting_for(
        &self,
        agent_id: &str,
        module: &str,
    ) -> Result<Option<WaitingSince>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT since_ms,cut_id FROM agent_waiting WHERE agent_id=?1 AND module=?2",
                [agent_id, module],
                |row| {
                    Ok(WaitingSince {
                        since_ms: row.get(0)?,
                        cut_id: row.get(1)?,
                    })
                },
            )
            .optional()
        })
    }

    /// Update only the named cut's waiting row, preserving its original timestamp.
    pub fn set_agent_waiting_reason(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
        reason: WaitingReason,
    ) -> Result<bool, RegistryError> {
        let (reason, code, message) = match &reason {
            WaitingReason::NotInstalled => ("not_installed", None, None),
            WaitingReason::FormatUnreadable => ("format_unreadable", None, None),
            WaitingReason::ImportFailed { detail } => (
                "import_failed",
                Some(detail.code.as_str()),
                detail.message.as_deref(),
            ),
        };
        let changed = self
            .with_where_move_changes(|tx| {
                tx.execute(
                    "UPDATE agent_waiting SET reason=?4, refusal_code=?5, refusal_message=?6
                     WHERE agent_id=?1 AND module=?2 AND cut_id=?3
                       AND (reason IS NOT ?4 OR refusal_code IS NOT ?5 OR refusal_message IS NOT ?6)",
                    params![agent_id, module, cut_id, reason, code, message],
                )
            })
            .map_err(RegistryError::Store)?
            != 0;
        if changed {
            self.notify_waiting_change();
        }
        Ok(changed)
    }

    /// Clear a module's note for this cut, never a row for a different cut.
    pub fn remove_agent_waiting(
        &self,
        agent_id: &str,
        module: &str,
        cut_id: &str,
    ) -> Result<bool, RegistryError> {
        let removed = self
            .with_where_move_changes(|tx| {
                tx.execute(
                    "DELETE FROM agent_waiting WHERE agent_id=?1 AND module=?2 AND cut_id=?3",
                    [agent_id, module, cut_id],
                )
            })
            .map_err(RegistryError::Store)?
            != 0;
        if removed {
            self.notify_waiting_change();
        }
        Ok(removed)
    }

    pub fn agent_waiting_revision(&self) -> Result<i64, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT revision FROM agent_waiting_marker WHERE id=1",
                [],
                |row| row.get(0),
            )
        })
    }

    /// Install the change publisher's wakeup, called only after the commit.
    pub fn set_waiting_change_listener(&self, listener: Listener) {
        *self.waiting_notifications.0.lock().unwrap() = Some(listener);
    }

    pub(crate) fn notify_waiting_change(&self) {
        let listener = self.waiting_notifications.0.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener();
        }
    }
}
