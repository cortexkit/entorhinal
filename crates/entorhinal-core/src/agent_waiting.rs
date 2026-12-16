//! Receiver-local notes for participant streams already carried by a move.

use std::sync::{Arc, Mutex};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::{RegistryError, RegistryStore};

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
        tx.execute(
            "INSERT INTO agent_waiting(agent_id,module,cut_id,since_ms,streams_json)
             VALUES(?1,?2,?3,?4,?5)",
            params![agent_id, row.module, cut_id, since_ms, streams],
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
        let reason = match row.get::<_, String>(2)?.as_str() {
            "not_installed" => WaitingReason::NotInstalled,
            "format_unreadable" => WaitingReason::FormatUnreadable,
            "import_failed" => WaitingReason::ImportFailed {
                detail: WaitingRefusal {
                    code: row.get(3)?,
                    message: row.get(4)?,
                },
            },
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(WaitingModuleStatus {
            module: row.get(0)?,
            since_ms: row.get(1)?,
            reason,
        })
    })?;
    rows.collect()
}

impl RegistryStore {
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
