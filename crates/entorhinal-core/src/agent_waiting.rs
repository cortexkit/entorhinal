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

pub(crate) fn waiting_modules(conn: &Connection, agent_id: &str) -> rusqlite::Result<Vec<String>> {
    let mut statement =
        conn.prepare("SELECT module FROM agent_waiting WHERE agent_id=?1 ORDER BY module")?;
    let rows = statement.query_map([agent_id], |row| row.get(0))?;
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
