//! Stable fields of the current-chat list, read in one SQLite snapshot.

use std::sync::{Arc, Mutex};

use serde::Serialize;

use crate::{
    agent::AgentMutationError,
    claim_cache::{agent_where_in, AgentWhereSource},
    session_registration_revision::{newest_head_row, served_revision},
    RegistryStore,
};

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct CurrentSession {
    pub agent_id: String,
    pub harness: String,
    pub runner: Option<String>,
    pub session: String,
    pub ref_kind: String,
    #[serde(rename = "ref")]
    pub session_ref: String,
    pub project_root: Option<String>,
    pub registered_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub registration_revision: i64,
}

type Listener = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct Notifications(Arc<Mutex<Option<Listener>>>);

impl RegistryStore {
    /// Install a nonblocking invalidator for the fleet list, separate from the
    /// consumers of per-agent session deltas and whereabouts notices.
    pub fn set_current_sessions_listener(&self, listener: Listener) {
        *self.session_notifications.current.0.lock().unwrap() = Some(listener);
    }

    pub(crate) fn notify_current_sessions(&self) {
        let listener = self.session_notifications.current.0.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    pub fn current_sessions(
        &self,
        source: &AgentWhereSource<'_>,
    ) -> Result<Vec<CurrentSession>, AgentMutationError> {
        let foreign = self.is_foreign();
        self.read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT a.agent_id, s.harness, s.runner, s.session_id, s.ref_kind, s.ref,
                        NULLIF(s.project_root,''), s.registered_at_ms, s.ended_at_ms,
                        s.registration_revision
                   FROM agent a JOIN session_binding s ON s.rowid=({})
                  WHERE a.terminal_reason IS NULL AND s.held_on IS NULL
                    AND s.harness IS NOT NULL AND s.session_id IS NOT NULL
                    -- Archives and restores are cuts, too; only moves show in `where`.
                    AND NOT EXISTS(SELECT 1 FROM agent_move m WHERE m.agent_id=a.agent_id
                        AND m.step NOT IN ('released','aborted','done','taken_over'))
                  ORDER BY a.agent_id",
                newest_head_row("a.agent_id"),
            ))?;
            let candidates = statement.query_map([], |row| {
                Ok(CurrentSession {
                    agent_id: row.get(0)?,
                    harness: row.get(1)?,
                    runner: row.get(2)?,
                    session: row.get(3)?,
                    ref_kind: row.get(4)?,
                    session_ref: row.get(5)?,
                    project_root: row.get(6)?,
                    registered_at_ms: row.get(7)?,
                    ended_at_ms: row.get(8)?,
                    registration_revision: served_revision(row.get(9)?),
                })
            })?;
            let mut sessions = Vec::new();
            for candidate in candidates {
                let row = candidate?;
                match agent_where_in(conn, &row.agent_id, foreign, *source) {
                    Ok(place)
                        if place.known
                            && place.moving.is_none()
                            && (place.status == "held_here"
                                || (place.status == "unclaimed"
                                    && place.epoch == 0
                                    // A held, unverified revision can make a cache
                                    // row exist without a last verified location.
                                    && (!place.stale || place.read_at_ms.is_some()))) =>
                    {
                        sessions.push(row);
                    }
                    Ok(_) => {}
                    Err(error) if error.code == "claim_integrity_failed" => {}
                    Err(error) => return Ok(Err(error)),
                }
            }
            Ok(Ok(sessions))
        })?
    }
}

#[cfg(test)]
#[path = "current_sessions_tests.rs"]
mod tests;
