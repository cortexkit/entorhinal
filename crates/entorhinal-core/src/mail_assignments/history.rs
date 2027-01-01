use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use crate::{RegistryError, RegistryStore};

pub(crate) const V86_MAIL_HISTORY_OUTBOX: &str = "
CREATE TABLE mail_history_outbox (
    seq INTEGER PRIMARY KEY,
    id TEXT NOT NULL,
    kind TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    report TEXT NOT NULL,
    UNIQUE(id, kind)
);
";

const MAX_PRESSES: i64 = 200;
const KEEP_MS: i64 = 30 * 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Press {
    Assign,
    MoveIn,
    Widen,
    MoveOut,
    Remove,
}

impl Press {
    pub fn given(self) -> bool {
        matches!(self, Self::Assign | Self::MoveIn | Self::Widen)
    }

    fn kind(self) -> &'static str {
        if self.given() {
            "given"
        } else {
            "removed"
        }
    }
}

/// Only opaque ids and a count travel to history. Addresses and rules have no
/// fields here, and never enter the outbox or a local hub continuation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Report {
    pub id: String,
    pub at_ms: i64,
    pub press: Press,
    pub agent_id: String,
    pub assignment_id: String,
    pub address_count: i64,
    pub device: Option<String>,
    pub verified: bool,
}

pub(crate) fn enqueue(conn: &Connection, reports: &[Report]) -> rusqlite::Result<()> {
    let Some(last) = reports.last() else {
        return Ok(());
    };
    for report in reports {
        conn.execute(
            "INSERT INTO mail_history_outbox (id,kind,created_at_ms,report) VALUES (?1,?2,?3,?4)
             ON CONFLICT(id,kind) DO NOTHING",
            params![
                report.id,
                report.press.kind(),
                report.at_ms,
                serde_json::to_string(report).map_err(crate::shared_entry::decode_error)?
            ],
        )?;
    }
    prune_expired(conn, last.at_ms)?;
    conn.execute(
        "DELETE FROM mail_history_outbox WHERE id NOT IN (
            SELECT id FROM mail_history_outbox GROUP BY id ORDER BY max(seq) DESC LIMIT ?1
         )",
        [MAX_PRESSES],
    )?;
    Ok(())
}

fn prune_expired(conn: &Connection, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM mail_history_outbox WHERE created_at_ms <= ?1",
        [now.saturating_sub(KEEP_MS)],
    )?;
    Ok(())
}

// Retirement removes these rows with an agent-table trigger. Take the count
// and an opaque row id before that trigger runs, in the same transaction.
pub(crate) fn retire(conn: &Connection, agent_id: &str, now: i64) -> rusqlite::Result<()> {
    let (first, count): (Option<String>, i64) = conn.query_row(
        "SELECT min(assignment_id), count(*) FROM mail_assignment WHERE agent_id=?1",
        [agent_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if let Some(assignment_id) = first {
        enqueue(
            conn,
            &[Report {
                id: format!("retire-{assignment_id}"),
                at_ms: now,
                press: Press::Remove,
                agent_id: agent_id.into(),
                assignment_id,
                address_count: count,
                device: None,
                verified: true,
            }],
        )?;
    }
    Ok(())
}

impl RegistryStore {
    pub fn pending_mail_history(&self, now: i64) -> Result<Vec<Report>, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                prune_expired(tx, now)?;
                let mut rows = tx.prepare("SELECT report FROM mail_history_outbox ORDER BY seq")?;
                let reports = rows
                    .query_map([], |r| {
                        serde_json::from_str(&r.get::<_, String>(0)?)
                            .map_err(crate::shared_entry::decode_error)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(reports)
            })
            .map_err(RegistryError::Store)
    }

    pub fn finish_mail_history(&self, reports: &[Report]) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                for report in reports {
                    tx.execute(
                        "DELETE FROM mail_history_outbox WHERE id=?1 AND kind=?2",
                        params![report.id, report.press.kind()],
                    )?;
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }
}
