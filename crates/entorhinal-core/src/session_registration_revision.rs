use crate::{agent::AgentMutationError, session_refusal, AgentSession, SessionRegistration};
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::{json, Value};

// Rows created without an allocated revision still count as registered.
// A new registration must not reuse this token.
pub(crate) const LEGACY_REVISION: i64 = 1;

pub(crate) fn served_revision(stored: i64) -> i64 {
    stored.max(LEGACY_REVISION)
}

pub(crate) const SESSION_LIST_COLUMNS: &str = "runner, session_id, harness, ref_kind, ref,
    NULLIF(project_root,''), registered_at_ms, ended_at_ms,
    COALESCE((SELECT network FROM session_network AS history
              WHERE history.ref_kind=session_binding.ref_kind AND history.ref=session_binding.ref
              ORDER BY since_ms DESC LIMIT 1), 'unknown'), held_on, role, registration_revision";

/// Select the newest head binding before applying any visibility filters. The
/// column or parameter identifying the Fonso is supplied by the calling SQL.
pub(crate) fn newest_head_row(agent_id: &str) -> String {
    format!(
        "SELECT rowid FROM session_binding WHERE agent_id={agent_id} AND role='head'
         ORDER BY registration_revision DESC, registered_at_ms DESC, ref_kind, ref LIMIT 1"
    )
}

/// Refuse a caller that hasn't seen the newest registration.
///
/// Every chat of a Fonso has a reference of its own, so a caller whose
/// database went back in time still knows its old chat's row correctly. A head
/// registration is therefore compared with the newest head row of the Fonso,
/// ended ones included. A delegated session is only compared with the row of
/// the requested reference, because a Fonso has many of them at once.
pub(crate) fn require_current(
    tx: &Transaction<'_>,
    request: &SessionRegistration<'_>,
    role: &str,
    expected: i64,
) -> Result<(), AgentMutationError> {
    let found = if role == "head" {
        tx.query_row(
            &format!(
                "SELECT {SESSION_LIST_COLUMNS} FROM session_binding WHERE rowid=({})",
                newest_head_row("?1")
            ),
            params![request.agent_id],
            AgentSession::from_row,
        )
    } else {
        tx.query_row(
            &format!(
                "SELECT {SESSION_LIST_COLUMNS} FROM session_binding WHERE ref_kind=?1 AND ref=?2"
            ),
            params![request.ref_kind, request.session_ref],
            AgentSession::from_row,
        )
    }
    .optional()?;
    let revision = found.as_ref().map_or(0, |row| row.registration_revision);
    if expected == revision {
        return Ok(());
    }
    let current = found.map_or(Value::Null, |row| {
        let mut current = json!(row);
        current["registration_revision"] = json!(revision);
        current
    });
    Err(session_refusal(
        "registration_changed",
        "A newer session of this Fonso was registered since.",
        Some(json!({"current": current})),
    ))
}
