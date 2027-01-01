use crate::{
    agent::AgentMutationError, session_refusal, AgentSession, SessionBinding, SessionRegistration,
};
use rusqlite::{params, Transaction};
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

pub(crate) fn require_current(
    tx: &Transaction<'_>,
    request: &SessionRegistration<'_>,
    binding: Option<&SessionBinding>,
    expected: i64,
) -> Result<(), AgentMutationError> {
    let revision = binding.map_or(0, |row| served_revision(row.registration_revision));
    if expected == revision {
        return Ok(());
    }
    let current = if binding.is_some() {
        let row = tx.query_row(
            &format!(
                "SELECT {SESSION_LIST_COLUMNS} FROM session_binding WHERE ref_kind=?1 AND ref=?2"
            ),
            params![request.ref_kind, request.session_ref],
            AgentSession::from_row,
        )?;
        let mut current = json!(row);
        current["registration_revision"] = json!(revision);
        current
    } else {
        Value::Null
    };
    Err(session_refusal(
        "registration_changed",
        "The session binding changed since it was read.",
        Some(json!({"current": current})),
    ))
}
