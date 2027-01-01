//! Durable assignments and enforcement state for mail access.

pub mod history;
mod local;
mod operations;
mod rules;
mod snapshot;
mod snapshot_validation;

#[cfg(test)]
mod tests;

pub use local::*;
pub(crate) use local::{complete_landed_review, complete_review};
pub use operations::*;
pub use rules::*;
pub use snapshot::*;
pub(crate) use snapshot_validation::{
    validate_snapshot_projection, validate_snapshot_row, validate_supersede,
};

use serde_json::Value;

use crate::RegistryError;

pub const SHARED_OP: &str = "mail.assignments";
pub const MAX_ASSIGNMENTS: i64 = 32;

pub(crate) const TABLES: &[&str] = &[
    "mail_assignment",
    "mail_assignment_history",
    "mail_assignment_tombstone",
    "mail_restriction",
    "mail_computer_ack",
];

fn refusal(code: &str, message: impl Into<String>, detail: Option<Value>) -> RegistryError {
    RegistryError::Domain {
        code: code.into(),
        message: message.into(),
        detail,
    }
}

fn invalid(message: impl Into<String>) -> RegistryError {
    refusal("invalid_params", message, None)
}

pub fn not_restricted() -> RegistryError {
    refusal(
        "not_restricted",
        "This Fonso is not restricted to assigned mail",
        None,
    )
}

pub fn assignments_present(addresses: Vec<String>) -> RegistryError {
    refusal(
        "assignments_present",
        "Unassign every mail address before allowing all mail again",
        Some(serde_json::json!({"addresses": addresses})),
    )
}

fn serialize_revision<S: serde::Serializer>(revision: &i64, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(revision)
}

fn deserialize_revision<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    let revision = deserialize_unsigned_revision(d)?;
    if revision == 0 {
        return Err(serde::de::Error::custom("invalid revision"));
    }
    Ok(revision)
}

fn deserialize_unsigned_revision<'de, D: serde::Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    let text = <String as serde::Deserialize>::deserialize(d)?;
    text.parse::<i64>()
        .ok()
        .filter(|value| *value >= 0 && value.to_string() == text)
        .ok_or_else(|| serde::de::Error::custom("invalid revision"))
}

pub(crate) fn clear_local(tx: &rusqlite::Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "DELETE FROM mail_review;
         DELETE FROM mail_commit_receipt;
         DELETE FROM mail_history_outbox;
         DELETE FROM mail_local_provider_ack;",
    )
}

pub(crate) const V83_MAIL_ASSIGNMENTS: &str = "
CREATE TABLE mail_assignment (
    assignment_id TEXT PRIMARY KEY NOT NULL CHECK(length(assignment_id) = 32 AND assignment_id NOT GLOB '*[^0-9a-f]*'),
    agent_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    source TEXT NOT NULL CHECK(source IN ('gmail', 'apple_mail')),
    module_id TEXT NOT NULL,
    computer_id TEXT NOT NULL,
    address_id TEXT NOT NULL,
    address TEXT NOT NULL,
    rule_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending', 'active')),
    effective_ms INTEGER,
    updated_at_ms INTEGER NOT NULL,
    CHECK((state = 'active') = (effective_ms IS NOT NULL))
);
CREATE UNIQUE INDEX mail_assignment_address ON mail_assignment(computer_id, source, address_id);
CREATE INDEX mail_assignment_agent ON mail_assignment(agent_id, assignment_id);
CREATE TABLE mail_assignment_history (
    assignment_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision >= 1),
    rule_json TEXT NOT NULL,
    effective_ms INTEGER NOT NULL,
    until_ms INTEGER NOT NULL CHECK(until_ms >= effective_ms),
    PRIMARY KEY (assignment_id, revision)
);
CREATE TABLE mail_assignment_tombstone (
    assignment_id TEXT PRIMARY KEY NOT NULL,
    removed_at_ms INTEGER NOT NULL
);
CREATE TABLE mail_restriction (
    agent_id TEXT PRIMARY KEY NOT NULL,
    restriction_revision INTEGER NOT NULL CHECK(restriction_revision >= 1),
    broad_access_restricted INTEGER NOT NULL CHECK(broad_access_restricted IN (0, 1)),
    updated_at_ms INTEGER NOT NULL
);
CREATE TABLE mail_computer_ack (
    agent_id TEXT NOT NULL,
    computer_id TEXT NOT NULL,
    restriction_revision INTEGER NOT NULL CHECK(restriction_revision >= 1),
    status TEXT NOT NULL CHECK(status IN ('confirmed', 'waiting')),
    reason TEXT,
    module_id TEXT,
    provider_set_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, computer_id),
    CHECK((status = 'confirmed' AND reason IS NULL AND module_id IS NULL)
        OR (status = 'waiting' AND reason IS NOT NULL AND reason IN ('restarting', 'too_old', 'not_confirmed')))
);
CREATE TABLE mail_review (
    review_id TEXT PRIMARY KEY NOT NULL,
    digest TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    caller_app TEXT NOT NULL,
    change_kind TEXT NOT NULL,
    change_json TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    needs_presence INTEGER NOT NULL,
    rule_change TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    consumed_request_id TEXT
);
CREATE INDEX mail_review_expiry ON mail_review(expires_at_ms);
CREATE TABLE mail_commit_receipt (
    request_id TEXT PRIMARY KEY NOT NULL,
    caller_app TEXT NOT NULL,
    review_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('done', 'not_done')),
    result_json TEXT NOT NULL,
    recorded_at_ms INTEGER NOT NULL
);
CREATE TABLE mail_local_provider_ack (
    agent_id TEXT NOT NULL,
    module_id TEXT NOT NULL,
    restriction_revision INTEGER NOT NULL CHECK(restriction_revision >= 1),
    daemon_incarnation TEXT,
    spawn_generation INTEGER CHECK(spawn_generation IS NULL OR spawn_generation >= 0),
    acked_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, module_id)
);
-- Identity writes and identity after-image replay both update the agent row.
-- Retiring it ends assignments but does not restore its broad access.
CREATE TRIGGER mail_retire_assignments AFTER UPDATE OF terminal_reason ON agent
WHEN NEW.terminal_reason IS NOT NULL
BEGIN
    INSERT INTO mail_assignment_tombstone
        SELECT assignment_id, NEW.terminal_at_ms FROM mail_assignment WHERE agent_id=NEW.agent_id;
    DELETE FROM mail_assignment_history WHERE assignment_id IN
        (SELECT assignment_id FROM mail_assignment WHERE agent_id=NEW.agent_id);
    DELETE FROM mail_assignment WHERE agent_id=NEW.agent_id;
END;
";
