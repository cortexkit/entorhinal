//! Machine-local role reads and lease generation high-water marks.

use crate::{RegistryError, RegistryStore};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

pub(crate) const V39_REMOVE_ROLE_CACHE_AND_HIRING: &str = r#"
DROP TABLE role_cache;
DROP TABLE project_hire_cap;
DELETE FROM consent_write_plan WHERE tool IN ('agents_hire','agents_create_head','agents_retire_hire');
DELETE FROM consent_request WHERE tool IN ('agents_hire','agents_create_head','agents_retire_hire');
DELETE FROM agent_audit WHERE action IN ('agents_hire','agents_create_head','agents_retire_hire');

CREATE TABLE consent_grant_keep (
    id TEXT PRIMARY KEY,
    holder_agent_id TEXT NOT NULL,
    class TEXT NOT NULL CHECK(class = 'register_project'),
    scope_id TEXT NOT NULL,
    granted_at_ms INTEGER NOT NULL,
    card_ref TEXT NOT NULL,
    revoked_at_ms INTEGER NULL,
    UNIQUE(holder_agent_id,class,scope_id)
);
INSERT INTO consent_grant_keep(id,holder_agent_id,class,scope_id,granted_at_ms,card_ref,revoked_at_ms)
SELECT id,holder_agent_id,class,scope_id,granted_at_ms,card_ref,revoked_at_ms
FROM consent_grant WHERE class = 'register_project';
DROP TABLE consent_grant;
ALTER TABLE consent_grant_keep RENAME TO consent_grant;
"#;

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct RoleRead {
    pub role: String,
    pub known: bool,
    pub held_here: bool,
    pub held_elsewhere: bool,
    pub epoch: i64,
    pub holder: Option<String>,
    pub holder_name: Option<String>,
    pub source: Option<String>,
    pub stale: bool,
}

/// The subject and version to stamp on work that requires a role fence.
/// Callers use the subject verbatim.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct RoleFence {
    pub role: String,
    pub subject: String,
    pub version: i64,
    pub epoch: i64,
    pub held_here: bool,
    pub holder: Option<String>,
    pub stale: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RoleTakeInput {
    pub role: String,
    pub expected_epoch: i64,
    pub request_id: String,
    #[serde(default)]
    pub reason: String,
}

pub fn valid_role(role: &str) -> bool {
    (1..=64).contains(&role.len())
        && role
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl RegistryStore {
    pub fn role_gen_high_water(&self, role: &str) -> Result<i64, RegistryError> {
        self.read(|conn| gen_high_water(conn, role))
    }

    pub fn observe_role_gen(&self, role: &str, gen: i64) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| raise_gen(tx, role, gen))
            .map_err(RegistryError::Store)
    }

    pub fn grant_local_role_gen(
        &self,
        role: &str,
        watch_is_open: impl FnOnce() -> bool,
    ) -> Result<Option<i64>, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if crate::computer_replacement::read_replacement(tx)?
                    .is_some_and(|row| row.is_fence_active())
                {
                    return Ok(None);
                }
                let high_water = gen_high_water(tx, role)?;
                // A blocking refresh can outlive its watch. Check after the
                // read so it cannot mint from a hub generation recorded after
                // the watch closed.
                if !watch_is_open() {
                    return Ok(None);
                }
                let gen = high_water
                    .checked_add(1)
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                raise_gen(tx, role, gen)?;
                Ok(Some(gen))
            })
            .map_err(RegistryError::Store)
    }
}

fn gen_high_water(conn: &Connection, role: &str) -> rusqlite::Result<i64> {
    Ok(conn
        .query_row(
            "SELECT gen FROM role_gen_high_water WHERE role=?1",
            [role],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

pub(crate) fn raise_gen(tx: &Transaction<'_>, role: &str, gen: i64) -> rusqlite::Result<()> {
    if gen > 0 {
        tx.execute(
            "INSERT INTO role_gen_high_water(role,gen) VALUES(?1,?2)
            ON CONFLICT(role) DO UPDATE SET gen=excluded.gen WHERE excluded.gen>gen",
            params![role, gen],
        )?;
    }
    Ok(())
}
