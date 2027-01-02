//! Durable, machine-local permission recovery evidence and publication bytes.

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::{sql_integer::unsigned, RegistryError, RegistryStore};

pub const ENVELOPE_LIMIT: usize = 15_872;
pub const PAGE_LIMIT: u64 = 4_096;

pub(crate) const V86_HUB_RECOVERY: &str = "
ALTER TABLE identity_log_state ADD COLUMN recovery_revision INTEGER NOT NULL DEFAULT 0
    CHECK(recovery_revision >= 0);
CREATE TABLE hub_recovery_record (
    key TEXT PRIMARY KEY NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('hold','start','page','receipt','done')),
    incident_id TEXT NOT NULL,
    recovery_id TEXT,
    signer TEXT NOT NULL,
    page_index INTEGER CHECK(page_index >= 0 AND page_index < 4096),
    envelope BLOB CHECK(length(envelope) BETWEEN 1 AND 15872),
    intent BLOB,
    body_sha256 TEXT NOT NULL CHECK(length(body_sha256) = 64),
    state TEXT NOT NULL CHECK(state IN ('waiting','verified','conflict')),
    CHECK((kind = 'hold') = (recovery_id IS NULL)),
    CHECK((kind = 'page') = (page_index IS NOT NULL)),
    CHECK((envelope IS NULL) = (intent IS NOT NULL)),
    CHECK(intent IS NULL OR (state='waiting' AND kind IN ('hold','start')))
);
CREATE INDEX hub_recovery_incident ON hub_recovery_record(incident_id,kind);
CREATE INDEX hub_recovery_intent_origin ON hub_recovery_record(signer) WHERE intent IS NOT NULL;";

pub(crate) const V88_HUB_RECOVERY_DELIVERY: &str = "
ALTER TABLE hub_recovery_record ADD COLUMN changed_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE hub_recovery_record ADD COLUMN needs_publish INTEGER NOT NULL DEFAULT 0;
ALTER TABLE hub_recovery_record ADD COLUMN handed_off INTEGER NOT NULL DEFAULT 0;
ALTER TABLE hub_recovery_record ADD COLUMN waiting_candidate BLOB CHECK(length(waiting_candidate) BETWEEN 1 AND 15872);
UPDATE hub_recovery_record SET needs_publish=1 WHERE state='verified' AND kind IN ('hold','start');
CREATE INDEX hub_recovery_work ON hub_recovery_record(key)
    WHERE state='waiting' OR waiting_candidate IS NOT NULL OR needs_publish=1 OR (kind IN ('hold','start') AND handed_off=0);
DROP INDEX hub_recovery_incident;
CREATE INDEX hub_recovery_record_incident ON hub_recovery_record(incident_id,kind);
CREATE TABLE hub_recovery_incident (
    incident_id TEXT PRIMARY KEY NOT NULL,
    fleet_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    finished_phase TEXT CHECK(finished_phase IN ('complete','overridden')),
    finished_at INTEGER,
    expired_at INTEGER,
    settled_starts TEXT NOT NULL DEFAULT '[]',
    cleaned_starts TEXT NOT NULL DEFAULT '[]',
    fact_revision INTEGER NOT NULL DEFAULT 0,
    CHECK((finished_phase IS NULL) = (finished_at IS NULL)),
    CHECK(expired_at IS NULL OR finished_at IS NOT NULL)
);
ALTER TABLE hub_recovery_record ADD COLUMN receipt_verified INTEGER NOT NULL DEFAULT 0;
INSERT OR IGNORE INTO hub_recovery_incident(incident_id,fleet_id,hub_id)
SELECT incident_id, json_extract(CAST(COALESCE(intent,envelope) AS TEXT),'$.fleet_id'),
       json_extract(CAST(COALESCE(intent,envelope) AS TEXT),'$.hub_id')
 FROM hub_recovery_record WHERE intent IS NOT NULL;
INSERT OR IGNORE INTO hub_recovery_incident(incident_id,fleet_id,hub_id)
SELECT incident_id, json_extract(CAST(envelope AS TEXT),'$.body.fleet_id'),
       json_extract(CAST(envelope AS TEXT),'$.body.hub_id')
 FROM hub_recovery_record WHERE state='verified' AND kind IN ('hold','start');";

mod delivery;
mod lifecycle;
pub use delivery::{OutgoingPage, RecoverySettlement, RecoveryWork};
pub(crate) use lifecycle::abandon;
pub(crate) use lifecycle::open_on;
pub use lifecycle::{RecoveryIncident, RECOVERY_RETENTION_MS};

#[derive(Debug, Clone)]
pub struct VerifiedRecoveryRecord {
    pub key: String,
    pub kind: &'static str,
    pub incident_id: String,
    pub recovery_id: Option<String>,
    pub signer: String,
    pub page_index: Option<u32>,
    pub envelope: Vec<u8>,
    pub body_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredRecoveryRecord {
    Verified {
        envelope: Vec<u8>,
        body_sha256: String,
    },
    Conflict,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RecordOutcome {
    Stored(Vec<u8>),
    Ignored,
    Conflict,
    Capacity,
    ScopeChanged,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoverySnapshot {
    pub hub_id: Option<String>,
    pub fleet_id: Option<String>,
    pub applied_log_position: u64,
    pub revision: u64,
}

pub struct RecoveryIntent {
    pub row: VerifiedRecoveryRecord,
    pub body: Vec<u8>,
    pub hub_id: String,
    pub fleet_id: String,
}

pub(crate) fn clear(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM hub_recovery_record", [])?;
    tx.execute("DELETE FROM hub_recovery_incident", [])?;
    Ok(())
}

fn has_room(tx: &Transaction<'_>, incident: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_recovery_incident WHERE incident_id=?1)
             OR (SELECT COUNT(*) FROM hub_recovery_incident WHERE finished_at IS NULL) < 8",
        [incident],
        |r| r.get(0),
    )
}

pub(super) fn save_intents(
    tx: &Transaction<'_>,
    intents: &[RecoveryIntent],
) -> rusqlite::Result<()> {
    for RecoveryIntent {
        row,
        body,
        hub_id,
        fleet_id,
    } in intents
    {
        if !has_room(tx, &row.incident_id)? {
            return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                crate::mutations::domain(
                    "recovery_capacity",
                    "Too many permission recovery incidents are retained",
                ),
            )));
        }
        lifecycle::open(tx, &row.incident_id, hub_id, fleet_id)?;
        if lifecycle::ignored(tx, &row.incident_id, hub_id, fleet_id, None)? {
            continue;
        }
        tx.execute(
            "INSERT INTO hub_recovery_record(key,kind,incident_id,recovery_id,signer,intent,body_sha256,state)
             VALUES(?1,?2,?3,?4,?5,?6,?7,'waiting') ON CONFLICT(key) DO UPDATE
             SET envelope=NULL,intent=excluded.intent,body_sha256=excluded.body_sha256
             WHERE hub_recovery_record.state='waiting' AND hub_recovery_record.intent IS NULL",
            params![row.key,row.kind,row.incident_id,row.recovery_id,row.signer,body,row.body_sha256],
        )?;
    }
    Ok(())
}

fn snapshot(conn: &Connection) -> rusqlite::Result<RecoverySnapshot> {
    let (hub_id, applied_log_position, revision) = conn.query_row(
        "SELECT CASE WHEN state != 'disabled' THEN installed_hub_id END,
                COALESCE(last_applied_position - hub_log_base, 0), recovery_revision
           FROM identity_log_state WHERE id=1",
        [],
        |r| Ok((r.get(0)?, unsigned(r, 1)?, unsigned(r, 2)?)),
    )?;
    let fleet_id = match crate::hub_store::fleet_identity(conn) {
        Ok(fleet_id) => fleet_id,
        // The first log entry isn't available until snapshot installation.
        Err(rusqlite::Error::QueryReturnedNoRows) => None,
        Err(error) => return Err(error),
    };
    Ok(RecoverySnapshot {
        hub_id,
        fleet_id,
        applied_log_position,
        revision,
    })
}

fn stored(conn: &Connection, key: &str) -> rusqlite::Result<Option<StoredRecoveryRecord>> {
    conn.query_row(
        "SELECT envelope,body_sha256,state FROM hub_recovery_record
          WHERE key=?1 AND state!='waiting'",
        [key],
        |r| match r.get::<_, String>(2)?.as_str() {
            "verified" => Ok(StoredRecoveryRecord::Verified {
                envelope: r.get(0)?,
                body_sha256: r.get(1)?,
            }),
            "conflict" => Ok(StoredRecoveryRecord::Conflict),
            _ => Err(rusqlite::Error::InvalidQuery),
        },
    )
    .optional()
}

pub(crate) fn scope_matches(
    tx: &Transaction<'_>,
    hub: &str,
    fleet: &str,
) -> rusqlite::Result<bool> {
    let current = snapshot(tx)?;
    Ok(current.hub_id.as_deref() == Some(hub) && current.fleet_id.as_deref() == Some(fleet))
}

#[cfg(test)]
fn save(
    tx: &Transaction<'_>,
    row: &VerifiedRecoveryRecord,
    observed_in_bucket: bool,
) -> rusqlite::Result<RecordOutcome> {
    save_with_change(tx, "hub", "fleet", row, observed_in_bucket).map(|(outcome, _)| outcome)
}

fn advance_revision(tx: &Transaction<'_>) -> rusqlite::Result<i64> {
    tx.query_row(
        "UPDATE identity_log_state SET recovery_revision=recovery_revision+1 WHERE id=1 RETURNING recovery_revision",
        [],
        |r| r.get(0),
    )
}

fn save_with_change(
    tx: &Transaction<'_>,
    hub: &str,
    fleet: &str,
    row: &VerifiedRecoveryRecord,
    observed_in_bucket: bool,
) -> rusqlite::Result<(RecordOutcome, bool)> {
    if lifecycle::ignored(tx, &row.incident_id, hub, fleet, lifecycle::page_start(row))? {
        return Ok((RecordOutcome::Ignored, false));
    }
    match stored(tx, &row.key)? {
        Some(StoredRecoveryRecord::Verified {
            envelope,
            body_sha256,
        }) if body_sha256 == row.body_sha256 => {
            if observed_in_bucket {
                tx.execute("UPDATE hub_recovery_record SET needs_publish=0,
                            waiting_candidate=CASE WHEN waiting_candidate=?2 THEN NULL ELSE waiting_candidate END
                            WHERE key=?1 AND (needs_publish=1 OR waiting_candidate=?2)", params![row.key,row.envelope])?;
            }
            return Ok((RecordOutcome::Stored(envelope), false));
        }
        Some(StoredRecoveryRecord::Verified { .. }) => {
            if observed_in_bucket {
                // Only two verified bodies can make a conflict. An untrusted
                // delivery or a conflicting publish request cannot erase evidence.
                let revision = advance_revision(tx)?;
                tx.execute("UPDATE hub_recovery_record SET state='conflict', needs_publish=0, waiting_candidate=NULL, changed_revision=?2 WHERE key=?1", params![row.key, revision])?;
            }
            return Ok((RecordOutcome::Conflict, observed_in_bucket));
        }
        Some(StoredRecoveryRecord::Conflict) => return Ok((RecordOutcome::Conflict, false)),
        None => {}
    }
    if !has_room(tx, &row.incident_id)? {
        return Ok((RecordOutcome::Capacity, false));
    }
    if matches!(row.kind, "hold" | "start") {
        lifecycle::open(tx, &row.incident_id, hub, fleet)?;
    }
    let updated = tx.execute(
        "INSERT INTO hub_recovery_record(key,kind,incident_id,recovery_id,signer,page_index,envelope,body_sha256,state,needs_publish)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'verified',?9) ON CONFLICT(key) DO UPDATE
         SET envelope=excluded.envelope,intent=NULL,body_sha256=excluded.body_sha256,state='verified',needs_publish=excluded.needs_publish
         WHERE hub_recovery_record.state='waiting' AND (hub_recovery_record.intent IS NULL OR hub_recovery_record.body_sha256=excluded.body_sha256)",
        params![row.key, row.kind, row.incident_id, row.recovery_id, row.signer, row.page_index,
                row.envelope, row.body_sha256, !observed_in_bucket],
    )?;
    if updated == 0 {
        return Ok((RecordOutcome::Conflict, false));
    }
    let revision = advance_revision(tx)?;
    tx.execute(
        "UPDATE hub_recovery_incident SET fact_revision=?2
                WHERE incident_id=?1 AND hub_id=?3 AND fleet_id=?4",
        params![row.incident_id, revision, hub, fleet],
    )?;
    tx.execute(
        "UPDATE hub_recovery_record SET changed_revision=?2 WHERE key=?1",
        params![row.key, revision],
    )?;
    Ok((RecordOutcome::Stored(row.envelope.clone()), true))
}

impl RegistryStore {
    pub fn hub_recovery_snapshot(&self) -> Result<RecoverySnapshot, RegistryError> {
        self.read(snapshot)
    }

    pub fn hub_recovery_record(
        &self,
        key: &str,
    ) -> Result<Option<StoredRecoveryRecord>, RegistryError> {
        self.read(|conn| stored(conn, key))
    }

    pub fn hub_recovery_intents(
        &self,
        origin: &str,
    ) -> Result<Vec<(String, Vec<u8>)>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT key,intent FROM hub_recovery_record
                          WHERE signer=?1 AND intent IS NOT NULL ORDER BY key",
            )?
            .query_map([origin], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
        })
    }

    pub fn hub_recovery_keys(
        &self,
        prefix: &str,
        limit: u32,
    ) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT key FROM hub_recovery_record WHERE key GLOB ?1
                          AND state!='waiting' ORDER BY key LIMIT ?2",
            )?
            .query_map(params![format!("{prefix}*"), limit], |r| r.get(0))?
            .collect()
        })
    }

    pub fn hub_recovery_removal_entry(
        &self,
        sequence: u64,
    ) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            conn.query_row("SELECT entry_id FROM hub_log_writer w JOIN hub_membership m USING(position), identity_log_state s
                             WHERE m.kind='member.removed' AND w.position=s.hub_log_base+?1
                               AND s.id=1 AND w.position <= s.last_applied_position",
                [crate::sql_integer::to_i64(sequence)?], |r| r.get(0)).optional()
        })
    }

    pub fn save_hub_recovery_record(
        &self,
        hub: &str,
        fleet: &str,
        row: &VerifiedRecoveryRecord,
        observed_in_bucket: bool,
    ) -> Result<RecordOutcome, RegistryError> {
        self.save_hub_recovery_record_with_change(hub, fleet, row, observed_in_bucket)
            .map(|(outcome, _)| outcome)
    }

    pub fn save_hub_recovery_record_with_change(
        &self,
        hub: &str,
        fleet: &str,
        row: &VerifiedRecoveryRecord,
        observed_in_bucket: bool,
    ) -> Result<(RecordOutcome, bool), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if !scope_matches(tx, hub, fleet)? {
                    return Ok((RecordOutcome::ScopeChanged, false));
                }
                save_with_change(tx, hub, fleet, row, observed_in_bucket)
            })
            .map_err(RegistryError::Store)
    }
}

#[cfg(test)]
mod tests;
