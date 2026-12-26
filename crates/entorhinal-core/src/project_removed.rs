//! Machine-local, journal-derived names and removal times of removed projects.

use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::{RegistryError, RegistryStore};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemovedProject {
    pub project_id: String,
    pub name: String,
    pub removed_at_ms: i64,
}

// Stores opened on migration chains older than V74 have no removed_project
// table yet. Projection writes on those stores skip it; V74 creates the table
// and backfills it from the journal before the store serves.
pub(crate) fn table_exists(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='removed_project')",
        [],
        |row| row.get(0),
    )
}

/// Records a project's last known name and the journal entry time at removal.
/// A project row that is already absent is ignored so a later no-op delete does
/// not erase an earlier removal's timestamp.
pub(crate) fn record_removed(
    conn: &Connection,
    project_id: &str,
    removed_at_ms: i64,
) -> rusqlite::Result<()> {
    if table_exists(conn)? {
        conn.execute(
            "INSERT OR REPLACE INTO removed_project(project_id,name,removed_at_ms)
             SELECT ?1,name,?2 FROM project WHERE project_id=?1",
            params![project_id, removed_at_ms],
        )?;
    }
    Ok(())
}

/// Keeps a live registration out of `removed_project`.
pub(crate) fn forget_removed(conn: &Connection, project_id: &str) -> rusqlite::Result<()> {
    if table_exists(conn)? {
        conn.execute(
            "DELETE FROM removed_project WHERE project_id=?1",
            [project_id],
        )?;
    }
    Ok(())
}

pub(crate) fn clear_removed(conn: &Connection) -> rusqlite::Result<()> {
    if table_exists(conn)? {
        conn.execute("DELETE FROM removed_project", [])?;
    }
    Ok(())
}

/// Reads `created_at` of the journal row at `seq`, matching replay_journal's
/// integer-or-zero clock rule so live apply and replay agree on the time.
pub(crate) fn journal_created_at(tx: &Transaction<'_>, seq: i64) -> rusqlite::Result<i64> {
    let value: SqlValue = tx
        .query_row(
            "SELECT created_at FROM registry_journal WHERE seq=?1",
            [seq],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(SqlValue::Integer(0));
    Ok(match value {
        SqlValue::Integer(n) => n,
        _ => 0,
    })
}

/// Computes `removed_project` from the journal using the exact replay rules.
///
/// Full replay runs inside a savepoint and is rolled back afterwards, so the
/// other projection tables stay untouched and only `removed_project` is
/// replaced with the rows replay derived. This keeps historical renames,
/// merges, snapshots and store adoptions identical to verify() and rebuild().
pub(crate) fn backfill_from_journal(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    let has_journal: bool =
        tx.query_row("SELECT EXISTS(SELECT 1 FROM registry_journal)", [], |row| {
            row.get(0)
        })?;
    if !has_journal {
        return Ok(());
    }
    tx.execute_batch("SAVEPOINT removed_project_backfill")?;
    let replayed = (|| {
        crate::mutations::replay_journal(tx, false, None)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        tx.prepare(
            "SELECT project_id, name, removed_at_ms FROM removed_project ORDER BY project_id",
        )?
        .query_map([], |row| {
            Ok(RemovedProject {
                project_id: row.get(0)?,
                name: row.get(1)?,
                removed_at_ms: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()
    })();

    let rows = match replayed {
        Ok(rows) => {
            tx.execute_batch(
                "ROLLBACK TO removed_project_backfill; RELEASE removed_project_backfill;",
            )?;
            rows
        }
        Err(error) => {
            tx.execute_batch(
                "ROLLBACK TO removed_project_backfill; RELEASE removed_project_backfill;",
            )?;
            return Err(error);
        }
    };
    // replay_journal defers foreign keys on the transaction; undo that setting
    // now that its temporary writes have been rolled back.
    tx.execute_batch("PRAGMA defer_foreign_keys=OFF")?;
    tx.execute("DELETE FROM removed_project", [])?;
    for row in rows {
        tx.execute(
            "INSERT INTO removed_project(project_id,name,removed_at_ms) VALUES(?1,?2,?3)",
            params![row.project_id, row.name, row.removed_at_ms],
        )?;
    }
    Ok(())
}

impl RegistryStore {
    pub fn removed_projects(&self) -> Result<Vec<RemovedProject>, RegistryError> {
        self.read(|conn| {
            conn.prepare(
                "SELECT project_id, name, removed_at_ms FROM removed_project ORDER BY removed_at_ms DESC, project_id ASC",
            )?
            .query_map([], |row| {
                Ok(RemovedProject {
                    project_id: row.get(0)?,
                    name: row.get(1)?,
                    removed_at_ms: row.get(2)?,
                })
            })?
            .collect()
        })
    }
}
