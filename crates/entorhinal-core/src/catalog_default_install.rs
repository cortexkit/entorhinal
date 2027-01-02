//! The fleet-wide eligibility and name history for signed default installs.

use crate::catalog_install_target::{InstallSelection, InstalledBy};
use crate::{RegistryError, RegistryStore};
use entorhinal_catalog::defaults::{held_defaults, InstallEntry};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SHARED_OP: &str = "catalog.install.defaults";
pub const FLEET_TABLE: &str = "catalog_default_install_fleet";
pub const RECORD_TABLE: &str = "catalog_default_install_record";

pub(crate) const V59_DEFAULT_INSTALL: &str = "
    CREATE TABLE catalog_default_install_fleet (id INTEGER PRIMARY KEY CHECK(id=1));
    CREATE TABLE catalog_default_install_record (
        name TEXT PRIMARY KEY NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('applied', 'removed'))
    );
    CREATE TABLE catalog_default_install_genesis (id INTEGER PRIMARY KEY CHECK(id=1));
    CREATE TABLE catalog_default_install_failure (
        id INTEGER PRIMARY KEY CHECK(id=1), errors TEXT NOT NULL
    );";

pub(crate) fn fresh_migration() -> &'static str {
    static SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!("{V59_DEFAULT_INSTALL}
            INSERT INTO catalog_default_install_genesis
                SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM registry_journal)
                           AND NOT EXISTS(SELECT 1 FROM project)
                           AND NOT EXISTS(SELECT 1 FROM agent)
                           AND NOT EXISTS(SELECT 1 FROM catalog_install_lock);
            INSERT INTO catalog_default_install_fleet SELECT id FROM catalog_default_install_genesis;")
    });
    &SQL
}

pub(crate) fn seed_replay(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO catalog_default_install_fleet SELECT id FROM catalog_default_install_genesis",
        [],
    )?;
    Ok(())
}

/// Seed eligibility from an install entry that records a default install, for
/// a store that lost its creation mark. Restoring a backup, adopting a store
/// and taking a replaced computer back all remove the mark but keep the journal
/// from before. Such an entry is only ever written by an eligible registry, so
/// it proves what the mark said. `entry` is the entry itself or a payload
/// that wraps it.
pub(crate) fn seed_from_entry(tx: &Transaction<'_>, entry: &Value) -> rusqlite::Result<()> {
    let entry = entry.get("entry").unwrap_or(entry);
    if entry["default_install"].is_object() {
        tx.execute(
            "INSERT OR IGNORE INTO catalog_default_install_fleet VALUES(1)",
            [],
        )?;
    }
    Ok(())
}

pub fn snapshot_table(table: &str) -> bool {
    matches!(table, FLEET_TABLE | RECORD_TABLE)
}

pub fn gated_fields(body: &Value) -> bool {
    body.get("default_install").is_some()
        || body["tables"]
            .as_object()
            .is_some_and(|tables| tables.keys().any(|name| snapshot_table(name)))
}

fn eligible(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_default_install_fleet)",
        [],
        |row| row.get(0),
    )
}

fn seen(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_default_install_record WHERE name=?1)",
        [name],
        |row| row.get(0),
    )
}

pub(crate) fn cortexkit_name(name: &str) -> bool {
    entorhinal_catalog::names::map_name(name)
        .is_ok_and(|mapped| mapped.scope == "cortexkit" && mapped.canonical == name)
}

fn candidates(
    conn: &Connection,
    selection: &InstallSelection,
) -> rusqlite::Result<Vec<InstallEntry>> {
    if !eligible(conn)? {
        return Ok(vec![]);
    }
    let Some(registry) = crate::catalog_defaults::selected_registry(conn)? else {
        return Ok(vec![]);
    };
    let Some(held) = crate::catalog_defaults::held(conn, &registry)? else {
        return Ok(vec![]);
    };
    let entries = held_defaults(&held.canonical).map_err(crate::shared_entry::decode_error)?;
    let mut pending = Vec::new();
    for entry in entries.install.into_iter().flatten() {
        if !selection.closure.iter().any(|p| p.name == entry.name) && !seen(conn, &entry.name)? {
            pending.push(entry);
        }
    }
    Ok(pending)
}

impl RegistryStore {
    pub fn pending_default_installs(&self) -> Result<Vec<InstallEntry>, RegistryError> {
        self.read(|conn| candidates(conn, &crate::catalog_install_target::read(conn)?))
    }

    /// Recorded failures that still name a pending signed default on this
    /// computer, matching `catalog.install_status` `default_install_errors`.
    pub fn default_install_failures(&self) -> Result<Vec<Failure>, RegistryError> {
        self.read(|conn| {
            // Skip decoding the install lock on stores with no recorded failures.
            let recorded: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_default_install_failure)",
                [],
                |row| row.get(0),
            )?;
            if !recorded {
                return Ok(Vec::new());
            }
            failures(conn, &crate::catalog_install_target::read(conn)?)
        })
    }

    pub fn record_default_install_failures(
        &self,
        failures: &[Failure],
    ) -> Result<bool, RegistryError> {
        self.db.with_conn_fenced(|tx| {
            let changed = if failures.is_empty() {
                tx.execute("DELETE FROM catalog_default_install_failure", [])?
            } else {
                let errors = serde_json::to_string(failures).expect("default install failures serialize");
                tx.execute(
                    "INSERT INTO catalog_default_install_failure VALUES (1,?1)
                     ON CONFLICT(id) DO UPDATE SET errors=excluded.errors WHERE errors!=excluded.errors",
                    params![errors],
                )?
            } != 0;
            if changed {
                crate::catalog_install_target::advance_marker(tx)?;
            }
            Ok(changed)
        }).map_err(RegistryError::Store)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Failure {
    pub name: String,
    pub version: String,
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_id: Option<String>,
}

pub(crate) fn failures(
    conn: &Connection,
    selection: &InstallSelection,
) -> rusqlite::Result<Vec<Failure>> {
    let rows = conn
        .query_row(
            "SELECT errors FROM catalog_default_install_failure",
            [],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let Some(rows) = rows else {
        return Ok(vec![]);
    };
    let mut failures: Vec<Failure> =
        serde_json::from_str(&rows).map_err(crate::shared_entry::decode_error)?;
    let pending = candidates(conn, selection)?;
    failures.retain(|failure| {
        pending
            .iter()
            .any(|entry| entry.name == failure.name && entry.version == failure.version)
    });
    Ok(failures)
}

pub(crate) fn still_pending(
    conn: &Connection,
    selection: &InstallSelection,
    entry: &InstallEntry,
) -> rusqlite::Result<bool> {
    Ok(candidates(conn, selection)?.contains(entry))
}

pub(crate) fn require_available(
    conn: &Connection,
    selection: &InstallSelection,
    entry: &InstallEntry,
) -> Result<(), RegistryError> {
    let root = selection
        .closure
        .iter()
        .find(|pin| pin.name == entry.name && pin.version == entry.version)
        .ok_or_else(crate::catalog_install_target::stale_confirmation)?;
    let status = crate::catalog_trust::effective_status(
        conn,
        &crate::project_pack::PackIdentity::from_pin(root),
    )?;
    let code = match status.as_ref().and_then(|status| status["state"].as_str()) {
        Some("available") => return Ok(()),
        Some("withdrawn") => "version_withdrawn",
        Some("revoked") => "version_revoked",
        Some("tombstoned") => "version_tombstoned",
        _ => "status_unavailable",
    };
    Err(RegistryError::Domain {
        code: code.into(),
        message: "the exact version of a signed default must be available".into(),
        detail: status,
    })
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct History {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<InstallEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
}

impl History {
    pub(crate) fn new(
        conn: &Connection,
        before: &InstallSelection,
        after: &InstallSelection,
        applied: Option<InstallEntry>,
    ) -> rusqlite::Result<Option<Self>> {
        if !eligible(conn)? {
            return Ok(None);
        }
        let removed = before
            .pins
            .iter()
            .filter(|pin| {
                cortexkit_name(&pin.name) && !after.pins.iter().any(|next| next.name == pin.name)
            })
            .map(|pin| pin.name.clone())
            .collect::<Vec<_>>();
        Ok((applied.is_some() || !removed.is_empty()).then_some(Self { applied, removed }))
    }

    pub(crate) fn restore(
        &self,
        tx: &Transaction<'_>,
        selection: &InstallSelection,
    ) -> rusqlite::Result<()> {
        let invalid =
            || rusqlite::Error::InvalidParameterName("invalid default install history".into());
        if !eligible(tx)? || self.applied.is_none() && self.removed.is_empty() {
            return Err(invalid());
        }
        let previous = crate::catalog_install_target::read(tx)?;
        let expected = Self::new(tx, &previous, selection, self.applied.clone())?;
        if expected
            .as_ref()
            .is_none_or(|expected| self.removed != expected.removed)
        {
            return Err(invalid());
        }
        if let Some(entry) = &self.applied {
            if !cortexkit_name(&entry.name)
                || seen(tx, &entry.name)?
                || previous.closure.iter().any(|p| p.name == entry.name)
                || !selection.pins.iter().any(|pin| {
                    pin.name == entry.name
                        && pin.version == entry.version
                        && pin.installed_by == InstalledBy::Default
                        && pin.card_id.is_none()
                })
            {
                return Err(invalid());
            }
            tx.execute(
                "INSERT INTO catalog_default_install_record VALUES (?1,'applied')",
                [&entry.name],
            )?;
        }
        for name in &self.removed {
            tx.execute("INSERT INTO catalog_default_install_record VALUES (?1,'removed') ON CONFLICT(name) DO UPDATE SET state='removed'", [name])?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::enable_state::{restore_hub_snapshot, HubSnapshot};
    use crate::shared_entry::{
        optional_snapshot_table, SharedRow, SharedState, SELF_ATTESTED_SHARED_TABLES,
    };
    use crate::{StorageDescriptor, MIGRATIONS};
    use std::collections::BTreeMap;

    #[test]
    fn catalog_default_install_genesis_and_authoritative_snapshots() {
        let scratch = crate::scratch_cleanup::ScratchCleanup(
            std::env::temp_dir().join(format!("ck-default-install-genesis-{}", std::process::id())),
        );
        let descriptor = |file: &str| StorageDescriptor {
            module_id: format!("default-install-{file}"),
            storage_namespace: "test".into(),
            isolation: cortexkit_store::Isolation::Module,
            backend: cortexkit_store::StorageBackend::Sqlite {
                path: scratch.0.join(file).to_string_lossy().into_owned(),
            },
        };
        let existing = descriptor("existing.db");
        drop(RegistryStore::open_with_migrations(&existing, &MIGRATIONS[..58]).unwrap());
        let existing = RegistryStore::open(&existing).unwrap();
        assert!(
            !existing.read(eligible).unwrap(),
            "an empty upgraded registry is not new"
        );

        let fresh = descriptor("fresh.db");
        let store = RegistryStore::open(&fresh).unwrap();
        assert!(store.read(eligible).unwrap());
        assert!(store.rebuild().unwrap().replay.ok);
        drop(store);
        let store = RegistryStore::open(&fresh).unwrap();
        assert!(store.read(eligible).unwrap());

        let snapshot = |source: &RegistryStore| {
            source
                .read(|conn| {
                    let bytes = SharedState::capture(conn)?.canonical_bytes().unwrap();
                    let mut tables: BTreeMap<String, Vec<SharedRow>> =
                        serde_json::from_slice(&bytes).unwrap();
                    tables.remove("member_box");
                    for table in SELF_ATTESTED_SHARED_TABLES {
                        tables.remove(*table);
                    }
                    tables.retain(|name, rows| !rows.is_empty() || !optional_snapshot_table(name));
                    Ok(HubSnapshot {
                        tables,
                        engram_through: 0,
                        image: Default::default(),
                        excluded: vec![],
                        migration_id: "11".repeat(16),
                    })
                })
                .unwrap()
        };
        let new_fleet = snapshot(&store);
        let old_fleet = snapshot(&existing);
        assert!(new_fleet.tables.contains_key(FLEET_TABLE));
        assert!(!old_fleet.tables.contains_key(FLEET_TABLE));
        store
            .db
            .with_conn_fenced(|tx| restore_hub_snapshot(tx, &old_fleet, 1))
            .unwrap();
        assert!(
            !store.read(eligible).unwrap(),
            "a joiner's local marker cannot survive an old snapshot"
        );
        existing
            .db
            .with_conn_fenced(|tx| restore_hub_snapshot(tx, &new_fleet, 1))
            .unwrap();
        assert!(
            existing.read(eligible).unwrap(),
            "a new fleet's marker is copied from the hub"
        );
    }
}
