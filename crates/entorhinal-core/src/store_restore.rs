//! Core store adoption for restoring onto a replacement computer.
//!
//! A restored backup belongs to a machine that may no longer exist. Shared
//! entities (agents, projects, workspaces, catalog pins) keep their identities,
//! while machine-local execution state, fleet membership caches, and (on a new
//! computer) local folder paths must not survive. The reset is journaled as
//! `store.adopt` so `verify` and `rebuild` replay it identically.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::atomic::Ordering,
};

use cortexkit_lease::{FileLeaseStore, LeaseKey, LeaseStore};
use cortexkit_store::{
    acquire_store_lease, StorageBackend, StorageDescriptor, StoreError, StoreLease,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::{
    check_schema_compatibility, open_immutable_store, restored_joins, RegistryError, RegistryStore,
    SCHEMA_VERSION,
};

mod fleet;
mod floors;
mod project_folders;
pub use fleet::RestoreFleet;
pub use project_folders::{missing_restore_project_folders, ProjectFolders};

/// A non-retired, non-merged Fonso (agent) as reported to restore callers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveFonso {
    pub agent_id: String,
    pub name: String,
}

/// Read-only summary of the Fonsos (agents) and entities a store would bring back or
/// currently holds. Used by restore `--check` for both `comes_back` and
/// `here_now` without mutating the database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreInventory {
    pub fonsos: Vec<LiveFonso>,
    pub projects: u64,
    pub folder_backed_projects: u64,
    pub workspaces: u64,
    pub packages: u64,
}

fn live_fonsos(conn: &Connection) -> rusqlite::Result<Vec<LiveFonso>> {
    let mut statement = conn.prepare(
        "SELECT agent_id, name FROM agent WHERE terminal_reason IS NULL ORDER BY agent_id",
    )?;
    let rows = statement
        .query_map([], |row| {
            Ok(LiveFonso {
                agent_id: row.get(0)?,
                name: row.get(1)?,
            })
        })?
        .collect();
    rows
}

fn inspect_inventory_at(conn: &Connection, version: u32) -> rusqlite::Result<RestoreInventory> {
    let count = |sql| conn.query_row(sql, [], |row| crate::sql_integer::unsigned(row, 0));
    let projects = count("SELECT COUNT(*) FROM project")?;
    Ok(RestoreInventory {
        fonsos: if version >= 4 {
            live_fonsos(conn)?
        } else {
            Vec::new()
        },
        projects,
        folder_backed_projects: if version >= 53 {
            count("SELECT COUNT(*) FROM project WHERE rootless = 0")?
        } else {
            projects
        },
        workspaces: count("SELECT COUNT(*) FROM workspace")?,
        packages: if version >= 41 {
            count("SELECT COUNT(*) FROM catalog_install_pin")?
        } else {
            0
        },
    })
}

fn inspect_inventory(conn: &Connection) -> rusqlite::Result<RestoreInventory> {
    inspect_inventory_at(conn, SCHEMA_VERSION)
}

pub fn inspect_store_inventory(conn: &Connection) -> Result<RestoreInventory, RegistryError> {
    inspect_inventory(conn).map_err(RegistryError::from)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalOriginCheck {
    MadeHere(Vec<LiveFonso>),
    NotMadeHere(Vec<LiveFonso>),
}

pub fn check_local_fonsos_made_here_offline(
    conn: &Connection,
) -> rusqlite::Result<LocalOriginCheck> {
    check_local_origin(conn, live_fonsos(conn)?)
}

fn check_local_origin(
    conn: &Connection,
    fonsos: Vec<LiveFonso>,
) -> rusqlite::Result<LocalOriginCheck> {
    if fonsos.is_empty() {
        return Ok(LocalOriginCheck::MadeHere(fonsos));
    }
    let joined = joined_state(conn)?;
    if joined == Some(true) {
        return Ok(LocalOriginCheck::NotMadeHere(fonsos));
    }
    let adopt_seq: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM registry_journal WHERE op='store.adopt'",
        [],
        |row| row.get(0),
    )?;
    let has_origin: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('registry_journal') WHERE name='origin')",
        [],
        |row| row.get(0),
    )?;
    // The origin migration marked every pre-sharing journal row as `here`.
    let origin = if has_origin || joined.is_some() {
        "origin"
    } else {
        "'here'"
    };
    let has_shared_history: bool = conn.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE seq > ?1
                  AND ({origin}='log' OR op IN ('shared.snapshot', 'identity_log.enable')))"
        ),
        [adopt_seq],
        |row| row.get(0),
    )?;
    if has_shared_history {
        return Ok(LocalOriginCheck::NotMadeHere(fonsos));
    }
    // agent::journal::record stores the after-image as {"entry": AgentChangeEntry}.
    let mut creates = conn.prepare(&format!(
        "SELECT json_extract(payload_json, '$.entry.agent_id') FROM registry_journal
         WHERE seq > ?1 AND op='agent.create' AND {origin}='here'"
    ))?;
    let created_here = creates
        .query_map([adopt_seq], |row| row.get::<_, Option<String>>(0))?
        .filter_map(|row| row.transpose())
        .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?;
    let not_here: Vec<_> = fonsos
        .iter()
        .filter(|fonso| !created_here.contains(&fonso.agent_id))
        .cloned()
        .collect();
    if not_here.is_empty() {
        Ok(LocalOriginCheck::MadeHere(fonsos))
    } else {
        Ok(LocalOriginCheck::NotMadeHere(not_here))
    }
}

fn joined_state(conn: &Connection) -> rusqlite::Result<Option<bool>> {
    let has_state: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='identity_log_state')",
        [],
        |row| row.get(0),
    )?;
    if !has_state {
        return Ok(None);
    }
    conn.query_row(
        "SELECT state FROM identity_log_state WHERE id=1",
        [],
        |row| Ok(Some(row.get::<_, String>(0)? != "disabled")),
    )
}

#[derive(Debug)]
pub enum OfflineHereInspection {
    Missing,
    Local {
        inventory: RestoreInventory,
        origin: LocalOriginCheck,
    },
    Joined {
        fleet: RestoreFleet,
        inventory: RestoreInventory,
        projected_here: Vec<LiveFonso>,
    },
    Unreadable(String),
}

/// Inspect the destination without taking the writer lease or opening a store
/// that could migrate it. The transaction keeps the mode and counts at one WAL snapshot.
pub fn inspect_offline_store_here(db_path: &Path) -> OfflineHereInspection {
    match stopped_snapshot(db_path, inspect_here_snapshot) {
        Ok(Some(inspection)) => inspection,
        Ok(None) => OfflineHereInspection::Missing,
        Err(error) => OfflineHereInspection::Unreadable(error.to_string()),
    }
}

fn stopped_snapshot<T>(
    db_path: &Path,
    inspect: impl Fn(Connection) -> rusqlite::Result<T>,
) -> io::Result<Option<T>> {
    let before = match fs::metadata(db_path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
        Ok(metadata) if !metadata.is_file() || metadata.len() < 100 => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected a SQLite database file",
            ));
        }
        Ok(metadata) => metadata,
    };
    let wal = || -> io::Result<(bool, bool)> {
        let exists = |suffix| {
            let mut path = db_path.as_os_str().to_os_string();
            path.push(suffix);
            Path::new(&path).try_exists()
        };
        Ok((exists("-wal")?, exists("-shm")?))
    };
    let read_wal = || {
        Connection::open_with_flags(
            db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .and_then(&inspect)
        .map(Some)
        .map_err(io::Error::other)
    };
    let changed = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "the database or its WAL changed during inspection",
        )
    };
    match wal() {
        Ok((true, true)) => read_wal(),
        Ok((false, false)) => {
            // SQLite can create WAL sidecars even on a read-only connection.
            // With no WAL to read, immutable mode avoids writing those files.
            let inspection = open_immutable_store(db_path).and_then(&inspect);
            match wal() {
                Ok((true, true)) => read_wal(),
                Ok((false, false)) => match fs::metadata(db_path) {
                    Ok(after)
                        if before.len() == after.len()
                            && before
                                .modified()
                                .ok()
                                .zip(after.modified().ok())
                                .is_some_and(|(before, after)| before == after) =>
                    {
                        inspection.map(Some).map_err(io::Error::other)
                    }
                    _ => Err(changed()),
                },
                Ok(_) => Err(changed()),
                Err(error) => Err(error),
            }
        }
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the database WAL sidecars are incomplete",
        )),
        Err(error) => Err(error),
    }
}

pub fn restore_take_recorded(path: &Path, run: &str) -> io::Result<bool> {
    let prefix = format!("restore:{run}:take:");
    Ok(stopped_snapshot(path, |conn| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM hub_attempt
             WHERE step='agent.take' AND substr(request_key,1,length(?1))=?1 AND outcome IS NOT NULL)",
            [&prefix],
            |row| row.get::<_, bool>(0),
        )
    })?.unwrap_or(false))
}

fn inspect_here_snapshot(conn: Connection) -> rusqlite::Result<OfflineHereInspection> {
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA query_only = ON; BEGIN")?;
    let schema = match check_schema_compatibility(&conn) {
        Ok(schema) => schema,
        Err(error) => return Ok(OfflineHereInspection::Unreadable(error.to_string())),
    };
    if !schema.can_serve() {
        return Ok(OfflineHereInspection::Unreadable(
            "the local store needs a newer version".into(),
        ));
    }
    let version = schema.migrated.recorded;
    let inventory = inspect_inventory_at(&conn, version)?;
    if joined_state(&conn)? == Some(true) {
        let fleet = RestoreFleet::read(&conn, version)?;
        let projected_here = fleet.projected_here(&conn, version, &inventory.fonsos)?;
        return Ok(OfflineHereInspection::Joined {
            fleet,
            inventory,
            projected_here,
        });
    }
    let origin = check_local_origin(&conn, inventory.fonsos.clone())?;
    Ok(OfflineHereInspection::Local { inventory, origin })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineStoreInspection {
    pub schema_version: u32,
    pub inventory: RestoreInventory,
    pub origin: LocalOriginCheck,
    pub file_bytes: u64,
    pub fleet: RestoreFleet,
    pub projected_origin: Vec<LiveFonso>,
    /// Ids of the Fonsos whose verified residence was the store's own computer.
    pub lived_there: BTreeSet<String>,
    /// Named projects of those Fonsos that had a registered folder in the backup.
    pub resident_folder_projects: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OfflineInspectError {
    Missing,
    UpdateRequired { found: u32, supported: u32 },
    Corrupt(String),
}

pub fn inspect_store_path_readonly(
    db_path: &Path,
) -> Result<OfflineStoreInspection, OfflineInspectError> {
    use OfflineInspectError::{Corrupt, Missing, UpdateRequired};
    let metadata = fs::metadata(db_path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => Missing,
        _ => Corrupt(error.to_string()),
    })?;
    if !metadata.is_file() || metadata.len() < 100 {
        return Err(Corrupt("expected a SQLite database file".into()));
    }
    let corrupt = |error: rusqlite::Error| Corrupt(error.to_string());
    let conn = open_immutable_store(db_path).map_err(corrupt)?;
    let outcome = check_schema_compatibility(&conn).map_err(|error| Corrupt(error.to_string()))?;
    if !outcome.can_serve() {
        return Err(UpdateRequired {
            found: outcome.needed.unwrap_or(outcome.migrated.recorded),
            supported: SCHEMA_VERSION,
        });
    }
    let schema_version = outcome.migrated.recorded;
    let check: String = conn
        .query_row("PRAGMA quick_check", [], |row| row.get(0))
        .map_err(corrupt)?;
    if check != "ok" {
        return Err(Corrupt(check));
    }
    let inventory = inspect_inventory_at(&conn, schema_version).map_err(corrupt)?;
    let origin = check_local_origin(&conn, inventory.fonsos.clone()).map_err(corrupt)?;
    let fleet = RestoreFleet::read(&conn, schema_version).map_err(corrupt)?;
    let projected_origin = if fleet.id.is_some() {
        fleet
            .projected_here(&conn, schema_version, &inventory.fonsos)
            .map_err(corrupt)?
    } else {
        Vec::new()
    };
    let lived_there = fleet
        .residents(&conn, schema_version, &inventory.fonsos)
        .map_err(corrupt)?;
    let resident_folder_projects =
        project_folders::in_backup(&conn, schema_version, &lived_there).map_err(corrupt)?;
    Ok(OfflineStoreInspection {
        schema_version,
        inventory,
        origin,
        file_bytes: metadata.len(),
        fleet,
        projected_origin,
        lived_there,
        resident_folder_projects,
    })
}

pub const PLAN_FACTS_FOLDER: &str = "plan-facts";
const RESTORE_UNDONE: &str = "restore-undone.json";
const RESTORE_UNDONE_TEMP: &str = "restore-undone.json.tmp";

const LIVE_ENTRIES: &[&str] = &[
    "store.db",
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
    "catalog",
    "engram-catalog.json",
    PLAN_FACTS_FOLDER,
    restored_joins::FILE,
    RESTORE_UNDONE,
    "session-moves",
];
const STAGING: &str = "store.db.restore-staging";
const JOINS_STAGING: &str = "restored-joins.json.restore-staging";
const STAGING_ENTRIES: &[&str] = &[
    STAGING,
    "store.db.restore-staging-wal",
    "store.db.restore-staging-shm",
    "store.db.restore-staging-journal",
    "store.db.restore-staging.lease",
    JOINS_STAGING,
];
const UNDO_MARKER: &str = "undo-marker.json";
const UNDO_MARKER_TEMP: &str = "undo-marker.json.tmp";
const TAKEN_BACK: &str = "taken-back";
const TAKEN_BACK_TEMP: &str = "taken-back.tmp";

#[derive(Debug)]
pub enum OfflineRestoreError {
    InUse,
    DestinationRefused,
    Backup(OfflineInspectError),
    InvalidLayout(String),
    InvalidUndo(String),
    ReplayMismatch,
    Io(io::Error),
    Store(RegistryError),
}

impl From<io::Error> for OfflineRestoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<RegistryError> for OfflineRestoreError {
    fn from(error: RegistryError) -> Self {
        Self::Store(error)
    }
}

impl std::fmt::Display for OfflineRestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InUse => f.write_str("the destination registry store is in use"),
            Self::DestinationRefused => {
                f.write_str("the destination was not authorized for replacement")
            }
            Self::Backup(error) => write!(f, "cannot inspect backup: {error:?}"),
            Self::InvalidLayout(message) | Self::InvalidUndo(message) => f.write_str(message),
            Self::ReplayMismatch => {
                f.write_str("the staged registry differs from its journal replay")
            }
            Self::Io(error) => error.fmt(f),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for OfflineRestoreError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UndoOutcome {
    Nothing,
    Undone,
}

pub enum ReplacementPlacement {
    AwaitingStart,
    Started,
}

/// A retry must identify both the adopted store and the undo saved for it.
/// Read without a writer lease so the same answer is available after startup.
pub fn replacement_placement(data: &Path, undo: &Path, run: &str) -> Option<ReplacementPlacement> {
    let undo = validate_undo_dir(data, undo).ok()?;
    let (marker, _) = read_undo(&undo).ok()??;
    if marker.restore_run.as_deref() != Some(run)
        || !data.join("catalog").is_dir()
        || entry_exists(&data.join(JOINS_STAGING)).ok()?
    {
        return None;
    }
    stopped_snapshot(&data.join("store.db"), |conn| {
        conn.execute_batch("PRAGMA query_only = ON; BEGIN")?;
        if adopting_run_on(&conn)?.as_deref() != Some(run) {
            return Ok(None);
        }
        let started: bool =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM store_origin)", [], |row| {
                row.get(0)
            })?;
        Ok(Some(if started {
            ReplacementPlacement::Started
        } else {
            ReplacementPlacement::AwaitingStart
        }))
    })
    .ok()??
}

pub struct RestoreAdoption<'a> {
    pub source_machine_id: &'a str,
    pub preserve_fleet_for: Option<&'a str>,
    pub restore_run: &'a str,
    pub this_computer: bool,
    pub now_ms: i64,
}

#[derive(Serialize, Deserialize)]
struct UndoMarker {
    had_live_files: bool,
    moved: Vec<String>,
    undone: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore_run: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreUndone {
    v: u8,
    restore_run: String,
}

pub fn read_restore_undone(data_dir: &Path) -> io::Result<Option<String>> {
    let file = match File::open(data_dir.join(RESTORE_UNDONE)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let marker: RestoreUndone = serde_json::from_reader(file)?;
    if marker.v != 1 || marker.restore_run.is_empty() {
        return Err(io::Error::other("invalid restore undo marker"));
    }
    Ok(Some(marker.restore_run))
}

pub fn clear_restore_undone(data_dir: &Path) -> io::Result<()> {
    remove_entry(&data_dir.join(RESTORE_UNDONE))?;
    sync_dir(data_dir)
}

fn entry_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn remove_entry(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn remove_staging(data_dir: &Path, include_db: bool) -> io::Result<()> {
    for entry in STAGING_ENTRIES.iter().skip(usize::from(!include_db)) {
        remove_entry(&data_dir.join(entry))?;
    }
    Ok(())
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

pub(crate) fn create_private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn write_undo_marker(dir: &Path, marker: &UndoMarker) -> io::Result<()> {
    write_marker(dir, UNDO_MARKER_TEMP, UNDO_MARKER, marker)
}

fn write_marker(dir: &Path, temp: &str, name: &str, marker: &impl Serialize) -> io::Result<()> {
    let temporary = dir.join(temp);
    remove_entry(&temporary)?;
    let mut file = create_private_file(&temporary)?;
    serde_json::to_writer(&mut file, marker)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, dir.join(name))?;
    sync_dir(dir)
}

fn validate_layout(
    descriptor: &StorageDescriptor,
    data_dir: &Path,
) -> Result<(), OfflineRestoreError> {
    let StorageBackend::Sqlite { path } = &descriptor.backend else {
        return Err(OfflineRestoreError::InvalidLayout(
            "restore requires SQLite storage".into(),
        ));
    };
    if std::path::absolute(path)? != std::path::absolute(data_dir.join("store.db"))? {
        return Err(OfflineRestoreError::InvalidLayout(
            "storage descriptor does not name the live store.db".into(),
        ));
    }
    Ok(())
}

pub fn validate_undo_dir(data_dir: &Path, undo_dir: &Path) -> Result<PathBuf, OfflineRestoreError> {
    let undo_dir = undo_dir.canonicalize()?;
    let data_dir = data_dir.canonicalize()?;
    if undo_dir == data_dir
        || LIVE_ENTRIES
            .iter()
            .chain(STAGING_ENTRIES)
            .any(|entry| undo_dir.starts_with(data_dir.join(entry)))
    {
        return Err(OfflineRestoreError::InvalidLayout(
            "undo directory overlaps live store files".into(),
        ));
    }
    Ok(undo_dir)
}

fn live_lease(descriptor: &StorageDescriptor) -> Result<StoreLease, OfflineRestoreError> {
    acquire_store_lease(descriptor).map_err(|error| match error {
        StoreError::Lease(cortexkit_lease::LeaseError::Held { .. }) => OfflineRestoreError::InUse,
        error => OfflineRestoreError::Store(RegistryError::Store(error)),
    })
}

/// Hold the writer lease while placing or undoing files beside the stopped store.
pub fn lock_offline_restore(
    data_dir: &Path,
    descriptor: &StorageDescriptor,
) -> Result<StoreLease, OfflineRestoreError> {
    validate_layout(descriptor, data_dir)?;
    live_lease(descriptor)
}

/// Probe the writer's advisory lock without opening the database or advancing
/// the lease's persisted writer generation. Placement still takes the exclusive lease.
pub fn check_offline_restore_lease(
    data_dir: &Path,
    descriptor: &StorageDescriptor,
) -> Result<(), OfflineRestoreError> {
    validate_layout(descriptor, data_dir)?;
    let key = LeaseKey::new(
        &descriptor.module_id,
        descriptor.backend.label(),
        &descriptor.storage_namespace,
    );
    FileLeaseStore::new(data_dir)
        .acquire_shared(&key)
        .map(drop)
        .map_err(|error| match error {
            cortexkit_lease::LeaseError::Held { .. } => OfflineRestoreError::InUse,
            error => OfflineRestoreError::Store(RegistryError::Store(StoreError::Lease(error))),
        })
}

fn live_sidecars_present(data_dir: &Path) -> io::Result<bool> {
    for name in ["store.db-wal", "store.db-shm"] {
        if entry_exists(&data_dir.join(name))? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn refuse_live_sidecars(data_dir: &Path) -> Result<(), OfflineRestoreError> {
    if live_sidecars_present(data_dir)? {
        return Err(OfflineRestoreError::InUse);
    }
    Ok(())
}

fn map_live_wal_error(error: rusqlite::Error) -> OfflineRestoreError {
    match error.sqlite_error_code() {
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
            OfflineRestoreError::InUse
        }
        _ => OfflineRestoreError::Store(RegistryError::Database(error.to_string())),
    }
}

/// Fold leftover WAL sidecars from a stopped or killed module back into
/// `store.db` while holding the exclusive writer lease. If another process
/// still holds `store.db` open without the lease, checkpointing reports busy
/// or SQLite leaves the sidecars in place so `refuse_live_sidecars` still
/// refuses `InUse`.
fn drain_stopped_live_wal(data_dir: &Path) -> Result<(), OfflineRestoreError> {
    let live_db = data_dir.join("store.db");
    if !entry_exists(&live_db)? || !live_sidecars_present(data_dir)? {
        return Ok(());
    }
    let conn = Connection::open_with_flags(
        &live_db,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(map_live_wal_error)?;
    conn.busy_timeout(std::time::Duration::ZERO)
        .map_err(map_live_wal_error)?;
    let busy: i64 = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .map_err(map_live_wal_error)?;
    if busy != 0 {
        return Err(OfflineRestoreError::InUse);
    }
    drop(conn);
    Ok(())
}

/// Copy and verify the backup under the destination's single-writer lease before
/// moving any live data. The lease file belongs to the lease implementation
/// and stays at its original path throughout placement and undo.
pub fn stage_and_adopt_backup_store(
    backup_db: &Path,
    data_dir: &Path,
    undo_dir: &Path,
    descriptor: &StorageDescriptor,
    adoption: RestoreAdoption<'_>,
    progress: Option<&mut dyn FnMut(u64, u64)>,
) -> Result<RestoreInventory, OfflineRestoreError> {
    stage_and_adopt_backup_store_inner(
        backup_db, data_dir, undo_dir, descriptor, adoption, progress, None,
    )
}

/// Authorize the current destination while holding its writer lease, before
/// staging the backup or moving files. Preflight alone cannot authorize a swap.
pub fn stage_and_adopt_backup_store_guarded(
    backup_db: &Path,
    data_dir: &Path,
    undo_dir: &Path,
    descriptor: &StorageDescriptor,
    adoption: RestoreAdoption<'_>,
    progress: Option<&mut dyn FnMut(u64, u64)>,
    mut authorize: impl FnMut(OfflineHereInspection) -> bool,
) -> Result<RestoreInventory, OfflineRestoreError> {
    stage_and_adopt_backup_store_inner(
        backup_db,
        data_dir,
        undo_dir,
        descriptor,
        adoption,
        progress,
        Some(&mut authorize),
    )
}

fn stage_and_adopt_backup_store_inner(
    backup_db: &Path,
    data_dir: &Path,
    undo_dir: &Path,
    descriptor: &StorageDescriptor,
    adoption: RestoreAdoption<'_>,
    progress: Option<&mut dyn FnMut(u64, u64)>,
    authorize: Option<&mut dyn FnMut(OfflineHereInspection) -> bool>,
) -> Result<RestoreInventory, OfflineRestoreError> {
    validate_layout(descriptor, data_dir)?;
    let inspection = inspect_store_path_readonly(backup_db).map_err(OfflineRestoreError::Backup)?;
    let lease = live_lease(descriptor)?;
    drain_stopped_live_wal(data_dir)?;
    refuse_live_sidecars(data_dir)?;
    if let Some(authorize) = authorize {
        if !authorize(inspect_offline_store_here(&data_dir.join("store.db"))) {
            return Err(OfflineRestoreError::DestinationRefused);
        }
    }
    let undo_dir = validate_undo_dir(data_dir, undo_dir)?;
    let resolved_backup = backup_db.canonicalize()?;
    let live_root = data_dir.canonicalize()?;
    let named_backup =
        backup_db
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize()?
            .join(backup_db.file_name().ok_or_else(|| {
                OfflineRestoreError::InvalidLayout("backup has no file name".into())
            })?);
    if LIVE_ENTRIES.iter().chain(STAGING_ENTRIES).any(|entry| {
        let replaced = live_root.join(entry);
        resolved_backup.starts_with(&replaced) || named_backup.starts_with(&replaced)
    }) {
        return Err(OfflineRestoreError::InvalidLayout(
            "backup overlaps live store files".into(),
        ));
    }
    if fs::read_dir(&undo_dir)?.next().transpose()?.is_some() {
        return Err(OfflineRestoreError::InvalidUndo(
            "placement needs an empty undo directory".into(),
        ));
    }
    let staging = data_dir.join(STAGING);
    let staging_joins = data_dir.join(JOINS_STAGING);
    let result = (|| {
        remove_staging(data_dir, true)?;
        copy_staging(&resolved_backup, &staging, inspection.file_bytes, progress)?;
        let store = RegistryStore::open_restore_staging(descriptor, &staging, &lease)?;
        let staged_fleet = store.restore_fleet()?;
        let mut backup_joins = None;
        let mut restore_run = None;
        let inventory = if staged_fleet.id.is_some()
            && adoption.preserve_fleet_for.is_some()
            && adoption.preserve_fleet_for == staged_fleet.origin.as_deref()
        {
            floors::preserve(&store, &data_dir.join("store.db"), &staged_fleet)?;
            store.restore_inventory()?
        } else {
            restore_run = Some(adoption.restore_run.to_owned());
            if restored_joins::is_machine_id(adoption.source_machine_id) {
                backup_joins = Some(store.hub_join_history()?);
            }
            store.apply_replacement_restore(
                adoption.source_machine_id,
                adoption.restore_run,
                adoption.this_computer,
                adoption.now_ms,
            )?
        };
        if !store.verify()?.ok {
            return Err(OfflineRestoreError::ReplayMismatch);
        }
        let busy: i64 = store
            .db
            .with_conn(|conn| {
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            })
            .map_err(RegistryError::Store)?;
        if busy != 0 {
            return Err(OfflineRestoreError::InUse);
        }
        drop(store);
        remove_staging(data_dir, false)?;
        if let Some(joins) = backup_joins {
            let mut entries = restored_joins::read(data_dir).unwrap_or_default();
            restored_joins::remember(&mut entries, adoption.source_machine_id, joins);
            restored_joins::write(&staging_joins, entries)?;
        } else if let Some(previous) =
            restored_joins::read_bytes(&data_dir.join(restored_joins::FILE))?
        {
            // Keeping the database's own history does not add a restored entry.
            // Keep any entries from other restores, and let undo save the original file.
            restored_joins::replace_bytes(&staging_joins, &previous)?;
        }
        refuse_live_sidecars(data_dir)?;
        let mut moved = Vec::new();
        for &entry in LIVE_ENTRIES {
            if entry_exists(&data_dir.join(entry))? {
                moved.push(entry.to_owned());
            }
        }
        // Persist the original layout before the first rename. Recovery can
        // distinguish an entry not yet moved from one created by the swap.
        write_undo_marker(
            &undo_dir,
            &UndoMarker {
                had_live_files: !moved.is_empty(),
                moved: moved.clone(),
                undone: false,
                restore_run,
            },
        )?;
        for entry in moved {
            fs::rename(data_dir.join(&entry), undo_dir.join(&entry))?;
        }
        sync_dir(&undo_dir)?;
        sync_dir(data_dir)?;
        fs::rename(&staging, data_dir.join("store.db"))?;
        fs::create_dir(data_dir.join("catalog"))?;
        if entry_exists(&staging_joins)? {
            fs::rename(&staging_joins, data_dir.join(restored_joins::FILE))?;
        }
        sync_dir(data_dir)?;
        Ok(inventory)
    })();
    if let Err(error) = result {
        remove_staging(data_dir, true)?;
        // Ordinary I/O errors can interrupt a rename as well as a crash can.
        // Restore the old layout now while the writer lease is still held.
        if let Some((marker, recorded)) = read_undo(&undo_dir)? {
            undo_held(data_dir, &undo_dir, marker, recorded, false)?;
        } else {
            remove_entry(&undo_dir.join(UNDO_MARKER_TEMP))?;
        }
        return Err(error);
    }
    result
}

fn copy_staging(
    backup: &Path,
    staging: &Path,
    total: u64,
    mut progress: Option<&mut dyn FnMut(u64, u64)>,
) -> io::Result<()> {
    let mut source = File::open(backup)?;
    let mut destination = create_private_file(staging)?;
    let mut buffer = vec![0; 128 * 1024];
    let mut done = 0;
    if let Some(report) = progress.as_mut() {
        report(0, total);
    }
    loop {
        let read = source.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        destination.write_all(&buffer[..read])?;
        done += read as u64;
        if let Some(report) = progress.as_mut() {
            report(done, total);
        }
    }
    if done != total {
        return Err(io::Error::other("backup size changed while copying"));
    }
    destination.sync_all()
}

/// Reverse placement. Unmarked, partially saved
/// directories only authorize restoring entries actually present in them.
pub fn undo_restore_swap(
    data_dir: &Path,
    undo_dir: &Path,
    descriptor: &StorageDescriptor,
) -> Result<UndoOutcome, OfflineRestoreError> {
    validate_layout(descriptor, data_dir)?;
    if read_undo(undo_dir)?.is_none() {
        return Ok(UndoOutcome::Nothing);
    }
    let _lease = live_lease(descriptor)?;
    let undo_dir = validate_undo_dir(data_dir, undo_dir)?;
    let Some((marker, recorded)) = read_undo(&undo_dir)? else {
        return Ok(UndoOutcome::Nothing);
    };
    remove_staging(data_dir, true)?;
    undo_held(data_dir, &undo_dir, marker, recorded, true)?;
    Ok(UndoOutcome::Undone)
}

fn undo_held(
    data_dir: &Path,
    undo_dir: &Path,
    mut marker: UndoMarker,
    recorded: bool,
    explicit: bool,
) -> io::Result<()> {
    preserve_taken_back(data_dir, undo_dir, &marker, recorded)?;
    for &entry in LIVE_ENTRIES {
        let saved = undo_dir.join(entry);
        let live = data_dir.join(entry);
        if entry_exists(&saved)? {
            remove_entry(&live)?;
            fs::rename(saved, live)?;
        } else if newly_placed_entry(entry, &marker, recorded) {
            remove_entry(&live)?;
        }
    }
    if explicit && marker.moved.iter().any(|entry| entry == "store.db") {
        // Versions before 0.1.192 didn't note the run, but the restored store
        // can have started its own list since, with a newer version.
        let run = marker
            .restore_run
            .clone()
            .or_else(|| adopting_run(&undo_dir.join(TAKEN_BACK).join("store.db")));
        if let Some(run) = run {
            // The old store cannot resume sharing without knowing that it may
            // find the hub that the restored store started in its place.
            write_marker(
                data_dir,
                RESTORE_UNDONE_TEMP,
                RESTORE_UNDONE,
                &RestoreUndone {
                    v: 1,
                    restore_run: run,
                },
            )?;
        }
    }
    // Make the restored names durable before declaring undo complete.
    sync_dir(data_dir)?;
    sync_dir(undo_dir)?;
    marker.undone = true;
    write_undo_marker(undo_dir, &marker)
}

/// The restore that made the store at `path`. An unreadable store must not keep
/// the person from getting the earlier one back, so it counts as not known.
fn adopting_run(path: &Path) -> Option<String> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).ok()?;
    adopting_run_on(&conn).ok().flatten()
}

fn adopting_run_on(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT CASE WHEN json_type(payload_json, '$.restoreRun') = 'text'
                     THEN NULLIF(json_extract(payload_json, '$.restoreRun'), '') END
         FROM registry_journal WHERE op = 'store.adopt' ORDER BY seq DESC LIMIT 1",
        [],
        |row| row.get(0),
    )
    .optional()
    .map(Option::flatten)
}

fn newly_placed_entry(entry: &str, marker: &UndoMarker, recorded: bool) -> bool {
    if recorded {
        !marker.moved.iter().any(|name| name == entry)
    } else {
        // A saved database takes its own sidecars back, never sidecars from
        // the database that was in use after placement.
        matches!(entry, "store.db-wal" | "store.db-shm" | "store.db-journal")
            && marker.moved.iter().any(|name| name == "store.db")
    }
}

fn preserve_taken_back(
    data_dir: &Path,
    undo_dir: &Path,
    marker: &UndoMarker,
    recorded: bool,
) -> io::Result<()> {
    let taken_back = undo_dir.join(TAKEN_BACK);
    if entry_exists(&taken_back)? {
        if !fs::symlink_metadata(&taken_back)?.is_dir() {
            return Err(io::Error::other("taken-back is not a directory"));
        }
        return Ok(());
    }
    let temporary = undo_dir.join(TAKEN_BACK_TEMP);
    match fs::create_dir(&temporary) {
        Ok(()) => {}
        Err(error)
            if error.kind() == io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&temporary)?.is_dir() => {}
        Err(error) => return Err(error),
    }
    for &entry in LIVE_ENTRIES {
        let live = data_dir.join(entry);
        // If a file known to be original isn't in undo, placement did not
        // move it. Preserve only the files this undo would otherwise discard.
        let affected =
            entry_exists(&undo_dir.join(entry))? || newly_placed_entry(entry, marker, recorded);
        if affected && entry_exists(&live)? {
            let destination = temporary.join(entry);
            if entry_exists(&destination)? {
                return Err(io::Error::other(
                    "live data changed while it was being taken back",
                ));
            }
            fs::rename(live, destination)?;
        }
    }
    sync_dir(data_dir)?;
    sync_dir(&temporary)?;
    fs::rename(temporary, taken_back)?;
    sync_dir(undo_dir)
}

fn read_undo(undo_dir: &Path) -> Result<Option<(UndoMarker, bool)>, OfflineRestoreError> {
    let path = undo_dir.join(UNDO_MARKER);
    if entry_exists(&path)? {
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(OfflineRestoreError::InvalidUndo(
                "undo marker is not a regular file".into(),
            ));
        }
        let marker: UndoMarker = serde_json::from_reader(File::open(path)?)
            .map_err(|error| OfflineRestoreError::InvalidUndo(error.to_string()))?;
        if marker.had_live_files == marker.moved.is_empty()
            || marker
                .moved
                .iter()
                .any(|name| !LIVE_ENTRIES.contains(&name.as_str()))
        {
            return Err(OfflineRestoreError::InvalidUndo(
                "invalid undo marker entry list".into(),
            ));
        }
        return Ok((!marker.undone).then_some((marker, true)));
    }
    let mut moved = Vec::new();
    for &entry in LIVE_ENTRIES {
        if entry_exists(&undo_dir.join(entry))? {
            moved.push(entry.to_owned());
        }
    }
    Ok((!moved.is_empty()).then_some((
        UndoMarker {
            had_live_files: true,
            moved,
            undone: false,
            restore_run: None,
        },
        false,
    )))
}

/// Clear journal-derived projections that describe a computer or fleet the
/// restored store must not keep believing.
///
/// Fleet membership and per-machine observations (`member_name`, `member_box`,
/// `folder_presence`) belong to the old computer's hub presence. Keep only the
/// names needed to explain which other computers still hold a Fonso. On a new
/// computer (`this_computer == false`), local checkout
/// paths and folder approvals from the old machine's filesystem are cleared too
/// so no `/Users/<old-user>/...` path remains in a live table. Shared entity
/// tables keep their original rows and IDs here; `store.adopt` replay calls this
/// same function so `rebuild()` converges on exactly this state.
pub(crate) fn clear_restore_projections(
    tx: &Transaction<'_>,
    this_computer: bool,
    retained_names: &serde_json::Value,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM member_name WHERE author NOT IN (SELECT value FROM json_each(?1) WHERE type='text')",
        [retained_names.to_string()],
    )?;
    tx.execute_batch(
        "DELETE FROM hub_membership;
        DELETE FROM member_box;
        DELETE FROM folder_presence;
        DELETE FROM mail_computer_ack;
        DELETE FROM catalog_default_install_fleet;",
    )?;
    if !this_computer {
        tx.execute_batch(
            "DELETE FROM root_approval;
            DELETE FROM workspace_root_approval;
            DELETE FROM root_binding;
            DELETE FROM retired_binding;
            DELETE FROM root_owned_remotes;
            DELETE FROM workspace_root;
            DELETE FROM derived_root_parent;
            DELETE FROM project_root;",
        )?;
    }
    Ok(())
}

/// Drop progress and checkpoints that only make sense for the previous fleet.
pub(crate) fn reset_identity_log(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    crate::hub_reconcile::clear_local_reconcile(tx)?;
    tx.execute(
        "UPDATE identity_log_state SET state='disabled',last_applied_position=0,last_seen_head=0,enable_parts=NULL,hub_log_base=NULL,hub_ready=0,enable_id=NULL,enable_snapshot_digest=NULL,installed_hub_id=NULL,hub_move_hold_until_ms=NULL,hub_move_hold_key=NULL,hub_move_persistent=0 WHERE id=1",
        [],
    )?;
    Ok(())
}

impl RegistryStore {
    pub fn check_local_fonsos_made_here_offline(&self) -> Result<LocalOriginCheck, RegistryError> {
        self.read(check_local_fonsos_made_here_offline)
    }

    /// Read the sharing mode and inventory from the same SQLite snapshot.
    pub fn inspect_local_restore_inventory(
        &self,
    ) -> Result<Option<(RestoreInventory, LocalOriginCheck)>, RegistryError> {
        self.read(|conn| {
            let local = conn.query_row(
                "SELECT state='disabled' FROM identity_log_state WHERE id=1",
                [],
                |row| row.get::<_, bool>(0),
            )?;
            if !local {
                return Ok(None);
            }
            let inventory = inspect_inventory(conn)?;
            let origin = check_local_origin(conn, inventory.fonsos.clone())?;
            Ok(Some((inventory, origin)))
        })
    }

    pub fn restore_inventory(&self) -> Result<RestoreInventory, RegistryError> {
        self.read(inspect_inventory)
    }

    /// A whole-store restore authorizes starting a new shared list once. A
    /// later adoption supersedes that consent, and enabling consumes it.
    pub fn pending_restore_hub_start(&self) -> Result<Option<String>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT CASE WHEN json_extract(payload_json, '$.restoreMode') IN ('last_computer', 'same_computer')
                               AND json_type(payload_json, '$.restoreRun') = 'text'
                              THEN NULLIF(json_extract(payload_json, '$.restoreRun'), '') END
                 FROM registry_journal
                 WHERE op = 'store.adopt'
                   AND seq > COALESCE((SELECT MAX(seq) FROM registry_journal WHERE op = 'identity_log.enable'), 0)
                 ORDER BY seq DESC LIMIT 1",
                [],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }

    /// Adopt a restored backup store for a replacement restore.
    ///
    /// Clears machine-local and in-flight tables (preserving consent and audit
    /// records on `this_computer == true`), resets identity-log and default-install
    /// state, clears stale fleet/path projections, journals `store.adopt` with
    /// `restoreMode`, and removes `store_origin` so startup stamps the new
    /// daemon's `machine_id` learned from `HELLO_ACK` rather than trusting the
    /// backup or `restore.json` for local identity.
    pub fn apply_replacement_restore(
        &self,
        source_machine_id: &str,
        restore_run: &str,
        this_computer: bool,
        now: i64,
    ) -> Result<RestoreInventory, RegistryError> {
        let mut notices = self
            .computer_notices
            .write()
            .expect("computer notices lock");
        let inventory = self
            .with_reconcile_changes(|tx| {
                tx.execute("DELETE FROM first_list_place", [])?;
                crate::first_list_place::capture(tx, source_machine_id)?;
                for table in crate::store_origin::LOCAL_TABLES {
                    if *table == "first_list_place" {
                        continue;
                    }
                    if this_computer
                        && matches!(
                            *table,
                            "consent_grant" | "catalog_publisher_grant" | "agent_audit"
                        )
                    {
                        continue;
                    }
                    tx.execute(&format!("DELETE FROM {table}"), [])?;
                }
                // Re-seed singleton settings and clear machine-specific install
                // errors and first-boot default-install markers.
                tx.execute("INSERT INTO move_setting(id,lid_close_moves) VALUES(1,0)", [])?;
                tx.execute(
                    "UPDATE catalog_install_marker SET error_code=NULL WHERE id=1",
                    [],
                )?;
                tx.execute("DELETE FROM catalog_default_install_genesis", [])?;
                // Created lazily by the catalog poller, so older stores may lack it.
                let has_poll_clock: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_poll_clock')",
                    [],
                    |row| row.get(0),
                )?;
                if has_poll_clock {
                    tx.execute("DELETE FROM catalog_poll_clock", [])?;
                }

                let retained_names = serde_json::json!(crate::first_list_place::other_computers(tx)?);
                clear_restore_projections(tx, this_computer, &retained_names)?;

                // Detach from the old fleet's identity log; a later join or hub
                // bootstrap starts from a clean disabled state.
                reset_identity_log(tx)?;

                let mut payload = serde_json::json!({
                    "storeMachineId": source_machine_id,
                    "restoreRun": restore_run,
                    "restoreMode": if this_computer { "same_computer" } else { "last_computer" },
                });
                if retained_names.as_array().is_some_and(|names| !names.is_empty()) {
                    payload["retainedNames"] = retained_names;
                }
                tx.execute(
                    "INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin) VALUES('store.adopt',?1,'restore',?2,'direct','local','here')",
                    params![payload.to_string(), now],
                )?;

                // Leave provenance unstamped until check_store_origin observes the
                // running daemon's machine_id over HELLO_ACK.
                tx.execute("DELETE FROM store_origin", [])?;
                inspect_inventory(tx)
            })
            .map_err(RegistryError::Store)?;
        *notices = Default::default();
        self.foreign.store(false, Ordering::Release);
        Ok(inventory)
    }
}
