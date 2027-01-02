//! Refuse stores that still share through engram before SQLite can change their files.

use std::{
    fmt::Write as _,
    fs, io,
    path::{Path, PathBuf},
};

use cortexkit_lease::{FileLeaseStore, LeaseKey, LeaseStore};
use cortexkit_store::{StorageDescriptor, StoreError};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use crate::{RegistryError, MIGRATION_NAMESPACE};

#[cfg(test)]
#[path = "legacy_sharing_tests.rs"]
mod tests;

pub(crate) fn probe(
    descriptor: &StorageDescriptor,
    path: &str,
    chain_max: u32,
) -> Result<(), RegistryError> {
    let main = Path::new(path);
    let parent = main.parent().unwrap_or_else(|| Path::new("."));
    // Match the ordinary opener's lease directory and key. Do not tighten an
    // existing store directory until the ordinary opener is allowed to run.
    let on_disk_path = !path.is_empty() && path != ":memory:" && !path.starts_with("file:");
    if on_disk_path && !parent.as_os_str().is_empty() && !parent.try_exists().map_err(io_error)? {
        cortexkit_lease::create_private_dir(parent).map_err(io_error)?;
    }
    let key = LeaseKey::new(
        &descriptor.module_id,
        descriptor.backend.label(),
        &descriptor.storage_namespace,
    );
    let lease = FileLeaseStore::new(parent)
        .acquire(&key)
        .map_err(|error| RegistryError::Store(StoreError::Lease(error)))?;

    #[cfg(test)]
    tests::run_hook(tests::ProbeEvent::BeforeRead);

    // Daemon descriptors name files. Other SQLite names are left to the
    // ordinary opener and its writable-connection recheck.
    if on_disk_path && main.try_exists().map_err(io_error)? {
        let wal = sidecar(main, "-wal");
        let legacy = if wal.try_exists().map_err(io_error)? {
            let private = PrivateDirectory::new()?;
            let copy = private.0.join("store.db");
            fs::copy(main, &copy).map_err(io_error)?;
            fs::copy(wal, sidecar(&copy, "-wal")).map_err(io_error)?;
            let conn = Connection::open(copy)?;
            is_legacy(&conn, chain_max)?
        } else {
            is_legacy(&open_immutable_store(Path::new(path))?, chain_max)?
        };
        refuse(legacy)?;
    }

    #[cfg(test)]
    tests::run_hook(tests::ProbeEvent::BeforeWritable);

    // This exclusive lock belongs to the lease handle, not the database
    // connections. open_sqlite acquires its own lock and cannot take a handle
    // from us, so release this one immediately before handing off to it.
    drop(lease);
    Ok(())
}

/// Read the namespaced migration version that the registry writer uses.
pub fn recorded_schema_version(conn: &Connection) -> rusqlite::Result<u32> {
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type = 'table' AND name = 'cortexkit_schema_version')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM cortexkit_schema_version WHERE namespace = ?1",
            [MIGRATION_NAMESPACE],
            |row| row.get(0),
        );
    }
    Ok(0)
}

pub(crate) fn is_legacy(conn: &Connection, chain_max: u32) -> rusqlite::Result<bool> {
    if recorded_schema_version(conn)? > chain_max {
        return Ok(false);
    }

    let columns = conn
        .prepare("PRAGMA table_info(identity_log_state)")?
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if columns.is_empty() {
        return Ok(false);
    }
    // Only select names present in this schema. The oldest stores predate the
    // hub columns, and newer ones no longer have the legacy backfill column.
    let column = |name: &'static str| {
        if columns.iter().any(|column| column == name) {
            name
        } else {
            "NULL"
        }
    };
    let base = column("hub_log_base");
    let state = column("state");
    let enable_id = column("enable_id");
    let backfill = column("enable_backfill");
    let id = column("id");
    conn.query_row(
        &format!(
            "SELECT CASE WHEN {base} IS NULL AND (
                {state} IN ('enabled', 'joining')
                OR ({state} = 'enabling' AND {enable_id} IS NULL)
                OR {backfill} IS NOT NULL
             ) THEN 1 ELSE 0 END FROM identity_log_state WHERE {id} = 1"
        ),
        [],
        |row| row.get(0),
    )
    .optional()
    .map(|legacy| legacy.unwrap_or(false))
}

pub(crate) fn refuse(legacy: bool) -> Result<(), RegistryError> {
    if !legacy {
        return Ok(());
    }
    Err(RegistryError::Domain {
        code: "legacy_sharing_unsupported".into(),
        message: "This database was kept in sync through engram. This version brings over nothing \
                  from it, not even what was only on this computer. Move the database folder \
                  aside and keep it; do not delete it. With a new, empty database, if your other \
                  computers are already in sync, this computer will get in sync with them on its \
                  own, or you can run `ck projects log enable` to do it at once. Otherwise, \
                  import your Fonsos first and run `ck projects log enable`, or run \
                  `ck projects log enable --without-agents`, then answer Verify it's you."
            .into(),
        detail: None,
    })
}

/// Open a read-only snapshot without touching SQLite's sidecar files.
/// The caller must first rule out sidecars or otherwise exclude the writer.
pub fn open_immutable_store(path: &Path) -> rusqlite::Result<Connection> {
    // Escape the literal filename so a '?' or '#' in it cannot change the URI.
    let mut uri = String::from("file:");
    for &byte in path.as_os_str().as_encoded_bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            write!(uri, "%{byte:02X}").expect("writing a String cannot fail");
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )
}

fn sidecar(main: &Path, suffix: &str) -> PathBuf {
    let mut path = main.as_os_str().to_os_string();
    path.push(suffix);
    path.into()
}

fn io_error(error: io::Error) -> RegistryError {
    RegistryError::Store(StoreError::Io(error))
}

struct PrivateDirectory(PathBuf);

impl PrivateDirectory {
    fn new() -> Result<Self, RegistryError> {
        let mut random = [0; 16];
        getrandom::getrandom(&mut random)
            .map_err(|error| io_error(io::Error::other(error.to_string())))?;
        let path = std::env::temp_dir().join(format!(
            "entorhinal-store-probe-{:032x}",
            u128::from_ne_bytes(random)
        ));
        cortexkit_lease::create_private_dir(&path).map_err(io_error)?;
        Ok(Self(path))
    }
}

impl Drop for PrivateDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
