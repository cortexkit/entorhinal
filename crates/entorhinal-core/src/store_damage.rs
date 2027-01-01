use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use cortexkit_store::{SqliteStore, StoreError};
use rusqlite::{Connection, Transaction};

use crate::{RegistryError, RegistryStore};

pub const CODE: &str = "store_damaged";

pub fn cause(module: &str) -> impl serde::Serialize {
    StoreError::Damaged(String::new()).cause(module)
}

/// Sticky for one installed store. Once SQLite reports damage, all clones
/// stop reading and writing that database until the module restarts.
#[derive(Clone, Default)]
pub struct Damage(Arc<AtomicBool>);

impl Damage {
    pub fn detected(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub(crate) fn mark(&self) {
        self.0.store(true, Ordering::Release);
    }
}

impl RegistryStore {
    pub fn damage(&self) -> Damage {
        self.db.damage.clone()
    }
}

impl RegistryError {
    pub fn is_damaged(&self) -> bool {
        matches!(self, Self::Store(error) if error.is_damaged())
    }
}

/// Whether the last SQLite call on this connection reported damage. Most reads
/// return their own errors inside a successful result, where the caller of
/// `work` can't see them.
#[allow(unsafe_code)]
pub(crate) fn reported_by(conn: &Connection) -> bool {
    // The borrowed connection keeps the handle open for this call.
    let code = unsafe { rusqlite::ffi::sqlite3_errcode(conn.handle()) };
    matches!(
        code & 0xff,
        rusqlite::ffi::SQLITE_CORRUPT | rusqlite::ffi::SQLITE_NOTADB
    )
}

pub(crate) struct Database {
    inner: SqliteStore,
    damage: Damage,
}

impl Database {
    pub(crate) fn new(inner: SqliteStore, damage: Damage) -> Self {
        Self { inner, damage }
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    pub(crate) fn with_conn<T>(
        &self,
        work: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.run(|db| {
            db.with_conn(|conn| {
                let result = work(conn);
                if reported_by(conn) {
                    self.damage.mark();
                }
                result
            })
        })
    }

    pub(crate) fn with_conn_fenced<T>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.run(|db| {
            db.with_conn_fenced(|tx| {
                let result = work(tx);
                if reported_by(tx) {
                    self.damage.mark();
                }
                result
            })
        })
    }

    fn run<T>(
        &self,
        work: impl FnOnce(&SqliteStore) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.damage.detected() {
            return Err(StoreError::Damaged(
                "SQLite previously reported damage".into(),
            ));
        }
        let result = work(&self.inner);
        if result.as_ref().is_err_and(StoreError::is_damaged) {
            self.damage.mark();
        }
        result
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // Closing normally writes the log into the database. Once damage was
        // met that could destroy what a repair needs, and the library sees only
        // the errors that its own calls return, not those of the read
        // connection or of a query that kept its error to itself.
        if self.damage.detected() {
            self.inner.keep_log_at_close();
        }
    }
}

#[cfg(test)]
mod tests {
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

    use crate::{scratch_cleanup::ScratchCleanup, RegistryStore};

    #[test]
    fn closing_keeps_the_log_only_after_damage() {
        for damaged in [false, true] {
            let folder = std::env::temp_dir().join(format!(
                "ck-entorhinal-damage-{damaged}-{}",
                std::process::id()
            ));
            let _cleanup = ScratchCleanup(folder.clone());
            let store = RegistryStore::open(&StorageDescriptor {
                module_id: "entorhinal".into(),
                storage_namespace: "test".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: folder.join("store.db").to_str().unwrap().into(),
                },
            })
            .unwrap();
            let log = folder.join("store.db-wal");
            assert!(std::fs::metadata(&log).unwrap().len() > 0);
            if damaged {
                store.damage().mark();
            }
            drop(store);
            assert_eq!(log.exists(), damaged);
        }
    }
}
