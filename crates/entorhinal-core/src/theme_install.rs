//! Installed themes are local to the computer and never enter the shared log.

use crate::{catalog, RegistryStore};
use rusqlite::Connection;

pub(crate) const V93_THEME_INSTALL: &str = "CREATE TABLE theme_install (
    name TEXT PRIMARY KEY NOT NULL,
    version TEXT NOT NULL,
    archive_sha256 TEXT NOT NULL,
    publisher TEXT NOT NULL,
    listed INTEGER CHECK (listed IN (0,1)),
    installed_at_ms INTEGER NOT NULL,
    metadata TEXT NOT NULL,
    registry_url TEXT NOT NULL,
    registry_incarnation TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('ok','withdrawn','removed')),
    update_version TEXT
);
CREATE TABLE theme_status (
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    digest TEXT NOT NULL,
    state TEXT NOT NULL,
    proof TEXT NOT NULL,
    PRIMARY KEY (name,version)
);";

pub fn registry(conn: &Connection) -> rusqlite::Result<Option<catalog::CatalogRegistry>> {
    let Some(url) = catalog::registry_for_scope(conn, "@cortexkit")? else {
        return Ok(None);
    };
    Ok(catalog::read_registries(conn)?
        .into_iter()
        .find(|r| r.url == url))
}

impl RegistryStore {
    pub fn theme_metadata<T, E: From<crate::RegistryError>>(
        &self,
        action: impl FnOnce(&Connection) -> Result<T, E>,
    ) -> Result<T, E> {
        self.read(|conn| Ok(action(conn)))?
    }

    /// Publishing files and removing unused ones share the SQLite writer lock, so
    /// a new theme's files cannot be removed before its row names them.
    pub fn theme_transaction<T, E: From<catalog::CatalogWriteError>>(
        &self,
        action: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut failure = None;
        let result = self.db.with_conn_fenced(|tx| {
            action(tx).map_err(|error| {
                failure = Some(error);
                rusqlite::Error::QueryReturnedNoRows
            })
        });
        result.map_err(|error| {
            failure.unwrap_or_else(|| {
                catalog::CatalogWriteError::Store(crate::RegistryError::Store(error)).into()
            })
        })
    }
}
