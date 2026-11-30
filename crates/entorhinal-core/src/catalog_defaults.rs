//! Machine-local history of the registry's signed project pack defaults.

use crate::catalog::{read_registries, store_error, CatalogRegistry, CatalogWriteError};
use crate::sql_integer::{to_i64, unsigned};
use crate::{RegistryError, RegistryStore};
use entorhinal_catalog::{defaults, status::StatusKey};
use rusqlite::{params, Connection, OptionalExtension};

pub(crate) const V33_CATALOG_DEFAULTS: &str = "
    CREATE TABLE catalog_defaults (
        registry_url TEXT PRIMARY KEY REFERENCES catalog_registry(url) ON DELETE CASCADE,
        seq INTEGER NOT NULL,
        canonical TEXT NOT NULL,
        signature TEXT NOT NULL,
        etag TEXT
    );";

pub const SCOPE: &str = "@cortexkit";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldDefaults {
    pub seq: u64,
    pub canonical: String,
    pub etag: Option<String>,
}

pub(crate) fn selected_registry(conn: &Connection) -> rusqlite::Result<Option<String>> {
    // A generic default registry is not authorized to select CortexKit packs.
    conn.query_row(
        "SELECT registry_url FROM catalog_scope_map WHERE scope=?1",
        [SCOPE],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn held(
    conn: &Connection,
    registry_url: &str,
) -> rusqlite::Result<Option<HeldDefaults>> {
    conn.query_row(
        "SELECT seq,canonical,etag FROM catalog_defaults WHERE registry_url=?1",
        [registry_url],
        |row| {
            Ok(HeldDefaults {
                seq: unsigned(row, 0)?,
                canonical: row.get(1)?,
                etag: row.get(2)?,
            })
        },
    )
    .optional()
}

impl RegistryStore {
    pub fn catalog_defaults(
        &self,
    ) -> Result<Option<(String, Option<HeldDefaults>)>, RegistryError> {
        self.read(|conn| {
            selected_registry(conn)?
                .map(|url| Ok((url.clone(), held(conn, &url)?)))
                .transpose()
        })
    }

    /// Re-read the current chain and sequence in the write transaction after the HTTP request.
    pub fn accept_catalog_defaults(
        &self,
        expected: &CatalogRegistry,
        body: &str,
        etag: Option<&str>,
        genesis: &serde_json::Value,
    ) -> Result<(), CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let current = read_registries(tx).map_err(store_error)?.into_iter().find(|registry| {
                registry.url == expected.url && registry.incarnation == expected.incarnation
                    && registry.scopes.iter().any(|scope| scope == SCOPE)
            }).ok_or(CatalogWriteError::Refused("registry_changed"))?;
            let mut keys = current.keys.into_iter().map(|key| StatusKey {
                key_id: key.key_id, public_key: key.public_key, valid_from: key.valid_from,
            }).collect::<Vec<_>>();
            defaults::bind_genesis(&current.url, &mut keys, genesis)
                .map_err(|error| CatalogWriteError::Refused(error.code.as_str()))?;
            let verified = defaults::verify(body, &current.url, &keys)
                .map_err(|error| CatalogWriteError::Refused(error.code.as_str()))?;
            if let Some(held) = held(tx, &current.url).map_err(store_error)? {
                if !verified.advances(held.seq, &held.canonical)
                    .map_err(|error| CatalogWriteError::Refused(error.code.as_str()))? {
                    return Ok(());
                }
            }
            tx.execute(
                "INSERT INTO catalog_defaults(registry_url,seq,canonical,signature,etag)
                 VALUES(?1,?2,?3,?4,?5) ON CONFLICT(registry_url) DO UPDATE SET
                 seq=excluded.seq,canonical=excluded.canonical,signature=excluded.signature,etag=excluded.etag",
                params![current.url, to_i64(verified.seq()).map_err(store_error)?, verified.canonical(), verified.signature(), etag],
            ).map_err(store_error)?;
            Ok(())
        })
    }
}
