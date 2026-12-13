//! Durable registry signer slots. Slots are local identifiers, not a trust order.

use crate::catalog::{store_error, CatalogWriteError};
use crate::sql_integer::{to_i64, unsigned};
use entorhinal_catalog::registry::{is_root_id, RegistryKeyStatement, RegistryRoot};
use entorhinal_catalog::status::{StatusAuthority, StatusKey};
use rusqlite::{params, Connection};
use serde::Serialize;

pub(crate) const V56_CATALOG_REGISTRY_ROOTS: &str = "
    ALTER TABLE catalog_registry_key ADD COLUMN root_state INTEGER NOT NULL DEFAULT 0
        CHECK(root_state IN (0,1,2));
    UPDATE catalog_registry_key SET statement=NULL, valid_from=NULL;
    DELETE FROM catalog_defaults;
";

const ONLINE: i64 = 0;
const ACTIVE_ROOT: i64 = 1;
const RETIRED_ROOT: i64 = 2;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RegistryKey {
    #[serde(skip_serializing)]
    pub signer_index: usize,
    pub key_id: String,
    pub public_key: String,
    #[serde(skip_serializing)]
    pub root_active: Option<bool>,
    pub statements: Vec<RegistryKeyStatement>,
}

impl RegistryKey {
    pub fn pinned_root(&self) -> Option<RegistryRoot> {
        (self.root_active == Some(true)).then(|| RegistryRoot {
            root_id: self.key_id.clone(),
            public_key: self.public_key.clone(),
        })
    }

    pub fn status_key(&self, roots: &[RegistryRoot]) -> StatusKey {
        let authority = match self.root_active {
            Some(true) => StatusAuthority::Root,
            Some(false) => StatusAuthority::HeldOnly,
            None if self
                .statements
                .iter()
                .any(|statement| roots.iter().any(|root| root.root_id == statement.root_id)) =>
            {
                StatusAuthority::Online {
                    compromised: self.statements.iter().any(|s| s.compromised_from.is_some()),
                }
            }
            None => StatusAuthority::HeldOnly,
        };
        StatusKey {
            key_id: self.key_id.clone(),
            public_key: self.public_key.clone(),
            authority,
        }
    }
}

pub(crate) fn read_keys(conn: &Connection, url: &str) -> rusqlite::Result<Vec<RegistryKey>> {
    conn.prepare(
        "SELECT chain_index,key_id,public_key,statement,root_state
         FROM catalog_registry_key WHERE registry_url=?1 ORDER BY chain_index",
    )?
    .query_map([url], |row| {
        let statements: Option<String> = row.get(3)?;
        let statements = statements
            .map(|s| serde_json::from_str(&s))
            .transpose()
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    3,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?
            .unwrap_or_default();
        Ok(RegistryKey {
            signer_index: unsigned(row, 0)?,
            key_id: row.get(1)?,
            public_key: row.get(2)?,
            statements,
            root_active: match row.get(4)? {
                ONLINE => None,
                ACTIVE_ROOT => Some(true),
                RETIRED_ROOT => Some(false),
                _ => return Err(rusqlite::Error::InvalidQuery),
            },
        })
    })?
    .collect()
}

pub(crate) fn write_key(conn: &Connection, url: &str, key: &RegistryKey) -> rusqlite::Result<()> {
    let statements = serde_json::to_string(&key.statements)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let state = match key.root_active {
        None => ONLINE,
        Some(true) => ACTIVE_ROOT,
        Some(false) => RETIRED_ROOT,
    };
    conn.execute(
        "INSERT INTO catalog_registry_key(registry_url,chain_index,key_id,public_key,statement,root_state)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(registry_url,chain_index) DO UPDATE
         SET statement=excluded.statement,root_state=excluded.root_state",
        params![url, to_i64(key.signer_index)?, key.key_id, key.public_key, statements, state],
    )?;
    Ok(())
}

pub(crate) fn replace_roots(
    conn: &Connection,
    url: &str,
    roots: &[RegistryRoot],
) -> Result<(), CatalogWriteError> {
    let mut keys = read_keys(conn, url).map_err(store_error)?;
    for (index, root) in roots.iter().enumerate() {
        if !is_root_id(&root.root_id) || !entorhinal_catalog::is_hex(&root.public_key, 64) {
            return Err(CatalogWriteError::Refused("invalid_params"));
        }
        if roots[..index]
            .iter()
            .any(|other| other.root_id == root.root_id || other.public_key == root.public_key)
            || keys.iter().any(|key| {
                let id_matches = key.key_id == root.root_id;
                let public_matches = key.public_key == root.public_key;
                (id_matches || public_matches)
                    && !(id_matches && public_matches && key.root_active.is_some())
            })
        {
            return Err(CatalogWriteError::Refused("key_conflict"));
        }
    }
    for key in &mut keys {
        if let Some(active) = key.root_active {
            let pin = roots.iter().any(|root| root.root_id == key.key_id);
            if active != pin {
                key.root_active = Some(pin);
                write_key(conn, url, key).map_err(store_error)?;
            }
        }
    }
    let mut signer_index = keys.last().map_or(0, |key| key.signer_index + 1);
    for root in roots {
        if keys.iter().any(|key| key.key_id == root.root_id) {
            continue;
        }
        write_key(
            conn,
            url,
            &RegistryKey {
                signer_index,
                key_id: root.root_id.clone(),
                public_key: root.public_key.clone(),
                root_active: Some(true),
                statements: vec![],
            },
        )
        .map_err(store_error)?;
        signer_index += 1;
    }
    Ok(())
}
