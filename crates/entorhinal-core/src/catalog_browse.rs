//! Machine-local cache of the public, unsigned `/v1/browse` catalog index.
//!
//! These tables are never journaled, never shared between computers, and never
//! read by package preparation, install, review, trust or permission paths.
//! They serve only the read-only `catalog.available` discovery query.

use crate::sql_integer::to_i64;
use crate::{RegistryError, RegistryStore};
use entorhinal_catalog::sha256_hex;
use rusqlite::{params, params_from_iter, types::Value, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub(crate) const V75_CATALOG_BROWSE: &str = r#"
CREATE TABLE catalog_browse_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    registry_url TEXT NOT NULL,
    read_at_ms INTEGER NOT NULL,
    content_digest TEXT NOT NULL
);

CREATE TABLE catalog_browse_page (
    page_index INTEGER PRIMARY KEY CHECK (page_index >= 0),
    cursor TEXT NOT NULL,
    etag TEXT,
    raw_json TEXT NOT NULL
);

CREATE TABLE catalog_browse_package (
    name TEXT PRIMARY KEY NOT NULL,
    kind TEXT NOT NULL,
    version TEXT NOT NULL,
    title TEXT,
    summary TEXT NOT NULL,
    publisher TEXT NOT NULL,
    first_party INTEGER NOT NULL CHECK (first_party IN (0, 1)),
    published_at TEXT,
    memory_role TEXT,
    platforms_json TEXT
);
"#;

/// Scope whose signed registry mapping selects the public catalog to browse.
pub const BROWSE_SCOPE: &str = "@cortexkit";

/// One cached page of `/v1/browse` as fetched (or replayed from its stored
/// `raw_json` on an HTTP 304). `page_index` is the page's position in the slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrowsePage {
    /// Cursor this page was requested with (`""` for the first page).
    pub cursor: String,
    pub etag: Option<String>,
    pub raw_json: String,
}

/// One package row extracted from `/v1/browse` for local caching.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrowsePackage {
    pub name: String,
    pub kind: String,
    pub version: String,
    pub title: Option<String>,
    pub summary: String,
    pub publisher: String,
    pub first_party: bool,
    pub published_at: Option<String>,
    pub memory_role: Option<String>,
    pub platforms_json: Option<String>,
}

/// Reply of the `catalog.available` operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogAvailable {
    pub ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_at_ms: Option<i64>,
    pub packages: Vec<AvailablePackage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// One package row returned by `catalog.available`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvailablePackage {
    pub name: String,
    pub version: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub summary: String,
    pub publisher: String,
    pub first_party: bool,
    pub installed: bool,
}

fn content_digest(packages: &[BrowsePackage]) -> String {
    let mut ordered: Vec<&BrowsePackage> = packages.iter().collect();
    ordered.sort_by(|a, b| a.name.cmp(&b.name));
    // Positional JSON arrays with fixed field order serialize deterministically
    // and distinguish a missing optional field (null) from an empty string.
    let rows: Vec<_> = ordered
        .into_iter()
        .map(|p| {
            (
                p.name.as_str(),
                p.kind.as_str(),
                p.version.as_str(),
                p.title.as_deref(),
                p.summary.as_str(),
                p.publisher.as_str(),
                p.first_party,
                p.memory_role.as_deref(),
                p.platforms_json.as_deref(),
            )
        })
        .collect();
    sha256_hex(serde_json::to_vec(&rows).expect("package digest tuples serialize"))
}

fn page_revision(conn: &Connection, content_digest: &str) -> rusqlite::Result<String> {
    let mut stmt = conn
        .prepare("SELECT name, version FROM catalog_install_pin ORDER BY name ASC, version ASC")?;
    let mut pins = stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    pins.sort();
    let mut preimage = Vec::with_capacity(content_digest.len() + 1 + 128 * pins.len());
    preimage.extend_from_slice(content_digest.as_bytes());
    preimage.push(b'\n');
    preimage
        .extend_from_slice(&serde_json::to_vec(&pins).expect("pin name/version tuples serialize"));
    Ok(sha256_hex(preimage))
}

impl RegistryStore {
    /// Atomically replace the whole cached browse snapshot. Stale pages and
    /// packages that vanished upstream are removed in the same transaction, so
    /// a failure leaves the previous snapshot untouched. Nothing is journaled.
    pub fn replace_browse_snapshot(
        &self,
        registry_url: &str,
        read_at_ms: i64,
        pages: &[BrowsePage],
        packages: &[BrowsePackage],
    ) -> Result<String, RegistryError> {
        let digest = content_digest(packages);
        self.db
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM catalog_browse_state", [])?;
                tx.execute("DELETE FROM catalog_browse_page", [])?;
                tx.execute("DELETE FROM catalog_browse_package", [])?;
                tx.execute(
                    "INSERT INTO catalog_browse_state(id, registry_url, read_at_ms, content_digest)
                     VALUES(1, ?1, ?2, ?3)",
                    params![registry_url, read_at_ms, digest],
                )?;
                for (index, page) in pages.iter().enumerate() {
                    tx.execute(
                        "INSERT INTO catalog_browse_page(page_index, cursor, etag, raw_json)
                         VALUES(?1, ?2, ?3, ?4)",
                        params![to_i64(index)?, page.cursor, page.etag, page.raw_json],
                    )?;
                }
                for p in packages {
                    tx.execute(
                        "INSERT INTO catalog_browse_package(
                            name, kind, version, title, summary, publisher, first_party,
                            published_at, memory_role, platforms_json
                         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                        params![
                            p.name,
                            p.kind,
                            p.version,
                            p.title,
                            p.summary,
                            p.publisher,
                            p.first_party,
                            p.published_at,
                            p.memory_role,
                            p.platforms_json
                        ],
                    )?;
                }
                Ok(digest.clone())
            })
            .map_err(RegistryError::Store)
    }

    /// Read the cached snapshot header and its pages in `page_index` order for
    /// conditional refreshes (`If-None-Match`).
    pub fn browse_state_and_pages(
        &self,
    ) -> Result<Option<(String, i64, Vec<BrowsePage>)>, RegistryError> {
        self.read(|conn| {
            let state = conn
                .query_row(
                    "SELECT registry_url, read_at_ms FROM catalog_browse_state WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            let Some((registry_url, read_at_ms)) = state else {
                return Ok(None);
            };
            let mut stmt = conn.prepare(
                "SELECT cursor, etag, raw_json FROM catalog_browse_page ORDER BY page_index ASC",
            )?;
            let pages = stmt
                .query_map([], |row| {
                    Ok(BrowsePage {
                        cursor: row.get(0)?,
                        etag: row.get(1)?,
                        raw_json: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Some((registry_url, read_at_ms, pages)))
        })
    }

    /// Serve `catalog.available` from the read-only connection without any
    /// network I/O. Only first-party `@cortexkit` root-installable rows are
    /// returned: `role` packages are excluded, `memory-profile` packs must have
    /// the `project` role, and `ability` packages must support `platform` when
    /// they declare a `platforms` array.
    pub fn query_catalog_available(
        &self,
        kinds: Option<&[String]>,
        after: Option<&str>,
        limit: usize,
        platform: &str,
    ) -> Result<CatalogAvailable, RegistryError> {
        self.read(|conn| {
            let state = conn
                .query_row(
                    "SELECT content_digest, read_at_ms FROM catalog_browse_state WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            let Some((digest, read_at_ms)) = state else {
                return Ok(CatalogAvailable {
                    ready: false,
                    revision: None,
                    read_at_ms: None,
                    packages: Vec::new(),
                    next: None,
                });
            };
            let revision = page_revision(conn, &digest)?;

            let mut binds = vec![Value::Text(platform.to_owned())];
            let mut sql = String::from(
                "SELECT p.name, p.version, p.kind, p.title, p.summary, p.publisher, p.first_party,
                        EXISTS(SELECT 1 FROM catalog_install_pin pin WHERE pin.name = p.name)
                 FROM catalog_browse_package p
                 WHERE p.first_party = 1 AND p.publisher = '@cortexkit'
                   AND p.kind IN ('skill', 'flow', 'persona', 'plugin', 'ability', 'memory-profile')
                   AND (p.kind <> 'memory-profile' OR p.memory_role = 'project')
                   AND (p.kind <> 'ability' OR p.platforms_json IS NULL OR CASE
                        WHEN json_valid(p.platforms_json) AND json_type(p.platforms_json) = 'array'
                        THEN EXISTS (
                            SELECT 1 FROM json_each(p.platforms_json) AS je
                            WHERE je.type = 'text' AND je.value = ?1
                        )
                        ELSE 0 END)",
            );
            if let Some(after) = after {
                binds.push(Value::Text(after.to_owned()));
                sql.push_str(&format!(" AND p.name > ?{}", binds.len()));
            }
            if let Some(kinds) = kinds {
                if kinds.is_empty() {
                    sql.push_str(" AND 0");
                } else {
                    let mut placeholders = Vec::with_capacity(kinds.len());
                    for kind in kinds {
                        binds.push(Value::Text(kind.clone()));
                        placeholders.push(format!("?{}", binds.len()));
                    }
                    sql.push_str(&format!(" AND p.kind IN ({})", placeholders.join(", ")));
                }
            }
            let fetch_limit = limit.saturating_add(1).min(i64::MAX as usize) as i64;
            binds.push(Value::Integer(fetch_limit));
            sql.push_str(&format!(" ORDER BY p.name ASC LIMIT ?{}", binds.len()));

            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt
                .query_map(params_from_iter(binds), |row| {
                    Ok(AvailablePackage {
                        name: row.get(0)?,
                        version: row.get(1)?,
                        kind: row.get(2)?,
                        title: row.get(3)?,
                        summary: row.get(4)?,
                        publisher: row.get(5)?,
                        first_party: row.get::<_, bool>(6)?,
                        installed: row.get::<_, bool>(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = if limit == 0 {
                rows.clear();
                None
            } else if rows.len() > limit {
                rows.truncate(limit);
                rows.last().map(|p| p.name.clone())
            } else {
                None
            };
            Ok(CatalogAvailable {
                ready: true,
                revision: Some(revision),
                read_at_ms: Some(read_at_ms),
                packages: rows,
                next,
            })
        })
    }
}
