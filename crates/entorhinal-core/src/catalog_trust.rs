//! Local catalog storage: verification reads and writes share one SQLite
//! transaction, so concurrent status or registry changes cannot be overwritten.
use crate::catalog::{read_registries, registry_for_scope, CatalogRegistry, CatalogWriteError};
use crate::sql_integer::{to_i64, unsigned};
use crate::{project_pack::PackIdentity, RegistryStore};
use entorhinal_catalog::{statements::Revocation, status::revoked_at};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{json, Value};

pub(crate) const V52_PUBLISHER_REVOCATIONS: &str = r#"
CREATE TABLE catalog_publisher_revocation (
    scope TEXT NOT NULL, fingerprint TEXT NOT NULL,
    compromise_from TEXT NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY (scope, fingerprint)
);
ALTER TABLE catalog_generation ADD COLUMN provisional_key_revocation INTEGER NOT NULL DEFAULT 0;
"#;

#[derive(Clone, Debug, Serialize)]
pub struct CatalogStatus {
    pub name: String,
    pub version: String,
    pub registry_url: String,
    pub sequence: u64,
    pub changed_at: String,
    pub published_at: String,
    pub signer_index: usize,
    pub canonical: String,
    pub signature: String,
    /// Signed bundle document, root certificate and exact record/status member
    /// bytes. Present only until a registry-authenticated status replaces the hold.
    #[serde(skip_serializing)]
    pub starter_proof: Option<String>,
}
#[derive(Default)]
pub struct TrustWrite {
    pub keys: Option<Vec<crate::catalog::RegistryKey>>,
    pub statuses: Vec<CatalogStatus>,
    /// Publisher fingerprints and revocations from the verified scope key list.
    pub publisher_revocations: Vec<(String, Revocation)>,
    pub feed_seq: Option<u64>,
    pub feed_etag: Option<String>,
    /// Local receipt time, never the signed status change time.
    pub confirmed_at_ms: Option<i64>,
    /// A complete successful feed (including 304) confirms the statuses already held for that feed's scope.
    pub confirmed_scope: bool,
}
impl RegistryStore {
    /// The verifier runs against current mapping, chain and holds inside the same
    /// transaction as its writes. No network I/O belongs in this closure.
    pub fn catalog_trust_transaction<T, E: From<CatalogWriteError>>(
        &self,
        scope: &str,
        action: impl FnOnce(
            &CatalogRegistry,
            &[CatalogStatus],
            Option<u64>,
        ) -> Result<(T, TrustWrite), E>,
    ) -> Result<T, E> {
        let mut failure = None;
        let mut changed = false;
        let result = self.db.with_conn_fenced(|tx| {
            let before = tx.total_changes();
            let result = (|| {
                let sql = |e: rusqlite::Error| E::from(CatalogWriteError::Store(e.into()));
                let url = registry_for_scope(tx, scope).map_err(sql)?
                    .ok_or_else(|| E::from(CatalogWriteError::Refused("scope_unmapped")))?;
                let registry = read_registries(tx).map_err(sql)?.into_iter().find(|r| r.url == url)
                    .ok_or_else(|| E::from(CatalogWriteError::Refused("registry_unknown")))?;
                let statuses = read_statuses(tx, Some(&url)).map_err(sql)?;
                let feed = tx.query_row("SELECT feed_seq FROM catalog_feed WHERE scope=?1 AND registry_url=?2", params![scope,url], |r| unsigned(r, 0)).optional().map_err(sql)?;
                let (value, write) = action(&registry, &statuses, feed)?;
                if let Some(keys) = write.keys {
                    tx.execute("DELETE FROM catalog_registry_key WHERE registry_url=?1", [&url]).map_err(sql)?;
                    for key in keys {
                        tx.execute("INSERT INTO catalog_registry_key VALUES(?1,?2,?3,?4,?5,?6)", params![url,key.chain_index,key.key_id,key.public_key,key.statement,key.valid_from]).map_err(sql)?;
                    }
                }
                for row in &write.statuses {
                    if row.registry_url != url {
                        return Err(E::from(CatalogWriteError::Refused("registry_changed")));
                    }
                }
                write_statuses(tx, &write.statuses).map_err(sql)?;
                let mut revocations_changed = false;
                for (fingerprint, revocation) in write.publisher_revocations {
                    // A missing entry or a later cutoff cannot rescind a held revocation.
                    revocations_changed |= tx.execute(
                        "INSERT INTO catalog_publisher_revocation VALUES(?1,?2,?3,?4)
                         ON CONFLICT(scope,fingerprint) DO UPDATE
                         SET compromise_from=excluded.compromise_from,reason=excluded.reason
                         WHERE excluded.compromise_from < catalog_publisher_revocation.compromise_from",
                        params![scope,fingerprint,revocation.compromise_from,revocation.reason],
                    ).map_err(sql)? != 0;
                }
                if revocations_changed || !write.statuses.is_empty() {
                    crate::catalog_install_target::apply_status_effects(tx).map_err(sql)?;
                }
                if let Some(now) = write.confirmed_at_ms {
                    for row in &write.statuses {
                        crate::catalog_freshness::confirm(tx, &row.name, &row.version, now).map_err(sql)?;
                    }
                    if write.confirmed_scope {
                        let versions = tx.prepare("SELECT name,version FROM catalog_status WHERE registry_url=?1 AND substr(name,1,length(?2)+1)=?2||'/'").map_err(sql)?.query_map(params![url,scope], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).map_err(sql)?.collect::<rusqlite::Result<Vec<_>>>().map_err(sql)?;
                        for (name,version) in versions { crate::catalog_freshness::confirm(tx,&name,&version,now).map_err(sql)?; }
                    }
                }
                if let Some(seq) = write.feed_seq {
                    let seq = to_i64(seq).map_err(sql)?;
                    tx.execute("INSERT INTO catalog_feed(scope,registry_url,feed_seq,etag) VALUES(?1,?2,?3,?4) ON CONFLICT(scope) DO UPDATE SET registry_url=excluded.registry_url,feed_seq=excluded.feed_seq,etag=excluded.etag", params![scope,url,seq,write.feed_etag]).map_err(sql)?;
                }
                Ok(value)
            })();
            changed = tx.total_changes() != before;
            result.map_err(|e| { failure = Some(e); rusqlite::Error::QueryReturnedNoRows })
        }).map_err(|e| failure.unwrap_or_else(|| E::from(CatalogWriteError::Store(crate::RegistryError::Store(e)))));
        if result.is_ok() && changed {
            self.notify_catalog_change();
        }
        result
    }
    /// Seed all initial holds atomically, including when no registry is configured.
    /// The closure must authenticate every hold before returning any writes.
    pub fn catalog_seed_transaction<T, E: From<CatalogWriteError>>(
        &self,
        action: impl FnOnce(&[CatalogStatus], &[CatalogRegistry]) -> Result<(T, Vec<CatalogStatus>), E>,
    ) -> Result<T, E> {
        let mut failure = None;
        self.db
            .with_conn_fenced(|tx| {
                let result = (|| {
                    let sql = |e: rusqlite::Error| E::from(CatalogWriteError::Store(e.into()));
                    let current = read_statuses(tx, None).map_err(sql)?;
                    let registries = read_registries(tx).map_err(sql)?;
                    let (value, statuses) = action(&current, &registries)?;
                    if statuses
                        .iter()
                        .any(|r| !r.registry_url.is_empty() || r.starter_proof.is_none())
                    {
                        return Err(E::from(CatalogWriteError::Refused("status_invalid")));
                    }
                    write_statuses(tx, &statuses).map_err(sql)?;
                    if !statuses.is_empty() {
                        crate::catalog_install_target::apply_status_effects(tx).map_err(sql)?;
                    }
                    Ok(value)
                })();
                result.map_err(|e| {
                    failure = Some(e);
                    rusqlite::Error::QueryReturnedNoRows
                })
            })
            .map_err(|e| {
                failure.unwrap_or_else(|| {
                    E::from(CatalogWriteError::Store(crate::RegistryError::Store(e)))
                })
            })
    }
    pub fn catalog_statuses(
        &self,
        registry_url: &str,
    ) -> Result<Vec<CatalogStatus>, crate::RegistryError> {
        self.read(|conn| read_statuses(conn, Some(registry_url)))
    }
    pub fn catalog_feed_seq(&self, scope: &str) -> Result<Option<u64>, crate::RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT feed_seq FROM catalog_feed WHERE scope=?1",
                [scope],
                |r| unsigned(r, 0),
            )
            .optional()
        })
    }
    pub fn catalog_feed_etag(&self, scope: &str) -> Result<Option<String>, crate::RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT etag FROM catalog_feed WHERE scope=?1",
                [scope],
                |r| r.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
    }
}

pub(crate) fn effective_status(
    conn: &Connection,
    pack: &PackIdentity,
) -> rusqlite::Result<Option<Value>> {
    let held: Option<(String, bool)> = conn
        .query_row(
            "SELECT canonical,registry_url IS NOT NULL FROM catalog_status WHERE name=?1 AND version=?2",
            params![pack.name, pack.version],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    with_publisher_revocation(
        conn,
        pack,
        held.as_ref()
            .map(|(text, registry)| (text.as_str(), *registry)),
    )
}

pub(crate) fn with_publisher_revocation(
    conn: &Connection,
    pack: &PackIdentity,
    status: Option<(&str, bool)>,
) -> rusqlite::Result<Option<Value>> {
    let held: Option<Value> = status
        .map(|(canonical, _)| serde_json::from_str(canonical))
        .transpose()
        .map_err(crate::shared_entry::decode_error)?;
    if held
        .as_ref()
        .is_some_and(crate::catalog_agent::status_blocks)
    {
        return Ok(held);
    }
    let Some((scope, _)) = pack.name.split_once('/') else {
        return Ok(held);
    };
    let revocation: Option<(String, String)> = conn
        .query_row(
            "SELECT compromise_from,reason FROM catalog_publisher_revocation
             WHERE scope=?1 AND fingerprint=?2",
            params![scope, pack.publisher_fingerprint],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((compromise_from, reason)) = revocation {
        // A starter bundle or a status for a different archive or publisher
        // cannot attest when the registry published this pin.
        let published_at = held
            .as_ref()
            .filter(|_| status.is_some_and(|(_, registry_attested)| registry_attested))
            .filter(|s| {
                s["archive_sha256"] == pack.archive_sha256
                    && s["publisher_key"] == pack.publisher_fingerprint
            })
            .and_then(|s| s["published_at"].as_str());
        if revoked_at(published_at, &compromise_from) {
            return Ok(Some(json!({
                "name": pack.name, "version": pack.version, "state": "revoked",
                "reason": reason, "compromise_from": compromise_from, "published_at": published_at
            })));
        }
    }
    Ok(held)
}

fn read_statuses(
    conn: &rusqlite::Connection,
    url: Option<&str>,
) -> rusqlite::Result<Vec<CatalogStatus>> {
    conn.prepare("SELECT s.name,s.version,s.registry_url,s.sequence,s.changed_at,s.published_at,s.signer_index,s.canonical,s.signature,p.proof FROM catalog_status s LEFT JOIN catalog_starter_proof p USING(name,version) WHERE ?1 IS NULL OR registry_url=?1 OR registry_url IS NULL ORDER BY s.name,s.version")?
        .query_map([url], |r| Ok(CatalogStatus { name:r.get(0)?, version:r.get(1)?, registry_url:r.get::<_,Option<String>>(2)?.unwrap_or_default(), sequence:unsigned(r, 3)?, changed_at:r.get(4)?, published_at:r.get(5)?, signer_index:unsigned(r, 6)?, canonical:r.get(7)?, signature:r.get(8)?, starter_proof:r.get(9)? }))?
        .collect()
}

fn write_statuses(
    tx: &rusqlite::Transaction<'_>,
    statuses: &[CatalogStatus],
) -> rusqlite::Result<()> {
    for row in statuses {
        let url = (!row.registry_url.is_empty()).then_some(&row.registry_url);
        let sequence = to_i64(row.sequence)?;
        let signer_index = to_i64(row.signer_index)?;
        tx.execute("INSERT INTO catalog_status VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(name,version) DO UPDATE SET registry_url=excluded.registry_url,sequence=excluded.sequence,changed_at=excluded.changed_at,published_at=excluded.published_at,signer_index=excluded.signer_index,canonical=excluded.canonical,signature=excluded.signature", params![row.name,row.version,url,sequence,row.changed_at,row.published_at,signer_index,row.canonical,row.signature])?;
        tx.execute(
            "DELETE FROM catalog_starter_proof WHERE name=?1 AND version=?2",
            params![row.name, row.version],
        )?;
        if let Some(proof) = &row.starter_proof {
            tx.execute(
                "INSERT INTO catalog_starter_proof VALUES(?1,?2,?3)",
                params![row.name, row.version, proof],
            )?;
        }
    }
    Ok(())
}
