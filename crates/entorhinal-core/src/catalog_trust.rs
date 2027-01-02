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

#[derive(Clone, Debug, Serialize, serde::Deserialize)]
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
        self.catalog_trust_transaction_inner(scope, None, action, |_, _| Ok(()))
    }

    /// Like the full trust transaction, but loads only the prior holds for the
    /// requested versions. Before recomputing install holds, also validates
    /// the saved inputs from this registry (or starter bundles) not already
    /// loaded for the reply. A cursor-only check reads neither set of statuses.
    pub fn catalog_trust_transaction_for_versions<T, E: From<CatalogWriteError>>(
        &self,
        scope: &str,
        versions: &std::collections::BTreeSet<(String, String)>,
        action: impl FnOnce(
            &CatalogRegistry,
            &[CatalogStatus],
            Option<u64>,
        ) -> Result<(T, TrustWrite), E>,
        validate_effect_inputs: impl FnOnce(&CatalogRegistry, &[CatalogStatus]) -> Result<(), E>,
    ) -> Result<T, E> {
        self.catalog_trust_transaction_inner(scope, Some(versions), action, validate_effect_inputs)
    }

    fn catalog_trust_transaction_inner<T, E: From<CatalogWriteError>>(
        &self,
        scope: &str,
        versions: Option<&std::collections::BTreeSet<(String, String)>>,
        action: impl FnOnce(
            &CatalogRegistry,
            &[CatalogStatus],
            Option<u64>,
        ) -> Result<(T, TrustWrite), E>,
        validate_effect_inputs: impl FnOnce(&CatalogRegistry, &[CatalogStatus]) -> Result<(), E>,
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
                let statuses = match versions {
                    Some(versions) => read_status_versions(tx, &url, versions),
                    None => read_statuses(tx, Some(&url)),
                }.map_err(sql)?;
                let feed = tx.query_row("SELECT feed_seq FROM catalog_feed WHERE scope=?1 AND registry_url=?2", params![scope,url], |r| unsigned(r, 0)).optional().map_err(sql)?;
                let (value, write) = action(&registry, &statuses, feed)?;
                if let Some(versions) = versions.filter(|_| !write.statuses.is_empty() || !write.publisher_revocations.is_empty()) {
                    let mut inputs = crate::catalog_install_target::status_effect_versions(tx).map_err(sql)?;
                    inputs.retain(|version| !versions.contains(version));
                    let inputs = read_status_versions(tx, &url, &inputs).map_err(sql)?;
                    validate_effect_inputs(&registry, &inputs)?;
                }
                if let Some(keys) = write.keys {
                    for key in keys.iter().filter(|key| !registry.keys.contains(key)) {
                        crate::catalog_registry_keys::write_key(tx, &url, key).map_err(sql)?;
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
                if let Some(seq) = write.feed_seq {
                    let seq = to_i64(seq).map_err(sql)?;
                    tx.execute("INSERT INTO catalog_feed(scope,registry_url,feed_seq,etag) VALUES(?1,?2,?3,?4) ON CONFLICT(scope) DO UPDATE SET registry_url=excluded.registry_url,feed_seq=excluded.feed_seq,etag=excluded.etag WHERE catalog_feed.registry_url IS NOT excluded.registry_url OR catalog_feed.feed_seq IS NOT excluded.feed_seq OR catalog_feed.etag IS NOT excluded.etag", params![scope,url,seq,write.feed_etag]).map_err(sql)?;
                }
                // Every write above skips rows that already hold the same values, so
                // the count moves only on a real change. Confirming a status also
                // moves its clock forward, which is not a change to notify about.
                changed = tx.total_changes() != before;
                if let Some(now) = write.confirmed_at_ms {
                    for row in &write.statuses {
                        changed |= crate::catalog_freshness::confirm(tx, &row.name, &row.version, now).map_err(sql)?;
                    }
                    if write.confirmed_scope {
                        changed |= crate::catalog_freshness::confirm_scope(tx, &url, scope, now).map_err(sql)?;
                    }
                }
                Ok(value)
            })();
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
    conn.prepare(&format!("{STATUS_COLUMNS} WHERE ?1 IS NULL OR registry_url=?1 OR registry_url IS NULL ORDER BY s.name,s.version"))?
        .query_map([url], read_status)?
        .collect()
}

const STATUS_COLUMNS: &str = "SELECT s.name,s.version,s.registry_url,s.sequence,s.changed_at,s.published_at,s.signer_index,s.canonical,s.signature,p.proof FROM catalog_status s LEFT JOIN catalog_starter_proof p USING(name,version)";

fn read_status(r: &rusqlite::Row<'_>) -> rusqlite::Result<CatalogStatus> {
    Ok(CatalogStatus {
        name: r.get(0)?,
        version: r.get(1)?,
        registry_url: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
        sequence: unsigned(r, 3)?,
        changed_at: r.get(4)?,
        published_at: r.get(5)?,
        signer_index: unsigned(r, 6)?,
        canonical: r.get(7)?,
        signature: r.get(8)?,
        starter_proof: r.get(9)?,
    })
}

fn read_status_versions(
    conn: &Connection,
    url: &str,
    versions: &std::collections::BTreeSet<(String, String)>,
) -> rusqlite::Result<Vec<CatalogStatus>> {
    if versions.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = conn.prepare(&format!(
        "{STATUS_COLUMNS} WHERE s.name=?1 AND s.version=?2 AND (registry_url=?3 OR registry_url IS NULL)"
    ))?;
    let mut statuses = Vec::new();
    for (name, version) in versions {
        statuses.extend(
            query
                .query_row(params![name, version, url], read_status)
                .optional()?,
        );
    }
    Ok(statuses)
}

fn write_statuses(
    tx: &rusqlite::Transaction<'_>,
    statuses: &[CatalogStatus],
) -> rusqlite::Result<()> {
    for row in statuses {
        let url = (!row.registry_url.is_empty()).then_some(&row.registry_url);
        let sequence = to_i64(row.sequence)?;
        let signer_index = to_i64(row.signer_index)?;
        // Skip rows that already hold these values, so verifying an unchanged
        // status again does not count as a catalog change.
        tx.execute(
            "INSERT INTO catalog_status VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(name,version) DO UPDATE SET registry_url=excluded.registry_url,
                 sequence=excluded.sequence,changed_at=excluded.changed_at,
                 published_at=excluded.published_at,signer_index=excluded.signer_index,
                 canonical=excluded.canonical,signature=excluded.signature
             WHERE catalog_status.registry_url IS NOT excluded.registry_url
                 OR catalog_status.sequence IS NOT excluded.sequence
                 OR catalog_status.changed_at IS NOT excluded.changed_at
                 OR catalog_status.published_at IS NOT excluded.published_at
                 OR catalog_status.signer_index IS NOT excluded.signer_index
                 OR catalog_status.canonical IS NOT excluded.canonical
                 OR catalog_status.signature IS NOT excluded.signature",
            params![
                row.name,
                row.version,
                url,
                sequence,
                row.changed_at,
                row.published_at,
                signer_index,
                row.canonical,
                row.signature
            ],
        )?;
        crate::catalog_auto_updates::clear_withdrawn_offer(tx, row)?;
        tx.execute(
            "DELETE FROM catalog_starter_proof WHERE name=?1 AND version=?2 AND proof IS NOT ?3",
            params![row.name, row.version, row.starter_proof],
        )?;
        if let Some(proof) = &row.starter_proof {
            tx.execute(
                "INSERT INTO catalog_starter_proof VALUES(?1,?2,?3)
                 ON CONFLICT(name,version) DO NOTHING",
                params![row.name, row.version, proof],
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        catalog_install_target::tests::{pin, replace, selection},
        mutations::tests::Fixture,
    };
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    const FLOW: &str = "@example/flow";

    fn accept_status(store: &RegistryStore, version: &str, sequence: u64, now: i64) {
        let time = "2026-01-01T00:00:00Z";
        store
            .catalog_trust_transaction::<_, CatalogWriteError>("@example", |registry, _, _| {
                Ok((
                    (),
                    TrustWrite {
                        statuses: vec![CatalogStatus {
                            name: FLOW.into(),
                            version: version.into(),
                            registry_url: registry.url.clone(),
                            sequence,
                            changed_at: time.into(),
                            published_at: time.into(),
                            signer_index: 0,
                            canonical: json!({"state":"available","sequence":sequence}).to_string(),
                            signature: "test".into(),
                            starter_proof: None,
                        }],
                        feed_seq: Some(sequence),
                        feed_etag: Some("etag".into()),
                        confirmed_at_ms: Some(now),
                        confirmed_scope: true,
                        ..Default::default()
                    },
                ))
            })
            .unwrap();
    }

    #[test]
    fn catalog_trust_notifies_only_when_a_status_or_stale_marker_changes() {
        let f = Fixture::new("catalog-trust-notify");
        let store = &f.store;
        store
            .catalog_registry_add(
                "https://catalog.example",
                &["@example".into()],
                false,
                &[entorhinal_catalog::registry::RegistryRoot {
                    root_id: "root-test".into(),
                    public_key: "11".repeat(32),
                }],
                1,
            )
            .unwrap();
        let mut flow = pin(FLOW);
        flow.kind = entorhinal_catalog::Kind::Flow;
        replace(store, selection(vec![flow.clone()]), "flow-lock");
        let flow = flow.exact_pin();
        store
            .catalog_sync_fast_lane(std::slice::from_ref(&flow), 100)
            .unwrap();

        let notified = Arc::new(AtomicUsize::new(0));
        let count = notified.clone();
        store.set_catalog_change_listener(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        let notices = || notified.swap(0, Ordering::SeqCst);
        let confirmed = || -> i64 {
            store
                .read(|conn| {
                    conn.query_row(
                        "SELECT last_confirmed_ms FROM catalog_status_confirmation
                         WHERE name=?1 AND version=?2",
                        params![FLOW, flow.version],
                        |r| r.get(0),
                    )
                })
                .unwrap()
        };

        accept_status(store, &flow.version, 1, 1_000);
        assert_eq!(notices(), 1, "a new status is a change");

        accept_status(store, &flow.version, 1, 2_000);
        assert_eq!(confirmed(), 2_000);
        assert_eq!(notices(), 0, "the same status confirmed later is no change");

        accept_status(store, &flow.version, 2, 3_000);
        assert_eq!(notices(), 1, "a higher sequence is a change");

        let stale = 3_000 + crate::catalog_freshness::STALE_AFTER_MS;
        store.catalog_advance_freshness(stale).unwrap();
        assert_eq!(notices(), 1);
        let stale_since = || {
            store
                .read(|conn| crate::catalog_freshness::stale_since(conn, FLOW, &flow.version))
                .unwrap()
        };
        assert_eq!(stale_since(), Some(stale));
        accept_status(store, &flow.version, 2, stale + 1);
        assert_eq!(stale_since(), None);
        assert_eq!(notices(), 1, "clearing a stale marker is a change");

        accept_status(store, &flow.version, 2, stale + 2);
        assert_eq!(confirmed(), stale + 2);
        assert_eq!(notices(), 0);
    }
}
