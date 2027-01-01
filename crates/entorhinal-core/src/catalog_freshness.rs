//! Machine-local registry confirmation clocks. Signed status timestamps describe
//! registry events, not when this machine last checked for a revocation.
use crate::{
    catalog::store_error, catalog_agent::CatalogPin, project_pack::PackIdentity, RegistryError,
    RegistryStore,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

pub(crate) const V20_CATALOG_FRESHNESS: &str = r#"
CREATE TABLE catalog_status_confirmation(name TEXT NOT NULL, version TEXT NOT NULL,
 last_confirmed_ms INTEGER NOT NULL, PRIMARY KEY(name,version));
CREATE TABLE catalog_fast_lane(name TEXT NOT NULL, version TEXT NOT NULL,
 entered_at_ms INTEGER NOT NULL, stale_since_ms INTEGER, PRIMARY KEY(name,version));
"#;
pub const STALE_AFTER_MS: i64 = 900_000;
/// How far in the future a saved time may lie before it counts as written by a
/// clock that has since been set back.
const CLOCK_SKEW_MS: i64 = 60_000;

// Poll both the requested selection and the one whose bytes are still in use.
pub(crate) const PROTECTED: &str = "WITH protected(name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint) AS (
 SELECT name,pin->>'version',pin->>'kind',pin->>'manifest_sha256',pin->>'archive_sha256',pin->>'publisher_fingerprint' FROM catalog_install_lock
 WHERE json_type(pin,'$.source') IS NULL
 UNION SELECT p.value->>'name',p.value->>'version',p.value->>'kind',p.value->>'manifest_sha256',
              p.value->>'archive_sha256',p.value->>'publisher_fingerprint'
 FROM catalog_generation g,json_each(g.closure) p WHERE g.target='install' AND g.state IN ('active','degraded')
 AND json_type(p.value,'$.source') IS NULL
)";

type Listener = std::sync::Arc<dyn Fn() + Send + Sync>;
#[derive(Clone, Default)]
pub(crate) struct Notifications(std::sync::Arc<std::sync::Mutex<Option<Listener>>>);

/// Records a confirmation and returns whether it cleared a stale marker. The
/// clock alone is not a catalog change: it only moves the next deadline later.
/// Confirmations finishing out of order keep the later time, but one saved
/// before the clock was set back is replaced.
pub(crate) fn confirm(
    tx: &Transaction<'_>,
    name: &str,
    version: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    tx.execute("INSERT INTO catalog_status_confirmation VALUES(?1,?2,?3) ON CONFLICT(name,version) DO UPDATE SET last_confirmed_ms=CASE WHEN last_confirmed_ms>excluded.last_confirmed_ms+?4 THEN excluded.last_confirmed_ms ELSE max(last_confirmed_ms,excluded.last_confirmed_ms) END", params![name,version,now,CLOCK_SKEW_MS])?;
    let cleared = tx.execute(
        "UPDATE catalog_fast_lane SET stale_since_ms=NULL
         WHERE name=?1 AND version=?2 AND stale_since_ms IS NOT NULL",
        params![name, version],
    )?;
    Ok(cleared > 0)
}

/// A clean feed confirms even versions omitted from a delta. Update their
/// clocks without loading any signed status documents.
pub(crate) fn confirm_scope(
    tx: &Transaction<'_>,
    url: &str,
    scope: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    const VERSIONS: &str = "SELECT name,version FROM catalog_status
        WHERE registry_url=?1 AND substr(name,1,length(?2)+1)=?2||'/'";
    tx.execute(
        &format!("WITH versions AS ({VERSIONS})
                  INSERT INTO catalog_status_confirmation SELECT name,version,?3 FROM versions WHERE true
                  ON CONFLICT(name,version) DO UPDATE SET last_confirmed_ms=CASE
                  WHEN last_confirmed_ms>excluded.last_confirmed_ms+?4 THEN excluded.last_confirmed_ms
                  ELSE max(last_confirmed_ms,excluded.last_confirmed_ms) END"),
        params![url, scope, now, CLOCK_SKEW_MS],
    )?;
    let cleared = tx.execute(
        &format!(
            "UPDATE catalog_fast_lane SET stale_since_ms=NULL
                  WHERE stale_since_ms IS NOT NULL AND (name,version) IN ({VERSIONS})"
        ),
        params![url, scope],
    )?;
    Ok(cleared > 0)
}

pub(crate) fn stale_since(
    conn: &Connection,
    name: &str,
    version: &str,
) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        &format!("{PROTECTED} SELECT stale_since_ms FROM catalog_fast_lane f JOIN protected p USING(name,version) WHERE name=?1 AND version=?2 AND p.kind='flow'"),
        params![name, version],
        |r| r.get(0),
    )
    .optional()
    .map(Option::flatten)
}

/// Marks flows stale whose last confirmation is too old. After the clock was set
/// back, a saved time can lie in the future. The age of such a confirmation is
/// unknown, so the flow is stale until the next one. Such a lane entry starts
/// its grace period again, or the flow would stay stale after confirmation.
fn advance(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE catalog_fast_lane SET entered_at_ms=?1 WHERE entered_at_ms>?1+?2",
        params![now, CLOCK_SKEW_MS],
    )?;
    const FRESH_FROM: &str = "max(entered_at_ms,coalesce((SELECT last_confirmed_ms FROM catalog_status_confirmation c WHERE c.name=catalog_fast_lane.name AND c.version=catalog_fast_lane.version),entered_at_ms))";
    tx.execute(
        &format!(
            "UPDATE catalog_fast_lane SET stale_since_ms=min({FRESH_FROM}+?1,?2)
             WHERE stale_since_ms IS NULL AND (?2>={FRESH_FROM}+?1 OR {FRESH_FROM}>?2+?3)"
        ),
        params![STALE_AFTER_MS, now, CLOCK_SKEW_MS],
    )?;
    Ok(())
}

impl RegistryStore {
    /// Install a nonblocking invalidator shared by store clones. It runs after
    /// commit with no writer lock held and must not retain a strong store handle.
    pub fn set_catalog_change_listener(&self, listener: Listener) {
        *self.catalog_notifications.0.lock().unwrap() = Some(listener);
    }
    pub(crate) fn notify_catalog_change(&self) {
        let listener = self.catalog_notifications.0.lock().unwrap().clone();
        if let Some(listener) = listener {
            listener();
        }
    }
    pub fn catalog_next_freshness_deadline(&self) -> Result<Option<i64>, RegistryError> {
        self.read(|conn| conn.query_row(&format!("{PROTECTED} SELECT min(max(f.entered_at_ms,coalesce(c.last_confirmed_ms,f.entered_at_ms))+?1) FROM catalog_fast_lane f LEFT JOIN catalog_status_confirmation c USING(name,version) JOIN protected p USING(name,version) WHERE f.stale_since_ms IS NULL AND p.kind='flow'"),[STALE_AFTER_MS],|r|r.get(0)))
    }
    /// Only fields that change a consumer's hold decision belong in this watch
    /// snapshot. Signed reason text and confirmation-clock advances are not news.
    pub fn catalog_served_statuses(
        &self,
    ) -> Result<std::collections::BTreeMap<(String, String), serde_json::Value>, RegistryError>
    {
        self.read(|conn| {
            let pins = conn.prepare(&format!("{PROTECTED}
                SELECT name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint FROM protected
                UNION SELECT name,legacy_version,'memory-profile',legacy_manifest_sha256,
                             legacy_archive_sha256,legacy_publisher_fingerprint FROM project_pack
                      WHERE legacy_version IS NOT NULL"))?.query_map([], |r| Ok((
                PackIdentity { name:r.get(0)?,version:r.get(1)?,manifest_sha256:r.get(3)?,
                               archive_sha256:r.get(4)?,publisher_fingerprint:r.get(5)? },
                r.get::<_,String>(2)?,
            )))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut statuses = std::collections::BTreeMap::new();
            for (pack,kind) in pins {
                let mut served = if let Some(value) = crate::catalog_trust::effective_status(conn, &pack)? {
                    serde_json::json!({"state":value["state"],"blocked":crate::catalog_agent::status_blocks(&value)})
                } else { serde_json::Value::Null };
                if kind == "flow" && !served.is_null() {
                    if let Some(since) = stale_since(conn,&pack.name,&pack.version)? { served["stale_since_ms"] = serde_json::json!(since); }
                }
                let key = (pack.name,pack.version);
                // If two installed identities share a version, do not hide a block.
                if served["blocked"] == true || !statuses.get(&key).is_some_and(|s: &serde_json::Value| s["blocked"] == true) {
                    statuses.insert(key,served);
                }
            }
            Ok(statuses)
        })
    }
    pub fn catalog_fast_scopes(&self) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            let names = conn.prepare(&format!("{PROTECTED} SELECT DISTINCT f.name FROM catalog_fast_lane f JOIN protected p USING(name,version) WHERE p.kind='flow'"))?.query_map([],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(names.iter().filter_map(|n| entorhinal_catalog::names::map_name(n).ok().map(|n|format!("@{}",n.scope))).collect::<std::collections::BTreeSet<_>>().into_iter().collect())
        })
    }
    pub fn catalog_advance_freshness(&self, now: i64) -> Result<(), RegistryError> {
        self.catalog_transaction(|tx| advance(tx, now).map_err(store_error))
            .map_err(|e| RegistryError::Domain {
                code: "storage_error".into(),
                message: e.to_string(),
                detail: None,
            })
    }
    /// The poller reads verified manifests outside a store snapshot, then this
    /// transaction rechecks live pins before recording lane membership. Leaving
    /// and re-entering the lane starts a new grace period, even after a restart.
    pub fn catalog_sync_fast_lane(
        &self,
        pins: &[CatalogPin],
        now: i64,
    ) -> Result<(), RegistryError> {
        self.catalog_transaction(|tx| {
            let mut keep = std::collections::BTreeSet::new();
            for pin in pins {
                if pin.kind != entorhinal_catalog::Kind::Flow { continue; }
                let live: bool = tx.query_row(&format!("{PROTECTED} SELECT EXISTS(SELECT 1 FROM protected WHERE kind='flow' AND name=?1 AND version=?2 AND manifest_sha256=?3)"), params![pin.name,pin.version,pin.source.catalog().map(|d| &d.manifest_sha256)], |r| r.get(0)).map_err(store_error)?;
                if live {
                    keep.insert((pin.name.clone(),pin.version.clone()));
                    tx.execute("INSERT OR IGNORE INTO catalog_fast_lane(name,version,entered_at_ms) VALUES(?1,?2,?3)", params![pin.name,pin.version,now]).map_err(store_error)?;
                }
            }
            let held = tx.prepare("SELECT name,version FROM catalog_fast_lane").map_err(store_error)?.query_map([], |r| Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).map_err(store_error)?.collect::<rusqlite::Result<Vec<_>>>().map_err(store_error)?;
            for (name,version) in held {
                if !keep.contains(&(name.clone(),version.clone())) {
                    tx.execute("DELETE FROM catalog_fast_lane WHERE name=?1 AND version=?2", params![name,version]).map_err(store_error)?;
                }
            }
            // A confirmation before entry does not establish freshness in the
            // new lane. Never-confirmed versions use their entry's grace period.
            advance(tx,now).map_err(store_error)?;
            Ok(())
        }).map_err(|e| RegistryError::Domain { code:"storage_error".into(), message:e.to_string(), detail:None })
    }

    pub fn catalog_live_flow_pins(&self) -> Result<Vec<CatalogPin>, RegistryError> {
        self.read(|conn| {
            let mut pins = std::collections::BTreeMap::new();
            for pin in crate::catalog_install_target::protected_pins(conn)? {
                if pin.kind == entorhinal_catalog::Kind::Flow {
                    pins.insert((pin.name.clone(), pin.version.clone()), pin);
                }
            }
            Ok(pins.into_values().collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        catalog_install_target::tests::{pin, replace, selection},
        mutations::tests::Fixture,
    };

    #[test]
    fn catalog_freshness_entry_confirmation_boundary_and_exit() {
        let f = Fixture::new("catalog-freshness");
        let mut flow = pin("@example/flow");
        flow.kind = entorhinal_catalog::Kind::Flow;
        let mut skill = pin("@example/skill");
        skill.kind = entorhinal_catalog::Kind::Skill;
        replace(
            &f.store,
            selection(vec![flow.clone(), skill.clone()]),
            "flow-lock",
        );
        let flow = flow.exact_pin();
        let skill = skill.exact_pin();
        f.store
            .catalog_sync_fast_lane(&[flow.clone(), skill.clone()], 100)
            .unwrap();
        f.store.catalog_advance_freshness(900_099).unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            None
        );
        f.store.catalog_advance_freshness(900_100).unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            Some(900_100)
        );
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &skill.name, &skill.version))
                .unwrap(),
            None
        );
        f.store
            .catalog_transaction(|tx| {
                confirm(tx, &flow.name, &flow.version, 1_000_000).map_err(store_error)
            })
            .unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            None
        );
        f.store.catalog_advance_freshness(1_900_000).unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            Some(1_900_000)
        );
        f.store.catalog_sync_fast_lane(&[], 2_000_000).unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            None
        );
        f.store
            .catalog_sync_fast_lane(std::slice::from_ref(&flow), 3_000_000)
            .unwrap();
        f.store.catalog_advance_freshness(3_900_000).unwrap();
        assert_eq!(
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap(),
            Some(3_900_000)
        );
        let journal = f.store.verify().unwrap();
        assert!(journal.ok, "{journal:?}");
    }

    #[test]
    fn a_confirmation_dated_in_the_future_does_not_keep_a_flow_fresh() {
        let f = Fixture::new("catalog-freshness-clock-back");
        let mut flow = pin("@example/flow");
        flow.kind = entorhinal_catalog::Kind::Flow;
        replace(&f.store, selection(vec![flow.clone()]), "flow-lock");
        let flow = flow.exact_pin();
        let confirm_at = |now| {
            f.store
                .catalog_transaction(|tx| {
                    confirm(tx, &flow.name, &flow.version, now).map_err(store_error)
                })
                .unwrap();
        };
        let stale_at = |now| {
            f.store.catalog_advance_freshness(now).unwrap();
            f.store
                .read(|c| stale_since(c, &flow.name, &flow.version))
                .unwrap()
        };
        let ahead = 86_400_000;
        f.store
            .catalog_sync_fast_lane(std::slice::from_ref(&flow), ahead)
            .unwrap();
        confirm_at(ahead);
        assert_eq!(stale_at(ahead - CLOCK_SKEW_MS), None, "small clock change");

        let set_back = 1_000_000;
        assert_eq!(stale_at(set_back), Some(set_back));
        confirm_at(set_back + 1);
        assert_eq!(stale_at(set_back + 1), None, "confirmed on the new clock");
        assert_eq!(
            stale_at(set_back + STALE_AFTER_MS),
            None,
            "one millisecond before the deadline"
        );
        let deadline = set_back + 1 + STALE_AFTER_MS;
        assert_eq!(stale_at(deadline), Some(deadline));
    }
}
