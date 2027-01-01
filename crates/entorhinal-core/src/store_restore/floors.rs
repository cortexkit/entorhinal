use std::{collections::BTreeMap, path::Path};

use rusqlite::{params_from_iter, types::Value, Connection, OptionalExtension, Transaction};

use crate::{hub_store, open_immutable_store, RegistryError, RegistryStore};

use super::RestoreFleet;

/// Copy floors, not trust settings, from the flushed destination under the writer lease.
pub(super) fn preserve(
    staged: &RegistryStore,
    live: &Path,
    fleet: &RestoreFleet,
) -> Result<(), RegistryError> {
    let Ok(live) = open_immutable_store(live) else {
        return Ok(());
    };
    let Ok(schema) = crate::check_schema_compatibility(&live) else {
        return Ok(());
    };
    if !schema.can_serve() {
        return Ok(());
    }
    let version = schema.migrated.recorded;
    let roles = if version >= 26 {
        rows::<2>(&live, "SELECT role,gen FROM role_gen_high_water").unwrap_or_default()
    } else {
        Vec::new()
    };
    let catalog = if version >= 11 {
        catalog_floors(&live).unwrap_or_default()
    } else {
        CatalogFloors::default()
    };
    let epoch = if version >= 30
        && hub_store::fleet_identity(&live).ok().flatten() == fleet.id
        && fleet.id.is_some()
    {
        rows::<3>(
            &live,
            "SELECT value,body,json_extract(body,'$.e') FROM hub_committed_epoch",
        )
        .unwrap_or_default()
        .pop()
    } else {
        None
    };
    drop(live);

    staged
        .db
        .with_conn_fenced(move |tx| {
            for role in roles {
                tx.execute(
                    "INSERT INTO role_gen_high_water VALUES(?1,?2)
                        ON CONFLICT(role) DO UPDATE SET gen=max(gen,excluded.gen)",
                    params_from_iter(role),
                )?;
            }
            if let Some(record) = epoch {
                tx.execute(
                    "INSERT INTO hub_committed_epoch SELECT 1,?1,?2 WHERE ?3 > 0
                        ON CONFLICT(id) DO UPDATE SET value=excluded.value,body=excluded.body
                        WHERE ?3 > json_extract(hub_committed_epoch.body,'$.e')",
                    params_from_iter(record),
                )?;
            }
            catalog.apply(tx)
        })
        .map_err(RegistryError::Store)
}

fn rows<const N: usize>(conn: &Connection, sql: &str) -> rusqlite::Result<Vec<[Value; N]>> {
    let mut statement = conn.prepare(sql)?;
    let records = statement
        .query_map([], |row| {
            let mut values = std::array::from_fn(|_| Value::Null);
            for (i, value) in values.iter_mut().enumerate() {
                *value = row.get(i)?;
            }
            Ok(values)
        })?
        .collect();
    records
}

type Chains = BTreeMap<String, Vec<[Value; 5]>>;

fn chains(conn: &Connection) -> rusqlite::Result<Chains> {
    let mut chains = BTreeMap::new();
    for [url, chain_index, key_id, public_key, statement, valid_from] in rows(
        conn,
        "SELECT registry_url,chain_index,key_id,public_key,statement,valid_from
         FROM catalog_registry_key ORDER BY registry_url,chain_index",
    )? {
        if let Value::Text(url) = url {
            chains.entry(url).or_insert_with(Vec::new).push([
                chain_index,
                key_id,
                public_key,
                statement,
                valid_from,
            ]);
        }
    }
    Ok(chains)
}

#[derive(Default)]
struct CatalogFloors {
    chains: Chains,
    statuses: Vec<[Value; 9]>,
    feeds: Vec<[Value; 4]>,
}

fn catalog_floors(conn: &Connection) -> rusqlite::Result<CatalogFloors> {
    Ok(CatalogFloors {
        chains: chains(conn)?,
        statuses: rows(conn, "SELECT name,version,registry_url,sequence,changed_at,published_at,signer_index,canonical,signature FROM catalog_status WHERE registry_url IS NOT NULL")?,
        feeds: rows(conn, "SELECT scope,registry_url,feed_seq,etag FROM catalog_feed")?,
    })
}

impl CatalogFloors {
    fn apply(self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let staged = chains(tx)?;
        let matching = |registry: &Value| {
            matches!(registry, Value::Text(url)
            if self.chains.get(url).is_some_and(|chain| staged.get(url) == Some(chain)))
        };
        let mut skipped = 0;
        let mut changed = false;
        for row in self.statuses {
            let existing = tx
                .query_row(
                    "SELECT sequence,registry_url FROM catalog_status WHERE name=?1 AND version=?2",
                    [&row[0], &row[1]],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Value>(1)?)),
                )
                .optional()?;
            if existing
                .as_ref()
                .is_some_and(|(held, _)| matches!(&row[3], Value::Integer(live) if held >= live))
            {
                continue;
            }
            if matching(&row[2]) && existing.is_none_or(|(_, registry)| registry == row[2]) {
                tx.execute(
                    "DELETE FROM catalog_starter_proof WHERE name=?1 AND version=?2",
                    [&row[0], &row[1]],
                )?;
                tx.execute("INSERT INTO catalog_status VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                            ON CONFLICT(name,version) DO UPDATE SET registry_url=excluded.registry_url,
                              sequence=excluded.sequence,changed_at=excluded.changed_at,published_at=excluded.published_at,
                              signer_index=excluded.signer_index,canonical=excluded.canonical,signature=excluded.signature", params_from_iter(row))?;
                changed = true;
            } else {
                skipped += 1;
            }
        }
        for row in self.feeds {
            let existing = tx
                .query_row(
                    "SELECT feed_seq FROM catalog_feed WHERE scope=?1 AND registry_url=?2",
                    [&row[0], &row[1]],
                    |row| row.get::<_, Value>(0),
                )
                .optional()?;
            if existing.is_some_and(|seq| matches!((seq, &row[2]), (Value::Integer(held), Value::Integer(live)) if held >= *live)) {
                continue;
            }
            if matching(&row[1]) && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_scope_map WHERE scope=?1 AND registry_url=?2)", [&row[0], &row[1]], |r| r.get::<_, bool>(0),
            )? {
                tx.execute("INSERT INTO catalog_feed VALUES(?1,?2,?3,?4)
                            ON CONFLICT(scope) DO UPDATE SET feed_seq=excluded.feed_seq,etag=excluded.etag", params_from_iter(row))?;
            } else {
                skipped += 1;
            }
        }
        if changed {
            crate::catalog_install_target::apply_status_effects(tx)?;
        }
        if skipped > 0 {
            eprintln!("warning: could not retain {skipped} catalog restore floors with different registry trust");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mutations::tests::Fixture;

    #[test]
    fn store_restore_floors_never_lower_role_generations() {
        let live = Fixture::new("restore-floors-live");
        let staged = Fixture::new("restore-floors-staged");
        live.store
            .db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO role_gen_high_water VALUES('weather',19),('calendar',2);",
                )
            })
            .unwrap();
        staged
            .store
            .db
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "INSERT INTO role_gen_high_water VALUES('weather',7),('calendar',8);",
                )
            })
            .unwrap();
        let snapshot = live.root.join("floors.db");
        live.store
            .db
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()]))
            .unwrap();
        preserve(&staged.store, &snapshot, &RestoreFleet::default()).unwrap();
        assert_eq!(staged.store.role_gen_high_water("weather").unwrap(), 19);
        assert_eq!(staged.store.role_gen_high_water("calendar").unwrap(), 8);
    }
}
