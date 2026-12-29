//! The installed hub and admission hold are local registry state, not journal entries.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::sql_integer::to_i64;
use crate::{RegistryError, RegistryStore};

const HOLD_MS: i64 = 30 * 60 * 1_000;

pub struct HubMoveStatus {
    pub installed_hub_id: Option<String>,
    pub backfill_complete: bool,
    pub hold_until_ms: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HubMoveAdmission {
    Admitted(i64),
    Held(i64),
    RequestKeyReused,
    AgentMoveOpen(Vec<String>),
    BackfillIncomplete,
}

pub struct HubSeedValue {
    pub key: String,
    pub bytes: Vec<u8>,
    pub body: Value,
}

pub struct HubEpochReseedRace {
    pub base: u64,
    pub mint_id: String,
    pub removals: Vec<Value>,
}

pub(crate) fn seed_mint_matches(
    conn: &Connection,
    base: u64,
    mint_id: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_seed_epoch_marker m JOIN identity_log_state s USING(id)
          WHERE m.hub_id=s.installed_hub_id AND m.epoch=?1 AND m.own_mint=?2)",
        params![to_i64(base)?, mint_id],
        |r| r.get(0),
    )
}

pub(crate) fn active_hold(conn: &Connection, now_ms: i64) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT hub_move_hold_until_ms FROM identity_log_state WHERE id=1",
        [],
        |r| r.get::<_, Option<i64>>(0),
    )
    .map(|value| value.filter(|until| *until > now_ms))
}

fn readiness(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(crate::hub_store::log_wire_complete(conn)?
        && conn.query_row(
            "SELECT state = 'disabled' OR EXISTS (SELECT 1 FROM hub_committed_epoch)
             FROM identity_log_state WHERE id=1",
            [],
            |r| r.get::<_, bool>(0),
        )?)
}

impl RegistryStore {
    pub fn hub_move_held(&self, now_ms: i64) -> Result<bool, RegistryError> {
        self.read(|conn| Ok(active_hold(conn, now_ms)?.is_some()))
    }

    pub fn hub_move_status(&self, now_ms: i64) -> Result<HubMoveStatus, RegistryError> {
        self.read(|conn| {
            Ok(HubMoveStatus {
                installed_hub_id: installed_id(conn)?,
                backfill_complete: readiness(conn)?,
                hold_until_ms: active_hold(conn, now_ms)?,
            })
        })
    }

    pub fn hub_move_admission_precheck(
        &self,
        key: &str,
        now_ms: i64,
    ) -> Result<Option<HubMoveAdmission>, RegistryError> {
        self.read(|conn| existing_admission(conn, key, now_ms))
    }

    pub fn admit_hub_move(
        &self,
        key: &str,
        now_ms: i64,
        live: Option<Vec<String>>,
    ) -> Result<HubMoveAdmission, RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if let Some(result) = existing_admission(tx, key, now_ms)? {
                return Ok(result);
            }
            let mut query = tx.prepare(
                "SELECT cut_id FROM agent_move WHERE step NOT IN ('released','aborted','done','taken_over')
                 UNION
                 SELECT substr(key,6) FROM hub_kv_cache WHERE ?1 AND key GLOB 'move.*' AND body IS NOT NULL
                   AND COALESCE(json_extract(body,'$.state'),'') NOT IN ('released','aborted')
                 ORDER BY 1",
            )?;
            let mut cuts = query.query_map([live.is_none()], |r| r.get(0))?.collect::<Result<BTreeSet<String>, _>>()?;
            cuts.extend(live.into_iter().flatten());
            if !cuts.is_empty() {
                return Ok(HubMoveAdmission::AgentMoveOpen(cuts.into_iter().collect()));
            }
            if !readiness(tx)? {
                return Ok(HubMoveAdmission::BackfillIncomplete);
            }
            let until = now_ms.saturating_add(HOLD_MS);
            tx.execute(
                "UPDATE identity_log_state SET hub_move_hold_until_ms=?1, hub_move_hold_key=?2 WHERE id=1",
                params![until, key],
            )?;
            tx.execute("INSERT INTO hub_move_admission VALUES(?1,?2)", params![key, until])?;
            Ok(HubMoveAdmission::Admitted(until))
        }).map_err(RegistryError::Store)
    }

    pub fn cancel_hub_move(
        &self,
        now_ms: i64,
        expected_key: Option<&str>,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let live = active_hold_with_key(tx, now_ms)?;
                if let Some(expected) = expected_key {
                    if !live
                        .as_ref()
                        .is_some_and(|(_, key)| key.as_deref() == Some(expected))
                    {
                        return Ok(false);
                    }
                }
                tx.execute(
                    "UPDATE identity_log_state SET hub_move_hold_until_ms=NULL, hub_move_hold_key=NULL WHERE id=1",
                    [],
                )?;
                Ok(live.is_some())
            })
            .map_err(RegistryError::Store)
    }

    /// Restore a wall-clock deadline on a monotonic clock, never extending it
    /// beyond a full hold if the wall clock moved backwards during downtime.
    pub fn hub_move_clock_floor(&self) -> Result<Option<i64>, RegistryError> {
        self.read(
            |conn| Ok(active_hold(conn, i64::MIN)?.map(|until| until.saturating_sub(HOLD_MS))),
        )
    }

    pub fn installed_hub_id(&self) -> Result<Option<String>, RegistryError> {
        self.read(installed_id)
    }

    pub fn record_first_hub_id(&self, id: &str) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET installed_hub_id=?1 WHERE id=1 AND installed_hub_id IS NULL",
                [id],
            )?;
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn hub_seed_values(&self) -> Result<Vec<HubSeedValue>, RegistryError> {
        self.read(|conn| {
            let mut rows = conn.prepare(
                "SELECT 'epoch', value, body FROM hub_committed_epoch
                 UNION ALL
                 SELECT key, value, body FROM hub_kv_cache WHERE body IS NOT NULL AND (
                    key GLOB 'residence.*' OR key GLOB 'roleprefer.*' OR
                    (key GLOB 'move.*' AND json_extract(body,'$.state') NOT IN ('released','aborted'))
                 ) ORDER BY 1",
            )?;
            let values = rows.query_map([], |r| {
                let body: String = r.get(2)?;
                Ok(HubSeedValue {
                    key: r.get(0)?, bytes: r.get(1)?,
                    body: serde_json::from_str(&body).map_err(crate::shared_entry::decode_error)?,
                })
            })?.collect();
            values
        })
    }

    pub fn install_hub_id(&self, expected: &str, new_id: &str) -> Result<bool, RegistryError> {
        self.with_where_changes(|tx| {
            let installed = tx.execute(
                "UPDATE identity_log_state SET installed_hub_id=?1, hub_move_hold_until_ms=NULL,
                 hub_move_hold_key=NULL
                 WHERE id=1 AND installed_hub_id=?2",
                params![new_id, expected],
            )? != 0;
            if installed {
                tx.execute("DELETE FROM hub_kv_cache", [])?;
                tx.execute("UPDATE hub_epoch_status SET revision=1", [])?;
                tx.execute("DELETE FROM hub_seed_epoch_marker", [])?;
                tx.execute(
                    "INSERT INTO hub_seed_epoch_marker(id,hub_id,epoch)
                     SELECT 1,?1,json_extract(body,'$.e') FROM hub_committed_epoch
                     WHERE json_type(body,'$.e')='integer'",
                    [new_id],
                )?;
            }
            Ok(installed)
        })
        .map_err(RegistryError::Store)
    }

    pub fn note_hub_seed_mint(
        &self,
        installed: &str,
        base: u64,
        mint_id: &str,
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE hub_seed_epoch_marker SET own_mint=?2 WHERE epoch=?1 AND hub_id=?3
                 AND hub_id=(SELECT installed_hub_id FROM identity_log_state WHERE id=1)",
                    params![to_i64(base)?, mint_id, installed],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn matches_hub_seed_mint(&self, base: u64, mint_id: &str) -> Result<bool, RegistryError> {
        self.read(|conn| seed_mint_matches(conn, base, mint_id))
    }

    pub fn requeued_hub_removals(&self) -> Result<Vec<Value>, RegistryError> {
        self.read(|conn| {
            let mut rows =
                conn.prepare("SELECT removal FROM hub_epoch_requeue ORDER BY removal")?;
            let values = rows
                .query_map([], |row| {
                    serde_json::from_str(&row.get::<_, String>(0)?)
                        .map_err(crate::shared_entry::decode_error)
                })?
                .collect();
            values
        })
    }

    pub fn finish_requeued_hub_removal(&self, removal: &Value) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM hub_epoch_requeue WHERE removal=?1",
                    [removal.to_string()],
                )?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }
}

fn installed_id(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT installed_hub_id FROM identity_log_state WHERE id=1",
        [],
        |r| r.get(0),
    )
}

fn active_hold_with_key(
    conn: &Connection,
    now_ms: i64,
) -> rusqlite::Result<Option<(i64, Option<String>)>> {
    conn.query_row(
        "SELECT hub_move_hold_until_ms, hub_move_hold_key FROM identity_log_state WHERE id=1",
        [],
        |r| {
            let until = r.get::<_, Option<i64>>(0)?.filter(|u| *u > now_ms);
            let key = r.get(1)?;
            Ok(until.map(|until| (until, key)))
        },
    )
}

fn existing_admission(
    conn: &Connection,
    key: &str,
    now_ms: i64,
) -> rusqlite::Result<Option<HubMoveAdmission>> {
    let live = active_hold_with_key(conn, now_ms)?;
    if let Some((until, owner)) = &live {
        if owner.as_deref() == Some(key) {
            return Ok(Some(HubMoveAdmission::Admitted(*until)));
        }
    }
    if replay(conn, key)?.is_some() {
        return Ok(Some(HubMoveAdmission::RequestKeyReused));
    }
    Ok(live.map(|(until, _)| HubMoveAdmission::Held(until)))
}

fn replay(conn: &Connection, key: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT hold_until_ms FROM hub_move_admission WHERE request_key=?1",
        [key],
        |r| r.get(0),
    )
    .optional()
}

#[cfg(test)]
mod tests;
