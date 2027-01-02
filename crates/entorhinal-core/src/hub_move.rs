//! The installed hub and admission hold are local registry state, not journal entries.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::{borrow::Cow, collections::BTreeSet};

use crate::sql_integer::to_i64;
use crate::{RegistryError, RegistryStore};

mod target_member;

const HOLD_MS: i64 = 30 * 60 * 1_000;

pub struct HubMoveStatus {
    pub installed_hub_id: Option<String>,
    pub backfill_complete: bool,
    pub hold_until_ms: Option<i64>,
    pub persistent: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HubMoveAdmission {
    Admitted(i64),
    Persistent,
    Held(i64),
    RequestKeyReused,
    AgentMoveOpen(Vec<String>),
    RecoveryOpen(String),
    BackfillIncomplete,
    TargetNotJoined {
        machine_id: Option<String>,
        name: Option<String>,
        local: bool,
    },
}

pub struct MoveRequest<'a> {
    pub key: &'a str,
    pub target: Option<Option<&'a str>>,
    pub own: Option<&'a str>,
    pub target_must_be_member: bool,
    pub hub_offline: bool,
    pub own_lists: Option<OwnLists<'a>>,
}

pub struct OwnLists<'a> {
    pub join_id: Option<&'a str>,
    pub selected: Option<&'a crate::hub_leave::SelectedHub>,
    pub observed: bool,
}

impl<'a> From<&'a str> for MoveRequest<'a> {
    fn from(key: &'a str) -> Self {
        Self {
            key,
            target: None,
            own: None,
            target_must_be_member: false,
            hub_offline: false,
            own_lists: None,
        }
    }
}

impl MoveRequest<'_> {
    fn target_key(&self) -> Cow<'_, str> {
        if let Some(own) = &self.own_lists {
            let mut key = format!(
                "{}{}",
                crate::hub_own_start::PREFIX,
                self.target.flatten().unwrap_or_default()
            );
            if let Some(join_id) = own.join_id {
                key.push(':');
                key.push_str(join_id);
            }
            return key.into();
        }
        match self.target {
            None => "".into(),
            Some(None) if self.target_must_be_member => "member:null".into(),
            Some(None) => "null".into(),
            // Legacy stored targets are empty, "null", or a bare machine ID.
            Some(Some(target)) if self.target_must_be_member => format!("member:{target}").into(),
            Some(Some(target)) => target.into(),
        }
    }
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

pub(crate) fn hold_active(conn: &Connection, now: i64) -> rusqlite::Result<bool> {
    Ok(admission_held(conn, now)? || committed_hold(conn)?)
}

pub(crate) fn admission_held(conn: &Connection, now: i64) -> rusqlite::Result<bool> {
    Ok(active_hold(conn, now)?.is_some() || persistent_key(conn)?.is_some())
}

fn persistent_key(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT hub_move_hold_key FROM identity_log_state WHERE id=1 AND hub_move_persistent=1",
        [],
        |r| r.get(0),
    )
    .optional()
}

fn committed_hold(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_move_committed_hold)",
        [],
        |r| r.get(0),
    )
}

fn clear_hold(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE identity_log_state SET hub_move_hold_until_ms=NULL, hub_move_hold_key=NULL,
             hub_move_persistent=0 WHERE id=1",
        [],
    )?;
    Ok(())
}

pub(crate) fn clear_committed_hold(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM hub_move_committed_hold", [])?;
    Ok(())
}

pub(crate) fn observe_switch(conn: &Connection, target: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM hub_move_committed_hold WHERE request_key IN (
             SELECT request_key FROM hub_move_receipt WHERE target_hub_id=?1)
           AND request_key NOT IN (SELECT request_key FROM hub_own_start)",
        [target],
    )?;
    Ok(())
}

pub(crate) fn settle_hub_install(conn: &Connection, target: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE identity_log_state SET installed_hub_id=?1,
         hub_move_hold_until_ms=NULL,
         hub_move_hold_key=CASE WHEN hub_move_persistent=1 THEN hub_move_hold_key END
         WHERE id=1",
        [target],
    )?;
    observe_switch(conn, target)
}

pub(crate) fn rebase_hub_cache(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM hub_kv_cache", [])?;
    conn.execute("UPDATE hub_epoch_status SET revision=1", [])?;
    conn.execute("DELETE FROM hub_seed_epoch_marker", [])?;
    Ok(())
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

fn recovery_open(
    conn: &Connection,
    request: &MoveRequest<'_>,
) -> rusqlite::Result<Option<HubMoveAdmission>> {
    if request.hub_offline && request.own_lists.is_none() {
        return Ok(None);
    }
    let Some(hub) = installed_id(conn)? else {
        return Ok(None);
    };
    if !crate::hub_recovery::open_on(conn, &hub)? {
        return Ok(None);
    }
    // Evidence stays with the old group when this computer joins a different
    // one. Moving the group's main computer would strand that evidence.
    if let Some(Some(target)) = request.target {
        let own = request.own.filter(|id| crate::member_box::valid_id(id));
        let own = own
            .map(str::to_owned)
            .or(crate::member_box::own_row(conn)?.map(|row| row.box_id));
        if own.as_deref() != Some(target)
            && !crate::hub_store::active_hub_members(conn)?.contains(target)
        {
            return Ok(None);
        }
    }
    Ok(Some(HubMoveAdmission::RecoveryOpen(hub)))
}

impl RegistryStore {
    pub fn hub_move_held(&self, now_ms: i64) -> Result<bool, RegistryError> {
        self.read(|conn| hold_active(conn, now_ms))
    }

    pub fn hub_move_status(&self, now_ms: i64) -> Result<HubMoveStatus, RegistryError> {
        self.read(|conn| {
            Ok(HubMoveStatus {
                installed_hub_id: installed_id(conn)?,
                backfill_complete: readiness(conn)?,
                hold_until_ms: active_hold(conn, now_ms)?,
                persistent: persistent_key(conn)?.is_some() || committed_hold(conn)?,
            })
        })
    }

    pub fn hub_move_admission_precheck<'a>(
        &self,
        request: impl Into<MoveRequest<'a>>,
        now_ms: i64,
    ) -> Result<Option<HubMoveAdmission>, RegistryError> {
        let request = request.into();
        self.check_own_start_request(&request)?;
        self.read(
            |conn| match target_member::precheck(conn, &request, now_ms)? {
                Ok(None) => Ok(Ok(recovery_open(conn, &request)?)),
                other => Ok(other),
            },
        )?
    }

    pub fn admit_hub_move<'a>(
        &self,
        request: impl Into<MoveRequest<'a>>,
        now_ms: i64,
        live: Option<Vec<String>>,
    ) -> Result<HubMoveAdmission, RegistryError> {
        let request = request.into();
        self.check_own_start_request(&request)?;
        self.db.with_conn_fenced(|tx| {
            match target_member::precheck(tx, &request, now_ms)? {
                Ok(None) => (),
                Ok(Some(result)) => return Ok(Ok(result)),
                Err(e) => return Ok(Err(e)),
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
                return Ok(Ok(HubMoveAdmission::AgentMoveOpen(cuts.into_iter().collect())));
            }
            if let Some(refusal) = recovery_open(tx, &request)? {
                return Ok(Ok(refusal));
            }
            if let Some(own) = &request.own_lists {
                if let Err(error) = crate::hub_own_start::check_admission(tx, request.own, own.join_id, own.selected, own.observed)? {
                    return Ok(Err(error));
                }
            } else if !readiness(tx)? {
                return Ok(Ok(HubMoveAdmission::BackfillIncomplete));
            }
            let own = request.own.filter(|own| crate::member_box::valid_id(own));
            let cross_fleet = match request.target {
                None => false,
                Some(None) => true,
                Some(Some(target)) => !request.target_must_be_member && own != Some(target)
                    && !crate::hub_store::active_hub_members(tx)?.contains(target),
            };
            if cross_fleet {
                let own = own.map(str::to_owned).or(crate::member_box::own_row(tx)?.map(|row| row.box_id));
                let Some(own) = own else {
                    return Ok(Err(crate::mutations::domain("hub_not_ready", "this computer's machine id is not known yet; retry")));
                };
                if let Err(e) = crate::hub_join::require_no_locally_archived_agents(tx, &own)? {
                    return Ok(Err(e));
                }
            }
            let persistent = request.own_lists.is_some() || cross_fleet || committed_hold(tx)?;
            let until = now_ms.saturating_add(HOLD_MS);
            tx.execute(
                "UPDATE identity_log_state SET hub_move_hold_until_ms=?1, hub_move_hold_key=?2,
                     hub_move_persistent=?3 WHERE id=1",
                params![(!persistent).then_some(until), request.key, persistent],
            )?;
            tx.execute("INSERT INTO hub_move_admission(request_key,hold_until_ms,target,persistent) VALUES(?1,?2,?3,?4)", params![request.key, until, request.target_key().as_ref(), persistent])?;
            Ok(Ok(if persistent { HubMoveAdmission::Persistent } else { HubMoveAdmission::Admitted(until) }))
        }).map_err(RegistryError::Store)?
    }

    fn check_own_start_request(&self, request: &MoveRequest<'_>) -> Result<(), RegistryError> {
        if request.own_lists.is_none() {
            return Ok(());
        }
        if request.target.flatten() != request.own
            || request.target.flatten().is_none()
            || request.target_must_be_member
            || !request.own.is_some_and(crate::member_box::valid_id)
        {
            return Err(crate::mutations::domain(
                "invalid_request",
                "Choose this computer as your main computer.",
            ));
        }
        if let Some(fence) = self.fence() {
            return Err(fence.refusal());
        }
        if self.pending_restore_hub_start()?.is_some()
            || crate::store_restore::read_restore_undone(self.store_folder())
                .map_err(|error| RegistryError::Database(error.to_string()))?
                .is_some()
        {
            return Err(crate::mutations::domain(
                "recovery_open",
                "Let this computer finish taking back the restore first.",
            ));
        }
        Ok(())
    }

    pub fn cancel_hub_move(
        &self,
        now_ms: i64,
        expected_key: Option<&str>,
        callosum: bool,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if let Some(key) = expected_key {
                    if let Some(start) = crate::hub_own_start::pending(tx)?.filter(|start| start.request_key == key) {
                        if !callosum {
                            return Ok(Err(crate::hub_leave::held()));
                        }
                        if start.step != crate::hub_own_start::WAITING {
                            return Ok(Err(crate::hub_leave::not_cancellable()));
                        }
                        tx.execute("DELETE FROM hub_own_start WHERE request_key=?1", [key])?;
                        tx.execute("DELETE FROM hub_move_committed_hold WHERE request_key=?1", [key])?;
                        tx.execute("UPDATE hub_move_receipt SET committed=0,target_hub_id=NULL WHERE request_key=?1", [key])?;
                        return Ok(Ok(true));
                    }
                }
                if callosum {
                    if let Some(key) = expected_key {
                        if move_receipt(tx, key)?.is_some_and(|(committed, _)| committed) {
                            return Ok(Err(crate::hub_leave::not_cancellable()));
                        }
                        tx.execute("INSERT OR IGNORE INTO hub_move_receipt(request_key,committed) VALUES(?1,0)", [key])?;
                    }
                }
                if let Some(owner) = persistent_key(tx)? {
                    if !callosum || Some(owner.as_str()) != expected_key {
                        return Ok(Err(crate::hub_leave::held()));
                    }
                    clear_hold(tx)?;
                    return Ok(Ok(true));
                }
                let live = active_hold_with_key(tx, now_ms)?;
                if !callosum && committed_hold(tx)? && live.is_none() {
                    return Ok(Err(crate::hub_leave::held()));
                }
                if let Some(expected) = expected_key {
                    if !live
                        .as_ref()
                        .is_some_and(|(_, key)| key.as_deref() == Some(expected))
                    {
                        return Ok(Ok(false));
                    }
                }
                clear_hold(tx)?;
                Ok(Ok(live.is_some()))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn commit_hub_move(
        &self,
        key: &str,
        target: Option<&str>,
        now: i64,
        join_target: Option<&str>,
    ) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            let own_lists = own_start_key(tx, key)?;
            match move_receipt(tx, key)? {
                Some((false, _)) => return Ok(Err(crate::hub_leave::reused())),
                Some((true, Some(saved))) if target != Some(saved.as_str()) => return Ok(Err(crate::hub_leave::reused())),
                Some((true, Some(_))) => (),
                Some((true, None)) => {
                    tx.execute("UPDATE hub_move_receipt SET target_hub_id=?2 WHERE request_key=?1", params![key, target])?;
                }
                None => {
                    let persistent = persistent_key(tx)?;
                    if persistent.as_deref() != Some(key) {
                        return Ok(Err(if persistent.is_some() || active_hold(tx, now)?.is_some() {
                            crate::hub_leave::held()
                        } else {
                            crate::hub_leave::no_join()
                        }));
                    }
                    tx.execute("INSERT INTO hub_move_receipt VALUES(?1,1,?2)", params![key, target])?;
                    tx.execute(
                        "INSERT INTO hub_move_committed_hold VALUES(1,?1) ON CONFLICT(id) DO UPDATE SET request_key=excluded.request_key",
                        [key],
                    )?;
                    clear_hold(tx)?;
                    if own_lists {
                        crate::hub_own_start::commit(tx, key)?;
                    }
                }
            }
            if own_lists {
                return Ok(Ok(()));
            }
            if let Some(target) = target {
                let matched = join_target == Some(target)
                    || installed_id(tx)?.as_deref() == Some(target)
                    || tx.query_row("SELECT EXISTS(SELECT 1 FROM pending_join WHERE hub_id=?1)", [target], |r| r.get::<_, bool>(0))?;
                if matched {
                    // A replay of an older receipt cannot release a newer hold.
                    tx.execute("DELETE FROM hub_move_committed_hold WHERE request_key=?1", [key])?;
                }
            }
            Ok(Ok(()))
        }).map_err(RegistryError::Store)?
    }

    pub fn observe_hub_join_for_move(&self, hub: &str) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| observe_switch(tx, hub))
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
        let changed = self.db.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE identity_log_state SET installed_hub_id=?1 WHERE id=1 AND installed_hub_id IS NULL",
                [id],
            )
        }).map_err(RegistryError::Store)?;
        if changed != 0 {
            self.notify_restore_fleet();
        }
        Ok(())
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
            if installed_id(tx)?.as_deref() != Some(expected) || crate::hub_leave::reserved(tx)? {
                return Ok(false);
            }
            settle_hub_install(tx, new_id)?;
            rebase_hub_cache(tx)?;
            tx.execute(
                "INSERT INTO hub_seed_epoch_marker(id,hub_id,epoch)
                 SELECT 1,?1,json_extract(body,'$.e') FROM hub_committed_epoch
                 WHERE json_type(body,'$.e')='integer'",
                [new_id],
            )?;
            Ok(true)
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

pub(crate) fn installed_id(conn: &Connection) -> rusqlite::Result<Option<String>> {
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
    request: &MoveRequest<'_>,
    now_ms: i64,
) -> rusqlite::Result<Result<Option<HubMoveAdmission>, RegistryError>> {
    if request.own_lists.is_some() {
        if let Some(fence) = crate::computer_replacement::read_fence(conn)? {
            return Ok(Err(fence.refusal()));
        }
    }
    if crate::hub_leave::reserved(conn)? {
        return Ok(Err(crate::hub_leave::held()));
    }
    let key = request.key;
    if move_receipt(conn, key)?.is_some_and(|(committed, _)| !committed) {
        return Ok(Ok(Some(HubMoveAdmission::RequestKeyReused)));
    }
    let persistent = persistent_key(conn)?;
    let live = active_hold_with_key(conn, now_ms)?;
    if let Some((saved_target, until, was_persistent)) = conn
        .query_row(
            "SELECT target,hold_until_ms,persistent FROM hub_move_admission WHERE request_key=?1",
            [key],
            |r| Ok((r.get::<_, String>(0)?, r.get(1)?, r.get::<_, bool>(2)?)),
        )
        .optional()?
    {
        let still_held = persistent.as_deref() == Some(key)
            || live
                .as_ref()
                .is_some_and(|(_, owner)| owner.as_deref() == Some(key))
            || conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM hub_move_committed_hold WHERE request_key=?1)",
                [key],
                |r| r.get::<_, bool>(0),
            )?
            || (request.own_lists.is_some()
                && move_receipt(conn, key)?.is_some_and(|(committed, _)| committed));
        return Ok(Ok(Some(
            if still_held && saved_target == request.target_key().as_ref() {
                if was_persistent {
                    HubMoveAdmission::Persistent
                } else {
                    HubMoveAdmission::Admitted(until)
                }
            } else {
                HubMoveAdmission::RequestKeyReused
            },
        )));
    }
    if persistent.is_some() || crate::hub_own_start::held(conn)? {
        return Ok(Err(crate::hub_leave::held()));
    }
    Ok(Ok(live.map(|(until, _)| HubMoveAdmission::Held(until))))
}

pub(crate) fn own_start_key(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_move_admission WHERE request_key=?1 AND target GLOB 'own-lists:*')",
        [key], |r| r.get(0),
    )
}

fn move_receipt(conn: &Connection, key: &str) -> rusqlite::Result<Option<(bool, Option<String>)>> {
    conn.query_row(
        "SELECT committed,target_hub_id FROM hub_move_receipt WHERE request_key=?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

#[cfg(test)]
mod tests;
