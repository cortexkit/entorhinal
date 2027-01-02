//! Machine-local checkpoints for importing a registry into a different fleet.

use std::path::Path;

use cortexkit_store::DriveCacheFlush;
use cortexkit_store_types::StorageBackend;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::Value;

use crate::{mutations::domain, shared_entry::decode_error, RegistryError, RegistryStore};

pub(crate) mod data;
pub(crate) use data::{
    public_roots_payload, replay_roots, require_no_locally_archived_agents, LOCAL_ROOTS,
};
pub(crate) use data::{read_roots, Roots, ROOT_TABLES};
pub use data::{JoinImage, JoinPlan};

pub(crate) const V31_HUB_JOIN: &str = r#"
CREATE TABLE pending_join (
    id INTEGER PRIMARY KEY CHECK(id=1),
    hub_id TEXT NOT NULL,
    fleet_id TEXT NOT NULL,
    old_fleet_id TEXT NOT NULL,
    plan TEXT NOT NULL,
    step INTEGER NOT NULL CHECK(step >= 0)
);
CREATE TABLE hub_join_result (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    hub_id TEXT NOT NULL,
    report TEXT NOT NULL,
    id_changes TEXT NOT NULL,
    done_at_ms INTEGER NOT NULL
);
"#;

#[derive(Debug)]
pub struct PendingJoin {
    pub join_id: Option<String>,
    pub hub_id: String,
    pub fleet_id: String,
    pub old_fleet_id: String,
    pub plan: Value,
    pub step: i64,
}

pub enum HubStartup {
    OwnStart(crate::hub_own_start::OwnStart),
    Reconcile(crate::hub_reconcile::Incident, Option<i64>),
    Join(PendingJoin),
    Normal,
}

pub struct JoinResult {
    pub hub_id: String,
    pub report: Value,
    pub id_changes: Value,
    pub done_at_ms: i64,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct JoinHistoryEntry {
    pub seq: i64,
    pub hub_id: String,
    pub id_changes: Value,
    pub done_at_ms: i64,
}

pub const PENDING_WRITES_MESSAGE: &str = "this computer has changes not yet confirmed by its previous hub; switch back to it, let them finish, then join again";

pub(crate) fn read_join_history(conn: &Connection) -> rusqlite::Result<Vec<JoinHistoryEntry>> {
    let mut statement = conn
        .prepare("SELECT seq,hub_id,id_changes,done_at_ms FROM hub_join_result ORDER BY seq ASC")?;
    let joins = statement.query_map([], |row| {
        Ok(JoinHistoryEntry {
            seq: row.get(0)?,
            hub_id: row.get(1)?,
            id_changes: serde_json::from_str(&row.get::<_, String>(2)?).map_err(decode_error)?,
            done_at_ms: row.get(3)?,
        })
    })?;
    joins.collect()
}

/// Every write to the previous hub that is not settled yet. The join's reset
/// deletes `hub_attempt` and `agent_move` progress without settling it, so
/// each kind blocks the join: identity-log entries, residence takes and
/// releases, role preferences and move records alike (any `hub_attempt` with
/// no outcome), and every open move, archive or restore checkpoint, which may
/// still owe the old fleet a residence write.
///
/// Role leases and a computer's notices about itself don't count. They owe
/// the old fleet nothing, because a lease runs out by itself and the next
/// notice replaces the last one. Nobody settles one that a stop of the
/// program interrupted, since the next start sends a new one, so counting
/// them would block the join for ever.
fn pending_writes(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT (SELECT count(*) FROM pending_entry) +
                (SELECT count(*) FROM hub_attempt WHERE outcome IS NULL
                  AND step NOT IN ('role.renew','role.acquire','role.handback',
                                   'node.advertise','nodehold.publish')) +
                (SELECT count(*) FROM agent_move
                  WHERE step NOT IN ('released','aborted','done','taken_over'))",
        [],
        |row| row.get(0),
    )
}

fn unsettled(count: i64) -> RegistryError {
    RegistryError::Domain {
        code: "pending_writes".into(),
        message: PENDING_WRITES_MESSAGE.into(),
        detail: Some(serde_json::json!({"count": count})),
    }
}

impl RegistryStore {
    pub fn record_empty_hub_join(&self, hub: &str, now: i64) -> Result<bool, RegistryError> {
        let mut report = serde_json::json!({"hub_id":hub,"agents":[],"projects":[],"workspaces":[],"profile_differs":false,"dropped_pins":[],"dropped_packages":[],"fleet_computers":[]});
        report["report_digest"] =
            entorhinal_catalog::sha256_hex(crate::shared_entry::canonical_bytes(&report)).into();
        report["state"] = "done".into();
        report["summary"] = serde_json::json!([]);
        self.db
            .with_conn_fenced(|tx| {
                Ok(tx.execute(
                    "INSERT INTO hub_join_result(hub_id,report,id_changes,done_at_ms)
              SELECT ?1,?2,'[]',?3 WHERE NOT EXISTS(
                  SELECT 1 FROM (SELECT hub_id FROM hub_join_result ORDER BY seq DESC LIMIT 1)
                   WHERE hub_id=?1)",
                    params![hub, report.to_string(), now],
                )? == 1)
            })
            .map_err(RegistryError::Store)
    }

    pub fn require_hub_join_settled(&self) -> Result<(), RegistryError> {
        match self.read(pending_writes)? {
            0 => Ok(()),
            count => Err(unsettled(count)),
        }
    }

    pub fn pending_hub_join(&self) -> Result<Option<PendingJoin>, RegistryError> {
        self.read(pending_join)
    }

    /// Read the startup checkpoints together so a reconcile fence takes
    /// precedence without an extra store read on every catch-up retry.
    pub fn hub_startup_checkpoint(&self) -> Result<HubStartup, RegistryError> {
        self.read(|conn| {
            if let Some(start) = crate::hub_own_start::pending(conn)? {
                return Ok(HubStartup::OwnStart(start));
            }
            if let Some(incident) = crate::hub_reconcile::incident(conn)? {
                let base = conn.query_row(
                    "SELECT hub_log_base FROM identity_log_state WHERE id=1",
                    [],
                    |r| r.get(0),
                )?;
                return Ok(HubStartup::Reconcile(incident, base));
            }
            if crate::hub_leave::reserved(conn)? || crate::hub_own_start::held(conn)? {
                return Ok(HubStartup::Normal);
            }
            Ok(pending_join(conn)?.map_or(HubStartup::Normal, HubStartup::Join))
        })
    }

    pub fn hub_join_result(&self) -> Result<Option<JoinResult>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT hub_id,report,id_changes,done_at_ms FROM hub_join_result ORDER BY seq DESC LIMIT 1",
                [],
                |row| {
                    Ok(JoinResult {
                        hub_id: row.get(0)?,
                        report: serde_json::from_str(&row.get::<_, String>(1)?).map_err(decode_error)?,
                        id_changes: serde_json::from_str(&row.get::<_, String>(2)?).map_err(decode_error)?,
                        done_at_ms: row.get(3)?,
                    })
                },
            ).optional()
        })
    }

    /// Completed joins in sequence order, read together in one snapshot.
    pub fn hub_join_history(&self) -> Result<Vec<JoinHistoryEntry>, RegistryError> {
        self.read(read_join_history)
    }

    pub fn begin_hub_join(
        &self,
        hub: &str,
        fleet: &str,
        old_fleet: &str,
        plan: &Value,
    ) -> Result<bool, RegistryError> {
        let join_id = crate::hub_leave::new_id()?;
        self.db
            .with_conn_fenced(|tx| {
                if crate::hub_leave::reserved(tx)? || crate::hub_own_start::held(tx)? {
                    return Ok(Err(crate::hub_leave::held()));
                }
                let count = pending_writes(tx)?;
                if count != 0 {
                    return Ok(Err(unsettled(count)));
                }
                if fleet != old_fleet {
                    if let Some(error) = check_mail_restrictions(tx, plan)? {
                        return Ok(Err(error));
                    }
                }
                let inserted = tx.execute(
                    "INSERT INTO pending_join(id,hub_id,fleet_id,old_fleet_id,plan,step,join_id)
                     VALUES(1,?1,?2,?3,?4,0,?5) ON CONFLICT(id) DO NOTHING",
                    params![hub, fleet, old_fleet, plan.to_string(), join_id],
                )? == 1;
                if inserted {
                    crate::hub_move::observe_switch(tx, hub)?;
                }
                Ok(Ok(inserted))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn advance_hub_join(&self, from: i64, to: i64) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| step(tx, from, to))
            .map_err(RegistryError::Store)
    }

    /// Withdraw a confirmed join that is still at checkpoint 0, before any key
    /// adoption, reset or fleet write is recorded. Returns false when no join
    /// is pending at that checkpoint.
    pub fn cancel_hub_join(&self) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if crate::hub_leave::reserved(tx)? || crate::hub_own_start::held(tx)? {
                    return Ok(Err(crate::hub_leave::held()));
                }
                Ok(Ok(tx.execute(
                    "DELETE FROM pending_join WHERE id=1 AND step=0",
                    [],
                )? == 1))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn reset_for_hub_join(&self, from: i64, to: i64) -> Result<(), RegistryError> {
        self.with_reconcile_and_where_changes(|tx| {
            let count = pending_writes(tx)?;
            if count != 0 {
                return Ok(Err(unsettled(count)));
            }
            if let Some(saved) = pending_join(tx)? {
                if saved.fleet_id != saved.old_fleet_id {
                    if let Some(error) = check_mail_restrictions(tx, &saved.plan)? {
                        return Ok(Err(error));
                    }
                }
            }
            step(tx, from, to)?;
            reset(tx)?;
            Ok(Ok(()))
        })
        .map_err(RegistryError::Store)?
    }

    pub fn finish_hub_join(
        &self,
        from: i64,
        report: &Value,
        ids: &Value,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if tx.execute(
                    "INSERT INTO hub_join_result(hub_id,report,id_changes,done_at_ms)
                 SELECT hub_id,?1,?2,?3 FROM pending_join WHERE id=1 AND step=?4",
                    params![report.to_string(), ids.to_string(), now, from],
                )? != 1
                {
                    return Err(bad_step());
                }
                tx.execute("DELETE FROM pending_join WHERE id=1", [])?;
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    /// Take a consistent SQLite copy through the leased store. All writes used
    /// to replay the selected fleet are then made against this separate file.
    pub fn open_hub_join_preview(&self, path: &Path) -> Result<RegistryStore, RegistryError> {
        let path = path.to_str().ok_or_else(|| {
            RegistryError::Database("hub join preview path is not valid UTF-8".into())
        })?;
        // VACUUM INTO preserves the source's owner row, so only change the path.
        let mut descriptor = (*self.descriptor).clone();
        descriptor.backend = StorageBackend::Sqlite { path: path.into() };
        self.db
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [path]))
            .map_err(RegistryError::Store)?;
        // Join previews and key-fetch copies are discarded, also after a
        // crash, so nothing written to them has to reach the disk. Every flush
        // would make the person wait, and a slow disk takes long for each.
        let preview = RegistryStore::open_with_marked_migrations_and_flush(
            &descriptor,
            &crate::MIGRATIONS,
            crate::HARMLESS_MIGRATIONS,
            Some(DriveCacheFlush::Off),
        )?;
        preview
            .db
            .with_conn(|conn| conn.pragma_update(None, "synchronous", "OFF"))
            .map_err(RegistryError::Store)?;
        preview
            .db
            .with_conn_fenced(reset)
            .map_err(RegistryError::Store)?;
        Ok(preview)
    }

    /// Older streams can start with an ordinary journal entry rather than the
    /// framed projection snapshot. In that case the stream has no base offset.
    pub fn initialize_hub_join_replay(&self, hub_id: &str) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if tx.execute("UPDATE identity_log_state SET state='enabled',hub_log_base=0,installed_hub_id=?1
                WHERE id=1 AND state='disabled' AND hub_log_base IS NULL", [hub_id])? == 1 {
                for op in ["agent.cutover", "identity_log.enable"] {
                    crate::mutations::append(tx, op, &serde_json::json!({}), "log", None, 0, "entorhinal")?;
                }
            }
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn finish_hub_join_replay(&self, hub: &str) -> Result<(), RegistryError> {
        let changed = self
            .db
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE identity_log_state SET installed_hub_id=?1
                        WHERE id=1 AND state='enabled' AND installed_hub_id IS NOT ?1",
                    [hub],
                )
            })
            .map_err(RegistryError::Store)?;
        if changed != 0 {
            self.notify_restore_fleet();
        }
        Ok(())
    }
}

fn check_mail_restrictions(
    conn: &rusqlite::Connection,
    plan: &Value,
) -> rusqlite::Result<Option<RegistryError>> {
    let restricted = conn
        .prepare(
            "SELECT agent_id FROM mail_restriction
         WHERE agent_id IN (SELECT value->>'agent_id' FROM json_each(?1)) ORDER BY agent_id",
        )?
        .query_map([plan["report"]["agents"].to_string()], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    Ok(mail_restricted_agents_refusal(restricted))
}

fn mail_restricted_agents_refusal(agent_ids: Vec<String>) -> Option<RegistryError> {
    (!agent_ids.is_empty()).then(|| RegistryError::Domain {
        code: "join_mail_restricted_agents_present".into(),
        message: "Some of this computer's Fonsos can read assigned mail only, and syncing can't carry that limit over.".into(),
        detail: Some(serde_json::json!({"agent_ids":agent_ids})),
    })
}

fn pending_join(conn: &Connection) -> rusqlite::Result<Option<PendingJoin>> {
    conn.query_row(
        "SELECT hub_id,fleet_id,old_fleet_id,plan,step,join_id FROM pending_join WHERE id=1",
        [],
        |row| {
            Ok(PendingJoin {
                hub_id: row.get(0)?,
                fleet_id: row.get(1)?,
                old_fleet_id: row.get(2)?,
                plan: serde_json::from_str(&row.get::<_, String>(3)?).map_err(decode_error)?,
                step: row.get(4)?,
                join_id: row.get(5)?,
            })
        },
    )
    .optional()
}

fn bad_step() -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(domain(
        "join_report_changed",
        "the pending join changed",
    )))
}

fn step(tx: &Transaction<'_>, from: i64, to: i64) -> rusqlite::Result<()> {
    if tx.execute(
        "UPDATE pending_join SET step=?1 WHERE id=1 AND step=?2",
        params![to, from],
    )? == 1
    {
        Ok(())
    } else {
        Err(bad_step())
    }
}

pub(crate) fn reset(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    crate::hub_reconcile::require_no_pending_reconcile(tx)?;
    crate::hub_recovery::clear(tx)?;
    crate::store_origin::clear_local_projections(tx, true)?;
    crate::mail_assignments::clear_local(tx)?;
    tx.execute_batch(
        "DELETE FROM registry_journal;
         DELETE FROM relocate_root_receipt;
         DELETE FROM catalog_default_install_genesis;
         DELETE FROM catalog_default_install_failure;
         DELETE FROM catalog_install_pending_proof;
         DELETE FROM pending_entry;
         DELETE FROM hub_attempt;
         DELETE FROM hub_local_reply;
         DELETE FROM hub_log_writer;
         DELETE FROM hub_log_entry;
         DELETE FROM hub_anchor;
         DELETE FROM hub_membership_scan;
         DELETE FROM hub_kv_cache;
         DELETE FROM hub_move_admission;
         DELETE FROM hub_seed_epoch_marker;
         DELETE FROM hub_committed_epoch;
         DELETE FROM hub_epoch_requeue;
         DELETE FROM hub_epoch_status;
         DELETE FROM hub_held_epoch;
         UPDATE identity_log_state SET state='disabled',last_applied_position=0,last_seen_head=0,
             hub_log_base=NULL,hub_ready=0,installed_hub_id=NULL,hub_move_hold_until_ms=NULL,
              hub_move_hold_key=CASE WHEN hub_move_persistent=1 THEN hub_move_hold_key END,
              enable_id=NULL,enable_snapshot_digest=NULL,enable_parts=NULL
         WHERE id=1;",
    )
}

#[cfg(test)]
mod tests;
