use std::path::PathBuf;

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::{mutations::domain, RegistryError, RegistryStore};

pub(crate) const V92_HUB_OWN_START: &str = "
CREATE TABLE hub_own_start (
    id INTEGER PRIMARY KEY CHECK(id=1),
    request_key TEXT NOT NULL,
    step INTEGER NOT NULL CHECK(step BETWEEN 0 AND 3),
    old_hub_id TEXT,
    old_fleet_id TEXT,
    renewing_hub_id TEXT,
    new_hub_id TEXT
);";

pub const WAITING: i64 = 0;
pub const RENEWING: i64 = 1;
pub const PREPARING_KEYS: i64 = 2;
pub const WRITING_SNAPSHOT: i64 = 3;

pub struct OwnStart {
    pub request_key: String,
    pub step: i64,
    pub old_hub_id: Option<String>,
    pub old_fleet_id: Option<String>,
    pub renewing_hub_id: Option<String>,
    pub new_hub_id: Option<String>,
}

pub(crate) const PREFIX: &str = "own-lists:";

pub(crate) fn pending(conn: &Connection) -> rusqlite::Result<Option<OwnStart>> {
    conn.query_row(
        "SELECT request_key,step,old_hub_id,old_fleet_id,renewing_hub_id,new_hub_id FROM hub_own_start WHERE id=1",
        [],
        |r| {
            Ok(OwnStart {
                request_key: r.get(0)?,
                step: r.get(1)?,
                old_hub_id: r.get(2)?,
                old_fleet_id: r.get(3)?,
                renewing_hub_id: r.get(4)?,
                new_hub_id: r.get(5)?,
            })
        },
    )
    .optional()
}

pub(crate) fn held(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hub_own_start UNION ALL
           SELECT 1 FROM identity_log_state s JOIN hub_move_admission a ON a.request_key=s.hub_move_hold_key
             WHERE s.hub_move_persistent=1 AND a.target GLOB 'own-lists:*')",
        [],
        |r| r.get(0),
    )
}

pub(crate) fn commit(tx: &Transaction<'_>, key: &str) -> rusqlite::Result<()> {
    let old_fleet = crate::hub_store::fleet_identity(tx).optional()?.flatten();
    let installed = crate::hub_move::installed_id(tx)?;
    tx.execute(
        "INSERT INTO hub_own_start VALUES(1,?1,0,?2,?3,NULL,NULL)",
        params![key, installed, old_fleet],
    )?;
    tx.execute("DELETE FROM pending_join WHERE step=0", [])?;
    Ok(())
}

pub(crate) fn check_admission(
    conn: &Connection,
    own: Option<&str>,
    join_id: Option<&str>,
    selected: Option<&crate::hub_leave::SelectedHub>,
    join_observed: bool,
) -> rusqlite::Result<Result<(), RegistryError>> {
    if let Some(fence) = crate::computer_replacement::read_fence(conn)? {
        return Ok(Err(fence.refusal()));
    }
    if held(conn)? {
        return Ok(Err(crate::hub_leave::held()));
    }
    if crate::hub_reconcile::incident(conn)?.is_some() {
        return Ok(Err(domain(
            "recovery_open",
            "Finish fixing the sync problem first.",
        )));
    }
    let step = conn
        .query_row("SELECT step FROM pending_join WHERE id=1", [], |r| {
            r.get::<_, i64>(0)
        })
        .optional()?;
    if step.is_some_and(|step| step != 0) {
        return Ok(Err(crate::hub_leave::not_cancellable()));
    }
    let open = step.is_some() || join_observed;
    match (join_id, selected) {
        (None, _) if !open => Ok(Ok(())),
        (None, _) => Ok(Err(crate::hub_leave::changed())),
        (Some(join_id), Some(selected)) => {
            match crate::hub_leave::own_list_candidate(conn, own, selected)? {
                Ok(candidate) if candidate.binding.join_id == join_id => Ok(Ok(())),
                Ok(_) => Ok(Err(crate::hub_leave::changed())),
                Err(_) if !open => Ok(Err(crate::hub_leave::no_join())),
                Err(error) => Ok(Err(error)),
            }
        }
        (Some(_), None) if !open => Ok(Err(crate::hub_leave::no_join())),
        (Some(_), None) => Ok(Err(crate::hub_leave::changed())),
    }
}

fn changed() -> RegistryError {
    domain("hub_changed", "The main computer changed. Trying again.")
}

impl RegistryStore {
    pub fn pending_hub_own_start(&self) -> Result<Option<OwnStart>, RegistryError> {
        self.read(pending)
    }

    pub fn hub_own_start_held(&self) -> Result<bool, RegistryError> {
        self.read(held)
    }

    pub fn advance_hub_own_start(
        &self,
        key: &str,
        from: i64,
        to: i64,
        pin: Option<&str>,
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if let Some(fence) = crate::computer_replacement::read_fence(tx)? {
                    return Ok(Err(fence.refusal()));
                }
                if tx.execute(
                    "UPDATE hub_own_start SET step=?3,
                    renewing_hub_id=CASE ?3 WHEN 0 THEN NULL WHEN 1 THEN ?4 ELSE renewing_hub_id END,
                   new_hub_id=CASE WHEN ?3=2 THEN ?4 ELSE new_hub_id END
                   WHERE request_key=?1 AND step=?2",
                    params![key, from, to, pin],
                )? != 1
                {
                    return Ok(Err(changed()));
                }
                Ok(Ok(()))
            })
            .map_err(RegistryError::Store)?
    }

    pub fn backup_before_hub_own_start(
        &self,
        key: &str,
        now: i64,
    ) -> Result<PathBuf, RegistryError> {
        let digest = entorhinal_catalog::sha256_hex(key.as_bytes());
        let name = format!("store.db.pre-own-start-{now}-{}", &digest[..8]);
        let path = self.store_folder().join(&name);
        let temp = self.store_folder().join(format!("{name}.tmp"));
        let _ = std::fs::remove_file(&temp);
        self.preserve_local_database_copy(&temp)?;
        #[cfg(windows)]
        let _ = std::fs::remove_file(&path);
        std::fs::rename(&temp, &path).map_err(crate::hub_reconcile::backup_io)?;
        #[cfg(unix)]
        std::fs::File::open(self.store_folder())
            .and_then(|folder| folder.sync_all())
            .map_err(crate::hub_reconcile::backup_io)?;
        Ok(path)
    }

    pub fn switch_for_hub_own_start(
        &self,
        key: &str,
        enable_id: &str,
        own_box: &str,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.with_reconcile_and_where_changes(|tx| {
            if let Some(fence) = crate::computer_replacement::read_fence(tx)? {
                return Ok(Err(fence.refusal()));
            }
            if tx.execute(
                "UPDATE hub_own_start SET step=?3 WHERE request_key=?1 AND step=?2",
                params![key, PREPARING_KEYS, WRITING_SNAPSHOT],
            )? != 1
            {
                return Ok(Err(changed()));
            }
            tx.execute("DELETE FROM first_list_place", [])?;
            crate::first_list_place::capture(tx, own_box)?;
            clear_old_log(tx)?;
            crate::mutations::append(
                tx,
                "hub.own_start",
                &serde_json::json!({}),
                "local",
                None,
                now,
                "entorhinal",
            )?;
            crate::enable_state::begin_hub_enable_tx(tx, enable_id, own_box)?;
            Ok(Ok(()))
        })
        .map_err(RegistryError::Store)?
    }
}

fn clear_old_log(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    for table in crate::computer_replacement::KEPT_HISTORY_CLEAR_TABLES
        .iter()
        .copied()
        .chain([
            "hub_kv_cache",
            "hub_membership_scan",
            "hub_attempt_send",
            "hub_attempt",
            "hub_local_reply",
            "pending_entry",
            "hub_seed_epoch_marker",
            "hub_epoch_requeue",
            "hub_join_result",
        ])
    {
        tx.execute(&format!("DELETE FROM {table}"), [])?;
    }
    // Keep the journal for rebuilding local folders and approvals. Membership
    // and folder claims describe the old group and must not be replayed into the new one.
    clear_old_projection(tx)?;
    crate::store_restore::reset_identity_log(tx)
}

pub(crate) fn clear_old_projection(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute_batch(
        "DELETE FROM hub_membership; DELETE FROM member_box; DELETE FROM folder_presence;
        DELETE FROM mail_computer_ack; DELETE FROM catalog_default_install_fleet;",
    )
}

pub(crate) fn finish(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute("DELETE FROM hub_move_committed_hold WHERE request_key IN (SELECT request_key FROM hub_own_start WHERE step=?1)", [WRITING_SNAPSHOT])?;
    tx.execute(
        "DELETE FROM hub_own_start WHERE step=?1",
        [WRITING_SNAPSHOT],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
