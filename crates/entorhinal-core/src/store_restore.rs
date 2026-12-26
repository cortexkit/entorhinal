//! Core store adoption for restoring onto a replacement computer.
//!
//! A restored backup belongs to a machine that may no longer exist. Shared
//! entities (agents, projects, workspaces, catalog pins) keep their identities,
//! while machine-local execution state, fleet membership caches, and (on a new
//! computer) local folder paths must not survive. The reset is journaled as
//! `store.adopt` so `verify` and `rebuild` replay it identically.

use std::sync::atomic::Ordering;

use rusqlite::{params, Connection, Transaction};
use serde::{Deserialize, Serialize};

use crate::{RegistryError, RegistryStore};

/// A non-retired, non-merged Fonso (agent) as reported to restore callers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveFonso {
    pub agent_id: String,
    pub name: String,
}

/// Read-only summary of the Fonsos (agents) and entities a store would bring back or
/// currently holds. Used by restore `--check` for both `comes_back` and
/// `here_now` without mutating the database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreInventory {
    pub fonsos: Vec<LiveFonso>,
    pub projects: u64,
    pub workspaces: u64,
    pub packages: u64,
}

fn inspect_inventory(conn: &Connection) -> rusqlite::Result<RestoreInventory> {
    let mut statement = conn.prepare(
        "SELECT agent_id, name FROM agent WHERE terminal_reason IS NULL ORDER BY agent_id",
    )?;
    let mut fonsos = statement
        .query_map([], |row| {
            Ok(LiveFonso {
                agent_id: row.get(0)?,
                name: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    fonsos.sort_by(|a, b| a.agent_id.cmp(&b.agent_id));
    drop(statement);

    let projects: u64 = conn.query_row("SELECT COUNT(*) FROM project", [], |row| {
        crate::sql_integer::unsigned(row, 0)
    })?;
    let workspaces: u64 = conn.query_row("SELECT COUNT(*) FROM workspace", [], |row| {
        crate::sql_integer::unsigned(row, 0)
    })?;
    let packages: u64 = conn.query_row("SELECT COUNT(*) FROM catalog_install_pin", [], |row| {
        crate::sql_integer::unsigned(row, 0)
    })?;
    Ok(RestoreInventory {
        fonsos,
        projects,
        workspaces,
        packages,
    })
}

pub fn inspect_store_inventory(conn: &Connection) -> Result<RestoreInventory, RegistryError> {
    inspect_inventory(conn).map_err(RegistryError::from)
}

/// Clear journal-derived projections that describe a computer or fleet the
/// restored store must not keep believing.
///
/// Fleet membership and per-machine observations (`member_name`, `member_box`,
/// `folder_presence`) belong to the old computer's hub presence and are cleared
/// in every mode. On a new computer (`this_computer == false`), local checkout
/// paths and folder approvals from the old machine's filesystem are cleared too
/// so no `/Users/<old-user>/...` path remains in a live table. Shared entity
/// tables keep their original rows and IDs here; `store.adopt` replay calls this
/// same function so `rebuild()` converges on exactly this state.
pub(crate) fn clear_restore_projections(
    tx: &Transaction<'_>,
    this_computer: bool,
) -> rusqlite::Result<()> {
    tx.execute_batch(
        "DELETE FROM hub_membership;
        DELETE FROM member_name;
        DELETE FROM member_box;
        DELETE FROM folder_presence;
        DELETE FROM catalog_default_install_fleet;",
    )?;
    if !this_computer {
        tx.execute_batch(
            "DELETE FROM root_approval;
            DELETE FROM workspace_root_approval;
            DELETE FROM root_binding;
            DELETE FROM retired_binding;
            DELETE FROM root_owned_remotes;
            DELETE FROM workspace_root;
            DELETE FROM derived_root_parent;
            DELETE FROM project_root;",
        )?;
    }
    Ok(())
}

/// Drop progress and checkpoints that only make sense for the previous fleet.
pub(crate) fn reset_identity_log(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE identity_log_state SET state='disabled',last_applied_position=0,last_seen_head=0,enable_parts=NULL,hub_log_base=NULL,hub_ready=0,enable_id=NULL,enable_snapshot_digest=NULL,installed_hub_id=NULL,hub_move_hold_until_ms=NULL WHERE id=1",
        [],
    )?;
    Ok(())
}

impl RegistryStore {
    pub fn restore_inventory(&self) -> Result<RestoreInventory, RegistryError> {
        self.read(inspect_inventory)
    }

    /// Adopt a restored backup store for a replacement restore.
    ///
    /// Clears machine-local and in-flight tables (preserving consent and audit
    /// records on `this_computer == true`), resets identity-log and default-install
    /// state, clears stale fleet/path projections, journals `store.adopt` with
    /// `restoreMode`, and removes `store_origin` so startup stamps the new
    /// daemon's `machine_id` learned from `HELLO_ACK` rather than trusting the
    /// backup or `restore.json` for local identity.
    pub fn apply_replacement_restore(
        &self,
        source_machine_id: &str,
        restore_run: &str,
        this_computer: bool,
        now: i64,
    ) -> Result<RestoreInventory, RegistryError> {
        let mut replacement = self.replacement.write().expect("replacement lock");
        let inventory = self
            .db
            .with_conn_fenced(|tx| {
                for table in crate::store_origin::LOCAL_TABLES {
                    if this_computer
                        && matches!(
                            *table,
                            "consent_grant" | "catalog_publisher_grant" | "agent_audit"
                        )
                    {
                        continue;
                    }
                    tx.execute(&format!("DELETE FROM {table}"), [])?;
                }
                // Re-seed singleton settings and clear machine-specific install
                // errors and first-boot default-install markers.
                tx.execute("INSERT INTO move_setting(id,lid_close_moves) VALUES(1,0)", [])?;
                tx.execute(
                    "UPDATE catalog_install_marker SET error_code=NULL WHERE id=1",
                    [],
                )?;
                tx.execute("DELETE FROM catalog_default_install_genesis", [])?;
                // Created lazily by the catalog poller, so older stores may lack it.
                let has_poll_clock: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_poll_clock')",
                    [],
                    |row| row.get(0),
                )?;
                if has_poll_clock {
                    tx.execute("DELETE FROM catalog_poll_clock", [])?;
                }

                clear_restore_projections(tx, this_computer)?;

                // Detach from the old fleet's identity log; a later join or hub
                // bootstrap starts from a clean disabled state.
                reset_identity_log(tx)?;

                let payload = serde_json::json!({
                    "storeMachineId": source_machine_id,
                    "restoreRun": restore_run,
                    "restoreMode": if this_computer { "same_computer" } else { "last_computer" },
                });
                tx.execute(
                    "INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin) VALUES('store.adopt',?1,'restore',?2,'direct','local','here')",
                    params![payload.to_string(), now],
                )?;

                // Leave provenance unstamped until check_store_origin observes the
                // running daemon's machine_id over HELLO_ACK.
                tx.execute("DELETE FROM store_origin", [])?;
                inspect_inventory(tx)
            })
            .map_err(RegistryError::Store)?;
        *replacement = None;
        self.foreign.store(false, Ordering::Release);
        Ok(inventory)
    }
}
