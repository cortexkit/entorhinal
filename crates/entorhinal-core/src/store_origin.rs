//! Store provenance is machine-local. Adoption that clears state records that
//! reset in the journal, so replay cannot resurrect the previous machine's approvals.
use crate::{RegistryError, RegistryStore};
use rusqlite::{params, OptionalExtension, Transaction};
use std::sync::atomic::Ordering;

pub(crate) const V14_STORE_ORIGIN: &str =
    "CREATE TABLE store_origin(machine_id TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL);";

/// Clear journal-derived local authority. A previously shared registry must be
/// empty to rejoin the log, so that form also resets the shared projections.
pub(crate) fn clear_local_projections(
    tx: &Transaction<'_>,
    reset_shared: bool,
) -> rusqlite::Result<()> {
    if reset_shared {
        tx.execute_batch("PRAGMA defer_foreign_keys=ON;")?;
        for table in crate::derived_tables::DERIVED_TABLES {
            tx.execute(&format!("DELETE FROM {table}"), [])?;
        }
        return Ok(());
    }
    tx.execute_batch(
        "DELETE FROM root_approval;
        DELETE FROM root_binding;
        DELETE FROM retired_binding;
        DELETE FROM workspace_root;
        DELETE FROM root_owned_remotes;
        UPDATE derived_root_parent SET source_root=NULL, registration_epoch=NULL;",
    )
}

/// Non-journaled observations, authority and execution checkpoints. Child rows
/// precede their parents. Shared catalog pins are deliberately not included.
pub(crate) const LOCAL_TABLES: &[&str] = &[
    "self_identity",
    "agent_move",
    "agent_waiting",
    "project_folder_job",
    "move_setting",
    "session_network",
    "session_binding",
    "pack_seed_progress",
    "pack_seed_attempt",
    "pending_entry",
    "pending_join",
    "hub_join_result",
    "consent_write_plan",
    "consent_request",
    "consent_feed_cursor",
    "consent_grant",
    "agent_audit",
    "catalog_install_ack",
    "catalog_install_approval",
    "catalog_install_pending_proof",
    "catalog_install_source_failure",
    "catalog_default_install_failure",
    "catalog_generation",
    "catalog_prepared",
    "catalog_plan",
    "catalog_transition",
    "catalog_review_v2_attempt",
    "catalog_review_v2",
    "user_request",
    "catalog_starter_proof",
    "catalog_status",
    "catalog_publisher_revocation",
    "catalog_status_confirmation",
    "catalog_fast_lane",
    "catalog_update_poll",
    "catalog_feed",
    "catalog_defaults",
    "catalog_scope_map",
    "catalog_registry_key",
    "catalog_registry",
    "catalog_registry_opt_out",
    "catalog_publisher_grant",
    "catalog_audit",
];

impl RegistryStore {
    pub fn is_foreign(&self) -> bool {
        self.foreign.load(Ordering::Acquire)
    }

    /// Compare provenance before startup work. Folder identities may learn
    /// from this machine's filesystem only after the daemon confirms the origin.
    /// An absent daemon id never invents or changes an origin. Returns the store id.
    pub fn check_store_origin(
        &self,
        daemon: Option<&str>,
        now: i64,
    ) -> Result<Option<String>, RegistryError> {
        let origin = self
            .db
            .with_conn_fenced(|tx| {
                let mut origin: Option<String> = tx
                    .query_row("SELECT machine_id FROM store_origin", [], |r| r.get(0))
                    .optional()?;
                if origin.is_none() {
                    if let Some(id) = daemon {
                        tx.execute("INSERT INTO store_origin VALUES(?1,?2)", params![id, now])?;
                        origin = Some(id.to_owned());
                    }
                }
                if daemon.is_some() && daemon == origin.as_deref() {
                    crate::workspace_approval::maintain_identities(tx, now)?;
                    crate::binding::maintain_identities(tx, now)?;
                }
                Ok(origin)
            })
            .map_err(RegistryError::Store)?;
        self.foreign.store(
            daemon.zip(origin.as_deref()).is_some_and(|(a, b)| a != b),
            Ordering::Release,
        );
        Ok(origin)
    }

    /// Called only after module admission and operator confirmation. Unless
    /// `same_machine` is set, the adoption journal entry and state clearing
    /// commit atomically with the new provenance. The journal itself is kept.
    pub fn adopt_store(
        &self,
        daemon: &str,
        same_machine: bool,
        now: i64,
    ) -> Result<(), RegistryError> {
        let adopted = self.db.with_conn_fenced(|tx| {
            let origin: Option<String> = tx.query_row("SELECT machine_id FROM store_origin", [], |r| r.get(0)).optional()?;
            let Some(origin) = origin.filter(|id| id != daemon) else { return Ok(false); };
            if !same_machine {
                let reset_shared: bool = tx.query_row("SELECT state<>'disabled' FROM identity_log_state WHERE id=1", [], |r|r.get(0))?;
                for table in LOCAL_TABLES {
                    tx.execute(&format!("DELETE FROM {table}"), [])?;
                }
                clear_local_projections(tx, reset_shared)?;
                tx.execute("INSERT INTO move_setting(id,lid_close_moves) VALUES(1,0)", [])?;
                // This table is created lazily by the catalog poller.
                let poll_clock = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_poll_clock')", [], |r|r.get::<_,bool>(0))?;
                if poll_clock { tx.execute("DELETE FROM catalog_poll_clock", [])?; }
                tx.execute("UPDATE identity_log_state SET state='disabled',last_applied_position=0,last_seen_head=0,enable_parts=NULL WHERE id=1", [])?;
                tx.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin) VALUES('store.adopt',?1,'operator',?2,'direct','local','here')", params![serde_json::json!({"storeMachineId":origin,"daemonMachineId":daemon,"resetShared":reset_shared}).to_string(),now])?;
            }
            tx.execute("DELETE FROM store_origin", [])?;
            tx.execute("INSERT INTO store_origin VALUES(?1,?2)", params![daemon,now])?;
            if same_machine {
                crate::workspace_approval::maintain_identities(tx, now)?;
                crate::binding::maintain_identities(tx, now)?;
            }
            Ok(true)
        }).map_err(RegistryError::Store)?;
        if !adopted {
            return Err(RegistryError::Domain {
                code: "store_not_foreign".into(),
                message: "store does not belong to another machine".into(),
                detail: None,
            });
        }
        self.foreign.store(false, Ordering::Release);
        Ok(())
    }
}
