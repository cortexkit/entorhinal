//! Store provenance is machine-local. Adoption that clears state records that
//! reset in the journal, so replay cannot resurrect the previous machine's approvals.
use crate::{binding, workspace_approval, RegistryError, RegistryStore};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::sync::atomic::Ordering;
use std::time::Instant;

pub(crate) const V14_STORE_ORIGIN: &str =
    "CREATE TABLE store_origin(machine_id TEXT NOT NULL, recorded_at_ms INTEGER NOT NULL);";

pub(crate) fn recorded_origin(conn: &Connection) -> rusqlite::Result<Option<String>> {
    conn.query_row("SELECT machine_id FROM store_origin", [], |row| row.get(0))
        .optional()
}

#[derive(Default)]
struct IdentityCandidates {
    workspaces: Vec<workspace_approval::IdentityCandidate>,
    projects: Vec<binding::IdentityCandidate>,
}

#[derive(Default)]
struct IdentityRefresh {
    workspaces: Vec<(
        workspace_approval::IdentityCandidate,
        workspace_approval::FolderIdentity,
    )>,
    projects: Vec<(
        binding::IdentityCandidate,
        workspace_approval::FolderIdentity,
    )>,
}

impl IdentityCandidates {
    fn read(conn: &Connection) -> rusqlite::Result<Self> {
        Ok(Self {
            workspaces: workspace_approval::identity_candidates(conn)?,
            projects: binding::identity_candidates(conn)?,
        })
    }

    fn observe(self, deadline: Option<Instant>) -> IdentityRefresh {
        let time_left = || deadline.is_none_or(|deadline| Instant::now() < deadline);
        IdentityRefresh {
            workspaces: self
                .workspaces
                .into_iter()
                .take_while(|_| time_left())
                .filter_map(|row| row.observe().map(|live| (row, live)))
                .collect(),
            projects: self
                .projects
                .into_iter()
                .take_while(|_| time_left())
                .filter_map(|row| row.observe().map(|live| (row, live)))
                .collect(),
        }
    }
}

impl IdentityRefresh {
    fn apply(self, tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
        for (row, live) in self.workspaces {
            row.apply(tx, live, now)?;
        }
        for (row, live) in self.projects {
            row.apply(tx, live, now)?;
        }
        Ok(())
    }
}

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
         DELETE FROM project_root_replaced;
        UPDATE derived_root_parent SET source_root=NULL, registration_epoch=NULL;",
    )
}

/// Non-journaled observations, authority and execution checkpoints. Child rows
/// precede their parents because adoption deletes in this order. Shared catalog
/// pins are deliberately not included, and neither is `hub_membership`: membership
/// rows are journal-derived (`DERIVED_TABLES`), so replay's `store.adopt` handler
/// clears them through `clear_local_projections`. Singleton change-marker tables
/// (`agent_waiting_marker`, `catalog_install_marker`, `session_registration_clock`)
/// are also excluded because their rows must survive.
pub(crate) const LOCAL_TABLES: &[&str] = &[
    "mail_review",
    "mail_commit_receipt",
    "mail_history_outbox",
    "mail_local_provider_ack",
    "computer_replacement",
    "computer_removal",
    "self_identity",
    "member_name_sync",
    "agent_move",
    "agent_waiting",
    "agent_waiting_discard",
    "project_folder_job",
    "unmanaged_project",
    "register_many_receipt",
    "relocate_root_receipt",
    "move_setting",
    "session_network",
    "session_binding",
    "agent_data_ref",
    "pack_seed_progress",
    "pack_seed_attempt",
    "pending_entry",
    "pending_join",
    "hub_join_result",
    "hub_attempt_send",
    "hub_attempt",
    "hub_local_reply",
    "hub_log_writer",
    "hub_log_entry",
    "hub_kv_cache",
    "first_list_place",
    "hub_anchor",
    "hub_held_epoch",
    "hub_committed_epoch",
    "hub_epoch_status",
    "hub_seed_epoch_marker",
    "hub_move_admission",
    "hub_move_committed_hold",
    "hub_own_start",
    "hub_move_receipt",
    "hub_leave_reservation",
    "hub_leave_receipt",
    "hub_recovery_record",
    "hub_recovery_incident",
    "hub_epoch_requeue",
    "hub_membership_scan",
    "role_gen_high_water",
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
    "catalog_auto_update_offer",
    "catalog_generation",
    "catalog_prepared",
    "catalog_plan",
    "catalog_transition",
    "catalog_review_v2_attempt",
    "catalog_review_v2",
    "catalog_review_grant_id",
    "user_request",
    "catalog_starter_proof",
    "catalog_status",
    "catalog_publisher_revocation",
    "catalog_status_confirmation",
    "catalog_fast_lane",
    "catalog_update_poll",
    "catalog_browse_state",
    "theme_install",
    "theme_status",
    "catalog_browse_page",
    "catalog_browse_package",
    "catalog_feed",
    "catalog_defaults",
    "catalog_scope_map",
    "catalog_registry_key",
    "catalog_registry",
    "catalog_registry_opt_out",
    "catalog_publisher_grant",
    "catalog_audit",
    "project_pack_resolution",
    "project_pack_certification",
    "placement_fact_published",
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
                let mut origin = recorded_origin(tx)?;
                if origin.is_none() {
                    if let Some(id) = daemon {
                        tx.execute("INSERT INTO store_origin VALUES(?1,?2)", params![id, now])?;
                        origin = Some(id.to_owned());
                    }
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

    /// Refresh journaled folder evidence for a confirmed local store. Read
    /// candidates, release the snapshot, then probe folders and apply only to
    /// bindings and approvals that still match the original candidates.
    pub fn refresh_folder_identities(
        &self,
        machine: &str,
        now: i64,
        deadline: Instant,
    ) -> Result<(), RegistryError> {
        if self.is_foreign() || !cfg!(any(target_os = "macos", target_os = "linux")) {
            return Ok(());
        }
        let candidates = self.read(|conn| {
            if recorded_origin(conn)?.as_deref() != Some(machine) {
                return Ok(IdentityCandidates::default());
            }
            IdentityCandidates::read(conn)
        })?;
        let refresh = candidates.observe(Some(deadline));
        if refresh.workspaces.is_empty() && refresh.projects.is_empty() {
            return Ok(());
        }
        self.db
            .with_conn_fenced(|tx| {
                if Instant::now() < deadline
                    && !self.is_foreign()
                    && recorded_origin(tx)?.as_deref() == Some(machine)
                {
                    refresh.apply(tx, now)?;
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    /// Counts the projects and living Fonsos that the adoption confirmation
    /// names. Retired Fonsos keep their row, but nobody gets them back.
    pub fn adoption_counts(&self) -> Result<(i64, i64), RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT (SELECT COUNT(*) FROM project),
                        (SELECT COUNT(*) FROM agent WHERE terminal_reason IS NULL)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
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
        // Same-machine adoption keeps its atomic provenance and identity
        // update, but neither a reader nor the writer is held during probing.
        let refresh = if same_machine && cfg!(any(target_os = "macos", target_os = "linux")) {
            self.read(|conn| {
                if recorded_origin(conn)?.is_some_and(|id| id != daemon) {
                    IdentityCandidates::read(conn)
                } else {
                    Ok(IdentityCandidates::default())
                }
            })?
            .observe(None)
        } else {
            IdentityRefresh::default()
        };
        let mut notices = self
            .computer_notices
            .write()
            .expect("computer notices lock");
        let adopted = self.with_reconcile_changes(|tx| {
            let origin = recorded_origin(tx)?;
            let Some(origin) = origin.filter(|id| id != daemon) else { return Ok(false); };
            if !same_machine {
                let reset_shared: bool = tx.query_row("SELECT state<>'disabled' FROM identity_log_state WHERE id=1", [], |r|r.get(0))?;
                for table in LOCAL_TABLES {
                    tx.execute(&format!("DELETE FROM {table}"), [])?;
                }
                clear_local_projections(tx, reset_shared)?;
                if reset_shared {
                    // Replay seeds catalog_default_install_fleet from this local
                    // creation marker; clear it together with the shared fleet
                    // row so a later rebuild cannot revive it on this computer.
                    tx.execute("DELETE FROM catalog_default_install_genesis", [])?;
                }
                tx.execute("INSERT INTO move_setting(id,lid_close_moves) VALUES(1,0)", [])?;
                // Keep this singleton row and its monotonic revision so change
                // watchers keep working; only the old machine's error goes away.
                tx.execute("UPDATE catalog_install_marker SET error_code=NULL WHERE id=1", [])?;
                // This table is created lazily by the catalog poller.
                let poll_clock = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_poll_clock')", [], |r|r.get::<_,bool>(0))?;
                if poll_clock { tx.execute("DELETE FROM catalog_poll_clock", [])?; }
                // Match a freshly opened store's identity_log_state row so every
                // hub base, enable plan and move hold from the old machine is gone.
                crate::store_restore::reset_identity_log(tx)?;
                tx.execute("INSERT INTO registry_journal(op,payload_json,actor,created_at,principal,stream,origin) VALUES('store.adopt',?1,'operator',?2,'direct','local','here')", params![serde_json::json!({"storeMachineId":origin,"daemonMachineId":daemon,"resetShared":reset_shared}).to_string(),now])?;
            } else {
                tx.execute("DELETE FROM computer_replacement", [])?;
                crate::hub_reconcile::clear_local_reconcile(tx)?;
            }
            tx.execute("DELETE FROM store_origin", [])?;
            tx.execute("INSERT INTO store_origin VALUES(?1,?2)", params![daemon,now])?;
            refresh.apply(tx, now)?;
            if !same_machine {
                crate::restored_joins::clear_for_adoption(self.store_folder())?;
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
        notices.replacement = None;
        if !same_machine {
            notices.removal = None;
        }
        self.foreign.store(false, Ordering::Release);
        drop(notices);
        self.notify_restore_fleet();
        Ok(())
    }
}
