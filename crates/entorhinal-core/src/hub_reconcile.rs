//! Durable state for an incident in the installed fleet's hub history.

use std::{collections::BTreeMap, path::PathBuf};

use rusqlite::{params, types::ValueRef, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    mutations::domain,
    shared_entry::decode_error,
    sql_integer::{optional_unsigned, to_i64, unsigned},
    RegistryError, RegistryStore,
};

mod fence;
mod roots;
mod status;
pub(crate) use fence::{end as end_fence, V89_RECONCILE_FENCE};
pub use fence::{FenceHistory, FenceResolution};
pub(crate) use status::Notifications;
pub(crate) use status::V82_HUB_RECONCILE_STATUS;
pub use status::{ReconcileStatus, ReconcileStatusSnapshot};
#[cfg(test)]
mod tests;

pub(crate) const V81_HUB_RECONCILE: &str = r#"
CREATE TABLE hub_reconcile_incident (
    id INTEGER PRIMARY KEY CHECK(id=1),
    incident_id TEXT NOT NULL,
    fleet_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    origin TEXT NOT NULL,
    cause TEXT NOT NULL CHECK(cause IN ('lists_parted','hub_log_gap')),
    detected_at_ms INTEGER NOT NULL,
    local_applied_position INTEGER NOT NULL,
    hub_head_at_detection INTEGER,
    hold_acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(hold_acknowledged IN (0,1)),
    recovery_id TEXT,
    witnesses_json TEXT,
    start_acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(start_acknowledged IN (0,1))
);
CREATE TABLE pending_reconcile (
    id INTEGER PRIMARY KEY CHECK(id=1),
    incident_id TEXT NOT NULL,
    fleet_id TEXT NOT NULL,
    hub_id TEXT NOT NULL,
    report_digest TEXT NOT NULL,
    common_prefix INTEGER NOT NULL,
    target_hub_head INTEGER NOT NULL,
    target_tip_sha256 TEXT NOT NULL,
    backup_path TEXT NOT NULL,
    plan TEXT NOT NULL,
    step INTEGER NOT NULL CHECK(step >= 0)
);
"#;

pub const PERMISSION_RECOVERY_MESSAGE: &str =
    "Waiting for Connected Devices to get the shared permissions ready.";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    ListsParted,
    HubLogGap,
}

impl Cause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ListsParted => "lists_parted",
            Self::HubLogGap => "hub_log_gap",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IncidentIdentity {
    pub incident_id: String,
    pub fleet_id: String,
    /// The hub whose branch was compared, not necessarily the installed hub.
    pub hub_id: String,
    pub origin: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstalledLog {
    pub hub_id: String,
    pub base: i64,
    pub applied: i64,
    pub fleet_id: Option<String>,
    pub tip_id: Option<String>,
}

fn installed_log(conn: &Connection) -> rusqlite::Result<Option<InstalledLog>> {
    conn.query_row(
        "SELECT installed_hub_id,hub_log_base,last_applied_position,
                (SELECT entry_id FROM registry_journal WHERE origin='log' AND log_position=hub_log_base+1),
                (SELECT entry_id FROM registry_journal WHERE origin='log' AND log_position=last_applied_position)
         FROM identity_log_state WHERE id=1 AND hub_log_base IS NOT NULL AND installed_hub_id IS NOT NULL",
        [],
        |r| Ok(InstalledLog { hub_id: r.get(0)?, base: r.get(1)?, applied: r.get(2)?, fleet_id: r.get(3)?, tip_id: r.get(4)? }),
    ).optional()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Incident {
    pub identity: IncidentIdentity,
    pub cause: Cause,
    pub detected_at_ms: i64,
    pub local_applied_position: u64,
    pub hub_head_at_detection: Option<u64>,
    pub hold_acknowledged: bool,
    pub recovery_id: Option<String>,
    pub witnesses_json: Option<Value>,
    pub start_acknowledged: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PendingReconcile {
    pub incident_id: String,
    pub fleet_id: String,
    pub hub_id: String,
    pub report_digest: String,
    pub common_prefix: u64,
    pub target_hub_head: u64,
    pub target_tip_sha256: String,
    pub backup_path: PathBuf,
    pub plan: Value,
    pub step: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Choice {
    ApplyAgain,
    LeaveUntouched,
    Carry,
    Drop,
}

/// Bind the canonical classification and all underlying inputs, not just the
/// entry IDs. The confirmed choices are saved separately in the apply plan.
pub fn report_digest(inputs: &Value) -> String {
    entorhinal_catalog::sha256_hex(crate::shared_entry::canonical_bytes(inputs))
}

pub fn validate_choices(
    expected_digest: &str,
    live_report: &Value,
    choices: &BTreeMap<String, Choice>,
) -> Result<(), RegistryError> {
    if live_report["report_digest"].as_str() != Some(expected_digest) {
        return Err(stale_report());
    }
    let blockers = live_report["blockers"]
        .as_array()
        .ok_or_else(stale_report)?;
    let items = live_report["items"].as_array().ok_or_else(stale_report)?;
    if !blockers.is_empty() {
        return Err(domain(
            "reconcile_blocked",
            "Resolve the split-history blockers before applying",
        ));
    }
    let mut matched = 0;
    for item in items {
        let id = item["entry_id"].as_str().ok_or_else(stale_report)?;
        let choice = choices.get(id);
        if item["category"] == "own_destructive"
            && !matches!(choice, Some(Choice::ApplyAgain | Choice::LeaveUntouched))
        {
            return Err(domain(
                "reconcile_choice_required",
                "Choose whether to repeat each destructive change",
            ));
        }
        if choice.is_some() {
            if item["category"] != "own_destructive"
                && !(item["category"] == "own_change"
                    && matches!(choice, Some(Choice::Carry | Choice::Drop)))
            {
                return Err(domain(
                    "invalid_params",
                    "Choice is not valid for this split-history entry",
                ));
            }
            matched += 1;
        }
    }
    if matched != choices.len() {
        return Err(domain(
            "invalid_params",
            "Choice names an unknown split-history entry",
        ));
    }
    Ok(())
}

pub(crate) fn incident(conn: &Connection) -> rusqlite::Result<Option<Incident>> {
    conn.query_row(
        "SELECT incident_id,fleet_id,hub_id,origin,cause,detected_at_ms,local_applied_position,
                hub_head_at_detection,hold_acknowledged,recovery_id,witnesses_json,start_acknowledged
         FROM hub_reconcile_incident WHERE id=1",
        [],
        |r| {
            let cause = match r.get_ref(4)?.as_str()? {
                "lists_parted" => Cause::ListsParted,
                "hub_log_gap" => Cause::HubLogGap,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            let witnesses = r.get::<_, Option<String>>(10)?;
            Ok(Incident {
                identity: IncidentIdentity {
                    incident_id: r.get(0)?,
                    fleet_id: r.get(1)?,
                    hub_id: r.get(2)?,
                    origin: r.get(3)?,
                },
                cause,
                detected_at_ms: r.get(5)?,
                local_applied_position: unsigned(r, 6)?,
                hub_head_at_detection: optional_unsigned(r, 7)?,
                hold_acknowledged: r.get(8)?,
                recovery_id: r.get(9)?,
                witnesses_json: witnesses.as_deref().map(serde_json::from_str).transpose().map_err(decode_error)?,
                start_acknowledged: r.get(11)?,
            })
        },
    )
    .optional()
}

pub(crate) fn clear_local_reconcile(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    crate::hub_recovery::clear(tx)?;
    tx.execute_batch("DELETE FROM pending_reconcile; DELETE FROM hub_reconcile_incident; DELETE FROM hub_reconcile_status;
                      UPDATE identity_log_state SET recovery_revision=0 WHERE id=1;")
}

pub(crate) fn require_no_pending_reconcile(conn: &Connection) -> rusqlite::Result<()> {
    if conn.query_row("SELECT EXISTS(SELECT 1 FROM pending_reconcile)", [], |r| {
        r.get(0)
    })? {
        return Err(refusal(
            "reconcile_in_progress",
            "This computer is already getting back in sync with your main computer. Wait until that is done.",
        ));
    }
    Ok(())
}

fn refusal(code: &str, message: &str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(domain(code, message)))
}

fn stale() -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(stale_report()))
}

fn stale_report() -> RegistryError {
    domain(
        "reconcile_report_stale",
        "Something changed since this review. Look at it again.",
    )
}

fn permission_unavailable() -> rusqlite::Error {
    refusal(
        "permission_recovery_unavailable",
        PERMISSION_RECOVERY_MESSAGE,
    )
}

fn insert_incident(
    tx: &Transaction<'_>,
    identity: &IncidentIdentity,
    cause: Cause,
    now: i64,
    applied: i64,
    hub_head: Option<u64>,
) -> rusqlite::Result<()> {
    if !entorhinal_catalog::is_hex(&identity.incident_id, 32)
        || !entorhinal_catalog::is_hex(&identity.origin, 32)
    {
        return Err(refusal(
            "invalid_params",
            "Split-history incident and origin must be lowercase 32-digit hex IDs",
        ));
    }
    tx.execute(
        "INSERT INTO hub_reconcile_incident(id,incident_id,fleet_id,hub_id,origin,cause,
         detected_at_ms,local_applied_position,hub_head_at_detection) VALUES(1,?1,?2,?3,?4,?5,?6,?7,?8)",
        params![identity.incident_id,identity.fleet_id,identity.hub_id,identity.origin,
                cause.as_str(),now,applied,hub_head.map(to_i64).transpose()?],
    )?;
    Ok(())
}

impl RegistryStore {
    pub fn reconcile_installed_log(&self) -> Result<Option<InstalledLog>, RegistryError> {
        self.read(installed_log)
    }

    pub fn hub_reconcile_fleet_id(&self) -> Result<Option<String>, RegistryError> {
        self.read(crate::hub_store::fleet_identity)
    }

    pub fn hub_reconcile_incident(&self) -> Result<Option<Incident>, RegistryError> {
        self.read(incident)
    }

    pub fn record_hub_reconcile_incident(
        &self,
        expected: &InstalledLog,
        identity: &IncidentIdentity,
        cause: Cause,
        now: i64,
        hub_head: Option<u64>,
    ) -> Result<Option<Incident>, RegistryError> {
        self.with_reconcile_changes(|tx| {
            if installed_log(tx)?.as_ref() != Some(expected)
                || crate::hub_leave::reserved(tx)?
                || crate::hub_own_start::held(tx)?
            {
                return Ok(None);
            }
            if let Some(open) = incident(tx)? {
                // A restart or another failed probe must not replace the identity
                // that Connected Devices uses to deduplicate recovery requests.
                return Ok(Some(open));
            }
            insert_incident(
                tx,
                identity,
                cause,
                now,
                expected.applied - expected.base,
                hub_head,
            )?;
            incident(tx)
        })
        .map_err(RegistryError::Store)
    }

    pub fn record_hold_acknowledged(&self, incident_id: &str) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if tx.execute(
                    "UPDATE hub_reconcile_incident SET hold_acknowledged=1 WHERE incident_id=?1",
                    [incident_id],
                )? != 1
                {
                    return Err(stale());
                }
                Ok(())
            })
            .map_err(RegistryError::Store)
    }

    pub fn record_start_acknowledged(
        &self,
        incident_id: &str,
        recovery_id: &str,
        witnesses: &[String],
    ) -> Result<(), RegistryError> {
        self.db.with_conn_fenced(|tx| {
            if tx.execute("UPDATE hub_reconcile_incident SET start_acknowledged=1
                WHERE incident_id=?1 AND hold_acknowledged=1 AND recovery_id=?2 AND witnesses_json=?3",
                params![incident_id,recovery_id,json!(witnesses).to_string()],
            )? != 1 {
                return Err(permission_unavailable());
            }
            Ok(())
        }).map_err(RegistryError::Store)
    }

    pub fn record_start_plan(
        &self,
        incident_id: &str,
        recovery_id: &str,
        witnesses: &[String],
    ) -> Result<(), RegistryError> {
        self.record_start_plan_with_intents(incident_id, recovery_id, witnesses, &[])
    }

    pub fn record_start_plan_with_intents(
        &self,
        incident_id: &str,
        recovery_id: &str,
        witnesses: &[String],
        intents: &[crate::hub_recovery::RecoveryIntent],
    ) -> Result<(), RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                let Some(open) =
                    incident(tx)?.filter(|open| open.identity.incident_id == incident_id)
                else {
                    return Ok(Err(stale_report()));
                };
                if !open.hold_acknowledged {
                    return Ok(Err(domain(
                        "permission_recovery_unavailable",
                        PERMISSION_RECOVERY_MESSAGE,
                    )));
                }
                let witnesses = json!(witnesses);
                let result = match (open.recovery_id, open.witnesses_json) {
                    (Some(id), Some(prior)) if id == recovery_id && prior == witnesses => Ok(()),
                    (None, None) if !open.start_acknowledged => {
                        tx.execute(
                            "UPDATE hub_reconcile_incident SET recovery_id=?2,witnesses_json=?3
                        WHERE incident_id=?1",
                            params![incident_id, recovery_id, witnesses.to_string()],
                        )?;
                        Ok(())
                    }
                    _ => Err(domain(
                        "recovery_conflict",
                        "A different permission recovery start plan is already recorded",
                    )),
                };
                if result.is_ok() {
                    crate::hub_recovery::save_intents(tx, intents)?;
                }
                Ok(result)
            })
            .map_err(RegistryError::Store)?
    }

    pub fn clear_incident_if_started(&self, incident_id: &str) -> Result<(), RegistryError> {
        self.with_reconcile_changes(|tx| {
            if tx.execute(
                "DELETE FROM hub_reconcile_incident
                WHERE incident_id=?1 AND hold_acknowledged=1 AND start_acknowledged=1",
                [incident_id],
            )? != 1
            {
                return Err(permission_unavailable());
            }
            status::complete(tx, incident_id)?;
            tx.execute(
                "DELETE FROM pending_reconcile WHERE incident_id=?1",
                [incident_id],
            )?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    pub fn preserve_pre_reconcile_backup(
        &self,
        now: i64,
        digest: &str,
    ) -> Result<PathBuf, RegistryError> {
        if !entorhinal_catalog::is_hex(digest, 64) {
            return Err(stale_report());
        }
        let path = self
            .store_folder()
            .join(format!("store.db.pre-reconcile-{now}-{}", &digest[..8]));
        self.preserve_local_database_copy(&path)?;
        Ok(path)
    }

    pub(crate) fn preserve_local_database_copy(
        &self,
        path: &std::path::Path,
    ) -> Result<(), RegistryError> {
        let text = unicode_path(path)?;
        self.db
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [text]))
            .map_err(RegistryError::Store)?;
        // SQLite does not sync a VACUUM INTO output. Do not report the backup
        // ready until it is durable independently of the live transaction.
        // Windows FlushFileBuffers requires write access on the handle.
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .and_then(|file| file.sync_all())
            .map_err(backup_io)?;
        #[cfg(unix)]
        std::fs::File::open(self.store_folder())
            .and_then(|folder| folder.sync_all())
            .map_err(backup_io)?;
        Ok(())
    }

    pub fn pending_hub_reconcile(&self) -> Result<Option<PendingReconcile>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT incident_id,fleet_id,hub_id,report_digest,common_prefix,target_hub_head,
                    target_tip_sha256,backup_path,plan,step FROM pending_reconcile WHERE id=1",
                [],
                |r| {
                    Ok(PendingReconcile {
                        incident_id: r.get(0)?,
                        fleet_id: r.get(1)?,
                        hub_id: r.get(2)?,
                        report_digest: r.get(3)?,
                        common_prefix: unsigned(r, 4)?,
                        target_hub_head: unsigned(r, 5)?,
                        target_tip_sha256: r.get(6)?,
                        backup_path: PathBuf::from(r.get::<_, String>(7)?),
                        plan: serde_json::from_str(&r.get::<_, String>(8)?)
                            .map_err(decode_error)?,
                        step: r.get(9)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn advance_hub_reconcile(
        &self,
        incident_id: &str,
        from: i64,
        to: i64,
    ) -> Result<(), RegistryError> {
        self.with_reconcile_changes(|tx| {
            if to <= from
                || tx.execute(
                    "UPDATE pending_reconcile SET step=?3 WHERE incident_id=?1 AND step=?2",
                    params![incident_id, from, to],
                )? != 1
            {
                return Err(stale());
            }
            status::progress(tx, incident_id, "replay_local", 1)?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    pub fn update_reconcile_plan(
        &self,
        incident_id: &str,
        plan: &Value,
    ) -> Result<(), RegistryError> {
        self.with_reconcile_changes(|tx| {
            if tx.execute(
                "UPDATE pending_reconcile SET plan=?2 WHERE incident_id=?1 AND step=1",
                params![incident_id, plan.to_string()],
            )? != 1
            {
                return Err(stale());
            }
            status::progress(
                tx,
                incident_id,
                "replay_local",
                1 + status::applied_count(plan),
            )?;
            Ok(())
        })
        .map_err(RegistryError::Store)
    }

    pub fn verify_reconcile_backup(
        &self,
        checkpoint: &PendingReconcile,
    ) -> Result<(), RegistryError> {
        if !is_reconcile_backup(
            self.store_folder(),
            &checkpoint.backup_path,
            &checkpoint.report_digest,
        ) {
            return Err(stale_report());
        }
        Ok(())
    }

    /// Begin a confirmed same-fleet reset without clearing role generation
    /// floors or vault key provenance. The writer must stay fenced from
    /// revalidation through backup, reset and the subsequent replay.
    pub fn reset_for_reconcile(
        &self,
        checkpoint: &PendingReconcile,
        surviving_fonsos: &[String],
    ) -> Result<ReconcileStatus, RegistryError> {
        let path = unicode_path(&checkpoint.backup_path)?;
        if !is_reconcile_backup(
            self.store_folder(),
            &checkpoint.backup_path,
            &checkpoint.report_digest,
        ) || !entorhinal_catalog::is_hex(&checkpoint.target_tip_sha256, 64)
            || checkpoint.common_prefix > checkpoint.target_hub_head
            || checkpoint.step != 0
        {
            return Err(stale_report());
        }
        self.with_reconcile_and_where_changes(|tx| {
            let Some(open) = incident(tx)? else { return Err(stale()); };
            if open.identity.incident_id != checkpoint.incident_id
                || open.identity.fleet_id != checkpoint.fleet_id
                || open.identity.hub_id != checkpoint.hub_id
            {
                return Err(stale());
            }
            if !open.hold_acknowledged || !open.start_acknowledged {
                return Err(permission_unavailable());
            }
            require_no_pending_reconcile(tx)?;
            if crate::hub_leave::reserved(tx)? {
                return Err(stale());
            }
            if tx.query_row("SELECT EXISTS(SELECT 1 FROM agent_move
                WHERE step NOT IN ('released','aborted','done','taken_over'))", [], |r| r.get(0))? {
                return Err(refusal("reconcile_blocked", "Settle open moves and archives before applying"));
            }
            tx.execute("INSERT INTO pending_reconcile VALUES(1,?1,?2,?3,?4,?5,?6,?7,?8,?9,0)",
                params![checkpoint.incident_id, checkpoint.fleet_id, checkpoint.hub_id,
                checkpoint.report_digest,to_i64(checkpoint.common_prefix)?,to_i64(checkpoint.target_hub_head)?,
                checkpoint.target_tip_sha256,path,checkpoint.plan.to_string()],
            )?;
            status::start(tx, checkpoint, &open, path)?;
            // Session network history cascades only when its binding is deleted.
            tx.execute("DELETE FROM session_binding WHERE NOT EXISTS
                (SELECT 1 FROM json_each(?1) WHERE value=session_binding.agent_id)",
                [json!(surviving_fonsos).to_string()],
            )?;
            crate::store_origin::clear_local_projections(tx, true)?;
            crate::mail_assignments::clear_local(tx)?;
            if crate::hub_move::installed_id(tx)?.as_deref() != Some(&checkpoint.hub_id) {
                crate::hub_move::rebase_hub_cache(tx)?;
            }
            crate::hub_move::settle_hub_install(tx, &checkpoint.hub_id)?;
            tx.execute_batch(
                "DELETE FROM registry_journal;
                 DELETE FROM relocate_root_receipt;
                 DELETE FROM catalog_default_install_genesis;
                 DELETE FROM hub_log_entry;
                 DELETE FROM hub_log_writer;
                 DELETE FROM hub_anchor;
                 DELETE FROM hub_membership_scan;
                 UPDATE identity_log_state SET state='disabled',last_applied_position=0,last_seen_head=0,
                      hub_log_base=NULL,hub_ready=0,enable_id=NULL,enable_snapshot_digest=NULL,enable_parts=NULL
                 WHERE id=1;",
             )?;
             status::read(tx)?.ok_or_else(stale)
        }).map_err(RegistryError::Store)
    }
}

fn is_reconcile_backup(folder: &std::path::Path, path: &std::path::Path, digest: &str) -> bool {
    entorhinal_catalog::is_hex(digest, 64)
        && path.parent() == Some(folder)
        && path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix("store.db.pre-reconcile-"))
            .and_then(|name| name.rsplit_once('-'))
            .is_some_and(|(stamp, suffix)| stamp.parse::<i64>().is_ok() && suffix == &digest[..8])
        && path
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.is_file())
}

fn unicode_path(path: &std::path::Path) -> Result<&str, RegistryError> {
    path.to_str()
        .ok_or_else(|| RegistryError::Database("reconcile backup path is not valid UTF-8".into()))
}

pub(crate) fn backup_io(error: std::io::Error) -> RegistryError {
    RegistryError::Database(format!("could not sync reconcile backup: {error}"))
}

#[derive(Debug)]
pub struct RetainedEntry {
    pub bytes: Vec<u8>,
    pub signer: Option<String>,
    pub body: Option<Vec<u8>>,
}

#[derive(Debug)]
pub struct LocalHistory {
    pub incident: Incident,
    pub entries: Vec<RetainedEntry>,
    pub anchors: Vec<crate::hub_store::HubAnchor>,
    pub pending: Value,
    pub session_agents: Vec<String>,
    pub roots: Vec<Value>,
    pub workspace_roots: Vec<Value>,
    pub member_names: BTreeMap<String, String>,
}

impl RegistryStore {
    pub fn reconcile_local_history(&self) -> Result<Option<LocalHistory>, RegistryError> {
        self.read(|conn| {
            let Some(incident) = incident(conn)? else { return Ok(None); };
            if !crate::hub_store::log_wire_complete(conn)? {
                return Ok(Some(Err(domain("hub_log_history_incomplete", "This computer doesn't have everything that your computers synced."))));
            }
            let entries = retained_entries(conn)?;
            let anchors = crate::hub_store::membership_anchors(conn)?;
            let pending = json!({
                "pending_entry": rows(conn, "SELECT * FROM pending_entry ORDER BY entry_id")?,
                "hub_attempt": rows(conn, "SELECT * FROM hub_attempt WHERE outcome IS NULL ORDER BY request_key")?,
                "hub_attempt_send": rows(conn, "SELECT s.* FROM hub_attempt_send s
                    JOIN hub_attempt a USING(request_key) WHERE a.outcome IS NULL ORDER BY s.request_key,s.op_id")?,
                "agent_move": rows(conn, "SELECT * FROM agent_move
                    WHERE step NOT IN ('released','aborted','done','taken_over') ORDER BY cut_id")?,
            });
            let mut session = conn.prepare("SELECT DISTINCT agent_id FROM session_binding ORDER BY agent_id")?;
            let session_agents = session.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
            let roots = rows(conn, "SELECT b.project_id,b.canonical_root,b.registration_epoch,
                a.registration_epoch IS NOT NULL AS approved FROM root_binding b
                LEFT JOIN root_approval a USING(registration_epoch) ORDER BY b.canonical_root")?;
            let workspace_roots = rows(conn, "SELECT w.workspace_id,w.root,
                a.workspace_id IS NOT NULL AS approved FROM workspace_root w
                LEFT JOIN workspace_root_approval a USING(workspace_id) WHERE w.root IS NOT NULL ORDER BY w.workspace_id")?;
            let applied: u64 = conn.query_row("SELECT last_applied_position-hub_log_base FROM identity_log_state WHERE id=1", [], |r| unsigned(r, 0))?;
            if u64::try_from(entries.len()).ok() != Some(applied) {
                return Ok(Some(Err(domain("hub_log_history_incomplete", "Some of what your computers synced is missing on this computer."))));
            }
            let member_names = member_names(conn)?;
            Ok(Some(Ok(LocalHistory { incident, entries, anchors, pending, session_agents, roots, workspace_roots, member_names })))
        })?.transpose()
    }

    pub fn reconcile_retained_entries(&self) -> Result<Vec<RetainedEntry>, RegistryError> {
        self.read(retained_entries)
    }

    pub fn reconcile_member_names(&self) -> Result<BTreeMap<String, String>, RegistryError> {
        self.read(member_names)
    }

    pub fn reconcile_name_claims(&self) -> Result<Vec<Value>, RegistryError> {
        self.read(|conn| {
            rows(
                conn,
                "SELECT agent_id,namespace_kind,namespace_key,name_normalization_version,normalized_name
            FROM agent_name_claim WHERE released_at_ms IS NULL ORDER BY agent_id",
            )
        })
    }

    pub fn reconcile_surviving_fonsos(
        &self,
        local_sessions: &[String],
    ) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            let mut query = conn.prepare(
                "SELECT agent_id FROM agent WHERE terminal_reason IS NULL AND agent_id IN
                (SELECT value FROM json_each(?1)) ORDER BY agent_id",
            )?;
            let agents = query.query_map([json!(local_sessions).to_string()], |row| row.get(0))?;
            agents.collect()
        })
    }

    pub fn reconcile_rename(
        before: &str,
        machine: &str,
        taken: impl Fn(&str) -> bool,
    ) -> Result<String, RegistryError> {
        crate::hub_join::data::renamed(before, machine, taken).map(|name| name.stored_name)
    }
}

fn member_names(conn: &Connection) -> rusqlite::Result<BTreeMap<String, String>> {
    let mut statement = conn.prepare(
        "SELECT COALESCE(b.box_id,n.author),n.display_name FROM member_name n
         LEFT JOIN member_box b USING(author) ORDER BY n.author",
    )?;
    let names = statement.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    names.collect()
}

fn retained_entries(conn: &Connection) -> rusqlite::Result<Vec<RetainedEntry>> {
    let mut statement = conn.prepare(
        "SELECT e.bytes, json_extract(j.payload_json,'$.signer'), j.entry FROM identity_log_state s
         JOIN hub_log_entry e ON e.position>s.hub_log_base AND e.position<=s.last_applied_position
         LEFT JOIN hub_log_writer w ON w.position=e.position
         LEFT JOIN registry_journal j ON j.log_position=e.position AND j.entry_id=w.entry_id AND j.origin='log'
         WHERE s.id=1 ORDER BY e.position",
    )?;
    let entries = statement.query_map([], |r| {
        Ok(RetainedEntry {
            bytes: r.get(0)?,
            signer: r.get(1)?,
            body: r.get(2)?,
        })
    })?;
    entries.collect()
}

/// Keep every persisted column and its type. Integers and text cannot alias
/// blobs, and parsed JSON continuations hash independently of formatting.
fn rows(conn: &Connection, sql: &str) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare(sql)?;
    let names = statement
        .column_names()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mapped = statement.query_map([], |row| {
        let mut object = serde_json::Map::new();
        for (i, name) in names.iter().enumerate() {
            let value = match row.get_ref(i)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(n) => json!(n),
                ValueRef::Text(s) => {
                    let text = std::str::from_utf8(s)
                        .map_err(|error| rusqlite::Error::Utf8Error(i, error))?;
                    if matches!(
                        name.as_str(),
                        "plan"
                            | "continuation"
                            | "request_body"
                            | "claim_take_body"
                            | "hold"
                            | "cut_accept"
                    ) {
                        serde_json::from_str(text)
                            .map_or_else(|_| json!(text), |value: Value| json!({"json": value}))
                    } else {
                        json!(text)
                    }
                }
                ValueRef::Blob(b) => json!({"bytes": b}),
            };
            object.insert(name.clone(), value);
        }
        Ok(Value::Object(object))
    })?;
    mapped.collect()
}
