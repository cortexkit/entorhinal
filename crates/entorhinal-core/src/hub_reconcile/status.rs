use super::*;
use crate::{where_notify::Listener, StoreError};
use std::sync::{Arc, Mutex, Weak};

type WeakListener = Weak<dyn Fn() + Send + Sync>;

#[derive(Clone, Default)]
pub(crate) struct Notifications(Arc<Mutex<Vec<WeakListener>>>);

pub(crate) const V82_HUB_RECONCILE_STATUS: &str = r#"
CREATE TABLE hub_reconcile_status (
    id INTEGER PRIMARY KEY CHECK(id=1),
    incident_id TEXT NOT NULL,
    recovery_id TEXT,
    state TEXT NOT NULL CHECK(state IN ('running','completed','failed')),
    phase TEXT,
    done INTEGER NOT NULL DEFAULT 0,
    total INTEGER NOT NULL DEFAULT 0,
    backup_path TEXT,
    renamed_json TEXT,
    error_json TEXT,
    updated_at_ms INTEGER NOT NULL
);
INSERT INTO hub_reconcile_status(id,incident_id,recovery_id,state,phase,done,total,backup_path,updated_at_ms)
SELECT 1,p.incident_id,i.recovery_id,'running',
       CASE p.step WHEN 0 THEN 'replay_hub' WHEN 1 THEN 'replay_local' ELSE 'finishing' END,
       CASE p.step WHEN 0 THEN 0 WHEN 1 THEN 1+(SELECT count(*) FROM json_each(p.plan,'$.outcomes'))
                   ELSE 1+coalesce(json_array_length(p.plan,'$.entries'),0) END,
       2+coalesce(json_array_length(p.plan,'$.entries'),0),p.backup_path,
       CAST(unixepoch('subsec')*1000 AS INTEGER)
FROM pending_reconcile p JOIN hub_reconcile_incident i USING(incident_id);
"#;

#[derive(Debug)]
pub struct ReconcileStatus {
    pub incident_id: String,
    pub recovery_id: Option<String>,
    pub state: String,
    pub phase: Option<String>,
    pub done: u64,
    pub total: u64,
    pub backup_path: Option<String>,
    pub renamed: Option<Value>,
    pub error: Option<Value>,
}

pub struct ReconcileStatusSnapshot {
    pub incident: Option<Incident>,
    pub pending_incident_id: Option<String>,
    pub status: Option<ReconcileStatus>,
}

impl RegistryStore {
    pub fn hub_reconcile_status(&self) -> Result<Option<ReconcileStatus>, RegistryError> {
        self.read(read)
    }

    pub fn hub_reconcile_status_snapshot(&self) -> Result<ReconcileStatusSnapshot, RegistryError> {
        self.read(|conn| {
            Ok(ReconcileStatusSnapshot {
                incident: incident(conn)?,
                pending_incident_id: conn
                    .query_row(
                        "SELECT incident_id FROM pending_reconcile WHERE id=1",
                        [],
                        |r| r.get(0),
                    )
                    .optional()?,
                status: read(conn)?,
            })
        })
    }

    /// An opaque revision for the durable state an app should re-read, not for
    /// every replay checkpoint. Read all inputs in one statement so a commit
    /// cannot mix facts from either side of a transition.
    pub fn hub_reconcile_token(&self) -> Result<String, RegistryError> {
        self.read(|conn| {
            let facts = marker_facts(conn)?;
            let hash = entorhinal_catalog::sha256_hex(crate::shared_entry::canonical_bytes(&facts));
            Ok(hash[..32].to_owned())
        })
    }

    /// Register a nonblocking signal shared by store clones. Readers keep
    /// their callback alive so a disconnected reader cannot accumulate here.
    pub fn listen_for_reconcile_changes(&self, listener: &Listener) {
        let listener = Arc::downgrade(listener);
        let mut listeners = self.reconcile_notifications.0.lock().unwrap();
        listeners.retain(|entry| entry.strong_count() > 0);
        if !listeners.iter().any(|entry| entry.ptr_eq(&listener)) {
            listeners.push(listener);
        }
    }

    pub(crate) fn with_reconcile_changes<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.reconcile_write(action, false)
    }

    pub(crate) fn with_reconcile_and_where_changes<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.reconcile_write(action, true)
    }

    fn reconcile_write<T>(
        &self,
        action: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
        where_changes: bool,
    ) -> Result<T, StoreError> {
        let mut changed = false;
        let work = |tx: &Transaction<'_>| {
            // Compare inside the write transaction so a concurrent commit can't
            // invent a change. A fenced tail also listens for commits: waking
            // it after a no-op recheck would cause it to recheck again at once.
            let before = marker_facts(tx)?;
            let writes = tx.total_changes();
            let result = action(tx)?;
            changed = tx.total_changes() != writes && marker_facts(tx)? != before;
            Ok(result)
        };
        let result = if where_changes {
            self.with_where_changes(work)
        } else {
            self.db.with_conn_fenced(work)
        };
        if result.is_ok() && changed {
            // A reader may have subscribed during the transaction, before its
            // first read could see this commit. Signal the live readers without
            // holding the listener lock.
            let listeners = self
                .reconcile_notifications
                .0
                .lock()
                .unwrap()
                .iter()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>();
            for listener in listeners {
                listener();
            }
        }
        result
    }

    pub fn record_hub_reconcile_error(
        &self,
        incident_id: &str,
        terminal: bool,
        error: &Value,
    ) -> Result<bool, RegistryError> {
        self.with_reconcile_changes(|tx| {
            Ok(tx.execute(
                "UPDATE hub_reconcile_status SET state=?2,error_json=?3,
                     updated_at_ms=CAST(unixepoch('subsec')*1000 AS INTEGER)
                     WHERE incident_id=?1 AND state='running'",
                params![
                    incident_id,
                    if terminal { "failed" } else { "running" },
                    error.to_string()
                ],
            )? == 1)
        })
        .map_err(RegistryError::Store)
    }
}

fn marker_facts(conn: &Connection) -> rusqlite::Result<Value> {
    conn.query_row(
        "SELECT i.incident_id,i.cause,p.incident_id,s.incident_id,s.state,
                CASE WHEN json_type(s.error_json,'$.code')='text'
                     THEN json_extract(s.error_json,'$.code') END,
                EXISTS(SELECT 1 FROM hub_recovery_incident r
                       WHERE r.incident_id=coalesce(p.incident_id,i.incident_id,s.incident_id)
                         AND r.finished_at IS NOT NULL)
         FROM (SELECT 1 AS id) base
         LEFT JOIN hub_reconcile_incident i USING(id)
         LEFT JOIN pending_reconcile p USING(id)
         LEFT JOIN hub_reconcile_status s USING(id)",
        [],
        |r| {
            let text = |index| r.get::<_, Option<String>>(index);
            Ok(json!({
                "open_incident_id": text(0)?,
                "open_cause": text(1)?,
                "pending_incident_id": text(2)?,
                "saved_incident_id": text(3)?,
                "state": text(4)?,
                "error_code": text(5)?,
                "permission_recovery_finished": r.get::<_, bool>(6)?,
            }))
        },
    )
}

pub(super) fn read(conn: &Connection) -> rusqlite::Result<Option<ReconcileStatus>> {
    conn.query_row(
        "SELECT incident_id,recovery_id,state,phase,done,total,backup_path,renamed_json,error_json
                 FROM hub_reconcile_status WHERE id=1",
        [],
        |r| {
            let json = |index| {
                r.get::<_, Option<String>>(index)?
                    .map(|text| serde_json::from_str(&text).map_err(decode_error))
                    .transpose()
            };
            Ok(ReconcileStatus {
                incident_id: r.get(0)?,
                recovery_id: r.get(1)?,
                state: r.get(2)?,
                phase: r.get(3)?,
                done: unsigned(r, 4)?,
                total: unsigned(r, 5)?,
                backup_path: r.get(6)?,
                renamed: json(7)?,
                error: json(8)?,
            })
        },
    )
    .optional()
}

pub(super) fn entry_count(plan: &Value) -> u64 {
    plan["entries"]
        .as_array()
        .map_or(0, |entries| entries.len() as u64)
}

pub(super) fn applied_count(plan: &Value) -> u64 {
    plan["outcomes"]
        .as_object()
        .map_or(0, |outcomes| outcomes.len() as u64)
}

pub(super) fn start(
    tx: &Transaction<'_>,
    checkpoint: &PendingReconcile,
    incident: &Incident,
    path: &str,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO hub_reconcile_status
         (id,incident_id,recovery_id,state,phase,done,total,backup_path,updated_at_ms)
         VALUES(1,?1,?2,'running','replay_hub',0,?3,?4,CAST(unixepoch('subsec')*1000 AS INTEGER))",
        params![
            checkpoint.incident_id,
            incident.recovery_id,
            to_i64(2 + entry_count(&checkpoint.plan))?,
            path
        ],
    )?;
    Ok(())
}

pub(super) fn progress(
    tx: &Transaction<'_>,
    incident_id: &str,
    phase: &str,
    done: u64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE hub_reconcile_status SET phase=?2,done=?3,error_json=NULL,
         updated_at_ms=CAST(unixepoch('subsec')*1000 AS INTEGER)
         WHERE incident_id=?1 AND state='running'",
        params![incident_id, phase, to_i64(done)?],
    )?;
    Ok(())
}

pub(super) fn complete(tx: &Transaction<'_>, incident_id: &str) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE hub_reconcile_status SET state='completed',phase='done',done=total,error_json=NULL,
         renamed_json=(SELECT json_group_array(json(rename.value)) FROM pending_reconcile p,
           json_each(p.plan,'$.entries') entry JOIN json_each(p.plan,'$.outcomes') outcome
             ON outcome.key=json_extract(entry.value,'$[0]'),
           json_each(outcome.value,'$.renamed_fonsos') rename WHERE p.incident_id=?1),
         updated_at_ms=CAST(unixepoch('subsec')*1000 AS INTEGER)
         WHERE incident_id=?1 AND state='running'",
        [incident_id],
    )?;
    Ok(())
}
