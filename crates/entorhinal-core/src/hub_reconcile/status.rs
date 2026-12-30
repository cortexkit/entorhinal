use super::*;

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

    pub fn record_hub_reconcile_error(
        &self,
        incident_id: &str,
        terminal: bool,
        error: &Value,
    ) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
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
