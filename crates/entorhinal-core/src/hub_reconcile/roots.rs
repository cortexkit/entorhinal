use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection};
use serde_json::{json, Value};

use crate::{
    hub_join::data::{read_roots, replay_roots, Roots, LOCAL_ROOTS, ROOT_TABLES},
    mutations::append,
    shared_entry::decode_error,
    RegistryError, RegistryStore,
};

use super::stale;

impl RegistryStore {
    pub fn capture_reconcile_roots(&self) -> Result<Value, RegistryError> {
        self.read(|conn| {
            let mut rows = capture(conn)?;
            let epochs = keys(&rows, "root_approval", "registration_epoch");
            rows.get_mut("root_binding")
                .expect("root binding captured")
                .retain(|row| epochs.contains(&row["registration_epoch"].to_string()));
            let roots = keys(&rows, "root_binding", "canonical_root");
            retain_by(&mut rows, "project_root", "canonical_root", &roots);
            retain_by(&mut rows, "root_owned_remotes", "canonical_root", &roots);
            retain_by(&mut rows, "retired_binding", "canonical_root", &roots);
            retain_by(
                &mut rows,
                "derived_root_parent",
                "registration_epoch",
                &epochs,
            );
            let workspaces = keys(&rows, "workspace_root_approval", "workspace_id");
            retain_by(&mut rows, "workspace_root", "workspace_id", &workspaces);
            serde_json::to_value(rows).map_err(decode_error)
        })
    }

    /// Root restoration and the checkpoint advance commit together. Retrying
    /// a crashed recovery must not append the same local approval twice.
    pub fn finish_reconcile_roots(
        &self,
        incident_id: &str,
        plan: &Value,
        now: i64,
    ) -> Result<(), RegistryError> {
        self.with_reconcile_and_where_changes(|tx| {
            let mut plan = plan.clone();
            let mut rows: Roots =
                serde_json::from_value(plan["roots"].clone()).map_err(decode_error)?;
            if ROOT_TABLES.iter().any(|table| !rows.contains_key(*table)) {
                return Err(stale());
            }
            retain_owner(tx, &mut rows, "root_binding", "project", "project_id")?;
            retain_owner(tx, &mut rows, "workspace_root", "workspace", "workspace_id")?;
            let roots = keys(&rows, "root_binding", "canonical_root");
            let epochs = keys(&rows, "root_binding", "registration_epoch");
            let workspaces = keys(&rows, "workspace_root", "workspace_id");
            retain_by(&mut rows, "project_root", "canonical_root", &roots);
            retain_by(&mut rows, "root_owned_remotes", "canonical_root", &roots);
            retain_by(&mut rows, "retired_binding", "canonical_root", &roots);
            retain_by(&mut rows, "root_approval", "registration_epoch", &epochs);
            retain_by(
                &mut rows,
                "derived_root_parent",
                "registration_epoch",
                &epochs,
            );
            retain_by(
                &mut rows,
                "workspace_root_approval",
                "workspace_id",
                &workspaces,
            );
            plan["restored_roots"] = json!(roots.len() + workspaces.len());
            if tx.execute(
                "UPDATE pending_reconcile SET plan=?2,step=2 WHERE incident_id=?1 AND step=1",
                params![incident_id, plan.to_string()],
            )? != 1
            {
                return Err(stale());
            }
            super::status::progress(tx, incident_id, "finishing", 1 + super::status::entry_count(&plan))?;
            // A confirmed carry can still be skipped if its dependencies no
            // longer exist on the hub. Protect the binding until that decision.
            tx.execute("DELETE FROM session_binding WHERE NOT EXISTS (
                SELECT 1 FROM agent WHERE agent.agent_id=session_binding.agent_id AND terminal_reason IS NULL)", [])?;
            if !roots.is_empty() || !workspaces.is_empty() {
                let payload = serde_json::to_value(rows).map_err(decode_error)?;
                let seq = append(tx, LOCAL_ROOTS, &payload, "operator", None, now, "direct")?;
                replay_roots(tx, payload, seq)?;
            }
            Ok(())
        })
        .map_err(RegistryError::Store)
    }
}

fn capture(conn: &Connection) -> rusqlite::Result<Roots> {
    ROOT_TABLES
        .iter()
        .map(|table| Ok(((*table).to_owned(), read_roots(conn, table)?)))
        .collect::<rusqlite::Result<BTreeMap<_, _>>>()
}

fn keys(rows: &Roots, table: &str, column: &str) -> BTreeSet<String> {
    rows[table]
        .iter()
        .map(|row| row[column].to_string())
        .collect()
}

fn retain_by(rows: &mut Roots, table: &str, column: &str, keys: &BTreeSet<String>) {
    rows.get_mut(table)
        .expect("root table captured")
        .retain(|row| keys.contains(&row[column].to_string()));
}

fn retain_owner(
    conn: &Connection,
    rows: &mut Roots,
    table: &str,
    owner: &str,
    key: &str,
) -> rusqlite::Result<()> {
    let mut statement = conn.prepare(&format!("SELECT {key} FROM {owner}"))?;
    let ids = statement.query_map([], |row| row.get::<_, String>(0))?;
    let ids = ids
        .map(|id| id.map(|id| json!(id).to_string()))
        .collect::<rusqlite::Result<_>>()?;
    retain_by(rows, table, key, &ids);
    Ok(())
}
