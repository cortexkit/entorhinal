use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    mutations::{append, domain, Action},
    AssignWorkspaceRequest, JournalWriter, RegistryError,
};

pub const UNPLACE_PROJECT_OP: &str = "project.unplace";

/// Wire parameters for `assign_workspace`. The existing string-only
/// `AssignWorkspaceRequest` still represents placement in a workspace.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceAssignmentRequest {
    project_id: String,
    #[serde(deserialize_with = "required_workspace")]
    workspace_id: Option<String>,
    workspace_name: Option<String>,
    pub request_key: Option<String>,
    actor: Option<String>,
}

fn required_workspace<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}

impl WorkspaceAssignmentRequest {
    pub fn journal_op(&self) -> &'static str {
        if self.workspace_id.is_some() {
            "assign_workspace"
        } else {
            UNPLACE_PROJECT_OP
        }
    }
}

impl JournalWriter<'_> {
    pub fn assign_workspace_request(
        &self,
        req: WorkspaceAssignmentRequest,
    ) -> Result<Vec<u8>, RegistryError> {
        self.assign_workspace_request_at(req, crate::now_unix_millis())
    }

    pub fn assign_workspace_request_at(
        &self,
        req: WorkspaceAssignmentRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if let Some(workspace_id) = req.workspace_id {
            return self.assign_workspace_at(
                AssignWorkspaceRequest {
                    project_id: req.project_id,
                    workspace_id,
                    workspace_name: req.workspace_name,
                    request_key: req.request_key,
                    actor: req.actor,
                },
                now,
            );
        }

        let project_id = req.project_id;
        let key = req.request_key.as_deref();
        let actor = req.actor.as_deref().unwrap_or("module");
        self.mutation(UNPLACE_PROJECT_OP, key, |tx| {
            let current: Option<String> = tx
                .query_row(
                    "SELECT pw.workspace_id FROM project p LEFT JOIN project_workspace pw USING(project_id) WHERE p.project_id=?1",
                    [&project_id],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or_else(|| domain("not_found", &project_id))?;
            self.admit_unplace(tx, &project_id, current.as_deref())?;

            let payload = json!({"projectId":project_id});
            let value = json!({"projectId":project_id,"workspaceId":null});
            let seq = if current.is_some() {
                let seq = append(tx, UNPLACE_PROJECT_OP, &payload, actor, key, now, self.principal)?;
                delete_placement(tx, &project_id)?;
                Some(seq)
            } else {
                None
            };
            Ok(Action {
                changed: seq.is_some(),
                seq,
                value,
                payload,
            })
        })
    }
}

fn delete_placement(conn: &Connection, project_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM project_workspace WHERE project_id=?1",
        [project_id],
    )?;
    conn.execute(
        "DELETE FROM workspace_member WHERE ref_kind='local' AND device_fingerprint='' AND project_id=?1",
        [project_id],
    )?;
    Ok(())
}

pub(crate) fn replay(conn: &Connection, payload: &Value) -> rusqlite::Result<()> {
    let project_id: String = serde_json::from_value(payload["projectId"].clone())
        .map_err(crate::shared_entry::decode_error)?;
    delete_placement(conn, &project_id)
}
