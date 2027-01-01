use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use crate::{
    mutations::{cached, domain},
    JournalWriter, RegisterRequest, RegistryError, RegistryStore,
};

pub const WORKSPACE: &str = "create_workspace";
const MAX_NAME: usize = 80;

pub(crate) fn check_phone_digest(
    conn: &Connection,
    key: &str,
    digest: &str,
) -> Result<(), RegistryError> {
    let saved: Option<String> = conn.query_row(
        "SELECT json_extract(payload_json,'$.phone_creation_digest') FROM registry_journal WHERE request_key=?1",
        [key],
        |row| row.get(0),
    )?;
    if saved.as_deref() != Some(digest) {
        return Err(domain(
            "request_key_conflict",
            "request key has different creation arguments",
        ));
    }
    Ok(())
}

impl RegistryStore {
    pub fn phone_creation_cache(
        &self,
        op: &str,
        key: &str,
        digest: &str,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        self.read(|conn| {
            Ok((|| {
                if let Some(reply) = cached(conn, op, Some(key))? {
                    check_phone_digest(conn, key, digest)?;
                    return Ok(Some(reply));
                }
                if conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM registry_journal WHERE request_key=?1)",
                    [key],
                    |row| row.get::<_, bool>(0),
                )? {
                    return Err(domain(
                        "request_key_conflict",
                        "request key has different creation arguments",
                    ));
                }
                Ok(None)
            })())
        })?
    }
}

fn phone_name(raw: &str, field: &str) -> Result<String, RegistryError> {
    let name = raw.trim();
    let detail = if name.is_empty() {
        json!({"field":field,"reason":"empty"})
    } else if name.chars().count() > MAX_NAME {
        json!({"field":field,"reason":"too_long","max":MAX_NAME})
    } else if name.chars().any(crate::prompt_text::is_invisible) {
        json!({"field":field,"reason":"characters"})
    } else {
        return Ok(name.to_owned());
    };
    Err(refusal("invalid_name", "invalid name", detail))
}

fn refusal(code: &str, message: &str, detail: Value) -> RegistryError {
    RegistryError::Domain {
        code: code.into(),
        message: message.into(),
        detail: Some(detail),
    }
}

#[derive(Clone, Debug)]
pub enum Creation {
    Workspace {
        id: String,
        name: String,
        key: String,
        phone: bool,
    },
    Project {
        request: RegisterRequest,
        new_workspace: Option<String>,
    },
}

impl Creation {
    pub fn workspace(
        id: String,
        raw: &str,
        key: String,
        phone: bool,
    ) -> Result<Self, RegistryError> {
        let name = if phone {
            phone_name(raw, "name")?
        } else {
            let name = raw.trim();
            if name.is_empty() {
                return Err(domain("invalid_name", "workspace name must not be empty"));
            }
            name.to_owned()
        };
        Ok(Self::Workspace {
            id,
            name,
            key,
            phone,
        })
    }

    pub fn project(
        mut request: RegisterRequest,
        new_workspace: Option<String>,
    ) -> Result<Self, RegistryError> {
        request.name = phone_name(&request.name, "name")?;
        request.normalize()?;
        let new_workspace = new_workspace
            .as_deref()
            .map(|name| phone_name(name, "workspace"))
            .transpose()?;
        Ok(Self::Project {
            request,
            new_workspace,
        })
    }

    fn op(&self) -> &'static str {
        match self {
            Self::Workspace { .. } => WORKSPACE,
            Self::Project { .. } => "register",
        }
    }

    pub fn key(&self) -> Option<&str> {
        match self {
            Self::Workspace { key, .. } => Some(key),
            Self::Project { request, .. } => request.request_key.as_deref(),
        }
    }

    pub fn cached(
        &self,
        store: &RegistryStore,
        digest: Option<&str>,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        if let Some((key, digest)) = self.key().zip(digest) {
            store.phone_creation_cache(self.op(), key, digest)
        } else {
            store.shared_request_cache(self.op(), self.key())
        }
    }

    pub fn existing_workspace_name(
        &self,
        store: &RegistryStore,
    ) -> Result<Option<String>, RegistryError> {
        store.read(|conn| Ok(self.check(conn)))?
    }

    fn check(&self, conn: &Connection) -> Result<Option<String>, RegistryError> {
        match self {
            Self::Workspace {
                id, name, phone, ..
            } => {
                check_workspace(conn, id, name, *phone)?;
                Ok(None)
            }
            Self::Project {
                request,
                new_workspace,
            } => {
                let workspace_name = match (request.workspace_id.as_deref(), new_workspace) {
                    (Some(id), Some(name)) => {
                        check_workspace(conn, id, name, true)?;
                        None
                    }
                    (Some(id), None) => Some(
                        conn.query_row(
                            "SELECT name FROM workspace WHERE workspace_id=?1",
                            [id],
                            |r| r.get(0),
                        )
                        .optional()?
                        .ok_or_else(|| {
                            domain("unknown_workspace", "workspace must already exist")
                        })?,
                    ),
                    _ => None,
                };
                let mut names = conn.prepare(
                    "SELECT p.project_id,p.name FROM project p LEFT JOIN project_workspace w
                       ON p.project_id=w.project_id WHERE w.workspace_id IS ?1 ORDER BY p.project_id",
                )?;
                let rows = names.query_map(params![request.workspace_id], id_and_name)?;
                on_duplicate(rows, &request.name, "project_id")?;
                if let Some(id) = &request.project_id {
                    let exists = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1)",
                        [id],
                        |r| r.get::<_, bool>(0),
                    )?;
                    if exists || crate::mutations::project_id_was_removed(conn, id)? {
                        return Err(domain("project_id_occupied", id));
                    }
                }
                Ok(workspace_name)
            }
        }
    }

    pub fn commit(
        self,
        writer: &JournalWriter<'_>,
        expected_workspace: Option<&str>,
        digest: Option<&str>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let proof = self.key().zip(digest);
        writer.mutation_checked(
            self.op(),
            self.key(),
            |tx| {
                if let Some((key, digest)) = proof {
                    check_phone_digest(tx, key, digest)?;
                }
                Ok(())
            },
            |tx| {
                // A name can be claimed or an existing workspace can change while
                // the prompt is visible. Check under the same lock as creation.
                if self.check(tx)?.as_deref() != expected_workspace {
                    return Err(domain(
                        "operator_approval_stale",
                        "workspace name changed during confirmation",
                    ));
                }
                let mut action = match &self {
                    Self::Workspace { id, name, key, .. } => {
                        writer.create_workspace_in(tx, id, name, Some(key), now)?
                    }
                    Self::Project {
                        request,
                        new_workspace,
                    } => {
                        if let Some(name) = new_workspace {
                            let id = request
                                .workspace_id
                                .as_deref()
                                .expect("new workspace has an ID");
                            writer.create_workspace_in(tx, id, name, None, now)?;
                        }
                        let mut action = writer.register_in(tx, request, now, None)?;
                        action.value["folderApprovals"] = json!([]);
                        if let Some(id) = &request.workspace_id {
                            action.value["workspaceId"] = json!(id);
                        }
                        action
                    }
                };
                if let Some((_, digest)) = proof {
                    // Keep the content proof with the local keyed reply. Other
                    // register calls still use their original replay rules.
                    action.payload["phone_creation_digest"] = json!(digest);
                }
                Ok(action)
            },
        )
    }
}

fn id_and_name(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, String)> {
    Ok((row.get(0)?, row.get(1)?))
}

fn on_duplicate(
    rows: impl Iterator<Item = rusqlite::Result<(String, String)>>,
    wanted: &str,
    field: &str,
) -> Result<(), RegistryError> {
    let wanted = wanted.to_lowercase();
    for row in rows {
        let (id, name) = row?;
        if name.trim().to_lowercase() == wanted {
            return Err(refusal(
                "name_taken",
                "that name is already in use",
                json!({(field):id}),
            ));
        }
    }
    Ok(())
}

fn check_workspace(
    conn: &Connection,
    id: &str,
    name: &str,
    phone: bool,
) -> Result<(), RegistryError> {
    if phone {
        let mut names =
            conn.prepare("SELECT workspace_id,name FROM workspace ORDER BY workspace_id")?;
        on_duplicate(names.query_map([], id_and_name)?, name, "workspace_id")?;
    }
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM workspace WHERE workspace_id=?1)",
        [id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(domain("workspace_exists", id));
    }
    Ok(())
}
