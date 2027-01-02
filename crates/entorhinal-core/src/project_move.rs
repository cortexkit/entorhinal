use cortexkit_causes::Cause;
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;
use serde_json::{json, Value};

use crate::agent::{
    carry::{plan_carry, Carry, TakenName},
    supervisors::{crossing_link_causes, project_crossing_links, CrossingLink},
};
use crate::mutations::domain;
use crate::project_unplace::AssignmentWorkspace;
use crate::{RegistryError, RegistryStore};

#[derive(Serialize)]
struct NamedId {
    id: String,
    name: String,
}

impl NamedId {
    fn reply(&self) -> Value {
        json!({"id": self.id, "name": crate::causes::fit_name(&self.name)})
    }
}

pub(crate) struct ProjectPlacement {
    pub(crate) name: String,
    pub(crate) created_at: i64,
    pub(crate) workspace: Option<String>,
}

impl ProjectPlacement {
    pub(crate) fn read(conn: &Connection, project_id: &str) -> Result<Self, RegistryError> {
        conn.query_row(
            "SELECT name,created_at,pw.workspace_id FROM project p
             LEFT JOIN project_workspace pw USING(project_id) WHERE p.project_id=?1",
            [project_id],
            |r| {
                Ok(Self {
                    name: r.get(0)?,
                    created_at: r.get(1)?,
                    workspace: r.get(2)?,
                })
            },
        )
        .optional()?
        .ok_or_else(|| domain("not_found", project_id))
    }
}

pub(crate) struct MovePreview {
    project: NamedId,
    from: Option<NamedId>,
    to: NamedId,
    fonsos: Vec<NamedId>,
    pub(crate) links: Vec<CrossingLink>,
    blocked: Vec<TakenName>,
}

impl MovePreview {
    pub(crate) fn read(
        conn: &Connection,
        project_id: &str,
        placement: &ProjectPlacement,
        workspace_id: &str,
        carry: Option<&Carry>,
        links: Vec<CrossingLink>,
    ) -> Result<Self, RegistryError> {
        let to = AssignmentWorkspace::existing(conn, workspace_id)?.into();
        let from = placement
            .workspace
            .as_deref()
            .map(|id| AssignmentWorkspace::existing(conn, id).map(NamedId::from))
            .transpose()?;
        let mut query = conn.prepare(
            "SELECT agent_id,name FROM agent WHERE project_id=?1
             AND role IN ('head','hiree') AND terminal_reason IS NULL
             ORDER BY role,name COLLATE NOCASE,name,agent_id",
        )?;
        let fonsos = query
            .query_map([project_id], |r| {
                Ok(NamedId {
                    id: r.get(0)?,
                    name: r.get(1)?,
                })
            })?
            .collect::<rusqlite::Result<_>>()?;
        let to: NamedId = to;
        let blocked = carry
            .map(|carry| carry.taken_names(conn, &to.name))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            project: NamedId {
                id: project_id.into(),
                name: placement.name.clone(),
            },
            from,
            to,
            fonsos,
            links,
            blocked,
        })
    }

    pub(crate) fn digest(&self) -> String {
        // The display limits must not let an unseen name or link change without
        // invalidating an approval based on this plan.
        entorhinal_catalog::sha256_hex(crate::shared_entry::canonical_bytes(&json!([
            "project.move_preview.v1",
            self.project,
            self.from,
            self.to,
            self.fonsos,
            self.links,
            self.blocked
        ])))
    }

    fn refusal_causes(&self) -> Vec<Cause> {
        self.blocked
            .iter()
            .take(10)
            .map(TakenName::cause)
            .chain(crossing_link_causes(&self.links))
            .collect()
    }

    pub(crate) fn check_digest(&self, digest: &str) -> Result<(), RegistryError> {
        if self.digest() == digest {
            return Ok(());
        }
        let causes = self.refusal_causes();
        Err(RegistryError::Domain {
            code: "operator_approval_stale".into(),
            message: "The project move changed. Check the move again.".into(),
            detail: (!causes.is_empty()).then(|| json!({"causes": causes})),
        })
    }

    fn reply(&self) -> Value {
        let mut reply = json!({
            "project": self.project.reply(),
            "to": self.to.reply(),
            "fonsos": self.fonsos.iter().take(20).map(NamedId::reply).collect::<Vec<_>>(),
            "fonsos_total": self.fonsos.len(),
            "crossing_links": self.links.iter().take(20).map(CrossingLink::reply).collect::<Vec<_>>(),
            "crossing_links_total": self.links.len(),
            "blocked_by": self.blocked.iter().take(10).map(TakenName::preview_cause).collect::<Vec<_>>(),
            "plan_digest": self.digest(),
        });
        if let Some(from) = &self.from {
            reply["from"] = from.reply();
        }
        reply
    }
}

impl From<AssignmentWorkspace> for NamedId {
    fn from(workspace: AssignmentWorkspace) -> Self {
        Self {
            id: workspace.id,
            name: workspace.name,
        }
    }
}

impl RegistryStore {
    pub fn project_move_preview(
        &self,
        project_id: &str,
        workspace_id: &str,
    ) -> Result<Value, RegistryError> {
        let workspace_id = crate::mutations::validate_workspace_id(workspace_id)?;
        self.read(|conn| {
            Ok((|| {
                let placement = ProjectPlacement::read(conn, project_id)?;
                let moving = placement.workspace.as_deref() != Some(&workspace_id);
                let carry = moving
                    .then(|| plan_carry(conn, project_id, &workspace_id))
                    .transpose()?;
                let links = if moving {
                    project_crossing_links(conn, project_id, &workspace_id)?
                } else {
                    Vec::new()
                };
                Ok(MovePreview::read(
                    conn,
                    project_id,
                    &placement,
                    &workspace_id,
                    carry.as_ref(),
                    links,
                )?
                .reply())
            })())
        })?
    }
}
