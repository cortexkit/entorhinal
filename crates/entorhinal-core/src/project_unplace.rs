use std::cell::RefCell;

use rusqlite::{Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    agent::{
        supervisors::CROSSING_WORKSPACE_LINK, OperatorApproval, PlacementConfirmation,
        PlacementPlan, OPERATOR_SUMMARY_LIMIT,
    },
    causes::causes_only,
    mutations::{append, domain, Action},
    AssignWorkspaceRequest, JournalWriter, RegistryError, RegistryStore,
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
    #[serde(skip)]
    phone_digest: Option<String>,
}

fn required_workspace<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}

impl WorkspaceAssignmentRequest {
    pub fn with_phone_digest(mut self, digest: String) -> Result<Self, RegistryError> {
        if self.workspace_id.is_none() || self.workspace_name.is_some() {
            return Err(domain(
                "write_not_permitted",
                "a phone can only move a project into an existing workspace",
            ));
        }
        self.phone_digest = Some(digest);
        Ok(self)
    }

    pub fn cached(&self, store: &RegistryStore) -> Result<Option<Vec<u8>>, RegistryError> {
        if let Some((key, digest)) = self
            .request_key
            .as_deref()
            .zip(self.phone_digest.as_deref())
        {
            store.phone_creation_cache(self.journal_op(), key, digest)
        } else {
            store.shared_request_cache(self.journal_op(), self.request_key.as_deref())
        }
    }

    pub fn journal_op(&self) -> &'static str {
        if self.workspace_id.is_some() {
            "assign_workspace"
        } else {
            UNPLACE_PROJECT_OP
        }
    }

    pub fn precheck(
        &self,
        store: &RegistryStore,
        now: i64,
        suffix: &str,
    ) -> Result<WorkspaceAssignmentPrecheck, RegistryError> {
        if let Some(body) = self.cached(store)? {
            return Ok(WorkspaceAssignmentPrecheck::Cached(body));
        }
        let placement = RefCell::new(None);
        let state = RefCell::new(None);
        let mut writer = store.with_principal("direct");
        writer.probe = Some(&placement);
        writer.assign_workspace_checked(self.clone(), now, AssignmentCheck::Probe(&state))?;
        let state = state
            .into_inner()
            .expect("assignment probe captures the reviewed state");
        let placement = placement.into_inner();
        if self.phone_digest.is_some() {
            let destination = state
                .destination
                .as_ref()
                .filter(|workspace| workspace.created_at.is_some())
                .ok_or_else(|| domain("unknown_workspace", "workspace must already exist"))?;
            if state.source.as_ref() == Some(destination) {
                return Err(domain(
                    "already_placed",
                    "the project is already in this workspace",
                ));
            }
        }
        let mut summary = state.summary();
        if let Some(placement) = &placement {
            if state.destination.is_some() {
                summary.push_str("; ");
                summary.push_str(&placement.summary);
            }
        }
        summary.push_str(suffix);
        if self.phone_digest.is_none() && summary.chars().count() > OPERATOR_SUMMARY_LIMIT {
            return Err(domain(
                "operator_summary_too_long",
                "project and workspace do not fit in one presence prompt",
            ));
        }
        Ok(WorkspaceAssignmentPrecheck::Ready(Box::new(
            WorkspaceAssignmentPlan {
                state,
                placement,
                summary,
            },
        )))
    }

    pub fn commit(
        self,
        writer: JournalWriter<'_>,
        plan: WorkspaceAssignmentPlan,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let confirmation = plan
            .placement
            .map_or(PlacementConfirmation::NoPrompt, |placement| {
                PlacementConfirmation::Approved(OperatorApproval::for_placement(placement))
            });
        let digest = self.phone_digest.clone();
        writer
            .with_confirmation(confirmation)
            .assign_workspace_checked(
                self,
                now,
                AssignmentCheck::Approved(&plan.state, digest.as_deref()),
            )
    }
}

pub enum WorkspaceAssignmentPrecheck {
    Cached(Vec<u8>),
    Ready(Box<WorkspaceAssignmentPlan>),
}

#[derive(Clone)]
pub struct WorkspaceAssignmentPlan {
    state: AssignmentState,
    placement: Option<PlacementPlan>,
    summary: String,
}

impl WorkspaceAssignmentPlan {
    pub fn named_destination(&self) -> Option<(&str, &str)> {
        self.state
            .destination
            .as_ref()
            .map(|workspace| (self.state.project_name.as_str(), workspace.name.as_str()))
    }

    pub fn summary(&self) -> &str {
        &self.summary
    }

    pub fn removes_placement(&self) -> bool {
        self.state.source.is_some() && self.state.destination.is_none()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AssignmentState {
    project_id: String,
    project_name: String,
    created_at: i64,
    source: Option<AssignmentWorkspace>,
    destination: Option<AssignmentWorkspace>,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AssignmentWorkspace {
    id: String,
    name: String,
    created_at: Option<i64>,
}

impl AssignmentWorkspace {
    pub(crate) fn read(conn: &Connection, id: &str, name: Option<&str>) -> rusqlite::Result<Self> {
        let row: Option<(String, i64)> = conn
            .query_row(
                "SELECT name,created_at FROM workspace WHERE workspace_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (name, created_at) = row.map_or_else(
            || (name.unwrap_or(id).to_owned(), None),
            |(name, at)| (name, Some(at)),
        );
        Ok(Self {
            id: id.into(),
            name,
            created_at,
        })
    }

    pub(crate) fn label(&self) -> String {
        let new = if self.created_at.is_none() {
            "new "
        } else {
            ""
        };
        use crate::prompt_text::quote_debug as quote;
        format!("{new}workspace {} ({})", quote(&self.name), quote(&self.id))
    }
}

impl AssignmentState {
    fn summary(&self) -> String {
        use crate::prompt_text::quote_debug as quote;
        let project = format!(
            "project {} ({})",
            quote(&self.project_name),
            quote(&self.project_id)
        );
        match (&self.source, &self.destination) {
            (_, Some(destination)) => format!("Place {project} in {}", destination.label()),
            (Some(source), None) => format!("Take {project} out of {}", source.label()),
            (None, None) => format!("Clear workspace placement for {project}"),
        }
    }
}

#[test]
fn prompt_text_assignment_escapes_project_and_workspace() {
    crate::prompt_text::fixtures::assert_prompt(
        r#"Place project "Sample Name" ("P") in workspace "Sample Name" ("W")"#,
        |name| {
            AssignmentState {
                project_id: "P".into(),
                project_name: name.into(),
                created_at: 1,
                source: None,
                destination: Some(AssignmentWorkspace {
                    id: "W".into(),
                    name: name.into(),
                    created_at: Some(1),
                }),
            }
            .summary()
        },
    );
}

pub(crate) enum AssignmentCheck<'a> {
    None,
    Probe(&'a RefCell<Option<AssignmentState>>),
    Approved(&'a AssignmentState, Option<&'a str>),
}

impl AssignmentCheck<'_> {
    pub(crate) fn phone_digest(&self) -> Option<&str> {
        match self {
            Self::Approved(_, digest) => *digest,
            _ => None,
        }
    }

    pub(crate) fn review(
        &self,
        conn: &Connection,
        project_id: &str,
        current: Option<&str>,
        target: Option<(&str, Option<&str>)>,
    ) -> Result<(), RegistryError> {
        if matches!(self, Self::None) {
            return Ok(());
        }
        let (project_name, created_at) = conn.query_row(
            "SELECT name,created_at FROM project WHERE project_id=?1",
            [project_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let state = AssignmentState {
            project_id: project_id.into(),
            project_name,
            created_at,
            source: current
                .map(|id| AssignmentWorkspace::read(conn, id, None))
                .transpose()?,
            destination: target
                .map(|(id, name)| AssignmentWorkspace::read(conn, id, name))
                .transpose()?,
        };
        match self {
            Self::Probe(probe) => *probe.borrow_mut() = Some(state),
            Self::Approved(plan, _) if **plan != state => return Err(stale(None)),
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn verify<T>(&self, result: Result<T, RegistryError>) -> Result<T, RegistryError> {
        result.map_err(|error| match (self, error) {
            (Self::Approved(..), RegistryError::Domain { code, detail, .. }) => {
                let crossing_link = code == "invalid_supervisor"
                    && detail.as_ref().and_then(|d| d["reason"].as_str())
                        == Some(CROSSING_WORKSPACE_LINK);
                // The name check may already have marked the approval stale.
                // Keep the explanation without the original refusal's fields.
                let detail = if crossing_link
                    || matches!(code.as_str(), "name_conflict" | "operator_approval_stale")
                {
                    causes_only(detail)
                } else {
                    None
                };
                stale(detail)
            }
            (_, error) => error,
        })
    }
}

fn stale(detail: Option<Value>) -> RegistryError {
    RegistryError::Domain {
        code: "operator_approval_stale".into(),
        message: "the project or workspace placement changed after operator confirmation".into(),
        detail,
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
        self.assign_workspace_checked(req, now, AssignmentCheck::None)
    }

    fn assign_workspace_checked(
        &self,
        req: WorkspaceAssignmentRequest,
        now: i64,
        check: AssignmentCheck<'_>,
    ) -> Result<Vec<u8>, RegistryError> {
        if let Some(workspace_id) = req.workspace_id {
            return self.assign_workspace_at_checked(
                AssignWorkspaceRequest {
                    project_id: req.project_id,
                    workspace_id,
                    workspace_name: req.workspace_name,
                    request_key: req.request_key,
                    actor: req.actor,
                },
                now,
                check,
            );
        }

        let project_id = req.project_id;
        let key = req.request_key.as_deref();
        let actor = req.actor.as_deref().unwrap_or("module");
        self.mutation(UNPLACE_PROJECT_OP, key, |tx| {
            let current: Option<String> = check.verify(tx
                .query_row(
                    "SELECT pw.workspace_id FROM project p LEFT JOIN project_workspace pw USING(project_id) WHERE p.project_id=?1",
                    [&project_id],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or_else(|| domain("not_found", &project_id)))?;
            check.review(tx, &project_id, current.as_deref(), None)?;
            check.verify(self.admit_unplace(tx, &project_id, current.as_deref()).map_err(Into::into))?;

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
