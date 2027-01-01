//! Local checkpoints for creating project checkouts. Only the resulting project
//! registration and approval belong to the registry journal.
use crate::{
    mutations::{domain, validate_workspace_id},
    root_keys::RootKey,
    RegistryError, RegistryStore,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

pub(crate) const V57_PROJECT_FOLDER_JOBS: &str = "
    CREATE TABLE project_folder_job (
      job_id TEXT PRIMARY KEY NOT NULL,
      request_key TEXT UNIQUE NOT NULL,
      request_digest TEXT NOT NULL,
      parent TEXT NOT NULL,
      parent_file_id TEXT NOT NULL,
      name TEXT NOT NULL,
      checkout_file_id TEXT,
      awaiting_hub INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL
    );";

pub(crate) const V62_PROJECT_FOLDER_TARGET: &str = "
    ALTER TABLE project_folder_job ADD COLUMN target_workspace_id TEXT;
    ALTER TABLE project_folder_job ADD COLUMN target_project_id TEXT;
";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Destination {
    pub workspace_id: String,
    pub root: String,
    pub file_id: String,
    approval_seq: i64,
}

#[derive(Clone)]
pub struct Registration {
    pub destination: Destination,
    pub project_id: Option<String>,
    pub root_key: RootKey,
    pub path: String,
    pub file_id: String,
    pub label: String,
}

impl Registration {
    pub(crate) fn check(&self, conn: &Connection) -> Result<(), RegistryError> {
        recheck_destination(
            conn,
            &self.destination,
            self.project_id.as_deref(),
            &self.root_key,
        )?;
        if crate::file_id(self.path.as_ref()).as_deref() != Some(&self.file_id) {
            return Err(stale_registration());
        }
        let canonical = crate::mutations::canonical(&self.path)?;
        let (remotes, error) = crate::ownership::root_remotes(conn, &canonical)?;
        if error.is_some()
            || crate::root_keys::choose(&remotes, Some(&self.label)).as_ref()
                != Some(&self.root_key)
        {
            return Err(domain(
                "root_key_conflict",
                "the checkout's root key does not match the confirmed source",
            ));
        }
        if conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root WHERE canonical_root=?1)",
            [&canonical],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(stale_registration());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Preparing,
    Cloning,
    CheckingOut,
    Registering,
    Done,
    Failed,
    Cancelled,
}

impl State {
    pub fn finished(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Cancelled)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitingFor {
    MainComputer,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Status {
    pub job_id: String,
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub objects: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_objects: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_submodules: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_lfs: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<WaitingFor>,
}

impl Status {
    pub fn preparing(job_id: String) -> Self {
        Self {
            job_id,
            state: State::Preparing,
            received_bytes: None,
            objects: None,
            total_objects: None,
            project_id: None,
            path: None,
            has_submodules: None,
            has_lfs: None,
            reason: None,
            message: None,
            retry_after_ms: None,
            waiting_for: None,
        }
    }
}

pub struct Unfinished {
    pub parent: String,
    pub parent_file_id: String,
    pub name: String,
    pub checkout_file_id: Option<String>,
    pub awaiting_hub: bool,
    pub target_workspace_id: Option<String>,
    pub target_project_id: Option<String>,
    pub status: Status,
}

pub struct NewJob<'a> {
    pub id: &'a str,
    pub request_key: &'a str,
    pub digest: &'a str,
    pub destination: &'a Destination,
    pub name: &'a str,
    pub project: Option<&'a str>,
    pub source_key: &'a RootKey,
    pub deadline: std::time::Instant,
}

pub fn source_key(origin: Option<&str>, label: &str) -> RootKey {
    match origin.and_then(crate::binding::parse_github_url) {
        Some((owner, repo)) => RootKey {
            kind: "remote".into(),
            root_key: format!("{}/{}", owner.to_lowercase(), repo.to_lowercase()),
        },
        None => RootKey {
            kind: "label".into(),
            root_key: label.into(),
        },
    }
}

fn replay(conn: &Connection, key: &str, digest: &str) -> Result<Option<String>, RegistryError> {
    let job = conn
        .query_row(
            "SELECT job_id, request_digest FROM project_folder_job WHERE request_key=?1",
            [key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    match job {
        Some((_, saved)) if saved != digest => Err(domain(
            "request_key_reused",
            "this request key names a different folder add",
        )),
        Some((id, _)) => Ok(Some(id)),
        None => Ok(None),
    }
}

impl RegistryStore {
    pub fn project_folder_replay(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<String>, RegistryError> {
        self.read(|conn| Ok(replay(conn, key, digest)))?
    }

    pub fn project_folder_destination(
        &self,
        workspace: Option<&str>,
        project: Option<&str>,
        key: &RootKey,
    ) -> Result<Destination, RegistryError> {
        self.read(|conn| Ok(destination(conn, workspace, project, key)))?
    }

    pub fn recheck_project_folder_destination(
        &self,
        approved: &Destination,
        project: Option<&str>,
        key: &RootKey,
    ) -> Result<(), RegistryError> {
        self.read(|conn| Ok(recheck_destination(conn, approved, project, key)))?
    }

    pub fn check_project_folder_target(
        &self,
        workspace: &str,
        project: Option<&str>,
    ) -> Result<(), RegistryError> {
        self.read(|conn| Ok(check_target(conn, workspace, project)))?
    }

    pub fn insert_project_folder_job(&self, job: NewJob<'_>) -> Result<String, RegistryError> {
        let status =
            serde_json::to_string(&Status::preparing(job.id.to_owned())).map_err(status_error)?;
        self.db.with_conn_fenced(|conn| {
            if std::time::Instant::now() >= job.deadline {
                return Ok(Err(domain("folder_job_timeout", "project folder admission deadline expired")));
            }
            match replay(conn, job.request_key, job.digest) {
                Ok(Some(id)) => return Ok(Ok(id)),
                Ok(None) => {},
                Err(error) => return Ok(Err(error)),
            }
            match destination(conn, Some(&job.destination.workspace_id), job.project, job.source_key) {
                Ok(current) if &current == job.destination => {},
                _ => return Ok(Err(domain("operator_approval_stale", "the workspace folder or project changed after confirmation"))),
            }
            conn.execute(
                "INSERT INTO project_folder_job(job_id,request_key,request_digest,parent,parent_file_id,name,status,target_workspace_id,target_project_id)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![job.id, job.request_key, job.digest, job.destination.root, job.destination.file_id, job.name, status, job.destination.workspace_id, job.project],
            )?;
            Ok(Ok(job.id.to_owned()))
        }).map_err(RegistryError::Store)?
    }

    pub fn project_folder_job(&self, id: &str) -> Result<Option<Status>, RegistryError> {
        let status: Option<String> = self.read(|conn| {
            conn.query_row(
                "SELECT status FROM project_folder_job WHERE job_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
        })?;
        status
            .map(|status| serde_json::from_str(&status))
            .transpose()
            .map_err(status_error)
    }

    pub fn update_project_folder_job(
        &self,
        status: &Status,
        checkout_file_id: Option<&str>,
    ) -> Result<(), RegistryError> {
        self.checkpoint_project_folder_job(status, checkout_file_id, false)
    }

    pub fn checkpoint_project_folder_job(
        &self,
        status: &Status,
        checkout_file_id: Option<&str>,
        awaiting_hub: bool,
    ) -> Result<(), RegistryError> {
        let body = serde_json::to_string(status).map_err(status_error)?;
        self.db.with_conn_fenced(|conn| {
            conn.execute("UPDATE project_folder_job SET status=?1,checkout_file_id=coalesce(?2,checkout_file_id),awaiting_hub=?3 WHERE job_id=?4",
                params![body, checkout_file_id, awaiting_hub, status.job_id])?;
            Ok(())
        }).map_err(RegistryError::Store)?;
        Ok(())
    }

    pub fn unfinished_project_folders(&self) -> Result<Vec<Unfinished>, RegistryError> {
        self.read(|conn| Ok((|| {
            let mut query = conn.prepare("SELECT parent,parent_file_id,name,checkout_file_id,awaiting_hub,status,target_workspace_id,target_project_id FROM project_folder_job WHERE awaiting_hub OR json_extract(status,'$.state') NOT IN ('done','failed','cancelled') ORDER BY job_id")?;
            let mut rows = query.query([])?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next()? {
                jobs.push(Unfinished { parent: row.get(0)?, parent_file_id: row.get(1)?, name: row.get(2)?,
                    checkout_file_id: row.get(3)?, awaiting_hub: row.get(4)?, status: serde_json::from_str(&row.get::<_, String>(5)?).map_err(status_error)?,
                    target_workspace_id: row.get(6)?, target_project_id: row.get(7)? });
            }
            Ok(jobs)
        })()))?
    }

    pub fn project_folder_registered_path(
        &self,
        path: &str,
    ) -> Result<Option<String>, RegistryError> {
        let path = crate::canonical_query_path(std::path::Path::new(path))?.0;
        self.read(|conn| {
            conn.query_row(
                "SELECT project_id FROM project_root WHERE canonical_root=?1",
                [path],
                |row| row.get(0),
            )
            .optional()
        })
    }
}

fn status_error(error: serde_json::Error) -> RegistryError {
    RegistryError::Database(format!("project folder job status: {error}"))
}

fn stale_registration() -> RegistryError {
    domain(
        "operator_approval_stale",
        "the workspace, project or checkout changed after confirmation",
    )
}

fn recheck_destination(
    conn: &Connection,
    approved: &Destination,
    project: Option<&str>,
    key: &RootKey,
) -> Result<(), RegistryError> {
    let workspace = &approved.workspace_id;
    check_target(conn, workspace, project)?;
    match destination(conn, Some(workspace), project, key) {
        Ok(current) if &current == approved => Ok(()),
        Err(error) if matches!(&error, RegistryError::Domain { code, .. } if code == "root_key_exists") => {
            Err(error)
        }
        _ => Err(stale_registration()),
    }
}

fn check_target(
    conn: &Connection,
    workspace: &str,
    project: Option<&str>,
) -> Result<(), RegistryError> {
    if let Some(id) = project {
        if !conn
            .prepare("SELECT 1 FROM project WHERE project_id=?1")?
            .exists([id])?
        {
            return Err(domain(
                "project_not_found",
                format!("project {id} is no longer registered; the checkout was kept"),
            ));
        }
    }
    if !conn
        .prepare("SELECT 1 FROM workspace WHERE workspace_id=?1")?
        .exists([workspace])?
    {
        return Err(domain(
            "not_found",
            format!("workspace {workspace} is no longer registered; the checkout was kept"),
        ));
    }
    Ok(())
}

fn destination(
    conn: &Connection,
    workspace: Option<&str>,
    project: Option<&str>,
    key: &RootKey,
) -> Result<Destination, RegistryError> {
    let supplied = workspace.map(validate_workspace_id).transpose()?;
    let workspace_id = if let Some(project) = project {
        let (rootless, placement): (bool, Option<String>) = conn.query_row(
            "SELECT p.rootless, w.workspace_id FROM project p LEFT JOIN project_workspace w USING(project_id) WHERE p.project_id=?1",
            [project], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?.ok_or_else(|| domain("project_not_found", project))?;
        if rootless {
            return Err(domain(
                "project_rootless",
                "a rootless project cannot acquire a folder",
            ));
        }
        let placement = placement.ok_or_else(|| {
            domain(
                "workspace_required",
                "place this project in a workspace first",
            )
        })?;
        if supplied.as_ref().is_some_and(|id| id != &placement) {
            return Err(domain(
                "invalid_params",
                "workspace_id does not match the project's workspace",
            ));
        }
        if !crate::log_schema::log_enabled(conn)? || !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM project_root_key WHERE project_id=?1 AND kind=?2 AND root_key=?3)",
            params![project, key.kind, key.root_key], |r| r.get::<_, bool>(0),
        )? {
            return Err(domain("root_key_conflict", "the project has no matching root key for this checkout"));
        }
        placement
    } else {
        let workspace_id = supplied.ok_or_else(|| {
            domain(
                "invalid_params",
                "workspace_id is required for a new project",
            )
        })?;
        if conn
            .prepare("SELECT 1 FROM project_root_key WHERE kind=?1 AND root_key=?2")?
            .exists(params![key.kind, key.root_key])?
        {
            return Err(domain(
                "root_key_exists",
                "Another project already uses this repository or folder name.",
            ));
        }
        workspace_id
    };
    let (root, file_id, approval_seq) =
        crate::workspace_approval::project_folder_parent(conn, &workspace_id)?;
    Ok(Destination {
        workspace_id,
        root,
        file_id,
        approval_seq,
    })
}
