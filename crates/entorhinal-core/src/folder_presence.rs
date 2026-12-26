//! Journal-derived folder facts, without paths or execution authority.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    hub_store::HubMembershipRead,
    mutations::{append, domain},
    RegistryError, RegistryStore,
};

pub const OP: &str = "folder_presence.set";
const MAX_SUBJECTS: usize = 256;
// Leave space for the signed, encrypted envelope, including base64 expansion.
const MAX_BODY_BYTES: usize = 256 * 1024;

pub(crate) const V55_FOLDER_PRESENCE: &str = r#"
CREATE TABLE folder_presence (
    machine TEXT NOT NULL,
    subject_kind TEXT NOT NULL CHECK(subject_kind IN ('project', 'workspace')),
    subject_id TEXT NOT NULL,
    root_key TEXT CHECK(subject_kind='project' OR root_key IS NULL),
    PRIMARY KEY (machine, subject_kind, subject_id, root_key)
);
CREATE UNIQUE INDEX folder_presence_unkeyed ON folder_presence(machine, subject_kind, subject_id)
    WHERE root_key IS NULL;
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SubjectKind {
    Project,
    Workspace,
}

impl SubjectKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Workspace => "workspace",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Subject {
    subject_kind: SubjectKind,
    subject_id: String,
    keys: Vec<Option<String>>,
}

impl Subject {
    fn identity(&self) -> (SubjectKind, &str) {
        (self.subject_kind, &self.subject_id)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PresenceEntry {
    op: String,
    pub(crate) machine: String,
    subjects: Vec<Subject>,
}

fn invalid(message: &str) -> rusqlite::Error {
    crate::shared_entry::decode_error(serde_json::Error::io(std::io::Error::other(message)))
}

impl PresenceEntry {
    pub(crate) fn validate(&self) -> rusqlite::Result<()> {
        if self.op != OP
            || self.machine.len() != 32
            || !self
                .machine
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.subjects.is_empty()
            || self.subjects.len() > MAX_SUBJECTS
            || !self
                .subjects
                .windows(2)
                .all(|s| s[0].identity() < s[1].identity())
            || self.subjects.iter().any(|subject| {
                subject.subject_id.is_empty()
                    || !subject.keys.windows(2).all(|keys| keys[0] < keys[1])
                    || (subject.subject_kind == SubjectKind::Workspace
                        && subject.keys.iter().any(Option::is_some))
            })
            || serde_json::to_vec(self)
                .map_err(crate::shared_entry::decode_error)?
                .len()
                > MAX_BODY_BYTES
        {
            return Err(invalid("invalid folder presence after-image"));
        }
        Ok(())
    }

    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let mut delete = tx.prepare(
            "DELETE FROM folder_presence WHERE machine=?1 AND subject_kind=?2 AND subject_id=?3",
        )?;
        let mut insert = tx.prepare("INSERT INTO folder_presence(machine,subject_kind,subject_id,root_key) VALUES(?1,?2,?3,?4)")?;
        for subject in &self.subjects {
            let kind = subject.subject_kind.as_str();
            delete.execute(params![self.machine, kind, subject.subject_id])?;
            for key in &subject.keys {
                insert.execute(params![self.machine, kind, subject.subject_id, key])?;
            }
        }
        Ok(())
    }
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: PresenceEntry =
        serde_json::from_value(value).map_err(crate::shared_entry::decode_error)?;
    entry.validate()?;
    entry.apply(tx)
}

fn changes(conn: &Connection, machine: &str) -> rusqlite::Result<Option<PresenceEntry>> {
    // EXCEPT treats NULLs as equal and collapses multiple local folders with
    // the same key. Compute the whole set only for subjects with a difference.
    // Clearing a workspace's root keeps its workspace_root row, with a NULL path.
    let mut statement = conn.prepare(
        "WITH local AS (
            SELECT 'project' AS kind,r.project_id AS id,r.root_key FROM project_root r
                JOIN project p ON p.project_id=r.project_id WHERE NOT p.rootless
            UNION ALL SELECT 'workspace',workspace_id,NULL FROM workspace_root
                WHERE root IS NOT NULL
        ), saved AS (
            SELECT subject_kind AS kind,subject_id AS id,root_key FROM folder_presence WHERE machine=?1
        ), added AS (SELECT * FROM local EXCEPT SELECT * FROM saved),
           removed AS (SELECT * FROM saved EXCEPT SELECT * FROM local),
           changed AS (SELECT kind,id FROM added UNION SELECT kind,id FROM removed
                       ORDER BY kind,id LIMIT ?2)
        SELECT DISTINCT changed.kind,changed.id,local.root_key,local.id IS NOT NULL
        FROM changed LEFT JOIN local USING (kind,id) ORDER BY 1,2,3",
    )?;
    let mut rows = statement.query(params![machine, MAX_SUBJECTS as i64])?;
    let mut entry = PresenceEntry {
        op: OP.into(),
        machine: machine.into(),
        subjects: Vec::new(),
    };
    let mut bytes = serde_json::to_vec(&entry)
        .map_err(crate::shared_entry::decode_error)?
        .len();
    let mut subjects = BTreeMap::<_, Vec<_>>::new();
    while let Some(row) = rows.next()? {
        let kind = if row.get::<_, String>(0)? == "project" {
            SubjectKind::Project
        } else {
            SubjectKind::Workspace
        };
        let keys = subjects.entry((kind, row.get(1)?)).or_default();
        if row.get::<_, bool>(3)? {
            keys.push(row.get(2)?);
        }
    }
    for ((subject_kind, subject_id), keys) in subjects {
        let subject = Subject {
            subject_kind,
            subject_id,
            keys,
        };
        let size = serde_json::to_vec(&subject)
            .map_err(crate::shared_entry::decode_error)?
            .len()
            + 1;
        if bytes + size > MAX_BODY_BYTES && !entry.subjects.is_empty() {
            break;
        }
        bytes += size;
        entry.subjects.push(subject);
    }
    if entry.subjects.is_empty() {
        return Ok(None);
    }
    entry.validate()?;
    Ok(Some(entry))
}

fn is_local(conn: &Connection, machine: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM store_origin WHERE machine_id=?1)",
        [machine],
        |r| r.get(0),
    )
}

/// What this computer knows about a project's folders on the computer a Fonso
/// is moving to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectMovePresence {
    /// The project's display name, or its id when it has none.
    pub name: String,
    pub rootless: bool,
    pub present_on_machine: bool,
}

/// What this computer knows about a workspace's folder on the move target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceMovePresence {
    /// The workspace's display name, or its id when it has none.
    pub name: String,
    pub present_on_machine: bool,
}

impl RegistryStore {
    /// Whether `machine` has published a folder for the project. `None` when
    /// the project is not registered. An absent row proves nothing by itself:
    /// a computer publishes its folders only once every member of the fleet
    /// can read [`OP`].
    pub fn project_folder_presence_for_move(
        &self,
        project_id: &str,
        machine: &str,
    ) -> Result<Option<ProjectMovePresence>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT COALESCE(NULLIF(name,''),project_id),rootless,EXISTS(
                    SELECT 1 FROM folder_presence
                    WHERE machine=?1 AND subject_kind='project' AND subject_id=?2)
                 FROM project WHERE project_id=?2",
                [machine, project_id],
                |r| {
                    Ok(ProjectMovePresence {
                        name: r.get(0)?,
                        rootless: r.get(1)?,
                        present_on_machine: r.get(2)?,
                    })
                },
            )
            .optional()
        })
    }

    /// Whether `machine` has published a folder for the workspace. `None`
    /// when the workspace is not registered. An absent folder row is only
    /// meaningful if every member of the fleet can read [`OP`].
    pub fn workspace_folder_presence_for_move(
        &self,
        workspace_id: &str,
        machine: &str,
    ) -> Result<Option<WorkspaceMovePresence>, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT COALESCE(NULLIF(name,''),workspace_id), EXISTS(
                    SELECT 1 FROM folder_presence
                    WHERE machine=?1 AND subject_kind='workspace' AND subject_id=?2)
                 FROM workspace WHERE workspace_id=?2",
                [machine, workspace_id],
                |r| {
                    Ok(WorkspaceMovePresence {
                        name: r.get(0)?,
                        present_on_machine: r.get(1)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn folder_presence_changes(
        &self,
        machine: &str,
    ) -> Result<Option<PresenceEntry>, RegistryError> {
        self.read(|conn| {
            if self.is_foreign() || !is_local(conn, machine)? {
                return Ok(None);
            }
            changes(conn, machine)
        })
    }

    /// Only a disabled log can publish presence without the fleet writer.
    /// Recompute under the writer transaction in case a folder changed after
    /// the reconciler first looked, or sharing was installed in the meantime.
    pub fn write_local_folder_presence(&self, machine: &str) -> Result<bool, RegistryError> {
        self.db
            .with_conn_fenced(|tx| {
                if self.is_foreign() || !is_local(tx, machine)? {
                    return Ok(Err(domain(
                        "store_from_another_machine",
                        "folder presence must be written by this computer",
                    )));
                }
                let disabled = tx.query_row(
                    "SELECT state='disabled' FROM identity_log_state WHERE id=1",
                    [],
                    |r| r.get::<_, bool>(0),
                )?;
                if !disabled {
                    return Ok(Err(domain(
                        "identity_log_enabling",
                        "folder presence now requires the fleet writer",
                    )));
                }
                let Some(entry) = changes(tx, machine)? else {
                    return Ok(Ok(false));
                };
                append(tx, OP, &json!(entry), "entorhinal", None, 0, "entorhinal")?;
                entry.apply(tx)?;
                Ok(Ok(true))
            })
            .map_err(RegistryError::Store)?
    }

    /// The membership proof, names, folders and generation come from the same
    /// read-connection snapshot. The caller supplies the cached verified roster.
    pub fn project_computers<E: From<RegistryError>>(
        &self,
        daemon: Option<&str>,
        current_members: impl FnOnce(&HubMembershipRead) -> Result<BTreeSet<String>, E>,
    ) -> Result<Computers, E> {
        self.read(|conn| {
            let members = match Self::hub_membership_read_on(conn)? {
                Some(saved) => match current_members(&saved) {
                    Ok(members) => members,
                    Err(error) => return Ok(Err(error)),
                },
                None if conn.query_row(
                    "SELECT state='disabled' FROM identity_log_state WHERE id=1",
                    [],
                    |r| r.get::<_, bool>(0),
                )? =>
                {
                    daemon.into_iter().map(str::to_owned).collect()
                }
                None => BTreeSet::new(),
            };
            let (projects, workspaces) = computers_on(conn, &members, None, None)?;
            Ok(Ok(Computers {
                generation: self.generation_from_connection(conn)?,
                this_computer: daemon.map(str::to_owned),
                projects,
                workspaces,
            }))
        })
        .map_err(E::from)?
    }
}

fn computers_on(
    conn: &Connection,
    members: &BTreeSet<String>,
    kind: Option<&str>,
    id: Option<&str>,
) -> rusqlite::Result<(Vec<ProjectComputers>, Vec<WorkspaceComputers>)> {
    let mut statement = conn.prepare(
                "SELECT subject_kind,subject_id,machine,root_key FROM folder_presence f
                 WHERE (?1 IS NULL OR (subject_kind=?1 AND subject_id=?2)) AND (
                    (subject_kind='project' AND EXISTS (SELECT 1 FROM project p WHERE p.project_id=f.subject_id AND NOT p.rootless))
                    OR (subject_kind='workspace' AND EXISTS (SELECT 1 FROM workspace w WHERE w.workspace_id=f.subject_id))
                 )
                  ORDER BY 1,2,3,4"
            )?;
    let mut rows = statement.query(params![kind, id])?;
    let mut projects = BTreeMap::<String, BTreeMap<String, ProjectComputer>>::new();
    let mut workspaces = BTreeMap::<String, Vec<Computer>>::new();
    let mut names = BTreeMap::<String, Option<String>>::new();
    while let Some(row) = rows.next()? {
        let machine: String = row.get(2)?;
        if !members.contains(&machine) {
            continue;
        }
        let name = match names.entry(machine.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
            std::collections::btree_map::Entry::Vacant(entry) => entry
                .insert(crate::claim_cache::holder_name(conn, Some(&machine))?)
                .clone(),
        };
        let id = row.get(1)?;
        if row.get::<_, String>(0)? == "project" {
            let computer = projects
                .entry(id)
                .or_default()
                .entry(machine.clone())
                .or_insert_with(|| ProjectComputer {
                    computer: Computer { machine, name },
                    root_keys: Vec::new(),
                    unkeyed: false,
                });
            match row.get::<_, Option<String>>(3)? {
                Some(key) => computer.root_keys.push(key),
                None => computer.unkeyed = true,
            }
        } else {
            workspaces
                .entry(id)
                .or_default()
                .push(Computer { machine, name });
        }
    }
    Ok((
        projects
            .into_iter()
            .map(|(project_id, computers)| ProjectComputers {
                project_id,
                computers: computers.into_values().collect(),
            })
            .collect(),
        workspaces
            .into_iter()
            .map(|(workspace_id, computers)| WorkspaceComputers {
                workspace_id,
                computers,
            })
            .collect(),
    ))
}

#[derive(Serialize)]
pub(crate) struct RemovalComputer {
    machine_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    pub(crate) folders: usize,
}

pub(crate) fn removal_computers(
    conn: &Connection,
    kind: &str,
    id: &str,
    members: &BTreeSet<String>,
    local: Option<&str>,
    local_folders: usize,
) -> rusqlite::Result<Vec<RemovalComputer>> {
    let (projects, workspaces) = computers_on(conn, members, Some(kind), Some(id))?;
    let mut computers = BTreeMap::new();
    let mut insert = |computer: Computer, folders| {
        computers.insert(
            computer.machine.clone(),
            RemovalComputer {
                machine_id: computer.machine,
                name: computer.name,
                folders,
            },
        );
    };
    for computer in projects.into_iter().flat_map(|project| project.computers) {
        insert(
            computer.computer,
            computer.root_keys.len() + usize::from(computer.unkeyed),
        );
    }
    for computer in workspaces
        .into_iter()
        .flat_map(|workspace| workspace.computers)
    {
        insert(computer, 1);
    }
    if let Some(machine_id) = local {
        // Local roots can be registered before the presence worker publishes
        // them. Use the actual count on this computer, including unkeyed roots.
        if kind == "project" || local_folders != 0 {
            insert(
                Computer {
                    machine: machine_id.into(),
                    name: crate::claim_cache::holder_name(conn, Some(machine_id))?,
                },
                local_folders,
            );
        } else {
            computers.remove(machine_id);
        }
    }
    Ok(computers.into_values().collect())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Computers {
    generation: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    this_computer: Option<String>,
    projects: Vec<ProjectComputers>,
    workspaces: Vec<WorkspaceComputers>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProjectComputers {
    project_id: String,
    computers: Vec<ProjectComputer>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceComputers {
    workspace_id: String,
    computers: Vec<Computer>,
}

#[derive(Serialize)]
struct Computer {
    machine: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProjectComputer {
    #[serde(flatten)]
    computer: Computer,
    root_keys: Vec<String>,
    unkeyed: bool,
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cleared_workspace_root_tests {
    use super::*;
    use crate::{
        mutations::tests::{seed_project_without_local_checkout, Fixture},
        SetWorkspaceRootRequest,
    };

    #[test]
    fn clearing_a_workspace_root_withdraws_its_published_folder() {
        let machine = "a".repeat(32);
        let f = Fixture::new("presence-cleared-root");
        let store = &f.store;
        store.check_store_origin(Some(&machine), 1).unwrap();
        seed_project_without_local_checkout(store, "pj-notes", "Notes", Some("W"));
        let set_root = |root: Option<String>| {
            store
                .set_workspace_root(SetWorkspaceRootRequest {
                    workspace_id: "W".into(),
                    root,
                    ..Default::default()
                })
                .unwrap()
        };
        let present = || {
            store
                .workspace_folder_presence_for_move("W", &machine)
                .unwrap()
                .unwrap()
                .present_on_machine
        };
        set_root(Some(f.dir("workspace")));
        assert!(store.write_local_folder_presence(&machine).unwrap());
        assert!(present());

        set_root(None);
        let change = store.folder_presence_changes(&machine).unwrap().unwrap();
        assert_eq!(
            change.subjects,
            [Subject {
                subject_kind: SubjectKind::Workspace,
                subject_id: "W".into(),
                keys: Vec::new(),
            }]
        );
        assert!(store.write_local_folder_presence(&machine).unwrap());
        assert!(!present());
        assert!(store.folder_presence_changes(&machine).unwrap().is_none());
    }
}
