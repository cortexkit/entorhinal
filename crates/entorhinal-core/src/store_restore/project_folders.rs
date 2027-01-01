use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};

use rusqlite::{Connection, OptionalExtension, Statement};

use crate::{check_schema_compatibility, project_removed, RegistryError, RegistryStore};

pub(super) fn in_backup(
    conn: &Connection,
    version: u32,
    residents: &BTreeSet<String>,
) -> rusqlite::Result<BTreeMap<String, String>> {
    if residents.is_empty() {
        return Ok(BTreeMap::new());
    }
    // The paths belong to the lost computer. Only the fact that a folder was
    // registered there matters; testing those paths here would read the wrong disk.
    let mut project = conn.prepare(&format!(
        "SELECT p.project_id, COALESCE(NULLIF(p.name, ''), p.project_id)
         FROM agent a JOIN project p ON p.project_id = a.project_id
         WHERE a.agent_id = ?1 AND a.terminal_reason IS NULL
         AND EXISTS (SELECT 1 FROM project_root r WHERE r.project_id = p.project_id){}",
        if version >= 53 {
            " AND p.rootless = 0"
        } else {
            ""
        }
    ))?;
    let mut projects = BTreeMap::new();
    for agent in residents {
        if let Some((id, name)) = project
            .query_row([agent], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?
        {
            projects.insert(id, name);
        }
    }
    Ok(projects)
}

/// Keep projects that still need a directory on the destination. A project may
/// not have reached the destination's registry yet, so only a recorded removal
/// (not a missing project row) rules it out here.
pub fn missing_restore_project_folders(
    db_path: &Path,
    mut projects: BTreeMap<String, String>,
) -> io::Result<BTreeMap<String, String>> {
    if projects.is_empty() {
        return Ok(projects);
    }
    let settled = super::stopped_snapshot(db_path, |conn| {
        conn.execute_batch("PRAGMA query_only = ON; BEGIN")?;
        let version = check_schema_compatibility(&conn)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
            .migrated
            .recorded;
        let mut roots = conn.prepare(ROOTS)?;
        let mut rootless = (version >= 53)
            .then(|| conn.prepare("SELECT rootless FROM project WHERE project_id = ?1"))
            .transpose()?;
        let mut removed = project_removed::table_exists(&conn)?
            .then(|| conn.prepare("SELECT 1 FROM removed_project WHERE project_id = ?1"))
            .transpose()?;
        let mut settled = Vec::new();
        for id in projects.keys() {
            if let Some(stmt) = &mut rootless {
                if stmt
                    .query_row([id], |row| row.get::<_, bool>(0))
                    .optional()?
                    == Some(true)
                {
                    settled.push(id.clone());
                    continue;
                }
            }
            if let Some(stmt) = &mut removed {
                if stmt.exists([id])? {
                    settled.push(id.clone());
                    continue;
                }
            }
            if has_folder(&mut roots, id)? {
                settled.push(id.clone());
            }
        }
        Ok(settled)
    })?
    .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "destination registry disappeared"))?;
    for id in settled {
        projects.remove(&id);
    }
    Ok(projects)
}

/// The live Fonsos of one project, and the folders registered for it here.
#[derive(Debug)]
pub struct ProjectFolders {
    pub agents: Vec<String>,
    pub folders: Vec<String>,
}

const ROOTS: &str = "SELECT canonical_root FROM project_root WHERE project_id = ?1";

fn has_folder(roots: &mut Statement<'_>, id: &str) -> rusqlite::Result<bool> {
    let mut rows = roots.query([id])?;
    while let Some(row) = rows.next()? {
        let folder: String = row.get(0)?;
        if Path::new(&folder).is_dir() {
            return Ok(true);
        }
    }
    Ok(false)
}

impl RegistryStore {
    /// Scope the placed to-do to projects that at least one taken Fonso still belongs to.
    pub fn restore_projects_with_returned_fonsos(
        &self,
        projects: &BTreeSet<String>,
        returned: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>, RegistryError> {
        self.read(|conn| {
            let mut project = conn.prepare(
                "SELECT p.project_id FROM agent a JOIN project p ON p.project_id = a.project_id
                 WHERE a.agent_id = ?1 AND a.terminal_reason IS NULL AND p.rootless = 0",
            )?;
            let mut relevant = BTreeSet::new();
            for agent in returned {
                if let Some(id) = project
                    .query_row([agent], |row| row.get::<_, String>(0))
                    .optional()?
                {
                    if projects.contains(&id) {
                        relevant.insert(id);
                    }
                }
            }
            Ok(relevant)
        })
    }

    /// Each watched project that still has live Fonsos. The caller looks at the folders itself: a slow disk or
    /// a privacy prompt must not hold this read, which every other query shares.
    pub fn restore_project_fonsos_and_folders(
        &self,
        projects: &BTreeSet<String>,
    ) -> Result<Vec<ProjectFolders>, RegistryError> {
        self.read(|conn| {
            let mut fonsos = conn.prepare(
                "SELECT a.agent_id FROM agent a JOIN project p ON p.project_id = a.project_id
                 WHERE p.project_id = ?1 AND p.rootless = 0 AND a.terminal_reason IS NULL",
            )?;
            let mut roots = conn.prepare(ROOTS)?;
            let mut found = Vec::new();
            for id in projects {
                let agents = fonsos
                    .query_map([id], |row| row.get(0))?
                    .collect::<Result<Vec<String>, _>>()?;
                if !agents.is_empty() {
                    let folders = roots
                        .query_map([id], |row| row.get(0))?
                        .collect::<Result<_, _>>()?;
                    found.push(ProjectFolders { agents, folders });
                }
            }
            Ok(found)
        })
    }
}
