//! Machine-local project identities for folders without a managed registration.

use std::collections::{BTreeSet, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use cortexkit_paths::ProjectRootId;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::json;

use crate::binding::{read_root, Checkouts, CHECKOUT_PASSES};
use crate::{domain, ExecutionBinding, RegistryError, RegistryStore, ResolvePath, ResolveReply};

pub(crate) const V87_UNMANAGED_PROJECT: &str = "
    CREATE TABLE IF NOT EXISTS unmanaged_project (
        project_id TEXT PRIMARY KEY,
        root TEXT NOT NULL UNIQUE,
        created_at_ms INTEGER NOT NULL,
        opened_at_ms INTEGER
    );
";

#[derive(Default)]
struct ExcludedPaths {
    home: Option<PathBuf>,
    temp: Vec<PathBuf>,
}

impl ExcludedPaths {
    fn system() -> Self {
        fn canonical(path: PathBuf) -> Option<PathBuf> {
            ProjectRootId::from_path(path)
                .ok()
                .map(ProjectRootId::into_path_buf)
        }

        let mut temp = vec![std::env::temp_dir()];
        if cfg!(unix) {
            temp.extend(
                ["/tmp", "/var/tmp", "/private/tmp", "/private/var/tmp"].map(PathBuf::from),
            );
        }
        Self {
            home: std::env::home_dir()
                .filter(|path| path.is_absolute())
                .and_then(canonical),
            temp: temp.into_iter().filter_map(canonical).collect(),
        }
    }

    fn check(&self, path: &Path) -> Result<(), RegistryError> {
        let reason = if path.parent().is_none() {
            "filesystem_root"
        } else if self.home.as_deref() == Some(path) {
            "home"
        } else if self
            .temp
            .iter()
            .any(|temp| crate::path_prefix_or_equal(temp, path))
        {
            "temp"
        } else {
            return Ok(());
        };
        Err(RegistryError::Domain {
            code: "unmanaged_folder_excluded".into(),
            message: "this folder cannot have an unmanaged project".into(),
            detail: Some(json!({"reason": reason})),
        })
    }
}

#[derive(Debug, Serialize)]
pub struct EnsureUnmanagedReply {
    pub project_id: String,
    pub path: String,
    pub unmanaged: bool,
    pub created: bool,
}

#[derive(Debug, Serialize)]
pub struct UnmanagedRootReply {
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    pub unmanaged: bool,
}

#[derive(Debug, Serialize)]
pub struct RemoveUnmanagedReply {
    pub removed: Vec<String>,
    pub kept: Vec<KeptUnmanaged>,
}

#[derive(Debug, Serialize)]
pub struct KeptUnmanaged {
    pub project_id: String,
    pub reason: &'static str,
}

fn validate_folder(raw_path: &str) -> Result<String, RegistryError> {
    read_root(raw_path, |path| {
        match std::fs::metadata(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(domain(
                    "root_not_found",
                    format!("path does not exist: {path}"),
                ));
            }
            Err(error) if error.kind() == ErrorKind::NotADirectory => {
                return Err(domain(
                    "not_a_directory",
                    format!("path is not a directory: {path}"),
                ));
            }
            Err(error) => return Err(RegistryError::Path(error.to_string())),
            Ok(metadata) if !metadata.is_dir() => {
                return Err(domain(
                    "not_a_directory",
                    format!("path is not a directory: {path}"),
                ));
            }
            Ok(_) => {}
        }
        RegistryStore::canonical_mutation_root_now(path)
    })
    .map_err(|failure| failure.refusal(raw_path))?
}

/// Walk nearest first, using the root index and respecting path-component
/// boundaries even when one folder name starts with another's.
fn find(conn: &Connection, path: &str) -> rusqlite::Result<Option<(String, String)>> {
    let mut statement =
        conn.prepare_cached("SELECT project_id FROM unmanaged_project WHERE root=?1")?;
    for ancestor in Path::new(path).ancestors() {
        if let Some(root) = ancestor.to_str() {
            if let Some(id) = statement.query_row([root], |row| row.get(0)).optional()? {
                return Ok(Some((id, root.into())));
            }
        }
    }
    Ok(None)
}

fn check_local(store: &RegistryStore) -> Result<(), RegistryError> {
    if store.is_foreign() {
        return Err(domain(
            "store_from_another_machine",
            "unmanaged projects can only be changed on this computer",
        ));
    }
    Ok(())
}

impl RegistryStore {
    pub fn ensure_unmanaged(
        &self,
        raw_path: &str,
        mark_opened: bool,
        now: i64,
    ) -> Result<EnsureUnmanagedReply, RegistryError> {
        self.ensure_unmanaged_with(raw_path, mark_opened, now, ExcludedPaths::system)
    }

    fn ensure_unmanaged_with(
        &self,
        raw_path: &str,
        mark_opened: bool,
        now: i64,
        exclusions: impl FnOnce() -> ExcludedPaths + Send + 'static,
    ) -> Result<EnsureUnmanagedReply, RegistryError> {
        check_local(self)?;
        let root = validate_folder(raw_path)?;
        read_root(&root, move |root| exclusions().check(Path::new(root)))
            .map_err(|failure| failure.refusal(&root))??;
        let (path, mut checkouts) = self.resolve_path(&root, None)?;
        if !path.path_exists {
            return Err(domain(
                "root_not_found",
                format!("path does not exist: {root}"),
            ));
        }
        for _ in 0..CHECKOUT_PASSES {
            let reply = self.db.with_conn_fenced(|tx| {
                if let Err(error) = check_local(self) {
                    return Ok(Err(error));
                }
                let resolved = match self.resolve_in(tx, &path, None, &checkouts) {
                    Ok(resolved) => resolved,
                    Err(error) => return Ok(Err(error)),
                };
                if resolved.via != "implicit" {
                    return Ok(Ok(Some(EnsureUnmanagedReply {
                        path: crate::binding::matched_managed_path(tx, &resolved, &root)?,
                        project_id: resolved.project_id,
                        unmanaged: false,
                        created: false,
                    })));
                }
                // Resolution can discover a managed worktree candidate that
                // still needs probing. Do not write until that probe is done.
                if checkouts.has_missing() {
                    return Ok(Ok(None));
                }
                if let Some((id, root)) = find(tx, &root)? {
                    if mark_opened {
                        tx.execute("UPDATE unmanaged_project SET opened_at_ms=COALESCE(opened_at_ms, ?1) WHERE project_id=?2", params![now, id])?;
                    }
                    return Ok(Ok(Some(EnsureUnmanagedReply {
                        project_id: id, path: root, unmanaged: true, created: false,
                    })));
                }
                let id = loop {
                    let id = match self.ids.hex(8) {
                        Ok(hex) => format!("pj-{hex}"),
                        Err(error) => return Ok(Err(error)),
                    };
                    if !id_taken(tx, &id)? && !crate::mutations::project_id_was_removed(tx, &id)? {
                        break id;
                    }
                };
                tx.execute("INSERT INTO unmanaged_project(project_id, root, created_at_ms, opened_at_ms) VALUES(?1, ?2, ?3, ?4)", params![id, root, now, mark_opened.then_some(now)])?;
                Ok(Ok(Some(EnsureUnmanagedReply {
                    project_id: id, path: root.clone(), unmanaged: true, created: true,
                })))
            }).map_err(RegistryError::Store)??;
            if let Some(reply) = reply {
                return Ok(reply);
            }
            for root in checkouts.take_missing() {
                checkouts.probe(&root);
            }
        }
        Err(domain(
            "root_read_busy",
            "managed roots changed while resolving the folder",
        ))
    }

    pub fn remove_unmanaged(
        &self,
        project_ids: &[String],
    ) -> Result<RemoveUnmanagedReply, RegistryError> {
        check_local(self)?;
        if !(1..=2048).contains(&project_ids.len()) {
            return Err(domain(
                "invalid_params",
                "project_ids must contain between 1 and 2048 entries",
            ));
        }
        self.db.with_conn_fenced(|tx| {
            if let Err(error) = check_local(self) {
                return Ok(Err(error));
            }
            let mut seen = HashSet::new();
            let mut reply = RemoveUnmanagedReply { removed: Vec::new(), kept: Vec::new() };
            let mut state = tx.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1),
                        (SELECT opened_at_ms IS NOT NULL FROM unmanaged_project WHERE project_id=?1)",
            )?;
            for id in project_ids.iter().filter(|id| seen.insert(*id)) {
                let state = state.query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))?;
                let reason = match state {
                    (true, _) => "managed",
                    (false, Some(true)) => "opened",
                    (false, None) => "not_found",
                    (false, Some(false)) => {
                        tx.execute("DELETE FROM unmanaged_project WHERE project_id=?1", [id])?;
                        reply.removed.push(id.clone());
                        continue;
                    }
                };
                reply.kept.push(KeptUnmanaged { project_id: id.clone(), reason });
            }
            Ok(Ok(reply))
        }).map_err(RegistryError::Store)?
    }

    pub fn unmanaged_root(&self, project_id: &str) -> Result<UnmanagedRootReply, RegistryError> {
        let root = self.read(|conn| {
            conn.query_row(
                "SELECT root FROM unmanaged_project WHERE project_id=?1",
                [project_id],
                |row| row.get(0),
            )
            .optional()
        })?;
        Ok(UnmanagedRootReply {
            project_id: project_id.into(),
            unmanaged: root.is_some(),
            root,
        })
    }

    pub(crate) fn resolve_with_options_in(
        &self,
        conn: &Connection,
        path: &ResolvePath,
        binding: Option<&ExecutionBinding>,
        checkouts: &Checkouts,
        include_unmanaged: bool,
    ) -> Result<ResolveReply, RegistryError> {
        let managed = self.resolve_in(conn, path, binding, checkouts)?;
        if !include_unmanaged || managed.via != "implicit" {
            return Ok(managed);
        }
        let Some((project_id, root)) = find(conn, &path.canonical_path)? else {
            return Ok(managed);
        };
        Ok(ResolveReply {
            project_id,
            workspace_id: None,
            workspace_root: None,
            project_name: None,
            via: if root == path.canonical_path {
                "exact"
            } else {
                "containment"
            }
            .into(),
            gone: false,
            generation: managed.generation,
            canonical_root: Some(root),
            worktree_of: None,
            root_fields: None,
            unmanaged: Some(true),
        })
    }
}

fn id_taken(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1
                       UNION ALL SELECT 1 FROM project_alias WHERE old_id=?1
                       UNION ALL SELECT 1 FROM removed_project WHERE project_id=?1
                       UNION ALL SELECT 1 FROM unmanaged_project WHERE project_id=?1)",
        [id],
        |row| row.get(0),
    )
}

#[cfg(test)]
fn table_exists(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='unmanaged_project' AND type='table')",
        [],
        |row| row.get(0),
    )
}

pub(crate) fn contains_id(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    Ok(root_for_id(conn, id)?.is_some())
}

pub(crate) fn root_for_id(conn: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
    // Migration tests can run today's code before this table has been created.
    #[cfg(test)]
    if !table_exists(conn)? {
        return Ok(None);
    }
    conn.query_row(
        "SELECT root FROM unmanaged_project WHERE project_id=?1",
        [id],
        |row| row.get(0),
    )
    .optional()
}

/// Choose an exact, unambiguous local identity. Containment must not adopt a
/// different project's ID when registering just part of its folder tree.
pub(crate) fn promotion_id(
    conn: &Connection,
    roots: &[String],
) -> Result<Option<String>, RegistryError> {
    #[cfg(test)]
    if !table_exists(conn)? {
        return Ok(None);
    }
    let mut ids = BTreeSet::new();
    let mut statement =
        conn.prepare_cached("SELECT project_id FROM unmanaged_project WHERE root=?1")?;
    for root in roots {
        if let Some(id) = statement
            .query_row([root], |row| row.get::<_, String>(0))
            .optional()?
        {
            ids.insert(id);
        }
    }
    if ids.len() > 1 {
        return Err(domain(
            "project_conflict",
            format!(
                "conflicting owners: {}",
                ids.into_iter().collect::<Vec<_>>().join(",")
            ),
        ));
    }
    let Some(id) = ids.pop_first() else {
        return Ok(None);
    };
    let occupied = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1
                       UNION ALL SELECT 1 FROM project_alias WHERE old_id=?1
                       UNION ALL SELECT 1 FROM removed_project WHERE project_id=?1)",
        [&id],
        |row| row.get::<_, bool>(0),
    )?;
    if occupied || crate::mutations::project_id_was_removed(conn, &id)? {
        return Ok(None);
    }
    Ok(Some(id))
}

/// Drop superseded local identities only in the live managed write, not in
/// replay, which must be independent of what this computer opened.
pub(crate) fn supersede(conn: &Connection, id: &str, roots: &[String]) -> rusqlite::Result<()> {
    #[cfg(test)]
    if !table_exists(conn)? {
        return Ok(());
    }
    conn.execute("DELETE FROM unmanaged_project WHERE project_id=?1", [id])?;
    let mut statement = conn.prepare_cached("DELETE FROM unmanaged_project WHERE root=?1")?;
    for root in roots {
        statement.execute([root])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
