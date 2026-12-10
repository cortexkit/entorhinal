use rusqlite::{Connection, OptionalExtension};

use crate::{domain, RegistryError};

/// Fleet capability for the optional `project.rootless` shared column.
pub const PROJECT_ROOTLESS_OP: &str = "project.rootless";

// Old project rows can have no local folders or shared keys. Absence of either
// is not evidence that the project was created without folders.
pub(crate) const V53_ROOTLESS_PROJECTS: &str =
    "ALTER TABLE project ADD COLUMN rootless INTEGER NOT NULL DEFAULT 0 CHECK(rootless IN (0,1));";

pub(crate) fn is_rootless(conn: &Connection, project_id: &str) -> rusqlite::Result<bool> {
    Ok(conn
        .query_row(
            "SELECT rootless FROM project WHERE project_id=?1",
            [project_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

pub(crate) fn require_folders(conn: &Connection, project_id: &str) -> Result<(), RegistryError> {
    if is_rootless(conn, project_id)? {
        return Err(refusal(project_id));
    }
    Ok(())
}

pub(crate) fn refusal(project_id: &str) -> RegistryError {
    domain(
        "project_rootless",
        format!("project {project_id} has no folders; create a separate project for a folder"),
    )
}
