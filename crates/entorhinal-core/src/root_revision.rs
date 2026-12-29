//! Snapshot guards for a root registration, independent of its on-disk identity.

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use crate::{mutations::journal_generation, ProjectView};

#[derive(Debug)]
pub(crate) struct Snapshot {
    pub(crate) generation: i64,
    anchor: Option<(i64, String, i64)>,
}

impl Snapshot {
    pub(crate) fn read(conn: &Connection) -> rusqlite::Result<Self> {
        let generation = journal_generation(conn)?;
        let anchor = conn
            .query_row(
                "SELECT seq,op,created_at FROM registry_journal ORDER BY seq LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        Ok(Self { generation, anchor })
    }

    fn hash(
        &self,
        project: &str,
        root: &str,
        added_at: i64,
        epoch: Option<String>,
        bound_seq: Option<i64>,
    ) -> String {
        let fields = json!([
            "root-rev/v1",
            self.anchor,
            project,
            root,
            added_at,
            epoch,
            bound_seq
        ]);
        crate::relocate_root::digest(fields)[..32].to_owned()
    }

    pub(crate) fn registration(
        &self,
        conn: &Connection,
        project: &str,
        root: &str,
    ) -> rusqlite::Result<Revision> {
        let (added_at, epoch, bound_seq) = conn.query_row(
            "SELECT p.added_at,b.registration_epoch,b.bound_seq FROM project_root p
             LEFT JOIN root_binding b ON b.canonical_root=p.canonical_root
             WHERE p.project_id=?1 AND p.canonical_root=?2",
            params![project, root],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(Revision {
            generation: self.generation,
            hash: self.hash(project, root, added_at, epoch, bound_seq),
        })
    }

    pub(crate) fn fill(
        &self,
        conn: &Connection,
        projects: &mut [ProjectView],
    ) -> rusqlite::Result<()> {
        for project in projects {
            for record in project.root_records.iter_mut().flatten() {
                let revision = self.registration(conn, &project.project_id, &record.root)?;
                record.registration_revision = Some(revision.wire());
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Revision {
    pub(crate) generation: i64,
    pub(crate) hash: String,
}

impl Revision {
    fn wire(&self) -> String {
        format!("rev1:{}:{}", self.generation, self.hash)
    }

    pub(crate) fn parse(text: &str) -> Option<(i64, &str)> {
        parse_token(text, "rev1:", 32)
    }

    pub(crate) fn unchanged_since(
        &self,
        conn: &Connection,
        since: i64,
        project: &str,
        root: &str,
    ) -> rusqlite::Result<bool> {
        if since > self.generation {
            return Ok(false);
        }
        let mut stmt = conn.prepare_cached(
            "SELECT op,payload_json,CAST(entry AS BLOB) FROM registry_journal WHERE seq > ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([since])?;
        while let Some(row) = rows.next()? {
            let op: String = row.get(0)?;
            if unrelated(&op) {
                continue;
            }
            if matches!(op.as_str(), "store.adopt" | "snapshot.install") {
                return Ok(false);
            }
            let payload: String = row.get(1)?;
            let entry: Option<Vec<u8>> = row.get(2)?;
            // Shared rows can carry their authoritative payload in entry rather
            // than payload_json. Check both without substring matches on IDs.
            let touches = |bytes: &[u8]| match serde_json::from_slice::<Value>(bytes) {
                Ok(value) => touches(&op, &value, project, root),
                // Future operations may use another payload encoding. Still
                // check for recognizable references if JSON decoding fails.
                Err(_) => {
                    let raw = String::from_utf8_lossy(bytes);
                    raw.contains(root) || raw.contains(project)
                }
            };
            if touches(payload.as_bytes()) || entry.as_deref().is_some_and(touches) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(crate) fn parse_token<'a>(
    text: &'a str,
    prefix: &str,
    hash_len: usize,
) -> Option<(i64, &'a str)> {
    let (generation, hash) = text.strip_prefix(prefix)?.split_once(':')?;
    if generation.is_empty()
        || !generation.bytes().all(|b| b.is_ascii_digit())
        || hash.len() != hash_len
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return None;
    }
    Some((generation.parse().ok()?, hash))
}

fn unrelated(op: &str) -> bool {
    op.starts_with("agent.")
        || op.starts_with("avatar.")
        || op.starts_with("catalog.")
        || op.starts_with("workspace.")
        || matches!(
            op,
            "assign_workspace"
                | "create_workspace"
                | "set_workspace_root"
                | "project.unplace"
                | "project.set_domain"
                | "project.set_pack"
                | "project.clear_pack"
                | "approve_root"
                | "unapprove_root"
                | "approve_projects"
                | "attach_derived_parent"
        )
}

fn touches(op: &str, value: &Value, project: &str, root: &str) -> bool {
    match op {
        // Adding, binding, or moving an individual root need not stale any
        // other root of the same project.
        "register"
        | "add_root"
        | "attach_root"
        | "remove_root"
        | "bind_root"
        | "rebind_root"
        | "move_root_to_new_project"
        | crate::relocate_root::OP
        | crate::binding::UPDATE_IDENTITY
        | crate::binding::UPGRADE_PLAIN_TO_GIT => names_root(value, root),
        // A project removal/merge or an unfamiliar operation may affect all
        // roots without naming each path in its record.
        _ => mentions(value, root) || mentions(value, project),
    }
}

fn names_root(value: &Value, root: &str) -> bool {
    match value {
        Value::Array(values) => values.iter().any(|value| names_root(value, root)),
        Value::Object(object) => object.iter().any(|(key, value)| {
            // Match actual path fields. A project can be named after another
            // project's folder without changing that registration.
            (matches!(
                key.as_str(),
                "root"
                    | "roots"
                    | "canonicalRoot"
                    | "canonical_root"
                    | "fromRoot"
                    | "from_root"
                    | "toRoot"
                    | "to_root"
            ) && mentions(value, root))
                || names_root(value, root)
        }),
        _ => false,
    }
}

fn mentions(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(value) => value == needle,
        Value::Array(values) => values.iter().any(|value| mentions(value, needle)),
        Value::Object(object) => object
            .iter()
            .any(|(key, value)| key == needle || mentions(value, needle)),
        _ => false,
    }
}
