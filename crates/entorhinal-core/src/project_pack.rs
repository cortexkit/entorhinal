//! Shared project pack identity. Applying it does not fetch content.
use crate::catalog_blob::read_verified;
use crate::shared_entry::{decode_error, SharedRow};
use entorhinal_catalog::{archive, is_hex, names, record, semver, sha256_hex};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

pub(crate) const SET_OP: &str = "project_pack.set";
pub(crate) const V32_PROJECT_PACK: &str = r#"
ALTER TABLE catalog_pin ADD COLUMN role TEXT CHECK(role IS NULL OR
    (kind='memory-profile' AND role IN ('project','agent','base')));
CREATE TABLE project_pack (
    project_id TEXT NOT NULL PRIMARY KEY REFERENCES project(project_id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    version TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    archive_sha256 TEXT NOT NULL,
    publisher_fingerprint TEXT NOT NULL,
    set_at_ms INTEGER NOT NULL,
    set_by TEXT NOT NULL
);
"#;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PackIdentity {
    pub name: String,
    pub version: String,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub publisher_fingerprint: String,
}

impl PackIdentity {
    fn validate(&self) -> rusqlite::Result<()> {
        if !names::map_name(&self.name).is_ok_and(|name| name.canonical == self.name)
            || self.version.parse::<semver::Version>().is_err()
            || !is_hex(&self.manifest_sha256, 64)
            || !is_hex(&self.archive_sha256, 64)
            || !is_hex(&self.publisher_fingerprint, 64)
        {
            return Err(invalid("invalid project pack identity"));
        }
        Ok(())
    }

    fn matches_manifest(&self, bytes: &[u8]) -> bool {
        record::parse_manifest(bytes).is_ok_and(|manifest| {
            manifest.name == self.name
                && manifest.version == self.version
                && manifest.memory_profile().is_ok_and(|profile| {
                    profile.is_some_and(|p| p.role == record::MemoryRole::Project)
                })
        })
    }

    fn check_held_manifest(&self, folder: &Path) -> rusqlite::Result<()> {
        match read_verified(folder, &self.manifest_sha256) {
            Ok(bytes) if self.matches_manifest(&bytes) => Ok(()),
            Ok(_) => Err(invalid(
                "project pack manifest must match the identity and have role project",
            )),
            Err(error) if error.code == "blob_unknown" => Ok(()),
            Err(error) => Err(invalid(error.message)),
        }
    }

    pub(crate) fn is_local(&self, folder: &Path) -> bool {
        read_verified(folder, &self.archive_sha256).is_ok_and(|bytes| {
            archive::read(&bytes).is_ok_and(|files| {
                files.get("ck.json").is_some_and(|manifest| {
                    sha256_hex(manifest) == self.manifest_sha256 && self.matches_manifest(manifest)
                })
            })
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PackEntry {
    op: String,
    project_id: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pack: Option<PackIdentity>,
    pub(crate) set_at_ms: i64,
    pub(crate) set_by: String,
}

fn invalid(message: impl Into<String>) -> rusqlite::Error {
    decode_error(serde_json::Error::io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

impl PackEntry {
    fn validate_fields(&self) -> rusqlite::Result<()> {
        if self.op != SET_OP
            || self.set_at_ms < 0
            || self.set_by.trim().is_empty()
            || self.set_by.chars().any(char::is_control)
        {
            return Err(invalid("invalid project pack op or setter"));
        }
        if let Some(pack) = &self.pack {
            pack.validate()?;
        }
        Ok(())
    }

    pub(crate) fn check_held_manifest(&self, folder: &Path) -> rusqlite::Result<()> {
        self.validate_fields()?;
        if let Some(pack) = &self.pack {
            pack.check_held_manifest(folder)?;
        }
        Ok(())
    }

    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.validate_fields()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM project WHERE project_id=?1)",
            [&self.project_id],
            |r| r.get(0),
        )?;
        if !exists {
            return Err(invalid("project pack project is missing"));
        }
        if let Some(pack) = &self.pack {
            tx.execute(
                "INSERT INTO project_pack(project_id,name,version,manifest_sha256,archive_sha256,publisher_fingerprint,set_at_ms,set_by) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(project_id) DO UPDATE SET name=excluded.name,version=excluded.version,manifest_sha256=excluded.manifest_sha256,archive_sha256=excluded.archive_sha256,publisher_fingerprint=excluded.publisher_fingerprint,set_at_ms=excluded.set_at_ms,set_by=excluded.set_by",
                params![self.project_id,pack.name,pack.version,pack.manifest_sha256,pack.archive_sha256,pack.publisher_fingerprint,self.set_at_ms,self.set_by],
            )?;
        } else {
            tx.execute(
                "DELETE FROM project_pack WHERE project_id=?1",
                [&self.project_id],
            )?;
        }
        Ok(())
    }
}

pub(crate) fn validate_snapshot_row(
    row: &SharedRow,
    folder: Option<&Path>,
) -> rusqlite::Result<()> {
    let value = json!({"op":SET_OP,"project_id":row.get("project_id"),"set_at_ms":row.get("set_at_ms"),"set_by":row.get("set_by"),"pack":{
        "name":row.get("name"),"version":row.get("version"),"manifest_sha256":row.get("manifest_sha256"),"archive_sha256":row.get("archive_sha256"),"publisher_fingerprint":row.get("publisher_fingerprint")
    }});
    let entry: PackEntry = serde_json::from_value(value).map_err(decode_error)?;
    match folder {
        Some(folder) => entry.check_held_manifest(folder),
        None => entry.validate_fields(),
    }
}

pub(crate) fn read(conn: &Connection, project_id: &str) -> rusqlite::Result<Option<PackIdentity>> {
    conn.query_row(
        "SELECT name,version,manifest_sha256,archive_sha256,publisher_fingerprint FROM project_pack WHERE project_id=?1",
        [project_id],
        |r| Ok(PackIdentity {name:r.get(0)?,version:r.get(1)?,manifest_sha256:r.get(2)?,archive_sha256:r.get(3)?,publisher_fingerprint:r.get(4)?}),
    ).optional()
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: PackEntry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(decode_error)?;
    // Replay rebuilds historical decisions, independent of today's local bytes.
    entry.restore(tx)
}

#[cfg(any(test, feature = "test-fixtures"))]
impl crate::JournalWriter<'_> {
    /// Fixture-only writer; production has no project pack write API.
    #[doc(hidden)]
    pub fn set_project_pack_for_test(&self, value: Value) -> Result<Vec<u8>, crate::RegistryError> {
        let entry: PackEntry = serde_json::from_value(value).map_err(decode_error)?;
        entry.check_held_manifest(self.store_folder())?;
        self.mutation(SET_OP, None, |tx| {
            entry.restore(tx)?;
            let payload = json!({"entry":entry});
            let seq = crate::mutations::append(
                tx,
                SET_OP,
                &payload,
                &entry.set_by,
                None,
                entry.set_at_ms,
                self.principal,
            )?;
            Ok(crate::mutations::Action {
                changed: true,
                seq: Some(seq),
                value: json!({}),
                payload,
            })
        })
    }
}

#[cfg(test)]
mod tests;
