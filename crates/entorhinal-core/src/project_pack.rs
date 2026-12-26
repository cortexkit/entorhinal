//! Shared project pack identity. Applying it does not fetch content.
use crate::catalog_blob::read_verified;
use crate::mutations::{append, domain, wire_value, Action};
use crate::shared_entry::{decode_error, SharedRow};
use crate::{JournalWriter, RegistryError, RegistryStore};
use entorhinal_catalog::{archive, is_hex, names, record, semver, sha256_hex};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

pub const SET_OP: &str = "project_pack.set";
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

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct PackIdentity {
    pub name: String,
    pub version: String,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub publisher_fingerprint: String,
}

impl PackIdentity {
    pub fn from_pin(pin: &crate::catalog_agent::CatalogPin) -> Self {
        let d = pin.source.catalog().expect("catalog package identity");
        Self {
            name: pin.name.clone(),
            version: pin.version.clone(),
            manifest_sha256: d.manifest_sha256.clone(),
            archive_sha256: d.archive_sha256.clone(),
            publisher_fingerprint: d.publisher_fingerprint.clone(),
        }
    }

    pub fn from_verified(package: &record::VerifiedPackage) -> Result<Self, RegistryError> {
        let record = &package.record;
        if !package.manifest.memory_profile().is_ok_and(|profile| {
            profile.is_some_and(|profile| profile.role == record::MemoryRole::Project)
        }) {
            return Err(RegistryError::Domain {
                code: "not_project_pack".into(),
                message: "package must be a memory profile with role project".into(),
                detail: Some(json!({"name":record.name,"version":record.version})),
            });
        }
        Self::from_package(package)
    }

    fn from_package(package: &record::VerifiedPackage) -> Result<Self, RegistryError> {
        let record = &package.record;
        Ok(Self {
            name: record.name.clone(),
            version: record.version.clone(),
            manifest_sha256: record.manifest_sha256.clone(),
            archive_sha256: record.archive_sha256.clone(),
            publisher_fingerprint: entorhinal_catalog::key_fingerprint(&record.public_key)
                .ok_or_else(|| domain("record_invalid", "invalid publisher key"))?,
        })
    }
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

    pub fn is_local(&self, folder: &Path) -> bool {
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
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pack: Option<Option<PackIdentity>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    package: Option<PackName>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    clear: Option<bool>,
    pub(crate) set_at_ms: i64,
    pub(crate) set_by: String,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PackName {
    name: String,
}

fn invalid(message: impl Into<String>) -> rusqlite::Error {
    decode_error(serde_json::Error::io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

impl PackEntry {
    fn named(project: &str, name: Option<&str>, now: i64, setter: &str) -> Self {
        Self {
            op: SET_OP.into(),
            project_id: project.into(),
            pack: None,
            package: name.map(|name| PackName { name: name.into() }),
            clear: name.is_none().then_some(true),
            set_by: setter.into(),
            set_at_ms: now,
        }
    }

    fn validate_fields(&self) -> rusqlite::Result<()> {
        if self.op != SET_OP
            || self.set_at_ms < 0
            || self.set_by.trim().is_empty()
            || self.set_by.chars().any(char::is_control)
        {
            return Err(invalid("invalid project pack op or setter"));
        }
        match (&self.pack, &self.package, self.clear) {
            (Some(pack), None, None) => {
                if let Some(pack) = pack {
                    pack.validate()?;
                }
            }
            (None, Some(package), None) => validate_name(Some(&package.name))?,
            (None, None, Some(true)) => (),
            _ => {
                return Err(invalid(
                    "pack entry must contain exactly one of pack, package or clear: true",
                ))
            }
        }
        Ok(())
    }

    pub(crate) fn check_held_manifest(&self, folder: &Path) -> rusqlite::Result<()> {
        self.validate_fields()?;
        if let Some(Some(pack)) = &self.pack {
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
        if self.pack.is_none() {
            let name = self.package.as_ref().map(|package| package.name.as_str());
            apply_name(
                tx,
                &self.project_id,
                name,
                true,
                self.set_at_ms,
                &self.set_by,
            )?;
            replace_project_use(tx, &self.project_id, name)?;
        } else if let Some(Some(pack)) = &self.pack {
            tx.execute(
                "INSERT INTO project_pack(project_id,name,legacy_version,legacy_manifest_sha256,legacy_archive_sha256,legacy_publisher_fingerprint,set_at_ms,set_by) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(project_id) DO UPDATE SET name=excluded.name,legacy_version=excluded.legacy_version,legacy_manifest_sha256=excluded.legacy_manifest_sha256,legacy_archive_sha256=excluded.legacy_archive_sha256,legacy_publisher_fingerprint=excluded.legacy_publisher_fingerprint,set_at_ms=excluded.set_at_ms,set_by=excluded.set_by",
                params![self.project_id,pack.name,pack.version,pack.manifest_sha256,pack.archive_sha256,pack.publisher_fingerprint,self.set_at_ms,self.set_by],
            )?;
            replace_project_use(tx, &self.project_id, None)?;
        } else {
            tx.execute(
                "DELETE FROM project_pack WHERE project_id=?1",
                [&self.project_id],
            )?;
            replace_project_use(tx, &self.project_id, None)?;
        }
        Ok(())
    }
}

pub(crate) fn replace_project_use(
    tx: &Transaction<'_>,
    project: &str,
    name: Option<&str>,
) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM catalog_use WHERE owner='entorhinal' AND user_kind='project' AND user_id=?1",
        [project],
    )?;
    if let Some(name) = name {
        let changed = tx.execute(
            "INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation)
             SELECT name,'project',?1,'entorhinal','auto',incarnation FROM catalog_install_lock
             WHERE name=?2 AND json_extract(pin,'$.kind')='memory-profile' AND json_extract(pin,'$.role')='project'",
            [project, name],
        )?;
        if changed != 1 {
            return Err(invalid("project pack does not match the install lock"));
        }
    }
    Ok(())
}

pub(crate) fn validate_snapshot_row(
    row: &SharedRow,
    folder: Option<&Path>,
) -> rusqlite::Result<()> {
    if row.get("version") == Some(&Value::Null) {
        if ["manifest_sha256", "archive_sha256", "publisher_fingerprint"]
            .into_iter()
            .any(|field| row.get(field) != Some(&Value::Null))
        {
            return Err(invalid("name-only project pack has legacy digests"));
        }
        let name: Option<String> = serde_json::from_value(
            row.get("name")
                .cloned()
                .ok_or_else(|| invalid("missing pack name"))?,
        )
        .map_err(decode_error)?;
        validate_name(name.as_deref())?;
        let entry: PackEntry = serde_json::from_value(json!({
            "op":SET_OP,"project_id":row.get("project_id"),"pack":null,
            "set_at_ms":row.get("set_at_ms"),"set_by":row.get("set_by"),
        }))
        .map_err(decode_error)?;
        return entry.validate_fields();
    }
    let value = json!({"op":SET_OP,"project_id":row.get("project_id"),"set_at_ms":row.get("set_at_ms"),"set_by":row.get("set_by"),"pack":{
        "name":row.get("name"),"version":row.get("version"),"manifest_sha256":row.get("manifest_sha256"),"archive_sha256":row.get("archive_sha256"),"publisher_fingerprint":row.get("publisher_fingerprint")
    }});
    let entry: PackEntry = serde_json::from_value(value).map_err(decode_error)?;
    match folder {
        Some(folder) => entry.check_held_manifest(folder),
        None => entry.validate_fields(),
    }
}

fn validate_name(name: Option<&str>) -> rusqlite::Result<()> {
    if name.is_some_and(|name| !names::map_name(name).is_ok_and(|mapped| mapped.canonical == name))
    {
        return Err(invalid("invalid project pack name"));
    }
    Ok(())
}

/// Apply a name-only pack row. Without `keep_unset`, a null reset removes the
/// row so an automatic default can be assigned later.
pub(crate) fn apply_name(
    tx: &Transaction<'_>,
    project: &str,
    name: Option<&str>,
    keep_unset: bool,
    now: i64,
    setter: &str,
) -> rusqlite::Result<()> {
    validate_name(name)?;
    if name.is_none() && !keep_unset {
        tx.execute("DELETE FROM project_pack WHERE project_id=?1", [project])?;
    } else {
        tx.execute(
            "INSERT INTO project_pack(project_id,name,set_at_ms,set_by) VALUES (?1,?2,?3,?4)
             ON CONFLICT(project_id) DO UPDATE SET name=excluded.name,legacy_version=NULL,legacy_manifest_sha256=NULL,
                  legacy_archive_sha256=NULL,legacy_publisher_fingerprint=NULL,set_at_ms=excluded.set_at_ms,set_by=excluded.set_by",
            params![project, name, now, setter],
        )?;
    }
    Ok(())
}

pub(crate) fn identity_at(row: &rusqlite::Row<'_>) -> rusqlite::Result<PackIdentity> {
    Ok(PackIdentity {
        name: row.get(0)?,
        version: row.get(1)?,
        manifest_sha256: row.get(2)?,
        archive_sha256: row.get(3)?,
        publisher_fingerprint: row.get(4)?,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StoredPack {
    Cleared,
    Name(String),
    Legacy(PackIdentity),
}

pub(crate) fn stored(
    conn: &Connection,
    project: &str,
) -> rusqlite::Result<Option<(StoredPack, i64, String)>> {
    conn.query_row(
        "SELECT name,legacy_version,legacy_manifest_sha256,legacy_archive_sha256,legacy_publisher_fingerprint,set_at_ms,set_by FROM project_pack WHERE project_id=?1",
        [project],
        |r| {
            let version: Option<String> = r.get(1)?;
            let name: Option<String> = r.get(0)?;
            let pack = if version.is_some() {
                StoredPack::Legacy(identity_at(r)?)
            } else {
                name.map_or(StoredPack::Cleared, StoredPack::Name)
            };
            Ok((pack, r.get(5)?, r.get(6)?))
        },
    ).optional()
}

fn held(conn: &Connection, project: &str) -> rusqlite::Result<Option<(PackIdentity, i64, String)>> {
    let Some((pack, at, by)) = stored(conn, project)? else {
        return Ok(None);
    };
    let pack = match pack {
        StoredPack::Legacy(identity) => Some(identity),
        StoredPack::Name(name) => crate::catalog_install_target::read(conn)?
            .closure
            .iter()
            .find(|pin| pin.name == name)
            .map(PackIdentity::from_pin),
        StoredPack::Cleared => None,
    };
    Ok(pack.map(|pack| (pack, at, by)))
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SetRequest {
    pub request_key: String,
    pub project_id: String,
    pub name: String,
    pub version: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClearRequest {
    pub request_key: String,
    pub project_id: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub enum Request {
    Set(SetRequest),
    Clear(ClearRequest),
    Default(defaults::DefaultRequest),
}

impl Request {
    fn project(&self) -> &str {
        match self {
            Self::Set(r) => &r.project_id,
            Self::Clear(r) => &r.project_id,
            Self::Default(r) => &r.project_id,
        }
    }

    fn key(&self) -> &str {
        match self {
            Self::Set(r) => &r.request_key,
            Self::Clear(r) => &r.request_key,
            Self::Default(r) => &r.request_key,
        }
    }

    fn validate(&self) -> Result<(), RegistryError> {
        if self.key().is_empty() {
            return Err(domain(
                "request_key_required",
                "request_key must not be empty",
            ));
        }
        if let Self::Set(r) = self {
            validate_target(&r.name, r.version.as_deref())?;
        }
        Ok(())
    }

    fn cache(&self, conn: &Connection) -> Result<Option<Vec<u8>>, RegistryError> {
        let prior = conn
            .query_row(
                "SELECT op,payload_json,response_json FROM registry_journal WHERE request_key=?1",
                [self.key()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                },
            )
            .optional()?;
        let Some((op, payload, reply)) = prior else {
            return Ok(None);
        };
        if op != SET_OP && !(matches!(self, Self::Default(_)) && op == defaults::ENTRY_OP) {
            return Err(domain(
                "request_key_reused_across_ops",
                format!("request_key is already bound to op '{op}'"),
            ));
        }
        let payload: Value = serde_json::from_str(&payload).map_err(decode_error)?;
        if payload["pack_request"] != json!(self) {
            return Err(domain(
                "request_key_conflict",
                "request key has different arguments",
            ));
        }
        Ok(reply.map(String::into_bytes))
    }
}

pub fn validate_target(name: &str, version: Option<&str>) -> Result<(), RegistryError> {
    if !names::map_name(name).is_ok_and(|mapped| mapped.canonical == name) {
        return Err(domain("name_invalid", "expected a canonical package name"));
    }
    if version.is_some_and(|v| v.parse::<semver::Version>().is_err()) {
        return Err(domain(
            "version_invalid",
            "expected an exact package version",
        ));
    }
    Ok(())
}

fn locked_pack(
    conn: &Connection,
    name: &str,
    version: Option<&str>,
) -> Result<PackIdentity, RegistryError> {
    validate_target(name, version)?;
    let selection = crate::catalog_install_target::read(conn)?;
    let pin = selection
        .closure
        .iter()
        .find(|pin| pin.name == name)
        .ok_or_else(|| RegistryError::Domain {
            code: "package_not_installed".into(),
            message: "package is not in the install lock".into(),
            detail: Some(json!({"packages":[name]})),
        })?;
    if pin.kind != entorhinal_catalog::Kind::MemoryProfile
        || pin.role != Some(record::MemoryRole::Project)
    {
        return Err(RegistryError::Domain {
            code: "not_project_pack".into(),
            message: "package must be a memory profile with role project".into(),
            detail: Some(json!({"name":name,"version":pin.version})),
        });
    }
    if let Some(version) = version.filter(|version| *version != pin.version) {
        let detail = json!(entorhinal_catalog::resolver::ResolveError::PinConflict {
            package: name.into(),
            pinned_version: pin.version.clone(),
            range: format!("={version}"),
            requested_by: "project pack".into(),
        });
        return Err(RegistryError::Domain {
            code: "pin_conflict".into(),
            message: "requested version differs from the install lock".into(),
            detail: Some(detail),
        });
    }
    Ok(PackIdentity::from_pin(pin))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Project {
    name: String,
    domain: Option<String>,
    created: i64,
    updated: i64,
    pack: Option<(PackIdentity, i64, String)>,
    stored: Option<StoredPack>,
}

fn project(conn: &Connection, id: &str) -> Result<Project, RegistryError> {
    let (name, domain_name, created, updated) = conn
        .query_row(
            "SELECT name,domain,created_at,updated_at FROM project WHERE project_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?
        .ok_or_else(|| domain("project_unknown", id))?;
    Ok(Project {
        name,
        domain: domain_name,
        created,
        updated,
        pack: held(conn, id)?,
        stored: stored(conn, id)?.map(|(pack, ..)| pack),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrustState {
    registry: crate::catalog::CatalogRegistry,
    status: String,
}

fn trust_state(conn: &Connection, pack: &PackIdentity) -> Result<TrustState, RegistryError> {
    let (scope, _) = pack.name.split_once('/').expect("checked package name");
    let url = crate::catalog::registry_for_scope(conn, scope)?
        .ok_or_else(|| domain("scope_unmapped", scope))?;
    let registry = crate::catalog::read_registries(conn)?
        .into_iter()
        .find(|r| r.url == url)
        .ok_or_else(|| domain("registry_unknown", url.as_str()))?;
    let status: Option<String> = conn
        .query_row(
            "SELECT canonical FROM catalog_status WHERE name=?1 AND version=?2 AND registry_url=?3",
            params![pack.name, pack.version, url],
            |r| r.get(0),
        )
        .optional()?;
    let value = crate::catalog_trust::with_publisher_revocation(
        conn,
        pack,
        status.as_deref().map(|text| (text, true)),
    )?
    .ok_or_else(|| domain("status_unknown", "verified package status is missing"))?;
    if crate::catalog_agent::status_blocks(&value) {
        let code = if value["state"] == "tombstoned" {
            "version_tombstoned"
        } else {
            "version_revoked"
        };
        return Err(RegistryError::Domain {
            code: code.into(),
            message: code.into(),
            detail: Some(
                json!({"code":code,"name":pack.name,"version":pack.version,"reason":value["reason"]}),
            ),
        });
    }
    if value["archive_sha256"] != pack.archive_sha256
        || value["publisher_key"] != pack.publisher_fingerprint
    {
        return Err(domain(
            "record_mismatch",
            "verified pack no longer matches held status",
        ));
    }
    Ok(TrustState {
        registry,
        status: status
            .ok_or_else(|| domain("status_unknown", "verified package status is missing"))?,
    })
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClearDefault {
    Chosen {
        name: String,
        version: String,
        selected_by: ClearDefaultSource,
    },
    Unresolved,
    Conflict {
        candidates: Vec<String>,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClearDefaultSource {
    BundledDefault,
    DomainDefault,
}

#[derive(Clone, Debug, Serialize)]
pub struct ClearPreview {
    pub affected: u64,
    pub default: ClearDefault,
}

#[derive(Clone, Debug)]
pub struct Plan {
    request: Request,
    before: Project,
    pack: Option<PackIdentity>,
    clear_preview: Option<ClearPreview>,
    summary: String,
}

impl Plan {
    pub fn summary(&self) -> &str {
        &self.summary
    }

    pub fn target(&self) -> Option<&PackIdentity> {
        self.pack.as_ref()
    }

    pub fn project_id(&self) -> &str {
        self.request.project()
    }

    pub fn domain(&self) -> Option<&str> {
        self.before.domain.as_deref()
    }

    pub fn with_affected_count(mut self, count: u64) -> Result<Self, RegistryError> {
        self.summary = prompt(
            &self.before.name,
            self.request.project(),
            self.target(),
            Some(count),
        )?;
        Ok(self)
    }

    pub fn with_clear_preview(mut self, preview: ClearPreview) -> Result<Self, RegistryError> {
        self.clear_preview = Some(preview);
        self.summary = clear_prompt(
            &self.before.name,
            self.project_id(),
            self.clear_preview.as_ref(),
        )?;
        Ok(self)
    }
}

pub enum Precheck {
    Done(Vec<u8>),
    Ready(Box<Plan>),
}

fn prompt(
    project: &str,
    project_id: &str,
    pack: Option<&PackIdentity>,
    affected: Option<u64>,
) -> Result<String, RegistryError> {
    let limit = crate::agent::OPERATOR_SUMMARY_LIMIT;
    if let Some(pack) = pack {
        use crate::prompt_text::escape_untrusted as escape;
        let name = escape(&pack.name);
        let version = escape(&pack.version);
        let impact = affected.map_or_else(
            || "Magic Context can't count affected memories right now.".to_owned(),
            |count| format!("Nightly upkeep skips {count} memories in absent categories."),
        );
        let compact_impact = affected.map_or_else(
            || "Affected memories couldn't be counted.".to_owned(),
            |count| format!("Nightly upkeep skips {count} memories."),
        );
        for project in [escape(project), escape(project_id)] {
            for summary in [
                format!("Use memory pack {name} {version} for project {project}? Memories and end dates stay. {impact} New tasks replace old ones."),
                format!("Use memory pack {name} {version} for project {project}? Memories stay. {compact_impact} New tasks replace old ones."),
                format!("{name} {version} for {project}? Memories stay. New tasks replace old ones. {compact_impact}"),
                format!("{name} {version} for {project}? Memories stay. New tasks replace old ones."),
            ] {
                if summary.chars().count() <= limit {
                    return Ok(summary);
                }
            }
        }
    } else {
        return clear_prompt(project, project_id, None);
    }
    Err(domain(
        "operator_summary_too_long",
        "project and pack names leave too little room for the operator prompt",
    ))
}

fn clear_prompt(
    project: &str,
    project_id: &str,
    preview: Option<&ClearPreview>,
) -> Result<String, RegistryError> {
    use crate::prompt_text::escape_untrusted as escape;
    let project = escape(project);
    let project_id = escape(project_id);
    let impact = match preview {
        Some(ClearPreview {
            affected,
            default: ClearDefault::Chosen { name, .. },
        }) => {
            format!(
                "{} takes over; nightly upkeep skips {affected} memories.",
                escape(name)
            )
        }
        Some(ClearPreview {
            affected,
            default: ClearDefault::Unresolved | ClearDefault::Conflict { .. },
        }) => {
            format!("No pack takes over; nightly upkeep skips all {affected} memories.")
        }
        None => "Magic Context can't count affected memories right now.".to_owned(),
    };
    [
        format!("Clear the memory pack for project {project}? Memories stay. {impact}"),
        format!("Clear the memory pack for project {project_id}? Memories stay. {impact}"),
        format!("Clear memory pack? Memories stay. {impact}"),
        format!("Clear memory pack? {impact}"),
    ]
    .into_iter()
    .find(|summary| summary.chars().count() <= crate::agent::OPERATOR_SUMMARY_LIMIT)
    .ok_or_else(|| {
        domain(
            "operator_summary_too_long",
            "project and pack names leave too little room for the operator prompt",
        )
    })
}

fn reply(
    conn: &Connection,
    project: &str,
    pack: Option<&PackIdentity>,
    local: bool,
) -> Result<Value, RegistryError> {
    Ok(match pack {
        Some(pack) => json!({"project_id":project,"state":"set","pack":pack,"local":local,
            "status":crate::context::package_status(conn, pack)?}),
        None => json!({"project_id":project,"state":"unset"}),
    })
}

impl RegistryStore {
    pub fn locked_project_pack(
        &self,
        name: &str,
        version: Option<&str>,
    ) -> Result<PackIdentity, RegistryError> {
        self.read(|conn| Ok(locked_pack(conn, name, version)))?
    }

    pub fn project_pack_identity(&self, id: &str) -> Result<Option<PackIdentity>, RegistryError> {
        self.project_pack_preview_state(id).map(|(pack, _)| pack)
    }

    pub fn project_pack_preview_state(
        &self,
        id: &str,
    ) -> Result<(Option<PackIdentity>, Option<String>), RegistryError> {
        self.read(|conn| Ok(project(conn, id).map(|p| (p.pack.map(|(pack, ..)| pack), p.domain))))?
    }

    pub fn project_pack(&self, id: &str) -> Result<Value, RegistryError> {
        let (mut value, pack) = self.read(|conn| {
            Ok((|| {
                let project = project(conn, id)?;
                let pack = project.pack.map(|(p, ..)| p);
                Ok::<_, RegistryError>((reply(conn, id, pack.as_ref(), false)?, pack))
            })())
        })??;
        if let Some(pack) = pack {
            value["local"] = json!(pack.is_local(self.store_folder()));
        }
        Ok(value)
    }

    pub fn project_packs(&self) -> Result<Vec<PackIdentity>, RegistryError> {
        self.read(|conn| {
            let mut rows = legacy_packs(conn)?;
            let names = conn.prepare("SELECT DISTINCT name FROM project_pack WHERE name IS NOT NULL AND legacy_version IS NULL")?
                .query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()?;
            rows.extend(crate::catalog_install_target::read(conn)?.closure.iter()
                .filter(|pin| names.contains(&pin.name)).map(PackIdentity::from_pin));
            Ok(rows)
        })
    }

    pub fn legacy_project_packs(&self) -> Result<Vec<PackIdentity>, RegistryError> {
        self.read(legacy_packs)
    }

    pub fn precheck_project_pack(&self, req: Request) -> Result<Precheck, RegistryError> {
        req.validate()?;
        self.read(|conn| {
            Ok((|| {
                if let Some(bytes) = req.cache(conn)? {
                    return Ok(Precheck::Done(bytes));
                }
                let before = project(conn, req.project())?;
                let resolved = match &req {
                    Request::Set(r) => Some(locked_pack(conn,&r.name,r.version.as_deref())?),
                    Request::Clear(_) => None,
                    Request::Default(_) => return Err(defaults::no_default()),
                };
                if matches!((&before.stored, &resolved), (Some(StoredPack::Cleared), None))
                    || matches!((&before.stored, &resolved), (Some(StoredPack::Name(name)), Some(pack)) if name == &pack.name) {
                    let local = resolved.as_ref().is_some_and(|p| p.is_local(self.store_folder()));
                    let mut value = reply(conn, req.project(), resolved.as_ref(), local)?;
                    value["generation"] = json!(self.generation_from_connection(conn)?);
                    value["noop"] = json!(true);
                    return Ok(Precheck::Done(wire_value(value)?));
                }
                let summary = prompt(&before.name, req.project(), resolved.as_ref(), None)?;
                Ok(Precheck::Ready(Box::new(Plan {
                    request: req,
                    before,
                    pack: resolved,
                    clear_preview: None,
                    summary,
                })))
            })())
        })?
    }
}

fn legacy_packs(conn: &Connection) -> rusqlite::Result<Vec<PackIdentity>> {
    conn.prepare("SELECT DISTINCT name,legacy_version,legacy_manifest_sha256,legacy_archive_sha256,legacy_publisher_fingerprint FROM project_pack WHERE legacy_version IS NOT NULL ORDER BY name,legacy_version")?
        .query_map([], identity_at)?.collect()
}

impl JournalWriter<'_> {
    pub fn write_project_pack(
        &self,
        plan: &Plan,
        approval: Option<&crate::agent::OperatorApproval>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        if !matches!(self.principal, "direct" | "reserved:callosum") || approval.is_none() {
            return Err(domain(
                "operator_presence_unavailable",
                "project packs require operator confirmation from the computer or paired phone",
            ));
        }
        let stale = || {
            domain(
                "operator_approval_stale",
                "project or verified pack changed before the write",
            )
        };
        if approval.is_none_or(|a| !a.approves(plan.summary())) {
            return Err(stale());
        }
        let id = plan.request.project();
        let key = plan.request.key();
        self.mutation_checked(
            SET_OP,
            Some(key),
            |tx| plan.request.cache(tx).map(|_| ()),
            |tx| {
                let recheck = |failure| match failure {
                    RegistryError::Domain { .. } => stale(),
                    other => other,
                };
                if project(tx, id).map_err(recheck)? != plan.before {
                    return Err(stale());
                }
                if let Some(pack) = &plan.pack {
                    if locked_pack(tx, &pack.name, Some(&pack.version)).map_err(recheck)? != *pack {
                        return Err(stale());
                    }
                }
                let entry = PackEntry::named(
                    id,
                    plan.pack.as_ref().map(|pack| pack.name.as_str()),
                    now,
                    self.principal,
                );
                let local = plan
                    .pack
                    .as_ref()
                    .is_some_and(|pack| pack.is_local(self.store_folder()));
                let value = reply(tx, id, plan.pack.as_ref(), local)?;
                let mut action = record_change(tx, &entry, self.principal, Some(key), value)?;
                // Replay uses the entry, not the arguments that selected it.
                action.payload["pack_request"] = json!(plan.request);
                action.payload["operator_confirmed"] = json!(true);
                Ok(action)
            },
        )
    }
}

fn record_change(
    tx: &Transaction<'_>,
    entry: &PackEntry,
    principal: &str,
    key: Option<&str>,
    value: Value,
) -> Result<Action, RegistryError> {
    entry.restore(tx)?;
    let payload = json!({"entry":entry});
    let seq = append(
        tx,
        SET_OP,
        &payload,
        &entry.set_by,
        key,
        entry.set_at_ms,
        principal,
    )?;
    Ok(Action {
        changed: true,
        seq: Some(seq),
        value,
        payload,
    })
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: PackEntry = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(decode_error)?;
    // Replay rebuilds historical decisions, independent of today's local bytes.
    entry.restore(tx)
}

#[cfg(any(test, feature = "test-fixtures"))]
impl crate::JournalWriter<'_> {
    /// Fixture writer for replay and consumer tests that do not have a catalog.
    #[doc(hidden)]
    pub fn set_project_pack_for_test(&self, value: Value) -> Result<Vec<u8>, crate::RegistryError> {
        let entry: PackEntry = serde_json::from_value(value).map_err(decode_error)?;
        entry.check_held_manifest(self.store_folder())?;
        self.mutation(SET_OP, None, |tx| {
            record_change(tx, &entry, self.principal, None, json!({}))
        })
    }
}

pub mod defaults;
mod resolution;
pub use resolution::Dependency;
pub(crate) use resolution::{read_dependencies, V42_PROJECT_PACK_RESOLUTION};

#[cfg(test)]
mod tests;
