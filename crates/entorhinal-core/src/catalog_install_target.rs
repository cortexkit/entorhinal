//! Shared computer-wide pins and their machine-local catalog generation.
use crate::catalog::{store_error, CatalogWriteError};
use crate::catalog_agent::{
    blocked_status, publisher_facts, read_generation, step_generation, validate_pins,
    CatalogGeneration, CatalogPin, PreparedPlan,
};
use crate::catalog_pin_source::{CatalogDigests, GithubSource, PinSource};
use crate::{JournalWriter, RegistryError, RegistryStore};
use entorhinal_catalog::{
    jcs,
    record::{MemoryRole, PACKAGE_VERSION_MAX_BYTES},
    semver::Version,
    sha256_hex, Kind,
};
use rusqlite::{params, Connection, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub const SET_OP: &str = "catalog.install_target_set";
pub const CONNECT_REF_OP: &str = "catalog.install.connect_ref";
pub const INSTALL_SET: &str = "catalog.install_set";
pub const CUTOVER: &str = "catalog.cutover";
pub const LEGACY_INCARNATION: &str = "legacy";

fn active_install_ids(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare("SELECT generation_id FROM catalog_generation WHERE target='install' AND state IN ('active','degraded')")?
        .query_map([], |row| row.get(0))?.collect()
}

/// Versions whose signed status can affect an active computer install. GitHub
/// pins have no catalog status and do not participate in this decision.
pub(crate) fn status_effect_versions(
    conn: &Connection,
) -> rusqlite::Result<std::collections::BTreeSet<(String, String)>> {
    conn.prepare(
        "SELECT DISTINCT p.value->>'name',p.value->>'version'
                  FROM catalog_generation g, json_each(g.closure) p
                  WHERE g.target='install' AND g.state IN ('active','degraded')
                  AND json_type(p.value,'$.source') IS NULL",
    )?
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
    .collect()
}

pub(crate) fn protected_pins(conn: &Connection) -> rusqlite::Result<Vec<CatalogPin>> {
    let mut pins = read(conn)?.closure;
    for id in active_install_ids(conn)? {
        pins.extend(read_generation(conn, &id)?.closure);
    }
    Ok(pins)
}

pub(crate) fn apply_status_effects(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    for id in active_install_ids(tx)? {
        let generation = read_generation(tx, &id)?;
        if let Some(status) = generation
            .pinned_status
            .iter()
            .find(|s| crate::catalog_agent::status_blocks(s))
        {
            let code = if status["state"] == "tombstoned" {
                "pinned_tombstoned"
            } else {
                "pinned_revoked"
            };
            let error = json!({"code":code,"name":status["name"],"version":status["version"],"reason":status["reason"]}).to_string();
            let provisional = code == "pinned_revoked" && status["published_at"].is_null();
            tx.execute("UPDATE catalog_generation SET state='degraded',error=?1,
                        provisional_key_revocation=?3 AND (state='active' OR provisional_key_revocation)
                        WHERE generation_id=?2 AND (state!='degraded' OR error IS NOT ?1
                            OR (provisional_key_revocation AND NOT ?3))", params![error, id, provisional])?;
        } else {
            // Only undo degradation caused by a revocation with no attested publication time.
            tx.execute("UPDATE catalog_generation SET state='active',error=NULL,provisional_key_revocation=0
                        WHERE generation_id=?1 AND provisional_key_revocation", [&id])?;
        }
    }
    Ok(())
}

pub(crate) mod approval;
#[cfg(test)]
pub(crate) mod tests;
pub(crate) use approval::migrate_legacy_approvals;
pub use approval::{
    uses_cortexkit_root, InstallApprovalSource, InstallApprovalWrite, CORTEXKIT_ROOT,
};

pub(crate) const V48_CATALOG_INSTALL_SET: &str = r#"
ALTER TABLE catalog_install_lock ADD COLUMN incarnation TEXT NOT NULL DEFAULT 'legacy' CHECK(length(incarnation)>0);
ALTER TABLE catalog_generation ADD COLUMN incarnation_digest TEXT;
ALTER TABLE catalog_install_approval RENAME TO catalog_install_approval_v47;
CREATE TABLE catalog_install_approval(
 name TEXT NOT NULL, version TEXT NOT NULL, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL,
 PRIMARY KEY(name,version,manifest_sha256,archive_sha256));
CREATE TABLE catalog_install_pending_proof(
 slot INTEGER PRIMARY KEY CHECK(slot=1), name TEXT NOT NULL, version TEXT NOT NULL, card_id TEXT NOT NULL);
CREATE TABLE catalog_use(
 package TEXT NOT NULL, user_kind TEXT NOT NULL CHECK(user_kind IN ('agent','project','computer','kind')),
 user_id TEXT NOT NULL, owner TEXT NOT NULL, detach TEXT NOT NULL CHECK(detach IN ('auto','refuse')),
 incarnation TEXT NOT NULL CHECK(length(incarnation)>0), PRIMARY KEY(package,user_kind,user_id,owner));
CREATE INDEX catalog_use_by_user ON catalog_use(user_kind,user_id,owner);
CREATE TABLE catalog_kind_default(domain TEXT PRIMARY KEY NOT NULL, package TEXT NOT NULL);
CREATE TABLE catalog_kind_default_statement(seq INTEGER PRIMARY KEY CHECK(seq>=0));
CREATE UNIQUE INDEX catalog_kind_default_statement_one ON catalog_kind_default_statement((1));
"#;

pub(crate) const V46_CATALOG_INSTALL_REVIEW: &str =
    "ALTER TABLE catalog_install_approval ADD COLUMN card_id TEXT;";

pub(crate) const V47_CATALOG_INSTALL_ABILITY: &str = r#"
ALTER TABLE catalog_install_pin RENAME TO catalog_install_pin_v46;
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('role','plugin','ability')),
 role TEXT, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request')), card_id TEXT, set_at_ms INTEGER NOT NULL);
INSERT INTO catalog_install_pin SELECT * FROM catalog_install_pin_v46;
DROP TABLE catalog_install_pin_v46;
"#;

pub(crate) const V50_CATALOG_CUTOVER_ROWS: &str = r#"
ALTER TABLE catalog_install_pin RENAME TO catalog_install_pin_v49;
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('role','plugin','ability','skill','flow','persona','memory-profile')),
 role TEXT, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request','default')), card_id TEXT, set_at_ms INTEGER NOT NULL);
INSERT INTO catalog_install_pin SELECT * FROM catalog_install_pin_v49;
DROP TABLE catalog_install_pin_v49;
ALTER TABLE project_pack RENAME TO project_pack_v49;
CREATE TABLE project_pack(
 project_id TEXT NOT NULL PRIMARY KEY REFERENCES project(project_id) ON DELETE CASCADE,
 name TEXT, version TEXT, manifest_sha256 TEXT, archive_sha256 TEXT, publisher_fingerprint TEXT,
 set_at_ms INTEGER NOT NULL, set_by TEXT NOT NULL,
 CHECK((version IS NULL AND manifest_sha256 IS NULL AND archive_sha256 IS NULL AND publisher_fingerprint IS NULL)
    OR (name IS NOT NULL AND version IS NOT NULL AND manifest_sha256 IS NOT NULL AND archive_sha256 IS NOT NULL AND publisher_fingerprint IS NOT NULL)));
INSERT INTO project_pack SELECT * FROM project_pack_v49;
DROP TABLE project_pack_v49;
"#;

pub(crate) const V54_GITHUB_SKILLS: &str = r#"
ALTER TABLE catalog_install_pin RENAME TO catalog_install_pin_v53;
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('role','plugin','ability','skill','flow','persona','memory-profile')),
 role TEXT, manifest_sha256 TEXT, archive_sha256 TEXT, publisher_fingerprint TEXT,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request','default')), card_id TEXT, set_at_ms INTEGER NOT NULL,
 source TEXT CHECK(source IS NULL OR source='github'), repository TEXT, skill TEXT, content_sha256 TEXT,
 CHECK((source IS NULL AND manifest_sha256 IS NOT NULL AND archive_sha256 IS NOT NULL AND publisher_fingerprint IS NOT NULL
         AND repository IS NULL AND skill IS NULL AND content_sha256 IS NULL)
    OR (source IS NOT NULL AND kind='skill' AND role IS NULL AND manifest_sha256 IS NULL AND archive_sha256 IS NULL
         AND publisher_fingerprint IS NULL AND repository IS NOT NULL AND skill IS NOT NULL AND content_sha256 IS NOT NULL)));
INSERT INTO catalog_install_pin(name,version,kind,role,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,card_id,set_at_ms)
 SELECT name,version,kind,role,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,card_id,set_at_ms FROM catalog_install_pin_v53;
DROP TABLE catalog_install_pin_v53;
CREATE TABLE catalog_install_source_failure(
 slot INTEGER PRIMARY KEY CHECK(slot=1), pin_digest TEXT NOT NULL, incarnation_digest TEXT NOT NULL,
 detail TEXT NOT NULL CHECK(json_valid(detail)));
"#;

pub(crate) const V41_CATALOG_INSTALL_TARGET: &str = r#"
CREATE TABLE catalog_install_pin(
 name TEXT PRIMARY KEY NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('role','plugin')),
 role TEXT, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
 installed_by TEXT NOT NULL CHECK(installed_by IN ('person','agent_request')), card_id TEXT, set_at_ms INTEGER NOT NULL);
CREATE TABLE catalog_install_lock(name TEXT PRIMARY KEY NOT NULL, pin TEXT NOT NULL);
CREATE TABLE catalog_install_approval(pin_digest TEXT PRIMARY KEY NOT NULL);
ALTER TABLE catalog_generation RENAME TO catalog_agent_generation_v40;
DROP INDEX catalog_one_active;
ALTER TABLE catalog_prepared RENAME TO catalog_prepared_v40;
ALTER TABLE catalog_plan RENAME TO catalog_plan_v40;
CREATE TABLE catalog_plan(plan_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL,
 operation TEXT NOT NULL CHECK(operation IN ('install','upgrade','remove')), spec TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','ready','failed')), closure TEXT, refusal TEXT,
  base_pin_digest TEXT NOT NULL, status_snapshot TEXT, created_at_ms INTEGER NOT NULL, ready_at_ms INTEGER);
INSERT INTO catalog_plan SELECT * FROM catalog_plan_v40;
CREATE TABLE catalog_prepared(plan_id TEXT PRIMARY KEY REFERENCES catalog_plan(plan_id), detail TEXT NOT NULL);
INSERT INTO catalog_prepared SELECT * FROM catalog_prepared_v40;
CREATE TABLE catalog_generation(
 generation_id TEXT PRIMARY KEY, agent_id TEXT, plan_id TEXT UNIQUE REFERENCES catalog_plan(plan_id),
 state TEXT NOT NULL CHECK(state IN ('installed','approved','ready','active','degraded','superseded')),
 closure TEXT NOT NULL, pin_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, activated_at_ms INTEGER, error TEXT,
 publisher_facts TEXT NOT NULL DEFAULT '[]', installed_by TEXT CHECK(installed_by IN ('agent_request','grant','person')),
 card_id TEXT CHECK(card_id IS NULL OR (installed_by IS NOT NULL AND installed_by IN ('agent_request','person'))),
 target TEXT NOT NULL DEFAULT 'agent' CHECK(target IN ('agent','install')), install_pins TEXT,
 CHECK((target='agent' AND agent_id IS NOT NULL AND plan_id IS NOT NULL AND install_pins IS NULL) OR
       (target='install' AND agent_id IS NULL AND plan_id IS NULL AND install_pins IS NOT NULL)));
INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,
 activated_at_ms,error,publisher_facts,installed_by,card_id)
 SELECT generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,error,publisher_facts,
 installed_by,card_id FROM catalog_agent_generation_v40;
DROP TABLE catalog_agent_generation_v40;
DROP TABLE catalog_prepared_v40;
DROP TABLE catalog_plan_v40;
CREATE UNIQUE INDEX catalog_one_active ON catalog_generation(agent_id) WHERE target='agent' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_active ON catalog_generation(target) WHERE target='install' AND state='active';
CREATE UNIQUE INDEX catalog_install_one_ready ON catalog_generation(target) WHERE target='install' AND state='ready';
CREATE TABLE catalog_install_ack(generation_id TEXT NOT NULL REFERENCES catalog_generation(generation_id) ON DELETE CASCADE,
 module_id TEXT NOT NULL, acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(acknowledged IN (0,1)),
 present INTEGER NOT NULL CHECK(present IN (0,1)), PRIMARY KEY(generation_id,module_id));
CREATE TABLE catalog_install_marker(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, error_code TEXT);
INSERT INTO catalog_install_marker VALUES(1,0,NULL);
CREATE TRIGGER catalog_install_generation_insert AFTER INSERT ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_update AFTER UPDATE ON catalog_generation WHEN NEW.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
CREATE TRIGGER catalog_install_generation_delete AFTER DELETE ON catalog_generation WHEN OLD.target='install'
 BEGIN UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1; END;
"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstalledBy {
    Person,
    AgentRequest,
    Default,
}

impl InstalledBy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::AgentRequest => "agent_request",
            Self::Default => "default",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallPin {
    pub name: String,
    pub version: String,
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<MemoryRole>,
    #[serde(flatten)]
    pub source: PinSource,
    pub installed_by: InstalledBy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card_id: Option<String>,
    pub set_at_ms: i64,
}

impl InstallPin {
    pub fn exact_pin(&self) -> CatalogPin {
        CatalogPin {
            name: self.name.clone(),
            version: self.version.clone(),
            kind: self.kind,
            role: self.role,
            source: self.source.clone(),
            root: true,
            range: self.source.catalog().map(|_| format!("={}", self.version)),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallPinRequest {
    pub request_key: String,
    pub request_digest: String,
    pub base_pin_digest: String,
    pub base_incarnation_digest: String,
    pub selection: InstallSelection,
    pub confirmation_stamp: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallEdit {
    pub add: Vec<InstallAdd>,
    pub remove: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<InstallUpdate>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallAdd {
    pub name: String,
    pub version: Option<String>,
    pub commit: Option<String>,
    pub content_sha256: Option<String>,
}

impl Serialize for InstallAdd {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("name", &self.name)?;
        if self.commit.is_none() || self.version.is_some() {
            map.serialize_entry("version", &self.version)?;
        }
        if let Some(commit) = &self.commit {
            map.serialize_entry("commit", commit)?;
        }
        if let Some(hash) = &self.content_sha256 {
            map.serialize_entry("content_sha256", hash)?;
        }
        map.end()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallUpdate {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<String>,
}

pub struct InstallEditCheck<'a> {
    pub edit: Option<InstallEdit>,
    pub membership: crate::catalog_use::Membership<'a>,
    pub used_by_digest: Option<&'a str>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InstallPinSet {
    pub op: String,
    pub selection: InstallSelection,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) edit: Option<InstallEdit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_pin_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) default_install: Option<crate::catalog_default_install::History>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) automatic_audit: Vec<crate::catalog_auto_updates::Audit>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) automatic_tried: Vec<crate::catalog_auto_updates::Tried>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireSelection", into = "WireSelection")]
pub struct InstallSelection {
    pub pins: Vec<InstallPin>,
    pub closure: Vec<CatalogPin>,
    pub incarnations: BTreeMap<String, String>,
    pub connect_refs: BTreeMap<String, String>,
}

impl InstallSelection {
    /// A signed default can add one root and update compatible dependencies, but
    /// cannot remove packages or edit any existing selected root.
    pub fn allows_default_addition(&self, next: &Self) -> bool {
        next.pins.len() == self.pins.len() + 1
            && self.pins.iter().all(|pin| next.pins.contains(pin))
            && self.leaving(next).is_empty()
            && self.closure.iter().all(|old| {
                next.closure.contains(old)
                    || (!self.pins.iter().any(|root| root.name == old.name)
                        && next
                            .closure
                            .iter()
                            .any(|new| compatible_dependency(old, new)))
            })
    }

    pub fn leaving<'a>(&'a self, next: &Self) -> BTreeSet<&'a str> {
        self.closure
            .iter()
            .filter(|pin| !next.closure.iter().any(|next| next.name == pin.name))
            .map(|pin| pin.name.as_str())
            .collect()
    }

    pub fn changing<'a>(&'a self, next: &Self) -> BTreeSet<&'a str> {
        self.closure
            .iter()
            .filter(|pin| {
                !next.closure.iter().any(|next| {
                    next.name == pin.name
                        && next.version == pin.version
                        && (pin.source.github().is_none() || next.source == pin.source)
                })
            })
            .map(|pin| pin.name.as_str())
            .collect()
    }
}

fn compatible_dependency(old: &CatalogPin, new: &CatalogPin) -> bool {
    old.name == new.name
        && old.kind == new.kind
        && old
            .source
            .catalog()
            .zip(new.source.catalog())
            .is_some_and(|(old, new)| old.publisher_fingerprint == new.publisher_fingerprint)
        && old
            .version
            .parse::<Version>()
            .ok()
            .zip(new.version.parse::<Version>().ok())
            .is_some_and(|(old, new)| new.major == old.major && new > old)
}

pub fn pack_in_use(users: Vec<Value>) -> RegistryError {
    RegistryError::Domain {
        code: "package_in_use".into(),
        message: "some packages leaving the install set are in use".into(),
        detail: Some(json!({"users":users})),
    }
}

pub fn used_by_digest(rows: &[Value]) -> String {
    let rows =
        entorhinal_catalog::jcs::to_string(&json!(rows)).expect("use rows are canonicalizable");
    sha256_hex(rows.as_bytes())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSelection {
    pins: Vec<InstallPin>,
    closure: Vec<Value>,
}

impl TryFrom<WireSelection> for InstallSelection {
    type Error = serde_json::Error;

    fn try_from(wire: WireSelection) -> Result<Self, Self::Error> {
        let mut selection = Self {
            pins: wire.pins,
            ..Self::default()
        };
        for mut value in wire.closure {
            let incarnation = value
                .as_object_mut()
                .and_then(|pin| pin.remove("incarnation"));
            let (pin, connect_ref) = decode_lock_pin(value)?;
            if let Some(incarnation) = incarnation {
                selection
                    .incarnations
                    .insert(pin.name.clone(), serde_json::from_value(incarnation)?);
            }
            if let Some(connect_ref) = connect_ref {
                selection.connect_refs.insert(pin.name.clone(), connect_ref);
            }
            selection.closure.push(pin);
        }
        Ok(selection)
    }
}

impl From<InstallSelection> for WireSelection {
    fn from(selection: InstallSelection) -> Self {
        let closure = selection
            .closure
            .iter()
            .map(|pin| {
                let mut value = selection.lock_pin(pin);
                if let Some(incarnation) = selection.incarnations.get(&pin.name) {
                    value["incarnation"] = json!(incarnation);
                }
                value
            })
            .collect();
        Self {
            pins: selection.pins,
            closure,
        }
    }
}

fn decode_lock_pin(mut value: Value) -> serde_json::Result<(CatalogPin, Option<String>)> {
    let connect_ref = value
        .as_object_mut()
        .and_then(|pin| pin.remove("connect_ref"))
        .map(serde_json::from_value)
        .transpose()?;
    Ok((serde_json::from_value(value)?, connect_ref))
}

fn invalid(message: &str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    )))
}

pub fn is_root_kind(kind: Kind, role: Option<MemoryRole>) -> bool {
    match kind {
        Kind::Theme => false,
        Kind::MemoryProfile => role == Some(MemoryRole::Project),
        _ => true,
    }
}

pub fn requires_cutover(pin: &InstallPin) -> bool {
    pin.kind != Kind::Theme
        && (!matches!(pin.kind, Kind::Role | Kind::Plugin | Kind::Ability)
            || pin.installed_by == InstalledBy::Default)
}

pub(crate) fn root_kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Role => "role",
        Kind::Plugin => "plugin",
        Kind::Ability => "ability",
        Kind::Persona => "persona",
        Kind::Skill => "skill",
        Kind::Flow => "flow",
        Kind::MemoryProfile => "memory-profile",
        Kind::Theme => "theme",
    }
}

impl InstallSelection {
    fn lock_pin(&self, pin: &CatalogPin) -> Value {
        let mut value = json!(pin);
        if let Some(connect_ref) = self.connect_refs.get(&pin.name) {
            value["connect_ref"] = json!(connect_ref);
        }
        value
    }

    fn carry_connect_refs(&mut self, before: &Self) {
        for pin in &self.closure {
            if let Some(connect_ref) = before.connect_refs.get(&pin.name).filter(|_| {
                before.closure.iter().any(|old| {
                    old.name == pin.name && old.version == pin.version && old.source == pin.source
                })
            }) {
                self.connect_refs
                    .entry(pin.name.clone())
                    .or_insert_with(|| connect_ref.clone());
            }
        }
    }

    pub fn incarnation(&self, name: &str) -> &str {
        self.incarnations
            .get(name)
            .map_or(LEGACY_INCARNATION, String::as_str)
    }

    pub fn incarnation_digest(&self) -> String {
        let mut pairs: Vec<_> = self
            .closure
            .iter()
            .map(|pin| (pin.name.as_str(), self.incarnation(&pin.name)))
            .collect();
        pairs.sort_unstable();
        sha256_hex(
            jcs::to_string(&json!(pairs)).expect("name and incarnation strings are valid JCS"),
        )
    }

    pub fn carry_incarnations(&mut self, before: &Self) {
        self.incarnations = self
            .closure
            .iter()
            .filter_map(|pin| {
                before
                    .incarnations
                    .get(&pin.name)
                    .map(|id| (pin.name.clone(), id.clone()))
            })
            .collect();
    }

    // Only writers check the byte limit. Older install selections must still
    // produce a digest and apply when the hub or the local journal replays them.
    pub(crate) fn validate_version_lengths(&self) -> rusqlite::Result<()> {
        if self
            .pins
            .iter()
            .map(|pin| &pin.version)
            .chain(self.closure.iter().map(|pin| &pin.version))
            .any(|version| version.len() > PACKAGE_VERSION_MAX_BYTES)
        {
            return Err(invalid("computer install package version exceeds 64 bytes"));
        }
        Ok(())
    }

    pub fn digest(&self) -> rusqlite::Result<String> {
        validate_pins(
            &self
                .pins
                .iter()
                .map(InstallPin::exact_pin)
                .collect::<Vec<_>>(),
        )?;
        validate_pins(&self.closure)?;
        if self.pins.windows(2).any(|p| p[0].name >= p[1].name)
            || self.closure.windows(2).any(|p| p[0].name >= p[1].name)
            || self
                .pins
                .iter()
                .any(|p| !self.closure.contains(&p.exact_pin()))
            || self.closure.iter().filter(|p| p.root).count() != self.pins.len()
            || self.pins.is_empty() != self.closure.is_empty()
            || self.pins.iter().any(|p| {
                !is_root_kind(p.kind, p.role)
                    || p.set_at_ms < 0
                    || p.card_id.as_ref().is_some_and(String::is_empty)
                    || (p.installed_by == InstalledBy::Default && p.card_id.is_some())
            })
        {
            return Err(invalid("invalid computer install pin"));
        }
        if self.incarnations.iter().any(|(name, id)| {
            id.is_empty()
                || self
                    .closure
                    .binary_search_by(|pin| pin.name.cmp(name))
                    .is_err()
        }) {
            return Err(invalid("invalid computer install incarnation"));
        }
        if self.connect_refs.iter().any(|(name, reference)| {
            reference.len() != 32
                || !reference
                    .bytes()
                    .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
                || self
                    .closure
                    .binary_search_by(|pin| pin.name.cmp(name))
                    .is_err()
        }) {
            return Err(invalid("invalid computer install connect_ref"));
        }
        let pins: Vec<_> = self
            .pins
            .iter()
            .map(|pin| {
                let mut value = serde_json::to_value(pin).expect("install pin serializes");
                let fields = value.as_object_mut().expect("install pin is an object");
                fields.remove("installed_by");
                fields.remove("card_id");
                value
            })
            .collect();
        Ok(sha256_hex(
            jcs::to_string(&json!({"pins":pins,"closure":self.closure}))
                .map_err(|_| invalid("invalid pin JCS"))?,
        ))
    }

    fn legacy_digest(&self) -> rusqlite::Result<String> {
        Ok(sha256_hex(
            jcs::to_string(&json!({"pins":self.pins,"closure":self.closure}))
                .map_err(|_| invalid("invalid pin JCS"))?,
        ))
    }
}

impl InstallPinSet {
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        if self.op != SET_OP {
            return Err(invalid("invalid computer install pin op"));
        }
        self.selection.digest()?;
        if let Some(history) = &self.default_install {
            history.restore(tx, &self.selection)?;
        }
        crate::catalog_auto_updates::clear_changed_provenance(tx, &self.selection)?;
        for audit in &self.automatic_audit {
            audit.restore(tx, &self.selection)?;
        }
        for tried in &self.automatic_tried {
            tried.restore(tx)?;
        }
        tx.execute("DELETE FROM catalog_install_pin", [])?;
        for p in &self.selection.pins {
            let d = p.source.catalog();
            let g = p.source.github();
            tx.execute(
                "INSERT INTO catalog_install_pin VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    p.name,
                    p.version,
                    root_kind_name(p.kind),
                    p.role.map(MemoryRole::as_str),
                    d.map(|d| &d.manifest_sha256),
                    d.map(|d| &d.archive_sha256),
                    d.map(|d| &d.publisher_fingerprint),
                    p.installed_by.as_str(),
                    p.card_id,
                    p.set_at_ms,
                    g.map(|_| "github"),
                    g.map(|g| &g.repository),
                    g.map(|g| &g.skill),
                    g.map(|g| &g.content_sha256),
                ],
            )?;
        }
        tx.execute("DELETE FROM catalog_install_lock", [])?;
        for p in &self.selection.closure {
            tx.execute(
                "INSERT INTO catalog_install_lock(name,pin,incarnation) VALUES(?1,?2,?3)",
                params![
                    p.name,
                    self.selection.lock_pin(p).to_string(),
                    self.selection.incarnation(&p.name)
                ],
            )?;
        }
        tx.execute("DELETE FROM catalog_use WHERE NOT EXISTS (SELECT 1 FROM catalog_install_lock WHERE name=package)", [])?;
        sync_kind_uses(tx)?;
        Ok(())
    }

    pub(crate) fn apply(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.restore(tx)?;
        approval::prune_missing_proof(tx)?;
        advance_marker(tx)
    }
}

fn sync_kind_uses(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO catalog_use(package,user_kind,user_id,owner,detach,incarnation)
         SELECT d.package,'kind',d.domain,'entorhinal','refuse',l.incarnation
         FROM catalog_kind_default d JOIN catalog_install_lock l ON l.name=d.package
         WHERE true ON CONFLICT(package,user_kind,user_id,owner) DO UPDATE SET incarnation=excluded.incarnation,detach=excluded.detach",
        [],
    )?;
    Ok(())
}

pub(crate) fn advance_marker(conn: &Connection) -> rusqlite::Result<()> {
    if let Some((digest, incarnation_digest)) = source_failure_at(conn)? {
        let current = read(conn)?;
        if current.digest()? != digest || current.incarnation_digest() != incarnation_digest {
            conn.execute("DELETE FROM catalog_install_source_failure", [])?;
        }
    }
    conn.execute(
        "UPDATE catalog_install_marker SET revision=revision+1 WHERE id=1",
        [],
    )?;
    Ok(())
}

fn source_failure_at(conn: &Connection) -> rusqlite::Result<Option<(String, String)>> {
    use rusqlite::OptionalExtension as _;
    conn.query_row(
        "SELECT pin_digest,incarnation_digest FROM catalog_install_source_failure WHERE slot=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

fn pending_error(conn: &Connection) -> rusqlite::Result<Option<String>> {
    if source_failure_at(conn)?.is_some() {
        return Ok(Some("source_hash_mismatch".into()));
    }
    conn.query_row(
        "SELECT error_code FROM catalog_install_marker WHERE id=1",
        [],
        |r| r.get(0),
    )
}

fn read_pins(conn: &Connection) -> rusqlite::Result<Vec<InstallPin>> {
    conn.prepare("SELECT name,version,kind,role,manifest_sha256,archive_sha256,publisher_fingerprint,installed_by,card_id,set_at_ms,source,repository,skill,content_sha256 FROM catalog_install_pin ORDER BY name")?
        .query_map([], |r| {
            let role: Option<String> = r.get(3)?;
            Ok(InstallPin {
                name: r.get(0)?, version: r.get(1)?,
                kind: serde_json::from_value(json!(r.get::<_, String>(2)?)).map_err(crate::shared_entry::decode_error)?,
                role: role.map(|role| MemoryRole::parse(&role).ok_or_else(|| invalid("invalid pin role"))).transpose()?,
                source: if r.get::<_, Option<String>>(10)?.is_some() {
                    PinSource::Github(GithubSource::new(r.get(11)?,r.get(12)?,r.get(13)?))
                } else {
                    PinSource::Catalog(CatalogDigests{manifest_sha256:r.get(4)?, archive_sha256:r.get(5)?, publisher_fingerprint:r.get(6)?})
                },
                installed_by: serde_json::from_value(json!(r.get::<_, String>(7)?)).map_err(crate::shared_entry::decode_error)?,
                card_id: r.get(8)?, set_at_ms: r.get(9)?,
            })
        })?.collect()
}

pub(crate) fn read(conn: &Connection) -> rusqlite::Result<InstallSelection> {
    let rows = conn
        .prepare("SELECT name,pin,incarnation FROM catalog_install_lock ORDER BY name")?
        .query_map([], |r| {
            let (pin, connect_ref) = serde_json::from_str(&r.get::<_, String>(1)?)
                .and_then(decode_lock_pin)
                .map_err(crate::shared_entry::decode_error)?;
            if pin.name != r.get::<_, String>(0)? {
                return Err(invalid("computer install lock row name disagrees with pin"));
            }
            Ok((pin, r.get::<_, String>(2)?, connect_ref))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let incarnations = rows
        .iter()
        .map(|(pin, id, _)| (pin.name.clone(), id.clone()))
        .collect();
    let connect_refs = rows
        .iter()
        .filter_map(|(pin, _, reference)| {
            reference
                .as_ref()
                .map(|reference| (pin.name.clone(), reference.clone()))
        })
        .collect();
    Ok(InstallSelection {
        pins: read_pins(conn)?,
        closure: rows.into_iter().map(|(pin, _, _)| pin).collect(),
        incarnations,
        connect_refs,
    })
}

impl RegistryStore {
    pub fn catalog_cached_install_request(
        &self,
        key: &str,
        digest: &str,
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let cached = self.read(|conn| {
            crate::mutations::cached(conn, SET_OP, Some(key))?
                .map(|reply| Ok((reply, saved_request_digest(conn, key)?)))
                .transpose()
        })?;
        match cached {
            Some((reply, saved)) if saved == digest => Ok(Some(reply)),
            Some(_) => Err(conflict()),
            None => Ok(None),
        }
    }

    pub fn catalog_install_revision(&self) -> Result<i64, RegistryError> {
        self.read(read_install_revision)
    }

    pub fn catalog_install_error(&self) -> Result<Option<String>, RegistryError> {
        self.read(pending_error)
    }

    pub fn catalog_record_source_failure(
        &self,
        digest: &str,
        incarnation: &str,
        detail: &Value,
    ) -> Result<bool, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let current = read(tx).map_err(store_error)?;
            if current.digest().map_err(store_error)? != digest || current.incarnation_digest() != incarnation {
                return Ok(false);
            }
            let changed = tx.execute("INSERT INTO catalog_install_source_failure VALUES(1,?1,?2,?3)
                ON CONFLICT(slot) DO UPDATE SET pin_digest=excluded.pin_digest,incarnation_digest=excluded.incarnation_digest,detail=excluded.detail
                WHERE pin_digest!=excluded.pin_digest OR incarnation_digest!=excluded.incarnation_digest",
                params![digest,incarnation,detail.to_string()]).map_err(store_error)? != 0;
            if changed { advance_marker(tx).map_err(store_error)?; }
            Ok(changed)
        })
    }

    pub fn catalog_set_install_error(
        &self,
        code: Option<&str>,
        evaluated_card: Option<&str>,
    ) -> Result<bool, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let ended = if code.is_some() && code != Some("plan_stale") {
                tx.execute("DELETE FROM catalog_install_pending_proof WHERE card_id=?1", [evaluated_card]).map_err(store_error)?
            } else {
                0
            };
            tx.execute("UPDATE catalog_install_marker SET revision=revision+1,error_code=?1 WHERE id=1 AND (error_code IS NOT ?1 OR ?2 != 0)", params![code, ended != 0])
                .map(|changed| changed != 0).map_err(store_error)
        })
    }

    pub fn catalog_install_confirmation_stamp(
        &self,
        closure: &[CatalogPin],
    ) -> Result<String, RegistryError> {
        self.read(|conn| confirmation_stamp(conn, closure))
    }

    pub fn catalog_computer_names(&self, boxes: Vec<String>) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            boxes
                .iter()
                .map(|id| {
                    Ok(crate::claim_cache::holder_name(conn, Some(id))?
                        .unwrap_or_else(|| id.clone()))
                })
                .collect()
        })
    }

    pub fn catalog_install_selection(&self) -> Result<InstallSelection, RegistryError> {
        self.read(read)
    }
}

pub(crate) fn read_install_revision(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT revision FROM catalog_install_marker WHERE id=1",
        [],
        |r| r.get(0),
    )
}

impl JournalWriter<'_> {
    pub fn catalog_set_install_pins(
        &self,
        req: InstallPinRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.catalog_set_install_pins_checked(req, None, now)
    }

    pub fn catalog_set_install_pins_checked(
        &self,
        req: InstallPinRequest,
        check: Option<InstallEditCheck<'_>>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.catalog_set_install_pins_approved(req, check, None, now)
    }

    pub fn catalog_set_install_pins_approved(
        &self,
        req: InstallPinRequest,
        check: Option<InstallEditCheck<'_>>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.catalog_set_install_pins_fenced(req, check, approval, now, None)
    }

    pub fn catalog_set_install_pins_fenced(
        &self,
        req: InstallPinRequest,
        check: Option<InstallEditCheck<'_>>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
        review: Option<crate::catalog_review_v2::LocalReviewFence<'_>>,
    ) -> Result<Vec<u8>, RegistryError> {
        self.set_install_pins(req, check, approval, now, review, InstallExtra::None)
    }

    pub fn catalog_set_install_pins_automatic(
        &self,
        req: InstallPinRequest,
        check: InstallEditCheck<'_>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
        automatic: &crate::catalog_auto_updates::AutomaticInstall,
    ) -> Result<Vec<u8>, RegistryError> {
        self.set_install_pins(
            req,
            Some(check),
            approval,
            now,
            None,
            InstallExtra::Automatic(automatic),
        )
    }

    pub fn catalog_add_default_install_pin(
        &self,
        req: InstallPinRequest,
        entry: entorhinal_catalog::defaults::InstallEntry,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        self.set_install_pins(req, None, None, now, None, InstallExtra::Default(entry))
    }

    fn set_install_pins(
        &self,
        req: InstallPinRequest,
        check: Option<InstallEditCheck<'_>>,
        approval: Option<&InstallApprovalWrite>,
        now: i64,
        review: Option<crate::catalog_review_v2::LocalReviewFence<'_>>,
        extra: InstallExtra<'_>,
    ) -> Result<Vec<u8>, RegistryError> {
        let (default, automatic) = match extra {
            InstallExtra::None => (None, None),
            InstallExtra::Default(entry) => (Some(entry), None),
            InstallExtra::Automatic(proof) => (None, Some(proof)),
        };
        self.mutation_checked(
            SET_OP,
            Some(&req.request_key),
            |tx| {
                if saved_request_digest(tx, &req.request_key)? != req.request_digest {
                    return Err(conflict());
                }
                Ok(())
            },
            |tx| {
                let review = review.map(|(review, clock)| (review, clock()));
                if let Some((review, now)) = review {
                    review.check(tx, now)?;
                }
                let old = read(tx)?;
                if let Some(entry) = &default {
                    if !crate::catalog_default_install::still_pending(tx, &old, entry)? {
                        return Ok(crate::mutations::Action {
                            seq: None,
                            changed: false,
                            value: json!({"pin_digest":old.digest()?}),
                            payload: json!({}),
                        });
                    }
                    if !old.allows_default_addition(&req.selection) {
                        return Err(stale_confirmation());
                    }
                }
                if let Some(check) = &check {
                    let users = crate::catalog_use::counted_uses(
                        tx,
                        &old.leaving(&req.selection),
                        check.membership,
                    )?;
                    if !users.is_empty() {
                        return Err(pack_in_use(users));
                    }
                    if let Some(expected) = check.used_by_digest {
                        let rows = crate::catalog_use::summarize_uses(
                            tx,
                            &old.changing(&req.selection),
                            check.membership,
                            0,
                        )?;
                        if rows.digest != expected {
                            return Err(stale_confirmation());
                        }
                    }
                }
                if old.digest()? != req.base_pin_digest
                    || old.incarnation_digest() != req.base_incarnation_digest
                    || confirmation_stamp(tx, &req.selection.closure)? != req.confirmation_stamp
                    || blocked_status(tx, &req.selection.closure)?.is_some()
                {
                    return Err(stale_confirmation());
                }
                if let Some(entry) = &default {
                    crate::catalog_default_install::require_available(tx, &req.selection, entry)?;
                }
                req.selection.validate_version_lengths()?;
                let pin_digest = req.selection.digest()?;
                let value = json!({"pin_digest":pin_digest});
                if old.pins == req.selection.pins && old.closure == req.selection.closure
                    && req.selection.connect_refs.iter().all(|(name, reference)| old.connect_refs.get(name) == Some(reference))
                {
                    if automatic.is_some() {
                        return Err(stale_confirmation());
                    }
                    if approval.is_some() || review.is_some() {
                        let generation: i64 = tx.query_row("SELECT COALESCE(MAX(seq),0) FROM registry_journal", [], |row| row.get(0))?;
                        let reply = json!({"result":{"pin_digest":pin_digest,"generation":generation,"noop":true}});
                        if let Some(approval) = approval {
                            approval.apply(tx, &pin_digest, &reply, now)?;
                        }
                        if let Some((review, at)) = review {
                            review.finish(tx, &reply["result"], at)?;
                        }
                    }
                    return Ok(crate::mutations::Action {
                        seq: None,
                        changed: false,
                        value,
                        payload: json!({}),
                    });
                }
                let mut selection = req.selection;
                let op_id = stamp_install(&mut selection, &old)?;
                let automatic_audit = automatic.map(|proof| proof.audit(tx, &old, &selection, now))
                    .transpose()?.unwrap_or_default();
                let automatic_tried = if automatic.is_none() {
                    crate::catalog_auto_updates::disengaged(tx, &old, &selection, now)?
                } else {
                    Vec::new()
                };
                let default_install = crate::catalog_default_install::History::new(
                    tx, &old, &selection, default,
                )?;
                let entry = InstallPinSet {
                    op: SET_OP.into(),
                    selection,
                    base_pin_digest: check.as_ref().map(|_| req.base_pin_digest),
                    edit: check.and_then(|check| check.edit),
                    default_install,
                    automatic_audit,
                    automatic_tried,
                };
                let payload =
                    json!({"entry":entry,"request_digest":req.request_digest,"op_id":op_id});
                let seq = crate::mutations::append(
                    tx,
                    SET_OP,
                    &payload,
                    "catalog",
                    Some(&req.request_key),
                    now,
                    self.principal,
                )?;
                entry.apply(tx)?;
                if let Some(approval) = approval {
                    approval.apply(tx, &pin_digest, &json!({"result":{"pin_digest":pin_digest,"generation":seq,"noop":false}}), now)?;
                }
                if let Some((review, at)) = review {
                    review.finish(tx, &json!({"pin_digest":pin_digest,"generation":seq}), at)?;
                }
                Ok(crate::mutations::Action {
                    seq: Some(seq),
                    changed: true,
                    value,
                    payload,
                })
            },
        )
    }
}

enum InstallExtra<'a> {
    None,
    Automatic(&'a crate::catalog_auto_updates::AutomaticInstall),
    Default(entorhinal_catalog::defaults::InstallEntry),
}

pub(crate) fn stamp_install(
    selection: &mut InstallSelection,
    old: &InstallSelection,
) -> rusqlite::Result<String> {
    let op_id = match crate::mutations::pending::entry_id() {
        Some(id) => id,
        None => {
            let mut random = [0; 16];
            getrandom::getrandom(&mut random)
                .map_err(|_| invalid("could not mint local install operation id"))?;
            random.iter().map(|byte| format!("{byte:02x}")).collect()
        }
    };
    selection.incarnations = selection
        .closure
        .iter()
        .map(|pin| {
            let id = old.incarnations.get(&pin.name).unwrap_or(&op_id);
            (pin.name.clone(), id.clone())
        })
        .collect();
    selection.carry_connect_refs(old);
    Ok(op_id)
}

pub(crate) fn stale_confirmation() -> RegistryError {
    RegistryError::Domain {
        code: "operator_approval_stale".into(),
        message: "computer install proposal changed before confirmation".into(),
        detail: None,
    }
}

pub(crate) fn require_unblocked_pins(
    conn: &Connection,
    pins: &[CatalogPin],
) -> Result<(), RegistryError> {
    if blocked_status(conn, pins)?.is_some() {
        return Err(stale_confirmation());
    }
    Ok(())
}

fn saved_request_digest(conn: &Connection, key: &str) -> rusqlite::Result<String> {
    conn.query_row("SELECT json_extract(payload_json,'$.request_digest') FROM registry_journal WHERE op=?1 AND request_key=?2", params![SET_OP,key], |r| r.get(0))
}

fn conflict() -> RegistryError {
    crate::mutations::domain(
        "request_key_conflict",
        "request_key already names a different computer install change",
    )
}

fn confirmation_stamp(conn: &Connection, closure: &[CatalogPin]) -> rusqlite::Result<String> {
    let statuses = crate::catalog_agent::status_snapshot(conn, closure)?;
    let registries = crate::catalog::read_registries(conn)?;
    let identities: Vec<_> = registries
        .iter()
        .map(|registry| (&registry.incarnation, registry))
        .collect();
    Ok(sha256_hex(json!([statuses, identities]).to_string()))
}

pub(crate) fn validate_snapshot_row(row: &crate::shared_entry::SharedRow) -> rusqlite::Result<()> {
    let _: InstallPin =
        serde_json::from_value(json!(row)).map_err(crate::shared_entry::decode_error)?;
    Ok(())
}

pub(crate) fn replay(tx: &Transaction<'_>, value: Value) -> rusqlite::Result<()> {
    let entry: InstallPinSet = serde_json::from_value(value.get("entry").cloned().unwrap_or(value))
        .map_err(crate::shared_entry::decode_error)?;
    entry.restore(tx)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstallGenerationFacts {
    pub pins: Vec<InstallPin>,
    pub dependency_of: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub requires: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub incarnations: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub connect_refs: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub skipped: BTreeMap<String, SkippedInstallPackage>,
    // Keep exact identities for skipped dependencies, which are absent from
    // both the applied closure and the list of roots.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_pins: Vec<CatalogPin>,
    /// Tokens that keep each active release in the local closure. A hold can
    /// exist without a skip, for example after a module was downgraded.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub held: BTreeMap<String, Vec<String>>,
    /// Capabilities of applicable named releases, so a module downgrade can
    /// invalidate an otherwise unchanged generation without fetching packs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named_capabilities: Option<BTreeMap<String, Vec<String>>>,
    // The marker distinguishes a recorded empty set from an older generation.
    // The IDs themselves live in catalog_install_ack.
    #[serde(default)]
    consumers_recorded: bool,
    #[serde(skip)]
    pub consumers: Option<BTreeSet<String>>,
    #[serde(skip)]
    pub incarnation_digest: Option<String>,
}

/// Why a selected package is left out of this computer's install generation.
/// Served as `reason` next to the package's version, plus `module` for
/// `module_off` and `tokens` for `capability_missing`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallSkipReason {
    /// No running module on this computer consumes the package's kind.
    NoConsumer,
    /// Every package that needs it is skipped here.
    DependentSkipped,
    /// A consumer's check said the package needs `module`, which is turned
    /// off on this computer.
    ModuleOff { module: String },
    /// Missing local tokens prevent the named release from applying, directly
    /// or because a package needs a different version to stay active.
    CapabilityMissing { tokens: Vec<String> },
}

impl InstallSkipReason {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NoConsumer => "no_consumer",
            Self::DependentSkipped => "dependent_skipped",
            Self::ModuleOff { .. } => "module_off",
            Self::CapabilityMissing { .. } => "capability_missing",
        }
    }

    /// The turned-off module named by a `module_off` skip.
    pub fn module(&self) -> Option<&str> {
        match self {
            Self::ModuleOff { module } => Some(module),
            Self::NoConsumer | Self::DependentSkipped | Self::CapabilityMissing { .. } => None,
        }
    }

    /// The capability tokens named by a `capability_missing` skip.
    pub fn tokens(&self) -> Option<&[String]> {
        match self {
            Self::CapabilityMissing { tokens } => Some(tokens),
            Self::NoConsumer | Self::DependentSkipped | Self::ModuleOff { .. } => None,
        }
    }
}

/// The reason as `catalog.install_status` and `catalog.installed` tell it, so
/// that both say the same about one package. Not the stored form below.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SkipReasonReply {
    reason: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens: Option<Vec<String>>,
}

impl From<&InstallSkipReason> for SkipReasonReply {
    fn from(reason: &InstallSkipReason) -> Self {
        Self {
            reason: reason.code(),
            module: reason.module().map(str::to_owned),
            tokens: reason.tokens().map(<[String]>::to_vec),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredSkip", into = "StoredSkip")]
pub struct SkippedInstallPackage {
    pub version: String,
    pub reason: InstallSkipReason,
}

/// How a skip is stored in a generation's facts. Builds from before
/// `module_off` know only the two stored reasons and ignore unknown members,
/// and they fail to read a generation with any other reason. So a
/// `module_off` skip is stored as `no_consumer` plus `module`, and a
/// `capability_missing` skip as `no_consumer` plus `tokens`: after a
/// rollback, an older build reads either as a package no consumer here uses.
#[derive(Serialize, Deserialize)]
struct StoredSkip {
    version: String,
    reason: StoredReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tokens: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredReason {
    NoConsumer,
    DependentSkipped,
}

impl From<StoredSkip> for SkippedInstallPackage {
    fn from(stored: StoredSkip) -> Self {
        let reason = match (stored.reason, stored.module, stored.tokens) {
            (StoredReason::NoConsumer, Some(module), _) => InstallSkipReason::ModuleOff { module },
            (StoredReason::NoConsumer, None, Some(tokens)) => {
                InstallSkipReason::CapabilityMissing { tokens }
            }
            (StoredReason::NoConsumer, None, None) => InstallSkipReason::NoConsumer,
            (StoredReason::DependentSkipped, _, _) => InstallSkipReason::DependentSkipped,
        };
        Self {
            version: stored.version,
            reason,
        }
    }
}

impl From<SkippedInstallPackage> for StoredSkip {
    fn from(skip: SkippedInstallPackage) -> Self {
        let (reason, module, tokens) = match skip.reason {
            InstallSkipReason::NoConsumer => (StoredReason::NoConsumer, None, None),
            InstallSkipReason::DependentSkipped => (StoredReason::DependentSkipped, None, None),
            InstallSkipReason::ModuleOff { module } => {
                (StoredReason::NoConsumer, Some(module), None)
            }
            InstallSkipReason::CapabilityMissing { tokens } => {
                (StoredReason::NoConsumer, None, Some(tokens))
            }
        };
        Self {
            version: skip.version,
            reason,
            module,
            tokens,
        }
    }
}

#[cfg(test)]
#[test]
fn local_skips_are_stored_in_a_shape_older_builds_read() {
    // The shape that builds from before module_off decode.
    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(rename_all = "snake_case")]
    enum OldReason {
        NoConsumer,
        DependentSkipped,
    }
    #[derive(Debug, Deserialize, PartialEq)]
    struct OldSkip {
        version: String,
        reason: OldReason,
    }
    let skip = |reason| SkippedInstallPackage {
        version: "1.0.0".into(),
        reason,
    };
    for (reason, stored, old) in [
        (
            InstallSkipReason::ModuleOff {
                module: "plexus".into(),
            },
            r#"{"version":"1.0.0","reason":"no_consumer","module":"plexus"}"#,
            OldReason::NoConsumer,
        ),
        (
            InstallSkipReason::CapabilityMissing {
                tokens: vec!["cap/basal.cron@1".into(), "cap/shell@1".into()],
            },
            r#"{"version":"1.0.0","reason":"no_consumer","tokens":["cap/basal.cron@1","cap/shell@1"]}"#,
            OldReason::NoConsumer,
        ),
        (
            InstallSkipReason::NoConsumer,
            r#"{"version":"1.0.0","reason":"no_consumer"}"#,
            OldReason::NoConsumer,
        ),
        (
            InstallSkipReason::DependentSkipped,
            r#"{"version":"1.0.0","reason":"dependent_skipped"}"#,
            OldReason::DependentSkipped,
        ),
    ] {
        assert_eq!(
            serde_json::to_string(&skip(reason.clone())).unwrap(),
            stored
        );
        assert_eq!(
            serde_json::from_str::<SkippedInstallPackage>(stored).unwrap(),
            skip(reason)
        );
        assert_eq!(
            serde_json::from_str::<OldSkip>(stored).unwrap(),
            OldSkip {
                version: "1.0.0".into(),
                reason: old,
            }
        );
    }
}

#[derive(Default)]
pub struct InstallGenerationGraph {
    pub dependency_of: BTreeMap<String, Vec<String>>,
    pub requires: BTreeMap<String, Vec<String>>,
    pub skipped: BTreeMap<String, SkippedInstallPackage>,
    pub held: BTreeMap<String, Vec<String>>,
    pub named_capabilities: Option<BTreeMap<String, Vec<String>>>,
    pub installed_consumers: Option<BTreeSet<String>>,
}

fn read_install_generation(conn: &Connection, id: &str) -> rusqlite::Result<CatalogGeneration> {
    conn.query_row(
        "SELECT 1 FROM catalog_generation WHERE generation_id=?1 AND target='install'",
        [id],
        |_| Ok(()),
    )?;
    read_generation(conn, id)
}

fn read_install_generations(
    conn: &Connection,
) -> rusqlite::Result<Vec<(CatalogGeneration, InstallGenerationFacts)>> {
    let rows = conn.prepare("SELECT generation_id,install_pins,incarnation_digest FROM catalog_generation WHERE target='install' AND state IN ('active','degraded','ready') ORDER BY created_at_ms,generation_id")?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(id, facts, incarnation_digest)| {
            let mut facts: InstallGenerationFacts =
                serde_json::from_str(&facts).map_err(crate::shared_entry::decode_error)?;
            facts.incarnation_digest = incarnation_digest;
            if facts.consumers_recorded {
                facts.consumers = Some(
                    conn.prepare_cached(
                        "SELECT module_id FROM catalog_install_ack WHERE generation_id=?1",
                    )?
                    .query_map([&id], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?,
                );
            }
            Ok((read_generation(conn, &id)?, facts))
        })
        .collect()
}

/// Hub sync state read in the same snapshot as the install set, so callers
/// serving the install set can tell whether it is complete yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstallSetHubState {
    pub log_state: String,
    pub hub_ready: bool,
    pub pending_join: bool,
    pub hub_enable_plan: bool,
    pub registry_empty: bool,
}

pub struct InstallGenerationSnapshot {
    pub generation: i64,
    pub generations: Vec<(CatalogGeneration, InstallGenerationFacts)>,
    pub selection: InstallSelection,
    pub error: Option<String>,
    pub default_errors: Vec<crate::catalog_default_install::Failure>,
    pub hub: InstallSetHubState,
}

impl InstallGenerationSnapshot {
    /// The failure `catalog.install_status` reports as `pending_error`.
    pub fn pending_error(&self) -> Option<crate::catalog_installed::PendingError> {
        reported_error(self.error.clone(), &self.default_errors)
    }
}

/// The one rule for this computer's reported install failure, shared by
/// `catalog.install_status` and `catalog.installed` so the two never disagree:
/// the install worker's last failure, or else the first default install that
/// could not be added.
fn reported_error(
    error: Option<String>,
    default_errors: &[crate::catalog_default_install::Failure],
) -> Option<crate::catalog_installed::PendingError> {
    use crate::catalog_installed::PendingError;
    error
        .map(PendingError::build)
        .or_else(|| default_errors.first().map(PendingError::signed_default))
}

/// The `pending_error` that `catalog.install_status` would report for the
/// same store state.
pub(crate) fn reported_pending_error(
    conn: &Connection,
    selection: &InstallSelection,
) -> rusqlite::Result<Option<crate::catalog_installed::PendingError>> {
    let error = pending_error(conn)?;
    let default_errors = crate::catalog_default_install::failures(conn, selection)?;
    Ok(reported_error(error, &default_errors))
}

/// Selected releases still waiting for approval in this computer's store.
pub fn install_set_waiting_trust(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let selection = read(conn)?;
    if selection.closure.is_empty() {
        return Ok(Vec::new());
    }
    let selected_digest = selection.digest()?;
    let selected_incarnation = selection.incarnation_digest();
    let generations = read_install_generations(conn)?;
    let current = generations
        .iter()
        .filter(|(generation, facts)| {
            generation.pin_digest == selected_digest
                && facts.incarnation_digest.as_deref() == Some(&selected_incarnation)
        })
        .max_by_key(|(generation, _)| generation.state == "ready");
    let mut waiting = Vec::new();
    for pin in &selection.closure {
        if !current.is_some_and(|(_, facts)| facts.skipped.contains_key(&pin.name))
            && approval::local_approval_needed(conn, pin, approval::selected_requires_root(pin))?
        {
            waiting.push(format!("{}@{}", pin.name, pin.version));
        }
    }
    Ok(waiting)
}

impl RegistryStore {
    pub fn catalog_install_generations(
        &self,
    ) -> Result<Vec<(CatalogGeneration, InstallGenerationFacts)>, RegistryError> {
        self.read(read_install_generations)
    }

    pub fn catalog_install_generation_snapshot(
        &self,
    ) -> Result<InstallGenerationSnapshot, RegistryError> {
        self.read(|conn| {
            let selection = read(conn)?;
            let hub = conn.query_row(
                "SELECT state, hub_ready != 0,
                        EXISTS(SELECT 1 FROM pending_join),
                        (enable_id IS NOT NULL AND hub_log_base IS NULL),
                        (NOT EXISTS(SELECT 1 FROM project)
                         AND NOT EXISTS(SELECT 1 FROM workspace)
                         AND NOT EXISTS(SELECT 1 FROM agent)
                         AND NOT EXISTS(SELECT 1 FROM catalog_install_lock))
                 FROM identity_log_state WHERE id=1",
                [],
                |row| {
                    Ok(InstallSetHubState {
                        log_state: row.get(0)?,
                        hub_ready: row.get(1)?,
                        pending_join: row.get(2)?,
                        hub_enable_plan: row.get(3)?,
                        registry_empty: row.get(4)?,
                    })
                },
            )?;
            Ok(InstallGenerationSnapshot {
                generation: self.generation_from_connection(conn)?,
                generations: read_install_generations(conn)?,
                default_errors: crate::catalog_default_install::failures(conn, &selection)?,
                selection,
                error: pending_error(conn)?,
                hub,
            })
        })
    }

    pub fn catalog_ready_install_generation(
        &self,
        generation: &str,
        expected: (&str, &str, Option<&str>),
        graph: InstallGenerationGraph,
        detail: &PreparedPlan,
        consumers: BTreeSet<String>,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let selection = read(tx).map_err(store_error)?;
            let (expected_digest, incarnation_digest, prefetched_card) = expected;
            let card_id = approval::pending_card(tx).map_err(store_error)?;
            if selection.digest().map_err(store_error)? != expected_digest
                || selection.incarnation_digest() != incarnation_digest
                || card_id.as_deref() != prefetched_card {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            let closure: Vec<_> = detail.packages.iter().map(|p| p.pin.clone()).collect();
            let mut expected: BTreeMap<_, _> = selection.closure.iter()
                .filter(|pin| !graph.skipped.contains_key(&pin.name) && !graph.held.contains_key(&pin.name))
                .map(|pin| (pin.name.as_str(), pin)).collect();
            // A hold can only copy the currently active pin, never a package
            // picked by a stale build against a superseded generation.
            let active = if graph.held.is_empty() {
                None
            } else {
                read_install_generations(tx).map_err(store_error)?.into_iter().rev()
                    .find(|(g, _)| matches!(g.state.as_str(), "active" | "degraded"))
            };
            for name in graph.held.keys() {
                let Some(pin) = active.as_ref().and_then(|(g, _)| g.closure.iter().find(|pin| &pin.name == name)) else {
                    return Err(CatalogWriteError::Refused("plan_stale"));
                };
                expected.insert(name, pin);
            }
            if !expected.into_values().eq(&closure) {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            if blocked_status(tx, &closure).map_err(store_error)?.is_some() {
                return Err(CatalogWriteError::Refused("activation_blocked"));
            }
            let mut facts = publisher_facts(&closure, Some(detail));
            let mut incarnations = selection.incarnations;
            if let Some((active, active_facts)) = active {
                facts.retain(|fact| !graph.held.contains_key(&fact.name));
                facts.extend(active.publisher_facts.into_iter().filter(|fact| graph.held.contains_key(&fact.name)));
                facts.sort_by(|a, b| a.name.cmp(&b.name));
                // Consumers use incarnation to distinguish a replacement from
                // the package whose state they already have.
                for name in graph.held.keys() {
                    if let Some(incarnation) = active_facts.incarnations.get(name) {
                        incarnations.insert(name.clone(), incarnation.clone());
                    } else {
                        incarnations.remove(name);
                    }
                }
            }
            let installed_by = if card_id.is_some() {
                let (name, version): (String, String) = tx.query_row("SELECT name,version FROM catalog_install_pending_proof", [], |r| Ok((r.get(0)?, r.get(1)?))).map_err(store_error)?;
                selection.pins.iter().find(|pin| pin.name == name && pin.version == version).map(|p| p.installed_by.as_str())
            } else {
                None
            };
            // The local closure contains only applied packages, but both digests
            // attest the full shared selection, including inapplicable packages.
            let skipped_pins = selection.closure.into_iter().filter(|pin| graph.skipped.contains_key(&pin.name)).collect();
            let install_facts = InstallGenerationFacts { pins: selection.pins, dependency_of: graph.dependency_of, requires: graph.requires, incarnations, connect_refs: selection.connect_refs, skipped: graph.skipped, skipped_pins, held: graph.held, named_capabilities: graph.named_capabilities, incarnation_digest: None, consumers_recorded: true, consumers: None };
            tx.execute("INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,publisher_facts,install_pins,installed_by,card_id,incarnation_digest) VALUES(?1,'install','approved',?2,?3,?4,?5,?6,?7,?8,?9)",
                params![generation,json!(closure).to_string(),expected_digest,now,json!(facts).to_string(),json!(install_facts).to_string(),installed_by,card_id,incarnation_digest]).map_err(store_error)?;
            // A consumer of a removed kind must also render and acknowledge the
            // replacement, even when it receives no packages in the new closure.
            // A module that is no longer an enabled consumer cannot acknowledge.
            let installed_consumers = graph.installed_consumers.map(|modules| json!(modules).to_string());
            tx.execute("INSERT INTO catalog_install_ack(generation_id,module_id,present)
                SELECT DISTINCT ?1,a.module_id,0 FROM catalog_install_ack a JOIN catalog_generation g USING(generation_id)
                WHERE g.target='install' AND g.state IN ('active','degraded','ready')
                  AND (a.present=1 OR (g.state='ready' AND a.acknowledged=0))
                  AND (?2 IS NULL OR a.module_id IN (SELECT value FROM json_each(?2)))", params![generation, installed_consumers]).map_err(store_error)?;
            for consumer in consumers {
                tx.execute("INSERT INTO catalog_install_ack(generation_id,module_id,present) VALUES(?1,?2,1) ON CONFLICT DO UPDATE SET present=1", params![generation,consumer]).map_err(store_error)?;
            }
            tx.execute("UPDATE catalog_generation SET state='superseded' WHERE target='install' AND state='ready'", []).map_err(store_error)?;
            let approved = read_install_generation(tx, generation).map_err(store_error)?;
            let ready = step_generation(tx, &approved, None, "ready", None, now)?;
            tx.execute("DELETE FROM catalog_install_source_failure", []).map_err(store_error)?;
            finish_install_activation(tx, ready, now)
        })
    }

    pub fn catalog_ack_install_generation(
        &self,
        id: &str,
        module: &str,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let generation = read_install_generation(tx, id).map_err(store_error)?;
            let ack = tx.execute("UPDATE catalog_install_ack SET acknowledged=1 WHERE generation_id=?1 AND module_id=?2 AND acknowledged=0", params![id,module]).map_err(store_error)?;
            if ack == 0 {
                let admitted = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_install_ack WHERE generation_id=?1 AND module_id=?2)",params![id,module],|row| row.get::<_,bool>(0)).map_err(store_error)?;
                if !admitted {
                    return Err(CatalogWriteError::Refused("caller_forbidden"));
                }
            }
            if matches!(generation.state.as_str(), "active" | "degraded") && ack == 0 {
                return Ok(generation);
            }
            if generation.state != "ready" {
                return Err(CatalogWriteError::Refused("invalid_transition"));
            }
            let selection = read(tx).map_err(store_error)?;
            let (incarnation_digest, facts): (Option<String>, String) = tx.query_row("SELECT incarnation_digest,install_pins FROM catalog_generation WHERE generation_id=?1", [id], |r| Ok((r.get(0)?, r.get(1)?))).map_err(store_error)?;
            let facts: InstallGenerationFacts = serde_json::from_str(&facts).map_err(crate::shared_entry::decode_error).map_err(store_error)?;
            if generation.pin_digest != selection.digest().map_err(store_error)?
                || incarnation_digest.as_deref() != Some(&selection.incarnation_digest())
                || facts.connect_refs != selection.connect_refs {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            let generation = finish_install_activation(tx, generation, now)?;
            // A partial acknowledgement changes the waiting list without
            // stepping the generation, so the generation trigger won't run.
            if ack != 0 && generation.state == "ready" {
                advance_marker(tx).map_err(store_error)?;
            }
            Ok(generation)
        })
    }
}

fn finish_install_activation(
    tx: &Transaction<'_>,
    generation: CatalogGeneration,
    now: i64,
) -> Result<CatalogGeneration, CatalogWriteError> {
    if blocked_status(tx, &generation.closure)
        .map_err(store_error)?
        .is_some()
    {
        return Err(CatalogWriteError::Refused("activation_blocked"));
    }
    let remaining: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_install_ack WHERE generation_id=?1 AND acknowledged=0)", [&generation.generation_id], |r| r.get(0)).map_err(store_error)?;
    if remaining {
        return Ok(generation);
    }
    let active = step_generation(tx, &generation, None, "active", None, now)?;
    approval::finish_activated_proof(tx, &active.generation_id).map_err(store_error)?;
    Ok(active)
}
