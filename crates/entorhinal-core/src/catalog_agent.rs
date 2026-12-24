//! Shared package identities and machine-local preparation/activation state.
use crate::catalog::{store_error, CatalogWriteError};
use crate::catalog_pin_source::{CatalogDigests, GithubSource, PinSource};
use crate::{JournalWriter, RegistryError, RegistryStore};
use entorhinal_catalog::{is_hex, jcs, names, record::MemoryRole, semver, sha256_hex, Kind};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Journal op that replaces one agent's whole pin set. Pins are shared agent
/// state, but this op is left out of both journal read feeds. `agent.changes`
/// is the agent-identity change feed that core's identity replica reads, and
/// that replica refuses ops it does not know. `journal_tail` is the project
/// history feed, and an agent's pins are not project history.
pub(crate) const PIN_OP: &str = "catalog.pin";
pub const APP_INSTALL: &str = "catalog.app_install";
pub const TRUST_PUBLISHER: &str = "catalog.trust_publisher";
pub const APP_PLAN_TTL_MS: i64 = 600_000;

pub fn app_install_plan_id(request_key: &str) -> String {
    format!(
        "app-install:{}",
        entorhinal_catalog::sha256_hex(request_key.as_bytes())
    )
}

pub fn app_trust_identity(
    agent: &str,
    request_key: &str,
    fingerprint: &str,
) -> crate::agent::consent::RequestIdentity {
    crate::agent::consent::RequestIdentity {
        agent_id: agent.into(),
        tool: format!("{TRUST_PUBLISHER}:{fingerprint}"),
        request_key: request_key.into(),
    }
}

/// Package identities and privileges authenticated before consumers inspect the
/// bytes and render consent text. Capabilities bound any new publisher permission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedPackage {
    #[serde(flatten)]
    pub pin: CatalogPin,
    pub trust: String,
    pub capabilities: Vec<String>,
    pub has_scripts: bool,
    pub root_certified: bool,
}
impl PreparedPackage {
    pub fn coverage(&self) -> crate::catalog_grants::CoveragePackage {
        crate::catalog_grants::CoveragePackage {
            name: self.pin.name.clone(),
            publisher_fingerprint: self
                .pin
                .source
                .catalog()
                .expect("catalog publisher coverage")
                .publisher_fingerprint
                .clone(),
            capabilities: self.capabilities.clone(),
            has_scripts: self.has_scripts,
            root_certified: self.root_certified,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckedFlow {
    pub name: String,
    pub version: String,
    pub flow: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredConnectionNeed", into = "StoredConnectionNeed")]
pub struct ConnectionNeed {
    pub provider: String,
    pub resource: Option<String>,
}

// Review and plan records stored provider-only needs as strings. Keep that
// encoding so pending reviews without resources can still be read by older builds.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum StoredConnectionNeed {
    Provider(String),
    Resource { provider: String, resource: String },
}

impl From<StoredConnectionNeed> for ConnectionNeed {
    fn from(need: StoredConnectionNeed) -> Self {
        let (provider, resource) = match need {
            StoredConnectionNeed::Provider(provider) => (provider, None),
            StoredConnectionNeed::Resource { provider, resource } => (provider, Some(resource)),
        };
        Self { provider, resource }
    }
}

impl From<ConnectionNeed> for StoredConnectionNeed {
    fn from(need: ConnectionNeed) -> Self {
        match need.resource {
            Some(resource) => Self::Resource {
                provider: need.provider,
                resource,
            },
            None => Self::Provider(need.provider),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerCheck {
    pub module_id: String,
    pub kinds: Vec<Kind>,
    pub card_section: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card_facts: Option<serde_json::Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picks: Option<CardPicks>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub needs: Vec<ConnectionNeed>,
    /// Structured data from a check that covered only this package.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_flow: Option<CheckedFlow>,
    /// Plain display name from the daemon's `catalog.list` entry, stored only
    /// when it differs from the module id. Labels fall back to the module id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

impl ConsumerCheck {
    pub fn flow_for(&self, subject: &CatalogPin) -> Option<&Value> {
        self.review_flow
            .as_ref()
            .filter(|flow| {
                subject.kind == Kind::Flow
                    && flow.name == subject.name
                    && flow.version == subject.version
            })
            .map(|flow| &flow.flow)
    }
}

/// Rule 2 names a module by its plain display name, never its inner id.
/// Consumers without a display name keep their module id label.
fn display_name(check: &ConsumerCheck) -> &str {
    check
        .display_name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(&check.module_id)
}

/// Text display rows for the install card.
pub fn catalog_facts(checks: &[ConsumerCheck]) -> Result<Value, RegistryError> {
    catalog_sections(checks, None, None)
}

fn catalog_sections(
    checks: &[ConsumerCheck],
    review_subject: Option<&CatalogPin>,
    persona: Option<&PersonaReview>,
) -> Result<Value, RegistryError> {
    if checks.iter().any(|c| c.card_section.trim().is_empty()) {
        return Err(crate::mutations::domain(
            "consumer_contract_violation",
            "consumer section must be nonblank",
        ));
    }
    let mut rows: Vec<_> = checks
        .iter()
        .map(|check| {
            let mut kinds: Vec<_> = check
                .kinds
                .iter()
                .map(|kind| match kind {
                    Kind::Skill => "Skills",
                    Kind::Persona => "Personas",
                    Kind::Role => "Roles",
                    Kind::Plugin => "Plugins",
                    Kind::Ability => "Abilities",
                    Kind::Flow => "Flows",
                    Kind::MemoryProfile => "Memory profiles",
                })
                .collect();
            kinds.sort_unstable();
            kinds.dedup();
            let mut row = json!({"label":format!("{} ({})", kinds.join(", "), display_name(check)), "value":check.card_section});
            if let Some(flow) = review_subject.and_then(|subject| check.flow_for(subject)) {
                row["flow"] = flow.clone();
            }
            if let Some(section) = persona.and_then(|p| p.flow_sections.get(&check.module_id)) {
                row["flows"] = json!(section.flows);
            }
            (check.module_id.as_str(), row)
        })
        .collect();
    if let Some(persona) = persona {
        for (module, section) in &persona.flow_sections {
            if !checks.iter().any(|check| check.module_id == *module) {
                // A check of only present flows has no install consent text.
                rows.push((
                    module,
                    json!({"label":section.label,"value":"","flows":section.flows}),
                ));
            }
        }
    }
    rows.sort_by(|a, b| a.0.cmp(b.0));
    Ok(Value::Array(rows.into_iter().map(|(_, row)| row).collect()))
}

pub fn github_card_facts(packages: &[PreparedPackage], update: Option<&Value>) -> Vec<Value> {
    packages
        .iter()
        .filter_map(|package| {
            let pin = &package.pin;
            let skill = pin.source.github()?;
            let short = |commit: &str| commit.chars().take(12).collect::<String>();
            let current = short(&pin.version);
            let commits = update
                .filter(|u| u["source"] == "github" && u["package"] == pin.name)
                .and_then(|u| u["from"].as_str())
                .map_or_else(
                    || format!("Commit: {current}"),
                    |from| format!("Commit: {} → {current}", short(from)),
                );
            Some(
                json!({"label":"GitHub skill (Fonsos and Projects)","value":format!(
            "{} — {}\n{commits}\nSHA-256: {}\nFrom GitHub. CortexKit doesn't check or revoke it.",
            skill.repository, skill.skill, skill.content_sha256)}),
            )
        })
        .collect()
}

mod card_picks;
pub use card_picks::{strip_minted_grant_fields, CardPicks};
mod generation_write;
pub use generation_write::CatalogGenerationWrite;
mod hire;
pub(crate) use hire::checked_hire_create_id;
pub(crate) use hire::V44_CATALOG_HIRE;
pub use hire::{
    hire_args_digest, CatalogHireInstall, CatalogHireOffer, CatalogHirePlacement,
    CatalogHireRequester, CatalogHireReviewInstall, CatalogHireSpec, HireAlready, HirePersona,
    HIRE_INSTALL, HIRE_PREPARE,
};
mod removal;
pub use removal::{removal_summary, CatalogRemovePreview, CatalogRemoveRequest, RemovedPackage};
mod review;
pub(crate) use review::{approve_saved_review, read_card as read_review_card, V43_CATALOG_REVIEW};
pub use review::{mint_connect_ref, review_expired, CatalogReview, CatalogReviewApproval};

/// Persona display data frozen with the saved review so replay does not read
/// package manifests, ask consumers again, or refresh installed statuses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonaReview {
    pub summary: String,
    pub packages: Vec<Value>,
    pub flow_sections: BTreeMap<String, PersonaFlowSection>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonaFlowSection {
    pub label: String,
    pub flows: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedPlan {
    pub packages: Vec<PreparedPackage>,
    pub moves: Value,
    pub checks: Vec<ConsumerCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_review: Option<PersonaReview>,
}

impl PreparedPlan {
    pub fn agent_install_requires_card(&self) -> bool {
        !self.card_modules().is_empty()
            || self
                .checks
                .iter()
                .any(|check| check.kinds.contains(&entorhinal_catalog::Kind::Flow))
    }

    pub fn card_modules(&self) -> BTreeSet<&str> {
        self.checks
            .iter()
            .filter(|check| {
                check.card_facts.is_some() || check.picks.is_some() || !check.needs.is_empty()
            })
            .map(|check| check.module_id.as_str())
            .collect()
    }
    pub fn picks(&self) -> Option<(&str, &CardPicks)> {
        self.checks.iter().find_map(|check| {
            check
                .picks
                .as_ref()
                .map(|picks| (check.module_id.as_str(), picks))
        })
    }
}

fn prepared(conn: &Connection, id: &str) -> rusqlite::Result<PreparedPlan> {
    decode(conn.query_row(
        "SELECT detail FROM catalog_prepared WHERE plan_id=?1",
        [id],
        |r| r.get(0),
    )?)
}

fn install_target(plan: &CatalogPlan, detail: &PreparedPlan) -> Value {
    let mut prepared = json!(detail);
    // The local check and review use the reference, not the install write.
    prepared
        .as_object_mut()
        .expect("prepared plan is an object")
        .remove("connect_ref");
    json!({"plan_id":plan.plan_id,"base_pin_digest":plan.base_pin_digest,"prepared":prepared})
}

pub(crate) const V12_CATALOG_AGENT: &str = r#"
CREATE TABLE catalog_pin_set(agent_id TEXT PRIMARY KEY REFERENCES agent(agent_id), pin_digest TEXT NOT NULL);
CREATE TABLE catalog_pin(agent_id TEXT NOT NULL REFERENCES catalog_pin_set(agent_id), name TEXT NOT NULL,
 version TEXT NOT NULL, kind TEXT NOT NULL, manifest_sha256 TEXT NOT NULL, archive_sha256 TEXT NOT NULL,
 publisher_fingerprint TEXT NOT NULL, root INTEGER NOT NULL CHECK(root IN (0,1)), range TEXT,
 PRIMARY KEY(agent_id,name), CHECK((root=1 AND range IS NOT NULL) OR (root=0 AND range IS NULL)));
CREATE TABLE catalog_plan(plan_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL,
 operation TEXT NOT NULL CHECK(operation IN ('install','upgrade')), spec TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','ready','failed')), closure TEXT, refusal TEXT,
  base_pin_digest TEXT NOT NULL, status_snapshot TEXT, created_at_ms INTEGER NOT NULL, ready_at_ms INTEGER);
CREATE TABLE catalog_prepared(plan_id TEXT PRIMARY KEY REFERENCES catalog_plan(plan_id), detail TEXT NOT NULL);
CREATE TABLE catalog_generation(generation_id TEXT PRIMARY KEY, agent_id TEXT NOT NULL,
 plan_id TEXT NOT NULL UNIQUE REFERENCES catalog_plan(plan_id),
 state TEXT NOT NULL CHECK(state IN ('installed','approved','ready','active','degraded','superseded')),
 closure TEXT NOT NULL, pin_digest TEXT NOT NULL, created_at_ms INTEGER NOT NULL, activated_at_ms INTEGER, error TEXT,
 publisher_facts TEXT NOT NULL DEFAULT '[]');
CREATE UNIQUE INDEX catalog_one_active ON catalog_generation(agent_id) WHERE state='active';
CREATE TABLE catalog_transition(entity TEXT NOT NULL, id TEXT NOT NULL, transition TEXT NOT NULL,
 args_digest TEXT NOT NULL, result TEXT NOT NULL, PRIMARY KEY(entity,id,transition));
"#;

pub(crate) const V40_CATALOG_CARD_PROOF: &str = r#"
ALTER TABLE catalog_generation ADD COLUMN installed_by TEXT
 CHECK(installed_by IN ('agent_request','grant','person'));
ALTER TABLE catalog_generation ADD COLUMN card_id TEXT
 CHECK(card_id IS NULL OR (installed_by IS NOT NULL AND installed_by IN ('agent_request','person')));
CREATE INDEX catalog_install_card_id ON consent_request(elicitation_id) WHERE tool='catalog_install';
"#;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPin {
    pub name: String,
    pub version: String,
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<MemoryRole>,
    #[serde(flatten)]
    pub source: PinSource,
    pub root: bool,
    pub range: Option<String>,
}

impl CatalogPin {
    pub fn github(
        reference: &entorhinal_catalog::github_skills::GithubSkillRef,
        root: bool,
    ) -> Self {
        Self {
            name: reference.skill.clone(),
            version: reference.commit.clone(),
            kind: Kind::Skill,
            role: None,
            source: PinSource::Github(
                GithubSource::from_ref(reference).expect("validated GitHub reference"),
            ),
            root,
            range: None,
        }
    }

    pub fn same_content(&self, other: &Self) -> bool {
        match (self.source.catalog(), other.source.catalog()) {
            (Some(a), Some(b)) => a.archive_sha256 == b.archive_sha256,
            _ => self.version == other.version && self.source == other.source,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CatalogKindSlotConflict {
    pub kind: Kind,
    pub held: String,
    pub requested: String,
}
/// An agent-role pin occupies the memory slot even when it arrived as a
/// dependency, or its manifest is unavailable locally. Role-less pins retain
/// the legacy root-only rule. Different versions of one name count once.
pub fn kind_slot_conflict(pins: &[CatalogPin], requested: &str) -> Option<CatalogKindSlotConflict> {
    for kind in [Kind::MemoryProfile, Kind::Persona] {
        let occupies = |pin: &CatalogPin| {
            pin.kind == kind
                && match pin.role {
                    Some(role) => role == MemoryRole::Agent,
                    None => pin.root,
                }
        };
        let requested_occupies_slot = pins
            .iter()
            .any(|pin| occupies(pin) && pin.name == requested);
        if requested_occupies_slot {
            if let Some(held) = pins
                .iter()
                .filter(|pin| occupies(pin) && pin.name != requested)
                .map(|pin| pin.name.as_str())
                .min()
            {
                return Some(CatalogKindSlotConflict {
                    kind,
                    held: held.into(),
                    requested: requested.into(),
                });
            }
        }

        let mut roots: Vec<_> = pins
            .iter()
            .filter(|pin| occupies(pin))
            .map(|pin| pin.name.as_str())
            .collect();
        roots.sort_unstable();
        roots.dedup();
        if roots.len() > 1 {
            if let Some(held) = roots.iter().copied().find(|name| *name != requested) {
                return Some(CatalogKindSlotConflict {
                    kind,
                    held: held.into(),
                    requested: if roots.contains(&requested) {
                        requested.into()
                    } else {
                        roots[1].into()
                    },
                });
            }
        }
    }
    None
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogPinSet {
    pub op: String,
    pub agent_id: String,
    pub pins: Vec<CatalogPin>,
    pub pin_digest: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinWriteRequest {
    pub agent_id: String,
    pub pins: Vec<CatalogPin>,
    pub request_key: Option<String>,
}

fn invalid(message: &str) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.to_owned(),
    )))
}

fn agent_plan_kind_supported(pin: &CatalogPin) -> bool {
    matches!(pin.kind, Kind::Skill | Kind::Flow | Kind::Persona)
}

/// Validate shared pins with one set of rules for local writes, remote apply,
/// replay and verification. Pins can describe any catalog package kind. The
/// agent install and app install plan paths check supported kinds separately.
pub fn validate_pins(pins: &[CatalogPin]) -> rusqlite::Result<()> {
    let mut seen = BTreeSet::new();
    for pin in pins {
        let valid = match &pin.source {
            PinSource::Catalog(digests) => {
                names::map_name(&pin.name).is_ok_and(|n| n.canonical == pin.name)
                    && pin.version.parse::<semver::Version>().is_ok()
                    && is_hex(&digests.manifest_sha256, 64)
                    && is_hex(&digests.archive_sha256, 64)
                    && is_hex(&digests.publisher_fingerprint, 64)
                    && (pin.role.is_none() || pin.kind == Kind::MemoryProfile)
                    && pin.root == pin.range.is_some()
                    && pin
                        .range
                        .as_ref()
                        .is_none_or(|r| r.parse::<semver::Range>().is_ok())
            }
            PinSource::Github(skill) => {
                pin.kind == Kind::Skill
                    && pin.role.is_none()
                    && pin.range.is_none()
                    && skill.valid(&pin.name, &pin.version)
            }
        };
        if !seen.insert(&pin.name) || !valid {
            return Err(invalid("invalid catalog pin set"));
        }
    }
    Ok(())
}
/// Lowercase SHA-256 of a JSON Canonicalization Scheme (JCS) array sorted by
/// name. Each object has exactly name, version, manifest_sha256, archive_sha256, publisher_fingerprint, root
/// (boolean), and range (string for roots, null otherwise). Agent id, kind, role and
/// machine-local generation ids are excluded so source and destination machines can
/// compare the same package/root identities when an agent moves between them.
pub fn pin_digest(pins: &[CatalogPin]) -> rusqlite::Result<String> {
    validate_pins(pins)?;
    let mut sorted: Vec<_> = pins.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    let rows: Vec<_> = sorted
        .into_iter()
        .map(|p| {
            let d = p
                .source
                .catalog()
                .ok_or_else(|| invalid("GitHub skills belong to the computer install set"))?;
            Ok(json!({
                "name":p.name,"version":p.version,"manifest_sha256":d.manifest_sha256,
                "archive_sha256":d.archive_sha256,"publisher_fingerprint":d.publisher_fingerprint,
                "root":p.root,"range":p.range
            }))
        })
        .collect::<rusqlite::Result<_>>()?;
    Ok(sha256_hex(
        &jcs::to_string(&json!(rows)).map_err(|_| invalid("invalid pin JCS"))?,
    ))
}
impl CatalogPinSet {
    pub fn validate(&self, conn: &Connection, require_live: bool) -> rusqlite::Result<()> {
        if self.op != PIN_OP || self.pin_digest != pin_digest(&self.pins)? {
            return Err(invalid("invalid catalog pin digest or op"));
        }
        let status: Option<String> =
            crate::agent::load_row(conn, &self.agent_id)?.map(|row| row.status);
        if status.is_none() || (require_live && status.as_deref() != Some("live")) {
            return Err(invalid("catalog pin Fonso is missing or not live"));
        }
        Ok(())
    }
    pub(crate) fn restore(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        self.validate(tx, true)?;
        tx.execute("INSERT INTO catalog_pin_set VALUES(?1,?2) ON CONFLICT(agent_id) DO UPDATE SET pin_digest=excluded.pin_digest", params![self.agent_id,self.pin_digest])?;
        tx.execute(
            "DELETE FROM catalog_pin WHERE agent_id=?1",
            [&self.agent_id],
        )?;
        for p in &self.pins {
            let d = p.source.catalog().expect("validated agent pin");
            tx.execute(
                "INSERT INTO catalog_pin(agent_id,name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,root,range,role) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                params![
                    self.agent_id,
                    p.name,
                    p.version,
                    serde_json::to_value(p.kind).unwrap().as_str().unwrap(),
                    d.manifest_sha256,
                    d.archive_sha256,
                    d.publisher_fingerprint,
                    p.root,
                    p.range,
                    p.role.map(MemoryRole::as_str)
                ],
            )?;
        }
        Ok(())
    }
}
pub(crate) fn read_pins(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<CatalogPin>> {
    conn.prepare("SELECT name,version,kind,manifest_sha256,archive_sha256,publisher_fingerprint,root,range,role FROM catalog_pin WHERE agent_id=?1 ORDER BY name")?
        .query_map([agent], |r| {
            let kind: String = r.get(2)?;
            let role: Option<String> = r.get(8)?;
            Ok(CatalogPin {name:r.get(0)?,version:r.get(1)?,kind:serde_json::from_value(json!(kind)).map_err(crate::shared_entry::decode_error)?,source:PinSource::Catalog(CatalogDigests{manifest_sha256:r.get(3)?,archive_sha256:r.get(4)?,publisher_fingerprint:r.get(5)?}),root:r.get(6)?,range:r.get(7)?,role:role.map(|role| MemoryRole::parse(&role).ok_or_else(|| invalid("invalid memory-profile role"))).transpose()?})
        })?.collect()
}
pub(crate) fn current_digest(conn: &Connection, agent: &str) -> rusqlite::Result<String> {
    pin_digest(&read_pins(conn, agent)?)
}
impl RegistryStore {
    pub fn catalog_pending_proposal(
        &self,
        agent: &str,
        prefix: &str,
    ) -> Result<
        Option<(
            crate::agent::consent::ConsentRequest,
            crate::agent::consent::ConsentWrite,
        )>,
        RegistryError,
    > {
        self.read(|conn| {
            use crate::agent::consent::{load_request, RequestIdentity};
            let row = conn
                .query_row(
                    "SELECT request_key,plan_json FROM consent_request
                 JOIN consent_write_plan USING(agent_id,tool,request_key)
                 WHERE agent_id=?1 AND tool='catalog_install' AND state='awaiting'
                   AND substr(request_key,1,length(?2))=?2 ORDER BY request_key DESC LIMIT 1",
                    params![agent, prefix],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?;
            let Some((request_key, plan)) = row else {
                return Ok(None);
            };
            let id = RequestIdentity {
                agent_id: agent.into(),
                tool: "catalog_install".into(),
                request_key,
            };
            load_request(conn, &id)?
                .map(|request| Ok((request, decode(plan)?)))
                .transpose()
        })
    }
    /// An archive may be inspected before any pin exists, but an existing
    /// identity must not disagree with the digest of its embedded manifest.
    pub fn catalog_manifest_mismatch(
        &self,
        archive: &str,
        manifest: &str,
    ) -> Result<bool, RegistryError> {
        self.read(|conn| {
            conn.query_row(
                "SELECT EXISTS (
                    SELECT 1 FROM catalog_install_pin WHERE archive_sha256=?1 AND manifest_sha256<>?2
                    UNION ALL SELECT 1 FROM catalog_install_lock
                        WHERE json_extract(pin,'$.archive_sha256')=?1 AND json_extract(pin,'$.manifest_sha256')<>?2
                    UNION ALL SELECT 1 FROM catalog_prepared, json_each(detail,'$.packages') AS p
                        WHERE json_extract(p.value,'$.archive_sha256')=?1 AND json_extract(p.value,'$.manifest_sha256')<>?2
                    UNION ALL SELECT 1 FROM project_pack WHERE legacy_archive_sha256=?1 AND legacy_manifest_sha256<>?2
                    UNION ALL SELECT 1 FROM project_pack AS p JOIN project_pack_resolution AS r
                        ON json_extract(r.pack_identity,'$.name')=p.name
                        AND json_extract(r.pack_identity,'$.version')=p.legacy_version
                        AND json_extract(r.pack_identity,'$.archive_sha256')=p.legacy_archive_sha256
                        AND json_extract(r.pack_identity,'$.manifest_sha256')=p.legacy_manifest_sha256
                        AND json_extract(r.pack_identity,'$.publisher_fingerprint')=p.legacy_publisher_fingerprint,
                        json_each(r.dependencies) AS d
                        WHERE json_extract(d.value,'$.identity.archive_sha256')=?1
                        AND json_extract(d.value,'$.identity.manifest_sha256')<>?2
                )",
                params![archive, manifest],
                |row| row.get(0),
            )
        })
    }

    /// Tombstones forbid serving either object unless another version bound to
    /// the same digest is still usable. Include prepared closures so consumers
    /// can read verified bytes before the install commits its pins.
    pub fn catalog_blob_tombstone(&self, digest: &str) -> Result<Option<Value>, RegistryError> {
        self.read(|conn| {
            let statuses = conn.prepare(
                "WITH bindings(name,version) AS (
                    SELECT name,json_extract(pin,'$.version') FROM catalog_install_lock
                    WHERE json_extract(pin,'$.manifest_sha256')=?1 OR json_extract(pin,'$.archive_sha256')=?1
                    UNION SELECT name,legacy_version FROM project_pack
                    WHERE legacy_manifest_sha256=?1 OR legacy_archive_sha256=?1
                    UNION SELECT json_extract(p.value,'$.name'),json_extract(p.value,'$.version')
                    FROM catalog_plan, json_each(catalog_plan.closure) p
                    WHERE json_extract(p.value,'$.manifest_sha256')=?1 OR json_extract(p.value,'$.archive_sha256')=?1
                    UNION SELECT json_extract(p.value,'$.name'),json_extract(p.value,'$.version')
                    FROM catalog_generation, json_each(catalog_generation.closure) p
                    WHERE json_extract(p.value,'$.manifest_sha256')=?1 OR json_extract(p.value,'$.archive_sha256')=?1
                    UNION SELECT name,version FROM catalog_status WHERE json_extract(canonical,'$.archive_sha256')=?1
                ) SELECT s.canonical FROM bindings b LEFT JOIN catalog_status s ON s.name=b.name AND s.version=b.version"
            )?.query_map([digest], |r| r.get::<_,Option<String>>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let mut tombstone = None;
            for text in statuses {
                let Some(text) = text else { return Ok(None) };
                let status: Value = decode(text)?;
                if status["state"] != "tombstoned" { return Ok(None) }
                tombstone = Some(status);
            }
            Ok(tombstone)
        })
    }
    pub fn catalog_pins(&self, agent: &str) -> Result<Vec<CatalogPin>, RegistryError> {
        self.read(|conn| read_pins(conn, agent))
    }
    pub fn catalog_pin_digest(&self, agent: &str) -> Result<String, RegistryError> {
        self.read(|conn| current_digest(conn, agent))
    }
}
impl JournalWriter<'_> {
    pub fn catalog_set_pins(
        &self,
        req: PinWriteRequest,
        now: i64,
    ) -> Result<Vec<u8>, RegistryError> {
        let mut req = req;
        req.pins.sort_by(|a, b| a.name.cmp(&b.name));
        self.mutation(PIN_OP, req.request_key.as_deref(), |tx| {
            write_pins(tx, &req, now, self.principal)
        })
    }
}

fn write_pins(
    tx: &Transaction<'_>,
    req: &PinWriteRequest,
    now: i64,
    principal: &str,
) -> Result<crate::mutations::Action, RegistryError> {
    let entry = CatalogPinSet {
        op: PIN_OP.into(),
        agent_id: req.agent_id.clone(),
        pin_digest: pin_digest(&req.pins)?,
        pins: req.pins.clone(),
    };
    entry.validate(tx, true)?;
    let old = read_pins(tx, &req.agent_id)?;
    if old == entry.pins && current_digest(tx, &req.agent_id)? == entry.pin_digest {
        return Ok(crate::mutations::Action {
            seq: None,
            changed: false,
            value: json!({"pin_digest":entry.pin_digest}),
            payload: json!({}),
        });
    }
    let payload = json!({"entry":entry});
    let seq = crate::mutations::append(
        tx,
        "catalog.pin",
        &payload,
        "catalog",
        req.request_key.as_deref(),
        now,
        principal,
    )?;
    entry.restore(tx)?;
    Ok(crate::mutations::Action {
        seq: Some(seq),
        changed: true,
        value: json!({"pin_digest":entry.pin_digest}),
        payload,
    })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSpec {
    pub package: String,
    pub range: String,
}

pub struct CatalogInstallCard {
    pub name: String,
    pub version: String,
    pub facts: serde_json::Map<String, Value>,
    pub settlement: Option<crate::agent::consent::RecordedSettlement>,
    pub picks: Option<(String, CardPicks)>,
    pub expires_at_ms: Option<i64>,
    hire: bool,
}

impl CatalogInstallCard {
    pub fn verify_picks<'a>(
        &self,
        picks: &CardPicks,
        answer: &'a crate::agent::consent::RecordedSettlement,
    ) -> Result<&'a Value, RegistryError> {
        if self.hire {
            // The hire ask is the approval. It did not take a separate presence check.
            picks.verify_recorded_selections(answer)
        } else {
            picks.verify(answer)
        }
    }
}

fn install_card(
    name: String,
    detail: PreparedPlan,
    settlement: Option<crate::agent::consent::RecordedSettlement>,
    expires_at_ms: Option<i64>,
) -> rusqlite::Result<CatalogInstallCard> {
    let version = detail
        .packages
        .iter()
        .find(|package| package.pin.name == name)
        .ok_or_else(|| invalid("catalog consent target is missing its requested package"))?
        .pin
        .version
        .clone();
    Ok(CatalogInstallCard {
        name,
        version,
        picks: detail
            .picks()
            .map(|(module, picks)| (module.into(), picks.clone())),
        facts: detail
            .checks
            .into_iter()
            .filter_map(|check| {
                check
                    .card_facts
                    .map(|facts| (check.module_id, Value::Object(facts)))
            })
            .collect(),
        settlement,
        expires_at_ms,
        hire: false,
    })
}

pub(crate) fn read_fleet_install_card(
    conn: &Connection,
    card_id: &str,
) -> rusqlite::Result<Option<CatalogInstallCard>> {
    let mut query = conn.prepare(
        "SELECT w.plan_json,r.settlement_json FROM consent_request r
         JOIN consent_write_plan w USING(agent_id,tool,request_key)
         WHERE r.tool='catalog_install' AND r.elicitation_id=?1
           AND json_type(w.plan_json,'$.target.package')='text' LIMIT 2",
    )?;
    let mut rows = query.query([card_id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let mut write: crate::agent::consent::ConsentWrite = decode(row.get::<_, String>(0)?)?;
    let settlement: Option<String> = row.get(1)?;
    if rows.next()?.is_some() {
        return Ok(None);
    }
    let name = write.target["package"]
        .as_str()
        .expect("query required a package name")
        .to_owned();
    let detail = serde_json::from_value(write.target["prepared"].take())
        .map_err(crate::shared_entry::decode_error)?;
    Ok(Some(install_card(
        name,
        detail,
        settlement.map(decode).transpose()?,
        None,
    )?))
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CatalogTarget {
    Agent(String),
    Tier(String),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogPlan {
    pub plan_id: String,
    pub agent_id: String,
    pub operation: String,
    pub spec: CatalogSpec,
    pub state: String,
    pub closure: Option<Vec<CatalogPin>>,
    pub refusal: Option<Value>,
    pub base_pin_digest: String,
    pub created_at_ms: i64,
    pub ready_at_ms: Option<i64>,
}
impl CatalogPlan {
    pub fn app_install_expired(&self, now: i64) -> bool {
        self.ready_at_ms
            .is_none_or(|ready| now.saturating_sub(ready) >= APP_PLAN_TTL_MS)
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CatalogGeneration {
    pub generation_id: String,
    pub agent_id: String,
    pub plan_id: String,
    /// `superseded` retains the old execution closure after a replacement becomes
    /// active, until consumers finish switching. It is never a catalog wire state.
    pub state: String,
    pub closure: Vec<CatalogPin>,
    pub pin_digest: String,
    pub created_at_ms: i64,
    pub activated_at_ms: Option<i64>,
    pub error: Option<Value>,
    /// Non-available or stale pin statuses read with the generation.
    /// The module serializes only their public notice fields and omits an empty list.
    #[serde(skip)]
    pub pinned_status: Vec<Value>,
    /// Publisher provenance recorded when this local generation was installed.
    /// It is intentionally local state and never part of shared pins.
    #[serde(default)]
    pub publisher_facts: Vec<CatalogPublisherFact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card_id: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPublisherFact {
    pub name: String,
    pub fingerprint: String,
    pub scope: String,
    pub first_party: bool,
}
fn decode<T: serde::de::DeserializeOwned>(s: String) -> rusqlite::Result<T> {
    serde_json::from_str(&s).map_err(crate::shared_entry::decode_error)
}
fn read_plan(conn: &Connection, id: &str) -> rusqlite::Result<CatalogPlan> {
    conn.query_row("SELECT plan_id,agent_id,operation,spec,state,closure,refusal,base_pin_digest,created_at_ms,ready_at_ms FROM catalog_plan WHERE plan_id=?1",[id],|r| Ok(CatalogPlan {
        plan_id:r.get(0)?,agent_id:r.get(1)?,operation:r.get(2)?,spec:decode(r.get(3)?)?,state:r.get(4)?,closure:r.get::<_,Option<String>>(5)?.map(decode).transpose()?,refusal:r.get::<_,Option<String>>(6)?.map(decode).transpose()?,base_pin_digest:r.get(7)?,created_at_ms:r.get(8)?,ready_at_ms:r.get(9)?
    }))
}
pub(crate) fn read_generation(conn: &Connection, id: &str) -> rusqlite::Result<CatalogGeneration> {
    let mut generation = conn.query_row("SELECT generation_id,COALESCE(agent_id,''),COALESCE(plan_id,''),state,closure,pin_digest,created_at_ms,activated_at_ms,error,publisher_facts,installed_by,card_id FROM catalog_generation WHERE generation_id=?1",[id],|r| Ok(CatalogGeneration {
        generation_id:r.get(0)?,agent_id:r.get(1)?,plan_id:r.get(2)?,state:r.get(3)?,closure:decode(r.get(4)?)?,pin_digest:r.get(5)?,created_at_ms:r.get(6)?,activated_at_ms:r.get(7)?,error:r.get::<_,Option<String>>(8)?.map(decode).transpose()?,pinned_status:Vec::new(),publisher_facts:decode(r.get(9)?)?,installed_by:r.get(10)?,card_id:r.get(11)?
    }))?;
    generation.pinned_status = pin_statuses(conn, &generation.closure)?;
    Ok(generation)
}
pub(crate) fn publisher_facts(
    pins: &[CatalogPin],
    prepared: Option<&PreparedPlan>,
) -> Vec<CatalogPublisherFact> {
    pins.iter()
        .filter_map(|pin| {
            let d = pin.source.catalog()?;
            let scope = pin
                .name
                .split_once('/')
                .map_or("", |(scope, _)| scope)
                .to_owned();
            let first_party =
                scope == "@cortexkit"
                    && prepared.is_some_and(|detail| {
                        detail.packages.iter().any(|package| {
                            package.pin.name == pin.name
                                && package.pin.source.catalog().is_some_and(|p| {
                                    p.publisher_fingerprint == d.publisher_fingerprint
                                })
                                && package.root_certified
                        })
                    });
            Some(CatalogPublisherFact {
                name: pin.name.clone(),
                fingerprint: d.publisher_fingerprint.clone(),
                scope,
                first_party,
            })
        })
        .collect()
}
fn live(conn: &Connection, agent: &str) -> Result<(), CatalogWriteError> {
    let status: Option<String> = crate::agent::load_row(conn, agent)
        .map_err(store_error)?
        .map(|row| row.status);
    if status.as_deref() != Some("live") {
        return Err(CatalogWriteError::Refused("gone"));
    }
    Ok(())
}
fn owner(agent: &str, caller: &str) -> Result<(), CatalogWriteError> {
    if agent.is_empty() || agent != caller {
        return Err(CatalogWriteError::Refused("caller_forbidden"));
    }
    Ok(())
}
fn transition<T: Serialize + serde::de::DeserializeOwned>(
    tx: &Transaction<'_>,
    entity: &str,
    id: &str,
    step: &str,
    args: Value,
    action: impl FnOnce() -> Result<T, CatalogWriteError>,
) -> Result<T, CatalogWriteError> {
    let digest = sha256_hex(
        &jcs::to_string(&args).map_err(|_| CatalogWriteError::Refused("invalid_request"))?,
    );
    let saved: Option<(String,String)> = tx.query_row("SELECT args_digest,result FROM catalog_transition WHERE entity=?1 AND id=?2 AND transition=?3",params![entity,id,step],|r| Ok((r.get(0)?,r.get(1)?))).optional().map_err(store_error)?;
    if let Some((old, result)) = saved {
        if old != digest {
            return Err(CatalogWriteError::Refused("request_key_conflict"));
        }
        return decode(result).map_err(store_error);
    }
    let result = action()?;
    tx.execute(
        "INSERT INTO catalog_transition VALUES(?1,?2,?3,?4,?5)",
        params![
            entity,
            id,
            step,
            digest,
            serde_json::to_string(&result).unwrap()
        ],
    )
    .map_err(store_error)?;
    Ok(result)
}
pub(crate) fn status_snapshot(conn: &Connection, pins: &[CatalogPin]) -> rusqlite::Result<Value> {
    let mut out = serde_json::Map::new();
    for pin in pins.iter().filter(|pin| pin.source.catalog().is_some()) {
        let row: Option<(i64, String)> = conn
            .query_row(
                "SELECT sequence,canonical FROM catalog_status WHERE name=?1 AND version=?2",
                params![pin.name, pin.version],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        out.insert(pin.name.clone(), json!(row));
    }
    Ok(Value::Object(out))
}
/// A publication time from the registry's signed status exempts a version only
/// when it is strictly earlier than the compromise cutoff. Unknown times block.
pub(crate) fn status_blocks(value: &Value) -> bool {
    match value["state"].as_str() {
        Some("tombstoned") => true,
        Some("revoked") => entorhinal_catalog::status::revoked_at(
            value["published_at"].as_str(),
            value["compromise_from"].as_str().unwrap_or(""),
        ),
        _ => false,
    }
}
pub(crate) fn pin_statuses(conn: &Connection, pins: &[CatalogPin]) -> rusqlite::Result<Vec<Value>> {
    let mut statuses = Vec::new();
    for pin in pins.iter().filter(|pin| pin.source.catalog().is_some()) {
        let identity = crate::project_pack::PackIdentity::from_pin(pin);
        if let Some(mut value) = crate::catalog_trust::effective_status(conn, &identity)? {
            if pin.kind == Kind::Flow {
                if let Some(since) =
                    crate::catalog_freshness::stale_since(conn, &pin.name, &pin.version)?
                {
                    value["stale_since_ms"] = json!(since);
                }
            }
            if value["state"] != "available" || value.get("stale_since_ms").is_some() {
                statuses.push(value);
            }
        }
    }
    Ok(statuses)
}
pub(crate) fn blocked_status(
    conn: &Connection,
    pins: &[CatalogPin],
) -> rusqlite::Result<Option<Value>> {
    Ok(pin_statuses(conn, pins)?.into_iter().find(status_blocks))
}
impl RegistryStore {
    pub fn catalog_pin_statuses(&self, pins: &[CatalogPin]) -> Result<Vec<Value>, RegistryError> {
        self.read(|conn| pin_statuses(conn, pins))
    }
    pub fn catalog_blocked_pin(&self, pins: &[CatalogPin]) -> Result<Option<Value>, RegistryError> {
        self.read(|conn| blocked_status(conn, pins))
    }
    pub fn catalog_pinned_scopes(&self) -> Result<Vec<String>, RegistryError> {
        self.read(|conn| {
            let names = conn
                .prepare(&format!("{} SELECT name FROM project_pack WHERE name IS NOT NULL UNION SELECT name FROM protected ORDER BY name", crate::catalog_freshness::PROTECTED))?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(names
                .into_iter()
                .filter_map(|n| names::map_name(&n).ok().map(|n| format!("@{}", n.scope)))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect())
        })
    }
    /// Return this machine's hourly registry poll phase, a millisecond offset within
    /// the hour. The first call saves `candidate` modulo one hour; later calls
    /// return the saved value. The phase is a machine-local value: unlike agent
    /// pins, it is never recorded in the identity journal or replicated to other
    /// machines.
    pub fn catalog_poll_offset(&self, candidate: u64) -> Result<u64, RegistryError> {
        self.catalog_transaction(|tx| {
            tx.execute_batch("CREATE TABLE IF NOT EXISTS catalog_poll_clock(id INTEGER PRIMARY KEY CHECK(id=1), offset_ms INTEGER NOT NULL CHECK(offset_ms>=0 AND offset_ms<3600000))").map_err(store_error)?;
            let offset = crate::sql_integer::to_i64(candidate % 3_600_000).map_err(store_error)?;
            tx.execute("INSERT OR IGNORE INTO catalog_poll_clock VALUES(1,?1)", [offset]).map_err(store_error)?;
            tx.query_row("SELECT offset_ms FROM catalog_poll_clock WHERE id=1", [], |r| crate::sql_integer::unsigned(r, 0)).map_err(store_error)
        }).map_err(registry_error)
    }
    pub fn catalog_save_prepared(
        &self,
        id: &str,
        caller: &str,
        detail: &PreparedPlan,
    ) -> Result<(), CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let plan = read_plan(tx, id).map_err(store_error)?;
            owner(&plan.agent_id, caller)?;
            if plan.state.as_str() != "pending" { return Err(CatalogWriteError::Refused("invalid_transition")); }
            tx.execute("INSERT INTO catalog_prepared VALUES(?1,?2) ON CONFLICT(plan_id) DO UPDATE SET detail=excluded.detail", params![id,serde_json::to_string(detail).unwrap()]).map_err(store_error)?;
            Ok(())
        })
    }
    pub fn catalog_prepared(
        &self,
        id: &str,
        caller: &str,
    ) -> Result<PreparedPlan, CatalogWriteError> {
        self.catalog_plan(id, caller)?;
        self.read(|conn| prepared(conn, id))
            .map_err(CatalogWriteError::Store)
    }
    pub fn catalog_install_target(
        &self,
        id: &str,
        caller: &str,
    ) -> Result<Value, CatalogWriteError> {
        self.catalog_install_target_checked(id, caller, true)
    }

    pub fn catalog_hire_install_target(
        &self,
        id: &str,
        caller: &str,
    ) -> Result<Value, CatalogWriteError> {
        self.catalog_install_target_checked(id, caller, false)
    }

    fn catalog_install_target_checked(
        &self,
        id: &str,
        caller: &str,
        check_status: bool,
    ) -> Result<Value, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let plan = installable_with_status(tx, id, caller, check_status)?;
            if plan.operation == "remove" {
                return Err(CatalogWriteError::Refused("operation_not_yet_supported"));
            }
            Ok(install_target(
                &plan,
                &prepared(tx, id).map_err(store_error)?,
            ))
        })
    }

    /// Replace the prepared plan for an app review after checking the registry
    /// and consumers again. The shown proof is stored separately so refreshing
    /// these inputs cannot change what an existing review id means.
    pub fn catalog_refresh_review_plan(
        &self,
        id: &str,
        caller: &str,
        base: &str,
        detail: &PreparedPlan,
        now: i64,
    ) -> Result<(), CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let plan = read_plan(tx, id).map_err(store_error)?;
            owner(&plan.agent_id, caller)?;
            live(tx, caller)?;
            if !id.starts_with("app-install:") || plan.state != "ready" || plan.operation != "install"
                || current_digest(tx, caller).map_err(store_error)? != base
            {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            let mut pins: Vec<_> = detail.packages.iter().map(|p| p.pin.clone()).collect();
            pins.sort_by(|a, b| a.name.cmp(&b.name));
            validate_pins(&pins).map_err(store_error)?;
            if blocked_status(tx, &pins).map_err(store_error)?.is_some() {
                return Err(CatalogWriteError::Refused("plan_stale"));
            }
            if pins.iter().any(|pin| !agent_plan_kind_supported(pin)) {
                return Err(CatalogWriteError::Refused("plan_failed"));
            }
            tx.execute("UPDATE catalog_plan SET closure=?2,ready_at_ms=?3,base_pin_digest=?4,status_snapshot=?5 WHERE plan_id=?1",
                params![id,json!(pins).to_string(),now,base,status_snapshot(tx,&pins).map_err(store_error)?.to_string()]).map_err(store_error)?;
            tx.execute("UPDATE catalog_prepared SET detail=?2 WHERE plan_id=?1", params![id,json!(detail).to_string()]).map_err(store_error)?;
            Ok(())
        })
    }

    pub fn catalog_app_trust_pins(
        &self,
        agent: &str,
        key: &str,
        fingerprint: &str,
        now: i64,
    ) -> Result<Vec<CatalogPin>, CatalogWriteError> {
        self.catalog_transaction(|tx| app_trust_pins(tx, agent, key, fingerprint, now))
    }

    /// Use the target saved before raising the card, not the current pins or
    /// mutable plan state. Consent rows and their answers stay on this machine.
    pub fn catalog_install_card(
        &self,
        card_id: &str,
    ) -> Result<Option<CatalogInstallCard>, RegistryError> {
        self.read(|conn| {
            if let Some(card) = read_fleet_install_card(conn, card_id)? {
                return Ok(Some(card));
            }
            let mut query = conn.prepare(
                "SELECT p.spec, w.plan_json, r.settlement_json
                 FROM consent_request r
                 JOIN consent_write_plan w USING(agent_id, tool, request_key)
                 JOIN catalog_plan p ON p.plan_id=r.request_key AND p.agent_id=r.agent_id
                 WHERE r.tool='catalog_install' AND r.elicitation_id=?1 LIMIT 2",
            )?;
            let mut rows = query.query([card_id])?;
            let Some(row) = rows.next()? else {
                return review::read_card(conn, card_id);
            };
            let spec: String = row.get(0)?;
            let write: String = row.get(1)?;
            let settlement: Option<String> = row.get(2)?;
            if rows.next()?.is_some() {
                return Ok(None);
            }
            let spec: CatalogSpec = decode(spec)?;
            let mut write: crate::agent::consent::ConsentWrite = decode(write)?;
            let detail: PreparedPlan = serde_json::from_value(write.target["prepared"].take())
                .map_err(crate::shared_entry::decode_error)?;
            Ok(Some(install_card(
                spec.package,
                detail,
                settlement.map(decode).transpose()?,
                None,
            )?))
        })
    }
    /// Omit superseded generations from protocol replies. Their closures remain
    /// stored locally until consumers finish switching to the replacement.
    pub fn catalog_agent_generations(
        &self,
        agent: &str,
    ) -> Result<Vec<CatalogGeneration>, RegistryError> {
        self.read(|conn| {
            let ids = conn.prepare("SELECT generation_id FROM catalog_generation WHERE agent_id=?1 AND state!='superseded' ORDER BY created_at_ms,generation_id")?.query_map([agent], |r| r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            ids.iter().map(|id| read_generation(conn,id)).collect()
        })
    }
    pub fn catalog_prefetch_error(
        &self,
        id: &str,
        caller: &str,
        error: Value,
    ) -> Result<(), CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let generation = read_generation(tx, id).map_err(store_error)?;
            owner(&generation.agent_id, caller)?;
            tx.execute("UPDATE catalog_generation SET error=?2 WHERE generation_id=?1 AND state IN ('approved','installed')", params![id,error.to_string()]).map_err(store_error)?;
            Ok(())
        })
    }
    pub fn catalog_plan(&self, id: &str, caller: &str) -> Result<CatalogPlan, CatalogWriteError> {
        let plan = self
            .read(|conn| read_plan(conn, id))
            .map_err(CatalogWriteError::Store)?;
        owner(&plan.agent_id, caller)?;
        Ok(plan)
    }
    pub fn catalog_generation(
        &self,
        id: &str,
        caller: &str,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        let generation = self
            .read(|conn| read_generation(conn, id))
            .map_err(CatalogWriteError::Store)?;
        owner(&generation.agent_id, caller)?;
        Ok(generation)
    }
    pub fn catalog_create_plan(
        &self,
        id: &str,
        caller: &str,
        target: CatalogTarget,
        operation: &str,
        spec: CatalogSpec,
        now: i64,
    ) -> Result<CatalogPlan, CatalogWriteError> {
        if !matches!(operation, "install" | "upgrade" | "remove") {
            return Err(CatalogWriteError::Refused("operation_not_yet_supported"));
        }
        let CatalogTarget::Agent(agent) = target else {
            return Err(CatalogWriteError::Refused("operation_not_yet_supported"));
        };
        owner(&agent, caller)?;
        if id.is_empty()
            || !names::map_name(&spec.package).is_ok_and(|n| n.canonical == spec.package)
            || spec.range.parse::<semver::Range>().is_err()
        {
            return Err(CatalogWriteError::Refused("invalid_request"));
        }
        self.catalog_transaction(|tx| transition(tx,"plan",id,"create",json!([agent,operation,spec]),|| {
            live(tx,&agent)?;
            let base = current_digest(tx,&agent).map_err(store_error)?;
            tx.execute("INSERT INTO catalog_plan VALUES(?1,?2,?3,?4,'pending',NULL,NULL,?5,NULL,?6,NULL)",params![id,agent,operation,serde_json::to_string(&spec).unwrap(),base,now]).map_err(store_error)?;
            read_plan(tx,id).map_err(store_error)
        }))
    }
    pub fn catalog_plan_ready(
        &self,
        id: &str,
        caller: &str,
        pins: Vec<CatalogPin>,
        now: i64,
    ) -> Result<CatalogPlan, CatalogWriteError> {
        let mut pins = pins;
        pins.sort_by(|a, b| a.name.cmp(&b.name));
        self.catalog_transaction(|tx| {
            let plan = read_plan(tx,id).map_err(store_error)?;
            owner(&plan.agent_id,caller)?;
            transition(tx,"plan",id,"ready",json!(pins),|| {
                live(tx,&plan.agent_id)?;
                if plan.state != "pending" { return Err(CatalogWriteError::Refused("invalid_transition")); }
                validate_pins(&pins).map_err(store_error)?;
                if let Some(pin) = pins.iter().find(|pin| !agent_plan_kind_supported(pin)) {
                    tx.execute("UPDATE catalog_plan SET state='failed',refusal=?1 WHERE plan_id=?2",params![json!({"code":"kind_not_yet_supported","package":pin.name}).to_string(),id]).map_err(store_error)?;
                } else {
                    if current_digest(tx,&plan.agent_id).map_err(store_error)? != plan.base_pin_digest { return Err(CatalogWriteError::Refused("plan_stale")); }
                    tx.execute("UPDATE catalog_plan SET state='ready',closure=?1,ready_at_ms=?2,status_snapshot=?3 WHERE plan_id=?4",params![serde_json::to_string(&pins).unwrap(),now,status_snapshot(tx,&pins).map_err(store_error)?.to_string(),id]).map_err(store_error)?;
                }
                read_plan(tx,id).map_err(store_error)
            })
        })
    }
    pub fn catalog_plan_failed(
        &self,
        id: &str,
        caller: &str,
        refusal: Value,
    ) -> Result<CatalogPlan, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let plan = read_plan(tx, id).map_err(store_error)?;
            owner(&plan.agent_id, caller)?;
            transition(tx, "plan", id, "failed", refusal.clone(), || {
                if plan.state != "pending" {
                    return Err(CatalogWriteError::Refused("invalid_transition"));
                }
                tx.execute(
                    "UPDATE catalog_plan SET state='failed',refusal=?1 WHERE plan_id=?2",
                    params![refusal.to_string(), id],
                )
                .map_err(store_error)?;
                read_plan(tx, id).map_err(store_error)
            })
        })
    }
    /// Approval creates execution state only on this machine. Shared pins must use
    /// JournalWriter::catalog_set_pins and the module's log-append coordinator,
    /// so other machines receive the same pin set; this local transaction cannot do that.
    pub fn catalog_approve_plan(
        &self,
        plan_id: &str,
        caller: &str,
        generation_id: &str,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let plan = read_plan(tx,plan_id).map_err(store_error)?;
            owner(&plan.agent_id,caller)?;
            transition(tx,"generation",generation_id,"approve",json!([plan_id,caller]),|| {
                live(tx,&plan.agent_id)?;
                if plan.state != "ready" { return Err(CatalogWriteError::Refused("invalid_transition")); }
                let pins = plan.closure.as_ref().ok_or(CatalogWriteError::Refused("invalid_transition"))?;
                let saved: String = tx.query_row("SELECT status_snapshot FROM catalog_plan WHERE plan_id=?1",[plan_id],|r|r.get(0)).map_err(store_error)?;
                if current_digest(tx,&plan.agent_id).map_err(store_error)? != plan.base_pin_digest || decode::<Value>(saved).map_err(store_error)? != status_snapshot(tx,pins).map_err(store_error)? {
                    return Err(CatalogWriteError::Refused("plan_stale"));
                }
                let existing: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM catalog_generation WHERE plan_id=?1)",[plan_id],|r|r.get(0)).map_err(store_error)?;
                if existing || generation_id.is_empty() { return Err(CatalogWriteError::Refused("request_key_conflict")); }
                let detail = tx
                    .query_row(
                        "SELECT detail FROM catalog_prepared WHERE plan_id=?1",
                        [plan_id],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                    .map_err(store_error)?
                    .map(decode::<PreparedPlan>)
                    .transpose()
                    .map_err(store_error)?;
                let facts = publisher_facts(pins, detail.as_ref());
                tx.execute("INSERT INTO catalog_generation(generation_id,agent_id,plan_id,state,closure,pin_digest,created_at_ms,activated_at_ms,error,publisher_facts) VALUES(?1,?2,?3,'approved',?4,?5,?6,NULL,NULL,?7)",params![generation_id,plan.agent_id,plan_id,serde_json::to_string(pins).unwrap(),pin_digest(pins).map_err(store_error)?,now,serde_json::to_string(&facts).unwrap()]).map_err(store_error)?;
                read_generation(tx,generation_id).map_err(store_error)
            })
        })
    }
    pub fn catalog_generation_ready(
        &self,
        id: &str,
        caller: &str,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_generation_step(id, caller, "ready", None, 0)
    }
    /// When a cross-machine agent move is aborted, delete the generation this
    /// receiving machine prepared for the moved agent, so it can never be activated.
    /// Only a generation still approved, installed or ready is deleted. Shared
    /// pins and locally granted publisher permissions are untouched.
    pub fn catalog_discard_move_generation(
        &self,
        cut: &str,
        agent: &str,
    ) -> Result<(), CatalogWriteError> {
        let generation = format!("generation:move:{cut}");
        self.catalog_transaction(|tx| {
            tx.execute("DELETE FROM catalog_generation WHERE generation_id=?1 AND agent_id=?2 AND state IN ('approved','installed','ready')", params![generation,agent]).map_err(store_error)?;
            Ok(())
        })
    }
    pub fn catalog_activate_generation(
        &self,
        id: &str,
        caller: &str,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_generation_step(id, caller, "active", None, now)
    }
    pub fn catalog_degrade_generation(
        &self,
        id: &str,
        caller: &str,
        error: Value,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_generation_step(id, caller, "degraded", Some(error), 0)
    }
    fn catalog_generation_step(
        &self,
        id: &str,
        caller: &str,
        step: &str,
        error: Option<Value>,
        now: i64,
    ) -> Result<CatalogGeneration, CatalogWriteError> {
        self.catalog_transaction(|tx| {
            let generation = read_generation(tx, id).map_err(store_error)?;
            owner(&generation.agent_id, caller)?;
            if step == "active"
                && blocked_status(tx, &generation.closure)
                    .map_err(store_error)?
                    .is_some()
            {
                return Err(CatalogWriteError::Refused("activation_blocked"));
            }
            transition(tx, "generation", id, step, json!(error), || {
                live(tx, &generation.agent_id)?;
                step_generation(
                    tx,
                    &generation,
                    Some(&generation.agent_id),
                    step,
                    error,
                    now,
                )
            })
        })
    }
}

pub(crate) fn step_generation(
    tx: &Transaction<'_>,
    generation: &CatalogGeneration,
    agent: Option<&str>,
    step: &str,
    error: Option<Value>,
    now: i64,
) -> Result<CatalogGeneration, CatalogWriteError> {
    let allowed = match step {
        "ready" => matches!(generation.state.as_str(), "approved" | "installed"),
        "active" => generation.state == "ready",
        "degraded" => generation.state == "active",
        _ => false,
    };
    if !allowed {
        return Err(CatalogWriteError::Refused("invalid_transition"));
    }
    if step == "active" {
        // Keep the old closure so consumers can finish switching away from it.
        let target = if agent.is_some() { "agent" } else { "install" };
        tx.execute("UPDATE catalog_generation SET state='superseded' WHERE target=?1 AND agent_id IS ?2 AND state IN ('active','degraded')", params![target, agent]).map_err(store_error)?;
    }
    tx.execute("UPDATE catalog_generation SET state=?1,error=?2,activated_at_ms=CASE WHEN ?1='active' THEN ?3 ELSE activated_at_ms END WHERE generation_id=?4",params![step,error.map(|e|e.to_string()),now,generation.generation_id]).map_err(store_error)?;
    read_generation(tx, &generation.generation_id).map_err(store_error)
}

fn installable(
    conn: &Connection,
    id: &str,
    caller: &str,
) -> Result<CatalogPlan, CatalogWriteError> {
    installable_with_status(conn, id, caller, true)
}

fn installable_with_status(
    conn: &Connection,
    id: &str,
    caller: &str,
    check_status: bool,
) -> Result<CatalogPlan, CatalogWriteError> {
    let plan = read_plan(conn, id).map_err(store_error)?;
    owner(&plan.agent_id, caller)?;
    live(conn, caller)?;
    match plan.state.as_str() {
        "pending" => return Err(CatalogWriteError::Refused("plan_not_ready")),
        "failed" => return Err(CatalogWriteError::Refused("plan_failed")),
        "ready" => (),
        _ => return Err(CatalogWriteError::Refused("invalid_transition")),
    }
    let saved: String = conn
        .query_row(
            "SELECT status_snapshot FROM catalog_plan WHERE plan_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(store_error)?;
    if current_digest(conn, caller).map_err(store_error)? != plan.base_pin_digest
        || check_status
            && decode::<Value>(saved).map_err(store_error)?
                != status_snapshot(conn, plan.closure.as_deref().unwrap_or_default())
                    .map_err(store_error)?
    {
        return Err(CatalogWriteError::Refused("plan_stale"));
    }
    Ok(plan)
}

pub(crate) fn app_trust_pins(
    conn: &Connection,
    agent: &str,
    key: &str,
    fingerprint: &str,
    now: i64,
) -> Result<Vec<CatalogPin>, CatalogWriteError> {
    let identity = app_trust_identity(agent, key, fingerprint);
    if crate::agent::consent::load_request(conn, &identity)
        .map_err(store_error)?
        .is_none()
    {
        return Err(CatalogWriteError::Refused("manifest_unavailable"));
    }
    let id = app_install_plan_id(key);
    let plan = installable(conn, &id, agent)?;
    if plan.app_install_expired(now) {
        return Err(CatalogWriteError::Refused("plan_stale"));
    }
    let pins = plan.closure.unwrap_or_default();
    if crate::catalog_grants::authorization_operation(
        &plan.operation,
        &read_pins(conn, agent).map_err(store_error)?,
        &pins,
    ) != crate::catalog_grants::Operation::Install
    {
        return Err(CatalogWriteError::Refused("operation_not_yet_supported"));
    }
    Ok(pins
        .into_iter()
        .filter(|pin| {
            pin.source
                .catalog()
                .is_some_and(|p| p.publisher_fingerprint == fingerprint)
        })
        .collect())
}
fn registry_error(error: CatalogWriteError) -> RegistryError {
    match error {
        CatalogWriteError::Store(e) => e,
        CatalogWriteError::Refused(code) => crate::mutations::domain(code, code),
    }
}
impl JournalWriter<'_> {
    /// Pin replacement, generation, publisher permissions and consent receipt
    /// commit together. If identity sharing is enabled, the module confirms the
    /// shared log append before allowing this transaction to commit.
    pub fn catalog_install(&self, plan_id: &str, now: i64) -> Result<Vec<u8>, RegistryError> {
        let commit = self.consent.as_ref().ok_or_else(|| {
            crate::mutations::domain("caller_forbidden", "catalog install requires authorization")
        })?;
        let caller = &commit.request.identity.agent_id;
        self.mutation(PIN_OP, None, |tx| {
            // A plan may have been prepared before another install claimed the
            // same kind slot. Check current pins and the proposed closure before
            // the ordinary stale-plan refusal so the conflict remains explicit.
            let candidate = read_plan(tx, plan_id)
                .map_err(store_error)
                .map_err(registry_error)?;
            owner(&candidate.agent_id, caller).map_err(registry_error)?;
            if candidate.operation == "remove" {
                return Err(crate::mutations::domain(
                    "operation_not_yet_supported",
                    "removal requires Direct operator approval",
                ));
            }
            live(tx, caller).map_err(registry_error)?;
            if candidate.state == "ready" {
                let mut proposed = candidate.closure.clone().unwrap_or_default();
                proposed.extend(read_pins(tx, caller)?);
                if let Some((pin, role)) = proposed.iter().find_map(|pin| {
                    pin.role.filter(|role| pin.root && *role != MemoryRole::Agent).map(|role| (pin, role))
                }) {
                    return Err(RegistryError::Domain {
                        code: "role_mismatch".into(),
                        message: "A Fonso root requires a memory profile for a Fonso.".into(),
                        detail: Some(json!({"package": pin.name, "role": role, "expected": MemoryRole::Agent})),
                    });
                }
                if let Some(conflict) = kind_slot_conflict(&proposed, &candidate.spec.package) {
                    return Err(RegistryError::Domain {
                        code: "kind_slot_taken".into(),
                        message: "A profile or persona swap isn't available yet.".into(),
                        detail: Some(serde_json::to_value(conflict).unwrap()),
                    });
                }
            }
            let hire = commit.request.identity.tool == hire::HIRE_INSTALL;
            // A hire checked its catalog status before writing the identity.
            // Resuming its fixed closure must not strand that identity.
            let plan = installable_with_status(tx, plan_id, caller, !hire).map_err(registry_error)?;
            let detail = prepared(tx, plan_id)?;
            let expected = install_target(&plan, &detail);
            let app = commit.request.identity.tool == APP_INSTALL;
            let action = if app { APP_INSTALL } else if hire { hire::HIRE_INSTALL } else { "catalog_install" };
            if commit.action != action
                || commit.target["target"] != expected {
                return Err(crate::mutations::domain(
                    "plan_stale",
                    "approved closure changed",
                ));
            }
            let packages: Vec<_> = detail
                .packages
                .iter()
                .map(PreparedPackage::coverage)
                .collect();
            let operation = crate::catalog_grants::authorization_operation(
                &plan.operation,
                &read_pins(tx, caller)?,
                plan.closure.as_deref().unwrap_or_default(),
            );
            let mut review_approval = None;
            let (always, installed_by, card_id) = match &commit.authorization {
                crate::agent::consent::Authorization::Operator if hire => {
                    let install: CatalogHireInstall = serde_json::from_value(commit.target["hire"].clone())
                        .map_err(|_| crate::mutations::domain("plan_stale", "hire approval is missing"))?;
                    let active = crate::agent::consent::load_request(tx, &commit.request.identity)?
                        .and_then(|row| row.elicitation_id)
                        .ok_or_else(|| crate::mutations::domain("plan_stale", "checked hire is missing"))?;
                    if plan_id != CatalogHireInstall::plan_id(&commit.request.identity.request_key) {
                        return Err(crate::mutations::domain("plan_stale", "checked hire plan changed"));
                    }
                    review_approval = Some(review::prepare_approved_review(tx, &commit.request.identity, &active, &plan.spec.package, &detail, install.approval(), now)?);
                    match install.ask_id()? {
                        Some(id) => (false, "hire", Some(id.to_owned())),
                        None => (false, "person", Some(active)),
                    }
                }
                crate::agent::consent::Authorization::Operator if app => {
                    if operation != crate::catalog_grants::Operation::Install
                        || app_install_plan_id(&commit.request.identity.request_key) != plan_id
                        || crate::catalog_grants::app_untrusted_package(
                            &detail.packages, &crate::catalog_grants::read_grants(tx)?, caller, &plan.spec.package,
                        ).is_some()
                    {
                        return Err(crate::mutations::domain("plan_stale", "app install prerequisites changed"));
                    }
                    let active = crate::agent::consent::load_request(tx, &commit.request.identity)?
                        .and_then(|row| row.elicitation_id);
                    if let Some(id) = &active {
                        let approval: CatalogReviewApproval = serde_json::from_value(commit.target["review"].clone())
                            .map_err(|_| crate::mutations::domain("plan_stale", "review approval is missing"))?;
                        review_approval = Some(review::prepare_approved_review(tx, &commit.request.identity, id, &plan.spec.package, &detail, approval, now)?);
                    } else if plan.app_install_expired(now) || !detail.card_modules().is_empty()
                        || commit.target.get("review").is_some()
                    {
                        return Err(crate::mutations::domain("plan_stale", "app install prerequisites changed"));
                    }
                    (false, "person", active)
                }
                crate::agent::consent::Authorization::Card { id, answer } if !app && !hire => {
                    let saved = crate::agent::consent::load_request(tx, &commit.request.identity)?;
                    let settlement = saved.and_then(|r| r.settlement).filter(|s| {
                        s.elicitation_id == *id
                            && s.state.as_ref() == "answered"
                            && s.choice.as_ref() == Some(answer)
                    });
                    let Some(settlement) = settlement else {
                        return Err(crate::mutations::domain(
                            "consent_lost",
                            "approval was not recorded",
                        ));
                    };
                    if let Some((_, picks)) = detail.picks() {
                        picks.verify(&settlement)?;
                    }
                    let always = match answer.as_str() {
                        "approve_once" => false,
                        "approve_always_publisher"
                            if operation == crate::catalog_grants::Operation::Install
                                && detail.packages.iter().all(|p| !p.root_certified) =>
                        {
                            true
                        }
                        _ => {
                            return Err(crate::mutations::domain(
                                "invalid_reply",
                                "approval choice not offered",
                            ))
                        }
                    };
                    (always, "agent_request", Some(id.clone()))
                }
                crate::agent::consent::Authorization::PublisherGrants { .. }
                | crate::agent::consent::Authorization::AgentRequestsNoQuestion if !app && !hire => {
                    if detail.agent_install_requires_card() || crate::catalog_grants::coverage(
                        &packages,
                        &crate::catalog_grants::read_grants(tx)?,
                        operation,
                        caller,
                        true,
                    ) != crate::catalog_grants::Coverage::Covered
                    {
                        return Err(crate::mutations::domain(
                            "plan_stale",
                            "publisher coverage changed",
                        ));
                    }
                    let installed_by = if matches!(commit.authorization, crate::agent::consent::Authorization::AgentRequestsNoQuestion) {
                        "agent_request"
                    } else {
                        "grant"
                    };
                    (false, installed_by, None)
                }
                _ => {
                    return Err(crate::mutations::domain(
                        "caller_forbidden",
                        "invalid catalog authorization",
                    ))
                }
            };
            let pins = plan
                .closure
                .ok_or_else(|| crate::mutations::domain("plan_not_ready", "no closure"))?;
            if detail
                .packages
                .iter()
                .map(|p| p.pin.clone())
                .collect::<Vec<_>>()
                != pins
            {
                return Err(crate::mutations::domain(
                    "plan_stale",
                    "checked closure changed",
                ));
            }
            let installed_version = if app || hire {
                Some(pins.iter().find(|pin| pin.name == plan.spec.package)
                    .ok_or_else(|| crate::mutations::domain("plan_stale", "requested package missing from closure"))?
                    .version.clone())
            } else {
                None
            };
            let publisher_approval = always.then(|| {
                let mut ceilings = std::collections::BTreeMap::<String, BTreeSet<String>>::new();
                for p in &detail.packages {
                    ceilings
                        .entry(p.pin.source.catalog().expect("catalog grant package").publisher_fingerprint.clone())
                        .or_default()
                        .extend(p.capabilities.clone());
                }
                generation_write::PublisherApproval {
                    authorization: commit.authorization.clone(),
                    grants: ceilings.into_iter().map(|(fingerprint, ceiling)| crate::catalog_grants::PublisherGrant {
                        id: format!("publisher:{plan_id}:{fingerprint}"),
                        publisher_fingerprint: fingerprint,
                        operation: crate::catalog_grants::Operation::Install,
                        placement_agent_id: caller.clone(),
                        ceiling: ceiling.into_iter().collect(),
                        card_ref: commit.request.elicitation_id.clone().or_else(|| card_id.clone()),
                        granted_at_ms: now,
                        revoked_at_ms: None,
                    }).collect(),
                }
            });
            let generation_id = CatalogGenerationWrite {
                plan_id: plan_id.into(),
                agent_id: caller.clone(),
                facts: publisher_facts(&pins, Some(&detail)),
                pins: pins.clone(),
                installed_by: installed_by.into(),
                card_id,
                fast_lane: CatalogGenerationWrite::fast_lane(&detail),
                removal_plan: None,
                publisher_approval,
                review_approval,
            }.commit(tx, now)?;
            let mut action = write_pins(
                tx,
                &PinWriteRequest {
                    agent_id: caller.clone(),
                    pins,
                    request_key: None,
                },
                now,
                if app { "direct" } else if hire { "reserved:prefrontal" } else { self.principal },
            )?;
            action.value = json!({"generation_id":generation_id});
            if let Some(version) = installed_version {
                action.value["package"] = json!(plan.spec.package);
                action.value["version"] = json!(version);
            }
            Ok(action)
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
