//! CK catalog v1 §4.3 verification: record shape, signature, publisher trust,
//! byte digests/length, strict archive, manifest/flow identity, then file coverage.
use crate::changelog::{self, CHANGELOG_FILE, MEMORY_CHANGELOG_CAPABILITY};
use crate::github_skills::{self, GithubSkillRef};
use crate::statements::ScopeKey;
use crate::{
    archive, is_hex, jcs, key_fingerprint, names, positive, sha256_hex, shape, verify_signature,
    Kind, Refusal, RefusalCode,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Maximum byte length of a package version in the catalog contract.
pub const PACKAGE_VERSION_MAX_BYTES: usize = 64;
const GUIDE_MAX_BYTES: usize = 16_384;
const SUMMARY_MAX_BYTES: usize = 1_000;

pub(crate) fn valid_package_version(version: &str) -> bool {
    version.len() <= PACKAGE_VERSION_MAX_BYTES && version.parse::<crate::semver::Version>().is_ok()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub schema: String,
    pub name: String,
    pub version: String,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub archive_bytes: u64,
    pub public_key: String,
    pub log_head: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_version: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Requires {
    pub capabilities: Vec<String>,
    pub packages: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkedFrom {
    pub name: String,
    pub version: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub schema: String,
    pub name: String,
    pub version: String,
    pub kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from: Option<ForkedFrom>,
    pub summary: String,
    pub license: String,
    pub source: String,
    pub requires: Requires,
    pub files: Vec<File>,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub body: Value,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MemoryRole {
    Project,
    Agent,
    Base,
}
impl MemoryRole {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "project" => Some(Self::Project),
            "agent" => Some(Self::Agent),
            "base" => Some(Self::Base),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Project => "project",
            Self::Agent => "agent",
            Self::Base => "base",
        }
    }
}

pub struct MemoryProfileBody<'a> {
    pub role: MemoryRole,
    pub default_for: Option<Vec<&'a str>>,
}

impl Manifest {
    pub fn memory_profile(&self) -> Result<Option<MemoryProfileBody<'_>>, Refusal> {
        if self.kind != Kind::MemoryProfile {
            return Ok(None);
        }
        let err = |field| Refusal::field(RefusalCode::ManifestInvalid, field);
        let role = self.body["role"]
            .as_str()
            .and_then(MemoryRole::parse)
            .ok_or_else(|| err("body.role"))?;
        let default_for = if let Some(value) = self.body.get("default_for") {
            let mut seen = BTreeSet::new();
            let names = value
                .as_array()
                .filter(|names| !names.is_empty() && role == MemoryRole::Project)
                .ok_or_else(|| err("body.default_for"))?
                .iter()
                .map(|name| {
                    name.as_str()
                        .filter(|name| names::canonical(name) && seen.insert(*name))
                        .ok_or_else(|| err("body.default_for"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Some(names)
        } else {
            None
        };
        Ok(Some(MemoryProfileBody { role, default_for }))
    }
}

/// Trust is supplied for the already-selected scope. Publication time must be
/// registry-attested; a compromised key cannot supply its own earlier time.
pub struct Trust<'a> {
    pub keys: &'a [ScopeKey],
    pub published_at: Option<&'a str>,
}
#[derive(Clone, Debug)]
pub struct VerifiedPackage {
    pub record: Record,
    pub manifest: Manifest,
    pub canonical_record: String,
    pub bundled_skills: Vec<BundledSkill>,
}

pub use crate::plugin::BundledSkill;
fn trusted_record(
    text: &str,
    sig: &str,
    trust: &Trust<'_>,
) -> Result<(Value, String, u64, String), Refusal> {
    let invalid = |f| Refusal::field(RefusalCode::RecordInvalid, f);
    let r = shape(
        text,
        "ck-record/v1",
        &[
            "schema",
            "name",
            "version",
            "manifest_sha256",
            "archive_sha256",
            "archive_bytes",
            "public_key",
            "log_head",
        ],
        &["flow_version"],
        RefusalCode::RecordInvalid,
    )?;
    let name = r["name"]
        .as_str()
        .filter(|n| names::canonical(n))
        .ok_or_else(|| invalid("name"))?;
    let id = names::map_name(name).map_err(|_| invalid("name"))?.id;
    if !r["version"].as_str().is_some_and(valid_package_version) {
        return Err(invalid("version"));
    }
    for f in ["manifest_sha256", "archive_sha256", "public_key"] {
        if !r[f].as_str().is_some_and(|s| is_hex(s, 64)) {
            return Err(invalid(f));
        }
    }
    let len = positive(&r["archive_bytes"])
        .filter(|n| *n <= archive::ARCHIVE_MAX as u64)
        .ok_or_else(|| invalid("archive_bytes"))?;
    if r.get("flow_version").is_some_and(|v| positive(v).is_none()) {
        return Err(invalid("flow_version"));
    }
    let canonical = jcs::to_string(&r).map_err(|_| invalid("json"))?;
    let pk = r["public_key"]
        .as_str()
        .ok_or_else(|| invalid("public_key"))?;
    if !verify_signature(pk, "ck-record/v1", &canonical, sig) {
        return Err(Refusal::new(RefusalCode::SignatureInvalid));
    }
    let key = trust
        .keys
        .iter()
        .find(|k| k.public_key == pk)
        .ok_or_else(|| Refusal::new(RefusalCode::KeyUnknown))?;
    if key
        .revocation
        .as_ref()
        .is_some_and(|rev| crate::status::revoked_at(trust.published_at, &rev.compromise_from))
    {
        return Err(Refusal::new(RefusalCode::KeyRevoked));
    }
    if trust.published_at.is_some_and(|at| !key.covers(at))
        || (trust.published_at.is_none() && key.valid_until.is_some())
    {
        return Err(Refusal::new(RefusalCode::KeyNotValid));
    }
    Ok((r, canonical, len, id))
}
/// Verify shape, signature and scope trust before the client fetches package bytes.
/// The caller must still run full record verification before publishing any blob.
pub fn verify_record_trust(text: &str, sig: &str, trust: &Trust<'_>) -> Result<Record, Refusal> {
    let (mut r, _, len, _) = trusted_record(text, sig, trust)?;
    r["archive_bytes"] = len.into();
    serde_json::from_value(r).map_err(|_| Refusal::field(RefusalCode::RecordInvalid, "json"))
}
pub fn verify_record(
    text: &str,
    sig: &str,
    manifest_bytes: &[u8],
    archive_bytes: &[u8],
    trust: &Trust<'_>,
) -> Result<VerifiedPackage, Refusal> {
    let (mut r, canonical, len, id) = trusted_record(text, sig, trust)?;
    let invalid = |f| Refusal::field(RefusalCode::RecordInvalid, f);
    let mismatch = |f| Refusal::field(RefusalCode::RecordMismatch, f);
    if r["manifest_sha256"] != sha256_hex(manifest_bytes) {
        return Err(mismatch("manifest_sha256"));
    }
    if r["archive_sha256"] != sha256_hex(archive_bytes) {
        return Err(mismatch("archive_sha256"));
    }
    if len != archive_bytes.len() as u64 {
        return Err(mismatch("archive_bytes"));
    }
    let members = archive::read(archive_bytes).map_err(archive_refusal)?;
    if members.get("ck.json").copied() != Some(manifest_bytes) {
        return Err(mismatch("ck.json"));
    }
    let m = manifest_value(manifest_bytes)?;
    if m["name"] != r["name"] {
        return Err(mismatch("name"));
    }
    if m["version"] != r["version"] {
        return Err(mismatch("version"));
    }
    let flow = m["kind"] == "flow";
    if flow != r.get("flow_version").is_some() {
        return Err(mismatch("flow_version"));
    }
    if flow {
        let path = m["body"]["manifest"].as_str().unwrap_or("flow.json");
        let f = members
            .get(path)
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| jcs::parse(s).ok());
        if f.as_ref().is_none_or(|f| f["id"] != id) {
            return Err(mismatch("flow.json id"));
        }
        if f.as_ref().is_none_or(|f| f["version"] != r["flow_version"]) {
            return Err(mismatch("flow_version"));
        }
    }
    let manifest = validate_manifest(m, false)?;
    let mut listed = BTreeSet::new();
    for f in &manifest.files {
        let bytes = members.get(&f.path);
        if bytes.is_none_or(|b| sha256_hex(b) != f.sha256 || b.len() as u64 != f.bytes) {
            return Err(Refusal::field(RefusalCode::FilesMismatch, &f.path));
        }
        listed.insert(f.path.as_str());
    }
    for path in members.keys() {
        if path != "ck.json" && !listed.contains(path.as_str()) {
            return Err(Refusal::field(RefusalCode::FilesMismatch, path));
        }
    }
    if manifest.kind == Kind::Ability {
        // Install checks the guide's text, not whether it mentions the namespace.
        ability_guide_text(&manifest, &members)?;
    }
    let bundled_skills = if manifest.kind == Kind::Plugin && is_agent_plugin(&manifest) {
        crate::plugin::check(&manifest, &members)?
    } else {
        Vec::new()
    };
    r["archive_bytes"] = len.into();
    if let Some(n) = r.get("flow_version").and_then(positive) {
        r["flow_version"] = n.into();
    }
    let record = serde_json::from_value(r).map_err(|_| invalid("json"))?;
    Ok(VerifiedPackage {
        record,
        manifest,
        canonical_record: canonical,
        bundled_skills,
    })
}
pub(crate) fn manifest_value(bytes: &[u8]) -> Result<Value, Refusal> {
    let text = std::str::from_utf8(bytes).map_err(|_| manifest_invalid("json"))?;
    let value = jcs::parse(text)
        .or_else(|_| jcs::parse_with_overflow_markers(text))
        .map_err(|_| manifest_invalid("json"))?;
    if !value.is_object() {
        return Err(manifest_invalid("json"));
    }
    let mut field = String::new();
    if invalid_manifest_number(&value, &mut field) {
        return Err(manifest_invalid(field));
    }
    Ok(value)
}

fn invalid_manifest_number(value: &Value, field: &mut String) -> bool {
    let len = field.len();
    match value {
        Value::Number(number) => !number
            .as_i64()
            .is_some_and(|n| n.unsigned_abs() <= crate::MAX_SAFE_INTEGER),
        Value::Array(values) => {
            field.push_str("[]");
            let invalid = values
                .iter()
                .any(|value| invalid_manifest_number(value, field));
            if !invalid {
                field.truncate(len);
            }
            invalid
        }
        Value::Object(object) => {
            for (key, value) in object {
                if len != 0 {
                    field.push('.');
                }
                field.push_str(key);
                if invalid_manifest_number(value, field) {
                    return true;
                }
                field.truncate(len);
            }
            false
        }
        _ => false,
    }
}

/// Parse authenticated manifest bytes using the same rules as record verification.
/// Authentication of the exact bytes remains the caller's responsibility.
pub fn parse_manifest(bytes: &[u8]) -> Result<Manifest, Refusal> {
    validate_manifest(manifest_value(bytes)?, false)
}

fn archive_refusal(error: archive::ArchiveError) -> Refusal {
    if let Some(rule) = error.rule {
        Refusal::field(
            error.code,
            serde_json::to_value(rule)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default(),
        )
    } else {
        Refusal::new(error.code)
    }
}

/// Extract the same skill list as full verification from an already verified
/// package. The caller must authenticate the exact manifest and archive bytes.
pub fn extract_verified_bundled_skills(
    manifest: &Manifest,
    archive_bytes: &[u8],
) -> Result<Vec<BundledSkill>, Refusal> {
    if manifest.kind != Kind::Plugin || !is_agent_plugin(manifest) {
        return Ok(Vec::new());
    }
    let members = archive::read(archive_bytes).map_err(archive_refusal)?;
    crate::plugin::bundled_skills(&members)
}

/// Reads optional publisher notes only from members already verified against the
/// manifest. A legacy body file or bad changelog is not a source of review notes.
pub fn extract_verified_changelog(
    manifest: &Manifest,
    members: &BTreeMap<String, &[u8]>,
) -> Option<changelog::Changelog> {
    let bytes = members.get(CHANGELOG_FILE)?;
    if manifest_references_changelog(manifest).is_some() {
        return None;
    }
    changelog::parse(bytes, &manifest.version).ok()
}

fn manifest_references_changelog(m: &Manifest) -> Option<&'static str> {
    let paths: &[(&str, &str)] = match m.kind {
        Kind::Skill => &[("/entry", "body.entry")],
        Kind::Flow => &[
            ("/manifest", "body.manifest"),
            ("/script", "body.script"),
            ("/module", "body.module"),
        ],
        Kind::Persona | Kind::Role => &[("/prompt", "body.prompt")],
        Kind::Plugin => &[
            ("/capability/guide", "body.capability.guide"),
            ("/connector/manifest", "body.connector.manifest"),
        ],
        Kind::Ability => &[
            ("/ability/module", "body.ability.module"),
            ("/ability/manifest", "body.ability.manifest"),
            ("/capability/guide", "body.capability.guide"),
        ],
        Kind::MemoryProfile => &[("/definition_file", "body.definition_file")],
        Kind::Theme => &[],
    };
    if let Some((_, field)) = paths.iter().find(|(pointer, _)| {
        m.body.pointer(pointer).and_then(Value::as_str) == Some(CHANGELOG_FILE)
    }) {
        return Some(field);
    }
    let array_ref = |key: &str, file: &str| {
        m.body[key].as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item[file].as_str() == Some(CHANGELOG_FILE))
        })
    };
    match m.kind {
        Kind::Skill if array_ref("scripts", "path") => Some("body.scripts[].path"),
        Kind::MemoryProfile if array_ref("sections", "file") => Some("body.sections[].file"),
        Kind::MemoryProfile if contains_changelog_path(&m.body["calibration"]) => {
            Some("body.calibration")
        }
        Kind::MemoryProfile if contains_changelog_path(&m.body["calibration_files"]) => {
            Some("body.calibration_files")
        }
        Kind::MemoryProfile if memory_file_ref(&m.body) => Some("body"),
        _ => None,
    }
}

fn contains_changelog_path(value: &Value) -> bool {
    match value {
        Value::Array(values) => values.iter().any(contains_changelog_path),
        Value::Object(object) => object.values().any(contains_changelog_path),
        _ => value.as_str() == Some(CHANGELOG_FILE),
    }
}

fn memory_file_ref(value: &Value) -> bool {
    // Only file fields in this open body schema are treated as references to the
    // reserved path; prose and names elsewhere are ignored.
    match value {
        Value::Array(values) => values.iter().any(memory_file_ref),
        Value::Object(object) => object.iter().any(|(key, value)| {
            ((key == "file" || key.ends_with("_file")) && contains_changelog_path(value))
                || memory_file_ref(value)
        }),
        _ => false,
    }
}

/// The flag on a refusal says whether the manifest is a plugin or a skill.
pub(crate) fn parse_manifest_for_publish(value: Value) -> Result<Manifest, (Refusal, bool)> {
    let agent_format = value["kind"] == "plugin" || value["kind"] == "skill";
    validate_manifest(value, true).map_err(|error| (error, agent_format))
}

fn manifest_field<T: DeserializeOwned>(value: &Value, field: &str) -> Result<T, Refusal> {
    T::deserialize(value).map_err(|_| manifest_invalid(field))
}

fn decode_manifest(mut value: Value) -> Result<Manifest, Refusal> {
    let theme = value["kind"] == "theme";
    let required = [
        "schema", "name", "version", "kind", "summary", "license", "source", "files", "requires",
        "body",
    ];
    let m = closed_object(
        &value,
        "",
        if theme { &required[..8] } else { &required },
        &["title", "forked_from"],
    )?;
    let kind = manifest_field(&m["kind"], "kind")?;
    let requires = if theme {
        Requires {
            capabilities: Vec::new(),
            packages: BTreeMap::new(),
        }
    } else {
        decode_requires(&m["requires"])?
    };

    let files = m["files"]
        .as_array()
        .ok_or_else(|| manifest_invalid("files"))?
        .iter()
        .map(|v| {
            let file = closed_object(v, "files[]", &["path", "sha256", "bytes"], &[])?;
            let bytes = file["bytes"]
                .as_u64()
                .filter(|&bytes| bytes <= archive::ARCHIVE_MAX as u64)
                .ok_or_else(|| manifest_invalid("files[].bytes"))?;
            Ok(File {
                path: manifest_field(&file["path"], "files[].path")?,
                sha256: manifest_field(&file["sha256"], "files[].sha256")?,
                bytes,
            })
        })
        .collect::<Result<_, Refusal>>()?;

    let title = m
        .get("title")
        .map(|value| {
            value
                .as_str()
                .filter(|text| crate::defaults::is_display_text(text, 64))
                .map(str::to_owned)
                .ok_or_else(|| manifest_invalid("title"))
        })
        .transpose()?;
    if kind == Kind::Theme && title.is_none() {
        return Err(manifest_invalid("title"));
    }
    let forked_from = match m.get("forked_from") {
        None => None,
        Some(value) => Some(validate_forked_from(value)?),
    };
    Ok(Manifest {
        schema: manifest_field(&m["schema"], "schema")?,
        name: manifest_field(&m["name"], "name")?,
        version: manifest_field(&m["version"], "version")?,
        kind,
        title,
        forked_from,
        summary: manifest_field(&m["summary"], "summary")?,
        license: manifest_field(&m["license"], "license")?,
        source: manifest_field(&m["source"], "source")?,
        requires,
        files,
        body: value.get_mut("body").map(Value::take).unwrap_or_default(),
    })
}

fn decode_requires(value: &Value) -> Result<Requires, Refusal> {
    let requires = closed_object(value, "requires", &["capabilities", "packages"], &[])?;
    let capabilities = requires["capabilities"]
        .as_array()
        .ok_or_else(|| manifest_invalid("requires.capabilities"))?
        .iter()
        .map(|v| manifest_field(v, "requires.capabilities[]"))
        .collect::<Result<_, _>>()?;
    let packages = requires["packages"]
        .as_object()
        .ok_or_else(|| manifest_invalid("requires.packages"))?
        .iter()
        .map(|(key, v)| {
            let range = String::deserialize(v)
                .map_err(|_| manifest_invalid(format!("requires.packages.{key}")))?;
            Ok((key.clone(), range))
        })
        .collect::<Result<_, Refusal>>()?;
    Ok(Requires {
        capabilities,
        packages,
    })
}

fn validate_manifest(v: Value, publishing: bool) -> Result<Manifest, Refusal> {
    let err = |f: &str| Refusal::field(RefusalCode::ManifestInvalid, f);
    let m = decode_manifest(v)?;
    // Summary length and display characters are publish-only checks.
    // Packages already signed before them must stay readable and installable,
    // while empty summaries remain refused on every path.
    if publishing && !crate::defaults::is_display_text(&m.summary, SUMMARY_MAX_BYTES) {
        return Err(err("summary"));
    }
    if m.summary.is_empty() || m.license.is_empty() {
        return Err(err("summary/license"));
    }
    if !m.source.split_once(':').is_some_and(|(scheme, rest)| {
        !rest.is_empty()
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
    }) || m
        .source
        .chars()
        .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(err("source"));
    }
    if m.requires
        .capabilities
        .iter()
        .collect::<BTreeSet<_>>()
        .len()
        != m.requires.capabilities.len()
    {
        return Err(err("requires.capabilities"));
    }
    if m.schema != "ck-package/v1" {
        return Err(err("schema"));
    }
    if !names::canonical(&m.name) {
        return Err(err("name"));
    }
    if !valid_package_version(&m.version) {
        return Err(err("version"));
    }
    if (m.kind == Kind::Role && !m.requires.capabilities.is_empty())
        || !m
            .requires
            .capabilities
            .iter()
            .all(|c| crate::resolver::capability_token(c))
    {
        return Err(err("requires.capabilities"));
    }
    // Report an invalid base on the persona field even if the same name was
    // also entered in the dependency map.
    if m.kind == Kind::Persona
        && m.body
            .get("extends")
            .is_some_and(|v| !v.as_str().is_some_and(names::canonical))
    {
        return Err(err("body.extends"));
    }
    if (m.kind == Kind::Role && !m.requires.packages.is_empty())
        || m.requires
            .packages
            .iter()
            .any(|(p, r)| !names::canonical(p) || r.parse::<crate::semver::Range>().is_err())
    {
        return Err(err("requires.packages"));
    }
    let mut paths = BTreeSet::new();
    let mut lower = BTreeSet::new();
    for f in &m.files {
        if archive::check_path(&f.path).is_err()
            || f.path == "ck.json"
            || !paths.insert(f.path.as_str())
            || !lower.insert(f.path.to_ascii_lowercase())
            || !is_hex(&f.sha256, 64)
        {
            return Err(err("files"));
        }
    }
    if m.kind == Kind::Theme {
        let name = names::map_name(&m.name).map_err(|_| err("name"))?;
        names::check_publish_kind_prefix(&name, m.kind, true)?;
        if m.license != crate::theme::LICENSE {
            return Err(err("license"));
        }
        if m.title.as_deref().is_some_and(crate::theme::has_address) {
            return Err(err("title"));
        }
        if crate::theme::has_address(&m.summary) {
            return Err(err("summary"));
        }
        return Ok(m);
    }
    let body = m.body.as_object().ok_or_else(|| err("body"))?;
    if publishing {
        if let Some(field) = manifest_references_changelog(&m) {
            return Err(err(field));
        }
        if m.kind == Kind::MemoryProfile
            && paths.contains(CHANGELOG_FILE)
            && !m
                .requires
                .capabilities
                .iter()
                .any(|c| c == MEMORY_CHANGELOG_CAPABILITY)
        {
            return Err(err("requires.capabilities"));
        }
    }
    let check_file = |v: &Value| -> Result<(), Refusal> {
        let p = v.as_str().ok_or_else(|| err("body"))?;
        if !paths.contains(p) {
            return Err(err("body"));
        }
        Ok(())
    };
    // Already-signed releases without either Agent Plugins manifest predate
    // this format and must still decode for installed pins and updates.
    let legacy_plugin = m.kind == Kind::Plugin && !publishing && !is_agent_plugin(&m);
    let allowed: &[&str] = match m.kind {
        Kind::Skill => &["entry", "audience", "scripts"],
        Kind::Flow => &["manifest", "script", "module"],
        Kind::Persona => &[
            "prompt",
            "extends",
            "implements",
            "delegates_to",
            "capabilities",
            "routing",
            "activation",
            "skills",
            "flows",
            "memory_profile",
            "options",
        ],
        Kind::Role => &["prompt", "implements", "capabilities"],
        Kind::Plugin if legacy_plugin => &["connector", "capability", "skills", "flows"],
        Kind::Plugin => &["capability", "skills", "flows"],
        Kind::Ability => &["ability", "capability"],
        Kind::MemoryProfile => {
            m.memory_profile()?;
            return Ok(m);
        }
        Kind::Theme => &[],
    };
    if let Some(key) = body.keys().find(|k| !allowed.contains(&k.as_str())) {
        return Err(manifest_invalid(format!("body.{key}")));
    }
    match m.kind {
        Kind::Skill => {
            if publishing {
                // A missing SKILL.md is reported on that document, not here.
                if m.body["entry"] != crate::plugin::SKILL_FILE {
                    return Err(err("body.entry"));
                }
                if m.body["scripts"].as_array().is_none_or(|s| !s.is_empty()) {
                    return Err(err("body.scripts"));
                }
                if !m.requires.packages.is_empty() {
                    return Err(err("requires.packages"));
                }
            } else {
                check_file(&m.body["entry"])?;
            }
            if m.body["audience"] != "user" && m.body["audience"] != "developer" {
                return Err(err("body.audience"));
            }
            for script in m.body["scripts"]
                .as_array()
                .ok_or_else(|| err("body.scripts"))?
            {
                let script = closed_object(script, "body.scripts[]", &["path", "runs_with"], &[])?;
                check_file(&script["path"]).map_err(|_| err("body.scripts[].path"))?;
                if !script["runs_with"].as_str().is_some_and(|s| !s.is_empty()) {
                    return Err(err("body.scripts[].runs_with"));
                }
            }
        }
        Kind::Flow => {
            check_file(&m.body["manifest"])?;
            let executable = match (body.get("script"), body.get("module")) {
                (Some(file), None) | (None, Some(file)) => file,
                _ => return Err(err("body")),
            };
            check_file(executable)?;
        }
        Kind::Persona | Kind::Role => {
            check_file(&m.body["prompt"]).map_err(|_| err("body.prompt"))?;
            if m.kind == Kind::Persona {
                validate_persona(body, &m.requires.packages)?;
            } else {
                validate_role(body)?;
            }
        }
        Kind::Plugin => {
            if legacy_plugin {
                validate_legacy_connector(&m, body)?;
            } else {
                validate_agent_plugin_body(&m, body)?;
            }
            validate_plugin_dependencies(&m, body)?;
        }
        Kind::Ability => validate_ability(&m)?,
        Kind::MemoryProfile | Kind::Theme => {}
    }
    Ok(m)
}

fn manifest_invalid(field: impl Into<String>) -> Refusal {
    Refusal::field(RefusalCode::ManifestInvalid, field)
}

fn validate_forked_from(value: &Value) -> Result<ForkedFrom, Refusal> {
    // Amendment 14: optional top-level fork attribution. It names the
    // published package this one was copied from, as a closed
    // {name, version} object. Publisher-claimed only: never an extends,
    // requires, install, trust or permission signal.
    let object = value
        .as_object()
        .ok_or_else(|| manifest_invalid("forked_from"))?;
    if let Some(extra) = object
        .keys()
        .find(|key| key.as_str() != "name" && key.as_str() != "version")
    {
        return Err(manifest_invalid(format!("forked_from.{extra}")));
    }
    let name = object
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| names::canonical(name))
        .ok_or_else(|| manifest_invalid("forked_from.name"))?;
    let version = object
        .get("version")
        .and_then(Value::as_str)
        .filter(|version| valid_package_version(version))
        .ok_or_else(|| manifest_invalid("forked_from.version"))?;
    Ok(ForkedFrom {
        name: name.to_owned(),
        version: version.to_owned(),
    })
}

fn validate_persona(
    body: &Map<String, Value>,
    packages: &BTreeMap<String, String>,
) -> Result<(), Refusal> {
    // The dependency map has already been checked for canonical package names.
    let package_ref = |name: &str| packages.contains_key(name);
    for (array, key, check, deliveries) in [
        (
            "capabilities",
            "capability",
            &tool_capability as &dyn Fn(&str) -> bool,
            &["direct", "pinned", "search"][..],
        ),
        ("flows", "flow", &package_ref, &[][..]),
        ("skills", "skill", &package_ref, &["pinned", "search"][..]),
    ] {
        let field = format!("body.{array}");
        let entries = body
            .get(array)
            .and_then(Value::as_array)
            .ok_or_else(|| manifest_invalid(&field))?;
        let mut seen = BTreeSet::new();
        for entry in entries {
            let entry = entry
                .as_object()
                .ok_or_else(|| manifest_invalid(format!("{field}[]")))?;
            let name = entry
                .get(key)
                .and_then(Value::as_str)
                .ok_or_else(|| manifest_invalid(format!("{field}[].{key}")))?;
            let github = array == "skills" && name.starts_with(github_skills::PREFIX);
            if github {
                GithubSkillRef::parse_members(entry)?;
            } else if !check(name) {
                return Err(manifest_invalid(format!("{field}[].{key}")));
            }
            let mandatory = match entry.get("need").and_then(Value::as_str) {
                Some("mandatory") => true,
                Some("recommended" | "optional") => false,
                _ => return Err(manifest_invalid(format!("{field}[].need"))),
            };
            let delivery = entry.get("delivery");
            let valid_delivery = if mandatory || deliveries.is_empty() {
                delivery.is_none()
            } else {
                delivery
                    .and_then(Value::as_str)
                    .is_some_and(|v| deliveries.contains(&v))
            };
            if !valid_delivery {
                return Err(manifest_invalid(format!("{field}[].delivery")));
            }
            if let Some(extra) = entry.keys().find(|k| {
                let key_name = k.as_str();
                !([key, "need", "delivery"].contains(&key_name)
                    || github && matches!(key_name, "commit" | "content_sha256"))
            }) {
                return Err(manifest_invalid(format!("{field}[].{extra}")));
            }
            if !seen.insert(name) {
                return Err(manifest_invalid(&field));
            }
        }
    }
    for key in ["extends", "memory_profile"] {
        if body
            .get(key)
            .is_some_and(|v| !v.as_str().is_some_and(package_ref))
        {
            return Err(manifest_invalid(format!("body.{key}")));
        }
    }
    if let Some(contracts) = body.get("implements") {
        validate_unique_strings(contracts, "body.implements", "body.implements", contract_id)?;
    }
    if let Some(delegates) = body.get("delegates_to") {
        let delegates = delegates
            .as_object()
            .ok_or_else(|| manifest_invalid("body.delegates_to"))?;
        for (id, value) in delegates {
            if !contract_id(id) || !(value.is_null() || value.as_str().is_some_and(package_ref)) {
                return Err(manifest_invalid("body.delegates_to"));
            }
        }
    }
    if body.get("routing").is_some_and(|v| !v.is_object()) {
        return Err(manifest_invalid("body.routing"));
    }
    if let Some(activation) = body.get("activation") {
        let entries = activation
            .as_array()
            .ok_or_else(|| manifest_invalid("body.activation"))?;
        if entries.iter().any(|v| !v.is_object()) {
            return Err(manifest_invalid("body.activation[]"));
        }
    }
    if let Some(options) = body.get("options") {
        validate_persona_options(options)?;
    }
    Ok(())
}

fn validate_persona_options(options: &Value) -> Result<(), Refusal> {
    const OPTIONS: &str = "body.options";
    const VALUES: &str = "body.options[].values";
    const TOOL: &str = "body.options[].values[].message_tool";
    let options = options
        .as_array()
        .filter(|options| options.len() <= 8)
        .ok_or_else(|| manifest_invalid(OPTIONS))?;
    let mut option_ids = BTreeSet::new();
    let mut has_tool_option = false;
    let valid_title = |title: &Value| {
        title
            .as_str()
            .is_some_and(|text| crate::defaults::is_display_text(text, 40))
    };
    for option in options {
        if !option.is_object() {
            return Err(manifest_invalid(OPTIONS));
        }
        let option = closed_object(
            option,
            "body.options[]",
            &["id", "title", "values", "default"],
            &[],
        )?;
        let id = persona_option_id(&option["id"])
            .ok_or_else(|| manifest_invalid("body.options[].id"))?;
        if !option_ids.insert(id) {
            return Err(manifest_invalid(OPTIONS));
        }
        if !valid_title(&option["title"]) {
            return Err(manifest_invalid("body.options[].title"));
        }
        let values = option["values"]
            .as_array()
            .filter(|values| (2..=8).contains(&values.len()))
            .ok_or_else(|| manifest_invalid(VALUES))?;
        let mut value_ids = BTreeSet::new();
        let mut tool_count = 0;
        for value in values {
            if !value.is_object() {
                return Err(manifest_invalid(VALUES));
            }
            let value = closed_object(
                value,
                "body.options[].values[]",
                &["id", "title"],
                &["message_tool"],
            )?;
            let id = persona_option_id(&value["id"])
                .ok_or_else(|| manifest_invalid("body.options[].values[].id"))?;
            if !value_ids.insert(id) {
                return Err(manifest_invalid(VALUES));
            }
            if !valid_title(&value["title"]) {
                return Err(manifest_invalid("body.options[].values[].title"));
            }
            if let Some(tool) = value.get("message_tool") {
                if !matches!(tool.as_str(), Some("say" | "notify")) {
                    return Err(manifest_invalid(TOOL));
                }
                tool_count += 1;
            }
        }
        if !option["default"]
            .as_str()
            .is_some_and(|id| value_ids.contains(id))
        {
            return Err(manifest_invalid("body.options[].default"));
        }
        if tool_count > 0 {
            if tool_count != values.len() || has_tool_option {
                return Err(manifest_invalid(TOOL));
            }
            has_tool_option = true;
        }
    }
    Ok(())
}

fn persona_option_id(value: &Value) -> Option<&str> {
    value.as_str().filter(|id| {
        id.len() <= 32
            && matches!(id.as_bytes().first(), Some(b'a'..=b'z'))
            && id
                .bytes()
                .skip(1)
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_'))
    })
}

fn validate_role(body: &Map<String, Value>) -> Result<(), Refusal> {
    if !body
        .get("implements")
        .and_then(Value::as_str)
        .is_some_and(contract_id)
    {
        return Err(manifest_invalid("body.implements"));
    }
    let field = "body.capabilities";
    let capabilities = body
        .get("capabilities")
        .ok_or_else(|| manifest_invalid(field))?;
    validate_unique_strings(capabilities, field, "body.capabilities[]", tool_capability)
}

/// Apply publish policy to a role whose manifest shape has already been checked.
/// Reading an existing role record does not reapply publish policy.
pub(crate) fn validate_role_contract(body: &Value) -> Result<(), Refusal> {
    const READ: &str = "code.read/v1";
    const EDIT: &str = "code.edit/v1";
    const SHELL: &str = "shell.exec/v1";
    let (required, refused): (&[&str], &[&str]) = match body["implements"].as_str() {
        Some("prefrontal/worker.swe@1") => (&[READ, EDIT], &[]),
        Some("prefrontal/reader@1" | "prefrontal/panelist@1") => (&[READ], &[EDIT, SHELL]),
        _ => {
            return Err(Refusal::field(
                RefusalCode::RoleContractUnknown,
                "body.implements",
            ));
        }
    };
    let capabilities = body["capabilities"]
        .as_array()
        .ok_or_else(|| manifest_invalid("body.capabilities"))?;
    let lists = |tag: &&str| {
        capabilities
            .iter()
            .any(|entry| entry.as_str() == Some(*tag))
    };
    if !required.iter().all(lists) || refused.iter().any(lists) {
        return Err(Refusal::field(
            RefusalCode::RoleCapabilityRefused,
            "body.capabilities[]",
        ));
    }
    Ok(())
}

fn is_agent_plugin(m: &Manifest) -> bool {
    m.files
        .iter()
        .any(|file| matches!(file.path.as_str(), "plugin.json" | "mcp.json"))
}

fn validate_agent_plugin_body(m: &Manifest, body: &Map<String, Value>) -> Result<(), Refusal> {
    let has_server = m.files.iter().any(|file| file.path == "mcp.json");
    match (has_server, body.get("capability")) {
        (false, None) => Ok(()),
        (true, Some(capability)) => {
            if m.title.as_ref().is_none_or(|title| title.len() > 40) {
                return Err(manifest_invalid("title"));
            }
            let capability = closed_object(capability, "body.capability", &["tag", "guide"], &[])?;
            validate_capability_tag(m, &capability["tag"], names::plugin_capability_tag)?;
            if listed_file(m, &capability["guide"]).is_none_or(|file| {
                file.bytes > GUIDE_MAX_BYTES as u64
                    || crate::plugin::skill_folder(&file.path).is_none()
            }) {
                return Err(manifest_invalid("body.capability.guide"));
            }
            Ok(())
        }
        _ => Err(manifest_invalid("body.capability")),
    }
}

fn validate_legacy_connector(m: &Manifest, body: &Map<String, Value>) -> Result<(), Refusal> {
    let pair = (body.get("connector"), body.get("capability"));
    match pair {
        (Some(connector), Some(capability)) => {
            let connector = closed_object(
                connector,
                "body.connector",
                &["manifest", "auth"],
                &["actions", "tools"],
            )?;
            if listed_file(m, &connector["manifest"]).is_none() {
                return Err(manifest_invalid("body.connector.manifest"));
            }
            let auth = closed_object(
                &connector["auth"],
                "body.connector.auth",
                &["method"],
                &["oauth_profile", "key_provider", "scopes"],
            )?;
            let method = auth["method"].as_str();
            if !matches!(method, Some("oauth" | "api_key" | "none")) {
                return Err(manifest_invalid("body.connector.auth.method"));
            }
            if let Some(scopes) = auth.get("scopes") {
                validate_oauth_scopes(scopes, method == Some("oauth"))?;
            }
            if auth.get("oauth_profile").is_some_and(|v| !v.is_string()) {
                return Err(manifest_invalid("body.connector.auth.oauth_profile"));
            }
            let key_provider = auth.get("key_provider");
            let key_provider_valid = if method == Some("api_key") {
                key_provider
                    .and_then(Value::as_str)
                    .is_some_and(|provider| {
                        provider.len() <= crate::plugin::KEY_PROVIDER_MAX_BYTES
                            && crate::plugin::key_provider_pattern(provider)
                    })
            } else {
                key_provider.is_none()
            };
            if !key_provider_valid {
                return Err(manifest_invalid("body.connector.auth.key_provider"));
            }
            // A connector either states its action counts or carries
            // `tools: "from_server"`. The two members exclude each other,
            // and one of them is required.
            if let Some(tools) = connector.get("tools") {
                if tools.as_str() != Some("from_server") {
                    return Err(manifest_invalid("body.connector.tools"));
                }
                if connector.contains_key("actions") {
                    return Err(manifest_invalid("body.connector.actions"));
                }
            } else {
                let actions = connector
                    .get("actions")
                    .ok_or_else(|| manifest_invalid("body.connector.actions"))?;
                let actions =
                    closed_object(actions, "body.connector.actions", &["reads", "writes"], &[])?;
                for key in ["reads", "writes"] {
                    if actions[key].as_u64().is_none() {
                        return Err(manifest_invalid(format!("body.connector.actions.{key}")));
                    }
                }
            }

            validate_package_capability(m, capability, names::plugin_capability_tag)?;
        }
        (None, None) => {}
        _ => return Err(manifest_invalid("body.capability")),
    }
    Ok(())
}

fn validate_plugin_dependencies(m: &Manifest, body: &Map<String, Value>) -> Result<(), Refusal> {
    let skills = body
        .get("skills")
        .and_then(Value::as_array)
        .ok_or_else(|| manifest_invalid("body.skills"))?;
    let mut seen = BTreeSet::new();
    for skill in skills {
        let name = if skill.is_object() {
            GithubSkillRef::parse(skill)?.skill
        } else {
            skill
                .as_str()
                .filter(|name| m.requires.packages.contains_key(*name))
                .ok_or_else(|| manifest_invalid("body.skills[]"))?
                .to_owned()
        };
        if !seen.insert(name) {
            return Err(manifest_invalid("body.skills"));
        }
    }
    let flows = body
        .get("flows")
        .ok_or_else(|| manifest_invalid("body.flows"))?;
    validate_unique_strings(flows, "body.flows", "body.flows[]", |name| {
        m.requires.packages.contains_key(name)
    })
}

fn validate_oauth_scopes(scopes: &Value, is_oauth: bool) -> Result<(), Refusal> {
    const FIELD: &str = "body.connector.auth.scopes";
    if !is_oauth {
        return Err(manifest_invalid(FIELD));
    }
    let scopes = scopes
        .as_array()
        .filter(|scopes| !scopes.is_empty() && scopes.len() <= 64)
        .ok_or_else(|| manifest_invalid(FIELD))?;
    for (index, scope) in scopes.iter().enumerate() {
        if !scope.as_str().is_some_and(|scope| {
            (1..=256).contains(&scope.len())
                && scope
                    .bytes()
                    .all(|byte| matches!(byte, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
        }) {
            return Err(manifest_invalid(format!("{FIELD}[{index}]")));
        }
    }
    let mut seen = BTreeSet::new();
    for (index, scope) in scopes.iter().enumerate() {
        if !seen.insert(scope.as_str().expect("scope entries were validated")) {
            return Err(manifest_invalid(format!("{FIELD}[{index}]")));
        }
    }
    Ok(())
}

fn validate_ability(m: &Manifest) -> Result<(), Refusal> {
    let name = names::map_name(&m.name).expect("validated package name");
    // Every ability name was first published under the ability prefix.
    names::check_publish_kind_prefix(&name, m.kind, true)?;
    let ability = closed_object(
        &m.body["ability"],
        "body.ability",
        &["module", "manifest", "actions", "platforms"],
        &["namespace"],
    )?;
    // Already-published versions may omit the namespace. Publishing requires it.
    if ability
        .get("namespace")
        .is_some_and(|value| !value.as_str().is_some_and(valid_ability_namespace))
    {
        return Err(manifest_invalid("body.ability.namespace"));
    }
    if !listed_file(m, &ability["module"]).is_some_and(|file| file.path.ends_with(".wasm")) {
        return Err(manifest_invalid("body.ability.module"));
    }
    if !listed_file(m, &ability["manifest"])
        .is_some_and(|file| file.path.rsplit('/').next() == Some("ability.json"))
    {
        return Err(manifest_invalid("body.ability.manifest"));
    }
    let actions = closed_object(
        &ability["actions"],
        "body.ability.actions",
        &["reads", "acts"],
        &[],
    )?;
    for key in ["reads", "acts"] {
        if actions[key].as_u64().is_none() {
            return Err(manifest_invalid(format!("body.ability.actions.{key}")));
        }
    }
    let field = "body.ability.platforms";
    let platforms = &ability["platforms"];
    if platforms.as_array().is_none_or(Vec::is_empty) {
        return Err(manifest_invalid(field));
    }
    validate_unique_strings(platforms, field, field, |platform| {
        matches!(platform, "macos" | "linux" | "windows")
    })?;
    validate_package_capability(m, &m.body["capability"], names::ability_capability_tag)
}

fn valid_ability_namespace(namespace: &str) -> bool {
    let mut bytes = namespace.bytes();
    namespace.len() <= 32
        && !matches!(namespace, "constructor" | "prototype" | "then")
        && bytes.next().is_some_and(|b| b.is_ascii_lowercase())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

pub(crate) fn ability_guide_text<'a>(
    manifest: &Manifest,
    members: &BTreeMap<String, &'a [u8]>,
) -> Result<&'a str, Refusal> {
    manifest.body["capability"]["guide"]
        .as_str()
        .and_then(|path| members.get(path))
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= GUIDE_MAX_BYTES)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or_else(|| manifest_invalid("body.capability.guide"))
}

fn listed_file<'a>(m: &'a Manifest, value: &Value) -> Option<&'a File> {
    let path = value.as_str()?;
    m.files.iter().find(|file| file.path == path)
}

fn validate_package_capability(
    m: &Manifest,
    capability: &Value,
    derive_tag: fn(&str, &str) -> Option<String>,
) -> Result<(), Refusal> {
    let capability = closed_object(
        capability,
        "body.capability",
        &["tag", "title", "summary", "guide"],
        &[],
    )?;
    validate_capability_tag(m, &capability["tag"], derive_tag)?;
    if !capability["title"].as_str().is_some_and(|s| s.len() <= 40) {
        return Err(manifest_invalid("body.capability.title"));
    }
    if !capability["summary"]
        .as_str()
        .is_some_and(|s| !s.contains(['\r', '\n']))
    {
        return Err(manifest_invalid("body.capability.summary"));
    }
    if listed_file(m, &capability["guide"]).is_none_or(|file| file.bytes > GUIDE_MAX_BYTES as u64) {
        return Err(manifest_invalid("body.capability.guide"));
    }
    Ok(())
}

fn validate_capability_tag(
    m: &Manifest,
    value: &Value,
    derive_tag: fn(&str, &str) -> Option<String>,
) -> Result<(), Refusal> {
    let tag = value.as_str().unwrap_or_default();
    let expected = tag
        .rsplit_once("/v")
        .and_then(|(_, version)| derive_tag(&m.name, version));
    if expected.as_deref() != Some(tag) {
        return Err(Refusal::field(
            RefusalCode::CapabilityNameMismatch,
            "body.capability.tag",
        ));
    }
    Ok(())
}

fn closed_object<'a>(
    value: &'a Value,
    field: &str,
    required: &[&str],
    optional: &[&str],
) -> Result<&'a Map<String, Value>, Refusal> {
    let object = value
        .as_object()
        .ok_or_else(|| manifest_invalid(if field.is_empty() { "json" } else { field }))?;
    let member = |key: &str| {
        if field.is_empty() {
            manifest_invalid(key)
        } else {
            manifest_invalid(format!("{field}.{key}"))
        }
    };
    if let Some(key) = required.iter().find(|&&key| !object.contains_key(key)) {
        return Err(member(key));
    }
    if let Some(key) = object
        .keys()
        .find(|key| !required.contains(&key.as_str()) && !optional.contains(&key.as_str()))
    {
        return Err(member(key));
    }
    Ok(object)
}

fn validate_unique_strings(
    value: &Value,
    field: &str,
    item_field: &str,
    check: impl Fn(&str) -> bool,
) -> Result<(), Refusal> {
    let values = value.as_array().ok_or_else(|| manifest_invalid(field))?;
    let mut seen = BTreeSet::new();
    for value in values {
        let value = value
            .as_str()
            .filter(|s| check(s))
            .ok_or_else(|| manifest_invalid(item_field))?;
        if !seen.insert(value) {
            return Err(manifest_invalid(field));
        }
    }
    Ok(())
}

fn tool_capability(tag: &str) -> bool {
    if tag.len() > 128 {
        return false;
    }
    let Some((name, version)) = tag.split_once("/v") else {
        return false;
    };
    let name = if let Some((namespace, name)) = name.split_once(':') {
        if !names::part(namespace) {
            return false;
        }
        name
    } else {
        name
    };
    matches!(version.as_bytes().first(), Some(b'1'..=b'9'))
        && version.bytes().all(|b| b.is_ascii_digit())
        && name.split('.').all(|word| {
            !word.is_empty()
                && word
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        })
}

pub fn record_fingerprint(record: &Record) -> Option<String> {
    key_fingerprint(&record.public_key)
}

fn contract_id(s: &str) -> bool {
    let Some((owner, rest)) = s.split_once('/') else {
        return false;
    };
    let Some((name, major)) = rest.split_once('@') else {
        return false;
    };
    !owner.is_empty()
        && owner
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b".-".contains(&b))
        && !major.is_empty()
        && !major.starts_with('0')
        && major.bytes().all(|b| b.is_ascii_digit())
}
