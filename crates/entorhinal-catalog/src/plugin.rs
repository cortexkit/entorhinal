//! Catalog checks for Agent Plugins 1.1.0, using the exact pinned archive bytes.

use crate::{jcs, record::Manifest, Refusal, RefusalCode, RefusalReason};
use serde::{de::IgnoredAny, Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod server;

pub(crate) const SKILL_FILE: &str = "SKILL.md";
const DOCUMENT_MAX_BYTES: usize = 64 * 1024;
const FRONT_MATTER_MAX_BYTES: usize = 8_192;
const SKILL_DESCRIPTION_MAX_CHARS: usize = 1_024;
const REVIEW_MAX_SKILLS: usize = 64;
pub(crate) const KEY_PROVIDER_MAX_BYTES: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BundledSkill {
    pub name: String,
    pub path: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    CatalogMismatch,
    CountOutOfRange,
    FolderMismatch,
    FrontMatterInvalid,
    LengthOutOfRange,
    ManifestNotJson,
    MemberMissing,
    MemberUnknown,
    NotUnique,
    PatternMismatch,
    TooLarge,
    Unsupported,
    UrlInvalid,
    ValueUnknown,
    WrongType,
}

#[derive(Clone, Copy)]
struct Document<'a>(&'a str);

impl Document<'_> {
    fn invalid(self, field: impl Into<String>, reason: Reason) -> Refusal {
        Refusal {
            code: RefusalCode::ManifestInvalid,
            document: Some(self.0.into()),
            field: Some(field.into()),
            reason: Some(RefusalReason::Document(reason)),
        }
    }

    fn parse(self, bytes: Option<&[u8]>, schema: &str) -> Result<Value, Refusal> {
        self.parse_with_recovery(bytes, schema, jcs::parse_with_overflow_markers)
    }

    fn parse_with_recovery(
        self,
        bytes: Option<&[u8]>,
        schema: &str,
        recover: impl FnOnce(&str) -> Result<Value, jcs::JsonError>,
    ) -> Result<Value, Refusal> {
        let bytes = bytes.ok_or_else(|| self.invalid("", Reason::MemberMissing))?;
        if bytes.len() > DOCUMENT_MAX_BYTES {
            return Err(self.invalid("", Reason::TooLarge));
        }
        // The archive pins the original bytes. Opaque extension values need
        // not fit binary64; only the types of known members matter here.
        let root = std::str::from_utf8(bytes)
            .ok()
            .and_then(|text| jcs::parse(text).or_else(|_| recover(text)).ok())
            .ok_or_else(|| self.invalid("", Reason::ManifestNotJson))?;
        let object = self.object(&root, "")?;
        let schema_value = self.required(object, "", "$schema")?;
        if self.string(schema_value, "/$schema")? != schema {
            return Err(self.invalid("/$schema", Reason::ValueUnknown));
        }
        Ok(root)
    }

    fn object<'a>(self, value: &'a Value, path: &str) -> Result<&'a Map<String, Value>, Refusal> {
        value
            .as_object()
            .ok_or_else(|| self.invalid(path, Reason::WrongType))
    }

    fn string<'a>(self, value: &'a Value, path: &str) -> Result<&'a str, Refusal> {
        value
            .as_str()
            .ok_or_else(|| self.invalid(path, Reason::WrongType))
    }

    fn array<'a>(self, value: &'a Value, path: &str) -> Result<&'a [Value], Refusal> {
        value
            .as_array()
            .map(Vec::as_slice)
            .ok_or_else(|| self.invalid(path, Reason::WrongType))
    }

    fn required<'a>(
        self,
        object: &'a Map<String, Value>,
        path: &str,
        key: &str,
    ) -> Result<&'a Value, Refusal> {
        object
            .get(key)
            .ok_or_else(|| self.invalid(path, Reason::MemberMissing))
    }

    fn closed(self, object: &Map<String, Value>, path: &str, keys: &[&str]) -> Result<(), Refusal> {
        if object.keys().any(|key| !keys.contains(&key.as_str())) {
            return Err(self.invalid(path, Reason::MemberUnknown));
        }
        Ok(())
    }

    fn extensions<'a>(
        self,
        value: &'a Value,
        path: &str,
    ) -> Result<&'a Map<String, Value>, Refusal> {
        let extensions = self.object(value, path)?;
        for (namespace, value) in extensions {
            self.object(value, &child(path, namespace))?;
        }
        Ok(extensions)
    }
}

fn child(parent: &str, key: &str) -> String {
    format!("{parent}/{}", key.replace('~', "~0").replace('/', "~1"))
}

pub(crate) fn key_provider_pattern(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'.'))
}

pub(crate) fn check(
    manifest: &Manifest,
    members: &BTreeMap<String, &[u8]>,
) -> Result<Vec<BundledSkill>, Refusal> {
    if members.contains_key("hooks.json") {
        return Err(Document("hooks.json").invalid("", Reason::Unsupported));
    }
    if members.keys().any(|path| path.starts_with("hooks/")) {
        return Err(Document("hooks/").invalid("", Reason::Unsupported));
    }
    manifest_document(manifest, members.get("plugin.json").copied())?;
    if let Some(bytes) = members.get("mcp.json") {
        server::check(bytes)?;
    }
    bundled_skills(members)
}

pub(crate) fn bundled_skills(
    members: &BTreeMap<String, &[u8]>,
) -> Result<Vec<BundledSkill>, Refusal> {
    let mut bundled_skills = Vec::new();
    // Archive members are keyed by full path, not by the skill folder name.
    for (path, bytes) in members {
        if let Some(folder) = skill_folder(path) {
            let name = skill_name(path, bytes, folder)?;
            if bundled_skills.len() < REVIEW_MAX_SKILLS {
                bundled_skills.push(BundledSkill {
                    name,
                    path: path.clone(),
                });
            }
        }
    }
    Ok(bundled_skills)
}

fn manifest_document(manifest: &Manifest, bytes: Option<&[u8]>) -> Result<(), Refusal> {
    const DOC: Document<'_> = Document("plugin.json");
    let value = DOC.parse(
        bytes,
        "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
    )?;
    let root = DOC.object(&value, "")?;
    DOC.closed(
        root,
        "",
        &[
            "$schema",
            "name",
            "displayName",
            "description",
            "version",
            "license",
            "author",
            "homepage",
            "repository",
            "privacyPolicyUrl",
            "termsOfServiceUrl",
            "keywords",
            "extensions",
        ],
    )?;
    let name = DOC.string(DOC.required(root, "", "name")?, "/name")?;
    let slug = manifest
        .name
        .rsplit_once('/')
        .and_then(|(_, slug)| slug.strip_prefix("plugin-"));
    if slug != Some(name) {
        return Err(DOC.invalid("/name", Reason::CatalogMismatch));
    }
    for (field, catalog) in [
        ("displayName", manifest.title.as_deref()),
        ("description", Some(manifest.summary.as_str())),
        ("version", Some(manifest.version.as_str())),
        ("license", Some(manifest.license.as_str())),
    ] {
        if let Some(value) = root.get(field) {
            let path = child("", field);
            if Some(DOC.string(value, &path)?) != catalog {
                return Err(DOC.invalid(path, Reason::CatalogMismatch));
            }
        }
    }
    for field in [
        "homepage",
        "repository",
        "privacyPolicyUrl",
        "termsOfServiceUrl",
    ] {
        if let Some(value) = root.get(field) {
            DOC.string(value, &child("", field))?;
        }
    }
    if let Some(value) = root.get("author") {
        let author = DOC.object(value, "/author")?;
        DOC.closed(author, "/author", &["name", "email", "url"])?;
        for (field, value) in author {
            DOC.string(value, &child("/author", field))?;
        }
    }
    if let Some(value) = root.get("keywords") {
        for (i, keyword) in DOC.array(value, "/keywords")?.iter().enumerate() {
            DOC.string(keyword, &format!("/keywords/{i}"))?;
        }
    }
    if let Some(value) = root.get("extensions") {
        DOC.extensions(value, "/extensions")?;
    }
    Ok(())
}

pub(crate) fn skill_folder(path: &str) -> Option<&str> {
    let (folder, file) = path.strip_prefix("skills/")?.split_once('/')?;
    (!folder.is_empty() && file == SKILL_FILE).then_some(folder)
}

fn skill_name(path: &str, bytes: &[u8], folder: &str) -> Result<String, Refusal> {
    let doc = Document(path);
    let name = front_matter_text(doc, &mut skill_document(doc, bytes)?, "name")?;
    if name != folder {
        return Err(doc.invalid("/name", Reason::FolderMismatch));
    }
    Ok(name)
}

/// Check the `SKILL.md` at the archive root of a `kind: "skill"` package.
/// This is a publish check only: versions published before it existed must
/// stay readable, so record verification does not run it.
pub(crate) fn check_skill_package(
    manifest: &Manifest,
    members: &BTreeMap<String, &[u8]>,
) -> Result<(), Refusal> {
    const DOC: Document<'_> = Document(SKILL_FILE);
    let bytes = members
        .get(SKILL_FILE)
        .ok_or_else(|| DOC.invalid("", Reason::MemberMissing))?;
    let mut front = skill_document(DOC, bytes)?;
    let name = front_matter_text(DOC, &mut front, "name")?;
    let slug = manifest.name.rsplit_once('/').map(|(_, slug)| slug);
    // A package first published without the `skill-` prefix keeps its whole name.
    if slug.map(|slug| slug.strip_prefix("skill-").unwrap_or(slug)) != Some(name.as_str()) {
        return Err(DOC.invalid("/name", Reason::CatalogMismatch));
    }
    let description = front_matter_text(DOC, &mut front, "description")?;
    // Trimming only decides emptiness; the limit counts the text as written.
    if description.chars().all(crate::defaults::is_trim_whitespace)
        || description.chars().count() > SKILL_DESCRIPTION_MAX_CHARS
    {
        return Err(DOC.invalid("/description", Reason::LengthOutOfRange));
    }
    Ok(())
}

fn front_matter_text(
    doc: Document<'_>,
    front: &mut BTreeMap<YamlAtom, YamlAtom>,
    key: &str,
) -> Result<String, Refusal> {
    match front.remove(&YamlAtom::Text(key.into())) {
        Some(YamlAtom::Text(text)) => Ok(text),
        Some(YamlAtom::Other(_)) => Err(doc.invalid(child("", key), Reason::WrongType)),
        None => Err(doc.invalid("", Reason::MemberMissing)),
    }
}

/// Read the front matter of any `SKILL.md`, bundled in a plugin or packaged alone.
fn skill_document(
    doc: Document<'_>,
    bytes: &[u8],
) -> Result<BTreeMap<YamlAtom, YamlAtom>, Refusal> {
    let invalid = || doc.invalid("", Reason::FrontMatterInvalid);
    let (opening, rest) = std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.split_once('\n'))
        .ok_or_else(invalid)?;
    if opening.trim_end_matches('\r') != "---" {
        return Err(invalid());
    }
    let mut end = 0;
    for line in rest.split_inclusive('\n') {
        if line.trim_end_matches(['\r', '\n']) == "---" {
            if end > FRONT_MATTER_MAX_BYTES {
                return Err(doc.invalid("", Reason::TooLarge));
            }
            return skill_front_matter(&rest[..end]).ok_or_else(invalid);
        }
        end += line.len();
    }
    Err(invalid())
}

// Only the string values of the `name` and `description` keys matter. Other
// YAML keys can be composite, so converting front matter to JSON would reject
// valid mappings.
#[derive(Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(untagged)]
enum YamlAtom {
    Text(String),
    Other(OtherYaml),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct OtherYaml;

impl<'de> Deserialize<'de> for OtherYaml {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        IgnoredAny::deserialize(deserializer).map(|_| Self)
    }
}

fn skill_front_matter(text: &str) -> Option<BTreeMap<YamlAtom, YamlAtom>> {
    // The parser exposes errors, not warnings. Reject unknown tags explicitly
    // so they cannot be silently ignored when reading front matter.
    let options = serde_saphyr::options! {
        budget: serde_saphyr::budget! { max_anchors: 0, max_aliases: 0 },
        duplicate_keys: serde_saphyr::DuplicateKeyPolicy::Error,
        merge_keys: serde_saphyr::MergeKeyPolicy::AsOrdinary,
        non_finite_float_policy: serde_saphyr::NonFiniteFloatPolicy::PassThrough,
        strict_booleans: true, // YAML 1.2 leaves `yes` and `on` as strings.
        strict_indentation: true,
        reject_unsupported_tags: true,
    };
    serde_saphyr::from_str_with_options(text, options).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_plugins_bundled_skills_use_full_path_order() {
        let manifest = crate::record::parse_manifest(include_bytes!(
            "../tests/vectors/ck-catalog-v1/agent-plugins-v1/valid-skills-only/ck.json"
        ))
        .unwrap();
        let plugin = include_bytes!(
            "../tests/vectors/ck-catalog-v1/agent-plugins-v1/valid-skills-only/plugin.json"
        );
        let members: BTreeMap<String, &[u8]> = BTreeMap::from([
            ("plugin.json".into(), plugin.as_slice()),
            (
                "skills/a/SKILL.md".into(),
                b"---\nname: a\n---\n".as_slice(),
            ),
            (
                "skills/a-b/SKILL.md".into(),
                b"---\nname: a-b\n---\n".as_slice(),
            ),
        ]);
        let skills = check(&manifest, &members).unwrap();
        let got: Vec<_> = skills
            .iter()
            .map(|skill| (skill.name.as_str(), skill.path.as_str()))
            .collect();
        assert_eq!(
            got,
            [("a-b", "skills/a-b/SKILL.md"), ("a", "skills/a/SKILL.md")]
        );
    }
}
