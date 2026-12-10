//! GitHub skill references and the canonical hash of a skill folder.

use std::fmt::Write as _;

use serde_json::{Map, Value};

use crate::{is_hex, sha256_hex, Refusal, RefusalCode};

const REFERENCE_FIELDS: [&str; 3] = ["skill", "commit", "content_sha256"];
pub(crate) const PREFIX: &str = "github:";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GithubSkillRef {
    pub skill: String,
    pub commit: String,
    pub content_sha256: String,
}

impl GithubSkillRef {
    /// Validate a standalone reference, as in a plugin's `body.skills` array.
    pub fn parse(value: &Value) -> Result<Self, Refusal> {
        let item = value
            .as_object()
            .ok_or_else(|| Refusal::field(RefusalCode::ManifestInvalid, "body.skills"))?;
        if let Some(key) = item
            .keys()
            .find(|k| !REFERENCE_FIELDS.contains(&k.as_str()))
        {
            return Err(invalid_member(key));
        }
        Self::parse_members(item)
    }

    /// Parse the three reference members after the enclosing body has checked its keys.
    pub(crate) fn parse_members(item: &Map<String, Value>) -> Result<Self, Refusal> {
        let skill = member(item, "skill", valid_name)?;
        let commit = member(item, "commit", |s| is_hex(s, 40))?;
        let content_sha256 = member(item, "content_sha256", |s| is_hex(s, 64))?;
        Ok(Self {
            skill: skill.into(),
            commit: commit.into(),
            content_sha256: content_sha256.into(),
        })
    }
}

fn invalid_member(key: &str) -> Refusal {
    Refusal::field(RefusalCode::ManifestInvalid, format!("body.skills[].{key}"))
}

fn member<'a>(
    item: &'a Map<String, Value>,
    key: &str,
    valid: impl FnOnce(&str) -> bool,
) -> Result<&'a str, Refusal> {
    item.get(key)
        .and_then(Value::as_str)
        .filter(|s| valid(s))
        .ok_or_else(|| invalid_member(key))
}

fn valid_name(name: &str) -> bool {
    let Some((repo, skill)) = name.strip_prefix(PREFIX).and_then(|s| s.split_once('#')) else {
        return false;
    };
    let Some((owner, repo)) = repo.split_once('/') else {
        return false;
    };
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let bounded = |s: &str, max| {
        s.len() <= max
            && s.bytes().next().is_some_and(alnum)
            && s.bytes().next_back().is_some_and(alnum)
            && s.bytes().all(|b| alnum(b) || b == b'-')
    };
    bounded(owner, 39)
        && !owner.contains("--")
        && (1..=100).contains(&repo.len())
        && !matches!(repo, "." | "..")
        && repo.bytes().all(|b| alnum(b) || b"._-".contains(&b))
        && bounded(skill, 64)
}

#[derive(Debug, PartialEq, Eq)]
pub struct GithubSkillContent {
    pub listing: String,
    pub content_sha256: String,
}

/// Hash the files of an already selected skill folder, without consulting the filesystem.
/// Each entry is `(relative UTF-8 path, Git file mode, file bytes)`.
pub fn hash_folder(entries: &[(&str, &str, &[u8])]) -> Result<GithubSkillContent, Refusal> {
    let unsupported = || Refusal::new(RefusalCode::SkillSourceUnsupported);
    let mut entries = entries.to_vec();
    entries.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    if !entries.iter().any(|entry| entry.0 == "SKILL.md") {
        return Err(unsupported());
    }
    let mut listing = String::new();
    let mut previous = None;
    for (path, mode, bytes) in entries {
        if !matches!(mode, "100644" | "100755")
            || path.bytes().any(|b| b.is_ascii_control())
            || path.split('/').any(|p| matches!(p, "" | "." | ".."))
            || previous == Some(path)
        {
            return Err(unsupported());
        }
        writeln!(listing, "{mode} {} {path}", sha256_hex(bytes)).expect("writing to String");
        previous = Some(path);
    }
    Ok(GithubSkillContent {
        content_sha256: sha256_hex(&listing),
        listing,
    })
}
