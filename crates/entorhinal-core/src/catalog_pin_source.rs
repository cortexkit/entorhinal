use entorhinal_catalog::github_skills::GithubSkillRef;
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const SHARED_OP: &str = "catalog.install.github";
pub const PREFIX: &str = "github:";

/// Both pin types flatten these mutually exclusive forms. Catalog pins keep
/// their original digest fields and only GitHub pins carry a source tag.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PinSource {
    Catalog(CatalogDigests),
    Github(GithubSource),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogDigests {
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub publisher_fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubSource {
    source: GithubTag,
    pub repository: String,
    pub skill: String,
    pub content_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GithubTag {
    Github,
}

impl PinSource {
    pub fn catalog(&self) -> Option<&CatalogDigests> {
        match self {
            Self::Catalog(digests) => Some(digests),
            Self::Github(_) => None,
        }
    }

    pub fn github(&self) -> Option<&GithubSource> {
        match self {
            Self::Github(skill) => Some(skill),
            Self::Catalog(_) => None,
        }
    }
}

impl GithubSource {
    pub(crate) fn new(repository: String, skill: String, content_sha256: String) -> Self {
        Self {
            source: GithubTag::Github,
            repository,
            skill,
            content_sha256,
        }
    }

    pub(crate) fn from_ref(reference: &GithubSkillRef) -> Option<Self> {
        let (repository, skill) = reference.skill.strip_prefix(PREFIX)?.split_once('#')?;
        Some(Self::new(
            repository.into(),
            skill.into(),
            reference.content_sha256.clone(),
        ))
    }

    pub(crate) fn valid(&self, name: &str, commit: &str) -> bool {
        name == format!("{PREFIX}{}#{}", self.repository, self.skill)
            && GithubSkillRef::parse(
                &json!({"skill":name,"commit":commit,"content_sha256":self.content_sha256}),
            )
            .is_ok()
    }
}
