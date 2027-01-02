//! Unsigned package checks used before asking a publisher to authorize signing.
use crate::{
    archive, changelog, jcs, names, record, sha256_hex, theme, Kind, Refusal, RefusalCode,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

mod app_commands;
pub use app_commands::{AbilityRefusal, ReviewedAbility};

pub struct CheckedArchive {
    pub manifest: record::Manifest,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub archive_bytes: u64,
    pub flow_version: Option<u64>,
}

#[derive(Debug)]
pub enum PublisherRefusal {
    Catalog(Refusal),
    Ability(AbilityRefusal),
    /// A plugin or skill package. The refusal's `document`, `field` and `reason`
    /// are the registry's whole error detail, which does not repeat `code`.
    Plugin(Refusal),
    Theme {
        package: Option<String>,
        problems: Vec<theme::Problem>,
    },
}

/// Verify the catalog and review any command declaration using the same archive members.
pub fn check_for_publisher(
    archive_bytes: &[u8],
    scope: &str,
) -> Result<(CheckedArchive, Option<ReviewedAbility>), PublisherRefusal> {
    let members = archive_members(archive_bytes).map_err(PublisherRefusal::Catalog)?;
    let checked = check_members(archive_bytes, scope, &members)?;
    let ability = if checked.manifest.kind == Kind::Ability {
        let path = checked.manifest.body["ability"]["manifest"]
            .as_str()
            .expect("checked ability lists its manifest");
        app_commands::review(members[path], &checked.manifest).map_err(PublisherRefusal::Ability)?
    } else {
        None
    };
    Ok((checked, ability))
}

/// Check everything that can be decided locally without a signature or registry state.
/// Registry rate limits, key grants, quotas and version reservations remain remote checks.
pub fn check(archive_bytes: &[u8], scope: &str) -> Result<CheckedArchive, Refusal> {
    let members = archive_members(archive_bytes)?;
    check_members(archive_bytes, scope, &members).map_err(|error| match error {
        PublisherRefusal::Catalog(error) | PublisherRefusal::Plugin(error) => error,
        PublisherRefusal::Theme { problems, .. } => problems.first().map_or_else(
            || Refusal::new(RefusalCode::ManifestInvalid),
            |problem| Refusal::field(RefusalCode::ManifestInvalid, &problem.file),
        ),
        PublisherRefusal::Ability(_) => unreachable!("ability commands are checked separately"),
    })
}

impl From<Refusal> for PublisherRefusal {
    fn from(error: Refusal) -> Self {
        Self::Catalog(error)
    }
}

fn archive_members(archive_bytes: &[u8]) -> Result<BTreeMap<String, &[u8]>, Refusal> {
    if archive_bytes.len() > archive::ARCHIVE_MAX {
        return Err(Refusal::new(RefusalCode::ArchiveTooLarge));
    }
    archive::read(archive_bytes).map_err(|e| Refusal::new(e.code))
}

fn check_members(
    archive_bytes: &[u8],
    scope: &str,
    members: &BTreeMap<String, &[u8]>,
) -> Result<CheckedArchive, PublisherRefusal> {
    let manifest_bytes = members
        .get("ck.json")
        .ok_or_else(|| Refusal::field(RefusalCode::ManifestInvalid, "ck.json"))?;
    let value = record::manifest_value(manifest_bytes)?;
    if value["kind"] == "theme" {
        theme::check_members(&value, members).map_err(|problems| PublisherRefusal::Theme {
            package: value["name"].as_str().map(str::to_owned),
            problems,
        })?;
    }
    let manifest = record::parse_manifest_for_publish(value).map_err(|(error, agent_format)| {
        if agent_format {
            PublisherRefusal::Plugin(error)
        } else {
            PublisherRefusal::Catalog(error)
        }
    })?;
    let mapped = names::map_name(&manifest.name).map_err(|e| Refusal::new(e.code))?;
    if format!("@{}", mapped.scope) != scope {
        return Err(Refusal::field(RefusalCode::RecordMismatch, "scope").into());
    }
    let mut listed = BTreeSet::new();
    for file in &manifest.files {
        if members.get(&file.path).is_none_or(|bytes| {
            bytes.len() as u64 != file.bytes || sha256_hex(bytes) != file.sha256
        }) {
            return Err(Refusal::field(RefusalCode::FilesMismatch, &file.path).into());
        }
        listed.insert(file.path.as_str());
    }
    for path in members.keys() {
        if path != "ck.json" && !listed.contains(path.as_str()) {
            return Err(Refusal::field(RefusalCode::FilesMismatch, path).into());
        }
    }
    if manifest.kind == Kind::Plugin {
        crate::plugin::check(&manifest, members).map_err(PublisherRefusal::Plugin)?;
    }
    if manifest.kind == Kind::Skill {
        crate::plugin::check_skill_package(&manifest, members).map_err(PublisherRefusal::Plugin)?;
    }
    if manifest.kind == Kind::Role {
        record::validate_role_contract(&manifest.body)?;
    }
    if manifest.kind == Kind::Ability {
        let invalid = |field| Refusal::field(RefusalCode::ManifestInvalid, field);
        let namespace = manifest.body["ability"]["namespace"]
            .as_str()
            .ok_or_else(|| invalid("body.ability.namespace"))?;
        if !record::ability_guide_text(&manifest, members)?.contains(namespace) {
            return Err(invalid("body.capability.guide").into());
        }
    }
    let flow_version = if manifest.kind == Kind::Flow {
        let flow = members
            .get(manifest.body["manifest"].as_str().unwrap_or_default())
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .and_then(|text| jcs::parse(text).ok())
            .ok_or_else(|| Refusal::field(RefusalCode::RecordMismatch, "flow.json"))?;
        if flow["id"] != mapped.id {
            return Err(Refusal::field(RefusalCode::FlowIdMismatch, "flow.json id").into());
        }
        Some(
            crate::positive(&flow["version"])
                .ok_or_else(|| Refusal::field(RefusalCode::RecordInvalid, "flow_version"))?,
        )
    } else {
        None
    };
    if let Some(bytes) = members.get(changelog::CHANGELOG_FILE) {
        changelog::parse(bytes, &manifest.version)?;
    }
    Ok(CheckedArchive {
        manifest,
        manifest_sha256: sha256_hex(manifest_bytes),
        archive_sha256: sha256_hex(archive_bytes),
        archive_bytes: archive_bytes.len() as u64,
        flow_version,
    })
}

impl CheckedArchive {
    pub fn record(&self, public_key: &str) -> record::Record {
        record::Record {
            schema: "ck-record/v1".into(),
            name: self.manifest.name.clone(),
            version: self.manifest.version.clone(),
            manifest_sha256: self.manifest_sha256.clone(),
            archive_sha256: self.archive_sha256.clone(),
            archive_bytes: self.archive_bytes,
            public_key: public_key.into(),
            log_head: Value::Null,
            flow_version: self.flow_version,
        }
    }
}
