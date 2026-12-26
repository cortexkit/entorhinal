//! Adapt local pins and verified manifests to the unchanged catalog resolver.
use crate::catalog_agent::CatalogPin;
use crate::RegistryError;
use entorhinal_catalog::resolver::{self, BodyRef, RefField};
use entorhinal_catalog::status::State;
use entorhinal_catalog::{github_skills::GithubSkillRef, record::Manifest, Kind, Refusal};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

mod removal;
pub(crate) use removal::retain_after_removal;

pub fn resolve_install_roots(
    mut registry: BTreeMap<String, Vec<resolver::RegistryVersion>>,
    roots: &BTreeMap<String, String>,
    subjects: &[String],
    held: &BTreeMap<String, String>,
    caps: &[String],
) -> Result<BTreeMap<String, String>, resolver::ResolveError> {
    use entorhinal_catalog::record::Requires;

    // Resolve the packages together without treating the fleet as a single
    // agent. Individual persona references still have their role checked.
    const SET: &str = "\0catalog-install";
    let ranges = resolver::synthetic_root_ranges(&registry, roots, subjects, held)?;
    registry.insert(
        SET.into(),
        vec![resolver::RegistryVersion {
            version: "0.0.0".into(),
            kind: Kind::Skill,
            role: None,
            status: State::Available,
            requires: Requires {
                capabilities: vec![],
                packages: ranges,
            },
            refs: vec![],
        }],
    );
    let mut resolution = resolver::resolve(
        &registry,
        &resolver::Root {
            package: SET.into(),
            range: "*".into(),
        },
        caps,
        None,
    )
    .map_err(|mut error| {
        let source = format!("{SET}@0.0.0");
        match &mut error {
            resolver::ResolveError::RangeConflict { ranges, .. }
            | resolver::ResolveError::NoMatchingVersion { ranges, .. } => {
                for constraint in ranges {
                    if constraint.requested_by == source {
                        constraint.requested_by = "(root)".into();
                    }
                }
            }
            resolver::ResolveError::RangeInvalid { requested_by, .. }
                if *requested_by == source =>
            {
                *requested_by = "(root)".into();
            }
            _ => {}
        }
        error
    })?;
    resolution.picks.remove(SET);
    Ok(resolution.picks)
}

#[derive(Debug)]
pub enum CatalogResolveError {
    Store(RegistryError),
    Refusal(Value),
}
impl std::fmt::Display for CatalogResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for CatalogResolveError {}

pub fn persona_refs(manifest: &Manifest) -> Vec<BodyRef> {
    if manifest.kind != Kind::Persona {
        return vec![];
    }
    let mut refs = Vec::new();
    if let Some(name) = manifest.body["memory_profile"].as_str() {
        refs.push(BodyRef {
            field: RefField::MemoryProfile,
            package: name.into(),
        });
    }
    if let Some(delegates) = manifest.body["delegates_to"].as_object() {
        refs.extend(
            delegates
                .values()
                .filter_map(Value::as_str)
                .map(|name| BodyRef {
                    field: RefField::DelegatesTo,
                    package: name.into(),
                }),
        );
    }
    refs
}

/// Resolve unversioned dependency edges from the selected catalog manifests,
/// using installed or explicitly selected commits instead of the starting pins.
pub fn github_leaves<'a>(
    manifests: impl IntoIterator<Item = &'a Manifest>,
    held: impl IntoIterator<Item = &'a CatalogPin>,
) -> Result<Vec<(CatalogPin, BTreeSet<String>)>, Refusal> {
    let existing = held
        .into_iter()
        .filter_map(|pin| {
            let github = pin.source.github()?;
            Some((
                pin.name.clone(),
                resolver::GithubSkillPin {
                    commit: pin.version.clone(),
                    content_sha256: github.content_sha256.clone(),
                },
            ))
        })
        .collect();
    Ok(resolver::resolve_github_skills(manifests, &existing)?
        .into_iter()
        .map(|(name, leaf)| {
            let pin = CatalogPin::github(
                &GithubSkillRef {
                    skill: name,
                    commit: leaf.pin.commit,
                    content_sha256: leaf.pin.content_sha256,
                },
                false,
            );
            (pin, leaf.declared_by)
        })
        .collect())
}
