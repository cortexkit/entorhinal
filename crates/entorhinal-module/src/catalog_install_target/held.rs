use super::semver;
use super::{
    Candidates, CatalogGeneration, CatalogPin, HandlerError, InstallSelection, Requirements, Work,
};
use entorhinal_catalog::record::{self, Manifest};
use entorhinal_core::catalog_agent::PreparedPackage;
use entorhinal_core::catalog_blob::{blob_root, read_verified};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Release<'a> {
    pub version: &'a str,
    pub requires: Option<&'a BTreeMap<String, String>>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Holds {
    pub kept: BTreeMap<String, Vec<String>>,
    pub omitted: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Conflict<'a> {
    pub package: &'a str,
    pub dependency: Option<String>,
}

pub(super) fn find<'a>(
    named: &BTreeMap<&str, Release<'_>>,
    active: &BTreeMap<&'a str, Release<'_>>,
    missing: &BTreeMap<String, Vec<String>>,
) -> Result<Holds, Conflict<'a>> {
    let mut result = Holds::default();
    for (name, tokens) in missing {
        if active.contains_key(name.as_str()) {
            result.kept.insert(name.clone(), tokens.clone());
        } else {
            result.omitted.insert(name.clone(), tokens.clone());
        }
    }
    loop {
        let mut next = BTreeMap::new();
        // The old release may need dependencies that the new release can do
        // without. Reuse the named dependency only if it still fits.
        for (name, tokens) in &result.kept {
            let (&name, release) = active.get_key_value(name.as_str()).expect("active hold");
            for (dependency, range) in requirements(name, release)? {
                if result.kept.contains_key(dependency)
                    || named
                        .get(dependency.as_str())
                        .is_some_and(|p| fits(dependency, range, p))
                {
                    continue;
                }
                if !active.contains_key(dependency.as_str()) {
                    return Err(Conflict {
                        package: name,
                        dependency: Some(dependency.clone()),
                    });
                }
                next.entry(dependency.clone())
                    .or_insert_with(|| tokens.clone());
            }
        }
        // Conversely, keeping a dependency can strand a package that needs a
        // newer version of it. Keep that package's active release if it has one.
        for (&name, release) in named {
            if result.kept.contains_key(name) || result.omitted.contains_key(name) {
                continue;
            }
            for (dependency, range) in release.requires.into_iter().flatten() {
                if let Some(tokens) = result.kept.get(dependency) {
                    if !fits(dependency, range, &active[dependency.as_str()]) {
                        if active.contains_key(name) {
                            next.entry(name.to_owned())
                                .or_insert_with(|| tokens.clone());
                        } else {
                            result.omitted.insert(name.to_owned(), tokens.clone());
                        }
                        break;
                    }
                }
            }
        }
        if next.is_empty() {
            break;
        }
        result.kept.extend(next);
    }
    for name in result.kept.keys() {
        let (&name, release) = active.get_key_value(name.as_str()).expect("active hold");
        for (dependency, range) in requirements(name, release)? {
            let release = if result.kept.contains_key(dependency) {
                active.get(dependency.as_str())
            } else if result.omitted.contains_key(dependency) {
                None
            } else {
                named.get(dependency.as_str())
            };
            if !release.is_some_and(|p| fits(dependency, range, p)) {
                return Err(Conflict {
                    package: name,
                    dependency: Some(dependency.clone()),
                });
            }
        }
    }
    Ok(result)
}

fn requirements<'a, 'r>(
    name: &'a str,
    release: &Release<'r>,
) -> Result<&'r BTreeMap<String, String>, Conflict<'a>> {
    release.requires.ok_or(Conflict {
        package: name,
        dependency: None,
    })
}

fn fits(name: &str, range: &str, release: &Release<'_>) -> bool {
    if name.starts_with(super::GITHUB) {
        // GitHub skills name the source, not a semver range on its commit.
        return true;
    }
    release
        .version
        .parse::<semver::Version>()
        .is_ok_and(|version| {
            range
                .parse::<semver::Range>()
                .is_ok_and(|range| range.satisfies(&version))
        })
}

#[cfg(test)]
mod tests;

#[derive(Default)]
pub(super) struct Active {
    pub manifests: BTreeMap<String, Manifest>,
    archives: BTreeSet<String>,
}

impl Work {
    pub(super) async fn active_inputs(&self, pins: &[CatalogPin]) -> Result<Active, HandlerError> {
        if pins.is_empty() {
            return Ok(Active::default());
        }
        let pins = pins.to_vec();
        self.db(move |store| {
            let folder = store.store_folder();
            let root = blob_root(folder);
            let mut active = Active::default();
            for pin in pins {
                let Some(digests) = pin.source.catalog() else {
                    continue;
                };
                if let Ok(bytes) = read_verified(folder, &digests.manifest_sha256) {
                    if let Ok(manifest) = record::parse_manifest(&bytes) {
                        active.manifests.insert(pin.name.clone(), manifest);
                    }
                }
                if root.join(&digests.archive_sha256).is_file() {
                    active.archives.insert(pin.name);
                }
            }
            Ok(active)
        })
        .await
    }

    pub(super) async fn verify_held(
        &self,
        active: &CatalogGeneration,
        inputs: &Active,
        held: &BTreeMap<String, Vec<String>>,
        candidates: &mut Candidates,
    ) -> Result<Vec<PreparedPackage>, HandlerError> {
        let mut packages = Vec::new();
        let mut trusts = BTreeMap::new();
        for pin in active
            .closure
            .iter()
            .filter(|pin| held.contains_key(&pin.name))
        {
            if pin.source.github().is_some() {
                packages.push(super::prepared_package(pin, None));
                continue;
            }
            if !inputs.archives.contains(&pin.name) {
                return Err(HandlerError::new(
                    "blob_unknown",
                    format!(
                        "held package {}@{} has no local archive",
                        pin.name, pin.version
                    ),
                ));
            }
            let key = (pin.name.clone(), pin.version.clone());
            if !candidates.contains_key(&key) {
                let (scope, _) = pin.name.split_once('/').expect("verified pin name");
                let trust = match trusts.entry(scope) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(self.trust(scope.into()).await?)
                    }
                };
                let verified = trust
                    .verify_install_version(&pin.name, &pin.version, true, None)
                    .await?;
                candidates.insert(key.clone(), verified);
            }
            let candidate = &candidates[&key];
            if super::package_pin(&candidate.0, pin.root)? != *pin {
                return Err(HandlerError::new(
                    "install_lock_mismatch",
                    format!(
                        "{}@{} no longer matches the active pin",
                        pin.name, pin.version
                    ),
                ));
            }
            let mut package = super::prepared_package(pin, Some(candidate));
            // Approval was checked when the active release was installed.
            // The held version does not acquire any new publisher privileges.
            package.trust = "trusted".into();
            package.root_certified = active
                .publisher_facts
                .iter()
                .any(|fact| fact.name == pin.name && fact.first_party);
            packages.push(package);
        }
        Ok(packages)
    }
}

pub(super) fn plan(
    selection: &InstallSelection,
    candidates: &Candidates,
    requires: &mut Requirements,
    active: &[CatalogPin],
    active_requires: &Requirements,
    inputs: &Active,
    missing: &BTreeMap<String, Vec<String>>,
) -> Result<Holds, HandlerError> {
    let active_ranges: BTreeMap<_, _> = active
        .iter()
        .map(|pin| {
            (
                pin.name.as_str(),
                ranges(inputs.manifests.get(&pin.name), active_requires, pin),
            )
        })
        .collect();
    let named_ranges: BTreeMap<_, _> = selection
        .closure
        .iter()
        .map(|pin| {
            let manifest = candidates
                .get(&(pin.name.clone(), pin.version.clone()))
                .map(|(p, _)| &p.manifest);
            (pin.name.as_str(), ranges(manifest, requires, pin))
        })
        .collect();
    let holds = find(
        &releases(&selection.closure, &named_ranges),
        &releases(active, &active_ranges),
        missing,
    )
    .map_err(|conflict| match conflict.dependency {
        Some(dependency) => missing_dependency(conflict.package, &dependency),
        None => HandlerError::new(
            "blob_unknown",
            format!("held package {} has no local manifest", conflict.package),
        ),
    })?;
    for name in holds.kept.keys() {
        let edges = active_ranges[name.as_str()]
            .as_ref()
            .expect("verified hold");
        requires.insert(name.clone(), edges.keys().cloned().collect());
    }
    Ok(holds)
}

fn releases<'a>(
    pins: &'a [CatalogPin],
    ranges: &'a BTreeMap<&str, Option<BTreeMap<String, String>>>,
) -> BTreeMap<&'a str, Release<'a>> {
    pins.iter()
        .map(|pin| {
            (
                pin.name.as_str(),
                Release {
                    version: &pin.version,
                    requires: ranges[pin.name.as_str()].as_ref(),
                },
            )
        })
        .collect()
}

pub(super) fn require_dependencies(
    kept: &BTreeMap<String, Vec<String>>,
    requires: &Requirements,
    packages: &[PreparedPackage],
) -> Result<(), HandlerError> {
    for name in kept.keys() {
        for dependency in &requires[name] {
            if !packages
                .iter()
                .any(|package| &package.pin.name == dependency)
            {
                return Err(missing_dependency(name, dependency));
            }
        }
    }
    Ok(())
}

fn missing_dependency(name: &str, dependency: &str) -> HandlerError {
    HandlerError::new(
        "no_matching_version",
        format!("held package {name} has no usable release of {dependency}"),
    )
}

pub(super) fn ranges(
    manifest: Option<&Manifest>,
    requires: &Requirements,
    pin: &CatalogPin,
) -> Option<BTreeMap<String, String>> {
    let mut ranges = if pin.source.catalog().is_some() {
        manifest?.requires.packages.clone()
    } else {
        BTreeMap::new()
    };
    for dependency in requires
        .get(&pin.name)
        .into_iter()
        .flatten()
        .filter(|name| name.starts_with(super::GITHUB))
    {
        ranges.insert(dependency.clone(), "*".into());
    }
    Some(ranges)
}
