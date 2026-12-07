use super::{persona_refs, CatalogPin, Manifest, RegistryError};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn retain_after_removal(
    pins: &[CatalogPin],
    package: &str,
    mut manifest: impl FnMut(&CatalogPin) -> Result<Manifest, RegistryError>,
) -> Result<BTreeMap<String, Manifest>, RegistryError> {
    let by_name: BTreeMap<_, _> = pins.iter().map(|pin| (pin.name.as_str(), pin)).collect();
    if !by_name.contains_key(package) {
        return Err(crate::mutations::domain(
            "package_not_installed",
            "package is not pinned for this agent",
        ));
    }

    // Walk only from surviving roots. Dependencies exclusively reached from the
    // removed root drop out without needing to read their (possibly revoked) blobs.
    let mut pending: Vec<_> = pins
        .iter()
        .filter(|pin| pin.root && pin.name != package)
        .map(|pin| pin.name.clone())
        .collect();
    let mut kept = BTreeMap::new();
    let mut required_by = BTreeSet::new();
    while let Some(name) = pending.pop() {
        if kept.contains_key(&name) {
            continue;
        }
        let pin = by_name
            .get(name.as_str())
            .ok_or_else(|| RegistryError::Domain {
                code: "pinned_manifest_missing".into(),
                message: "a required package is missing from the installed pin set".into(),
                detail: Some(json!({"package":name})),
            })?;
        let manifest = manifest(pin)?;
        for dependency in manifest
            .requires
            .packages
            .keys()
            .cloned()
            .chain(persona_refs(&manifest).into_iter().map(|r| r.package))
        {
            if dependency == package {
                required_by.insert(name.clone());
            } else {
                pending.push(dependency);
            }
        }
        kept.insert(name, manifest);
    }
    if !required_by.is_empty() {
        return Err(RegistryError::Domain {
            code: "package_required".into(),
            message: "the package is required by another pinned package".into(),
            detail: Some(json!({"required_by":required_by})),
        });
    }
    Ok(kept)
}
