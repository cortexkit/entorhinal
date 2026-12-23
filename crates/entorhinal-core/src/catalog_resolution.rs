//! Adapt local pins and verified manifests to the unchanged catalog resolver.
use crate::catalog_agent::{read_pins, CatalogPin, CatalogSpec};
use crate::{RegistryError, RegistryStore};
use entorhinal_catalog::resolver::{self, BodyRef, RefField, RegistryVersion, Resolution};
use entorhinal_catalog::status::{State, StatusRecord};
use entorhinal_catalog::{
    github_skills::GithubSkillRef,
    record::{Manifest, VerifiedPackage},
    Refusal,
};
use entorhinal_catalog::{key_fingerprint, Kind};
use rusqlite::{params, OptionalExtension};
use serde::Serialize;
use serde_json::{json, Value};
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

#[derive(Clone, Debug)]
pub enum CatalogSubject {
    Install(CatalogSpec),
    Hire(CatalogSpec),
    Upgrade(CatalogSpec),
    UpgradeAll,
}
#[derive(Clone, Debug, Serialize)]
pub struct CatalogResolution {
    pub closure: Vec<CatalogPin>,
    pub resolution: Resolution,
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
fn refusal(code: &str) -> CatalogResolveError {
    CatalogResolveError::Refusal(json!({"code":code}))
}

fn name_kind_mismatch() -> CatalogResolveError {
    CatalogResolveError::Refusal(json!({"code":"name_kind_mismatch","detail":{"field":"kind"}}))
}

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

impl RegistryStore {
    /// Candidates must come from record/archive verification. Held status is the
    /// authoritative eligibility overlay; an unheld candidate is not eligible.
    /// No network or content-store I/O occurs while this read snapshot is held.
    pub fn catalog_resolve(
        &self,
        agent: &str,
        subject: CatalogSubject,
        candidates: &[VerifiedPackage],
        caps: &[String],
    ) -> Result<CatalogResolution, CatalogResolveError> {
        let result = self
            .read(|conn| {
                let run = || -> Result<CatalogResolution, CatalogResolveError> {
                    let status: Option<String> = crate::agent::load_row(conn, agent)
                        .map_err(|e| CatalogResolveError::Store(e.into()))?
                        .map(|row| row.status);
                    if matches!(subject, CatalogSubject::Hire(_)) {
                        if status.is_some() {
                            return Err(refusal("agent_id_taken"));
                        }
                    } else if status.as_deref() != Some("live") {
                        return Err(refusal("gone"));
                    }
                    let pins =
                        read_pins(conn, agent).map_err(|e| CatalogResolveError::Store(e.into()))?;
                    crate::catalog_agent::validate_pins(&pins)
                        .map_err(|e| CatalogResolveError::Store(e.into()))?;
                    if let Some(s) = crate::catalog_agent::blocked_status(conn, &pins).map_err(|e| CatalogResolveError::Store(e.into()))? {
                        return Err(CatalogResolveError::Refusal(json!({"code":if s["state"] == "tombstoned" {"version_tombstoned"} else {"version_revoked"},"name":s["name"],"version":s["version"],"reason":s["reason"]})));
                    }
                    if let CatalogSubject::Upgrade(spec) = &subject {
                        if !pins.iter().any(|p| p.root && p.name == spec.package) {
                            return Err(refusal("root_not_found"));
                        }
                    }
                    let mut registry: BTreeMap<String, Vec<RegistryVersion>> = BTreeMap::new();
                    let mut by_version = BTreeMap::new();
                    let mut dependencies = BTreeMap::new();
                    let mut news = BTreeMap::new();
                    for candidate in candidates {
                        let r = &candidate.record;
                        let m = &candidate.manifest;
                        if r.name != m.name || r.version != m.version {
                            return Err(refusal("record_mismatch"));
                        }
                        if let Some(pin) = pins
                            .iter()
                            .find(|p| p.name == r.name)
                        {
                             if pin.version == r.version {
                                 let d = pin.source.catalog().expect("legacy agent catalog pin");
                                 if d.manifest_sha256 != r.manifest_sha256
                                     || d.archive_sha256 != r.archive_sha256
                                     || Some(d.publisher_fingerprint.clone())
                                        != key_fingerprint(&r.public_key)
                                    || pin.kind != m.kind
                                {
                                    return Err(refusal("record_mismatch"));
                                }
                                dependencies.insert(r.name.clone(), m.requires.packages.clone());
                            } else if pin.kind != m.kind {
                                return Err(name_kind_mismatch());
                            }
                        }
                        let text: Option<String> = conn
                            .query_row(
                                "SELECT canonical FROM catalog_status WHERE name=?1 AND version=?2",
                                params![r.name, r.version],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(|e| CatalogResolveError::Store(e.into()))?;
                        let Some(text) = text else {
                            continue;
                        };
                        let held: StatusRecord =
                            serde_json::from_str(&text).map_err(|_| refusal("status_invalid"))?;
                        news.insert((r.name.clone(),r.version.clone()), serde_json::to_value(&held).unwrap());
                        if held.name != r.name
                            || held.version != r.version
                            || held.archive_sha256 != r.archive_sha256
                            || Some(held.publisher_key.clone()) != key_fingerprint(&r.public_key)
                        {
                            return Err(refusal("record_mismatch"));
                        }
                        if by_version
                            .insert((r.name.clone(), r.version.clone()), candidate)
                            .is_some()
                        {
                            return Err(refusal("record_mismatch"));
                        }
                        let role = m.memory_profile()
                            .map_err(|e| CatalogResolveError::Refusal(serde_json::to_value(e).unwrap()))?
                            .map(|profile| profile.role);
                        let versions = registry.entry(r.name.clone()).or_default();
                        if versions.first().is_some_and(|version| version.kind != m.kind) {
                            return Err(name_kind_mismatch());
                        }
                        // A withdrawn version can't be newly picked, but an agent
                        // already pinned to it keeps it while other packages change.
                        let status = match held.state {
                            State::Revoked if !crate::catalog_agent::status_blocks(&serde_json::to_value(&held).unwrap()) => State::Available,
                            State::Withdrawn if pins.iter().any(|p| p.name == r.name && p.version == r.version) => State::Available,
                            state => state,
                        };
                        versions.push(RegistryVersion {
                            version: r.version.clone(),
                            kind: m.kind,
                            role,
                            status,
                            requires: m.requires.clone(),
                            refs: persona_refs(m),
                        });
                    }
                    if pins.iter().any(|p| !dependencies.contains_key(&p.name)) {
                        return Err(refusal("pinned_manifest_missing"));
                    }
                    let previous = pins
                        .iter()
                        .map(|p| (p.name.clone(), p.version.clone()))
                        .collect();
                    let mut roots: BTreeMap<String, String> = pins
                        .iter()
                        .filter(|p| p.root)
                        .map(|p| {
                            (
                                p.name.clone(),
                                p.range.clone().expect("validated root range"),
                            )
                        })
                        .collect();
                    let subjects = match &subject {
                        CatalogSubject::Install(spec) | CatalogSubject::Hire(spec) | CatalogSubject::Upgrade(spec) => {
                            roots.insert(spec.package.clone(), spec.range.clone());
                            vec![spec.package.clone()]
                        }
                        CatalogSubject::UpgradeAll => roots.keys().cloned().collect(),
                    };
                    let requested = match &subject {
                        CatalogSubject::Install(spec) | CatalogSubject::Hire(spec) | CatalogSubject::Upgrade(spec) => spec.package.as_str(),
                        CatalogSubject::UpgradeAll => "",
                    };
                    let resolution =
                        resolver::resolve_roots(&registry, &roots, &subjects, &previous, caps)
                            .map_err(|e| {
                                if let resolver::ResolveError::KindSlotTaken { first, second } = &e {
                                    let (held, requested) = if first == requested { (second, first) } else { (first, second) };
                                    return CatalogResolveError::Refusal(json!({"code":"kind_slot_taken","detail":{
                                        "kind":Kind::MemoryProfile,"held":held,"requested":requested
                                    }}));
                                }
                                if let resolver::ResolveError::NoMatchingVersion { package: name, ranges } = &e {
                                    let ranges = ranges.iter().map(|r| r.range.parse::<entorhinal_catalog::semver::Range>().expect("validated dependency range")).collect::<Vec<_>>();
                                    let matching = registry.get(name).into_iter().flatten().filter(|v| ranges.iter().all(|range| range.satisfies(&v.version.parse().expect("verified version")))).collect::<Vec<_>>();
                                    if !matching.iter().any(|v| v.status == State::Available) {
                                        if let Some(s) = matching.iter().filter_map(|v| news.get(&(name.clone(),v.version.clone()))).find(|s| crate::catalog_agent::status_blocks(s)) {
                                            return CatalogResolveError::Refusal(json!({"code":if s["state"] == "tombstoned" {"version_tombstoned"} else {"version_revoked"},"name":s["name"],"version":s["version"],"reason":s["reason"]}));
                                        }
                                    }
                                }
                                CatalogResolveError::Refusal(serde_json::to_value(e).unwrap())
                            })?;
                    let mut closure = Vec::new();
                    for (name, version) in &resolution.picks {
                        let package = by_version[&(name.clone(), version.clone())];
                        closure.push(CatalogPin {
                            name: name.clone(),
                            version: version.clone(),
                            kind: package.manifest.kind,
                            role: registry[name].iter().find(|entry| entry.version == *version).and_then(|entry| entry.role),
                            source: crate::catalog_pin_source::PinSource::Catalog(crate::catalog_pin_source::CatalogDigests {
                                manifest_sha256: package.record.manifest_sha256.clone(),
                                archive_sha256: package.record.archive_sha256.clone(),
                                publisher_fingerprint: key_fingerprint(&package.record.public_key)
                                    .ok_or_else(|| refusal("record_mismatch"))?,
                            }),
                            root: roots.contains_key(name),
                            range: roots.get(name).cloned(),
                        });
                    }
                    let slot_conflict =
                        crate::catalog_agent::kind_slot_conflict(&closure, requested);
                    if let Some(conflict) = slot_conflict {
                        return Err(CatalogResolveError::Refusal(
                            json!({"code":"kind_slot_taken","detail":conflict}),
                        ));
                    }
                    if matches!(subject, CatalogSubject::Hire(_)) {
                        let root = closure.iter().find(|pin| pin.name == requested)
                            .ok_or_else(|| refusal("package_not_found"))?;
                        if root.kind != Kind::Persona {
                            return Err(CatalogResolveError::Refusal(json!({"code":"kind_not_allowed","detail":{"field":"spec.package","name":requested,"kind":root.kind}})));
                        }
                    }
                    // Standalone memory profiles are not resolved for agent roots;
                    // a persona may still bring its agent profile as a dependency.
                    if let Some(pin) = closure.iter().find(|pin| pin.root && pin.kind == Kind::MemoryProfile) {
                        return Err(CatalogResolveError::Refusal(
                            json!({"code":"kind_not_yet_supported","package":pin.name}),
                        ));
                    }
                    Ok(CatalogResolution {
                        closure,
                        resolution,
                    })
                };
                Ok(run())
            })
            .map_err(CatalogResolveError::Store)?;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        catalog::CatalogWriteError,
        catalog_agent::{
            tests::{agent, pin},
            PinWriteRequest,
        },
        catalog_pin_source::{CatalogDigests, PinSource},
        catalog_trust::{CatalogStatus, TrustWrite},
        mutations::tests::Fixture,
    };

    const A: &str = "@acme/a";
    const B: &str = "@acme/b";
    const C: &str = "@acme/c";
    const D: &str = "@acme/d";

    fn candidate(name: &str, version: &str) -> VerifiedPackage {
        VerifiedPackage {
            record: serde_json::from_value(json!({
                "schema":"ck-record/v1","name":name,"version":version,
                "manifest_sha256":"11".repeat(32),"archive_sha256":"22".repeat(32),
                "archive_bytes":1,"public_key":"44".repeat(32),"log_head":null,
            }))
            .unwrap(),
            manifest: serde_json::from_value(json!({
                "schema":"ck-package/v1","name":name,"version":version,"kind":"skill",
                "summary":"stand-in","license":"MIT","source":"https://example.invalid/",
                "requires":{"capabilities":[],"packages":{}},"files":[],"body":{},
            }))
            .unwrap(),
            canonical_record: String::new(),
            bundled_skills: vec![],
        }
    }

    fn set_status(store: &RegistryStore, name: &str, version: &str, state: &str, sequence: u64) {
        let time = "2026-01-01T00:00:00Z";
        let canonical = json!({
            "schema":"ck-status/v1","registry_key_id":"test","name":name,"version":version,
            "archive_sha256":"22".repeat(32),
            "publisher_key":key_fingerprint(&"44".repeat(32)).unwrap(),
            "sequence":sequence,"state":state,"reason":"notice","compromise_from":null,
            "published_at":time,"changed_at":time,
        })
        .to_string();
        store
            .catalog_trust_transaction::<_, CatalogWriteError>("@acme", |registry, _, _| {
                Ok((
                    (),
                    TrustWrite {
                        statuses: vec![CatalogStatus {
                            name: name.into(),
                            version: version.into(),
                            registry_url: registry.url.clone(),
                            sequence,
                            changed_at: time.into(),
                            published_at: time.into(),
                            signer_index: 0,
                            canonical,
                            signature: "test".into(),
                            starter_proof: None,
                        }],
                        ..Default::default()
                    },
                ))
            })
            .unwrap();
    }

    #[test]
    fn catalog_resolution_keeps_a_held_withdrawn_pin_but_never_picks_another() {
        let f = Fixture::new("resolve-held-withdrawn");
        let store = &f.store;
        store
            .catalog_registry_add(
                "https://catalog.example",
                &["@acme".into()],
                false,
                &[entorhinal_catalog::registry::RegistryRoot {
                    root_id: "root-test".into(),
                    public_key: "11".repeat(32),
                }],
                1,
            )
            .unwrap();
        let agent = agent(store);
        let held = |name| {
            let mut pin = pin(name, "1.0.0", true);
            pin.source = PinSource::Catalog(CatalogDigests {
                manifest_sha256: "11".repeat(32),
                archive_sha256: "22".repeat(32),
                publisher_fingerprint: key_fingerprint(&"44".repeat(32)).unwrap(),
            });
            pin
        };
        // Current stores no longer have per-agent pins, but the resolver still
        // reads them. Recreate the tables as the last schema that had them.
        store
            .apply_entry("fixture.agent-pins", "{}", "test", None, |tx| {
                tx.execute_batch(
                    "CREATE TABLE catalog_pin_set(agent_id TEXT PRIMARY KEY, pin_digest TEXT NOT NULL);
                     CREATE TABLE catalog_pin(agent_id TEXT NOT NULL, name TEXT NOT NULL,
                         version TEXT NOT NULL, kind TEXT NOT NULL, manifest_sha256 TEXT NOT NULL,
                         archive_sha256 TEXT NOT NULL, publisher_fingerprint TEXT NOT NULL,
                         root INTEGER NOT NULL, range TEXT, role TEXT,
                         PRIMARY KEY(agent_id,name));",
                )
            })
            .unwrap();
        store
            .with_principal("test")
            .catalog_set_pins(
                PinWriteRequest {
                    agent_id: agent.clone(),
                    pins: vec![held(A), held(B)],
                    request_key: None,
                },
                1,
            )
            .unwrap();
        let mut candidates = Vec::new();
        for (name, version, state) in [
            (A, "1.0.0", "withdrawn"),
            (B, "1.0.0", "available"),
            (B, "1.1.0", "available"),
            (B, "1.2.0", "withdrawn"),
            (C, "1.0.0", "available"),
            (D, "1.0.0", "withdrawn"),
        ] {
            set_status(store, name, version, state, 1);
            candidates.push(candidate(name, version));
        }
        let spec = |package: &str, range: &str| CatalogSpec {
            package: package.into(),
            range: range.into(),
        };
        let resolve = |subject| {
            store
                .catalog_resolve(&agent, subject, &candidates, &[])
                .map(|resolved| {
                    resolved
                        .closure
                        .into_iter()
                        .map(|pin| (pin.name, pin.version))
                        .collect::<Vec<_>>()
                })
        };
        let versions = |rows: &[(&str, &str)]| {
            rows.iter()
                .map(|(name, version)| ((*name).to_owned(), (*version).to_owned()))
                .collect::<Vec<_>>()
        };
        let refused = |subject| match resolve(subject) {
            Err(CatalogResolveError::Refusal(detail)) => detail["code"].clone(),
            other => panic!("expected a refusal, got {other:?}"),
        };

        assert_eq!(
            resolve(CatalogSubject::Upgrade(spec(B, "^1"))).unwrap(),
            versions(&[(A, "1.0.0"), (B, "1.1.0")])
        );
        assert_eq!(
            resolve(CatalogSubject::Install(spec(C, "^1"))).unwrap(),
            versions(&[(A, "1.0.0"), (B, "1.0.0"), (C, "1.0.0")])
        );
        assert_eq!(
            refused(CatalogSubject::Install(spec(D, "^1"))),
            "no_matching_version"
        );
        assert_eq!(
            refused(CatalogSubject::Upgrade(spec(B, "=1.2.0"))),
            "no_matching_version"
        );

        set_status(store, A, "1.0.0", "tombstoned", 2);
        assert_eq!(
            refused(CatalogSubject::Upgrade(spec(B, "^1"))),
            "version_tombstoned"
        );
    }
}
