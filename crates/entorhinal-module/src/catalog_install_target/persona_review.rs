use super::{Candidates, Change, InstallSelection, Kind, PreparedPackage};
use crate::catalog_consumer::CheckedFlowSection;
use entorhinal_catalog::record::Manifest;
use entorhinal_core::catalog_agent::{PersonaFlowSection, PersonaReview};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct PersonaClosure<'a> {
    summary: &'a str,
    packages: Vec<Package<'a>>,
}

struct Package<'a> {
    prepared: &'a PreparedPackage,
    manifest: Option<&'a Manifest>,
    present: bool,
}

impl Package<'_> {
    fn status(&self) -> &'static str {
        if self.present {
            "present"
        } else {
            "added"
        }
    }

    fn row(&self) -> Value {
        let pin = &self.prepared.pin;
        if let Some(skill) = pin.source.github() {
            return json!({"name":pin.name,"kind":pin.kind,"status":self.status(),
                "commit":pin.version,"content_sha256":skill.content_sha256});
        }
        let manifest = self
            .manifest
            .expect("resolved catalog pin has a verified manifest");
        let mut row = json!({"name":pin.name,"version":pin.version,"kind":pin.kind,
            "summary":manifest.summary,"status":self.status()});
        if pin.kind == Kind::Persona {
            if let Some(extends) = manifest.body.get("extends") {
                row["extends"] = extends.clone();
            }
        }
        row
    }
}

impl<'a> PersonaClosure<'a> {
    pub(super) fn new(
        change: &Change,
        packages: &'a [PreparedPackage],
        candidates: &'a Candidates,
        requires: &BTreeMap<String, Vec<String>>,
        old: &InstallSelection,
    ) -> Option<Self> {
        let subject = change.review_subject()?;
        let subject = packages
            .iter()
            .find(|p| p.pin.name == subject && p.pin.kind == Kind::Persona)?;
        let manifest = |pkg: &PreparedPackage| {
            candidates
                .get(&(pkg.pin.name.clone(), pkg.pin.version.clone()))
                .map(|(verified, _)| &verified.manifest)
        };
        let summary = &manifest(subject)
            .expect("resolved persona has a verified manifest")
            .summary;

        // The resolver locks the whole fleet. Use only edited roots and their
        // transitive dependencies for the list of packages this review brings.
        let mut pending: Vec<_> = change.add.iter().map(|add| &add.name).collect();
        pending.extend(change.update.iter().map(|update| &update.name));
        let mut reached = BTreeSet::new();
        while let Some(name) = pending.pop() {
            if reached.insert(name) {
                pending.extend(&requires[name]);
            }
        }
        let old_pins: BTreeMap<_, _> = old
            .closure
            .iter()
            .map(|pin| ((&pin.name, &pin.version), pin))
            .collect();
        let mut packages: Vec<_> = packages
            .iter()
            .filter(|pkg| reached.contains(&pkg.pin.name))
            .map(|pkg| Package {
                prepared: pkg,
                manifest: manifest(pkg),
                present: old_pins
                    .get(&(&pkg.pin.name, &pkg.pin.version))
                    .is_some_and(|pin| {
                        pkg.pin.source.github().is_none() || pin.same_content(&pkg.pin)
                    }),
            })
            .collect();
        packages.sort_unstable_by_key(|pkg| &pkg.prepared.pin.name);
        Some(Self { summary, packages })
    }

    pub(super) fn present_flows(&self) -> Vec<PreparedPackage> {
        self.packages
            .iter()
            .filter(|pkg| pkg.present && pkg.prepared.pin.kind == Kind::Flow)
            .map(|pkg| pkg.prepared.clone())
            .collect()
    }

    pub(super) fn review(self, checks: BTreeMap<String, CheckedFlowSection>) -> PersonaReview {
        let mut definitions: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
        for pkg in &self.packages {
            if pkg.prepared.pin.kind == Kind::Persona {
                let manifest = pkg
                    .manifest
                    .expect("resolved persona has a verified manifest");
                for flow in manifest.body["flows"]
                    .as_array()
                    .expect("verified persona flows")
                {
                    definitions
                        .entry(flow["flow"].as_str().expect("verified flow name"))
                        .or_default()
                        .push(json!({"persona":pkg.prepared.pin.name,"need":flow["need"]}));
                }
            }
        }
        let flows: Vec<_> = self
            .packages
            .iter()
            .filter(|pkg| pkg.prepared.pin.kind == Kind::Flow)
            .collect();
        let mut flow_sections = BTreeMap::new();
        if !flows.is_empty() {
            for (module, check) in checks {
                let entries: BTreeMap<_, _> = check
                    .flows
                    .iter()
                    .map(|entry| ((entry.name.as_str(), entry.version.as_str()), &entry.flow))
                    .collect();
                // A section may only describe the whole closure, never a partial
                // set of flows or a mix of replies from different consumers.
                let rows = flows
                    .iter()
                    .map(|pkg| {
                        let pin = &pkg.prepared.pin;
                        let flow = entries.get(&(pin.name.as_str(), pin.version.as_str()))?;
                        let defined_by = definitions
                            .get(pin.name.as_str())
                            .map_or(&[][..], Vec::as_slice);
                        Some(
                            json!({"name":pin.name,"version":pin.version,"status":pkg.status(),
                        "defined_by":defined_by,"flow":flow}),
                        )
                    })
                    .collect::<Option<Vec<_>>>();
                if let Some(flows) = rows {
                    flow_sections.insert(
                        module,
                        PersonaFlowSection {
                            label: check.label,
                            flows,
                        },
                    );
                }
            }
        }
        PersonaReview {
            summary: self.summary.into(),
            packages: self.packages.iter().map(Package::row).collect(),
            flow_sections,
        }
    }
}
