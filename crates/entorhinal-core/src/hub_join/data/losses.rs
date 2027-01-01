use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::Serialize;

use super::{prompt_label, text, SharedRow, SharedState};
use crate::{
    catalog_agent::CatalogPin,
    catalog_install_target::{root_kind_name, InstallSelection, InstalledBy},
    catalog_installed::held_manifest,
    project_pack::PackIdentity,
};

pub(super) struct Inputs<'a> {
    local_lock: &'a [CatalogPin],
    fleet_lock: &'a [CatalogPin],
    /// Packages that arrived with the signed starter list, not by choice.
    starters: BTreeSet<&'a str>,
    local_uses: &'a [SharedRow],
    local_packs: BTreeMap<&'a str, &'a SharedRow>,
    fleet_packs: BTreeMap<&'a str, &'a SharedRow>,
    folder: &'a Path,
}

#[derive(Serialize)]
pub(super) struct DroppedPins<'a> {
    agent_id: &'a str,
    packages: Vec<String>,
}

#[derive(Serialize)]
pub(super) struct DroppedPackage<'a> {
    name: &'a str,
    version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    used_by: Vec<&'a str>,
}

impl<'a> Inputs<'a> {
    pub(super) fn new(
        local: &'a SharedState,
        fleet: &'a SharedState,
        local_install: &'a InstallSelection,
        fleet_install: &'a InstallSelection,
        folder: &'a Path,
    ) -> Self {
        fn packs(state: &SharedState) -> BTreeMap<&str, &SharedRow> {
            state
                .rows("project_pack")
                .iter()
                .filter(|row| row["name"].is_string())
                .map(|row| (text(row, "project_id"), row))
                .collect()
        }
        Self {
            local_lock: &local_install.closure,
            fleet_lock: &fleet_install.closure,
            starters: local_install
                .pins
                .iter()
                .filter(|pin| pin.installed_by == InstalledBy::Default)
                .map(|pin| pin.name.as_str())
                .collect(),
            local_uses: local.rows("catalog_use"),
            local_packs: packs(local),
            fleet_packs: packs(fleet),
            folder,
        }
    }

    pub(super) fn pack_dropped(&self, old_project: &str, new_project: &str) -> Option<String> {
        let local = *self.local_packs.get(old_project)?;
        let name = text(local, "name");
        let chosen = pack_identity(local, self.local_lock)?;
        // Join carries project rows, not their pack choices. A matched
        // project keeps the fleet's choice, including an explicit clear.
        if self.fleet_packs.get(new_project).is_some_and(|fleet| {
            if local["version"].is_null() {
                // A name-only choice follows the installed version.
                text(fleet, "name") == name
            } else {
                pack_identity(fleet, self.fleet_lock).as_ref() == Some(&chosen)
            }
        }) {
            return None;
        }
        Some(format!("{name}@{}", chosen.version))
    }

    pub(super) fn packages<'b>(
        &'b self,
        living_carried: &'b BTreeMap<String, String>,
        summary: &mut Vec<String>,
    ) -> (Vec<DroppedPins<'b>>, Vec<DroppedPackage<'b>>) {
        let present: BTreeSet<_> = self
            .fleet_lock
            .iter()
            .map(|pin| pin.name.as_str())
            .collect();
        // Only packages deliberately selected here can be losses. A package
        // that is still installed there, even as a dependency, is not lost.
        let lost: BTreeMap<_, _> = self
            .local_lock
            .iter()
            .filter(|pin| pin.root && !present.contains(pin.name.as_str()))
            .map(|pin| (pin.name.as_str(), pin))
            .collect();
        let mut users = BTreeMap::<_, BTreeSet<_>>::new();
        for row in self
            .local_uses
            .iter()
            .filter(|row| row["user_kind"] == "agent")
        {
            let package = text(row, "package");
            let id = text(row, "user_id");
            if lost.contains_key(package) {
                if let Some(name) = living_carried.get(id) {
                    // A Fonso may use the same package in several ways.
                    users
                        .entry(package)
                        .or_default()
                        .insert((name.as_str(), id));
                }
            }
        }
        let mut pins = BTreeMap::<_, Vec<_>>::new();
        let mut packages = Vec::new();
        for (name, pin) in lost {
            let mut used_by = Vec::new();
            for (user, id) in users.remove(name).into_iter().flatten() {
                used_by.push(user);
                pins.entry(id)
                    .or_default()
                    .push(format!("{name}@{}", pin.version));
            }
            let title = pin.source.catalog().and_then(|source| {
                held_manifest(
                    self.folder,
                    &source.manifest_sha256,
                    name,
                    &pin.version,
                    root_kind_name(pin.kind),
                )?
                .title
            });
            // The other group has its own starter packages, so losing one that
            // nobody here uses changes nothing for anybody.
            if used_by.is_empty() && self.starters.contains(name) {
                continue;
            }
            packages.push(DroppedPackage {
                name,
                version: &pin.version,
                title,
                used_by,
            });
        }
        for package in packages.iter().take(10) {
            summary.push(package.summary());
        }
        match packages.len().saturating_sub(10) {
            0 => (),
            1 => summary.push("1 more package isn't installed on the other computers and goes from this one.".into()),
            more => summary.push(format!(
                "{more} more packages aren't installed on the other computers and go from this one.",
            )),
        }
        let pins = pins
            .into_iter()
            .map(|(agent_id, packages)| DroppedPins { agent_id, packages })
            .collect();
        (pins, packages)
    }
}

impl DroppedPackage<'_> {
    fn summary(&self) -> String {
        let package = prompt_label(self.title.as_deref().unwrap_or(self.name));
        let mut line =
            format!("{package} isn't installed on the other computers and goes from this one.");
        let names: Vec<_> = self
            .used_by
            .iter()
            .take(3)
            .map(|name| prompt_label(name))
            .collect();
        let users = match names.as_slice() {
            [] => return line,
            [a] => format!("{a} uses it."),
            [a, b] => format!("{a} and {b} use it."),
            [a, b, c] if self.used_by.len() == 3 => format!("{a}, {b} and {c} use it."),
            [a, b, c] => format!("{a}, {b}, {c} and {} more use it.", self.used_by.len() - 3),
            _ => unreachable!("at most three names are shown"),
        };
        line.push(' ');
        line.push_str(&users);
        line
    }
}

fn pack_identity(row: &SharedRow, lock: &[CatalogPin]) -> Option<PackIdentity> {
    let name = text(row, "name");
    if let Some(version) = row.get("version").and_then(serde_json::Value::as_str) {
        return Some(PackIdentity {
            name: name.into(),
            version: version.into(),
            manifest_sha256: text(row, "manifest_sha256").into(),
            archive_sha256: text(row, "archive_sha256").into(),
            publisher_fingerprint: text(row, "publisher_fingerprint").into(),
        });
    }
    let pin = lock.iter().find(|pin| pin.name == name)?;
    pin.source.catalog()?;
    Some(PackIdentity::from_pin(pin))
}
