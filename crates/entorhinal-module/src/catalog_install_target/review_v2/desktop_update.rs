//! Whether local Alfonso Desktop may offer an update to the daemon as a named
//! operation, which the daemon can confirm without a prompt at some safety
//! levels. An update qualifies only when every updated release is certified by
//! the CortexKit root, and its fresh consumer checks show that no package,
//! publisher or access is new. Missing evidence means a prompt.
//!
//! Third-party releases always prompt: only a presence check on this computer
//! records them as approved here, and without that they could not activate.
use super::UpdateReview;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::CatalogPin;
use entorhinal_core::catalog_auto_updates::changed;
use serde_json::Value;

/// True when the person granted nothing: every offered section is empty.
fn nothing_selected(selections: Option<&Value>) -> bool {
    selections.is_none_or(|value| {
        value.as_object().is_some_and(|sections| {
            sections
                .values()
                .all(|picked| picked.as_array().is_some_and(Vec::is_empty))
        })
    })
}

fn same_publisher(old: &CatalogPin, new: &CatalogPin) -> bool {
    old.source
        .catalog()
        .zip(new.source.catalog())
        .is_some_and(|(old, new)| old.publisher_fingerprint == new.publisher_fingerprint)
}

fn plugin_keeps_access(fact: &Value) -> bool {
    fact["update"]["keeps_access"] == true
        && fact
            .get("warnings")
            .is_none_or(|warnings| warnings.as_array().is_some_and(Vec::is_empty))
}

fn flow_keeps_access(fact: &Value) -> bool {
    let access = &fact["flow"]["update"]["access"];
    access["wider"] == false && access["clears_values"] == false
}

impl UpdateReview {
    /// Whether this update of installed packages leaves everything the person
    /// approved before as it was, apart from the new versions.
    pub(super) fn changes_only_versions(&self, selections: Option<&Value>) -> bool {
        let next = &self.built.proposal.selection;
        !self.manual_needs
            && nothing_selected(selections)
            && self.old.leaving(next).is_empty()
            && self.built.body["packages"].as_array().is_some_and(|rows| {
                rows.iter()
                    .all(|row| row["status"] == "present" || row["status"] == "updated")
            })
            && changed(&self.old, next).all(|(old, new)| {
                old.is_some_and(|old| same_publisher(old, new))
                    && self.root_certified(new)
                    && self.keeps_access(new)
            })
    }

    fn root_certified(&self, pin: &CatalogPin) -> bool {
        self.candidates
            .get(&(pin.name.clone(), pin.version.clone()))
            .is_some_and(|(_, certified)| *certified)
    }

    fn keeps_access(&self, pin: &CatalogPin) -> bool {
        match pin.kind {
            Kind::Plugin => self.every_fact(pin, plugin_keeps_access),
            Kind::Flow => self.every_fact(pin, flow_keeps_access),
            Kind::Ability | Kind::MemoryProfile => self
                .no_new_asks
                .contains(&(pin.name.clone(), pin.version.clone())),
            // These grant nothing themselves. The packages they bring in are
            // changed packages too, so each one is checked on its own.
            Kind::Persona | Kind::Role => true,
            Kind::Skill => false,
        }
    }

    /// Whether consumers returned facts about this exact release and all of
    /// them pass. A consumer that answers with plain text lists the release in
    /// its section's `packages` and proves nothing about access.
    fn every_fact(&self, pin: &CatalogPin, passes: fn(&Value) -> bool) -> bool {
        let about_pin = |row: &&Value| {
            row["package"] == pin.name.as_str() && row["version"] == pin.version.as_str()
        };
        let rows = |field: &'static str| {
            self.built.body["sections"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(move |section| section[field].as_array())
                .flatten()
        };
        let mut facts = rows("facts").filter(about_pin).peekable();
        rows("packages").find(about_pin).is_none() && facts.peek().is_some() && facts.all(passes)
    }
}
