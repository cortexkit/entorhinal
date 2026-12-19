//! Which module may lease which role. A first-party module names its roles in
//! its manifest's `role_declarations` under `role-lease/v1`, as
//! `{"roles": [<pattern>, ...]}`. The daemon serves that object unchanged in the
//! module's `catalog.list` entry, next to the daemon-authenticated `module_id`.
//! A pattern is an exact role name or `<prefix>.*`, which matches every role
//! that starts with `<prefix>.`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{Map, Value};
use subc_client_rs::CatalogList;

use super::valid_role;

#[cfg(test)]
mod tests;

pub(crate) const CAPABILITY: &str = "role-lease/v1";
const MAX_PATTERNS: usize = 64;

/// The roles Plexus and Magic Context leased before modules could declare
/// roles. A module that declares nothing under `role-lease/v1` (or whose
/// declaration is malformed) keeps its row here, so running builds keep their
/// leases until they ship a declaration; once a module declares, only its
/// declaration counts. Remove this table, and the fallback in
/// `Declarations::admit` that reads it, once every Plexus and Magic Context
/// build still in use declares `connector_home` and `dreamer.*` itself.
const BUILT_IN: [(&str, &str); 2] = [("plexus", "connector_home"), ("magic-context", "dreamer.*")];

#[derive(Clone, Debug, PartialEq, Eq)]
enum Pattern {
    Exact(String),
    /// The prefix with its trailing dot, so `watch.*` is stored as `watch.`.
    Prefix(String),
}

impl Pattern {
    fn parse(text: &str) -> Option<Self> {
        match text.strip_suffix(".*") {
            Some(prefix) => valid_role(prefix).then(|| Self::Prefix(format!("{prefix}."))),
            None => valid_role(text).then(|| Self::Exact(text.to_owned())),
        }
    }

    fn matches(&self, role: &str) -> bool {
        match self {
            Self::Exact(name) => name == role,
            Self::Prefix(prefix) => role.len() > prefix.len() && role.starts_with(prefix.as_str()),
        }
    }
}

type Declaration = Vec<Pattern>;

/// Reads a `role-lease/v1` object. Members other than `roles` are ignored, so a
/// later version can add some without older readers dropping the declaration.
fn parse(object: &Map<String, Value>) -> Result<Declaration, String> {
    let roles = object
        .get("roles")
        .ok_or("roles is missing")?
        .as_array()
        .ok_or("roles is not an array")?;
    if roles.len() > MAX_PATTERNS {
        return Err(format!("more than {MAX_PATTERNS} patterns"));
    }
    roles
        .iter()
        .map(|pattern| {
            pattern
                .as_str()
                .and_then(Pattern::parse)
                .ok_or_else(|| format!("invalid pattern {pattern}"))
        })
        .collect()
}

fn built_in(role: &str) -> Option<&'static str> {
    BUILT_IN.iter().find_map(|(module, pattern)| {
        Pattern::parse(pattern)
            .is_some_and(|pattern| pattern.matches(role))
            .then_some(*module)
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    Declared,
    BuiltIn,
    Forbidden,
    /// Every module that claims the role, the caller included, sorted.
    Conflict(Vec<String>),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Note {
    Info(String),
    Warn(String),
}

/// A running module's own catalog entry, as admission reads it.
struct Own {
    first_party: bool,
    declared: Option<Declaration>,
}

#[derive(Default)]
pub(super) struct Declarations {
    /// False until the first catalog read. Until then only the built-in table
    /// admits.
    loaded: bool,
    /// Running modules from the latest read. Admission reads only the caller's
    /// own entry here.
    running: HashMap<String, Own>,
    /// First-party declarations by module, used to find two modules claiming
    /// one role. A stopped or restarting entry carries no `first_party` mark,
    /// and may carry no declaration, so a module keeps the last declaration
    /// seen from its first-party entry for the life of this process, including
    /// while it is stopped or missing from the catalog. That way a module
    /// stopped for an update doesn't free its names for another module. A
    /// first-party running entry that declares nothing, or an entry marked as
    /// not first-party, clears it.
    claims: BTreeMap<String, Declaration>,
}

impl Declarations {
    pub(super) fn loaded(&self) -> bool {
        self.loaded
    }

    /// True when the latest read listed this module as running, so its own
    /// entry is known.
    #[cfg(test)]
    pub(super) fn knows(&self, module: &str) -> bool {
        self.running.contains_key(module)
    }

    /// Replaces the state with one catalog read. Returns the lines to log.
    pub(super) fn apply(&mut self, catalog: &CatalogList) -> Vec<Note> {
        let mut notes = Vec::new();
        self.loaded = true;
        self.running.clear();
        for entry in &catalog.modules {
            let module = &entry.module_id;
            let object = entry.role_declarations.get(CAPABILITY);
            let running = entry.is_running();
            let first_party = entry.first_party == Some(true);
            let declared = match object.map(parse) {
                Some(Ok(declared)) => Some(declared),
                Some(Err(reason)) if first_party => {
                    notes.push(Note::Warn(format!(
                        "role_declaration_malformed module={module:?} reason={reason:?}"
                    )));
                    None
                }
                _ => None,
            };
            match entry.first_party {
                Some(true) => match &declared {
                    Some(declared) => {
                        self.claims.insert(module.clone(), declared.clone());
                    }
                    None if running => {
                        self.claims.remove(module);
                    }
                    None => {}
                },
                // A stopped or restarting entry carries no mark: keep what
                // its last first-party entry declared.
                None if !running => {}
                _ => {
                    if object.is_some() {
                        notes.push(Note::Info(format!(
                            "role_declaration_ignored module={module:?} reason=not_first_party"
                        )));
                    }
                    self.claims.remove(module);
                }
            }
            if running {
                self.running.insert(
                    module.clone(),
                    Own {
                        first_party,
                        declared: declared.filter(|_| first_party),
                    },
                );
            }
        }
        notes
    }

    pub(super) fn admit(&self, module: &str, role: &str) -> Admission {
        let declared = match self.running.get(module) {
            Some(Own {
                first_party: true,
                declared: Some(declared),
            }) => declared,
            // A module that has declared roles is admitted only by its own
            // current entry, never by the built-in table or a remembered one.
            _ if self.claims.contains_key(module) => return Admission::Forbidden,
            // The transition fallback for modules that declare nothing.
            _ => {
                return if built_in(role) == Some(module) {
                    Admission::BuiltIn
                } else {
                    Admission::Forbidden
                };
            }
        };
        if !declared.iter().any(|pattern| pattern.matches(role)) {
            return Admission::Forbidden;
        }
        let mut claimants: BTreeSet<&str> = self
            .claims
            .iter()
            .filter(|(_, patterns)| patterns.iter().any(|pattern| pattern.matches(role)))
            .map(|(claimant, _)| claimant.as_str())
            .collect();
        claimants.insert(module);
        // A built-in role stays with its module while that module declares
        // nothing, so a new declaration can't take it over.
        if let Some(owner) = built_in(role).filter(|owner| !self.claims.contains_key(*owner)) {
            claimants.insert(owner);
        }
        if claimants.len() == 1 {
            Admission::Declared
        } else {
            Admission::Conflict(claimants.into_iter().map(str::to_owned).collect())
        }
    }
}
