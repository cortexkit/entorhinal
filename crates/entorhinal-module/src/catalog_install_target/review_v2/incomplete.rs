//! The `incomplete` member of an install review that is not `complete`: which
//! packages this computer could not check, and why, as machine codes only.
use crate::catalog_consumer::{self, InstalledCatalog};
use crate::HandlerError;
use entorhinal_catalog::Kind;
use entorhinal_core::catalog_agent::CatalogPin;
use entorhinal_core::catalog_install_target::InstallSkipReason;
use serde_json::{json, Value};
use std::collections::BTreeSet;

/// The code for a consumer check or catalog read that could not run.
const CONSUMER_UNAVAILABLE: &str = "consumer_unavailable";
/// The code for a consumer module that does not serve catalog checks.
const ROLE_NOT_PROVIDED: &str = "role_not_provided";

/// One reason a package could not be checked here: a machine code and, when
/// a module is the cause, that module.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Unchecked {
    code: &'static str,
    module_id: Option<String>,
}

impl Unchecked {
    /// The daemon's list of modules could not be read, so no module was
    /// asked.
    pub(super) fn catalog_unreadable() -> Self {
        Self {
            code: CONSUMER_UNAVAILABLE,
            module_id: None,
        }
    }

    /// A consumer check that failed with `consumer_unavailable`. The module
    /// is the one the failure names, or none when the daemon's module list
    /// was the part that failed (`module_failure` false).
    pub(super) fn consumer_failed(error: &HandlerError, module_failure: bool) -> Self {
        let module_id = module_failure
            .then(|| {
                error.detail.as_ref()?["module_id"]
                    .as_str()
                    .map(str::to_owned)
            })
            .flatten();
        let code = if catalog_consumer::is_missing_role(error) {
            ROLE_NOT_PROVIDED
        } else {
            CONSUMER_UNAVAILABLE
        };
        Self { code, module_id }
    }

    /// Why a package of `kind` is left out of this computer's install
    /// generation. A `module_off` skip names the turned-off module it needs. A
    /// `capability_missing` skip names each module here that consumes its
    /// kind, because that module lacks the capability; with no such module it
    /// names none. Other skips name no module.
    pub(crate) fn skipped(
        reason: &InstallSkipReason,
        kind: Kind,
        catalog: &InstalledCatalog,
    ) -> Vec<Self> {
        let code = reason.code();
        let modules = match reason {
            InstallSkipReason::ModuleOff { module } => vec![module.clone()],
            InstallSkipReason::CapabilityMissing { .. } => catalog.consumers_of(kind),
            InstallSkipReason::NoConsumer | InstallSkipReason::DependentSkipped => vec![],
        };
        if modules.is_empty() {
            return vec![Self {
                code,
                module_id: None,
            }];
        }
        modules
            .into_iter()
            .map(|module| Self {
                code,
                module_id: Some(module),
            })
            .collect()
    }
}

/// The packages a review could not check, one entry per package, version,
/// module and code, served sorted by package, version and module (an entry
/// without a module first).
#[derive(Default)]
pub(super) struct Incomplete(BTreeSet<(String, String, Option<String>, &'static str)>);

impl Incomplete {
    pub(super) fn add(&mut self, pin: &CatalogPin, reason: &Unchecked) {
        self.0.insert((
            pin.name.clone(),
            pin.version.clone(),
            reason.module_id.clone(),
            reason.code,
        ));
    }

    pub(super) fn add_all<'a>(
        &mut self,
        pins: impl IntoIterator<Item = &'a CatalogPin>,
        reason: &Unchecked,
    ) {
        for pin in pins {
            self.add(pin, reason);
        }
    }

    pub(super) fn to_json(&self) -> Value {
        Value::Array(
            self.0
                .iter()
                .map(|(package, version, module_id, code)| {
                    let mut entry = json!({"package":package,"version":version,"code":code});
                    if let Some(module_id) = module_id {
                        entry["module_id"] = json!(module_id);
                    }
                    entry
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use entorhinal_core::catalog_pin_source::{CatalogDigests, PinSource};

    fn pin(name: &str, version: &str) -> CatalogPin {
        CatalogPin {
            name: name.into(),
            version: version.into(),
            kind: Kind::Flow,
            role: None,
            source: PinSource::Catalog(CatalogDigests {
                manifest_sha256: "01".repeat(32),
                archive_sha256: "02".repeat(32),
                publisher_fingerprint: "03".repeat(32),
            }),
            root: true,
            range: None,
        }
    }

    #[test]
    fn review_incomplete_entries_are_sorted_and_name_only_codes() {
        let unavailable = HandlerError {
            code: "consumer_unavailable".into(),
            message: "catalog consumer basal is unavailable".into(),
            detail: Some(json!({"module_id":"basal","reason":"Stopped /private/path"})),
        };
        let missing_role = HandlerError {
            detail: Some(json!({"module_id":"prefrontal","reason":"role_not_provided"})),
            ..unavailable.clone()
        };
        let daemon = HandlerError {
            detail: Some(json!({"module_id":"daemon","reason":"Unavailable"})),
            ..unavailable.clone()
        };
        let mut incomplete = Incomplete::default();
        incomplete.add(
            &pin("@b/flow", "1.0.0"),
            &Unchecked::consumer_failed(&unavailable, true),
        );
        incomplete.add(
            &pin("@b/flow", "1.0.0"),
            &Unchecked::consumer_failed(&missing_role, true),
        );
        incomplete.add(
            &pin("@a/flow", "2.0.0"),
            &Unchecked::consumer_failed(&daemon, false),
        );
        incomplete.add(&pin("@a/flow", "1.0.0"), &Unchecked::catalog_unreadable());
        incomplete.add(&pin("@a/flow", "1.0.0"), &Unchecked::catalog_unreadable());
        assert_eq!(
            incomplete.to_json(),
            json!([
                {"package":"@a/flow","version":"1.0.0","code":"consumer_unavailable"},
                {"package":"@a/flow","version":"2.0.0","code":"consumer_unavailable"},
                {"package":"@b/flow","version":"1.0.0","module_id":"basal","code":"consumer_unavailable"},
                {"package":"@b/flow","version":"1.0.0","module_id":"prefrontal","code":"role_not_provided"},
            ])
        );
    }
}
