use std::collections::{BTreeMap, BTreeSet};

use cortexkit_restore::{answer::HereNow, plan::Plan, What};

/// A durable authorization keeps the names the plan bound to the retirements.
/// The corresponding set of IDs is fixed before a retry can see a smaller set.
pub(super) fn retire_names(plan: &Plan, here: &[HereNow]) -> BTreeMap<String, BTreeSet<String>> {
    let mut names = BTreeMap::<String, BTreeSet<String>>::new();
    let mut unrestricted = BTreeSet::new();
    for row in plan.modules.iter().flat_map(|module| &module.lost_here) {
        if row.what.as_str() != What::FONSOS {
            continue;
        }
        if row.ids_sha256.is_some()
            && !here.iter().any(|current| {
                current.what == row.what
                    && current.count == row.count
                    && current.ids_sha256 == row.ids_sha256
            })
        {
            continue;
        }
        if let Some(expected) = &row.names {
            for (id, name) in row.ids.iter().zip(expected) {
                names.entry(id.clone()).or_default().insert(name.clone());
            }
        } else {
            unrestricted.extend(row.ids.iter().cloned());
        }
    }
    names.retain(|id, _| !unrestricted.contains(id));
    names
}
