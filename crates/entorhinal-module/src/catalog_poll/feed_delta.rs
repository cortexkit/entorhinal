use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::catalog_trust::FeedApply;
use entorhinal_core::catalog::CatalogRegistry;

const MAX_DELTAS: usize = 64;

#[derive(Default)]
pub(super) struct FeedDeltaLog(BTreeMap<String, ScopeDeltas>);

struct ScopeDeltas {
    registry_url: String,
    incarnation: String,
    transitions: VecDeque<Delta>,
}

struct Delta {
    from_seq: u64,
    to_seq: u64,
    changed_packages: BTreeSet<String>,
}

impl FeedDeltaLog {
    pub(super) fn record(&mut self, scope: &str, registry: &CatalogRegistry, applied: FeedApply) {
        if applied.full_feed {
            // A full feed is not proof of what changed since an older cursor.
            self.0.remove(scope);
            return;
        }
        let (Some(from_seq), Some(to_seq)) = (applied.from_seq, applied.to_seq) else {
            return;
        };
        if !applied.is_clean() || from_seq >= to_seq {
            return;
        }
        let history = self.0.entry(scope.into()).or_insert_with(|| ScopeDeltas {
            registry_url: registry.url.clone(),
            incarnation: registry.incarnation.clone(),
            transitions: VecDeque::new(),
        });
        if history.registry_url != registry.url || history.incarnation != registry.incarnation {
            history.registry_url.clone_from(&registry.url);
            history.incarnation.clone_from(&registry.incarnation);
            history.transitions.clear();
        }
        if history.transitions.len() == MAX_DELTAS {
            history.transitions.pop_front();
        }
        history.transitions.push_back(Delta {
            from_seq,
            to_seq,
            changed_packages: applied.changed_packages,
        });
    }

    pub(super) fn changed_between(
        &self,
        scope: &str,
        registry_url: &str,
        incarnation: &str,
        prev_seq: u64,
        cur_seq: u64,
    ) -> Option<BTreeSet<String>> {
        let mut names = BTreeSet::new();
        if prev_seq == cur_seq {
            return Some(names);
        }
        let history = self.0.get(scope)?;
        if history.registry_url != registry_url || history.incarnation != incarnation {
            return None;
        }
        let mut cursor = prev_seq;
        for delta in &history.transitions {
            if delta.from_seq == cursor && delta.to_seq <= cur_seq {
                names.extend(delta.changed_packages.iter().cloned());
                cursor = delta.to_seq;
                if cursor == cur_seq {
                    return Some(names);
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> CatalogRegistry {
        CatalogRegistry {
            url: "https://registry.example.invalid".into(),
            incarnation: "current".into(),
            scopes: vec!["@example".into()],
            added_at_ms: 0,
            is_default: false,
            roots: vec![],
            keys: vec![],
        }
    }

    fn transition(from: u64, to: u64, name: &str) -> FeedApply {
        FeedApply {
            results: vec![],
            refusal: None,
            fetch_full: false,
            cursor_advanced: true,
            changed_packages: BTreeSet::from([name.into()]),
            full_feed: false,
            from_seq: Some(from),
            to_seq: Some(to),
        }
    }

    #[test]
    fn walks_only_contiguous_transitions_for_the_exact_scope_and_registry() {
        let mut log = FeedDeltaLog::default();
        let registry = registry();
        log.record("@example", &registry, transition(1, 2, "@example/first"));
        log.record("@example", &registry, transition(2, 4, "@example/second"));
        log.record("@example", &registry, transition(5, 6, "@example/third"));
        let changed =
            |from, to| log.changed_between("@example", &registry.url, "current", from, to);
        assert_eq!(changed(4, 4), Some(BTreeSet::new()));
        assert_eq!(
            changed(1, 4),
            Some(BTreeSet::from([
                "@example/first".into(),
                "@example/second".into()
            ]))
        );
        assert_eq!(changed(1, 6), None);
        assert_eq!(changed(4, 1), None);
        assert_eq!(changed(1, 3), None);
        assert_eq!(
            log.changed_between("@other", &registry.url, "current", 1, 4),
            None
        );
        assert_eq!(
            log.changed_between("@example", &registry.url, "old", 1, 4),
            None
        );
        assert_eq!(
            log.changed_between("@example", "https://other.example.invalid", "current", 1, 4),
            None
        );
    }

    #[test]
    fn older_deltas_are_evicted_and_full_feeds_discard_history() {
        let mut log = FeedDeltaLog::default();
        let registry = registry();
        let end = MAX_DELTAS as u64 + 1;
        for from in 0..end {
            log.record(
                "@example",
                &registry,
                transition(from, from + 1, "@example/skill"),
            );
        }
        assert_eq!(
            log.changed_between("@example", &registry.url, "current", 0, end),
            None
        );
        assert_eq!(
            log.changed_between("@example", &registry.url, "current", 1, end),
            Some(BTreeSet::from(["@example/skill".into()]))
        );
        log.record(
            "@example",
            &registry,
            FeedApply {
                full_feed: true,
                ..transition(end, end + 1, "@example/skill")
            },
        );
        assert_eq!(
            log.changed_between("@example", &registry.url, "current", 1, end),
            None
        );
        assert_eq!(
            log.changed_between("@example", &registry.url, "current", end, end + 1),
            None
        );
    }
}
