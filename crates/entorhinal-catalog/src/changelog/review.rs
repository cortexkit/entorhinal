use std::collections::{BTreeMap, VecDeque};

use serde::Serialize;

use super::{section_version, Changelog, Section, MAX_REVIEW_SECTIONS_PER_PACKAGE};
use crate::semver::Version;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReviewChangelog {
    pub source: &'static str,
    pub entries: Vec<Section>,
    pub earlier_missing: bool,
}

pub fn select_for_update(
    changelog: &Changelog,
    from_version: &str,
    to_version: &str,
) -> Option<ReviewChangelog> {
    let from = from_version.parse::<Version>().ok()?;
    let to = to_version.parse::<Version>().ok()?;
    let mut matched = changelog.sections().iter().filter(|section| {
        let version = section_version(section);
        from < version && version <= to
    });
    let entries: Vec<_> = matched
        .by_ref()
        .take(MAX_REVIEW_SECTIONS_PER_PACKAGE)
        .cloned()
        .collect();
    let oldest = section_version(changelog.sections().last()?);
    (!entries.is_empty()).then(|| ReviewChangelog {
        source: "publisher",
        entries,
        earlier_missing: matched.next().is_some() || from < oldest,
    })
}

pub fn select_for_install(changelog: &Changelog, target_version: &str) -> Option<ReviewChangelog> {
    let section = changelog
        .sections()
        .iter()
        .find(|s| s.version == target_version)?;
    Some(ReviewChangelog {
        source: "publisher",
        entries: vec![section.clone()],
        earlier_missing: false,
    })
}

/// Keeps a prefix of each package's entries, prioritizing the subject in each
/// round. The budget counts only the serialized changelog objects, not map keys.
pub fn budget_review_changelogs(
    subject_name: &str,
    mut candidates: BTreeMap<String, ReviewChangelog>,
    max_total_bytes: usize,
) -> BTreeMap<String, ReviewChangelog> {
    let subject = candidates.remove_entry(subject_name);
    let mut pending = subject
        .into_iter()
        .chain(candidates)
        .map(|(name, review)| {
            let entries = review.entries.into_iter();
            let kept = ReviewChangelog {
                entries: Vec::new(),
                ..review
            };
            (name, kept, entries, review.earlier_missing, 0)
        })
        .collect::<VecDeque<_>>();
    let mut output = BTreeMap::new();
    let mut remaining = max_total_bytes;
    while let Some((name, mut kept, mut entries, was_missing, previous_size)) = pending.pop_front()
    {
        let Some(section) = entries.next() else {
            continue;
        };
        let previous_missing = kept.earlier_missing;
        kept.entries.push(section);
        kept.earlier_missing = was_missing || entries.len() > 0;
        let size = serde_json::to_vec(&kept)
            .expect("review changelogs are JSON-serializable")
            .len();
        let added = size - previous_size;
        if added <= remaining {
            remaining -= added;
            if entries.len() > 0 {
                pending.push_back((name, kept, entries, was_missing, size));
                continue;
            }
        } else {
            // Later entries cannot displace a newer entry that did not fit.
            kept.entries.pop();
            kept.earlier_missing = previous_missing;
        }
        if !kept.entries.is_empty() {
            output.insert(name, kept);
        }
    }
    output
}
