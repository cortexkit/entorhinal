//! Parsing and selection of the publisher's plain-text package release notes.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{semver::Version, Refusal, RefusalCode, RefusalReason};

mod review;
pub use review::{
    budget_review_changelogs, select_for_install, select_for_update, ReviewChangelog,
};

pub const CHANGELOG_FILE: &str = "CHANGELOG.md";
pub const MEMORY_CHANGELOG_CAPABILITY: &str = "cap/memory.changelog@1";
pub const MAX_BYTES: usize = 32 * 1024;
pub const MAX_ENTRIES_PER_SECTION: usize = 10;
pub const MAX_ENTRY_CHARS: usize = 200;
pub const MAX_REVIEW_SECTIONS_PER_PACKAGE: usize = 20;
pub const MAX_REVIEW_CHANGELOG_BYTES: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangelogReason {
    Encoding,
    TooLarge,
    Preamble,
    Heading,
    Order,
    VersionMismatch,
    Entry,
    TooManyEntries,
    TextNotPlain,
    VersionMissing,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Section {
    pub version: String,
    pub changes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Changelog {
    sections: Vec<Section>,
}

impl Changelog {
    pub fn sections(&self) -> &[Section] {
        &self.sections
    }

    pub fn has_version(&self, version: &str) -> bool {
        self.sections
            .iter()
            .any(|section| section.version == version)
    }
}

fn invalid(field: impl Into<String>, reason: ChangelogReason) -> Refusal {
    Refusal {
        reason: Some(RefusalReason::Changelog(reason)),
        ..Refusal::field(RefusalCode::ChangelogInvalid, field)
    }
}

pub fn parse(bytes: &[u8], expected_version: &str) -> Result<Changelog, Refusal> {
    use ChangelogReason as Reason;

    if bytes.len() > MAX_BYTES {
        return Err(invalid("", Reason::TooLarge));
    }
    if bytes.is_empty() || bytes.starts_with(b"\xef\xbb\xbf") || bytes.contains(&b'\r') {
        return Err(invalid("", Reason::Encoding));
    }
    let text = std::str::from_utf8(bytes).map_err(|_| invalid("", Reason::Encoding))?;
    let mut lines = text
        .strip_suffix('\n')
        .unwrap_or(text)
        .split('\n')
        .enumerate()
        .peekable();
    let mut sections: Vec<Section> = Vec::new();
    let mut previous = None;
    let mut heading_line = 0;
    while let Some((index, line)) = lines.next() {
        let at = |reason| invalid((index + 1).to_string(), reason);
        if let Some(version) = line.strip_prefix("## ") {
            if sections.last().is_some_and(|s| s.changes.is_empty()) {
                return Err(at(Reason::Entry));
            }
            let parsed = version
                .parse::<Version>()
                .map_err(|_| at(Reason::Heading))?;
            match &previous {
                None if version != expected_version => return Err(at(Reason::VersionMismatch)),
                Some(prev) if &parsed >= prev => return Err(at(Reason::Order)),
                _ => {}
            }
            sections.push(Section {
                version: version.into(),
                changes: Vec::new(),
            });
            previous = Some(parsed);
            heading_line = index + 1;
        } else {
            let section = sections.last_mut().ok_or_else(|| at(Reason::Preamble))?;
            if line.is_empty()
                && !section.changes.is_empty()
                && lines
                    .peek()
                    .is_some_and(|(_, next)| next.starts_with("## "))
            {
                continue;
            }
            let entry = line.strip_prefix("- ").ok_or_else(|| at(Reason::Entry))?;
            if section.changes.len() == MAX_ENTRIES_PER_SECTION {
                return Err(at(Reason::TooManyEntries));
            }
            validate_entry(entry).map_err(at)?;
            section.changes.push(entry.into());
        }
    }
    if sections.last().is_some_and(|s| s.changes.is_empty()) {
        return Err(invalid(heading_line.to_string(), Reason::Entry));
    }
    Ok(Changelog { sections })
}

fn validate_entry(text: &str) -> Result<(), ChangelogReason> {
    if text.is_empty()
        || text.starts_with(' ')
        || text.ends_with(' ')
        || text.chars().count() > MAX_ENTRY_CHARS
    {
        return Err(ChangelogReason::Entry);
    }
    if text.chars().any(|c| {
        c.is_control()
            || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    }) || text.contains("](")
        || text.contains("![")
        || text.as_bytes().windows(2).any(|w| w[0] == b'<' && (w[1].is_ascii_alphabetic() || matches!(w[1], b'/' | b'!')))
    {
        return Err(ChangelogReason::TextNotPlain);
    }
    let lower = text.to_ascii_lowercase();
    if lower.contains("http://") || lower.contains("https://") {
        return Err(ChangelogReason::TextNotPlain);
    }
    Ok(())
}

/// Checks live versions within the published span; versions older than the file
/// are not required. Registry inputs are expected to be canonical versions.
pub fn check_completeness(
    changelog: &Changelog,
    published_versions: &[&str],
    withdrawn_versions: &[&str],
) -> Result<(), Refusal> {
    let sections = changelog.sections();
    let newest = section_version(&sections[0]);
    let oldest = section_version(&sections[sections.len() - 1]);
    let present: BTreeSet<_> = sections.iter().map(|s| s.version.as_str()).collect();
    let withdrawn: BTreeSet<_> = withdrawn_versions.iter().copied().collect();
    let missing = published_versions
        .iter()
        .copied()
        .filter(|s| !present.contains(s) && !withdrawn.contains(s))
        .filter_map(|s| Some((s.parse::<Version>().ok()?, s)))
        .filter(|(version, _)| &oldest < version && version < &newest)
        .max();
    match missing {
        Some((_, s)) => Err(invalid(s, ChangelogReason::VersionMissing)),
        None => Ok(()),
    }
}

fn section_version(section: &Section) -> Version {
    section
        .version
        .parse()
        .expect("changelog headings were checked by parse")
}

pub fn check_required(has_changelog: bool, has_prior_release: bool) -> Result<(), Refusal> {
    if !has_changelog && has_prior_release {
        return Err(Refusal::new(RefusalCode::ChangelogMissing));
    }
    Ok(())
}
