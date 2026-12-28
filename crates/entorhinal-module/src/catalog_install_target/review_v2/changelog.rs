use super::{CatalogPin, Work};
use entorhinal_catalog::{
    archive,
    changelog::{self, ReviewChangelog, CHANGELOG_FILE, MAX_REVIEW_CHANGELOG_BYTES},
    record::{self, Manifest},
};
use entorhinal_core::catalog_blob;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};
use tokio::time::Instant;

pub(super) struct Input {
    archive_sha256: String,
    manifest: Manifest,
    from_version: Option<String>,
}

impl Input {
    pub(super) fn new(
        pin: &CatalogPin,
        manifest: Option<&Manifest>,
        before: Option<&CatalogPin>,
    ) -> Option<Self> {
        let archive = pin.source.catalog()?;
        let manifest = manifest?;
        manifest
            .files
            .iter()
            .any(|f| f.path == CHANGELOG_FILE)
            .then(|| Self {
                archive_sha256: archive.archive_sha256.clone(),
                manifest: manifest.clone(),
                from_version: before.map(|held| held.version.clone()),
            })
    }

    fn select(&self, store_folder: &Path) -> Option<ReviewChangelog> {
        let bytes = catalog_blob::read_verified(store_folder, &self.archive_sha256).ok()?;
        let members = archive::read(&bytes).ok()?;
        let notes = record::extract_verified_changelog(&self.manifest, &members)?;
        let target = &self.manifest.version;
        match &self.from_version {
            Some(from) => changelog::select_for_update(&notes, from, target),
            None => changelog::select_for_install(&notes, target),
        }
    }
}

impl Work {
    pub(super) async fn add_package_changelogs(
        &self,
        subject: &str,
        body: &mut Value,
        inputs: Vec<Input>,
        deadline: Instant,
    ) {
        if inputs.is_empty() {
            return;
        }
        let subject = subject.to_owned();
        // Leave time for the caller to validate and save the review even if
        // reading these optional notes times out.
        let now = Instant::now();
        let deadline = now + deadline.saturating_duration_since(now) / 2;
        let Ok(notes) = self
            .db_until(deadline, "read package changelogs", move |store| {
                let candidates = inputs
                    .into_iter()
                    .filter_map(|input| {
                        let notes = input.select(store.store_folder())?;
                        Some((input.manifest.name, notes))
                    })
                    .collect::<BTreeMap<_, _>>();
                Ok(changelog::budget_review_changelogs(
                    &subject,
                    candidates,
                    MAX_REVIEW_CHANGELOG_BYTES,
                ))
            })
            .await
        else {
            return;
        };
        for row in package_rows(body) {
            if let Some(selected) = row["name"].as_str().and_then(|name| notes.get(name)) {
                row["changelog"] = json!(selected);
            }
        }
    }
}

fn package_rows(review: &mut Value) -> impl Iterator<Item = &mut Value> {
    review
        .get_mut("packages")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
}

pub(super) fn strip(review: &mut Value) -> bool {
    let mut stripped = false;
    for row in package_rows(review).filter_map(Value::as_object_mut) {
        stripped |= row.remove("changelog").is_some();
    }
    stripped
}

#[test]
fn catalog_review_v2_changelog_budget_prioritizes_subject() {
    let changes = vec!["é🟢".repeat(100); 10];
    let candidate = ReviewChangelog {
        source: "publisher",
        entries: ["1.0.3", "1.0.2", "1.0.1"]
            .map(|version| changelog::Section {
                version: version.into(),
                changes: changes.clone(),
            })
            .into(),
        earlier_missing: false,
    };
    let names = ["@example/a", "@example/b", "@example/subject"];
    let selected = changelog::budget_review_changelogs(
        names[2],
        names.map(|name| (name.into(), candidate.clone())).into(),
        MAX_REVIEW_CHANGELOG_BYTES,
    );
    // At about 6 KiB per section, five sections fit across the round-robin
    // passes. The subject gets the first slot on every pass, even though its
    // package name sorts last.
    for (name, count) in names.into_iter().zip([2, 1, 2]) {
        assert_eq!(selected[name].entries, candidate.entries[..count]);
        assert!(selected[name].earlier_missing);
    }
    let total: usize = selected
        .values()
        .map(|notes| serde_json::to_vec(notes).unwrap().len())
        .sum();
    assert!(total <= 32 * 1024);
}
