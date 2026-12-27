//! Machine-local inputs for resolving installed package updates without network I/O.
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::Path,
};

use entorhinal_catalog::{
    record::{self, Manifest},
    resolver::{RegistryVersion, ResolveError},
    semver::{Range, Version},
    status::State,
    Kind,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{
    catalog::{self, CatalogWriteError},
    catalog_agent::{status_blocks, CatalogPin},
    catalog_install_target::{approval::local_approval_needed, is_root_kind, InstallSelection},
    catalog_resolution::{github_leaves, persona_refs, resolve_install_roots},
    project_pack::PackIdentity,
    RegistryError, RegistryStore,
};

pub(crate) const V63_CATALOG_UPDATES: &str = "
CREATE TABLE catalog_update_poll (
    id INTEGER PRIMARY KEY CHECK(id=1), snapshot TEXT NOT NULL
);";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UpdateCandidate {
    pub pin: CatalogPin,
    pub manifest: Manifest,
    pub first_party: bool,
    pub registry_url: String,
    pub registry_incarnation: String,
    pub registry_roots: Vec<entorhinal_catalog::registry::RegistryRoot>,
}

pub type Release = (String, String);

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct UpdateAttempt {
    pub version: String,
    pub dependencies: BTreeSet<Release>,
    /// If there are unexamined dependency versions, a failed solve cannot
    /// establish that this release is incompatible.
    pub truncated: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScopeFeedCheckpoint {
    pub registry_url: String,
    pub registry_incarnation: String,
    pub feed_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub revocations_digest: String,
}

#[derive(Default, Deserialize, Serialize)]
pub struct UpdatePoll {
    pub caps: Vec<String>,
    pub platform: String,
    pub candidates: Vec<UpdateCandidate>,
    // Keep the stored keys readable by builds that only check selected roots.
    #[serde(rename = "roots")]
    pub packages: BTreeMap<String, Vec<UpdateAttempt>>,
    #[serde(default, rename = "checked_roots")]
    pub checked_packages: BTreeSet<String>,
    /// The version of each checked package that was installed at the time. Only
    /// newer releases were looked at. Missing in polls of older builds.
    #[serde(default)]
    pub checked_versions: BTreeMap<String, String>,
    pub status: Option<UpdateCheckStatus>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scope_feeds: BTreeMap<String, ScopeFeedCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection_digest: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct UpdateCheckStatus {
    pub checked_at_ms: i64,
    pub complete: bool,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub failed: BTreeSet<UpdateFailure>,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum UpdateFailure {
    Unreachable { registry: String },
    Invalid { registry: String },
    Bounded { registry: String },
    NotMapped { scope: String },
}

/// Whether an installed package has releases that the poll didn't look at,
/// because the package is new here or went back to an older version since.
fn has_unchecked_packages(
    selection: &InstallSelection,
    checked: &BTreeSet<String>,
    versions: &BTreeMap<String, String>,
) -> bool {
    selection.closure.iter().any(|pin| {
        pin.source.catalog().is_some()
            && (!checked.contains(&pin.name)
                || versions
                    .get(&pin.name)
                    .is_some_and(|checked| !covers_releases_after(checked, &pin.version)))
    })
}

/// Whether a check made while `checked` was installed looked at every release
/// that `newer_release` allows for `installed`.
fn covers_releases_after(checked: &str, installed: &str) -> bool {
    if checked == installed {
        return true;
    }
    let (Ok(checked), Ok(installed)) = (checked.parse::<Version>(), installed.parse::<Version>())
    else {
        return false;
    };
    // An installed pre-release also allows newer pre-releases of its version,
    // which a check from another version skipped.
    checked < installed && installed.pre.is_empty()
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct InstalledUpdate {
    version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    approval_here: Option<crate::catalog_installed::ApprovalHere>,
    #[serde(flatten)]
    verdict: crate::catalog_auto_updates::Verdict,
    #[serde(skip)]
    offer: Offer,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Offer {
    pub pin: CatalogPin,
    pub from_version: String,
    pub first_party: bool,
    pub base: String,
}

pub fn newer_release(installed: &Version, version: &Version) -> bool {
    version > installed
        && (version.pre.is_empty()
            || (!installed.pre.is_empty()
                && (version.major, version.minor, version.patch)
                    == (installed.major, installed.minor, installed.patch)))
}

pub struct HeldLock {
    pub selection: InstallSelection,
    manifests: BTreeMap<String, Manifest>,
}

impl HeldLock {
    pub fn load(selection: InstallSelection, folder: &Path) -> Self {
        let manifests = selection
            .closure
            .iter()
            .filter_map(|pin| {
                let source = pin.source.catalog()?;
                let bytes =
                    crate::catalog_blob::read_verified(folder, &source.manifest_sha256).ok()?;
                if bytes.len() > entorhinal_catalog::archive::MANIFEST_MAX {
                    return None;
                }
                let manifest = record::parse_manifest(&bytes).ok()?;
                (manifest.name == pin.name
                    && manifest.version == pin.version
                    && manifest.kind == pin.kind
                    && manifest.memory_profile().ok()?.map(|profile| profile.role) == pin.role)
                    .then(|| (pin.name.clone(), manifest))
            })
            .collect();
        Self {
            selection,
            manifests,
        }
    }

    fn other_roots(&self, updated: &str) -> Option<BTreeSet<String>> {
        let mut kept = BTreeSet::new();
        let mut queue: VecDeque<_> = self
            .selection
            .pins
            .iter()
            .filter(|root| root.source.catalog().is_some())
            .map(|root| root.name.clone())
            .collect();
        while let Some(name) = queue.pop_front() {
            // An update review does not pin the old version or follow its old
            // dependency edges, even if another root depends on the subject.
            if name != updated && kept.insert(name.clone()) {
                queue.extend(self.manifests.get(&name)?.requires.packages.keys().cloned());
            }
        }
        Some(kept)
    }
}

impl RegistryStore {
    pub fn catalog_update_poll_previous(&self) -> Result<Option<UpdatePoll>, RegistryError> {
        self.read(read_poll)
    }

    pub fn catalog_update_scope_feeds(
        &self,
    ) -> Result<BTreeMap<String, ScopeFeedCheckpoint>, RegistryError> {
        self.read(|conn| {
            let mut feeds = conn.prepare(
                "SELECT f.scope, f.registry_url, r.incarnation, f.feed_seq, f.etag
                 FROM catalog_feed f
                 JOIN catalog_registry r ON r.url=f.registry_url
                 LEFT JOIN catalog_scope_map m ON m.scope=f.scope
                 WHERE f.registry_url=COALESCE(m.registry_url,
                     (SELECT url FROM catalog_registry WHERE is_default=1))",
            )?;
            // Publisher revocations are held by scope, not by publisher or
            // registry alone. Only use them with the current mapping above.
            let mut revocations = conn.prepare(
                "SELECT fingerprint, compromise_from, reason FROM catalog_publisher_revocation
                 WHERE scope=?1 ORDER BY fingerprint",
            )?;
            let mut rows = feeds.query([])?;
            let mut checkpoints = BTreeMap::new();
            while let Some(row) = rows.next()? {
                let scope: String = row.get(0)?;
                let mut held = revocations.query(params![scope])?;
                let mut digest = blake3::Hasher::new();
                while let Some(revocation) = held.next()? {
                    for column in 0..3 {
                        let field: String = revocation.get(column)?;
                        digest.update(&(field.len() as u64).to_le_bytes());
                        digest.update(field.as_bytes());
                    }
                }
                checkpoints.insert(
                    scope,
                    ScopeFeedCheckpoint {
                        registry_url: row.get(1)?,
                        registry_incarnation: row.get(2)?,
                        feed_seq: crate::sql_integer::unsigned(row, 3)?,
                        etag: row.get(4)?,
                        revocations_digest: digest.finalize().to_hex().to_string(),
                    },
                );
            }
            Ok(checkpoints)
        })
    }

    pub fn catalog_auto_update_offers(&self) -> Result<Vec<Offer>, RegistryError> {
        self.read(|conn| {
            let selection = crate::catalog_install_target::read(conn)?;
            let (updates, _) = read_updates(conn, self.store_folder(), &selection)?;
            Ok(updates.into_values().map(|offer| offer.offer).collect())
        })
    }

    /// The offer for one package, without resolving updates for the others.
    pub fn catalog_auto_update_offer(&self, name: &str) -> Result<Option<Offer>, RegistryError> {
        self.read(|conn| {
            let selection = crate::catalog_install_target::read(conn)?;
            let (mut updates, _) =
                read_updates_of(conn, self.store_folder(), &selection, Some(name))?;
            Ok(updates.remove(name).map(|update| update.offer))
        })
    }

    pub fn catalog_update_check_progress(
        &self,
        detect_new_packages: bool,
    ) -> Result<(Option<i64>, bool), RegistryError> {
        self.read(|conn| {
            type Checked = (Option<i64>, Option<String>, Option<String>);
            let (checked_at, packages, versions): Checked = conn
                .query_row(
                    "SELECT json_extract(snapshot, '$.status.checked_at_ms'),
                            CASE WHEN ?1 THEN json_extract(snapshot, '$.checked_roots') END,
                            CASE WHEN ?1 THEN json_extract(snapshot, '$.checked_versions') END
                     FROM catalog_update_poll WHERE id=1",
                    [detect_new_packages],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?
                .unwrap_or_default();
            let unchecked = if detect_new_packages {
                let checked = packages
                    .as_deref()
                    .and_then(|text| serde_json::from_str(text).ok())
                    .unwrap_or_default();
                let versions = versions
                    .as_deref()
                    .and_then(|text| serde_json::from_str(text).ok())
                    .unwrap_or_default();
                has_unchecked_packages(
                    &crate::catalog_install_target::read(conn)?,
                    &checked,
                    &versions,
                )
            } else {
                false
            };
            Ok((checked_at, unchecked))
        })
    }

    pub fn catalog_save_update_poll(&self, poll: &UpdatePoll) -> Result<(), CatalogWriteError> {
        let text = serde_json::to_string(poll).map_err(|error| {
            CatalogWriteError::Store(crate::shared_entry::decode_error(error).into())
        })?;
        self.catalog_transaction(|tx| {
            tx.execute(
                "INSERT INTO catalog_update_poll VALUES (1,?1) ON CONFLICT(id) DO UPDATE
                 SET snapshot=excluded.snapshot WHERE snapshot<>excluded.snapshot",
                [text],
            )
            .map_err(|error| CatalogWriteError::Store(error.into()))?;
            Ok(())
        })
    }

    pub fn catalog_update_fits(
        &self,
        lock: &HeldLock,
        caps: &[String],
        platform: &str,
        offer: &UpdateCandidate,
        dependencies: impl IntoIterator<Item = impl std::borrow::Borrow<UpdateCandidate>>,
    ) -> Result<bool, RegistryError> {
        let dependencies: Vec<_> = dependencies.into_iter().collect();
        self.read(|conn| {
            let fit = Fit::new(conn, lock, caps, platform)?;
            fit.accepts(
                offer,
                dependencies.iter().map(|candidate| candidate.borrow()),
            )
        })
    }
}

struct Fit<'a> {
    conn: &'a Connection,
    lock: &'a HeldLock,
    caps: &'a [String],
    platform: &'a str,
    registries: Vec<catalog::CatalogRegistry>,
}

impl<'a> Fit<'a> {
    fn new(
        conn: &'a Connection,
        lock: &'a HeldLock,
        caps: &'a [String],
        platform: &'a str,
    ) -> rusqlite::Result<Self> {
        Ok(Self {
            conn,
            lock,
            caps,
            platform,
            registries: catalog::read_registries(conn)?,
        })
    }

    fn eligible(
        &self,
        pin: &CatalogPin,
        candidate: Option<&UpdateCandidate>,
    ) -> rusqlite::Result<bool> {
        let Some((scope, _)) = pin.name.split_once('/') else {
            return Ok(false);
        };
        if let Some(candidate) = candidate {
            let url = catalog::registry_for_scope(self.conn, scope)?;
            if url.as_ref() != Some(&candidate.registry_url)
                || !self.registries.iter().any(|registry| {
                    registry.url == candidate.registry_url
                        && registry.incarnation == candidate.registry_incarnation
                        && registry.roots == candidate.registry_roots
                })
            {
                return Ok(false);
            }
        }
        let id = PackIdentity::from_pin(pin);
        // Withdrawing a version stops computers from moving to it. One that
        // already has it keeps it, so it must not hold back other packages.
        Ok(
            crate::catalog_trust::effective_status(self.conn, &id)?.is_some_and(|status| {
                !status_blocks(&status)
                    && (candidate.is_none() || status["state"] != "withdrawn")
                    && status["archive_sha256"] == id.archive_sha256
                    && status["publisher_key"] == id.publisher_fingerprint
            }),
        )
    }

    fn accepts<'b>(
        &self,
        offer: &'b UpdateCandidate,
        dependencies: impl IntoIterator<Item = &'b UpdateCandidate>,
    ) -> rusqlite::Result<bool> {
        let subject = &offer.pin.name;
        let Some(kept) = self.lock.other_roots(subject) else {
            return Ok(false);
        };
        let mut roots: BTreeMap<_, _> = self
            .lock
            .selection
            .pins
            .iter()
            .filter(|root| root.source.catalog().is_some())
            .map(|root| (root.name.clone(), format!("={}", root.version)))
            .collect();
        if !self.eligible(&offer.pin, Some(offer))? {
            return Ok(false);
        }
        if let Some(range) = roots.get_mut(subject) {
            *range = format!("={}", offer.pin.version);
        } else {
            // A dependency release has to fit the dependents already installed,
            // even if solving its new requirements could move one of them.
            let Ok(version) = offer.pin.version.parse() else {
                return Ok(false);
            };
            for name in &kept {
                if let Some(range) = self.lock.manifests[name].requires.packages.get(subject) {
                    if !range.parse::<Range>().is_ok_and(|r| r.satisfies(&version)) {
                        return Ok(false);
                    }
                }
            }
        }

        let dependencies: Vec<_> = dependencies.into_iter().collect();
        // As in an update review, other roots stay exact and the packages they
        // reach keep their held versions while those still fit. A dependency
        // that is not a selected root and whose held version no longer fits is
        // released to the verified candidates, one package per pass, so the
        // loop ends within the closure size.
        let mut released = BTreeSet::new();
        let (inputs, picks) = loop {
            let mut inputs = BTreeMap::new();
            for pin in &self.lock.selection.closure {
                if kept.contains(&pin.name) {
                    let eligible = self.eligible(pin, None)?;
                    if !eligible && !released.contains(&pin.name) {
                        return Ok(false);
                    }
                    if eligible {
                        inputs.insert(
                            (&pin.name, &pin.version),
                            (pin, &self.lock.manifests[&pin.name]),
                        );
                    }
                } else if let Some(manifest) = self
                    .lock
                    .manifests
                    .get(&pin.name)
                    .filter(|_| &pin.name != subject)
                {
                    // Only the updated package brought this dependency in, so
                    // it may move, but its installed version stays a choice
                    // even if a withdrawal removed it from the candidates.
                    if self.eligible(pin, None)? {
                        inputs.insert((&pin.name, &pin.version), (pin, manifest));
                    }
                }
            }
            inputs.insert((subject, &offer.pin.version), (&offer.pin, &offer.manifest));
            for &candidate in &dependencies {
                let pin = &candidate.pin;
                if &pin.name != subject
                    && (!kept.contains(&pin.name) || released.contains(&pin.name))
                    && self.eligible(pin, Some(candidate))?
                {
                    // A released package keeps its held identity for its held version.
                    inputs
                        .entry((&pin.name, &pin.version))
                        .or_insert((pin, &candidate.manifest));
                }
            }
            let mut registry = BTreeMap::<_, Vec<_>>::new();
            for ((name, version), (pin, manifest)) in &inputs {
                registry
                    .entry((*name).clone())
                    .or_default()
                    .push(RegistryVersion {
                        version: (*version).clone(),
                        kind: pin.kind,
                        role: pin.role,
                        status: State::Available,
                        requires: manifest.requires.clone(),
                        refs: persona_refs(manifest),
                    });
            }
            let subjects = roots.keys().cloned().collect::<Vec<_>>();
            match resolve_install_roots(registry, &roots, &subjects, &BTreeMap::new(), self.caps) {
                Ok(picks) => break (inputs, picks),
                Err(
                    ResolveError::NoMatchingVersion { package, .. }
                    | ResolveError::RangeConflict { package, .. },
                ) if kept.contains(&package)
                    && !roots.contains_key(&package)
                    && released.insert(package.clone()) => {}
                Err(_) => return Ok(false),
            }
        };
        if picks.get(subject) != Some(&offer.pin.version) {
            return Ok(false);
        }
        let manifests = picks.iter().map(|(name, version)| inputs[&(name, version)]);
        for (pin, manifest) in manifests.clone() {
            if (roots.contains_key(&pin.name) && !is_root_kind(pin.kind, pin.role))
                || (pin.kind == Kind::Ability
                    && !manifest.body["ability"]["platforms"]
                        .as_array()
                        .is_some_and(|items| {
                            items
                                .iter()
                                .any(|item| item.as_str() == Some(self.platform))
                        }))
            {
                return Ok(false);
            }
        }
        Ok(github_leaves(
            manifests.map(|(_, manifest)| manifest),
            &self.lock.selection.closure,
        )
        .is_ok())
    }
}

pub(crate) fn read_updates(
    conn: &Connection,
    folder: &Path,
    selection: &InstallSelection,
) -> rusqlite::Result<Updates> {
    read_updates_of(conn, folder, selection, None)
}

type Updates = (BTreeMap<String, InstalledUpdate>, Option<UpdateCheckStatus>);

fn read_poll(conn: &Connection) -> rusqlite::Result<Option<UpdatePoll>> {
    let text: Option<String> = conn
        .query_row(
            "SELECT snapshot FROM catalog_update_poll WHERE id=1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(text.and_then(|text| serde_json::from_str(&text).ok()))
}

/// Reads the updates of every selected package, or only of `subject`. Checking
/// whether one update can be installed resolves the whole selection again, so
/// skip the packages nobody asked about.
fn read_updates_of(
    conn: &Connection,
    folder: &Path,
    selection: &InstallSelection,
    subject: Option<&str>,
) -> rusqlite::Result<Updates> {
    let mut updates = BTreeMap::new();
    let Some(mut poll) = read_poll(conn)? else {
        return Ok((updates, None));
    };
    if let Some(status) = &mut poll.status {
        status.complete &=
            !has_unchecked_packages(selection, &poll.checked_packages, &poll.checked_versions);
    }
    if poll.packages.is_empty() || selection.pins.is_empty() {
        return Ok((updates, poll.status));
    }
    let lock = HeldLock::load(selection.clone(), folder);
    let fit = Fit::new(conn, &lock, &poll.caps, &poll.platform)?;
    let candidates: BTreeMap<_, _> = poll
        .candidates
        .iter()
        .map(|candidate| ((&candidate.pin.name, &candidate.pin.version), candidate))
        .collect();
    let base = format!("{}:{}", selection.digest()?, selection.incarnation_digest());
    for package in selection
        .closure
        .iter()
        .filter(|package| subject.is_none_or(|name| name == package.name))
    {
        let Some(attempts) = poll.packages.get(&package.name) else {
            continue;
        };
        let Ok(installed) = package.version.parse() else {
            continue;
        };
        for attempt in attempts {
            let Some(offer) = candidates.get(&(&package.name, &attempt.version)) else {
                continue;
            };
            if !attempt
                .version
                .parse()
                .is_ok_and(|version| newer_release(&installed, &version))
            {
                continue;
            }
            let dependencies = attempt
                .dependencies
                .iter()
                .filter_map(|(name, version)| candidates.get(&(name, version)).copied());
            if offer.pin.kind == package.kind && fit.accepts(offer, dependencies)? {
                let approval_here = local_approval_needed(conn, &offer.pin, offer.first_party)?
                    .then_some(crate::catalog_installed::ApprovalHere::Needed);
                let offer = Offer {
                    pin: offer.pin.clone(),
                    from_version: package.version.clone(),
                    first_party: offer.first_party,
                    base: base.clone(),
                };
                let verdict = crate::catalog_auto_updates::verdict(conn, &offer)?;
                updates.insert(
                    package.name.clone(),
                    InstalledUpdate {
                        version: attempt.version.clone(),
                        approval_here,
                        verdict,
                        offer,
                    },
                );
                break;
            }
            if attempt.truncated {
                break;
            }
        }
    }
    Ok((updates, poll.status))
}
