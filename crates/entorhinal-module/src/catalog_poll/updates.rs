use super::*;
use entorhinal_catalog::{
    names,
    semver::{Range, Version},
};
use entorhinal_core::{
    catalog_agent::CatalogPin,
    catalog_updates::{
        newer_release, HeldLock, Release, ScopeFeedCheckpoint, UpdateAttempt, UpdateCandidate,
        UpdateCheckStatus, UpdateFailure, UpdatePoll,
    },
};
use serde_json::Value;
use std::{collections::VecDeque, sync::Arc};

const MAX_PACKAGES: usize = 64;
const MAX_VERSIONS: usize = 16;
const UPDATE_BUDGET: Duration = Duration::from_secs(30);

fn storage(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::new("storage_error", error.to_string())
}

enum Unproved {
    Bound(BTreeSet<String>),
    Failed(String, Cow<'static, str>),
}

fn unreachable(code: &str) -> bool {
    matches!(
        code,
        "registry_transport"
            | "registry_timeout"
            | "registry_http_error"
            | "catalog_timeout"
            | "status_unavailable"
            | "status_key_unavailable"
            | "publish_unavailable"
            | "feed_after_unavailable"
            | "hub_unavailable"
            | "store_unavailable"
    )
}

fn scope(name: &str) -> &str {
    name.split_once('/').map_or(name, |(scope, _)| scope)
}

enum Unchanged<'a> {
    NoAttempts,
    Attempts(&'a [UpdateAttempt], Vec<&'a UpdateCandidate>),
}

struct Reuse<'a> {
    previous: &'a UpdatePoll,
    candidates: BTreeMap<(&'a str, &'a str), &'a UpdateCandidate>,
    current: &'a BTreeMap<String, ScopeFeedCheckpoint>,
    fresh: &'a BTreeSet<String>,
}

impl<'a> Reuse<'a> {
    fn dependency_unchanged(&self, name: &str) -> bool {
        let scope = scope(name);
        self.fresh.contains(scope)
            && self.previous.scope_feeds.get(scope).is_some_and(|before| {
                before.etag.is_some() && self.current.get(scope) == Some(before)
            })
    }

    fn package(&self, worker: &Worker, package: &CatalogPin) -> Option<Unchanged<'a>> {
        if !self.previous.checked_packages.contains(&package.name)
            || self.previous.checked_versions.get(&package.name) != Some(&package.version)
        {
            return None;
        }
        let scope = scope(&package.name);
        let before = self.previous.scope_feeds.get(scope)?;
        let after = self.current.get(scope)?;
        if !self.fresh.contains(scope)
            || before.etag.is_none()
            || after.etag.is_none()
            || before.registry_url != after.registry_url
            || before.registry_incarnation != after.registry_incarnation
            || before.revocations_digest != after.revocations_digest
        {
            return None;
        }
        let changes = worker.feed_deltas.lock().unwrap().changed_between(
            scope,
            &after.registry_url,
            &after.registry_incarnation,
            before.feed_seq,
            after.feed_seq,
        )?;
        let Some(attempts) = self.previous.packages.get(&package.name) else {
            return (!changes.contains(&package.name)).then_some(Unchanged::NoAttempts);
        };
        if before.feed_seq != after.feed_seq {
            return None;
        }
        let mut candidates = Vec::new();
        for attempt in attempts {
            candidates.push(
                *self
                    .candidates
                    .get(&(package.name.as_str(), &attempt.version))?,
            );
            for (name, version) in &attempt.dependencies {
                if !self.dependency_unchanged(name) {
                    return None;
                }
                candidates.push(*self.candidates.get(&(name.as_str(), version.as_str()))?);
            }
        }
        // A manifest can require a package that had no eligible release, so
        // checking only the resolved candidate rows would miss that scope.
        if candidates.iter().any(|candidate| {
            candidate
                .manifest
                .requires
                .packages
                .keys()
                .any(|name| !self.dependency_unchanged(name))
        }) {
            return None;
        }
        Some(Unchanged::Attempts(attempts, candidates))
    }
}

struct Listing {
    scope: String,
    versions: Vec<(Version, String)>,
    document: Value,
}

type Settings = (Arc<Vec<String>>, &'static str);

struct Fetch<'a> {
    worker: &'a Worker,
    trusts: BTreeMap<String, CatalogTrust>,
    listings: BTreeMap<String, Result<Listing, Cow<'static, str>>>,
    verified: BTreeMap<Release, Result<Option<Arc<UpdateCandidate>>, Cow<'static, str>>>,
    settings: Option<Result<Settings, Cow<'static, str>>>,
    current: String,
}

impl Fetch<'_> {
    async fn settings(&mut self) -> Result<Settings, Cow<'static, str>> {
        if self.settings.is_none() {
            let result = match &self.worker.update_work {
                Some(work) => work
                    .update_settings()
                    .await
                    .map_err(|error| error.code.into()),
                None => {
                    #[cfg(test)]
                    let caps = self.worker.test_update_caps.clone().unwrap_or_default();
                    #[cfg(not(test))]
                    let caps = vec![];
                    Ok((caps, std::env::consts::OS))
                }
            };
            self.settings = Some(result.map(|(caps, platform)| (Arc::new(caps), platform)));
        }
        self.settings.as_ref().unwrap().clone()
    }

    async fn fetch_listing(&mut self, name: &str) -> Result<Listing, Cow<'static, str>> {
        let scope = format!(
            "@{}",
            names::map_name(name).map_err(|_| "invalid_reply")?.scope
        );
        if !self.trusts.contains_key(&scope) {
            let store = self.worker.store().ok_or("store_unavailable")?;
            let mut trust =
                crate::catalog_sql::run(self.worker.scope_trust_job(store, scope.clone()))
                    .await
                    .map_err(|error| error.code)?;
            trust.sql = self.worker.sql.clone();
            trust.clock = self.worker.clock;
            trust.share_scope_keys();
            self.trusts.insert(scope.clone(), trust);
        }
        let (versions, document) = self.trusts[&scope]
            .versions_with_listing(name)
            .await
            .map_err(|error| error.code())?;
        let mut versions: Vec<_> = versions
            .into_iter()
            .map(|text| {
                text.parse::<Version>()
                    .map(|version| (version, text))
                    .map_err(|_| "invalid_reply")
            })
            .collect::<Result<_, _>>()?;
        versions.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        if versions.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Cow::Borrowed("invalid_reply"));
        }
        Ok(Listing {
            scope,
            versions,
            document,
        })
    }

    async fn listing(&mut self, name: &str) -> Result<&[(Version, String)], Unproved> {
        self.current = name.into();
        if !self.listings.contains_key(name) {
            if self.listings.len() >= MAX_PACKAGES {
                return Err(Unproved::Bound(BTreeSet::from([name.into()])));
            }
            let result = self.fetch_listing(name).await;
            self.listings.insert(name.into(), result);
        }
        self.listings[name]
            .as_ref()
            .map(|listing| listing.versions.as_slice())
            .map_err(|code| Unproved::Failed(name.into(), code.clone()))
    }

    async fn candidate(
        &mut self,
        name: &str,
        version: &str,
    ) -> Result<Option<Arc<UpdateCandidate>>, Unproved> {
        self.current = name.into();
        let key = (name.into(), version.into());
        if !self.verified.contains_key(&key) {
            // Count all attempts, not just versions that passed verification.
            if self
                .verified
                .range((name.to_owned(), String::new())..)
                .take_while(|((package, _), _)| package == name)
                .count()
                >= MAX_VERSIONS
            {
                return Err(Unproved::Bound(BTreeSet::from([name.into()])));
            }
            let listing = self.listings[name].as_ref().expect("listing succeeded");
            let trust = self
                .trusts
                .get_mut(&listing.scope)
                .expect("listing has a scope");
            let result = match trust
                .verify_update_version(name, version, &listing.document)
                .await
            {
                Ok((verified, first_party)) => {
                    let pin = crate::catalog_install_target::package_pin(&verified, false)
                        .map_err(|error| Unproved::Failed(name.into(), error.code.into()))?;
                    let registry = trust.registry();
                    Ok(Some(Arc::new(UpdateCandidate {
                        pin,
                        manifest: verified.manifest,
                        first_party,
                        registry_url: registry.url.clone(),
                        registry_incarnation: registry.incarnation.clone(),
                        registry_roots: registry.roots.clone(),
                    })))
                }
                Err(error)
                    if matches!(
                        error.code().as_ref(),
                        "version_tombstoned" | "version_revoked" | "version_withdrawn"
                    ) =>
                {
                    Ok(None)
                }
                Err(error) => Err(error.code()),
            };
            self.verified.insert(key.clone(), result);
        }
        self.verified[&key]
            .clone()
            .map_err(|code| Unproved::Failed(name.into(), code))
    }

    async fn graph(
        &mut self,
        offer: &UpdateCandidate,
    ) -> Result<(Vec<Arc<UpdateCandidate>>, BTreeSet<String>), Unproved> {
        let mut candidates = Vec::new();
        let mut truncated = BTreeSet::new();
        let edges = |candidate: &UpdateCandidate| candidate.manifest.requires.packages.clone();
        let mut queue: VecDeque<_> = edges(offer).into_iter().collect();
        let mut seen = BTreeSet::new();
        let mut checked = BTreeMap::<String, BTreeSet<String>>::new();
        // The resolver only picks a version inside every requested range, so
        // versions outside them neither need a fetch nor make a search partial.
        // Different dependents can ask for different ranges of one package.
        while let Some((name, text)) = queue.pop_front() {
            if name == offer.pin.name || !seen.insert((name.clone(), text.clone())) {
                continue;
            }
            let Ok(range) = text.parse::<Range>() else {
                continue;
            };
            let checked = checked.entry(name.clone()).or_default();
            let versions: Vec<_> = self
                .listing(&name)
                .await?
                .iter()
                .filter(|(version, text)| range.satisfies(version) && !checked.contains(text))
                .map(|(_, text)| text.clone())
                .collect();
            let room = MAX_VERSIONS - checked.len();
            if versions.len() > room {
                truncated.insert(name.clone());
            }
            for version in versions.into_iter().take(room) {
                let candidate = match self.candidate(&name, &version).await {
                    Ok(candidate) => candidate,
                    // Other packages in this poll already used up the fetches
                    // for this one. The versions checked so far may still fit.
                    Err(Unproved::Bound(names)) => {
                        truncated.extend(names);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                checked.insert(version);
                if let Some(candidate) = candidate {
                    queue.extend(edges(&candidate));
                    candidates.push(candidate);
                }
            }
        }
        Ok((candidates, truncated))
    }

    async fn package(
        &mut self,
        lock: &Arc<HeldLock>,
        package: &CatalogPin,
    ) -> Result<Vec<UpdateAttempt>, Unproved> {
        let installed = package
            .version
            .parse()
            .map_err(|_| Unproved::Failed(package.name.clone(), Cow::Borrowed("invalid_reply")))?;
        let versions: Vec<_> = self
            .listing(&package.name)
            .await?
            .iter()
            .filter(|(version, _)| newer_release(&installed, version))
            .map(|(_, text)| text.clone())
            .collect();
        let mut attempts = Vec::new();
        for version in versions {
            let Some(offer) = self.candidate(&package.name, &version).await? else {
                continue;
            };
            if offer.pin.kind != package.kind {
                continue;
            }
            // Catalog discovery is only needed when there is a release to
            // resolve. An offline daemon should not fail a poll with no offers.
            let failed = |code| Unproved::Failed(package.name.clone(), code);
            let (caps, platform) = self.settings().await.map_err(failed)?;
            // Keep the published alternatives even when a dependency is pinned
            // today: a later selection can release it without another poll.
            let (dependencies, truncated) = self.graph(&offer).await?;
            let attempt = UpdateAttempt {
                version,
                dependencies: dependencies
                    .iter()
                    .map(|candidate| (candidate.pin.name.clone(), candidate.pin.version.clone()))
                    .collect(),
                truncated: !truncated.is_empty(),
            };
            let store = self
                .worker
                .store()
                .ok_or_else(|| failed(Cow::Borrowed("store_unavailable")))?;
            let lock = lock.clone();
            let fits = crate::catalog_sql::run(self.worker.sql.tracked(move || {
                store
                    .catalog_update_fits(&lock, &caps, platform, &offer, dependencies)
                    .map_err(storage)
            }))
            .await
            .map_err(|error| failed(error.code))?;
            attempts.push(attempt);
            if fits {
                break;
            }
            if !truncated.is_empty() {
                return Err(Unproved::Bound(truncated));
            }
        }
        Ok(attempts)
    }
}

impl Worker {
    async fn update_scope_feeds(
        &self,
    ) -> Result<BTreeMap<String, ScopeFeedCheckpoint>, Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        crate::catalog_sql::run(
            self.sql
                .tracked(move || store.catalog_update_scope_feeds().map_err(storage)),
        )
        .await
        .map_err(|error| error.code)
    }

    pub(super) async fn discover_updates(
        &self,
        hourly: bool,
        fresh_scopes: &BTreeSet<String>,
    ) -> Result<(UpdatePoll, Option<Cow<'static, str>>), Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let (lock, registries, previous, selection_digest) =
            crate::catalog_sql::run(self.sql.tracked(move || {
                let selection = store.catalog_install_selection().map_err(storage)?;
                let selection_digest = format!(
                    "{}:{}",
                    selection.digest().map_err(storage)?,
                    selection.incarnation_digest()
                );
                Ok::<_, CatalogError>((
                    Arc::new(HeldLock::load(selection, store.store_folder())),
                    store.catalog_registries().map_err(storage)?,
                    store.catalog_update_poll_previous().map_err(storage)?,
                    selection_digest,
                ))
            }))
            .await
            .map_err(|error| error.code)?;
        let mapped: BTreeMap<_, _> = registries
            .iter()
            .flat_map(|registry| {
                registry
                    .scopes
                    .iter()
                    .map(move |scope| (scope.as_str(), &registry.url))
            })
            .collect();
        let default = registries.iter().find(|registry| registry.is_default);
        let closure = &lock.selection.closure;
        let mut fresh = fresh_scopes.clone();
        if let Some(previous) = previous.as_ref().filter(|_| !hourly) {
            let installed: BTreeSet<_> = closure
                .iter()
                .filter(|pin| pin.source.catalog().is_some())
                .map(|pin| scope(&pin.name))
                .collect();
            let deadline = Instant::now() + UPDATE_BUDGET;
            for scope in installed {
                if !fresh.contains(scope)
                    && previous
                        .scope_feeds
                        .get(scope)
                        .is_some_and(|cp| cp.etag.is_some())
                {
                    match tokio::time::timeout_at(deadline, self.refresh_scope(scope)).await {
                        Ok(Ok(())) => {
                            fresh.insert(scope.into());
                        }
                        Ok(Err(_)) => (),
                        Err(_) => break,
                    }
                }
            }
        }
        let current = self.update_scope_feeds().await?;
        let reuse = previous
            .as_ref()
            .filter(|prev| {
                prev.status.as_ref().is_some_and(|status| status.complete)
                    && prev.selection_digest.as_deref() == Some(&selection_digest)
            })
            .map(|previous| Reuse {
                previous,
                candidates: previous
                    .candidates
                    .iter()
                    .map(|candidate| {
                        (
                            (candidate.pin.name.as_str(), candidate.pin.version.as_str()),
                            candidate,
                        )
                    })
                    .collect(),
                current: &current,
                fresh: &fresh,
            });
        let mut poll = UpdatePoll {
            selection_digest: Some(selection_digest),
            ..Default::default()
        };
        let deadline = Instant::now() + UPDATE_BUDGET;
        let mut last_error = None;
        let mut failed = BTreeSet::new();
        let mut report = |name: &str, error: Option<&str>| {
            let scope = scope(name);
            let registry = mapped
                .get(scope)
                .copied()
                .or_else(|| default.map(|registry| &registry.url));
            failed.insert(match registry.cloned() {
                None => UpdateFailure::NotMapped {
                    scope: scope.into(),
                },
                Some(registry) => match error {
                    None => UpdateFailure::Bounded { registry },
                    Some(code) if unreachable(code) => UpdateFailure::Unreachable { registry },
                    Some(_) => UpdateFailure::Invalid { registry },
                },
            });
        };
        let mut fetch = Fetch {
            worker: self,
            trusts: BTreeMap::new(),
            listings: BTreeMap::new(),
            verified: BTreeMap::new(),
            settings: None,
            current: String::new(),
        };
        let mut expired = false;
        let mut carried = BTreeMap::new();
        // Check roots first so the shared search budget still prioritizes them.
        for package in closure
            .iter()
            .filter(|pin| pin.root)
            .chain(closure.iter().filter(|pin| !pin.root))
            .filter(|pin| pin.source.catalog().is_some())
        {
            poll.checked_packages.insert(package.name.clone());
            poll.checked_versions
                .insert(package.name.clone(), package.version.clone());
            if expired {
                report(&package.name, Some("catalog_timeout"));
                continue;
            }
            fetch.current.clone_from(&package.name);
            let check = async {
                if let Some(reuse) = &reuse {
                    match reuse.package(self, package) {
                        Some(Unchanged::NoAttempts) => return Ok(Vec::new()),
                        Some(Unchanged::Attempts(attempts, candidates))
                            if fetch.settings().await.is_ok_and(|(caps, platform)| {
                                caps.as_slice() == reuse.previous.caps.as_slice()
                                    && platform == reuse.previous.platform
                            }) =>
                        {
                            for candidate in candidates {
                                carried
                                    .entry((
                                        candidate.pin.name.clone(),
                                        candidate.pin.version.clone(),
                                    ))
                                    .or_insert_with(|| candidate.clone());
                            }
                            return Ok(attempts.to_vec());
                        }
                        _ => (),
                    }
                }
                fetch.package(&lock, package).await
            };
            match tokio::time::timeout_at(deadline, check).await {
                Ok(Ok(attempts)) if !attempts.is_empty() => {
                    poll.packages.insert(package.name.clone(), attempts);
                }
                Ok(Ok(_)) => (),
                Ok(Err(Unproved::Bound(names))) => {
                    for name in &names {
                        report(name, None);
                    }
                }
                Ok(Err(Unproved::Failed(name, error))) => {
                    report(&name, Some(&error));
                    last_error = Some(error);
                }
                Err(_) => {
                    report(&fetch.current, Some("catalog_timeout"));
                    last_error = Some(Cow::Borrowed("catalog_timeout"));
                    expired = true;
                }
            }
        }
        if failed
            .iter()
            .any(|entry| matches!(entry, UpdateFailure::Bounded { .. }))
        {
            tracing::warn!(max_packages = MAX_PACKAGES, max_versions_per_package = MAX_VERSIONS,
                "catalog update discovery reached its search limit; unchecked releases are not advertised");
        }
        if let Some(Ok((caps, platform))) = fetch.settings {
            poll.caps = Arc::unwrap_or_clone(caps);
            poll.platform = platform.into();
            carried.extend(fetch.verified.into_iter().filter_map(|(release, result)| {
                result
                    .ok()
                    .flatten()
                    .map(|candidate| (release, Arc::unwrap_or_clone(candidate)))
            }));
            poll.candidates = carried.into_values().collect();
        }
        // A feed written by another operation during discovery may describe
        // releases that the listings never saw. Keep the checkpoints taken
        // before any listing fetch so the next check still has to cover them.
        poll.scope_feeds = current;
        poll.status = Some(UpdateCheckStatus {
            checked_at_ms: 0,
            complete: failed.is_empty(),
            failed,
        });
        Ok((poll, last_error))
    }

    pub(super) async fn save_updates(&self, mut poll: UpdatePoll) -> Result<(), Cow<'static, str>> {
        // Publish offers and completion status together so a failed listing
        // does not leave an offer from a previous check on that package.
        poll.status.as_mut().expect("check finished").checked_at_ms = (self.clock)();
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        crate::catalog_sql::run(
            self.sql
                .tracked(move || store.catalog_save_update_poll(&poll).map_err(storage)),
        )
        .await
        .map_err(|error| error.code)
    }
}
