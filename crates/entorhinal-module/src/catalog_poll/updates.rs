use super::*;
use entorhinal_catalog::{names, semver::Version};
use entorhinal_core::{
    catalog_install_target::InstallPin,
    catalog_updates::{
        newer_release, HeldLock, Release, UpdateAttempt, UpdateCandidate, UpdatePoll,
    },
};
use serde_json::Value;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};

const MAX_PACKAGES: usize = 64;
const MAX_VERSIONS: usize = 4;
const UPDATE_BUDGET: Duration = Duration::from_secs(30);

fn storage(error: impl std::fmt::Display) -> CatalogError {
    CatalogError::new("storage_error", error.to_string())
}

enum Unproved {
    Bound,
    Failed(Cow<'static, str>),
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
}

impl Fetch<'_> {
    async fn settings(&mut self) -> Result<Settings, Unproved> {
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
        self.settings
            .as_ref()
            .unwrap()
            .clone()
            .map_err(Unproved::Failed)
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
        if !self.listings.contains_key(name) {
            if self.listings.len() >= MAX_PACKAGES {
                return Err(Unproved::Bound);
            }
            let result = self.fetch_listing(name).await;
            self.listings.insert(name.into(), result);
        }
        self.listings[name]
            .as_ref()
            .map(|listing| listing.versions.as_slice())
            .map_err(|code| Unproved::Failed(code.clone()))
    }

    async fn candidate(
        &mut self,
        name: &str,
        version: &str,
    ) -> Result<Option<Arc<UpdateCandidate>>, Unproved> {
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
                return Err(Unproved::Bound);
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
                        .map_err(|error| Unproved::Failed(error.code.into()))?;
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
        self.verified[&key].clone().map_err(Unproved::Failed)
    }

    async fn graph(
        &mut self,
        offer: &UpdateCandidate,
    ) -> Result<(Vec<Arc<UpdateCandidate>>, bool), Unproved> {
        let mut candidates = Vec::new();
        let mut truncated = false;
        let mut seen = BTreeSet::from([offer.pin.name.clone()]);
        let mut queue: VecDeque<_> = offer.manifest.requires.packages.keys().cloned().collect();
        while let Some(name) = queue.pop_front() {
            if !seen.insert(name.clone()) {
                continue;
            }
            let listing = self.listing(&name).await?;
            truncated |= listing.len() > MAX_VERSIONS;
            let versions: Vec<_> = listing
                .iter()
                .take(MAX_VERSIONS)
                .map(|(_, text)| text.clone())
                .collect();
            for version in versions {
                if let Some(candidate) = self.candidate(&name, &version).await? {
                    queue.extend(candidate.manifest.requires.packages.keys().cloned());
                    candidates.push(candidate);
                }
            }
        }
        Ok((candidates, truncated))
    }

    async fn root(
        &mut self,
        lock: &Arc<HeldLock>,
        root: &InstallPin,
    ) -> Result<Vec<UpdateAttempt>, Unproved> {
        let installed = root
            .version
            .parse()
            .map_err(|_| Unproved::Failed(Cow::Borrowed("invalid_reply")))?;
        let versions: Vec<_> = self
            .listing(&root.name)
            .await?
            .iter()
            .filter(|(version, _)| newer_release(&installed, version))
            .map(|(_, text)| text.clone())
            .collect();
        let mut attempts = Vec::new();
        for version in versions {
            let Some(offer) = self.candidate(&root.name, &version).await? else {
                continue;
            };
            if offer.pin.kind != root.kind {
                continue;
            }
            // Catalog discovery is only needed when there is a release to
            // resolve. An offline daemon should not fail a poll with no offers.
            let (caps, platform) = self.settings().await?;
            // Keep the published alternatives even when a dependency is pinned
            // today: a later selection can release it without another poll.
            let (dependencies, truncated) = self.graph(&offer).await?;
            let attempt = UpdateAttempt {
                version,
                dependencies: dependencies
                    .iter()
                    .map(|candidate| (candidate.pin.name.clone(), candidate.pin.version.clone()))
                    .collect(),
                truncated,
            };
            let store = self
                .worker
                .store()
                .ok_or(Unproved::Failed(Cow::Borrowed("store_unavailable")))?;
            let lock = lock.clone();
            let fits = crate::catalog_sql::run(self.worker.sql.tracked(move || {
                store
                    .catalog_update_fits(&lock, &caps, platform, &offer, dependencies)
                    .map_err(storage)
            }))
            .await
            .map_err(|error| Unproved::Failed(error.code))?;
            attempts.push(attempt);
            if fits {
                break;
            }
            if truncated {
                return Err(Unproved::Bound);
            }
        }
        Ok(attempts)
    }
}

impl Worker {
    pub(super) async fn updates(&self) -> Result<(), Cow<'static, str>> {
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        let lock = Arc::new(
            crate::catalog_sql::run(self.sql.tracked(move || {
                let selection = store.catalog_install_selection().map_err(storage)?;
                Ok::<_, CatalogError>(HeldLock::load(selection, store.store_folder()))
            }))
            .await
            .map_err(|error| error.code)?,
        );
        let mut poll = UpdatePoll::default();
        let deadline = Instant::now() + UPDATE_BUDGET;
        let mut failed = None;
        let mut bounded = false;
        let mut fetch = Fetch {
            worker: self,
            trusts: BTreeMap::new(),
            listings: BTreeMap::new(),
            verified: BTreeMap::new(),
            settings: None,
        };
        for root in lock
            .selection
            .pins
            .iter()
            .filter(|root| root.source.catalog().is_some())
        {
            match tokio::time::timeout_at(deadline, fetch.root(&lock, root)).await {
                Ok(Ok(attempts)) if !attempts.is_empty() => {
                    poll.roots.insert(root.name.clone(), attempts);
                }
                Ok(Ok(_)) => (),
                Ok(Err(Unproved::Bound)) => bounded = true,
                Ok(Err(Unproved::Failed(error))) => failed = Some(error),
                Err(_) => {
                    failed = Some(Cow::Borrowed("catalog_timeout"));
                    break;
                }
            }
        }
        if bounded {
            tracing::warn!(max_packages = MAX_PACKAGES, max_versions_per_package = MAX_VERSIONS,
                "catalog update discovery reached its search limit; incomplete roots are not advertised");
        }
        if let Some(Ok((caps, platform))) = fetch.settings {
            poll.caps = Arc::unwrap_or_clone(caps);
            poll.platform = platform.into();
            poll.candidates = fetch
                .verified
                .into_values()
                .filter_map(|result| result.ok().flatten().map(Arc::unwrap_or_clone))
                .collect();
        }
        // Publish one local snapshot. Failed or truncated searches remove the
        // previous observations for those roots; an unchanged poll is silent.
        let store = self.store().ok_or(Cow::Borrowed("store_unavailable"))?;
        crate::catalog_sql::run(
            self.sql
                .tracked(move || store.catalog_save_update_poll(&poll).map_err(storage)),
        )
        .await
        .map_err(|error| error.code)?;
        failed.map_or(Ok(()), Err)
    }
}
