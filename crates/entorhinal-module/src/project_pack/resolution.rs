#[cfg(test)]
use super::fetch_requested;
use super::{catalog_agent, catalog_sql, open_trust, version_order, CatalogTrust, HandlerError};
use crate::{hub_write::store_unavailable, move_driver::SqlOperations};
use entorhinal_catalog::record::VerifiedPackage;
use entorhinal_core::{
    project_pack::{Dependency, PackIdentity},
    RegistryStore,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, Weak},
};

pub(super) struct PackFetch<'a> {
    pub store: Weak<Mutex<Option<RegistryStore>>>,
    pub sources: &'a Arc<catalog_agent::TrustFactory>,
    pub sql: &'a Arc<SqlOperations>,
    pub clock: fn() -> i64,
}

impl PackFetch<'_> {
    #[cfg(test)]
    pub(super) async fn requested(
        &self,
        name: &str,
        version: Option<&str>,
    ) -> Result<(CatalogTrust, (VerifiedPackage, bool)), HandlerError> {
        let mut trust = self.open(name).await?;
        catalog_agent::refresh(&mut trust).await?;
        let package = fetch_requested(&mut trust, name, version).await?;
        Ok((trust, package))
    }

    pub(super) async fn open(&self, name: &str) -> Result<CatalogTrust, HandlerError> {
        open_trust(self.store.clone(), self.sources, self.sql, self.clock, name).await
    }

    async fn db<T: Send + 'static>(
        &self,
        work: impl FnOnce(RegistryStore) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let store = self.store.clone();
        catalog_sql::run(self.sql.tracked(move || {
            let db = store
                .upgrade()
                .and_then(|store| store.lock().unwrap().clone())
                .filter(|s| !s.is_foreign())
                .ok_or_else(store_unavailable)?;
            work(db)
        }))
        .await
    }

    pub(super) async fn complete(
        &self,
        trust: CatalogTrust,
        (root, root_certified): (VerifiedPackage, bool),
    ) -> Result<PackIdentity, HandlerError> {
        let identity = PackIdentity::from_verified(&root)?;
        let mut scopes = BTreeMap::from([(scope(&identity.name).to_owned(), trust)]);
        let key = identity.clone();
        let cached = self
            .db(move |db| {
                Ok(db.project_pack_dependencies(&key)?.map(|deps| {
                    deps.into_iter()
                        .map(|dep| {
                            let local = dep.is_local(db.store_folder());
                            (dep, local)
                        })
                        .collect::<Vec<_>>()
                }))
            })
            .await?;

        let dependencies = if let Some(cached) = cached {
            // A missing archive is a cache miss, not a reason to choose a
            // different version within the original range.
            let mut repaired = Vec::with_capacity(cached.len());
            for (dep, local) in cached {
                if local {
                    repaired.push((dep, false));
                    continue;
                }
                let trust = self.scope_trust(&mut scopes, &dep.identity.name).await?;
                let (package, certified) = trust
                    .verify_version_with_provenance(&dep.identity.name, &dep.identity.version)
                    .await?;
                if Dependency::from_verified(&package)? != dep {
                    return Err(HandlerError::new(
                        "record_mismatch",
                        "dependency differs from the recorded pick",
                    ));
                }
                repaired.push((dep, certified));
            }
            repaired
        } else {
            self.resolve(&mut scopes, root).await?
        };
        let pack = identity.clone();
        self.db(move |db| {
            Ok(db.record_project_pack_resolution(&pack, root_certified, &dependencies)?)
        })
        .await?;
        Ok(identity)
    }

    async fn scope_trust<'a>(
        &self,
        scopes: &'a mut BTreeMap<String, CatalogTrust>,
        name: &str,
    ) -> Result<&'a mut CatalogTrust, HandlerError> {
        use std::collections::btree_map::Entry;
        Ok(match scopes.entry(scope(name).into()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let mut trust = self.open(name).await?;
                catalog_agent::refresh(&mut trust).await?;
                entry.insert(trust)
            }
        })
    }

    async fn resolve(
        &self,
        scopes: &mut BTreeMap<String, CatalogTrust>,
        root: VerifiedPackage,
    ) -> Result<Vec<(Dependency, bool)>, HandlerError> {
        let mut queue: VecDeque<_> = root.manifest.requires.packages.keys().cloned().collect();
        let mut seen = BTreeSet::from([root.record.name.clone()]);
        let mut candidates = Vec::new();
        let mut excluded = BTreeMap::new();
        let mut attempted = 0;
        while let Some(name) = queue.pop_front() {
            if !seen.insert(name.clone()) {
                continue;
            }
            if seen.len() > 256 {
                return Err(HandlerError::new("resolution_limit", "too many packages"));
            }
            let trust = match self.scope_trust(scopes, &name).await {
                Ok(trust) => trust,
                Err(error) => {
                    excluded.insert(name, error);
                    continue;
                }
            };
            let versions = match version_order(trust, &name).await {
                Ok(versions) => versions,
                Err(error) => {
                    excluded.insert(name, error);
                    continue;
                }
            };
            for (_, version) in versions {
                attempted += 1;
                if attempted > 1024 {
                    return Err(HandlerError::new(
                        "resolution_limit",
                        "too many candidate versions",
                    ));
                }
                match trust.verify_version_with_provenance(&name, &version).await {
                    Ok((candidate, certified)) => {
                        queue.extend(candidate.manifest.requires.packages.keys().cloned());
                        candidates.push((candidate, certified));
                    }
                    Err(error) => {
                        excluded.entry(name.clone()).or_insert_with(|| error.into());
                    }
                }
            }
        }
        self.db(move |db| Ok(db.resolve_project_pack_dependencies(&root, &candidates)?))
            .await
            .map_err(|error| {
                if error.code == "package_not_found" {
                    if let Some(name) = error.detail.as_ref().and_then(|d| d["package"].as_str()) {
                        return excluded.remove(name).unwrap_or(error);
                    }
                }
                error
            })
    }
}

fn scope(name: &str) -> &str {
    name.split_once('/')
        .expect("verified package name has a scope")
        .0
}
