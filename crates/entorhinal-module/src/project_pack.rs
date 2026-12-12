use super::{
    catalog_agent, catalog_blob::CatalogError, catalog_network::NetworkError, catalog_sql,
    catalog_trust::CatalogTrust,
};
use super::{encode_result, invalid_params, HandlerError, ProjectsHandler};
use entorhinal_catalog::{names, record::VerifiedPackage, semver::Version};
use entorhinal_core::{
    project_pack::defaults::{no_default, DefaultTarget},
    project_pack::{PackIdentity, Precheck, Request},
    RegistryStore,
};
use serde::Deserialize;
use serde_json::Value;
use std::sync::{Arc, Mutex, Weak};

pub(super) const GET: &str = "project.get_pack";
pub(super) const PREVIEW: &str = "project.pack_change_preview";
pub(super) const SET: &str = "project.set_pack";
pub(super) const CLEAR: &str = "project.clear_pack";
pub(super) use entorhinal_core::project_pack::defaults::SET_DEFAULT;
pub(super) const CONFIRMED: &[&str] = &[SET, CLEAR];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetRequest {
    project_id: String,
}

pub(super) fn decode(method: &str, params: Value) -> Result<Request, HandlerError> {
    if method == SET {
        Ok(Request::Set(
            serde_json::from_value(params).map_err(invalid_params)?,
        ))
    } else {
        Ok(Request::Clear(
            serde_json::from_value(params).map_err(invalid_params)?,
        ))
    }
}

impl ProjectsHandler {
    pub(super) async fn precheck_pack(&self, request: Request) -> Result<Precheck, HandlerError> {
        let db = self.with_store(|s| Ok(s.clone()))?;
        catalog_sql::run(
            self.catalog_sql
                .tracked(move || Ok(db.precheck_project_pack(request)?)),
        )
        .await
    }
    pub(super) fn project_pack_read(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let req: GetRequest = serde_json::from_value(params).map_err(invalid_params)?;
        encode_result(
            self.with_store(|s| Ok(s.clone()))?
                .project_pack(&req.project_id)?,
        )
    }

    #[cfg(test)]
    pub(super) async fn resolve_project_pack(
        &self,
        name: &str,
        version: Option<&str>,
    ) -> Result<PackIdentity, HandlerError> {
        let resolver = self.pack_fetch();
        let (trust, package) = resolver.requested(name, version).await?;
        resolver.complete(trust, package).await
    }

    #[cfg(test)]
    pub(crate) async fn fetch_project_pack_root_for_test(&self, name: &str, version: &str) {
        self.pack_fetch()
            .requested(name, Some(version))
            .await
            .unwrap();
    }

    async fn fetch_preview_root(
        &self,
        name: &str,
        version: Option<&str>,
    ) -> Result<PackIdentity, HandlerError> {
        let db = self.with_store(|s| Ok(s.clone()))?;
        let (name, version) = (name.to_owned(), version.map(str::to_owned));
        catalog_sql::run(
            self.catalog_sql
                .tracked(move || Ok(db.locked_project_pack(&name, version.as_deref())?)),
        )
        .await
    }

    #[cfg(test)]
    fn pack_fetch(&self) -> resolution::PackFetch<'_> {
        resolution::PackFetch {
            store: Arc::downgrade(&self.store),
            sources: &self.catalog_agent.sources,
            sql: &self.catalog_sql,
            clock: self.clock,
        }
    }

    pub(super) async fn resolve_default(
        &self,
        target: &DefaultTarget,
    ) -> Result<PackIdentity, HandlerError> {
        let db = self.with_store(|s| Ok(s.clone()))?;
        let name = target.pack_name.clone();
        match catalog_sql::run(
            self.catalog_sql
                .tracked(move || -> Result<_, HandlerError> {
                    Ok(db.locked_project_pack(&name, None)?)
                }),
        )
        .await
        {
            Ok(pack) => return Ok(pack),
            Err(error) if error.code == "package_not_installed" => (),
            Err(error) if error.code == "not_project_pack" => return Err(no_default().into()),
            Err(error) => return Err(error),
        }
        let mut trust = open_trust(
            Arc::downgrade(&self.store),
            &self.catalog_agent.sources,
            &self.catalog_sql,
            self.clock,
            &target.pack_name,
        )
        .await?;
        catalog_agent::refresh(&mut trust)
            .await
            .map_err(default_resolution_error)?;
        verified_default(
            &mut trust,
            &target.registry_url,
            &target.project.domain,
            &target.pack_name,
        )
        .await
    }
}

pub(crate) async fn verified_default(
    trust: &mut CatalogTrust,
    registry: &str,
    domain: &str,
    name: &str,
) -> Result<PackIdentity, HandlerError> {
    for (_, version) in version_order(trust, name)
        .await
        .map_err(default_resolution_error)?
    {
        match trust
            .verify_default_pack(registry, domain, name, &version)
            .await
        {
            Err(error)
                if matches!(
                    error.code().as_ref(),
                    "version_revoked" | "version_tombstoned"
                ) =>
            {
                continue
            }
            // Only a blocked version can be skipped. An outage, ineligible
            // manifest, or untrusted publisher does not select an older pack.
            Err(error) => return Err(default_resolution_error(error.into())),
            Ok(package) => return Ok(PackIdentity::from_verified(&package)?),
        }
    }
    Err(no_default().into())
}

#[cfg(test)]
async fn fetch_requested(
    trust: &mut CatalogTrust,
    name: &str,
    version: Option<&str>,
) -> Result<(VerifiedPackage, bool), HandlerError> {
    if let Some(version) = version {
        return fetch(trust, name, version, None).await;
    }
    let mut blocked = None;
    for (_, version) in version_order(trust, name).await? {
        match fetch(trust, name, &version, None).await {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "version_revoked" | "version_tombstoned"
                ) =>
            {
                blocked.get_or_insert(error);
            }
            result => return result,
        }
    }
    Err(blocked.unwrap_or_else(|| HandlerError::new("version_unknown", "no version served")))
}

pub(crate) fn default_resolution_error(error: HandlerError) -> HandlerError {
    // Failure to contact the registry is not evidence that a domain has no default.
    match error.code.as_str() {
        "registry_transport"
        | "registry_timeout"
        | "registry_http_error"
        | "status_unavailable"
        | "status_key_unavailable"
        | "publish_unavailable"
        | "store_error"
        | "storage_error"
        | "store_unavailable" => error,
        _ => no_default().into(),
    }
}

async fn version_order(
    trust: &CatalogTrust,
    name: &str,
) -> Result<Vec<(Version, String)>, HandlerError> {
    let versions = trust.versions(name).await?;
    if versions.len() > 1024 {
        return Err(HandlerError::new(
            "resolution_limit",
            "too many candidate versions",
        ));
    }
    let mut versions = versions
        .into_iter()
        .map(|text| text.parse::<Version>().map(|version| (version, text)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| HandlerError::new("invalid_reply", "registry listed an invalid version"))?;
    versions.sort_unstable_by(|left, right| right.cmp(left));
    Ok(versions)
}

async fn open_trust(
    store: Weak<Mutex<Option<RegistryStore>>>,
    sources: &Arc<catalog_agent::TrustFactory>,
    sql: &Arc<super::move_driver::SqlOperations>,
    clock: fn() -> i64,
    name: &str,
) -> Result<CatalogTrust, HandlerError> {
    let scope = format!(
        "@{}",
        names::map_name(name)
            .map_err(|_| HandlerError::new("name_invalid", "invalid package name"))?
            .scope
    );
    let mut trust = catalog_sql::run(open_trust_job(store, sources.clone(), sql, scope)).await?;
    trust.sql = sql.clone();
    trust.clock = clock;
    Ok(trust)
}

pub(super) fn open_trust_job(
    store: Weak<Mutex<Option<RegistryStore>>>,
    sources: Arc<catalog_agent::TrustFactory>,
    sql: &Arc<super::move_driver::SqlOperations>,
    scope: String,
) -> impl FnOnce() -> Result<CatalogTrust, HandlerError> + Send + 'static {
    sql.tracked(move || {
        let db = store
            .upgrade()
            .and_then(|s| s.lock().unwrap().clone())
            .filter(|s| !s.is_foreign())
            .ok_or_else(super::hub_write::store_unavailable)?;
        let mut trust = sources(db, &scope)?;
        // A timed-out caller may drop the join handle. The job result must not
        // keep SQLite open after the tracker reports idle.
        trust.use_weak_store(store);
        Ok(trust)
    })
}

async fn fetch(
    trust: &mut CatalogTrust,
    name: &str,
    version: &str,
    expected: Option<&PackIdentity>,
) -> Result<(VerifiedPackage, bool), HandlerError> {
    trust
        .verify_project_pack(name, version, |package| {
            let identity = PackIdentity::from_verified(package).map_err(|error| {
                let error = HandlerError::from(error);
                CatalogError {
                    code: "not_project_pack".into(),
                    message: error.message,
                    detail: error.detail,
                }
            })?;
            if expected.is_some_and(|pack| *pack != identity) {
                return Err(CatalogError::new(
                    "record_mismatch",
                    "verified archive differs from the recorded pack",
                ));
            }
            Ok(())
        })
        .await
        .map_err(|error| match error {
            NetworkError::Failed(error) => HandlerError::from(error),
            other => other.into(),
        })
}

pub(super) async fn fetch_recorded(
    store: Weak<Mutex<Option<RegistryStore>>>,
    sources: &Arc<catalog_agent::TrustFactory>,
    sql: &Arc<super::move_driver::SqlOperations>,
    clock: fn() -> i64,
    expected: &PackIdentity,
) -> Result<(), HandlerError> {
    let resolver = resolution::PackFetch {
        store,
        sources,
        sql,
        clock,
    };
    let mut trust = resolver.open(&expected.name).await?;
    let package = fetch(
        &mut trust,
        &expected.name,
        &expected.version,
        Some(expected),
    )
    .await?;
    resolver.complete(trust, package).await?;
    Ok(())
}

mod seed;
pub(super) use seed::{admit_seed, PREVIEW_SEED, SEED};

mod preview;
mod preview_client;
pub(super) use preview_client::PreviewTransport;
mod resolution;
