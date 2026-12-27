//! Registry replies are composed with the pure verifier; only authenticated
//! status is durable, and package bytes pass a separate publication boundary.
// Two items are used only by tests: `verify_version` (production calls
// `verify_version_with_provenance`) and `FeedApply::cursor_advanced`.
#![allow(dead_code)]
use super::catalog_blob::{BlobStore, CatalogError};
use super::catalog_network::{Limits, NetworkError, RegistryClient};
use entorhinal_catalog::{jcs, names, record, statements, status, Refusal, RefusalCode};
use entorhinal_core::catalog::{CatalogRegistry, CatalogWriteError, RegistryKey};
use entorhinal_core::catalog_trust::{CatalogStatus, TrustWrite};
use entorhinal_core::RegistryStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

mod install_cache;
pub(crate) use install_cache::{InstallRecords, RegistryPass};

pub(super) const REVOCATION_SQL_TIMEOUT: Duration = Duration::from_secs(30);

pub use entorhinal_core::catalog_install_target::{uses_cortexkit_root, CORTEXKIT_ROOT};

pub struct BuiltinRegistry {
    pub url: &'static str,
    pub scope: &'static str,
}

/// Compiled in so first-party packages work without operator setup, just as
/// publishing certificates use the compiled root. Authority is least-scoped:
/// only `@cortexkit`, never the default registry or another package scope.
pub const CORTEXKIT_REGISTRY: BuiltinRegistry = BuiltinRegistry {
    url: "https://catalog.cortexkit.io",
    scope: "@cortexkit",
};

// Public half of vault key signing:catalog-operator:1 (key ID ea3adba201f71fff).
const CORTEXKIT_REGISTRY_ROOTS: &[(&str, &str)] = &[(
    "root-1",
    "1e5d2c254ad14a6c8a05849cf02a6fe31cfeb70910fb637ac4f9ecec62bcd087",
)];

pub(super) fn builtin_roots() -> Vec<entorhinal_catalog::registry::RegistryRoot> {
    CORTEXKIT_REGISTRY_ROOTS
        .iter()
        .map(|(id, key)| entorhinal_catalog::registry::RegistryRoot {
            root_id: (*id).into(),
            public_key: (*key).into(),
        })
        .collect()
}

pub(super) const REGISTRY_ROOT_UNAVAILABLE: &str = "registry_root_unavailable";

pub(super) fn require_roots(registry: &CatalogRegistry) -> Result<(), CatalogError> {
    if registry.roots.is_empty() {
        return Err(CatalogError::new(
            REGISTRY_ROOT_UNAVAILABLE,
            "registry has no pinned operator root",
        ));
    }
    Ok(())
}
impl From<Refusal> for NetworkError {
    fn from(error: Refusal) -> Self {
        CatalogError::from(error).into()
    }
}
impl From<Refusal> for CatalogError {
    fn from(error: Refusal) -> Self {
        Self {
            code: error.code.as_str().into(),
            message: error.to_string(),
            detail: serde_json::to_value(error).ok(),
        }
    }
}
impl From<CatalogWriteError> for CatalogError {
    fn from(error: CatalogWriteError) -> Self {
        match error {
            CatalogWriteError::Refused(code) => Self::new(code, code),
            CatalogWriteError::Store(e) => Self::new("store_error", e.to_string()),
        }
    }
}
fn store_error(e: entorhinal_core::RegistryError) -> CatalogError {
    CatalogError::new("store_error", e.to_string())
}
fn mismatch(field: &str) -> CatalogError {
    Refusal::field(RefusalCode::RecordMismatch, field).into()
}
fn strict(bytes: &[u8]) -> Result<Value, CatalogError> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| jcs::parse_signed(s).ok())
        .ok_or_else(|| CatalogError::new("invalid_reply", "registry reply is not strict JSON"))
}
fn document(value: &Value) -> Result<String, CatalogError> {
    jcs::to_string(value).map_err(|_| CatalogError::new("invalid_reply", "invalid signed document"))
}
fn identity(expected: &CatalogRegistry, current: &CatalogRegistry) -> Result<(), CatalogError> {
    if expected.url != current.url
        || expected.incarnation != current.incarnation
        || expected.roots != current.roots
    {
        return Err(CatalogError::new(
            "registry_changed",
            "registry trust was replaced during the request",
        ));
    }
    Ok(())
}
pub(super) fn restore(
    row: &CatalogStatus,
    registry: Option<&CatalogRegistry>,
    root: Option<&str>,
) -> Result<status::HeldStatus, CatalogError> {
    let held = if let Some(proof) = &row.starter_proof {
        if !row.registry_url.is_empty() || row.signer_index != 0 {
            return Err(CatalogError::new(
                "status_invalid",
                "starter status has a registry signer",
            ));
        }
        let root = root.ok_or_else(|| {
            CatalogError::new(
                "cortexkit_root_unavailable",
                "the production CortexKit root has not been provisioned",
            )
        })?;
        let proof: entorhinal_catalog::bundle::Proof = serde_json::from_str(proof)
            .map_err(|_| CatalogError::new("status_invalid", "invalid starter proof"))?;
        proof.verify(root)?
    } else {
        let registry = registry
            .filter(|r| r.url == row.registry_url)
            .ok_or_else(|| {
                CatalogError::new("status_invalid", "stored status registry is absent")
            })?;
        status::HeldStatus::restore(
            &row.canonical,
            &row.signature,
            &registry.status_keys(),
            row.signer_index,
        )?
    };
    let r = held.record();
    if r.name != row.name
        || r.version != row.version
        || r.sequence != row.sequence
        || r.changed_at != row.changed_at
        || r.published_at != row.published_at
        || held.canonical() != row.canonical
    {
        return Err(CatalogError::new(
            "status_invalid",
            "stored status columns disagree with authenticated bytes",
        ));
    }
    Ok(held)
}
fn row(held: &status::HeldStatus, sig: &str, url: &str) -> CatalogStatus {
    let r = held.record();
    CatalogStatus {
        name: r.name.clone(),
        version: r.version.clone(),
        registry_url: url.into(),
        sequence: r.sequence,
        changed_at: r.changed_at.clone(),
        published_at: r.published_at.clone(),
        signer_index: held.signer_index(),
        canonical: held.canonical().into(),
        signature: sig.into(),
        starter_proof: None,
    }
}
/// Both ingestion paths enforce the same immutable version binding.
fn accept(
    registry: &CatalogRegistry,
    rows: &[CatalogStatus],
    text: &str,
    sig: &str,
    pin: &status::Pin,
    root: Option<&str>,
) -> Result<status::AppliedStatus, CatalogError> {
    let held = rows
        .iter()
        .find(|r| r.name == pin.name && r.version == pin.version)
        .map(|r| restore(r, Some(registry), root))
        .transpose()?;
    if held
        .as_ref()
        .is_some_and(|h| h.record().archive_sha256 != pin.archive_sha256)
    {
        return Err(mismatch("archive_sha256"));
    }
    let applied = status::apply_status(held.as_ref(), text, sig, &registry.status_keys(), pin)?;
    if let Some(prior) = held {
        if prior.record().published_at != applied.held.record().published_at {
            return Err(mismatch("published_at"));
        }
        if prior.record().publisher_key != applied.held.record().publisher_key {
            return Err(mismatch("publisher_key"));
        }
    }
    Ok(applied)
}

fn status_for_review<'a>(
    stored: &'a [CatalogStatus],
    observed: &'a [CatalogStatus],
    pin: &status::Pin,
) -> &'a [CatalogStatus] {
    let matches = |row: &&CatalogStatus| row.name == pin.name && row.version == pin.version;
    let Some(fresh) = observed.iter().find(matches) else {
        return stored;
    };
    if stored
        .iter()
        .find(matches)
        .is_some_and(|row| row.sequence >= fresh.sequence)
    {
        stored
    } else {
        std::slice::from_ref(fresh)
    }
}
fn scoped(scope: &str, name: &str, version: &str) -> Result<names::MappedName, CatalogError> {
    if names::map_name(name).is_err() || names::map_name(name).is_ok_and(|m| m.canonical != name) {
        return Err(CatalogError::new("name_invalid", "name must be canonical"));
    }
    let mapped = names::map_name(name)
        .map_err(|_| CatalogError::new("name_invalid", "invalid package name"))?;
    if scope != format!("@{}", mapped.scope) {
        return Err(mismatch("scope"));
    }
    if version
        .parse::<entorhinal_catalog::semver::Version>()
        .is_err()
    {
        return Err(CatalogError::new(
            "record_invalid",
            "invalid requested version",
        ));
    }
    Ok(mapped)
}

fn check_blocked(status: &status::StatusRecord) -> Result<(), CatalogError> {
    let code = match status.state {
        status::State::Tombstoned => "version_tombstoned",
        status::State::Revoked
            if status::revoked_at(
                Some(&status.published_at),
                status.compromise_from.as_deref().unwrap_or(""),
            ) =>
        {
            "version_revoked"
        }
        _ => return Ok(()),
    };
    Err(CatalogError {
        code: code.into(),
        message: code.into(),
        detail: Some(
            json!({"code":code,"name":status.name,"version":status.version,"reason":status.reason}),
        ),
    })
}

fn scope_path(scope: &str) -> Result<&str, CatalogError> {
    let part = scope.strip_prefix('@').ok_or_else(|| mismatch("scope"))?;
    let mapped = names::map_name(&format!("{scope}/p")).map_err(|_| mismatch("scope"))?;
    if mapped.canonical != format!("{scope}/p") {
        return Err(mismatch("scope"));
    }
    Ok(part)
}
/// Clones share the HTTP client, the statuses a review observed, the install
/// cache and the scope keys. Package checks can therefore run
/// concurrently on clones of one refreshed value without refreshing it again.
#[derive(Clone)]
pub struct CatalogTrust {
    store: StoreAccess,
    client: std::sync::Arc<RegistryClient>,
    scope: String,
    cortexkit_root: Option<String>,
    registry: CatalogRegistry,
    refused_statements: std::collections::BTreeSet<String>,
    install: Option<InstallRecords>,
    shared_scope_keys: Option<install_cache::SharedScopeKeys>,
    /// The status feed's position in the last reply that was applied cleanly.
    feed_position: Option<u64>,
    review_statuses: Option<std::sync::Arc<Vec<CatalogStatus>>>,
    pub(crate) clock: fn() -> i64,
    pub(crate) sql: std::sync::Arc<crate::move_driver::SqlOperations>,
}
#[derive(Default)]
struct HeldBlobs {
    manifest: Option<Vec<u8>>,
    archive: Option<Vec<u8>>,
}
#[derive(Clone)]
enum StoreAccess {
    Held(RegistryStore),
    Weak(std::sync::Weak<std::sync::Mutex<Option<RegistryStore>>>),
}
async fn sql<T: Send + 'static>(
    tracker: &std::sync::Arc<crate::move_driver::SqlOperations>,
    work: impl FnOnce() -> Result<T, CatalogError> + Send + 'static,
) -> Result<T, CatalogError> {
    crate::catalog_sql::run(tracker.tracked(work)).await
}
impl CatalogTrust {
    pub(crate) fn keep_observations_in_memory(&mut self) {
        self.review_statuses = Some(Default::default());
    }

    pub(crate) fn use_weak_store(
        &mut self,
        store: std::sync::Weak<std::sync::Mutex<Option<RegistryStore>>>,
    ) {
        self.store = StoreAccess::Weak(store);
    }
    pub(crate) fn use_tracked_sql(
        &mut self,
        sql: std::sync::Arc<crate::move_driver::SqlOperations>,
    ) {
        self.sql = sql;
    }
    fn store(&self) -> Result<RegistryStore, CatalogError> {
        match &self.store {
            StoreAccess::Held(store) => Ok(store.clone()),
            StoreAccess::Weak(slot) => slot
                .upgrade()
                .and_then(|s| s.lock().unwrap().clone())
                .ok_or_else(|| CatalogError::new("store_unavailable", "catalog store was closed")),
        }
    }
    pub fn for_scope(store: RegistryStore, scope: &str) -> Result<Self, CatalogError> {
        scope_path(scope)?;
        let registry = store
            .catalog_trust_transaction::<_, CatalogError>(scope, |registry, _, _| {
                Ok((registry.clone(), TrustWrite::default()))
            })?;
        let allowlist = store
            .catalog_registries()
            .map_err(store_error)?
            .into_iter()
            .map(|r| r.url)
            .collect::<Vec<_>>();
        let client = RegistryClient::new(&registry.url, &allowlist, Limits::MODULE)?;
        Ok(Self {
            store: StoreAccess::Held(store),
            client: client.into(),
            scope: scope.into(),
            cortexkit_root: CORTEXKIT_ROOT.map(str::to_owned),
            registry,
            refused_statements: Default::default(),
            install: None,
            shared_scope_keys: None,
            feed_position: None,
            review_statuses: None,
            clock: crate::unix_millis,
            sql: Default::default(),
        })
    }
    #[cfg(test)]
    pub(crate) fn with_client(
        store: RegistryStore,
        scope: &str,
        client: RegistryClient,
    ) -> Result<Self, CatalogError> {
        scope_path(scope)?;
        let url = store
            .catalog_registry_for_scope(scope)
            .map_err(store_error)?
            .ok_or_else(|| CatalogError::new("scope_unmapped", "scope has no registry"))?;
        let registry = store
            .catalog_registries()
            .map_err(store_error)?
            .into_iter()
            .find(|r| r.url == url)
            .ok_or_else(|| CatalogError::new("registry_unknown", "unknown registry"))?;
        Ok(Self {
            store: StoreAccess::Held(store),
            client: client.into(),
            scope: scope.into(),
            cortexkit_root: CORTEXKIT_ROOT.map(str::to_owned),
            registry,
            refused_statements: Default::default(),
            install: None,
            shared_scope_keys: None,
            feed_position: None,
            review_statuses: None,
            clock: crate::unix_millis,
            sql: Default::default(),
        })
    }
    #[cfg(test)]
    pub(crate) fn with_test_root(mut self, root: String) -> Self {
        self.cortexkit_root = Some(root);
        self
    }
    pub async fn refresh_registry_keys(&mut self) -> Result<(), NetworkError> {
        use entorhinal_catalog::registry::{
            apply_registry_key, KeyApply, RegistryKeys, KEYS_SCHEMA,
        };
        require_roots(&self.registry)?;
        let bytes = self.client.fetch_json("v1/registry/keys").await?;
        let reply = strict(&bytes)?;
        if reply["schema"] != KEYS_SCHEMA
            || !reply.as_object().is_some_and(|fields| fields.len() == 3)
        {
            return Err(CatalogError::new("invalid_reply", "registry key schema").into());
        }
        if reply["registry"] != self.registry.url {
            return Err(mismatch("registry").into());
        }
        let links = reply["keys"]
            .as_array()
            .ok_or_else(|| CatalogError::new("invalid_reply", "missing registry keys"))?
            .clone();
        let expected = self.registry.clone();
        let scope = self.scope.clone();
        let read_only = self.review_statuses.is_some();
        // Commit independently verified statements even when another item is
        // refused. In particular, a bad item must not conceal a later compromise.
        let store = self.store()?;
        let (registry, refusals) = sql(&self.sql, move || {
            store.catalog_trust_transaction::<_, CatalogError>(&scope, |current, _, _| {
                identity(&expected, current)?;
                let mut next = current.clone();
                let mut pure = RegistryKeys {
                    registry: current.url.clone(),
                    pinned_roots: current.roots.clone(),
                    held_statements: current
                        .keys
                        .iter()
                        .flat_map(|key| key.statements.iter().cloned())
                        .collect(),
                };
                let mut refusals = Vec::new();
                for link in &links {
                    let result = (|| {
                        let text = document(&link["statement"])?;
                        let sig = link["signature"].as_str().unwrap_or("");
                        if apply_registry_key(&mut pure, &text, sig)? == KeyApply::Duplicate {
                            return Ok(());
                        }
                        let statement = pure.held_statements.last().expect("accepted statement");
                        // Legacy identities and removed roots still occupy their signer slots.
                        if next.keys.iter().any(|key| {
                            (key.key_id == statement.key_id
                                || key.public_key == statement.public_key)
                                && !(key.key_id == statement.key_id
                                    && key.public_key == statement.public_key
                                    && key.root_active.is_none())
                        }) {
                            pure.held_statements.pop();
                            return Err(Refusal::new(RefusalCode::KeyConflict).into());
                        }
                        if let Some(key) =
                            next.keys.iter_mut().find(|k| k.key_id == statement.key_id)
                        {
                            key.statements.push(statement.clone());
                        } else {
                            next.keys.push(RegistryKey {
                                signer_index: next.keys.len(),
                                key_id: statement.key_id.clone(),
                                public_key: statement.public_key.clone(),
                                root_active: None,
                                statements: vec![statement.clone()],
                            });
                        }
                        Ok::<_, CatalogError>(())
                    })();
                    if let Err(e) = result {
                        refusals.push((
                            e,
                            entorhinal_catalog::sha256_hex(link.to_string().as_bytes()),
                        ));
                    }
                }
                Ok((
                    (next.clone(), refusals),
                    TrustWrite {
                        keys: (!read_only && next.keys != current.keys).then_some(next.keys),
                        ..Default::default()
                    },
                ))
            })
        })
        .await?;
        self.registry = registry;
        for (error, digest) in &refusals {
            if self.refused_statements.insert(digest.clone()) {
                tracing::warn!(
                    registry = self.registry.url,
                    code = %error.code,
                    document_sha256 = digest,
                    "registry key statement refused"
                );
            }
        }
        refusals
            .into_iter()
            .next()
            .map_or(Ok(()), |(error, _)| Err(error.into()))
    }
    pub async fn scope_keys(
        &self,
        root: Option<&str>,
    ) -> Result<Vec<statements::ScopeKey>, NetworkError> {
        let reply = strict(
            &self
                .client
                .fetch_json(&format!("v1/scopes/{}", scope_path(&self.scope)?))
                .await?,
        )?;
        scope_keys(&reply, scope_path(&self.scope)?, root).map_err(Into::into)
    }

    pub(super) async fn poll_scope_revocations(&self) -> Result<(), NetworkError> {
        let publisher_revocations: Vec<_> = self
            .scope_keys(self.cortexkit_root.as_deref())
            .await?
            .into_iter()
            .filter_map(|key| {
                Some((
                    entorhinal_catalog::key_fingerprint(&key.public_key)?,
                    key.revocation?,
                ))
            })
            .collect();
        if publisher_revocations.is_empty() {
            return Ok(());
        }
        let store = self.store()?;
        let scope = self.scope.clone();
        let expected = self.registry.clone();
        tokio::time::timeout(
            REVOCATION_SQL_TIMEOUT,
            sql(&self.sql, move || {
                store.catalog_trust_transaction::<_, CatalogError>(&scope, |current, _, _| {
                    identity(&expected, current)?;
                    Ok((
                        (),
                        TrustWrite {
                            publisher_revocations,
                            ..Default::default()
                        },
                    ))
                })
            }),
        )
        .await
        .map_err(|_| {
            CatalogError::new("catalog_timeout", "publisher revocation write timed out")
        })??;
        Ok(())
    }
    pub async fn verify_version(
        &mut self,
        name: &str,
        version: &str,
    ) -> Result<record::VerifiedPackage, NetworkError> {
        self.verify_version_with_provenance(name, version)
            .await
            .map(|(verified, _)| verified)
    }
    pub async fn verify_version_with_provenance(
        &mut self,
        name: &str,
        version: &str,
    ) -> Result<(record::VerifiedPackage, bool), NetworkError> {
        self.verify_install_version(name, version, false, None)
            .await
    }

    pub(crate) async fn verify_install_version(
        &mut self,
        name: &str,
        version: &str,
        reuse_exact: bool,
        listing: Option<&Value>,
    ) -> Result<(record::VerifiedPackage, bool), NetworkError> {
        let root = self.cortexkit_root.clone();
        let verified = async {
            if reuse_exact {
                if let Some(package) = self
                    .verify_cached_version(name, version, root.as_deref())
                    .await?
                {
                    return Ok(package);
                }
            }
            self.verify_version_with_root(
                name,
                version,
                root.as_deref(),
                listing,
                false,
                |_| Ok(()),
            )
            .await
        };
        verified
            .await
            .map_err(|mut e| {
                if let NetworkError::Failed(error) = &mut e {
                    let mut detail = error.detail.take().unwrap_or_else(|| json!({}));
                    detail["name"] = name.into();
                    detail["version"] = version.into();
                    error.detail = Some(detail);
                }
                e
            })
            .map(|verified| (verified, self.has_cortexkit_root()))
    }

    pub(super) async fn verify_update_version(
        &mut self,
        name: &str,
        version: &str,
        listing: &Value,
    ) -> Result<(record::VerifiedPackage, bool), NetworkError> {
        let root = self.cortexkit_root.clone();
        self.verify_version_with_root(name, version, root.as_deref(), Some(listing), true, |_| {
            Ok(())
        })
        .await
        .map(|verified| (verified, self.has_cortexkit_root()))
    }

    pub(crate) async fn verify_project_pack(
        &mut self,
        name: &str,
        version: &str,
        check: impl FnOnce(&record::VerifiedPackage) -> Result<(), CatalogError>,
    ) -> Result<(record::VerifiedPackage, bool), NetworkError> {
        let root = self.cortexkit_root.clone();
        let first_party = self.has_cortexkit_root();
        self.verify_version_with_root(name, version, root.as_deref(), None, false, check)
            .await
            .map(|verified| (verified, first_party))
    }

    fn has_cortexkit_root(&self) -> bool {
        uses_cortexkit_root(&self.scope, self.cortexkit_root.as_deref())
    }

    pub(crate) async fn certifies_publisher(
        &self,
        fingerprint: &str,
    ) -> Result<bool, NetworkError> {
        if !self.has_cortexkit_root() {
            return Ok(false);
        }
        let keys = self.scope_keys(self.cortexkit_root.as_deref()).await?;
        Ok(keys.iter().any(|key| {
            entorhinal_catalog::key_fingerprint(&key.public_key).as_deref() == Some(fingerprint)
        }))
    }

    pub(crate) async fn verify_default_pack(
        &mut self,
        registry: &str,
        domain: &str,
        name: &str,
        version: &str,
    ) -> Result<record::VerifiedPackage, NetworkError> {
        use entorhinal_catalog::defaults::{accepts, PackCandidate};
        let no_default = || {
            CatalogError::new(
                "no_default_pack",
                "no eligible default pack for the project domain",
            )
        };
        let root = self
            .cortexkit_root
            .clone()
            .filter(|_| {
                self.scope == entorhinal_core::catalog_defaults::SCOPE
                    && self.registry.url == registry
            })
            .ok_or_else(no_default)?;
        self.verify_version_with_root(name, version, Some(&root), None, false, |package| {
            // This callback runs only after the scoped publisher certificate and signed package verify.
            let candidate = PackCandidate {
                manifest: &package.manifest,
                root_certified: true,
                newest_non_blocked: true,
            };
            if !accepts(domain, name, candidate) {
                return Err(no_default());
            }
            Ok(())
        })
        .await
    }
    pub async fn versions(&self, name: &str) -> Result<Vec<String>, NetworkError> {
        self.versions_with_listing(name)
            .await
            .map(|(versions, _)| versions)
    }

    pub(super) fn registry(&self) -> &CatalogRegistry {
        &self.registry
    }
    async fn package_listing(&self, name: &str) -> Result<Value, NetworkError> {
        let mapped = names::map_name(name)
            .map_err(|_| CatalogError::new("name_invalid", "invalid package name"))?;
        let reply = strict(
            &self
                .client
                .fetch_json(&format!("v1/packages/{}/{}", mapped.scope, mapped.name))
                .await?,
        )?;
        if reply["name"] != name {
            return Err(mismatch("name").into());
        }
        Ok(reply)
    }
    pub(crate) async fn versions_with_listing(
        &self,
        name: &str,
    ) -> Result<(Vec<String>, Value), NetworkError> {
        let reply = self.package_listing(name).await?;
        let versions = reply["versions"]
            .as_array()
            .ok_or_else(|| CatalogError::new("invalid_reply", "missing versions"))?;
        let versions = versions
            .iter()
            .map(|v| {
                v["version"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| CatalogError::new("invalid_reply", "invalid version").into())
            })
            .collect::<Result<Vec<_>, NetworkError>>()?;
        Ok((versions, reply))
    }
    async fn verify_version_with_root(
        &mut self,
        name: &str,
        version: &str,
        root: Option<&str>,
        listing: Option<&Value>,
        update_only: bool,
        check: impl FnOnce(&record::VerifiedPackage) -> Result<(), CatalogError>,
    ) -> Result<record::VerifiedPackage, NetworkError> {
        let mapped = scoped(&self.scope, name, version)?;
        let fetched;
        let reply = if let Some(listing) = listing {
            listing
        } else {
            fetched = self.package_listing(name).await?;
            &fetched
        };
        if reply["name"] != name {
            return Err(mismatch("name").into());
        }
        let versions = reply["versions"]
            .as_array()
            .ok_or_else(|| CatalogError::new("invalid_reply", "missing versions"))?;
        let entry = versions
            .iter()
            .find(|r| r["version"] == version)
            .ok_or_else(|| CatalogError::new("version_unknown", "version not served"))?;
        let record_text = document(&entry["record"])?;
        if entry["record"]["name"] != name {
            return Err(mismatch("name").into());
        }
        if entry["record"]["version"] != version {
            return Err(mismatch("version").into());
        }
        let status_text = document(&entry["status"]["record"])?;
        let status_sig = entry["status"]["signature"]
            .as_str()
            .ok_or_else(|| CatalogError::new("status_invalid", "missing status signature"))?;

        let expected = self.registry.clone();
        let pin = status::Pin {
            name: name.into(),
            version: version.into(),
            archive_sha256: entry["record"]["archive_sha256"]
                .as_str()
                .ok_or_else(|| CatalogError::new("record_invalid", "missing archive digest"))?
                .into(),
        };
        let mut refreshed = false;
        let applied = loop {
            let store = self.store()?;
            let scope = self.scope.clone();
            let expected = expected.clone();
            let status_text = status_text.clone();
            let status_sig = status_sig.to_owned();
            let pin = pin.clone();
            let root = root.map(str::to_owned);
            let now = (self.clock)();
            let observed = self.review_statuses.clone();
            let result = sql(&self.sql, move || {
                store.catalog_trust_transaction::<_, CatalogError>(&scope, |current, held, _| {
                    identity(&expected, current)?;
                    let (registry, held) = observed.as_ref().map_or((current, held), |rows| {
                        (&expected, status_for_review(held, rows, &pin))
                    });
                    let applied = accept(
                        registry,
                        held,
                        &status_text,
                        &status_sig,
                        &pin,
                        root.as_deref(),
                    )?;
                    if observed.is_some() {
                        return Ok((applied, TrustWrite::default()));
                    }
                    let write = TrustWrite {
                        statuses: vec![row(&applied.held, &status_sig, &current.url)],
                        confirmed_at_ms: Some(now),
                        ..Default::default()
                    };
                    Ok((applied, write))
                })
            })
            .await;
            match result {
                Err(error)
                    if error.code == "key_unknown" && !refreshed && self.install.is_none() =>
                {
                    self.refresh_registry_keys().await?;
                    refreshed = true;
                }
                other => break other?,
            }
        };
        check_blocked(applied.held.record())?;
        if update_only && applied.held.record().state == status::State::Withdrawn {
            return Err(CatalogError::new("version_withdrawn", "version was withdrawn").into());
        }
        let served: record::Record = serde_json::from_value(entry["record"].clone())
            .map_err(|_| CatalogError::new("record_invalid", "invalid record"))?;
        if Some(applied.held.record().publisher_key.clone())
            != entorhinal_catalog::key_fingerprint(&served.public_key)
        {
            return Err(mismatch("publisher_key").into());
        }
        let keys = self.verification_keys(root).await?;
        let trust = record::Trust {
            keys: &keys,
            published_at: Some(&applied.held.record().published_at),
        };
        let signature = entry["signature"].as_str().unwrap_or("");
        record::verify_record_trust(&record_text, signature, &trust).map_err(|error| {
            // A revoked publisher excludes this release. A revoked status key
            // (checked above) instead makes this listing unverifiable.
            if update_only && error.code == entorhinal_catalog::RefusalCode::KeyRevoked {
                CatalogError::new("version_revoked", "publisher is revoked for this version")
            } else {
                error.into()
            }
        })?;
        let held = if update_only || self.install.is_some() {
            self.held_blobs(&served).await?
        } else {
            HeldBlobs::default()
        };
        let cached = if held.manifest.is_some() && held.archive.is_some() {
            self.cached_matching_record(name, version, &record_text, signature)
        } else {
            None
        };
        let manifest = match held.manifest {
            Some(bytes) => bytes,
            None => {
                self.client
                    .fetch_manifest(&format!(
                        "v1/packages/{}/{}/{version}/ck.json",
                        mapped.scope, mapped.name,
                    ))
                    .await?
            }
        };
        let archive = match held.archive {
            Some(bytes) => bytes,
            None => {
                self.client
                    .fetch_archive_bytes(&served.archive_sha256)
                    .await?
            }
        };
        let verified = match cached {
            Some(verified) => verified,
            None => record::verify_record(&record_text, signature, &manifest, &archive, &trust)?,
        };
        check(&verified)?;
        let store = self.store()?;
        let folder = store.store_folder().to_path_buf();
        let scope = self.scope.clone();
        let root = root.map(str::to_owned);
        let status_sig = status_sig.to_owned();
        let observed = self.review_statuses.clone();
        // Recheck this version's current status and selected registry after
        // downloads. A higher status sequence or a replacement registry makes
        // the earlier acceptance stale, so its bytes must not be published.
        sql(&self.sql, move || {
            store.catalog_trust_transaction::<_, CatalogError>(&scope, |current, held, _| {
                identity(&expected, current)?;
                let (registry, held) = observed.as_ref().map_or((current, held), |rows| {
                    (&expected, status_for_review(held, rows, &pin))
                });
                accept(
                    registry,
                    held,
                    &status_text,
                    &status_sig,
                    &pin,
                    root.as_deref(),
                )?;
                let blobs = BlobStore::new(&folder)?;
                blobs.publish(&archive)?;
                blobs.publish(&manifest)?;
                Ok(((), TrustWrite::default()))
            })
        })
        .await?;
        self.remember_package(&verified, signature);
        Ok(verified)
    }

    async fn held_blobs(&self, record: &record::Record) -> Result<HeldBlobs, CatalogError> {
        let folder = self.store()?.store_folder().to_path_buf();
        let manifest = record.manifest_sha256.clone();
        let archive = record.archive_sha256.clone();
        sql(&self.sql, move || {
            let blobs = BlobStore::new(&folder)?;
            let read = |digest: &str| match blobs.read_verified(digest) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(error) if error.code == "blob_unknown" => Ok(None),
                Err(error) => Err(error),
            };
            Ok(HeldBlobs {
                manifest: read(&manifest)?,
                archive: read(&archive)?,
            })
        })
        .await
    }
    pub(crate) async fn poll_defaults(&mut self) -> Result<(), NetworkError> {
        require_roots(&self.registry)?;
        let store = self.store()?;
        let expected = self.registry.clone();
        let etag = sql(&self.sql, move || {
            match store.catalog_defaults().map_err(store_error)? {
                Some((url, held)) if url == expected.url => Ok(held.and_then(|held| held.etag)),
                _ => Err(CatalogError::new(
                    "registry_changed",
                    "defaults registry changed",
                )),
            }
        })
        .await?;
        let reply = self.client.fetch_defaults(etag.as_deref()).await?;
        if reply.unset || reply.not_modified {
            return Ok(());
        }
        let body = String::from_utf8(reply.bytes)
            .map_err(|_| CatalogError::new("statement_invalid", "defaults reply is not UTF-8"))?;
        let store = self.store()?;
        let expected = self.registry.clone();
        sql(&self.sql, move || {
            store.accept_catalog_defaults(&expected, &body, reply.etag.as_deref())?;
            Ok(())
        })
        .await?;
        Ok(())
    }

    pub async fn apply_scope_feed(&mut self) -> Result<FeedApply, NetworkError> {
        // A refused key list may be missing a valid compromise statement.
        self.refresh_registry_keys().await?;
        self.apply_status_feed().await
    }

    /// Applies the scope's status changes with the registry keys already held.
    async fn apply_status_feed(&mut self) -> Result<FeedApply, NetworkError> {
        self.feed_position = None;
        let read_only = self.review_statuses.is_some();
        let store = self.store()?;
        let scope = self.scope.clone();
        let (etag, after) = sql(&self.sql, move || {
            Ok::<_, CatalogError>((
                store.catalog_feed_etag(&scope).map_err(store_error)?,
                store.catalog_feed_seq(&scope).map_err(store_error)?,
            ))
        })
        .await?;
        let mut mode = if after.is_some() {
            status::FeedMode::After
        } else {
            status::FeedMode::Full
        };
        loop {
            let path = format!(
                "v1/scopes/{}/status{}",
                scope_path(&self.scope)?,
                if mode == status::FeedMode::After {
                    format!("?after={}", after.unwrap())
                } else {
                    String::new()
                }
            );
            let response = match self
                .client
                .fetch_feed(
                    &path,
                    if mode == status::FeedMode::After {
                        etag.as_deref()
                    } else {
                        None
                    },
                )
                .await
            {
                Err(NetworkError::FeedAfterUnavailable) if mode == status::FeedMode::After => {
                    mode = status::FeedMode::Full;
                    continue;
                }
                other => other?,
            };
            if response.not_modified {
                let store = self.store()?;
                let scope = self.scope.clone();
                let expected = self.registry.clone();
                let now = (self.clock)();
                sql(&self.sql, move || {
                    store.catalog_trust_transaction::<_, CatalogError>(&scope, |current, _, _| {
                        identity(&expected, current)?;
                        Ok((
                            (),
                            if read_only {
                                TrustWrite::default()
                            } else {
                                TrustWrite {
                                    confirmed_at_ms: Some(now),
                                    confirmed_scope: true,
                                    ..Default::default()
                                }
                            },
                        ))
                    })
                })
                .await?;
                self.feed_position = after;
                return Ok(FeedApply {
                    results: vec![],
                    refusal: None,
                    fetch_full: false,
                    cursor_advanced: false,
                    changed_packages: Default::default(),
                    full_feed: false,
                    from_seq: after,
                    to_seq: after,
                });
            }
            let reply = strict(&response.bytes)?;
            if reply["schema"] != "ck-status-feed/v1" || reply["scope"] != scope_path(&self.scope)?
            {
                return Err(mismatch("scope").into());
            }
            let seq = reply["feed_seq"]
                .as_u64()
                .filter(|n| *n <= 9_007_199_254_740_991)
                .ok_or_else(|| CatalogError::new("invalid_reply", "invalid feed_seq"))?;
            let entries = reply["records"]
                .as_array()
                .ok_or_else(|| CatalogError::new("invalid_reply", "missing feed records"))?;

            let records = entries
                .iter()
                .map(|entry| {
                    Ok(status::FeedRecord {
                        id: entry["feed_seq"].to_string(),
                        record_text: document(&entry["record"])?,
                        signature: entry["signature"].as_str().unwrap_or("").into(),
                    })
                })
                .collect::<Result<Vec<_>, CatalogError>>()?;
            let expected = self.registry.clone();
            let scope = self.scope.clone();
            let store = self.store()?;
            let root = self.cortexkit_root.clone();
            let now = (self.clock)();
            let (outcome, observed) = sql(&self.sql, move || {
                store.catalog_trust_transaction::<_, CatalogError>(
                    &scope,
                    |current, rows, cursor| {
                        identity(&expected, current)?;
                        let current = if read_only { &expected } else { current };
                        let mut state = status::FeedState {
                            feed_seq: cursor,
                            ..Default::default()
                        };
                        for r in rows {
                            let held = restore(r, Some(current), root.as_deref())?;
                            state.held.insert(format!("{}@{}", r.name, r.version), held);
                        }
                        let mut pins = std::collections::BTreeMap::new();
                        for record in &records {
                            if let Ok(s) =
                                serde_json::from_str::<status::StatusRecord>(&record.record_text)
                            {
                                if scoped(&scope, &s.name, &s.version).is_ok() {
                                    pins.insert(
                                        format!("{}@{}", s.name, s.version),
                                        status::Pin {
                                            name: s.name,
                                            version: s.version,
                                            archive_sha256: s.archive_sha256,
                                        },
                                    );
                                }
                            }
                        }
                        let pure = status::apply_feed(
                            &state,
                            mode,
                            &status::FeedReply::Records {
                                feed_seq: seq,
                                records: records.clone(),
                            },
                            &current.status_keys(),
                            &pins,
                        );
                        let mut write = TrustWrite {
                            confirmed_at_ms: Some(now),
                            ..Default::default()
                        };
                        let mut holds = rows.to_vec();
                        let mut results = Vec::new();
                        let mut changed_packages = std::collections::BTreeSet::new();
                        let full_feed = mode == status::FeedMode::Full;
                        if pure
                            .refusal
                            .as_ref()
                            .is_some_and(|r| r.field.as_deref() == Some("feed_seq"))
                        {
                            return Ok((
                                (
                                    FeedApply {
                                        results,
                                        refusal: pure.refusal.map(Into::into),
                                        fetch_full: matches!(
                                            pure.next_step,
                                            status::NextStep::FetchFullFeed
                                        ),
                                        cursor_advanced: false,
                                        changed_packages,
                                        full_feed,
                                        from_seq: cursor,
                                        to_seq: cursor,
                                    },
                                    None,
                                ),
                                if read_only {
                                    TrustWrite::default()
                                } else {
                                    write
                                },
                            ));
                        }
                        for (record, (_, result)) in records.iter().zip(pure.records) {
                            let result = result.map_err(CatalogError::from).and_then(|_| {
                                let s: status::StatusRecord =
                                    serde_json::from_str(&record.record_text).map_err(|_| {
                                        CatalogError::new("status_invalid", "invalid status")
                                    })?;
                                let pin = status::Pin {
                                    name: s.name.clone(),
                                    version: s.version.clone(),
                                    archive_sha256: s.archive_sha256.clone(),
                                };
                                let applied = accept(
                                    current,
                                    &holds,
                                    &record.record_text,
                                    &record.signature,
                                    &pin,
                                    root.as_deref(),
                                )?;
                                let stored = row(&applied.held, &record.signature, &current.url);
                                holds.retain(|r| {
                                    r.name != stored.name || r.version != stored.version
                                });
                                holds.push(stored.clone());
                                write.statuses.push(stored);
                                changed_packages.insert(s.name);
                                Ok(applied.result)
                            });
                            results.push((record.id.clone(), result));
                        }
                        let all_ok = results.iter().all(|(_, r)| r.is_ok());
                        if all_ok {
                            write.feed_seq = Some(seq);
                            write.feed_etag = response.etag.clone();
                            write.confirmed_scope = pure.refusal.is_none();
                        }
                        let rollback = results
                            .iter()
                            .any(|(_, r)| r.as_ref().is_err_and(|e| e.code == "feed_rollback"));
                        Ok((
                            (
                                FeedApply {
                                    results,
                                    refusal: pure.refusal.map(Into::into),
                                    fetch_full: mode == status::FeedMode::After && rollback,
                                    cursor_advanced: all_ok,
                                    changed_packages,
                                    full_feed,
                                    from_seq: cursor,
                                    to_seq: if all_ok && !read_only {
                                        Some(seq)
                                    } else {
                                        cursor
                                    },
                                },
                                read_only.then(|| std::sync::Arc::new(holds)),
                            ),
                            if read_only {
                                TrustWrite::default()
                            } else {
                                write
                            },
                        ))
                    },
                )
            })
            .await?;
            if outcome.fetch_full && mode == status::FeedMode::After {
                mode = status::FeedMode::Full;
                continue;
            }
            if let Some(observed) = observed {
                self.review_statuses = Some(observed);
            }
            if outcome.is_clean() {
                self.feed_position = Some(seq);
            }
            return Ok(outcome);
        }
    }
}
#[derive(Debug)]
pub struct FeedApply {
    pub results: Vec<(String, Result<status::Apply, CatalogError>)>,
    pub refusal: Option<CatalogError>,
    pub fetch_full: bool,
    pub cursor_advanced: bool,
    pub changed_packages: std::collections::BTreeSet<String>,
    pub full_feed: bool,
    pub from_seq: Option<u64>,
    pub to_seq: Option<u64>,
}
impl FeedApply {
    pub(super) fn is_clean(&self) -> bool {
        self.refusal.is_none() && self.results.iter().all(|(_, result)| result.is_ok())
    }
}
#[derive(Clone, Deserialize)]
struct ScopeEntry {
    public_key: String,
    fingerprint: String,
    valid_from: String,
    valid_until: Option<String>,
    revocation: Option<statements::Revocation>,
    rotation: Option<Value>,
    cert: Option<Value>,
}

impl ScopeEntry {
    fn validate(&self, seen: &mut std::collections::BTreeSet<String>) -> Result<(), CatalogError> {
        if !seen.insert(self.public_key.clone())
            || entorhinal_catalog::key_fingerprint(&self.public_key).as_ref()
                != Some(&self.fingerprint)
        {
            return Err(mismatch("fingerprint"));
        }
        for at in std::iter::once(&self.valid_from)
            .chain(self.valid_until.iter())
            .chain(self.revocation.iter().map(|r| &r.compromise_from))
        {
            super::catalog_ops::whole_second(at).map_err(|_| {
                CatalogError::new("statement_invalid", "invalid scope key timestamp")
            })?;
        }
        if self
            .valid_until
            .as_ref()
            .is_some_and(|at| at <= &self.valid_from)
            || self
                .revocation
                .as_ref()
                .is_some_and(|r| r.reason.is_empty())
        {
            return Err(CatalogError::new(
                "statement_invalid",
                "invalid scope key window or revocation",
            ));
        }
        Ok(())
    }

    fn certify(&self, root: &str) -> Result<(), CatalogError> {
        let cert = self
            .cert
            .as_ref()
            .ok_or_else(|| CatalogError::new("key_unknown", "cortexkit key lacks a root cert"))?;
        let cert = statements::verify_key_cert(
            &document(&cert["statement"])?,
            cert["signature"].as_str().unwrap_or(""),
            root,
        )?;
        if cert.public_key != self.public_key
            || cert.valid_from != self.valid_from
            || cert.valid_until != self.valid_until
        {
            return Err(mismatch("cert"));
        }
        Ok(())
    }
}

fn scope_entries(reply: &Value, scope: &str) -> Result<Vec<ScopeEntry>, CatalogError> {
    if reply["scope"] != scope {
        return Err(mismatch("scope"));
    }
    serde_json::from_value(reply["keys"].clone())
        .map_err(|_| CatalogError::new("invalid_reply", "invalid scope keys"))
}

pub(crate) fn scope_has_current_publisher(
    reply: &Value,
    scope: &str,
    public_key: &str,
    now: &str,
    cortexkit_root: Option<&str>,
) -> Result<bool, CatalogError> {
    let has_windows = reply["keys"].as_array().is_some_and(|keys| {
        keys.iter()
            .all(|key| key.get("valid_until").is_some() && key.get("revocation").is_some())
    });
    if !has_windows {
        return Err(CatalogError::new(
            "invalid_reply",
            "scope key window or revocation is missing",
        ));
    }
    let mut matched = false;
    let mut seen = std::collections::BTreeSet::new();
    for entry in scope_entries(reply, scope)? {
        entry.validate(&mut seen)?;
        let current_end = if scope == "cortexkit" {
            entry.certify(cortexkit_root.ok_or_else(|| {
                CatalogError::new("key_unknown", "CortexKit publisher root is unavailable")
            })?)?;
            entry.valid_until.as_deref().is_some_and(|end| now < end)
        } else {
            if entry.cert.is_some() {
                return Err(mismatch("cert"));
            }
            // This read asks what key the registry accepts now, not whether
            // historical package signatures follow a trusted rotation chain.
            entry.valid_until.is_none()
        };
        matched |= entry.public_key == public_key
            && entry.revocation.is_none()
            && entry.valid_from.as_str() <= now
            && current_end;
    }
    Ok(matched)
}

fn scope_keys(
    reply: &Value,
    scope: &str,
    root: Option<&str>,
) -> Result<Vec<statements::ScopeKey>, CatalogError> {
    if scope == "cortexkit" && root.is_none() {
        if reply["scope"] != scope {
            return Err(mismatch("scope"));
        }
        return Ok(vec![]);
    }
    let mut trusted = Vec::<statements::ScopeKey>::new();
    let mut pending = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for entry in scope_entries(reply, scope)? {
        if scope == "cortexkit" {
            entry.certify(root.unwrap())?;
        }
        entry.validate(&mut seen)?;
        let key = statements::ScopeKey {
            public_key: entry.public_key.clone(),
            valid_from: entry.valid_from.clone(),
            valid_until: entry.valid_until.clone(),
            revocation: entry.revocation.clone(),
        };
        if scope == "cortexkit" {
            trusted.push(key);
        } else if entry.cert.is_some() {
            return Err(mismatch("cert"));
        } else if let Some(rotation) = entry.rotation {
            pending.push((key, rotation));
        } else {
            trusted.push(key);
        }
    }
    loop {
        let before = trusted.len();
        pending.retain(|(key, rotation)| {
            let Some(old) = trusted
                .iter()
                .find(|old| rotation["statement"]["old_key"] == old.public_key)
                .cloned()
            else {
                return true;
            };
            let mut validation = old;
            validation.valid_until = None;
            if validation
                .revocation
                .as_ref()
                .is_some_and(|r| r.compromise_from > key.valid_from)
            {
                validation.revocation = None;
            }
            let result = document(&rotation["statement"]).and_then(|text| {
                statements::verify_key_rotation(
                    &text,
                    rotation["old_signature"].as_str().unwrap_or(""),
                    rotation["new_signature"].as_str().unwrap_or(""),
                    scope,
                    &[validation],
                    &[],
                )
                .map_err(Into::into)
            });
            if result.as_ref().is_ok_and(|r| r.new_key == key.public_key) {
                trusted.push(key.clone());
            }
            false
        });
        if before == trusted.len() {
            break;
        }
    }
    Ok(trusted)
}
#[cfg(test)]
#[path = "catalog_trust_tests.rs"]
pub(crate) mod tests;
