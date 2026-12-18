//! Machine-local registry configuration, cached defaults, and consumer blob reads.
use super::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    catalog_blob::{BlobStore, CatalogError},
    catalog_network::registry_url,
    encode_result, HandlerError, ProjectsHandler, RouteKey,
};
use chrono::{DateTime, SecondsFormat, Utc};
use entorhinal_catalog::{
    is_hex, jcs,
    names::map_name,
    registry::{is_root_id, RegistryRoot},
    sha256_hex,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub const ADD: &str = "catalog.registry_add";
pub const REPIN: &str = "catalog.registry_repin";
pub const REMOVE: &str = "catalog.registry_remove";
pub const LIST: &str = "catalog.registry_list";
pub const DEFAULTS: &str = "catalog.defaults";
pub const READ_BLOB: &str = "catalog.read_blob";
pub const PUBLISHER_TRUST: &str = "catalog.publisher_trust";
pub const WRITES: &[&str] = &[ADD, REPIN, REMOVE];
pub(super) const READ_BOUND: std::time::Duration = std::time::Duration::from_secs(25);
const CONFIRM_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

impl From<CatalogError> for HandlerError {
    fn from(error: CatalogError) -> Self {
        Self {
            code: error.code.into(),
            message: error.message,
            detail: error.detail,
        }
    }
}
impl From<entorhinal_core::catalog::CatalogWriteError> for HandlerError {
    fn from(error: entorhinal_core::catalog::CatalogWriteError) -> Self {
        match error {
            entorhinal_core::catalog::CatalogWriteError::Refused("registry_has_status") => Self::new(
                "registry_has_status",
                "removal would discard accepted status or defaults history and allow rollback; use ck packages registry repin to rotate the registry's key",
            ),
            entorhinal_core::catalog::CatalogWriteError::Refused(code) => Self::new(code, code),
            entorhinal_core::catalog::CatalogWriteError::Store(error) => {
                Self::new("store_error", error.to_string())
            }
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Add {
    url: String,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default)]
    default: bool,
    #[serde(default)]
    roots: Vec<RegistryRoot>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Repin {
    url: String,
    roots: Vec<RegistryRoot>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Remove {
    url: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadBlob {
    sha256: String,
    offset: u64,
    length: u64,
}
fn parse<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    serde_json::from_value(params).map_err(super::invalid_params)
}

pub(super) fn refuse_tombstoned_blob(
    store: &entorhinal_core::RegistryStore,
    digest: &str,
) -> Result<(), HandlerError> {
    if let Some(status) = store.catalog_blob_tombstone(digest)? {
        return Err(HandlerError {
            code: "version_tombstoned".into(),
            message: "blob is bound only to tombstoned versions".into(),
            detail: Some(
                json!({"name":status["name"],"version":status["version"],"reason":status["reason"]}),
            ),
        });
    }
    Ok(())
}

fn canonical_url(text: &str) -> Result<String, HandlerError> {
    Ok(registry_url(text)?
        .as_str()
        .trim_end_matches('/')
        .to_string())
}
fn validate_roots(roots: &mut [RegistryRoot]) -> Result<(), HandlerError> {
    if roots.is_empty()
        || roots
            .iter()
            .any(|root| !is_root_id(&root.root_id) || !is_hex(&root.public_key, 64))
    {
        return Err(HandlerError::new(
            "invalid_params",
            "provide root IDs starting with root- and 64 lowercase hex public keys",
        ));
    }
    roots.sort_unstable_by(|a, b| a.root_id.cmp(&b.root_id));
    let mut keys = std::collections::BTreeSet::new();
    if roots.windows(2).any(|p| p[0].root_id == p[1].root_id)
        || roots.iter().any(|root| !keys.insert(&root.public_key))
    {
        return Err(HandlerError::new(
            "key_conflict",
            "root IDs and public keys must be unique",
        ));
    }
    Ok(())
}
fn root_summary(verb: &str, url: &str, roots: &[RegistryRoot]) -> Result<String, HandlerError> {
    let mut roots = roots.to_vec();
    roots.sort_unstable_by(|a, b| a.root_id.cmp(&b.root_id));
    let canonical = jcs::to_string(&json!(roots))
        .map_err(|error| HandlerError::new("invalid_params", error.to_string()))?;
    let fingerprint = sha256_hex(canonical.as_bytes());
    let url = entorhinal_core::prompt_text::escape_untrusted(url);
    let summary = format!("{verb} {url} roots SHA256 {fingerprint}");
    let remove = format!("Remove {url} and mappings; roots SHA256 {fingerprint}");
    if summary.chars().count() > 200 || remove.chars().count() > 200 {
        return Err(HandlerError::new(
            "invalid_params",
            "complete confirmation summary exceeds 200 characters",
        ));
    }
    Ok(summary)
}

#[test]
fn prompt_text_catalog_registry_root_confirmation_escapes_url() {
    let digest = sha256_hex(b"[]");
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        &format!("Add registry https://example.test/Sample Name roots SHA256 {digest}"),
        |name| root_summary("Add registry", &format!("https://example.test/{name}"), &[]).unwrap(),
    );
}
pub(crate) fn whole_second(text: &str) -> Result<(), HandlerError> {
    let parsed = DateTime::parse_from_rfc3339(text).map_err(|_| {
        HandlerError::new(
            "invalid_params",
            "valid_from must be RFC 3339 UTC whole-second Z",
        )
    })?;
    if text.len() != 20
        || !text.ends_with('Z')
        || parsed
            .with_timezone(&Utc)
            .to_rfc3339_opts(SecondsFormat::Secs, true)
            != text
    {
        return Err(HandlerError::new(
            "invalid_params",
            "valid_from must be RFC 3339 UTC whole-second Z",
        ));
    }
    Ok(())
}
impl ProjectsHandler {
    pub(super) fn catalog_registry_list(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = parse(params)?;
        encode_result(json!({"registries": self.with_store(|s| s.catalog_registries())?}))
    }

    pub(super) fn catalog_defaults(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        let _: Empty = parse(params)?;
        let Some((registry, Some(held))) = self.with_store(|store| store.catalog_defaults())?
        else {
            return encode_result(json!({"registry":null,"defaults":[]}));
        };

        #[derive(Deserialize)]
        struct Statement {
            issued_at: String,
            defaults: BTreeMap<String, String>,
        }
        // The store only accepts verified statements. Project the held snapshot
        // rather than fetching it again to answer a read.
        let statement: Statement = serde_json::from_str(&held.canonical).map_err(|error| {
            HandlerError::new(
                "storage_error",
                format!("invalid held catalog defaults: {error}"),
            )
        })?;
        let defaults: Vec<_> = statement
            .defaults
            .into_iter()
            .map(|(domain, pack)| json!({"domain":domain,"pack":pack}))
            .collect();
        encode_result(json!({
            "registry":registry,"seq":held.seq,"issued_at":statement.issued_at,"defaults":defaults,
        }))
    }

    pub(super) async fn catalog_registry_write(
        &self,
        method: &str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(method, key)?;
        let deadline = received + CONFIRM_BOUND;
        let store = self.with_store(|s| Ok(s.clone()))?;
        enum Write {
            Add(Add),
            Repin(Repin),
            Remove(Remove),
        }
        let (operation, summary) = match method {
            ADD => {
                let mut p: Add = parse(params)?;
                p.url = canonical_url(&p.url)?;
                if p.default == !p.scopes.is_empty() {
                    return Err(HandlerError::new(
                        "invalid_params",
                        "choose scopes or default",
                    ));
                }
                let mut seen = std::collections::BTreeSet::new();
                for scope in &p.scopes {
                    let mapped = map_name(&format!("{scope}/p")).map_err(|_| {
                        HandlerError::new("name_invalid", "scope must be canonical @scope")
                    })?;
                    if format!("@{}", mapped.scope) != *scope || !seen.insert(scope) {
                        return Err(HandlerError::new(
                            "name_invalid",
                            "scope must be unique and canonical",
                        ));
                    }
                }
                if p.url == crate::catalog_trust::CORTEXKIT_REGISTRY.url {
                    if !p.roots.is_empty() {
                        return Err(HandlerError::new(
                            "registry_roots_compiled",
                            "the built-in registry takes its roots from this build",
                        ));
                    }
                    p.roots = crate::catalog_trust::builtin_roots();
                } else {
                    validate_roots(&mut p.roots)?;
                }
                let summary = root_summary("Add registry", &p.url, &p.roots)?;
                (Write::Add(p), summary)
            }
            REPIN => {
                let mut p: Repin = parse(params)?;
                p.url = canonical_url(&p.url)?;
                if p.url == crate::catalog_trust::CORTEXKIT_REGISTRY.url {
                    return Err(HandlerError::new(
                        "registry_roots_compiled",
                        "the built-in registry takes its roots from this build",
                    ));
                }
                validate_roots(&mut p.roots)?;
                let summary = root_summary("Repin registry", &p.url, &p.roots)?;
                (Write::Repin(p), summary)
            }
            REMOVE => {
                let mut p: Remove = parse(params)?;
                p.url = canonical_url(&p.url)?;
                let db = store.clone();
                let registries =
                    crate::catalog_sql::until(deadline, "registry remove read", move || {
                        db.catalog_registries().map_err(HandlerError::from)
                    })
                    .await?;
                let registry = registries
                    .into_iter()
                    .find(|r| r.url == p.url)
                    .ok_or_else(|| HandlerError::new("registry_unknown", "unknown registry"))?;
                let summary = root_summary(
                    "Remove",
                    &format!("{} and mappings;", p.url),
                    &registry.roots,
                )?;
                (Write::Remove(p), summary)
            }
            _ => {
                return Err(HandlerError::new(
                    "unknown_method",
                    "unknown catalog mutation",
                ))
            }
        };
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline,self.operator_confirmer.confirm_operator(&summary,key)) => {
                result.map_err(|_| crate::catalog_sql::expired("registry confirmation"))??;
            }
        }
        let now = (self.clock)();
        let writer = tokio::select! {
            biased;
            _ = guard.cancelled.wait_for(|closed| *closed) => return Err(OperatorConfirmError::Declined.into()),
            result = timeout_at(deadline,self.writer.clone().lock_owned()) => result.map_err(|_| crate::catalog_sql::expired("registry writer admission"))?,
        };
        if *guard.cancelled.borrow() {
            return Err(OperatorConfirmError::Declined.into());
        }
        if Instant::now() >= deadline {
            return Err(crate::catalog_sql::expired("registry write"));
        }
        #[cfg(test)]
        let commit_hook = self.shared_commit_hook.clone();
        let root_unavailable = self.health.catalog.builtin_root_unavailable.clone();
        crate::catalog_sql::until(deadline, "registry write", move || {
            // Cancellation of the async caller must not release either guard while SQLite writes.
            let (_writer, _confirmation) = (writer, guard);
            #[cfg(test)]
            if let Some(hook) = commit_hook {
                hook();
            }
            match operation {
                Write::Add(p) => {
                    store.catalog_registry_add(&p.url, &p.scopes, p.default, &p.roots, now)?
                }
                Write::Repin(p) => {
                    store.catalog_registry_repin(&p.url, &p.roots)?;
                }
                Write::Remove(p) => store.catalog_registry_remove(&p.url)?,
            }
            crate::catalog_builtin::refresh_health(&store, &root_unavailable);
            encode_result(json!({"outcome":"ok"}))
        })
        .await
    }
    pub(super) async fn admit_catalog_consumer(
        &self,
        method: &str,
        key: RouteKey,
        deadline: Instant,
    ) -> Result<(), HandlerError> {
        let admission = self.admit(method, key)?;
        let Some(Principal::Reserved { module_id }) = admission.principal else {
            return Err(HandlerError::new(
                "catalog_consumer_required",
                "blob reads require a catalog consumer module",
            ));
        };
        let catalog = timeout_at(deadline, self.participant_discovery.catalog_list())
            .await
            .map_err(|_| crate::catalog_sql::expired(&format!("{method} discovery")))?
            .map_err(|_| {
                HandlerError::new("catalog_consumer_required", "daemon catalog unavailable")
            })?;
        let admitted = catalog.modules.iter().any(|entry| {
            entry.module_id == module_id
                && entry.capabilities.as_ref().is_some_and(|c| {
                    c.provides
                        .iter()
                        .any(|name| crate::catalog_consumer::parse_kind(name).is_some())
                })
        });
        if !admitted {
            return Err(HandlerError::new(
                "catalog_consumer_required",
                "module does not declare a catalog consumer kind capability",
            ));
        }
        Ok(())
    }

    pub(super) async fn catalog_read_blob(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let deadline = received + READ_BOUND;
        self.admit_catalog_consumer(READ_BLOB, key, deadline)
            .await?;
        let p: ReadBlob = parse(params)?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        crate::catalog_sql::until(deadline, READ_BLOB, move || {
            refuse_tombstoned_blob(&store, &p.sha256)?;
            encode_result(
                BlobStore::new(store.store_folder())?.read_chunk(&p.sha256, p.offset, p.length)?,
            )
        })
        .await
    }
}
#[cfg(test)]
#[path = "catalog_ops_tests.rs"]
mod tests;
