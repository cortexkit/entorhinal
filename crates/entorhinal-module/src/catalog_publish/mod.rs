//! Catalog publishing: local checks, operator authorization, vault signing, durable retry.
use crate::{
    agent_ops::{ConfirmationGuard, OperatorConfirmError},
    HandlerError, ProjectsHandler, RouteKey,
};
use cortexkit_claustrum_client::{
    CredentialPublicKey, CredentialResolver, CredentialResolverError,
};
use entorhinal_catalog as catalog;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::time::{timeout_at, Instant};

mod pack;
mod release;
mod scopes;
mod status_change;
mod storage;
#[cfg(test)]
mod tests;

pub const PUBLISH: &str = "catalog.publish";
pub const PREVIEW_RELEASE: &str = "catalog.preview_release";
pub const PUBLISH_RELEASE: &str = "catalog.publish_release";
pub(crate) const WITHDRAW: &str = "catalog.withdraw";
pub(crate) const UNWITHDRAW: &str = "catalog.unwithdraw";
/// The writes that change an already published version's status.
pub(crate) const STATUS_WRITES: &[&str] = &[WITHDRAW, UNWITHDRAW];
pub(crate) use scopes::PUBLISHABLE_SCOPES;

impl Publisher {
    pub(crate) fn theme_client(
        &self,
        url: &str,
        allowlist: &[String],
        limits: crate::catalog_network::Limits,
    ) -> Result<Arc<crate::catalog_network::RegistryClient>, crate::catalog_blob::CatalogError>
    {
        #[cfg(test)]
        if let Some(client) = &self.client {
            return Ok(client.clone());
        }
        crate::catalog_network::RegistryClient::new(url, allowlist, limits).map(Arc::new)
    }
}

/// Local signatures identify candidate names; the looks endpoint decides which
/// versions actually reached the registry. A signature is made before upload.
pub(crate) fn theme_publish_names(
    folder: &Path,
) -> Result<std::collections::BTreeSet<String>, HandlerError> {
    let mut names = std::collections::BTreeSet::new();
    for subfolder in ["publishes", "publish-releases"] {
        let entries = match std::fs::read_dir(folder.join("catalog").join(subfolder)) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(storage(error)),
        };
        for entry in entries {
            let entry = entry.map_err(storage)?;
            if !entry.file_type().map_err(storage)?.is_file() {
                continue;
            }
            let path = entry.path();
            let Some(stem) = path
                .file_stem()
                .and_then(|s| s.to_str())
                .filter(|_| path.extension().is_some_and(|s| s == "json"))
            else {
                continue;
            };
            // Release checkpoints are not signed records. Only their sibling
            // files include the package identity in the saved document.
            if subfolder == "publish-releases" && stem.split('.').count() != 3 {
                continue;
            }
            if let Some(signed) = storage::load::<Signed>(&path)? {
                if catalog::names::map_name(&signed.record.name)
                    .is_ok_and(|n| n.name.starts_with("theme-"))
                {
                    names.insert(signed.record.name);
                }
            }
        }
    }
    Ok(names)
}
pub(crate) const APPROVAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);
pub(crate) use release::admit_release;
const CREDENTIAL_ID: &str = "signing:cortexkit-publish:1";
const SCOPE_CREDENTIAL_PREFIX: &str = "signing:catalog-publisher:";
const PUBLISHER_KEY_MISSING: &str = "publisher_key_missing";

enum SigningCredential<'a> {
    CortexKit,
    Registered { scope: &'a str, id: String },
}

impl<'a> SigningCredential<'a> {
    fn for_scope(scope: &'a str) -> Result<Self, HandlerError> {
        if scope == "@cortexkit" {
            return Ok(Self::CortexKit);
        }
        let valid = scope.strip_prefix('@').filter(|name| {
            name.len() <= catalog::names::SCOPE_MAX
                && name.split('-').all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
        });
        let scope = valid.ok_or_else(|| HandlerError {
            code: "invalid_params".into(),
            message: "scope must be @ followed by 1–39 lowercase ASCII letters or digits, with single hyphens between them".into(),
            detail: Some(json!({"field": "scope"})),
        })?;
        Ok(Self::Registered {
            scope,
            id: format!("{SCOPE_CREDENTIAL_PREFIX}{scope}"),
        })
    }

    fn id(&self) -> &str {
        match self {
            Self::CortexKit => CREDENTIAL_ID,
            Self::Registered { id, .. } => id,
        }
    }
}

struct SigningVault<'a> {
    resolver: Arc<dyn CredentialResolver>,
    credential: &'a SigningCredential<'a>,
    public: Option<CredentialPublicKey>,
}

impl SigningVault<'_> {
    async fn read_public_key(&self) -> Result<CredentialPublicKey, HandlerError> {
        self.resolver
            .public_key(self.credential.id())
            .await
            .map_err(|e| vault_error(self.credential, e))
    }
}

#[derive(Default)]
pub(crate) struct Publisher {
    serial: tokio::sync::Mutex<()>,
    /// The vault resolver, connected on first use and then shared by every
    /// publish. A failed connection is not kept, so the next publish retries.
    resolver: tokio::sync::OnceCell<Arc<dyn CredentialResolver>>,
    #[cfg(test)]
    vault: Option<Arc<dyn CredentialResolver>>,
    #[cfg(test)]
    client: Option<Arc<crate::catalog_network::RegistryClient>>,
    #[cfg(test)]
    cortexkit_root: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    package_dir: String,
    registry: String,
    scope: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Signed {
    pub record: catalog::record::Record,
    pub canonical: String,
    pub signature: String,
    pub key_id: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PublishReply {
    record: catalog::record::Record,
    signature: String,
    status: StatusReply,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StatusReply {
    record: catalog::status::StatusRecord,
    signature: String,
}
impl PublishReply {
    pub(crate) fn matches(&self, signed: &Signed) -> bool {
        let r = &self.status.record;
        serde_json::to_value(&self.record).ok() == serde_json::to_value(&signed.record).ok()
            && self.signature == signed.signature
            && r.schema == "ck-status/v1"
            && r.sequence == 1
            && !r.registry_key_id.is_empty()
            && r.published_at == r.changed_at
            && r.name == signed.record.name
            && r.version == signed.record.version
            && r.archive_sha256 == signed.record.archive_sha256
            && Some(r.publisher_key.clone()) == catalog::key_fingerprint(&signed.record.public_key)
            && r.state == catalog::status::State::Available
            && r.reason.is_none()
            && r.compromise_from.is_none()
            && crate::catalog_ops::whole_second(&r.published_at).is_ok()
            && crate::catalog_ops::whole_second(&r.changed_at).is_ok()
            && catalog::is_hex(&self.status.signature, 128)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Publication {
    Published,
    AlreadyPublished,
}
fn error(code: &str, message: impl Into<String>) -> HandlerError {
    HandlerError::new(code, message)
}
fn storage(e: impl std::fmt::Display) -> HandlerError {
    error("store_error", e.to_string())
}
fn refused(e: catalog::Refusal) -> HandlerError {
    HandlerError {
        code: e.code.as_str().into(),
        message: e.to_string(),
        detail: serde_json::to_value(e).ok(),
    }
}
fn vault_error(credential: &SigningCredential<'_>, e: CredentialResolverError) -> HandlerError {
    use cortexkit_claustrum_client::CredentialErrorClass;
    let code = match e.class {
        CredentialErrorClass::Transient => "store_error",
        CredentialErrorClass::CredentialAbsent => "not_found",
        CredentialErrorClass::InvalidResponse => "invalid_reply",
        _ => e.code(),
    };
    if let (SigningCredential::Registered { scope, .. }, "not_found") = (credential, code) {
        return error(
            PUBLISHER_KEY_MISSING,
            format!("publisher key unavailable for @{scope}; run ck account publisher-key --scope {scope}"),
        );
    }
    let mut result = error(code, e.to_string());
    result.detail = Some(json!({"retryable": e.retryable()}));
    result
}
fn summary(checked: &catalog::publish::CheckedArchive) -> Result<String, HandlerError> {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let kind = serde_json::to_value(checked.manifest.kind).map_err(storage)?;
    let summary = format!(
        "Publish {} {} {} SHA256 {}",
        escape(&checked.manifest.name),
        escape(&checked.manifest.version),
        kind.as_str().unwrap_or_default(),
        checked.archive_sha256
    );
    if summary.chars().count() > 200 {
        return Err(error(
            "invalid_params",
            "complete confirmation summary exceeds 200 characters",
        ));
    }
    Ok(summary)
}
fn canonical_record(record: &catalog::record::Record) -> Result<String, HandlerError> {
    catalog::jcs::to_string(&serde_json::to_value(record).map_err(storage)?)
        .map_err(|e| error("record_invalid", e.to_string()))
}
fn verify(
    signed: &Signed,
    checked: &catalog::publish::CheckedArchive,
    public: &cortexkit_claustrum_client::CredentialPublicKey,
) -> Result<(), HandlerError> {
    let expected = canonical_record(&checked.record(&public.public_key_hex))?;
    if public.algorithm != cortexkit_claustrum_client::PublicKeyAlgorithm::Ed25519
        || !catalog::is_hex(&public.public_key_hex, 64)
        || !catalog::is_hex(&public.key_id, 16)
        || signed.key_id != public.key_id
        || signed.canonical != expected
        || canonical_record(&signed.record)? != expected
        || !catalog::verify_signature(
            &public.public_key_hex,
            "ck-record/v1",
            &signed.canonical,
            &signed.signature,
        )
    {
        return Err(error(
            "signature_invalid",
            "vault signature or key does not match the checked record",
        ));
    }
    Ok(())
}

/// Whether a saved record is untouched but was signed with a publisher key that
/// the vault has since replaced. A record that no longer matches the checked
/// archive, or fails verification under its own key, was tampered with.
fn signed_with_replaced_key(
    signed: &Signed,
    checked: &catalog::publish::CheckedArchive,
    current: &CredentialPublicKey,
) -> bool {
    let own = CredentialPublicKey {
        public_key_hex: signed.record.public_key.clone(),
        key_id: signed.key_id.clone(),
        algorithm: cortexkit_claustrum_client::PublicKeyAlgorithm::Ed25519,
    };
    own.public_key_hex != current.public_key_hex && verify(signed, checked, &own).is_ok()
}

fn absolute_directory(path: &str, field: &str) -> Result<(), HandlerError> {
    if !Path::new(path).is_absolute() {
        return Err(error(
            "not_canonical",
            format!("{field} must be an absolute canonical directory"),
        ));
    }
    Ok(())
}

fn canonical_directory(path: &str, field: &str) -> Result<PathBuf, HandlerError> {
    let canonical = entorhinal_core::RegistryStore::canonical_mutation_root(path)
        .map_err(|e| error("path_refused", e.to_string()))?;
    if canonical != path {
        return Err(error("not_canonical", format!("{field} must be canonical")));
    }
    Ok(PathBuf::from(canonical))
}

struct CheckedPackage {
    archive: Vec<u8>,
    checked: catalog::publish::CheckedArchive,
    ability: Option<catalog::publish::ReviewedAbility>,
}

fn check_package(directory: &Path, scope: &str) -> Result<CheckedPackage, HandlerError> {
    check_packed_package(pack::pack(directory)?, scope)
}

fn check_packed_package(archive: Vec<u8>, scope: &str) -> Result<CheckedPackage, HandlerError> {
    let (checked, ability) =
        catalog::publish::check_for_publisher(&archive, scope).map_err(|e| match e {
            catalog::publish::PublisherRefusal::Catalog(e) => refused(e),
            catalog::publish::PublisherRefusal::Ability(e) => HandlerError {
                code: "manifest_invalid".into(),
                message: "ability.json app command review failed".into(),
                detail: serde_json::to_value(e).ok(),
            },
            catalog::publish::PublisherRefusal::Plugin(e) => {
                let mut error = refused(e);
                if let Some(Value::Object(detail)) = &mut error.detail {
                    detail.remove("code");
                }
                error
            }
            catalog::publish::PublisherRefusal::Theme {
                package,
                mut problems,
            } => {
                problems.truncate(50);
                let message = problems.first().map_or_else(
                    || "The theme package is invalid.".into(),
                    |problem| format!("In {:?}, {}.", problem.file, problem.description()),
                );
                let mut detail = json!({"problems": problems});
                if let Some(package) = package {
                    detail["package"] = json!(package);
                }
                HandlerError {
                    code: "manifest_invalid".into(),
                    message,
                    detail: Some(detail),
                }
            }
        })?;
    Ok(CheckedPackage {
        archive,
        checked,
        ability,
    })
}

async fn authorization_step<T>(
    guard: &mut ConfirmationGuard,
    deadline: Instant,
    work: impl std::future::Future<Output = T>,
) -> Result<T, HandlerError> {
    if Instant::now() >= deadline {
        return Err(OperatorConfirmError::Declined.into());
    }
    tokio::select! {
        biased;
        _ = guard.cancelled.wait_for(|closed| *closed) => Err(OperatorConfirmError::Declined.into()),
        result = timeout_at(deadline, work) => result.map_err(|_| OperatorConfirmError::Declined.into()),
    }
}

impl ProjectsHandler {
    async fn publish_slot(
        &self,
        key: RouteKey,
        deadline: Instant,
    ) -> Result<(ConfirmationGuard, tokio::sync::MutexGuard<'_, ()>), HandlerError> {
        let mut guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if !self.route_admissions().contains_key(&key) {
            return Err(OperatorConfirmError::Declined.into());
        }
        let serial =
            authorization_step(&mut guard, deadline, self.catalog_publish.serial.lock()).await?;
        Ok((guard, serial))
    }

    pub(super) async fn catalog_publish(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PUBLISH, key)?;
        let deadline = received + APPROVAL_BUDGET;
        let request: Request = serde_json::from_value(params).map_err(crate::invalid_params)?;
        let credential = SigningCredential::for_scope(&request.scope)?;
        absolute_directory(&request.package_dir, "package_dir")?;
        let store = self.with_store(|s| Ok(s.clone()))?;
        let package_dir = request.package_dir.clone();
        let scope = request.scope.clone();
        let (archive, checked, folder, registries) = crate::catalog_sql::until(
            deadline,
            "catalog publish preparation",
            self.catalog_sql.tracked(move || {
                let canonical = canonical_directory(&package_dir, "package_dir")?;
                let CheckedPackage {
                    archive, checked, ..
                } = check_package(&canonical, &scope)?;
                let registries = store.catalog_registries()?;
                Ok((
                    archive,
                    checked,
                    store.store_folder().to_path_buf(),
                    registries,
                ))
            }),
        )
        .await?;
        let summary = summary(&checked)?;
        let destination = self
            .catalog_publish
            .destination(&request.registry, &registries)?;
        let (mut guard, _serial) = self.publish_slot(key, deadline).await?;
        authorization_step(&mut guard, deadline, destination.check_name(&checked)).await??;
        let vault = authorization_step(
            &mut guard,
            deadline,
            self.catalog_publish.scoped_signing_vault(&credential),
        )
        .await??;
        authorization_step(
            &mut guard,
            deadline,
            self.operator_confirmer.confirm_operator(&summary, key),
        )
        .await??;
        let vault = match vault {
            Some(vault) => vault,
            None => self.catalog_publish.signing_vault(&credential).await?,
        };
        let path = storage::path(
            &folder,
            &destination.registry,
            &request.scope,
            &checked.archive_sha256,
        );
        let held_path = path.clone();
        let cached = authorization_step(
            &mut guard,
            deadline,
            crate::catalog_sql::run(self.catalog_sql.tracked(move || storage::load(&held_path))),
        )
        .await??;
        let signed = authorization_step(
            &mut guard,
            deadline,
            prepare_approved(vault, path, cached, &checked, &self.catalog_sql),
        )
        .await??;
        let (reply, _) = destination.upload(&signed, &archive).await?;
        crate::encode_result(reply)
    }
}

struct Destination {
    registry: String,
    client: Arc<crate::catalog_network::RegistryClient>,
    keys: Vec<catalog::status::StatusKey>,
}

impl Publisher {
    async fn signing_vault<'a>(
        &self,
        credential: &'a SigningCredential<'a>,
    ) -> Result<SigningVault<'a>, HandlerError> {
        Ok(SigningVault {
            resolver: self.resolver().await?,
            credential,
            public: None,
        })
    }

    async fn signing_vault_with_public_key<'a>(
        &self,
        credential: &'a SigningCredential<'a>,
    ) -> Result<SigningVault<'a>, HandlerError> {
        let mut vault = self.signing_vault(credential).await?;
        vault.public = Some(vault.read_public_key().await?);
        Ok(vault)
    }

    async fn scoped_signing_vault<'a>(
        &self,
        credential: &'a SigningCredential<'a>,
    ) -> Result<Option<SigningVault<'a>>, HandlerError> {
        if matches!(credential, SigningCredential::CortexKit) {
            return Ok(None);
        }
        self.signing_vault_with_public_key(credential)
            .await
            .map(Some)
    }

    fn destination(
        &self,
        registry: &str,
        registries: &[entorhinal_core::catalog::CatalogRegistry],
    ) -> Result<Destination, HandlerError> {
        let registry = crate::catalog_network::registry_url(registry)?;
        let registry = registry.as_str().trim_end_matches('/').to_string();
        let allowlist = registries.iter().map(|r| r.url.clone()).collect::<Vec<_>>();
        let client = Arc::new(crate::catalog_network::RegistryClient::new(
            &registry,
            &allowlist,
            crate::catalog_network::Limits::MODULE,
        )?);
        let destination = registries
            .iter()
            .find(|r| r.url == registry)
            .ok_or_else(|| error("registry_not_allowlisted", "registry is not configured"))?;
        crate::catalog_trust::require_roots(destination)?;
        let keys = destination.status_keys();
        #[cfg(test)]
        let client = self.client.clone().unwrap_or(client);
        Ok(Destination {
            registry,
            client,
            keys,
        })
    }
}

impl Destination {
    async fn check_name(
        &self,
        checked: &catalog::publish::CheckedArchive,
    ) -> Result<(), HandlerError> {
        let name = &checked.manifest.name;
        let kind = serde_json::to_value(checked.manifest.kind).map_err(storage)?;
        let kind = kind.as_str().unwrap_or_default();
        let prefix = if kind == "memory-profile" {
            "memory"
        } else {
            kind
        };
        let matches = name
            .split_once('/')
            .and_then(|(_, tail)| tail.strip_prefix(prefix)?.strip_prefix('-'))
            .is_some_and(|tail| !tail.is_empty());
        // A successful absence check distinguishes a new name from a legacy one.
        // If the versions read is unavailable, the registry remains authoritative.
        if !matches && self.client.publish_name_exists(name).await == Some(false) {
            return Err(HandlerError {
                code: "name_kind_mismatch".into(),
                message: format!("{name} must start with {prefix}- for kind {kind}"),
                detail: Some(json!({"field": "name"})),
            });
        }
        Ok(())
    }

    async fn upload(
        &self,
        signed: &Signed,
        archive: &[u8],
    ) -> Result<(PublishReply, Publication), HandlerError> {
        let (reply, publication) = self.client.publish(signed, archive).await.map_err(|e| {
            // These outcomes can succeed when the identical publish is repeated.
            const RETRYABLE_FAILED_CODES: &[&str] = &[
                "registry_transport",
                "registry_timeout",
                "storage_limit",
                "rate_limited",
                "custom_quota_exceeded",
            ];
            let message = match &e {
                crate::catalog_network::NetworkError::Failed(error) => {
                    if RETRYABLE_FAILED_CODES.contains(&error.code.as_ref()) {
                        format!("{}; repeat the identical publish to retry", error.message)
                    } else {
                        error.message.clone()
                    }
                }
                crate::catalog_network::NetworkError::Retryable { retry_after, .. } => {
                    format!(
                        "{e}: retry after {} seconds; repeat the identical publish to retry",
                        retry_after.delay.as_secs()
                    )
                }
                _ => e.to_string(),
            };
            HandlerError {
                code: e.code().into(),
                message,
                detail: e.detail().cloned(),
            }
        })?;
        let status =
            catalog::jcs::to_string(&serde_json::to_value(&reply.status.record).map_err(storage)?)
                .map_err(|e| error("invalid_reply", e.to_string()))?;
        let pin = catalog::status::Pin {
            name: signed.record.name.clone(),
            version: signed.record.version.clone(),
            archive_sha256: signed.record.archive_sha256.clone(),
        };
        catalog::status::apply_status(None, &status, &reply.status.signature, &self.keys, &pin)
            .map_err(|e| {
                error(
                    e.code.as_str(),
                    format!("publish outcome unknown: unauthenticated registry status: {e}"),
                )
            })?;
        Ok((reply, publication))
    }
}
impl Publisher {
    async fn resolver(&self) -> Result<Arc<dyn CredentialResolver>, HandlerError> {
        #[cfg(test)]
        if let Some(vault) = &self.vault {
            return Ok(vault.clone());
        }
        self.resolver
            .get_or_try_init(|| async {
                let connection =
                    crate::log_client::subc_connection_file(std::env::args_os().skip(1))
                        .ok_or_else(|| {
                            error("not_found", "supervised vault connection unavailable")
                        })?;
                let connector = crate::log_client::SubcConnector::from_args([
                    "--subc".into(),
                    connection.into_os_string(),
                ]);
                match crate::fleet_record::vault::module_resolver(&connector).await {
                    Ok(resolver) => Ok(Arc::new(resolver) as Arc<dyn CredentialResolver>),
                    Err(e) => {
                        let mut result = error(e.code(), e.to_string());
                        result.detail = Some(json!({"retryable": e.retryable()}));
                        Err(result)
                    }
                }
            })
            .await
            .cloned()
    }
}
fn check_public_key(public: &CredentialPublicKey) -> Result<(), HandlerError> {
    if public.algorithm != cortexkit_claustrum_client::PublicKeyAlgorithm::Ed25519
        || !catalog::is_hex(&public.public_key_hex, 64)
        || !catalog::is_hex(&public.key_id, 16)
    {
        return Err(error(
            "signature_invalid",
            "vault returned invalid public key",
        ));
    }
    Ok(())
}
/// `prepare` for a publish the person has just approved. That approval covers
/// this archive, so a record saved before the publisher key was replaced is
/// signed again and overwritten. A release retry that skips the approval must
/// call `prepare` instead, which refuses such a record.
async fn prepare_approved(
    mut vault: SigningVault<'_>,
    path: PathBuf,
    cached: Option<Signed>,
    checked: &catalog::publish::CheckedArchive,
    sql: &Arc<crate::move_driver::SqlOperations>,
) -> Result<Signed, HandlerError> {
    let public = match vault.public.take() {
        Some(public) => public,
        None => vault.read_public_key().await?,
    };
    let cached = cached.filter(|signed| !signed_with_replaced_key(signed, checked, &public));
    vault.public = Some(public);
    prepare(&vault, path, cached, checked, sql).await
}
async fn prepare(
    vault: &SigningVault<'_>,
    path: PathBuf,
    cached: Option<Signed>,
    checked: &catalog::publish::CheckedArchive,
    sql: &Arc<crate::move_driver::SqlOperations>,
) -> Result<Signed, HandlerError> {
    let read;
    let public = match &vault.public {
        Some(public) => public,
        None => {
            read = vault.read_public_key().await?;
            &read
        }
    };
    if let Some(signed) = cached {
        verify(&signed, checked, public)?;
        return Ok(signed);
    }
    check_public_key(public)?;
    let record = checked.record(&public.public_key_hex);
    let canonical = canonical_record(&record)?;
    let input = catalog::signing_input("ck-record/v1", &canonical);
    let signature = vault
        .resolver
        .sign(vault.credential.id(), &input)
        .await
        .map_err(|e| vault_error(vault.credential, e))?;
    let signed = Signed {
        record,
        canonical,
        signature: signature.signature_hex,
        key_id: signature.key_id,
    };
    verify(&signed, checked, public)?;
    let saved = signed.clone();
    crate::catalog_sql::run(sql.tracked(move || storage::save(&path, &saved))).await?;
    Ok(signed)
}
