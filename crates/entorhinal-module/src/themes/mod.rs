//! Local theme inventory, backed by the public Catalog and verified content.

mod store;
mod wire;

use crate::{
    catalog_blob::CatalogError, catalog_network::NetworkError, catalog_trust::CatalogTrust,
    encode_result, HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use entorhinal_catalog::{sha256_hex, theme};
use entorhinal_core::RegistryStore;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use subc_protocol::Principal;
use tokio::{sync::watch, time::Instant};

pub(super) const AVAILABLE: &str = "theme.available";
pub(super) const PREVIEW: &str = "theme.preview";
pub(super) const INSTALL: &str = "theme.install";
pub(super) const READ: &str = "theme.read";
pub(super) const INSTALLED: &str = "theme.installed";
pub(super) const REMOVE: &str = "theme.remove";
pub(super) const PUBLISHED: &str = "theme.published";
pub(super) const CAPABILITY: &str = "themes/v1";
pub(super) const METHODS: &[&str] = &[
    AVAILABLE, PREVIEW, INSTALL, READ, INSTALLED, REMOVE, PUBLISHED,
];
pub(crate) const REGISTRY_SCOPE: &str = "@cortexkit";

pub(super) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    // Installing and removing only change local looks. They run no theme code
    // and grant no access, so there is no operator confirmation to obtain.
    if matches!(admission.principal, Some(Principal::Direct)) && admission.is_unscoped_local() {
        Ok(())
    } else {
        Err(error(
            "caller_forbidden",
            "Only a direct call on this computer can use themes.",
        ))
    }
}

fn error(code: &str, message: &str) -> HandlerError {
    HandlerError::new(code, message)
}

pub(super) fn attach_cause(error: &mut HandlerError) {
    use cortexkit_causes::{Cause, Group};
    let group = match error.code.as_str() {
        "theme_service_unreachable" => Group::WAIT,
        "theme_not_listed"
        | "theme_disk_full"
        | "theme_package_broken"
        | "theme_changed"
        | "version_withdrawn"
        | "package_removed" => Group::OTHER,
        _ => return,
    };
    let detail = error.detail.get_or_insert_with(|| json!({}));
    detail["causes"] = json!([Cause::new(&error.code, group).with_module(crate::MODULE_ID)]);
}
fn unreachable() -> HandlerError {
    error(
        "theme_service_unreachable",
        "The theme catalog could not be reached.",
    )
}
fn broken() -> HandlerError {
    error(
        "theme_package_broken",
        "The theme package is broken and could not be used.",
    )
}
fn removed() -> HandlerError {
    error(
        "package_removed",
        "The catalog removed this version of the theme.",
    )
}
fn not_installed() -> HandlerError {
    error("not_found", "This theme is not installed on this computer.")
}

fn proof_error(e: CatalogError) -> HandlerError {
    match e.code.as_ref() {
        "package_removed" => removed(),
        "version_withdrawn" => error(
            "version_withdrawn",
            "The publisher withdrew this version of the theme.",
        ),
        "version_unknown" => error("not_found", "The catalog does not have that theme version."),
        "theme_disk_full" => error(
            "theme_disk_full",
            "There is not enough space to save this theme.",
        ),
        "scope_unmapped"
        | "registry_unknown"
        | "registry_changed"
        | "registry_root_unavailable"
        | "registry_url_invalid"
        | "registry_not_allowlisted"
        | "registry_timeout"
        | "registry_transport"
        | "registry_http_error"
        | "status_unavailable"
        | "status_key_unavailable" => unreachable(),
        "blob_io" | "store_error" | "storage_error" => error(
            "store_error",
            "The computer could not read or write its theme store.",
        ),
        "store_unavailable" => error(
            "store_unavailable",
            "The theme store is not open on this computer.",
        ),
        _ => broken(),
    }
}

fn network(e: NetworkError) -> HandlerError {
    match e {
        NetworkError::Failed(error) => proof_error(error),
        _ => unreachable(),
    }
}

fn decode<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, HandlerError> {
    if !params.is_object() {
        return Err(error(
            "invalid_params",
            "Use an object for the theme request.",
        ));
    }
    serde_json::from_value(params)
        .map_err(|_| error("invalid_params", "Check the fields in the theme request."))
}

fn digest(text: &str) -> Result<String, HandlerError> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(error(
            "invalid_params",
            "Use a SHA-256 hash with 64 hexadecimal digits.",
        ));
    }
    Ok(text.to_ascii_lowercase())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Named {
    name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Install {
    name: String,
    version: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Preview {
    sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    name: String,
    path: String,
    offset: Option<u64>,
    sha256: Option<String>,
}

type InstallResult = Result<store::Installed, HandlerError>;
type InstallReceiver = watch::Receiver<Option<InstallResult>>;
type InstallFlights = BTreeMap<String, (Option<String>, InstallReceiver)>;
type ServedTheme<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, HandlerError>> + Send + 'a>>;

#[derive(Default)]
pub(super) struct Installs(Mutex<InstallFlights>);

// The map records who is doing the work, but its mutex is never held while
// fetching. Dropping a request closes its reply channel so waiters can retry.
struct Flight<'a> {
    registry: &'a Installs,
    name: &'a str,
    reply: watch::Sender<Option<InstallResult>>,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.registry.0.lock().unwrap().remove(self.name);
    }
}

impl ProjectsHandler {
    pub(super) fn serve_theme(
        &self,
        method: &'static str,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> ServedTheme<'_> {
        Box::pin(async move {
            self.admit(method, key)?;
            match method {
                AVAILABLE => self.theme_available(decode(params)?).await,
                PREVIEW => self.theme_preview(decode(params)?).await,
                INSTALL => {
                    self.admit_store_write()?;
                    encode_result(self.theme_install(decode(params)?).await?)
                }
                READ => {
                    let request: Read = decode(params)?;
                    wire::name(&request.name)?;
                    let sha = request.sha256.as_deref().map(digest).transpose()?;
                    encode_result(
                        self.theme_sql(move |store| {
                            store::read(
                                store,
                                &request.name,
                                &request.path,
                                request.offset.unwrap_or(0),
                                sha.as_deref(),
                            )
                        })
                        .await?,
                    )
                }
                INSTALLED => {
                    let _: Empty = decode(params)?;
                    let themes = self
                        .theme_sql(|store| {
                            store.theme_metadata(|tx| {
                                Ok(store::all(tx, None)?
                                    .into_iter()
                                    .map(|row| row.view)
                                    .collect::<Vec<_>>())
                            })
                        })
                        .await?;
                    encode_result(json!({"themes": themes}))
                }
                REMOVE => {
                    self.admit_store_write()?;
                    let request: Named = decode(params)?;
                    wire::name(&request.name)?;
                    let commits = self.commits.clone();
                    let removed = self
                        .theme_sql(move |store| {
                            let removed = store::remove(store, &request.name)?;
                            if removed {
                                commits.notify_waiters();
                            }
                            Ok(removed)
                        })
                        .await?;
                    encode_result(json!({"removed": removed}))
                }
                PUBLISHED => {
                    let _: Empty = decode(params)?;
                    self.theme_published(received).await
                }
                _ => unreachable!("theme dispatch only accepts theme methods"),
            }
        })
    }

    async fn theme_sql<T: Send + 'static>(
        &self,
        work: impl FnOnce(&RegistryStore) -> Result<T, HandlerError> + Send + 'static,
    ) -> Result<T, HandlerError> {
        let store = self.with_store(|store| Ok(store.clone()))?;
        crate::catalog_sql::run(self.catalog_sql.tracked(move || work(&store))).await
    }

    async fn theme_trust(&self) -> Result<CatalogTrust, HandlerError> {
        let slot = Arc::downgrade(&self.store);
        let sources = self.catalog_agent.sources.clone();
        let mut trust = self
            .theme_sql(move |store| {
                let mut trust = sources(store.clone(), REGISTRY_SCOPE).map_err(proof_error)?;
                trust.use_weak_store(slot);
                Ok(trust)
            })
            .await?;
        trust.use_tracked_sql(self.catalog_sql.clone());
        trust.clock = self.clock;
        Ok(trust)
    }

    async fn theme_available(&self, request: wire::Browse) -> Result<Vec<u8>, HandlerError> {
        let path = request.path()?;
        let trust = self.theme_trust().await?;
        let bytes = trust
            .theme_client()
            .fetch_theme(&path, false)
            .await
            .map_err(network)?
            .ok_or_else(unreachable)?;
        let (mut themes, cursor, skipped) = wire::parse_page(&bytes)?;
        let installed = self
            .theme_sql(|store| {
                store.theme_metadata(|tx| {
                    Ok(store::all(tx, None)?
                        .into_iter()
                        .filter(|row| row.view.state != store::State::Removed)
                        .map(|row| (row.view.name, row.view.version))
                        .collect::<BTreeMap<_, _>>())
                })
            })
            .await?;
        for row in &mut themes {
            row.installed = installed.get(&row.name).map(|version| wire::VersionOnly {
                version: version.clone(),
            });
        }
        let mut reply = json!({"themes": themes});
        if let Some(cursor) = cursor {
            reply["cursor"] = cursor.into();
        }
        if skipped != 0 {
            reply["skipped"] = skipped.into();
        }
        encode_result(reply)
    }

    async fn theme_preview(&self, request: Preview) -> Result<Vec<u8>, HandlerError> {
        let sha = digest(&request.sha256)?;
        let trust = self.theme_trust().await?;
        let bytes = trust
            .theme_client()
            .fetch_theme(&format!("v1/themes/previews/{sha}"), true)
            .await
            .map_err(network)?
            .ok_or_else(|| error("not_found", "This theme preview is no longer listed."))?;
        if sha256_hex(&bytes) != sha || !theme::valid_preview(&bytes) {
            return Err(broken());
        }
        encode_result(json!({"sha256": sha, "bytes": bytes.len(), "data": STANDARD.encode(&bytes)}))
    }

    async fn theme_install(&self, request: Install) -> InstallResult {
        let mapped = wire::name(&request.name)?;
        if request
            .version
            .as_deref()
            .is_some_and(|s| !wire::valid_version(s))
        {
            return Err(error(
                "invalid_params",
                "Use a valid theme version like 1.0.0.",
            ));
        }
        loop {
            let existing = {
                let mut flights = self.theme_installs.0.lock().unwrap();
                if let Some(existing) = flights.get(&request.name) {
                    Ok(existing.clone())
                } else {
                    let (reply, receive) = watch::channel(None);
                    flights.insert(request.name.clone(), (request.version.clone(), receive));
                    Err(Flight {
                        registry: &self.theme_installs,
                        name: &request.name,
                        reply,
                    })
                }
            };
            match existing {
                Ok((version, mut receiver)) => {
                    if receiver.changed().await.is_ok() && version == request.version {
                        if let Some(result) = receiver.borrow().clone() {
                            return result;
                        }
                    }
                }
                Err(flight) => {
                    let result = self.install_once(&request, &mapped).await;
                    flight.reply.send_replace(Some(result.clone()));
                    return result;
                }
            }
        }
    }

    async fn install_once(
        &self,
        request: &Install,
        mapped: &entorhinal_catalog::names::MappedName,
    ) -> InstallResult {
        if let Some(version) = &request.version {
            if let Some(held) = self.exact_theme(&request.name, version).await? {
                return Ok(held);
            }
        }
        let mut trust = self.theme_trust().await?;
        let looks = wire::looks(trust.theme_client(), mapped).await;
        let (version, listed) = if let Some(version) = &request.version {
            (
                version.clone(),
                looks.ok().map(|rows| wire::listed(&rows) == Some(version)),
            )
        } else {
            let rows = looks?;
            let version = wire::listed(&rows).ok_or_else(|| {
                error(
                    "theme_not_listed",
                    "The catalog does not list a version of this theme.",
                )
            })?;
            if let Some(held) = self.exact_theme(&request.name, version).await? {
                return Ok(held);
            }
            (version.to_owned(), Some(true))
        };
        let name = request.name.clone();
        let requested = version.clone();
        let prior = self
            .theme_sql(move |store| {
                store.theme_metadata(|conn| store::status_for(conn, &name, &requested))
            })
            .await?;
        let release = trust
            .prepare_theme(&request.name, &version, prior.as_ref())
            .await
            .map_err(network)?;
        let (registry, status, archive) = (
            release.registry.clone(),
            release.status.clone(),
            release.archive_sha256.clone(),
        );
        // The signed status must survive even if the package body is absent,
        // fails verification, or is no longer allowed to be downloaded.
        self.theme_sql(move |store| store::remember(store, &registry, &status, &archive))
            .await?;
        let proof = trust.download_theme(release).await.map_err(network)?;
        let now = (self.clock)();
        let commits = self.commits.clone();
        self.theme_sql(move |store| {
            let installed = store::install(store, proof, listed, now)?;
            commits.notify_waiters();
            Ok(installed)
        })
        .await
    }

    async fn exact_theme(
        &self,
        name: &str,
        version: &str,
    ) -> Result<Option<store::Installed>, HandlerError> {
        let (name, version) = (name.to_owned(), version.to_owned());
        self.theme_sql(move |store| store.theme_metadata(|tx| store::reusable(tx, &name, &version)))
            .await
    }
}

mod poll;
mod published;
pub(super) use poll::{poll, sweep_at_start};
pub(super) use store::marker;
