use super::preview_client::{self, BOUND};
use super::{open_trust, version_order, PackIdentity, PREVIEW};
use crate::{
    catalog_agent, catalog_sql, encode_result, invalid_params, HandlerError, ProjectsHandler,
    RouteKey,
};
use entorhinal_catalog::semver::Range;
use entorhinal_core::{
    catalog_blob::read_verified,
    project_kind::validate_domain,
    project_pack::{validate_target, ClearPreview},
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

const BASE: &str = "@cortexkit/memory-base";
const MAX_LAYERS: usize = 4;
const TARGET_BOUND: Duration = Duration::from_secs(20);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    project_id: String,
    name: Option<String>,
    version: Option<String>,
    #[serde(default, deserialize_with = "present_domain")]
    domain: Option<Option<String>>,
}

fn present_domain<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error> {
    // Omission uses the stored kind; an explicit null previews no kind.
    Option::deserialize(deserializer).map(Some)
}

#[derive(Serialize)]
struct Preview {
    project_id: String,
    current_pack: Option<PackIdentity>,
    target_pack: Option<PackIdentity>,
    #[serde(flatten)]
    count: Count,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Count {
    Affected { affected: u64 },
    Clear(ClearPreview),
    Unavailable { count_unavailable: Unavailable },
}

#[derive(Serialize)]
struct Unavailable {
    reason: &'static str,
}

impl Count {
    fn unavailable(reason: &'static str) -> Self {
        Self::Unavailable {
            count_unavailable: Unavailable { reason },
        }
    }
}

impl ProjectsHandler {
    // Construct the preview outside the dispatcher poll frame, even when it is not optimized.
    #[inline(never)]
    pub(crate) fn preview_project_pack(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> BoxFuture<'_, Result<Vec<u8>, HandlerError>> {
        Box::pin(self.preview_project_pack_inner(params, key, received))
    }

    async fn preview_project_pack_inner(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PREVIEW, key)?;
        let has_pack_target = params.get("name").is_some() || params.get("version").is_some();
        let req: Request = serde_json::from_value(params).map_err(invalid_params)?;
        if req.domain.is_some() && has_pack_target {
            return Err(HandlerError::new(
                "invalid_params",
                "domain cannot be combined with name or version",
            ));
        }
        if let Some(Some(domain)) = &req.domain {
            validate_domain(domain)?;
        }
        match req.name.as_deref() {
            Some(name) => validate_target(name, req.version.as_deref())?,
            None if req.version.is_some() => {
                return Err(HandlerError::new(
                    "invalid_params",
                    "version requires a pack name",
                ));
            }
            None => {}
        }
        let cutoff = received + TARGET_BOUND;
        let (current_pack, domain, target_pack) = timeout_at(cutoff, async {
            let (current_pack, domain) = {
                let db = self.with_store(|store| Ok(store.clone()))?;
                let id = req.project_id.clone();
                catalog_sql::run(self.catalog_sql.tracked(move || {
                    db.project_pack_preview_state(&id)
                        .map_err(HandlerError::from)
                }))
                .await?
            };
            let target_pack = match req.name.as_deref() {
                Some(name) => Some(
                    self.fetch_preview_root(name, req.version.as_deref())
                        .await?,
                ),
                None => None,
            };
            Ok::<_, HandlerError>((current_pack, domain, target_pack))
        })
        .await
        .map_err(|_| catalog_sql::expired("project pack preview target"))??;
        let count = self
            .pack_change_count(
                &req.project_id,
                target_pack.as_ref(),
                req.domain.as_ref().unwrap_or(&domain).as_deref(),
                cutoff + BOUND,
            )
            .await?;
        encode_result(Preview {
            project_id: req.project_id,
            current_pack,
            target_pack,
            count,
        })
    }

    pub(crate) async fn preview_pack_confirmation(
        &self,
        plan: entorhinal_core::project_pack::Plan,
        deadline: Instant,
    ) -> Result<entorhinal_core::project_pack::Plan, HandlerError> {
        match self
            .pack_change_count(plan.project_id(), plan.target(), plan.domain(), deadline)
            .await?
        {
            Count::Affected { affected } => Ok(plan.with_affected_count(affected)?),
            Count::Clear(preview) => Ok(plan.with_clear_preview(preview)?),
            Count::Unavailable { .. } => Ok(plan),
        }
    }

    async fn pack_change_count(
        &self,
        project_id: &str,
        target: Option<&PackIdentity>,
        domain: Option<&str>,
        deadline: Instant,
    ) -> Result<Count, HandlerError> {
        if Instant::now() >= deadline {
            return Ok(Count::unavailable("timeout"));
        }
        timeout_at(deadline.min(Instant::now() + BOUND), async {
            if let Err(reason) = preview_client::check_capability(self.provider_resolver.as_ref()).await {
                return Ok(Count::unavailable(reason));
            }
            let request = match target {
                Some(target) => match self.pack_manifests(target).await {
                    Ok(manifests) => preview_client::Target::Set(manifests),
                    Err(error) => {
                        tracing::debug!(code = %error.code, "could not load memory pack preview manifests");
                        return Ok(Count::unavailable("manifests_unavailable"));
                    }
                },
                None => preview_client::Target::Clear(domain),
            };
            let result = preview_client::affected_count(
                self.pack_preview_transport.as_ref(), project_id, request,
            ).await;
            match result {
                Ok(result) => Ok(match result.default {
                    Some(default) => Count::Clear(ClearPreview { affected: result.count, default }),
                    None => Count::Affected { affected: result.count },
                }),
                Err(error) if error.code == "manifest_unreadable" => Err(error),
                Err(error) => {
                    let field = error.detail.as_ref().and_then(|detail| detail["field"].as_str());
                    Ok(Count::unavailable(match (error.code.as_str(), target, field) {
                        ("invalid_params", None, Some("manifests")) => "clear_not_counted",
                        ("transport_failure", _, _) => "transport_failure",
                        ("invalid_reply", _, _) => "invalid_reply",
                        _ => "magic_context_refused",
                    }))
                }
            }
        })
        .await
        .unwrap_or_else(|_| Ok(Count::unavailable("timeout")))
    }

    async fn pack_manifests(&self, target: &PackIdentity) -> Result<Vec<Value>, HandlerError> {
        let folder = self.with_store(|store| Ok(store.store_folder().to_path_buf()))?;
        let mut manifest = self
            .preview_manifest(&folder, &target.manifest_sha256)
            .await?;
        let mut seen = BTreeSet::from([target.name.clone()]);
        let mut chain = Vec::new();
        loop {
            // Only inheritance parents affect the memory categories. Follow
            // each extends edge using the range in the signed requires map.
            let parent = manifest["body"]["extends"].as_str().and_then(|name| {
                let range = manifest["requires"]["packages"][name]
                    .as_str()?
                    .parse::<Range>()
                    .ok()?;
                Some((name.to_owned(), range))
            });
            let root = manifest["name"] == BASE;
            chain.push(manifest);
            let Some((name, range)) = parent else { break };
            if root || chain.len() == MAX_LAYERS || !seen.insert(name.clone()) {
                break;
            }
            let digest = self.resolve_preview_parent(&name, &range).await?;
            manifest = self.preview_manifest(&folder, &digest).await?;
        }
        // A structurally invalid chain (for example a cycle) is for Magic
        // Context to refuse. Never substitute a different or unverified parent.
        Ok(chain)
    }

    async fn preview_manifest(&self, folder: &Path, digest: &str) -> Result<Value, HandlerError> {
        let folder = folder.to_owned();
        let digest = digest.to_owned();
        catalog_sql::run(self.catalog_sql.tracked(move || {
            let bytes = read_verified(&folder, &digest)
                .map_err(|error| HandlerError::new(error.code, error.message))?;
            serde_json::from_slice(&bytes).map_err(invalid_params)
        }))
        .await
    }

    async fn resolve_preview_parent(
        &self,
        name: &str,
        range: &Range,
    ) -> Result<String, HandlerError> {
        let mut trust = open_trust(
            Arc::downgrade(&self.store),
            &self.catalog_agent.sources,
            &self.catalog_sql,
            self.clock,
            name,
        )
        .await?;
        catalog_agent::refresh(&mut trust).await?;
        for (parsed, version) in version_order(&trust, name).await? {
            if !range.satisfies(&parsed) {
                continue;
            }
            match trust.verify_version(name, &version).await {
                Ok(package) => return Ok(package.record.manifest_sha256),
                Err(error)
                    if matches!(
                        error.code().as_ref(),
                        "version_revoked" | "version_tombstoned"
                    ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(HandlerError::new(
            "version_unknown",
            "no compatible memory pack parent version served",
        ))
    }
}
