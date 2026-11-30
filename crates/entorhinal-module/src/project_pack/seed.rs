use super::{DefaultRequest, DefaultTarget, PackIdentity};
use crate::{
    encode_result, invalid_params, HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};
use entorhinal_core::project_pack::defaults::SeedProject;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use subc_protocol::Principal;
use tokio::time::{timeout_at, Instant};

pub(crate) const PREVIEW_SEED: &str = "project.preview_pack_seed";
pub(crate) const SEED: &str = "project.seed_packs";

pub(crate) fn admit_seed(method: &str, admission: &RouteAdmission) -> Result<(), HandlerError> {
    crate::refuse_flow_write(method, admission.flow_id.as_deref())?;
    if matches!(admission.principal, Some(Principal::Direct)) && admission.flow_id.is_none() {
        Ok(())
    } else {
        Err(HandlerError::new(
            "write_not_permitted",
            format!("'{method}' requires the operator (ck)"),
        ))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewRequest {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedRequest {
    request_key: String,
    plan_digest: String,
}

struct SeedPlan {
    rows: Vec<Value>,
    ready: Vec<(usize, DefaultTarget, PackIdentity)>,
}

impl SeedPlan {
    fn digest(&self) -> String {
        // The digest binds exact identities and visible names, not just the count in the prompt.
        entorhinal_catalog::sha256_hex(
            serde_json::to_vec(&self.rows).expect("seed report serializes"),
        )
    }

    fn summary(&self) -> String {
        let count = self.ready.len();
        let labels = self
            .ready
            .iter()
            .map(|(_, target, pack)| {
                format!(
                    "{} → {}@{}",
                    target.project.project_name, pack.name, pack.version
                )
            })
            .collect::<Vec<_>>();
        for kept in (0..=count).rev() {
            let tail = if kept == count {
                String::new()
            } else {
                format!(", … {} more", count - kept)
            };
            let summary = format!(
                "Seed default memory packs for {count} projects: {}{tail}",
                labels[..kept].join(", ")
            );
            if summary.chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT && kept > 0
            {
                return summary;
            }
        }
        format!("Seed default memory packs for {count} projects listed by ck?")
    }
}

fn skipped(project: &SeedProject, reason: &str) -> Value {
    let mut row = json!(project);
    row["status"] = json!("skipped");
    row["reason"] = json!(reason);
    row
}

impl ProjectsHandler {
    async fn plan_pack_seed(&self) -> Result<SeedPlan, HandlerError> {
        let db = self.with_store(|store| Ok(store.clone()))?;
        let projects = crate::catalog_sql::run(
            self.catalog_sql
                .tracked(move || Ok::<_, HandlerError>(db.pack_seed_projects()?)),
        )
        .await?;
        let mut plan = SeedPlan {
            rows: vec![],
            ready: vec![],
        };
        let mut resolved = BTreeMap::<_, Option<PackIdentity>>::new();
        for project in projects {
            let db = self.with_store(|store| Ok(store.clone()))?;
            let project_id = project.project_id.clone();
            let result =
                crate::catalog_sql::run(self.catalog_sql.tracked(move || {
                    Ok::<_, HandlerError>(db.project_default_target(&project_id)?)
                }))
                .await;
            let target = match result {
                Ok(target) => target,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "no_default_pack" | "no_domain" | "pack_already_set" | "project_unknown"
                    ) =>
                {
                    plan.rows.push(skipped(&project, &error.code));
                    continue;
                }
                Err(error) => return Err(error),
            };
            let cache_key = (
                target.registry_url.clone(),
                target.project.domain.clone(),
                target.pack_name.clone(),
            );
            let pack = if let Some(pack) = resolved.get(&cache_key) {
                pack.clone()
            } else {
                let pack = match self.resolve_default(&target).await {
                    Ok(pack) => Some(pack),
                    Err(error) if error.code == "no_default_pack" => None,
                    Err(error) => return Err(error),
                };
                resolved.insert(cache_key, pack.clone());
                pack
            };
            match pack {
                Some(pack) => {
                    let mut row = json!(target.project);
                    row["status"] = json!("ready");
                    row["pack"] = json!(pack);
                    plan.ready.push((plan.rows.len(), target, pack));
                    plan.rows.push(row);
                }
                None => plan.rows.push(skipped(&target.project, "no_default_pack")),
            }
        }
        Ok(plan)
    }

    pub(crate) async fn preview_pack_seed(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_seed(PREVIEW_SEED, &self.admission_for(key))?;
        if !params.is_null() {
            serde_json::from_value::<PreviewRequest>(params).map_err(invalid_params)?;
        }
        let plan = timeout_at(
            received + crate::shared_write::OPERATOR_BOUND,
            self.plan_pack_seed(),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("project pack seed preview"))??;
        encode_result(json!({"plan_digest":plan.digest(),"projects":plan.rows}))
    }

    pub(crate) async fn seed_packs(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_seed(SEED, &self.admission_for(key))?;
        let req: SeedRequest = serde_json::from_value(params).map_err(invalid_params)?;
        if req.request_key.is_empty() {
            return Err(HandlerError::new(
                "request_key_required",
                "request_key must not be empty",
            ));
        }
        let plan = timeout_at(
            received + crate::shared_write::OPERATOR_BOUND,
            self.plan_pack_seed(),
        )
        .await
        .map_err(|_| crate::catalog_sql::expired("project pack seed plan"))??;
        if plan.digest() != req.plan_digest {
            return Err(HandlerError::new(
                "operator_approval_stale",
                "project pack seed plan changed; preview it again",
            ));
        }
        let summary = plan.summary();
        let mut report = json!({"projects":plan.rows});
        if plan.ready.is_empty() {
            return encode_result(report);
        }
        let guard = self.confirm_agent_batch(&summary, key, received).await?;
        for (index, target, pack) in plan.ready {
            let result = if *guard.cancelled.borrow() || !self.route_admissions().contains_key(&key)
            {
                Err(crate::agent_ops::OperatorConfirmError::Declined.into())
            } else {
                let project_id = target.project.project_id.clone();
                let entry_key = entorhinal_catalog::sha256_hex(
                    json!([&req.request_key, &req.plan_digest, project_id]).to_string(),
                );
                let entry = DefaultRequest {
                    request_key: format!("pack-seed:{entry_key}"),
                    project_id,
                };
                self.seed_default_entry_wait(entry, target, pack, key).await
            };
            let bytes = result.map_err(|mut error| {
                error.detail = Some(json!({"batch":report,"cause":error.detail}));
                error
            })?;
            let reply: Value = serde_json::from_slice(&bytes)
                .map_err(|error| HandlerError::new("decode_failed", error.to_string()))?;
            report["projects"][index]["status"] = json!("set");
            report["generation"] = reply["result"]["generation"].clone();
        }
        encode_result(report)
    }
}
