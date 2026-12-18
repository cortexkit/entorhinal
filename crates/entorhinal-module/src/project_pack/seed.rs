use super::{DefaultTarget, PackIdentity};
use crate::{
    encode_result, invalid_params, HandlerError, ProjectsHandler, RouteAdmission, RouteKey,
};
use entorhinal_core::project_pack::defaults::{
    DefaultRequest, PackSeedAttempt, PackSeedProgress, SeedProject,
};
use serde::{Deserialize, Serialize};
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

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SeedRequest {
    request_key: String,
    plan_digest: String,
}

#[derive(Serialize, Deserialize)]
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
        use entorhinal_core::prompt_text::escape_untrusted as escape;
        let count = self.ready.len();
        let labels = self
            .ready
            .iter()
            .map(|(_, target, pack)| {
                format!(
                    "{} → {}@{}",
                    escape(&target.project.project_name),
                    escape(&pack.name),
                    escape(&pack.version)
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

#[test]
fn prompt_text_pack_seed_escapes_project_name() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Seed default memory packs for 1 projects: Sample Name → @scope/pack@1",
        |name| {
            SeedPlan {
                rows: vec![],
                ready: vec![(
                    0,
                    DefaultTarget {
                        project: SeedProject {
                            project_id: "P".into(),
                            project_name: name.into(),
                            domain: "domain".into(),
                        },
                        registry_url: String::new(),
                        pack_name: "@scope/pack".into(),
                    },
                    PackIdentity {
                        name: "@scope/pack".into(),
                        version: "1".into(),
                        manifest_sha256: String::new(),
                        archive_sha256: String::new(),
                        publisher_fingerprint: String::new(),
                    },
                )],
            }
            .summary()
        },
    );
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
        self.admit_store_method(SEED)?;
        admit_seed(SEED, &self.admission_for(key))?;
        let req: SeedRequest = serde_json::from_value(params).map_err(invalid_params)?;
        if req.request_key.is_empty() {
            return Err(HandlerError::new(
                "request_key_required",
                "request_key must not be empty",
            ));
        }
        let deadline = received + crate::shared_write::OPERATOR_BOUND;
        if let Some(attempt) = self.load_pack_seed(&req, deadline).await? {
            let plan = decode_saved_plan(&attempt)?;
            if attempt.progress.len() == plan.ready.len() {
                let mut report = json!({"projects": plan.rows});
                for progress in attempt.progress {
                    apply_progress(&mut report, progress);
                }
                return encode_result(report);
            }
            let guard = crate::agent_ops::ConfirmationGuard::take(&self.confirmation_slot, key)?;
            // Another request may have checkpointed more rows since the read.
            let attempt = self.load_pack_seed(&req, deadline).await?.ok_or_else(|| {
                HandlerError::new("storage_error", "saved seed attempt is missing")
            })?;
            return self
                .settle_pack_seed(req, plan, attempt.progress, key, guard)
                .await;
        }
        let plan = timeout_at(deadline, self.plan_pack_seed())
            .await
            .map_err(|_| crate::catalog_sql::expired("project pack seed plan"))??;
        if plan.digest() != req.plan_digest {
            return Err(HandlerError::new(
                "operator_approval_stale",
                "project pack seed plan changed; preview it again",
            ));
        }
        if plan.ready.is_empty() {
            return encode_result(json!({"projects":plan.rows}));
        }
        let guard = crate::agent_ops::ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if let Some(attempt) = self.load_pack_seed(&req, deadline).await? {
            let plan = decode_saved_plan(&attempt)?;
            return self
                .settle_pack_seed(req, plan, attempt.progress, key, guard)
                .await;
        }
        let guard = self
            .confirm_agent_batch_with_guard(&plan.summary(), key, received, guard)
            .await?;
        let saved_plan = serde_json::to_string(&plan)
            .map_err(|error| HandlerError::new("encode_failed", error.to_string()))?;
        let save = req.clone();
        self.served_hub_sql()
            .run(deadline, "begin_pack_seed", move |store| {
                Ok(store.begin_pack_seed_attempt(
                    &save.request_key,
                    &save.plan_digest,
                    &saved_plan,
                )?)
            })
            .await?;
        self.settle_pack_seed(req, plan, Vec::new(), key, guard)
            .await
    }

    async fn load_pack_seed(
        &self,
        req: &SeedRequest,
        deadline: Instant,
    ) -> Result<Option<PackSeedAttempt>, HandlerError> {
        let lookup = req.clone();
        self.served_hub_sql()
            .run(deadline, "pack_seed_attempt", move |store| {
                Ok(store.pack_seed_attempt(&lookup.request_key, &lookup.plan_digest)?)
            })
            .await
    }

    async fn settle_pack_seed(
        &self,
        req: SeedRequest,
        plan: SeedPlan,
        progress: Vec<PackSeedProgress>,
        key: RouteKey,
        guard: crate::agent_ops::ConfirmationGuard,
    ) -> Result<Vec<u8>, HandlerError> {
        let sql = self.served_hub_sql();
        let mut report = json!({"projects":plan.rows});
        let mut completed = std::collections::BTreeSet::new();
        for progress in progress {
            completed.insert(progress.row_index);
            apply_progress(&mut report, progress);
        }
        for (index, target, pack) in plan.ready {
            if completed.contains(&index) {
                continue;
            }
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
                self.commit_project_default(
                    entry,
                    Some(pack),
                    "direct".into(),
                    Instant::now() + crate::shared_write::OPERATOR_BOUND,
                )
                .await
            };
            let generation = match result {
                Ok(bytes) => {
                    let reply: Value = serde_json::from_slice(&bytes)
                        .map_err(|error| HandlerError::new("decode_failed", error.to_string()))?;
                    Some(reply["result"]["generation"].as_i64().ok_or_else(|| {
                        HandlerError::new("decode_failed", "seed entry reply has no generation")
                    })?)
                }
                Err(error) if error.code == "pack_already_set" => None,
                Err(mut error) => {
                    error.detail = Some(json!({"batch":report,"cause":error.detail}));
                    return Err(error);
                }
            };
            // A crash before this checkpoint is safe: the per-project key
            // recovers the committed write before the project's eligibility check.
            let save = req.clone();
            sql.run(
                Instant::now() + crate::shared_write::OPERATOR_BOUND,
                "pack_seed_progress",
                move |store| {
                    Ok(store.record_pack_seed_progress(
                        &save.request_key,
                        &save.plan_digest,
                        PackSeedProgress {
                            row_index: index,
                            generation,
                        },
                    )?)
                },
            )
            .await?;
            apply_progress(
                &mut report,
                PackSeedProgress {
                    row_index: index,
                    generation,
                },
            );
        }
        encode_result(report)
    }
}

fn decode_saved_plan(attempt: &PackSeedAttempt) -> Result<SeedPlan, HandlerError> {
    serde_json::from_str(&attempt.plan_json)
        .map_err(|error| HandlerError::new("decode_failed", error.to_string()))
}

fn apply_progress(report: &mut Value, progress: PackSeedProgress) {
    let row = &mut report["projects"][progress.row_index];
    if let Some(generation) = progress.generation {
        row["status"] = json!("set");
        report["generation"] = json!(generation);
    } else {
        row["status"] = json!("skipped");
        row["reason"] = json!("pack_already_set");
        row.as_object_mut().expect("seed report row").remove("pack");
    }
}
