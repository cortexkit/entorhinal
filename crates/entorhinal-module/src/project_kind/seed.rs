use super::EmptyRequest;
use crate::agent_ops::{ConfirmationGuard, OperatorConfirmError};
use crate::project_pack::admit_seed;
use crate::{encode_result, invalid_params, HandlerError, ProjectsHandler, RouteKey};
use entorhinal_core::project_kind::{validate_domain, KindSeedProject};
use entorhinal_core::project_pack::defaults::{PackSeedAttempt, PackSeedProgress};
use entorhinal_core::SetProjectDomainRequest;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::Instant;

pub(crate) const PREVIEW_SEED: &str = "project.preview_kind_seed";
pub(crate) const SEED: &str = "project.seed_kinds";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    request_key: String,
    domain: String,
    plan_digest: String,
}

#[derive(Deserialize, Serialize)]
struct Plan {
    domain: String,
    projects: Vec<KindSeedProject>,
}

fn digest(projects: &[KindSeedProject]) -> String {
    entorhinal_catalog::sha256_hex(serde_json::to_vec(projects).expect("projects serialize"))
}

impl Plan {
    fn summary(&self) -> String {
        let count = self.projects.len();
        let target = if self.domain == "@cortexkit/domain-software" {
            format!("Software ({})", self.domain)
        } else {
            entorhinal_core::prompt_text::escape_untrusted(&self.domain)
        };
        let heading = format!("Set the kind of {count} projects to {target}");
        let labels: Vec<_> = self
            .projects
            .iter()
            .take(3)
            .map(|project| entorhinal_core::prompt_text::quote_untrusted(&project.project_name))
            .collect();
        for kept in (1..=labels.len()).rev() {
            let mut summary = format!("{heading}: {}", labels[..kept].join(", "));
            if kept < count {
                summary.push_str(&format!(" and {} more", count - kept));
            }
            if summary.chars().count() <= entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT {
                return summary;
            }
        }
        heading
    }
}

#[test]
fn prompt_text_kind_seed_escapes_project_name() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        r#"Set the kind of 1 projects to domain: "Sample Name""#,
        |name| {
            Plan {
                domain: "domain".into(),
                projects: vec![KindSeedProject {
                    project_id: "P".into(),
                    project_name: name.into(),
                }],
            }
            .summary()
        },
    );
}

impl ProjectsHandler {
    async fn kind_seed_projects(
        &self,
        deadline: Instant,
    ) -> Result<Vec<KindSeedProject>, HandlerError> {
        let store = self.with_store(|store| Ok(store.clone()))?;
        crate::catalog_sql::until(
            deadline,
            "project kind seed plan",
            self.catalog_sql
                .tracked(move || Ok(store.kind_seed_projects()?)),
        )
        .await
    }

    pub(crate) async fn preview_kind_seed(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        admit_seed(PREVIEW_SEED, &self.admission_for(key))?;
        if !params.is_null() {
            serde_json::from_value::<EmptyRequest>(params).map_err(invalid_params)?;
        }
        let projects = self
            .kind_seed_projects(received + crate::shared_write::OPERATOR_BOUND)
            .await?;
        encode_result(json!({"plan_digest":digest(&projects),"projects":projects}))
    }

    pub(crate) async fn seed_kinds(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(SEED)?;
        admit_seed(SEED, &self.admission_for(key))?;
        let req: Request = serde_json::from_value(params).map_err(invalid_params)?;
        if req.request_key.is_empty() {
            return Err(HandlerError::new(
                "request_key_required",
                "request_key must not be empty",
            ));
        }
        validate_domain(&req.domain)?;
        let deadline = received + crate::shared_write::OPERATOR_BOUND;
        if let Some((plan, progress)) = self.load_kind_seed(&req, deadline).await? {
            if progress.len() == plan.projects.len() {
                return encode_result(report(&plan, progress));
            }
        }
        let guard = ConfirmationGuard::take(&self.confirmation_slot, key)?;
        if let Some((plan, progress)) = self.load_kind_seed(&req, deadline).await? {
            return self
                .settle_kind_seed(&req, plan, progress, key, guard)
                .await;
        }
        let projects = self.kind_seed_projects(deadline).await?;
        if digest(&projects) != req.plan_digest {
            return Err(HandlerError::new(
                "operator_approval_stale",
                "project kind seed plan changed; preview it again",
            ));
        }
        let plan = Plan {
            domain: req.domain.clone(),
            projects,
        };
        let guard = if plan.projects.is_empty() {
            guard
        } else {
            self.confirm_agent_batch_with_guard(&plan.summary(), key, received, guard)
                .await?
        };
        let saved = serde_json::to_string(&plan)
            .map_err(|error| HandlerError::new("encode_failed", error.to_string()))?;
        let request_key = req.request_key.clone();
        self.served_hub_sql()
            .run(deadline, "begin_kind_seed", move |store| {
                Ok(store.begin_pack_seed_attempt(&request_key, SEED, &saved)?)
            })
            .await?;
        self.settle_kind_seed(&req, plan, vec![], key, guard).await
    }

    async fn load_kind_seed(
        &self,
        req: &Request,
        deadline: Instant,
    ) -> Result<Option<(Plan, Vec<PackSeedProgress>)>, HandlerError> {
        let key = req.request_key.clone();
        // Pack attempts use a SHA-256 plan digest. Use the operation name in
        // that column to keep kind attempts separate and key them by request.
        let saved = self
            .served_hub_sql()
            .run(deadline, "kind_seed_attempt", move |store| {
                Ok(store.pack_seed_attempt(&key, SEED)?)
            })
            .await?;
        let Some(PackSeedAttempt {
            plan_json,
            progress,
        }) = saved
        else {
            return Ok(None);
        };
        let plan: Plan = serde_json::from_str(&plan_json)
            .map_err(|error| HandlerError::new("decode_failed", error.to_string()))?;
        if plan.domain != req.domain || digest(&plan.projects) != req.plan_digest {
            return Err(HandlerError::new(
                "request_key_conflict",
                "request key has different arguments",
            ));
        }
        Ok(Some((plan, progress)))
    }

    async fn settle_kind_seed(
        &self,
        req: &Request,
        plan: Plan,
        progress: Vec<PackSeedProgress>,
        key: RouteKey,
        guard: ConfirmationGuard,
    ) -> Result<Vec<u8>, HandlerError> {
        let completed: std::collections::BTreeSet<_> =
            progress.iter().map(|row| row.row_index).collect();
        let mut report = report(&plan, progress);
        let sql = self.served_hub_sql();
        for (index, project) in plan.projects.into_iter().enumerate() {
            if completed.contains(&index) {
                continue;
            }
            let result = if *guard.cancelled.borrow() || !self.route_admissions().contains_key(&key)
            {
                Err(OperatorConfirmError::Declined.into())
            } else {
                let entry_key = entorhinal_catalog::sha256_hex(
                    json!([
                        &req.request_key,
                        &req.plan_digest,
                        &plan.domain,
                        &project.project_id
                    ])
                    .to_string(),
                );
                self.seed_domain_entry_wait(
                    SetProjectDomainRequest {
                        project_id: project.project_id,
                        domain: Some(plan.domain.clone()),
                        request_key: format!("kind-seed:{entry_key}"),
                    },
                    key,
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
                Err(error) if error.code == "domain_already_set" => None,
                Err(mut error) => {
                    error.detail = Some(json!({"batch":report,"cause":error.detail}));
                    return Err(error);
                }
            };
            // If a write lands before its checkpoint, the row's request key
            // recovers its reply before checking whether the kind is still unset.
            let request_key = req.request_key.clone();
            sql.run(
                Instant::now() + crate::shared_write::OPERATOR_BOUND,
                "record_kind_seed_progress",
                move |store| {
                    Ok(store.record_pack_seed_progress(
                        &request_key,
                        SEED,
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

fn report(plan: &Plan, progress: Vec<PackSeedProgress>) -> Value {
    let rows: Vec<_> = plan.projects.iter().map(|project| {
        json!({"project_id":project.project_id,"project_name":project.project_name,"status":"ready"})
    }).collect();
    let mut report = json!({"domain":plan.domain,"projects":rows});
    for row in progress {
        apply_progress(&mut report, row);
    }
    report
}

fn apply_progress(report: &mut Value, progress: PackSeedProgress) {
    let row = &mut report["projects"][progress.row_index];
    if let Some(generation) = progress.generation {
        row["status"] = json!("set");
        report["generation"] = json!(generation);
    } else {
        row["status"] = json!("skipped");
        row["reason"] = json!("domain_already_set");
    }
}
