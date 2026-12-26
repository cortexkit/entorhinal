use super::{InstallAdd, InstallEdit, InstallSelection, InstalledBy, Work};
use crate::hub_identity_log::{SharedLog, TargetAppend};
use crate::hub_write::{new_op_id, params_digest, HubSql, Replanned};
use crate::shared_write::{preview_local, HubPreview};
use crate::{catalog_sql, encode_result, invalid_params, HandlerError, ProjectsHandler};
use entorhinal_catalog::record::MemoryRole;
use entorhinal_core::project_pack::{
    defaults::{no_default, DefaultInputs, DefaultRequest, FollowUp, ENTRY_OP, SET_DEFAULT},
    PackIdentity,
};
use entorhinal_core::RegistryStore;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{timeout_at, Instant};

mod cutover;
mod signed_install;

#[derive(Clone)]
pub(crate) struct DefaultWork {
    work: Work,
    sql: HubSql,
    log: Arc<Mutex<Option<Arc<dyn SharedLog>>>>,
    writer: Arc<tokio::sync::Mutex<()>>,
    health: Arc<crate::HealthGauges>,
    clock: fn() -> i64,
    cutover_cursor: Arc<Mutex<Option<String>>>,
    #[cfg(test)]
    pub(crate) before_automatic_sql: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Work {
    async fn add_kind_default(
        &self,
        selection: &InstallSelection,
        name: &str,
        domain: &str,
        registry: &str,
        now: i64,
        deadline: Instant,
    ) -> Result<InstallSelection, HandlerError> {
        let mut trust = self
            .trust(entorhinal_core::catalog_defaults::SCOPE.into())
            .await?;
        let verified =
            crate::project_pack::verified_default(&mut trust, registry, domain, name).await?;
        let edit = InstallEdit {
            add: vec![InstallAdd {
                name: name.into(),
                version: Some(verified.version.clone()),
                ..InstallAdd::default()
            }],
            ..InstallEdit::default()
        };
        let mut candidate = self.resolve_edit(selection, &edit, now, deadline).await?;
        let root = candidate
            .selection
            .pins
            .iter_mut()
            .find(|pin| pin.name == name)
            .ok_or_else(no_default)?;
        let (package, certified) =
            &candidate.candidates[&(root.name.clone(), root.version.clone())];
        if !*certified || PackIdentity::from_verified(package)? != verified {
            return Err(no_default().into());
        }
        root.installed_by = InstalledBy::Default;
        Ok(candidate.selection)
    }
}

impl ProjectsHandler {
    pub(crate) fn kind_default_work(&self) -> DefaultWork {
        self.default_work(
            HubSql::new(&self.store, self.catalog_sql.clone())
                .with_refusal(self.health.store_refusal.clone()),
        )
    }

    fn default_work(&self, sql: HubSql) -> DefaultWork {
        DefaultWork {
            work: self.install_work(),
            sql,
            log: self.hub_shared_log.clone(),
            writer: self.writer.clone(),
            health: self.health.clone(),
            clock: self.clock,
            cutover_cursor: Arc::default(),
            #[cfg(test)]
            before_automatic_sql: None,
        }
    }

    pub(crate) async fn commit_project_default(
        &self,
        request: DefaultRequest,
        expected: Option<PackIdentity>,
        principal: String,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit_store_method(SET_DEFAULT)?;
        let worker = self.default_work(self.served_hub_sql()).for_pass();
        let body = timeout_at(
            deadline,
            worker.run(Some(request), expected, principal, deadline),
        )
        .await
        .map_err(|_| catalog_sql::expired(SET_DEFAULT))??;
        self.record_mutation(Ok(body))
    }
}

#[derive(Clone)]
struct Operation {
    worker: DefaultWork,
    explicit: Option<DefaultRequest>,
    expected: Option<PackIdentity>,
    principal: String,
    now: i64,
}

struct Planned {
    inputs: DefaultInputs,
    selection: InstallSelection,
}

impl Operation {
    async fn plan(
        &self,
        request: FollowUp,
        deadline: Instant,
    ) -> Result<Option<Planned>, HandlerError> {
        let explicit = self.explicit.clone();
        let inputs = self
            .worker
            .sql
            .run(deadline, "kind default inputs", move |store| {
                Ok(store.project_defaults_inputs(&request, explicit.as_ref())?)
            })
            .await?;
        let mut selection = inputs.selection.clone();
        if self.explicit.is_none() {
            self.worker.health.catalog.kind_defaults_pending.store(
                inputs.projects.len() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        let mut attempted = BTreeSet::new();
        for (project, name) in &inputs.projects {
            if selection.closure.iter().any(|pin| pin.name == *name) {
                continue;
            }
            let Some(registry) = inputs.registry_certifying(project, name) else {
                continue;
            };
            let domain = inputs
                .request
                .project_domain(project)
                .expect("planned project has a domain");
            if !attempted.insert((domain, name)) {
                continue;
            }
            // Keep time to publish a verified statement even if the registry
            // is too slow to resolve one or more of its default packages.
            let fetch_deadline = deadline - Duration::from_secs(3);
            let result = timeout_at(
                fetch_deadline,
                self.worker.work.add_kind_default(
                    &selection,
                    name,
                    domain,
                    registry,
                    self.now,
                    fetch_deadline,
                ),
            )
            .await;
            match result {
                Err(_) if self.explicit.is_none() => break,
                Err(_) => {
                    return Err(HandlerError::new(
                        "registry_timeout",
                        "default pack lookup timed out",
                    ))
                }
                Ok(Ok(added)) => selection = added,
                Ok(Err(error)) if self.explicit.is_some() => {
                    return Err(super::super::project_pack::default_resolution_error(error))
                }
                Ok(Err(_)) => (),
            }
        }
        if self.explicit.is_some()
            && !inputs.projects.values().any(|name| {
                selection
                    .closure
                    .iter()
                    .any(|pin| pin.name == *name && pin.role == Some(MemoryRole::Project))
            })
        {
            return Err(no_default().into());
        }
        Ok(inputs
            .changes_with(&selection)
            .then_some(Planned { inputs, selection }))
    }

    fn write(&self, store: &RegistryStore, plan: Planned) -> Result<Vec<u8>, HandlerError> {
        Ok(store.with_principal(&self.principal).write_kind_defaults(
            &plan.inputs,
            plan.selection,
            self.explicit.as_ref(),
            self.expected.as_ref(),
            self.now,
        )?)
    }

    async fn preview(
        &self,
        request: FollowUp,
        id: String,
        deadline: Instant,
    ) -> Result<HubPreview, HandlerError> {
        let Some(plan) = self.plan(request, deadline).await? else {
            return Ok(HubPreview::Local(encode_result(json!({"noop":true}))?));
        };
        let op = self.clone();
        self.worker
            .sql
            .run(deadline, "kind default after-image", move |store| {
                preview_local(store, &id, None, None, op.now, || op.write(store, plan))
            })
            .await
    }
}

impl DefaultWork {
    /// For one pass over the default packages, which reads the registry's keys
    /// once however many packages it resolves.
    fn for_pass(&self) -> Self {
        Self {
            work: self.work.for_pass(),
            ..self.clone()
        }
    }

    pub(crate) async fn reconcile(&self, deadline: Instant) -> Result<(), HandlerError> {
        let pass = self.for_pass();
        let cutover = pass.cutover(deadline).await;
        let defaults = pass
            .run(None, None, "entorhinal".into(), deadline)
            .await
            .map(|_| ());
        cutover.and(defaults)
    }

    async fn run(
        &self,
        explicit: Option<DefaultRequest>,
        expected_pack: Option<PackIdentity>,
        principal: String,
        deadline: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.health.hub.require_not_seeding()?;
        let digest = params_digest(SET_DEFAULT, &json!(explicit))?;
        let key = if let Some(req) = &explicit {
            req.request_key.clone()
        } else {
            let automatic_digest = digest.clone();
            #[cfg(test)]
            let before_automatic_sql = self.before_automatic_sql.clone();
            self.sql
                .run(deadline, "saved kind default follow-up", move |store| {
                    #[cfg(test)]
                    if let Some(probe) = before_automatic_sql {
                        probe();
                    }
                    Ok(store
                        .open_hub_attempts("local:project_pack.default_set")?
                        .into_iter()
                        .find(|attempt| attempt.write.params_digest == automatic_digest)
                        .map(|attempt| attempt.write.request_key))
                })
                .await?
                .map_or_else(new_op_id, Ok)?
        };
        if key.is_empty() {
            return Err(HandlerError::new(
                "request_key_required",
                "request_key must not be empty",
            ));
        }
        let (hub, cached, saved_time) = self
            .sql
            .run(deadline, "kind default receipt", {
                let (explicit, key, digest) = (explicit.clone(), key.clone(), digest.clone());
                move |store| {
                    let hub = store.identity_log_status()?.state;
                    let cached = if let Some(req) = &explicit {
                        match store.hub_local_reply(&key, &digest)? {
                            Some(body) => Some(body),
                            None => store.cached_project_default(req)?,
                        }
                    } else {
                        None
                    };
                    Ok((hub, cached, store.hub_local_time(&key)?))
                }
            })
            .await?;
        if let Some(cached) = cached {
            return settled(cached);
        }
        let now = saved_time.unwrap_or_else(self.clock);
        let op = Operation {
            worker: self.clone(),
            explicit: explicit.clone(),
            expected: expected_pack,
            principal,
            now,
        };
        let request =
            move |store: &RegistryStore| Ok(store.project_defaults_request(explicit.as_ref())?);
        if hub == "disabled" {
            let request = self
                .sql
                .run(deadline, "kind default request", request)
                .await?;
            let Some(plan) = op.plan(request, deadline).await? else {
                return encode_result(json!({"noop":true}));
            };
            let writer = timeout_at(deadline, self.writer.clone().lock_owned())
                .await
                .map_err(|_| catalog_sql::expired(ENTRY_OP))?;
            let reply = self
                .sql
                .run(deadline, "commit kind defaults", move |store| {
                    let _writer = writer;
                    if store.identity_log_status()?.state != "disabled" {
                        return Err(hub_not_ready());
                    }
                    let reply = op.write(store, plan)?;
                    op.worker
                        .health
                        .catalog
                        .refresh_default_install_failures(store);
                    Ok(reply)
                })
                .await?;
            self.work.commits.notify_waiters();
            return Ok(reply);
        }
        if hub != "enabled" {
            return Err(hub_not_ready());
        }
        let log = self.log.lock().unwrap().clone().ok_or_else(hub_not_ready)?;
        let (expected, body, local) =
            if let Some(attempt) = self.sql.attempt(&key, deadline).await? {
                (attempt.write.expected, json!({"op":ENTRY_OP}), None)
            } else {
                log.catch_up(deadline).await?;
                let expected = log.applied(deadline).await?;
                let request = self
                    .sql
                    .run(deadline, "kind default request", request)
                    .await?;
                match op.preview(request, new_op_id()?, deadline).await? {
                    HubPreview::Local(reply) => return Ok(reply),
                    HubPreview::Shared(body, local) => (expected, body, Some(local)),
                }
            };
        let reply = log
            .append_target(
                TargetAppend {
                    key: &key,
                    digest: &digest,
                    expected,
                    body,
                    continuation: local.as_deref(),
                    replan: Arc::new(move |saved, id, deadline| {
                        let op = op.clone();
                        Box::pin(async move {
                            let request = serde_json::from_value(saved["request"].clone())
                                .map_err(invalid_params)?;
                            Ok(match op.preview(request, id, deadline).await {
                                Ok(HubPreview::Shared(body, local)) => {
                                    Replanned::WithLocal(body, local)
                                }
                                Ok(HubPreview::Local(_)) => Replanned::Refused(HandlerError::new(
                                    "already_applied",
                                    "default packs are already applied",
                                )),
                                Err(error) => Replanned::Refused(error),
                            })
                        })
                    }),
                },
                deadline,
            )
            .await?;
        self.work.commits.notify_waiters();
        settled(reply)
    }
}

fn settled(bytes: Vec<u8>) -> Result<Vec<u8>, HandlerError> {
    let value: Value = serde_json::from_slice(&bytes).map_err(invalid_params)?;
    match value.get("error") {
        Some(error) if error["code"] == "already_applied" => encode_result(json!({"noop":true})),
        Some(error) => Err(HandlerError {
            code: error["code"].as_str().unwrap_or("storage_error").into(),
            message: error["message"]
                .as_str()
                .unwrap_or("kind default write refused")
                .into(),
            detail: error.get("detail").cloned(),
        }),
        None => Ok(bytes),
    }
}

fn hub_not_ready() -> HandlerError {
    HandlerError::new(
        "hub_not_ready",
        "kind defaults require the active identity log",
    )
}
