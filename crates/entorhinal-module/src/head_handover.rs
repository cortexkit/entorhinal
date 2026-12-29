//! Adopt reports left behind before their project's current head was created.

use std::sync::{atomic::Ordering, Arc, Weak};
use std::time::Duration;

use entorhinal_core::agent::{OrphanedProjectReports, HEAD_HANDOVER_OP};
use entorhinal_core::RegistryStore;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::time::{timeout_at, Instant};

use crate::{HandlerError, ProjectsHandler};

const BUDGET: Duration = Duration::from_secs(20);
const RETRY: [Duration; 3] = [
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(60),
];
pub(super) const PRINCIPAL: &str = "module:head_handover";

pub(super) fn bundle_unsupported(error: &HandlerError) -> bool {
    error.code == "peer_build_too_old"
        && error
            .detail
            .as_ref()
            .is_some_and(|d| d["op"] == HEAD_HANDOVER_OP)
}

pub(super) fn retryable(error: &HandlerError) -> bool {
    matches!(
        error.code.as_str(),
        "hub_unavailable"
            | "hub_not_ready"
            | "hub_write_unsettled"
            | "peer_build_too_old"
            | "hub_sql_timeout"
            | "fleet_not_ready"
            | "identity_log_contended"
    )
}

pub(super) struct Adoption {
    handler: Weak<ProjectsHandler>,
    plan: OrphanedProjectReports,
    pub request_key: String,
    single: bool,
}

impl Adoption {
    fn new(handler: Weak<ProjectsHandler>, plan: OrphanedProjectReports, single: bool) -> Self {
        let body = json!([plan.live_head_agent_id, plan.reports]);
        let request_key = format!(
            "head-handover:{:x}",
            Sha256::digest(body.to_string().as_bytes())
        );
        Self {
            handler,
            plan,
            request_key,
            single,
        }
    }

    pub(super) fn apply_shared(
        &self,
        store: &RegistryStore,
        now: i64,
    ) -> Result<Vec<u8>, HandlerError> {
        let handler = self.handler.upgrade().ok_or_else(not_ready)?;
        let residence = handler.handover_residence().ok_or_else(not_ready)?;
        if !holds_head(store, &residence, &self.plan.live_head_agent_id)? {
            return Err(not_ready());
        }
        let writer = store.with_principal(PRINCIPAL);
        if self.single {
            Ok(writer.adopt_orphaned_project_report(&self.plan, &self.request_key, now)?)
        } else {
            Ok(writer.adopt_orphaned_project_reports(&self.plan, &self.request_key, now)?)
        }
    }
}

fn not_ready() -> HandlerError {
    HandlerError::new("hub_not_ready", "head handover residence is not ready here")
}

fn holds_head(
    store: &RegistryStore,
    residence: &crate::hub_residence::Residence,
    head: &str,
) -> Result<bool, HandlerError> {
    if store.is_foreign()
        || store
            .active_replacement()
            .is_some_and(|row| row.is_fence_active())
    {
        return Ok(false);
    }
    let view = residence.with_context(|ctx| store.hub_agent_where(head, ctx))?;
    Ok(view.status == "held_here" && !view.stale && view.epoch > 0)
}

impl ProjectsHandler {
    pub(super) fn start_head_handover(&self) {
        if self.health.origin.is_foreign() {
            return;
        }
        let mut task = self.head_handover_task.lock().unwrap();
        if task.is_none() {
            if let Some(handler) = self.this.get() {
                *task = Some(tokio::spawn(run(
                    handler.clone(),
                    self.commits.clone(),
                    self.move_wake.subscribe(),
                )));
            }
        }
    }

    pub(super) async fn stop_head_handover(&self) {
        let task = self.head_handover_task.lock().unwrap().take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }

    fn handover_residence(&self) -> Option<Arc<crate::hub_residence::Residence>> {
        if self.health.hub.require_bucket().is_err()
            || self.health.hub.movement.moves_held()
            || matches!(self.health.log_state.load(Ordering::Acquire), 4..=6)
        {
            return None;
        }
        self.residence().filter(|residence| residence.ready())
    }

    async fn adopt_local(&self, adoption: Adoption) -> Result<Vec<u8>, HandlerError> {
        let deadline = Instant::now() + BUDGET;
        let writer = timeout_at(deadline, self.writer.clone().lock_owned())
            .await
            .map_err(|_| {
                HandlerError::new("identity_log_contended", "writer lock deadline expired")
            })?;
        let now = (self.clock)();
        self.served_hub_sql()
            .apply(deadline, "adopt local orphaned reports", move |store| {
                let _writer = writer;
                if store.identity_log_status()?.state != "disabled"
                    || store.is_foreign()
                    || store
                        .active_replacement()
                        .is_some_and(|row| row.is_fence_active())
                {
                    return Err(not_ready());
                }
                Ok(store
                    .with_principal(PRINCIPAL)
                    .adopt_orphaned_project_reports(&adoption.plan, &adoption.request_key, now)?)
            })
            .await
    }

    async fn adopt_shared_project(
        &self,
        handler: &Weak<ProjectsHandler>,
        plan: OrphanedProjectReports,
    ) -> Result<(), HandlerError> {
        let adoption = Arc::new(Adoption::new(handler.clone(), plan, false));
        let result = self
            .write_head_adoption(adoption.clone(), Instant::now() + BUDGET)
            .await;
        match result {
            Err(error) if bundle_unsupported(&error) && adoption.plan.reports.len() > 1 => {
                for report in &adoption.plan.reports {
                    let single = OrphanedProjectReports {
                        project_id: adoption.plan.project_id.clone(),
                        live_head_agent_id: adoption.plan.live_head_agent_id.clone(),
                        reports: vec![report.clone()],
                    };
                    let single = Arc::new(Adoption::new(handler.clone(), single, true));
                    self.write_head_adoption(single, Instant::now() + BUDGET)
                        .await?;
                }
                Ok(())
            }
            result => result,
        }
    }

    pub(super) async fn adopt_orphaned_teams(&self) -> Result<(), HandlerError> {
        let Some(handler) = self.this.get() else {
            return Ok(());
        };
        if self.health.origin.is_foreign() || !self.health.store_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let residence = self.handover_residence();
        let (shared, plans) = self
            .served_hub_sql()
            .run(
                Instant::now() + BUDGET,
                "find orphaned reports",
                move |store| {
                    let shared = match store.identity_log_status()?.state.as_str() {
                        "enabled" if store.hub_log_base()?.is_some() && residence.is_some() => true,
                        "disabled" => false,
                        _ => return Ok((false, vec![])),
                    };
                    if store.is_foreign()
                        || store
                            .active_replacement()
                            .is_some_and(|row| row.is_fence_active())
                    {
                        return Ok((false, vec![]));
                    }
                    let mut plans = Vec::new();
                    for plan in store.orphaned_project_reports()? {
                        if !shared
                            || holds_head(
                                store,
                                residence.as_ref().unwrap(),
                                &plan.live_head_agent_id,
                            )?
                        {
                            plans.push(plan);
                        }
                    }
                    Ok((shared, plans))
                },
            )
            .await?;
        let mut outcome = Ok(());
        for plan in plans {
            let result = if shared {
                self.adopt_shared_project(handler, plan).await
            } else {
                let adoption = Adoption::new(handler.clone(), plan, false);
                match self.adopt_local(adoption).await {
                    Ok(reply) => {
                        let value: serde_json::Value =
                            serde_json::from_slice(&reply).map_err(crate::invalid_params)?;
                        if value["result"]["changed"] == true {
                            self.commits.notify_waiters();
                            self.record_mutation(Ok(reply))?;
                        }
                        Ok(())
                    }
                    Err(error) => Err(error),
                }
            };
            if let Err(error) = result {
                if outcome.is_ok() || retryable(&error) {
                    outcome = Err(error);
                }
            }
        }
        outcome
    }
}

async fn run(
    handler: Weak<ProjectsHandler>,
    commits: Arc<tokio::sync::Notify>,
    mut residence: crate::move_driver::MoveSignals,
) {
    let mut retries = 0;
    loop {
        let notify = commits.notified();
        tokio::pin!(notify);
        notify.as_mut().enable();
        residence.handled();
        let Some(owner) = handler.upgrade() else {
            return;
        };
        let result = owner.adopt_orphaned_teams().await;
        drop(owner);
        if let Err(error) = result {
            tracing::debug!(
                code = error.code,
                "could not complete orphaned Fonso handover"
            );
            if retryable(&error) {
                tokio::time::sleep(RETRY[retries]).await;
                retries = (retries + 1).min(RETRY.len() - 1);
                continue;
            }
        }
        retries = 0;
        tokio::select! {
            _ = notify => (),
            _ = residence.notified() => (),
        }
    }
}
